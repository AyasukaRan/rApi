// The satellite sender and primary receiver can transfer deltas, but the
// importer always reads self-contained gzip files, including after a restart.
package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/service"
)

type inbox struct {
	progress     inboxProgress
	q            *diskQueue
	peers        map[string]string
	target       string
	client       *http.Client
	slots        chan struct{}
	large        chan struct{}
	sending      bool
	cache        *deltaCache
	historyMiB   int
	codec        chan struct{}
	deltaRetryAt atomic.Int64
	deltaV2Until atomic.Int64
	partsUntil   atomic.Int64
	parts        *deltaAssemblies
	uploadMu     sync.Mutex
	splitSlots   chan struct{}
	uploads      map[*pendingDelta]struct{}
	waiters      int
}

// The optional capability is covered by the existing receipt signature.
// Both older gateways and older egress processes accept the original fields.
type traceReceipt struct {
	Version     int    `json:"version"`
	Stored      string `json:"stored_sha256"`
	DeltaFormat string `json:"trace_delta_format,omitempty"`
	HistoryMiB  int    `json:"trace_history_mib,omitempty"`
	DeltaParts  bool   `json:"trace_delta_parts,omitempty"`
}

type traceLinkOpened struct{}

func traceLinkContext(ctx context.Context, _ net.Conn) context.Context {
	return context.WithValue(ctx, traceLinkOpened{}, time.Now())
}

func (s *inbox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	// A replaced SSH listener can still carry a perpetually busy HTTP/1
	// connection. IdleTimeout never fires in that case. Retire only the
	// receiver-side connection after its response, never time out the upload.
	if r.ProtoMajor == 1 && !s.sending {
		if opened, ok := r.Context().Value(traceLinkOpened{}).(time.Time); ok && time.Since(opened) >= 2*time.Minute {
			w.Header().Set("Connection", "close")
		}
	}
	if r.Method != http.MethodPost || r.URL.Path != service.SatelliteSyncPath || r.URL.RawQuery != "" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	node, stamp, nonce := r.Header.Get("X-Satellite-Node"), r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
	secret := s.peers[node]
	n, err := strconv.ParseInt(stamp, 10, 64)
	now := time.Now().Unix()
	mode := r.Header.Get("X-Satellite-Inbox")
	if len(secret) < 32 || err != nil || n < now-90 || n > now+90 || !queueNonce.MatchString(nonce) || (mode != "" && mode != "1" && mode != "2") || (s.sending && mode != "1") {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	purpose := "trace-admission"
	if mode == "" {
		purpose = "admission"
	}
	secret, authorized := service.SatelliteAdmissionKey(secret, purpose, service.SatelliteSyncPath, node, stamp, nonce, r.Header.Get("X-Satellite-Authorization"))
	if !authorized {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	part := r.Header.Get(deltaPartHeader) != "" || r.Header.Get(deltaPartProof) != ""
	if part && (mode != "2" || s.parts == nil || s.sending) {
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}
	if mode == "2" {
		if s.cache == nil || r.Header.Get("Content-Type") != "application/octet-stream" || r.Header.Get("Content-Encoding") != "" {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
	} else if r.Header.Get("Content-Type") != "application/json" || r.Header.Get("Content-Encoding") != "gzip" {
		w.WriteHeader(http.StatusUnsupportedMediaType)
		return
	}
	select {
	case s.slots <- struct{}{}:
		defer func() { <-s.slots }()
	default:
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	r.Body = http.MaxBytesReader(w, r.Body, queueBatchLimit)
	if mode == "" {
		// During a rolling update old senders can depend on previously committed
		// chunks. They must still receive only the original importer's signed ACK.
		s.forwardLegacy(w, r)
		return
	}
	// Small signed uploads may overlap even when a previous body is large.
	// Bound the resident compressed data even for chunked requests with no
	// reliable Content-Length. Excess large batches stay in the sender outbox.
	smallLimit := 8 << 20
	if s.sending {
		// The original gzip can be much larger than its delta. Don't tie
		// the receiver's 8 MiB limit to the entire WAN round trip.
		smallLimit = service.TraceEgressSmallGzipLimit
	}
	readLimit := smallLimit
	if part {
		readLimit = deltaPartSize
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, int64(readLimit)+1))
	if part {
		if err != nil || len(raw) > deltaPartSize {
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		var status int
		raw, status = s.parts.accept(secret, r.Header, raw)
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
	}
	if err == nil && len(raw) > smallLimit {
		if s.sending {
			select {
			case s.large <- struct{}{}:
			case <-r.Context().Done():
				return
			case <-time.After(8 * time.Second):
				log.Print("oversize trace upload deferred")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		} else {
			select {
			case s.large <- struct{}{}:
			default:
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		defer func() { <-s.large }()
		if !part {
			buf := bytes.NewBuffer(raw)
			_, err = buf.ReadFrom(r.Body)
			raw = buf.Bytes()
		}
	}
	if err != nil {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	// Authenticate the exact compressed delta before any expansion or cache
	// lookup, then check the gateway's original signature on the rebuilt gzip.
	var plain []byte
	if mode == "2" {
		deltaSig := service.SatelliteSyncSignature(secret, "trace-delta-v1", node, stamp, nonce, raw)
		if !hmac.Equal([]byte(deltaSig), []byte(r.Header.Get("X-Satellite-Delta-Signature"))) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		select {
		case s.codec <- struct{}{}:
			defer func() { <-s.codec }()
		case <-r.Context().Done():
			return
		}
		plain, err = s.cache.decode(raw)
		if errors.Is(err, errMissingChunk) {
			w.Header().Set("X-Satellite-Delta-Miss", "reference")
			w.WriteHeader(http.StatusPreconditionFailed)
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Header.Get("X-Satellite-Trace-Codec") {
		case "":
			raw, err = service.EncodeSatelliteSyncBody(plain)
		case service.TraceGzipCodec:
			raw, err = service.EncodeSatelliteTraceBody(plain)
		default:
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	sig := service.SatelliteSyncSignature(secret, "trace-gzip", node, stamp, nonce, raw)
	if !hmac.Equal([]byte(sig), []byte(r.Header.Get("X-Satellite-Signature"))) {
		// A different gzip implementation may produce different bytes. The
		// sender still has the exact signed body and can retry it unchanged.
		if mode == "2" {
			w.Header().Set("X-Satellite-Delta-Miss", "representation")
			w.WriteHeader(http.StatusPreconditionFailed)
		} else {
			w.WriteHeader(http.StatusUnauthorized)
		}
		return
	}
	if s.sending {
		s.sendBatch(w, r, raw, secret, len(raw) > smallLimit)
		return
	}
	if mode != "2" {
		// Verify CRC and bound expansion without parsing any events.
		gz, err := gzip.NewReader(bytes.NewReader(raw))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		size, err := io.Copy(io.Discard, io.LimitReader(gz, service.SatelliteSyncBodyLimit+1))
		if closeErr := gz.Close(); err != nil || closeErr != nil || size == 0 || size > service.SatelliteSyncBodyLimit {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	if now = time.Now().Unix(); n < now-90 || n > now+90 {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	if _, err = s.q.enqueue(r.Context(), node, nonce, raw); err != nil {
		if errors.Is(err, errQueueReplay) {
			w.WriteHeader(http.StatusConflict)
			return
		}
		s.progress.record(0, err)
		log.Printf("trace storage unavailable capacity=%t", errors.Is(err, errQueueFull))
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	s.progress.record(0, nil)
	if mode == "2" {
		s.cache.remember(plain)
	}
	ack := traceReceipt{Version: 1, Stored: fmt.Sprintf("%x", sha256.Sum256(raw))}
	if s.cache != nil {
		ack.DeltaFormat = deltaMagicV2
		ack.HistoryMiB = s.historyMiB
		ack.DeltaParts = s.parts != nil
	}
	receipt, err := common.Marshal(ack)
	if err != nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "trace-receipt", node, stamp, nonce, receipt))
	_, _ = w.Write(receipt)
	log.Printf("stored compressed_bytes=%d", len(raw))
}

func (s *inbox) forwardLegacy(w http.ResponseWriter, r *http.Request) {
	req, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.target, r.Body)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	for _, key := range []string{"X-Satellite-Node", "X-Satellite-Time", "X-Satellite-Nonce", "X-Satellite-Authorization", "X-Satellite-Signature", "Content-Type", "Content-Encoding"} {
		req.Header.Set(key, r.Header.Get(key))
	}
	req.Header.Set("Accept-Encoding", "identity")
	resp, err := s.client.Do(req)
	if err != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		w.WriteHeader(resp.StatusCode)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Satellite-Signature", resp.Header.Get("X-Satellite-Signature"))
	_, _ = io.Copy(w, io.LimitReader(resp.Body, 64<<10))
}

func (s *inbox) importBatch(ctx context.Context, node string, plain []byte) (int, error) {
	secret := s.peers[node]
	if len(secret) < 32 {
		return 0, errors.New("unrecognized node")
	}
	var batch struct {
		Version int    `json:"version"`
		Mode    string `json:"mode"`
		Events  []struct {
			ID   int64  `json:"id"`
			Kind string `json:"kind"`
		} `json:"events"`
	}
	if common.Unmarshal(plain, &batch) != nil || batch.Version != 1 || batch.Mode != "traces" || len(batch.Events) == 0 || len(batch.Events) > 128 {
		return 0, errors.New("invalid stored trace envelope")
	}
	pending := make(map[int64]bool, len(batch.Events))
	for _, event := range batch.Events {
		if event.ID <= 0 || pending[event.ID] || (event.Kind != "trace" && event.Kind != "trace_chunk") {
			return 0, errors.New("invalid trace event")
		}
		pending[event.ID] = true
	}
	// The import target is loopback only and verifies the same signed JSON.
	// Forward it directly to avoid a second decompression on the primary.
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.target, bytes.NewReader(plain))
	if err != nil {
		return 0, errors.New("invalid import target")
	}
	var random [24]byte
	if _, err := rand.Read(random[:]); err != nil {
		return 0, errors.New("nonce unavailable")
	}
	nonce, stamp := hex.EncodeToString(random[:]), strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("X-Satellite-Node", node)
	req.Header.Set("X-Satellite-Time", stamp)
	req.Header.Set("X-Satellite-Nonce", nonce)
	req.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", node, stamp, nonce, nil))
	req.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", node, stamp, nonce, plain))
	resp, err := s.client.Do(req)
	if err != nil {
		return 0, errors.New("local import unavailable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0, fmt.Errorf("local import HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, (64<<10)+1))
	if err != nil || len(body) > 64<<10 {
		return 0, errors.New("invalid import response")
	}
	expected := service.SatelliteSyncSignature(secret, "response", node, stamp, nonce, body)
	if !hmac.Equal([]byte(expected), []byte(resp.Header.Get("X-Satellite-Signature"))) {
		return 0, errors.New("unauthenticated import response")
	}
	var ack struct {
		Version      int     `json:"version"`
		Acknowledged []int64 `json:"acknowledged"`
	}
	if common.Unmarshal(body, &ack) != nil || ack.Version != 1 || len(ack.Acknowledged) != len(pending) {
		return 0, errors.New("incomplete import receipt")
	}
	for _, id := range ack.Acknowledged {
		if !pending[id] {
			return 0, errors.New("mismatched import receipt")
		}
		delete(pending, id)
	}
	return len(ack.Acknowledged), nil
}

func main() {
	if len(os.Args) != 2 || (os.Args[1] != "receive" && os.Args[1] != "import" && os.Args[1] != "send") {
		log.Fatal("expected send, receive or import")
	}
	var peers map[string]string
	if common.UnmarshalJsonStr(os.Getenv("SATELLITE_SYNC_NODES"), &peers) != nil || len(peers) == 0 {
		log.Fatal("missing trace peers")
	}
	for node, secret := range peers {
		if !service.ValidSatelliteNodeID(node) || len(secret) < 32 {
			log.Fatal("invalid trace peer")
		}
	}
	var q *diskQueue
	targetKey := "TRACE_IMPORT_PORT"
	if os.Args[1] == "send" {
		targetKey = "TRACE_TUNNEL_PORT"
	} else {
		var err error
		q, err = newDiskQueue("/queue", 128<<30, 1<<18)
		if err != nil {
			log.Fatal("trace inbox storage unavailable")
		}
		defer q.Close()
		log.Printf("trace inbox ready mode=%s max_bytes=%d max_files=%d indexed=%t", os.Args[1], q.maxBytes, q.maxFiles, q.index.watch != nil)
	}
	port, err := strconv.ParseUint(os.Getenv(targetKey), 10, 16)
	if err != nil || port == 0 {
		log.Fatal("invalid loopback target port")
	}
	flights := service.SatelliteTraceFlightLimit()
	s := &inbox{q: q, peers: peers, slots: make(chan struct{}, flights), large: make(chan struct{}, 1), target: fmt.Sprintf("http://127.0.0.1:%d%s", port, service.SatelliteSyncPath),
		client: &http.Client{Transport: &http.Transport{MaxConnsPerHost: 2}, Timeout: 90 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	var reports sync.WaitGroup
	defer reports.Wait()
	defer cancel()
	if dir := os.Getenv("TRACE_INBOX_PROGRESS_DIR"); dir != "" && q != nil {
		reports.Go(func() { s.reportProgress(ctx, dir, os.Args[1]) })
	}
	if os.Args[1] == "import" {
		workers := maxImportWorkers
		if value := os.Getenv("TRACE_IMPORT_WORKERS"); value != "" {
			workers, err = strconv.Atoi(value)
			if err != nil || workers < 1 || workers > maxImportWorkers {
				log.Fatal("invalid trace importer worker limit")
			}
		}
		s.client.Transport = &http.Transport{MaxConnsPerHost: workers, MaxIdleConnsPerHost: workers}
		rate := defaultTraceStarts
		if value := os.Getenv("TRACE_IMPORT_STARTS_PER_SECOND"); value != "" {
			rate, err = strconv.Atoi(value)
			if err != nil || rate < 1 || rate > maxTraceStarts {
				log.Fatal("invalid trace importer start limit")
			}
		}
		s.runImporter(ctx, workers, rate)
		return
	}
	s.sending = os.Args[1] == "send"
	if s.sending || os.Getenv("TRACE_DELTA_ENABLED") == "true" {
		// Never share content references across node credentials.
		if len(peers) != 1 {
			log.Fatal("trace deltas require a dedicated peer")
		}
		s.codec = make(chan struct{}, 2)
		s.large = make(chan struct{}, service.TraceEgressLargeSlots)
		if value := os.Getenv("TRACE_HISTORY_MIB"); value != "" {
			n, err := strconv.Atoi(value)
			if err != nil || n < defaultReceiverMiB || n > maxHistoryMiB || strconv.IntSize != 64 {
				log.Fatal("invalid trace history capacity")
			}
			s.historyMiB = n
		}
		if s.sending {
			// Only hashes are stored here. Leave headroom on the peer for
			// uploads that were committed but whose receipts are still in flight.
			s.cache = newDeltaCache(defaultSenderMiB << 20)
			s.cache.maxEntries = 48 << 10
			s.client = &http.Client{Transport: &http.Transport{MaxConnsPerHost: flights, MaxIdleConnsPerHost: flights}, Timeout: 47 * time.Second, CheckRedirect: s.client.CheckRedirect}
		} else {
			s.cache = newDeltaCache(max(defaultReceiverMiB, s.historyMiB) << 20)
			s.cache.maxEntries = max(deltaCacheEntries, s.historyMiB*128)
			if os.Getenv("TRACE_DELTA_PARTS") == "true" {
				s.parts = &deltaAssemblies{}
			}
		}
	}
	listen, err := strconv.ParseUint(os.Getenv("TRACE_RECEIVE_PORT"), 10, 16)
	if err != nil || listen == 0 || port == listen {
		log.Fatal("invalid loopback receive port")
	}
	srv := &http.Server{Addr: fmt.Sprintf("127.0.0.1:%d", listen), Handler: s, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 55 * time.Second, WriteTimeout: 110 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
	if !s.sending {
		srv.ConnContext = traceLinkContext
	}
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		<-ctx.Done()
		drain, done := context.WithTimeout(context.Background(), 110*time.Second)
		defer done()
		_ = srv.Shutdown(drain)
	}()
	if err := srv.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
		log.Fatal("trace receiver listener failed")
	}
	<-drained
}
