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
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/service"
)

type inbox struct {
	q            *diskQueue
	peers        map[string]string
	target       string
	client       *http.Client
	slots        chan struct{}
	large        chan struct{}
	sending      bool
	cache        *deltaCache
	codec        chan struct{}
	deltaRetryAt atomic.Int64
}

func (s *inbox) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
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
	auth := service.SatelliteSyncSignature(secret, purpose, node, stamp, nonce, nil)
	if !hmac.Equal([]byte(auth), []byte(r.Header.Get("X-Satellite-Authorization"))) {
		w.WriteHeader(http.StatusUnauthorized)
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
		smallLimit = 16 << 20
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, int64(smallLimit)+1))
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
		buf := bytes.NewBuffer(raw)
		_, err = buf.ReadFrom(r.Body)
		raw = buf.Bytes()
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
		s.sendBatch(w, r, raw, secret)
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
		log.Printf("trace storage unavailable capacity=%t", errors.Is(err, errQueueFull))
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	if mode == "2" {
		s.cache.remember(plain)
	}
	receipt, err := common.Marshal(struct {
		Version int    `json:"version"`
		Digest  string `json:"stored_sha256"`
	}{1, fmt.Sprintf("%x", sha256.Sum256(raw))})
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

func (s *inbox) importBatch(ctx context.Context, b *diskBatch) (int, error) {
	secret := s.peers[b.Node]
	if len(secret) < 32 {
		return 0, errors.New("unrecognized node")
	}
	plain, err := service.DecodeSatelliteSyncBody(b.Raw, "gzip")
	if err != nil {
		return 0, errors.New("invalid stored gzip")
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
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.target, bytes.NewReader(b.Raw))
	if err != nil {
		return 0, errors.New("invalid import target")
	}
	var random [24]byte
	if _, err := rand.Read(random[:]); err != nil {
		return 0, errors.New("nonce unavailable")
	}
	nonce, stamp := hex.EncodeToString(random[:]), strconv.FormatInt(time.Now().Unix(), 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Accept-Encoding", "identity")
	req.Header.Set("X-Satellite-Node", b.Node)
	req.Header.Set("X-Satellite-Time", stamp)
	req.Header.Set("X-Satellite-Nonce", nonce)
	req.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", b.Node, stamp, nonce, nil))
	req.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", b.Node, stamp, nonce, plain))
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
	expected := service.SatelliteSyncSignature(secret, "response", b.Node, stamp, nonce, body)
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

func (s *inbox) runImporter(ctx context.Context) {
	var report time.Time
	for ctx.Err() == nil {
		if time.Now().After(report) {
			files, size, oldest, err := s.q.backlog()
			log.Printf("backlog batches=%d bytes=%d oldest_unix=%d scan_ok=%t", files, size, oldest, err == nil)
			report = time.Now().Add(30 * time.Second)
		}
		b, err := s.q.next(ctx)
		delay := 300 * time.Millisecond
		if err != nil {
			log.Print("trace inbox read failed")
			delay = time.Second
		} else if b != nil {
			started := time.Now()
			n, err := s.importBatch(ctx, b)
			if err == nil {
				if s.q.complete(ctx, b.ID) == nil {
					log.Printf("imported events=%d duration_ms=%d", n, time.Since(started).Milliseconds())
					continue
				}
				log.Print("trace inbox completion deferred")
			} else if ctx.Err() == nil {
				log.Printf("retrying retained trace batch: %v", err)
				if s.q.deferBatch(ctx, b.ID, 30*time.Second) != nil {
					log.Print("trace retry scheduling failed")
				}
			}
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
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
		q, err = newDiskQueue("/queue", 48<<30, 65536)
		if err != nil {
			log.Fatal("trace inbox storage unavailable")
		}
	}
	port, err := strconv.ParseUint(os.Getenv(targetKey), 10, 16)
	if err != nil || port == 0 {
		log.Fatal("invalid loopback target port")
	}
	s := &inbox{q: q, peers: peers, slots: make(chan struct{}, 6), large: make(chan struct{}, 1), target: fmt.Sprintf("http://127.0.0.1:%d%s", port, service.SatelliteSyncPath),
		client: &http.Client{Transport: &http.Transport{MaxConnsPerHost: 2}, Timeout: 90 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if os.Args[1] == "import" {
		s.runImporter(ctx)
		return
	}
	s.sending = os.Args[1] == "send"
	if s.sending || os.Getenv("TRACE_DELTA_ENABLED") == "true" {
		// Never share content references across node credentials.
		if len(peers) != 1 {
			log.Fatal("trace deltas require a dedicated peer")
		}
		s.codec = make(chan struct{}, 2)
		s.large = make(chan struct{}, 2)
		if s.sending {
			s.cache = newDeltaCache(192 << 20)
			s.client = &http.Client{Transport: &http.Transport{MaxConnsPerHost: 6, MaxIdleConnsPerHost: 6}, Timeout: 47 * time.Second, CheckRedirect: s.client.CheckRedirect}
		} else {
			s.cache = newDeltaCache(480 << 20)
		}
	}
	listen, err := strconv.ParseUint(os.Getenv("TRACE_RECEIVE_PORT"), 10, 16)
	if err != nil || listen == 0 || port == listen {
		log.Fatal("invalid loopback receive port")
	}
	srv := &http.Server{Addr: fmt.Sprintf("127.0.0.1:%d", listen), Handler: s, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 55 * time.Second, WriteTimeout: 110 * time.Second, IdleTimeout: 60 * time.Second, MaxHeaderBytes: 16 << 10}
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
