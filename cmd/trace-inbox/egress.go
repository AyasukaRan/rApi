package main

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"fmt"
	"io"
	"log"
	"net/http"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/service"
)

const largeDeltaBytes = 2 << 20

// Only digests already needed to acknowledge this batch are shared. A second
// upload always keeps its own signed body, nonce and receipt.
type pendingDelta struct {
	records   []deltaRecord
	done      chan struct{}
	cached    bool
	waitUntil time.Time
}

// Count newly transmitted chunks once, by byte size. Local duplicates and
// references to older batches cannot benefit from waiting for this receipt.
func (s *inbox) matchDeltaUpload(records []deltaRecord, wireBytes int) *pendingDelta {
	if len(s.uploads) == 0 || s.waiters >= 2 {
		return nil
	}
	missing := make(map[deltaDigest]int, len(records))
	total := 0
	for _, r := range records {
		if r.literal {
			missing[r.digest] = r.size
			total += r.size
		}
	}
	if total < largeDeltaBytes {
		return nil
	}
	var best *pendingDelta
	bestShared := 0
	for upload := range s.uploads {
		shared := 0
		for _, r := range upload.records {
			if r.literal {
				shared += missing[r.digest]
			}
		}
		if shared > bestShared {
			best, bestShared = upload, shared
		}
	}
	// Forwarded requests often include extra fields alongside the same large
	// attachment. Wait for the closest match only when it would avoid sending
	// at least two thirds of the missing data. Keep the tighter small-batch rule.
	if bestShared*10 >= total*9 || (wireBytes >= deltaSplitMin && bestShared*3 >= total*2) {
		return best
	}
	return nil
}

func (s *inbox) startDeltaUpload(ctx context.Context, records []deltaRecord, wireBytes int) (*pendingDelta, bool) {
	s.uploadMu.Lock()
	previous := s.matchDeltaUpload(records, wireBytes)
	if previous == nil {
		// A second copy of a large attachment can easily catch up with the
		// first one over a slow link. Allow 3 s per MiB on the wire.
		// Late followers share the leader's deadline and cannot extend it.
		wait := min(32*time.Second, time.Duration(wireBytes)*3*time.Second/(1<<20))
		upload := &pendingDelta{records: records, done: make(chan struct{}), waitUntil: time.Now().Add(wait)}
		if s.uploads == nil {
			s.uploads = make(map[*pendingDelta]struct{})
		}
		s.uploads[upload] = struct{}{}
		s.uploadMu.Unlock()
		return upload, false
	}
	s.waiters++
	s.uploadMu.Unlock()
	defer func() {
		s.uploadMu.Lock()
		s.waiters--
		s.uploadMu.Unlock()
	}()
	// Never wait on another waiter or restart the outer upload deadline.
	wait := time.Until(previous.waitUntil)
	if deadline, ok := ctx.Deadline(); ok {
		// Leave time to send independently when the first upload fails.
		wait = min(wait, time.Until(deadline)-16*time.Second)
	}
	select {
	case <-previous.done:
		return nil, previous.cached
	case <-time.After(wait):
	case <-ctx.Done():
	}
	return nil, false
}

// The local egress never creates an ACK. Only the original gateway-signed gzip
// is eligible to be persisted, and the primary's signed receipt goes back verbatim.
func (s *inbox) sendBatch(w http.ResponseWriter, r *http.Request, raw []byte, secret string, hasLargeSlot bool) {
	ctx, cancel := context.WithTimeout(r.Context(), 48*time.Second)
	defer cancel()
	node, stamp, nonce := r.Header.Get("X-Satellite-Node"), r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
	var encoded []byte
	var records []deltaRecord
	var upload *pendingDelta
	var originalWireBytes int
	var receiptWait time.Duration
	codec := r.Header.Get("X-Satellite-Trace-Codec")
	now := time.Now().Unix()
	format, cutoff := deltaMagic, 4096
	if now < s.deltaV2Until.Load() {
		format, cutoff = deltaMagicV2, 512
	}
	useDelta := len(raw) >= cutoff && (codec == "" || codec == service.TraceGzipCodec) && now >= s.deltaRetryAt.Load()
	for attempt := 0; useDelta && attempt < 2; attempt++ {
		select {
		case s.codec <- struct{}{}:
		case <-ctx.Done():
			return
		}
		plain, err := service.DecodeSatelliteSyncBody(raw, "gzip")
		// Large gzip bodies already hold a transfer slot. Include highly
		// compressed batches in the same limit without tying either encoder
		// to a WAN round trip or waiting for a slot with plaintext in memory.
		if len(plain) > service.TraceEgressSmallPlainLimit && !hasLargeSlot {
			select {
			case s.large <- struct{}{}:
				hasLargeSlot = true
				defer func() { <-s.large }()
			default:
				<-s.codec
				log.Print("oversize trace upload deferred")
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		if err == nil {
			if format == deltaMagicV2 {
				encoded, records, err = s.cache.encodeV2(plain)
			} else {
				encoded, records, err = s.cache.encode(plain)
			}
		}
		<-s.codec
		if err != nil || len(encoded) > queueBatchLimit || len(encoded) >= len(raw) {
			encoded = nil
			records = nil
		}
		if attempt != 0 || format != deltaMagicV2 || len(encoded) < largeDeltaBytes {
			break
		}
		var retry bool
		waitStarted := time.Now()
		upload, retry = s.startDeltaUpload(ctx, records, len(encoded))
		if upload != nil {
			defer func() {
				s.uploadMu.Lock()
				delete(s.uploads, upload)
				close(upload.done)
				s.uploadMu.Unlock()
			}()
			break
		}
		// The peer may have rolled back while this body was waiting.
		now = time.Now().Unix()
		if now >= s.deltaV2Until.Load() || now < s.deltaRetryAt.Load() {
			encoded, records = nil, nil
			break
		}
		if !retry {
			break
		}
		// Rebuild against the authenticated cache, never against pending data.
		originalWireBytes, receiptWait = len(encoded), time.Since(waitStarted)
		encoded, records = nil, nil
	}
	sent := 0
	for {
		body := encoded
		if body == nil {
			body = raw
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.target, bytes.NewReader(body))
		if err != nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		for _, key := range []string{"X-Satellite-Node", "X-Satellite-Time", "X-Satellite-Nonce", "X-Satellite-Authorization", "X-Satellite-Signature"} {
			req.Header.Set(key, r.Header.Get(key))
		}
		req.Header.Set("Accept-Encoding", "identity")
		if encoded != nil {
			req.Header.Set("X-Satellite-Inbox", "2")
			if codec != "" {
				req.Header.Set("X-Satellite-Trace-Codec", codec)
			}
			req.Header.Set("Content-Type", "application/octet-stream")
			req.Header.Set("X-Satellite-Delta-Signature", service.SatelliteSyncSignature(secret, "trace-delta-v1", node, stamp, nonce, encoded))
		} else {
			req.Header.Set("X-Satellite-Inbox", "1")
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("Content-Encoding", "gzip")
		}
		sent += len(body)
		var resp *http.Response
		split := encoded != nil && format == deltaMagicV2 && len(body) >= deltaSplitMin && len(body) <= deltaSplitMax &&
			time.Now().Unix() < s.partsUntil.Load()
		var splitStart time.Time
		if split {
			splitStart = time.Now()
			resp, err = s.sendDeltaParts(req, secret, body)
			if err != nil || resp.StatusCode != http.StatusOK {
				// A rollback or an interrupted upload cannot enable the
				// extension. Wait for another signed capability.
				s.partsUntil.Store(0)
				log.Printf("trace parts deferred wire_bytes=%d", len(body))
			}
		} else {
			resp, err = s.client.Do(req)
		}
		if err != nil {
			log.Printf("trace upload interrupted wire_bytes=%d", sent)
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		receipt, readErr := io.ReadAll(io.LimitReader(resp.Body, 1025))
		resp.Body.Close()
		// A receiver rolled back to TD01 rejects the newer frame with 400.
		legacyPeer := format == deltaMagicV2 && resp.StatusCode == http.StatusBadRequest
		if encoded != nil && (legacyPeer || resp.StatusCode == http.StatusPreconditionFailed || resp.StatusCode == http.StatusUnsupportedMediaType || resp.StatusCode == http.StatusUnauthorized) {
			// Missing reference, codec version mismatch or primary rollback. The
			// original request is retried at most once and uses the same nonce.
			// One missing reference can be repaired by a cold cache. A peer
			// running an incompatible encoder cannot be fixed by clearing it.
			reason := "incompatible"
			if resp.StatusCode == http.StatusPreconditionFailed && resp.Header.Get("X-Satellite-Delta-Miss") == "reference" {
				reason = "reference"
				s.cache.reset()
			} else if legacyPeer {
				s.deltaV2Until.Store(0)
			} else {
				s.deltaRetryAt.Store(time.Now().Add(time.Minute).Unix())
			}
			log.Printf("retrying original gzip status=%d reason=%s", resp.StatusCode, reason)
			encoded = nil
			continue
		}
		if resp.StatusCode != http.StatusOK {
			log.Printf("trace upload deferred status=%d", resp.StatusCode)
			w.WriteHeader(resp.StatusCode)
			return
		}
		sig := resp.Header.Get("X-Satellite-Signature")
		expected := service.SatelliteSyncSignature(secret, "trace-receipt", node, stamp, nonce, receipt)
		var ack traceReceipt
		if readErr != nil || len(receipt) > 1024 || !hmac.Equal([]byte(sig), []byte(expected)) || common.Unmarshal(receipt, &ack) != nil || ack.Version != 1 || ack.Stored != fmt.Sprintf("%x", sha256.Sum256(raw)) {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		until := time.Now().Add(5 * time.Minute).Unix()
		if ack.DeltaFormat == deltaMagicV2 && ack.DeltaParts {
			s.partsUntil.Store(until)
		} else {
			s.partsUntil.Store(0)
		}
		if ack.DeltaFormat == deltaMagicV2 {
			s.deltaV2Until.Store(until)
		} else {
			s.deltaV2Until.Store(0)
			ack.HistoryMiB = 0
		}
		if s.historyMiB != 0 {
			s.cache.setSenderHistory(s.historyMiB, ack.HistoryMiB)
		}
		if encoded != nil {
			s.cache.acknowledge(records)
			if upload != nil {
				upload.cached = ack.DeltaFormat == deltaMagicV2
			}
		} else {
			format = "gzip"
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Satellite-Signature", sig)
		_, _ = w.Write(receipt)
		if split {
			log.Printf("trace parts confirmed wire_bytes=%d elapsed_ms=%d", len(body), time.Since(splitStart).Milliseconds())
		}
		if encoded != nil && originalWireBytes > sent {
			log.Printf("trace delta reuse old_wire_bytes=%d new_wire_bytes=%d wait_ms=%d", originalWireBytes, sent, receiptWait.Milliseconds())
		}
		log.Printf("trace receipt gzip_bytes=%d wire_bytes=%d delta=%t format=%s", len(raw), sent, encoded != nil, format)
		return
	}
}
