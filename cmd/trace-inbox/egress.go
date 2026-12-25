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

// The local egress never creates an ACK. Only the original gateway-signed gzip
// is eligible to be persisted, and the primary's signed receipt goes back verbatim.
func (s *inbox) sendBatch(w http.ResponseWriter, r *http.Request, raw []byte, secret string, hasLargeSlot bool) {
	ctx, cancel := context.WithTimeout(r.Context(), 48*time.Second)
	defer cancel()
	node, stamp, nonce := r.Header.Get("X-Satellite-Node"), r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
	var encoded []byte
	var records []deltaRecord
	codec := r.Header.Get("X-Satellite-Trace-Codec")
	now := time.Now().Unix()
	format, cutoff := deltaMagic, 4096
	if now < s.deltaV2Until.Load() {
		format, cutoff = deltaMagicV2, 512
	}
	if len(raw) >= cutoff && (codec == "" || codec == service.TraceGzipCodec) && now >= s.deltaRetryAt.Load() {
		select {
		case s.codec <- struct{}{}:
		case <-ctx.Done():
			return
		}
		plain, err := service.DecodeSatelliteSyncBody(raw, "gzip")
		// Large gzip bodies already hold a transfer slot. Include highly
		// compressed batches in the same limit without tying either encoder
		// to a WAN round trip or waiting for a slot with plaintext in memory.
		if len(plain) > 24<<20 && !hasLargeSlot {
			select {
			case s.large <- struct{}{}:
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
		resp, err := s.client.Do(req)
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
		if ack.DeltaFormat == deltaMagicV2 {
			s.deltaV2Until.Store(time.Now().Add(5 * time.Minute).Unix())
		} else {
			s.deltaV2Until.Store(0)
		}
		if encoded != nil {
			s.cache.acknowledge(records)
		} else {
			format = "gzip"
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Satellite-Signature", sig)
		_, _ = w.Write(receipt)
		log.Printf("trace receipt gzip_bytes=%d wire_bytes=%d delta=%t format=%s", len(raw), sent, encoded != nil, format)
		return
	}
}
