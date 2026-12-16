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
func (s *inbox) sendBatch(w http.ResponseWriter, r *http.Request, raw []byte, secret string) {
	ctx, cancel := context.WithTimeout(r.Context(), 48*time.Second)
	defer cancel()
	node, stamp, nonce := r.Header.Get("X-Satellite-Node"), r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
	var encoded []byte
	var records []deltaRecord
	codec := r.Header.Get("X-Satellite-Trace-Codec")
	if len(raw) >= 4096 && (codec == "" || codec == service.TraceGzipCodec) && time.Now().Unix() >= s.deltaRetryAt.Load() {
		select {
		case s.codec <- struct{}{}:
		case <-ctx.Done():
			return
		}
		plain, err := service.DecodeSatelliteSyncBody(raw, "gzip")
		if err == nil {
			encoded, records, err = s.cache.encode(plain)
		}
		// Keep the large-upload limit even though the plaintext can now
		// be collected before waiting for the remote receipt.
		if len(plain) > 24<<20 {
			defer func() { <-s.codec }()
		} else {
			<-s.codec
		}
		if err != nil || len(encoded) > min(queueBatchLimit, len(raw)+len(raw)/32) {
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
		if encoded != nil && (resp.StatusCode == http.StatusPreconditionFailed || resp.StatusCode == http.StatusUnsupportedMediaType || resp.StatusCode == http.StatusUnauthorized) {
			// Missing reference, codec version mismatch or primary rollback. The
			// original request is retried at most once and uses the same nonce.
			// One missing reference can be repaired by a cold cache. A peer
			// running an incompatible encoder cannot be fixed by clearing it.
			reason := "incompatible"
			if resp.StatusCode == http.StatusPreconditionFailed && resp.Header.Get("X-Satellite-Delta-Miss") == "reference" {
				reason = "reference"
				s.cache.reset()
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
		var ack struct {
			Version int    `json:"version"`
			Stored  string `json:"stored_sha256"`
		}
		if readErr != nil || len(receipt) > 1024 || !hmac.Equal([]byte(sig), []byte(expected)) || common.Unmarshal(receipt, &ack) != nil || ack.Version != 1 || ack.Stored != fmt.Sprintf("%x", sha256.Sum256(raw)) {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		if encoded != nil {
			s.cache.acknowledge(records)
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("X-Satellite-Signature", sig)
		_, _ = w.Write(receipt)
		log.Printf("trace receipt gzip_bytes=%d wire_bytes=%d delta=%t", len(raw), sent, encoded != nil)
		return
	}
}
