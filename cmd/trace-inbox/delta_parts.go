package main

import (
	"bytes"
	"crypto/hmac"
	"errors"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/service"
	"golang.org/x/sync/errgroup"
)

// Split only the already encoded TD02 frame. The original gzip signature,
// the full delta signature, the upload deadline and the durable ACK are fixed.
const (
	deltaPartSize   = 2 << 20
	deltaSplitMin   = 8 << 20
	deltaSplitMax   = 32 << 20
	deltaPartHeader = "X-Satellite-Delta-Part"
	deltaPartProof  = "X-Satellite-Part-Signature"
)

type deltaAssembly struct {
	frame []byte
	seen  uint32
	timer *time.Timer
}

type deltaAssemblies struct {
	mu      sync.Mutex
	pending map[string]*deltaAssembly
}

func deltaPartSignature(secret string, h http.Header, body []byte) string {
	purpose := "trace-delta-part-v1/" + h.Get(deltaPartHeader) + "/" + h.Get("X-Satellite-Delta-Signature")
	return service.SatelliteSyncSignature(secret, purpose, h.Get("X-Satellite-Node"), h.Get("X-Satellite-Time"), h.Get("X-Satellite-Nonce"), body)
}

// A 202 only releases one transport connection. No part can seed the shared
// history or generate a receipt. Abandonment loses only this RAM copy.
func (a *deltaAssemblies) accept(secret string, h http.Header, data []byte) ([]byte, int) {
	part, length, ok := strings.Cut(h.Get(deltaPartHeader), "/")
	index, err := strconv.Atoi(part)
	total, lengthErr := strconv.Atoi(length)
	key := h.Get("X-Satellite-Delta-Signature")
	if !ok || err != nil || lengthErr != nil || index < 0 || total < deltaSplitMin || total > deltaSplitMax ||
		len(key) != 64 || index > (total-1)/deltaPartSize ||
		len(data) != min(deltaPartSize, total-index*deltaPartSize) {
		return nil, http.StatusBadRequest
	}
	if !hmac.Equal([]byte(h.Get(deltaPartProof)), []byte(deltaPartSignature(secret, h, data))) {
		return nil, http.StatusUnauthorized
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	b := a.pending[key]
	if b == nil {
		// At most two extra frames in RAM. Never evict an active transfer
		// to admit a new one or extend its lifetime on replays.
		if len(a.pending) >= service.TraceEgressLargeSlots {
			return nil, http.StatusServiceUnavailable
		}
		if a.pending == nil {
			a.pending = make(map[string]*deltaAssembly)
		}
		b = &deltaAssembly{frame: make([]byte, total)}
		a.pending[key] = b
		b.timer = time.AfterFunc(50*time.Second, func() {
			a.mu.Lock()
			defer a.mu.Unlock()
			if a.pending[key] == b {
				delete(a.pending, key)
			}
		})
	}
	if len(b.frame) != total || b.seen&(1<<index) != 0 {
		return nil, http.StatusConflict
	}
	copy(b.frame[index*deltaPartSize:], data)
	b.seen |= 1 << index
	count := (total + deltaPartSize - 1) / deltaPartSize
	if b.seen != (1<<count)-1 {
		return nil, http.StatusAccepted
	}
	b.timer.Stop()
	delete(a.pending, key)
	return b.frame, http.StatusOK
}

// All pieces share the same transport pool as normal uploads. Only the last
// piece to arrive can return a final HTTP response, regardless of its index.
func (s *inbox) sendDeltaParts(req *http.Request, secret string, data []byte) (*http.Response, error) {
	// Admission on the receiver counts incomplete frames, not HTTP calls.
	// An 8–16 MiB delta can use several connections without ever taking a
	// large-gzip slot. Wait locally within the original upload deadline.
	s.uploadMu.Lock()
	if s.splitSlots == nil {
		s.splitSlots = make(chan struct{}, service.TraceEgressLargeSlots)
	}
	s.uploadMu.Unlock()
	select {
	case s.splitSlots <- struct{}{}:
		defer func() { <-s.splitSlots }()
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}

	var g errgroup.Group
	var retried atomic.Bool
	// Reserve connections for ordinary traffic even on six-link senders.
	g.SetLimit(max(1, min(4, (cap(s.slots)-2)/service.TraceEgressLargeSlots)))
	replies := make([]*http.Response, (len(data)+deltaPartSize-1)/deltaPartSize)
	for i := range replies {
		g.Go(func() error {
			piece := data[i*deltaPartSize : min((i+1)*deltaPartSize, len(data))]
			part := req.Clone(req.Context())
			part.Body, part.GetBody = io.NopCloser(bytes.NewReader(piece)), nil
			part.ContentLength = int64(len(piece))
			part.Header.Set(deltaPartHeader, strconv.Itoa(i)+"/"+strconv.Itoa(len(data)))
			part.Header.Set(deltaPartProof, deltaPartSignature(secret, part.Header, piece))
			resp, err := s.client.Do(part)
			if err != nil {
				return err
			}
			// One retry for the entire frame, without renewing the nonce or
			// extending the deadline. Never retry a capacity or admission denial.
			if (resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusGatewayTimeout) &&
				part.Context().Err() == nil && retried.CompareAndSwap(false, true) {
				resp.Body.Close()
				log.Printf("trace part retry status=%d wire_bytes=%d", resp.StatusCode, len(piece))
				retry := part.Clone(part.Context())
				retry.Body = io.NopCloser(bytes.NewReader(piece))
				resp, err = s.client.Do(retry)
				if err != nil {
					return err
				}
			}
			if resp.StatusCode == http.StatusAccepted {
				resp.Body.Close()
				return nil
			}
			replies[i] = resp
			return nil
		})
	}
	err := g.Wait()
	var final *http.Response
	for _, resp := range replies {
		if resp == nil {
			continue
		}
		if final == nil {
			final = resp
			continue
		}
		resp.Body.Close()
		err = errors.New("conflicting trace part responses")
	}
	if final == nil {
		return nil, errors.New("missing final trace part response")
	}
	if err != nil {
		final.Body.Close()
		return nil, err
	}
	return final, nil
}
