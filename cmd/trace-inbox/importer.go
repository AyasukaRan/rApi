package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log"
	"time"

	"github.com/QuantumNous/new-api/service"
)

const (
	maxImportWorkers   = 12
	parallelBatchLimit = 12 << 20
)

type importResult struct {
	duration time.Duration
	failed   bool
}

// The dispatcher alone owns scheduling state. Workers hold a file claim until
// an exact signed receipt or a durable retry delay, never the directory lock.
type importWindow struct {
	control           importControl
	active            int
	done              chan importResult
	serialUntil, next time.Time
}

func (w *importWindow) observe(r importResult) {
	w.active--
	w.control.observe(r)
	if r.failed || r.duration >= 3*time.Second {
		w.serialUntil = time.Now().Add(30 * time.Second)
	}
	if r.failed {
		w.next = time.Now().Add(time.Second)
	}
}

func (w *importWindow) waitBelow(limit int) {
	for w.active >= limit || w.active > 0 && time.Now().Before(w.serialUntil) {
		w.observe(<-w.done)
	}
}

// Check the actual expanded size, including concatenated gzip members. A
// large envelope can still use the full protocol limit, but only on its own.
func (w *importWindow) expand(raw []byte) ([]byte, error) {
	if len(raw) > parallelBatchLimit {
		w.waitBelow(1)
	}
	r, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	defer r.Close()
	var plain bytes.Buffer
	plain.Grow(min(4*len(raw), parallelBatchLimit))
	if _, err := plain.ReadFrom(io.LimitReader(r, parallelBatchLimit+1)); err != nil {
		return nil, err
	}
	if plain.Len() > parallelBatchLimit {
		w.waitBelow(1)
		if _, err := plain.ReadFrom(io.LimitReader(r, service.SatelliteSyncBodyLimit+1-int64(plain.Len()))); err != nil {
			return nil, err
		}
		if int64(plain.Len()) > service.SatelliteSyncBodyLimit {
			return nil, service.ErrSatelliteSyncBodyTooLarge
		}
	}
	return plain.Bytes(), nil
}

func (s *inbox) retryImport(ctx context.Context, b *batchClaim, err error) {
	log.Printf("retrying retained trace batch: %v", err)
	if s.q.deferBatch(ctx, b.ID, 30*time.Second) != nil {
		log.Print("trace retry scheduling failed")
	}
}

func (s *inbox) runImporter(ctx context.Context, workers int) {
	control := newImportControl(workers)
	w := &importWindow{control: control, done: make(chan importResult, control.ceiling)}
	defer w.waitBelow(1)
	var report time.Time
	for ctx.Err() == nil {
		w.waitBelow(w.control.limit)
		if time.Now().After(report) {
			files, size, oldest, err := s.q.backlog()
			log.Printf("backlog batches=%d bytes=%d oldest_unix=%d scan_ok=%t workers=%d active=%d limit=%d post_avg_ms=%d cpu_pressure=%t memory_pressure=%t", files, size, oldest, err == nil, workers, w.active, w.control.limit, w.control.latency.Milliseconds(), w.control.load.busy, w.control.load.memoryHigh)
			report = time.Now().Add(30 * time.Second)
		}
		select {
		case <-ctx.Done():
			return
		case result := <-w.done:
			w.observe(result)
			continue
		case <-time.After(time.Until(w.next)):
		}
		started := time.Now()
		b, err := s.q.claim(ctx)
		if err != nil {
			if ctx.Err() == nil {
				log.Print("trace inbox read failed")
			}
			w.next = time.Now().Add(time.Second)
			continue
		}
		if b == nil {
			w.next = time.Now().Add(300 * time.Millisecond)
			continue
		}
		if started.Sub(w.control.since) >= 5*time.Second {
			w.control.adjust(started, b.ready, sampleHostLoad(w.control.load))
		}
		w.waitBelow(min(b.ready, w.control.limit))
		err = b.read(ctx)
		readAt := time.Now()
		var plain []byte
		if err == nil {
			plain, err = w.expand(b.Raw)
		}
		b.Raw = nil
		if ctx.Err() != nil || time.Now().Before(w.next) {
			b.file.Close()
			continue
		}
		if err != nil {
			s.retryImport(ctx, b, errors.New("invalid stored trace batch"))
			b.file.Close()
			w.next = time.Now().Add(time.Second)
			continue
		}
		w.active++
		postAt := time.Now()
		w.next = w.control.started(postAt)
		go func() {
			// Stop accepting new work on shutdown, but finish issued imports.
			work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Second)
			defer cancel()
			n, err := s.importBatch(work, b.Node, plain)
			posted := time.Now()
			if err != nil {
				s.retryImport(work, b, err)
			} else if err = s.q.complete(work, b.ID); err != nil {
				log.Print("trace inbox completion deferred")
			} else {
				log.Printf("imported events=%d duration_ms=%d read_ms=%d decode_ms=%d post_ms=%d complete_ms=%d plain_bytes=%d", n,
					time.Since(started).Milliseconds(), readAt.Sub(started).Milliseconds(), postAt.Sub(readAt).Milliseconds(),
					posted.Sub(postAt).Milliseconds(), time.Since(posted).Milliseconds(), len(plain))
			}
			b.file.Close()
			w.done <- importResult{duration: posted.Sub(postAt), failed: err != nil}
		}()
		if len(plain) > parallelBatchLimit {
			w.waitBelow(1)
		}
	}
}
