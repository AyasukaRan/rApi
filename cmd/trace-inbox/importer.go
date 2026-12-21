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
	maxImportWorkers = 12
	// Large individual envelopes still drain the window, but ordinary
	// multi-MiB traces can overlap within a single protocol-sized budget.
	parallelBatchLimit = 32 << 20
)

type importResult struct {
	plainBytes int64
	duration   time.Duration
	failed     bool
}

// The dispatcher alone owns scheduling state. Workers hold a file claim until
// an exact signed receipt or a durable retry delay, never the directory lock.
type importWindow struct {
	control           importControl
	active            int
	inflightBytes     int64
	done              chan importResult
	serialUntil, next time.Time
}

func (w *importWindow) observe(r importResult) {
	w.active--
	w.inflightBytes -= r.plainBytes
	w.control.observe(r)
	if w.control.stalled(r) {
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

// Only two small batches are prepared ahead of the dispatcher. Their file
// locks stay held, but neither a read nor inflation uses the directory lock.
const importPrefetch = 2

var errExclusiveImport = errors.New("trace import needs exclusive expansion")

type preparedImport struct {
	*batchClaim
	prepared                 chan struct{}
	start, readAt, decodedAt time.Time
	reader                   *gzip.Reader
	plain                    bytes.Buffer
	err                      error
}

// The gzip trailer is untrusted and may only describe the last member.
// Pause at the actual expansion limit, retaining the reader so a large
// envelope can resume without rereading the file or inflating it twice.
func (p *preparedImport) prepare(ctx context.Context, limit int64) {
	if p.reader == nil {
		p.err = p.read(ctx, limit)
		p.readAt = time.Now()
		if p.err != nil {
			return
		}
		p.reader, p.err = gzip.NewReader(bytes.NewReader(p.Raw))
		size := len(p.Raw)
		p.Raw = nil
		if p.err != nil {
			return
		}
		p.plain.Grow(min(4*size, parallelBatchLimit))
	}
	_, p.err = p.plain.ReadFrom(io.LimitReader(p.reader, limit+1-int64(p.plain.Len())))
	p.decodedAt = time.Now()
	if p.err == nil && int64(p.plain.Len()) > limit {
		if limit < service.SatelliteSyncBodyLimit {
			p.err = errExclusiveImport
			return
		}
		p.err = service.ErrSatelliteSyncBodyTooLarge
	}
	p.reader.Close()
	p.reader = nil
}

func (p *preparedImport) close() {
	if p.reader != nil {
		p.reader.Close()
	}
	p.file.Close()
}

func (w *importWindow) awaitPreparation(ctx context.Context, p *preparedImport) {
	<-p.prepared
	if errors.Is(p.err, errExclusiveImport) {
		w.waitBelow(1)
		if ctx.Err() == nil {
			p.prepare(ctx, service.SatelliteSyncBodyLimit)
		}
	}
}

// Observe receipts during the pacing interval. A failed or slow receipt
// can postpone the next post even if its bytes have already been decoded.
func (w *importWindow) awaitStart(ctx context.Context, ready int, size int64) bool {
	for ctx.Err() == nil {
		w.waitBelow(min(ready, w.control.limit))
		if w.active > 0 && w.inflightBytes+size > service.SatelliteSyncBodyLimit {
			w.observe(<-w.done)
			continue
		}
		select {
		case result := <-w.done:
			w.observe(result)
			continue
		default:
		}
		if !time.Now().Before(w.next) {
			return ctx.Err() == nil
		}
		select {
		case <-ctx.Done():
			return false
		case result := <-w.done:
			w.observe(result)
		case <-time.After(time.Until(w.next)):
		}
	}
	return false
}

func (s *inbox) retryImport(ctx context.Context, b *batchClaim, err error) {
	log.Printf("retrying retained trace batch: %v", err)
	if s.q.deferBatch(ctx, b.ID, 30*time.Second) != nil {
		log.Print("trace retry scheduling failed")
	}
}

func (s *inbox) runImporter(ctx context.Context, workers, startsPerSecond int) {
	control := newImportControl(workers, startsPerSecond)
	w := &importWindow{control: control, done: make(chan importResult, control.ceiling)}
	var pending []*preparedImport
	defer func() {
		// Unsent preparations are still durable and may be reclaimed immediately.
		for _, p := range pending {
			<-p.prepared
			p.close()
		}
		w.waitBelow(1)
	}()
	var report, pollAt time.Time
	for ctx.Err() == nil {
		w.waitBelow(w.control.limit)
		if time.Now().After(report) {
			files, size, oldest, err := s.q.backlog()
			log.Printf("backlog batches=%d bytes=%d oldest_unix=%d scan_ok=%t workers=%d active=%d limit=%d post_avg_ms=%d cpu_pressure=%t memory_pressure=%t starts_per_second=%d inflight_bytes=%d", files, size, oldest, err == nil, workers, w.active, w.control.limit, w.control.latency.Milliseconds(), w.control.load.busy, w.control.load.memoryHigh, startsPerSecond, w.inflightBytes)
			report = time.Now().Add(30 * time.Second)
		}
		for len(pending) < min(importPrefetch, w.control.limit) && len(pending)+w.active < control.ceiling && !time.Now().Before(pollAt) {
			started := time.Now()
			b, err := s.q.claim(ctx)
			if err != nil {
				if ctx.Err() == nil {
					log.Print("trace inbox read failed")
				}
				pollAt = time.Now().Add(time.Second)
				break
			}
			if b == nil {
				pollAt = time.Now().Add(300 * time.Millisecond)
				break
			}
			if started.Sub(w.control.since) >= 5*time.Second {
				w.control.adjust(started, b.ready, sampleHostLoad(w.control.load))
			}
			p := &preparedImport{batchClaim: b, start: started, prepared: make(chan struct{})}
			pending = append(pending, p)
			go func() {
				defer close(p.prepared)
				p.prepare(ctx, parallelBatchLimit)
			}()
		}
		if len(pending) == 0 {
			select {
			case <-ctx.Done():
				return
			case r := <-w.done:
				w.observe(r)
			case <-time.After(time.Until(pollAt)):
			}
			continue
		}
		// Dispatch in claim order, even if a subsequent read finishes first.
		p := pending[0]
		w.awaitPreparation(ctx, p)
		size := int64(p.plain.Len())
		if !w.awaitStart(ctx, p.ready, size) {
			return
		}
		pending[0] = nil
		pending = pending[1:]
		if p.err != nil {
			s.progress.record(0, p.err)
			s.retryImport(ctx, p.batchClaim, errors.New("invalid stored trace batch"))
			p.close()
			w.next = time.Now().Add(time.Second)
			continue
		}
		w.active++
		w.inflightBytes += size
		postAt := time.Now()
		w.next = w.control.started(postAt)
		go func() {
			// Stop accepting new work on shutdown, but finish issued imports.
			work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 100*time.Second)
			defer cancel()
			n, err := s.importBatch(work, p.Node, p.plain.Bytes())
			posted := time.Now()
			if err != nil {
				s.retryImport(work, p.batchClaim, err)
			} else if err = s.q.complete(work, p.ID); err != nil {
				log.Print("trace inbox completion deferred")
			} else {
				log.Printf("imported events=%d duration_ms=%d read_ms=%d decode_ms=%d post_ms=%d complete_ms=%d plain_bytes=%d wait_ms=%d", n,
					time.Since(p.start).Milliseconds(), p.readAt.Sub(p.start).Milliseconds(), p.decodedAt.Sub(p.readAt).Milliseconds(), posted.Sub(postAt).Milliseconds(), time.Since(posted).Milliseconds(), p.plain.Len(), postAt.Sub(p.decodedAt).Milliseconds())
			}
			s.progress.record(n, err)
			p.close()
			w.done <- importResult{plainBytes: size, duration: posted.Sub(postAt), failed: err != nil}
		}()
		if size > parallelBatchLimit {
			w.waitBelow(1)
		}
	}
}
