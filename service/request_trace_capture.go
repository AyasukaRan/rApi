package service

import (
	"context"
	"fmt"
	"io"
	"math"
	"os"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"golang.org/x/sync/semaphore"
)

// Keep a small diagnostic preview in memory. Complete large payloads are
// spooled until the configured capture limit and consumed by the async writer.
const tracePreviewBytes = 1 << 20

// Only an explicitly memory-budgeted satellite with local trace storage
// may retain extra readers. Semaphores bound retained bytes, never allocate
// them up front. Do not infer available memory from host RAM in a container.
var traceCaptureScale = func() int64 {
	limit := debug.SetMemoryLimit(-1)
	if !common.IsSatellite() || os.Getenv("SATELLITE_TRACE_SPOOL_DIR") == "" ||
		strings.EqualFold(os.Getenv("SATELLITE_TRACE_SPOOL_ENABLED"), "false") || limit == math.MaxInt64 {
		return 1
	}
	return min(3, max(1, limit/(2<<30)))
}()

// Include captures still streaming and captures queued for persistence.
var requestTraceSpools traceSpoolTracker
var requestTraceSpoolBytes = semaphore.NewWeighted((32 << 20) * traceCaptureScale)

// Reuse full blocks without retaining more than 4 MiB of idle diagnostic data.
var requestTraceSpoolChunks = make(chan []byte, 64)

const traceSpoolChunkBytes = 64 << 10

// A streamed exchange can have two distinct long responses. All open
// spools share the same bounded queue budget.
var maxTraceSpools = 128 * int(traceCaptureScale)

type traceSpoolTracker struct {
	mu      sync.Mutex
	active  int
	drained chan struct{}
}

func (t *traceSpoolTracker) reserve() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.drained != nil || t.active >= maxTraceSpools {
		return false
	}
	t.active++
	return true
}

func (t *traceSpoolTracker) release() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.active--
	if t.drained != nil && t.active == 0 {
		close(t.drained)
	}
}

func (t *traceSpoolTracker) drain(ctx context.Context) error {
	t.mu.Lock()
	if t.drained == nil {
		t.drained = make(chan struct{})
		if t.active == 0 {
			close(t.drained)
		}
	}
	done := t.drained
	t.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type traceSpool struct {
	tracker                *traceSpoolTracker
	chunks                 chan []byte
	done, release, cleaned chan struct{}
	sealOnce, closeOnce    sync.Once
	failed                 atomic.Bool
	discard                atomic.Bool
	file                   *os.File
	filePath               string
	fileSize               int64
}

func (s *traceSpool) enqueue(p []byte) bool {
	for len(p) > 0 {
		n := min(len(p), traceSpoolChunkBytes)
		if s.failed.Load() || !requestTraceSpoolBytes.TryAcquire(int64(n)) {
			return false
		}
		var chunk []byte
		if n == traceSpoolChunkBytes {
			select {
			case chunk = <-requestTraceSpoolChunks:
			default:
			}
		}
		if chunk == nil {
			chunk = make([]byte, n)
		}
		copy(chunk, p[:n])
		select {
		case s.chunks <- chunk:
		default:
			if n == traceSpoolChunkBytes {
				select {
				case requestTraceSpoolChunks <- chunk:
				default:
				}
			}
			requestTraceSpoolBytes.Release(int64(n))
			return false
		}
		p = p[n:]
	}
	return true
}

func (s *traceSpool) seal() { s.sealOnce.Do(func() { close(s.chunks) }) }

func (s *traceSpool) close() {
	s.discard.Store(true)
	s.seal()
	s.closeOnce.Do(func() { close(s.release) })
}

// Only the spool worker performs file operations. Its bounded queue can shed
// diagnostic bytes without ever making a response wait for a slow disk.
func (s *traceSpool) run() {
	defer s.tracker.release()
	defer close(s.cleaned)
	var path string
	var file *os.File
	if s.discard.Load() || common.RequestBodyDiskPressure() {
		s.failed.Store(true)
	} else {
		var err error
		path, file, err = common.CreateDiskCacheFile(common.DiskCacheTypeBody)
		if err != nil {
			s.failed.Store(true)
		} else {
			s.filePath, s.file = path, file
			common.SetDiskCacheFileActive(path, true)
			common.IncrementDiskFiles(0)
		}
	}
	for chunk := range s.chunks {
		if !s.failed.Load() && !s.discard.Load() {
			n, err := file.Write(chunk)
			s.fileSize += int64(n)
			common.AddDiskCacheBytes(int64(n))
			if err != nil || n != len(chunk) {
				s.failed.Store(true)
			}
		}
		if len(chunk) == traceSpoolChunkBytes {
			select {
			case requestTraceSpoolChunks <- chunk:
			default:
			}
		}
		requestTraceSpoolBytes.Release(int64(len(chunk)))
	}
	close(s.done)
	<-s.release
	if file == nil {
		return
	}
	_ = file.Close()
	if err := os.Remove(path); err == nil || os.IsNotExist(err) {
		common.DecrementDiskFiles(s.fileSize)
	} else {
		common.SysError(fmt.Sprintf("failed to remove request trace temporary file: %v", err))
	}
	common.SetDiskCacheFileActive(path, false)
}

// Account for growing buffers while requests are still streaming as well as
// while waiting for a writer. A large body never draws on the small-body pool.
var (
	traceSmallBuffers      = semaphore.NewWeighted(96 << 20)
	traceLargeBuffers      = semaphore.NewWeighted((128 << 20) * traceCaptureScale)
	traceUpstreamInputs    = semaphore.NewWeighted((64 << 20) * traceCaptureScale)
	traceCompletedInputs   = semaphore.NewWeighted((32 << 20) * traceCaptureScale)
	traceEmergencyPreviews = make(chan struct{}, 4096) // at most 8 MiB of overloaded previews
)

type traceBufferReservation struct {
	pool *semaphore.Weighted
	size int
}

func traceBufferPool(size int) *semaphore.Weighted {
	if size <= traceSmallJobBytes {
		return traceSmallBuffers
	}
	return traceLargeBuffers
}

func (r *traceBufferReservation) grow(want, limit int) bool {
	old := r.size
	if want <= old {
		return true
	}
	next := min(limit, max(want, 2*old, 256))
	if want <= traceSmallJobBytes {
		next = min(next, traceSmallJobBytes)
	}
	pool := traceBufferPool(next)
	if pool == r.pool {
		if !pool.TryAcquire(int64(next - old)) {
			return false
		}
	} else {
		if !pool.TryAcquire(int64(next)) {
			return false
		}
		r.release()
	}
	*r = traceBufferReservation{pool: pool, size: next}
	return true
}

func (r *traceBufferReservation) release() {
	if r.size != 0 {
		r.pool.Release(int64(r.size))
		*r = traceBufferReservation{}
	}
}

type traceCaptureBuffer struct {
	preview   *traceBuffer
	memory    traceBufferReservation
	emergency bool
	degraded  bool
	limit     int64
	spool     *traceSpool
	failed    bool
}

func newTraceCaptureBuffer(limit int) *traceCaptureBuffer {
	limit = max(1024, min(limit, 32<<20))
	return &traceCaptureBuffer{preview: newTraceBuffer(min(limit, tracePreviewBytes)), limit: int64(limit)}
}

func (b *traceCaptureBuffer) Write(p []byte) {
	if len(p) == 0 {
		return
	}
	if common.RequestBodyDiskPressure() {
		b.degradeToEmergencyPreview()
	}
	total := b.preview.total + int64(len(p))
	limit := b.preview.headCap + b.preview.tailCap
	want := int(min(int64(limit), total))
	fullPreview := !b.degraded && b.memory.grow(want, limit)
	if total > b.limit {
		b.failed = true
		b.closeSpool()
	}
	// If preview memory is busy, spill early while the entire prefix is
	// still present. The queue is nonblocking; disk pressure never spills.
	if !b.failed && b.spool == nil && (total > tracePreviewBytes || !fullPreview && total > traceSmallJobBytes) {
		b.startSpool()
	}
	if fullPreview {
		b.preview.allocationLimit = b.memory.size
	} else if b.spool != nil && !b.failed {
		b.shrinkPreview()
	} else {
		b.degradeToEmergencyPreview()
	}
	b.preview.Write(p)
	if !b.failed && b.spool != nil && !b.spool.enqueue(p) {
		b.failed = true
		b.closeSpool()
	}
}

func (b *traceCaptureBuffer) startSpool() {
	if !requestTraceSpools.reserve() {
		b.failed = true
		return
	}
	b.spool = &traceSpool{
		tracker: &requestTraceSpools,
		chunks:  make(chan []byte, (32<<20)/traceSpoolChunkBytes),
		done:    make(chan struct{}), release: make(chan struct{}), cleaned: make(chan struct{}),
	}
	go b.spool.run()
	if !b.spool.enqueue(b.preview.head) || !b.spool.enqueue(b.preview.tail) {
		b.failed = true
		b.closeSpool()
	}
}

func (b *traceCaptureBuffer) degradeToEmergencyPreview() {
	b.failed = true
	b.closeSpool()
	b.shrinkPreview()
}

func (b *traceCaptureBuffer) shrinkPreview() {
	if b.degraded {
		return
	}
	b.degraded = true
	old := b.preview
	b.memory.release()
	size := 0
	select {
	case traceEmergencyPreviews <- struct{}{}:
		b.emergency = true
		size = min(2<<10, old.headCap+old.tailCap)
	default:
	}
	b.preview = &traceBuffer{headCap: size / 2, tailCap: size - size/2, allocationLimit: size}
	b.preview.Write(old.head)
	b.preview.Write(old.tail[old.tailStart:])
	b.preview.Write(old.tail[:old.tailStart])
	b.preview.total = old.total
}

func (b *traceCaptureBuffer) Payload() (string, int64, bool) {
	return b.payload(nil)
}

func (b *traceCaptureBuffer) payload(redactor *requestTraceCollector) (string, int64, bool) {
	body, size, truncated := b.preview.payload(redactor)
	return body, size, truncated || b.failed || (b.spool != nil && b.spool.failed.Load())
}

// CompletePayload must only run after capture finishes. A disk error or an
// over-limit body leaves the head/tail preview available, never a false claim
// that a partial payload is complete.
func (b *traceCaptureBuffer) CompletePayload() (string, bool) {
	if common.RequestBodyDiskPressure() {
		b.degradeToEmergencyPreview()
	}
	if b.failed {
		return "", false
	}
	if b.spool == nil {
		body, _, truncated := b.preview.Payload()
		return body, !truncated
	}
	b.spool.seal()
	<-b.spool.done
	if b.spool.failed.Load() {
		b.failed = true
		return "", false
	}
	if _, err := b.spool.file.Seek(0, io.SeekStart); err != nil {
		return "", false
	}
	data, err := io.ReadAll(io.LimitReader(b.spool.file, b.limit+1))
	if err != nil || int64(len(data)) != b.preview.total {
		return "", false
	}
	return normalizeTraceText(string(data)), true
}

func (b *traceCaptureBuffer) Close() {
	b.closeSpool()
	b.preview.head, b.preview.tail = nil, nil
	b.memory.release()
	if b.emergency {
		<-traceEmergencyPreviews
		b.emergency = false
	}
}

func (b *traceCaptureBuffer) closeSpool() {
	if b.spool != nil {
		b.spool.close()
		b.spool = nil
	}
}

func normalizeTraceText(payload string) string {
	payload = strings.ToValidUTF8(payload, "\uFFFD")
	return strings.ReplaceAll(payload, "\x00", "\uFFFD")
}
