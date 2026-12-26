package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/sha3"
	"encoding/base64"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/klauspost/compress/zstd"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func testQueueGzip(t *testing.T) []byte {
	t.Helper()
	var body bytes.Buffer
	gz := gzip.NewWriter(&body)
	_, err := gz.Write([]byte(`{"version":1,"mode":"traces"}`))
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	return body.Bytes()
}

// Inspect a queued file without reserving it across assertions.
func (q *diskQueue) next(ctx context.Context) (*diskBatch, error) {
	b, err := q.claim(ctx)
	if err != nil || b == nil {
		return nil, err
	}
	defer b.file.Close()
	if err := b.read(ctx, queueBatchLimit); err != nil {
		return nil, err
	}
	return &b.diskBatch, nil
}

func TestDiskQueueRestartAndReplay(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		dir := filepath.Join(t.TempDir(), "spool")
		raw := testQueueGzip(t)
		nonce := strings.Repeat("ab", 24)
		receiver, err := newDiskQueue(dir, 4096, 2)
		require.NoError(t, err)
		id, err := receiver.enqueue(ctx, "node-a", nonce, raw)
		require.NoError(t, err)
		_, err = receiver.enqueue(ctx, "node-a", strings.ToUpper(nonce), raw)
		assert.ErrorIs(t, err, errQueueReplay)
		other, err := receiver.enqueue(ctx, "node-b", nonce, raw)
		require.NoError(t, err)
		files, size, oldest, err := receiver.backlog()
		require.NoError(t, err)
		assert.Equal(t, 2, files)
		assert.Equal(t, int64(len(raw)*2), size)
		assert.Equal(t, time.Now().Unix(), oldest)

		// A process dies during the next write, before publishing or returning an ACK.
		require.NoError(t, os.WriteFile(filepath.Join(dir, ".partial"), raw[:10], 0600))
		importer, err := newDiskQueue(dir, 4096, 2)
		require.NoError(t, err)
		require.NoFileExists(t, filepath.Join(dir, ".partial"))
		for range 2 {
			batch, err := importer.next(ctx)
			require.NoError(t, err)
			assert.Equal(t, &diskBatch{ID: id, Node: "node-a", Raw: raw}, batch)
		}
		require.NoError(t, importer.deferBatch(ctx, id, 10*time.Second))
		batch, err := importer.next(ctx)
		require.NoError(t, err)
		require.Equal(t, &diskBatch{ID: other, Node: "node-b", Raw: raw}, batch)
		// A crash after the marker sync and before unlink must still be recoverable.
		require.NoError(t, os.WriteFile(filepath.Join(dir, other+".ack"), nil, 0600))
		require.NoError(t, importer.complete(ctx, other))
		batch, err = importer.next(ctx)
		require.NoError(t, err)
		assert.Nil(t, batch)
		files, size, _, err = receiver.backlog()
		require.NoError(t, err)
		assert.Equal(t, 1, files)
		assert.Equal(t, int64(len(raw)), size)
		time.Sleep(10 * time.Second) // synctest advances its virtual clock.
		batch, err = importer.next(ctx)
		require.NoError(t, err)
		require.Equal(t, &diskBatch{ID: id, Node: "node-a", Raw: raw}, batch)
		require.NoError(t, importer.complete(ctx, id))

		restarted, err := newDiskQueue(dir, 4096, 2)
		require.NoError(t, err)
		time.Sleep(189 * time.Second)
		_, err = restarted.enqueue(ctx, "node-a", nonce, raw)
		assert.ErrorIs(t, err, errQueueReplay)
		time.Sleep(2 * time.Second)
		_, err = restarted.enqueue(ctx, "node-a", nonce, raw)
		require.NoError(t, err)
		entries, err := os.ReadDir(dir)
		require.NoError(t, err)
		assert.Len(t, entries, 1)
	})
}

func TestDiskQueueLimitsAndCorruption(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	raw := testQueueGzip(t)
	nonce := strings.Repeat("01", 24)
	q, err := newDiskQueue(dir, int64(len(raw)), 2)
	require.NoError(t, err)
	_, err = q.enqueue(ctx, "../outside", nonce, raw)
	assert.Error(t, err)
	_, err = q.enqueue(ctx, "node", nonce, []byte("invalid"))
	assert.Error(t, err)
	id, err := q.enqueue(ctx, "node", nonce, raw)
	require.NoError(t, err)
	_, err = q.enqueue(ctx, "other", nonce, raw)
	assert.ErrorIs(t, err, errQueueFull)
	other, err := newDiskQueue(dir, 4096, 1)
	require.NoError(t, err)
	_, err = other.enqueue(ctx, "other", nonce, raw)
	assert.ErrorIs(t, err, errQueueFull)

	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, other.complete(cancelled, id), context.Canceled)
	assert.Error(t, other.complete(ctx, "../"+id))
	raw[len(raw)-1] ^= 1
	require.NoError(t, os.WriteFile(filepath.Join(dir, id+".gz"), raw, 0600))
	batch, err := q.next(ctx)
	assert.Error(t, err)
	assert.Nil(t, batch)
	files, size, _, err := q.backlog()
	require.NoError(t, err)
	assert.Equal(t, 1, files)
	assert.Equal(t, int64(len(raw)), size)
}

func TestDiskQueueConcurrentReplay(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()
	raw := testQueueGzip(t)
	nonce := strings.Repeat("ab", 24)
	first, err := newDiskQueue(dir, 4096, 2)
	require.NoError(t, err)
	second, err := newDiskQueue(dir, 4096, 2)
	require.NoError(t, err)

	var wg sync.WaitGroup
	var results [2]error
	for i, q := range []*diskQueue{first, second} {
		wg.Go(func() {
			_, results[i] = q.enqueue(ctx, "node", nonce, raw)
		})
	}
	wg.Wait()
	assert.ElementsMatch(t, []error{nil, errQueueReplay}, results[:])
	batch, err := first.next(ctx)
	require.NoError(t, err)
	require.NotNil(t, batch)
	info, err := os.Stat(filepath.Join(dir, batch.ID+".gz"))
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
	assert.NotContains(t, batch.ID, nonce)
	files, size, _, err := second.backlog()
	require.NoError(t, err)
	assert.Equal(t, 1, files)
	assert.Equal(t, int64(len(raw)), size)
}

const testInboxSecret = "synthetic-inbox-secret-for-tests-only"

func testInboxRequest(raw []byte, nonce string, now int64) *http.Request {
	req := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, bytes.NewReader(raw))
	stamp := strconv.FormatInt(now, 10)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-Satellite-Inbox", "1")
	req.Header.Set("X-Satellite-Node", "node")
	req.Header.Set("X-Satellite-Time", stamp)
	req.Header.Set("X-Satellite-Nonce", nonce)
	req.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(testInboxSecret, "trace-admission", "node", stamp, nonce, nil))
	req.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(testInboxSecret, "trace-gzip", "node", stamp, nonce, raw))
	return req
}

func TestTraceLinkRetiresAfterCompleteReceipt(t *testing.T) {
	q, err := newDiskQueue(t.TempDir(), 64<<10, 4)
	require.NoError(t, err)
	defer q.Close()
	receiver := &inbox{q: q, peers: map[string]string{"node": testInboxSecret}, slots: make(chan struct{}, 1)}
	var connections, requests atomic.Int32
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 2 {
			// Advance the age of a busy connection without delaying the request.
			ctx := context.WithValue(r.Context(), traceLinkOpened{}, time.Now().Add(-3*time.Minute))
			r = r.WithContext(ctx)
		}
		receiver.ServeHTTP(w, r)
	}))
	server.Config.ConnContext = func(ctx context.Context, conn net.Conn) context.Context {
		connections.Add(1)
		return traceLinkContext(ctx, conn)
	}
	server.Start()
	defer server.Close()
	raw := testQueueGzip(t)
	for i, wantClose := range []bool{false, true, false} {
		nonce := fmt.Sprintf("%048x", i+1)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL+service.SatelliteSyncPath, bytes.NewReader(raw))
		require.NoError(t, err)
		req.Header = testInboxRequest(raw, nonce, time.Now().Unix()).Header
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		body, err := io.ReadAll(resp.Body)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, wantClose, resp.Close)
		assert.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "trace-receipt", "node", req.Header.Get("X-Satellite-Time"), nonce, body), resp.Header.Get("X-Satellite-Signature"))
		files, _, _, err := q.backlog()
		require.NoError(t, err)
		assert.Equal(t, i+1, files)
	}
	assert.EqualValues(t, 2, connections.Load())
}

func TestInboxDurableReceipt(t *testing.T) {
	dir := t.TempDir()
	q, err := newDiskQueue(dir, 4096, 1)
	require.NoError(t, err)
	// No importer is running. JSON interpretation belongs to the worker.
	s := &inbox{q: q, peers: map[string]string{"node": testInboxSecret}, slots: make(chan struct{}, 1)}
	raw, err := service.EncodeSatelliteSyncBody([]byte("invalid JSON"))
	require.NoError(t, err)
	badCRC := bytes.Clone(raw)
	badCRC[len(raw)-8] ^= 1
	var oversized bytes.Buffer
	gz, err := gzip.NewWriterLevel(&oversized, gzip.BestSpeed)
	require.NoError(t, err)
	chunk := make([]byte, 1<<20)
	for range service.SatelliteSyncBodyLimit >> 20 {
		_, err = gz.Write(chunk)
		require.NoError(t, err)
	}
	_, err = gz.Write([]byte{1})
	require.NoError(t, err)
	require.NoError(t, gz.Close())

	now, nonce := time.Now().Unix(), strings.Repeat("cd", 24)
	for _, tc := range []struct {
		name      string
		body      []byte
		when      int64
		badHeader string
		status    int
	}{
		{"bad admission", raw, now, "X-Satellite-Authorization", http.StatusUnauthorized},
		{"bad signature", raw, now, "X-Satellite-Signature", http.StatusUnauthorized},
		{"expired", raw, now - 120, "", http.StatusUnauthorized},
		{"bad gzip CRC", badCRC, now, "", http.StatusBadRequest},
		{"oversized expansion", oversized.Bytes(), now, "", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := testInboxRequest(tc.body, nonce, tc.when)
			if tc.badHeader != "" {
				r.Header.Set(tc.badHeader, strings.Repeat("0", 64))
			}
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			assert.Equal(t, tc.status, w.Code)
			assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
		})
	}

	t.Run("expires during upload", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := testInboxRequest(raw, nonce, time.Now().Unix()-90)
			reader, writer := io.Pipe()
			defer reader.Close()
			r.Body = reader
			go func() {
				time.Sleep(time.Second)
				_, _ = writer.Write(raw)
				_ = writer.Close()
			}()
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			assert.Equal(t, http.StatusUnauthorized, w.Code)
			assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
		})
	})

	r := testInboxRequest(raw, nonce, now)
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Empty(t, w.Header().Get("Content-Encoding"))
	assert.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "trace-receipt", "node", r.Header.Get("X-Satellite-Time"), nonce, w.Body.Bytes()), w.Header().Get("X-Satellite-Signature"))
	var receipt struct {
		Version int    `json:"version"`
		Hash    string `json:"stored_sha256"`
	}
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &receipt))
	assert.Equal(t, 1, receipt.Version)
	assert.Equal(t, fmt.Sprintf("%x", sha256.Sum256(raw)), receipt.Hash)
	s.q, err = newDiskQueue(dir, 4096, 1)
	require.NoError(t, err)
	for n, status := range map[string]int{nonce: http.StatusConflict, strings.Repeat("ab", 24): http.StatusServiceUnavailable} {
		w := httptest.NewRecorder()
		s.ServeHTTP(w, testInboxRequest(raw, n, now))
		assert.Equal(t, status, w.Code)
		assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
	}
	batch, err := s.q.next(t.Context())
	require.NoError(t, err)
	require.NotNil(t, batch)
	assert.Equal(t, raw, batch.Raw)
	assert.Equal(t, "node", batch.Node)
	plain, err := service.DecodeSatelliteSyncBody(batch.Raw, "gzip")
	require.NoError(t, err)
	_, err = s.importBatch(t.Context(), batch.Node, plain)
	assert.Error(t, err)
}

func TestInboxImportRequiresAuthenticatedExactACK(t *testing.T) {
	plain := []byte(`{"version":1,"mode":"traces","events":[{"id":17,"kind":"trace"},{"id":29,"kind":"trace_chunk"}]}`)
	seen := sync.Map{}
	for _, tc := range []struct {
		name             string
		ids              []int64
		signed, accepted bool
	}{
		{"unsigned", []int64{17, 29}, false, false},
		{"partial", []int64{17}, true, false},
		{"duplicate", []int64{17, 17}, true, false},
		{"foreign", []int64{17, 30}, true, false},
		{"exact", []int64{29, 17}, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response, err := common.Marshal(service.SatelliteSyncResponse{Version: 1, Acknowledged: tc.ids})
			require.NoError(t, err)
			target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, plain, wire)
				assert.Equal(t, service.SatelliteSyncPath, r.URL.Path)
				assert.Empty(t, r.Header.Get("X-Satellite-Inbox"))
				assert.Empty(t, r.Header.Get("Content-Encoding"))
				assert.Equal(t, "node", r.Header.Get("X-Satellite-Node"))
				stamp, nonce := r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
				assert.Regexp(t, `^[0-9a-f]{48}$`, nonce)
				_, reused := seen.LoadOrStore(nonce, true)
				assert.False(t, reused)
				assert.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "admission", "node", stamp, nonce, nil), r.Header.Get("X-Satellite-Authorization"))
				assert.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "request", "node", stamp, nonce, plain), r.Header.Get("X-Satellite-Signature"))
				if tc.signed {
					w.Header().Set("X-Satellite-Signature", service.SatelliteSyncSignature(testInboxSecret, "response", "node", stamp, nonce, response))
				}
				_, _ = w.Write(response)
			}))
			defer target.Close()
			s := &inbox{peers: map[string]string{"node": testInboxSecret}, target: target.URL + service.SatelliteSyncPath, client: target.Client()}
			count, err := s.importBatch(t.Context(), "node", plain)
			if tc.accepted {
				require.NoError(t, err)
				assert.Equal(t, 2, count)
			} else {
				assert.Error(t, err)
				assert.Zero(t, count)
			}
		})
	}
}

func TestInboxOnlyForwardsLegacyRequestsDirectly(t *testing.T) {
	plain := []byte(`{"version":1,"mode":"traces","events":[{"id":17,"kind":"trace"}]}`)
	raw, err := service.EncodeSatelliteSyncBody(plain)
	require.NoError(t, err)
	nonce := strings.Repeat("af", 24)
	r := testInboxRequest(raw, nonce, time.Now().Unix())
	stamp := r.Header.Get("X-Satellite-Time")
	r.Header.Del("X-Satellite-Inbox")
	r.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(testInboxSecret, "admission", "node", stamp, nonce, nil))
	r.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(testInboxSecret, "request", "node", stamp, nonce, plain))
	response := []byte(`{"version":1,"acknowledged":[17]}`)
	sig := service.SatelliteSyncSignature(testInboxSecret, "response", "node", stamp, nonce, response)
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, err := io.ReadAll(req.Body)
		assert.NoError(t, err)
		assert.Equal(t, raw, body)
		for key := range r.Header {
			assert.Equal(t, r.Header.Get(key), req.Header.Get(key), key)
		}
		w.Header().Set("X-Satellite-Signature", sig)
		_, _ = w.Write(response)
	}))
	defer target.Close()
	s := &inbox{peers: map[string]string{"node": testInboxSecret}, slots: make(chan struct{}, 1), target: target.URL + service.SatelliteSyncPath, client: target.Client()}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, r)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Equal(t, response, w.Body.Bytes())
	assert.Equal(t, sig, w.Header().Get("X-Satellite-Signature"))
	for _, invalid := range []string{
		`{"version":1,"mode":"logs","events":[{"id":17,"kind":"trace"}]}`,
		`{"version":1,"mode":"traces","events":[{"id":17,"kind":"log"}]}`,
	} {
		_, err := s.importBatch(t.Context(), "node", []byte(invalid))
		assert.Error(t, err)
	}
}

func TestInboxLargeUploadLeavesRoomForSmallBatches(t *testing.T) {
	q, err := newDiskQueue(t.TempDir(), 12<<20, 2)
	require.NoError(t, err)
	s := &inbox{q: q, peers: map[string]string{"node": testInboxSecret}, slots: make(chan struct{}, 2), large: make(chan struct{}, 1)}
	var payload bytes.Buffer
	gz, err := gzip.NewWriterLevel(&payload, gzip.NoCompression)
	require.NoError(t, err)
	_, err = gz.Write(bytes.Repeat([]byte("x"), 8<<20))
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	now, nonce := time.Now().Unix(), strings.Repeat("aa", 24)
	s.large <- struct{}{}
	w := httptest.NewRecorder()
	s.ServeHTTP(w, testInboxRequest(payload.Bytes(), nonce, now))
	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
	w = httptest.NewRecorder()
	s.ServeHTTP(w, testInboxRequest(testQueueGzip(t), strings.Repeat("bb", 24), now))
	require.Equal(t, http.StatusOK, w.Code)
	<-s.large
	w = httptest.NewRecorder()
	r := testInboxRequest(payload.Bytes(), nonce, now)
	r.ContentLength = -1
	s.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code)
	first, err := q.next(t.Context())
	require.NoError(t, err)
	require.NotNil(t, first)
	require.NoError(t, q.complete(t.Context(), first.ID))
	large, err := q.next(t.Context())
	require.NoError(t, err)
	require.NotNil(t, large)
	assert.True(t, bytes.Equal(payload.Bytes(), large.Raw))
}

func TestDeltaShiftedTraceRequiresConfirmedChunks(t *testing.T) {
	// A longer request ID shifts the shared history, and the latest turn changes.
	var history strings.Builder
	for i := range 64 {
		fmt.Fprintf(&history, `{"role":"user","content":"%s"},`, strings.Repeat(fmt.Sprintf("turn %d: compare the two files. ", i), 96))
	}
	first := []byte(`{"id":9,"messages":[` + history.String() + `{"role":"assistant","content":"first"}]}`)
	next := []byte(`{"id":1024,"messages":[` + history.String() + `{"role":"assistant","content":"第二次\\n"}]}`)
	sender, receiver := newDeltaCache(1<<20), newDeltaCache(1<<20)
	full, firstRecords, err := sender.encode(first)
	require.NoError(t, err)
	original, err := receiver.decode(full)
	require.NoError(t, err)
	require.True(t, bytes.Equal(first, original))

	// A successful decode alone cannot grant permission to send references.
	sender.acknowledge(firstRecords)
	delta, _, err := sender.encode(next)
	require.NoError(t, err)
	missing, err := receiver.decode(delta)
	require.ErrorIs(t, err, errMissingChunk)
	assert.Empty(t, missing)

	receiver.remember(original)
	clear(original) // The cache must not borrow the caller's buffers.
	clear(first)
	decoded, err := receiver.decode(delta)
	require.NoError(t, err)
	require.True(t, bytes.Equal(next, decoded))

	// A restarted receiver cannot reconstruct a stale reference. A cold retry
	// must recover the entire shifted payload without any previous batch.
	receiver.reset()
	_, err = receiver.decode(delta)
	require.ErrorIs(t, err, errMissingChunk)
	sender.reset()
	retry, _, err := sender.encode(next)
	require.NoError(t, err)
	decoded, err = receiver.decode(retry)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(next, decoded))
}

func TestCorruptTraceDeltaCannotSeedCache(t *testing.T) {
	plain := []byte(`{"id":7,"messages":[{"content":"unsaved"}]}`)
	sender, receiver := newDeltaCache(1<<20), newDeltaCache(1<<20)
	wire, records, err := sender.encode(plain)
	require.NoError(t, err)
	sender.acknowledge(records)
	ref, _, err := sender.encode(plain)
	require.NoError(t, err)

	damaged := bytes.Clone(wire)
	damaged[len(damaged)/2] ^= 1
	for _, invalid := range [][]byte{wire[:len(wire)-1], damaged} {
		decoded, err := receiver.decode(invalid)
		require.Error(t, err)
		assert.Empty(t, decoded)
		_, err = receiver.decode(ref)
		assert.ErrorIs(t, err, errMissingChunk)
	}
	decoded, err := receiver.decode(wire)
	require.NoError(t, err)
	assert.Equal(t, plain, decoded)
}

func TestDeltaExpansionIncludesReferencedBytes(t *testing.T) {
	// One literal followed by references can describe more than the entire
	// transport limit even when the compressed and framed payloads are tiny.
	const size = 32 << 10
	chunk := bytes.Repeat([]byte("x"), size)
	digest := sha256.Sum256(chunk)
	encoder, err := zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1))
	require.NoError(t, err)
	defer encoder.Close()
	receiver := newDeltaCache(0)
	for _, copies := range []int{2, int(service.SatelliteSyncBodyLimit)/size + 1} {
		bodyHash := sha256.New()
		for range copies {
			bodyHash.Write(chunk)
		}
		frame := binary.BigEndian.AppendUint32([]byte("TD01"), uint32(copies*size))
		frame = bodyHash.Sum(frame)
		frame = binary.BigEndian.AppendUint16(frame, size)
		frame = append(frame, digest[:]...)
		frame = append(frame, chunk...)
		ref := append([]byte{0, 0}, digest[:]...)
		frame = append(frame, bytes.Repeat(ref, copies-1)...)
		decoded, err := receiver.decode(encoder.EncodeAll(frame, nil))
		if copies == 2 {
			require.NoError(t, err)
			assert.True(t, bytes.Equal(decoded, bytes.Repeat(chunk, copies)))
			continue
		}
		require.Error(t, err)
		assert.Empty(t, decoded)
	}
}

func TestEscapedEventPreservation(t *testing.T) {
	for _, separator := range []string{"\\n\\n", "\\r\\n\\r\\n"} {
		t.Run(separator, func(t *testing.T) {
			var b strings.Builder
			b.WriteString("not an event data: {partial ")
			for i, s := range []string{"开源", "𠮷", "🔭", "\\/", "\\u2028", "two words", "\\n", "a\\\"b", "\\\\", "call_17", "", "data: {embedded}"} {
				fmt.Fprintf(&b, "data: {\\\"id\\\":\\\"local\\\",\\\"choices\\\":[{\\\"index\\\":0,\\\"delta\\\":{\\\"content\\\":\\\"%s%d\\\"}}]}%s", s, i, separator)
			}
			b.WriteString("data: [DONE]\\n\\n final bytes")
			src := []byte(b.String())
			encoded := packEvents(src)
			require.NotEmpty(t, encoded)
			actual, err := unpackEvents(make([]byte, 0, len(src)), encoded, len(src))
			require.NoError(t, err)
			assert.Equal(t, src, actual)
			sender, receiver := newDeltaCache(1<<20), newDeltaCache(1<<20)
			wire, records, err := sender.encodeV2(src)
			require.NoError(t, err)
			var header zstd.Header
			require.NoError(t, header.Decode(wire))
			assert.Equal(t, uint32(0x72617069), header.DictionaryID)
			result, err := receiver.decode(wire)
			require.NoError(t, err)
			assert.Equal(t, src, result)
			sender.acknowledge(records)
			ref, _, err := sender.encodeV2(src)
			require.NoError(t, err)
			_, err = receiver.decode(ref)
			require.ErrorIs(t, err, errMissingChunk)
			receiver.remember(result)
			restored, err := receiver.decode(ref)
			require.NoError(t, err)
			assert.Equal(t, src, restored)
			for _, broken := range [][]byte{encoded[:len(encoded)-1], {0x0d, 0xff, 0xff, 0x77}, {0xfa, 0x02, 0xff}, {0xff, 0xff, 0xff}} {
				actual, err = unpackEvents(make([]byte, 0, len(src)), broken, len(src))
				assert.Error(t, err)
				assert.Empty(t, actual)
			}
		})
	}
}

func TestDeltaFrameCompatibilityAndIntegrity(t *testing.T) {
	// A rebuild must not silently change the dictionary under the same
	// wire identifier while the other peer is still on an earlier release.
	require.Equal(t, "9e33a05dad3319ded4ade3a470b8dcbb572fa434feddd2c0eaccf7f542490735", fmt.Sprintf("%x", sha256.Sum256(traceDictionary)))
	c := newDeltaCache(0)
	src := bytes.Repeat([]byte("delta and original bytes, including spaces and 截断标记\n"), 1536)
	enc, err := deltaEncoder()
	require.NoError(t, err)
	v1, _, err := c.encode(src)
	require.NoError(t, err)
	first, err := c.decode(v1)
	require.NoError(t, err)
	require.True(t, bytes.Equal(src, first))
	v2, _, err := c.encodeV2(src)
	require.NoError(t, err)
	decoded, err := c.decode(v2)
	require.NoError(t, err)
	require.True(t, bytes.Equal(src, decoded))
	reader, err := deltaDecoder()
	require.NoError(t, err)
	frame, err := reader.DecodeAll(v2, nil)
	require.NoError(t, err)
	badHash := bytes.Clone(frame)
	badHash[8] ^= 1
	oversized := bytes.Clone(frame)
	binary.BigEndian.PutUint32(oversized[4:8], queueBatchLimit+1)
	cmdTooLong := bytes.Clone(frame)
	binary.BigEndian.PutUint32(cmdTooLong[deltaHeaderSize:], 0xffffffff)
	self := binary.BigEndian.AppendUint32([]byte("TD02"), 1)
	hash := sha256.Sum256([]byte("A"))
	self = append(self, hash[:]...)
	self = binary.BigEndian.AppendUint32(self, 2)
	self = append(self, 5, 0) // Local copy at offset 0 before any literal.
	unknown := bytes.Clone(frame)
	copy(unknown, "TD99")
	for _, bad := range [][]byte{unknown, badHash, oversized, cmdTooLong, self, frame[:deltaHeaderSize-1], append(bytes.Clone(frame), 0)} {
		out, err := c.decode(enc.EncodeAll(bad, nil))
		assert.Error(t, err)
		assert.Empty(t, out)
	}
	out, err := c.decode(v2[:len(v2)-1])
	assert.Error(t, err)
	assert.Empty(t, out)
}

func TestTraceDeltaRequiresOriginalDurableReceipt(t *testing.T) {
	dir := t.TempDir()
	q, err := newDiskQueue(dir, 4<<20, 8)
	require.NoError(t, err)
	peers := map[string]string{"node": testInboxSecret}
	receiver := &inbox{q: q, peers: peers, cache: newDeltaCache(4 << 20), slots: make(chan struct{}, 2), codec: make(chan struct{}, 1)}
	receiver.historyMiB = 1024
	receiver.cache = newDeltaCache(receiver.historyMiB << 20)
	type transfer struct {
		mode string
		size int64
	}
	observed := make(chan transfer, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		observed <- transfer{r.Header.Get("X-Satellite-Inbox"), r.ContentLength}
		receiver.ServeHTTP(w, r)
	}))
	defer server.Close()
	sender := &inbox{sending: true, peers: peers, target: server.URL + service.SatelliteSyncPath, client: server.Client(), cache: newDeltaCache(2 << 20), slots: make(chan struct{}, 2), codec: make(chan struct{}, 1)}
	sender.historyMiB = 768
	var history strings.Builder
	for i := range 512 {
		fmt.Fprintf(&history, "record %d has digest %x. ", i, sha256.Sum256([]byte(strconv.Itoa(i))))
	}
	raw, err := service.EncodeSatelliteSyncBody([]byte(`{"version":1,"mode":"traces","events":[{"id":11,"kind":"trace","payload":{"body":"` + strings.Repeat(history.String(), 3) + `"}}]}`))
	require.NoError(t, err)
	require.Greater(t, len(raw), 4096)
	for i := range 3 {
		if i == 2 {
			receiver.cache.reset()
		}
		w := httptest.NewRecorder()
		nonce := fmt.Sprintf("%048x", i+1)
		r := testInboxRequest(raw, nonce, time.Now().Unix())
		sender.ServeHTTP(w, r)
		require.Equal(t, 200, w.Code)
		require.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "trace-receipt", "node", r.Header.Get("X-Satellite-Time"), nonce, w.Body.Bytes()), w.Header().Get("X-Satellite-Signature"))
		var ack traceReceipt
		require.NoError(t, common.Unmarshal(w.Body.Bytes(), &ack))
		assert.Equal(t, receiver.historyMiB, ack.HistoryMiB)
		require.NotEmpty(t, observed)
		sent := <-observed
		require.Equal(t, "2", sent.mode)
		if i > 0 {
			assert.Less(t, sent.size, int64(len(raw)))
		}
		if i == 2 {
			require.NotEmpty(t, observed)
			assert.Equal(t, transfer{"1", int64(len(raw))}, <-observed)
		}
		require.Empty(t, observed)
		batch, err := q.next(t.Context())
		require.NoError(t, err)
		require.NotNil(t, batch)
		require.True(t, bytes.Equal(raw, batch.Raw))
		require.NoError(t, q.complete(t.Context(), batch.ID))
	}
	// A fake success on the loopback transport must never seed references.
	bogus := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = fmt.Fprintf(w, `{"version":1,"stored_sha256":"%x"}`, sha256.Sum256(raw))
	}))
	defer bogus.Close()
	sender.target = bogus.URL + service.SatelliteSyncPath
	w := httptest.NewRecorder()
	sender.ServeHTTP(w, testInboxRequest(raw, strings.Repeat("44", 24), time.Now().Unix()))
	assert.Equal(t, http.StatusBadGateway, w.Code)
	assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
	plain, err := service.DecodeSatelliteSyncBody(raw, "gzip")
	require.NoError(t, err)
	cold, _, err := sender.cache.encode(plain)
	require.NoError(t, err)
	_, err = newDeltaCache(0).decode(cold)
	require.NoError(t, err)
	for _, bad := range []string{"X-Satellite-Delta-Signature", "X-Satellite-Signature"} {
		nonce := strings.Repeat("cc", 24)
		r := testInboxRequest(raw, nonce, time.Now().Unix())
		r.Body = io.NopCloser(bytes.NewReader(cold))
		r.Header.Set("X-Satellite-Inbox", "2")
		r.Header.Set("Content-Type", "application/octet-stream")
		r.Header.Del("Content-Encoding")
		r.Header.Set("X-Satellite-Delta-Signature", service.SatelliteSyncSignature(testInboxSecret, "trace-delta-v1", "node", r.Header.Get("X-Satellite-Time"), nonce, cold))
		r.Header.Set(bad, "invalid")
		w := httptest.NewRecorder()
		receiver.ServeHTTP(w, r)
		assert.GreaterOrEqual(t, w.Code, 400)
		assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
		n, _, _, err := q.backlog()
		require.NoError(t, err)
		assert.Zero(t, n)
	}
}

func TestTraceDeltaReceiverRollback(t *testing.T) {
	q, err := newDiskQueue(t.TempDir(), 2<<20, 6)
	require.NoError(t, err)
	peers := map[string]string{"node": testInboxSecret}
	receiver := &inbox{q: q, peers: peers, cache: newDeltaCache(1 << 20), slots: make(chan struct{}, 1), codec: make(chan struct{}, 1)}
	legacy := &inbox{q: q, peers: peers, slots: make(chan struct{}, 1)}
	modes := make(chan string, 12)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		modes <- r.Header.Get("X-Satellite-Inbox")
		switch r.Header.Get("X-Satellite-Nonce") {
		case strings.Repeat("aa", 24):
			// An unverified capability must not enable the new format.
			_, _ = io.Copy(io.Discard, r.Body)
			_, _ = w.Write([]byte(`{"version":1,"trace_delta_format":"TD02"}`))
		case strings.Repeat("cc", 24):
			if r.Header.Get("X-Satellite-Inbox") == "2" {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			legacy.ServeHTTP(w, r)
		default:
			receiver.ServeHTTP(w, r)
		}
	}))
	defer server.Close()
	sender := &inbox{sending: true, peers: peers, target: server.URL + service.SatelliteSyncPath,
		client: server.Client(), cache: newDeltaCache(1 << 20), slots: make(chan struct{}, 1), codec: make(chan struct{}, 1)}
	var history strings.Builder
	for i := range 192 {
		fmt.Fprintf(&history, `data: {\"id\":\"test-stream\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"delta\":{\"content\":\"word %d\"}}]}\n\n`, i)
	}
	raw, err := service.EncodeSatelliteTraceBody([]byte(history.String()))
	require.NoError(t, err)
	require.GreaterOrEqual(t, len(raw), 512)
	require.Less(t, len(raw), 4096)
	for _, tc := range []struct {
		nonce string
		want  string
	}{{"aa", "1"}, {"bb", "1"}, {"cc", "21"}, {"dd", "1"}, {"ee", "2"}} {
		r := testInboxRequest(raw, strings.Repeat(tc.nonce, 24), time.Now().Unix())
		r.Header.Set("X-Satellite-Trace-Codec", service.TraceGzipCodec)
		w := httptest.NewRecorder()
		sender.ServeHTTP(w, r)
		var seen string
		for len(modes) > 0 {
			seen += <-modes
		}
		require.Equal(t, tc.want, seen)
		if tc.nonce == "aa" {
			require.Equal(t, http.StatusBadGateway, w.Code)
			continue
		}
		require.Equal(t, http.StatusOK, w.Code)
		batch, err := q.next(t.Context())
		require.NoError(t, err)
		require.NotNil(t, batch)
		assert.Equal(t, raw, batch.Raw)
		require.NoError(t, q.complete(t.Context(), batch.ID))
	}
}

func TestTraceDeltaAcrossGzipVersions(t *testing.T) {
	q, err := newDiskQueue(t.TempDir(), 4<<20, 8)
	require.NoError(t, err)
	peers := map[string]string{"node": testInboxSecret}
	receiver := &inbox{q: q, peers: peers, cache: newDeltaCache(2 << 20), slots: make(chan struct{}, 2), codec: make(chan struct{}, 1)}
	transfers := make(chan string, 8)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		transfers <- r.Header.Get("X-Satellite-Inbox")
		if r.Header.Get("X-Satellite-Inbox") == "2" {
			assert.Equal(t, service.TraceGzipCodec, r.Header.Get("X-Satellite-Trace-Codec"))
		}
		receiver.ServeHTTP(w, r)
	}))
	defer server.Close()
	sender := &inbox{sending: true, peers: peers, target: server.URL + service.SatelliteSyncPath, client: server.Client(),
		cache: newDeltaCache(1 << 20), slots: make(chan struct{}, 2), codec: make(chan struct{}, 1)}
	// The standard library produced different bytes for this history on
	// Go 1.26 and 1.27. Both ends of this codec must match the wire fixture.
	var history bytes.Buffer
	for i := range 2048 {
		fmt.Fprintf(&history, `{"role":"user","content":"Turn %d: compare the preceding records %x and give statistics."}`, i, sha256.Sum256([]byte(strconv.Itoa(i%150))))
	}
	raw, err := service.EncodeSatelliteTraceBody(history.Bytes())
	require.NoError(t, err)
	require.Equal(t, "644e6a320a135cdadefc600732d9fb8c6d85f06e34b66131fe44437df3909e26", fmt.Sprintf("%x", sha256.Sum256(raw)))
	for i, modes := range [][]string{{"2"}, {"2", "1"}, {"2"}, {"2", "1"}, {"1"}} {
		if i == 1 {
			receiver.cache.reset() // Cache miss, then immediately resume deltas.
		}
		if i == 3 {
			// A different modification time gives a valid gzip with identical
			// contents but a different signed representation.
			raw[4] ^= 1
		}
		r := testInboxRequest(raw, fmt.Sprintf("%048x", i+1), time.Now().Unix())
		r.Header.Set("X-Satellite-Trace-Codec", service.TraceGzipCodec)
		w := httptest.NewRecorder()
		sender.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code)
		for _, mode := range modes {
			require.NotEmpty(t, transfers)
			assert.Equal(t, mode, <-transfers)
		}
		require.Empty(t, transfers)
		batch, err := q.next(t.Context())
		require.NoError(t, err)
		require.NotNil(t, batch)
		assert.True(t, bytes.Equal(raw, batch.Raw))
		require.NoError(t, q.complete(t.Context(), batch.ID))
	}
}

func TestTraceEgressCanReduceLargeGzipBeforeAdmission(t *testing.T) {
	// File-like payload above the legacy receiver's large upload threshold.
	var content bytes.Buffer
	gz, err := gzip.NewWriterLevel(&content, gzip.NoCompression)
	require.NoError(t, err)
	_, err = gz.Write(bytes.Repeat([]byte("history "), (9<<20)/8))
	require.NoError(t, err)
	require.NoError(t, gz.Close())
	original := content.Bytes()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "2", r.Header.Get("X-Satellite-Inbox"))
		assert.Less(t, r.ContentLength, int64(8<<20))
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusInsufficientStorage)
	}))
	defer upstream.Close()
	sender := &inbox{sending: true, peers: map[string]string{"node": testInboxSecret}, target: upstream.URL + service.SatelliteSyncPath, client: upstream.Client(), cache: newDeltaCache(1 << 20), slots: make(chan struct{}, 2), codec: make(chan struct{}, 1), large: make(chan struct{}, 1)}
	sender.large <- struct{}{}
	w := httptest.NewRecorder()
	sender.ServeHTTP(w, testInboxRequest(original, strings.Repeat("67", 24), time.Now().Unix()))
	assert.Equal(t, http.StatusInsufficientStorage, w.Code)
	assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
}

func TestTraceEgressSmallReceiptWhileLargeUploadIsBlocked(t *testing.T) {
	large, err := service.EncodeSatelliteSyncBody(bytes.Repeat([]byte("history "), (3<<20)+1))
	require.NoError(t, err)
	small, err := service.EncodeSatelliteSyncBody(bytes.Repeat([]byte("reply   "), 512<<10))
	require.NoError(t, err)
	require.Greater(t, len(small), 4096)
	q, err := newDiskQueue(t.TempDir(), 1<<20, 4)
	require.NoError(t, err)
	defer q.Close()
	peers := map[string]string{"node": testInboxSecret}
	receiver := &inbox{q: q, peers: peers, cache: newDeltaCache(1 << 20), slots: make(chan struct{}, 1), codec: make(chan struct{}, 1)}
	sender := &inbox{sending: true, peers: peers, target: "http://127.0.0.1" + service.SatelliteSyncPath,
		cache: newDeltaCache(1 << 20), slots: make(chan struct{}, 3), codec: make(chan struct{}, 1), large: make(chan struct{}, 1)}
	blocked := strings.Repeat("ab", 24)
	sender.client = &http.Client{Transport: importTransport(func(req *http.Request) (*http.Response, error) {
		defer req.Body.Close()
		reply := httptest.NewRecorder()
		if req.Header.Get("X-Satellite-Nonce") != blocked {
			receiver.ServeHTTP(reply, req)
			return reply.Result(), nil
		}
		// Keep the first upload outstanding until the smaller batch gets an
		// authentic receipt. The excess large batch must stay in the outbox.
		w := httptest.NewRecorder()
		r := testInboxRequest(small, strings.Repeat("ef", 24), time.Now().Unix())
		sender.ServeHTTP(w, r)
		require.Equal(t, http.StatusOK, w.Code)
		require.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "trace-receipt", "node",
			r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), w.Body.Bytes()), w.Header().Get("X-Satellite-Signature"))
		excess := httptest.NewRecorder()
		sender.ServeHTTP(excess, testInboxRequest(large, strings.Repeat("cd", 24), time.Now().Unix()))
		assert.Equal(t, http.StatusServiceUnavailable, excess.Code)
		assert.Empty(t, excess.Header().Get("X-Satellite-Signature"))
		reply.WriteHeader(http.StatusInsufficientStorage)
		return reply.Result(), nil
	})}
	w := httptest.NewRecorder()
	sender.ServeHTTP(w, testInboxRequest(large, blocked, time.Now().Unix()))
	require.Equal(t, http.StatusInsufficientStorage, w.Code)
	batch, err := q.next(t.Context())
	require.NoError(t, err)
	require.NotNil(t, batch)
	assert.Equal(t, small, batch.Raw)
	require.NoError(t, q.complete(t.Context(), batch.ID))
}

func TestTraceLargeDeltaOnBoundedLinks(t *testing.T) {
	// A link that can deliver small requests but never a whole attachment.
	q, err := newDiskQueue(t.TempDir(), 64<<20, 4)
	require.NoError(t, err)
	defer q.Close()
	peers := map[string]string{"node": testInboxSecret}
	receiver := &inbox{peers: peers, q: q, slots: make(chan struct{}, 12), large: make(chan struct{}, 2),
		codec: make(chan struct{}, 1), cache: newDeltaCache(16 << 20), parts: &deltaAssemblies{}}
	var tooBig, parts, retried, receipts atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ContentLength > 3<<20 {
			tooBig.Add(1)
			w.WriteHeader(http.StatusRequestTimeout)
			return
		}
		if part := r.Header.Get("X-Satellite-Delta-Part"); part != "" {
			parts.Add(1)
			if strings.HasPrefix(part, "1/") && retried.Add(1) == 1 {
				_, _ = io.Copy(io.Discard, r.Body)
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		}
		receiver.ServeHTTP(w, r)
		if w.Header().Get("X-Satellite-Signature") != "" {
			receipts.Add(1)
		}
	}))
	defer server.Close()
	sender := &inbox{sending: true, peers: peers, target: server.URL + service.SatelliteSyncPath,
		client: server.Client(), cache: newDeltaCache(16 << 20), slots: make(chan struct{}, 12),
		large: make(chan struct{}, 2), codec: make(chan struct{}, 1)}
	// Negotiate with an ordinary signed receipt. Small messages stay single.
	w := httptest.NewRecorder()
	sender.ServeHTTP(w, testInboxRequest(testQueueGzip(t), strings.Repeat("aa", 24), time.Now().Unix()))
	require.Equal(t, http.StatusOK, w.Code)
	require.Zero(t, parts.Load())
	first, err := q.next(t.Context())
	require.NoError(t, err)
	require.NotNil(t, first)
	require.NoError(t, q.complete(t.Context(), first.ID))

	var plain bytes.Buffer
	plain.WriteString(`{"version":1,"mode":"traces","events":[{"kind":"trace","body":"`)
	enc := base64.NewEncoder(base64.StdEncoding, &plain)
	_, err = io.CopyN(enc, sha3.NewSHAKE128(), 10<<20)
	require.NoError(t, err)
	require.NoError(t, enc.Close())
	plain.WriteString(`"}]}`)
	raw, err := service.EncodeSatelliteSyncBody(plain.Bytes())
	require.NoError(t, err)
	r := testInboxRequest(raw, strings.Repeat("bb", 24), time.Now().Unix())
	w = httptest.NewRecorder()
	sender.ServeHTTP(w, r)
	require.Equal(t, http.StatusOK, w.Code)
	assert.Zero(t, tooBig.Load())
	assert.Greater(t, parts.Load(), int32(1))
	assert.EqualValues(t, 2, retried.Load())
	assert.EqualValues(t, 2, receipts.Load())
	assert.Equal(t, service.SatelliteSyncSignature(testInboxSecret, "trace-receipt", "node",
		r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), w.Body.Bytes()), w.Header().Get("X-Satellite-Signature"))
	var ack traceReceipt
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &ack))
	assert.Equal(t, fmt.Sprintf("%x", sha256.Sum256(raw)), ack.Stored)
	files, _, _, err := q.backlog()
	require.NoError(t, err)
	require.Equal(t, 1, files)
	batch, err := q.next(t.Context())
	require.NoError(t, err)
	require.NotNil(t, batch)
	assert.True(t, bytes.Equal(batch.Raw, raw))
}

func TestTraceIncompleteDeltaNeverCommits(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := newDiskQueue(t.TempDir(), 32<<20, 4)
		require.NoError(t, err)
		defer q.Close()
		receiver := &inbox{q: q, peers: map[string]string{"node": testInboxSecret}, slots: make(chan struct{}, 6),
			cache: newDeltaCache(1 << 20), parts: &deltaAssemblies{}, large: make(chan struct{}, 1)}
		data := make([]byte, 2<<20)
		send := func(nonce, position string, tamper bool, want int) {
			t.Helper()
			r := testInboxRequest(data, strings.Repeat(nonce, 24), time.Now().Unix())
			h := r.Header
			h.Set("Content-Type", "application/octet-stream")
			h.Del("Content-Encoding")
			h.Set("X-Satellite-Inbox", "2")
			h.Set("X-Satellite-Delta-Signature", strings.Repeat(nonce, 32))
			h.Set("X-Satellite-Delta-Part", position)
			h.Set("X-Satellite-Part-Signature", deltaPartSignature(testInboxSecret, h, data))
			if tamper {
				h.Set("X-Satellite-Delta-Part", "1/8388608")
			}
			w := httptest.NewRecorder()
			receiver.ServeHTTP(w, r)
			require.Equal(t, want, w.Code)
			assert.Empty(t, w.Header().Get("X-Satellite-Signature"))
			assert.Empty(t, w.Body.Bytes())
		}
		send("11", "0/8388608", true, http.StatusUnauthorized)
		send("11", "4/8388608", false, http.StatusBadRequest)
		send("11", "0/33554433", false, http.StatusBadRequest)
		send("22", "3/8388608", false, http.StatusAccepted)
		send("22", "3/8388608", false, http.StatusConflict)
		send("33", "0/8388608", false, http.StatusAccepted)
		send("44", "0/8388608", false, http.StatusServiceUnavailable)
		// The two abandoned transfers cannot hold the receiver indefinitely.
		time.Sleep(time.Minute)
		synctest.Wait()
		send("44", "3/8388608", false, http.StatusAccepted)
		send("44", "0/8388608", false, http.StatusAccepted)
		send("44", "2/8388608", false, http.StatusAccepted)
		// Individually signed parts are insufficient without the full signature.
		send("44", "1/8388608", false, http.StatusUnauthorized)
		files, size, _, err := q.backlog()
		require.NoError(t, err)
		assert.Zero(t, files)
		assert.Zero(t, size)
	})
}

func TestConcurrentFramesRespectReceiverCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		body := make([]byte, deltaSplitMin)
		release := make(chan struct{})
		var started atomic.Int32
		sender := &inbox{slots: make(chan struct{}, 12), client: &http.Client{Transport: importTransport(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			w := httptest.NewRecorder()
			if strings.HasPrefix(r.Header.Get(deltaPartHeader), "0/") {
				started.Add(1)
				<-release
			} else {
				w.WriteHeader(http.StatusAccepted)
			}
			return w.Result(), nil
		})}}
		send := func(ctx context.Context) <-chan error {
			done := make(chan error, 1)
			r, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://127.0.0.1"+service.SatelliteSyncPath, bytes.NewReader(body))
			require.NoError(t, err)
			go func() {
				resp, err := sender.sendDeltaParts(r, testInboxSecret, body)
				if resp != nil {
					resp.Body.Close()
				}
				done <- err
			}()
			return done
		}
		first, second := send(t.Context()), send(t.Context())
		synctest.Wait()
		assert.EqualValues(t, 2, started.Load())
		cancelled, cancel := context.WithCancel(t.Context())
		defer cancel()
		third, fourth := send(cancelled), send(t.Context())
		synctest.Wait()
		assert.EqualValues(t, 2, started.Load(), "a third partial frame would be rejected by the receiver")
		cancel()
		synctest.Wait()
		close(release)
		assert.ErrorIs(t, <-third, context.Canceled)
		assert.NoError(t, <-first)
		assert.NoError(t, <-second)
		assert.NoError(t, <-fourth)
		assert.EqualValues(t, 3, started.Load())
	})
}

func TestTracePartsNeedExactlyOneFinalResponse(t *testing.T) {
	body := make([]byte, 8<<20)
	for _, tc := range []struct {
		name   string
		status int
		calls  int32
	}{
		{"all pieces accepted without a receipt", http.StatusAccepted, 4},
		{"receiver rolled back", http.StatusUnsupportedMediaType, 4},
		{"multiple peers claim completion", http.StatusOK, 4},
		{"receiver busy", http.StatusServiceUnavailable, 4},
		{"all links failed", http.StatusBadGateway, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var calls atomic.Int32
			sender := &inbox{slots: make(chan struct{}, 6), client: &http.Client{Transport: importTransport(func(req *http.Request) (*http.Response, error) {
				defer req.Body.Close()
				calls.Add(1)
				w := httptest.NewRecorder()
				w.WriteHeader(tc.status)
				return w.Result(), nil
			})}}
			r, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "http://127.0.0.1"+service.SatelliteSyncPath, bytes.NewReader(body))
			require.NoError(t, err)
			resp, err := sender.sendDeltaParts(r, testInboxSecret, body)
			require.Error(t, err)
			assert.Nil(t, resp)
			assert.Equal(t, tc.calls, calls.Load())
		})
	}
}

func TestTraceConcurrentLargeRequestsShareOnlyReceiptedChunks(t *testing.T) {
	// Two different trace envelopes carrying the same deterministic attachment.
	var file bytes.Buffer
	b64 := base64.NewEncoder(base64.StdEncoding, &file)
	_, err := io.CopyN(b64, sha3.NewSHAKE128(), 8<<20)
	require.NoError(t, err)
	require.NoError(t, b64.Close())
	first := []byte(`{"leg":"client","body":"` + file.String() + `"}`)
	next := []byte(`{"leg":"forwarded","body":"` + file.String() + `"}`)
	firstRaw, err := service.EncodeSatelliteTraceBody(first)
	require.NoError(t, err)
	nextRaw, err := service.EncodeSatelliteTraceBody(next)
	require.NoError(t, err)
	// Establish the exact cold and warm TD02 sizes outside the virtual clock.
	// The shared zstd workers must not be initialized inside a synctest bubble.
	baseline := newDeltaCache(16 << 20)
	cold, _, err := baseline.encodeV2(next)
	require.NoError(t, err)
	decoded, err := baseline.decode(cold)
	require.NoError(t, err)
	require.True(t, bytes.Equal(next, decoded))
	baseline.remember(first)
	warm, _, err := baseline.encodeV2(next)
	require.NoError(t, err)
	t.Logf("gzip=%d cold=%d warm=%d", len(nextRaw), len(cold), len(warm))
	require.Less(t, len(warm), len(cold)/10)
	small, err := service.EncodeSatelliteTraceBody(bytes.Repeat([]byte("small trace "), 128<<10))
	require.NoError(t, err)
	require.Greater(t, len(small), 512)
	partial := bytes.ToLower(next)
	copy(partial[len(next)/4:], next[len(next)/4:3*len(next)/4])
	partialRaw, err := service.EncodeSatelliteTraceBody(partial)
	require.NoError(t, err)
	partialCold, _, err := newDeltaCache(0).encodeV2(partial)
	require.NoError(t, err)
	require.Greater(t, len(partialCold), 4<<20)
	// Some upstream adapters add a sizable section to an otherwise identical
	// request. Only the section that is still missing needs to cross the link.
	annotated := append(bytes.Clone(next[:len(next)-2]), `","extra":"`...)
	annotated = append(annotated, bytes.ToLower(next[36:len(next)/4])...)
	annotated = append(annotated, `"}`...)
	annotatedRaw, err := service.EncodeSatelliteTraceBody(annotated)
	require.NoError(t, err)
	annotatedCold, _, err := newDeltaCache(0).encodeV2(annotated)
	require.NoError(t, err)
	annotatedWarm, _, err := baseline.encodeV2(annotated)
	require.NoError(t, err)
	require.Greater(t, len(annotatedCold), 8<<20)
	require.Less(t, len(annotatedWarm), len(annotatedCold)/3)
	for _, tc := range []struct {
		name                   string
		status                 int
		legacy, mixed, stalled bool
		followAfter, wait      time.Duration
		wantBytes, wantFiles   int
		annotated              bool
	}{
		{name: "slow signed receipt", status: http.StatusOK, wait: 18 * time.Second, wantBytes: len(warm), wantFiles: 3},
		{name: "first failed", status: http.StatusServiceUnavailable, wantBytes: len(cold), wantFiles: 1},
		{name: "late copy of stalled upload", status: http.StatusOK, stalled: true, followAfter: 14 * time.Second, wait: 19 * time.Second, wantBytes: len(cold), wantFiles: 2},
		{name: "legacy receiver", status: http.StatusOK, legacy: true, wantBytes: len(nextRaw), wantFiles: 2},
		{name: "partial overlap", status: http.StatusOK, mixed: true, wantBytes: len(partialCold), wantFiles: 2},
		{name: "attachment with extra upstream fields", status: http.StatusOK, annotated: true, wait: 12 * time.Second, wantBytes: len(annotatedWarm), wantFiles: 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				q, err := newDiskQueue(t.TempDir(), 32<<20, 4)
				require.NoError(t, err)
				defer q.Close()
				peers := map[string]string{"node": testInboxSecret}
				receiver := &inbox{q: q, peers: peers, cache: newDeltaCache(16 << 20), slots: make(chan struct{}, 2), codec: make(chan struct{}, 1), large: make(chan struct{}, 2)}
				if tc.legacy {
					receiver.cache = nil
				}
				sender := &inbox{sending: true, peers: peers, target: "http://127.0.0.1" + service.SatelliteSyncPath,
					cache: newDeltaCache(16 << 20), slots: make(chan struct{}, 4), codec: make(chan struct{}, 1), large: make(chan struct{}, 2)}
				sender.deltaV2Until.Store(time.Now().Add(time.Minute).Unix())
				leader := strings.Repeat("ab", 24)
				follower := strings.Repeat("cd", 24)
				release := make(chan struct{})
				sent := make(chan int64, 4)
				started := make(chan struct{}, 2)
				sender.client = &http.Client{Transport: importTransport(func(req *http.Request) (*http.Response, error) {
					defer req.Body.Close()
					w := httptest.NewRecorder()
					switch req.Header.Get("X-Satellite-Nonce") {
					case leader:
						started <- struct{}{}
						<-release
						if tc.status != http.StatusOK {
							w.WriteHeader(tc.status)
							return w.Result(), nil
						}
					case follower:
						sent <- req.ContentLength
					}
					receiver.ServeHTTP(w, req)
					return w.Result(), nil
				})}
				a, b := httptest.NewRecorder(), httptest.NewRecorder()
				start := testInboxRequest(firstRaw, leader, time.Now().Unix())
				start.Header.Set("X-Satellite-Trace-Codec", service.TraceGzipCodec)
				body := nextRaw
				if tc.mixed {
					body = partialRaw
				} else if tc.annotated {
					body = annotatedRaw
				}
				follow := testInboxRequest(body, follower, time.Now().Unix())
				follow.Header.Set("X-Satellite-Trace-Codec", service.TraceGzipCodec)
				go sender.ServeHTTP(a, start)
				<-started
				if tc.followAfter > 0 {
					<-time.After(tc.followAfter)
				}
				go sender.ServeHTTP(b, follow)
				synctest.Wait()
				if tc.mixed {
					assert.NotEmpty(t, b.Header().Get("X-Satellite-Signature"))
				} else {
					assert.Empty(t, sent)
				}
				if tc.wait > 0 {
					<-time.After(tc.wait)
					synctest.Wait()
				}
				if tc.wantFiles == 3 {
					// A waiting batch must leave the sole codec available.
					other := httptest.NewRecorder()
					req := testInboxRequest(small, strings.Repeat("ef", 24), time.Now().Unix())
					req.Header.Set("X-Satellite-Trace-Codec", service.TraceGzipCodec)
					sender.ServeHTTP(other, req)
					assert.NotEmpty(t, other.Header().Get("X-Satellite-Signature"))
					assert.Empty(t, sent)
				}
				if tc.stalled {
					assert.NotEmpty(t, b.Header().Get("X-Satellite-Signature"))
				}
				close(release)
				synctest.Wait()
				require.Equal(t, tc.status, a.Code)
				require.Equal(t, http.StatusOK, b.Code)
				require.Len(t, sent, 1)
				assert.Equal(t, int64(tc.wantBytes), <-sent)
				assert.NotEmpty(t, b.Header().Get("X-Satellite-Signature"))
				assert.NotEqual(t, a.Header().Get("X-Satellite-Signature"), b.Header().Get("X-Satellite-Signature"))
				n, _, _, err := q.backlog()
				require.NoError(t, err)
				assert.Equal(t, tc.wantFiles, n)
			})
		})
	}
}

func TestClaimedBatchesRemainDurableAcrossImporters(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	first, err := newDiskQueue(dir, 4096, 2)
	require.NoError(t, err)
	second, err := newDiskQueue(dir, 4096, 2)
	require.NoError(t, err)
	raw := testQueueGzip(t)
	a, err := first.enqueue(ctx, "node", strings.Repeat("ab", 24), raw)
	require.NoError(t, err)
	b, err := first.enqueue(ctx, "node", strings.Repeat("cd", 24), raw)
	require.NoError(t, err)
	one, err := first.claim(ctx)
	require.NoError(t, err)
	require.NotNil(t, one)
	defer one.file.Close()
	require.Equal(t, a, one.ID)
	two, err := second.claim(ctx)
	require.NoError(t, err)
	require.NotNil(t, two)
	defer two.file.Close()
	require.Equal(t, b, two.ID)
	none, err := first.claim(ctx)
	require.NoError(t, err)
	assert.Nil(t, none)
	_, err = second.enqueue(ctx, "node", strings.Repeat("ab", 24), raw)
	assert.ErrorIs(t, err, errQueueReplay)
	_, err = second.enqueue(ctx, "node", strings.Repeat("ef", 24), raw)
	assert.ErrorIs(t, err, errQueueFull)
	// An importer can exit without creating a marker or cleaning up a lease.
	require.NoError(t, one.file.Close())
	recovered, err := second.next(ctx)
	require.NoError(t, err)
	require.Equal(t, &diskBatch{ID: a, Node: "node", Raw: raw}, recovered)
}

type importTransport func(*http.Request) (*http.Response, error)

func (f importTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestParallelImportDrainsSignedBatchesAndRetainsFailures(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := newDiskQueue(t.TempDir(), 4096, 8)
		require.NoError(t, err)
		for i := 1; i <= 8; i++ {
			raw, err := service.EncodeSatelliteSyncBody([]byte(fmt.Sprintf(`{"version":1,"mode":"traces","events":[{"id":%d,"kind":"trace"}]}`, i)))
			require.NoError(t, err)
			_, err = q.enqueue(t.Context(), "node", fmt.Sprintf("%048x", i), raw)
			require.NoError(t, err)
		}
		issued := make(chan int, 8)
		release := make(chan struct{})
		transport := importTransport(func(r *http.Request) (*http.Response, error) {
			defer r.Body.Close()
			var envelope struct {
				Events []struct {
					ID int `json:"id"`
				} `json:"events"`
			}
			if err := common.DecodeJson(r.Body, &envelope); err != nil {
				return nil, err
			}
			id := envelope.Events[0].ID
			issued <- id
			if id != 3 {
				select {
				case <-release:
				case <-r.Context().Done():
					return nil, r.Context().Err()
				}
			}
			body := fmt.Sprintf(`{"version":1,"acknowledged":[%d]}`, id)
			reply := &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
			if id != 3 {
				reply.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(testInboxSecret, "response", "node", r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), []byte(body)))
			}
			return reply, nil
		})
		s := &inbox{q: q, peers: map[string]string{"node": testInboxSecret}, target: "http://127.0.0.1" + service.SatelliteSyncPath, client: &http.Client{Transport: transport}}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		stopped := make(chan struct{})
		go func() {
			defer close(stopped)
			// Leave capacity to prefetch later batches behind the first posts.
			s.runImporter(ctx, maxImportWorkers, defaultTraceStarts)
		}()
		require.Equal(t, 1, <-issued)
		require.Equal(t, 2, <-issued)
		require.Equal(t, 3, <-issued)
		synctest.Wait()
		// The unsigned receipt must throttle admission, leaving batches 1 and 2 in flight.
		time.Sleep(2 * time.Second)
		assert.Empty(t, issued)
		cancel()
		synctest.Wait()
		select {
		case <-stopped:
			t.Fatal("importer abandoned accepted work during shutdown")
		default:
		}
		close(release)
		<-stopped
		assert.Empty(t, issued, "shutdown must release prefetched batches without posting them")
		count, _, _, err := q.backlog()
		require.NoError(t, err)
		assert.Equal(t, 6, count)
		assert.EqualValues(t, 2, s.progress.current.Batches)
		assert.EqualValues(t, 2, s.progress.current.Events)
		assert.NotZero(t, s.progress.current.LastFailureAt)
		head, err := q.next(t.Context())
		require.NoError(t, err)
		require.NotNil(t, head)
		plain, err := service.DecodeSatelliteSyncBody(head.Raw, "gzip")
		require.NoError(t, err)
		assert.Contains(t, string(plain), `"id":4`)
		time.Sleep(30 * time.Second)
		head, err = q.next(t.Context())
		require.NoError(t, err)
		require.NotNil(t, head)
		plain, err = service.DecodeSatelliteSyncBody(head.Raw, "gzip")
		require.NoError(t, err)
		assert.Contains(t, string(plain), `"id":3`)
	})
}

func TestSenderTracksOnlyConfirmedReferencesWithinLogicalBudget(t *testing.T) {
	one, two := []byte("first record"), []byte("other record")
	sender := newDeltaCache(len(one))
	cold := newDeltaCache(0)
	_, first, err := sender.encode(one)
	require.NoError(t, err)
	_, second, err := sender.encode(two)
	require.NoError(t, err)
	// Only the second upload has been acknowledged so far.
	sender.acknowledge(second)
	wire, _, err := sender.encode(one)
	require.NoError(t, err)
	got, err := cold.decode(wire)
	require.NoError(t, err)
	assert.Equal(t, one, got)
	ref, _, err := sender.encode(two)
	require.NoError(t, err)
	_, err = cold.decode(ref)
	assert.ErrorIs(t, err, errMissingChunk)
	_, err = sender.decode(ref)
	assert.ErrorIs(t, err, errMissingChunk, "the transmitter should not retain the body")
	sender.acknowledge(first)
	wire, _, err = sender.encode(two)
	require.NoError(t, err)
	got, err = cold.decode(wire)
	require.NoError(t, err)
	assert.Equal(t, two, got)

	// Large windows are opt-in on both ends. A peer rollback must retire
	// references outside the smaller window, even after a successful transfer.
	archive := newDeltaCache(320 << 20)
	archive.setSenderHistory(2048, 4096)
	entry := deltaRecord{size: 128 << 20, literal: true}
	for i := range 4 {
		entry.digest[0] = byte(i)
		archive.acknowledge([]deltaRecord{entry})
	}
	initial := deltaDigest{}
	assert.NotZero(t, archive.lookup(initial).size)
	assert.Nil(t, archive.lookup(initial).data)
	archive.setSenderHistory(2048, 0)
	assert.Zero(t, archive.lookup(initial).size, "legacy peer only guarantees the default window")
	assert.NotZero(t, archive.lookup(entry.digest).size)
	archive.setSenderHistory(2048, 512)
	assert.NotZero(t, archive.lookup(entry.digest).size)
	archive.setSenderHistory(4096, -1)
	assert.NotZero(t, archive.lookup(entry.digest).size)
}

func TestImportExpansionWaitsForOtherBatchesBeforeCrossingLimit(t *testing.T) {
	// A tiny last member makes the gzip trailer an unsafe size estimate.
	first := bytes.Repeat([]byte("x"), parallelBatchLimit)
	raw, err := service.EncodeSatelliteSyncBody(first)
	require.NoError(t, err)
	last, err := service.EncodeSatelliteSyncBody([]byte("z"))
	require.NoError(t, err)
	raw = append(raw, last...)
	synctest.Test(t, func(t *testing.T) {
		q, err := newDiskQueue(t.TempDir(), 64<<20, 8)
		require.NoError(t, err)
		defer q.Close()
		_, err = q.enqueue(t.Context(), "node", fmt.Sprintf("%048x", 1), raw)
		require.NoError(t, err)
		raw[len(raw)-8] ^= 1
		_, err = q.enqueue(t.Context(), "node", fmt.Sprintf("%048x", 2), raw)
		require.NoError(t, err)
		prefetch := func() *preparedImport {
			claim, err := q.claim(t.Context())
			require.NoError(t, err)
			require.NotNil(t, claim)
			p := &preparedImport{batchClaim: claim, prepared: make(chan struct{})}
			t.Cleanup(p.close)
			p.prepare(t.Context(), parallelBatchLimit)
			close(p.prepared)
			return p
		}
		w := &importWindow{active: 1, done: make(chan importResult, 1)}
		p := prefetch()
		finished := make(chan struct{})
		go func() {
			defer close(finished)
			w.awaitPreparation(t.Context(), p)
		}()
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("oversized expansion overlapped an in-flight import")
		default:
		}
		w.done <- importResult{}
		<-finished
		require.NoError(t, p.err)
		decoded := p.plain.Bytes()
		require.Len(t, decoded, len(first)+1)
		assert.True(t, bytes.Equal(first, decoded[:len(first)]))
		assert.Equal(t, byte('z'), decoded[len(first)])
		corrupt := prefetch()
		w.awaitPreparation(t.Context(), corrupt)
		assert.ErrorIs(t, corrupt.err, gzip.ErrChecksum)
	})
}

// The old publisher uses .partial + rename and a separate process can still
// own a claimed batch while a replacement starts. Never require a migration.
func TestQueueFollowsLegacyPublicationAndRecovery(t *testing.T) {
	ctx, dir := t.Context(), t.TempDir()
	raw := testQueueGzip(t)
	q, err := newDiskQueue(dir, int64(len(raw)), 4)
	require.NoError(t, err)
	t.Cleanup(q.Close)
	nonce := strings.Repeat("09", 24)
	prefix := fmt.Sprintf("%019d.node.%x.", time.Now().UnixNano(), sha256.Sum256([]byte("node."+nonce)))
	id := prefix + batchChecksum(prefix, raw)
	path := filepath.Join(dir, id+".gz")
	require.NoError(t, os.WriteFile(filepath.Join(dir, ".partial"), raw, 0600))
	require.NoError(t, os.Rename(filepath.Join(dir, ".partial"), path))
	_, err = q.enqueue(ctx, "node", nonce, raw)
	require.ErrorIs(t, err, errQueueReplay)
	_, err = q.enqueue(ctx, "node", strings.Repeat("10", 24), raw)
	require.ErrorIs(t, err, errQueueFull)
	b, err := q.next(ctx)
	require.NoError(t, err)
	require.NotNil(t, b)
	assert.Equal(t, id, b.ID)
	assert.Equal(t, raw, b.Raw)

	// Invalidate the directory view while an already published gzip exists.
	// A malformed entry must never make it possible to bypass capacity.
	bad := filepath.Join(dir, "unrecognized")
	require.NoError(t, os.WriteFile(bad, []byte("unrelated"), 0600))
	_, _, _, err = q.backlog()
	require.Error(t, err)
	require.NoError(t, os.Remove(bad))
	count, size, _, err := q.backlog()
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.EqualValues(t, len(raw), size)
	require.NoError(t, os.WriteFile(filepath.Join(dir, id+".ack"), nil, 0600))
	require.NoError(t, os.Remove(path))
	count, size, _, err = q.backlog()
	require.NoError(t, err)
	assert.Zero(t, count)
	assert.Zero(t, size)
	_, err = q.enqueue(ctx, "node", nonce, raw)
	assert.ErrorIs(t, err, errQueueReplay)
	_, err = q.enqueue(ctx, "node", strings.Repeat("10", 24), raw)
	require.NoError(t, err)
}

// Replication shares its server budget with other lanes. Fast ACKs may
// overlap, but the rolling budget cannot be spent twice across a boundary.
func TestImportBudgetWaitsOnlyForRequiredCapacity(t *testing.T) {
	t.Setenv("TRACE_IMPORT_INFLIGHT_MIB", "")
	synctest.Test(t, func(t *testing.T) {
		w := importWindow{control: newImportControl(12, 8), active: 2, done: make(chan importResult, 2), inflightBytes: 2 * parallelBatchLimit}
		// A third full batch would exceed the receiver's byte budget. A
		// smaller one could use the remaining space without draining all work.
		assert.True(t, w.awaitStart(t.Context(), 12, service.SatelliteSyncBodyLimit-2*parallelBatchLimit))
		granted := make(chan bool, 1)
		go func() { granted <- w.awaitStart(t.Context(), 12, parallelBatchLimit) }()
		synctest.Wait()
		require.Empty(t, granted)
		w.done <- importResult{plainBytes: parallelBatchLimit, duration: time.Second}
		require.True(t, <-granted)
		assert.Equal(t, 1, w.active)
	})
	t.Run("only dedicated importers may overlap extra batches", func(t *testing.T) {
		for _, cfg := range []struct {
			rate     int
			budget   string
			expected int
		}{{5, "144", 5}, {8, "144", 9}, {8, "4096", 5}, {8, "invalid", 5}} {
			t.Setenv("TRACE_IMPORT_INFLIGHT_MIB", cfg.budget)
			control := newImportControl(12, cfg.rate)
			for step := range 8 {
				for range 12 {
					control.observe(importResult{duration: time.Second, plainBytes: 16 << 20})
				}
				control.adjust(time.Unix(int64(step)*5, 0), 100, hostLoad{})
			}
			if cfg.rate > defaultTraceStarts {
				assert.Equal(t, cfg.expected, control.limit, cfg.budget)
			}
			// Capacity is an independent ceiling even for very fast receipts.
			control.limit = 12
			synctest.Test(t, func(t *testing.T) {
				w := importWindow{control: control, active: cfg.expected - 1, inflightBytes: int64(cfg.expected-1) << 24, done: make(chan importResult, 1)}
				granted := make(chan bool, 1)
				go func() { granted <- w.awaitStart(t.Context(), 12, (16<<20)+1) }()
				synctest.Wait()
				require.Empty(t, granted)
				w.done <- importResult{plainBytes: 16 << 20, duration: time.Second}
				require.True(t, <-granted)
				assert.Equal(t, cfg.expected-2, w.active)
			})
		}
	})
}

func TestTraceAdmissionRespondsToLoadAndReceipts(t *testing.T) {
	at := time.Unix(100, 0)
	c := newImportControl(12, defaultTraceStarts)
	c.adjust(at, 40, hostLoad{})
	require.Equal(t, 3, c.limit)
	for range 4 {
		c.observe(importResult{duration: 100 * time.Millisecond})
	}
	c.adjust(at.Add(5*time.Second), 40, hostLoad{})
	assert.Equal(t, 4, c.limit)
	assert.Less(t, c.started(at).Sub(at), 200*time.Millisecond)
	for i := 1; i <= 4; i++ {
		next := c.started(at.Add(time.Duration(i) * 50 * time.Millisecond))
		if i == 4 {
			assert.Equal(t, at.Add(time.Second), next)
		}
	}
	dedicated := newImportControl(12, 8)
	for i := range 8 {
		attempt := at.Add(time.Duration(i) * 100 * time.Millisecond)
		next := dedicated.started(attempt)
		if i < 7 {
			assert.True(t, next.Before(at.Add(time.Second)))
		} else {
			assert.Equal(t, at.Add(time.Second), next)
		}
	}
	for range 3 {
		dedicated.observe(importResult{duration: time.Second})
	}
	dedicated.adjust(at.Add(5*time.Second), 40, hostLoad{})
	assert.Greater(t, dedicated.limit, 3)
	dedicated.observe(importResult{duration: 3 * time.Second})
	dedicated.adjust(at.Add(10*time.Second), 40, hostLoad{})
	assert.Equal(t, 2, dedicated.limit)
	dedicated.observe(importResult{duration: 6 * time.Second})
	assert.Equal(t, 1, dedicated.limit)
	t.Run("healthy large receipts keep dedicated lanes open", func(t *testing.T) {
		worker := newImportControl(12, 8)
		worker.adjust(at, 1, hostLoad{})
		assert.Equal(t, 3, worker.limit)
		for range 3 {
			worker.observe(importResult{plainBytes: 15 << 20, duration: 2200 * time.Millisecond})
		}
		worker.adjust(at.Add(5*time.Second), 90, hostLoad{})
		assert.Equal(t, 4, worker.limit)
		for _, load := range []hostLoad{{busy: true}, {memoryHigh: true}} {
			underLoad := worker
			underLoad.observe(importResult{plainBytes: 15 << 20, duration: 1500 * time.Millisecond})
			underLoad.adjust(at.Add(10*time.Second), 90, load)
			assert.Equal(t, 2, underLoad.limit)
		}
		worker.observe(importResult{plainBytes: 1 << 20, duration: 2200 * time.Millisecond})
		worker.adjust(at.Add(10*time.Second), 90, hostLoad{})
		assert.Equal(t, 2, worker.limit)
		worker.observe(importResult{plainBytes: 16 << 20, duration: time.Second, failed: true})
		worker.adjust(at.Add(15*time.Second), 90, hostLoad{})
		assert.Equal(t, 1, worker.limit)
	})
	for _, load := range []hostLoad{{busy: true}, {memoryHigh: true}} {
		throttled := c
		throttled.adjust(at.Add(10*time.Second), 40, load)
		assert.Less(t, throttled.limit, c.limit)
	}
	c.observe(importResult{duration: 2 * time.Second})
	c.adjust(at.Add(15*time.Second), 40, hostLoad{})
	assert.Less(t, c.limit, 4)
	c.observe(importResult{failed: true})
	assert.Equal(t, 1, c.limit)
}

// A new egress can relay both generations of signed envelopes while the
// original sender drains. Deleting the file must revoke the previous key.
func TestTraceCutoverPreservesReceiptsAndReplayProtection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "previous")
	t.Setenv("SATELLITE_SYNC_PREVIOUS_FILE", path)
	now := time.Now().Unix()
	prev, err := common.Marshal(map[string]any{"node": "node", "secret": testInboxSecret, "from": now - 5, "until": now + 600})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(path, prev, 0600))
	current := strings.Repeat("new-fixture-", 4)
	peers := map[string]string{"node": current}
	q, err := newDiskQueue(t.TempDir(), 4096, 4)
	require.NoError(t, err)
	defer q.Close()
	receiver := &inbox{q: q, peers: peers, slots: make(chan struct{}, 1)}
	server := httptest.NewServer(receiver)
	defer server.Close()
	out := &inbox{sending: true, peers: peers, slots: make(chan struct{}, 1), target: server.URL + service.SatelliteSyncPath, client: server.Client()}
	raw := testQueueGzip(t)
	send := func(key string, id int, want int) {
		t.Helper()
		nonce := fmt.Sprintf("%048x", id)
		req := testInboxRequest(raw, nonce, now)
		stamp := req.Header.Get("X-Satellite-Time")
		req.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(key, "trace-admission", "node", stamp, nonce, nil))
		req.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(key, "trace-gzip", "node", stamp, nonce, raw))
		rr := httptest.NewRecorder()
		out.ServeHTTP(rr, req)
		require.Equal(t, want, rr.Code)
		if want == http.StatusOK {
			assert.Equal(t, service.SatelliteSyncSignature(key, "trace-receipt", "node", stamp, nonce, rr.Body.Bytes()), rr.Header().Get("X-Satellite-Signature"))
		}
	}
	send(testInboxSecret, 1, http.StatusOK)
	send(current, 1, http.StatusConflict)
	send(current, 2, http.StatusOK)
	require.NoError(t, os.Remove(path))
	send(testInboxSecret, 3, http.StatusUnauthorized)
	send(current, 3, http.StatusOK)
	count, _, _, err := q.backlog()
	require.NoError(t, err)
	assert.Equal(t, 3, count)
}

// Stored batches and committed events are separate milestones. Merely
// claiming a batch does not count as a successful database import.
func TestTraceProgressReportsDurableAndPendingBatches(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		q, err := newDiskQueue(t.TempDir(), 4096, 8)
		require.NoError(t, err)
		defer q.Close()
		dir := t.TempDir()
		receiver := &inbox{q: q, peers: map[string]string{"node": testInboxSecret}, slots: make(chan struct{}, 1)}
		worker := &inbox{q: q}
		ctx, cancel := context.WithCancel(t.Context())
		var reporters sync.WaitGroup
		defer reporters.Wait()
		defer cancel()
		reporters.Go(func() { worker.reportProgress(ctx, dir, "import") })
		reporters.Go(func() { receiver.reportProgress(ctx, dir, "receive") })
		synctest.Wait()
		raw := testQueueGzip(t)
		for _, status := range []int{http.StatusOK, http.StatusConflict} {
			req := testInboxRequest(raw, strings.Repeat("1a", 24), time.Now().Unix())
			rr := httptest.NewRecorder()
			receiver.ServeHTTP(rr, req)
			require.Equal(t, status, rr.Code)
		}
		claim, err := q.claim(ctx)
		require.NoError(t, err)
		require.NotNil(t, claim)
		defer claim.file.Close()
		time.Sleep(5 * time.Second)
		synctest.Wait()
		read := func(mode string) service.TraceInboxStage {
			t.Helper()
			data, err := os.ReadFile(filepath.Join(dir, mode+".json"))
			require.NoError(t, err)
			assert.NotContains(t, string(data), testInboxSecret)
			assert.NotContains(t, string(data), claim.ID)
			var stage service.TraceInboxStage
			require.NoError(t, common.Unmarshal(data, &stage))
			return stage
		}
		r := read("receive")
		assert.EqualValues(t, 1, r.Batches)
		assert.EqualValues(t, 1, r.WindowBatches)
		assert.EqualValues(t, 5, r.WindowSeconds)
		assert.False(t, r.Failed)
		i := read("import")
		require.NotNil(t, i.Queue)
		assert.Equal(t, 1, i.Queue.Batches)
		assert.EqualValues(t, len(raw), i.Queue.Bytes)
		assert.EqualValues(t, 4096, i.Queue.MaxBytes)
		assert.Equal(t, time.Now().Unix()-5, i.Queue.OldestAt)
		assert.Zero(t, i.Batches)
	})
}
