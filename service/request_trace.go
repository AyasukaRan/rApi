package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"

	"github.com/gin-gonic/gin"
)

// requestTraceContextKey holds the collector for the request being served.
const requestTraceContextKey = "request_trace_collector"

// requestTraceIdContextKey holds the trace id on its own. The log write can run
// on a copied context, or after the collector has been torn down, and losing
// the id there would leave the stored payloads unreachable.
const requestTraceIdContextKey = "request_trace_id"

// redactedHeaderNames are headers whose entire value is a credential. They are
// replaced wholesale rather than scrubbed, because a partial match would leave
// the surrounding scheme and any unrecognized credential format intact.
var redactedHeaderNames = map[string]struct{}{
	"authorization":          {},
	"proxy-authorization":    {},
	"x-api-key":              {},
	"api-key":                {},
	"x-goog-api-key":         {},
	"x-amz-security-token":   {},
	"mj-api-secret":          {},
	"cookie":                 {},
	"set-cookie":             {},
	"x-gateway-secret":       {},
	"sec-websocket-protocol": {},
}

const redactedPlaceholder = "[REDACTED]"

// minRedactableSecretLength keeps the value scan from matching short strings
// that happen to appear in ordinary payload text.
const minRedactableSecretLength = 8

// traceBuffer keeps a payload's head and tail within a byte budget, eliding the
// middle. Head-only truncation is wrong here: a streamed response carries its
// usage block and finish_reason at the very end, which is usually the part an
// administrator opened the trace to read.
type traceBuffer struct {
	head            []byte
	tail            []byte
	allocationLimit int // maximum combined backing capacity of head and tail
	headCap         int
	tailCap         int
	tailStart       int
	total           int64
}

func newTraceBuffer(limit int) *traceBuffer {
	if limit < 1024 {
		limit = 1024
	}
	headCap := limit / 2
	return &traceBuffer{headCap: headCap, tailCap: limit - headCap, allocationLimit: limit}
}

func (b *traceBuffer) Write(p []byte) {
	if len(p) == 0 {
		return
	}
	b.total += int64(len(p))
	if room := b.headCap - len(b.head); room > 0 {
		take := min(room, len(p))
		if needed := len(b.head) + take; needed > cap(b.head) {
			head := make([]byte, len(b.head), min(b.headCap, b.allocationLimit-cap(b.tail), max(needed, 2*cap(b.head))))
			copy(head, b.head)
			b.head = head
		}
		b.head = append(b.head, p[:take]...)
		p = p[take:]
		if len(p) == 0 {
			return
		}
	}
	if len(p) >= b.tailCap {
		if cap(b.tail) < b.tailCap {
			b.tail = make([]byte, b.tailCap)
		} else {
			b.tail = b.tail[:b.tailCap]
		}
		copy(b.tail, p[len(p)-b.tailCap:])
		b.tailStart = 0
		return
	}
	if room := b.tailCap - len(b.tail); room > 0 {
		take := min(room, len(p))
		if needed := len(b.tail) + take; needed > cap(b.tail) {
			tail := make([]byte, len(b.tail), min(b.tailCap, b.allocationLimit-cap(b.head), max(needed, 2*cap(b.tail))))
			copy(tail, b.tail)
			b.tail = tail
		}
		b.tail = append(b.tail, p[:take]...)
		p = p[take:]
	}
	// A fixed-size ring avoids retaining the full backing array of a large
	// Write, and avoids shifting the whole tail for every streamed frame.
	if len(p) > 0 {
		n := copy(b.tail[b.tailStart:], p)
		copy(b.tail, p[n:])
		b.tailStart = (b.tailStart + len(p)) % b.tailCap
	}
}

// Payload reports the retained bytes and whether anything was dropped. When the
// whole payload fit, head and tail concatenate back to it exactly.
func (b *traceBuffer) Payload() (string, int64, bool) {
	return b.payload(nil)
}

func (b *traceBuffer) payload(redactor *requestTraceCollector) (string, int64, bool) {
	head := b.head
	tail := b.tail
	if b.tailStart > 0 {
		tail = make([]byte, len(b.tail))
		n := copy(tail, b.tail[b.tailStart:])
		copy(tail[n:], b.tail[:b.tailStart])
	}
	truncated := b.total > int64(len(head)+len(tail))
	var payload string
	if !truncated {
		// Join before decoding: the head/tail split can be inside a valid rune
		// even when the complete payload fits and no bytes were discarded.
		payload = string(head) + string(tail)
		if redactor != nil {
			payload = redactor.scrub(payload)
		}
	} else {
		// Trim only incomplete characters at the elision boundaries. Otherwise
		// PostgreSQL rejects the partial UTF-8 sequence and loses the trace leg.
		if len(head) > 0 {
			start := len(head) - 1
			for start > 0 && !utf8.RuneStart(head[start]) {
				start--
			}
			if !utf8.FullRune(head[start:]) {
				head = head[:start]
			}
		}
		for len(tail) > 0 && !utf8.RuneStart(tail[0]) {
			tail = tail[1:]
		}
		elided := b.total - int64(len(head)+len(tail))
		var builder strings.Builder
		if redactor != nil {
			builder.WriteString(redactor.scrubPreviewEdge(string(head), true))
		} else {
			builder.Write(head)
		}
		builder.WriteString("\n\n... [")
		builder.WriteString(strconv.FormatInt(elided, 10))
		builder.WriteString(" bytes elided] ...\n\n")
		if redactor != nil {
			builder.WriteString(redactor.scrubPreviewEdge(string(tail), false))
		} else {
			builder.Write(tail)
		}
		payload = builder.String()
	}
	// Upstreams can mislabel arbitrary bytes as text. Normalize only the saved
	// diagnostic copy; UTF-8 and NUL restrictions must not affect the relay.
	return normalizeTraceText(payload), b.total, truncated
}

// traceSink accepts captured bytes. Text payloads go to a traceBuffer that
// keeps head and tail; binary payloads go to a traceObjectBuffer that keeps the
// whole thing or nothing, because half an audio file will not play.
type traceSink interface {
	Write(p []byte)
}

// traceObjectBuffer holds a binary payload destined for object storage. It
// stops collecting once the budget is exceeded and drops what it had: a
// truncated media file is not something an administrator can open, so keeping
// part of it only costs memory and storage.
type traceObjectBuffer struct {
	memory   traceBufferReservation
	data     []byte
	limit    int
	total    int64
	overflow bool
}

func newTraceObjectBuffer(limit int) *traceObjectBuffer {
	return &traceObjectBuffer{limit: limit}
}

func (b *traceObjectBuffer) Write(p []byte) {
	b.total += int64(len(p))
	if b.overflow {
		return
	}
	needed := len(b.data) + len(p)
	if common.RequestBodyDiskPressure() || needed > b.limit || !b.memory.grow(needed, b.limit) {
		b.overflow = true
		b.Close()
		return
	}
	if needed > cap(b.data) {
		data := make([]byte, len(b.data), b.memory.size)
		copy(data, b.data)
		b.data = data
	}
	b.data = append(b.data, p...)
}

func (b *traceObjectBuffer) Close() {
	b.data = nil
	b.memory.release()
}

// traceLeg is one captured direction. Streaming legs keep a live buffer that is
// only turned into a payload once the exchange is over.
type traceLeg struct {
	record       *model.RequestTrace
	buffer       *traceCaptureBuffer
	object       *traceObjectBuffer
	source       io.ReadCloser
	sourceMemory traceBufferReservation
	// objectContentType is the media type the payload was served with, kept so
	// the viewer can play or display it rather than offering a blind download.
	objectContentType string
}

// The decision is shared with copied log contexts without retaining any body
// buffers. It can only transition from pending to retained, even across retries.
type traceReference struct {
	id          string
	keep        atomic.Bool
	complete    atomic.Bool
	limitStatus atomic.Int32
}

type requestTraceCollector struct {
	reference *traceReference
	mu        sync.Mutex
	traceId   string
	format    string
	userID    int
	legs      []*traceLeg
	clientTo  *traceCaptureBuffer
	// secrets are scrubbed out of every header value, URL and body before
	// anything is stored. Collected as the request progresses because the
	// channel key is only known once a channel has been picked.
	secrets []string
}

// addSecret registers a credential and the escaped spellings it takes on once
// it is interpolated into a URL. A key containing "+", "/" or "=" reaches the
// wire percent-encoded, and matching only the raw form would miss it — the same
// reason sanitizeFetchModelsError expands both escapes.
func (t *requestTraceCollector) addSecret(secret string) {
	if len(secret) < minRedactableSecretLength {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	for _, form := range []string{secret, url.QueryEscape(secret), url.PathEscape(secret)} {
		if slices.Contains(t.secrets, form) {
			continue
		}
		t.secrets = append(t.secrets, form)
	}
}

func (t *requestTraceCollector) scrub(value string) string {
	for _, secret := range t.secrets {
		if strings.Contains(value, secret) {
			value = strings.ReplaceAll(value, secret, redactedPlaceholder)
		}
	}
	return value
}

// A credential crossing the elision is no longer a complete string. Mask its
// visible prefix at the end of the head and its visible suffix at the tail.
func (t *requestTraceCollector) scrubPreviewEdge(text string, head bool) string {
	text = t.scrub(text)
	overlap := 0
	for _, secret := range t.secrets {
		limit := min(len(text), len(secret)-1)
		for n := limit; n > overlap; n-- {
			if (head && strings.HasSuffix(text, secret[:n])) || (!head && strings.HasPrefix(text, secret[len(secret)-n:])) {
				overlap = n
				break
			}
		}
	}
	if overlap == 0 {
		return text
	}
	if head {
		return text[:len(text)-overlap] + redactedPlaceholder
	}
	return redactedPlaceholder + text[overlap:]
}

// encodeHeaders renders a header map as JSON with every credential removed.
// Multi-value headers are preserved as arrays; the lossy flattened copy on
// RelayInfo is deliberately not used.
//
// extraRedacted names headers the operator set through a channel's header
// override. Their values cannot be enumerated — an override commonly carries a
// provider key under a vendor-specific name such as ocp-apim-subscription-key —
// so the whole value is dropped. An override that carries something harmless
// like User-Agent loses it from the trace, which is the right way to be wrong.
func (t *requestTraceCollector) encodeHeaders(header http.Header, extraRedacted map[string]struct{}) string {
	if len(header) == 0 {
		return ""
	}
	encoded := make(map[string][]string, len(header))
	for name, values := range header {
		lowered := strings.ToLower(name)
		_, redacted := redactedHeaderNames[lowered]
		if !redacted {
			_, redacted = extraRedacted[lowered]
		}
		if redacted {
			encoded[name] = []string{redactedPlaceholder}
			continue
		}
		scrubbed := make([]string, 0, len(values))
		for _, value := range values {
			scrubbed = append(scrubbed, t.scrub(value))
		}
		encoded[name] = scrubbed
	}
	rendered, err := common.Marshal(encoded)
	if err != nil {
		return ""
	}
	return string(rendered)
}

// bodyCapturable rejects payloads that would put binary in a text column.
// Uploads and audio/image responses carry no readable content and would blow
// the cap on their own.
func bodyCapturable(contentType string) bool {
	normalized := strings.ToLower(strings.TrimSpace(contentType))
	if normalized == "" {
		// A missing Content-Type on a relay body is almost always JSON that an
		// adaptor built itself; capturing it is what makes the trace useful.
		return true
	}
	for _, prefix := range []string{"application/json", "text/", "application/x-ndjson", "application/xml"} {
		if strings.HasPrefix(normalized, prefix) {
			return true
		}
	}
	return false
}

// headerOverrideNames lists the header names a channel's override sets, lowered
// for comparison. Passthrough directives are skipped: they are wildcards rather
// than header names, and the headers they copy are covered by the standard list.
func headerOverrideNames(info *relaycommon.RelayInfo) map[string]struct{} {
	if info == nil {
		return nil
	}
	override := relaycommon.GetEffectiveHeaderOverride(info)
	if len(override) == 0 {
		return nil
	}
	names := make(map[string]struct{}, len(override))
	for name := range override {
		lowered := strings.ToLower(strings.TrimSpace(name))
		if lowered == "" || strings.Contains(lowered, "*") || strings.Contains(lowered, ":") {
			continue
		}
		names[lowered] = struct{}{}
	}
	return names
}

func traceCollectorFrom(c *gin.Context) *requestTraceCollector {
	if c == nil {
		return nil
	}
	cached, exists := c.Get(requestTraceContextKey)
	if !exists {
		return nil
	}
	collector, _ := cached.(*requestTraceCollector)
	return collector
}

// A known admission rejection can finish with an error HTTP status without
// constituting an exchange failure. Never clear an earlier failure or a full trace.
func recordTraceRejection(c *gin.Context, err *types.NewAPIError) {
	collector := traceCollectorFrom(c)
	if collector == nil || collector.reference == nil {
		return
	}
	if perfmetrics.IsLocalLimitRejection(err) {
		collector.reference.limitStatus.Store(int32(err.StatusCode))
		return
	}
	collector.reference.keep.Store(true)
}

// An earlier failure still matters when a later attempt succeeds.
func retainFailedTrace(c *gin.Context) {
	if collector := traceCollectorFrom(c); collector != nil && collector.reference != nil {
		collector.reference.keep.Store(true)
	}
}

// A client can close its connection as soon as the last byte arrives. A
// subsequent context cancellation during settlement is not a failed exchange.
// An explicit error, including one recorded before completion, always wins.
func markTraceResponseComplete(c *gin.Context) {
	if t := traceCollectorFrom(c); t != nil && t.reference != nil {
		t.reference.complete.Store(true)
	}
}

func retainCanceledTrace(c *gin.Context) {
	if c == nil || c.Request == nil || c.Request.Context().Err() == nil {
		return
	}
	if t := traceCollectorFrom(c); t != nil && t.reference != nil && !t.reference.complete.Load() {
		t.reference.keep.Store(true)
	}
}

// BeginRequestTrace returns a capture id so the caller can register cleanup.
// Only RequestTraceId exposes a link for a request that will be retained.
//
// The client's response is teed here rather than in a middleware because
// router.Use on the relay router applies to the whole engine, which would wrap
// the admin API and the frontend bundle as well.
func BeginRequestTrace(c *gin.Context, relayFormat string) string {
	if !common.RequestTraceEnabled || c == nil || c.Request == nil {
		return ""
	}
	collector := &requestTraceCollector{
		traceId:  common.NewRequestId(),
		format:   relayFormat,
		userID:   c.GetInt("id"),
		clientTo: newTraceCaptureBuffer(common.RequestTraceMaxBytes),
	}
	collector.reference = &traceReference{id: collector.traceId}
	collector.reference.keep.Store(!common.RequestTraceErrorsOnlyEnabled.Load() && !model.UserTraceErrorsOnly(collector.userID))
	if tokenKey := common.GetContextKeyString(c, constant.ContextKeyTokenKey); tokenKey != "" {
		collector.addSecret(tokenKey)
	}
	c.Set(requestTraceContextKey, collector)
	c.Set(requestTraceIdContextKey, collector.reference)
	c.Writer = &traceResponseWriter{ResponseWriter: c.Writer, collector: collector}
	return collector.traceId
}

// RequestTraceId reports the trace recorded for this request, or "".
func RequestTraceId(c *gin.Context) string {
	if c == nil {
		return ""
	}
	value, _ := c.Get(requestTraceIdContextKey)
	ref, _ := value.(*traceReference)
	if ref == nil || !ref.keep.Load() {
		return ""
	}
	return ref.id
}

// CaptureUpstreamRequest records what new-api actually sent to the provider:
// the final URL, the final headers after channel setup and header overrides,
// and the serialized body after model mapping, format conversion, field
// stripping and parameter overrides.
func CaptureUpstreamRequest(c *gin.Context, info *relaycommon.RelayInfo, req *http.Request) {
	collector := traceCollectorFrom(c)
	if collector == nil || req == nil {
		return
	}
	if info != nil && info.ApiKey != "" {
		collector.addSecret(info.ApiKey)
	}

	record := &model.RequestTrace{
		TraceId:   collector.traceId,
		Direction: model.TraceDirectionUpstreamRequest,
		Method:    req.Method,
		Format:    collector.format,
	}
	if req.URL != nil {
		record.Url = collector.scrub(relaycommon.SanitizeURLForLog(req.URL.String()))
	}
	if info != nil {
		if info.RetryIndex > 0 {
			retainFailedTrace(c)
		}
		record.Attempt = info.RetryIndex
		record.ChannelId = info.ChannelId
		record.Format = string(info.GetFinalRequestRelayFormat())
	}
	record.Headers = collector.encodeHeaders(req.Header, headerOverrideNames(info))

	leg := &traceLeg{record: record}
	contentType := req.Header.Get("Content-Type")
	if req.GetBody != nil && (bodyCapturable(contentType) || objectCapturable(contentType)) {
		size := req.ContentLength
		if size == 0 && req.Body != nil && req.Body != http.NoBody {
			size = -1
		}
		leg.retainBody(contentType, size, req.GetBody)
	}

	collector.mu.Lock()
	collector.legs = append(collector.legs, leg)
	collector.mu.Unlock()
}

// Independent readers outlive request storage cleanup; read them only in the
// persistence workers instead of scanning the full body before contacting upstream.
func (leg *traceLeg) retainBody(contentType string, size int64, open func() (io.ReadCloser, error)) {
	if bodyCapturable(contentType) {
		leg.buffer = newTraceCaptureBuffer(common.RequestTraceMaxBytes)
	} else {
		leg.object = newTraceObjectBuffer(common.RequestTraceMaxObjectBytes)
		leg.objectContentType = contentType
	}
	if size == 0 {
		return
	}
	// Long-running upstream readers compete with both streaming responses
	// and the client's original input, which is retained only at completion.
	// Keep separate, bounded headroom before falling back to the shared pool.
	// No reads here: the writer queue still counts the full retained input.
	if leg.buffer != nil && size > traceSmallJobBytes && size <= leg.buffer.limit {
		switch leg.record.Direction {
		case model.TraceDirectionUpstreamRequest:
			if traceUpstreamInputs.TryAcquire(size) {
				leg.sourceMemory = traceBufferReservation{pool: traceUpstreamInputs, size: int(size)}
			}
		case model.TraceDirectionClientRequest:
			if traceCompletedInputs.TryAcquire(size) {
				leg.sourceMemory = traceBufferReservation{pool: traceCompletedInputs, size: int(size)}
			}
		}
	}
	// Unknown-length readers must not hold an unbounded body or starve other captures.
	if size > 0 && size < traceLargeQueueBytes && leg.sourceMemory.grow(int(size), int(size)) {
		reader, err := open()
		if err == nil && reader != nil {
			leg.source = reader
			return
		}
		leg.sourceMemory.release()
	}
	if leg.buffer != nil {
		leg.buffer.failed = true
		leg.buffer.preview.total = max(0, size)
	} else {
		leg.object.overflow = true
		leg.object.total = max(0, size)
	}
}

// objectCapturable reports whether a payload that cannot go in a text column
// should be offloaded to object storage instead of dropped.
func objectCapturable(contentType string) bool {
	return ObjectStoreEnabled() && common.RequestTraceMaxObjectBytes > 0 && !bodyCapturable(contentType)
}

// CaptureUpstreamResponse records the upstream's status and headers and tees
// its body. Tee-ing here is the only way to see the true bytes: the stream
// scanner drops comments, event lines and blank lines before any handler runs.
//
// The bytes are likewise post-decompression: net/http negotiates gzip
// transparently and strips Content-Encoding and Content-Length from resp.Header
// once it has decoded the stream.
func CaptureUpstreamResponse(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) {
	collector := traceCollectorFrom(c)
	if collector == nil || resp == nil {
		return
	}
	if resp.StatusCode >= http.StatusBadRequest {
		retainFailedTrace(c)
	}
	record := &model.RequestTrace{
		TraceId:   collector.traceId,
		Direction: model.TraceDirectionUpstreamResponse,
		Status:    resp.StatusCode,
		Headers:   collector.encodeHeaders(resp.Header, nil),
		Format:    collector.format,
	}
	if info != nil {
		record.Attempt = info.RetryIndex
		record.ChannelId = info.ChannelId
		record.Format = string(info.GetFinalRequestRelayFormat())
	}

	leg := &traceLeg{record: record}
	contentType := resp.Header.Get("Content-Type")
	if resp.Body != nil {
		if bodyCapturable(contentType) {
			leg.buffer = newTraceCaptureBuffer(common.RequestTraceMaxBytes)
			resp.Body = &traceBodyTee{ReadCloser: resp.Body, collector: collector, sink: leg.buffer}
		} else if objectCapturable(contentType) {
			leg.object = newTraceObjectBuffer(common.RequestTraceMaxObjectBytes)
			leg.objectContentType = contentType
			resp.Body = &traceBodyTee{ReadCloser: resp.Body, collector: collector, sink: leg.object}
		}
	}

	collector.mu.Lock()
	collector.legs = append(collector.legs, leg)
	collector.mu.Unlock()
}

// FinishRequestTrace closes out the client-side legs and persists everything.
// It runs after the relay handler has returned, so the response buffer is
// complete and the retry loop has produced all of its upstream attempts.
func FinishRequestTrace(c *gin.Context) {
	collector := traceCollectorFrom(c)
	if collector == nil {
		return
	}
	if collector.reference != nil && !collector.reference.keep.Load() {
		// This is deferred inside the relay handler, before outer recovery
		// middleware has a chance to turn a panic into an HTTP 500.
		if cause := recover(); cause != nil {
			collector.reference.keep.Store(true)
			defer panic(cause)
		} else if c.IsAborted() || len(c.Errors) != 0 ||
			(c.Writer.Status() >= http.StatusBadRequest && c.Writer.Status() != int(collector.reference.limitStatus.Load())) {
			collector.reference.keep.Store(true)
		} else {
			retainCanceledTrace(c)
		}
	}
	// Later legs cannot arrive: the handler has returned and the pinger
	// goroutines are joined, so this is the only reader left. The trace id is
	// left on the context so a log written afterwards can still point at it.
	c.Set(requestTraceContextKey, nil)
	if wrapper, ok := c.Writer.(*traceResponseWriter); ok {
		c.Writer = wrapper.ResponseWriter
	}

	now := time.Now().Unix()
	requestId := c.GetString(common.RequestIdKey)

	collector.mu.Lock()
	legs := collector.legs
	collector.legs = nil
	collector.mu.Unlock()

	// On a clean request, release retained readers and any temporary spool
	// before opening the client body or queuing compression, storage and sync.
	if collector.reference != nil && !collector.reference.keep.Load() {
		job := traceWriteJob{legs: legs}
		job.close()
		collector.clientTo.Close()
		return
	}

	// Client request storage belongs to gin and is released after the handler.
	// Take only the captured legs and immutable redaction context into the queue.
	ordered := make([]*traceLeg, 0, len(legs)+2)
	ordered = append(ordered, collector.clientRequestLeg(c))
	ordered = append(ordered, legs...)
	ordered = append(ordered, collector.clientResponseLeg(c))
	job := traceWriteJob{legs: ordered, userID: collector.userID, secrets: collector.secrets}
	for seq, leg := range ordered {
		leg.record.Seq, leg.record.CreatedAt, leg.record.RequestId = seq, now, requestId
	}
	if !requestTraceWrites.submit(job) {
		job.close()
		dropped := requestTraceWrites.dropped.Add(1)
		last := requestTraceWrites.lastDropReport.Load()
		if now-last >= 10 && requestTraceWrites.lastDropReport.CompareAndSwap(last, now) {
			common.SysError(fmt.Sprintf("request trace write queue is full; capture discarded (%d total)", dropped))
		}
	}
}

type traceWriteJob struct {
	legs      []*traceLeg
	userID    int
	secrets   []string
	bytes     int
	compacted bool
}

func (job *traceWriteJob) close() {
	for _, leg := range job.legs {
		if leg.source != nil {
			_ = leg.source.Close()
			leg.source = nil
		}
		leg.sourceMemory.release()
		if leg.buffer != nil {
			leg.buffer.Close()
		}
		if leg.object != nil {
			leg.object.Close()
		}
	}
}

func (leg *traceLeg) materializeSource() {
	if leg.source == nil {
		return
	}
	if leg.buffer != nil {
		if err := copyIntoTraceSink(leg.buffer, leg.source); err != nil {
			leg.buffer.failed = true
		}
	} else {
		if err := copyIntoTraceSink(leg.object, leg.source); err != nil {
			leg.object.overflow = true
		}
	}
	_ = leg.source.Close()
	leg.source = nil
	leg.sourceMemory.release()
}

// A retained reader is already an independent snapshot. Only the background
// writer calls this method, processing one leg at a time. Read a bounded text
// input directly instead of writing it to a second temporary file and then
// reading it back. The extra byte detects an understated Content-Length.
func (leg *traceLeg) textForStorage() (string, bool) {
	b, size := leg.buffer, leg.sourceMemory.size
	if leg.source == nil || size <= traceSmallJobBytes || int64(size) > b.limit || common.RequestBodyDiskPressure() {
		leg.materializeSource()
		return b.CompletePayload()
	}
	data := make([]byte, size+1)
	n, err := io.ReadFull(leg.source, data)
	if n != size || err != io.ErrUnexpectedEOF {
		// Fall back to bounded streaming for extra data. A short read or
		// source error must never be published as a complete request.
		if err != nil {
			b.failed = true
		}
		b.Write(data[:n])
		leg.materializeSource()
		return b.CompletePayload()
	}
	_ = leg.source.Close()
	leg.source = nil
	leg.sourceMemory.release()
	// Keep only views for redaction and preview fallback on a storage error.
	// Close drops these references before the next leg is materialized.
	head := min(size, b.preview.headCap)
	tail := max(head, size-b.preview.tailCap)
	b.preview.total = int64(size)
	b.preview.head = data[:head:head]
	b.preview.tail = data[tail:size:size]
	return normalizeTraceText(string(data[:size])), true
}

func (job *traceWriteJob) persist() {
	if common.AppComponent == common.ComponentGateway {
		for _, leg := range job.legs {
			leg.materializeSource()
		}
		job.handoff()
		return
	}
	records := make([]*model.RequestTrace, 0, len(job.legs))
	redactor := requestTraceCollector{secrets: job.secrets}
	for _, leg := range job.legs {
		var conversationBody string
		conversation := leg.record.Direction == model.TraceDirectionClientRequest && model.IsConversationTrace(leg.record.Format, leg.record.Url)
		if b := leg.buffer; b != nil {
			body, complete := leg.textForStorage()
			leg.record.BodySize = b.preview.total
			if complete {
				body = redactor.scrub(body)
				if common.RequestBodyDiskPressure() {
					b.degradeToEmergencyPreview()
					complete = false
				} else {
					if conversation {
						conversationBody = body
					}
					if err := model.StoreRequestTraceBody(leg.record, body, job.userID); err != nil {
						common.SysError("failed to store complete request trace payload: " + err.Error())
						if common.IsSatellite() {
							b.degradeToEmergencyPreview()
						}
						complete = false
					}
				}
			}
			// Materialize the preview only when the complete body is unavailable.
			if !complete {
				leg.record.Body, _, leg.record.Truncated = b.payload(&redactor)
			}
			b.Close()
		}
		if leg.object != nil {
			leg.materializeSource()
			if common.RequestBodyDiskPressure() {
				leg.object.overflow = true
				leg.object.Close()
			}
			leg.record.BodySize = leg.object.total
			leg.record.Truncated = leg.object.overflow
			leg.record.ContentType = leg.objectContentType
			uploadTraceObject(context.Background(), leg)
			leg.object.Close()
		}
		if conversation {
			headers := http.Header{}
			if leg.record.Headers != "" {
				_ = common.UnmarshalJsonStr(leg.record.Headers, &headers)
			}
			meta := TraceConversationMetadata(job.userID, headers, conversationBody)
			leg.record.ConversationKey, leg.record.ConversationParentKey = meta.Key, meta.ParentKey
			leg.record.ConversationGreeting = meta.GreetingOnly
			// Parsing JSON can decode an escaped credential that wasn't literal in the wire payload.
			leg.record.ConversationTitle = traceConversationLabel(redactor.scrub(meta.Title), 96)
			leg.record.ConversationAgent = traceConversationLabel(redactor.scrub(meta.Agent), 96)
			leg.record.ConversationTurnKey, leg.record.ConversationParentTurnKey = meta.TurnKey, meta.ParentTurnKey
			if meta.Model != "" {
				leg.record.ConversationModel = traceConversationLabel(redactor.scrub(meta.Model), 192)
			}
			if leg.record.ConversationKey == "" {
				leg.record.ConversationKey = leg.record.TraceId
			}
			leg.record.ConversationUserId = job.userID
		}
		records = append(records, leg.record)
	}
	if err := model.SaveRequestTraces(records); err != nil {
		common.SysError("failed to store request trace: " + err.Error())
	} else {
		model.NotifyRetryTraceLogs(records)
	}
}

// Reserve capacity separately so queued long conversations cannot displace
// a burst of small API calls. At most four jobs materialize bodies or use the DB.
const (
	traceSmallJobBytes   = 64 << 10
	traceSmallJobs       = 1024
	traceLargeQueueBytes = 128 << 20
)

var traceLargeQueueBudget = traceLargeQueueBytes + (int(traceCaptureScale)-1)*(64<<20)

// The byte budget is the hard limit. A burst of sub-megabyte conversations
// can otherwise exhaust the job slots with most of that budget still free.
// Keep at least one quarter of the small slots for ordinary completions.
var traceLargeJobs, traceCompactedJobs = func() (int, int) {
	switch traceCaptureScale {
	case 3:
		return 256, traceSmallJobs * 3 / 4
	case 2:
		return 128, traceSmallJobs / 2
	default:
		return 32, 32
	}
}()

type traceWriteQueue struct {
	dropped                  atomic.Uint64
	lastDropReport           atomic.Int64
	persist                  func(*traceWriteJob)
	drained                  chan struct{}
	mu                       sync.Mutex
	start                    sync.Once
	small, large, largeBytes int
	compacted                int // Subset of small, counted once for capacity and drain.
	jobs                     chan traceWriteJob
}

var requestTraceWrites = traceWriteQueue{jobs: make(chan traceWriteJob, traceSmallJobs+traceLargeJobs), persist: (*traceWriteJob).persist}

func (q *traceWriteQueue) reserve(size int, compacted bool) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if q.drained != nil {
		return false
	}
	if size <= traceSmallJobBytes {
		// Keep the remaining small slots for ordinary completions, even
		// when a burst of long conversations needs to shed diagnostics.
		if q.small >= traceSmallJobs || compacted && q.compacted >= traceCompactedJobs {
			return false
		}
		q.small++
		if compacted {
			q.compacted++
		}
		return true
	}
	// The queue accounts for the same retained readers as the capture
	// pools. Bound queued memory separately from any single reader.
	if q.large >= traceLargeJobs || size > traceLargeQueueBudget-q.largeBytes {
		return false
	}
	q.large++
	q.largeBytes += size
	return true
}

func (q *traceWriteQueue) release(size int, compacted bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if size <= traceSmallJobBytes {
		q.small--
		if compacted {
			q.compacted--
		}
	} else {
		q.large--
		q.largeBytes -= size
	}
	if q.drained != nil && q.small+q.large == 0 {
		close(q.jobs)
		close(q.drained)
	}
}

// DrainRequestTraces stops admitting work after HTTP shutdown and waits for
// accepted captures. Split shutdown waits without a deadline; all retains its
// existing deadline. A timed-out caller can resume waiting without losing jobs.
func DrainRequestTraces(ctx context.Context) error {
	if err := requestTraceWrites.drain(ctx); err != nil {
		return err
	}
	// Persistence can still start spools while draining; seal them only afterwards.
	return requestTraceSpools.drain(ctx)
}

func (q *traceWriteQueue) drain(ctx context.Context) error {
	q.mu.Lock()
	if q.drained == nil {
		q.drained = make(chan struct{})
		if q.small+q.large == 0 {
			close(q.jobs)
			close(q.drained)
		}
	}
	if q.small+q.large == 0 {
		q.mu.Unlock()
		return nil
	}
	done := q.drained
	q.mu.Unlock()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (job *traceWriteJob) retainedBytes() int {
	size := 0
	for _, secret := range job.secrets {
		size += len(secret)
	}
	for _, leg := range job.legs {
		r := leg.record
		size += leg.sourceMemory.size
		size += 512 + len(r.Headers) + len(r.Url) + len(r.Format) + len(r.RequestId) + len(r.TraceId) + len(leg.objectContentType)
		if b := leg.buffer; b != nil {
			size += cap(b.preview.head) + cap(b.preview.tail)
		}
		if leg.object != nil {
			size += cap(leg.object.data)
		}
	}
	return size
}

// A retry must either free memory or fail. Only charge the final reservation.
func (q *traceWriteQueue) reserveSmaller(job *traceWriteJob) bool {
	size := job.retainedBytes()
	if size >= job.bytes {
		return false
	}
	job.bytes = size
	job.compacted = size <= traceSmallJobBytes
	return q.reserve(size, job.compacted)
}

// On overload, keep the conversation readable before dropping an entire turn.
// Never read a retained body, wait on a spool or touch the database here.
func (q *traceWriteQueue) admitConversation(job *traceWriteJob) bool {
	if job.bytes <= traceSmallJobBytes || len(job.legs) == 0 {
		return false
	}
	input := job.legs[0]
	if input.buffer == nil || input.record.Direction != model.TraceDirectionClientRequest ||
		!model.IsConversationTrace(input.record.Format, input.record.Url) {
		return false
	}
	// A streamed body with an independent spool only needs a small fallback
	// preview. Its complete bytes remain available to the background writer.
	for _, leg := range job.legs {
		if b := leg.buffer; b != nil && b.spool != nil {
			b.shrinkPreview()
		}
	}
	if q.reserveSmaller(job) {
		return true
	}
	// Preserve the original client input in preference to upstream copies.
	// A discarded reader is explicitly marked incomplete, never an empty body.
	for _, direction := range []string{model.TraceDirectionUpstreamRequest, model.TraceDirectionClientRequest} {
		for _, leg := range job.legs {
			if leg.record.Direction != direction || leg.source == nil || leg.buffer == nil || leg.sourceMemory.size <= 2<<10 {
				continue
			}
			leg.buffer.preview.total, leg.buffer.failed = int64(leg.sourceMemory.size), true
			_ = leg.source.Close()
			leg.source = nil
			leg.sourceMemory.release()
		}
		if q.reserveSmaller(job) {
			return true
		}
	}
	// Last resort for an in-memory reply. Preserve the existing redaction
	// and truncation markers on the head and tail, including the byte count.
	for _, leg := range job.legs {
		if b := leg.buffer; b != nil && b.spool == nil && !b.failed && b.preview.total > 2<<10 {
			b.degradeToEmergencyPreview()
		}
	}
	return q.reserveSmaller(job)
}

func (q *traceWriteQueue) submit(job traceWriteJob) bool {
	job.bytes = job.retainedBytes()
	job.compacted = false
	if !q.reserve(job.bytes, false) && !q.admitConversation(&job) {
		return false
	}
	q.start.Do(func() {
		for range 4 {
			go q.worker()
		}
	})
	q.jobs <- job // reserve guarantees channel capacity, including active jobs.
	return true
}

func (q *traceWriteQueue) worker() {
	for job := range q.jobs {
		q.write(&job)
	}
}

func (q *traceWriteQueue) write(job *traceWriteJob) {
	defer q.release(job.bytes, job.compacted)
	defer job.close()
	defer func() {
		if recover() != nil {
			common.SysError("panic while persisting request trace")
		}
	}()
	q.persist(job)
}

// uploadTraceObject offloads a retained binary payload. A failure leaves the
// row without an object reference rather than losing the leg: the headers,
// status and size are still worth having.
func uploadTraceObject(ctx context.Context, leg *traceLeg) {
	if leg.object == nil || len(leg.object.data) == 0 {
		return
	}
	key := fmt.Sprintf("traces/%s/%d-%s", leg.record.TraceId, leg.record.Seq, leg.record.Direction)
	err := PutObject(ctx, key, leg.objectContentType,
		int64(len(leg.object.data)), bytes.NewReader(leg.object.data))
	if err != nil {
		common.SysError("failed to store request trace payload: " + err.Error())
		return
	}
	leg.record.ObjectKey = key
}

// clientRequestLeg reads the payload the client sent from the storage the relay
// already filled. It never calls GetRequestBody, which would try to drain a
// request body that was consumed long before.
//
// The bytes are post-decompression: DecompressRequestMiddleware replaces the
// request body before the storage is ever populated and drops Content-Encoding,
// so a gzipped upload is recorded as the JSON it decoded to.
func (t *requestTraceCollector) clientRequestLeg(c *gin.Context) *traceLeg {
	record := &model.RequestTrace{
		TraceId:   t.traceId,
		Direction: model.TraceDirectionClientRequest,
		Format:    t.format,
		Method:    c.Request.Method,
	}
	if c.Request.URL != nil {
		record.Url = t.scrub(relaycommon.SanitizeURLForLog(c.Request.URL.String()))
	}
	if model.IsConversationTrace(record.Format, record.Url) {
		client := IdentifyRequestClient(c.Request.Header)
		if value, exists := c.Get(requestMetadataContextKey); exists {
			if metadata, ok := value.(*requestMetadata); ok && metadata != nil {
				client = metadata.clientTool
			}
		}
		if t.scrub(client) != client {
			client = ""
		}
		record.ConversationClient = &client
		record.ConversationModel = traceConversationLabel(t.scrub(common.GetContextKeyString(c, constant.ContextKeyOriginalModel)), 192)
	}
	headers := c.Request.Header.Clone()
	for name := range headers {
		if strings.EqualFold(name, "Host") {
			delete(headers, name)
		}
	}
	if common.NormalizeRequestIngressHost(c.Request.Host) != "" {
		if headers == nil {
			headers = make(http.Header)
		}
		headers.Set("Host", c.Request.Host)
	}
	record.Headers = t.encodeHeaders(headers, nil)
	leg := &traceLeg{record: record}

	contentType := c.GetHeader("Content-Type")
	asText := bodyCapturable(contentType)
	if !asText && !objectCapturable(contentType) {
		return leg
	}
	// Read the storage the relay already populated rather than calling
	// GetBodyStorage, which would try to drain a request body that has been
	// consumed since.
	cached, exists := c.Get(common.KeyBodyStorage)
	if !exists || cached == nil {
		return leg
	}
	storage, ok := cached.(common.BodyStorage)
	if !ok || storage.Size() <= 0 {
		return leg
	}
	leg.retainBody(contentType, storage.Size(), storage.NewReader)
	return leg
}

func (t *requestTraceCollector) clientResponseLeg(c *gin.Context) *traceLeg {
	record := &model.RequestTrace{
		TraceId:   t.traceId,
		Direction: model.TraceDirectionClientResponse,
		Format:    t.format,
		Status:    c.Writer.Status(),
		Headers:   t.encodeHeaders(c.Writer.Header(), nil),
	}
	return &traceLeg{record: record, buffer: t.clientTo}
}

// copyIntoTraceSink drains a reader into the sink without materializing a
// disk-backed payload in one allocation.
func copyIntoTraceSink(sink traceSink, reader io.Reader) error {
	chunk := make([]byte, 32*1024)
	for {
		n, err := reader.Read(chunk)
		if n > 0 {
			sink.Write(chunk[:n])
		}
		if err != nil {
			if err == io.EOF {
				return nil
			}
			return err
		}
	}
}

// traceBodyTee mirrors the upstream body into the trace while leaving the
// stream's read semantics untouched, so the scanner and every io.ReadAll site
// downstream see exactly the counts, errors and EOF they saw before.
type traceBodyTee struct {
	io.ReadCloser
	collector *requestTraceCollector
	sink      traceSink
}

func (t *traceBodyTee) Read(p []byte) (int, error) {
	n, err := t.ReadCloser.Read(p)
	if err != nil && err != io.EOF && t.collector.reference != nil {
		t.collector.reference.keep.Store(true)
	}
	if n > 0 {
		t.collector.mu.Lock()
		t.sink.Write(p[:n])
		t.collector.mu.Unlock()
	}
	return n, err
}

// traceResponseWriter mirrors everything written back to the client.
//
// gin.ResponseWriter is embedded as an interface so Flush, Hijack, Status and
// the rest promote unchanged and streaming keeps working. Unwrap has to be
// declared explicitly: it is not part of that interface, and without it
// http.NewResponseController cannot reach the real writer, which would silently
// disable the stream write deadline and let a slow client hang the handler.
type traceResponseWriter struct {
	gin.ResponseWriter
	collector *requestTraceCollector
}

func (w *traceResponseWriter) Unwrap() http.ResponseWriter {
	return w.ResponseWriter
}

func (w *traceResponseWriter) Write(data []byte) (int, error) {
	n, err := w.ResponseWriter.Write(data)
	if (err != nil || n != len(data)) && w.collector.reference != nil {
		w.collector.reference.keep.Store(true)
	}
	w.collector.mu.Lock()
	w.collector.clientTo.Write(data[:n])
	w.collector.mu.Unlock()
	return n, err
}

func (w *traceResponseWriter) WriteString(data string) (int, error) {
	n, err := w.ResponseWriter.WriteString(data)
	if (err != nil || n != len(data)) && w.collector.reference != nil {
		w.collector.reference.keep.Store(true)
	}
	w.collector.mu.Lock()
	w.collector.clientTo.Write([]byte(data[:n]))
	w.collector.mu.Unlock()
	return n, err
}

const requestTraceCleanupInterval = time.Hour

// StartRequestTraceCleanup expires stored traces on their own schedule.
//
// It runs on every node rather than only the master, because a delete-by-cutoff
// is idempotent and traces must not depend on a master being healthy: on SQL
// engines usage-log cleanup only runs when an administrator triggers it, and a
// trace is orders of magnitude larger than the log row it belongs to.
func StartRequestTraceCleanup() {
	StartRequestTraceCleanupContext(context.Background())
}

func StartRequestTraceCleanupContext(ctx context.Context) {
	if common.SatelliteReceiverOnly || !common.ComponentEnabled(common.ComponentTrace) {
		return
	}
	if common.IsSatellite() {
		// Satellite expiry uses the bounded background delivery-buffer worker.
		return
	}
	startComponentWorker(func() {
		cleanupExpiredRequestTraces()
		ticker := time.NewTicker(requestTraceCleanupInterval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				cleanupExpiredRequestTraces()
			}
		}
	})
}

func cleanupExpiredRequestTraces() {
	if common.IsSatellite() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if _, err := model.CleanupExpiredSatelliteTraceBuffer(ctx); err != nil {
			common.SysError("satellite request trace cleanup deferred: " + err.Error())
		}
		return
	}
	days := common.RequestTraceRetentionDays
	if days <= 0 {
		return
	}
	cutoff := time.Now().AddDate(0, 0, -days).Unix()
	// Objects first: a row deleted before its payload would leave the payload
	// with nothing pointing at it, and object storage has no other index.
	// Imported primary traces share these object keys. Only the primary owns
	// object expiry; deleting a satellite's local row must not remove its archive.
	if ObjectStoreEnabled() {
		keys, err := model.RequestTraceObjectKeysBefore(cutoff)
		if err != nil {
			common.SysError("failed to list expiring request trace payloads: " + err.Error())
			return
		}
		if err := DeleteObjects(context.Background(), keys); err != nil {
			common.SysError("failed to delete expiring request trace payloads: " + err.Error())
			return
		}
	}
	if err := model.DeleteRequestTracesBefore(cutoff); err != nil {
		common.SysError("failed to expire request traces: " + err.Error())
	}
}
