package perfmetrics

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"sync"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
)

const (
	httpAcquire = iota
	httpDNS
	httpConnect
	httpTLS
	httpWrite
	httpHeaders
	httpPhaseCount
)

// UpstreamHTTPTrace retains no payloads or headers. Callbacks may outlive
// Client.Do, so they never access Gin, log, export metrics, or perform I/O.
type UpstreamHTTPTrace struct {
	mu         sync.Mutex
	sealed     bool
	spans      [httpPhaseCount]struct{ start, end time.Time }
	connection string
	socket     *deepSeekConnection
	requestID  string
	metrics    *prometheusMetrics
	client     context.Context
}

// TraceUpstreamRequest uses the existing exporter opt-in and only instruments
// DeepSeek. It leaves request deadlines, cancellation and transport unchanged.
func TraceUpstreamRequest(req *http.Request, info *relaycommon.RelayInfo, client context.Context) (*http.Request, *UpstreamHTTPTrace) {
	p := exportedMetrics
	if p == nil || req == nil || info == nil || info.ChannelMeta == nil || info.ChannelType != constant.ChannelTypeDeepSeek || info.IsChannelTest {
		return req, nil
	}
	trace := &UpstreamHTTPTrace{connection: "unknown", metrics: p, client: client, requestID: info.RequestId}
	ctx := req.Context()
	if req.URL != nil && req.URL.Scheme == "https" {
		ctx = context.WithValue(ctx, deepSeekDialKey{}, deepSeekDial{p.connections, req.URL.Host})
	}
	hooks := &httptrace.ClientTrace{
		GetConn: func(string) { trace.mark(httpAcquire, false) },
		GotConn: func(info httptrace.GotConnInfo) {
			trace.mu.Lock()
			defer trace.mu.Unlock()
			if trace.sealed {
				return
			}
			// A transport retry can acquire a second connection before Do returns.
			if trace.socket != nil {
				trace.socket.active.Add(-1)
			}
			trace.socket = trace.metrics.connections.acquire(info.Conn)
			trace.spans[httpAcquire].end = time.Now()
			if trace.spans[httpWrite].start.IsZero() {
				trace.spans[httpWrite].start = trace.spans[httpAcquire].end
			}
			trace.connection = "new"
			if info.Reused {
				trace.connection = "reused"
			}
		},
		DNSStart:          func(httptrace.DNSStartInfo) { trace.mark(httpDNS, false) },
		DNSDone:           func(httptrace.DNSDoneInfo) { trace.mark(httpDNS, true) },
		ConnectStart:      func(string, string) { trace.mark(httpConnect, false) },
		ConnectDone:       func(string, string, error) { trace.mark(httpConnect, true) },
		TLSHandshakeStart: func() { trace.mark(httpTLS, false) },
		TLSHandshakeDone:  func(tls.ConnectionState, error) { trace.mark(httpTLS, true) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				trace.mark(httpWrite, true)
				trace.mark(httpHeaders, false)
			}
		},
		GotFirstResponseByte: func() { trace.mark(httpHeaders, true) },
	}
	return req.WithContext(httptrace.WithClientTrace(ctx, hooks)), trace
}

func (trace *UpstreamHTTPTrace) mark(phase int, end bool) {
	trace.mu.Lock()
	defer trace.mu.Unlock()
	if trace.sealed {
		return
	}
	now := time.Now()
	if end {
		trace.spans[phase].end = now
	} else if trace.spans[phase].start.IsZero() {
		trace.spans[phase].start = now
	}
}

// Response seals transport callbacks before publishing their in-memory values.
// Wrap the original response before capture/privacy wrappers so read causes
// remain transport evidence rather than JSON validation or downstream errors.
func (trace *UpstreamHTTPTrace) Response(resp *http.Response, err error) {
	if trace == nil {
		return
	}
	now := time.Now()
	trace.mu.Lock()
	if trace.sealed {
		trace.mu.Unlock()
		return
	}
	trace.sealed = true
	spans, connection, socket := trace.spans, trace.connection, trace.socket
	trace.mu.Unlock()
	for phase, name := range [...]string{"connection_acquire", "dns", "connect", "tls", "request_write", "response_headers"} {
		span := spans[phase]
		if span.start.IsZero() {
			continue
		}
		if span.end.IsZero() && err != nil {
			span.end = now
		}
		if !span.end.Before(span.start) {
			trace.metrics.upstreamHTTP.WithLabelValues(name, connection).Observe(span.end.Sub(span.start).Seconds())
		}
	}
	protocol := "unknown"
	if resp != nil {
		switch resp.ProtoMajor {
		case 1:
			protocol = "http1"
		case 2:
			protocol = "http2"
		}
	}
	cause := upstreamHTTPCause(err)
	if resp == nil && err == nil {
		cause = "other"
	}
	state := upstreamHTTPClientState(trace.client)
	trace.metrics.upstreamEnd.WithLabelValues("headers", cause, state, protocol).Inc()
	if err == nil && resp != nil && resp.Body != nil {
		resp.Body = &upstreamHTTPBody{
			source: resp.Body, metrics: trace.metrics, client: trace.client, started: now,
			connection: connection, protocol: protocol, socket: socket, requestID: trace.requestID,
		}
	} else {
		socket.finish(trace.requestID, "headers", cause, state, err)
	}
}

func upstreamHTTPCause(err error) string {
	switch {
	case err == nil:
		return "success"
	case errors.Is(err, io.EOF):
		return "eof"
	case errors.Is(err, context.Canceled):
		return "canceled"
	case errors.Is(err, context.DeadlineExceeded):
		return "deadline"
	case errors.Is(err, io.ErrUnexpectedEOF):
		return "unexpected_eof"
	case errors.Is(err, io.ErrClosedPipe), errors.Is(err, net.ErrClosed):
		return "closed"
	case errors.Is(err, syscall.ECONNRESET), errors.Is(err, syscall.EPIPE):
		return "connection_reset"
	}
	var dnsError *net.DNSError
	if errors.As(err, &dnsError) {
		return "dns"
	}
	var certificateError *tls.CertificateVerificationError
	var recordError tls.RecordHeaderError
	if errors.As(err, &certificateError) || errors.As(err, &recordError) {
		return "tls"
	}
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return "timeout"
	}
	if DeepSeekPingLost(err) {
		return "ping_lost"
	}
	return "other"
}

// net/http closes the connection on a failed health check. Its bundled
// HTTP/2 client exposes no sentinel for this particular transport error.
func DeepSeekPingLost(err error) bool {
	for err != nil {
		inner := errors.Unwrap(err)
		if inner == nil {
			return err.Error() == "http2: client connection lost"
		}
		err = inner
	}
	return false
}

func upstreamHTTPClientState(ctx context.Context) string {
	if ctx != nil {
		switch ctx.Err() {
		case context.Canceled:
			return "canceled"
		case context.DeadlineExceeded:
			return "deadline"
		}
	}
	return "active"
}

type upstreamHTTPBody struct {
	source     io.ReadCloser
	metrics    *prometheusMetrics
	client     context.Context
	started    time.Time
	connection string
	protocol   string
	socket     *deepSeekConnection
	requestID  string
	mu         sync.Mutex
	reading    int
	closed     bool
	finished   bool
}

func (body *upstreamHTTPBody) Read(p []byte) (int, error) {
	body.mu.Lock()
	body.reading++
	body.mu.Unlock()
	n, err := body.source.Read(p)
	body.mu.Lock()
	body.reading--
	if err != nil {
		cause := upstreamHTTPCause(err)
		if errors.Is(err, io.EOF) {
			cause = "success"
		}
		body.finish(cause, err)
	} else if body.closed && body.reading == 0 {
		body.finish("closed", nil)
	}
	body.mu.Unlock()
	return n, err
}

func (body *upstreamHTTPBody) Close() error {
	body.mu.Lock()
	body.closed = true
	if body.reading == 0 {
		body.finish("closed", nil)
	}
	body.mu.Unlock()
	return body.source.Close()
}

// Caller holds body.mu. EOF wins over later Close/cancellation; when Close
// interrupts a read, that read retains its actual error and completes once.
func (body *upstreamHTTPBody) finish(cause string, err error) {
	if body.finished {
		return
	}
	body.finished = true
	body.metrics.upstreamHTTP.WithLabelValues("body", body.connection).Observe(time.Since(body.started).Seconds())
	state := upstreamHTTPClientState(body.client)
	body.metrics.upstreamEnd.WithLabelValues("body", cause, state, body.protocol).Inc()
	body.socket.finish(body.requestID, "body", cause, state, err)
}
