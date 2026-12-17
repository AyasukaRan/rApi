package perfmetrics

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"net"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/prometheus/client_golang/prometheus"
)

type deepSeekDialKey struct{}

type deepSeekDial struct {
	monitor *deepSeekConnections
	origin  string
}

// Only the transport owns the TCP connection. The observer retains neither
// the socket nor a request context, including while waiting for bodies to drain.
type deepSeekWireConn struct {
	*net.TCPConn
	stats *deepSeekConnection
}

type deepSeekConnection struct {
	monitor *deepSeekConnections
	id      uint64
	peer    netip.AddrPort
	opened  time.Time

	requests, failures       atomic.Uint64
	active, peak             atomic.Int64
	sent, received           atomic.Uint64
	lastRead, lastWrite      atomic.Int64
	end                      atomic.Pointer[deepSeekEnd]
	closed, goAway, pingLost atomic.Bool

	// Only the background collector accesses these fields.
	reportedAt                         time.Time
	reportedSent, reportedReceived     uint64
	reportedRequests, reportedFailures uint64
}

type deepSeekEnd struct {
	at        time.Time
	op, cause string
	active    int64
}

type deepSeekFailure struct {
	id           uint64
	at           int64
	request      [8]byte
	stage, cause string
}

// ObserveDeepSeekDial runs after a successful direct dial, below TLS. A proxy,
// redirect to another origin or exhausted tracking budget passes through.
func ObserveDeepSeekDial(ctx context.Context, address string, conn net.Conn) net.Conn {
	dial, ok := ctx.Value(deepSeekDialKey{}).(deepSeekDial)
	if !ok || dial.monitor == nil {
		return conn
	}
	tcp, ok := conn.(*net.TCPConn)
	if !ok || tcp == nil {
		return conn
	}
	host, _ := strings.CutSuffix(address, ":443")
	if !strings.EqualFold(address, dial.origin) && !strings.EqualFold(host, dial.origin) {
		return conn
	}
	peer, ok := tcp.RemoteAddr().(*net.TCPAddr)
	if !ok || peer == nil {
		return conn
	}
	m := dial.monitor
	s := &deepSeekConnection{monitor: m, id: m.next.Add(1), peer: peer.AddrPort(), opened: time.Now()}
	for offset := range m.slots {
		slot := &m.slots[(s.id+uint64(offset))%uint64(len(m.slots))]
		if slot.CompareAndSwap(nil, s) {
			return &deepSeekWireConn{TCPConn: tcp, stats: s}
		}
	}
	m.droppedSockets.Inc()
	return conn
}

func (c *deepSeekWireConn) Read(b []byte) (int, error) {
	n, err := c.TCPConn.Read(b)
	if n > 0 {
		c.stats.received.Add(uint64(n))
		c.stats.lastRead.Store(time.Now().UnixMilli())
	}
	if err != nil {
		c.stats.observeEnd("read", err)
	}
	return n, err
}

func (c *deepSeekWireConn) Write(b []byte) (int, error) {
	n, err := c.TCPConn.Write(b)
	if n > 0 {
		c.stats.sent.Add(uint64(n))
		c.stats.lastWrite.Store(time.Now().UnixMilli())
	}
	if err != nil {
		c.stats.observeEnd("write", err)
	}
	return n, err
}

func (c *deepSeekWireConn) Close() error {
	c.stats.observeEnd("close", nil)
	c.stats.closed.Store(true)
	return c.TCPConn.Close()
}

// Preserve the first wire signal before net/http fans it out to HTTP/2
// streams. A local Close that wakes a blocked read is not a peer reset.
func (s *deepSeekConnection) observeEnd(op string, err error) {
	if s.end.Load() != nil {
		return
	}
	end := &deepSeekEnd{at: time.Now(), op: op, active: s.active.Load(), cause: "local_close"}
	if err != nil {
		end.cause = upstreamHTTPCause(err)
		if errors.Is(err, syscall.EPIPE) {
			end.cause = "broken_pipe"
		}
	}
	s.end.CompareAndSwap(nil, end)
}

func (m *deepSeekConnections) acquire(conn net.Conn) *deepSeekConnection {
	if tlsConn, ok := conn.(*tls.Conn); ok {
		conn = tlsConn.NetConn()
	}
	wire, ok := conn.(*deepSeekWireConn)
	if !ok || wire.stats.monitor != m {
		m.untracked.Inc()
		return nil
	}
	s := wire.stats
	s.requests.Add(1)
	active := s.active.Add(1)
	for peak := s.peak.Load(); active > peak; peak = s.peak.Load() {
		if s.peak.CompareAndSwap(peak, active) {
			break
		}
	}
	return s
}

func (s *deepSeekConnection) finish(requestID, stage, cause, state string, err error) {
	if s == nil {
		return
	}
	defer s.active.Add(-1)
	if state != "active" || cause == "success" || cause == "closed" || cause == "canceled" {
		return
	}
	if cause == "ping_lost" {
		s.pingLost.Store(true)
	}
	// The bundled HTTP/2 transport exposes some GOAWAY errors only as
	// text. Never retain the error, its URL or its arbitrary debug payload.
	if cause == "other" && err != nil {
		if e, ok := err.(*url.Error); ok && e.Err != nil {
			err = e.Err
		}
		if text := err.Error(); strings.HasPrefix(text, "http2: server sent GOAWAY and closed the connection") || strings.HasPrefix(text, "http2: Transport received Server's graceful shutdown GOAWAY") {
			s.goAway.Store(true)
			cause = "goaway"
		}
	}
	s.failures.Add(1)
	event := deepSeekFailure{id: s.id, at: time.Now().UnixMilli(), stage: stage, cause: cause}
	if requestID != "" {
		hash := sha256.Sum256([]byte(requestID))
		copy(event.request[:], hash[:])
	}
	select {
	case s.monitor.errors <- event:
	default:
		s.monitor.droppedErrors.Inc()
	}
}

// No dynamic identifiers are used as metric labels. Socket and request
// correlation stays in node logs, emitted only by the background collector.
type deepSeekConnections struct {
	slots  [256]atomic.Pointer[deepSeekConnection]
	next   atomic.Uint64
	errors chan deepSeekFailure

	open, active, busiest, oldest            prometheus.Gauge
	sent, received, requests, failures       prometheus.Counter
	untracked, droppedSockets, droppedErrors prometheus.Counter
	closed, exposed                          *prometheus.CounterVec
	logDrops, logErrors                      prometheus.Counter
}

func newDeepSeekConnections(registry *prometheus.Registry) *deepSeekConnections {
	const prefix = "new_api_deepseek_connection_"
	m := &deepSeekConnections{
		errors:         make(chan deepSeekFailure, 128),
		logDrops:       prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "log_dropped_total", Help: "Connection journal lines omitted at the queue or daily size limit."}),
		logErrors:      prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "log_errors_total", Help: "Failed writes or retention operations on the connection journal."}),
		open:           prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "open", Help: "Currently tracked direct TCP sockets, including TLS handshakes."}),
		active:         prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "active_requests", Help: "Outstanding DeepSeek HTTP assignments on tracked sockets, including unconsumed bodies."}),
		busiest:        prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "busiest_requests", Help: "Highest current outstanding HTTP assignments on one tracked socket."}),
		oldest:         prometheus.NewGauge(prometheus.GaugeOpts{Name: prefix + "oldest_seconds", Help: "Age of the oldest open tracked socket."}),
		sent:           prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "sent_bytes_total", Help: "Bytes written below TLS including handshake and framing."}),
		received:       prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "received_bytes_total", Help: "Bytes read below TLS including handshake and framing."}),
		requests:       prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "requests_total", Help: "HTTP assignments to tracked sockets including transparent retries."}),
		failures:       prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "request_errors_total", Help: "HTTP transport errors while the client context was active, excluding local cancellation and close. Not a billing or availability count."}),
		untracked:      prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "untracked_total", Help: "HTTP assignments without a tracked direct socket."}),
		droppedSockets: prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "dropped_total", Help: "Direct sockets left uninstrumented at the tracking limit."}),
		droppedErrors:  prometheus.NewCounter(prometheus.CounterOpts{Name: prefix + "dropped_errors_total", Help: "Request error log samples omitted at the queue limit."}),
		closed:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "closed_total", Help: "Closed tracked sockets by first observed wire error or local close."}, []string{"cause"}),
		exposed:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: prefix + "inflight_at_close_total", Help: "Outstanding HTTP assignments at the first wire error or local close. These are not necessarily failed requests."}, []string{"cause"}),
	}
	for _, cause := range []string{"local_close", "connection_reset", "broken_pipe", "timeout", "eof", "ping_lost"} {
		m.closed.WithLabelValues(cause)
		m.exposed.WithLabelValues(cause)
	}
	registry.MustRegister(m.open, m.active, m.busiest, m.oldest, m.sent, m.received, m.requests, m.failures,
		m.untracked, m.droppedSockets, m.droppedErrors, m.closed, m.exposed, m.logDrops, m.logErrors)
	return m
}

func (m *deepSeekConnections) run(ctx context.Context, lines chan<- string) {
	defer close(lines)
	defer func() {
		if recover() != nil {
			common.SysError(common.LogText("DeepSeek connection collector stopped unexpectedly"))
		}
	}()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	emit := func(line string) {
		select {
		case lines <- line:
		default:
			m.logDrops.Inc()
		}
	}
	for {
		select {
		case <-ctx.Done():
			m.collect(time.Now(), emit)
			return
		case now := <-ticker.C:
			m.collect(now, emit)
		}
	}
}

func (m *deepSeekConnections) collect(now time.Time, log func(string)) {
	var open, active, busiest int64
	var oldest time.Duration
	for i := range m.slots {
		s := m.slots[i].Load()
		if s == nil {
			continue
		}
		closed := s.closed.Load()
		n := s.active.Load()
		sent, received := s.sent.Load(), s.received.Load()
		requests, failures := s.requests.Load(), s.failures.Load()
		m.sent.Add(float64(sent - s.reportedSent))
		m.received.Add(float64(received - s.reportedReceived))
		m.requests.Add(float64(requests - s.reportedRequests))
		m.failures.Add(float64(failures - s.reportedFailures))
		s.reportedSent, s.reportedReceived = sent, received
		s.reportedRequests, s.reportedFailures = requests, failures
		age := max(now.Sub(s.opened), 0)
		event, op, cause := "sample", "none", "none"
		var exposed int64
		if closed {
			end := s.end.Load()
			// Wait for HTTP/2 callers to observe the terminal error. Bound
			// retention even when a caller abandons an unread body.
			if n > 0 && now.Sub(end.at) < 30*time.Second {
				continue
			}
			event, op, cause, exposed = "close", end.op, end.cause, end.active
			if cause == "local_close" && s.pingLost.Load() {
				op, cause = "http2", "ping_lost"
			}
			age = end.at.Sub(s.opened)
			m.closed.WithLabelValues(cause).Inc()
			m.exposed.WithLabelValues(cause).Add(float64(exposed))
			m.slots[i].Store(nil)
		} else {
			open++
			active += n
			busiest = max(busiest, n)
			oldest = max(oldest, age)
			if !s.reportedAt.IsZero() && now.Sub(s.reportedAt) < time.Minute {
				continue
			}
			s.reportedAt = now
		}
		log(common.LogText("deepseek_connection event=%s id=%d peer=%s opened_ms=%d age_ms=%d requests=%d active=%d peak=%d sent_bytes=%d received_bytes=%d last_write_ms=%d last_read_ms=%d op=%s cause=%s inflight_at_end=%d request_errors=%d goaway_seen=%t",
			event, s.id, s.peer, s.opened.UnixMilli(), age.Milliseconds(), requests, n, s.peak.Load(), sent, received, s.lastWrite.Load(), s.lastRead.Load(), op, cause, exposed, failures, s.goAway.Load()))
	}
	m.open.Set(float64(open))
	m.active.Set(float64(active))
	m.busiest.Set(float64(busiest))
	m.oldest.Set(oldest.Seconds())
	for range len(m.errors) {
		e := <-m.errors
		log(common.LogText("deepseek_connection event=request_error id=%d at_ms=%d request_hash=%x stage=%s cause=%s", e.id, e.at, e.request, e.stage, e.cause))
	}
}
