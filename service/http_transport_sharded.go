package service

import (
	"crypto/tls"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/gin-gonic/gin"
)

// shardedRoundTripper fans requests for each origin across N independent
// transports so each origin can keep N reusable HTTP/2 connections.
type shardedRoundTripper struct {
	shards        []http.RoundTripper
	edgeOne       []*http.Transport
	n             uint32
	policy        HTTPTransportPolicy
	counters      sync.Map // origin -> *atomic.Uint32
	deepSeekLoads sync.Map // origin -> *deepSeekLoad
}

func newShardedRoundTripper(policy HTTPTransportPolicy, factory func() *http.Transport) *shardedRoundTripper {
	n := min(max(policy.Shards, 1), dto.HTTP2ConnectionShardLimit(policy.DeepSeek))
	shards := make([]http.RoundTripper, n)
	for i := 0; i < n; i++ {
		transport := factory()
		transport.MaxIdleConns = max(1, transport.MaxIdleConns/n)
		transport.MaxIdleConnsPerHost = max(1, transport.MaxIdleConnsPerHost/n)
		shards[i] = transport
	}
	return &shardedRoundTripper{
		shards: shards,
		n:      uint32(n),
		policy: policy,
	}
}

func originKey(req *http.Request) string {
	if req == nil || req.URL == nil {
		return ""
	}
	return strings.ToLower(req.URL.Scheme) + "://" + req.URL.Host
}

func (s *shardedRoundTripper) pickShard(origin string) uint32 {
	if s.n <= 1 {
		return 0
	}
	counterAny, _ := s.counters.LoadOrStore(origin, &atomic.Uint32{})
	counter := counterAny.(*atomic.Uint32)
	return (counter.Add(1) - 1) % s.n
}

func (s *shardedRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if s.policy.DeepSeek {
		return (&deepSeekShard{pool: s, origin: originKey(req)}).RoundTrip(req)
	}
	return s.roundTripShard(req, s.pickShard(originKey(req)))
}

func (s *shardedRoundTripper) roundTripShard(req *http.Request, idx uint32) (*http.Response, error) {
	resp, err := s.shards[idx].RoundTrip(req)
	if common.DebugEnabled {
		proto := ""
		if resp != nil {
			proto = resp.Proto
		}
		host := ""
		if req != nil && req.URL != nil {
			host = req.URL.Host
		}
		logger.LogDebug(
			req.Context(),
			"http transport: host=%s protocol=%s shard=%d/%d policy=%s negotiated=%s",
			host,
			s.policy.Protocol,
			idx,
			s.n,
			s.policy.cacheKeyPart(),
			proto,
		)
	}
	return resp, err
}

const deepSeekShardKey = "relay.deepseek.shard"

// Selection and reservation are atomic per origin. No I/O runs under this lock.
type deepSeekLoad struct {
	mu     sync.Mutex
	next   int
	active []int
}

func (l *deepSeekLoad) reserve(avoid uint64, edge int) int {
	l.mu.Lock()
	defer l.mu.Unlock()
	n := len(l.active)
	start := l.next
	l.next = (start + 1) % n
	// Assign fresh requests before comparing loads. Otherwise a slower
	// provider would get fewer long requests and bias the comparison.
	if edge > 0 && edge < n && avoid == 0 {
		start = rand.IntN(n)
		mask := (uint64(1) << edge) - 1
		if start < edge {
			avoid = ^mask
		} else {
			avoid = mask
		}
	}
	best := -1
	for offset := range n {
		i := (start + offset) % n
		if avoid&(uint64(1)<<i) != 0 {
			continue
		}
		if best == -1 || l.active[i] < l.active[best] {
			best = i
			if l.active[i] == 0 {
				break
			}
		}
	}
	l.active[best]++
	return best
}

// A failed shard is excluded for the current logical request only. Changing
// the credential does not change the pool or evict other requests' sockets.
type deepSeekShard struct {
	pool     *shardedRoundTripper
	origin   string
	attempt  int
	avoid    uint64
	selected atomic.Uint64
	failed   atomic.Bool
	route    string
	cdn      string
}

func (s *deepSeekShard) RoundTrip(req *http.Request) (*http.Response, error) {
	if originKey(req) != s.origin {
		return s.pool.RoundTrip(req)
	}
	value, ok := s.pool.deepSeekLoads.Load(s.origin)
	if !ok {
		value, _ = s.pool.deepSeekLoads.LoadOrStore(s.origin, &deepSeekLoad{active: make([]int, s.pool.n)})
	}
	load := value.(*deepSeekLoad)
	edge := s.edgeOneShards(req)
	index := load.reserve(s.avoid, edge)
	s.selected.Store(uint64(1) << index)
	body := &deepSeekShardBody{load: load, index: index, shard: s}
	var resp *http.Response
	var err error
	if index < edge {
		s.route = "edgeone"
		resp, err = s.pool.edgeOne[index].RoundTrip(req)
		if req.Context().Err() == nil && edgeOneUnavailable(resp, err) {
			edgeOnePause()
		}
	} else {
		resp, err = s.pool.roundTripShard(req, uint32(index))
	}
	if s.route != "" && resp != nil {
		switch {
		case resp.Header.Get("EO-Log-UUID") != "" || resp.Header.Get("EO-Cache-Status") != "":
			s.cdn = "edgeone"
		case resp.Header.Get("X-Amz-Cf-Pop") != "" || strings.Contains(resp.Header.Get("Via"), "(CloudFront)"):
			s.cdn = "cloudfront"
		}
	}
	if err != nil || resp == nil || resp.Body == nil || resp.Body == http.NoBody {
		body.finish(err)
		return resp, err
	}
	body.ReadCloser = resp.Body
	resp.Body = body
	return resp, nil
}

// Receiving headers starts an SSE response. Count the stream until a terminal
// read or Close, including when both race during cancellation.
type deepSeekShardBody struct {
	io.ReadCloser
	load     *deepSeekLoad
	index    int
	shard    *deepSeekShard
	released atomic.Bool
}

func (b *deepSeekShardBody) finish(err error) {
	// Record the wire error before an adaptor can replace it with a generic 502.
	if errors.Is(err, syscall.ECONNRESET) || errors.Is(err, syscall.EPIPE) {
		b.shard.failed.Store(true)
	}
	if b.released.CompareAndSwap(false, true) {
		b.load.mu.Lock()
		b.load.active[b.index]--
		b.load.mu.Unlock()
	}
}

func (b *deepSeekShardBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil {
		b.finish(err)
	}
	return n, err
}

func (b *deepSeekShardBody) Close() error {
	err := b.ReadCloser.Close()
	b.finish(err)
	return err
}

// DeepSeekAttemptTransport binds only the relay's shallow copy of the client.
// The normal per-origin rotation advances once, including on retries.
func DeepSeekAttemptTransport(c *gin.Context, req *http.Request, transport http.RoundTripper, attempt int) http.RoundTripper {
	pool, ok := transport.(*shardedRoundTripper)
	if !ok || !pool.policy.DeepSeek || pool.n < 2 || c == nil {
		return transport
	}
	origin := originKey(req)
	shard := &deepSeekShard{pool: pool, origin: origin, attempt: attempt}
	value, _ := c.Get(deepSeekShardKey)
	if prev, ok := value.(*deepSeekShard); ok && prev.pool == pool && prev.origin == origin {
		shard.avoid = prev.avoid
		if prev.failed.Load() {
			last := prev.selected.Load()
			shard.avoid |= last
			// After a full round still exclude the last failed shard. Use
			// a wider mask so the shift also works with 32 shards.
			if shard.avoid == (uint64(1)<<pool.n)-1 {
				shard.avoid = last
			}
		}
	}
	c.Set(deepSeekShardKey, shard)
	return shard
}

func AvoidTimedOutDeepSeekShard(c *gin.Context, attempt int) {
	value, _ := c.Get(deepSeekShardKey)
	if shard, ok := value.(*deepSeekShard); ok && shard.attempt == attempt {
		shard.failed.Store(true)
	}
}

func (s *shardedRoundTripper) CloseIdleConnections() {
	for _, shard := range s.shards {
		closeIdleConnections(shard)
	}
	for _, shard := range s.edgeOne {
		shard.CloseIdleConnections()
	}
}

func closeIdleConnections(rt http.RoundTripper) {
	type idleCloser interface {
		CloseIdleConnections()
	}
	if closer, ok := rt.(idleCloser); ok {
		closer.CloseIdleConnections()
	}
}

// applyHTTP1Force disables automatic HTTP/2 on a never-used transport.
// ForceAttemptHTTP2=false alone is insufficient; a non-nil empty TLSNextProto
// map prevents net/http from wiring HTTP/2.
func applyHTTP1Force(transport *http.Transport) {
	if transport == nil {
		return
	}
	transport.ForceAttemptHTTP2 = false
	transport.DisableKeepAlives = false
	transport.TLSNextProto = make(map[string]func(authority string, c *tls.Conn) http.RoundTripper)
	if transport.TLSClientConfig != nil {
		cfg := transport.TLSClientConfig.Clone()
		cfg.NextProtos = nil
		transport.TLSClientConfig = cfg
	}
}

func applyHTTPTransportPolicy(transport *http.Transport, policy HTTPTransportPolicy) {
	if transport == nil {
		return
	}
	if policy.ResponseHeaderTimeoutSeconds > 0 {
		timeout := time.Duration(min(policy.ResponseHeaderTimeoutSeconds, maxTimeoutSeconds)) * time.Second
		if transport.ResponseHeaderTimeout <= 0 || timeout < transport.ResponseHeaderTimeout {
			transport.ResponseHeaderTimeout = timeout
		}
	}
	if policy.Protocol == dto.HTTPProtocolHTTP1 {
		applyHTTP1Force(transport)
		return
	}
	if policy.DeepSeek {
		var config http.HTTP2Config
		if transport.HTTP2 != nil {
			config = *transport.HTTP2
		}
		// An acknowledged probe keeps even a long, silent generation alive.
		config.SendPingTimeout = 30 * time.Second
		config.PingTimeout = 15 * time.Second
		transport.HTTP2 = &config
	}
	transport.ForceAttemptHTTP2 = true
	transport.DisableKeepAlives = false
}
