package service

import (
	"crypto/tls"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/gin-gonic/gin"
)

// shardedRoundTripper fans requests for each origin across N independent
// transports so each origin can keep N reusable HTTP/2 connections.
type shardedRoundTripper struct {
	shards   []http.RoundTripper
	n        uint32
	policy   HTTPTransportPolicy
	counters sync.Map // origin -> *atomic.Uint32
}

func newShardedRoundTripper(policy HTTPTransportPolicy, factory func() *http.Transport) *shardedRoundTripper {
	n := max(policy.Shards, 1)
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

// The selection belongs to one logical relay. A credential change on retry
// does not change the underlying pool. Never evict a shared transport here.
type deepSeekShard struct {
	pool         *shardedRoundTripper
	origin       string
	attempt      int
	index, avoid uint32
}

func (s *deepSeekShard) RoundTrip(req *http.Request) (*http.Response, error) {
	return s.pool.roundTripShard(req, s.index)
}

// DeepSeekAttemptTransport binds only the relay's shallow copy of the client.
// The normal per-origin rotation advances once, including on retries.
func DeepSeekAttemptTransport(c *gin.Context, req *http.Request, transport http.RoundTripper, attempt int) http.RoundTripper {
	pool, ok := transport.(*shardedRoundTripper)
	if !ok || !pool.policy.DeepSeek || pool.n < 2 || c == nil {
		return transport
	}
	origin := originKey(req)
	shard := &deepSeekShard{pool: pool, origin: origin, attempt: attempt, index: pool.pickShard(origin)}
	value, _ := c.Get(deepSeekShardKey)
	if prev, ok := value.(*deepSeekShard); ok && prev.pool == pool && prev.origin == origin {
		shard.avoid = prev.avoid
		for range pool.n {
			if shard.avoid&(1<<shard.index) == 0 {
				break
			}
			shard.index = (shard.index + 1) % pool.n
		}
	}
	c.Set(deepSeekShardKey, shard)
	return shard
}

func AvoidTimedOutDeepSeekShard(c *gin.Context, attempt int) {
	value, _ := c.Get(deepSeekShardKey)
	shard, ok := value.(*deepSeekShard)
	if !ok || shard.attempt != attempt {
		return
	}
	next := *shard
	next.avoid |= 1 << shard.index
	// A request may outlive a whole round. Still allow the next attempt
	// on a different shard even if every shard previously timed out.
	if next.avoid == (1<<shard.pool.n)-1 {
		next.avoid = 1 << shard.index
	}
	c.Set(deepSeekShardKey, &next)
}

func (s *shardedRoundTripper) CloseIdleConnections() {
	for _, shard := range s.shards {
		closeIdleConnections(shard)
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
