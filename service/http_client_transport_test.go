package service

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"golang.org/x/net/http2"
	"golang.org/x/net/http2/hpack"
)

func withRelayHTTPTransportSettings(t *testing.T) {
	t.Helper()
	prevMaxIdle := common.RelayMaxIdleConns
	prevPerHost := common.RelayMaxIdleConnsPerHost
	prevTimeout := common.RelayIdleConnTimeout
	prevPingIdle, prevPingTimeout := common.RelayHTTP2PingIdleTimeout, common.RelayHTTP2PingTimeout
	common.RelayMaxIdleConns = 500
	common.RelayMaxIdleConnsPerHost = 100
	common.RelayIdleConnTimeout = 90
	common.RelayHTTP2PingIdleTimeout, common.RelayHTTP2PingTimeout = 1, 1
	t.Cleanup(func() {
		common.RelayMaxIdleConns = prevMaxIdle
		common.RelayMaxIdleConnsPerHost = prevPerHost
		common.RelayIdleConnTimeout = prevTimeout
		common.RelayHTTP2PingIdleTimeout, common.RelayHTTP2PingTimeout = prevPingIdle, prevPingTimeout
	})
}

func initDefaultHTTPClientFixture(t *testing.T) *http.Client {
	t.Helper()
	withRelayHTTPTransportSettings(t)
	if httpClient == nil {
		InitHttpClient()
	} else {
		ResetProxyClientCache()
	}
	require.NotNil(t, httpClient)
	t.Cleanup(ResetProxyClientCache)
	return httpClient
}

func TestDeepSeekIPv4OnlyDirectDial(t *testing.T) {
	for _, tc := range []struct {
		enabled, network, address, want string
	}{
		{"", "tcp", "api.deepseek.com:443", "tcp"},
		{"true", "tcp", "api.deepseek.com:443", "tcp4"},
		{"true", "tcp", "API.DeepSeek.Com.:443", "tcp4"},
		{"true", "tcp", "api.deepseek.com.example.org:443", "tcp"},
		{"true", "tcp", "api.deepseek.com:8443", "tcp"},
		{"true", "tcp", "proxy.example.org:443", "tcp"},
		{"true", "tcp", "[::1]:443", "tcp"},
		{"true", "udp", "api.deepseek.com:443", "udp"},
	} {
		t.Setenv("RELAY_DEEPSEEK_IPV4_ONLY", tc.enabled)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		transport := &http.Transport{DialContext: func(got context.Context, network, address string) (net.Conn, error) {
			assert.Equal(t, tc.want, network, tc.address)
			assert.Equal(t, tc.address, address)
			return nil, got.Err()
		}}
		configureDeepSeekDialer(transport)
		_, err := transport.DialContext(ctx, tc.network, tc.address)
		require.ErrorIs(t, err, context.Canceled)
	}
}

func TestDeepSeekEdgeOneScope(t *testing.T) {
	path := filepath.Join(t.TempDir(), "shards")
	assert.Zero(t, readEdgeOneShards(path))
	for raw, count := range map[string]int{"0": 0, "bad": 0, "-1": 0, "33": 0, "8\n": 8, "32": 32} {
		require.NoError(t, os.WriteFile(path, []byte(raw), 0600))
		assert.Equal(t, count, readEdgeOneShards(path))
	}
	for _, input := range []string{"127.0.0.1", "169.254.169.254", "192.168.1.1", "::1", "100.64.10.1"} {
		assert.Nil(t, edgeOneAddresses(1, []netip.Addr{netip.MustParseAddr("1.1.1.1"), netip.MustParseAddr(input)}))
	}
	previous := edgeOneCurrent.Swap(edgeOneAddresses(2, []netip.Addr{netip.MustParseAddr("1.1.1.1")}))
	t.Cleanup(func() { edgeOneCurrent.Store(previous) })
	policy := HTTPTransportPolicy{DeepSeek: true, Shards: 4, Protocol: dto.HTTPProtocolAuto}
	t.Setenv(edgeOneControl, "")
	client := newDirectHTTPClient(policy, nil)
	require.Empty(t, client.Transport.(*shardedRoundTripper).edgeOne)
	t.Setenv(edgeOneControl, path)
	client = newDirectHTTPClient(policy, &tls.Config{InsecureSkipVerify: true})
	require.Empty(t, client.Transport.(*shardedRoundTripper).edgeOne)
	via, err := newHTTPClientFromPolicy(policy, &url.URL{Scheme: "http", Host: "proxy.example:3128"}, nil)
	require.NoError(t, err)
	require.Empty(t, via.Transport.(*shardedRoundTripper).edgeOne)
	pool := newShardedRoundTripper(policy, func() *http.Transport { return &http.Transport{DialContext: (&net.Dialer{}).DialContext} })
	pool.enableEdgeOne()
	shard := deepSeekShard{pool: pool}
	for _, tc := range []struct {
		url  string
		want int
	}{
		{"https://api.deepseek.com/v1/chat/completions", 2},
		{"https://api.deepseek.com/responses", 2},
		{"https://api.deepseek.com/anthropic/v1/messages", 2},
		{"https://api.deepseek.com/files", 0},
		{"https://api.deepseek.com:3000/responses", 0},
		{"https://api.deepseek.com.example.org/responses", 0},
		{"http://api.deepseek.com:443/responses", 0},
	} {
		req, err := http.NewRequest(http.MethodPost, tc.url, nil)
		require.NoError(t, err)
		assert.Equal(t, tc.want, shard.edgeOneShards(req), tc.url)
	}
	req, err := http.NewRequest(http.MethodPost, "https://api.deepseek.com/responses", nil)
	require.NoError(t, err)
	pool.shards[0].(*http.Transport).Proxy = http.ProxyURL(&url.URL{Scheme: "http", Host: "proxy.example:3128"})
	assert.Zero(t, shard.edgeOneShards(req))
}

func TestDeepSeekEdgeOneLiveSwitch(t *testing.T) {
	withRelayHTTPTransportSettings(t)
	t.Setenv(edgeOneControl, filepath.Join(t.TempDir(), "shards"))
	t.Setenv("RELAY_DEEPSEEK_IPV4_ONLY", "true")
	cfg := edgeOneAddresses(2, []netip.Addr{netip.MustParseAddr("1.1.1.1")})
	previous, paused := edgeOneCurrent.Swap(cfg), edgeOnePauseUntil.Swap(0)
	t.Cleanup(func() { edgeOneCurrent.Store(previous); edgeOnePauseUntil.Store(paused) })
	// Local servers share a certificate valid exclusively for the API hostname.
	pub, key, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), DNSNames: []string{"api.deepseek.com"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour)}
	der, err := x509.CreateCertificate(rand.Reader, template, template, pub, key)
	require.NoError(t, err)
	var received atomic.Int32
	release := make(chan struct{})
	resume := sync.OnceFunc(func() { close(release) })
	serve := func(edge bool) *httptest.Server {
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received.Add(1)
			assert.Equal(t, "api.deepseek.com", r.Host)
			assert.Equal(t, "api.deepseek.com", r.TLS.ServerName)
			assert.Equal(t, 2, r.ProtoMajor)
			body, readErr := io.ReadAll(r.Body)
			assert.NoError(t, readErr)
			assert.Equal(t, "single submission", string(body))
			if edge {
				w.Header().Set("EO-LOG-UUID", "test")
				w.(http.Flusher).Flush()
				<-release
			} else {
				w.Header().Set("Via", "1.1 example.cloudfront.net (CloudFront)")
			}
			_, _ = io.WriteString(w, "done")
		}))
		server.EnableHTTP2 = true
		server.TLS = &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
		server.StartTLS()
		t.Cleanup(server.Close)
		return server
	}
	normal, edge := serve(false), serve(true)
	t.Cleanup(resume)
	policy := HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 2, DeepSeek: true}
	var failDial atomic.Bool
	pool := newShardedRoundTripper(policy, func() *http.Transport {
		tr := newRelayHTTPTransport()
		tr.Proxy = nil
		tr.TLSClientConfig = testTLSClientConfig(t, normal)
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			assert.Equal(t, "tcp4", network)
			switch addr {
			case "api.deepseek.com:443":
				return (&net.Dialer{}).DialContext(ctx, network, normal.Listener.Addr().String())
			case "1.1.1.1:443":
				if failDial.Load() {
					return nil, syscall.ECONNREFUSED
				}
				return (&net.Dialer{}).DialContext(ctx, network, edge.Listener.Addr().String())
			default:
				return nil, fmt.Errorf("unexpected dial %s", addr)
			}
		}
		configureDeepSeekDialer(tr)
		applyHTTPTransportPolicy(tr, policy)
		return tr
	})
	pool.enableEdgeOne()
	t.Cleanup(pool.CloseIdleConnections)
	post := func(attempt int, want string) *http.Response {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, "https://api.deepseek.com/responses", bytes.NewBufferString("single submission"))
		require.NoError(t, err)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		rt := DeepSeekAttemptTransport(c, req, pool, attempt)
		resp, err := rt.RoundTrip(req)
		require.NoError(t, err)
		assert.Equal(t, want, rt.(*deepSeekShard).cdn)
		return resp
	}
	held := post(0, "edgeone")
	drainClose(t, post(1, "cloudfront"))
	edgeOneCurrent.Store(nil)
	drainClose(t, post(0, "cloudfront"))
	resume()
	body, err := io.ReadAll(held.Body)
	require.NoError(t, err)
	require.NoError(t, held.Body.Close())
	assert.Equal(t, "done", string(body))
	pool.CloseIdleConnections()
	edgeOneCurrent.Store(cfg)
	failDial.Store(true)
	drainClose(t, post(0, "cloudfront"))
	assert.Equal(t, int32(4), received.Load(), "switch and TCP fallback must not replay a request")
}

func TestShardedRoundTripperPerOriginRotation(t *testing.T) {
	s := &shardedRoundTripper{n: 4}
	originA := "https://a.example:443"
	originB := "https://b.example:443"

	gotA := make([]uint32, 0, 8)
	for range 8 {
		gotA = append(gotA, s.pickShard(originA))
	}
	assert.Equal(t, []uint32{0, 1, 2, 3, 0, 1, 2, 3}, gotA)

	gotB := make([]uint32, 0, 4)
	for range 4 {
		gotB = append(gotB, s.pickShard(originB))
	}
	assert.Equal(t, []uint32{0, 1, 2, 3}, gotB, "independent origins must have independent counters")

	var wg sync.WaitGroup
	const workers = 32
	const perWorker = 50
	var badShardCount atomic.Uint32
	wg.Add(workers)
	for range workers {
		go func() {
			defer wg.Done()
			for range perWorker {
				idx := s.pickShard(originA)
				if idx >= 4 {
					badShardCount.Add(1)
				}
			}
		}()
	}
	wg.Wait()
	assert.Equal(t, uint32(0), badShardCount.Load())
}

func TestOriginKeyUsesSchemeAndHost(t *testing.T) {
	req := httptest.NewRequest(http.MethodGet, "HTTPS://Example.COM:8443/path", nil)
	assert.Equal(t, "https://Example.COM:8443", originKey(req))
}

func testTLSClientConfig(t *testing.T, server *httptest.Server) *tls.Config {
	t.Helper()
	pool := x509.NewCertPool()
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	require.True(t, pool.AppendCertsFromPEM(certPEM))
	return &tls.Config{RootCAs: pool}
}

func startHTTP2TLSServer(t *testing.T, handler http.Handler) *httptest.Server {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = true
	server.StartTLS()
	t.Cleanup(server.Close)
	return server
}

func drainClose(t *testing.T, resp *http.Response) {
	t.Helper()
	require.NotNil(t, resp)
	_, err := io.Copy(io.Discard, resp.Body)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
}

func TestAutoOneShardNegotiatesHTTP2SingleConnection(t *testing.T) {
	withRelayHTTPTransportSettings(t)

	var mu sync.Mutex
	addrs := make(map[string]struct{})
	var sawHTTP2 atomic.Bool

	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		addrs[r.RemoteAddr] = struct{}{}
		mu.Unlock()
		if r.ProtoMajor == 2 {
			sawHTTP2.Store(true)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	client := newHTTPClientWithPolicyAndTLS(defaultHTTPTransportPolicy(), testTLSClientConfig(t, server))
	for range 4 {
		resp, err := client.Get(server.URL)
		require.NoError(t, err)
		assert.Equal(t, 2, resp.ProtoMajor)
		drainClose(t, resp)
	}

	mu.Lock()
	defer mu.Unlock()
	assert.True(t, sawHTTP2.Load())
	assert.Len(t, addrs, 1, "auto+1 must reuse a single HTTP/2 connection")
}

func TestFourShardHTTP2ReusesExactlyFourConnections(t *testing.T) {
	withRelayHTTPTransportSettings(t)

	var mu sync.Mutex
	addrs := make(map[string]struct{})
	var nonHTTP2Count atomic.Uint32

	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		addrs[r.RemoteAddr] = struct{}{}
		mu.Unlock()
		if r.ProtoMajor != 2 {
			nonHTTP2Count.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	policy := HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 4}
	client := newHTTPClientWithPolicyAndTLS(policy, testTLSClientConfig(t, server))
	for range 8 {
		resp, err := client.Get(server.URL)
		require.NoError(t, err)
		assert.Equal(t, 2, resp.ProtoMajor)
		drainClose(t, resp)
	}

	mu.Lock()
	defer mu.Unlock()
	assert.Equal(t, uint32(0), nonHTTP2Count.Load())
	assert.Len(t, addrs, 4, "four shards must establish and reuse exactly four connections")
}

func TestDeepSeekHTTP2ProbePoolIsolation(t *testing.T) {
	initDefaultHTTPClientFixture(t)
	common.RelayHTTP2PingIdleTimeout = 0
	for _, proxy := range []string{"", "http://proxy.example:8080"} {
		policy := NormalizeHTTPTransportPolicy(dto.ChannelSettings{HTTP2ConnectionShards: 8})
		normal, err := GetHttpClientWithProxyPolicy(proxy, policy)
		require.NoError(t, err)
		policy.DeepSeek = true
		ds, err := GetHttpClientWithProxyPolicy(proxy, policy)
		require.NoError(t, err)
		assert.NotSame(t, normal, ds)
		reused, err := GetHttpClientWithProxyPolicy(proxy, policy)
		require.NoError(t, err)
		assert.Same(t, ds, reused)
		for i, rt := range ds.Transport.(*shardedRoundTripper).shards {
			config := rt.(*http.Transport).HTTP2
			require.NotNil(t, config)
			assert.Equal(t, 30*time.Second, config.SendPingTimeout)
			assert.Equal(t, 15*time.Second, config.PingTimeout)
			other := normal.Transport.(*shardedRoundTripper).shards[i].(*http.Transport)
			assert.True(t, other.HTTP2 == nil || other.HTTP2.SendPingTimeout == 0)
		}
	}
}

func TestDeepSeekRetrySkipsTimedOutSocketsWithoutAffectingOtherRequests(t *testing.T) {
	withRelayHTTPTransportSettings(t)
	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	}))
	policy := HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 3, DeepSeek: true}
	client := newHTTPClientWithPolicyAndTLS(policy, testTLSClientConfig(t, server))
	t.Cleanup(client.CloseIdleConnections)
	request := func(c *gin.Context, attempt int) string {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, nil)
		require.NoError(t, err)
		local := *client
		local.Transport = DeepSeekAttemptTransport(c, req, client.Transport, attempt)
		response, err := local.Do(req)
		require.NoError(t, err)
		drainClose(t, response)
		require.Equal(t, 2, response.ProtoMajor)
		return response.Header.Get("Peer")
	}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	other, _ := gin.CreateTestContext(httptest.NewRecorder())
	first := request(c, 0)
	AvoidTimedOutDeepSeekShard(c, 0)
	second, third := request(other, 0), request(other, 0)
	require.NotEqual(t, first, second)
	require.NotEqual(t, second, third)
	require.NotEqual(t, third, first)
	// Two other requests have wrapped the shared cursor back to the
	// failed socket. They can still use it, but this retry must skip it.
	assert.Equal(t, second, request(c, 1))
	AvoidTimedOutDeepSeekShard(c, 1)
	assert.Equal(t, third, request(c, 2))
	AvoidTimedOutDeepSeekShard(c, 2)
	assert.Equal(t, first, request(c, 3), "a full round skips the most recent timeout")
	assert.Equal(t, first, request(other, 0), "the normal cursor still advances exactly once per attempt")
}

func TestDeepSeekBalancesWhileWaitingForHeaders(t *testing.T) {
	withRelayHTTPTransportSettings(t)
	const shards = 16
	waiting := make(chan string, shards)
	release := make(chan struct{})
	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Peer", r.RemoteAddr)
		if r.URL.Path == "/wait" {
			waiting <- r.RemoteAddr
			select {
			case <-release:
			case <-r.Context().Done():
			}
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	policy := NormalizeRelayHTTPTransportPolicy(dto.ChannelSettings{HTTP2ConnectionShards: shards}, true)
	client := newHTTPClientWithPolicyAndTLS(policy, testTLSClientConfig(t, server))
	t.Cleanup(client.CloseIdleConnections)
	var wg sync.WaitGroup
	defer wg.Wait()
	defer close(release)
	for range shards - 1 {
		wg.Go(func() {
			res, err := client.Get(server.URL + "/wait")
			if !assert.NoError(t, err) {
				waiting <- ""
				return
			}
			assert.NoError(t, res.Body.Close())
		})
	}
	busy := make(map[string]bool)
	for range shards - 1 {
		peer := <-waiting
		require.NotEmpty(t, peer)
		require.False(t, busy[peer], "each pending request must reserve a distinct free pool")
		busy[peer] = true
	}
	// The remaining pool must stay available even as the cursor wraps.
	for range 2 {
		resp, err := client.Get(server.URL + "/ready")
		require.NoError(t, err)
		drainClose(t, resp)
		assert.False(t, busy[resp.Header.Get("Peer")])
	}
}

func TestDeepSeekShardsCountStreamsUntilEOFOrClose(t *testing.T) {
	withRelayHTTPTransportSettings(t)
	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Peer", r.RemoteAddr)
		_, _ = io.WriteString(w, "data: one\n\n")
		if r.URL.Path == "/stream" {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}
	}))
	client := newHTTPClientWithPolicyAndTLS(HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 2, DeepSeek: true}, testTLSClientConfig(t, server))
	t.Cleanup(client.CloseIdleConnections)
	get := func(path string) *http.Response {
		resp, err := client.Get(server.URL + path)
		require.NoError(t, err)
		require.Equal(t, 2, resp.ProtoMajor)
		t.Cleanup(func() { _ = resp.Body.Close() })
		return resp
	}
	first := get("/stream")
	second := get("/short")
	require.NotEqual(t, first.Header.Get("Peer"), second.Header.Get("Peer"))
	_, err := io.ReadAll(second.Body)
	require.NoError(t, err)
	// The cursor points at the first connection, but only the second is free.
	third := get("/stream")
	assert.Equal(t, second.Header.Get("Peer"), third.Header.Get("Peer"))
	require.NoError(t, first.Body.Close())
	require.NoError(t, second.Body.Close())
	fourth := get("/short")
	assert.Equal(t, first.Header.Get("Peer"), fourth.Header.Get("Peer"))
}

type deepSeekTestShard int

func (s deepSeekTestShard) RoundTrip(r *http.Request) (*http.Response, error) {
	var body io.Reader = bytes.NewBufferString("ok")
	switch r.URL.Path {
	case "/headers":
		return nil, fmt.Errorf("read headers: %w", syscall.ECONNRESET)
	case "/write":
		return nil, fmt.Errorf("write: %w", syscall.EPIPE)
	case "/body":
		body = iotest.ErrReader(fmt.Errorf("read: %w", syscall.ECONNRESET))
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Shard": {fmt.Sprint(int(s))}}, Body: io.NopCloser(body)}, nil
}

func TestDeepSeekResetRetryAvoidsEvenTheLastShard(t *testing.T) {
	for _, path := range []string{"headers", "body", "write"} {
		t.Run(path, func(t *testing.T) {
			const n = 32
			pool := &shardedRoundTripper{n: n, policy: HTTPTransportPolicy{DeepSeek: true, Shards: n}}
			for i := range n {
				pool.shards = append(pool.shards, deepSeekTestShard(i))
			}
			request := func(c *gin.Context, path string, attempt int) (*http.Response, error) {
				req := httptest.NewRequest(http.MethodGet, "https://ds.example"+path, nil)
				return DeepSeekAttemptTransport(c, req, pool, attempt).RoundTrip(req)
			}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			other, _ := gin.CreateTestContext(httptest.NewRecorder())
			for i := range n - 1 {
				res, err := request(other, "/", 0)
				require.NoError(t, err)
				require.Equal(t, fmt.Sprint(i), res.Header.Get("Shard"))
				t.Cleanup(func() { _ = res.Body.Close() })
			}
			resp, err := request(c, "/"+path, 0)
			if path == "body" {
				require.NoError(t, err)
				_, err = io.ReadAll(resp.Body)
				require.NoError(t, resp.Body.Close())
			}
			if path == "write" {
				require.ErrorIs(t, err, syscall.EPIPE)
			} else {
				require.ErrorIs(t, err, syscall.ECONNRESET)
			}
			// Another logical request can use the empty slot. This retry cannot.
			independent, err := request(other, "/", 0)
			require.NoError(t, err)
			assert.Equal(t, "31", independent.Header.Get("Shard"))
			drainClose(t, independent)
			retry, err := request(c, "/", 1)
			require.NoError(t, err)
			assert.NotEqual(t, "31", retry.Header.Get("Shard"))
			drainClose(t, retry)
		})
	}
}

func TestForcedHTTP1AgainstHTTP2Server(t *testing.T) {
	withRelayHTTPTransportSettings(t)

	var nonHTTP1Count atomic.Uint32
	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 1 {
			nonHTTP1Count.Add(1)
		}
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	policy := HTTPTransportPolicy{Protocol: dto.HTTPProtocolHTTP1, Shards: 1}
	client := newHTTPClientWithPolicyAndTLS(policy, testTLSClientConfig(t, server))
	resp, err := client.Get(server.URL)
	require.NoError(t, err)
	assert.Equal(t, 1, resp.ProtoMajor)
	drainClose(t, resp)
	assert.Equal(t, uint32(0), nonHTTP1Count.Load())

	transport, ok := client.Transport.(*http.Transport)
	require.True(t, ok)
	assert.False(t, transport.DisableKeepAlives)
	assert.False(t, transport.ForceAttemptHTTP2)
	assert.NotNil(t, transport.TLSNextProto)
	assert.Len(t, transport.TLSNextProto, 0)
}

func TestForcedHTTP1ConcurrentDistinctConnections(t *testing.T) {
	withRelayHTTPTransportSettings(t)

	const k = 8
	var mu sync.Mutex
	addrs := make(map[string]struct{})
	arrived := make(chan struct{}, k)
	release := make(chan struct{})
	var nonHTTP1Count atomic.Uint32

	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		addrs[r.RemoteAddr] = struct{}{}
		mu.Unlock()
		if r.ProtoMajor != 1 {
			nonHTTP1Count.Add(1)
		}
		arrived <- struct{}{}
		<-release
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	policy := HTTPTransportPolicy{Protocol: dto.HTTPProtocolHTTP1, Shards: 1}
	client := newHTTPClientWithPolicyAndTLS(policy, testTLSClientConfig(t, server))

	errCh := make(chan error, k)
	for range k {
		go func() {
			resp, err := client.Get(server.URL)
			if err != nil {
				errCh <- err
				return
			}
			if resp.ProtoMajor != 1 {
				errCh <- fmt.Errorf("expected HTTP/1.x, got %s", resp.Proto)
				_ = resp.Body.Close()
				return
			}
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			errCh <- nil
		}()
	}

	for range k {
		<-arrived
	}
	mu.Lock()
	activeAddrs := len(addrs)
	mu.Unlock()
	close(release)

	for range k {
		require.NoError(t, <-errCh)
	}
	assert.Equal(t, uint32(0), nonHTTP1Count.Load())
	assert.Equal(t, k, activeAddrs, "all HTTP/1.1 handlers active together must use K distinct connections")
}

func TestHTTPClientCachePolicyAndCompatibility(t *testing.T) {
	defaultClient := initDefaultHTTPClientFixture(t)

	compat, err := GetHttpClientWithProxy("")
	require.NoError(t, err)
	aware, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{})
	require.NoError(t, err)
	assert.Same(t, defaultClient, compat)
	assert.Same(t, compat, aware)
	assert.Same(t, GetHttpClient(), aware)

	http1, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1})
	require.NoError(t, err)
	assert.NotSame(t, aware, http1)

	sharded, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTP2ConnectionShards: 4})
	require.NoError(t, err)
	assert.NotSame(t, aware, sharded)
	assert.NotSame(t, http1, sharded)

	proxyA := "http://proxy.example:8080"
	proxyAlias := "http://proxy.example:8080/"
	clientA, err := GetHttpClientWithProxy(proxyA)
	require.NoError(t, err)
	clientAlias, err := GetHttpClientWithProxy(proxyAlias)
	require.NoError(t, err)
	assert.Same(t, clientA, clientAlias, "canonical proxy aliases must share the default policy client")

	proxyHTTP1, err := GetHttpClientWithProxySettings(proxyA, dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1})
	require.NoError(t, err)
	assert.NotSame(t, clientA, proxyHTTP1)

	insecure, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{TLSInsecureSkipVerify: true})
	require.NoError(t, err)
	assert.NotSame(t, aware, insecure, "skip-verify channels must not share the verifying client")
	insecureHTTP1, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1, TLSInsecureSkipVerify: true})
	require.NoError(t, err)
	assert.NotSame(t, http1, insecureHTTP1)
	proxyInsecure, err := GetHttpClientWithProxySettings(proxyA, dto.ChannelSettings{TLSInsecureSkipVerify: true})
	require.NoError(t, err)
	assert.NotSame(t, clientA, proxyInsecure)
}

func startHTTPConnectProxy(t *testing.T) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodConnect {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		target, err := net.Dial("tcp", r.Host)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer target.Close()
		conn, _, err := http.NewResponseController(w).Hijack()
		if err != nil {
			return
		}
		defer conn.Close()
		_, _ = conn.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
		go func() { _, _ = io.Copy(target, conn) }()
		_, _ = io.Copy(conn, target)
	}))
	t.Cleanup(server.Close)
	return server
}

func TestChannelTLSInsecureSkipVerifyAcceptsUntrustedUpstream(t *testing.T) {
	initDefaultHTTPClientFixture(t)
	upstream := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	connectProxy := startHTTPConnectProxy(t)

	skip := dto.ChannelSettings{TLSInsecureSkipVerify: true}
	testCases := []struct {
		name      string
		proxy     string
		settings  dto.ChannelSettings
		wantProto int // zero means certificate verification must fail
	}{
		{name: "default direct verifies", settings: dto.ChannelSettings{}},
		{name: "default proxy verifies", proxy: connectProxy.URL, settings: dto.ChannelSettings{}},
		{name: "http1 verifies", settings: dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1}},
		{name: "skip direct", settings: skip, wantProto: 2},
		{name: "skip proxy", proxy: connectProxy.URL, settings: skip, wantProto: 2},
		{name: "skip http1", settings: dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1, TLSInsecureSkipVerify: true}, wantProto: 1},
		{name: "skip sharded", settings: dto.ChannelSettings{HTTP2ConnectionShards: 3, TLSInsecureSkipVerify: true}, wantProto: 2},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			client, err := GetHttpClientWithProxySettings(tc.proxy, tc.settings)
			require.NoError(t, err)
			resp, err := client.Get(upstream.URL)
			if tc.wantProto == 0 {
				var verifyErr *tls.CertificateVerificationError
				require.ErrorAs(t, err, &verifyErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tc.wantProto, resp.ProtoMajor)
			drainClose(t, resp)
		})
	}
}

func TestRelayResponseHeaderTimeoutPolicyIsolation(t *testing.T) {
	previousHeaderTimeout, previousTimeout := common.RelayResponseHeaderTimeout, common.RelayTimeout
	common.RelayResponseHeaderTimeout, common.RelayTimeout = 0, 0
	t.Cleanup(func() {
		common.RelayResponseHeaderTimeout, common.RelayTimeout = previousHeaderTimeout, previousTimeout
	})
	initDefaultHTTPClientFixture(t)

	for _, tc := range []struct {
		name     string
		protocol string
		shards   int
		proxy    bool
	}{
		{name: "http1 direct", protocol: dto.HTTPProtocolHTTP1, shards: 1},
		{name: "http1 proxy", protocol: dto.HTTPProtocolHTTP1, shards: 1, proxy: true},
		{name: "http2 direct", protocol: dto.HTTPProtocolAuto, shards: 1},
		{name: "http2 proxy", protocol: dto.HTTPProtocolAuto, shards: 1, proxy: true},
		{name: "http2 shards direct", protocol: dto.HTTPProtocolAuto, shards: 2},
		{name: "http2 shards proxy", protocol: dto.HTTPProtocolAuto, shards: 2, proxy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			release := make(chan struct{})
			ordinaryWaiting := make(chan struct{})
			server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("X-Test-Peer", r.RemoteAddr)
				switch r.URL.Path {
				case "/timeout":
					<-r.Context().Done()
					return
				case "/ordinary":
					close(ordinaryWaiting)
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
				case "/stream":
					w.Header().Set("Content-Type", "text/event-stream")
					w.WriteHeader(http.StatusOK)
					if http.NewResponseController(w).Flush() != nil {
						return
					}
					select {
					case <-release:
					case <-r.Context().Done():
						return
					}
				}
				_, _ = io.WriteString(w, "data: complete\n\n")
			}))
			var releaseOnce sync.Once
			t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
			proxyURL := ""
			if tc.proxy {
				proxyURL = startHTTPConnectProxy(t).URL
			}
			settings := dto.ChannelSettings{HTTPProtocol: tc.protocol, HTTP2ConnectionShards: tc.shards, TLSInsecureSkipVerify: true}
			ordinary, err := GetHttpClientWithProxySettings(proxyURL, settings)
			require.NoError(t, err)
			policy := NormalizeHTTPTransportPolicy(settings)
			policy.ResponseHeaderTimeoutSeconds = 1
			limited, err := GetHttpClientWithProxyPolicy(proxyURL, policy)
			require.NoError(t, err)
			alias := proxyURL
			if tc.proxy {
				alias += "/"
			}
			cached, err := GetHttpClientWithProxyPolicy(alias, policy)
			require.NoError(t, err)
			assert.Same(t, limited, cached)
			assert.NotSame(t, ordinary, limited)
			t.Cleanup(ordinary.CloseIdleConnections)
			t.Cleanup(limited.CloseIdleConnections)
			wantProto := 2
			if tc.protocol == dto.HTTPProtocolHTTP1 {
				wantProto = 1
			}
			peers := []map[string]bool{{}, {}}
			for index, client := range []*http.Client{ordinary, limited} {
				for range 2 * tc.shards {
					response, requestErr := client.Get(server.URL)
					require.NoError(t, requestErr)
					assert.Equal(t, wantProto, response.ProtoMajor)
					peers[index][response.Header.Get("X-Test-Peer")] = true
					drainClose(t, response)
				}
				assert.Len(t, peers[index], tc.shards, "each policy must reuse its own connections")
			}
			for peer := range peers[0] {
				assert.NotContains(t, peers[1], peer, "different header limits must not share a connection pool")
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/stream", nil)
			require.NoError(t, err)
			stream, err := limited.Do(request)
			require.NoError(t, err)
			defer stream.Body.Close()
			ordinaryDone := make(chan error, 1)
			ordinaryRequest, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/ordinary", nil)
			require.NoError(t, err)
			go func() {
				response, requestErr := ordinary.Do(ordinaryRequest)
				if requestErr == nil {
					_, requestErr = io.Copy(io.Discard, response.Body)
					_ = response.Body.Close()
				}
				ordinaryDone <- requestErr
			}()
			select {
			case <-ordinaryWaiting:
			case <-ctx.Done():
				t.Fatal("ordinary request did not reach the upstream")
			}
			for range tc.shards {
				request, err = http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/timeout", nil)
				require.NoError(t, err)
				response, timeoutErr := limited.Do(request)
				if response != nil {
					_ = response.Body.Close()
				}
				require.ErrorContains(t, timeoutErr, "timeout awaiting response headers")
				require.NoError(t, ctx.Err(), "the policy must expire before the safety deadline")
			}
			// The real header timeout is the boundary: both other requests began
			// earlier and must remain usable beyond it without a whole-body timer.
			releaseOnce.Do(func() { close(release) })
			require.NoError(t, <-ordinaryDone, "the ordinary policy must retain its unlimited header wait")
			body, err := io.ReadAll(stream.Body)
			require.NoError(t, err, "response headers must stop the timeout before a long stream body")
			assert.Equal(t, "data: complete\n\n", string(body))
		})
	}
}

func TestRelayResponseHeaderTimeoutPreservesGlobalLimit(t *testing.T) {
	withRelayHTTPTransportSettings(t)
	previousHeaderTimeout, previousTimeout := common.RelayResponseHeaderTimeout, common.RelayTimeout
	common.RelayResponseHeaderTimeout, common.RelayTimeout = 1, 0
	t.Cleanup(func() {
		common.RelayResponseHeaderTimeout, common.RelayTimeout = previousHeaderTimeout, previousTimeout
	})
	server := startHTTP2TLSServer(t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		<-r.Context().Done()
	}))
	for _, override := range []int{0, 10} {
		t.Run(fmt.Sprintf("override=%d", override), func(t *testing.T) {
			policy := HTTPTransportPolicy{Protocol: dto.HTTPProtocolHTTP1, Shards: 1, ResponseHeaderTimeoutSeconds: override}
			client := newHTTPClientWithPolicyAndTLS(policy, testTLSClientConfig(t, server))
			t.Cleanup(client.CloseIdleConnections)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
			require.NoError(t, err)
			response, err := client.Do(request)
			if response != nil {
				_ = response.Body.Close()
			}
			require.ErrorContains(t, err, "timeout awaiting response headers")
			assert.NoError(t, ctx.Err(), "an override must not relax the shorter global header limit")
		})
	}
}

func TestHTTPClientCacheConcurrentGetOrCreate(t *testing.T) {
	initDefaultHTTPClientFixture(t)

	proxyURL := "http://concurrent-proxy.example:9090"
	const workers = 32
	results := make([]*http.Client, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		i := i
		go func() {
			defer wg.Done()
			client, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{HTTP2ConnectionShards: 3})
			errs[i] = err
			results[i] = client
		}()
	}
	wg.Wait()
	for i := range workers {
		require.NoError(t, errs[i])
	}
	for i := 1; i < workers; i++ {
		assert.Same(t, results[0], results[i])
	}
}

type closeCountingRoundTripper struct {
	closes atomic.Int32
}

func (c *closeCountingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Body:       http.NoBody,
		Header:     make(http.Header),
		Request:    req,
	}, nil
}

func (c *closeCountingRoundTripper) CloseIdleConnections() {
	c.closes.Add(1)
}

func TestShardedRoundTripperCloseIdleConnectionsFansOut(t *testing.T) {
	trackers := []*closeCountingRoundTripper{{}, {}, {}}
	shards := make([]http.RoundTripper, len(trackers))
	for i, tracker := range trackers {
		shards[i] = tracker
	}
	s := &shardedRoundTripper{shards: shards, n: uint32(len(shards))}
	s.CloseIdleConnections()
	for _, tracker := range trackers {
		assert.Equal(t, int32(1), tracker.closes.Load())
	}
}

func TestInvalidateProxyClientClosesAllPolicyVariants(t *testing.T) {
	initDefaultHTTPClientFixture(t)

	proxyURL := "http://invalidate-proxy.example:8080"
	defaultClient, err := GetHttpClientWithProxy(proxyURL)
	require.NoError(t, err)
	http1Client, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1})
	require.NoError(t, err)
	shardedClient, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{HTTP2ConnectionShards: 2})
	require.NoError(t, err)
	insecureClient, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{TLSInsecureSkipVerify: true})
	require.NoError(t, err)

	InvalidateProxyClient(proxyURL)

	afterDefault, err := GetHttpClientWithProxy(proxyURL)
	require.NoError(t, err)
	afterHTTP1, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1})
	require.NoError(t, err)
	afterSharded, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{HTTP2ConnectionShards: 2})
	require.NoError(t, err)
	afterInsecure, err := GetHttpClientWithProxySettings(proxyURL, dto.ChannelSettings{TLSInsecureSkipVerify: true})
	require.NoError(t, err)

	assert.NotSame(t, defaultClient, afterDefault)
	assert.NotSame(t, http1Client, afterHTTP1)
	assert.NotSame(t, shardedClient, afterSharded)
	assert.NotSame(t, insecureClient, afterInsecure)
}

func TestResetProxyClientCacheKeepsDefaultPointerAndRecreatesVariants(t *testing.T) {
	defaultClient := initDefaultHTTPClientFixture(t)

	http1Client, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1})
	require.NoError(t, err)
	shardedClient, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTP2ConnectionShards: 3})
	require.NoError(t, err)
	proxyClient, err := GetHttpClientWithProxy("http://reset-proxy.example:8080")
	require.NoError(t, err)
	insecureClient, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{TLSInsecureSkipVerify: true})
	require.NoError(t, err)

	ResetProxyClientCache()

	assert.Same(t, defaultClient, GetHttpClient(), "default httpClient pointer must stay stable across reset")
	aware, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{})
	require.NoError(t, err)
	assert.Same(t, defaultClient, aware)

	afterHTTP1, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTPProtocol: dto.HTTPProtocolHTTP1})
	require.NoError(t, err)
	afterSharded, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{HTTP2ConnectionShards: 3})
	require.NoError(t, err)
	afterProxy, err := GetHttpClientWithProxy("http://reset-proxy.example:8080")
	require.NoError(t, err)
	afterInsecure, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{TLSInsecureSkipVerify: true})
	require.NoError(t, err)
	assert.NotSame(t, http1Client, afterHTTP1)
	assert.NotSame(t, shardedClient, afterSharded)
	assert.NotSame(t, proxyClient, afterProxy)
	assert.NotSame(t, insecureClient, afterInsecure)
}

func TestResetProxyClientCacheClosesDefaultIdlePool(t *testing.T) {
	defaultClient := initDefaultHTTPClientFixture(t)
	tracker := &closeCountingRoundTripper{}
	previousTransport := defaultClient.Transport
	defaultClient.Transport = tracker
	t.Cleanup(func() {
		defaultClient.Transport = previousTransport
	})

	ResetProxyClientCache()

	assert.Same(t, defaultClient, GetHttpClient())
	assert.GreaterOrEqual(t, tracker.closes.Load(), int32(1), "reset must close idle connections on the stable default client")
	aware, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{})
	require.NoError(t, err)
	assert.Same(t, defaultClient, aware)
}

func TestResetProxyClientCacheConcurrentWithGetHttpClient(t *testing.T) {
	initDefaultHTTPClientFixture(t)

	const workers = 64
	var wg sync.WaitGroup
	wg.Add(workers * 2)
	for range workers {
		go func() {
			defer wg.Done()
			_ = GetHttpClient()
		}()
		go func() {
			defer wg.Done()
			ResetProxyClientCache()
		}()
	}
	wg.Wait()
	assert.NotNil(t, GetHttpClient())
	aware, err := GetHttpClientWithProxySettings("", dto.ChannelSettings{})
	require.NoError(t, err)
	assert.Same(t, GetHttpClient(), aware)
}

func TestCloseIdleConnectionsRedialsHTTP2(t *testing.T) {
	withRelayHTTPTransportSettings(t)

	var mu sync.Mutex
	addrs := make([]string, 0, 2)

	server := startHTTP2TLSServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		addrs = append(addrs, r.RemoteAddr)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
	}))

	client := newHTTPClientWithPolicyAndTLS(defaultHTTPTransportPolicy(), testTLSClientConfig(t, server))
	resp, err := client.Get(server.URL)
	require.NoError(t, err)
	drainClose(t, resp)

	client.CloseIdleConnections()

	resp, err = client.Get(server.URL)
	require.NoError(t, err)
	drainClose(t, resp)

	mu.Lock()
	defer mu.Unlock()
	require.Len(t, addrs, 2)
	assert.NotEqual(t, addrs[0], addrs[1], "after CloseIdleConnections the next request must redial")
}

func TestNormalizeHTTPTransportPolicyClampsWithoutPanic(t *testing.T) {
	assert.Equal(t, 32, NormalizeRelayHTTPTransportPolicy(dto.ChannelSettings{HTTP2ConnectionShards: 32}, true).Shards)
	assert.Equal(t, 32, NormalizeRelayHTTPTransportPolicy(dto.ChannelSettings{HTTP2ConnectionShards: 99}, true).Shards)
	assert.Equal(t, 1, NormalizeRelayHTTPTransportPolicy(dto.ChannelSettings{HTTPProtocol: "http1", HTTP2ConnectionShards: 16}, true).Shards)
	assert.Equal(t, defaultHTTPTransportPolicy(), NormalizeHTTPTransportPolicy(dto.ChannelSettings{}))
	assert.Equal(t, HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 1}, NormalizeHTTPTransportPolicy(dto.ChannelSettings{HTTPProtocol: "AUTO"}))
	assert.Equal(t, HTTPTransportPolicy{Protocol: dto.HTTPProtocolHTTP1, Shards: 1}, NormalizeHTTPTransportPolicy(dto.ChannelSettings{HTTPProtocol: "HTTP1", HTTP2ConnectionShards: 8}))
	assert.Equal(t, HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 1}, NormalizeHTTPTransportPolicy(dto.ChannelSettings{HTTPProtocol: "http3"}))
	assert.Equal(t, HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 1}, NormalizeHTTPTransportPolicy(dto.ChannelSettings{HTTP2ConnectionShards: -3}))
	assert.Equal(t, HTTPTransportPolicy{Protocol: dto.HTTPProtocolAuto, Shards: 8}, NormalizeHTTPTransportPolicy(dto.ChannelSettings{HTTP2ConnectionShards: 99}))
}

// serveHTTP2ProbePeer can withhold PING acknowledgements without sending FIN or
// RST, reproducing an upstream connection silently lost by an intermediary.
func serveHTTP2ProbePeer(conn net.Conn, acknowledge bool, pings *atomic.Int32) error {
	defer conn.Close()
	if err := conn.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		return err
	}
	preface := make([]byte, len(http2.ClientPreface))
	if _, err := io.ReadFull(conn, preface); err != nil {
		return err
	}
	if string(preface) != http2.ClientPreface {
		return fmt.Errorf("unexpected HTTP/2 preface: %q", preface)
	}
	framer := http2.NewFramer(conn, conn)
	framer.ReadMetaHeaders = hpack.NewDecoder(4096, nil)
	if err := framer.WriteSettings(); err != nil {
		return err
	}
	var streamID uint32
	for {
		frame, err := framer.ReadFrame()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		switch frame := frame.(type) {
		case *http2.SettingsFrame:
			if !frame.IsAck() {
				if err := framer.WriteSettingsAck(); err != nil {
					return err
				}
			}
		case *http2.MetaHeadersFrame:
			streamID = frame.StreamID
			var block bytes.Buffer
			if err := hpack.NewEncoder(&block).WriteField(hpack.HeaderField{Name: ":status", Value: "200"}); err != nil {
				return err
			}
			if err := framer.WriteHeaders(http2.HeadersFrameParam{StreamID: streamID, BlockFragment: block.Bytes(), EndHeaders: true}); err != nil {
				return err
			}
			if err := framer.WriteData(streamID, false, []byte("start")); err != nil {
				return err
			}
		case *http2.PingFrame:
			if frame.IsAck() {
				continue
			}
			count := pings.Add(1)
			if acknowledge {
				if err := framer.WritePing(true, frame.Data); err != nil {
					return err
				}
				if count >= 2 && streamID != 0 {
					if err := framer.WriteData(streamID, true, []byte("end")); err != nil {
						return err
					}
					streamID = 0
				}
			}
		}
	}
}

func TestRelayHTTP2HealthCheck(t *testing.T) {
	for _, tc := range []struct {
		name        string
		idleTimeout int
		acknowledge bool
	}{
		{name: "disabled", idleTimeout: 0},
		{name: "healthy slow response", idleTimeout: 1, acknowledge: true},
		{name: "unresponsive connection", idleTimeout: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withRelayHTTPTransportSettings(t)
			common.RelayHTTP2PingIdleTimeout = tc.idleTimeout

			var connections, pings atomic.Int32
			peerErrors := make(chan error, 4)
			server := httptest.NewUnstartedServer(nil)
			server.EnableHTTP2 = true
			server.Config.TLSNextProto = map[string]func(*http.Server, *tls.Conn, http.Handler){
				"h2": func(_ *http.Server, conn *tls.Conn, _ http.Handler) {
					connection := connections.Add(1)
					acknowledge := tc.acknowledge || connection > 1
					peerErrors <- serveHTTP2ProbePeer(conn, acknowledge, &pings)
				},
			}
			server.StartTLS()
			t.Cleanup(server.Close)
			client := newHTTPClientWithPolicyAndTLS(defaultHTTPTransportPolicy(), testTLSClientConfig(t, server))
			client.Timeout = 7 * time.Second
			if tc.idleTimeout == 0 {
				client.Timeout = 3 * time.Second
			}
			t.Cleanup(client.CloseIdleConnections)

			resp, err := client.Get(server.URL)
			require.NoError(t, err)
			require.Equal(t, 2, resp.ProtoMajor)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, resp.Body.Close())
			if tc.idleTimeout == 0 {
				require.ErrorIs(t, err, context.DeadlineExceeded)
				assert.Zero(t, pings.Load(), "disabled probes must preserve the existing transport behavior")
			} else if tc.acknowledge {
				require.NoError(t, err, "a slow response must survive acknowledged health checks")
				assert.Equal(t, "startend", string(body))
				assert.GreaterOrEqual(t, pings.Load(), int32(2))
				assert.Equal(t, int32(1), connections.Load())
			} else {
				require.ErrorContains(t, err, "http2: client connection lost")
				assert.Equal(t, "start", string(body), "already delivered content must not be replayed")
				assert.Equal(t, int32(1), connections.Load())
				require.NoError(t, <-peerErrors, "the peer must observe the failed connection close")

				resp, err = client.Get(server.URL)
				require.NoError(t, err)
				body, err = io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				assert.Equal(t, "startend", string(body))
				assert.Equal(t, int32(2), connections.Load(), "the next request must establish a fresh connection")
			}
		})
	}
}
