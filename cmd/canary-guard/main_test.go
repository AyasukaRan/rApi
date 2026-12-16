package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const plainChat = `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}],"stream":true}`

func testGuard(t *testing.T, home, local http.Handler, configure ...func(*configuration)) (*guard, *httptest.Server) {
	t.Helper()
	homeServer, localServer := httptest.NewServer(home), httptest.NewServer(local)
	t.Cleanup(homeServer.Close)
	t.Cleanup(localServer.Close)
	homeURL, err := privateOrigin(homeServer.URL)
	require.NoError(t, err)
	localURL, err := privateOrigin(localServer.URL)
	require.NoError(t, err)
	health := *localURL
	health.Path = "/internal/health"
	config := configuration{home: homeURL, local: localURL, health: &health,
		edges: map[netip.Addr]bool{netip.MustParseAddr("127.0.0.1"): true}, models: map[string]bool{"deepseek-chat": true}}
	for _, apply := range configure {
		apply(&config)
	}
	g := newGuard(config)
	g.readyUntil.Store(time.Now().Add(time.Hour).UnixNano())
	server := httptest.NewServer(g)
	t.Cleanup(server.Close)
	return g, server
}

func chatRequest(t *testing.T, target string, body io.Reader) *http.Request {
	t.Helper()
	r, err := http.NewRequest(http.MethodPost, target+"/v1/chat/completions?source=sample", body)
	require.NoError(t, err)
	r.Host = "original.example:8443"
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("X-Forwarded-For", "203.0.113.9")
	r.Header.Set("X-Forwarded-Proto", "https")
	r.Header.Set("Authorization", "Bearer synthetic-only")
	return r
}

func TestStatelessChatEligibility(t *testing.T) {
	cases := []struct {
		name, body string
		want       bool
	}{
		{"plain", plainChat, true},
		{"text blocks", `{"model":"deepseek-chat","messages":[{"role":"user","content":[{"type":"text","text":"hello"}]}]}`, true},
		{"function history", `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":null,"tool_calls":[{"id":"c1","type":"function","function":{"name":"fn","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c1","content":"ok"}],"tools":[{"type":"function","function":{"name":"fn","parameters":{"type":"object"}}}]}`, true},
		{"words are not references", `{"model":"deepseek-chat","messages":[{"role":"user","content":"explain file_id and previous_response_id"}]}`, true},
		{"duplicate", `{"model":"deepseek-chat","messages":[],"messages":[{"role":"user","content":"hi"}]}`, false},
		{"escaped duplicate", `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi","c\u006fntent":"bye"}]}`, false},
		{"file", `{"model":"deepseek-chat","messages":[{"role":"user","content":[{"type":"file","file":{"file_id":"f1"}}]}]}`, false},
		{"image", `{"model":"deepseek-chat","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.com/x"}}]}]}`, false},
		{"previous", `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}],"previous_response_id":"r1"}`, false},
		{"store false stays home", `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}],"store":false}`, false},
		{"unknown model", strings.Replace(plainChat, "deepseek-chat", "custom-plugin", 1), false},
		{"unknown field", `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}],"extra_body":{}}`, false},
		{"builtin tool", `{"model":"deepseek-chat","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"file_search"}]}`, false},
		{"missing history", `{"model":"deepseek-chat","messages":[{"role":"tool","content":"ok"}]}`, false},
		{"trailing document", plainChat + `{}`, false},
		{"invalid utf8", strings.Replace(plainChat, "hi", string([]byte{255}), 1), false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, statelessChat([]byte(tc.body), map[string]bool{"deepseek-chat": true}))
		})
	}
}

func TestGuardRoutesOriginalBytesAndMetadataExactlyOnce(t *testing.T) {
	type observation struct{ target, body, host, uri, ip, proto, auth, hop string }
	observed := make(chan observation, 16)
	backend := func(target string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				w.WriteHeader(400)
				return
			}
			observed <- observation{target, string(body), r.Host, r.RequestURI, r.Header.Get("X-Forwarded-For"), r.Header.Get("X-Forwarded-Proto"), r.Header.Get("Authorization"), r.Header.Get(hopHeader)}
			w.WriteHeader(http.StatusCreated)
		})
	}
	g, server := testGuard(t, backend("home"), backend("local"))
	cases := []struct {
		name, body, encoding string
		chunked, notReady    bool
		want                 string
	}{
		{"eligible", plainChat, "", false, false, "local"},
		{"nonstream", strings.Replace(plainChat, `"stream":true`, `"stream":false`, 1), "", false, false, "local"},
		{"reference", strings.TrimSuffix(plainChat, "}") + `,"previous_response_id":"r1"}`, "", false, false, "home"},
		{"duplicate", strings.TrimSuffix(plainChat, "}") + `,"messages":[]}`, "", false, false, "home"},
		{"compressed untouched", string([]byte{31, 139, 8, 0, 255, 0}), "gzip", false, false, "home"},
		{"known oversized", strings.Repeat("x", inspectionLimit+17), "", false, false, "home"},
		{"chunked oversized", strings.Repeat("y", inspectionLimit+17), "", true, false, "home"},
		{"chunked valid", plainChat, "", true, false, "local"},
		{"not ready", plainChat, "", false, true, "home"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if tc.notReady {
				g.readyUntil.Store(0)
			} else {
				g.readyUntil.Store(time.Now().Add(time.Hour).UnixNano())
			}
			var body io.Reader = strings.NewReader(tc.body)
			if tc.chunked {
				body = io.NopCloser(body)
			}
			r := chatRequest(t, server.URL, body)
			if tc.encoding != "" {
				r.Header.Set("Content-Encoding", tc.encoding)
			}
			res, err := server.Client().Do(r)
			require.NoError(t, err)
			res.Body.Close()
			require.Equal(t, http.StatusCreated, res.StatusCode)
			got := <-observed
			assert.Equal(t, observation{tc.want, tc.body, "original.example:8443", "/v1/chat/completions?source=sample", "203.0.113.9", "https", "Bearer synthetic-only", tc.want}, got)
			assert.Empty(t, observed)
		})
	}
	assert.EqualValues(t, 3, g.sentLocal.Load())
	assert.EqualValues(t, 6, g.sentHome.Load())
}

func TestDirectOffloadBypassStreamsOriginalBodyWithoutInspection(t *testing.T) {
	for _, tc := range []struct {
		name                                         string
		percent                                      int
		unknownLength, hop, metadataChain, otherPath bool
	}{
		{"sampled out", 0, false, false, false, false},
		{"unknown length", 100, true, false, false, false},
		{"already crossed nodes", 100, false, true, false, false},
		{"unusable candidate metadata stays home", 100, false, false, true, false},
		{"noncandidate endpoint", 100, false, false, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			firstByte := make(chan struct{})
			type observation struct {
				body, uri, host string
				headers         http.Header
			}
			observed := make(chan observation, 1)
			var remoteCalls atomic.Int64
			home := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				prefix := make([]byte, 1)
				if _, err := io.ReadFull(r.Body, prefix); err != nil {
					return
				}
				close(firstByte)
				rest, err := io.ReadAll(r.Body)
				if err != nil {
					return
				}
				observed <- observation{string(prefix) + string(rest), r.RequestURI, r.Host, r.Header.Clone()}
				w.WriteHeader(http.StatusCreated)
			})
			local := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { remoteCalls.Add(1); w.WriteHeader(500) })
			g, _ := testGuard(t, home, local, func(c *configuration) { c.directOffload = true; c.samplePercent = tc.percent })
			reader, writer := io.Pipe()
			defer reader.Close()
			defer writer.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			r := chatRequest(t, "http://guard", reader).WithContext(ctx)
			r.RemoteAddr = "127.0.0.1:1234"
			r.ContentLength = int64(len(plainChat))
			if tc.unknownLength {
				r.ContentLength = -1
			}
			if tc.hop {
				r.Header.Set(hopHeader, "home")
			}
			if tc.otherPath {
				r.URL.Path = "/v1/responses"
			}
			r.URL.RawQuery = "a=%ZZ&b=x;y&keep=1&keep=2"
			r.Header.Set("X-Real-IP", "203.0.113.17")
			r.Header.Set("X-Forwarded-Host", "forwarded.fixture.invalid")
			r.Header.Set("Forwarded", "for=203.0.113.9;proto=https")
			if tc.metadataChain {
				r.Header.Add("X-Forwarded-For", "198.51.100.4")
				r.Header.Add("X-Forwarded-Proto", "http")
			}
			w := httptest.NewRecorder()
			done := make(chan struct{})
			go func() { defer close(done); g.ServeHTTP(w, r) }()
			_, err := writer.Write([]byte(plainChat[:1]))
			require.NoError(t, err)
			select {
			case <-firstByte:
			case <-ctx.Done():
				t.Fatal("bypass waited for the complete request body before forwarding")
			}
			_, err = writer.Write([]byte(plainChat[1:]))
			require.NoError(t, err)
			require.NoError(t, writer.Close())
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("bypass did not complete")
			}
			require.Equal(t, http.StatusCreated, w.Code)
			got := <-observed
			assert.Equal(t, plainChat, got.body)
			assert.Equal(t, r.URL.RequestURI(), got.uri)
			assert.Equal(t, r.Host, got.host)
			for _, key := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Proto", "X-Forwarded-Host", "X-Real-IP", "Authorization", hopHeader} {
				assert.Equal(t, r.Header.Values(key), got.headers.Values(key), key)
			}
			assert.Zero(t, remoteCalls.Load())
		})
	}
}

func TestDirectOffloadSamplesEligibleRequestsAndSeparatesHealth(t *testing.T) {
	var remoteCalls, homeCalls atomic.Int64
	largeHeader := strings.Repeat("x", (1<<20)+8192)
	home := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		homeCalls.Add(1)
		w.Header().Set("X-Codex-Turn-State", largeHeader)
		w.WriteHeader(http.StatusAccepted)
		_, _ = w.Write([]byte("gateway-response"))
	})
	remote := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
	})
	g, server := testGuard(t, home, remote, func(c *configuration) { c.directOffload = true; c.samplePercent = 100 })
	res, err := server.Client().Do(chatRequest(t, server.URL, strings.NewReader(plainChat)))
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, http.StatusCreated, res.StatusCode)
	assert.EqualValues(t, 1, remoteCalls.Load())
	for _, path := range []string{"/internal/health", "/v1/responses?long=" + strings.Repeat("q", 12<<10)} {
		r, err := http.NewRequest(http.MethodGet, server.URL+path, nil)
		require.NoError(t, err)
		r.Header.Set("X-Fixture-Large", strings.Repeat("h", 12<<10))
		res, err := server.Client().Do(r)
		require.NoError(t, err)
		body, err := io.ReadAll(res.Body)
		res.Body.Close()
		require.NoError(t, err)
		assert.Equal(t, http.StatusAccepted, res.StatusCode)
		assert.Equal(t, largeHeader, res.Header.Get("X-Codex-Turn-State"))
		assert.Equal(t, "gateway-response", string(body))
	}
	before := homeCalls.Load()
	for _, method := range []string{http.MethodGet, http.MethodPost} {
		r, err := http.NewRequest(method, server.URL+"/internal/metrics", nil)
		require.NoError(t, err)
		res, err := server.Client().Do(r)
		require.NoError(t, err)
		res.Body.Close()
		assert.Equal(t, http.StatusNotFound, res.StatusCode)
	}
	assert.Equal(t, before, homeCalls.Load())
	assert.EqualValues(t, 1, remoteCalls.Load())
	request := httptest.NewRequest(http.MethodGet, "/internal/health", nil)
	request.RemoteAddr = "127.0.0.1:1234"
	w := httptest.NewRecorder()
	g.serveHealth(w, request)
	assert.Equal(t, http.StatusOK, w.Code)
	assert.Contains(t, w.Body.String(), `"local_ready":true`)
	assert.NotContains(t, w.Body.String(), "gateway-response")
	request.RemoteAddr = "198.51.100.1:1234"
	w = httptest.NewRecorder()
	g.serveHealth(w, request)
	assert.Equal(t, http.StatusForbidden, w.Code)
}

func TestGuardTrustBoundaryAndLoop(t *testing.T) {
	var calls atomic.Int64
	backend := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(204) })
	g, server := testGuard(t, backend, backend)
	for _, tc := range []struct {
		name   string
		change func(*http.Request)
		want   int
	}{
		{"loop", func(r *http.Request) { r.Header.Set(hopHeader, "home") }, 508},
		{"empty loop header", func(r *http.Request) { r.Header.Set(hopHeader, "") }, 508},
		{"forged chain", func(r *http.Request) { r.Header.Set("X-Forwarded-For", "192.0.2.1, 203.0.113.9") }, 400},
		{"duplicate proto", func(r *http.Request) { r.Header.Add("X-Forwarded-Proto", "http") }, 400},
		{"invalid proto", func(r *http.Request) { r.Header.Set("X-Forwarded-Proto", "file") }, 400},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := chatRequest(t, server.URL, strings.NewReader(plainChat))
			tc.change(r)
			res, err := server.Client().Do(r)
			require.NoError(t, err)
			res.Body.Close()
			assert.Equal(t, tc.want, res.StatusCode)
		})
	}
	r := chatRequest(t, server.URL, strings.NewReader(plainChat))
	r.RemoteAddr = "198.51.100.7:1234"
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	assert.Equal(t, 403, w.Code)
	assert.Zero(t, calls.Load())
}

func TestGuardNeverReplaysFailedPostOrFollowsRedirect(t *testing.T) {
	var homeCalls, localCalls atomic.Int64
	home := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { homeCalls.Add(1); w.WriteHeader(204) })
	local := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		localCalls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		connection, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			connection.Close()
		}
	})
	g, server := testGuard(t, home, local)
	request := chatRequest(t, server.URL, strings.NewReader(plainChat))
	request.Header.Set("Idempotency-Key", "synthetic")
	res, err := server.Client().Do(request)
	require.NoError(t, err)
	res.Body.Close()
	assert.Equal(t, 502, res.StatusCode)
	assert.EqualValues(t, 1, localCalls.Load())
	assert.Zero(t, homeCalls.Load())
	assert.False(t, g.localReady())
	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", "http://198.51.100.1/leak")
		w.WriteHeader(307)
	}))
	defer redirect.Close()
	u, err := url.Parse(redirect.URL)
	require.NoError(t, err)
	g2 := newGuard(configuration{home: u, local: g.config.local, edges: g.config.edges, models: g.config.models})
	r := chatRequest(t, "http://guard", strings.NewReader(plainChat))
	r.RemoteAddr = "127.0.0.1:1"
	w := httptest.NewRecorder()
	g2.ServeHTTP(w, r)
	assert.Equal(t, 307, w.Code)
	assert.Equal(t, "http://198.51.100.1/leak", w.Header().Get("Location"))
}

func TestGuardStreamsBeforeCompletionAndPropagatesCancel(t *testing.T) {
	cancelled := make(chan struct{})
	local := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: first\n\n"))
		w.(http.Flusher).Flush()
		<-r.Context().Done()
		close(cancelled)
	})
	_, server := testGuard(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(500) }), local)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	r := chatRequest(t, server.URL, strings.NewReader(plainChat)).WithContext(ctx)
	res, err := server.Client().Do(r)
	require.NoError(t, err)
	first := make([]byte, len("data: first\n\n"))
	_, err = io.ReadFull(res.Body, first)
	require.NoError(t, err)
	assert.Equal(t, "data: first\n\n", string(first))
	cancel()
	res.Body.Close()
	select {
	case <-cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream did not observe cancellation")
	}
}

func TestGuardLeavesWebSocketOnHome(t *testing.T) {
	var localCalls atomic.Int64
	closed := make(chan struct{})
	home := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upgrader := websocket.Upgrader{}
		connection, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer connection.Close()
		defer close(closed)
		for {
			kind, payload, err := connection.ReadMessage()
			if err != nil {
				return
			}
			if connection.WriteMessage(kind, payload) != nil {
				return
			}
		}
	})
	local := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { localCalls.Add(1); w.WriteHeader(500) })
	g, server := testGuard(t, home, local)
	headers := http.Header{"X-Forwarded-For": []string{"203.0.113.9"}, "X-Forwarded-Proto": []string{"https"}}
	connection, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", headers)
	require.NoError(t, err)
	require.NoError(t, connection.SetReadDeadline(time.Now().Add(5*time.Second)))
	require.NoError(t, connection.WriteMessage(websocket.TextMessage, []byte("synthetic hold")))
	_, payload, err := connection.ReadMessage()
	require.NoError(t, err)
	assert.Equal(t, "synthetic hold", string(payload))
	assert.EqualValues(t, 1, g.active.Load())
	assert.Zero(t, localCalls.Load())
	connection.Close()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("home WebSocket did not close")
	}
}

func TestGuardHealthIsPrivateExpiresAndDoesNotFollowRedirect(t *testing.T) {
	var redirected atomic.Int64
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { redirected.Add(1); w.WriteHeader(200) }))
	defer target.Close()
	local := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", target.URL)
		w.WriteHeader(302)
	})
	g, server := testGuard(t, local, local)
	client := &http.Client{Transport: transport(nil), Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	assert.False(t, g.probeLocal(context.Background(), client))
	assert.Zero(t, redirected.Load())
	health, err := url.Parse(target.URL)
	require.NoError(t, err)
	g.config.health = health
	assert.True(t, g.probeLocal(context.Background(), client))
	g.config.readyFile = filepath.Join(t.TempDir(), "ready")
	assert.False(t, g.probeLocal(context.Background(), client))
	require.NoError(t, os.WriteFile(g.config.readyFile, []byte("ready"), 0600))
	assert.True(t, g.probeLocal(context.Background(), client))
	require.NoError(t, os.Remove(g.config.readyFile))
	assert.False(t, g.probeLocal(context.Background(), client))
	g.readyUntil.Store(time.Now().Add(-time.Second).UnixNano())
	assert.False(t, g.localReady())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); g.healthLoop(ctx) }()
	cancel()
	<-done
	assert.False(t, g.localReady())
	r, err := http.NewRequest("GET", server.URL+"/internal/health", nil)
	require.NoError(t, err)
	r.RemoteAddr = "198.51.100.7:9"
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	assert.Equal(t, 403, w.Code)
	r.RemoteAddr = "127.0.0.1:9"
	w = httptest.NewRecorder()
	g.ServeHTTP(w, r)
	assert.Equal(t, 200, w.Code)
	assert.Contains(t, w.Body.String(), `"local_ready":false`)
}

func guardTLSFixture(t *testing.T) (string, string, tls.Certificate, *x509.CertPool) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "isolated fixture"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	require.NoError(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	require.NoError(t, err)
	roots := x509.NewCertPool()
	require.True(t, roots.AppendCertsFromPEM(certPEM))
	directory := t.TempDir()
	certPath, keyPath := filepath.Join(directory, "cert.pem"), filepath.Join(directory, "key.pem")
	require.NoError(t, os.WriteFile(certPath, certPEM, 0600))
	require.NoError(t, os.WriteFile(keyPath, keyPEM, 0600))
	return certPath, keyPath, pair, roots
}

func TestGuardConfigurationAndMutualTLS(t *testing.T) {
	for _, raw := range []string{"http://example.com", "http://198.51.100.1", "http://169.254.169.254", "http://127.0.0.1@198.51.100.1", "http://127.0.0.1/private", "http://127.0.0.1?target=x", "http://0.0.0.0", "http://[::]", "http://127.0.0.1:0"} {
		_, err := privateOrigin(raw)
		assert.Error(t, err, raw)
	}
	certPath, keyPath, pair, roots := guardTLSFixture(t)
	var calls atomic.Int64
	home := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1); w.WriteHeader(204) }))
	home.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	home.StartTLS()
	defer home.Close()
	for key, value := range map[string]string{"CANARY_LISTEN": "127.0.0.1:18080", "CANARY_HOME_URL": home.URL, "CANARY_LOCAL_URL": "http://127.0.0.1:3000", "CANARY_TRUSTED_EDGE_IPS": "127.0.0.1", "CANARY_MODELS": "deepseek-chat", "CANARY_HOME_CA_FILE": certPath, "CANARY_HOME_CERT_FILE": certPath, "CANARY_HOME_KEY_FILE": keyPath, "CANARY_LOCAL_HEALTH_URL": "", "CANARY_READY_FILE": "", "CANARY_LOCAL_CA_FILE": "", "CANARY_LOCAL_CERT_FILE": "", "CANARY_LOCAL_KEY_FILE": ""} {
		t.Setenv(key, value)
	}
	config, err := readConfiguration()
	require.NoError(t, err)
	g := newGuard(config)
	r := chatRequest(t, "http://guard", bytes.NewBufferString(plainChat))
	r.RemoteAddr = "127.0.0.1:1"
	w := httptest.NewRecorder()
	g.ServeHTTP(w, r)
	assert.Equal(t, 204, w.Code)
	assert.EqualValues(t, 1, calls.Load())
	config.homeTLS = config.homeTLS.Clone()
	config.homeTLS.Certificates = nil
	g = newGuard(config)
	w = httptest.NewRecorder()
	r = chatRequest(t, "http://guard", strings.NewReader(plainChat))
	r.RemoteAddr = "127.0.0.1:1"
	g.ServeHTTP(w, r)
	assert.Equal(t, 502, w.Code)
	assert.EqualValues(t, 1, calls.Load())
	t.Setenv("CANARY_TRUSTED_EDGE_IPS", "127.0.0.0/8")
	_, err = readConfiguration()
	assert.Error(t, err)
}

func TestDirectOffloadConfigurationIsExplicitAndPrivate(t *testing.T) {
	for key, value := range map[string]string{
		"CANARY_LISTEN": "127.0.0.1:3000", "CANARY_HOME_URL": "http://127.0.0.1:3001", "CANARY_LOCAL_URL": "http://127.0.0.1:28086",
		"CANARY_TRUSTED_EDGE_IPS": "127.0.0.1", "CANARY_MODELS": "deepseek-flash", "CANARY_DIRECT_OFFLOAD": "", "CANARY_SAMPLE_PERCENT": "", "CANARY_HEALTH_LISTEN": "",
		"CANARY_HOME_CA_FILE": "", "CANARY_HOME_CERT_FILE": "", "CANARY_HOME_KEY_FILE": "", "CANARY_LOCAL_HEALTH_URL": "", "CANARY_READY_FILE": "", "CANARY_LOCAL_CA_FILE": "", "CANARY_LOCAL_CERT_FILE": "", "CANARY_LOCAL_KEY_FILE": "",
		"CANARY_CPU_AUTO_OFFLOAD": "", "CANARY_REMOTE_VERSION": "",
	} {
		t.Setenv(key, value)
	}
	config, err := readConfiguration()
	require.NoError(t, err)
	assert.False(t, config.directOffload)
	assert.Equal(t, 100, config.samplePercent)
	t.Setenv("CANARY_DIRECT_OFFLOAD", "true")
	t.Setenv("CANARY_HEALTH_LISTEN", "127.0.0.1:28087")
	t.Setenv("CANARY_SAMPLE_PERCENT", "5")
	config, err = readConfiguration()
	require.NoError(t, err)
	assert.True(t, config.directOffload)
	assert.Equal(t, 5, config.samplePercent)
	for _, tc := range []struct {
		name, key, value string
		valid            bool
	}{
		{"zero local only", "CANARY_SAMPLE_PERCENT", "0", true},
		{"five percent", "CANARY_SAMPLE_PERCENT", "5", true},
		{"above maximum", "CANARY_SAMPLE_PERCENT", "101", false},
		{"negative", "CANARY_SAMPLE_PERCENT", "-1", false},
		{"missing percentage", "CANARY_SAMPLE_PERCENT", "", false},
		{"same port", "CANARY_HEALTH_LISTEN", "127.0.0.1:3000", false},
		{"public health", "CANARY_HEALTH_LISTEN", "198.51.100.1:28087", false},
		{"all interfaces health", "CANARY_HEALTH_LISTEN", "0.0.0.0:28087", false},
		{"missing health", "CANARY_HEALTH_LISTEN", "", false},
		{"invalid mode", "CANARY_DIRECT_OFFLOAD", "not-a-bool", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := readConfiguration()
			if tc.valid {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
			}
		})
	}
	t.Run("automatic CPU mode", func(t *testing.T) {
		t.Setenv("CANARY_CPU_AUTO_OFFLOAD", "true")
		t.Setenv("CANARY_SAMPLE_PERCENT", "")
		t.Setenv("CANARY_REMOTE_VERSION", "fixture-version")
		config, err := readConfiguration()
		require.NoError(t, err)
		assert.True(t, config.cpuAutoOffload)
		assert.Equal(t, 100, config.samplePercent)
		assert.Equal(t, "fixture-version", config.remoteVersion)
		for _, tc := range []struct{ key, value string }{
			{"CANARY_SAMPLE_PERCENT", "30"}, {"CANARY_DIRECT_OFFLOAD", "false"},
			{"CANARY_CPU_AUTO_OFFLOAD", "invalid"}, {"CANARY_REMOTE_VERSION", ""},
			{"CANARY_REMOTE_VERSION", "bad\nversion"},
		} {
			t.Run(tc.key+tc.value, func(t *testing.T) {
				t.Setenv(tc.key, tc.value)
				_, err := readConfiguration()
				require.Error(t, err)
			})
		}
	})
}

func TestHostCPUThresholdRecoveryAndUnavailableSamples(t *testing.T) {
	ticks, err := parseHostCPUTicks("cpu 20 10 20 30 10 5 5 0 900 300\n")
	require.NoError(t, err)
	assert.Equal(t, hostCPUTicks{total: 100, idle: 40}, ticks, "guest time must not be counted twice")
	for _, raw := range []string{"cpu0 1 2 3 4 5 6 7 8", "cpu 1 2 3", "cpu -1 2 3 4 5 6 7 8", "cpu 18446744073709551615 1 0 0 0 0 0 0"} {
		_, err := parseHostCPUTicks(raw)
		require.Error(t, err)
	}
	var state hostCPUState
	now := time.Unix(100, 0)
	ticks = hostCPUTicks{total: 1000, idle: 500}
	assert.False(t, state.observe(ticks, nil, now).valid)
	for _, tc := range []struct {
		name           string
		busy           uint64
		gap            time.Duration
		failure        bool
		valid, offload bool
		reason         string
	}{
		{"exactly fifty stays home", 50, 2 * time.Second, false, true, false, "cpu_below_threshold"},
		{"above fifty admits immediately", 51, 2 * time.Second, false, true, true, "cpu_above_threshold"},
		{"exactly forty holds", 40, 2 * time.Second, false, true, true, "cpu_hysteresis"},
		{"first low", 39, 2 * time.Second, false, true, true, "cpu_recovery_pending"},
		{"middle band resets low streak", 45, 2 * time.Second, false, true, true, "cpu_hysteresis"},
		{"low one", 39, 2 * time.Second, false, true, true, "cpu_recovery_pending"},
		{"low two", 39, 2 * time.Second, false, true, true, "cpu_recovery_pending"},
		{"low three restores home", 39, 2 * time.Second, false, true, false, "cpu_below_threshold"},
		{"high again", 80, 2 * time.Second, false, true, true, "cpu_above_threshold"},
		{"read failure goes home", 80, 2 * time.Second, true, false, false, "cpu_unavailable"},
		{"recovery needs new baseline", 80, 2 * time.Second, false, false, false, "cpu_warming"},
		{"fresh high", 80, 2 * time.Second, false, true, true, "cpu_above_threshold"},
		{"sampling gap discards old decision", 80, 6 * time.Second, false, false, false, "cpu_warming"},
		{"middle band after gap stays home", 45, 2 * time.Second, false, true, false, "cpu_below_threshold"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now = now.Add(tc.gap)
			ticks.total += 100
			ticks.idle += 100 - tc.busy
			var readErr error
			if tc.failure {
				readErr = errors.New("unavailable")
			}
			sample := state.observe(ticks, readErr, now)
			assert.Equal(t, tc.valid, sample.valid)
			assert.Equal(t, tc.offload, sample.offload)
			assert.Equal(t, tc.reason, sample.reason)
			if tc.valid {
				assert.Equal(t, float64(tc.busy), sample.percent)
			}
		})
	}
	assert.False(t, state.observe(hostCPUTicks{total: 1}, nil, now.Add(2*time.Second)).valid)
}

func TestAutomaticOffloadAdmissionAndPrivateDecision(t *testing.T) {
	var probes atomic.Int64
	handler := func(name string) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/status" {
				probes.Add(1)
			}
			body, _ := io.ReadAll(r.Body)
			w.Header().Set("X-Fixture-Origin", name)
			_, _ = w.Write(body)
		}
	}
	g, server := testGuard(t, handler("home"), handler("remote"), func(c *configuration) {
		c.directOffload, c.cpuAutoOffload, c.samplePercent, c.remoteVersion = true, true, 100, "fixture-version"
	})
	for _, tc := range []struct {
		name, body, want string
		sample           *hostCPUSample
		unready, hop     bool
	}{
		{name: "no sample", body: plainChat, want: "home"},
		{name: "high CPU", body: plainChat, want: "remote", sample: &hostCPUSample{valid: true, offload: true, percent: 75, reason: "cpu_above_threshold"}},
		{name: "low CPU", body: plainChat, want: "home", sample: &hostCPUSample{valid: true, percent: 35, reason: "cpu_below_threshold"}},
		{name: "stale CPU", body: plainChat, want: "home", sample: &hostCPUSample{at: time.Now().Add(-time.Minute), valid: true, offload: true, percent: 75}},
		{name: "unavailable CPU", body: plainChat, want: "home", sample: &hostCPUSample{reason: "cpu_unavailable"}},
		{name: "target unready", body: plainChat, want: "home", unready: true, sample: &hostCPUSample{valid: true, offload: true, percent: 75}},
		{name: "already forwarded", body: plainChat, want: "home", hop: true, sample: &hostCPUSample{valid: true, offload: true, percent: 75}},
		{name: "sticky file stays home", body: `{"model":"deepseek-chat","messages":[{"role":"user","content":[{"type":"file","file":{"file_id":"f1"}}]}]}`, want: "home", sample: &hostCPUSample{valid: true, offload: true, percent: 75}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.sample != nil && tc.sample.at.IsZero() {
				tc.sample.at = time.Now()
			}
			g.cpu.Store(tc.sample)
			g.readyUntil.Store(time.Now().Add(time.Minute).UnixNano())
			if tc.unready {
				g.readyUntil.Store(0)
			}
			request := chatRequest(t, server.URL, strings.NewReader(tc.body))
			if tc.hop {
				request.Header.Set(hopHeader, "local")
			}
			response, err := server.Client().Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			assert.Equal(t, tc.want, response.Header.Get("X-Fixture-Origin"))
			assert.Equal(t, tc.body, string(body))
		})
	}
	assert.Zero(t, probes.Load(), "admission never performs remote status calls")
	g.cpu.Store(&hostCPUSample{at: time.Now(), valid: true, offload: true, percent: 75, reason: "cpu_above_threshold"})
	g.readyUntil.Store(time.Now().Add(time.Minute).UnixNano())
	r := httptest.NewRequest("GET", "/internal/health", nil)
	r.RemoteAddr = "127.0.0.1:1234"
	w := httptest.NewRecorder()
	g.serveHealth(w, r)
	var health map[string]any
	require.NoError(t, common.Unmarshal(w.Body.Bytes(), &health))
	assert.Equal(t, "cpu", health["routing_mode"])
	assert.Equal(t, "fixture-version", health["expected_remote_version"])
	assert.Equal(t, true, health["offload_decision"])
	assert.Equal(t, float64(75), health["cpu_percent"])
	r.RemoteAddr = "198.51.100.7:1234"
	w = httptest.NewRecorder()
	g.serveHealth(w, r)
	assert.Equal(t, http.StatusForbidden, w.Code)
}

func TestAutomaticOffloadRecoveryDoesNotMoveInflightResponse(t *testing.T) {
	release := make(chan struct{}, 1)
	defer func() {
		select {
		case release <- struct{}{}:
		default:
		}
	}()
	var remoteCalls, homeCalls atomic.Int64
	home := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { homeCalls.Add(1); _, _ = w.Write([]byte("home")) })
	remote := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteCalls.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: started\n\n"))
		w.(http.Flusher).Flush()
		select {
		case <-release:
			_, _ = w.Write([]byte("data: complete\n\n"))
		case <-r.Context().Done():
		}
	})
	g, server := testGuard(t, home, remote, func(c *configuration) { c.directOffload = true; c.cpuAutoOffload = true; c.samplePercent = 100 })
	g.cpu.Store(&hostCPUSample{at: time.Now(), valid: true, offload: true, percent: 80})
	response, err := server.Client().Do(chatRequest(t, server.URL, strings.NewReader(plainChat)))
	require.NoError(t, err)
	defer response.Body.Close()
	first := make([]byte, len("data: started\n\n"))
	_, err = io.ReadFull(response.Body, first)
	require.NoError(t, err)
	g.cpu.Store(&hostCPUSample{at: time.Now(), valid: true, percent: 30})
	g.readyUntil.Store(0)
	next, err := server.Client().Do(chatRequest(t, server.URL, strings.NewReader(plainChat)))
	require.NoError(t, err)
	body, err := io.ReadAll(next.Body)
	next.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, "home", string(body))
	release <- struct{}{}
	body, err = io.ReadAll(response.Body)
	require.NoError(t, err)
	assert.Equal(t, "data: complete\n\n", string(body))
	assert.EqualValues(t, 1, remoteCalls.Load())
	assert.EqualValues(t, 1, homeCalls.Load())
}

func TestAutomaticOffloadRequiresExactRemoteHealthVersion(t *testing.T) {
	var body atomic.Value
	body.Store("")
	remote := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(body.Load().(string))) })
	g, _ := testGuard(t, remote, remote, func(c *configuration) {
		c.directOffload = true
		c.cpuAutoOffload = true
		c.remoteVersion = "expected-version"
	})
	client := &http.Client{Timeout: time.Second}
	for _, tc := range []struct {
		body string
		want bool
	}{
		{`{"success":true,"data":{"version":"expected-version"}}`, true},
		{`{"success":true,"data":{"version":"other-version"}}`, false},
		{`{"success":false,"data":{"version":"expected-version"}}`, false},
		{`{"success":true}`, false}, {`invalid`, false}, {strings.Repeat("x", 65537), false},
	} {
		body.Store(tc.body)
		assert.Equal(t, tc.want, g.probeLocal(context.Background(), client))
	}
}

func TestDirectOffloadPublicOriginRequiresMutualTLS(t *testing.T) {
	cert, key, _, _ := guardTLSFixture(t)
	for name, value := range map[string]string{
		"CANARY_LISTEN": "127.0.0.1:3000", "CANARY_HOME_URL": "http://127.0.0.1:3001", "CANARY_LOCAL_URL": "https://192.0.2.84:28443",
		"CANARY_TRUSTED_EDGE_IPS": "127.0.0.1", "CANARY_MODELS": "deepseek-chat", "CANARY_DIRECT_OFFLOAD": "true", "CANARY_SAMPLE_PERCENT": "100", "CANARY_HEALTH_LISTEN": "127.0.0.1:28087",
		"CANARY_HOME_CA_FILE": "", "CANARY_HOME_CERT_FILE": "", "CANARY_HOME_KEY_FILE": "", "CANARY_LOCAL_HEALTH_URL": "", "CANARY_READY_FILE": "",
		"CANARY_CPU_AUTO_OFFLOAD": "true", "CANARY_REMOTE_VERSION": "fixture-version",
		"CANARY_LOCAL_CA_FILE": cert, "CANARY_LOCAL_CERT_FILE": cert, "CANARY_LOCAL_KEY_FILE": key,
	} {
		t.Setenv(name, value)
	}
	config, err := readConfiguration()
	require.NoError(t, err)
	require.NotNil(t, config.localTLS)
	assert.False(t, config.localTLS.InsecureSkipVerify)
	assert.Empty(t, config.localTLS.ServerName, "the destination IP must be verified without an identity override")
	for _, tc := range []struct{ name, key, value string }{
		{"public home remains forbidden", "CANARY_HOME_URL", "https://192.0.2.84:28443"},
		{"plaintext public", "CANARY_LOCAL_URL", "http://192.0.2.84:28443"},
		{"DNS", "CANARY_LOCAL_URL", "https://remote.example:28443"},
		{"credentials", "CANARY_LOCAL_URL", "https://user@192.0.2.84:28443"},
		{"query", "CANARY_LOCAL_URL", "https://192.0.2.84:28443?"},
		{"path", "CANARY_LOCAL_URL", "https://192.0.2.84:28443/private"},
		{"multicast", "CANARY_LOCAL_URL", "https://224.0.0.1:28443"},
		{"link-local", "CANARY_LOCAL_URL", "https://169.254.169.254:28443"},
		{"unspecified", "CANARY_LOCAL_URL", "https://0.0.0.0:28443"},
		{"invalid port", "CANARY_LOCAL_URL", "https://192.0.2.84:65536"},
		{"missing CA", "CANARY_LOCAL_CA_FILE", ""},
		{"missing cert", "CANARY_LOCAL_CERT_FILE", ""},
		{"missing key", "CANARY_LOCAL_KEY_FILE", ""},
		{"invalid CA", "CANARY_LOCAL_CA_FILE", key},
		{"invalid key", "CANARY_LOCAL_KEY_FILE", cert},
		{"health foreign origin", "CANARY_LOCAL_HEALTH_URL", "https://127.0.0.1:28443/api/status"},
		{"health query", "CANARY_LOCAL_HEALTH_URL", "https://192.0.2.84:28443/api/status?"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			_, err := readConfiguration()
			require.Error(t, err)
		})
	}
	t.Run("public destination unavailable to canary mode", func(t *testing.T) {
		t.Setenv("CANARY_DIRECT_OFFLOAD", "false")
		t.Setenv("CANARY_CPU_AUTO_OFFLOAD", "false")
		t.Setenv("CANARY_HEALTH_LISTEN", "")
		_, err := readConfiguration()
		require.Error(t, err)
	})
}

func TestDirectOffloadMutualTLSHealthAndStream(t *testing.T) {
	cert, key, pair, roots := guardTLSFixture(t)
	var calls, homeCalls atomic.Int64
	release := make(chan struct{})
	var releaseOnce sync.Once
	defer func() { releaseOnce.Do(func() { close(release) }) }()
	var healthBody atomic.Value
	healthBody.Store(`{"success":true,"data":{"version":"fixture-version"}}`)
	remote := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !assert.NotNil(t, r.TLS) || !assert.NotEmpty(t, r.TLS.VerifiedChains) {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/api/status" {
			_, _ = io.WriteString(w, healthBody.Load().(string))
			return
		}
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		assert.Equal(t, plainChat, string(body))
		assert.Equal(t, "Bearer synthetic-only", r.Header.Get("Authorization"))
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = io.WriteString(w, "data: started\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
			_, _ = io.WriteString(w, "data: completed\n\n")
		case <-r.Context().Done():
		}
	}))
	remote.TLS = &tls.Config{MinVersion: tls.VersionTLS12, Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	remote.StartTLS()
	defer remote.Close()
	t.Setenv("CANARY_LOCAL_CA_FILE", cert)
	t.Setenv("CANARY_LOCAL_CERT_FILE", cert)
	t.Setenv("CANARY_LOCAL_KEY_FILE", key)
	local, err := privateOrigin(remote.URL)
	require.NoError(t, err)
	localTLS, err := mutualTLS(local, "CANARY_LOCAL", true)
	require.NoError(t, err)
	home := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { homeCalls.Add(1); _, _ = io.WriteString(w, "home") })
	g, server := testGuard(t, home, home, func(c *configuration) {
		c.directOffload, c.cpuAutoOffload, c.samplePercent = true, true, 100
		c.remoteVersion, c.local, c.localTLS = "fixture-version", local, localTLS
		health := *local
		health.Path = "/api/status"
		c.health = &health
	})
	// Exercise the production health-loop transport, not an independently built client.
	g.readyUntil.Store(0)
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); g.healthLoop(ctx) }()
	t.Cleanup(func() { cancel(); <-done })
	require.Eventually(t, g.localReady, 2*time.Second, 10*time.Millisecond)
	cancel()
	<-done
	g.readyUntil.Store(time.Now().Add(time.Hour).UnixNano())
	g.cpu.Store(&hostCPUSample{at: time.Now(), valid: true, offload: true, percent: 80})
	response, err := server.Client().Do(chatRequest(t, server.URL, strings.NewReader(plainChat)))
	require.NoError(t, err)
	defer response.Body.Close()
	first := make([]byte, len("data: started\n\n"))
	_, err = io.ReadFull(response.Body, first)
	require.NoError(t, err)
	g.readyUntil.Store(0)
	next, err := server.Client().Do(chatRequest(t, server.URL, strings.NewReader(plainChat)))
	require.NoError(t, err)
	body, err := io.ReadAll(next.Body)
	next.Body.Close()
	require.NoError(t, err)
	assert.Equal(t, "home", string(body))
	releaseOnce.Do(func() { close(release) })
	body, err = io.ReadAll(response.Body)
	require.NoError(t, err)
	assert.Equal(t, "data: completed\n\n", string(body))
	assert.EqualValues(t, 1, calls.Load())
	assert.EqualValues(t, 1, homeCalls.Load())
	for _, mode := range []string{"no client certificate", "untrusted CA", "IP SAN mismatch", "wrong version"} {
		t.Run(mode, func(t *testing.T) {
			config := g.config
			config.localTLS = localTLS.Clone()
			switch mode {
			case "no client certificate":
				config.localTLS.Certificates = nil
			case "untrusted CA":
				config.localTLS.RootCAs = x509.NewCertPool()
			case "IP SAN mismatch":
				config.localTLS.ServerName = "192.0.2.84"
			case "wrong version":
				healthBody.Store(`{"success":true,"data":{"version":"other"}}`)
			}
			guard := newGuard(config)
			client := &http.Client{Transport: transport(config.localTLS), Timeout: time.Second}
			defer client.CloseIdleConnections()
			assert.False(t, guard.probeLocal(t.Context(), client))
			if mode == "wrong version" {
				return
			}
			guard.cpu.Store(&hostCPUSample{at: time.Now(), valid: true, offload: true, percent: 80})
			guard.readyUntil.Store(time.Now().Add(time.Hour).UnixNano())
			r := chatRequest(t, "http://guard", strings.NewReader(plainChat))
			r.RemoteAddr = "127.0.0.1:1"
			w := httptest.NewRecorder()
			guard.ServeHTTP(w, r)
			assert.Equal(t, http.StatusBadGateway, w.Code)
			assert.False(t, guard.localReady())
			assert.EqualValues(t, 1, calls.Load(), "failed TLS must not reach the model")
			assert.EqualValues(t, 1, homeCalls.Load(), "an attempted POST must never replay at home")
		})
	}
}
