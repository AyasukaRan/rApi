// canary-guard admits a small, already sampled set of stateless requests to a
// private satellite. It never authenticates, settles, or retries model requests.
package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"log"
	"math/rand/v2"
	"mime"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"os/signal"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
)

const inspectionLimit = 2 << 20
const hopHeader = "X-New-Api-Canary-Hop"

type configuration struct {
	listen              string
	home, local, health *url.URL
	edges               map[netip.Addr]bool
	models              map[string]bool
	readyFile           string
	homeTLS, localTLS   *tls.Config
	directOffload       bool
	samplePercent       int
	healthListen        string
	cpuAutoOffload      bool
	remoteVersion       string
}

// Literal addresses prevent DNS rebinding; HTTP is intended for a private
// network or a loopback TLS adapter. Cross-host production traffic uses mTLS.
func privateOrigin(raw string) (*url.URL, error) {
	return literalOrigin(raw, false)
}

func literalOrigin(raw string, allowPublic bool) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.User != nil || u.Opaque != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid private origin")
	}
	ip, err := netip.ParseAddr(u.Hostname())
	if err != nil || ip.Zone() != "" || (!ip.IsPrivate() && !ip.IsLoopback() && (!allowPublic || !ip.IsGlobalUnicast())) {
		return nil, errors.New("allowed literal origin required")
	}
	if port := u.Port(); port != "" {
		n, err := strconv.Atoi(port)
		if err != nil || n < 1 || n > 65535 {
			return nil, errors.New("invalid origin port")
		}
	}
	u.Path = ""
	return u, nil
}

func readConfiguration() (configuration, error) {
	c := configuration{listen: os.Getenv("CANARY_LISTEN"), readyFile: os.Getenv("CANARY_READY_FILE"), edges: map[netip.Addr]bool{}, models: map[string]bool{}, samplePercent: 100}
	host, port, err := net.SplitHostPort(c.listen)
	ip, ipErr := netip.ParseAddr(host)
	p, portErr := strconv.Atoi(port)
	if err != nil || ipErr != nil || ip.Zone() != "" || (!ip.IsPrivate() && !ip.IsLoopback()) || portErr != nil || p < 1 || p > 65535 {
		return c, errors.New("explicit private listen address required")
	}
	if raw := os.Getenv("CANARY_DIRECT_OFFLOAD"); raw != "" {
		c.directOffload, err = strconv.ParseBool(raw)
		if err != nil {
			return c, errors.New("invalid direct offload mode")
		}
	}
	if raw := os.Getenv("CANARY_CPU_AUTO_OFFLOAD"); raw != "" {
		c.cpuAutoOffload, err = strconv.ParseBool(raw)
		if err != nil || c.cpuAutoOffload && !c.directOffload {
			return c, errors.New("automatic CPU offload requires direct mode")
		}
	}
	if raw := os.Getenv("CANARY_SAMPLE_PERCENT"); raw != "" {
		c.samplePercent, err = strconv.Atoi(raw)
		if err != nil || c.samplePercent < 0 || c.samplePercent > 100 || (!c.directOffload && c.samplePercent != 100) {
			return c, errors.New("invalid sample percentage")
		}
	}
	c.healthListen = os.Getenv("CANARY_HEALTH_LISTEN")
	if c.directOffload {
		if !c.cpuAutoOffload && os.Getenv("CANARY_SAMPLE_PERCENT") == "" {
			return c, errors.New("direct offload requires an explicit sample percentage")
		}
		if c.cpuAutoOffload {
			c.remoteVersion = os.Getenv("CANARY_REMOTE_VERSION")
			if c.samplePercent != 100 || c.remoteVersion == "" || len(c.remoteVersion) > 128 || strings.ContainsAny(c.remoteVersion, "\r\n") {
				return c, errors.New("automatic CPU offload requires all eligible requests and an exact remote version")
			}
		}
		healthHost, healthPort, splitErr := net.SplitHostPort(c.healthListen)
		healthIP, addressErr := netip.ParseAddr(healthHost)
		healthNumber, numberErr := strconv.Atoi(healthPort)
		if splitErr != nil || addressErr != nil || healthIP.Zone() != "" || (!healthIP.IsPrivate() && !healthIP.IsLoopback()) || numberErr != nil || healthNumber < 1 || healthNumber > 65535 || c.healthListen == c.listen {
			return c, errors.New("distinct private health listen address required")
		}
	} else if c.healthListen != "" {
		return c, errors.New("separate health listener requires direct offload mode")
	}
	c.home, err = privateOrigin(os.Getenv("CANARY_HOME_URL"))
	if err != nil {
		return c, err
	}
	c.local, err = literalOrigin(os.Getenv("CANARY_LOCAL_URL"), c.directOffload)
	if err != nil {
		return c, err
	}
	if c.home.String() == c.local.String() {
		return c, errors.New("distinct origins required")
	}
	for value := range strings.SplitSeq(os.Getenv("CANARY_TRUSTED_EDGE_IPS"), ",") {
		address, err := netip.ParseAddr(strings.TrimSpace(value))
		if err != nil || address.Zone() != "" || (!address.IsPrivate() && !address.IsLoopback()) {
			return c, errors.New("exact private edge addresses required")
		}
		c.edges[address.Unmap()] = true
	}
	for value := range strings.SplitSeq(os.Getenv("CANARY_MODELS"), ",") {
		model := strings.TrimSpace(value)
		if model == "" || len(model) > 256 || strings.ContainsAny(model, "*\r\n") {
			return c, errors.New("explicit model allowlist required")
		}
		c.models[model] = true
	}
	health := *c.local
	health.Path = "/internal/health"
	c.health = &health
	if raw := os.Getenv("CANARY_LOCAL_HEALTH_URL"); raw != "" {
		c.health, err = url.Parse(raw)
		if err != nil || c.health.Scheme != c.local.Scheme || c.health.Host != c.local.Host || c.health.User != nil || !strings.HasPrefix(c.health.Path, "/") || c.health.RawQuery != "" || c.health.ForceQuery || c.health.Opaque != "" || c.health.Fragment != "" {
			return c, errors.New("health must use the local origin")
		}
	}
	c.homeTLS, err = mutualTLS(c.home, "CANARY_HOME", c.home.Scheme == "https")
	if err != nil {
		return c, err
	}
	localIP := netip.MustParseAddr(c.local.Hostname())
	publicLocal := !localIP.IsPrivate() && !localIP.IsLoopback()
	c.localTLS, err = mutualTLS(c.local, "CANARY_LOCAL", publicLocal)
	if err != nil {
		return c, err
	}
	return c, nil
}

// Public offload requires a private CA and a client key pair. Go verifies the
// server certificate against the literal destination IP; no DNS or TLS bypass.
func mutualTLS(origin *url.URL, prefix string, required bool) (*tls.Config, error) {
	ca, cert, key := os.Getenv(prefix+"_CA_FILE"), os.Getenv(prefix+"_CERT_FILE"), os.Getenv(prefix+"_KEY_FILE")
	if !required && ca == "" && cert == "" && key == "" {
		return nil, nil
	}
	if origin.Scheme != "https" || ca == "" || cert == "" || key == "" {
		return nil, errors.New(prefix + " TLS requires HTTPS, CA and client key pair")
	}
	pem, err := os.ReadFile(ca)
	if err != nil {
		return nil, errors.New(prefix + " CA unavailable")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New(prefix + " CA invalid")
	}
	pair, err := tls.LoadX509KeyPair(cert, key)
	if err != nil {
		return nil, errors.New(prefix + " client certificate unavailable")
	}
	return &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots, Certificates: []tls.Certificate{pair}}, nil
}

// The same bytes reach the chosen gateway. This parser only decides eligibility;
// duplicate keys, unknown fields, and server-side resource references stay home.
func statelessChat(body []byte, models map[string]bool) bool {
	if !utf8.Valid(body) || !ojson.ValidBytes(body) {
		return false
	}
	root := ojson.ParseBytes(body)
	if !root.IsObject() || !uniqueJSON(root, 0) || !models[root.Get("model").String()] {
		return false
	}
	valid := true
	root.ForEach(func(key, value ojson.Result) bool {
		switch key.String() {
		case "model", "messages", "stream", "stream_options", "temperature", "top_p", "top_k", "min_p", "max_tokens", "max_completion_tokens", "presence_penalty", "frequency_penalty", "repetition_penalty", "n", "stop", "seed", "logprobs", "top_logprobs", "logit_bias", "reasoning_effort", "thinking", "enable_thinking", "response_format", "tools", "tool_choice", "parallel_tool_calls", "user":
		default:
			valid = false
		}
		return valid
	})
	if !valid {
		return false
	}
	if tools := root.Get("tools"); tools.Exists() {
		if !tools.IsArray() {
			return false
		}
		for _, tool := range tools.Array() {
			if !tool.IsObject() || tool.Get("type").String() != "function" || !tool.Get("function").IsObject() {
				return false
			}
		}
	}
	messages := root.Get("messages")
	if !messages.IsArray() || len(messages.Array()) == 0 {
		return false
	}
	hasUser := false
	for _, message := range messages.Array() {
		if !message.IsObject() {
			return false
		}
		switch message.Get("role").String() {
		case "user":
			hasUser = true
		case "system", "developer", "assistant", "tool":
		default:
			return false
		}
		message.ForEach(func(key, value ojson.Result) bool {
			switch key.String() {
			case "role", "content", "name", "tool_calls", "tool_call_id", "reasoning_content":
			default:
				valid = false
			}
			return valid
		})
		if !valid {
			return false
		}
		content := message.Get("content")
		if content.Type == ojson.String {
			continue
		}
		if content.IsArray() {
			for _, block := range content.Array() {
				if !block.IsObject() || block.Get("type").String() != "text" || block.Get("text").Type != ojson.String {
					return false
				}
				block.ForEach(func(key, value ojson.Result) bool {
					valid = key.String() == "type" || key.String() == "text"
					return valid
				})
				if !valid {
					return false
				}
			}
			continue
		}
		if content.Type != ojson.Null || message.Get("role").String() != "assistant" || !message.Get("tool_calls").IsArray() {
			return false
		}
	}
	return hasUser
}

func uniqueJSON(value ojson.Result, depth int) bool {
	if depth > 64 {
		return false
	}
	if !value.IsObject() && !value.IsArray() {
		return true
	}
	seen := map[string]bool{}
	valid := true
	value.ForEach(func(key, child ojson.Result) bool {
		if value.IsObject() {
			name := key.String()
			if seen[name] {
				valid = false
				return false
			}
			seen[name] = true
			switch strings.ToLower(name) {
			case "file_id", "input_file_id", "previous_response_id", "conversation", "conversation_id", "task_id", "cachedcontent", "cached_content", "store", "background", "cache_control", "prompt_cache_key":
				valid = false
				return false
			}
		}
		valid = uniqueJSON(child, depth+1)
		return valid
	})
	return valid
}

type replayPrefix struct {
	io.Reader
	io.Closer
}

type guard struct {
	config                                        configuration
	home, local                                   *httputil.ReverseProxy
	readyUntil                                    atomic.Int64
	cpu                                           atomic.Pointer[hostCPUSample]
	active, sentHome, sentLocal, failed, rejected atomic.Int64
}

const hostCPUSampleTTL = 5 * time.Second

type hostCPUTicks struct{ total, idle uint64 }

type hostCPUSample struct {
	at             time.Time
	percent        float64
	valid, offload bool
	reason         string
}

type hostCPUState struct {
	previous          hostCPUTicks
	at                time.Time
	baseline, offload bool
	lowSamples        int
}

func parseHostCPUTicks(line string) (hostCPUTicks, error) {
	fields := strings.Fields(line)
	if len(fields) < 9 || fields[0] != "cpu" {
		return hostCPUTicks{}, errors.New("host CPU counters unavailable")
	}
	var ticks hostCPUTicks
	// guest/guest_nice are already included in user/nice. iowait is idle.
	for index, field := range fields[1:9] {
		value, err := strconv.ParseUint(field, 10, 64)
		if err != nil || ticks.total+value < ticks.total {
			return hostCPUTicks{}, errors.New("invalid host CPU counters")
		}
		ticks.total += value
		if index == 3 || index == 4 {
			ticks.idle += value
		}
	}
	return ticks, nil
}

func readHostCPUTicks() (hostCPUTicks, error) {
	file, err := os.Open("/proc/stat")
	if err != nil {
		return hostCPUTicks{}, err
	}
	defer file.Close()
	line, err := bufio.NewReader(io.LimitReader(file, 4096)).ReadString('\n')
	if err != nil {
		return hostCPUTicks{}, err
	}
	return parseHostCPUTicks(line)
}

func (s *hostCPUState) observe(ticks hostCPUTicks, err error, now time.Time) *hostCPUSample {
	sample := &hostCPUSample{at: now, reason: "cpu_unavailable"}
	if err != nil {
		*s = hostCPUState{}
		return sample
	}
	previous, previousAt, baseline := s.previous, s.at, s.baseline
	s.previous, s.at, s.baseline = ticks, now, true
	if !baseline || now.Before(previousAt) || now.Sub(previousAt) > hostCPUSampleTTL {
		s.offload, s.lowSamples = false, 0
		sample.reason = "cpu_warming"
		return sample
	}
	if ticks.total <= previous.total || ticks.idle < previous.idle || ticks.idle-previous.idle > ticks.total-previous.total {
		s.offload, s.lowSamples = false, 0
		return sample
	}
	sample.valid = true
	sample.percent = 100 * float64((ticks.total-previous.total)-(ticks.idle-previous.idle)) / float64(ticks.total-previous.total)
	sample.reason = "cpu_below_threshold"
	switch {
	case sample.percent > 50:
		s.offload, s.lowSamples = true, 0
		sample.reason = "cpu_above_threshold"
	case s.offload && sample.percent < 40:
		s.lowSamples++
		if s.lowSamples >= 3 {
			s.offload, s.lowSamples = false, 0
		} else {
			sample.reason = "cpu_recovery_pending"
		}
	default:
		s.lowSamples = 0
		if s.offload {
			sample.reason = "cpu_hysteresis"
		}
	}
	sample.offload = s.offload
	return sample
}

func (g *guard) cpuOffloadDecision(now time.Time) (bool, string) {
	sample := g.cpu.Load()
	if sample == nil {
		return false, "cpu_warming"
	}
	if now.Before(sample.at) || now.Sub(sample.at) > hostCPUSampleTTL {
		return false, "cpu_stale"
	}
	return sample.valid && sample.offload, sample.reason
}

func transport(tlsConfig *tls.Config) *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Transport{
		Proxy: nil, DialContext: (&net.Dialer{Timeout: 3 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig: tlsConfig, TLSHandshakeTimeout: 5 * time.Second,
		DisableKeepAlives: true, DisableCompression: true, Protocols: protocols,
		MaxResponseHeaderBytes: 1 << 20,
	}
}

func newGuard(config configuration) *guard {
	g := &guard{config: config}
	for _, destination := range []struct {
		name string
		url  *url.URL
		tls  *tls.Config
	}{{"home", config.home, config.homeTLS}, {"local", config.local, config.localTLS}} {
		upstreamTransport := transport(destination.tls)
		if config.directOffload {
			// Match the existing Caddy edge limit. Transport allocates only for
			// received headers, unlike a fixed per-request proxy header buffer.
			upstreamTransport.MaxResponseHeaderBytes = 10 << 20
		}
		proxy := &httputil.ReverseProxy{
			Transport: upstreamTransport, FlushInterval: -1, ErrorLog: log.New(io.Discard, "", 0),
			Rewrite: func(p *httputil.ProxyRequest) {
				p.Out.URL.Scheme, p.Out.URL.Host = destination.url.Scheme, destination.url.Host
				p.Out.URL.User = nil
				p.Out.Host = p.In.Host
				p.Out.GetBody = nil
				if config.directOffload {
					p.Out.URL.RawQuery = p.In.URL.RawQuery
					if destination.name == "home" {
						// Rewrite removes these headers before calling us. Local
						// bypass preserves the trusted edge's exact metadata.
						for _, key := range []string{"Forwarded", "X-Forwarded-Host", "X-Forwarded-For", "X-Real-IP", "X-Forwarded-Proto"} {
							key = http.CanonicalHeaderKey(key)
							if values, ok := p.In.Header[key]; ok {
								p.Out.Header[key] = slices.Clone(values)
							}
						}
						return
					}
				}
				p.Out.Header.Set("X-Forwarded-Host", p.In.Host)
				p.Out.Header.Set("X-Forwarded-For", p.In.Header.Get("X-Forwarded-For"))
				p.Out.Header.Set("X-Real-IP", p.In.Header.Get("X-Forwarded-For"))
				p.Out.Header.Set("X-Forwarded-Proto", p.In.Header.Get("X-Forwarded-Proto"))
				p.Out.Header.Set(hopHeader, destination.name)
			},
			ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
				g.failed.Add(1)
				if destination.name == "local" {
					g.readyUntil.Store(0)
				}
				if r.Context().Err() == nil {
					w.WriteHeader(http.StatusBadGateway)
				}
			},
		}
		if destination.name == "home" {
			g.home = proxy
		} else {
			g.local = proxy
		}
	}
	return g
}

func (g *guard) localReady() bool { return time.Now().UnixNano() < g.readyUntil.Load() }

func (g *guard) probeLocal(ctx context.Context, client *http.Client) bool {
	if g.config.readyFile != "" {
		info, err := os.Stat(g.config.readyFile)
		if err != nil || !info.Mode().IsRegular() {
			return false
		}
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, g.config.health.String(), nil)
	if err != nil {
		return false
	}
	response, err := client.Do(request)
	if response != nil {
		defer response.Body.Close()
	}
	if err != nil || response.StatusCode != http.StatusOK {
		return false
	}
	if !g.config.cpuAutoOffload {
		return true
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, 65537))
	if err != nil || len(raw) > 65536 {
		return false
	}
	var status struct {
		Success bool `json:"success"`
		Data    struct {
			Version string `json:"version"`
		} `json:"data"`
	}
	return common.Unmarshal(raw, &status) == nil && status.Success && status.Data.Version == g.config.remoteVersion
}

func (g *guard) healthLoop(ctx context.Context) {
	client := &http.Client{Transport: transport(g.config.localTLS), Timeout: time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	defer client.CloseIdleConnections()
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	var cpu hostCPUState
	for {
		if g.config.cpuAutoOffload {
			ticks, err := readHostCPUTicks()
			g.cpu.Store(cpu.observe(ticks, err, time.Now()))
		}
		ready := g.probeLocal(ctx, client)
		if ready {
			g.readyUntil.Store(time.Now().Add(5 * time.Second).UnixNano())
		} else {
			g.readyUntil.Store(0)
		}
		select {
		case <-ctx.Done():
			g.readyUntil.Store(0)
			return
		case <-ticker.C:
		}
	}
}

func (g *guard) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	peer, ipErr := netip.ParseAddr(host)
	trusted := err == nil && ipErr == nil && g.config.edges[peer.Unmap()]
	if !g.config.directOffload && r.URL.Path == "/internal/health" && r.Method == http.MethodGet && (trusted || ipErr == nil && peer.IsLoopback()) {
		g.serveHealth(w, r)
		return
	}
	if !trusted {
		g.rejected.Add(1)
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if g.config.directOffload && r.URL.Path == "/internal/metrics" {
		// The helper occupies the inactive slot. Serving the active gateway's
		// metrics here would make the two fixed scrape targets count it twice.
		w.WriteHeader(http.StatusNotFound)
		return
	}
	if !g.config.directOffload && len(r.Header.Values(hopHeader)) != 0 {
		g.rejected.Add(1)
		w.WriteHeader(http.StatusLoopDetected)
		return
	}
	g.active.Add(1)
	defer g.active.Add(-1)
	mediaType, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
	candidate := g.localReady() && r.Method == http.MethodPost && r.URL.Path == "/v1/chat/completions" && r.URL.RawPath == "" && r.Header.Get("Content-Encoding") == "" && r.Header.Get("Upgrade") == "" && mediaType == "application/json" && r.ContentLength <= inspectionLimit && r.Body != nil
	if g.config.cpuAutoOffload {
		allowed, _ := g.cpuOffloadDecision(time.Now())
		candidate = candidate && allowed
	}
	if g.config.directOffload && (!candidate || r.ContentLength <= 0 || len(r.Header.Values(hopHeader)) != 0 || !g.config.cpuAutoOffload && rand.IntN(100) >= g.config.samplePercent) {
		g.sentHome.Add(1)
		g.home.ServeHTTP(w, r)
		return
	}
	clientIP, err := netip.ParseAddr(r.Header.Get("X-Forwarded-For"))
	proto := r.Header.Get("X-Forwarded-Proto")
	if err != nil || clientIP.Zone() != "" || (proto != "http" && proto != "https") || len(r.Header.Values("X-Forwarded-For")) != 1 || len(r.Header.Values("X-Forwarded-Proto")) != 1 {
		if g.config.directOffload {
			g.sentHome.Add(1)
			g.home.ServeHTTP(w, r)
			return
		}
		g.rejected.Add(1)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	local := false
	if candidate {
		original := r.Body
		prefix, readErr := io.ReadAll(io.LimitReader(original, inspectionLimit+1))
		r.Body = replayPrefix{Reader: io.MultiReader(bytes.NewReader(prefix), original), Closer: original}
		if readErr != nil {
			// No gateway has received any bytes. A broken client upload cannot be
			// repaired by sending an apparently complete, shortened JSON body.
			if r.Context().Err() == nil {
				w.WriteHeader(http.StatusBadRequest)
			}
			return
		}
		local = len(prefix) <= inspectionLimit && statelessChat(prefix, g.config.models) && g.localReady()
		if g.config.cpuAutoOffload {
			allowed, _ := g.cpuOffloadDecision(time.Now())
			local = local && allowed
		}
	}
	if local {
		g.sentLocal.Add(1)
		g.local.ServeHTTP(w, r)
	} else {
		g.sentHome.Add(1)
		g.home.ServeHTTP(w, r)
	}
}

func (g *guard) serveHealth(w http.ResponseWriter, r *http.Request) {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	peer, ipErr := netip.ParseAddr(host)
	if err != nil || ipErr != nil || (!peer.IsLoopback() && !g.config.edges[peer.Unmap()]) {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if r.Method != http.MethodGet || r.URL.Path != "/internal/health" {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	ready := g.localReady()
	health := map[string]any{"local_ready": ready, "active": g.active.Load(), "home": g.sentHome.Load(), "local": g.sentLocal.Load(), "failed": g.failed.Load(), "rejected": g.rejected.Load()}
	if g.config.cpuAutoOffload {
		now := time.Now()
		decision, reason := g.cpuOffloadDecision(now)
		if !ready {
			decision, reason = false, "target_not_ready"
		}
		health["routing_mode"], health["expected_remote_version"] = "cpu", g.config.remoteVersion
		health["offload_decision"], health["offload_reason"] = decision, reason
		health["cpu_percent"], health["cpu_sample_age_seconds"] = nil, nil
		if sample := g.cpu.Load(); sample != nil {
			age := now.Sub(sample.at)
			health["cpu_sample_age_seconds"] = age.Seconds()
			if sample.valid && age >= 0 && age <= hostCPUSampleTTL {
				health["cpu_percent"] = sample.percent
			}
		}
	}
	body, _ := common.Marshal(health)
	_, _ = w.Write(body)
}

func main() {
	config, err := readConfiguration()
	if err != nil {
		log.Print("canary guard configuration rejected")
		os.Exit(1)
	}
	g := newGuard(config)
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	healthDone := make(chan struct{})
	go func() { defer close(healthDone); g.healthLoop(ctx) }()
	servers := []*http.Server{{Addr: config.listen, Handler: g, ReadHeaderTimeout: 10 * time.Second, MaxHeaderBytes: 64 << 10, ErrorLog: log.New(io.Discard, "", 0)}}
	if config.directOffload {
		servers = append(servers, &http.Server{Addr: config.healthListen, Handler: http.HandlerFunc(g.serveHealth), ReadHeaderTimeout: 2 * time.Second, MaxHeaderBytes: 4 << 10, ErrorLog: log.New(io.Discard, "", 0)})
	}
	listeners := make([]net.Listener, 0, len(servers))
	for _, server := range servers {
		listener, err := net.Listen("tcp", server.Addr)
		if err != nil {
			for _, opened := range listeners {
				_ = opened.Close()
			}
			log.Print("canary guard listener unavailable")
			stop()
			<-healthDone
			os.Exit(1)
		}
		listeners = append(listeners, listener)
	}
	var serving sync.WaitGroup
	serveDone := make(chan struct{})
	for i, server := range servers {
		serving.Go(func() {
			if err := server.Serve(listeners[i]); err != nil && !errors.Is(err, http.ErrServerClosed) {
				log.Print("canary guard listener failed")
				stop()
			}
		})
	}
	go func() { serving.Wait(); close(serveDone) }()
	<-ctx.Done()
	g.readyUntil.Store(0)
	// Retirement follows edge drain. Never force-close a live model response.
	for _, server := range servers {
		_ = server.Shutdown(context.Background())
	}
	for g.active.Load() != 0 {
		time.Sleep(50 * time.Millisecond)
	}
	<-serveDone
	<-healthDone
}
