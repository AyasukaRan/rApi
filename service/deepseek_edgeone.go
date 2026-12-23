package service

import (
	"context"
	"math/rand/v2"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/relaykit/dto"
)

// Optional node-local control. The file contains only a shard count.
// Never take an upstream hostname or address from the file or a request.
const edgeOneControl = "RELAY_DEEPSEEK_EDGEONE_SHARDS_FILE"
const edgeOneAlias = "api.deepseek.com.eo.dnse1.com"

type edgeOneConfig struct {
	shards int
	addrs  []string
}

var edgeOneCurrent atomic.Pointer[edgeOneConfig]
var edgeOnePauseUntil atomic.Int64

// StartDeepSeekEdgeOne refreshes the optional override outside the request
// path. Missing controls and DNS failures revert to the provider's routing.
func StartDeepSeekEdgeOne(ctx context.Context) {
	path := os.Getenv(edgeOneControl)
	if path == "" {
		return
	}
	go func() {
		defer edgeOneCurrent.Store(nil)
		tick := time.NewTicker(2 * time.Second)
		defer tick.Stop()
		var refresh time.Time
		for {
			config := edgeOneCurrent.Load()
			count := readEdgeOneShards(path)
			if count == 0 {
				edgeOneCurrent.Store(nil)
			} else if config == nil || count != config.shards || !time.Now().Before(refresh) {
				lookup, cancel := context.WithTimeout(ctx, 2*time.Second)
				ips, err := net.DefaultResolver.LookupNetIP(lookup, "ip4", edgeOneAlias)
				cancel()
				if err != nil {
					ips = nil
				}
				edgeOneCurrent.Store(edgeOneAddresses(count, ips))
				refresh = time.Now().Add(30 * time.Second)
			}
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
			}
		}
	}()
}

func readEdgeOneShards(path string) int {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 16 || info.Mode().Perm()&0022 != 0 {
		return 0
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	n, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || n < 1 || n > dto.MaxDeepSeekHTTP2ConnectionShards {
		return 0
	}
	return n
}

func edgeOneAddresses(count int, ips []netip.Addr) *edgeOneConfig {
	if len(ips) == 0 {
		return nil
	}
	c := &edgeOneConfig{shards: count}
	for _, ip := range ips {
		ip = ip.Unmap()
		if !ip.Is4() || !common.IsPublicGeoIPAddr(ip) {
			return nil
		}
		c.addrs = append(c.addrs, netip.AddrPortFrom(ip, 443).String())
	}
	return c
}

func edgeOnePause() {
	edgeOnePauseUntil.Store(time.Now().Add(time.Minute).Unix())
}

func edgeOneUnavailable(resp *http.Response, err error) bool {
	if err != nil || resp == nil || resp.StatusCode >= 500 {
		return true
	}
	switch resp.StatusCode {
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusTooManyRequests:
		return true
	}
	return false
}

func (pool *shardedRoundTripper) enableEdgeOne() {
	if os.Getenv(edgeOneControl) == "" || pool.policy.TLSInsecureSkipVerify {
		return
	}
	alternates := make([]*http.Transport, 0, len(pool.shards))
	for _, base := range pool.shards {
		t, ok := base.(*http.Transport)
		if !ok || t.DialContext == nil || t.DialTLS != nil || t.DialTLSContext != nil {
			return
		}
		if cfg := t.TLSClientConfig; cfg != nil && (cfg.InsecureSkipVerify || cfg.ServerName != "") {
			return
		}
		// Keep independent pools so a routing change never reuses a socket
		// from the previous route or closes an in-flight stream.
		alternate := t.Clone()
		alternate.Proxy = nil
		dial := t.DialContext
		alternate.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
			cfg := edgeOneCurrent.Load()
			if cfg == nil || address != "api.deepseek.com:443" || time.Now().Unix() < edgeOnePauseUntil.Load() {
				return dial(ctx, network, address)
			}
			// Only TCP changes. net/http retains the original URL, SNI, ALPN
			// and verified TLS peer. No request bytes have been sent yet.
			dst := cfg.addrs[rand.IntN(len(cfg.addrs))]
			short, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
			conn, err := dial(short, "tcp4", dst)
			cancel()
			if err == nil {
				return perfmetrics.ObserveDeepSeekDial(ctx, address, conn), nil
			}
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			edgeOnePause()
			return dial(ctx, network, address)
		}
		alternates = append(alternates, alternate)
	}
	pool.edgeOne = alternates
}

func (s *deepSeekShard) edgeOneShards(req *http.Request) int {
	if len(s.pool.edgeOne) == 0 || req.Method != http.MethodPost || req.URL.Scheme != "https" ||
		(req.URL.Host != "api.deepseek.com" && req.URL.Host != "api.deepseek.com:443") ||
		(req.Host != "" && req.Host != req.URL.Host) || req.URL.User != nil {
		return 0
	}
	switch req.URL.EscapedPath() {
	case "/chat/completions", "/v1/chat/completions", "/beta/chat/completions", "/responses", "/v1/responses", "/anthropic/v1/messages":
	default:
		return 0
	}
	if resolve := s.pool.shards[0].(*http.Transport).Proxy; resolve != nil {
		if proxy, err := resolve(req); err != nil || proxy != nil {
			return 0
		}
	}
	s.route = "default"
	cfg := edgeOneCurrent.Load()
	if cfg == nil || cfg.shards > len(s.pool.edgeOne) || s.attempt != 0 || s.avoid != 0 ||
		time.Now().Unix() < edgeOnePauseUntil.Load() {
		return 0
	}
	return cfg.shards
}
