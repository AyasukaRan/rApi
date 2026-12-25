package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"golang.org/x/sync/singleflight"
)

type requestOriginDestination struct {
	DestinationID  string                `json:"destination_id"`
	Host           string                `json:"host"`
	DisplayName    string                `json:"display_name"`
	Location       *common.GeoIPLocation `json:"location,omitempty"`
	Status         string                `json:"status"`
	LocationSource string                `json:"location_source"`
	Count          int                   `json:"count"`
	LastSeen       int64                 `json:"last_seen"`
}

type requestOriginRoute struct {
	SourceLocationID string `json:"source_location_id"`
	DestinationID    string `json:"destination_id"`
	NodeID           string `json:"node_id,omitempty"`
	Count            int    `json:"count"`
	LastSeen         int64  `json:"last_seen"`
}

type requestOriginDNSResolver interface {
	LookupNetIP(context.Context, string, string) ([]netip.Addr, error)
}

type requestOriginDNSResult struct {
	address netip.Addr
	status  string
	expires time.Time
}

type requestOriginDNSCache struct {
	resolver requestOriginDNSResolver
	mu       sync.Mutex
	entries  map[string]requestOriginDNSResult
	group    singleflight.Group
	slots    chan struct{}
	now      func() time.Time
}

func newRequestOriginDNSCache(resolver requestOriginDNSResolver) *requestOriginDNSCache {
	return &requestOriginDNSCache{resolver: resolver, entries: make(map[string]requestOriginDNSResult), slots: make(chan struct{}, 4), now: time.Now}
}

var defaultRequestOriginDNS = newRequestOriginDNSCache(net.DefaultResolver)

func (r *requestOriginDNSCache) cached(host string) (requestOriginDNSResult, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	entry, exists := r.entries[host]
	return entry, exists && r.now().Before(entry.expires)
}

func (r *requestOriginDNSCache) lookup(ctx context.Context, host string) requestOriginDNSResult {
	if entry, ok := r.cached(host); ok {
		return entry
	}
	if ctx.Err() != nil {
		return requestOriginDNSResult{status: "limited"}
	}
	result := r.group.DoChan(host, func() (any, error) {
		if entry, ok := r.cached(host); ok {
			return entry, nil
		}
		// Shared lookups outlive one viewer disconnect, but never their own
		// deadline. No HTTP connection is made to the request-controlled host.
		lookupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 750*time.Millisecond)
		defer cancel()
		select {
		case r.slots <- struct{}{}:
			defer func() { <-r.slots }()
		case <-lookupCtx.Done():
			return requestOriginDNSResult{status: "limited"}, nil
		}
		addresses, err := r.resolver.LookupNetIP(lookupCtx, "ip", host)
		entry := requestOriginDNSResult{status: "unresolved", expires: r.now().Add(time.Minute)}
		if err == nil {
			entry.status = "private"
			for _, address := range addresses {
				if !common.IsPublicGeoIPAddr(address) {
					continue
				}
				address = address.Unmap()
				if !entry.address.IsValid() || (address.Is4() && !entry.address.Is4()) || (address.Is4() == entry.address.Is4() && address.Less(entry.address)) {
					entry.address = address
				}
			}
			if entry.address.IsValid() {
				entry.status, entry.expires = "located", r.now().Add(5*time.Minute)
			} else if len(addresses) == 0 {
				entry.status = "unresolved"
			}
		}
		r.mu.Lock()
		if len(r.entries) >= 256 {
			var oldest string
			for key, value := range r.entries {
				if oldest == "" || value.expires.Before(r.entries[oldest].expires) || (value.expires.Equal(r.entries[oldest].expires) && key < oldest) {
					oldest = key
				}
			}
			delete(r.entries, oldest)
		}
		r.entries[host] = entry
		r.mu.Unlock()
		return entry, nil
	})
	select {
	case <-ctx.Done():
		return requestOriginDNSResult{status: "limited"}
	case resolved := <-result:
		return resolved.Val.(requestOriginDNSResult)
	}
}

func addRequestOriginDestinations(ctx context.Context, result *requestOriginSnapshot, rows []model.RequestOriginRow, geo requestOriginResolver, dns *requestOriginDNSCache) {
	byHost := make(map[string]int)
	normalized := make(map[string]string)
	for _, row := range rows {
		host, known := normalized[row.IngressHost]
		if !known {
			host = common.NormalizeRequestIngressHost(row.IngressHost)
			normalized[row.IngressHost] = host
		}
		if host == "" {
			result.DestinationMissing++
			continue
		}
		index, exists := byHost[host]
		if !exists {
			index = len(result.Destinations)
			byHost[host] = index
			result.Destinations = append(result.Destinations, requestOriginDestination{
				DestinationID: fmt.Sprintf("%x", sha256.Sum256([]byte(host)))[:16], Host: host,
				DisplayName: operation_setting.RequestIngressHostDisplayName(host), Status: "unmapped", LocationSource: "dns",
			})
		}
		result.Destinations[index].Count++
		result.Destinations[index].LastSeen = max(result.Destinations[index].LastSeen, row.CreatedAt)
	}
	slices.SortFunc(result.Destinations, func(a, b requestOriginDestination) int {
		if order := cmp.Compare(b.Count, a.Count); order != 0 {
			return order
		}
		return cmp.Compare(a.Host, b.Host)
	})
	if len(result.Destinations) > 256 {
		for _, destination := range result.Destinations[256:] {
			result.DestinationUnmapped += destination.Count
		}
		result.Destinations = result.Destinations[:256]
	}
	clear(byHost)
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var pending sync.WaitGroup
	uncached := make(map[string]bool)
	queries := make(map[string][]int)
	for i := range result.Destinations {
		destination := &result.Destinations[i]
		byHost[destination.Host] = i
		parsed, _ := url.Parse("http://" + destination.Host)
		hostname := parsed.Hostname()
		address, err := netip.ParseAddr(hostname)
		if override := operation_setting.RequestIngressHostLocationIP(destination.Host); override != "" {
			address, _ = netip.ParseAddr(override)
			destination.LocationSource = "override"
		} else if err == nil {
			destination.LocationSource = "ip"
		}
		if address.IsValid() {
			if !common.IsPublicGeoIPAddr(address) {
				destination.Status = "private"
				continue
			}
			location, status := geo.Lookup(address.Unmap().String())
			destination.Status = status
			if status == "located" {
				destination.Location = &location
			}
			continue
		}
		if _, ok := dns.cached(hostname); !ok && !uncached[hostname] {
			if len(uncached) >= 32 {
				destination.Status = "limited"
				continue
			}
			uncached[hostname] = true
		}
		queries[hostname] = append(queries[hostname], i)
	}
	for hostname, indexes := range queries {
		pending.Go(func() {
			resolved := dns.lookup(ctx, hostname)
			var location *common.GeoIPLocation
			status := resolved.status
			if resolved.address.IsValid() {
				var value common.GeoIPLocation
				value, status = geo.Lookup(resolved.address.String())
				if status == "located" {
					location = &value
				}
			}
			for _, index := range indexes {
				result.Destinations[index].Status = status
				result.Destinations[index].Location = location
			}
		})
	}
	pending.Wait()
	for _, destination := range result.Destinations {
		if destination.Location == nil {
			result.DestinationUnmapped += destination.Count
		}
	}
	byRoute := make(map[[3]string]int)
	for _, row := range rows {
		host := normalized[row.IngressHost]
		index, exists := byHost[host]
		origin := result.originLocations[row.Ip]
		if !exists || origin == "" {
			continue
		}
		// Preserve the observed Host even when GeoIP has no coordinates;
		// the map may have an administrator-configured location for it.
		destination := result.Destinations[index].DestinationID
		nodeID := row.NodeName
		if len(nodeID) > 128 || strings.IndexFunc(nodeID, unicode.IsControl) >= 0 {
			nodeID = ""
		}
		key := [3]string{origin, destination, nodeID}
		route, exists := byRoute[key]
		if !exists {
			route = len(result.Routes)
			byRoute[key] = route
			result.Routes = append(result.Routes, requestOriginRoute{SourceLocationID: origin, DestinationID: destination, NodeID: nodeID})
		}
		result.Routes[route].Count++
		result.Routes[route].LastSeen = max(result.Routes[route].LastSeen, row.CreatedAt)
	}
	slices.SortFunc(result.Routes, func(a, b requestOriginRoute) int {
		if order := cmp.Compare(b.Count, a.Count); order != 0 {
			return order
		}
		if order := cmp.Compare(a.SourceLocationID, b.SourceLocationID); order != 0 {
			return order
		}
		if order := cmp.Compare(a.DestinationID, b.DestinationID); order != 0 {
			return order
		}
		return cmp.Compare(a.NodeID, b.NodeID)
	})
}
