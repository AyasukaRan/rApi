package controller

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
)

type requestOriginPoint struct {
	common.GeoIPLocation
	LocationID string `json:"location_id"`
	Count      int    `json:"count"`
	LastSeen   int64  `json:"last_seen"`
}

type requestOriginSnapshot struct {
	Points              []requestOriginPoint       `json:"points"`
	Destinations        []requestOriginDestination `json:"destinations"`
	Routes              []requestOriginRoute       `json:"routes"`
	DestinationMissing  int                        `json:"destination_missing"`
	DestinationUnmapped int                        `json:"destination_unmapped"`
	Total               int                        `json:"total"`
	Located             int                        `json:"located"`
	Unmapped            int                        `json:"unmapped"`
	Private             int                        `json:"private"`
	Invalid             int                        `json:"invalid"`
	Truncated           bool                       `json:"truncated"`
	SampleStart         int64                      `json:"sample_start"`
	Cursor              string                     `json:"cursor"`
	GeoIPAvailable      bool                       `json:"geoip_available"`
	GeoIPUpdatedAt      int64                      `json:"geoip_updated_at"`
	originLocations     map[string]string
}

// The map exposes synchronization activity, not the root-only instance report.
type requestOriginSyncLane struct {
	Active            bool     `json:"active"`
	UpdatedAt         *int64   `json:"updated_at,omitempty"`
	LastStartedAtMS   *int64   `json:"last_started_at_ms,omitempty"`
	LastTransferAtMS  *int64   `json:"last_transfer_at_ms,omitempty"`
	PendingCount      *int64   `json:"pending_count,omitempty"`
	OldestPendingAt   *int64   `json:"oldest_pending_at,omitempty"`
	LastSuccessAt     int64    `json:"last_success_at"`
	LastFailureAt     int64    `json:"last_failure_at"`
	DurationMS        int64    `json:"duration_ms"`
	LastAckCount      int      `json:"last_ack_count"`
	ErrorCode         string   `json:"error_code,omitempty"`
	AcknowledgedCount *int64   `json:"acknowledged_count,omitempty"`
	RatePerSecond     *float64 `json:"rate_per_second,omitempty"`
	BytesPerSecond    *float64 `json:"bytes_per_second,omitempty"`
	RateWindowSeconds *int64   `json:"rate_window_seconds,omitempty"`
}

type requestOriginSyncProgress struct {
	UpdatedAt  int64                                   `json:"updated_at"`
	Config     requestOriginSyncLane                   `json:"config"`
	Logs       requestOriginSyncLane                   `json:"logs"`
	Traces     requestOriginSyncLane                   `json:"traces"`
	DailyQuota *model.DailyQuotaInitializationProgress `json:"daily_quota,omitempty"`
}

type requestOriginSyncNode struct {
	NodeID            string                     `json:"node_id"`
	StartedAt         int64                      `json:"started_at"`
	LastSeenAt        int64                      `json:"last_seen_at"`
	StaleAfterSeconds int64                      `json:"stale_after_seconds"`
	Progress          *requestOriginSyncProgress `json:"progress"`
}

type requestOriginSyncSnapshot struct {
	PrimaryNodeID string                  `json:"primary_node_id"`
	EmittedAt     int64                   `json:"emitted_at"`
	Nodes         []requestOriginSyncNode `json:"nodes"`
}

type requestOriginSyncCache struct {
	mu        sync.Mutex
	expiresAt time.Time
	instances []*model.SystemInstance
	err       error
	load      func() ([]*model.SystemInstance, error)
}

var defaultRequestOriginSyncCache = &requestOriginSyncCache{load: model.ListSystemInstances}

func (cache *requestOriginSyncCache) get() ([]*model.SystemInstance, error) {
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if !time.Now().Before(cache.expiresAt) {
		cache.instances, cache.err = cache.load()
		cache.expiresAt = time.Now().Add(5 * time.Second)
	}
	return cache.instances, cache.err
}

func projectRequestOriginSync(instances []*model.SystemInstance, primaryNodeID string, now int64) (requestOriginSyncSnapshot, error) {
	result := requestOriginSyncSnapshot{PrimaryNodeID: primaryNodeID, EmittedAt: now, Nodes: make([]requestOriginSyncNode, 0)}
	var topology operation_setting.RequestOriginTopology
	if err := common.UnmarshalJsonStr(operation_setting.RequestOriginTopologyJSONString(), &topology); err != nil {
		return result, err
	}
	nodes := make(map[string]operation_setting.RequestOriginTopologyNode, len(topology.Nodes))
	nodeIDs := make(map[string][]string, len(topology.Nodes))
	for _, node := range topology.Nodes {
		nodes[node.ID] = node
		if node.NodeID != "" {
			nodeIDs[node.NodeID] = append(nodeIDs[node.NodeID], node.ID)
		}
	}
	primary := nodeIDs[primaryNodeID]
	if len(primary) != 1 || nodes[primary[0]].Kind != "processor" {
		return result, nil
	}
	peers := make(map[string]bool)
	for _, node := range topology.Nodes {
		if node.Kind != "processor" || node.NodeID == "" || node.NodeID == primaryNodeID || len(nodeIDs[node.NodeID]) != 1 {
			continue
		}
		if hasUniqueRequestOriginSyncPath(nodes, topology.Edges, primary[0], node.ID, "config_sync") || hasUniqueRequestOriginSyncPath(nodes, topology.Edges, node.ID, primary[0], "usage_sync") {
			peers[node.NodeID] = true
		}
	}
	for _, instance := range instances {
		if instance == nil || !peers[instance.NodeName] {
			continue
		}
		var info struct {
			Role struct {
				IsSatellite bool `json:"is_satellite"`
			} `json:"role"`
			Progress *requestOriginSyncProgress `json:"satellite_sync"`
		}
		if common.UnmarshalJsonStr(instance.Info, &info) != nil || !info.Role.IsSatellite || info.Progress == nil {
			continue
		}
		for _, lane := range []*requestOriginSyncLane{&info.Progress.Config, &info.Progress.Logs, &info.Progress.Traces} {
			if lane.ErrorCode != "" && lane.ErrorCode != "sync_failed" && lane.ErrorCode != "queue_unavailable" {
				lane.ErrorCode = "sync_failed"
			}
		}
		if daily := info.Progress.DailyQuota; daily != nil && daily.ErrorCode != "" {
			daily.ErrorCode = "queue_unavailable"
		}
		result.Nodes = append(result.Nodes, requestOriginSyncNode{
			NodeID: instance.NodeName, StartedAt: instance.StartedAt, LastSeenAt: instance.LastSeenAt,
			StaleAfterSeconds: model.SystemInstanceStaleAfterSeconds, Progress: info.Progress,
		})
	}
	return result, nil
}

func hasUniqueRequestOriginSyncPath(nodes map[string]operation_setting.RequestOriginTopologyNode, edges []operation_setting.RequestOriginTopologyEdge, source, target, kind string) bool {
	outgoing, incoming := make(map[string][]string), make(map[string][]string)
	for _, edge := range edges {
		from, sourceExists := nodes[edge.Source]
		_, targetExists := nodes[edge.Target]
		if edge.Kind != kind || !sourceExists || !targetExists || edge.Source == target || from.Kind == "processor" && edge.Source != source {
			continue
		}
		outgoing[edge.Source] = append(outgoing[edge.Source], edge.Target)
		incoming[edge.Target] = append(incoming[edge.Target], edge.Source)
	}
	// Ignore dead ends, but never guess between transit paths or traverse a cycle.
	reachable := map[string]bool{target: true}
	pending := []string{target}
	for len(pending) > 0 {
		current := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		for _, previous := range incoming[current] {
			if !reachable[previous] {
				reachable[previous] = true
				pending = append(pending, previous)
			}
		}
	}
	visited := make(map[string]bool)
	for current := source; current != target; {
		if visited[current] {
			return false
		}
		visited[current] = true
		next := ""
		for _, candidate := range outgoing[current] {
			if !reachable[candidate] {
				continue
			}
			if next != "" {
				return false
			}
			next = candidate
		}
		if next == "" {
			return false
		}
		current = next
	}
	return true
}

type requestOriginResolver interface {
	Status() (bool, int64)
	Lookup(string) (common.GeoIPLocation, string)
}

func aggregateRequestOrigins(rows []model.RequestOriginRow, resolver requestOriginResolver) requestOriginSnapshot {
	result := requestOriginSnapshot{Points: make([]requestOriginPoint, 0), Destinations: make([]requestOriginDestination, 0), Routes: make([]requestOriginRoute, 0), Total: len(rows), originLocations: make(map[string]string)}
	result.GeoIPAvailable, result.GeoIPUpdatedAt = resolver.Status()
	located := make(map[string]int)
	points := make(map[common.GeoIPLocation]struct {
		index   int
		primary bool
	})
	for _, row := range rows {
		if result.SampleStart == 0 || row.CreatedAt < result.SampleStart {
			result.SampleStart = row.CreatedAt
		}
		if index, ok := located[row.Ip]; ok {
			point := &result.Points[index]
			point.Count++
			point.LastSeen = max(point.LastSeen, row.CreatedAt)
			result.Located++
			continue
		}
		location, status := resolver.Lookup(row.Ip)
		if status != "located" {
			result.Unmapped++
			if status == "private" {
				result.Private++
			}
			if status == "invalid" {
				result.Invalid++
			}
			continue
		}
		result.Located++
		location.CountryCode = strings.ToUpper(strings.TrimSpace(location.CountryCode))
		location.Country = strings.TrimSpace(location.Country)
		location.Region = strings.TrimSpace(location.Region)
		location.City = strings.TrimSpace(location.City)
		municipality := ""
		municipalityZH := ""
		if location.CountryCode == "CN" {
			// A municipality subdivision is city-level evidence; district names
			// alone are ambiguous and must never identify their parent city.
			switch strings.ToLower(location.Region) {
			case "beijing", "北京", "北京市":
				municipality, municipalityZH = "Beijing", "北京"
			case "shanghai", "上海", "上海市":
				municipality, municipalityZH = "Shanghai", "上海"
			case "tianjin", "天津", "天津市":
				municipality, municipalityZH = "Tianjin", "天津"
			case "chongqing", "重庆", "重庆市":
				municipality, municipalityZH = "Chongqing", "重庆"
			}
		}
		primary := municipality == "" || strings.EqualFold(location.City, municipality) || strings.EqualFold(location.City, location.Region)
		if municipality != "" {
			location.Region, location.City = municipality, municipality
			location.RegionZH, location.CityZH = municipalityZH, municipalityZH
		}
		identity := location
		identity.CountryZH, identity.RegionZH, identity.CityZH = "", "", ""
		identity.Country = strings.ToLower(identity.Country)
		identity.Region = strings.ToLower(identity.Region)
		identity.City = strings.ToLower(identity.City)
		if identity.CountryCode != "" {
			identity.Country = ""
		}
		if identity.City != "" && identity.Region != "" && (identity.CountryCode != "" || identity.Country != "") {
			identity.Latitude, identity.Longitude = 0, 0
		}
		point, exists := points[identity]
		if !exists {
			key := fmt.Sprintf("%q/%q/%q/%q/%g/%g", identity.CountryCode, identity.Country, identity.Region, identity.City, identity.Latitude, identity.Longitude)
			id := fmt.Sprintf("%x", sha256.Sum256([]byte(key)))[:16]
			point.index, point.primary = len(result.Points), primary
			result.Points = append(result.Points, requestOriginPoint{GeoIPLocation: location, LocationID: id})
		} else {
			current := result.Points[point.index].GeoIPLocation
			// Prefer an explicit city record, then a deterministic recorded point
			// rather than letting request order move the marker among districts.
			earlierPoint := location.Latitude < current.Latitude || (location.Latitude == current.Latitude && location.Longitude < current.Longitude)
			if (primary && !point.primary) || (primary == point.primary && earlierPoint) {
				result.Points[point.index].GeoIPLocation = location
				point.primary = primary
			}
		}
		points[identity] = point
		located[row.Ip] = point.index
		result.originLocations[row.Ip] = result.Points[point.index].LocationID
		result.Points[point.index].Count++
		result.Points[point.index].LastSeen = max(result.Points[point.index].LastSeen, row.CreatedAt)
	}
	slices.SortFunc(result.Points, func(a, b requestOriginPoint) int {
		if order := cmp.Compare(b.Count, a.Count); order != 0 {
			return order
		}
		return cmp.Compare(a.LocationID, b.LocationID)
	})
	return result
}

func requestOriginsFilter(c *gin.Context, all, live bool) (model.LogFilter, int, bool) {
	userID := c.GetInt("id")
	if userID <= 0 || (all && c.GetInt("role") < common.RoleAdminUser) {
		c.AbortWithStatus(http.StatusForbidden)
		return model.LogFilter{}, 0, false
	}
	if all {
		userID = 0
	}
	now := time.Now().Unix()
	filter := model.LogFilter{Category: "model", Source: model.LogSourceUsage, StartTimestamp: now - 86400, EndTimestamp: now}
	if live {
		filter.EndTimestamp = 0
	}
	for key, value := range map[string]*int64{"start_timestamp": &filter.StartTimestamp, "end_timestamp": &filter.EndTimestamp} {
		if raw, exists := c.GetQuery(key); exists {
			parsed, err := strconv.ParseInt(raw, 10, 64)
			if err != nil || parsed <= 0 {
				common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
				return model.LogFilter{}, 0, false
			}
			*value = parsed
		}
	}
	end := filter.EndTimestamp
	if end == 0 {
		end = now
	}
	if filter.StartTimestamp > end || end-filter.StartTimestamp > 366*86400 {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
		return model.LogFilter{}, 0, false
	}
	if c.GetInt("role") < common.RoleAdminUser {
		start, err := limitLogTimeRange(filter.StartTimestamp, end)
		if err != nil {
			common.ApiError(c, err)
			return model.LogFilter{}, 0, false
		}
		filter.StartTimestamp = start
	}
	if all {
		filter.Username = c.Query("username")
	}
	return filter, userID, true
}

func GetRequestOriginTopology(c *gin.Context) {
	if c.GetInt("role") < common.RoleAdminUser {
		common.ApiErrorStatus(c, http.StatusForbidden, common.NewMessage("Unauthorized, insufficient privileges"))
		return
	}
	c.Header("Cache-Control", "no-store")
	common.ApiSuccess(c, gin.H{
		"topology": common.RawMessage(operation_setting.RequestOriginTopologyJSONString()),
		"writable": c.GetInt("role") >= common.RoleRootUser && !common.IsSatellite(),
	})
}

func GetAllRequestOrigins(c *gin.Context)  { getRequestOrigins(c, true) }
func GetUserRequestOrigins(c *gin.Context) { getRequestOrigins(c, false) }

func getRequestOrigins(c *gin.Context, all bool) {
	filter, userID, ok := requestOriginsFilter(c, all, false)
	if !ok {
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 15*time.Second)
	defer cancel()
	cursor := model.LiveLogCursor()
	includeIngress := c.GetInt("role") >= common.RoleAdminUser
	rows, truncated, err := model.GetRequestOriginRows(ctx, filter, userID, nil, includeIngress)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	result := aggregateRequestOrigins(rows, common.DefaultGeoIPResolver())
	if includeIngress {
		addRequestOriginDestinations(ctx, &result, rows, common.DefaultGeoIPResolver(), defaultRequestOriginDNS)
	}
	result.Truncated = truncated
	// Activity committed while loading the snapshot must still animate. Live
	// pulses never increment snapshot totals, so this overlap cannot double-count.
	result.Cursor = cursor
	c.Header("Cache-Control", "no-store")
	common.ApiSuccess(c, result)
}

func StreamAllRequestOrigins(c *gin.Context)  { streamRequestOrigins(c, true) }
func StreamUserRequestOrigins(c *gin.Context) { streamRequestOrigins(c, false) }

func streamRequestOrigins(c *gin.Context, all bool) {
	filter, userID, ok := requestOriginsFilter(c, all, true)
	if !ok {
		return
	}
	ctx, cancel := context.WithCancel(c.Request.Context())
	defer cancel()
	liveLogStreamsMu.Lock()
	generation := liveLogShutdown
	liveLogStreamsMu.Unlock()
	stopShutdown := context.AfterFunc(generation, cancel)
	defer stopShutdown()
	if expires := middleware.DashboardAccessTokenExpiry(c); expires > 0 {
		var expire context.CancelFunc
		ctx, expire = context.WithDeadline(ctx, time.Unix(expires, 0))
		defer expire()
	}
	cursor := c.Query("cursor")
	if cursor == "" {
		cursor = c.GetHeader("Last-Event-ID")
	}
	if cursor == "" {
		cursor = model.LiveLogCursor()
	}
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-store, no-transform")
	c.Header("X-Accel-Buffering", "no")
	writer := http.NewResponseController(c.Writer)
	write := func(event string, data any) bool {
		if ctx.Err() != nil {
			return false
		}
		encoded, err := common.Marshal(data)
		if err != nil {
			return false
		}
		_ = writer.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if _, err := fmt.Fprintf(c.Writer, "event: %s\ndata: %s\n\n", event, encoded); err != nil {
			return false
		}
		err = writer.Flush()
		_ = writer.SetWriteDeadline(time.Time{})
		return err == nil
	}
	if !write("ready", struct{}{}) {
		return
	}
	includeIngress := c.GetInt("role") >= common.RoleAdminUser
	includeSync := all && includeIngress
	writeSync := func() bool {
		if !includeSync {
			return true
		}
		instances, err := defaultRequestOriginSyncCache.get()
		if err != nil {
			return true // Missing telemetry must not interrupt request-origin events.
		}
		snapshot, err := projectRequestOriginSync(instances, common.NodeName, time.Now().Unix())
		if err != nil {
			return true
		}
		return write("sync", snapshot)
	}
	if !writeSync() {
		return
	}
	var syncCheck <-chan time.Time
	if includeSync {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		syncCheck = ticker.C
	}
	check := time.NewTicker(time.Second)
	defer check.Stop()
	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()
	nextAuthorization := time.Now().Add(30 * time.Second)
	seen := requestOriginRecentRequests{keys: make(map[string]bool)}
	for {
		if !time.Now().Before(nextAuthorization) {
			if !middleware.RevalidateDashboardStream(c) {
				return
			}
			nextAuthorization = time.Now().Add(30 * time.Second)
		}
		refs, next, reset := model.LiveLogChanges(cursor, userID)
		if reset {
			write("reset", struct{}{})
			return
		}
		if len(refs) > 0 {
			batchCtx, cancelBatch := context.WithTimeout(ctx, 15*time.Second)
			rows, _, err := model.GetRequestOriginRows(batchCtx, filter, userID, refs, includeIngress)
			if err != nil {
				cancelBatch()
				write("reset", struct{}{})
				return
			}
			fresh := rows[:0]
			for _, row := range rows {
				key := fmt.Sprintf("%d/%s", row.UserId, row.RequestId)
				if row.RequestId == "" {
					key = fmt.Sprintf("%d/%d/%d", row.UserId, row.CreatedAt, row.Id)
				}
				if seen.add(key) {
					fresh = append(fresh, row)
				}
			}
			result := aggregateRequestOrigins(fresh, common.DefaultGeoIPResolver())
			if includeIngress {
				addRequestOriginDestinations(batchCtx, &result, fresh, common.DefaultGeoIPResolver(), defaultRequestOriginDNS)
			}
			cancelBatch()
			if (len(result.Points) > 0 || len(result.Destinations) > 0) && !write("origins", gin.H{"points": result.Points, "destinations": result.Destinations, "routes": result.Routes, "cursor": next, "emitted_at": time.Now().Unix()}) {
				return
			}
		}
		cursor = next
		select {
		case <-ctx.Done():
			return
		case <-check.C:
		case <-syncCheck:
			if !writeSync() {
				return
			}
		case <-heartbeat.C:
			if !write("origins", gin.H{"points": []any{}, "destinations": []any{}, "routes": []any{}, "cursor": cursor, "emitted_at": time.Now().Unix()}) {
				return
			}
		}
	}
}

// Keep retry deduplication bounded without rotating a healthy connection when
// its lifetime request count exceeds the retained window.
type requestOriginRecentRequests struct {
	keys  map[string]bool
	order [8192]string
	next  int
}

func (recent *requestOriginRecentRequests) add(key string) bool {
	if recent.keys[key] {
		return false
	}
	delete(recent.keys, recent.order[recent.next])
	recent.keys[key] = true
	recent.order[recent.next] = key
	recent.next = (recent.next + 1) % len(recent.order)
	return true
}
