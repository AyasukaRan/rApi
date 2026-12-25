package controller

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/gin-gonic/gin"
	"golang.org/x/sync/singleflight"
)

// This private telemetry route reuses the home's metrics credential contract.
// It grants read-only measurements, never console login or configuration writes.
var dashboardExportSlots = make(chan struct{}, 2)

func authorizeDashboardTelemetry(c *gin.Context) bool {
	c.Header("Cache-Control", "no-store")
	secret := os.Getenv("METRICS_TOKEN")
	if len(secret) < 32 || common.NodeName == "" {
		c.Status(http.StatusNotFound)
		return false
	}
	host, _, err := net.SplitHostPort(c.Request.RemoteAddr)
	if c.Request.TLS == nil && (err != nil || !net.ParseIP(host).IsLoopback()) {
		c.Status(http.StatusForbidden)
		return false
	}
	raw, ok := strings.CutPrefix(c.GetHeader("Authorization"), "Bearer ")
	expected, provided := sha256.Sum256([]byte(secret)), sha256.Sum256([]byte(raw))
	if !ok || subtle.ConstantTimeCompare(expected[:], provided[:]) != 1 {
		c.Status(http.StatusUnauthorized)
		return false
	}
	return true
}

func ExportDashboardObservations(c *gin.Context) {
	if !authorizeDashboardTelemetry(c) {
		return
	}
	cursor, err := strconv.ParseInt(c.DefaultQuery("cursor", "0"), 10, 64)
	generation := c.Query("generation")
	if err != nil || cursor < 0 || len(generation) > 64 {
		c.Status(http.StatusBadRequest)
		return
	}
	select {
	case dashboardExportSlots <- struct{}{}:
		defer func() { <-dashboardExportSlots }()
	default:
		c.Header("Retry-After", "1")
		c.Status(http.StatusTooManyRequests)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	batch, err := model.ExportDashboardObservations(ctx, common.NodeName, generation, cursor)
	if err != nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	c.JSON(http.StatusOK, batch)
}

func ExportDashboardBusiness(c *gin.Context) {
	if !authorizeDashboardTelemetry(c) {
		return
	}
	source, err := perfmetrics.DashboardLocalBusinessSource()
	if err != nil || source == nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	mediaType, _, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil || mediaType != "application/json" {
		c.Status(http.StatusUnsupportedMediaType)
		return
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, model.DashboardMaxBytes))
	if err != nil {
		c.Status(http.StatusRequestEntityTooLarge)
		return
	}
	var query model.DashboardQuery
	if common.Unmarshal(body, &query) != nil || model.ValidateDashboardQuery(&query) != nil {
		c.Status(http.StatusBadRequest)
		return
	}
	select {
	case dashboardExportSlots <- struct{}{}:
		defer func() { <-dashboardExportSlots }()
	default:
		c.Header("Retry-After", "1")
		c.Status(http.StatusTooManyRequests)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 2*time.Second)
	defer cancel()
	batch, err := model.QueryDashboardBusiness(ctx, query, *source)
	if err != nil {
		c.Status(http.StatusServiceUnavailable)
		return
	}
	c.JSON(http.StatusOK, batch)
}

var dashboardQueries = struct {
	sync.Mutex
	entries   map[[32]byte]dashboardQueryCacheEntry
	flights   singleflight.Group
	slots     chan struct{}
	listeners map[[32]byte]map[chan *model.DashboardQueryResult]struct{}
}{entries: map[[32]byte]dashboardQueryCacheEntry{}, slots: make(chan struct{}, 2), listeners: map[[32]byte]map[chan *model.DashboardQueryResult]struct{}{}}

type dashboardQueryCacheEntry struct {
	result  *model.DashboardQueryResult
	expires time.Time
}

func readDashboardQuery(c *gin.Context) (model.DashboardQuery, bool) {
	// These POST endpoints are read-only; do not create an operation audit entry
	// for each metric snapshot. The existing token access audit remains active.
	common.SetContextKey(c, constant.ContextKeyAuditLogged, true)
	var query model.DashboardQuery
	mediaType, _, err := mime.ParseMediaType(c.GetHeader("Content-Type"))
	if err != nil || mediaType != "application/json" {
		common.ApiErrorStatus(c, http.StatusUnsupportedMediaType, common.NewMessage("Invalid parameters"))
		return query, false
	}
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, model.DashboardMaxBytes))
	if err != nil {
		status := http.StatusBadRequest
		var oversized *http.MaxBytesError
		if errors.As(err, &oversized) {
			status = http.StatusRequestEntityTooLarge
		}
		common.ApiErrorStatus(c, status, common.NewMessage("Invalid parameters"))
		return query, false
	}
	if common.Unmarshal(body, &query) != nil {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
		return query, false
	}
	if err := model.ValidateDashboardQuery(&query); err != nil {
		if errors.Is(err, model.ErrDashboardQueryLimit) {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Dashboard query limit exceeded. Reduce the time range, panels, or distinct filters and groups."), gin.H{"code": "dashboard_query_limit", "max_combinations": model.DashboardMaxQueryCombinations})
		} else {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"), gin.H{"code": "dashboard_query_invalid"})
		}
		return query, false
	}
	if query.CalendarDayTimezone != "" {
		now := time.Now()
		if query.To < now.Add(-time.Minute).UnixMilli() {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"), gin.H{"code": "dashboard_query_invalid"})
			return query, false
		}
		// The submitted bounds were checked first. Recalculate with one server
		// clock value so reconnecting just after midnight starts the new day.
		query.From, query.To, err = model.DashboardCalendarDayWindow(now, query.CalendarDayTimezone)
		if err != nil {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"), gin.H{"code": "dashboard_query_invalid"})
			return query, false
		}
	}
	if c.GetInt("role") < common.RoleRootUser {
		for _, target := range query.Queries {
			if target.GroupBy == "node" || target.GroupBy == "container" || len(target.Filters.Nodes) > 0 {
				common.ApiErrorStatus(c, http.StatusForbidden, common.NewMessage("Unauthorized, insufficient privileges"))
				return query, false
			}
		}
	}
	return query, true
}

func cachedDashboardQuery(ctx context.Context, query model.DashboardQuery, progress ...func(*model.DashboardQueryResult)) (*model.DashboardQueryResult, error) {
	encoded, err := common.Marshal(query)
	if err != nil {
		return nil, err
	}
	key := sha256.Sum256(append([]byte(fmt.Sprintf("%p/%p/%s/%s/", model.DB, model.LOG_DB, os.Getenv("DASHBOARD_BUSINESS_SOURCE"), os.Getenv("DASHBOARD_METRIC_NODES"))), encoded...))
	now := time.Now()
	dashboardQueries.Lock()
	if entry, found := dashboardQueries.entries[key]; found && entry.expires.After(now) {
		dashboardQueries.Unlock()
		return entry.result, nil
	}
	dashboardQueries.Unlock()
	var updates chan *model.DashboardQueryResult
	if len(progress) > 0 {
		updates = make(chan *model.DashboardQueryResult, 16)
		dashboardQueries.Lock()
		if dashboardQueries.listeners[key] == nil {
			dashboardQueries.listeners[key] = map[chan *model.DashboardQueryResult]struct{}{}
		}
		dashboardQueries.listeners[key][updates] = struct{}{}
		dashboardQueries.Unlock()
		defer func() {
			dashboardQueries.Lock()
			delete(dashboardQueries.listeners[key], updates)
			if len(dashboardQueries.listeners[key]) == 0 {
				delete(dashboardQueries.listeners, key)
			}
			dashboardQueries.Unlock()
		}()
	}
	result := dashboardQueries.flights.DoChan(fmt.Sprintf("%x", key), func() (any, error) {
		// Allow a full day of cold histogram batches to finish. Progress
		// is still published per batch. Longer history has its own worker.
		budget := 5 * time.Second
		span := query.To - query.From
		if span >= (8*time.Hour).Milliseconds() && (span <= (24*time.Hour).Milliseconds() || query.CalendarDayTimezone != "") {
			ranges := 0
			for _, target := range query.Queries {
				if !target.Hide && !target.Instant && strings.HasPrefix(target.Metric, "monitor_") {
					ranges++
				}
			}
			if ranges >= 24 {
				budget = 8 * time.Second
			}
		}
		work, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		select {
		case dashboardQueries.slots <- struct{}{}:
			defer func() { <-dashboardQueries.slots }()
		case <-work.Done():
			return nil, work.Err()
		}
		var publishers []func(*model.DashboardQueryResult)
		dashboardQueries.Lock()
		observed := len(dashboardQueries.listeners[key]) > 0
		dashboardQueries.Unlock()
		if observed {
			publishers = append(publishers, func(part *model.DashboardQueryResult) {
				dashboardQueries.Lock()
				defer dashboardQueries.Unlock()
				for listener := range dashboardQueries.listeners[key] {
					select {
					case listener <- part:
					default: // The final complete result is never dropped.
					}
				}
			})
		}
		data, err := perfmetrics.QueryDashboardCompleteData(work, query, publishers...)
		if err != nil {
			return nil, err
		}
		dashboardQueries.Lock()
		for old, entry := range dashboardQueries.entries {
			if entry.expires.Before(time.Now()) || len(dashboardQueries.entries) >= 32 {
				delete(dashboardQueries.entries, old)
			}
		}
		dashboardQueries.entries[key] = dashboardQueryCacheEntry{result: data, expires: time.Now().Add(4 * time.Second)}
		dashboardQueries.Unlock()
		return data, nil
	})
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case part := <-updates:
			progress[0](part)
		case value := <-result:
			if value.Err != nil {
				return nil, value.Err
			}
			return value.Val.(*model.DashboardQueryResult), nil
		}
	}
}

func QueryDashboard(c *gin.Context) {
	query, ok := readDashboardQuery(c)
	if !ok {
		return
	}
	data, err := authorizedDashboardQuery(c, c.Request.Context(), query, nil)
	if err != nil {
		if errors.Is(err, model.ErrDashboardQueryLimit) {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Dashboard query limit exceeded. Reduce the time range, panels, or distinct filters and groups."), gin.H{"code": "dashboard_query_limit", "max_combinations": model.DashboardMaxQueryCombinations})
			return
		}
		common.ApiErrorStatus(c, http.StatusServiceUnavailable, common.NewMessage("Failed to load"))
		return
	}
	common.ApiSuccess(c, data)
}

// Permission checks precede every Key cache read, including SSE updates. Keep
// denied targets out of the global query cache and never mutate shared results.
func authorizedDashboardQuery(c *gin.Context, ctx context.Context, query model.DashboardQuery, retained []model.DashboardSeries, progress ...func(*model.DashboardQueryResult)) (*model.DashboardQueryResult, error) {
	ordinary, keys, reports := query, query, query
	ordinary.Queries, keys.Queries, reports.Queries = nil, nil, nil
	for _, target := range query.Queries {
		if service.IsChannelKeyDashboardMetric(target.Metric) {
			keys.Queries = append(keys.Queries, target)
		} else if model.IsDashboardConsumedMetric(target.Metric) {
			reports.Queries = append(reports.Queries, target)
		} else {
			ordinary.Queries = append(ordinary.Queries, target)
		}
	}
	result := &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	// Read the authorized Key projection before waiting for remote history.
	// It can satisfy the panels immediately or start warming while history loads.
	if len(keys.Queries) > 0 && !authz.Can(c.GetInt("id"), c.GetInt("role"), authz.ChannelRead) {
		for _, target := range keys.Queries {
			if !target.Hide {
				result.Coverage = append(result.Coverage, model.DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "channel_history", Status: "unavailable", Reason: "channel_read_required"})
			}
		}
	} else if len(keys.Queries) > 0 {
		data := service.QueryChannelKeyDashboard(ctx, keys)
		result.Series = append(result.Series, data.Series...)
		result.Coverage = append(result.Coverage, data.Coverage...)
		if len(progress) > 0 {
			progress[0](data)
		}
	}
	if len(ordinary.Queries) > 0 {
		cached, err := cachedDashboardQuery(ctx, ordinary, progress...)
		if err != nil {
			return nil, err
		}
		result.Series = append(result.Series, cached.Series...)
		result.Coverage = append(result.Coverage, cached.Coverage...)
		if len(progress) > 0 {
			progress[0](cached)
		}
	}
	if len(reports.Queries) > 0 {
		budget := model.DashboardMaxPoints
		for _, series := range result.Series {
			budget -= len(series.Points)
		}
		// A fixed-range retry replaces only pending reports. Account for the
		// other panels already on screen, excluding the old placeholders.
		if len(retained) > 0 {
			replacing := make(map[string]bool, len(query.Queries))
			for _, target := range query.Queries {
				replacing[target.RefID] = true
			}
			for _, series := range retained {
				if !replacing[series.RefID] {
					budget -= len(series.Points)
				}
			}
		}
		data, err := model.QueryDashboardConsumedReportsWithBudget(ctx, reports, budget)
		if errors.Is(err, context.Canceled) {
			return nil, err
		}
		if err == nil && len(result.Series)+len(data.Series) > 2048 {
			err = model.ErrDashboardQueryLimit
		}
		if err == nil {
			result.Series = append(result.Series, data.Series...)
			result.Coverage = append(result.Coverage, data.Coverage...)
			if len(progress) > 0 {
				progress[0](data)
			}
		} else {
			reason := "consumed_report_unavailable"
			if errors.Is(err, model.ErrDashboardQueryLimit) {
				reason = "consumed_report_limit"
			}
			for _, target := range reports.Queries {
				if !target.Hide {
					result.Coverage = append(result.Coverage, model.DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "quota_data", Status: "unavailable", Reason: reason})
				}
			}
		}
	}
	points := 0
	for _, series := range result.Series {
		points += len(series.Points)
	}
	if points > model.DashboardMaxPoints || len(result.Series) > 2048 {
		return nil, model.ErrDashboardQueryLimit
	}
	return result, nil
}

func DashboardVariables(c *gin.Context) {
	dimension := c.Query("dimension")
	if dimension == "nodes" && c.GetInt("role") < common.RoleRootUser {
		common.ApiErrorStatus(c, http.StatusForbidden, common.NewMessage("Unauthorized, insufficient privileges"))
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 3*time.Second)
	defer cancel()
	options, err := model.GetDashboardVariableOptions(ctx, dimension)
	if err == nil && dimension == "nodes" {
		var nodes []string
		nodes, err = perfmetrics.DashboardBusinessNodes()
		for _, node := range nodes {
			if !slices.ContainsFunc(options, func(option model.DashboardVariableOption) bool { return option.Value == node }) {
				options = append(options, model.DashboardVariableOption{Text: node, Value: node})
			}
		}
		slices.SortFunc(options, func(a, b model.DashboardVariableOption) int { return strings.Compare(a.Value, b.Value) })
	}
	if errors.Is(err, model.ErrDashboardInvalid) {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid parameters"))
		return
	}
	if err != nil {
		common.ApiErrorStatus(c, http.StatusServiceUnavailable, common.NewMessage("Failed to load"))
		return
	}
	common.ApiSuccess(c, options)
}

type dashboardSeriesIdentity struct {
	RefID  string            `json:"refId"`
	Metric string            `json:"metric"`
	Labels map[string]string `json:"labels"`
}

type dashboardDataUpdate struct {
	*model.DashboardQueryResult
	RemovedSeries []dashboardSeriesIdentity `json:"removed_series"`
	RemovedPoints []dashboardPointRemoval   `json:"removed_points,omitempty"`
	Complete      *bool                     `json:"complete,omitempty"`
}

type dashboardPointRemoval struct {
	dashboardSeriesIdentity
	Timestamps []int64 `json:"timestamps"`
}

// Fixed-range clients disconnect after the first complete event. A cold
// source can still be making progress after the initial query returns.
func dashboardStreamComplete(queried, rolling bool, coverage []model.DashboardCoverage) bool {
	return queried && (rolling || !slices.ContainsFunc(coverage, func(item model.DashboardCoverage) bool {
		switch item.Reason {
		case "channel_key_aggregation_pending", "consumed_report_pending", "ledger_snapshot_pending", "monitoring_history_preparing":
			return true
		}
		return false
	}))
}

func pendingDashboardReports(query model.DashboardQuery, coverage []model.DashboardCoverage) model.DashboardQuery {
	pending := map[string]bool{}
	for _, item := range coverage {
		if item.Reason == "consumed_report_pending" || item.Reason == "ledger_snapshot_pending" {
			pending[item.RefID] = true
		}
	}
	original := query.Queries
	query.Queries = nil
	for _, target := range original {
		if pending[target.RefID] && !target.Hide && (model.IsDashboardConsumedMetric(target.Metric) || target.Metric == "ledger_billed_cny" || target.Metric == "quota") {
			query.Queries = append(query.Queries, target)
		}
	}
	return query
}

func dashboardKeysPending(coverage []model.DashboardCoverage) bool {
	return slices.ContainsFunc(coverage, func(item model.DashboardCoverage) bool {
		return item.Reason == "channel_key_aggregation_pending"
	})
}

func dashboardSeriesKey(series model.DashboardSeries) string {
	labels, _ := common.Marshal(series.Labels)
	return series.RefID + "|" + series.Metric + "|" + string(labels)
}

// Point deletions require explicit client support; older clients replace the series.
// Window trimming uses from/to; reconnecting begins with a replacement snapshot.
func dashboardDataDelta(previous, next *model.DashboardQueryResult, pointDeltas bool) dashboardDataUpdate {
	update := dashboardDataUpdate{DashboardQueryResult: &model.DashboardQueryResult{From: next.From, To: next.To, Series: []model.DashboardSeries{}, Coverage: next.Coverage}, RemovedSeries: []dashboardSeriesIdentity{}}
	oldSeries := map[string]model.DashboardSeries{}
	for _, series := range previous.Series {
		oldSeries[dashboardSeriesKey(series)] = series
	}
	for _, series := range next.Series {
		key := dashboardSeriesKey(series)
		old, exists := oldSeries[key]
		delete(oldSeries, key)
		if !exists {
			update.Series = append(update.Series, series)
			continue
		}
		points := map[int64]model.DashboardPoint{}
		for _, point := range old.Points {
			points[point.Ts] = point
		}
		changed := series
		changed.Points = []model.DashboardPoint{}
		for _, point := range series.Points {
			before, found := points[point.Ts]
			delete(points, point.Ts)
			if !found || before.UnconfirmedCount != point.UnconfirmedCount ||
				before.EstimatedCount != point.EstimatedCount || before.ConfirmedFreeCount != point.ConfirmedFreeCount ||
				before.ExternalUpperBound != point.ExternalUpperBound ||
				(before.ExternalUsage == nil) != (point.ExternalUsage == nil) ||
				(before.ExternalUsage != nil && point.ExternalUsage != nil && *before.ExternalUsage != *point.ExternalUsage) ||
				(before.Value == nil) != (point.Value == nil) ||
				(before.Value != nil && point.Value != nil && *before.Value != *point.Value) ||
				(before.PartialValue == nil) != (point.PartialValue == nil) ||
				(before.PartialValue != nil && point.PartialValue != nil && *before.PartialValue != *point.PartialValue) {
				changed.Points = append(changed.Points, point)
			}
		}
		var removed []int64
		for timestamp := range points {
			if timestamp >= next.From && timestamp < next.To {
				removed = append(removed, timestamp)
				if !pointDeltas {
					break
				}
			}
		}
		if len(removed) > 0 {
			identity := dashboardSeriesIdentity{RefID: series.RefID, Metric: series.Metric, Labels: series.Labels}
			if !pointDeltas {
				update.RemovedSeries = append(update.RemovedSeries, identity)
				update.Series = append(update.Series, series)
				continue
			}
			slices.Sort(removed)
			update.RemovedPoints = append(update.RemovedPoints, dashboardPointRemoval{dashboardSeriesIdentity: identity, Timestamps: removed})
		}
		if !slices.Equal(old.TargetHistory, series.TargetHistory) || !slices.Equal(old.ActualHistory, series.ActualHistory) ||
			!slices.Equal(old.WindowCosts, series.WindowCosts) {
			changed = series
		}
		if len(changed.Points) > 0 {
			update.Series = append(update.Series, changed)
		}
	}
	for _, series := range oldSeries {
		update.RemovedSeries = append(update.RemovedSeries, dashboardSeriesIdentity{RefID: series.RefID, Metric: series.Metric, Labels: series.Labels})
	}
	return update
}

func acceptsDashboardGzip(header http.Header) bool {
	explicit, wildcard := false, false
	gzipAllowed, wildcardAllowed := true, true
	for _, value := range header.Values("Accept-Encoding") {
		for item := range strings.SplitSeq(value, ",") {
			coding, parameters, weighted := strings.Cut(strings.TrimSpace(item), ";")
			coding = strings.TrimSpace(coding)
			if !strings.EqualFold(coding, "gzip") && coding != "*" {
				continue
			}
			allowed := true
			if weighted {
				name, quality, found := strings.Cut(parameters, "=")
				quality = strings.TrimSpace(quality)
				allowed = found && strings.EqualFold(strings.TrimSpace(name), "q")
				if allowed {
					switch {
					case quality == "0":
						allowed = false
					case quality == "1":
					case len(quality) >= 2 && len(quality) <= 5 && quality[1] == '.' && (quality[0] == '0' || quality[0] == '1'):
						allowed = quality[0] == '1'
						for _, digit := range quality[2:] {
							if digit < '0' || digit > '9' || (quality[0] == '1' && digit != '0') {
								allowed = false
								break
							}
							allowed = allowed || digit != '0'
						}
					default:
						allowed = false
					}
				}
			}
			if strings.EqualFold(coding, "gzip") {
				explicit, gzipAllowed = true, gzipAllowed && allowed
			} else {
				wildcard, wildcardAllowed = true, wildcardAllowed && allowed
			}
		}
	}
	if explicit {
		return gzipAllowed
	}
	return wildcard && wildcardAllowed
}

func rejectExpiredDashboardStream(c *gin.Context, expires int64) bool {
	if expires <= 0 || time.Now().Unix() < expires {
		return false
	}
	code, message := "ACCESS_TOKEN_EXPIRED", "Unauthorized, the access token has expired"
	if _, session := middleware.GetSessionAuthIdentity(c); session {
		code, message = "AUTH_TOKEN_EXPIRED", "Unauthorized, not logged in and no access token provided"
	}
	common.ApiErrorStatus(c, http.StatusUnauthorized, common.NewMessage(message), gin.H{"code": code})
	return true
}

// A completed source replaces all of its RefIDs, including empty/unavailable
// series. Intermediate delivery cannot expand the original full-query budget.
func mergeDashboardProgress(previous, part *model.DashboardQueryResult) *model.DashboardQueryResult {
	refs := map[string]bool{}
	for _, coverage := range part.Coverage {
		refs[coverage.RefID] = true
	}
	for _, series := range part.Series {
		refs[series.RefID] = true
	}
	next := &model.DashboardQueryResult{From: previous.From, To: previous.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	for _, series := range previous.Series {
		if !refs[series.RefID] {
			next.Series = append(next.Series, series)
		}
	}
	for _, coverage := range previous.Coverage {
		if !refs[coverage.RefID] {
			next.Coverage = append(next.Coverage, coverage)
		}
	}
	next.Series = append(next.Series, part.Series...)
	next.Coverage = append(next.Coverage, part.Coverage...)
	points := 0
	for _, series := range next.Series {
		points += len(series.Points)
	}
	if points > model.DashboardMaxPoints || len(next.Series) > 2048 {
		return previous // Wait for the final globally budgeted snapshot instead.
	}
	return next
}

func StreamDashboard(c *gin.Context) {
	query, ok := readDashboardQuery(c)
	if !ok {
		return
	}
	pointDeltas := query.PointDeltas
	query.PointDeltas = false // Transport capability must not split the shared query cache.
	if query.Rolling == nil {
		live := query.To >= time.Now().Add(-time.Minute).UnixMilli()
		query.Rolling = &live
	}
	expires := middleware.DashboardAccessTokenExpiry(c)
	if rejectExpiredDashboardStream(c, expires) {
		return
	}
	lifetime := 10 * time.Minute
	if expires > 0 {
		lifetime = min(lifetime, time.Until(time.Unix(expires, 0)))
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), lifetime)
	defer cancel()
	liveLogStreamsMu.Lock()
	generation := liveLogShutdown
	liveLogStreamsMu.Unlock()
	stopShutdown := context.AfterFunc(generation, cancel)
	defer stopShutdown()
	initial := &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	keyQuery := query
	keyQuery.Queries = nil
	for _, target := range query.Queries {
		if !target.Hide {
			if service.IsChannelKeyDashboardMetric(target.Metric) {
				keyQuery.Queries = append(keyQuery.Queries, target)
			}
			initial.Coverage = append(initial.Coverage, model.DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "unavailable", Status: "partial", Reason: "dashboard_source_preparing", Unit: "short", EffectiveIntervalMS: query.IntervalMS})
		}
	}
	type queryResult struct {
		data *model.DashboardQueryResult
		err  error
	}
	parts := make(chan *model.DashboardQueryResult, 16)
	completed := make(chan queryResult, 1)
	finished := make(chan struct{})
	readContext := c.Copy()
	go func() {
		defer close(finished)
		var progress []func(*model.DashboardQueryResult)
		if c.GetHeader("X-Dashboard-Progressive") == "1" {
			progress = append(progress, func(part *model.DashboardQueryResult) {
				select {
				case parts <- part:
				default: // The original final result always follows.
				}
			})
		}
		data, err := authorizedDashboardQuery(readContext, ctx, query, nil, progress...)
		completed <- queryResult{data, err}
	}()
	defer func() {
		cancel()
		<-finished
	}()
	var err error
	queryComplete := false
	firstAvailable := false
	for !firstAvailable && !queryComplete {
		select {
		case <-ctx.Done():
			err, queryComplete = ctx.Err(), true
		case part := <-parts:
			initial = mergeDashboardProgress(initial, part)
			for _, series := range initial.Series {
				if slices.ContainsFunc(series.Points, func(point model.DashboardPoint) bool { return point.Value != nil }) {
					firstAvailable = true
					break
				}
			}
		case result := <-completed:
			initial, err, queryComplete = result.data, result.err, true
		}
	}
	// Auth clock skew must not turn the stream's hard credential deadline into a service failure.
	if rejectExpiredDashboardStream(c, expires) {
		return
	}
	if err != nil {
		if errors.Is(err, model.ErrDashboardQueryLimit) {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Dashboard query limit exceeded. Reduce the time range, panels, or distinct filters and groups."), gin.H{"code": "dashboard_query_limit", "max_combinations": model.DashboardMaxQueryCombinations})
			return
		}
		common.ApiErrorStatus(c, http.StatusServiceUnavailable, common.NewMessage("Failed to load"))
		return
	}
	c.Header("Content-Type", "text/event-stream")
	c.Header("Cache-Control", "no-store, no-transform")
	c.Header("X-Accel-Buffering", "no")
	writer := http.NewResponseController(c.Writer)
	var output io.Writer = c.Writer
	var compressed *gzip.Writer
	writeFailed := false
	varyEncoding := false
	for _, value := range c.Writer.Header().Values("Vary") {
		for field := range strings.SplitSeq(value, ",") {
			varyEncoding = varyEncoding || strings.EqualFold(strings.TrimSpace(field), "Accept-Encoding") || strings.TrimSpace(field) == "*"
		}
	}
	if !varyEncoding {
		c.Writer.Header().Add("Vary", "Accept-Encoding")
	}
	if c.Writer.Header().Get("Content-Encoding") == "" && acceptsDashboardGzip(c.Request.Header) {
		compressed, _ = gzip.NewWriterLevel(c.Writer, gzip.BestSpeed)
		output = compressed
		c.Header("Content-Encoding", "gzip")
		c.Writer.Header().Del("Content-Length")
		defer func() {
			if c.Request.Context().Err() != nil || writeFailed {
				return
			}
			// Graceful drain/revocation finishes only the gzip footer within the write budget.
			_ = writer.SetWriteDeadline(time.Now().Add(5 * time.Second))
			if compressed.Close() == nil {
				_ = writer.Flush()
			}
			_ = writer.SetWriteDeadline(time.Time{})
		}()
	}
	var cursor uint64
	write := func(event string, data any) bool {
		if ctx.Err() != nil || !middleware.RevalidateDashboardStream(c) {
			return false
		}
		switch value := data.(type) {
		case *model.DashboardQueryResult:
			data = struct {
				*model.DashboardQueryResult
				Complete bool `json:"complete"`
			}{value, dashboardStreamComplete(queryComplete, *query.Rolling, value.Coverage)}
		case dashboardDataUpdate:
			complete := dashboardStreamComplete(queryComplete, *query.Rolling, value.Coverage)
			value.Complete = &complete
			data = value
		}
		encoded, err := common.Marshal(data)
		if err != nil {
			// Never log the payload or expose encoder details to the client.
			common.SysError(common.LogText("failed to encode dashboard %s event %d (%T)", event, cursor+1, err))
			event = "error"
			encoded, err = common.Marshal(gin.H{"code": "dashboard_query_unavailable"})
			if err != nil {
				return false
			}
		}
		cursor++
		_ = writer.SetWriteDeadline(time.Now().Add(5 * time.Second))
		_, err = fmt.Fprintf(output, "id: %d\nevent: %s\ndata: %s\n\n", cursor, event, encoded)
		if err == nil && compressed != nil {
			err = compressed.Flush()
		}
		if err == nil {
			err = writer.Flush()
		}
		_ = writer.SetWriteDeadline(time.Time{})
		writeFailed = err != nil
		return err == nil && event != "error"
	}
	if !write("snapshot", initial) {
		return
	}
	previous := initial
	live := *query.Rolling
	width := query.To - query.From
	updates := time.NewTicker(5 * time.Second)
	heartbeat := time.NewTicker(15 * time.Second)
	defer updates.Stop()
	defer heartbeat.Stop()
	for {
		var ready <-chan struct{}
		if queryComplete && dashboardKeysPending(previous.Coverage) {
			ready = service.PendingChannelKeyHour(previous)
			if ready == nil {
				// A fixed range waiting only for Key data need not repeat any
				// Prometheus or report queries. Recheck access before this read.
				if !middleware.RevalidateDashboardStream(c) {
					return
				}
				keyQuery.From, keyQuery.To = previous.From, previous.To
				keys, err := authorizedDashboardQuery(c, ctx, keyQuery, nil)
				if err != nil {
					write("error", gin.H{"code": "dashboard_query_unavailable"})
					return
				}
				next := mergeDashboardProgress(previous, keys)
				if next == previous {
					write("error", gin.H{"code": "dashboard_query_limit"})
					return
				}
				if !write("update", dashboardDataDelta(previous, next, pointDeltas)) {
					return
				}
				previous = next
			}
		}
		select {
		case <-ctx.Done():
			return
		case <-heartbeat.C:
			if !write("heartbeat", struct{}{}) {
				return
			}
		case part := <-parts:
			if queryComplete {
				continue
			}
			next := mergeDashboardProgress(previous, part)
			if next != previous {
				if !write("update", dashboardDataDelta(previous, next, pointDeltas)) {
					return
				}
				previous = next
			}
		case result := <-completed:
			queryComplete = true
			if result.err != nil {
				code := "dashboard_query_unavailable"
				if errors.Is(result.err, model.ErrDashboardQueryLimit) {
					code = "dashboard_query_limit"
				}
				write("error", gin.H{"code": code})
				return
			}
			if !write("update", dashboardDataDelta(previous, result.data, pointDeltas)) {
				return
			}
			previous = result.data
			updates.Reset(5 * time.Second)
		case <-ready:
			continue
		case <-updates.C:
			if !queryComplete {
				continue
			}
			refresh := query
			var retained []model.DashboardSeries
			// History cache keys depend on the original monitoring group.
			// Keep polling it until ready, even if the ledger is also cold.
			if !live && !slices.ContainsFunc(previous.Coverage, func(item model.DashboardCoverage) bool {
				return item.Reason == "monitoring_history_preparing"
			}) {
				// Retry a pending report on the existing connection without
				// re-reading already completed metrics or other report families.
				if pending := pendingDashboardReports(query, previous.Coverage); len(pending.Queries) > 0 {
					refresh = pending
					retained = previous.Series
				} else if ready != nil {
					continue
				}
			}
			if !middleware.RevalidateDashboardStream(c) {
				return
			}
			if live && query.CalendarDayTimezone != "" {
				refresh.From, refresh.To, err = model.DashboardCalendarDayWindow(time.Now(), query.CalendarDayTimezone)
				if err != nil {
					return
				}
			} else if live {
				refresh.To = time.Now().UnixMilli()
				refresh.From = refresh.To - width
			}
			next, err := authorizedDashboardQuery(c, ctx, refresh, retained)
			if err != nil {
				code := "dashboard_query_unavailable"
				if errors.Is(err, model.ErrDashboardQueryLimit) {
					code = "dashboard_query_limit"
				}
				write("error", gin.H{"code": code})
				return
			}
			if len(refresh.Queries) < len(query.Queries) {
				next = mergeDashboardProgress(previous, next)
				if next == previous {
					write("error", gin.H{"code": "dashboard_query_limit"})
					return
				}
			}
			delta := dashboardDataDelta(previous, next, pointDeltas)
			if !write("update", delta) {
				return
			}
			previous = next
		}
	}
}
