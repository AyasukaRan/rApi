/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
package perfmetrics

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"golang.org/x/sync/singleflight"
)

// These DTOs keep estimated Prometheus counts separate from the local exact
// integer collectors. Missing measurements remain null, never synthetic zeroes.
type GlobalLivePoint struct {
	Ts           int64    `json:"ts"`
	Model        string   `json:"model"`
	Requests     *float64 `json:"requests"`
	SuccessCount *float64 `json:"success_count"`
	LatencyMs    *float64 `json:"latency_ms"`
	TtftMs       *float64 `json:"ttft_ms"`
	Tps          *float64 `json:"tps"`
	P95Ms        *float64 `json:"p95_ms"`
	Concurrency  *float64 `json:"concurrency"`
	Samples      *float64 `json:"latency_sample_count"`
	Fetch404     *float64 `json:"fetch_404_count"`
	Limited      *float64 `json:"limited_count"`
	BillingBusy  *float64 `json:"billing_queue_failure_count,omitempty"`
}

type MonitoringNode struct {
	Node string `json:"node"`
	Up   bool   `json:"up"`
}

type MonitoringCoverage struct {
	State             string           `json:"state"`
	Nodes             []MonitoringNode `json:"nodes"`
	ObservedFrom      *int64           `json:"observed_from"`
	ObservedUntil     *int64           `json:"observed_until"`
	ResolutionSeconds int64            `json:"resolution_seconds"`
}

type GlobalMonitoring struct {
	Scope                 string             `json:"scope"`
	Source                string             `json:"source"`
	Approximate           bool               `json:"approximate"`
	ScrapeIntervalSeconds int64              `json:"scrape_interval_seconds"`
	ModelsTruncated       bool               `json:"models_truncated"`
	Coverage              MonitoringCoverage `json:"coverage"`
}

type GlobalLiveDashboard struct {
	Monitoring      GlobalMonitoring  `json:"monitoring"`
	Instance        string            `json:"instance"`
	ObservedFrom    *int64            `json:"observed_from"`
	WindowStart     int64             `json:"window_start"`
	WindowEnd       int64             `json:"window_end"`
	StepSeconds     int64             `json:"step_seconds"`
	Active          *float64          `json:"active"`
	ModelsTruncated bool              `json:"models_truncated"`
	P95Limited      bool              `json:"p95_limited"`
	Series          []GlobalLivePoint `json:"series"`
	Totals          []GlobalLivePoint `json:"totals"`
	Summary         []GlobalLivePoint `json:"summary"`
	Total           GlobalLivePoint   `json:"total"`
}

type globalRequestDiagnostics struct {
	RequestCount             *float64 `json:"request_count"`
	SuccessCount             *float64 `json:"success_count"`
	AvgLatencyMs             *float64 `json:"avg_latency_ms"`
	AvgTtftMs                *float64 `json:"avg_ttft_ms"`
	AvgTps                   *float64 `json:"avg_tps"`
	P95LatencyMs             *float64 `json:"p95_latency_ms"`
	PeakConcurrency          *float64 `json:"peak_concurrency"`
	LatencySampleCount       *float64 `json:"latency_sample_count"`
	Fetch404Count            *float64 `json:"fetch_404_count"`
	LimitedCount             *float64 `json:"limited_count"`
	BillingQueueFailureCount *float64 `json:"billing_queue_failure_count,omitempty"`
}

type globalHourDiagnostics struct {
	Ts int64 `json:"ts"`
	globalRequestDiagnostics
}

type globalModelDiagnostics struct {
	ModelName string `json:"model_name"`
	globalRequestDiagnostics
}

type GlobalPerformanceSummary struct {
	Monitoring  GlobalMonitoring `json:"monitoring"`
	Summary     *Summary         `json:"summary"`
	WindowStart int64            `json:"window_start"`
	WindowEnd   int64            `json:"window_end"`
	Models      []ModelSummary   `json:"models"`
	Diagnostics struct {
		ObservedFrom *int64                   `json:"observed_from"`
		Total        globalRequestDiagnostics `json:"total"`
		Hours        []globalHourDiagnostics  `json:"hours"`
		Models       []globalModelDiagnostics `json:"models"`
	} `json:"diagnostics"`
}

func (point GlobalLivePoint) diagnostics() globalRequestDiagnostics {
	return globalRequestDiagnostics{RequestCount: point.Requests, SuccessCount: point.SuccessCount, AvgLatencyMs: point.LatencyMs, AvgTtftMs: point.TtftMs, AvgTps: point.Tps,
		P95LatencyMs: point.P95Ms, PeakConcurrency: point.Concurrency, LatencySampleCount: point.Samples,
		Fetch404Count: point.Fetch404, LimitedCount: point.Limited, BillingQueueFailureCount: point.BillingBusy}
}

func (result *GlobalLiveDashboard) PerformanceSummary() GlobalPerformanceSummary {
	value := GlobalPerformanceSummary{Monitoring: result.Monitoring, WindowStart: result.WindowStart, WindowEnd: result.WindowEnd, Models: []ModelSummary{}}
	value.Diagnostics.ObservedFrom = result.ObservedFrom
	value.Diagnostics.Total = result.Total.diagnostics()
	value.Diagnostics.Hours = []globalHourDiagnostics{}
	value.Diagnostics.Models = []globalModelDiagnostics{}
	for _, point := range result.Totals {
		value.Diagnostics.Hours = append(value.Diagnostics.Hours, globalHourDiagnostics{Ts: point.Ts, globalRequestDiagnostics: point.diagnostics()})
	}
	for _, point := range result.Summary {
		value.Diagnostics.Models = append(value.Diagnostics.Models, globalModelDiagnostics{ModelName: point.Model, globalRequestDiagnostics: point.diagnostics()})
	}
	return value
}

type prometheusQuerySeries struct {
	Metric     map[string]string      `json:"metric"`
	Value      []common.RawMessage    `json:"value"`
	Values     [][]common.RawMessage  `json:"values"`
	Points     []model.DashboardPoint `json:"-"`
	fragmented bool
}

type prometheusQueryResponse struct {
	Status   string   `json:"status"`
	Warnings []string `json:"warnings"`
	Data     struct {
		ResultType string                  `json:"resultType"`
		Result     []prometheusQuerySeries `json:"result"`
	} `json:"data"`
}

var prometheusDashboardQueries = struct {
	sync.Mutex
	cache     map[string]*GlobalLiveDashboard
	group     singleflight.Group
	slots     chan struct{}
	longSlot  chan struct{}
	httpSlots chan struct{}
	client    *http.Client
	now       func() time.Time
}{
	cache:    make(map[string]*GlobalLiveDashboard),
	slots:    make(chan struct{}, 2),
	longSlot: make(chan struct{}, 1),
	// One slot for history and one for current measurements per three
	// available CPUs. Even the largest gateway may run only four history
	// jobs at once across all viewers.
	httpSlots: make(chan struct{}, 2*min(4, max(1, runtime.GOMAXPROCS(0)/3))),
	now:       time.Now,
	client:    &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }},
}

var ErrGlobalMonitoringUnavailable = errors.New("Global monitoring is temporarily unavailable")

func GlobalMonitoringConfigured() bool {
	return strings.TrimSpace(os.Getenv("PROMETHEUS_QUERY_URL")) != ""
}

// QueryGlobalDashboard performs only fixed administrator monitoring queries.
// Independent of relay/accounting: no network call is added to request handling.
func QueryGlobalDashboard(ctx context.Context, seconds, step int64, modelName string) (*GlobalLiveDashboard, error) {
	if seconds < 60 || seconds > 7*86400 || step < 60 {
		return nil, ErrGlobalMonitoringUnavailable
	}
	end := prometheusDashboardQueries.now().Unix() / 5 * 5
	return queryGlobalDashboardAt(ctx, end, seconds, step, modelName, false)
}

// QueryGlobalDashboardRange uses the same inclusive Unix seconds as the logs.
// Prometheus windows are open on the left, so label the first included second.
func QueryGlobalDashboardRange(ctx context.Context, start, end int64) (GlobalPerformanceSummary, error) {
	if start <= 0 || end < start || end-start >= MaxDashboardRangeSeconds {
		return GlobalPerformanceSummary{}, ErrGlobalMonitoringUnavailable
	}
	data, err := queryGlobalDashboardAt(ctx, end, end-start+1, 3600, "", true)
	if err != nil {
		return GlobalPerformanceSummary{}, err
	}
	result := data.PerformanceSummary()
	result.WindowStart = start
	for i := range result.Diagnostics.Hours {
		result.Diagnostics.Hours[i].Ts++
	}
	return result, nil
}

func queryGlobalDashboardAt(ctx context.Context, end, seconds, step int64, modelName string, summaryOnly bool) (*GlobalLiveDashboard, error) {
	step = min(step, seconds)
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("PROMETHEUS_QUERY_URL")), "/")
	endpoint, err := url.Parse(base)
	if err != nil || endpoint.Host == "" || (endpoint.Scheme != "http" && endpoint.Scheme != "https") || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.Fragment != "" ||
		seconds/step > 1440 || len(modelName) > 512 {
		return nil, ErrGlobalMonitoringUnavailable
	}
	key := fmt.Sprintf("%s/%d/%d/%d/%t/%s", base, end, seconds, step, summaryOnly, modelName)
	prometheusDashboardQueries.Lock()
	cached := prometheusDashboardQueries.cache[key]
	prometheusDashboardQueries.Unlock()
	if cached != nil {
		return cached, nil
	}
	result := prometheusDashboardQueries.group.DoChan(key, func() (any, error) {
		prometheusDashboardQueries.Lock()
		cached := prometheusDashboardQueries.cache[key]
		prometheusDashboardQueries.Unlock()
		if cached != nil {
			return cached, nil
		}
		budget := 4 * time.Second
		if seconds > 86400 {
			// A multi-day scan must leave capacity for interactive monitoring.
			select {
			case prometheusDashboardQueries.longSlot <- struct{}{}:
				defer func() { <-prometheusDashboardQueries.longSlot }()
			default:
				return nil, ErrGlobalMonitoringUnavailable
			}
			budget = 20 * time.Second
		}
		select {
		case prometheusDashboardQueries.slots <- struct{}{}:
			defer func() { <-prometheusDashboardQueries.slots }()
		default:
			return nil, ErrGlobalMonitoringUnavailable
		}
		queryCtx, cancel := context.WithTimeout(context.Background(), budget)
		defer cancel()
		value, err := queryPrometheusDashboard(queryCtx, base, end, seconds, step, modelName, summaryOnly)
		if err != nil {
			return nil, ErrGlobalMonitoringUnavailable
		}
		prometheusDashboardQueries.Lock()
		for k, old := range prometheusDashboardQueries.cache {
			if old.WindowEnd < end {
				delete(prometheusDashboardQueries.cache, k)
			}
		}
		if len(prometheusDashboardQueries.cache) >= 16 {
			for k := range prometheusDashboardQueries.cache {
				delete(prometheusDashboardQueries.cache, k)
				break
			}
		}
		prometheusDashboardQueries.cache[key] = value
		prometheusDashboardQueries.Unlock()
		return value, nil
	})
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case answer := <-result:
		if answer.Err != nil {
			return nil, answer.Err
		}
		return answer.Val.(*GlobalLiveDashboard), nil
	}
}

const monitoredTargets = `node!="",slot=~"main|bridge|blue|green"`

func prometheusDashboardExpression(seconds int64, modelFilter string, totalRows, modelRows bool) string {
	window := strconv.FormatInt(seconds, 10) + "s"
	selector := monitoredTargets + modelFilter
	var expressions []string
	for _, byModel := range []bool{false, true} {
		if (byModel && !modelRows) || (!byModel && !totalRows) {
			continue
		}
		group, histGroup, scope := "", "le", "total"
		if byModel {
			group, histGroup, scope = "model", "model,le", "model"
		}
		sum := func(metric, extra string) string {
			if group == "" {
				return fmt.Sprintf("sum(increase(%s{%s%s}[%s]))", metric, selector, extra, window)
			}
			return fmt.Sprintf("sum by (%s)(increase(%s{%s%s}[%s]))", group, metric, selector, extra, window)
		}
		latencyCount := sum("new_api_request_duration_seconds_count", "")
		limited := sum("new_api_requests_total", `,outcome="limited"`)
		if !byModel && modelFilter == "" {
			// Minute, concurrency and model limits run before the relay starts.
			// They have no reliable model label. Include them once in the global
			// total only. Keep node overloads (503) out of this series.
			limited = fmt.Sprintf(`sum(increase(new_api_requests_total{%s,outcome="limited"}[%s]) or increase(new_api_admission_rejections_total{%s,reason=~"user_minute_billing_limit_exceeded|user_concurrency_limit_exceeded|model_request_rate_limit_exceeded"}[%s]))`, selector, window, selector, window)
			// A subset of failures, already counted in requests_total. Never
			// add it a second time or attribute it to a provider.
			busy := sum("new_api_admission_rejections_total", `,reason="user_billing_queue_busy"`)
			expressions = append(expressions, fmt.Sprintf(`label_replace(label_replace((%s),"stat","billing_busy","__name__",".*"),"scope","total","__name__",".*")`, busy))
		}
		fields := []struct{ name, expression string }{
			{"requests", sum("new_api_requests_total", `,outcome=~"success|failure"`)},
			{"success", sum("new_api_requests_total", `,outcome="success"`)},
			{"fetch_404", sum("new_api_requests_total", `,outcome="fetch_404"`)},
			{"limited", limited},
			{"latency", "1000*(" + sum("new_api_request_duration_seconds_sum", "") + ")/(" + latencyCount + " > 0)"},
			{"ttft", "1000*(" + sum("new_api_ttft_seconds_sum", "") + ")/(" + sum("new_api_ttft_seconds_count", "") + " > 0)"},
			{"tps", "(" + sum("new_api_generated_tokens_total", "") + ")/(" + sum("new_api_generation_seconds_total", "") + " > 0)"},
			{"p95", fmt.Sprintf("1000*histogram_quantile(0.95,sum by (%s)(increase(new_api_request_duration_seconds_bucket{%s}[%s])))", histGroup, selector, window)},
			{"samples", latencyCount},
		}
		for _, field := range fields {
			expressions = append(expressions, fmt.Sprintf(`label_replace(label_replace((%s),"stat","%s","__name__",".*"),"scope","%s","__name__",".*")`, field.expression, field.name, scope))
		}
	}
	if totalRows && modelFilter == "" {
		expressions = append(expressions, fmt.Sprintf(`label_replace(label_replace(max_over_time((sum(new_api_requests_active{%s}))[%s:5s]),"stat","peak","__name__",".*"),"scope","total","__name__",".*")`, monitoredTargets, window))
	}
	if totalRows {
		expressions = append(expressions,
			fmt.Sprintf(`label_replace((max by (node)%s),"stat","up","__name__",".*")`, dashboardCollectorUp(monitoredTargets)),
			fmt.Sprintf(`label_replace((sum(new_api_requests_active{%s})),"stat","active","__name__",".*")`, monitoredTargets))
	}
	return strings.Join(expressions, " or ")
}

func queryPrometheus(ctx context.Context, base, expression string, start, end, step int64, matrixPointLimit int) ([]prometheusQuerySeries, error) {
	return queryPrometheusWithTimeout(ctx, base, expression, start, end, step, matrixPointLimit, 2*time.Second)
}

func queryPrometheusWithTimeout(ctx context.Context, base, expression string, start, end, step int64, matrixPointLimit int, timeout time.Duration) ([]prometheusQuerySeries, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	select {
	case prometheusDashboardQueries.httpSlots <- struct{}{}:
		defer func() { <-prometheusDashboardQueries.httpSlots }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	path := "/api/v1/query"
	form := url.Values{"query": {expression}, "timeout": {timeout.String()}, "time": {strconv.FormatInt(end, 10)}}
	if step > 0 {
		path = "/api/v1/query_range"
		form.Del("time")
		form.Set("start", strconv.FormatInt(start, 10))
		form.Set("end", strconv.FormatInt(end, 10))
		form.Set("step", strconv.FormatInt(step, 10))
	}
	ctx, cancel := context.WithTimeout(ctx, timeout+time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+path, strings.NewReader(form.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	response, err := prometheusDashboardQueries.client.Do(req)
	if err != nil {
		return nil, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, ErrGlobalMonitoringUnavailable
	}
	const maxResponse = 32 << 20
	body, err := io.ReadAll(io.LimitReader(response.Body, maxResponse+1))
	if err != nil || len(body) > maxResponse {
		return nil, ErrGlobalMonitoringUnavailable
	}
	var result prometheusQueryResponse
	decode := common.Unmarshal
	if matrixPointLimit > 0 {
		decode = common.UnmarshalNoCopy
	}
	if decode(body, &result) != nil || result.Status != "success" || len(result.Warnings) > 0 ||
		(step == 0 && matrixPointLimit == 0 && result.Data.ResultType != "vector") || ((step > 0 || matrixPointLimit > 0) && result.Data.ResultType != "matrix") {
		return nil, ErrGlobalMonitoringUnavailable
	}
	if matrixPointLimit > 0 {
		points := 0
		if len(result.Data.Result) > 64 {
			return nil, ErrGlobalMonitoringUnavailable
		}
		for _, series := range result.Data.Result {
			points += len(series.Values)
			if points > matrixPointLimit {
				return nil, ErrGlobalMonitoringUnavailable
			}
		}
	}
	return result.Data.Result, nil
}

// Normal range decoding owns these strings and raw samples. Include the
// slice, map and allocator overhead as well as the actual wire bytes.
func dashboardSeriesBytes(series []prometheusQuerySeries) int {
	retained := 0
	for _, row := range series {
		retained += 256 + (len(row.Values)+1)*256 + cap(row.Points)*32
		for name, value := range row.Metric {
			retained += 128 + len(name) + len(value)
		}
		for _, raw := range row.Value {
			retained += len(raw)
		}
		for _, point := range row.Values {
			for _, raw := range point {
				retained += len(raw)
			}
		}
	}
	return retained
}

type dashboardRangeKey struct {
	base, expression  string
	start, last, step int64
	endOverride       int64
}

type dashboardRangeEntry struct {
	series  []prometheusQuerySeries
	expires time.Time
	bytes   int
}

var dashboardRanges = struct {
	sync.Mutex
	entries map[dashboardRangeKey]dashboardRangeEntry
	bytes   int
	now     func() time.Time
}{entries: make(map[dashboardRangeKey]dashboardRangeEntry), now: time.Now}

// Only normal range reads can share immutable raw samples. Each caller still
// applies its own exact clipping, point budget, labels and coverage.
func queryDashboardRange(ctx context.Context, base, expression string, start, end, step int64) ([]prometheusQuerySeries, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if step <= 0 || end < start {
		return nil, model.ErrDashboardInvalid
	}
	last := end - (end-start)%step
	key := dashboardRangeKey{base: base, expression: expression, start: start, last: last, step: step}
	if strings.Contains(expression, "@ end()") {
		// The billing rate reads the exchange rate at the requested end,
		// even when that second is between two range evaluation points.
		key.endOverride = end
	}
	dashboardRanges.Lock()
	now := dashboardRanges.now()
	entry, ok := dashboardRanges.entries[key]
	dashboardRanges.Unlock()
	if now.Sub(time.Unix(last, 0)) < 10*time.Second {
		// Let two scrape periods settle before retaining the newest point.
		return queryPrometheus(ctx, base, expression, start, end, step, 0)
	}
	if ok && now.Before(entry.expires) {
		return entry.series, nil
	}
	series, err := queryPrometheus(ctx, base, expression, start, end, step, 0)
	if err != nil || ctx.Err() != nil || len(series) == 0 || len(series) > 2048 {
		return series, err
	}
	const maxBytes = 16 << 20
	retained := dashboardSeriesBytes(series) + len(base) + len(expression) + 128
	if retained > maxBytes {
		return series, nil
	}
	hasSamples := false
	for _, row := range series {
		if row.Metric["dashboard_ref"] == "" || row.Metric["cache_hit_coverage"] != "" {
			continue
		}
		for _, pair := range row.Values {
			if ts, _, valid := prometheusSample(pair, true); valid && ts >= start && ts <= last && (ts-start)%step == 0 {
				hasSamples = true
				break
			}
		}
		if hasSamples {
			break
		}
	}
	if !hasSamples || ctx.Err() != nil {
		return series, nil
	}
	dashboardRanges.Lock()
	defer dashboardRanges.Unlock()
	now = dashboardRanges.now()
	for k, v := range dashboardRanges.entries {
		if !now.Before(v.expires) || k == key {
			delete(dashboardRanges.entries, k)
			dashboardRanges.bytes -= v.bytes
		}
	}
	for len(dashboardRanges.entries) >= 32 || dashboardRanges.bytes+retained > maxBytes {
		var oldest dashboardRangeKey
		var expires time.Time
		for k, v := range dashboardRanges.entries {
			if expires.IsZero() || v.expires.Before(expires) {
				oldest, expires = k, v.expires
			}
		}
		dashboardRanges.bytes -= dashboardRanges.entries[oldest].bytes
		delete(dashboardRanges.entries, oldest)
	}
	dashboardRanges.entries[key] = dashboardRangeEntry{series: series, bytes: retained, expires: now.Add(20 * time.Second)}
	dashboardRanges.bytes += retained
	return series, nil
}

type dashboardHistoryRequest struct {
	base, expression string
	from, to, step   int64
	peakBatches      int
	rolling          bool
}

type dashboardHistoryEntry struct {
	request       dashboardHistoryRequest
	series        []prometheusQuerySeries
	snapshot      [3]int64
	err           error
	pending       bool
	checked, used time.Time
	bytes         int
}

var dashboardHistory = struct {
	sync.Mutex
	entries map[[32]byte]*dashboardHistoryEntry
	queue   [][32]byte
	running int
	worker  sync.WaitGroup
	bytes   int
	now     func() time.Time
}{entries: make(map[[32]byte]*dashboardHistoryEntry), now: time.Now}

var errDashboardHistoryPreparing = errors.New("monitoring history is being prepared")

// Historical reads keep their exact whole-window expressions. At most half
// the global HTTP slots may warm snapshots, leaving room for current data.
func queryDashboardHistory(ctx context.Context, base, expression string, query model.DashboardQuery, step int64, peakBatches int) ([]prometheusQuerySeries, [3]int64, bool, error) {
	if err := ctx.Err(); err != nil {
		return nil, [3]int64{}, false, err
	}
	dashboardHistory.Lock()
	defer dashboardHistory.Unlock()
	now := dashboardHistory.now()
	request := dashboardHistoryRequest{base: base, expression: expression, from: query.From, to: query.To, step: step, peakBatches: peakBatches}
	request.rolling = query.Rolling != nil && *query.Rolling
	keyFrom, keyTo := query.From, query.To
	if request.rolling {
		request.to = min(query.To, now.UnixMilli()) / 60000 * 60000
		request.from = request.to - (query.To - query.From)
		keyFrom, keyTo = 0, query.To-query.From
	}
	key := sha256.Sum256([]byte(fmt.Sprintf("%q/%q/%d/%d/%d/%t/%d", base, expression, keyFrom, keyTo, step, request.rolling, peakBatches)))
	entry := dashboardHistory.entries[key]
	if entry == nil {
		if len(dashboardHistory.entries) >= 128 {
			var oldest [32]byte
			var oldestEntry *dashboardHistoryEntry
			for candidate, value := range dashboardHistory.entries {
				if !value.pending && (oldestEntry == nil || value.used.Before(oldestEntry.used)) {
					oldest, oldestEntry = candidate, value
				}
			}
			if oldestEntry == nil {
				return nil, [3]int64{}, false, model.ErrDashboardQueryLimit
			}
			dashboardHistory.bytes -= oldestEntry.bytes
			delete(dashboardHistory.entries, oldest)
		}
		entry = &dashboardHistoryEntry{}
		dashboardHistory.entries[key] = entry
	}
	entry.used = now
	extended := request.to-request.from > (7 * 24 * time.Hour).Milliseconds()
	if entry.pending && request.rolling && request.to > entry.request.to {
		// A refresh that is still waiting its turn should use the latest
		// requested minute. An in-flight read keeps its immutable copy.
		entry.request = request
	}
	refresh := entry.checked.IsZero()
	if !refresh && entry.err != nil {
		refresh = now.Sub(entry.checked) >= 15*time.Second
	} else if !refresh && request.rolling {
		// Do not chase each minute immediately after a slow snapshot finishes.
		cooldown := 15 * time.Second
		if extended {
			cooldown = 3 * time.Minute
		}
		refresh = request.to > entry.snapshot[1] && now.Sub(entry.checked) >= cooldown
	} else if !refresh {
		refresh = now.Sub(entry.checked) >= 10*time.Minute
	}
	if refresh && !entry.pending {
		entry.request, entry.pending = request, true
		dashboardHistory.queue = append(dashboardHistory.queue, key)
		if dashboardHistory.running < cap(prometheusDashboardQueries.httpSlots)/2 {
			dashboardHistory.running++
			dashboardHistory.worker.Go(runDashboardHistory)
		}
	}
	// Keep the last successful snapshot through a transient refresh failure.
	// The original time, never a failed attempt's checked time, limits reuse.
	withinWindow := now.UnixMilli()-entry.snapshot[2] <= (11 * time.Minute).Milliseconds()
	if request.rolling {
		withinWindow = query.To-entry.snapshot[1] <= (2 * time.Minute).Milliseconds()
		if extended && entry.err == nil && !withinWindow && query.To >= entry.snapshot[1] && query.To-entry.snapshot[1] <= (10*time.Minute).Milliseconds() && len(entry.series) > 0 {
			// A month can take several minutes to refresh. Preserve the
			// original time and explicitly mark the older reading partial.
			return entry.series, entry.snapshot, true, nil
		}
	}
	if entry.snapshot[2] > 0 && query.To >= entry.snapshot[1] && withinWindow && (entry.err == nil || len(entry.series) > 0) {
		return entry.series, entry.snapshot, entry.err != nil, nil
	}
	if entry.pending || entry.err == nil {
		return nil, [3]int64{}, false, errDashboardHistoryPreparing
	}
	return nil, [3]int64{}, false, entry.err
}

func runDashboardHistory() {
	for {
		dashboardHistory.Lock()
		if len(dashboardHistory.queue) == 0 {
			dashboardHistory.running--
			dashboardHistory.Unlock()
			return
		}
		key := dashboardHistory.queue[0]
		dashboardHistory.queue = dashboardHistory.queue[1:]
		entry := dashboardHistory.entries[key]
		if dashboardHistory.now().Sub(entry.used) > time.Minute {
			dashboardHistory.bytes -= entry.bytes
			delete(dashboardHistory.entries, key)
			dashboardHistory.Unlock()
			continue
		}
		request := entry.request
		dashboardHistory.Unlock()
		// Only background workers get a longer query budget.
		timeout := 6 * time.Second
		if request.to-request.from > (7 * 24 * time.Hour).Milliseconds() {
			timeout = 15 * time.Second
		}
		ctx, cancel := context.WithTimeout(context.Background(), timeout+3*time.Second)
		var series []prometheusQuerySeries
		var err error
		if request.peakBatches > 0 {
			series, err = queryDashboardPeaks(ctx, request.base, request.expression, request.from, request.to, request.peakBatches)
		} else {
			start := int64(0)
			if request.step > 0 {
				start = request.from / (request.step * 1000) * request.step
			}
			series, err = queryPrometheusWithTimeout(ctx, request.base, request.expression, start, (request.to-1)/1000, request.step, 0, timeout)
		}
		cancel()
		retained := 0
		if err == nil {
			retained = dashboardSeriesBytes(series)
			if retained > 4<<20 || len(series) > 2048 {
				err = model.ErrDashboardQueryLimit
			}
		}
		dashboardHistory.Lock()
		for err == nil && dashboardHistory.bytes-entry.bytes+retained > 16<<20 {
			var oldest [32]byte
			var oldestEntry *dashboardHistoryEntry
			for candidate, value := range dashboardHistory.entries {
				if value != entry && !value.pending && (oldestEntry == nil || value.used.Before(oldestEntry.used)) {
					oldest, oldestEntry = candidate, value
				}
			}
			if oldestEntry == nil {
				err = model.ErrDashboardQueryLimit
				break
			}
			dashboardHistory.bytes -= oldestEntry.bytes
			delete(dashboardHistory.entries, oldest)
		}
		entry.checked, entry.pending, entry.err = dashboardHistory.now(), false, err
		if err == nil {
			dashboardHistory.bytes -= entry.bytes
			entry.series, entry.bytes = series, retained
			entry.snapshot = [3]int64{request.from, request.to, entry.checked.UnixMilli()}
			dashboardHistory.bytes += retained
		}
		dashboardHistory.Unlock()
	}
}

func prometheusSample(pair []common.RawMessage, signed bool) (int64, float64, bool) {
	if len(pair) != 2 {
		return 0, 0, false
	}
	var timestamp float64
	var text string
	if common.Unmarshal(pair[0], &timestamp) != nil || common.Unmarshal(pair[1], &text) != nil {
		return 0, 0, false
	}
	value, err := strconv.ParseFloat(text, 64)
	if err != nil || math.IsNaN(value) || math.IsInf(value, 0) || (!signed && value < 0) || math.IsNaN(timestamp) || math.IsInf(timestamp, 0) || timestamp < 0 || timestamp > float64(math.MaxInt64) {
		return 0, 0, false
	}
	return int64(timestamp), value, true
}

func setGlobalPoint(point *GlobalLivePoint, stat string, value float64) {
	switch stat {
	case "requests":
		point.Requests = &value
	case "success":
		point.SuccessCount = &value
	case "latency":
		point.LatencyMs = &value
	case "ttft":
		point.TtftMs = &value
	case "tps":
		point.Tps = &value
	case "p95":
		point.P95Ms = &value
	case "peak":
		point.Concurrency = &value
	case "samples":
		point.Samples = &value
	case "fetch_404":
		point.Fetch404 = &value
	case "limited":
		point.Limited = &value
	case "billing_busy":
		point.BillingBusy = &value
	}
}

func (point *GlobalLivePoint) completeCounts() {
	// A neutral event proves traffic, but is not a health sample.
	// Zero baselines alone must not fill a gap in monitoring.
	if point.Requests == nil && (point.Fetch404 != nil && *point.Fetch404 > 0 || point.Limited != nil && *point.Limited > 0) {
		point.Requests = new(float64)
	}
	// A reported completed-request count proves that this model was observed.
	// Success counters are created lazily; an absent success series then means 0.
	if point.Requests != nil && point.SuccessCount == nil {
		value := 0.0
		point.SuccessCount = &value
	}
}

func queryPrometheusDashboard(ctx context.Context, base string, end, seconds, step int64, modelName string, summaryOnly bool) (*GlobalLiveDashboard, error) {
	filter := ""
	if modelName != "" {
		filter = ",model=" + strconv.Quote(modelName)
	}
	timeout := 2 * time.Second
	if seconds > 86400 {
		timeout = 8 * time.Second
	}
	summary, err := queryPrometheusWithTimeout(ctx, base, prometheusDashboardExpression(seconds, filter, true, true), 0, end, 0, 0, timeout)
	if err != nil {
		return nil, err
	}
	result := &GlobalLiveDashboard{WindowStart: end - seconds, WindowEnd: end, StepSeconds: step,
		Series: []GlobalLivePoint{}, Totals: []GlobalLivePoint{}, Summary: []GlobalLivePoint{}, Total: GlobalLivePoint{Ts: end - seconds, Model: modelName},
		Monitoring: GlobalMonitoring{Scope: "global", Source: "prometheus", Approximate: true, ScrapeIntervalSeconds: 5, Coverage: MonitoringCoverage{State: "none", Nodes: []MonitoringNode{}, ResolutionSeconds: 5}}}
	models := map[string]*GlobalLivePoint{}
	for _, series := range summary {
		_, value, ok := prometheusSample(series.Value, false)
		if !ok {
			continue
		}
		switch series.Metric["stat"] {
		case "up":
			result.Monitoring.Coverage.Nodes = append(result.Monitoring.Coverage.Nodes, MonitoringNode{Node: series.Metric["node"], Up: value > 0})
			continue
		case "active":
			result.Active = &value
			continue
		}
		if series.Metric["scope"] == "total" {
			setGlobalPoint(&result.Total, series.Metric["stat"], value)
			continue
		}
		name := series.Metric["model"]
		if name == "" {
			continue
		}
		if models[name] == nil {
			models[name] = &GlobalLivePoint{Ts: result.WindowStart, Model: name}
		}
		setGlobalPoint(models[name], series.Metric["stat"], value)
	}
	result.Total.completeCounts()
	for _, point := range models {
		point.completeCounts()
		result.Summary = append(result.Summary, *point)
	}
	slices.SortFunc(result.Summary, func(a, b GlobalLivePoint) int {
		var left, right float64
		if a.Requests != nil {
			left = *a.Requests
		}
		if b.Requests != nil {
			right = *b.Requests
		}
		if left != right {
			if left > right {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Model, b.Model)
	})
	if len(result.Summary) > liveModelLimit {
		result.Summary = result.Summary[:liveModelLimit]
		result.ModelsTruncated = true
		result.Monitoring.ModelsTruncated = true
	}
	// The overview consumes model totals and the overall hourly series only.
	chartModels := result.Summary
	if summaryOnly {
		chartModels = nil
	}
	modelNames := make([]string, 0, len(chartModels))
	for _, point := range chartModels {
		modelNames = append(modelNames, regexp.QuoteMeta(point.Model))
	}
	// Totals always include all models; limit only the per-model chart payload.
	expression := prometheusDashboardExpression(step, filter, true, false)
	if len(modelNames) > 0 {
		expression += " or " + prometheusDashboardExpression(step, ",model=~"+strconv.Quote(strings.Join(modelNames, "|")), false, true)
	}
	tail := seconds % step
	rows, err := queryPrometheusWithTimeout(ctx, base, expression, result.WindowStart+step, end-tail, step, 0, timeout)
	if err != nil {
		return nil, err
	}
	// Query the unfinished hour separately. A full lookback at this point
	// would count part of the previous hour twice.
	if tail != 0 {
		partial, err := queryPrometheus(ctx, base, prometheusDashboardExpression(tail, filter, true, false), end, end, step, 0)
		if err != nil {
			return nil, err
		}
		rows = append(rows, partial...)
	}
	type pointKey struct {
		ts    int64
		model string
	}
	points := map[pointKey]*GlobalLivePoint{}
	// Explicit null buckets break chart lines across scrape gaps. Omitting a
	// timestamp would connect the observations on either side of the outage.
	for ts := result.WindowStart; ts < end; ts += step {
		points[pointKey{ts, ""}] = &GlobalLivePoint{Ts: ts}
		for _, point := range chartModels {
			points[pointKey{ts, point.Model}] = &GlobalLivePoint{Ts: ts, Model: point.Model}
		}
	}
	for _, series := range rows {
		for _, pair := range series.Values {
			ts, value, ok := prometheusSample(pair, false)
			if !ok {
				continue
			}
			if series.Metric["stat"] == "up" {
				if value > 0 {
					coverage := &result.Monitoring.Coverage
					if coverage.ObservedFrom == nil || ts < *coverage.ObservedFrom {
						v := ts
						coverage.ObservedFrom = &v
					}
					if coverage.ObservedUntil == nil || ts > *coverage.ObservedUntil {
						v := ts
						coverage.ObservedUntil = &v
					}
				}
				continue
			}
			if series.Metric["stat"] == "active" {
				continue
			}
			name := series.Metric["model"]
			if series.Metric["scope"] == "total" {
				name = ""
			}
			key := pointKey{ts - step, name}
			if tail != 0 && ts == end {
				key.ts = end - tail
			}
			if point := points[key]; point != nil {
				setGlobalPoint(point, series.Metric["stat"], value)
			}
		}
	}
	for key, point := range points {
		point.completeCounts()
		if key.model == "" {
			result.Totals = append(result.Totals, *point)
		} else {
			result.Series = append(result.Series, *point)
		}
	}
	sortPoints := func(a, b GlobalLivePoint) int {
		if a.Ts != b.Ts {
			if a.Ts < b.Ts {
				return -1
			}
			return 1
		}
		return strings.Compare(a.Model, b.Model)
	}
	slices.SortFunc(result.Series, sortPoints)
	slices.SortFunc(result.Totals, sortPoints)
	coverage := &result.Monitoring.Coverage
	up := 0
	for _, node := range coverage.Nodes {
		if node.Up {
			up++
		}
	}
	if up > 0 {
		coverage.State = "partial"
		if up == len(coverage.Nodes) {
			coverage.State = "complete"
		}
	}
	slices.SortFunc(coverage.Nodes, func(a, b MonitoringNode) int { return strings.Compare(a.Node, b.Node) })
	result.ObservedFrom = coverage.ObservedFrom
	return result, nil
}
