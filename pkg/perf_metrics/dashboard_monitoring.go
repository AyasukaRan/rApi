package perfmetrics

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"net/url"
	"os"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

// Monitoring reuses the existing private collector's history. Fixed expressions
// are independent of accounting, and clients cannot supply PromQL or endpoints.
func QueryDashboardCompleteData(ctx context.Context, query model.DashboardQuery, progress ...func(*model.DashboardQueryResult)) (*model.DashboardQueryResult, error) {
	if err := model.ValidateDashboardQuery(&query); err != nil {
		return nil, err
	}
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err()
	}
	_, monitoringConfigured := dashboardMonitoringSource()
	ordinary, monitoring := query, query
	ordinary.Queries, monitoring.Queries = nil, nil
	for _, target := range query.Queries {
		_, _, tokenMetric := model.DashboardRequestTokenMetric(target.Metric)
		useTokenHistogram := tokenMetric && monitoringConfigured && len(target.Filters.Users) == 0 && len(target.Filters.Groups) == 0 && target.GroupBy != "user" && target.GroupBy != "group"
		if strings.HasPrefix(target.Metric, "monitor_") || useTokenHistogram {
			monitoring.Queries = append(monitoring.Queries, target)
		} else {
			ordinary.Queries = append(ordinary.Queries, target)
		}
	}
	result := &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	var observed *model.DashboardQueryResult
	var workers sync.WaitGroup
	if len(monitoring.Queries) > 0 {
		workers.Go(func() { observed = queryDashboardMonitoring(ctx, monitoring, progress...) })
	}
	var err error
	if len(ordinary.Queries) > 0 {
		if err = ctx.Err(); err == nil {
			result, err = QueryDashboardFederatedData(ctx, ordinary)
			if err == nil && len(progress) > 0 {
				part := *result
				part.Series, part.Coverage = slices.Clone(result.Series), slices.Clone(result.Coverage)
				progress[0](&part)
			}
		}
	}
	workers.Wait()
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, ctx.Err()
	}
	if err != nil {
		if errors.Is(err, model.ErrDashboardQueryLimit) {
			return nil, err
		}
		// A failed source must not discard measurements already returned by
		// another source, including when the shared work deadline has expired.
		result = &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
		for _, target := range ordinary.Queries {
			if target.Hide {
				continue
			}
			result.Series = append(result.Series, model.DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []model.DashboardPoint{{Ts: query.To - 1}}})
			result.Coverage = append(result.Coverage, model.DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "unavailable", Status: "unavailable", Reason: "dashboard_source_unavailable", EffectiveIntervalMS: query.IntervalMS})
		}
	}
	if observed != nil {
		result.Series = append(result.Series, observed.Series...)
		result.Coverage = append(result.Coverage, observed.Coverage...)
	}
	points := 0
	for _, series := range result.Series {
		points += len(series.Points)
	}
	if points > 50000 || len(result.Series) > 2048 {
		return nil, model.ErrDashboardQueryLimit
	}
	return result, nil
}

func dashboardMonitoringSource() (string, bool) {
	base := strings.TrimRight(strings.TrimSpace(os.Getenv("PROMETHEUS_QUERY_URL")), "/")
	endpoint, err := url.Parse(base)
	configured := err == nil && endpoint.Host != "" && (endpoint.Scheme == "http" || endpoint.Scheme == "https") && endpoint.User == nil && endpoint.RawQuery == "" && endpoint.Fragment == ""
	return base, configured
}

func dashboardMonitoringSelector(filters model.DashboardFilters, host bool) string {
	selector := monitoredTargets
	if host {
		selector = `job="new_api_node_network",node!=""`
	}
	// Keep equivalent selectors byte-identical across dashboard refreshes.
	for _, selectorFilter := range []struct {
		label  string
		values []string
	}{{"node", filters.Nodes}, {"model", filters.Models}} {
		label, values := selectorFilter.label, selectorFilter.values
		if len(values) == 0 || (host && label != "node") {
			continue
		}
		escaped := make([]string, 0, len(values))
		for _, value := range values {
			escaped = append(escaped, regexp.QuoteMeta(value))
		}
		selector += "," + label + "=~" + strconv.Quote(strings.Join(escaped, "|"))
	}
	if !host && len(filters.Channels) > 0 {
		values := make([]string, 0, len(filters.Channels))
		for _, value := range filters.Channels {
			values = append(values, strconv.Itoa(value))
		}
		selector += ",channel=~" + strconv.Quote(strings.Join(values, "|"))
	}
	return selector
}

// Remote writers rename their scrape result to avoid colliding with the
// central scraper. Prefer the fresh local result (including a real zero)
// over a superseded remote slot. Older ranges still use direct scrapes.
func dashboardCollectorUp(selector string) string {
	return "(last_over_time(new_api_local_scrape_up{" + selector + "}[30s]) or on(node) up{" + selector + "})"
}

// During a handoff the stable scrape address can briefly alternate between
// processes. A return to the older one makes its lifetime count look like a
// large positive delta. Only combine samples from one process. For a mixed
// window prefer a clean pair of five-second scrapes at the end of the window,
// then the preceding pair. If neither exists leave a gap, never cap real peaks.
func dashboardProcessRate(series string, seconds int64) string {
	duration := strconv.FormatInt(max(1, seconds), 10) + "s"
	full := "rate(" + series + "[" + duration + "])"
	const identity = " on(job,instance,node,slot) "
	started := "process_start_time_seconds{" + monitoredTargets + "}"
	changed := "(changes(" + started + "[" + duration + "]) > 0)"
	stable := full + " unless" + identity + changed
	if seconds < 20 {
		return stable
	}
	// A long chart interval may straddle both a rollback and the move to
	// a different slot. Its last two scrapes alone no longer represent the
	// interval. Integrate only short same-process slices and weight them by
	// their duration. Bound each evaluation to at most 75 subquery steps.
	if seconds >= 60 {
		stride := max(int64(5), (seconds+374)/375*5)
		step := strconv.FormatInt(stride, 10)
		pairWindow := "[" + strconv.FormatInt(stride+5, 10) + "s]"
		part := "rate(" + series + pairWindow + ") unless" + identity + "(changes(" + started + pairWindow + ") > 0)"
		integrated := "sum_over_time((" + part + ")[" + duration + ":" + step + "s])*" + step + "/" + strconv.FormatInt(seconds, 10)
		return stable + " or ((" + integrated + ") and" + identity + changed + ")"
	}
	pair := func(offset string) string {
		window := "[10s]" + offset
		return "(irate(" + series + window + ") and" + identity + "(changes(" + started + window + ") == 0))"
	}
	return stable + " or ((" + pair("") + " or " + pair(" offset 10s") + ") and" + identity + changed + ")"
}

// A whole-window statistic is computed at the source, never by averaging chart
// percentiles, success ratios, or per-request token generation rates.
func dashboardMonitoringExpression(target model.DashboardTarget, window, rateWindow int64) (string, string) {
	metric := strings.TrimPrefix(target.Metric, "monitor_")
	group := target.GroupBy
	containerMetric := metric == "container_cpu_cores" || metric == "container_memory_working_set_bytes"
	hostOnly := containerMetric || metric == "active_requests" || metric == "collector_up" || metric == "cpu_steal_percent" || strings.HasPrefix(metric, "ledger_") || strings.HasPrefix(metric, "process_") || strings.HasPrefix(metric, "network_")
	if len(target.Filters.Users) > 0 || len(target.Filters.Groups) > 0 || group == "user" || group == "group" || (hostOnly && (len(target.Filters.Models) > 0 || len(target.Filters.Channels) > 0 || (group != "" && group != "node" && !(containerMetric && group == "container")))) {
		return "", ""
	}
	filters := target.Filters
	if containerMetric && len(filters.Nodes) == 0 {
		nodes, err := DashboardBusinessNodes()
		if err != nil {
			return "", ""
		}
		peers, err := dashboardObservationPeers()
		if err != nil {
			return "", ""
		}
		// Ledger ownership includes retired nodes so their history remains
		// searchable. Only the configured monitoring peers and this node
		// must report simultaneously for the current fleet total.
		if group == "" && len(peers) > 0 && common.NodeName != "" {
			nodes = nil
		}
		if common.NodeName != "" {
			nodes = append(nodes, common.NodeName)
		}
		for _, peer := range peers {
			nodes = append(nodes, peer.Node)
		}
		slices.Sort(nodes)
		filters.Nodes = slices.Compact(nodes)
		if len(filters.Nodes) == 0 {
			return "", ""
		}
	}
	selector := dashboardMonitoringSelector(filters, containerMetric || strings.HasPrefix(metric, "network_"))
	if containerMetric && group == "container" {
		group = "node,container"
	}
	if metric == "upstream_attempts_rate" || metric == "tasks_rate" {
		group = strings.Trim(group+",outcome", ",")
	}
	if metric == "cache_write_tps" {
		group = strings.Trim(group+",ttl", ",")
	}
	if metric == "collector_up" && group == "node" {
		group += ",slot"
	}
	sum := "sum"
	if group != "" {
		sum += " by (" + group + ")"
	}
	if containerMetric {
		// CPU is measured from two real cgroup samples by the host collector.
		// Re-scraping its textfile must not manufacture an initial zero rate.
		values := "(new_api_" + metric + "{" + selector + "} >= 0) and on(node,container_id) (new_api_container_present{" + selector + "} == 1)"
		expected := "max by (node)(new_api_container_expected_count{" + selector + "})"
		complete := "(max by (node)" + dashboardCollectorUp(selector) + " == 1) and (max by (node)(new_api_container_collection_success{" + selector + "}) == 1)"
		age := "(time()-max by (node)(new_api_container_collection_timestamp_seconds{" + selector + "}))"
		complete += " and (" + age + " >= 0) and (" + age + " <= 30) and (" + expected + " > 0)"
		complete += " and (max by (node)(new_api_container_observed_count{" + selector + "}) == " + expected + ")"
		complete += " and (count by (node)(new_api_container_present{" + selector + "} == 1) == " + expected + ")"
		complete += " and (count by (node)(" + values + ") == " + expected + ")"
		unit := "bytes"
		if metric == "container_cpu_cores" {
			unit = "cores"
			complete += " and (count by (node)((new_api_container_cpu_ready{" + selector + "} == 1) and on(node,container_id) (new_api_container_present{" + selector + "} == 1)) == " + expected + ")"
		}
		expression := sum + "((" + values + ") and on(node) (" + complete + "))"
		if group == "" {
			// All includes down scrape targets. Explicit selections must also
			// account for a node that has no matching collector series at all.
			nodes := strconv.Itoa(len(filters.Nodes))
			expression += " and on() (count(" + complete + ") == " + nodes + ")"
		}
		return expression, unit
	}
	if metric == "active_requests" {
		return sum + "(new_api_requests_active{" + selector + "})", "short"
	}
	if metric == "collector_up" {
		return strings.Replace(sum, "sum", "max", 1) + dashboardCollectorUp(selector), "short"
	}
	if metric == "process_resident_memory_bytes" || metric == "process_heap_bytes" {
		name := "process_resident_memory_bytes"
		if metric == "process_heap_bytes" {
			name = "go_memstats_heap_alloc_bytes"
		}
		return sum + "(" + name + "{" + selector + "})", "bytes"
	}
	// Query-rate cards show the latest sampled rate; interval throughput and
	// success/latency cards use the entire selected time window.
	if metric == "requests_rate" || metric == "upstream_attempts_rate" || metric == "tasks_rate" || metric == "process_cpu_cores" || strings.HasSuffix(metric, "_per_second") {
		window = rateWindow
	}
	duration := strconv.FormatInt(max(int64(1), window), 10) + "s"
	rate := func(name, extra string) string {
		series := name + "{" + selector + extra + "}"
		if strings.HasPrefix(name, "node_network_") {
			return sum + "(rate(" + series + "[" + duration + "]))"
		}
		return sum + "(" + dashboardProcessRate(series, window) + ")"
	}
	increase := func(name, extra string) string {
		return sum + "(increase(" + name + "{" + selector + extra + "}[" + duration + "]))"
	}
	if kind, statistic, tokenMetric := model.DashboardRequestTokenMetric(target.Metric); tokenMetric {
		extra := ",kind=" + strconv.Quote([]string{"input", "output", "cache_read", "cache_write"}[kind])
		count := increase("new_api_request_tokens_count", extra)
		if statistic == "mean" {
			return "(" + increase("new_api_request_tokens_sum", extra) + ")/(" + count + " > 0)", "count:tokens/request"
		}
		quantile := "0.95"
		if statistic == "p99" {
			quantile = "0.99"
		}
		histogramGroup := strings.Trim(group+",le", ",")
		return "histogram_quantile(" + quantile + ",sum by (" + histogramGroup + ")(increase(new_api_request_tokens_bucket{" + selector + extra + "}[" + duration + "]))) and (" + count + " > 0)", "count:tokens/request"
	}
	switch metric {
	case "ledger_queue_p95_ms", "ledger_transaction_p95_ms", "ledger_account_lock_p95_ms":
		// Combine the underlying observations before computing a percentile.
		// A node without any observations must not report an artificial zero.
		name := "new_api_" + strings.TrimSuffix(metric, "_p95_ms") + "_seconds"
		histogramGroup := strings.Trim(group+",le", ",")
		return "1000*histogram_quantile(0.95,sum by (" + histogramGroup + ")(increase(" + name + "_bucket{" + selector + "}[" + duration + "]))) and (" + increase(name+"_count", "") + " > 0)", "ms"
	case "cpu_steal_percent":
		total := increase("new_api_host_cpu_ticks_total", `,kind="total"`)
		stolen := increase("new_api_host_cpu_ticks_total", `,kind="steal"`)
		return "100*(" + stolen + ")/(" + total + " > 0)", "percent"
	case "requests_rate":
		return rate("new_api_requests_total", ""), "count:req/s"
	case "success_rate":
		success, total := increase("new_api_requests_total", `,outcome="success"`), increase("new_api_requests_total", `,outcome=~"success|failure"`)
		// Divide first so identical numerator and denominator yield exactly 100%.
		return "100*((" + success + " or (" + total + ")*0)/(" + total + " > 0))", "percent"
	case "latency_mean_ms", "ttft_mean_ms", "latency_p95_ms", "ttft_p95_ms":
		name := "new_api_request_duration_seconds"
		if strings.HasPrefix(metric, "ttft_") {
			name = "new_api_ttft_seconds"
		}
		count := increase(name+"_count", "")
		if strings.Contains(metric, "mean") {
			return "1000*(" + increase(name+"_sum", "") + ")/(" + count + " > 0)", "ms"
		}
		histogramGroup := strings.Trim(group+",le", ",")
		return "1000*histogram_quantile(0.95,sum by (" + histogramGroup + ")(increase(" + name + "_bucket{" + selector + "}[" + duration + "]))) and (" + count + " > 0)", "ms"
	case "input_tokens", "output_tokens":
		direction := strings.TrimSuffix(metric, "_tokens")
		return increase("new_api_tokens_total", ",direction="+strconv.Quote(direction)), "short"
	case "net_input_tps":
		// RecordCacheUsage already folds separately reported Anthropic cache
		// tokens into input. Subtract each read and disjoint write TTL once.
		// Clamp before grouping so an overlapping prefix on one model/instance
		// cannot offset another's input. Missing cache series leave input intact.
		input := `sum without(direction)(` + dashboardProcessRate(`new_api_tokens_total{`+selector+`,direction="input"}`, window) + `)`
		cache := `sum without(kind,ttl)(` + dashboardProcessRate(`new_api_cache_tokens_total{`+selector+`,kind=~"read|write"}`, window) + `)`
		return sum + "(clamp_min((" + input + " - " + cache + ") or " + input + ", 0))", "count:tok/s"
	case "input_tps", "output_tps", "net_output_tps":
		// Completion counters only contain generated tokens, never prompt cache.
		direction := strings.TrimSuffix(strings.TrimPrefix(metric, "net_"), "_tps")
		return rate("new_api_tokens_total", ",direction="+strconv.Quote(direction)), "count:tok/s"
	case "upstream_attempts_rate":
		return rate("new_api_upstream_attempts_total", ""), "count:req/s"
	case "tasks_rate":
		return rate("new_api_tasks_total", ""), "count:req/s"
	case "process_cpu_cores":
		return rate("process_cpu_seconds_total", ""), "cores"
	case "cache_read_tps", "cache_write_tps":
		kind := "read"
		if metric == "cache_write_tps" {
			kind = "write"
		}
		return rate("new_api_cache_tokens_total", ",kind="+strconv.Quote(kind)), "count:tok/s"
	case "cache_hit_percent":
		return "100*(" + rate("new_api_cache_tokens_total", `,kind="read"`) + ")/(" + rate("new_api_tokens_total", `,direction="input"`) + " > 0)", "percent"
	case "cache_hit_p95_percent", "cache_hit_p99_percent":
		quantile := "0.95"
		if metric == "cache_hit_p99_percent" {
			quantile = "0.99"
		}
		histogramGroup := strings.Trim(group+",le", ",")
		count := increase("new_api_request_cache_hit_ratio_count", "")
		return "100*histogram_quantile(" + quantile + ",sum by (" + histogramGroup + ")(increase(new_api_request_cache_hit_ratio_bucket{" + selector + "}[" + duration + "]))) and (" + count + " > 0)", "percent"
	case "network_receive_bytes_per_second", "network_transmit_bytes_per_second", "network_receive_bytes", "network_transmit_bytes":
		direction := "receive"
		if strings.Contains(metric, "transmit") {
			direction = "transmit"
		}
		name := "node_network_" + direction + "_bytes_total"
		if !strings.HasSuffix(metric, "_per_second") {
			return increase(name, ""), "bytes"
		}
		up := "max" + dashboardCollectorUp(selector)
		collector := "max(node_scrape_collector_success{" + selector + `,collector="netdev"})`
		if group != "" {
			up = "max by (" + group + ")" + dashboardCollectorUp(selector)
			collector = "max by (" + group + ")(node_scrape_collector_success{" + selector + `,collector="netdev"})`
		}
		return rate(name, "") + " and (" + up + " == 1) and (" + collector + " == 1)", "Bps"
	case "billed_cny", "billing_cny_per_minute":
		factor, unit := "", "currency:financial:¥"
		billed := "increase(new_api_billed_quota_total{" + selector + "}[" + duration + "])"
		adjustments := "increase(new_api_refunded_quota_total{" + selector + "}[" + duration + "])"
		if metric == "billing_cny_per_minute" {
			factor, unit = "*60", "suffix:¥/min"
			billed = "(" + dashboardProcessRate("new_api_billed_quota_total{"+selector+"}", window) + ")"
			adjustments = "(" + dashboardProcessRate("new_api_refunded_quota_total{"+selector+"}", window) + ")"
		}
		// Convert each instance with its own quota unit before adding it. The
		// authoritative home's display rate is used consistently across nodes.
		instanceGroup := "job,instance,node,slot"
		if group != "" && group != "node" {
			instanceGroup += "," + group
		}
		quotaUnits := "last_over_time(new_api_quota_per_usd{" + monitoredTargets + "}[" + duration + "])"
		rateCNY := `scalar(max(new_api_usd_to_cny{job="new_api_home",slot="main"} @ end() > 0) or max(new_api_usd_to_cny{job="new_api_home",slot="bridge"} @ end() > 0))`
		net := "sum by (" + instanceGroup + ")(" + billed + " - (" + adjustments + " or " + billed + "*0))"
		return sum + "((" + net + ") / on(job,instance,node,slot) group_left() (" + quotaUnits + " > 0)) * " + rateCNY + factor, unit
	}
	return "", ""
}

func isRequestCacheHitMetric(metric string) bool {
	return metric == "monitor_cache_hit_p95_percent" || metric == "monitor_cache_hit_p99_percent"
}

// Histograms cannot recover request ratios from older marginal token counters.
// Keep observed values, but disclose every participating legacy/restarted
// instance or dropped-sample window instead of calling that a complete total.
func dashboardCacheHitCoverageExpression(target model.DashboardTarget, window int64) string {
	duration := strconv.FormatInt(max(int64(1), window), 10) + "s"
	selector := dashboardMonitoringSelector(target.Filters, false)
	collectorSelector := dashboardMonitoringSelector(model.DashboardFilters{Nodes: target.Filters.Nodes}, false)
	tokens := "new_api_request_tokens_count{" + selector + `,kind="input"}`
	// A new label may first be scraped with count=1 and then stay quiet. Its
	// increase is zero; without an earlier baseline the first request is unknown.
	baselineMissing := "((last_over_time(" + tokens + "[" + duration + "]) > 0) unless last_over_time(" + tokens + "[20s] offset " + duration + "))"
	participants := "((increase(" + tokens + "[" + duration + "]) > 0) or " + baselineMissing + ")"
	cutoff := "(time()-" + strconv.FormatInt(max(int64(1), window), 10) + ")"
	started := "max_over_time(new_api_request_cache_hit_collector_started_seconds{" + collectorSelector + "}[" + duration + "])"
	ready := "((" + started + " > 0) <= " + cutoff + ")"
	missing := "((" + participants + " unless on(job,instance,node,slot) " + ready + ") or " + baselineMissing + ")"
	dropped := "(" + participants + " and on(job,instance,node,slot) (max_over_time(new_api_request_cache_hit_last_drop_seconds{" + collectorSelector + "}[" + duration + "]) >= " + cutoff + "))"
	aggregate := "count"
	if target.GroupBy != "" {
		aggregate += " by (" + target.GroupBy + ")"
	}
	return aggregate + "(" + missing + " or " + dropped + ") > 0"
}

type dashboardMonitoringTarget struct {
	target   model.DashboardTarget
	coverage model.DashboardCoverage
	batch    int
}
type dashboardMonitoringRead struct {
	instant     bool
	fine        bool
	history     bool
	stale       bool
	snapshot    [3]int64
	expressions []string
	series      []prometheusQuerySeries
	err         error
}

// Reserve part of the shared dashboard deadline for converting and fitting
// completed series. No further network work is allowed to use this reserve.
const dashboardRenderReserve = 250 * time.Millisecond

func queryDashboardMonitoring(ctx context.Context, query model.DashboardQuery, progress ...func(*model.DashboardQueryResult)) *model.DashboardQueryResult {
	result := &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	base, configured := dashboardMonitoringSource()
	// Bound range batches so one costly expression cannot discard every chart.
	// Reserve point budget for multiple node/model series and native data.
	seconds := (query.To - query.From + 999) / 1000
	pointsPerSeries := max(int64(60), int64(12000/max(1, len(query.Queries))))
	step := max(int64(5), (query.IntervalMS+999)/1000, (seconds+pointsPerSeries-1)/pointsPerSeries)
	pending := map[string]dashboardMonitoringTarget{}
	reads := []dashboardMonitoringRead{{instant: true}}
	rangeBatch := 0
	fineBatches := 0
	historical := seconds > 24*3600 && query.CalendarDayTimezone == ""
	parallel, batchSize := 2, 8
	if historical {
		batchSize = 2
	} else if seconds >= 4*3600 {
		// Long histogram expressions can exceed the per-read timeout when
		// grouped together. Divide the work without changing the sample grid.
		parallel, batchSize = min(4, cap(prometheusDashboardQueries.httpSlots)), 2
	}
	for i, target := range query.Queries {
		if target.Hide {
			continue
		}
		window := max(int64(20), step)
		if target.Instant {
			window = seconds
		}
		expression, unit := dashboardMonitoringExpression(target, window, max(int64(20), step))
		coverage := model.DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "prometheus", Status: "ok", Reason: "prometheus_sampled", EffectiveIntervalMS: step * 1000, Unit: unit}
		if isRequestCacheHitMetric(target.Metric) {
			coverage.Reason = "monitoring_cache_hit_distribution"
		}
		fine := !target.Instant && target.Metric == "monitor_active_requests"
		currentValue := target.Metric == "monitor_active_requests" || target.Metric == "monitor_requests_rate" || target.Metric == "monitor_upstream_attempts_rate" || target.Metric == "monitor_tasks_rate" || target.Metric == "monitor_collector_up" || strings.HasPrefix(target.Metric, "monitor_process_") || strings.HasPrefix(target.Metric, "monitor_container_") || strings.HasSuffix(target.Metric, "_per_second")
		history := historical && !fine && (!target.Instant || !currentValue)
		if fine {
			coverage.Reason = "monitoring_peak_envelope"
		}
		reason := ""
		if expression == "" {
			reason = "monitoring_dimensions_unavailable"
		} else if !configured {
			reason = "monitoring_source_unavailable"
		}
		if reason != "" {
			coverage.Status, coverage.Reason = "unavailable", reason
			result.Coverage = append(result.Coverage, coverage)
			result.Series = append(result.Series, model.DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []model.DashboardPoint{{Ts: query.To - 1}}})
			continue
		}
		key := fmt.Sprintf("q%d", i)
		batch := 0
		if fine {
			batch = len(reads)
			reads = append(reads, dashboardMonitoringRead{fine: true, history: historical})
			fineBatches++
		} else if history && target.Instant {
			batch = len(reads)
			reads = append(reads, dashboardMonitoringRead{instant: true, history: true})
		} else if history && strings.Contains(expression, "histogram_quantile(") {
			batch = len(reads)
			reads = append(reads, dashboardMonitoringRead{history: true})
		} else if !target.Instant {
			if rangeBatch == 0 || len(reads[rangeBatch].expressions) >= batchSize {
				rangeBatch = len(reads)
				reads = append(reads, dashboardMonitoringRead{history: history})
			}
			batch = rangeBatch
		}
		pending[key] = dashboardMonitoringTarget{target, coverage, batch}
		expression = fmt.Sprintf(`label_replace((%s),"dashboard_ref","%s","__name__",".*")`, expression, key)
		if isRequestCacheHitMetric(target.Metric) {
			incomplete := dashboardCacheHitCoverageExpression(target, window)
			expression += fmt.Sprintf(` or label_replace(label_replace((%s),"cache_hit_coverage","partial","__name__",".*"),"dashboard_ref","%s","__name__",".*")`, incomplete, key)
		}
		reads[batch].expressions = append(reads[batch].expressions, expression)
	}
	jobs := make(chan int, len(reads))
	for batch, read := range reads {
		if len(read.expressions) > 0 {
			jobs <- batch
		}
	}
	close(jobs)
	jobCount := len(jobs)
	completed := make(chan int, jobCount)
	readCtx := ctx
	if deadline, ok := ctx.Deadline(); ok {
		reserve := min(dashboardRenderReserve, max(0, time.Until(deadline)/10))
		var cancel context.CancelFunc
		readCtx, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}
	var workers sync.WaitGroup
	for range min(parallel, len(jobs)) {
		workers.Go(func() {
			for batch := range jobs {
				if err := readCtx.Err(); err != nil {
					reads[batch].err = err
					completed <- batch
					continue
				}
				start, interval := (query.From/(step*1000))*step, step
				peaks := 0
				if reads[batch].instant || reads[batch].fine {
					start, interval = 0, 0
				}
				if reads[batch].fine {
					peaks = fineBatches
				}
				expression := strings.Join(reads[batch].expressions, " or ")
				switch {
				case reads[batch].history:
					reads[batch].series, reads[batch].snapshot, reads[batch].stale, reads[batch].err = queryDashboardHistory(readCtx, base, expression, query, interval, peaks)
				case reads[batch].fine:
					reads[batch].series, reads[batch].err = queryDashboardPeaks(readCtx, base, expression, query.From, query.To, peaks)
				case interval > 0 && query.To-query.From >= (4*time.Hour).Milliseconds():
					reads[batch].series, reads[batch].err = queryDashboardRange(readCtx, base, expression, start, (query.To-1)/1000, interval)
				default:
					reads[batch].series, reads[batch].err = queryPrometheus(readCtx, base, expression, start, (query.To-1)/1000, interval, 0)
				}
				completed <- batch
			}
		})
	}
	for range jobCount {
		batch := <-completed
		if len(progress) == 0 || readCtx.Err() != nil {
			continue
		}
		finished := make([]dashboardMonitoringRead, len(reads))
		finished[batch] = reads[batch]
		targets := map[string]dashboardMonitoringTarget{}
		for key, item := range pending {
			if item.batch == batch {
				targets[key] = item
			}
		}
		progress[0](renderDashboardMonitoring(ctx, query, step, targets, finished))
	}
	workers.Wait()
	complete := renderDashboardMonitoring(ctx, query, step, pending, reads)
	result.Series = append(result.Series, complete.Series...)
	result.Coverage = append(result.Coverage, complete.Coverage...)
	return result
}

// Preserve the actual five-second samples, including gaps, across long
// selections. Each bounded subquery is shaped and discarded before the next
// response arrives. The total display budget is shared by all slices.
func queryDashboardPeaks(ctx context.Context, base, expression string, from, to int64, batches int) ([]prometheusQuerySeries, error) {
	const span = int64(3 * 24 * time.Hour / time.Millisecond)
	parts := int((to - from + span - 1) / span)
	if parts < 1 || batches < 1 || parts*batches > 8000 {
		return nil, model.ErrDashboardQueryLimit
	}
	pointLimit := 1_100_000 / batches
	var result []prometheusQuerySeries
	for left := from; left < to; left += span {
		right := min(to, left+span)
		start := (left + 4999) / 5000 * 5
		if start*1000 >= right {
			continue
		}
		count := ((right-1)/1000-start)/5 + 1
		// An instant subquery avoids the 11,000-point range query limit.
		subquery := fmt.Sprintf("(%s)[%ds:5s]", expression, (right-left+999)/1000+5)
		rows, err := queryPrometheus(ctx, base, subquery, 0, (right-1)/1000, 0, pointLimit)
		if err != nil {
			return nil, err
		}
		if count*int64(len(rows)) > int64(pointLimit) {
			return nil, model.ErrDashboardQueryLimit
		}
		budget := 8000 / max(1, batches*parts*len(rows))
		for _, row := range rows {
			points := make([]model.DashboardPoint, count)
			for j := range points {
				if j%4096 == 0 && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				points[j].Ts = (start + int64(j)*5) * 1000
			}
			for j, pair := range row.Values {
				if j%4096 == 0 && ctx.Err() != nil {
					return nil, ctx.Err()
				}
				ts, value, ok := prometheusSample(pair, false)
				index := (ts - start) / 5
				if ok && ts >= start && (ts-start)%5 == 0 && index < count {
					points[index].Value = &value
				}
			}
			i := slices.IndexFunc(result, func(existing prometheusQuerySeries) bool {
				return maps.Equal(existing.Metric, row.Metric)
			})
			if i < 0 {
				if len(result) >= 64 {
					return nil, model.ErrDashboardQueryLimit
				}
				// The fast decoder borrows strings from the large response.
				labels := make(map[string]string, len(row.Metric))
				for key, value := range row.Metric {
					labels[strings.Clone(key)] = strings.Clone(value)
				}
				i = len(result)
				result = append(result, prometheusQuerySeries{Metric: labels})
			}
			prior := result[i].Points
			remaining := budget
			if n := len(prior); n > 0 {
				next := prior[n-1].Ts + 5000
				if next > points[0].Ts {
					return nil, ErrGlobalMonitoringUnavailable
				}
				if next < points[0].Ts {
					// A node missing for a whole slice must not be connected
					// to the next sample as if it had reported continuously.
					prior = append(prior, model.DashboardPoint{Ts: next})
					remaining--
				}
			}
			shaped, err := dashboardMonitoringShape(ctx, points, remaining)
			if parts > 1 && errors.Is(err, model.ErrDashboardQueryLimit) {
				shaped, err = dashboardFragmentedPeaks(ctx, points, remaining)
				result[i].fragmented = true
			}
			if err != nil {
				return nil, err
			}
			result[i].Points = append(prior, shaped...)
		}
	}
	return result, nil
}

// Preserve the beginning and end of a flat window at their sampled times.
func dashboardWindowExtrema(points []model.DashboardPoint, left, right int) (int, int) {
	low, high := -1, -1
	for i := left; i < right; i++ {
		if points[i].Value == nil {
			continue
		}
		if low < 0 || *points[i].Value < *points[low].Value {
			low = i
		}
		if high < 0 || *points[i].Value >= *points[high].Value {
			high = i
		}
	}
	return low, high
}

// A retired or intermittent collector can have more gap edges than the
// entire chart budget. Keep measured highs and lows in each time slice,
// with an actual missing sample wherever a line would bridge an outage.
func dashboardFragmentedPeaks(ctx context.Context, points []model.DashboardPoint, budget int) ([]model.DashboardPoint, error) {
	if len(points) <= budget {
		return points, ctx.Err()
	}
	// Two endpoints, two extrema per bucket, plus at most one gap per pair.
	buckets := (budget - 3) / 4
	if buckets < 1 {
		return nil, model.ErrDashboardQueryLimit
	}
	indices := make([]int, 1, 2+2*buckets)
	for bucket := range buckets {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		left := 1 + bucket*(len(points)-2)/buckets
		right := 1 + (bucket+1)*(len(points)-2)/buckets
		low, high := dashboardWindowExtrema(points, left, right)
		if low >= 0 {
			indices = append(indices, min(low, high))
			if low != high {
				indices = append(indices, max(low, high))
			}
		}
	}
	indices = append(indices, len(points)-1)
	result := make([]model.DashboardPoint, 0, budget)
	for i, index := range indices {
		if i > 0 && points[indices[i-1]].Value != nil && points[index].Value != nil {
			for _, between := range points[indices[i-1]+1 : index] {
				if between.Value == nil {
					result = append(result, between)
					break
				}
			}
		}
		result = append(result, points[index])
	}
	return result, nil
}

// Every partial publication and the final snapshot share the same conversion.
// The original complete query fixes sampling windows before any work is started.
func renderDashboardMonitoring(ctx context.Context, query model.DashboardQuery, step int64, pending map[string]dashboardMonitoringTarget, reads []dashboardMonitoringRead) *model.DashboardQueryResult {
	// A late decode or delayed worker can still exhaust the read deadline.
	// Give measurements already in memory one bounded pass, never new I/O.
	// Explicit cancellation (for example, closing the dashboard) still wins.
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) < dashboardRenderReserve && ctx.Err() != context.Canceled {
		parent := ctx
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(context.WithoutCancel(parent), dashboardRenderReserve)
		defer cancel()
		stop := context.AfterFunc(parent, func() {
			if parent.Err() == context.Canceled {
				cancel()
			}
		})
		defer stop()
	}
	result := &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	seconds := (query.To - query.From + 999) / 1000
	// Dense selections retain each display bucket's extrema and missing-data
	// breaks. This does not change any rate, mean, or percentile calculation.
	rangeSeries, instantSeries := 0, 0
	fineSeries, finePoints := 0, 0
	for batch, read := range reads {
		if read.err != nil {
			continue
		}
		if read.instant {
			instantSeries += len(read.series)
			continue
		}
		for _, row := range read.series {
			if row.Metric["cache_hit_coverage"] != "" {
				continue
			}
			if item, ok := pending[row.Metric["dashboard_ref"]]; ok && item.batch == batch {
				if read.fine {
					fineSeries++
					finePoints += len(row.Points)
				} else {
					rangeSeries++
				}
			}
		}
	}
	if rangeSeries+fineSeries > 2048 {
		for batch := range reads {
			if !reads[batch].instant {
				reads[batch].series, reads[batch].err = nil, model.ErrDashboardQueryLimit
			}
		}
		rangeSeries, finePoints = 0, 0
	}
	maxSamples := seconds/step + 2
	pointBudget := max(1, 35_000-finePoints-instantSeries-len(pending))
	seriesBudget := min(10_000, max(1, pointBudget/max(1, rangeSeries)))
	displayStep := step * max(int64(1), (maxSamples+int64(seriesBudget)-1)/int64(seriesBudget))
	limited := map[string]bool{}
	incompleteCacheHit := map[string]bool{}
	observed := map[string][2]int64{}
	// An intermittent series may require more than its equal share just to
	// preserve the gaps. Hold at most one display budget of such candidates.
	type fragmentedSeries struct {
		key    string
		series model.DashboardSeries
	}
	var fragmented []fragmentedSeries
	fragmentedPoints := 0
	appendSeries := func(key string, series model.DashboardSeries) {
		first, last := 0, len(series.Points)-1
		for first <= last && series.Points[first].Value == nil {
			first++
		}
		if first > last {
			return
		}
		for series.Points[last].Value == nil {
			last--
		}
		bounds, exists := observed[key]
		if !exists || series.Points[first].Ts < bounds[0] {
			bounds[0] = series.Points[first].Ts
		}
		bounds[1] = max(bounds[1], series.Points[last].Ts)
		observed[key] = bounds
		result.Series = append(result.Series, series)
	}
	start := ((query.From + step*1000 - 1) / (step * 1000)) * step
	gridCount := max(int64(0), (query.To-start*1000+step*1000-1)/(step*1000))
	for batch, read := range reads {
		if read.err != nil {
			continue
		}
	rows:
		for _, row := range read.series {
			key := row.Metric["dashboard_ref"]
			item, ok := pending[key]
			if !ok || item.batch != batch {
				continue
			}
			if ctx.Err() != nil {
				limited[key] = true
				continue
			}
			if isRequestCacheHitMetric(item.target.Metric) && row.Metric["cache_hit_coverage"] == "partial" {
				values := row.Values
				if read.instant {
					values = [][]common.RawMessage{row.Value}
				}
				for _, pair := range values {
					ts, value, valid := prometheusSample(pair, false)
					if valid && value > 0 && ts*1000 >= query.From && ts*1000 < query.To {
						incompleteCacheHit[key] = true
						break
					}
				}
				continue
			}
			series := model.DashboardSeries{RefID: item.target.RefID, Metric: item.target.Metric, Labels: map[string]string{}, Points: []model.DashboardPoint{}}
			for _, label := range []string{item.target.GroupBy, "outcome", "ttl", "slot"} {
				if value := row.Metric[label]; label != "" && value != "" && len(value) <= 256 {
					series.Labels[label] = value
				}
			}
			if item.target.GroupBy == "container" {
				if node := row.Metric["node"]; node != "" && len(node) <= 128 {
					series.Labels["node"] = node
				}
			}
			if read.fine {
				series.Points = row.Points
				if row.fragmented {
					limited[key] = true
				}
				if read.history {
					// Rolling entries keep their measured timestamps. Clip an
					// older snapshot to the actual request without shifting it.
					first := sort.Search(len(row.Points), func(i int) bool { return row.Points[i].Ts >= query.From })
					last := sort.Search(len(row.Points), func(i int) bool { return row.Points[i].Ts >= query.To })
					series.Points = row.Points[first:last]
				}
				appendSeries(key, series)
				continue
			}
			values := row.Values
			if read.instant {
				values = [][]common.RawMessage{row.Value}
			} else {
				series.Points = make([]model.DashboardPoint, gridCount)
				for i := range series.Points {
					series.Points[i].Ts = (start + int64(i)*step) * 1000
				}
			}
			found := false
			for i, pair := range values {
				if i%4096 == 0 && ctx.Err() != nil {
					limited[key] = true
					continue rows
				}
				ts, value, ok := prometheusSample(pair, item.target.Metric == "monitor_billed_cny" || item.target.Metric == "monitor_billing_cny_per_minute")
				if !ok {
					continue
				}
				at := ts * 1000
				if read.instant {
					at = query.To - 1
					if read.snapshot[1] > 0 {
						at = read.snapshot[1] - 1
					}
				}
				if at < query.From || at >= query.To {
					continue
				}
				if read.instant {
					series.Points = append(series.Points, model.DashboardPoint{Ts: at, Value: &value})
				} else {
					index := (ts - start) / step
					if index < 0 || index >= int64(len(series.Points)) || (ts-start)%step != 0 {
						continue
					}
					series.Points[index].Value = &value
				}
				found = true
			}
			if !found {
				continue
			}
			if !read.instant && len(series.Points) > seriesBudget {
				shape := dashboardMonitoringShape
				if item.target.Metric == "monitor_success_rate" {
					shape = dashboardSuccessRateShape
				}
				points, err := shape(ctx, series.Points, seriesBudget)
				if err != nil {
					if errors.Is(err, model.ErrDashboardQueryLimit) && len(series.Points) <= 10_000 && fragmentedPoints+len(series.Points) <= pointBudget {
						fragmented = append(fragmented, fragmentedSeries{key, series})
						fragmentedPoints += len(series.Points)
					} else {
						limited[key] = true
					}
					continue
				}
				series.Points = points
			}
			if !read.instant {
				pointBudget -= len(series.Points)
			}
			appendSeries(key, series)
		}
	}
	// Spend only unused points. Never join gaps or discard a healthy node
	// merely because another node with the same RefID could not fit.
	for _, candidate := range fragmented {
		if len(candidate.series.Points) > pointBudget {
			limited[candidate.key] = true
			continue
		}
		pointBudget -= len(candidate.series.Points)
		appendSeries(candidate.key, candidate.series)
	}
	keys := make([]string, 0, len(pending))
	for key := range pending {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		item := pending[key]
		coverage := item.coverage
		read := reads[item.batch]
		if read.snapshot[2] > 0 {
			coverage.SnapshotFrom, coverage.SnapshotTo, coverage.SnapshotComputedAt = read.snapshot[0], read.snapshot[1], read.snapshot[2]
			coverage.Reason = "monitoring_history_snapshot"
			if read.stale {
				coverage.Status = "partial"
			}
		}
		bounds, found := observed[key]
		if !item.target.Instant && bounds[1] > bounds[0] {
			coverage.ObservedFrom, coverage.ObservedUntil = bounds[0], bounds[1]
		}
		if reads[item.batch].fine {
			coverage.EffectiveIntervalMS = 5000
		} else if !item.target.Instant {
			coverage.EffectiveIntervalMS = displayStep * 1000
		}
		if !found {
			coverage.Status, coverage.Reason = "partial", "monitoring_no_samples"
			if reads[item.batch].err != nil || limited[key] {
				coverage.Status, coverage.Reason = "unavailable", "monitoring_source_unavailable"
				if errors.Is(read.err, errDashboardHistoryPreparing) {
					coverage.Reason = "monitoring_history_preparing"
				}
			}
			result.Series = append(result.Series, model.DashboardSeries{RefID: item.target.RefID, Metric: item.target.Metric, Labels: map[string]string{}, Points: []model.DashboardPoint{{Ts: query.To - 1}}})
		} else if limited[key] || !item.target.Instant && (bounds[0] > query.From+coverage.EffectiveIntervalMS*2 || bounds[1] < query.To-coverage.EffectiveIntervalMS*2) {
			coverage.Status, coverage.Reason = "partial", "monitoring_partial_range"
		}
		if found && incompleteCacheHit[key] {
			coverage.Status, coverage.Reason = "partial", "monitoring_cache_hit_partial"
		}
		result.Coverage = append(result.Coverage, coverage)
	}
	return result
}

// Keep hover targets on long, flat success-rate lines. The input is the
// regular Prometheus grid including nulls. Reserve turns and gaps first,
// then spend the remaining budget on measured points at a fixed cadence.
func dashboardSuccessRateShape(ctx context.Context, points []model.DashboardPoint, budget int) ([]model.DashboardPoint, error) {
	turns, err := dashboardMonitoringShape(ctx, points, budget)
	if err != nil || len(turns) >= budget || len(points) <= budget {
		return turns, err
	}
	spare := budget - len(turns)
	stride := (len(points) - 1 + spare) / (spare + 1)
	interval := (points[1].Ts - points[0].Ts) * int64(stride)
	if interval <= 0 {
		return turns, nil
	}
	result := make([]model.DashboardPoint, 0, budget)
	for _, point := range points {
		if len(turns) != 0 && turns[0].Ts == point.Ts {
			result = append(result, point)
			turns = turns[1:]
		} else if spare > 0 && point.Value != nil && point.Ts%interval == 0 {
			result = append(result, point)
			spare--
		}
	}
	return result, ctx.Err()
}

// Simplify only when necessary: retain turns and gap boundaries first, then
// remove the least significant bends without moving a surviving timestamp.
func dashboardMonitoringShape(ctx context.Context, points []model.DashboardPoint, budget int) ([]model.DashboardPoint, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(points) <= budget {
		return points, nil
	}
	if budget < 1 {
		return nil, model.ErrDashboardQueryLimit
	}
	protected := make([]bool, len(points))
	low, high := -1, -1
	for i, point := range points {
		if i%4096 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if point.Value == nil {
			if low >= 0 {
				protected[low], protected[high] = true, true
			}
			low, high = -1, -1
			continue
		}
		if low < 0 || *point.Value < *points[low].Value {
			low = i
		}
		if high < 0 || *point.Value > *points[high].Value {
			high = i
		}
	}
	if low >= 0 {
		protected[low], protected[high] = true, true
	}
	// A single busy period must not use up every point. Reserve the ends
	// of each gap and enough real local extrema to cover the whole grid,
	// then let the bend ranking spend the remaining budget on sharp peaks.
	if len(points) > 2*budget {
		fixed := 0
		for i, point := range points {
			if i == 0 || i == len(points)-1 ||
				(point.Value == nil) != (points[i-1].Value == nil) ||
				(point.Value == nil) != (points[i+1].Value == nil) {
				protected[i] = true
			}
			if protected[i] {
				fixed++
			}
		}
		// At most two extrema per window. One quarter of the discretionary
		// slots stays available to distinguish multiple peaks in a window.
		windows := (budget - fixed) * 3 / 8
		for window := range windows {
			left := window * len(points) / windows
			right := (window + 1) * len(points) / windows
			low, high := dashboardWindowExtrema(points, left, right)
			if low >= 0 {
				protected[low], protected[high] = true, true
			}
		}
	}
	turns := make([]model.DashboardPoint, 0, min(len(points), budget))
	mandatory := make([]bool, 0, min(len(points), budget))
	for i, point := range points {
		if i%4096 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		keep := protected[i] || i == 0 || i == len(points)-1
		if !keep {
			previous, next := points[i-1].Value, points[i+1].Value
			if point.Value == nil {
				keep = previous != nil || next != nil
			} else if previous == nil || next == nil {
				keep = true
			} else {
				width := points[i+1].Ts - points[i-1].Ts
				keep = width <= 0
				if width > 0 {
					fraction := float64(point.Ts-points[i-1].Ts) / float64(width)
					keep = *point.Value != (1-fraction)*(*previous)+fraction*(*next)
				}
			}
		}
		if keep {
			turns = append(turns, point)
			mandatory = append(mandatory, protected[i])
		}
	}
	if len(turns) <= budget {
		return turns, nil
	}
	queue := dashboardShapeHeap{
		points: turns, previous: make([]int, len(turns)), next: make([]int, len(turns)),
		positions: make([]int, len(turns)), scores: make([]float64, len(turns)),
	}
	for i := range turns {
		if i%4096 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		queue.previous[i], queue.next[i], queue.positions[i] = i-1, i+1, -1
		if !mandatory[i] && i > 0 && i+1 < len(turns) && turns[i-1].Value != nil && turns[i].Value != nil && turns[i+1].Value != nil {
			queue.positions[i] = len(queue.indices)
			queue.indices = append(queue.indices, i)
			queue.scores[i] = queue.significance(i)
		}
	}
	queue.next[len(turns)-1] = -1
	if len(turns)-queue.Len() > budget {
		return nil, model.ErrDashboardQueryLimit
	}
	heap.Init(&queue)
	remaining := len(turns)
	for remaining > budget {
		if remaining%4096 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		index := heap.Pop(&queue).(int)
		previous, next := queue.previous[index], queue.next[index]
		queue.next[previous], queue.previous[next] = next, previous
		for _, neighbor := range []int{previous, next} {
			if queue.positions[neighbor] >= 0 {
				queue.scores[neighbor] = queue.significance(neighbor)
				heap.Fix(&queue, queue.positions[neighbor])
			}
		}
		remaining--
	}
	result := make([]model.DashboardPoint, 0, remaining)
	for i := 0; i >= 0; i = queue.next[i] {
		result = append(result, turns[i])
	}
	return result, ctx.Err()
}

type dashboardShapeHeap struct {
	points                             []model.DashboardPoint
	previous, next, positions, indices []int
	scores                             []float64
}

func (queue dashboardShapeHeap) Len() int { return len(queue.indices) }
func (queue dashboardShapeHeap) Less(i, j int) bool {
	left, right := queue.indices[i], queue.indices[j]
	if queue.scores[left] == queue.scores[right] {
		return left < right
	}
	return queue.scores[left] < queue.scores[right]
}
func (queue dashboardShapeHeap) Swap(i, j int) {
	queue.indices[i], queue.indices[j] = queue.indices[j], queue.indices[i]
	queue.positions[queue.indices[i]], queue.positions[queue.indices[j]] = i, j
}
func (queue *dashboardShapeHeap) Push(value any) {
	index := value.(int)
	queue.positions[index] = len(queue.indices)
	queue.indices = append(queue.indices, index)
}
func (queue *dashboardShapeHeap) Pop() any {
	last := len(queue.indices) - 1
	index := queue.indices[last]
	queue.indices = queue.indices[:last]
	queue.positions[index] = -1
	return index
}
func (queue dashboardShapeHeap) significance(index int) float64 {
	previous, point, next := queue.points[queue.previous[index]], queue.points[index], queue.points[queue.next[index]]
	width := next.Ts - previous.Ts
	if width <= 0 {
		return math.MaxFloat64
	}
	fraction := float64(point.Ts-previous.Ts) / float64(width)
	value := math.Abs(*point.Value - ((1-fraction)*(*previous.Value) + fraction*(*next.Value)))
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return math.MaxFloat64
	}
	return value
}
