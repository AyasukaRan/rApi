package perfmetrics

import (
	"cmp"
	"context"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/perf_metrics_setting"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/go-redis/redis/v8"
)

var hotBuckets sync.Map

// Recording only waits for the in-memory batch handoff, never SQL.
var metricsMu sync.RWMutex

// Queries and flushes share a gate so SQL and memory are counted exactly once.
var metricsFlushMu sync.RWMutex

// seriesSchema is a stable client cache/schema marker. Do not change it when
// hiding fields or making response-only privacy hardening changes.
const seriesSchema = "dbcd0a3c01b55203"

// MaxRecentModels bounds the historical lookups made by one summary request.
const MaxRecentModels = 50
const recentSuccessSampleLimit = 24
const recentSuccessHistoryHours = 7 * 24

func Init() {
	InitContext(context.Background())
}

// InitContext keeps collectors alive through HTTP drain and joins their writes before SQL closes.
func InitContext(ctx context.Context) func() {
	stopCacheHits := func() {}
	var connections *deepSeekConnections
	if secret := os.Getenv("METRICS_TOKEN"); len(secret) >= 32 {
		exportedMetrics = newPrometheusMetrics(secret)
		if !common.SatelliteReceiverOnly && common.ComponentEnabled(common.ComponentGateway) {
			stopCacheHits = exportedMetrics.startCacheHitCollector(ctx)
			connections = exportedMetrics.connections
		}
	}
	if common.SatelliteReceiverOnly {
		return func() {}
	}
	if common.ComponentEnabled(common.ComponentGateway) {
		gatewayLoad.start()
		liveMetrics.start()
	}
	stopObservations := StartDashboardObservations(ctx)
	ctx, cancel := context.WithCancel(ctx)
	var journalDone <-chan struct{}
	if connections != nil {
		// STDOUT-only deployments still mount the private persistent log volume.
		dir := *common.LogDir
		if dir == "" {
			dir = "/app/logs"
		}
		journalDone = connections.start(ctx, filepath.Join(dir, "deepseek-connections"))
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		flushLoop(ctx)
	}()
	return sync.OnceFunc(func() {
		cancel()
		stopObservations()
		stopCacheHits()
		<-done
		if journalDone != nil {
			// A stalled disk must never hold a gateway shutdown open.
			select {
			case <-journalDone:
			case <-time.After(250 * time.Millisecond):
			}
		}
	})
}

// RecordRelayResult samples one finished relay exactly once at the request
// boundary and publishes the final availability result after all retries.
func RecordRelayResult(ctx context.Context, info *relaycommon.RelayInfo, apiErr *types.NewAPIError) {
	outcome := ClassifyRelayOutcome(ctx, info, apiErr)
	if info != nil && !info.IsChannelTest && IsBillingQueueFailure(apiErr) {
		RecordBillingQueueFailure(info.OriginModelName, info.UsingGroup, info.StartTime)
		return
	}
	if exportedMetrics != nil && info != nil && !info.IsChannelTest {
		exportedMetrics.recordResult(RelaySample(info, outcome == OutcomeSuccess, info.PerformanceOutputTokens), outcome)
		exportedMetrics.recordRequestTokens(info)
	}
	if !outcome.countsForHealth() {
		return
	}
	sample := RelaySample(info, outcome == OutcomeSuccess, info.PerformanceOutputTokens)
	Record(sample)
	if !info.IsChannelTest {
		// A first response at completion has no measured generation duration.
		// Preserve the existing hourly sample, but do not invent live throughput.
		if sample.HasTtft {
			sample.GenerationMs = max(int64(0), sample.LatencyMs-sample.TtftMs)
		}
		liveMetrics.record(sample)
	}
	RecordChannelRelayResult(info, outcome == OutcomeSuccess)
}

// Both the pre-decode gate and the ledger can time out. The HTTP code stays
// compatible, but this is one gateway failure, never a provider attempt.
func RecordBillingQueueFailure(modelName, group string, start time.Time) {
	sample := Sample{Model: modelName, Group: group}
	if !start.IsZero() {
		sample.LatencyMs = max(0, time.Since(start).Milliseconds())
	}
	RecordAdmissionRejection("user_billing_queue_busy")
	if exportedMetrics != nil {
		exportedMetrics.recordResult(sample, OutcomeFailure)
	}
	if modelName != "" {
		Record(sample)
		liveMetrics.record(sample)
	}
}

func RecordRelaySample(info *relaycommon.RelayInfo, success bool, outputTokens int64) {
	if info == nil {
		return
	}
	Record(RelaySample(info, success, outputTokens))
}

// RelayObservation applies the same health classification to each upstream
// attempt as the final request. A nil observation does not change availability.
func RelayObservation(ctx context.Context, info *relaycommon.RelayInfo, apiErr *types.NewAPIError) *bool {
	outcome := ClassifyRelayOutcome(ctx, info, apiErr)
	if !outcome.countsForHealth() {
		return nil
	}
	return common.GetPointer(outcome == OutcomeSuccess)
}

// RecordChannelRelayResult records one final upstream outcome after retries. Billing
// samples can be asynchronous or repeated during settlement, so callers must
// record this at the relay boundary, never at a settlement call site.
func RecordChannelRelayResult(info *relaycommon.RelayInfo, success bool) {
	if info == nil || info.IsChannelTest {
		return
	}
	RecordChannelSample(RelaySample(info, success, 0), SourceRelayResult)
}

// RecordChannelUsage observes settlement data without counting a new request.
// It runs at the settlement call site, before a retry can change RelayInfo.
func RecordChannelUsage(info *relaycommon.RelayInfo, inputTokens, outputTokens, usedQuota int64) {
	if info == nil || info.IsChannelTest {
		return
	}
	if exportedMetrics != nil {
		exportedMetrics.recordUsage(info.OriginModelName, info.GetChannelID(), inputTokens, outputTokens)
	}
	sample := ChannelAttemptSample(info, info.GetChannelID(), true, time.Now())
	sample.InputTokens = inputTokens
	sample.OutputTokens = outputTokens
	sample.UsedQuota = usedQuota
	RecordChannelSample(sample, SourceUsage)
}

func RecordChannelAttempt(info *relaycommon.RelayInfo, channelID int, success bool) {
	if info == nil || info.IsChannelTest {
		return
	}
	if exportedMetrics != nil {
		labels := exportedMetrics.labels(info.OriginModelName, channelID)
		outcome := "failure"
		if success {
			outcome = "success"
		}
		exportedMetrics.attempts.WithLabelValues(labels[0], labels[1], outcome).Inc()
	}
	RecordChannelSample(ChannelAttemptSample(info, channelID, success, time.Now()), SourceRequest)
}

func ChannelAttemptSample(info *relaycommon.RelayInfo, channelID int, success bool, completedAt time.Time) Sample {
	startedAt := info.ChannelAttemptStartTime
	if startedAt.IsZero() {
		startedAt = info.StartTime
	}
	latencyMs := max(int64(0), completedAt.Sub(startedAt).Milliseconds())
	sample := Sample{Model: info.OriginModelName, Group: info.UsingGroup, ChannelID: channelID, Success: success, LatencyMs: latencyMs, GenerationMs: latencyMs}
	if info.IsStream && info.HasSendResponse() && !info.FirstResponseTime.Before(startedAt) {
		sample.HasTtft = true
		sample.TtftMs = info.FirstResponseTime.Sub(startedAt).Milliseconds()
		sample.GenerationMs = max(int64(0), completedAt.Sub(info.FirstResponseTime).Milliseconds())
	}
	return sample
}

func RelaySample(info *relaycommon.RelayInfo, success bool, outputTokens int64) Sample {
	now := time.Now()
	hasTtft := info.IsStream && info.HasSendResponse()
	ttftMs := int64(0)
	if hasTtft {
		ttftMs = info.FirstResponseTime.Sub(info.StartTime).Milliseconds()
	}
	latencyMs := now.Sub(info.StartTime).Milliseconds()
	generationMs := latencyMs
	if hasTtft {
		generationMs = now.Sub(info.FirstResponseTime).Milliseconds()
	}
	if generationMs <= 0 {
		generationMs = latencyMs
	}
	return Sample{
		Model:        info.OriginModelName,
		Group:        info.UsingGroup,
		ChannelID:    info.GetChannelID(),
		LatencyMs:    latencyMs,
		TtftMs:       ttftMs,
		HasTtft:      hasTtft,
		Success:      success,
		OutputTokens: outputTokens,
		GenerationMs: generationMs,
	}
}

// RecordTaskResult samples one async task exactly once, at its terminal
// transition, after the polling status CAS is won. Latency is the end-to-end
// task duration (second resolution, unlike the ms-resolution relay samples);
// throughput is only present when the provider reports tokens.
func RecordTaskResult(task *model.Task, result *relaycommon.TaskInfo) {
	if task == nil {
		return
	}
	modelName := task.Properties.OriginModelName
	if bc := task.PrivateData.BillingContext; bc != nil && bc.OriginModelName != "" {
		modelName = bc.OriginModelName
	}
	endTs := task.FinishTime
	if endTs <= 0 {
		endTs = time.Now().Unix()
	}
	sample := Sample{
		Model:     modelName,
		ChannelID: task.ChannelId,
		Group:     task.Group,
		Success:   task.Status == model.TaskStatusSuccess,
	}
	if task.SubmitTime > 0 && endTs > task.SubmitTime {
		sample.LatencyMs = (endTs - task.SubmitTime) * 1000
	}
	if sample.Success && result != nil {
		tokens := int64(cmp.Or(result.TotalTokens, result.CompletionTokens))
		genStart := cmp.Or(task.StartTime, task.SubmitTime)
		if tokens > 0 && genStart > 0 && endTs > genStart {
			sample.OutputTokens = tokens
			sample.GenerationMs = (endTs - genStart) * 1000
		}
	}
	Record(sample)
	if task.PrivateData.TrackTerminalMetric {
		if exportedMetrics != nil {
			labels := exportedMetrics.labels(sample.Model, sample.ChannelID)
			outcome := "failure"
			if sample.Success {
				outcome = "success"
			}
			exportedMetrics.tasks.WithLabelValues(labels[0], labels[1], outcome).Inc()
		}
		RecordChannelSample(sample, sourceTaskResult)
	}
}

const sourceTaskResult = "task_result"
const sourceTaskAccepted = "task_accepted"
const sourceTaskAttempt = "task_attempt"

// Task submission is also used as a channel diagnostic. Keep the existing
// attempt and final records, marking an accepted submission so the scoped view
// can report the terminal outcome once even if it arrives in a later bucket.
func RecordTaskSubmission(info *relaycommon.RelayInfo, channelID int, success, final bool) {
	if info == nil || info.IsChannelTest {
		return
	}
	now := time.Now()
	sample := ChannelAttemptSample(info, channelID, success, now)
	source, accepted := SourceRequest, sourceTaskAttempt
	if final {
		sample = RelaySample(info, success, 0)
		source, accepted = SourceRelayResult, sourceTaskAccepted
	}
	if !success {
		accepted = ""
	}
	recordChannelSample(sample, source, now.Unix(), accepted)
}

// Immediate failures are submit failures, which are not health samples.
func RecordImmediateTaskResult(info *relaycommon.RelayInfo, result *relaycommon.TaskInfo) {
	if info == nil || info.IsChannelTest || result == nil || result.Status != model.TaskStatusSuccess {
		return
	}
	sample := Sample{
		Model:     info.OriginModelName,
		Group:     info.UsingGroup,
		ChannelID: info.GetChannelID(),
		LatencyMs: time.Since(info.StartTime).Milliseconds(),
		Success:   true,
	}
	if tokens := int64(cmp.Or(result.TotalTokens, result.CompletionTokens)); tokens > 0 {
		sample.OutputTokens = tokens
		sample.GenerationMs = sample.LatencyMs
	}
	Record(sample)
	if exportedMetrics != nil {
		labels := exportedMetrics.labels(sample.Model, sample.ChannelID)
		exportedMetrics.tasks.WithLabelValues(labels[0], labels[1], "success").Inc()
	}
	RecordChannelSample(sample, sourceTaskResult)
}

func Record(sample Sample) {
	setting := perf_metrics_setting.GetSetting()
	if !setting.Enabled || sample.Model == "" {
		return
	}
	if sample.Group == "" {
		sample.Group = "default"
	}
	if sample.LatencyMs < 0 {
		sample.LatencyMs = 0
	}

	key := bucketKey{
		model:    sample.Model,
		group:    sample.Group,
		bucketTs: bucketStart(time.Now().Unix()),
	}
	metricsMu.RLock()
	actual, found := hotBuckets.Load(key)
	if !found {
		actual, _ = hotBuckets.LoadOrStore(key, &atomicBucket{})
	}
	actual.(*atomicBucket).add(sample)
	metricsMu.RUnlock()
	if client := common.RDB; common.RedisEnabled && client != nil {
		gopool.Go(func() { recordRedis(client, key, sample) })
	}
}

// queryWindow covers the current partial hour plus the preceding complete
// hours, so every reader shares the same hourly buckets.
func queryWindow(now time.Time, hours int) (int64, int64) {
	if hours <= 0 {
		hours = 24
	}
	hours = min(hours, 24*30)
	endTs := now.Unix()
	return endTs - endTs%3600 - int64(hours-1)*3600, endTs
}

func Query(params QueryParams) (QueryResult, error) {
	startTs, endTs := queryWindow(time.Now(), params.Hours)
	allowedGroups := allowedGroupSet(params.AllowedGroups)

	merged := map[bucketKey]counters{}
	metricsFlushMu.RLock()
	rows, err := model.GetPerfMetrics(params.Model, params.Group, startTs, endTs)
	if err != nil {
		metricsFlushMu.RUnlock()
		return QueryResult{}, err
	}
	for _, row := range rows {
		if allowedGroups != nil {
			if _, ok := allowedGroups[row.Group]; !ok {
				continue
			}
		}
		mergeCounters(merged, bucketKey{
			model:    row.ModelName,
			group:    row.Group,
			bucketTs: row.BucketTs,
		}, counters{
			requestCount:   row.RequestCount,
			successCount:   row.SuccessCount,
			totalLatencyMs: row.TotalLatencyMs,
			ttftSumMs:      row.TtftSumMs,
			ttftCount:      row.TtftCount,
			outputTokens:   row.OutputTokens,
			generationMs:   row.GenerationMs,
		})
	}

	metricsMu.RLock()
	hotBuckets.Range(func(key, value any) bool {
		k := key.(bucketKey)
		if k.model != params.Model || k.bucketTs < startTs || k.bucketTs > endTs {
			return true
		}
		if params.Group != "" && k.group != params.Group {
			return true
		}
		if allowedGroups != nil {
			if _, ok := allowedGroups[k.group]; !ok {
				return true
			}
		}
		mergeCounters(merged, k, value.(*atomicBucket).snapshot())
		return true
	})
	metricsMu.RUnlock()
	metricsFlushMu.RUnlock()

	result := buildQueryResult(params.Model, merged)
	if err := attachModelAvailability(&result, params, merged, startTs); err != nil {
		return QueryResult{}, err
	}
	result.WindowStart, result.WindowEnd = startTs, endTs
	return result, nil
}

func QuerySummaryAll(hours int, groups []string, recentModels ...string) (SummaryAllResult, error) {
	return QueryAdminSummary(hours, groups, false, recentModels...)
}

func QueryAdminSummary(hours int, groups []string, includeDiagnostics bool, recentModels ...string) (SummaryAllResult, error) {
	start, end := queryWindow(time.Now(), hours)
	result, buckets, err := querySummaryRange(start, end, groups, includeDiagnostics, recentModels)
	if err != nil {
		return SummaryAllResult{}, err
	}
	if err := attachSummaryAvailability(&result, hours, groups, buckets, start); err != nil {
		return SummaryAllResult{}, err
	}
	return result, nil
}

// Seven local calendar days can include a one-hour clock rollback.
const MaxDashboardRangeSeconds = (7*24 + 1) * 3600

// QueryDashboardSummaryRange reads the requested hour buckets without mixing
// in current channel availability when viewing a historical day.
func QueryDashboardSummaryRange(start, end int64, groups []string) (SummaryAllResult, error) {
	if start <= 0 || end < start || end-start >= MaxDashboardRangeSeconds || start > math.MaxInt64-3599 {
		return SummaryAllResult{}, common.NewMessage("Invalid parameters")
	}
	// Local observations are stored by UTC hour, as are the finance rows.
	firstHour := (start + 3599) / 3600 * 3600
	if firstHour > end {
		return SummaryAllResult{WindowStart: start, WindowEnd: end, Models: []ModelSummary{}, Diagnostics: &GatewayDiagnostics{Hours: []HourDiagnostics{}, Models: []ModelDiagnostics{}}}, nil
	}
	result, _, err := querySummaryRange(firstHour, end, groups, true, nil)
	result.WindowStart = start
	return result, err
}

func querySummaryRange(startTs, endTs int64, groups []string, includeDiagnostics bool, recentModels []string) (SummaryAllResult, map[string]map[int64]counters, error) {
	if len(recentModels) > MaxRecentModels {
		return SummaryAllResult{}, nil, common.NewMessage("Invalid parameters")
	}
	recentStartTs, _ := queryWindow(time.Unix(endTs, 0), recentSuccessHistoryHours)
	allowedGroups := allowedGroupSet(groups)

	metricsFlushMu.RLock()
	rows, err := model.GetPerfMetricsSummaryBucketsAll(startTs, endTs, groups)
	if err != nil {
		metricsFlushMu.RUnlock()
		return SummaryAllResult{}, nil, err
	}

	recentBuckets := make(map[string]map[int64]counters, len(recentModels))
	for _, name := range recentModels {
		if name == "" {
			continue
		}
		if _, exists := recentBuckets[name]; exists {
			continue
		}
		recentBuckets[name] = map[int64]counters{}
		buckets, err := model.GetRecentPerfMetricSuccessBuckets(name, recentStartTs, endTs, groups, recentSuccessSampleLimit)
		if err != nil {
			metricsFlushMu.RUnlock()
			return SummaryAllResult{}, nil, err
		}
		for _, bucket := range buckets {
			mergeModelBucket(recentBuckets, name, bucket.BucketTs, counters{
				requestCount: bucket.RequestCount,
				successCount: bucket.SuccessCount,
			})
		}
	}
	modelBuckets := map[string]map[int64]counters{}
	for _, row := range rows {
		value := counters{
			requestCount:   row.RequestCount,
			successCount:   row.SuccessCount,
			totalLatencyMs: row.TotalLatencyMs,
			ttftSumMs:      row.TtftSumMs,
			ttftCount:      row.TtftCount,
			outputTokens:   row.OutputTokens,
			generationMs:   row.GenerationMs,
		}
		mergeModelBucket(modelBuckets, row.ModelName, row.BucketTs, value)
	}

	metricsMu.RLock()
	hotBuckets.Range(func(key, value any) bool {
		k := key.(bucketKey)
		if k.bucketTs > endTs {
			return true
		}
		if allowedGroups != nil {
			if _, ok := allowedGroups[k.group]; !ok {
				return true
			}
		}
		snap := value.(*atomicBucket).snapshot()
		if snap.requestCount == 0 {
			return true
		}
		if _, requested := recentBuckets[k.model]; requested && k.bucketTs >= recentStartTs {
			mergeModelBucket(recentBuckets, k.model, k.bucketTs, snap)
		}
		if k.bucketTs < startTs {
			return true
		}
		mergeModelBucket(modelBuckets, k.model, k.bucketTs, snap)
		return true
	})
	metricsMu.RUnlock()
	metricsFlushMu.RUnlock()

	all := counters{}
	models := make([]ModelSummary, 0, len(modelBuckets))
	for name, buckets := range modelBuckets {
		for _, value := range buckets {
			all = addCounterValues(all, value)
		}
		item := modelPerformanceSummary(name, buckets)
		if item.RequestCount > 0 {
			models = append(models, item)
		}
	}
	sort.Slice(models, func(i, j int) bool {
		return models[i].RequestCount > models[j].RequestCount
	})

	recentSeries := make(map[string][]SuccessRatePoint, len(recentBuckets))
	for name, buckets := range recentBuckets {
		points := recentSuccessSeries(buckets)
		if len(points) == 0 {
			continue
		}
		recentSeries[name] = points[max(0, len(points)-recentSuccessSampleLimit):]
	}
	result := SummaryAllResult{Summary: summarize(all), WindowStart: startTs, WindowEnd: endTs, Models: models, RecentSuccessSeries: recentSeries}
	if includeDiagnostics {
		result.Diagnostics = gatewayDiagnostics(modelBuckets, models, all, startTs, endTs)
		if err := gatewayLoad.fillDiagnostics(result.Diagnostics, startTs, endTs); err != nil {
			return SummaryAllResult{}, nil, err
		}
	}
	return result, modelBuckets, nil
}

func requestDiagnostics(total counters) RequestDiagnostics {
	var ttft *int64
	if total.ttftCount > 0 {
		ttft = common.GetPointer(avg(total.ttftSumMs, total.ttftCount))
	}
	return RequestDiagnostics{
		AvgTtftMs:    ttft,
		RequestCount: total.requestCount,
		SuccessCount: total.successCount,
		AvgLatencyMs: avg(total.totalLatencyMs, total.requestCount),
		AvgTps:       math.Round(avgTps(total)*100) / 100,
	}
}

func gatewayDiagnostics(modelBuckets map[string]map[int64]counters, models []ModelSummary, all counters, start, end int64) *GatewayDiagnostics {
	hours := make([]counters, (end-start)/3600+1)
	result := &GatewayDiagnostics{
		Total:  GatewayRequestDiagnostics{RequestDiagnostics: requestDiagnostics(all)},
		Hours:  make([]HourDiagnostics, len(hours)),
		Models: make([]ModelDiagnostics, 0, len(models)),
	}
	for _, model := range models {
		var total counters
		for ts, value := range modelBuckets[model.ModelName] {
			i := (ts - start) / 3600
			hours[i] = addCounterValues(hours[i], value)
			total = addCounterValues(total, value)
		}
		result.Models = append(result.Models, ModelDiagnostics{model.ModelName, requestDiagnostics(total)})
	}
	for i, total := range hours {
		result.Hours[i] = HourDiagnostics{Ts: start + int64(i)*3600, GatewayRequestDiagnostics: GatewayRequestDiagnostics{RequestDiagnostics: requestDiagnostics(total)}}
	}
	return result
}

func modelPerformanceSummary(modelName string, buckets map[int64]counters) ModelSummary {
	total := counters{}
	for _, value := range buckets {
		total = addCounterValues(total, value)
	}
	return ModelSummary{
		ModelName:           modelName,
		AvgLatencyMs:        avg(total.totalLatencyMs, total.requestCount),
		SuccessRate:         math.Round(successRate(total)*100) / 100,
		AvgTps:              math.Round(avgTps(total)*100) / 100,
		RecentSuccessSeries: recentSuccessSeries(buckets),
		RequestCount:        total.requestCount,
	}
}

func mergeModelBucket(modelBuckets map[string]map[int64]counters, modelName string, bucketTs int64, value counters) {
	if value.requestCount == 0 {
		return
	}
	if _, ok := modelBuckets[modelName]; !ok {
		modelBuckets[modelName] = map[int64]counters{}
	}
	current := modelBuckets[modelName][bucketTs]
	current.requestCount += value.requestCount
	current.successCount += value.successCount
	current.totalLatencyMs += value.totalLatencyMs
	current.ttftSumMs += value.ttftSumMs
	current.ttftCount += value.ttftCount
	current.outputTokens += value.outputTokens
	current.generationMs += value.generationMs
	modelBuckets[modelName][bucketTs] = current
}

func recentSuccessSeries(buckets map[int64]counters) []SuccessRatePoint {
	if len(buckets) == 0 {
		return nil
	}
	hourly := map[int64]counters{}
	for ts, value := range buckets {
		hourTs := ts - ts%3600
		merged := hourly[hourTs]
		merged.requestCount += value.requestCount
		merged.successCount += value.successCount
		hourly[hourTs] = merged
	}
	timestamps := make([]int64, 0, len(hourly))
	for hourTs, value := range hourly {
		if value.requestCount == 0 {
			continue
		}
		timestamps = append(timestamps, hourTs)
	}
	if len(timestamps) == 0 {
		return nil
	}
	sort.Slice(timestamps, func(i, j int) bool {
		return timestamps[i] < timestamps[j]
	})
	points := make([]SuccessRatePoint, 0, len(timestamps))
	for _, hourTs := range timestamps {
		points = append(points, SuccessRatePoint{
			Ts:          hourTs,
			SuccessRate: math.Round(successRate(hourly[hourTs])*100) / 100,
		})
	}
	return points
}

func allowedGroupSet(groups []string) map[string]struct{} {
	if groups == nil {
		return nil
	}
	allowed := make(map[string]struct{}, len(groups))
	for _, group := range groups {
		allowed[group] = struct{}{}
	}
	return allowed
}

func bucketStart(ts int64) int64 {
	bucketSeconds := perf_metrics_setting.GetBucketSeconds()
	if bucketSeconds <= 0 {
		bucketSeconds = 3600
	}
	return ts - (ts % bucketSeconds)
}

func mergeCounters(merged map[bucketKey]counters, key bucketKey, value counters) {
	if value.requestCount == 0 {
		return
	}
	current := merged[key]
	current.requestCount += value.requestCount
	current.successCount += value.successCount
	current.totalLatencyMs += value.totalLatencyMs
	current.ttftSumMs += value.ttftSumMs
	current.ttftCount += value.ttftCount
	current.outputTokens += value.outputTokens
	current.generationMs += value.generationMs
	merged[key] = current
}

func buildQueryResult(modelName string, merged map[bucketKey]counters) QueryResult {
	groupBuckets := map[string]map[int64]counters{}
	modelBuckets := map[string]map[int64]counters{}
	for key, value := range merged {
		if value.requestCount == 0 && (value.outputTokens <= 0 || value.generationMs <= 0) {
			continue
		}
		if _, ok := groupBuckets[key.group]; !ok {
			groupBuckets[key.group] = map[int64]counters{}
		}
		groupBuckets[key.group][key.bucketTs] = value
		mergeModelBucket(modelBuckets, modelName, key.bucketTs, value)
	}

	groups := make([]string, 0, len(groupBuckets))
	for group := range groupBuckets {
		groups = append(groups, group)
	}
	sort.Strings(groups)

	all := counters{}
	results := make([]GroupResult, 0, len(groups))
	for _, group := range groups {
		buckets := groupBuckets[group]
		timestamps := make([]int64, 0, len(buckets))
		for ts := range buckets {
			timestamps = append(timestamps, ts)
		}
		sort.Slice(timestamps, func(i, j int) bool {
			return timestamps[i] < timestamps[j]
		})

		total := counters{}
		series := make([]BucketPoint, 0, len(timestamps))
		for _, ts := range timestamps {
			value := buckets[ts]
			total.requestCount += value.requestCount
			total.successCount += value.successCount
			total.totalLatencyMs += value.totalLatencyMs
			total.ttftSumMs += value.ttftSumMs
			total.ttftCount += value.ttftCount
			total.outputTokens += value.outputTokens
			total.generationMs += value.generationMs
			if value.requestCount > 0 {
				series = append(series, bucketPoint(ts, value))
			}
		}
		// Settlements can finish in a later bucket than their request, but
		// settlement data alone cannot create a monitored group or outcome.
		if total.requestCount == 0 {
			continue
		}
		all.requestCount += total.requestCount
		all.successCount += total.successCount
		all.totalLatencyMs += total.totalLatencyMs
		all.outputTokens += total.outputTokens
		all.generationMs += total.generationMs

		results = append(results, GroupResult{
			Group:        group,
			AvgTtftMs:    avg(total.ttftSumMs, total.ttftCount),
			AvgLatencyMs: avg(total.totalLatencyMs, total.requestCount),
			SuccessRate:  successRate(total),
			AvgTps:       avgTps(total),
			Series:       series,
		})
	}

	modelSeries := make([]BucketPoint, 0, len(modelBuckets[modelName]))
	for ts, value := range modelBuckets[modelName] {
		modelSeries = append(modelSeries, bucketPoint(ts, value))
	}
	sort.Slice(modelSeries, func(i, j int) bool {
		return modelSeries[i].Ts < modelSeries[j].Ts
	})

	return QueryResult{
		ModelName:    modelName,
		SeriesSchema: seriesSchema,
		Summary:      summarize(all),
		Series:       modelSeries,
		Groups:       results,
	}
}

// summarize returns nil when nothing was sampled, so clients can show
// "no data" instead of a fabricated 0% success rate.
func summarize(total counters) *Summary {
	if total.requestCount <= 0 {
		return nil
	}
	return &Summary{
		AvgLatencyMs: avg(total.totalLatencyMs, total.requestCount),
		SuccessRate:  math.Round(successRate(total)*100) / 100,
		AvgTps:       math.Round(avgTps(total)*100) / 100,
	}
}

func bucketPoint(ts int64, value counters) BucketPoint {
	return BucketPoint{
		Ts:           ts,
		AvgTtftMs:    avg(value.ttftSumMs, value.ttftCount),
		AvgLatencyMs: avg(value.totalLatencyMs, value.requestCount),
		SuccessRate:  successRate(value),
		AvgTps:       avgTps(value),
	}
}

func avg(sum int64, count int64) int64 {
	if count <= 0 {
		return 0
	}
	return sum / count
}

func successRate(value counters) float64 {
	if value.requestCount <= 0 {
		return 0
	}
	return float64(value.successCount) / float64(value.requestCount) * 100
}

func avgTps(value counters) float64 {
	if value.outputTokens <= 0 || value.generationMs <= 0 {
		return 0
	}
	return float64(value.outputTokens) / (float64(value.generationMs) / 1000)
}

func recordRedis(client *redis.Client, key bucketKey, sample Sample) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	redisKey := redisBucketKey(key)
	pipe := client.TxPipeline()
	pipe.HIncrBy(ctx, redisKey, "req", 1)
	if sample.Success {
		pipe.HIncrBy(ctx, redisKey, "ok", 1)
	}
	if sample.LatencyMs > 0 {
		pipe.HIncrBy(ctx, redisKey, "lat", sample.LatencyMs)
	}
	if sample.HasTtft && sample.TtftMs >= 0 {
		pipe.HIncrBy(ctx, redisKey, "ttft", sample.TtftMs)
		pipe.HIncrBy(ctx, redisKey, "ttft_n", 1)
	}
	if sample.OutputTokens > 0 && sample.GenerationMs > 0 {
		pipe.HIncrBy(ctx, redisKey, "out", sample.OutputTokens)
		pipe.HIncrBy(ctx, redisKey, "gen_ms", sample.GenerationMs)
	}
	pipe.Expire(ctx, redisKey, time.Hour)
	_, _ = pipe.Exec(ctx)
}

func mergeRedisActiveBuckets(merged map[bucketKey]counters, params QueryParams, startTs int64, endTs int64) {
	if !common.RedisEnabled || common.RDB == nil || params.Model == "" || params.Group == "" {
		return
	}
	active := bucketStart(time.Now().Unix())
	if active < startTs || active > endTs {
		return
	}
	key := bucketKey{model: params.Model, group: params.Group, bucketTs: active}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	values, err := common.RDB.HGetAll(ctx, redisBucketKey(key)).Result()
	if err != nil || len(values) == 0 {
		return
	}
	mergeCounters(merged, key, redisCounters(values))
}

func redisBucketKey(key bucketKey) string {
	return fmt.Sprintf("perf:%s:%s:%d", key.model, key.group, key.bucketTs)
}
