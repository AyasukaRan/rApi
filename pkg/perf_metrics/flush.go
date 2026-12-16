package perfmetrics

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/perf_metrics_setting"
)

func flushLoop(ctx context.Context) {
	for {
		interval := perf_metrics_setting.GetFlushIntervalMinutes()
		timer := time.NewTimer(time.Duration(interval) * time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		setting := perf_metrics_setting.GetSetting()
		if !setting.Enabled {
			gatewayLoad.mu.Lock()
			gatewayLoad.pauseLocked()
			gatewayLoad.mu.Unlock()
			continue
		}
		if err := Flush(); err != nil {
			common.SysError("failed to flush performance metrics: " + err.Error())
		}
		if common.ComponentEnabled(common.ComponentJobs) {
			cleanupExpiredMetrics(setting.RetentionDays)
		}
	}
}

// Flush persists both aggregate and channel observations, including the current
// bucket. Failed writes remain buffered so a later flush can retry them.
func Flush() error {
	return errors.Join(flushAggregateMetrics(), FlushChannelMetrics(), gatewayLoad.flush(), FlushChannelObservations())
}

func flushAggregateMetrics() error {
	metricsFlushMu.Lock()
	defer metricsFlushMu.Unlock()
	pending := make(map[bucketKey]counters)
	metricsMu.Lock()
	hotBuckets.Range(func(key, value any) bool {
		pending[key.(bucketKey)] = value.(*atomicBucket).snapshot()
		return true
	})
	hotBuckets.Clear()
	metricsMu.Unlock()

	var firstErr error
	for k, drained := range pending {
		if drained.requestCount == 0 {
			continue
		}
		err := model.UpsertPerfMetric(&model.PerfMetric{
			ModelName:      k.model,
			Group:          k.group,
			BucketTs:       k.bucketTs,
			RequestCount:   drained.requestCount,
			SuccessCount:   drained.successCount,
			TotalLatencyMs: drained.totalLatencyMs,
			TtftSumMs:      drained.ttftSumMs,
			TtftCount:      drained.ttftCount,
			OutputTokens:   drained.outputTokens,
			GenerationMs:   drained.generationMs,
		})
		if err != nil {
			metricsMu.Lock()
			bucket, _ := hotBuckets.LoadOrStore(k, &atomicBucket{})
			bucket.(*atomicBucket).addCounters(drained)
			metricsMu.Unlock()
			if firstErr == nil {
				firstErr = fmt.Errorf("failed to flush perf metric bucket model=%s group=%s bucket=%d: %w", k.model, k.group, k.bucketTs, err)
			}
		}
	}
	return firstErr
}

func cleanupExpiredMetrics(retentionDays int) {
	if retentionDays <= 0 {
		return
	}
	cutoff := time.Now().Add(-time.Duration(retentionDays) * 24 * time.Hour).Unix()
	if err := model.DeletePerfMetricsBefore(cutoff); err != nil {
		common.SysError(common.LogText("failed to cleanup expired perf metrics: %s", err.Error()))
	}
	if err := model.DeleteGatewayLoadHoursBefore(cutoff); err != nil {
		common.SysError("failed to clean up gateway load metrics: " + err.Error())
	}
	if err := model.DeleteChannelPerfMetricsBefore(cutoff); err != nil {
		common.SysError("failed to cleanup expired channel perf metrics: " + err.Error())
	}
}

func redisCounters(values map[string]string) counters {
	return counters{
		requestCount:   parseRedisInt(values["req"]),
		successCount:   parseRedisInt(values["ok"]),
		totalLatencyMs: parseRedisInt(values["lat"]),
		ttftSumMs:      parseRedisInt(values["ttft"]),
		ttftCount:      parseRedisInt(values["ttft_n"]),
		outputTokens:   parseRedisInt(values["out"]),
		generationMs:   parseRedisInt(values["gen_ms"]),
	}
}

func parseRedisInt(value string) int64 {
	if value == "" {
		return 0
	}
	parsed, _ := strconv.ParseInt(value, 10, 64)
	return parsed
}
