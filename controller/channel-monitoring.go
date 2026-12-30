package controller

import (
	"context"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

// GetChannelMonitoring combines account balances with gateway usage. It is
// restricted to administrators with channel read permission by the router.
func GetChannelMonitoring(c *gin.Context) {
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil || id <= 0 {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "invalid channel id"})
		return
	}
	hours, err := strconv.Atoi(c.DefaultQuery("hours", "24"))
	if err != nil || hours < 1 || hours > 720 {
		c.JSON(http.StatusBadRequest, gin.H{"success": false, "message": "hours must be between 1 and 720"})
		return
	}
	channel, err := model.GetChannelById(id, true)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if err := model.PopulateChannelBalanceMonitors([]*model.Channel{channel}); err != nil {
		common.ApiError(c, err)
		return
	}
	end := time.Now().Unix()
	// A 24-hour chart rarely spans a full observed day between its first and last sample.
	dailyHistory, err := model.ListChannelBalanceSamples(id, end-30*24*3600, end, 10000)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if err := model.PopulateChannelBalanceHistoryIdentities(channel, dailyHistory); err != nil {
		common.ApiError(c, err)
		return
	}
	if err := channel.ProjectBalanceHistory(dailyHistory); err != nil {
		common.ApiError(c, err)
		return
	}
	history := make([]model.ChannelBalanceSample, 0)
	compact := c.Query("compact_balances") == "true" && channel.Type == constant.ChannelTypeDeepSeek
	start := end - int64(hours)*3600
	segment := 0
	previousConfiguration := ""
	for i := range dailyHistory {
		if i == 0 || dailyHistory[i].ConfigurationHash != previousConfiguration {
			segment++
		}
		dailyHistory[i].ConfigurationSegment = segment
		previousConfiguration = dailyHistory[i].ConfigurationHash
		if compact {
			// The console charts use normalized balances. Native readings
			// and allocation evidence stay in the original storage rows.
			for j := range dailyHistory[i].KeyBalances {
				row := &dailyHistory[i].KeyBalances[j]
				row.TargetWeight, row.TargetAppliedAt = nil, 0
				row.ObservedAt, row.BoundaryAt = 0, 0
				row.RawBalance, row.RawCurrency = "", ""
				if row.Balance != nil && row.Error == "" {
					row.LastKnownBalance = nil
				}
			}
		}
		if dailyHistory[i].CheckedAt >= start {
			history = append(history, dailyHistory[i])
		}
	}
	var snapshot *service.ChannelMonitoringSnapshot
	var refreshing bool
	if channel.Type == constant.ChannelTypeDeepSeek {
		snapshot, refreshing = service.ChannelMonitoringWindow(c.Request.Context(), id, hours, c.Query("progressive") == "true")
	}
	pending := snapshot == nil && refreshing
	if snapshot == nil {
		snapshot = &service.ChannelMonitoringSnapshot{}
		if !pending {
			snapshot.Usage, snapshot.UsageErr = perfmetrics.QueryChannelUsageContext(c.Request.Context(), id, hours)
			if snapshot.UsageErr == nil {
				ctx, cancel := context.WithTimeout(c.Request.Context(), 10*time.Second)
				defer cancel()
				snapshot.Report, snapshot.ReportErr = keyusage.QueryCluster(ctx, id, hours, model.KeyUsageHistoryStore{})
			}
		}
	}
	if snapshot.UsageErr != nil {
		common.ApiError(c, snapshot.UsageErr)
		return
	}
	report, reportErr := snapshot.Report, snapshot.ReportErr
	keyReport := channelKeyUsageReport{WindowStart: report.WindowStart, WindowEnd: report.WindowEnd, ObservedSince: report.ObservedSince, Keys: []channelKeyUsageView{}, Series: report.Series}
	if keyReport.Series == nil {
		keyReport.Series = []keyusage.SeriesPoint{}
	}
	if reportErr != nil {
		keyReport.Error = "Key usage statistics are temporarily unavailable."
		keyReport.WindowStart, keyReport.WindowEnd = end-int64(hours)*3600, end
	}
	configuration, _, configErr := channel.KeyConfiguration()
	if configErr != nil {
		common.ApiError(c, configErr)
		return
	}
	stats := make(map[string]keyusage.KeyStats)
	for _, row := range report.Keys {
		stats[row.KeyIdentity] = row
	}
	effectiveWeights := make(map[string]int, len(configuration))
	keys := []string{channel.Key}
	if channel.ChannelInfo.IsMultiKey {
		keys = channel.GetKeys()
	}
	for _, key := range keys {
		effectiveWeights[channel.KeyIdentity(key)] = channel.EffectiveRoutingWeightForKey(key)
	}
	var totalWeight int
	for _, key := range configuration {
		if key.Status == common.ChannelStatusEnabled {
			totalWeight += effectiveWeights[key.KeyIdentity]
		}
	}
	for _, key := range configuration {
		row := stats[key.KeyIdentity]
		row.KeyIdentity = key.KeyIdentity
		share := 0.0
		weight := effectiveWeights[key.KeyIdentity]
		if totalWeight > 0 && key.Status == common.ChannelStatusEnabled {
			share = float64(weight) / float64(totalWeight)
		}
		keyReport.Keys = append(keyReport.Keys, channelKeyUsageView{KeyStats: row, KeyIndex: key.KeyIndex, KeyPreview: key.KeyPreview, Weight: weight, TargetShare: share})
		delete(stats, key.KeyIdentity)
	}
	for _, row := range report.Keys {
		if _, exists := stats[row.KeyIdentity]; exists {
			keyReport.Keys = append(keyReport.Keys, channelKeyUsageView{KeyStats: row, KeyIndex: -1})
		}
	}
	multiplier := 1.0
	if configured := channel.GetSetting().BalanceRechargeMultiplier; configured != nil && *configured > 0 && !math.IsNaN(*configured) && !math.IsInf(*configured, 0) {
		multiplier = *configured
	}
	data := gin.H{"balance": channel.BalanceMonitor, "balance_history": history, "balance_daily_history": dailyHistory, "used_quota": channel.UsedQuota, "balance_currency": channelBalanceUnit(channel), "balance_recharge_multiplier": multiplier, "balance_detail": channel.GetBalanceDetail(), "daily_balance_weighting": channel.ChannelInfo.DailyBalanceWeighting, "daily_balance_weights": channel.ChannelInfo.DailyBalanceWeights}
	if compact {
		if len(history) == len(dailyHistory) {
			delete(data, "balance_daily_history")
		} else {
			data["balance_daily_history"] = dailyBalanceEndpoints(dailyHistory)
		}
	}
	if !pending {
		data["usage"] = snapshot.Usage
		data["key_usage"] = keyReport
	}
	if refreshing {
		data["monitoring_refreshing"] = true
	}
	if snapshot.StartedAt > 0 {
		data["monitoring_as_of"] = snapshot.StartedAt
	}
	common.ApiSuccess(c, data)
}

// Daily averages use total decrease divided by valid elapsed time. Both
// telescope on a non-increasing run. Preserve both sides of every recharge,
// failure and account change, and never downsample the requested chart.
func dailyBalanceEndpoints(samples []model.ChannelBalanceSample) []model.ChannelBalanceSample {
	var endpoints []model.ChannelBalanceSample
	continuing := false
	for i, sample := range samples {
		valid := false
		if i > 0 && sample.Success && !sample.Partial && len(sample.KeyBalances) > 0 {
			before := samples[i-1]
			valid = before.Success && !before.Partial && before.CheckedAt < sample.CheckedAt &&
				before.ConfigurationSegment == sample.ConfigurationSegment && len(before.KeyBalances) == len(sample.KeyBalances)
			if valid {
				for j, key := range sample.KeyBalances {
					prev := before.KeyBalances[j]
					if key.Index != prev.Index || key.HistoryIdentity != prev.HistoryIdentity || key.Error != "" || prev.Error != "" ||
						key.Balance == nil || prev.Balance == nil || *key.Balance > *prev.Balance {
						valid = false
						break
					}
				}
			}
		}
		if valid && continuing {
			endpoints[len(endpoints)-1] = sample
		} else {
			endpoints = append(endpoints, sample)
		}
		continuing = valid
	}
	return endpoints
}

type channelKeyUsageView struct {
	keyusage.KeyStats
	KeyIndex    int     `json:"key_index"`
	KeyPreview  string  `json:"key_preview"`
	Weight      int     `json:"weight"`
	TargetShare float64 `json:"target_share"`
}

type channelKeyUsageReport struct {
	WindowStart   int64                  `json:"window_start"`
	WindowEnd     int64                  `json:"window_end"`
	ObservedSince int64                  `json:"observed_since"`
	Keys          []channelKeyUsageView  `json:"keys"`
	Series        []keyusage.SeriesPoint `json:"series"`
	Error         string                 `json:"error,omitempty"`
}
