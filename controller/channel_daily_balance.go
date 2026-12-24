package controller

import (
	"context"
	"errors"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
)

const channelDailyBalanceMaxSkewSeconds int64 = 120

func dailyChannelBalanceEligible(channel *model.Channel) bool {
	config := channel.ChannelInfo.DailyBalanceWeighting
	queryType, _ := resolveBalanceQuery(channel)
	return config != nil && config.Enabled && channel.Type != constant.ChannelTypeTaskPlugin &&
		channel.Type != constant.ChannelTypeAdvancedCustom && queryType == constant.ChannelTypeDeepSeek &&
		channel.CheckBalanceQueryEnabled() == nil
}

type channelDailyBalanceBoundaryPayload struct {
	BoundaryAt int64 `json:"boundary_at"`
}

// Boundary queries and delayed accounting have separate leases: a slow
// reconciliation must not postpone the next midnight observation.
type channelDailyBalanceBoundaryHandler struct{}

func (channelDailyBalanceBoundaryHandler) Type() string            { return "channel_daily_balance_boundary" }
func (channelDailyBalanceBoundaryHandler) Enabled() bool           { return !common.IsSatellite() }
func (channelDailyBalanceBoundaryHandler) Interval() time.Duration { return 24 * time.Hour }
func (channelDailyBalanceBoundaryHandler) NewPayload() any {
	return channelDailyBalanceBoundaryPayload{BoundaryAt: model.DailyQuotaDay(common.GetTimestamp())}
}

func (channelDailyBalanceBoundaryHandler) ShouldSchedule(now time.Time, latest *model.SystemTask) (bool, error) {
	boundaryAt := model.DailyQuotaDay(now.Unix())
	if common.IsSatellite() || now.Unix()-boundaryAt > channelDailyBalanceMaxSkewSeconds || latest != nil && latest.CreatedAt >= boundaryAt {
		return false, nil
	}
	var channels []model.Channel
	if err := model.DB.Select("id", "type", "setting", "channel_info").Find(&channels).Error; err != nil {
		return false, err
	}
	for i := range channels {
		if dailyChannelBalanceEligible(&channels[i]) {
			return true, nil
		}
	}
	return false, nil
}

func (channelDailyBalanceBoundaryHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	var payload channelDailyBalanceBoundaryPayload
	if err := task.DecodePayload(&payload); err != nil {
		finishSystemTaskHandler(task, runnerID, model.SystemTaskStatusFailed, nil, err)
		return
	}
	if common.IsSatellite() || payload.BoundaryAt <= 0 || model.DailyQuotaDay(payload.BoundaryAt) != payload.BoundaryAt {
		finishSystemTaskHandler(task, runnerID, model.SystemTaskStatusFailed, nil, errors.New("invalid daily balance boundary"))
		return
	}
	summary, err := snapshotChannelDailyBalances(ctx, payload.BoundaryAt, service.NewSystemTaskProgressReporter(task, runnerID))
	if err == nil && (summary.Failed > 0 || summary.Partial > 0) {
		err = errors.New("daily balance boundary snapshot incomplete")
	}
	status := model.SystemTaskStatusSucceeded
	if err != nil {
		status = model.SystemTaskStatusFailed
	}
	finishSystemTaskHandler(task, runnerID, status, summary, err)
}

func snapshotChannelDailyBalances(ctx context.Context, boundaryAt int64, report func(int, int)) (channelBalanceSummary, error) {
	summary := channelBalanceSummary{}
	if common.IsSatellite() || boundaryAt <= 0 || model.DailyQuotaDay(boundaryAt) != boundaryAt {
		return summary, errors.New("invalid daily balance boundary")
	}
	channels, err := model.GetAllChannels(0, 0, true, false)
	if err != nil {
		return summary, err
	}
	for _, channel := range channels {
		if dailyChannelBalanceEligible(channel) {
			summary.Total++
		}
	}
	processed := 0
	for _, channel := range channels {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		if !dailyChannelBalanceEligible(channel) {
			continue
		}
		result, err := queryChannelBalanceKeysAtBoundary(ctx, channel, true, false, boundaryAt)
		if err != nil {
			summary.Failed++
		} else if result.Partial {
			summary.Partial++
		} else {
			valid := true
			for _, key := range result.KeyBalances {
				if key.RawBalance == "" || key.RawCurrency == "" || key.ObservedAt < boundaryAt || key.ObservedAt-boundaryAt > channelDailyBalanceMaxSkewSeconds {
					valid = false
					break
				}
			}
			if valid {
				summary.Succeeded++
			} else {
				summary.Failed++
			}
		}
		processed++
		if report != nil {
			report(processed, summary.Total)
		}
	}
	return summary, ctx.Err()
}

// Only opted-in DeepSeek channels get the faster cadence. Retain faster
// administrator schedules, explicit refreshes and the midnight lease.
type channelRollingBalanceHandler struct{}

func rollingBalanceEligible(channel *model.Channel) bool {
	return channel.Status == common.ChannelStatusEnabled && channel.Type == constant.ChannelTypeDeepSeek &&
		channel.ChannelInfo.IsMultiKey && channel.ChannelInfo.MultiKeyMode == constant.MultiKeyModeWeightedUsage && dailyChannelBalanceEligible(channel)
}

func (channelRollingBalanceHandler) Type() string { return "channel_rolling_balance" }
func (h channelRollingBalanceHandler) Enabled() bool {
	regular := channelBalanceHandler{}
	return !common.IsSatellite() && (!regular.Enabled() || regular.Interval() > h.Interval())
}
func (channelRollingBalanceHandler) Interval() time.Duration { return 5 * time.Minute }
func (channelRollingBalanceHandler) NewPayload() any         { return nil }
func (h channelRollingBalanceHandler) ShouldSchedule(now time.Time, latest *model.SystemTask) (bool, error) {
	if !h.Enabled() || latest != nil && now.Unix()-latest.CreatedAt < int64(h.Interval().Seconds()) {
		return false, nil
	}
	seconds := now.Unix() - model.DailyQuotaDay(now.Unix())
	if seconds <= channelDailyBalanceMaxSkewSeconds || seconds >= 86400-channelDailyBalanceMaxSkewSeconds {
		return false, nil
	}
	var channels []model.Channel
	if err := model.DB.Select("type", "status", "setting", "channel_info").Where("type = ? AND status = ?", constant.ChannelTypeDeepSeek, common.ChannelStatusEnabled).Find(&channels).Error; err != nil {
		return false, err
	}
	for i := range channels {
		if rollingBalanceEligible(&channels[i]) {
			return true, nil
		}
	}
	return false, nil
}

func (h channelRollingBalanceHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	if !h.Enabled() {
		finishSystemTaskHandler(task, runnerID, model.SystemTaskStatusSucceeded, channelBalanceSummary{}, nil)
		return
	}
	channels, err := model.ListDailyBalanceWeightChannels(ctx)
	if err != nil {
		finishSystemTaskHandler(task, runnerID, model.SystemTaskStatusFailed, nil, err)
		return
	}
	selected := channels[:0]
	for _, ch := range channels {
		if rollingBalanceEligible(ch) {
			selected = append(selected, ch)
		}
	}
	summary, err := refreshBalanceBatch(ctx, selected, service.NewSystemTaskProgressReporter(task, runnerID), true)
	status := model.SystemTaskStatusSucceeded
	if err == nil && summary.Failed+summary.Partial > 0 {
		err = errors.New("incomplete rolling balance observation")
	}
	if err != nil {
		status = model.SystemTaskStatusFailed
	}
	finishSystemTaskHandler(task, runnerID, status, summary, err)
}

type channelDailyWeightReconcileHandler struct{}

func (channelDailyWeightReconcileHandler) Type() string            { return "channel_daily_weight_reconcile" }
func (channelDailyWeightReconcileHandler) Enabled() bool           { return !common.IsSatellite() }
func (channelDailyWeightReconcileHandler) Interval() time.Duration { return 5 * time.Minute }
func (channelDailyWeightReconcileHandler) NewPayload() any         { return nil }
func (channelDailyWeightReconcileHandler) ShouldSchedule(now time.Time, latest *model.SystemTask) (bool, error) {
	if common.IsSatellite() || latest != nil && now.Unix()-latest.CreatedAt < 300 {
		return false, nil
	}
	var channels []model.Channel
	if err := model.DB.Select("type", "setting", "channel_info").Find(&channels).Error; err != nil {
		return false, err
	}
	for i := range channels {
		if dailyChannelBalanceEligible(&channels[i]) {
			return true, nil
		}
	}
	return false, nil
}
func (channelDailyWeightReconcileHandler) Run(ctx context.Context, task *model.SystemTask, runnerID string) {
	if common.IsSatellite() {
		finishSystemTaskHandler(task, runnerID, model.SystemTaskStatusFailed, nil, errors.New("daily weight reconciliation requires the primary node"))
		return
	}
	processed, err := service.ReconcileChannelDailyWeights(ctx, time.Now())
	status := model.SystemTaskStatusSucceeded
	if err != nil {
		status = model.SystemTaskStatusFailed
	}
	finishSystemTaskHandler(task, runnerID, status, map[string]int{"processed": processed}, err)
}
