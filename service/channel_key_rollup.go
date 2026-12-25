package service

import (
	"context"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
)

// Bump the version if the source filter, cost rules or the Key/flow dimensions
// change. Snapshots deliberately contain no log bodies, secrets, Key previews,
// account balances or per-second details. Labels come from the current channel.
const channelKeySnapshotVersion = 2

type channelKeySnapshotRoute struct {
	Route  channelKeyFlowRoute
	Amount channelKeyFlowAmount
}

type channelKeySnapshot struct {
	Version     int
	Channel     int
	Type        int
	Hour        int64
	BuiltAt     int64
	Source      model.ChannelKeyDashboardSource
	Amounts     map[string]channelKeyDashboardAmount
	Flow        []channelKeySnapshotRoute
	FlowInvalid bool
	Probes      int64
	Spend       balanceSpendHour
}

func loadChannelKeyHour(ctx context.Context, key channelKeyDashboardKey, channelType int) *channelKeyDashboardHour {
	if channelType != constant.ChannelTypeDeepSeek {
		return nil
	}
	raw := model.LoadChannelKeySnapshot(ctx, key.logs, key.channel, key.hour)
	var saved channelKeySnapshot
	if len(raw) == 0 || common.Unmarshal(raw, &saved) != nil || saved.Version != channelKeySnapshotVersion ||
		saved.Channel != key.channel || saved.Hour != key.hour || saved.Type != channelType || saved.Source.Count <= 0 ||
		saved.Source.FirstID <= 0 || saved.Source.LastID < saved.Source.FirstID || saved.BuiltAt <= 0 ||
		len(saved.Amounts) > 2048 || len(saved.Flow) > 20000 || saved.Probes < 0 || len(saved.Spend.Cuts) > 256 ||
		len(saved.Spend.ByKey)*(len(saved.Spend.Cuts)+1) > 16384 {
		return nil
	}
	var count int64
	for _, amount := range saved.Amounts {
		if amount.Cost < 0 || amount.Tokens < 0 || amount.KnownCost < 0 || amount.UnknownCost < 0 || amount.UnknownTokens < 0 ||
			amount.Estimated < 0 || amount.Estimated > amount.UnknownCost || amount.ConfirmedFree < 0 || amount.ConfirmedFree > amount.KnownCost {
			return nil
		}
		count += amount.KnownCost + amount.UnknownCost
	}
	count += saved.Probes
	if count != saved.Source.Count {
		return nil
	}
	if saved.Spend.ByKey != nil {
		var requests int64
		for _, rows := range saved.Spend.ByKey {
			if len(rows) != len(saved.Spend.Cuts)+1 {
				return nil
			}
			for _, r := range rows {
				if r.Amount.IsNegative() || r.Estimated < 0 || r.Estimated > r.Unknown || r.Free < 0 || r.Free+r.Unknown > r.Requests {
					return nil
				}
				requests += r.Requests
			}
		}
		if requests != count {
			return nil
		}
	}
	hour := &channelKeyDashboardHour{
		builtAt: time.Unix(saved.BuiltAt, 0), source: saved.Source, count: count, channelType: channelType,
		amounts: saved.Amounts, flow: make(map[channelKeyFlowRoute]channelKeyFlowAmount, len(saved.Flow)),
		flowInvalid: saved.FlowInvalid, persisted: true, probes: saved.Probes, spend: saved.Spend,
	}
	for _, cell := range saved.Flow {
		if cell.Amount.Count <= 0 || cell.Amount.Tokens < 0 || cell.Amount.Quota < 0 {
			return nil
		}
		hour.flow[cell.Route] = cell.Amount
	}
	return hour
}

func storeChannelKeyHour(ctx context.Context, key channelKeyDashboardKey, work *channelKeyDashboardHour) bool {
	if !model.ChannelKeySnapshotsEnabled(key.logs) || work.channelType != constant.ChannelTypeDeepSeek ||
		!common.IsMasterNode || !common.ComponentEnabled(common.ComponentJobs) || work.count == 0 || work.flowLimited ||
		key.hour+3600 > time.Now().Unix() || key.hour < time.Now().Add(-31*24*time.Hour).Unix() {
		return false
	}
	saved := channelKeySnapshot{Version: channelKeySnapshotVersion, Channel: key.channel, Hour: key.hour, Type: work.channelType,
		Source: work.source, BuiltAt: work.builtAt.Unix(), Amounts: work.amounts, FlowInvalid: work.flowInvalid, Probes: work.probes, Spend: work.spend,
		Flow: make([]channelKeySnapshotRoute, 0, len(work.flow))}
	for route, amount := range work.flow {
		saved.Flow = append(saved.Flow, channelKeySnapshotRoute{Route: route, Amount: amount})
	}
	raw, err := common.Marshal(saved)
	if err != nil || len(raw) > 1<<20 {
		return false
	}
	if err = model.StoreChannelKeySnapshot(ctx, key.logs, key.channel, key.hour, raw); err != nil {
		if ctx.Err() == nil {
			common.SysError(common.LogText("Failed to save channel Key dashboard snapshot for channel %d, hour %d", key.channel, key.hour))
		}
		return false
	}
	return true
}

// A transaction that commits out of order changes the prefix count. On
// PostgreSQL also require the prefix row versions to be unchanged. On engines
// without a cheap row version retain the bounded ten-minute rebuild.
func (hour *channelKeyDashboardHour) canExtend(source model.ChannelKeyDashboardSource, channelType int, detailed bool) bool {
	if hour == nil || hour.channelType != channelType || detailed && !hour.detailed || source.PrefixCount != hour.count {
		return false
	}
	if hour.source.RowVersion > 0 && !hour.flowLimited {
		return hour.source.RowVersion == source.PrefixVersion
	}
	return time.Since(hour.builtAt) < 10*time.Minute && (source.Revision == hour.source.Revision || source.LastID > hour.source.LastID)
}

// Only the jobs owner preloads DeepSeek hours. HTTP queries and background
// work share a single reader, the same per-hour queue and the same memory caps.
func StartChannelKeyDashboard(ctx context.Context) {
	if !common.IsMasterNode || !common.ComponentEnabled(common.ComponentJobs) || common.IsSatellite() || !model.DashboardFinanceRollupEnabled() {
		return
	}
	channelKeyDashboardCache.once.Do(func() {
		if common.RedisEnabled && common.RDB != nil {
			monitoringReports.start(ctx)
		}
		go channelKeyDashboardWorker(ctx, true)
	})
}

func warmChannelKeyHours(ctx context.Context, now time.Time, history, startup bool) {
	poll, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	ids, err := model.ListDeepSeekDashboardChannels(poll)
	if err != nil {
		return
	}
	current := now.Unix() / 3600 * 3600
	for _, id := range ids {
		for _, hours := range []int{24, 168, 720} {
			monitoringReports.request(id, hours, true)
		}
		// The current calendar day always ends in a partial hour. Build its
		// seconds up front so a moving end time does not invalidate the rest.
		channelKeyDashboardHours(id, current, current+1)
		// Load the full cache at startup. Keep the recently closed hour hot
		// for late imports and rotate through older hours in smaller groups.
		// Interactive reads still request their entire range. Routing still
		// verifies every prefix against live rows before applying weights.
		if history && common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
			if startup {
				channelKeyDashboardHours(id, current-47*3600, current)
				continue
			}
			channelKeyDashboardHours(id, current-3600, current)
			for hour := current - 2*3600; hour >= current-47*3600; hour -= 3600 {
				if hour/3600%8 == now.Unix()/60%8 {
					channelKeyDashboardHours(id, hour, hour+3600)
				}
			}
		}
	}
	if history {
		if err := model.PruneChannelKeySnapshots(poll, model.LOG_DB, current-31*24*3600); err != nil && poll.Err() == nil {
			common.SysError(common.LogText("Failed to prune expired channel Key dashboard snapshots"))
		}
	}
}
