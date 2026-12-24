package service

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/shopspring/decimal"
)

type dailyBalanceAccount struct {
	model.ChannelDailyAccountUsage
	first              dailyBalancePoint
	last               dailyBalancePoint
	usage              decimal.Decimal
	versions           map[string]bool
	successfulRequests int64
	errorRequests      int64
}

type dailyBalancePoint struct {
	amount, currency, evidence string
	at                         int64
}

// ReconcileChannelDailyWeights runs under its own background task lease.
// Trace uploads and live relay admission are deliberately not dependencies.
func ReconcileChannelDailyWeights(ctx context.Context, now time.Time) (int, error) {
	if common.IsSatellite() {
		return 0, nil
	}
	started := time.Now()
	local := now.In(time.FixedZone("Asia/Shanghai", 8*60*60))
	end := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, local.Location()).Unix()
	start := end - 24*3600
	day := time.Unix(start, 0).In(local.Location()).Format("2006-01-02")
	channels, err := model.ListDailyBalanceWeightChannels(ctx)
	if err != nil {
		return 0, err
	}
	complete, err := dailyWeightLogsComplete(now.Unix(), start, end+120)
	if err != nil {
		return 0, err
	}
	processed := 0
	var failures error
	for _, channel := range channels {
		config := channel.ChannelInfo.DailyBalanceWeighting
		if config == nil || !config.Enabled {
			continue
		}
		previous := channel.ChannelInfo.DailyBalanceWeights
		applied := previous != nil && previous.AppliedDay != "" && len(previous.Weights) > 0
		rolling, handled, err := rollingBalanceWeights(ctx, channel, now.Unix())
		if err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		if handled {
			if rolling == nil {
				continue
			}
			rolling.Day = day
			if rolling.Status == "ready" {
				// A balance read may complete during projection. Stamp the decision
				// at publication, while keeping the caller's clock for replays.
				rolling.AppliedSource, rolling.AppliedAt = rolling.Source, now.Add(time.Since(started)).Unix()
				rolling.AppliedStartedAt, rolling.AppliedEndedAt = rolling.StartedAt, rolling.EndedAt
				// Keep the daily spend period stable across all intra-day
				// updates. Never reset pending reservations on a weight change.
				rolling.AppliedDay = day
			}
			if err := model.SaveChannelDailyWeights(ctx, channel, rolling); err != nil {
				failures = errors.Join(failures, err)
				continue
			}
			processed++
			continue
		}
		if previous != nil && previous.Day == day {
			// Late usage can replace provisional weights, but a full-day scan
			// must not run on every five-minute heartbeat.
			if previous.PendingUsage() {
				if now.Unix()-previous.CheckedAt < 6*3600 {
					continue
				}
			} else if applied && previous.AppliedSource != "history_24h" &&
				previous.Status != "waiting_logs" && previous.Status != "waiting_boundaries" {
				continue
			}
		}
		result := &model.ChannelDailyWeightResult{Day: day, Source: "calendar_day", CheckedAt: now.Unix(), Status: "waiting_logs"}
		if !common.LogConsumeEnabled || model.DailyWeightLogGapAt() >= start {
			result.Status = "usage_incomplete"
		} else if complete {
			result, err = reconcileDailyWeightChannel(ctx, channel, start, end, now.Unix())
			if err != nil {
				failures = errors.Join(failures, err)
				continue
			}
			result.Day = day
		}
		// Seed while waiting for the first day's evidence. Do not override
		// a known gap, recharge or balance mismatch with a looser estimate.
		if !applied && (result.Status == "waiting_boundaries" || result.Status == "waiting_logs") {
			result, err = reconcileHistoricalDailyWeights(ctx, channel, now.Unix())
			if err != nil {
				failures = errors.Join(failures, err)
				continue
			}
			result.Day = day
		}
		if result.Status == "ready" {
			result.AppliedDay, result.AppliedSource = day, result.Source
			result.AppliedStartedAt, result.AppliedEndedAt = result.StartedAt, result.EndedAt
		}
		if err := model.SaveChannelDailyWeights(ctx, channel, result); err != nil {
			failures = errors.Join(failures, err)
			continue
		}
		processed++
	}
	return processed, failures
}

func dailyWeightLogsComplete(now, start, boundary int64) (bool, error) {
	return dailyWeightLogEvidenceComplete(now, start, boundary, false)
}

func dailyWeightLogEvidenceComplete(now, start, boundary int64, historical bool) (bool, error) {
	// Let post-midnight in-flight inserts and heartbeat snapshots settle first.
	if now < boundary+180 {
		return false, nil
	}
	var peers map[string]string
	if value := os.Getenv("SATELLITE_SYNC_NODES"); value != "" {
		if err := common.UnmarshalJsonStr(value, &peers); err != nil {
			return false, err
		}
	}
	instances, err := model.ListSystemInstances()
	if err != nil {
		return false, err
	}
	for peer := range peers {
		found := false
		for _, instance := range instances {
			if instance.NodeName != peer || instance.LastSeenAt < now-model.SystemInstanceStaleAfterSeconds {
				continue
			}
			found = true
			var info SystemInstanceInfo
			if err := common.UnmarshalJsonStr(instance.Info, &info); err != nil || info.SatelliteSync == nil {
				return false, nil
			}
			if logging := info.ConsumeLogging; historical {
				// Legacy observations predate the new logging-since heartbeat.
				// This is provisional evidence, not proof of continuous recording.
				if logging != nil && !logging.Enabled {
					return false, nil
				}
			} else if logging == nil || !logging.Enabled || logging.Since <= 0 || logging.Since > start {
				return false, nil
			}
			lane := info.SatelliteSync.Logs
			ready := lane.PendingCount != nil && lane.OldestPendingAt != nil && lane.UpdatedAt >= boundary &&
				lane.ErrorCode == "" &&
				(*lane.PendingCount == 0 || *lane.OldestPendingAt >= boundary)
			if !ready {
				return false, nil
			}
		}
		if !found {
			return false, nil
		}
	}
	return true, nil
}

// Existing native DeepSeek monitoring balances in this fork are normalized to
// CNY. Using them provisionally retains their stored precision and their batch
// timestamp; it does not claim an original provider currency or midnight read.
func dailyWeightBalancePoint(key model.ChannelKeyBalance, sample model.ChannelBalanceSample, historical bool) (dailyBalancePoint, bool) {
	if key.Error != "" {
		return dailyBalancePoint{}, false
	}
	if key.RawBalance != "" || key.RawCurrency != "" {
		if len(key.RawBalance) > 64 {
			return dailyBalancePoint{}, false
		}
		amount, err := decimal.NewFromString(key.RawBalance)
		if err != nil || amount.Exponent() < -324 || amount.Exponent() > 308 ||
			(key.RawCurrency != "CNY" && key.RawCurrency != "USD") || key.ObservedAt <= 0 {
			return dailyBalancePoint{}, false
		}
		return dailyBalancePoint{amount: amount.String(), currency: key.RawCurrency, at: key.ObservedAt, evidence: "provider_native"}, true
	}
	if !historical || key.Balance == nil || sample.CheckedAt <= 0 || math.IsNaN(*key.Balance) || math.IsInf(*key.Balance, 0) {
		return dailyBalancePoint{}, false
	}
	return dailyBalancePoint{amount: decimal.NewFromFloat(*key.Balance).String(), currency: "CNY", at: sample.CheckedAt, evidence: "normalized_cny_history"}, true
}

func reconcileHistoricalDailyWeights(ctx context.Context, channel *model.Channel, now int64) (*model.ChannelDailyWeightResult, error) {
	result := &model.ChannelDailyWeightResult{Source: "history_24h", CheckedAt: now, Status: "incomplete_history"}
	identities, err := channel.BalanceHistoryIdentityByKey()
	if err != nil {
		return nil, err
	}
	// At most two days of small balance records, not request bodies. Require a
	// common pair of complete checks, rather than mixing unrelated Key periods.
	samples, err := model.ListChannelBalanceSamples(channel.Id, now-48*3600, now-180, 10000)
	if err != nil {
		return nil, err
	}
	if len(samples) == 10000 || len(identities) == 0 {
		return result, nil
	}
	if err := model.PopulateChannelBalanceHistoryIdentities(channel, samples); err != nil {
		return nil, err
	}
	slices.SortStableFunc(samples, func(a, b model.ChannelBalanceSample) int {
		if a.CheckedAt < b.CheckedAt {
			return -1
		}
		if a.CheckedAt > b.CheckedAt {
			return 1
		}
		return 0
	})
	endIndex, endEarliest := -1, int64(0)
	for index := len(samples) - 1; index >= 0; index-- {
		sample := samples[index]
		if !sample.Success || sample.Partial {
			continue
		}
		points := make(map[string]dailyBalancePoint, len(sample.KeyBalances))
		for _, key := range sample.KeyBalances {
			if point, ok := dailyWeightBalancePoint(key, sample, true); ok && point.at <= now-180 {
				points[key.HistoryIdentity] = point
			}
		}
		earliest, latest, complete, matched := now, int64(0), true, 0
		for _, identity := range identities {
			point, ok := points[identity]
			if !ok {
				complete = false
				continue
			}
			matched++
			earliest, latest = min(earliest, point.at), max(latest, point.at)
		}
		if matched == 0 || (endIndex < 0 && !complete) {
			continue
		}
		if endIndex < 0 {
			endIndex, endEarliest = index, earliest
			continue
		}
		if endEarliest-latest < 24*3600 {
			continue
		}
		if samples[endIndex].CheckedAt-sample.CheckedAt > 30*3600 {
			return result, nil
		}
		return reconcileDailyWeightSamples(ctx, channel, sample.CheckedAt, samples[endIndex].CheckedAt, now, samples[index:endIndex+1], true)
	}
	return result, nil
}

func reconcileDailyWeightChannel(ctx context.Context, channel *model.Channel, start, end, now int64) (*model.ChannelDailyWeightResult, error) {
	samples, err := model.ListChannelBalanceSamples(channel.Id, start, now, 10000)
	if err != nil {
		return nil, err
	}
	return reconcileDailyWeightSamples(ctx, channel, start, end, now, samples, false)
}

func reconcileDailyWeightSamples(ctx context.Context, channel *model.Channel, start, end, now int64, samples []model.ChannelBalanceSample, historical bool) (*model.ChannelDailyWeightResult, error) {
	result := &model.ChannelDailyWeightResult{CheckedAt: now, Status: "waiting_boundaries", Source: "calendar_day"}
	if historical {
		result.Source, result.Status = "history_24h", "incomplete_history"
	}
	identities, err := channel.BalanceHistoryIdentityByKey()
	if err != nil {
		return nil, err
	}
	config := channel.ChannelInfo.DailyBalanceWeighting
	if config == nil || !config.Enabled || len(identities) == 0 {
		result.Status = "configuration_changed"
		return result, nil
	}
	if len(samples) == 10000 {
		result.Status = "incomplete_history"
		return result, nil
	}
	// The bootstrap path must use the same shared-account evidence as the
	// live projector. Never rewrite the raw observations used for auditing.
	samples = slices.Clone(samples)
	known := map[string]string{}
	for id, group := range channel.DashboardSharedAccounts(start / 3600 * 3600) {
		known[identities[id]] = group
	}
	alignSharedBalances(samples, known)
	accounts := make(map[string]*dailyBalanceAccount)
	accountForKey := make(map[string]*dailyBalanceAccount, len(identities))
	keyConfigs, _, err := channel.KeyConfiguration()
	if err != nil {
		return nil, err
	}
	enabled := make(map[string]bool, len(keyConfigs))
	for _, key := range keyConfigs {
		enabled[key.KeyIdentity] = key.Status == common.ChannelStatusEnabled
	}
	currency := ""
	for _, identity := range slices.Sorted(maps.Keys(identities)) {
		history := identities[identity]
		row := &dailyBalanceAccount{versions: map[string]bool{}}
		for _, sample := range samples {
			for _, key := range sample.KeyBalances {
				if key.HistoryIdentity != history {
					continue
				}
				point, ok := dailyWeightBalancePoint(key, sample, historical)
				if !ok || (!historical && (key.ObservedAt < key.BoundaryAt || key.ObservedAt > key.BoundaryAt+120)) {
					continue
				}
				boundary := key.BoundaryAt
				if historical {
					boundary = sample.CheckedAt
				}
				if boundary == start && row.first.at == 0 {
					row.first = point
				}
				if boundary == end && row.last.at == 0 {
					row.last = point
				}
			}
		}
		if row.first.at == 0 || row.last.at == 0 {
			if historical {
				row.Account, row.Status, row.Evidence = "retained:"+identity, "incomplete_history", "retained_target_share"
				row.KeyIdentities = []string{identity}
				row.EndBalance, row.Currency, row.EndedAt = row.last.amount, row.last.currency, row.last.at
				accounts[row.Account], accountForKey[identity] = row, row
				continue
			}
			return result, nil
		}
		row.StartBalance, row.EndBalance = row.first.amount, row.last.amount
		row.StartedAt, row.EndedAt, row.Currency = row.first.at, row.last.at, row.first.currency
		row.Evidence = row.first.evidence
		if row.last.evidence == "normalized_cny_history" {
			row.Evidence = row.last.evidence
		}
		if (row.Currency != "CNY" && row.Currency != "USD") || row.Currency != row.last.currency {
			result.Status = "currency_changed"
			return result, nil
		}
		previous, err := decimal.NewFromString(row.StartBalance)
		if err != nil {
			return nil, err
		}
		last, err := decimal.NewFromString(row.EndBalance)
		if err != nil {
			return nil, err
		}
		if currency != "" && currency != row.Currency {
			result.Status = "currency_changed"
			return result, nil
		}
		currency = row.Currency
		// User-selected heuristic: both midnight balances and currency must
		// match. Equal balances are not a provider-confirmed account identity.
		account := row.Currency + ":" + previous.String() + ":" + last.String()
		for _, sample := range samples {
			for _, key := range sample.KeyBalances {
				if key.HistoryIdentity != history {
					continue
				}
				point, ok := dailyWeightBalancePoint(key, sample, historical)
				if !ok || point.at <= row.StartedAt || point.at > row.EndedAt {
					continue
				}
				balance, err := decimal.NewFromString(point.amount)
				if err != nil || point.currency != row.Currency || balance.GreaterThan(previous) {
					result.Status = "balance_increased"
					return result, nil
				}
				previous = balance
			}
		}
		if existing := accounts[account]; existing != nil {
			row = existing
		} else {
			row.Account = fmt.Sprintf("%d", len(accounts)+1)
			accounts[account] = row
		}
		row.KeyIdentities = append(row.KeyIdentities, identity)
		accountForKey[identity] = row
	}
	usageStart, usageEnd := end+120, start
	for _, account := range accounts {
		if account.Status == "incomplete_history" {
			continue
		}
		usageStart = min(usageStart, account.StartedAt)
		usageEnd = max(usageEnd, account.EndedAt)
	}
	result.StartedAt, result.EndedAt = usageStart, usageEnd
	if historical {
		complete, err := dailyWeightLogEvidenceComplete(now, usageStart, usageEnd, true)
		if err != nil {
			return nil, err
		}
		if !complete {
			result.Status = "waiting_logs"
			return result, nil
		}
	}
	cursorAt, afterID := usageStart, 0
	for {
		pageCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		logs, err := model.ListChannelDailyUsagePage(pageCtx, channel.Id, cursorAt, usageEnd, afterID)
		cancel()
		if err != nil {
			return nil, err
		}
		for _, log := range logs {
			var metadata struct {
				Admin struct {
					Identity string `json:"official_usage_key_identity"`
					Routing  struct {
						Identity string `json:"key_identity"`
					} `json:"key_routing"`
				} `json:"admin_info"`
			}
			if err := common.UnmarshalJsonStr(log.Other, &metadata); err != nil {
				result.Status = "usage_incomplete"
				return result, nil
			}
			identity := metadata.Admin.Identity
			if identity == "" {
				identity = metadata.Admin.Routing.Identity
			}
			row := accountForKey[identity]
			if row == nil {
				result.Status = "usage_incomplete"
				return result, nil
			}
			if log.CreatedAt < row.StartedAt || log.CreatedAt >= row.EndedAt {
				continue
			}
			if log.Type == model.LogTypeError {
				row.errorRequests++
			}
			row.Requests++
			if historical && row.Status == "incomplete_history" {
				row.UnconfirmedRequests++
				continue
			}
			costLog := DeepSeekOfficialLogCost
			if historical {
				costLog = DeepSeekHistoricalOfficialLogCost
			}
			cost, quote, err := costLog(&log, row.Currency)
			if err != nil {
				if historical && log.Type != model.LogTypeError {
					row.Status, row.Evidence = "incomplete_history", "retained_target_share"
				} else {
					// The account is known. Deduct only verified official costs
					// and expose its remaining balance drop as an upper bound.
					row.UnconfirmedRequests++
				}
				continue
			}
			row.usage = row.usage.Add(cost)
			if historical && (!log.IsStream || log.Type == model.LogTypeError) {
				row.EstimatedRequests++
			}
			if log.Type != model.LogTypeError {
				row.successfulRequests++
			}
			row.versions[quote.Version] = true
		}
		if len(logs) < 256 {
			break
		}
		last := logs[len(logs)-1]
		cursorAt, afterID = last.CreatedAt, last.Id
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	var pricedRequests int64
	unconfirmed := false
	for _, row := range accounts {
		unconfirmed = unconfirmed || row.UnconfirmedRequests > 0
		if row.successfulRequests == 0 && (row.UnconfirmedRequests > 0 || historical && row.errorRequests > 0) {
			// Without any verifiable usage, a busy account could appear to
			// have spent its entire balance externally. Preserve its share.
			row.Status, row.Evidence = "incomplete_history", "retained_target_share"
		}
		if row.Status != "incomplete_history" {
			pricedRequests += row.successfulRequests
		}
	}
	maxPerKey := decimal.Zero
	perKey := make(map[string]decimal.Decimal, len(identities))
	retainedKeys := make(map[string]bool)
	for _, account := range slices.Sorted(maps.Keys(accounts)) {
		row := accounts[account]
		if row.Status == "incomplete_history" {
			for _, identity := range row.KeyIdentities {
				retainedKeys[identity] = true
			}
			result.Accounts = append(result.Accounts, row.ChannelDailyAccountUsage)
			continue
		}
		first, err := decimal.NewFromString(row.StartBalance)
		if err != nil {
			return nil, err
		}
		last, err := decimal.NewFromString(row.EndBalance)
		if err != nil {
			return nil, err
		}
		external := first.Sub(last).Sub(row.usage)
		row.GatewayUsage, row.ExternalUsage = row.usage.String(), external.String()
		row.ExternalUsageUpperBound = row.UnconfirmedRequests > 0 || historical && unconfirmed
		row.PriceVersions = slices.Sorted(maps.Keys(row.versions))
		row.Status = "ready"
		if external.IsNegative() {
			row.Status = "balance_mismatch"
			result.Status = "balance_mismatch"
		} else {
			active := 0
			for _, identity := range row.KeyIdentities {
				if enabled[identity] {
					active++
				}
			}
			share := decimal.Zero
			if active > 0 {
				share = external.Div(decimal.NewFromInt(int64(active)))
			}
			for _, identity := range row.KeyIdentities {
				perKey[identity] = decimal.Zero
				if enabled[identity] {
					perKey[identity] = share
				}
			}
			if share.GreaterThan(maxPerKey) {
				maxPerKey = share
			}
		}
		result.Accounts = append(result.Accounts, row.ChannelDailyAccountUsage)
	}
	if result.Status == "balance_mismatch" {
		return result, nil
	}
	if pricedRequests == 0 && (historical || unconfirmed) {
		result.Status = "usage_incomplete"
		return result, nil
	}
	if !maxPerKey.IsPositive() {
		result.Status = "no_external_usage"
		return result, nil
	}
	if len(retainedKeys) > 0 {
		if !historical {
			keys := channel.GetKeys()
			for i, key := range keyConfigs {
				keyConfigs[i].RoutingWeight = channel.EffectiveRoutingWeightForKey(keys[key.KeyIndex])
			}
		}
		// Keep incomplete-history credentials' original target shares. Scaling
		// only the measured Keys to 1000 would otherwise silently starve a newly
		// added Key whose previous target was, for example, one twelfth.
		originalMeasuredWeight, measuredTotal := decimal.Zero, decimal.Zero
		for _, key := range keyConfigs {
			if !enabled[key.KeyIdentity] {
				continue
			}
			if !retainedKeys[key.KeyIdentity] {
				originalMeasuredWeight = originalMeasuredWeight.Add(decimal.NewFromInt(int64(key.RoutingWeight)))
				measuredTotal = measuredTotal.Add(perKey[key.KeyIdentity])
			}
		}
		if !measuredTotal.IsPositive() || !originalMeasuredWeight.IsPositive() {
			result.Status = "no_external_usage"
			return result, nil
		}
		maxPerKey = decimal.Zero
		for _, key := range keyConfigs {
			share := decimal.Zero
			if enabled[key.KeyIdentity] {
				if retainedKeys[key.KeyIdentity] {
					share = decimal.NewFromInt(int64(key.RoutingWeight))
				} else {
					share = perKey[key.KeyIdentity].Div(measuredTotal).Mul(originalMeasuredWeight)
				}
			}
			perKey[key.KeyIdentity] = share
			maxPerKey = decimal.Max(maxPerKey, share)
		}
	}
	result.Weights = make(map[string]int, len(perKey))
	for identity, share := range perKey {
		// The existing scheduler accepts integer weights 1..1000. Keep a
		// minimum share for idle accounts without treating unknown usage as 0.
		weight := share.Div(maxPerKey).Mul(decimal.NewFromInt(1000)).Round(0)
		result.Weights[identity] = max(1, int(weight.IntPart())) // bounded by 1000
	}
	result.Status = "ready"
	return result, nil
}
