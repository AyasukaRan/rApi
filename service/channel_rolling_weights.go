package service

import (
	"cmp"
	"context"
	"maps"
	"math"
	"slices"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/shopspring/decimal"
)

type balanceRound struct {
	at     int64
	points map[string]dailyBalancePoint
}

// Only the primary's leased job reads the projection. A short range without
// usable observations may bootstrap from the old daily calculation, but a
// previously applied rolling target must never revert to yesterday's weights.
func rollingBalanceWeights(ctx context.Context, channel *model.Channel, now int64) (*model.ChannelDailyWeightResult, bool, error) {
	if channel.Status != common.ChannelStatusEnabled || channel.Type != constant.ChannelTypeDeepSeek ||
		!channel.ChannelInfo.IsMultiKey || channel.ChannelInfo.MultiKeyMode != constant.MultiKeyModeWeightedUsage ||
		channel.CheckBalanceQueryEnabled() != nil {
		return nil, true, nil
	}
	previous := channel.ChannelInfo.DailyBalanceWeights
	rolling := previous != nil && previous.AppliedSource == model.RollingBalanceSource
	result := &model.ChannelDailyWeightResult{CheckedAt: now, Source: model.RollingBalanceSource, Status: "waiting_samples"}
	// Allow in-flight usage and the log lane to settle, independently of
	// trace uploads. Ignore the new, still immature balance observation.
	samples, err := model.ListChannelBalanceSamples(channel.Id, now-26*3600, now-180, 1024)
	if err != nil {
		return nil, true, err
	}
	if len(samples) < 2 || len(samples) == 1024 || samples[len(samples)-1].CheckedAt < now-900 {
		if rolling {
			return result, true, nil
		}
		return nil, false, nil
	}
	last := samples[len(samples)-1]
	if rolling && last.CheckedAt-previous.AppliedEndedAt < 240 {
		return nil, true, nil
	}
	if !last.Success || last.Partial || !channel.MatchesBalanceConfiguration(last.ConfigurationHash) {
		return result, true, nil
	}
	identities, err := channel.BalanceHistoryIdentityByKey()
	if err != nil {
		return nil, true, err
	}
	// Never cross a credential edit, a failed observation or a missing
	// collection interval. Older hourly observations remain usable while
	// the new five-minute cadence fills its first day.
	start := len(samples) - 1
	for start > 0 {
		older := samples[start-1]
		if older.ConfigurationHash != last.ConfigurationHash || !older.Success || older.Partial || samples[start].CheckedAt-older.CheckedAt > 4200 {
			break
		}
		start--
	}
	samples = samples[start:]
	if err := model.PopulateChannelBalanceHistoryIdentities(channel, samples); err != nil {
		return nil, true, err
	}
	known := map[string]string{}
	for id, group := range channel.DashboardSharedAccounts(last.CheckedAt / 3600 * 3600) {
		known[identities[id]] = group
	}
	alignSharedBalances(samples, known)
	rounds := make([]balanceRound, 0, len(samples))
	currency := ""
	for _, sample := range samples {
		r := balanceRound{at: sample.CheckedAt, points: make(map[string]dailyBalancePoint, len(identities))}
		for _, key := range sample.KeyBalances {
			point, ok := dailyWeightBalancePoint(key, sample, false)
			if !ok || point.at > r.at || r.at-point.at > 120 {
				continue
			}
			if currency != "" && point.currency != currency {
				result.Status = "currency_changed"
				return result, true, nil
			}
			currency = point.currency
			r.points[key.HistoryIdentity] = point
		}
		complete := true
		for _, history := range identities {
			if r.points[history].at == 0 {
				complete = false
				break
			}
		}
		if !complete {
			rounds = nil
			continue
		}
		rounds = append(rounds, r)
	}
	if len(identities) == 0 || len(rounds) < 2 {
		return result, true, nil
	}
	windows, reason := rollingWindows(rounds)
	if len(windows) == 0 {
		result.Status = reason
		return result, true, nil
	}
	first := rounds[windows[len(windows)-1].index]
	from, to := first.at, int64(0)
	for _, id := range identities {
		from = min(from, first.points[id].at)
		to = max(to, rounds[len(rounds)-1].points[id].at)
	}
	if !common.LogConsumeEnabled || model.DailyWeightLogGapAt() >= from {
		result.Status = "usage_incomplete"
		return result, true, nil
	}
	complete, err := dailyWeightLogsComplete(now, from, to)
	if err != nil {
		return nil, true, err
	}
	result.Status = "waiting_logs"
	if !complete {
		return result, true, nil
	}
	// Whole projection hours already contain exact cuts at provider reads.
	// Never request raw per-second history for these three moving windows.
	begin := from / 3600 * 3600
	hours, status := channelKeyDashboardHours(channel.Id, begin, (to+3599)/3600*3600)
	if status != "" {
		return result, true, nil
	}
	for hour := begin; hour < to; hour += 3600 {
		data := hours[hour]
		if data == nil || data.channelType != channel.Type {
			return result, true, nil
		}
		current, err := model.ChannelKeySpendCurrent(ctx, channel.Id, hour, to, data.source)
		if err != nil {
			return nil, true, err
		}
		if !current {
			return result, true, nil
		}
		for id := range data.spend.ByKey {
			if identities[id] != "" {
				continue
			}
			other, ok := data.spend.span(hour, from, to, id, currency)
			if !ok || other.Requests > 0 {
				result.Status = "usage_incomplete"
				return result, true, nil
			}
		}
	}
	views, _, err := channel.KeyConfiguration()
	if err != nil {
		return nil, true, err
	}
	active := map[string]int{}
	keys := channel.GetKeys()
	for _, view := range views {
		if view.Status == common.ChannelStatusEnabled {
			active[view.KeyIdentity] = channel.EffectiveRoutingWeightForKey(keys[view.KeyIndex])
		}
	}
	if len(active) == 0 {
		return result, true, nil
	}
	return buildRollingTargets(now, rounds, windows, hours, identities, active, currency), true, nil
}

type rollingWindow struct {
	index  int
	hours  int
	weight float64
}

// Pick real end points. Only windows wholly after the latest recharge can
// contribute. Renormalize the remaining weights instead of inventing a zero.
func rollingWindows(rounds []balanceRound) ([]rollingWindow, string) {
	end := rounds[len(rounds)-1]
	start := 0
	reason := "waiting_samples"
	for i := 1; i < len(rounds); i++ {
		for id, point := range rounds[i].points {
			prev := rounds[i-1].points[id]
			amount, _ := decimal.NewFromString(point.amount)
			before, _ := decimal.NewFromString(prev.amount)
			if point.at <= prev.at || amount.GreaterThan(before) {
				start = i
				if amount.GreaterThan(before) {
					reason = "balance_increased"
				}
			}
		}
	}
	var windows []rollingWindow
	for _, window := range []rollingWindow{{hours: 1, weight: 0.5}, {hours: 6, weight: 0.3}, {hours: 24, weight: 0.2}} {
		best := int64(32 * 60)
		if window.hours == 1 {
			best = 10 * 60
		}
		window.index = -1
		for i := start; i < len(rounds)-1; i++ {
			diff := end.at - rounds[i].at - int64(window.hours*3600)
			diff = max(diff, -diff)
			if diff <= best {
				window.index, best = i, diff
			}
		}
		if window.index >= 0 {
			windows = append(windows, window)
		}
	}
	return windows, reason
}

func buildRollingTargets(now int64, rounds []balanceRound, windows []rollingWindow, hours map[int64]*channelKeyDashboardHour, identities map[string]string, active map[string]int, currency string) *model.ChannelDailyWeightResult {
	result := &model.ChannelDailyWeightResult{CheckedAt: now, Source: model.RollingBalanceSource, Status: "usage_incomplete"}
	closing := rounds[len(rounds)-1]
	// Membership must agree across the window boundaries. A single
	// coincident balance is insufficient evidence of a shared account.
	groups := map[string][]string{}
	for id, history := range identities {
		var signature strings.Builder
		signature.WriteString(closing.points[history].amount)
		for _, window := range windows {
			signature.WriteByte('/')
			signature.WriteString(rounds[window.index].points[history].amount)
		}
		groups[signature.String()] = append(groups[signature.String()], id)
	}
	var accounts []model.ChannelDailyAccountUsage
	for _, ids := range groups {
		slices.Sort(ids)
		accounts = append(accounts, model.ChannelDailyAccountUsage{KeyIdentities: ids, Currency: currency, Status: "ready", Evidence: "provider_native"})
	}
	slices.SortFunc(accounts, func(a, b model.ChannelDailyAccountUsage) int {
		return cmp.Compare(a.KeyIdentities[0], b.KeyIdentities[0])
	})
	signal := make([]float64, len(accounts))
	coefficient := 0.0
	reason := "no_external_usage"
	for _, window := range windows {
		opening := rounds[window.index]
		candidates := slices.Clone(accounts)
		total := decimal.Zero
		residuals := make([]decimal.Decimal, len(accounts))
		start, end := opening.at, int64(0)
		mismatch := false
		for i := range candidates {
			acc := &candidates[i]
			acc.Account = strconv.Itoa(i + 1)
			acc.StartedAt, acc.EndedAt = 0, 0
			enabled := false
			for _, id := range acc.KeyIdentities {
				a, b := opening.points[identities[id]], closing.points[identities[id]]
				acc.StartBalance, acc.EndBalance = a.amount, b.amount
				// The representative reading is the last observed shared balance.
				acc.StartedAt, acc.EndedAt = max(acc.StartedAt, a.at), max(acc.EndedAt, b.at)
				enabled = enabled || active[id] > 0
			}
			start, end = min(start, acc.StartedAt), max(end, acc.EndedAt)
			usage, ok := accountSpend(hours, acc.KeyIdentities, currency, acc.StartedAt, acc.EndedAt)
			if !ok || usage.Unknown > 0 && usage.Requests == usage.Unknown+usage.Free {
				return result
			}
			first, _ := decimal.NewFromString(acc.StartBalance)
			last, _ := decimal.NewFromString(acc.EndBalance)
			residual := first.Sub(last).Sub(usage.Amount)
			if residual.IsNegative() {
				mismatch = true
				break
			}
			acc.GatewayUsage, acc.ExternalUsage = usage.Amount.String(), residual.String()
			acc.Requests, acc.UnconfirmedRequests, acc.EstimatedRequests, acc.ConfirmedFreeRequests = usage.Requests, usage.Unknown, usage.Estimated, usage.Free
			acc.ExternalUsageUpperBound = usage.Unknown > 0
			if enabled {
				residuals[i] = residual
				total = total.Add(residual)
			}
		}
		if mismatch {
			reason = "balance_mismatch"
			continue
		}
		if !total.IsPositive() {
			continue
		}
		for i, residual := range residuals {
			share := residual.Div(total).InexactFloat64()
			candidates[i].WindowShares = append(candidates[i].WindowShares, share*100)
			signal[i] += window.weight * share
		}
		accounts = candidates
		coefficient += window.weight
		result.StartedAt, result.EndedAt = start, end
		result.Windows = append(result.Windows, model.ChannelWeightWindow{Hours: window.hours, StartedAt: start, Weight: window.weight})
	}
	if coefficient == 0 {
		result.Status = reason
		return result
	}
	for i := range result.Windows {
		result.Windows[i].Weight /= coefficient
	}
	for i := range signal {
		signal[i] /= coefficient
	}
	result.Accounts = accounts
	result.Weights = smoothedRoutingWeights(accounts, active, signal)
	result.Status = "ready"
	return result
}

// Move halfway toward the mixture, at most three percentage points per
// account and observation, including the scheduler's 1..1000 quantization.
// Use a common interpolation factor so the normalized shares still sum to 1.
func smoothedRoutingWeights(accounts []model.ChannelDailyAccountUsage, active map[string]int, signal []float64) map[string]int {
	previous := make([]float64, len(accounts))
	counts := make([]int, len(accounts))
	total := 0
	for _, v := range active {
		total += v
	}
	alpha := 0.5
	for i, acc := range accounts {
		for _, id := range acc.KeyIdentities {
			if active[id] > 0 {
				counts[i]++
				previous[i] += float64(active[id]) / float64(total)
			}
		}
		if diff := math.Abs(signal[i] - previous[i]); diff > 0 {
			alpha = min(alpha, 0.03/diff)
		}
	}
	weights := maps.Clone(active)
	for range 12 {
		perKey := make([]float64, len(accounts))
		largest := 0.0
		for i := range accounts {
			if counts[i] == 0 {
				continue
			}
			perKey[i] = (previous[i] + alpha*(signal[i]-previous[i])) / float64(counts[i])
			largest = max(largest, perKey[i])
		}
		next := make(map[string]int, len(active))
		sum := 0
		for i, acc := range accounts {
			for _, id := range acc.KeyIdentities {
				if active[id] > 0 {
					next[id] = max(1, min(1000, int(math.Round(perKey[i]*1000/largest))))
					sum += next[id]
				}
			}
		}
		ok := true
		for i, acc := range accounts {
			newWeight := 0
			for _, id := range acc.KeyIdentities {
				newWeight += next[id]
			}
			if math.Abs(float64(newWeight)/float64(sum)-previous[i]) > 0.03+1e-12 {
				ok = false
				break
			}
		}
		if ok {
			weights = next
			total = sum
			break
		}
		alpha *= 0.9
	}
	for i := range accounts {
		share := 0.0
		for _, id := range accounts[i].KeyIdentities {
			share += float64(weights[id]) * 100 / float64(total)
		}
		accounts[i].TargetShare = &share
	}
	return weights
}
