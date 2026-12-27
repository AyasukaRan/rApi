package service

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/shopspring/decimal"
)

type MinuteBillingUsage struct {
	Used       int64 `json:"used"`
	Target     int64 `json:"target"`
	Weighted   bool  `json:"weighted"`
	ObservedAt int64 `json:"observed_at"`
}

// Fixed caps use a precomputed release time. Dynamic caps debit a local
// bucket. Neither admission path waits for storage or another node.
type minuteBillingHold struct {
	limit, daily, until int64
	usage               MinuteBillingUsage
	bucket              *spendBucket
}

var minuteBillingHolds atomic.Pointer[map[int]minuteBillingHold]

func CurrentMinuteBillingUsage(userID int) *MinuteBillingUsage {
	current := minuteBillingHolds.Load()
	if current == nil {
		return nil
	}
	hold, ok := (*current)[userID]
	now := time.Now().Unix()
	if !ok || hold.daily == 0 || hold.daily != model.UserMinuteBillingPace(userID).Daily ||
		now < hold.usage.ObservedAt || now-hold.usage.ObservedAt > 5 || model.DailyQuotaDay(hold.usage.ObservedAt) != model.DailyQuotaDay(now) {
		return nil
	}
	return &hold.usage
}

type minuteSpend struct {
	at, amount int64
}

type minuteBillingWindow struct {
	local                              model.MinuteBillingTotal
	localAt                            int64
	remoteAt, remoteRevision, external int64
	externalReserved                   int64
	spend                              []minuteSpend
	bucket                             *spendBucket
}

// Establish a baseline on activation or after a prolonged outage. Treat a
// delayed settlement as spend when it becomes visible, never charge the
// day's entire total to the first minute.
func (w *minuteBillingWindow) sample(now int64, total *model.MinuteBillingTotal, observedAt int64, remote model.DailyQuotaAnchor, limit int64) int64 {
	if now < w.localAt {
		*w = minuteBillingWindow{}
	}
	var delta int64
	if total != nil {
		if w.localAt != 0 && now-w.localAt < 60 {
			delta = total.Today + total.Previous - w.local.Today
			if model.DailyQuotaDay(now) == model.DailyQuotaDay(w.localAt) {
				delta -= w.local.Previous
			}
		}
		w.localAt, w.local = now, *total
	}
	// Subtract the amount the primary has acknowledged for this very
	// satellite. That contribution is already counted in the local total.
	if observedAt > w.remoteAt && observedAt >= now-5 && observedAt <= now+5 {
		day := model.DailyQuotaDay(observedAt)
		prior := model.DailyQuotaDay(w.remoteAt)
		if day != prior || remote.Revision >= w.remoteRevision {
			external := remote.Used - remote.OwnUsed
			if w.remoteAt != 0 && observedAt-w.remoteAt < 60 {
				delta += external
				if day == prior {
					delta -= w.external
				}
			}
			w.remoteAt, w.remoteRevision, w.external = observedAt, remote.Revision, external
			w.externalReserved = remote.Reserved - remote.OwnReserved
		}
	}
	for len(w.spend) > 0 && w.spend[0].at <= now-60 {
		w.spend = w.spend[1:]
	}
	// A correction may release existing capacity but cannot build credit
	// against new work after the corrected charges have expired.
	for delta < 0 && len(w.spend) > 0 {
		last := &w.spend[len(w.spend)-1]
		released := min(last.amount, -delta)
		last.amount -= released
		delta += released
		if last.amount == 0 {
			w.spend = w.spend[:len(w.spend)-1]
		}
	}
	if delta > 0 {
		w.spend = append(w.spend, minuteSpend{at: now, amount: delta})
	}
	return w.releaseAt(limit)
}

func (w *minuteBillingWindow) releaseAt(limit int64) int64 {
	if limit <= 0 {
		return 0
	}
	// Walk backwards to find the first expiration that will release the
	// limit. This also bounds the lifetime of a denial if sampling stops.
	for i := len(w.spend) - 1; i >= 0; i-- {
		limit -= w.spend[i].amount
		if limit <= 0 {
			return w.spend[i].at + 60
		}
	}
	return 0
}

// Allocate the next minute's share of the remaining day, not a fixed
// ceiling. The rolling total is for reporting only. Return an unrounded
// per-second rate, including when the budget is below one unit per minute.
func (w *minuteBillingWindow) pace(now int64, plan model.MinuteBillingPace) (MinuteBillingUsage, float64) {
	day := model.DailyQuotaDay(now)
	usage := MinuteBillingUsage{ObservedAt: now, Weighted: plan.Day == day && plan.Hours[0] != 0}
	for _, value := range w.spend {
		usage.Used += min(value.amount, common.MaxWalletQuota-usage.Used)
	}
	settled, reserved := w.local.Today, w.local.Reserved
	if model.DailyQuotaDay(w.remoteAt) == day && w.remoteRevision >= w.local.PeerRevision {
		settled += w.external
		reserved += w.externalReserved
	} else {
		settled += w.local.PeerUsed
		reserved += w.local.PeerReserved
	}
	remaining := max(0, plan.Daily-max(0, settled)-reserved)
	untilMidnight := day + 86400 - now
	if remaining == 0 {
		return usage, 0
	}
	if untilMidnight <= 60 {
		usage.Target = remaining
		return usage, float64(remaining) / float64(untilMidnight)
	}

	var minuteWeight, remainingWeight int64
	for start := now; start < day+86400; {
		hour := (start - day) / 3600
		end := day + (hour+1)*3600
		weight := int64(1)
		if usage.Weighted {
			weight = int64(plan.Hours[hour])
		}
		remainingWeight += weight * (end - start)
		minuteWeight += weight * max(0, min(end, now+60)-start)
		start = end
	}
	target := decimal.NewFromInt(remaining).Mul(decimal.NewFromInt(minuteWeight)).DivRound(decimal.NewFromInt(remainingWeight), 0)
	units, err := common.WalletQuotaFromDecimalStrict(target)
	if err != nil {
		return MinuteBillingUsage{}, 0
	}
	usage.Target = max(1, int64(units))
	return usage, float64(remaining) * (float64(minuteWeight) / float64(remainingWeight)) / 60
}

type minuteBillingSampler struct {
	remote     atomic.Pointer[model.DailyQuotaSnapshot]
	windows    map[int]*minuteBillingWindow
	allocation atomic.Pointer[PacingAllocation]
	peers      []string
}

// Fetch independently so a slow return path cannot delay local observations.
func (s *minuteBillingSampler) readExternal(ctx context.Context) {
	if !model.MinuteBillingEnabled() {
		s.remote.Store(nil)
		return
	}
	work, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
	defer cancel()
	result, err := requestDailyQuota(work, SatelliteSyncRequest{
		Version: 1, Mode: "daily_quota", DailyQuotaLocalAdmission: true, DailyQuotaSnapshotRequested: true,
		PacingDemand: currentPacingDemand(),
	})
	if err == nil && model.ValidateDailyQuotaSnapshot(result.DailyQuotaSnapshot) == nil && result.DailyQuotaSnapshot.Ready {
		s.remote.Store(result.DailyQuotaSnapshot)
		if result.Pacing != nil {
			s.allocation.Store(result.Pacing)
		}
	}
}

func (s *minuteBillingSampler) publish(ctx context.Context) {
	users := model.MinuteBillingUsers()
	if len(users) == 0 {
		s.windows = nil
		minuteBillingHolds.Store(nil)
		return
	}
	now := time.Now().Unix()
	work, cancel := context.WithTimeout(ctx, 700*time.Millisecond)
	totals, err := model.ReadMinuteBillingTotals(work, users, model.DailyQuotaDay(now))
	cancel()
	next := make(map[int]*minuteBillingWindow, len(users))
	var observedAt int64
	var remote map[int]model.DailyQuotaAnchor
	if snapshot := s.remote.Load(); snapshot != nil {
		observedAt = snapshot.ObservedAt
		remote = make(map[int]model.DailyQuotaAnchor, len(users))
		for _, anchor := range snapshot.Users {
			if model.UserMinuteBillingLimit(anchor.UserID) > 0 || model.UserMinuteBillingPace(anchor.UserID).Daily > 0 {
				remote[anchor.UserID] = anchor
			}
		}
	}
	holds := make(map[int]minuteBillingHold)
	allocation := s.allocation.Load()
	tick := time.Now()
	for _, id := range users {
		limit := model.UserMinuteBillingLimit(id)
		plan := model.UserMinuteBillingPace(id)
		if limit <= 0 && plan.Daily <= 0 {
			continue
		}
		w := s.windows[id]
		if w == nil {
			w = &minuteBillingWindow{}
		}
		next[id] = w
		var total *model.MinuteBillingTotal
		if err == nil {
			amount := totals[id]
			total = &amount
		}
		until := w.sample(now, total, observedAt, remote[id], limit)
		if plan.Daily > 0 {
			// No guessed daily usage during initialization. The existing
			// wallet, daily limit and concurrency checks still apply.
			if total == nil {
				// Preserve the live bucket for brief sampling gaps. No new
				// restriction if the account has not been initialized.
				if previous := minuteBillingHolds.Load(); previous != nil {
					if h, ok := (*previous)[id]; ok && h.daily == plan.Daily && h.bucket == w.bucket && now-h.usage.ObservedAt <= 5 {
						holds[id] = h
					}
				}
				continue
			}
			usage, rate := w.pace(now, plan)
			if w.bucket == nil || w.bucket.day != model.DailyQuotaDay(now) {
				w.bucket = &spendBucket{day: model.DailyQuotaDay(now)}
			}
			w.bucket.configure(tick, rate, allocation.share(now, id, plan.Nodes))
			holds[id] = minuteBillingHold{limit: limit, daily: plan.Daily, usage: usage, bucket: w.bucket}
		} else {
			w.bucket = nil
			if until > now {
				holds[id] = minuteBillingHold{limit: limit, until: until}
			}
		}
	}
	s.windows = next
	minuteBillingHolds.Store(&holds)
}

func StartMinuteBillingLimits(ctx context.Context) {
	sampler := minuteBillingSampler{peers: model.MinutePacingPeers()}
	workers := []func(context.Context){sampler.publish}
	if common.IsSatellite() {
		workers = append(workers, sampler.readExternal)
	} else {
		if len(sampler.peers) > 0 {
			workers = append(workers, sampler.allocate)
		}
		startComponentWorker(func() {
			ticker := time.NewTicker(time.Minute)
			defer ticker.Stop()
			for ctx.Err() == nil {
				work, cancel := context.WithTimeout(ctx, 5*time.Second)
				err := model.RefreshMinuteBillingProfiles(work, model.DailyQuotaDay(time.Now().Unix()))
				cancel()
				if err != nil && ctx.Err() == nil {
					common.SysError(common.LogText("Daily pacing profile refresh deferred"))
				}
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}
	for _, poll := range workers {
		startComponentWorker(func() {
			ticker := time.NewTicker(time.Second)
			defer ticker.Stop()
			for ctx.Err() == nil {
				poll(ctx)
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
				}
			}
		})
	}
}
