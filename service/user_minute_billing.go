package service

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

// Only the sampler mutates the counters. A request reads a precomputed
// deadline, never a database, Redis or the primary node.
type minuteBillingHold struct {
	limit, until int64
}

var minuteBillingHolds atomic.Pointer[map[int]minuteBillingHold]

func MinuteBillingRetryAfter(userID int) int64 {
	current := minuteBillingHolds.Load()
	if current == nil {
		return 0
	}
	hold, ok := (*current)[userID]
	if !ok || hold.limit != model.UserMinuteBillingLimit(userID) {
		return 0
	}
	remaining := hold.until - time.Now().Unix()
	if remaining > 60 {
		return 0
	}
	return max(0, remaining)
}

type minuteSpend struct {
	at, amount int64
}

type minuteBillingWindow struct {
	local                              model.MinuteBillingTotal
	localAt                            int64
	remoteAt, remoteRevision, external int64
	spend                              []minuteSpend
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

type minuteBillingSampler struct {
	remote  atomic.Pointer[model.DailyQuotaSnapshot]
	windows map[int]*minuteBillingWindow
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
	})
	if err == nil && model.ValidateDailyQuotaSnapshot(result.DailyQuotaSnapshot) == nil && result.DailyQuotaSnapshot.Ready {
		s.remote.Store(result.DailyQuotaSnapshot)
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
			if model.UserMinuteBillingLimit(anchor.UserID) > 0 {
				remote[anchor.UserID] = anchor
			}
		}
	}
	holds := make(map[int]minuteBillingHold)
	for _, id := range users {
		limit := model.UserMinuteBillingLimit(id)
		if limit <= 0 {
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
		if until := w.sample(now, total, observedAt, remote[id], limit); until > now {
			holds[id] = minuteBillingHold{limit: limit, until: until}
		}
	}
	s.windows = next
	minuteBillingHolds.Store(&holds)
}

func StartMinuteBillingLimits(ctx context.Context) {
	var sampler minuteBillingSampler
	workers := []func(context.Context){sampler.publish}
	if common.IsSatellite() {
		workers = append(workers, sampler.readExternal)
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
