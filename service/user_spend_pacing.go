package service

import (
	"math"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/model"
)

// Pacing credits are an admission signal only. Nothing here can reserve,
// debit or refund funds. Fractional credits stay local, even for users
// whose per-node rate is less than one quota unit per second.
type spendBucket struct {
	day        int64
	mu         sync.Mutex
	updated    time.Time
	rate       float64 // quota units per second assigned to this node
	globalRate float64
	sampled    time.Time
	credit     float64
	correction float64
	models     map[string]requestCost
	typical    requestCost
	attempts   float64
	pressure   float64
}

type requestCost struct {
	mean  float64
	count int
}

func (cost *requestCost) observe(amount float64) {
	cost.count = min(cost.count+1, 64)
	cost.mean += (amount - cost.mean) / float64(cost.count)
}

// Credit accrues continuously. Spend a small part of each second's
// allowance on estimation errors instead of stopping an account for an
// entire minute when several long completions land at the same instant.
func (b *spendBucket) refill(now time.Time) {
	elapsed := now.Sub(b.updated).Seconds()
	if elapsed <= 0 {
		return
	}
	b.updated = now
	earned := b.rate * elapsed
	applied := math.Min(math.Abs(b.correction), earned/2)
	applied = math.Copysign(applied, b.correction)
	b.correction -= applied
	b.credit = math.Min(2*b.rate, b.credit+earned-applied)
}

// Rates may change mid-request. Keep both outstanding forecasts and the
// current credit (including debt) when refreshing a user's allocation.
func (b *spendBucket) configure(now time.Time, globalRate, share float64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	rate := globalRate * share
	if b.updated.IsZero() {
		b.updated, b.credit = now, rate
		b.models = make(map[string]requestCost)
	} else {
		elapsed := now.Sub(b.sampled).Seconds()
		if elapsed > 0 {
			// Include refused work, but cap its influence so hot retries
			// cannot take the entire budget from a second busy node.
			demand := math.Min(4, b.attempts/(elapsed*math.Max(b.globalRate, 1)))
			b.pressure += (demand - b.pressure) * 0.25
			b.attempts = 0
		}
		b.refill(now)
	}
	b.rate, b.globalRate, b.sampled = rate, globalRate, now
	b.credit = math.Min(b.credit, rate*2)
}

type SpendReservation struct {
	Charged  atomic.Int64
	bucket   *spendBucket
	model    string
	estimate float64
	finished bool
}

// checkOnly rejects an empty bucket before decoding a potentially large
// request. The definitive check and debit share the same mutex and use the
// already parsed routing model. The next credit belongs to the first
// arrival, independently of model cost. Waiting for a full quote would let
// cheaper calls consume every refill before a long request could qualify.
// One reservation can use future refills; no follower can borrow again.
func (b *spendBucket) reserve(now time.Time, name string, checkOnly bool) (*SpendReservation, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refill(now)
	if b.rate <= 0 {
		return nil, 1
	}
	need := math.Min(1, 2*b.rate)
	if checkOnly && b.credit >= need {
		return nil, 0
	}
	estimate := b.models[name].mean
	if estimate == 0 && name == "" {
		estimate = b.typical.mean
	}
	if estimate == 0 {
		// Start with four requests per second of quota for a new model.
		estimate = math.Max(1, b.rate/4)
	}
	b.attempts += estimate
	if b.credit < need {
		// Retry is a hint. Recheck frequently during long debts because
		// refunds, allocation and the daily rate may change at any tick.
		missing := need - b.credit
		// Refill spends at most half of each second on calibration.
		earned := missing + max(-missing/3, min(missing, b.correction))
		return nil, int64(max(1, min(5, math.Ceil(earned/b.rate))))
	}
	b.credit -= estimate
	return &SpendReservation{bucket: b, model: name, estimate: estimate}, 0
}

// Finish is tied to the outer request, not individual upstream attempts.
// A disconnect with billed usage is a charge. A failure without a charge
// releases its provisional admission immediately. Never add a second charge
// from the global ledger: that snapshot drives only the remaining-day rate.
func (r *SpendReservation) Finish() {
	b := r.bucket
	b.mu.Lock()
	defer b.mu.Unlock()
	if r.finished {
		return
	}
	r.finished = true
	b.refill(time.Now())
	actual := r.Charged.Load()
	if actual <= 0 {
		b.credit = math.Min(b.credit+r.estimate, 2*b.rate)
		return
	}
	amount := float64(actual)
	b.correction += amount - r.estimate
	// Clear any overdraft which the completion proves was unnecessary.
	// Smooth the remaining variance, without retaining unearned debt.
	if b.correction < 0 && b.credit < 0 {
		release := min(-b.correction, -b.credit)
		b.credit += release
		b.correction += release
	}
	b.typical.observe(amount)
	// Bound retained data even for wildcard channels. Clone model names
	// to avoid pinning request buffers through a substring.
	if len(r.model) > 0 && len(r.model) <= 192 {
		cost, ok := b.models[r.model]
		if ok || len(b.models) < 128 {
			cost.observe(amount)
			key := r.model
			if !ok {
				key = strings.Clone(key)
			}
			b.models[key] = cost
		}
	}
}

func ReserveMinuteSpend(id int, name string, checkOnly bool) (*SpendReservation, int64) {
	current := minuteBillingHolds.Load()
	if current == nil {
		return nil, 0
	}
	h, ok := (*current)[id]
	if !ok || h.limit != model.UserMinuteBillingLimit(id) || h.daily != model.UserMinuteBillingPace(id).Daily {
		return nil, 0
	}
	now := time.Now()
	if h.daily == 0 {
		if h.until > now.Unix() && h.until-now.Unix() <= 60 {
			return nil, 1
		}
		return nil, 0
	}
	if h.bucket == nil || now.Unix()-h.usage.ObservedAt > 5 || model.DailyQuotaDay(now.Unix()) != model.DailyQuotaDay(h.usage.ObservedAt) {
		return nil, 0
	}
	return h.bucket.reserve(now, name, checkOnly)
}
