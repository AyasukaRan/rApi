package service

import (
	"cmp"
	"slices"

	"github.com/QuantumNous/new-api/model"
	"github.com/shopspring/decimal"
)

// Equal provider balances are a hint, not a provider account ID. Establish
// groups from two distinct matching balances in consecutive rounds of the
// same configuration. Use a prior reconciled group for short ranges. Only
// align the private copy of a small in-round change, never the stored data.
func alignSharedBalances(samples []model.ChannelBalanceSample, known map[string]string) {
	type marker struct{ currency, amount string }
	type match struct{ before, after marker }
	var previous map[string]marker
	var membership map[string]string
	for i := range samples {
		sample := &samples[i]
		if i == 0 || samples[i-1].ConfigurationHash != sample.ConfigurationHash {
			previous = nil
			membership = make(map[string]string)
			if i == 0 {
				for id, group := range known {
					membership[id] = "prior:" + group
				}
			}
		}
		current := make(map[string]marker)
		matched := make(map[match][]string)
		for _, key := range sample.KeyBalances {
			id := key.HistoryIdentity
			if id == "" {
				continue
			}
			point, ok := dailyWeightBalancePoint(key, *sample, false)
			if !ok {
				continue
			}
			value := marker{point.currency, point.amount}
			current[id] = value
			if before, ok := previous[id]; ok && before.currency == value.currency && before.amount != value.amount {
				m := match{before, value}
				matched[m] = append(matched[m], id)
			}
		}
		previous = current
		for _, ids := range matched {
			if len(ids) < 2 {
				continue
			}
			// A subset may have seen a debit a second earlier. It must not
			// split an existing group or bridge two independent ones.
			if slices.ContainsFunc(ids, func(id string) bool { return membership[id] != "" }) {
				continue
			}
			for _, id := range ids {
				membership[id] = ids[0]
			}
		}
		groups := make(map[string][]int)
		members := make(map[string]int)
		for _, group := range membership {
			members[group]++
		}
		for p, key := range sample.KeyBalances {
			if group := membership[key.HistoryIdentity]; group != "" && current[key.HistoryIdentity].amount != "" {
				groups[group] = append(groups[group], p)
			}
		}
		copied := false
		for group, indices := range groups {
			keys := sample.KeyBalances
			slices.SortFunc(indices, func(a, b int) int {
				return cmp.Or(
					cmp.Compare(keys[a].ObservedAt, keys[b].ObservedAt),
					cmp.Compare(keys[a].ObservedNanos, keys[b].ObservedNanos),
					cmp.Compare(keys[a].Index, keys[b].Index),
				)
			})
			first, last := keys[indices[0]], keys[indices[len(indices)-1]]
			before := current[first.HistoryIdentity]
			after := current[last.HistoryIdentity]
			maximum, _ := decimal.NewFromString(before.amount)
			minimum, _ := decimal.NewFromString(after.amount)
			prev := maximum
			// Divergent accounts, currency changes and top-ups aren't
			// collection skew. Do not force them to agree.
			consistent := len(indices) == members[group] && (maximum.Equal(minimum) ||
				last.ObservedAt-first.ObservedAt <= 10 && maximum.Sub(minimum).LessThanOrEqual(decimal.Max(decimal.NewFromInt(1), maximum.Abs().Shift(-3))))
			for _, p := range indices {
				point := current[keys[p].HistoryIdentity]
				amount, _ := decimal.NewFromString(point.amount)
				if point.currency != before.currency || amount.GreaterThan(prev) {
					consistent = false
					break
				}
				prev = amount
			}
			if consistent && maximum.Equal(minimum) {
				continue
			}
			if !copied {
				sample.KeyBalances = slices.Clone(keys)
				copied = true
			}
			if !consistent {
				// Do not fall back to summing the same account twice at a
				// disagreement. Break both adjacent intervals and re-learn it.
				for _, p := range indices {
					sample.KeyBalances[p].Error = "shared_balance_uncertain"
					delete(previous, keys[p].HistoryIdentity)
				}
				for id, name := range membership {
					if name == group {
						delete(membership, id)
					}
				}
				continue
			}
			for _, p := range indices {
				sample.KeyBalances[p].RawBalance = last.RawBalance
			}
		}
	}
}
