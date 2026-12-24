package service

import (
	"slices"
	"sort"

	"github.com/QuantumNous/new-api/model"
	"github.com/shopspring/decimal"
)

// Native, reference-priced spend between consecutive balance timestamps.
// These are projections, never ledger amounts. Tests use provider funds too.
type balanceSpend struct {
	Amount    decimal.Decimal `json:"a"`
	Requests  int64           `json:"r"`
	Unknown   int64           `json:"u,omitempty"`
	Estimated int64           `json:"e,omitempty"`
	Free      int64           `json:"f,omitempty"`
}

func (s *balanceSpend) add(v balanceSpend) {
	if !v.Amount.IsZero() {
		s.Amount = s.Amount.Add(v.Amount)
	}
	s.Requests += v.Requests
	s.Unknown += v.Unknown
	s.Estimated += v.Estimated
	s.Free += v.Free
}

// A window boundary is an observed second, not a rounded minute. Partitioning
// at those seconds lets all three windows and the panel reuse a single pass
// over the logs. Full seconds are only retained for active dashboard edges.
type balanceSpendHour struct {
	Currency string
	Cuts     []int64
	ByKey    map[string][]balanceSpend
}

func newBalanceSpendHour(hour int64, samples []model.ChannelBalanceSample) balanceSpendHour {
	s := balanceSpendHour{Currency: "CNY", ByKey: make(map[string][]balanceSpend)}
	for _, sample := range samples {
		for _, key := range sample.KeyBalances {
			if key.Error != "" || key.ObservedAt < hour || key.ObservedAt >= hour+3600 {
				continue
			}
			if key.RawCurrency == "USD" {
				s.Currency = "USD"
			}
			if key.ObservedAt > hour {
				s.Cuts = append(s.Cuts, key.ObservedAt)
			}
		}
	}
	slices.Sort(s.Cuts)
	s.Cuts = slices.Compact(s.Cuts)
	if len(s.Cuts) > 256 {
		return balanceSpendHour{}
	}
	return s
}

func (s *balanceSpendHour) record(at int64, key string, amount channelKeyDashboardAmount) {
	if s.ByKey == nil {
		return
	}
	rows := s.ByKey[key]
	if rows == nil {
		if (len(s.ByKey)+1)*(len(s.Cuts)+1) > 16384 {
			// A high-cardinality hour must not disable the ordinary dashboard.
			s.ByKey = nil
			return
		}
		rows = make([]balanceSpend, len(s.Cuts)+1)
		s.ByKey[key] = rows
	}
	i := sort.Search(len(s.Cuts), func(i int) bool { return s.Cuts[i] > at })
	rows[i].add(amount.native)
}

func (s *balanceSpendHour) span(hour, start, end int64, id, currency string) (balanceSpend, bool) {
	if s.ByKey == nil || s.Currency != currency {
		return balanceSpend{}, false
	}
	first, last := 0, len(s.Cuts)+1
	if start > hour {
		i, ok := slices.BinarySearch(s.Cuts, start)
		if !ok {
			return balanceSpend{}, false
		}
		first = i + 1
	}
	if end < hour+3600 {
		i, ok := slices.BinarySearch(s.Cuts, end)
		if !ok {
			return balanceSpend{}, false
		}
		last = i + 1
	}
	var total balanceSpend
	if rows := s.ByKey[id]; rows != nil {
		if first > last || last > len(rows) {
			return balanceSpend{}, false
		}
		for _, row := range rows[first:last] {
			total.add(row)
		}
	}
	return total, true
}

func accountSpend(hours map[int64]*channelKeyDashboardHour, ids []string, currency string, start, end int64) (balanceSpend, bool) {
	var total balanceSpend
	if len(ids) == 0 || start <= 0 || end <= start {
		return total, false
	}
	for hour := start - start%3600; hour < end; hour += 3600 {
		data := hours[hour]
		if data == nil {
			return balanceSpend{}, false
		}
		for _, id := range ids {
			if id == "" {
				return balanceSpend{}, false
			}
			v, ok := data.spend.span(hour, start, end, id, currency)
			if !ok {
				return balanceSpend{}, false
			}
			total.add(v)
		}
	}
	return total, true
}
