package keyusage

import (
	"context"
	"errors"
	"math"
	"time"
)

// RoutingTotal uses the same four fields as the Redis rolling totals. The
// snapshot folds input, output and outstanding estimates into one token count.
// Decimal strings avoid rounding large totals in Redis's Lua JSON codec.
type RoutingTotal struct {
	Tokens   int64   `json:"i,string"`
	CostUSD  float64 `json:"c,string"`
	Unknown  int64   `json:"u,string"`
	Attempts int64   `json:"r,string"`
}

type RoutingSnapshot struct {
	AsOf     int64                           `json:"as_of"`
	Channels map[int]map[string]RoutingTotal `json:"channels"`
}

// LocalRoutingTotals returns only the live ledger. The shared snapshot must
// never feed back into itself when a primary publishes the next window.
func LocalRoutingTotals(ctx context.Context, channelID int) (map[string]RoutingTotal, error) {
	reply, err := run(ctx, channelID, "routing_local", struct{}{})
	return reply.Routing, err
}

// ReplaceRoutingTotals updates one channel atomically. On a primary these are
// satellite totals only. On a satellite this is the primary's complete view.
// The local in-flight and unacknowledged counters are in a separate hash.
func ReplaceRoutingTotals(ctx context.Context, channelID int, asOf int64, totals map[string]RoutingTotal) error {
	if asOf <= 0 || asOf > time.Now().Add(90*time.Second).UnixMilli() || len(totals) > maxCandidates {
		return errors.New("invalid key routing snapshot")
	}
	const maxExact = 1<<53 - 1
	for identity, total := range totals {
		if !validIdentity(identity) || total.Tokens < 0 || total.Tokens > maxExact || total.Attempts < 0 || total.Attempts > maxExact ||
			total.Unknown < 0 || total.Unknown > total.Attempts || total.CostUSD < 0 || total.CostUSD > maxExact || math.IsNaN(total.CostUSD) || math.IsInf(total.CostUSD, 0) {
			return errors.New("invalid key routing total")
		}
	}
	if totals == nil {
		totals = map[string]RoutingTotal{}
	}
	_, err := run(ctx, channelID, "routing_replace", map[string]any{"as_of": asOf, "totals": totals})
	return err
}

// SpendSnapshot is a replacement, never a delta. Local counters survive
// archive acknowledgement. A node must never receive its own counters back.
type SpendSnapshot struct {
	Period string                `json:"period"`
	AsOf   int64                 `json:"as_of"`
	Totals map[string]SpendTotal `json:"totals,omitempty"`
}

type SpendTotal struct {
	Paid    float64 `json:"paid"`
	Recent  float64 `json:"recent"`
	Pending float64 `json:"pending"`
}

func validSpend(v float64) bool {
	return v >= 0 && v <= 1_000_000
}

// ExchangeSpend with no peer exports this node alone. With an authenticated
// peer it replaces that peer's view and exports everyone except that peer.
// Redis checks freshness against its own clock, as it does for reservations.
func ExchangeSpend(ctx context.Context, channelID int, period, peer string, incoming *SpendSnapshot) (*SpendSnapshot, error) {
	if !validID(period) || len(peer) > 160 || (peer == "") != (incoming == nil) {
		return nil, errors.New("invalid spend exchange")
	}
	if incoming != nil {
		if incoming.Period != period || incoming.AsOf <= 0 || len(incoming.Totals) > maxCandidates {
			return nil, errors.New("invalid spend snapshot")
		}
		for identity, total := range incoming.Totals {
			if !validIdentity(identity) || !(total.Paid >= 0 && total.Paid <= 1e12 && total.Recent >= 0 &&
				total.Recent <= total.Paid && total.Pending >= 0 && total.Pending <= 1e12) {
				return nil, errors.New("invalid spend total")
			}
		}
	}
	reply, err := run(ctx, channelID, "spend_exchange", map[string]any{
		"period": period, "peer": peer, "incoming": incoming,
	})
	return reply.Spend, err
}
