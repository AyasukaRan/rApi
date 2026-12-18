// Package keyusage coordinates weighted credential allocation through Redis.
// Its ledger is independent of customer billing and never stores credentials.
package keyusage

import (
	"context"
	"errors"
)

// MaxCostUSD bounds the precision of a single routing cost observation.
const MaxCostUSD = 1_000_000

var (
	ErrUnavailable    = errors.New("shared key usage storage is unavailable")
	ErrNotFound       = errors.New("key usage reservation was not found")
	ErrConflict       = errors.New("key usage reservation identity conflicts")
	ErrLimit          = errors.New("key usage storage limit exceeded")
	ErrCostOutOfRange = errors.New("key usage cost projection is out of range")
)

type Candidate struct {
	Identity     string   `json:"identity"`
	Weight       int      `json:"weight"`
	InputTokens  int64    `json:"input_tokens"`
	OutputTokens int64    `json:"output_tokens"`
	CostUSD      *float64 `json:"cost_usd"`
}

// SpendPlan opts a reservation into official-price allocation. Both the
// forecast and the final observation are CNY, independent of wallet quota,
// customer discounts, reported upstream costs and the rolling token report.
type SpendPlan struct {
	Period   string  `json:"period"`
	Estimate float64 `json:"estimate"`
}

// Reservation freezes the chosen credential. StartedAt is Unix time in seconds.
type Reservation struct {
	OfficialSpend bool   `json:"-"`
	ChannelID     int    `json:"channel_id"`
	ID            string `json:"id"`
	KeyIdentity   string `json:"key_identity"`
	StartedAt     int64  `json:"started_at"`
}

type Observation struct {
	OfficialCNY     float64  `json:"official_cny,omitempty"`
	InputTokens     int64    `json:"input_tokens"`
	OutputTokens    int64    `json:"output_tokens"`
	CostUSD         *float64 `json:"cost_usd"`
	CostActual      bool     `json:"cost_actual"`
	TokensEstimated bool     `json:"tokens_estimated"`
}

// Event is one routing attempt, independent of customer billing. StartedAt is
// the original Redis timestamp in milliseconds; it never changes on settlement.
type Event struct {
	ID              string   `json:"id"`
	KeyIdentity     string   `json:"key_identity"`
	StartedAt       int64    `json:"started_at"`
	InputTokens     int64    `json:"input_tokens"`
	OutputTokens    int64    `json:"output_tokens"`
	CostUSD         *float64 `json:"cost_usd"`
	CostActual      bool     `json:"cost_actual"`
	TokensEstimated bool     `json:"tokens_estimated"`
	Status          string   `json:"status"`
	Revision        int64    `json:"revision,omitempty"`
}

// Cursor follows the sorted-set ordering, including attempts sharing a timestamp.
type Cursor struct {
	StartedAt int64  `json:"started_at"`
	ID        string `json:"id"`
}

type HistoryPage struct {
	Events        []Event
	Next          Cursor
	Done          bool
	ObservedSince int64 // Milliseconds, including retained events outside this query.
}

// HistoryStore is bound to the same source as this process's Redis ledger.
// Query uses (fromMS, toMS], unique attempt IDs and strictly ascending
// (StartedAt, ID) pages. Finish
// and CorrectCost must durably commit or enqueue before returning success.
type HistoryStore interface {
	Query(ctx context.Context, channelID int, fromMS, toMS int64, after Cursor, limit int) (HistoryPage, error)
	Finish(ctx context.Context, res *Reservation, observation *Observation) error
	CorrectCost(ctx context.Context, channelID int, id string, costUSD float64) error
}

type ArchiveSnapshot struct {
	Event Event  `json:"event"`
	Raw   string `json:"raw"` // Exact Redis bytes; re-encoding invalidates the CAS.
}

type ArchivePage struct {
	Items  []ArchiveSnapshot `json:"items"`
	Next   Cursor            `json:"next"`
	Done   bool              `json:"done"`
	Cutoff int64             `json:"cutoff"`
}

type ArchiveAck struct {
	ID     string `json:"id"`
	Status string `json:"status"` // deleted, changed, ineligible, or missing
}

type Report struct {
	WindowStart   int64         `json:"window_start"`
	WindowEnd     int64         `json:"window_end"`
	ObservedSince int64         `json:"observed_since"`
	Keys          []KeyStats    `json:"keys"`
	Series        []SeriesPoint `json:"series"`
}

// KeyStats excludes in-flight estimates from usage and cost. RequestCount
// counts attempts, including released reservations; pending has its own count.
// CostUSD sums known costs and is nil only when no completed cost is known.
type KeyStats struct {
	KeyIdentity             string   `json:"key_identity"`
	InputTokens             int64    `json:"input_tokens"`
	OutputTokens            int64    `json:"output_tokens"`
	RequestCount            int64    `json:"request_count"`
	CostUSD                 *float64 `json:"cost_usd"`
	ActualCostRequests      int64    `json:"actual_cost_requests"`
	EstimatedCostRequests   int64    `json:"estimated_cost_requests"`
	UnknownCostRequests     int64    `json:"unknown_cost_requests"`
	PendingRequests         int64    `json:"pending_requests"`
	TokensEstimatedRequests int64    `json:"tokens_estimated_requests"`
}

// SeriesPoint.Timestamp is a bucket's Unix start: five minutes for windows up
// to 24 hours, one hour for longer windows. Edge buckets are clipped to the
// requested rolling window.
type SeriesPoint struct {
	Timestamp int64      `json:"timestamp"`
	Keys      []KeyStats `json:"keys"`
}
