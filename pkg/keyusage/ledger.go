package keyusage

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/go-redis/redis/v8"
)

const (
	maxCandidates  = 10000
	maxQueryEvents = 5000000
	pageSize       = 512
	maxReportBytes = 128 << 20
)

var ledgerScript = redis.NewScript(ledgerLua)

var registeredHistory struct {
	sync.RWMutex
	store HistoryStore
}

// SetHistoryStore installs the durable, source-scoped history adapter at startup.
func SetHistoryStore(store HistoryStore) {
	registeredHistory.Lock()
	registeredHistory.store = store
	registeredHistory.Unlock()
}

func historyStore() HistoryStore {
	registeredHistory.RLock()
	defer registeredHistory.RUnlock()
	return registeredHistory.store
}

type ledgerReply struct {
	Spend            *SpendSnapshot          `json:"spend"`
	Again            bool                    `json:"again"`
	Error            string                  `json:"error"`
	Event            *Event                  `json:"event"`
	WindowStart      int64                   `json:"window_start"`
	WindowEnd        int64                   `json:"window_end"`
	ObservedSince    int64                   `json:"observed_since"`
	Items            []string                `json:"items"`
	Next             Cursor                  `json:"next"`
	Done             bool                    `json:"done"`
	Cutoff           int64                   `json:"cutoff"`
	Acknowledgements []ArchiveAck            `json:"acknowledgements"`
	Routing          map[string]RoutingTotal `json:"routing"`
}

// Reserve selects and reserves one attempt atomically across gateway nodes.
// A nonempty preferred identity restricts selection to that eligible credential.
// Replaying a retained ID returns its original reservation without charging it
// twice. Request attempts use fresh server-generated IDs, never historical IDs.
func Reserve(ctx context.Context, channelID int, id string, candidates []Candidate, preferred string) (*Reservation, error) {
	return ReserveWithSpend(ctx, channelID, id, candidates, preferred, nil)
}

// ReserveWithSpend uses a separate monetary budget only when supplied. The
// original usage and cost ledger still records exactly the same measurements.
func ReserveWithSpend(ctx context.Context, channelID int, id string, candidates []Candidate, preferred string, plan *SpendPlan) (*Reservation, error) {
	if plan != nil && (!validID(plan.Period) || !validSpend(plan.Estimate)) {
		return nil, errors.New("invalid official key spend forecast")
	}
	if !validID(id) || len(candidates) == 0 || len(candidates) > maxCandidates {
		return nil, errors.New("invalid key usage reservation")
	}
	candidates = slices.Clone(candidates)
	slices.SortFunc(candidates, func(a, b Candidate) int { return cmp.Compare(a.Identity, b.Identity) })
	foundPreferred := preferred == ""
	for index, candidate := range candidates {
		if !validIdentity(candidate.Identity) || candidate.Weight <= 0 || candidate.Weight > 1000000 ||
			!validUsage(candidate.InputTokens, candidate.OutputTokens, candidate.CostUSD) ||
			index > 0 && candidates[index-1].Identity == candidate.Identity {
			return nil, errors.New("invalid key usage candidate")
		}
		foundPreferred = foundPreferred || candidate.Identity == preferred
	}
	if !foundPreferred {
		return nil, ErrConflict
	}
	reply, err := run(ctx, channelID, "reserve", map[string]any{"id": id, "candidates": candidates, "preferred": preferred, "spend": plan})
	if err != nil {
		return nil, err
	}
	if reply.Event == nil {
		return nil, fmt.Errorf("%w: invalid reservation response", ErrUnavailable)
	}
	return &Reservation{OfficialSpend: plan != nil, ChannelID: channelID, ID: reply.Event.ID, KeyIdentity: reply.Event.KeyIdentity, StartedAt: reply.Event.StartedAt / 1000}, nil
}

// Finish replaces an estimate with observed usage once. Nil releases in-flight
// usage while retaining the attempt for a later supplier invoice. Actual cost
// already supplied by CorrectCost is never downgraded to an estimate.
func Finish(ctx context.Context, res *Reservation, observation *Observation) error {
	if !validReservation(res) || observation != nil && (!validSpend(observation.OfficialCNY) || !validUsage(observation.InputTokens, observation.OutputTokens, observation.CostUSD) || observation.CostActual && observation.CostUSD == nil) {
		return errors.New("invalid key usage observation")
	}
	_, err := run(ctx, res.ChannelID, "finish", map[string]any{"id": res.ID, "identity": res.KeyIdentity, "started_at": res.StartedAt, "observation": observation})
	if errors.Is(err, ErrNotFound) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if store := historyStore(); store != nil {
			return store.Finish(ctx, res, observation)
		}
	}
	return err
}

// CorrectCost replaces this attempt's cost with a supplier-confirmed amount.
// The original event time is retained, including after the 24-hour window ends.
func CorrectCost(ctx context.Context, channelID int, id string, costUSD float64) error {
	if !math.IsNaN(costUSD) && !math.IsInf(costUSD, 0) && costUSD > MaxCostUSD {
		return ErrCostOutOfRange
	}
	if !validID(id) || !validUsage(0, 0, &costUSD) {
		return errors.New("invalid key usage cost")
	}
	_, err := run(ctx, channelID, "correct", map[string]any{"id": id, "cost_usd": costUSD})
	if errors.Is(err, ErrNotFound) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if store := historyStore(); store != nil {
			return store.CorrectCost(ctx, channelID, id, costUSD)
		}
	}
	return err
}

// Renew extends an active reservation's 15-minute lease. Expired reservations
// cannot be resurrected; Finish can still reconcile their eventual outcome.
func Renew(ctx context.Context, res *Reservation) error {
	if !validReservation(res) {
		return errors.New("invalid key usage reservation")
	}
	_, err := run(ctx, res.ChannelID, "renew", map[string]any{"id": res.ID, "identity": res.KeyIdentity, "started_at": res.StartedAt})
	return err
}

// Query reads retained events in bounded pages. It is a reporting view: costs
// reconciled during pagination can appear in the same report. Admission uses
// the atomic rolling totals, never this eventually consistent reporting view.
func Query(ctx context.Context, channelID, hours int) (Report, error) {
	return QueryCluster(ctx, channelID, hours, nil)
}

// SatelliteBucket contains only confirmed, source-scoped satellite history.
// First is the earliest attempt in this bucket, in milliseconds.
type SatelliteBucket struct {
	First int64
	KeyStats
}

type SatelliteReports interface {
	SatelliteUsageBuckets(ctx context.Context, channelID int, fromMS, toMS, bucketSeconds int64) ([]SatelliteBucket, error)
}

// QueryCluster explicitly adds satellite history to the primary's local
// view. Do not read the routing baseline here: it overlaps the archived rows.
func QueryCluster(ctx context.Context, channelID, hours int, remote SatelliteReports) (Report, error) {
	report := Report{Keys: []KeyStats{}, Series: []SeriesPoint{}}
	if hours < 1 || hours > 30*24 {
		return report, errors.New("key usage window must be between 1 and 720 hours")
	}
	limit := 30 * time.Second
	if remote != nil {
		// The explicitly requested cluster view can span 720 hours on
		// a cold database. Foreground callers still impose their own limit.
		limit = 90 * time.Second
	}
	ctx, cancel := context.WithTimeout(ctx, limit)
	defer cancel()
	state := reportAccumulator{keys: make(map[string]*KeyStats), buckets: make(map[int64]map[string]*KeyStats), bucketSeconds: 3600}
	if hours <= 24 {
		state.bucketSeconds = 300
	}
	store := historyStore()
	// Only Redis IDs need deduplication. SQL pages have unique attempt IDs and
	// are read afterwards, so an attempt moved during pagination cannot vanish.
	seen := make(map[string]retainedIdentity)
	var start, end int64
	var cursor Cursor
	for {
		reply, err := run(ctx, channelID, "query", map[string]any{"hours": hours, "start": start, "end": end, "cursor": cursor})
		if err != nil {
			return report, err
		}
		if start != 0 && (reply.WindowStart != start || reply.WindowEnd != end) || len(reply.Items) > pageSize {
			return report, fmt.Errorf("%w: invalid usage page", ErrUnavailable)
		}
		start, end = reply.WindowStart, reply.WindowEnd
		report.WindowStart, report.WindowEnd = start/1000, end/1000
		if reply.ObservedSince > 0 && (report.ObservedSince == 0 || reply.ObservedSince/1000 < report.ObservedSince) {
			report.ObservedSince = reply.ObservedSince / 1000
		}
		for _, raw := range reply.Items {
			var event Event
			if err := common.UnmarshalJsonStr(raw, &event); err != nil || ValidateEvent(event) != nil || event.StartedAt <= start || event.StartedAt > end || compareCursor(Cursor{StartedAt: event.StartedAt, ID: event.ID}, cursor) <= 0 {
				return report, fmt.Errorf("%w: invalid retained usage", ErrUnavailable)
			}
			cursor = Cursor{StartedAt: event.StartedAt, ID: event.ID}
			if err := state.add(event); err != nil {
				return report, err
			}
			if store != nil {
				if _, exists := seen[event.ID]; exists {
					return report, ErrConflict
				}
				state.bytes += 160 + len(event.ID)
				if state.bytes > maxReportBytes {
					return report, ErrLimit
				}
				seen[event.ID] = retainedIdentity{key: state.keys[event.KeyIdentity].KeyIdentity, startedAt: event.StartedAt}
			}
		}
		if reply.Next != cursor || !reply.Done && len(reply.Items) == 0 {
			return report, fmt.Errorf("%w: non-progressing usage page", ErrUnavailable)
		}
		if reply.Done {
			break
		}
	}
	if store != nil {
		cursor = Cursor{}
		for pages := 0; ; pages++ {
			if pages > maxQueryEvents/pageSize {
				return report, ErrLimit
			}
			page, err := store.Query(ctx, channelID, start, end, cursor, pageSize)
			if err != nil {
				return report, err
			}
			if len(page.Events) > pageSize || !page.Done && len(page.Events) == 0 {
				return report, fmt.Errorf("%w: invalid history page", ErrUnavailable)
			}
			if page.ObservedSince > 0 && (report.ObservedSince == 0 || page.ObservedSince/1000 < report.ObservedSince) {
				report.ObservedSince = page.ObservedSince / 1000
			}
			for _, event := range page.Events {
				next := Cursor{StartedAt: event.StartedAt, ID: event.ID}
				if ValidateEvent(event) != nil || event.StartedAt <= start || event.StartedAt > end || compareCursor(next, cursor) <= 0 {
					return report, fmt.Errorf("%w: invalid historical usage", ErrUnavailable)
				}
				cursor = next
				if previous, exists := seen[event.ID]; exists {
					if previous.key != event.KeyIdentity || previous.startedAt != event.StartedAt {
						return report, ErrConflict
					}
					continue
				}
				if err := state.add(event); err != nil {
					return report, err
				}
			}
			if page.Next != cursor {
				return report, fmt.Errorf("%w: invalid history cursor", ErrUnavailable)
			}
			if page.Done {
				break
			}
		}
	}
	if remote != nil {
		rows, err := remote.SatelliteUsageBuckets(ctx, channelID, start, end, state.bucketSeconds)
		if err != nil {
			return report, err
		}
		for _, row := range rows {
			if !validIdentity(row.KeyIdentity) || row.First <= start || row.First > end || row.RequestCount < 1 ||
				row.InputTokens < 0 || row.OutputTokens < 0 || row.UnknownCostRequests+row.EstimatedCostRequests+row.ActualCostRequests != row.RequestCount {
				return report, ErrConflict
			}
			if report.ObservedSince == 0 || row.First/1000 < report.ObservedSince {
				report.ObservedSince = row.First / 1000
			}
			total, bucket, err := state.targets(row.KeyIdentity, row.First)
			if err != nil {
				return report, err
			}
			for _, dst := range []*KeyStats{total, bucket} {
				dst.InputTokens += row.InputTokens
				dst.OutputTokens += row.OutputTokens
				dst.RequestCount += row.RequestCount
				dst.ActualCostRequests += row.ActualCostRequests
				dst.EstimatedCostRequests += row.EstimatedCostRequests
				dst.UnknownCostRequests += row.UnknownCostRequests
				dst.TokensEstimatedRequests += row.TokensEstimatedRequests
				if row.CostUSD != nil {
					if dst.CostUSD == nil {
						dst.CostUSD = new(float64)
					}
					*dst.CostUSD += *row.CostUSD
				}
			}
		}
	}
	for _, stats := range state.keys {
		report.Keys = append(report.Keys, *stats)
	}
	slices.SortFunc(report.Keys, func(a, b KeyStats) int { return cmp.Compare(a.KeyIdentity, b.KeyIdentity) })
	for timestamp, values := range state.buckets {
		point := SeriesPoint{Timestamp: timestamp, Keys: make([]KeyStats, 0, len(values))}
		for _, stats := range values {
			point.Keys = append(point.Keys, *stats)
		}
		slices.SortFunc(point.Keys, func(a, b KeyStats) int { return cmp.Compare(a.KeyIdentity, b.KeyIdentity) })
		report.Series = append(report.Series, point)
	}
	slices.SortFunc(report.Series, func(a, b SeriesPoint) int { return cmp.Compare(a.Timestamp, b.Timestamp) })
	return report, nil
}

type retainedIdentity struct {
	key       string
	startedAt int64
}

type reportAccumulator struct {
	keys          map[string]*KeyStats
	buckets       map[int64]map[string]*KeyStats
	bucketSeconds int64
	count         int
	bytes         int
}

func (state *reportAccumulator) add(event Event) error {
	state.count++
	if state.count > maxQueryEvents {
		return ErrLimit
	}
	total, bucket, err := state.targets(event.KeyIdentity, event.StartedAt)
	if err != nil {
		return err
	}
	addEventStats(total, event)
	addEventStats(bucket, event)
	return nil
}

func (state *reportAccumulator) targets(identity string, startedAt int64) (*KeyStats, *KeyStats, error) {
	if state.keys[identity] == nil {
		if len(state.keys) >= maxCandidates {
			return nil, nil, ErrLimit
		}
		state.bytes += 256 + len(identity)
		state.keys[identity] = &KeyStats{KeyIdentity: identity}
	}
	bucket := startedAt / (state.bucketSeconds * 1000) * state.bucketSeconds
	if state.buckets[bucket] == nil {
		state.bytes += 128
		state.buckets[bucket] = make(map[string]*KeyStats)
	}
	if state.buckets[bucket][identity] == nil {
		state.bytes += 256
		state.buckets[bucket][identity] = &KeyStats{KeyIdentity: state.keys[identity].KeyIdentity}
	}
	if state.bytes > maxReportBytes {
		return nil, nil, ErrLimit
	}
	return state.keys[identity], state.buckets[bucket][identity], nil
}

func compareCursor(a, b Cursor) int {
	if compared := cmp.Compare(a.StartedAt, b.StartedAt); compared != 0 {
		return compared
	}
	return cmp.Compare(a.ID, b.ID)
}

// ValidateEvent rejects malformed durable records without treating them as zero.
func ValidateEvent(event Event) error {
	if !validID(event.ID) || !validIdentity(event.KeyIdentity) || event.StartedAt <= 0 || event.StartedAt > 9007199254740991 ||
		event.Revision < 0 || event.Revision > 9007199254740991 ||
		!validUsage(event.InputTokens, event.OutputTokens, event.CostUSD) || event.CostActual && event.CostUSD == nil ||
		(event.Status != "pending" && event.Status != "finished" && event.Status != "released") {
		return errors.New("invalid key usage event")
	}
	return nil
}

func addEventStats(stats *KeyStats, event Event) {
	stats.RequestCount++
	if event.Status == "pending" {
		stats.PendingRequests++
		return
	}
	stats.InputTokens += event.InputTokens
	stats.OutputTokens += event.OutputTokens
	if event.TokensEstimated {
		stats.TokensEstimatedRequests++
	}
	if event.CostUSD == nil {
		stats.UnknownCostRequests++
		return
	}
	if stats.CostUSD == nil {
		stats.CostUSD = new(float64)
	}
	*stats.CostUSD += *event.CostUSD
	if event.CostActual {
		stats.ActualCostRequests++
	} else {
		stats.EstimatedCostRequests++
	}
}

func validUsage(input, output int64, cost *float64) bool {
	return input >= 0 && input <= common.MaxQuota && output >= 0 && output <= common.MaxQuota &&
		(cost == nil || !math.IsNaN(*cost) && !math.IsInf(*cost, 0) && *cost >= 0 && *cost <= MaxCostUSD)
}

func validIdentity(identity string) bool {
	if len(identity) != 64 {
		return false
	}
	_, err := hex.DecodeString(identity)
	return err == nil
}

func validID(id string) bool {
	if len(id) == 0 || len(id) > 160 {
		return false
	}
	for _, character := range id {
		if !(character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' ||
			character >= '0' && character <= '9' || character == '-' || character == '_' || character == ':') {
			return false
		}
	}
	return true
}

func validReservation(res *Reservation) bool {
	return res != nil && res.ChannelID > 0 && validID(res.ID) && validIdentity(res.KeyIdentity) && res.StartedAt > 0
}

func redisKeys(channelID int) []string {
	prefix := "new-api:key_usage:v1:{" + strconv.Itoa(channelID) + "}:"
	return []string{prefix + "events", prefix + "records", prefix + "window", prefix + "leases", prefix + "totals", prefix + "routing", prefix + "revisions",
		prefix + "spend", prefix + "spend_peers"}
}

func run(ctx context.Context, channelID int, operation string, arguments any) (ledgerReply, error) {
	var reply ledgerReply
	if channelID <= 0 {
		return reply, errors.New("invalid key usage channel")
	}
	if !common.RedisEnabled || common.RDB == nil {
		return reply, ErrUnavailable
	}
	encoded, err := common.Marshal(arguments)
	if err != nil {
		return reply, err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	role := "primary"
	if common.IsSatellite() {
		role = "satellite"
	}
	for {
		result, err := ledgerScript.Run(ctx, common.RDB, redisKeys(channelID), operation, string(encoded), role).Text()
		if err != nil {
			return reply, fmt.Errorf("%w: %w", ErrUnavailable, err)
		}
		reply = ledgerReply{}
		if err := common.UnmarshalJsonStr(result, &reply); err != nil {
			return reply, fmt.Errorf("%w: invalid ledger response: %v", ErrUnavailable, err)
		}
		if reply.Again {
			if err := ctx.Err(); err != nil {
				return reply, fmt.Errorf("%w: %w", ErrUnavailable, err)
			}
			continue
		}
		switch reply.Error {
		case "":
			return reply, nil
		case "not_found":
			return reply, ErrNotFound
		case "conflict":
			return reply, ErrConflict
		case "limit":
			return reply, ErrLimit
		default:
			return reply, fmt.Errorf("%w: invalid ledger state", ErrUnavailable)
		}
	}
}
