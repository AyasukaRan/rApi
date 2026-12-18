package keyusage

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/alicebob/miniredis/v2"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var testChannelSequence atomic.Int64

type ledgerFixture struct {
	channel int
	server  *miniredis.Miniredis
	now     time.Time
}

func useLedger(t *testing.T, controlledClock bool) ledgerFixture {
	t.Helper()
	previousEnabled, previousClient := common.RedisEnabled, common.RDB
	previousHistory := historyStore()
	SetHistoryStore(nil)
	fixture := ledgerFixture{channel: 1000000000 + os.Getpid()*100 + int(testChannelSequence.Add(1)), now: time.Date(2026, 11, 27, 8, 0, 0, 123000000, time.UTC)}
	address := os.Getenv("TEST_KEY_USAGE_REDIS_ADDR")
	if address == "" || controlledClock {
		fixture.server = miniredis.RunT(t)
		fixture.server.SetTime(fixture.now)
		address = fixture.server.Addr()
	}
	client := redis.NewClient(&redis.Options{Addr: address})
	require.NoError(t, client.Ping(context.Background()).Err())
	common.RedisEnabled, common.RDB = true, client
	t.Cleanup(func() {
		require.NoError(t, client.Del(context.Background(), redisKeys(fixture.channel)...).Err())
		require.NoError(t, client.Close())
		common.RedisEnabled, common.RDB = previousEnabled, previousClient
		SetHistoryStore(previousHistory)
	})
	return fixture
}

type ledgerHistoryFixture struct {
	query   func(context.Context, int, int64, int64, Cursor, int) (HistoryPage, error)
	finish  func(context.Context, *Reservation, *Observation) error
	correct func(context.Context, int, string, float64) error
}

func (store ledgerHistoryFixture) Query(ctx context.Context, channelID int, from, to int64, after Cursor, limit int) (HistoryPage, error) {
	if store.query != nil {
		return store.query(ctx, channelID, from, to, after, limit)
	}
	return HistoryPage{Next: after, Done: true}, nil
}

func (store ledgerHistoryFixture) Finish(ctx context.Context, res *Reservation, observation *Observation) error {
	if store.finish != nil {
		return store.finish(ctx, res, observation)
	}
	return ErrNotFound
}

func (store ledgerHistoryFixture) CorrectCost(ctx context.Context, channelID int, id string, cost float64) error {
	if store.correct != nil {
		return store.correct(ctx, channelID, id, cost)
	}
	return ErrNotFound
}

func seedRetainedUsage(t *testing.T, channelID int, event Event) ArchiveSnapshot {
	t.Helper()
	require.NoError(t, ValidateEvent(event))
	raw, err := common.Marshal(event)
	require.NoError(t, err)
	keys := redisKeys(channelID)
	require.NoError(t, common.RDB.HSet(context.Background(), keys[1], event.ID, string(raw)).Err())
	require.NoError(t, common.RDB.ZAdd(context.Background(), keys[0], &redis.Z{Score: float64(event.StartedAt), Member: event.ID}).Err())
	return ArchiveSnapshot{Event: event, Raw: string(raw)}
}

type afterUsagePageHook struct {
	done  atomic.Bool
	after func()
}

func (*afterUsagePageHook) BeforeProcess(ctx context.Context, _ redis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (hook *afterUsagePageHook) AfterProcess(_ context.Context, command redis.Cmder) error {
	args := command.Args()
	op := 3 + len(redisKeys(1))
	if command.Err() == nil && (command.Name() == "eval" || command.Name() == "evalsha") && len(args) > op && args[op] == "query" && hook.done.CompareAndSwap(false, true) {
		hook.after()
	}
	return nil
}

func (*afterUsagePageHook) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}

func (*afterUsagePageHook) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

func TestWeightedReservationsShareUsageAndAreIdempotent(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	candidates := []Candidate{{Identity: a, Weight: 1, InputTokens: 100}, {Identity: b, Weight: 3, InputTokens: 100}}
	var reservations []*Reservation
	for index, expected := range []string{b, a, b, b} {
		id := fmt.Sprintf("weighted-%d", index)
		reservation, err := Reserve(ctx, fixture.channel, id, candidates, "")
		require.NoError(t, err)
		assert.Equal(t, expected, reservation.KeyIdentity)
		replay, err := Reserve(ctx, fixture.channel, id, candidates, "")
		require.NoError(t, err)
		assert.Equal(t, reservation, replay)
		reservations = append(reservations, reservation)
	}
	report, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 2)
	assert.Equal(t, int64(1), report.Keys[0].PendingRequests)
	assert.Equal(t, int64(3), report.Keys[1].PendingRequests)
	assert.Zero(t, report.Keys[0].InputTokens)
	assert.Nil(t, report.Keys[0].CostUSD)
	for _, reservation := range reservations {
		observation := &Observation{InputTokens: 100, OutputTokens: 20, CostUSD: common.GetPointer(0.01)}
		require.NoError(t, Finish(ctx, reservation, observation))
		require.NoError(t, Finish(ctx, reservation, observation))
	}
	report, err = Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	assert.Equal(t, int64(100), report.Keys[0].InputTokens)
	assert.Equal(t, int64(300), report.Keys[1].InputTokens)
	assert.Equal(t, int64(60), report.Keys[1].OutputTokens)
	assert.Equal(t, int64(3), report.Keys[1].RequestCount)
	assert.Equal(t, int64(3), report.Keys[1].EstimatedCostRequests)
	assert.Zero(t, report.Keys[1].PendingRequests)
	require.NotNil(t, report.Keys[1].CostUSD)
	assert.InDelta(t, 0.03, *report.Keys[1].CostUSD, 1e-12)
}

func TestJointSelectionUsesCostAndRequestSize(t *testing.T) {
	for _, tc := range []struct {
		name             string
		inputA, inputB   int64
		costA, costB     *float64
		weightA, weightB int
		nextInput        int64
		expected         string
	}{
		{"cost_breaks_equal_token_load", 1000, 1000, common.GetPointer(0.09), common.GetPointer(0.01), 1, 1, 100, "b"},
		{"unknown_cost_is_not_free", 100, 200, common.GetPointer(100.0), nil, 1, 1, 100, "a"},
		{"large_request_preserves_weighted_share", 100, 300, nil, nil, 1, 3, 1000, "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fixture := useLedger(t, false)
			ctx := context.Background()
			a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
			for index, seed := range []Candidate{{Identity: a, Weight: tc.weightA, InputTokens: tc.inputA, CostUSD: tc.costA}, {Identity: b, Weight: tc.weightB, InputTokens: tc.inputB, CostUSD: tc.costB}} {
				reservation, err := Reserve(ctx, fixture.channel, fmt.Sprintf("seed-%d", index), []Candidate{seed}, seed.Identity)
				require.NoError(t, err)
				require.NoError(t, Finish(ctx, reservation, &Observation{InputTokens: seed.InputTokens, CostUSD: seed.CostUSD, CostActual: seed.CostUSD != nil}))
			}
			candidates := []Candidate{{Identity: a, Weight: tc.weightA, InputTokens: tc.nextInput, CostUSD: common.GetPointer(0.01)}, {Identity: b, Weight: tc.weightB, InputTokens: tc.nextInput, CostUSD: common.GetPointer(0.01)}}
			reservation, err := Reserve(ctx, fixture.channel, "joint", candidates, "")
			require.NoError(t, err)
			assert.Equal(t, strings.Repeat(tc.expected, 64), reservation.KeyIdentity)
		})
	}
}

func TestCostCorrectionPreservesCoverageAndCannotBeDowngraded(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	identity := strings.Repeat("a", 64)
	candidates := []Candidate{{Identity: identity, Weight: 1, InputTokens: 100, CostUSD: common.GetPointer(0.2)}}
	failed, err := Reserve(ctx, fixture.channel, "failed", candidates, "")
	require.NoError(t, err)
	require.NoError(t, Finish(ctx, failed, nil))
	completed, err := Reserve(ctx, fixture.channel, "completed", candidates, "")
	require.NoError(t, err)
	require.NoError(t, Finish(ctx, completed, &Observation{InputTokens: 80, CostUSD: common.GetPointer(0.1)}))
	report, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	assert.Equal(t, int64(1), report.Keys[0].UnknownCostRequests)
	assert.Equal(t, int64(1), report.Keys[0].EstimatedCostRequests)
	require.NotNil(t, report.Keys[0].CostUSD)
	assert.InDelta(t, 0.1, *report.Keys[0].CostUSD, 1e-12)
	assert.ErrorIs(t, CorrectCost(ctx, fixture.channel, failed.ID, MaxCostUSD+1), ErrCostOutOfRange)
	require.NoError(t, CorrectCost(ctx, fixture.channel, failed.ID, 0.03))
	require.NoError(t, CorrectCost(ctx, fixture.channel, failed.ID, 0.03))
	require.NoError(t, Finish(ctx, failed, nil))
	require.NoError(t, CorrectCost(ctx, fixture.channel, completed.ID, 0))
	require.NoError(t, Finish(ctx, completed, &Observation{InputTokens: 999, CostUSD: common.GetPointer(20.0)}))
	pending, err := Reserve(ctx, fixture.channel, "invoice-before-finish", candidates, "")
	require.NoError(t, err)
	require.NoError(t, CorrectCost(ctx, fixture.channel, pending.ID, 0.07))
	require.NoError(t, Finish(ctx, pending, &Observation{InputTokens: 40, CostUSD: common.GetPointer(0.5), TokensEstimated: true}))
	report, err = Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	assert.Equal(t, int64(120), report.Keys[0].InputTokens)
	assert.Equal(t, int64(3), report.Keys[0].ActualCostRequests)
	assert.Equal(t, int64(1), report.Keys[0].TokensEstimatedRequests)
	assert.Zero(t, report.Keys[0].UnknownCostRequests)
	assert.Zero(t, report.Keys[0].EstimatedCostRequests)
	require.NotNil(t, report.Keys[0].CostUSD)
	assert.InDelta(t, 0.1, *report.Keys[0].CostUSD, 1e-12)
}

func TestLeaseExpiryReleasesEstimatesAndAllowsLateUsage(t *testing.T) {
	fixture := useLedger(t, true)
	ctx := context.Background()
	identity := strings.Repeat("a", 64)
	reservation, err := Reserve(ctx, fixture.channel, "leased", []Candidate{{Identity: identity, Weight: 1, InputTokens: 100, OutputTokens: 200, CostUSD: common.GetPointer(0.5)}}, "")
	require.NoError(t, err)
	fixture.server.SetTime(fixture.now.Add(14 * time.Minute))
	require.NoError(t, Renew(ctx, reservation))
	fixture.server.SetTime(fixture.now.Add(16 * time.Minute))
	report, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	assert.Equal(t, int64(1), report.Keys[0].PendingRequests)
	fixture.server.SetTime(fixture.now.Add(29 * time.Minute))
	report, err = Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	assert.Zero(t, report.Keys[0].PendingRequests)
	assert.Zero(t, report.Keys[0].InputTokens)
	assert.Nil(t, report.Keys[0].CostUSD)
	var released Event
	raw, err := common.RDB.HGet(ctx, redisKeys(fixture.channel)[1], reservation.ID).Result()
	require.NoError(t, err)
	require.NoError(t, common.UnmarshalJsonStr(raw, &released))
	assert.Equal(t, int64(2), released.Revision, "lease expiry must invalidate any earlier snapshot")
	assert.ErrorIs(t, Renew(ctx, reservation), ErrConflict)
	require.NoError(t, Finish(ctx, reservation, &Observation{InputTokens: 90, OutputTokens: 5, CostUSD: common.GetPointer(0.01), CostActual: true}))
	report, err = Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	assert.Equal(t, int64(90), report.Keys[0].InputTokens)
	assert.Equal(t, int64(5), report.Keys[0].OutputTokens)
	assert.Equal(t, int64(1), report.Keys[0].ActualCostRequests)
}

func TestRollingWindowAndLateInvoiceUseOriginalEventTime(t *testing.T) {
	fixture := useLedger(t, true)
	ctx := context.Background()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	reservation, err := Reserve(ctx, fixture.channel, "original", []Candidate{{Identity: a, Weight: 1, InputTokens: 100}}, "")
	require.NoError(t, err)
	require.NoError(t, Finish(ctx, reservation, &Observation{InputTokens: 100}))
	fixture.server.SetTime(fixture.now.Add(24*time.Hour - time.Millisecond))
	report, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	fixture.server.SetTime(fixture.now.Add(24 * time.Hour))
	report, err = Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	assert.Empty(t, report.Keys)
	assert.Equal(t, fixture.now.Unix(), report.ObservedSince, "collection coverage starts before this empty query window")
	require.NoError(t, CorrectCost(ctx, fixture.channel, reservation.ID, 0.25))
	report, err = Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	assert.Empty(t, report.Keys, "late invoices must not bring old events back into the rolling window")
	report, err = Query(ctx, fixture.channel, 48)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	require.NotNil(t, report.Keys[0].CostUSD)
	assert.Equal(t, 0.25, *report.Keys[0].CostUSD)
	assert.Equal(t, fixture.now.Truncate(time.Hour).Unix(), report.Series[0].Timestamp)
	selected, err := Reserve(ctx, fixture.channel, "new-day", []Candidate{{Identity: a, Weight: 1, InputTokens: 100}, {Identity: b, Weight: 1, InputTokens: 100}}, a)
	require.NoError(t, err)
	assert.Equal(t, a, selected.KeyIdentity)
	fixture.server.SetTime(fixture.now.Add(30 * 24 * time.Hour))
	assert.ErrorIs(t, CorrectCost(ctx, fixture.channel, reservation.ID, 1), ErrNotFound)
}

func TestReportPaginatesEventsWithIdenticalTimestamps(t *testing.T) {
	fixture := useLedger(t, true)
	ctx := context.Background()
	identity := strings.Repeat("a", 64)
	// One more than a page exercises timestamp ties at the pagination boundary.
	for index := range 513 {
		reservation, err := Reserve(ctx, fixture.channel, fmt.Sprintf("page-%04d", index), []Candidate{{Identity: identity, Weight: 1, InputTokens: 1}}, "")
		require.NoError(t, err)
		require.NoError(t, Finish(ctx, reservation, &Observation{InputTokens: 1}))
	}
	report, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	assert.Equal(t, int64(513), report.Keys[0].RequestCount)
	assert.Equal(t, int64(513), report.Keys[0].InputTokens)
	require.Len(t, report.Series, 1)
	assert.Equal(t, int64(513), report.Series[0].Keys[0].RequestCount)
}

func TestReportUsesFiveMinuteAndHourlyBuckets(t *testing.T) {
	fixture := useLedger(t, true)
	ctx := context.Background()
	identity := strings.Repeat("a", 64)
	for index, elapsed := range []time.Duration{0, 6 * time.Minute} {
		fixture.server.SetTime(fixture.now.Add(elapsed))
		reservation, err := Reserve(ctx, fixture.channel, fmt.Sprintf("bucket-%d", index), []Candidate{{Identity: identity, Weight: 1, InputTokens: 10}}, "")
		require.NoError(t, err)
		require.NoError(t, Finish(ctx, reservation, &Observation{InputTokens: 10}))
	}
	day, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, day.Series, 2)
	assert.Equal(t, int64(300), day.Series[1].Timestamp-day.Series[0].Timestamp)
	assert.Equal(t, fixture.now.Unix(), day.ObservedSince)
	week, err := Query(ctx, fixture.channel, 7*24)
	require.NoError(t, err)
	require.Len(t, week.Series, 1)
	assert.Equal(t, int64(20), week.Series[0].Keys[0].InputTokens)
}

func TestConcurrentAdmissionsSeePendingUsage(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	candidates := []Candidate{{Identity: strings.Repeat("a", 64), Weight: 1, InputTokens: 100}, {Identity: strings.Repeat("b", 64), Weight: 1, InputTokens: 100}}
	var workers sync.WaitGroup
	errors := make(chan error, 8)
	for index := range 8 {
		workers.Go(func() {
			_, err := Reserve(ctx, fixture.channel, fmt.Sprintf("concurrent-%d", index), candidates, "")
			errors <- err
		})
	}
	workers.Wait()
	close(errors)
	for err := range errors {
		require.NoError(t, err)
	}
	report, err := Query(ctx, fixture.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 2)
	assert.Equal(t, int64(4), report.Keys[0].PendingRequests)
	assert.Equal(t, int64(4), report.Keys[1].PendingRequests)
}

func TestInvalidUsageAndUnavailableRedisFailExplicitly(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	identity := strings.Repeat("a", 64)
	for _, candidate := range []Candidate{
		{Identity: identity, Weight: 0},
		{Identity: identity, Weight: 1, InputTokens: -1},
		{Identity: identity, Weight: 1, OutputTokens: math.MaxInt64},
		{Identity: identity, Weight: 1, CostUSD: common.GetPointer(math.NaN())},
		{Identity: identity, Weight: 1, CostUSD: common.GetPointer(math.Inf(1))},
		{Identity: "plain-secret", Weight: 1},
	} {
		_, err := Reserve(ctx, fixture.channel, "invalid", []Candidate{candidate}, "")
		require.Error(t, err)
	}
	candidates := []Candidate{{Identity: identity, Weight: 1, InputTokens: 10}}
	reservation, err := Reserve(ctx, fixture.channel, "valid", candidates, "")
	require.NoError(t, err)
	forged := *reservation
	forged.KeyIdentity = strings.Repeat("b", 64)
	assert.ErrorIs(t, Finish(ctx, &forged, nil), ErrConflict)
	_, err = Reserve(ctx, fixture.channel, "valid", []Candidate{{Identity: forged.KeyIdentity, Weight: 1}}, "")
	assert.ErrorIs(t, err, ErrConflict)
	common.RedisEnabled = false
	_, err = Reserve(ctx, fixture.channel, "disabled", candidates, "")
	assert.ErrorIs(t, err, ErrUnavailable)
	common.RedisEnabled = true
	broken := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1", MaxRetries: -1, DialTimeout: 10 * time.Millisecond})
	previous := common.RDB
	common.RDB = broken
	_, err = Reserve(ctx, fixture.channel, "offline", candidates, "")
	common.RDB = previous
	require.NoError(t, broken.Close())
	assert.ErrorIs(t, err, ErrUnavailable)
}

func TestArchiveOnlyAcknowledgesUnchangedCompletedAttempts(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	now, err := common.RDB.Time(ctx).Result()
	require.NoError(t, err)
	old := now.Add(-25 * time.Hour).UnixMilli()
	identity := strings.Repeat("a", 64)
	base := Event{KeyIdentity: identity, StartedAt: old, InputTokens: 10, Status: "finished"}
	snapshots := make(map[string]ArchiveSnapshot)
	for _, id := range []string{"a-pending", "b-leased", "c-finished", "d-released", "e-window", "f-recent"} {
		event := base
		event.ID = id
		switch id {
		case "a-pending":
			event.Status, event.TokensEstimated = "pending", true
		case "d-released":
			event.Status, event.InputTokens = "released", 0
		case "f-recent":
			event.StartedAt = now.Add(-time.Hour).UnixMilli()
		}
		snapshots[id] = seedRetainedUsage(t, fixture.channel, event)
	}
	keys := redisKeys(fixture.channel)
	for _, id := range []string{"a-pending", "b-leased"} {
		require.NoError(t, common.RDB.ZAdd(ctx, keys[3], &redis.Z{Score: float64(now.Add(time.Hour).UnixMilli()), Member: id}).Err())
	}
	// A stale snapshot must not remove an attempt that is still in the window.
	require.NoError(t, common.RDB.ZAdd(ctx, keys[2], &redis.Z{Score: float64(now.UnixMilli()), Member: "e-window"}).Err())
	first, err := ReadArchivePage(ctx, fixture.channel, Cursor{}, 2)
	require.NoError(t, err)
	assert.Empty(t, first.Items)
	assert.False(t, first.Done)
	assert.Equal(t, "b-leased", first.Next.ID)
	page, err := ReadArchivePage(ctx, fixture.channel, first.Next, 2)
	require.NoError(t, err)
	require.Len(t, page.Items, 2)
	assert.Equal(t, snapshots["c-finished"], page.Items[0])
	assert.Equal(t, snapshots["d-released"], page.Items[1])
	last, err := ReadArchivePage(ctx, fixture.channel, page.Next, 2)
	require.NoError(t, err)
	assert.Empty(t, last.Items)
	assert.True(t, last.Done)

	// Both mutable terminal paths invalidate a copied raw snapshot.
	require.NoError(t, CorrectCost(ctx, fixture.channel, "c-finished", 0))
	released := &Reservation{ChannelID: fixture.channel, ID: "d-released", KeyIdentity: identity, StartedAt: old / 1000}
	require.NoError(t, Finish(ctx, released, &Observation{InputTokens: 25, CostUSD: common.GetPointer(0.25), CostActual: true}))
	acks, err := AckArchive(ctx, fixture.channel, page.Items)
	require.NoError(t, err)
	assert.Equal(t, []ArchiveAck{{ID: "c-finished", Status: "changed"}, {ID: "d-released", Status: "changed"}}, acks)
	refreshed, err := ReadArchivePage(ctx, fixture.channel, first.Next, 2)
	require.NoError(t, err)
	require.Len(t, refreshed.Items, 2)
	assert.Equal(t, int64(1), refreshed.Items[0].Event.Revision, "legacy events start at revision zero")
	assert.Equal(t, int64(1), refreshed.Items[1].Event.Revision)
	require.NoError(t, CorrectCost(ctx, fixture.channel, "c-finished", 0))
	unchanged, err := ReadArchivePage(ctx, fixture.channel, first.Next, 2)
	require.NoError(t, err)
	assert.Equal(t, refreshed.Items[0], unchanged.Items[0], "repeating the same actual cost is idempotent")
	require.NoError(t, CorrectCost(ctx, fixture.channel, "c-finished", 0.5))
	acks, err = AckArchive(ctx, fixture.channel, refreshed.Items[:1])
	require.NoError(t, err)
	assert.Equal(t, []ArchiveAck{{ID: "c-finished", Status: "changed"}}, acks)
	refreshed, err = ReadArchivePage(ctx, fixture.channel, first.Next, 2)
	require.NoError(t, err)
	assert.Equal(t, int64(2), refreshed.Items[0].Event.Revision)
	require.NotNil(t, refreshed.Items[0].Event.CostUSD)
	assert.Equal(t, 0.5, *refreshed.Items[0].Event.CostUSD)
	// A lease acquired after the copy also prevents deletion.
	require.NoError(t, common.RDB.ZAdd(ctx, keys[3], &redis.Z{Score: float64(now.Add(time.Hour).UnixMilli()), Member: "c-finished"}).Err())
	acks, err = AckArchive(ctx, fixture.channel, refreshed.Items)
	require.NoError(t, err)
	assert.Equal(t, []ArchiveAck{{ID: "c-finished", Status: "ineligible"}, {ID: "d-released", Status: "deleted"}}, acks)
	acks, err = AckArchive(ctx, fixture.channel, refreshed.Items[1:])
	require.NoError(t, err)
	assert.Equal(t, []ArchiveAck{{ID: "d-released", Status: "missing"}}, acks)
	for _, id := range []string{"a-pending", "b-leased", "c-finished", "e-window", "f-recent"} {
		assert.True(t, common.RDB.HExists(ctx, keys[1], id).Val(), id)
	}
	assert.True(t, common.RDB.ZScore(ctx, keys[2], "e-window").Err() == nil)
	assert.True(t, common.RDB.ZScore(ctx, keys[3], "a-pending").Err() == nil)
	forged := refreshed.Items[0]
	forged.Event.InputTokens++
	_, err = AckArchive(ctx, fixture.channel, []ArchiveSnapshot{forged})
	require.Error(t, err)
	_, err = AckArchive(ctx, fixture.channel, []ArchiveSnapshot{refreshed.Items[0], refreshed.Items[0]})
	assert.ErrorIs(t, err, ErrConflict)
}

func TestSatelliteArchiveShiftsLiveUsageOnlyOnMatchingACK(t *testing.T) {
	f := useLedger(t, false)
	t.Setenv("SATELLITE_ROLE", "satellite")
	ctx := t.Context()
	now, err := common.RDB.Time(ctx).Result()
	require.NoError(t, err)
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	candidates := []Candidate{{Identity: a, Weight: 1, InputTokens: 10}, {Identity: b, Weight: 1, InputTokens: 10}}
	done, err := Reserve(ctx, f.channel, "done", candidates, a)
	require.NoError(t, err)
	require.NoError(t, Finish(ctx, done, &Observation{InputTokens: 80, OutputTokens: 10}))
	pending, err := Reserve(ctx, f.channel, "pending", candidates, b)
	require.NoError(t, err)
	before, err := ReadArchivePage(ctx, f.channel, Cursor{}, 16)
	require.NoError(t, err)
	assert.Empty(t, before.Items, "legacy primary cannot confirm a fresh event")
	require.NoError(t, ReplaceRoutingTotals(ctx, f.channel, now.Add(-time.Second).UnixMilli(), map[string]RoutingTotal{
		b: {Tokens: 60, Attempts: 1, Unknown: 1},
	}))
	first, err := ReadArchivePage(ctx, f.channel, Cursor{}, 16)
	require.NoError(t, err)
	require.Len(t, first.Items, 1)
	assert.Equal(t, done.ID, first.Items[0].Event.ID)
	require.NoError(t, CorrectCost(ctx, f.channel, done.ID, 0.01))
	acks, err := AckArchive(ctx, f.channel, first.Items)
	require.NoError(t, err)
	require.Equal(t, []ArchiveAck{{ID: done.ID, Status: "changed"}}, acks)
	// A partially copied old version must not enter a replacement baseline.
	require.NoError(t, ReplaceRoutingTotals(ctx, f.channel, now.UnixMilli(), map[string]RoutingTotal{b: {Tokens: 500, Attempts: 1}}))
	page, err := ReadArchivePage(ctx, f.channel, Cursor{}, 16)
	require.NoError(t, err)
	require.Len(t, page.Items, 1)
	require.Equal(t, 0.01, *page.Items[0].Event.CostUSD)
	for _, status := range []string{"deleted", "missing"} {
		acks, err = AckArchive(ctx, f.channel, page.Items)
		require.NoError(t, err)
		require.Equal(t, []ArchiveAck{{ID: done.ID, Status: status}}, acks)
	}
	local, err := LocalRoutingTotals(ctx, f.channel)
	require.NoError(t, err)
	assert.Equal(t, map[string]RoutingTotal{b: {Tokens: 10, Attempts: 1, Unknown: 1}}, local)
	report, err := Query(ctx, f.channel, 24)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	assert.EqualValues(t, 1, report.Keys[0].PendingRequests)
	require.NoError(t, Renew(ctx, pending))
	// Offline after the ACK, the last confirmed base plus the just-shifted
	// contribution still steers admission towards the less used credential.
	next, err := Reserve(ctx, f.channel, "offline", candidates, "")
	require.NoError(t, err)
	assert.Equal(t, b, next.KeyIdentity)
	require.NoError(t, ReplaceRoutingTotals(ctx, f.channel, now.Add(time.Millisecond).UnixMilli(), map[string]RoutingTotal{
		a: {Tokens: 90, Attempts: 1, CostUSD: 0.01}, b: {Tokens: 120, Attempts: 2},
	}))
	require.NoError(t, ReplaceRoutingTotals(ctx, f.channel, now.UnixMilli(), map[string]RoutingTotal{a: {Tokens: 999, Attempts: 1}}))
	rebalanced, err := Reserve(ctx, f.channel, "after-refresh", candidates, "")
	require.NoError(t, err)
	assert.Equal(t, a, rebalanced.KeyIdentity, "new baseline includes the ACK once and supersedes older responses")
}

func TestReportMergesMovedTimestampTiesExactlyOnce(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	now, err := common.RDB.Time(ctx).Result()
	require.NoError(t, err)
	old := now.Add(-25 * time.Hour).UnixMilli()
	identity := strings.Repeat("a", 64)
	var moved []ArchiveSnapshot
	for index := range 515 {
		event := Event{ID: fmt.Sprintf("move-%04d", index), KeyIdentity: identity, StartedAt: old, InputTokens: 1, Status: "finished"}
		if index == 512 {
			event.CostUSD, event.CostActual = common.GetPointer(0.0), true
		}
		snapshot := seedRetainedUsage(t, fixture.channel, event)
		if index == 0 || index == 511 || index == 512 {
			moved = append(moved, snapshot)
		}
	}
	var copied bool
	common.RDB.AddHook(&afterUsagePageHook{after: func() {
		copied = true // Represents a successful durable commit before Redis ACK.
		acks, ackErr := AckArchive(ctx, fixture.channel, moved)
		require.NoError(t, ackErr)
		for _, ack := range acks {
			assert.Equal(t, "deleted", ack.Status)
		}
	}})
	SetHistoryStore(ledgerHistoryFixture{query: func(_ context.Context, channelID int, from, to int64, after Cursor, limit int) (HistoryPage, error) {
		require.True(t, copied, "history is read after Redis, including moves between Redis pages")
		assert.Equal(t, fixture.channel, channelID)
		assert.Equal(t, int64(48*time.Hour/time.Millisecond), to-from)
		assert.Less(t, from, old)
		assert.Greater(t, to, old)
		assert.Equal(t, Cursor{}, after)
		assert.Equal(t, pageSize, limit)
		events := []Event{moved[0].Event, moved[1].Event, moved[2].Event}
		return HistoryPage{Events: events, Next: Cursor{StartedAt: old, ID: events[2].ID}, Done: true, ObservedSince: old}, nil
	}})
	report, err := Query(ctx, fixture.channel, 48)
	require.NoError(t, err)
	require.Len(t, report.Keys, 1)
	assert.Equal(t, int64(515), report.Keys[0].RequestCount)
	assert.Equal(t, int64(515), report.Keys[0].InputTokens)
	assert.Equal(t, int64(514), report.Keys[0].UnknownCostRequests)
	assert.Equal(t, int64(1), report.Keys[0].ActualCostRequests)
	require.NotNil(t, report.Keys[0].CostUSD)
	assert.Zero(t, *report.Keys[0].CostUSD, "a durable actual zero remains known, not missing")
	require.Len(t, report.Series, 1)
	assert.Equal(t, int64(515), report.Series[0].Keys[0].RequestCount)
	assert.Equal(t, old/1000, report.ObservedSince)
}

func TestDurableHistoryFailuresDoNotReturnPartialTotals(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	now, err := common.RDB.Time(ctx).Result()
	require.NoError(t, err)
	event := Event{ID: "shared-attempt", KeyIdentity: strings.Repeat("a", 64), StartedAt: now.Add(-time.Hour).UnixMilli(), InputTokens: 3, Status: "finished"}
	seedRetainedUsage(t, fixture.channel, event)
	for _, tc := range []struct {
		name  string
		query func(context.Context, int, int64, int64, Cursor, int) (HistoryPage, error)
		want  error
	}{
		{name: "unavailable", query: func(context.Context, int, int64, int64, Cursor, int) (HistoryPage, error) {
			return HistoryPage{}, ErrUnavailable
		}, want: ErrUnavailable},
		{name: "identity conflict", query: func(context.Context, int, int64, int64, Cursor, int) (HistoryPage, error) {
			conflict := event
			conflict.KeyIdentity = strings.Repeat("b", 64)
			return HistoryPage{Events: []Event{conflict}, Next: Cursor{StartedAt: event.StartedAt, ID: event.ID}, Done: true}, nil
		}, want: ErrConflict},
		{name: "no progress", query: func(context.Context, int, int64, int64, Cursor, int) (HistoryPage, error) { return HistoryPage{}, nil }, want: ErrUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			SetHistoryStore(ledgerHistoryFixture{query: tc.query})
			report, queryErr := Query(ctx, fixture.channel, 24)
			assert.ErrorIs(t, queryErr, tc.want)
			assert.Empty(t, report.Keys)
			assert.Empty(t, report.Series)
		})
	}
	state := reportAccumulator{keys: make(map[string]*KeyStats), buckets: make(map[int64]map[string]*KeyStats), bucketSeconds: 3600, bytes: maxReportBytes - 1}
	assert.ErrorIs(t, state.add(event), ErrLimit, "the entire report shares a bounded accumulator budget")
}

func TestLateSettlementUsesHistoryOnlyAfterRedisNotFound(t *testing.T) {
	fixture := useLedger(t, false)
	ctx := context.Background()
	identity := strings.Repeat("a", 64)
	reservation, err := Reserve(ctx, fixture.channel, "late-result", []Candidate{{Identity: identity, Weight: 1}}, "")
	require.NoError(t, err)
	finishCalls, correctionCalls := 0, 0
	storeErr := errors.New("durable write failed")
	SetHistoryStore(ledgerHistoryFixture{
		finish: func(_ context.Context, actual *Reservation, observation *Observation) error {
			finishCalls++
			assert.Equal(t, reservation, actual)
			assert.Nil(t, observation)
			return storeErr
		},
		correct: func(_ context.Context, channelID int, id string, cost float64) error {
			correctionCalls++
			assert.Equal(t, fixture.channel, channelID)
			assert.Equal(t, reservation.ID, id)
			assert.Zero(t, cost)
			return storeErr
		},
	})
	forged := *reservation
	forged.KeyIdentity = strings.Repeat("b", 64)
	assert.ErrorIs(t, Finish(ctx, &forged, nil), ErrConflict)
	require.NoError(t, Finish(ctx, reservation, nil))
	require.NoError(t, CorrectCost(ctx, fixture.channel, reservation.ID, 0))
	assert.Zero(t, finishCalls)
	assert.Zero(t, correctionCalls)
	common.RedisEnabled = false
	assert.ErrorIs(t, Finish(ctx, reservation, nil), ErrUnavailable)
	assert.ErrorIs(t, CorrectCost(ctx, fixture.channel, reservation.ID, 0), ErrUnavailable)
	common.RedisEnabled = true
	assert.Zero(t, finishCalls)
	assert.Zero(t, correctionCalls)
	keys := redisKeys(fixture.channel)
	require.NoError(t, common.RDB.HDel(ctx, keys[1], reservation.ID).Err())
	require.NoError(t, common.RDB.ZRem(ctx, keys[0], reservation.ID).Err())
	assert.ErrorIs(t, Finish(ctx, reservation, nil), storeErr)
	assert.ErrorIs(t, CorrectCost(ctx, fixture.channel, reservation.ID, 0), storeErr)
	assert.Equal(t, 1, finishCalls)
	assert.Equal(t, 1, correctionCalls)
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	assert.ErrorIs(t, Finish(cancelled, reservation, nil), context.Canceled)
	assert.ErrorIs(t, CorrectCost(cancelled, fixture.channel, reservation.ID, 0), context.Canceled)
	assert.Equal(t, 1, finishCalls)
	assert.Equal(t, 1, correctionCalls)
}

func TestOfficialSpendControlsRoutingAndSurvivesArchive(t *testing.T) {
	f := useLedger(t, false)
	t.Setenv("SATELLITE_ROLE", "satellite")
	ctx := t.Context()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := &SpendPlan{Period: "2026-12-18:2026-12-17", Estimate: 0.4}
	candidates := []Candidate{{Identity: a, Weight: 1, InputTokens: 200}, {Identity: b, Weight: 2, InputTokens: 200}}
	// Lots of cache hits on A, fewer but more expensive completions on B.
	// The generic costs include both unknown and explicitly zero prices.
	for _, item := range []struct {
		id, key string
		usage   Observation
	}{
		{"cached", a, Observation{InputTokens: 1000000, OfficialCNY: 0.04}},
		{"output", b, Observation{OutputTokens: 100000, OfficialCNY: 0.8, CostUSD: common.GetPointer(0.0)}},
		{"unknown", a, Observation{InputTokens: 1500000, TokensEstimated: true}},
	} {
		r, err := ReserveWithSpend(ctx, f.channel, item.id, candidates, item.key, plan)
		require.NoError(t, err)
		require.Equal(t, item.key, r.KeyIdentity)
		require.NoError(t, Finish(ctx, r, &item.usage))
		require.NoError(t, Finish(ctx, r, &item.usage))
	}
	now, err := common.RDB.Time(ctx).Result()
	require.NoError(t, err)
	require.NoError(t, ReplaceRoutingTotals(ctx, f.channel, now.UnixMilli(), map[string]RoutingTotal{
		a: {Tokens: 900000000, Attempts: 50000, Unknown: 1},
	}))
	page, err := ReadArchivePage(ctx, f.channel, Cursor{}, 10)
	require.NoError(t, err)
	require.Len(t, page.Items, 3)
	_, err = AckArchive(ctx, f.channel, page.Items)
	require.NoError(t, err)
	first, err := ReserveWithSpend(ctx, f.channel, "first", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, a, first.KeyIdentity, "official amounts must win over rolling tokens and missing USD")
	repeated, err := ReserveWithSpend(ctx, f.channel, "first", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, first, repeated)
	next, err := ReserveWithSpend(ctx, f.channel, "next", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, b, next.KeyIdentity, "concurrent requests must see the outstanding forecast")
	require.NoError(t, Finish(ctx, first, nil))
	require.NoError(t, Finish(ctx, first, nil))
	require.NoError(t, Finish(ctx, next, &Observation{OfficialCNY: 0.1}))
	snapshot, err := ExchangeSpend(ctx, f.channel, plan.Period, "", nil)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	assert.Equal(t, SpendTotal{Paid: 0.04, Recent: 0.04}, snapshot.Totals[a])
	assert.Equal(t, SpendTotal{Paid: 0.9, Recent: 0.9}, snapshot.Totals[b])
}

func TestOfficialSpendExpiresForecastAndBoundsOldDebt(t *testing.T) {
	f := useLedger(t, true)
	ctx := t.Context()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := &SpendPlan{Period: "2026-12-18", Estimate: 0.25}
	candidates := []Candidate{{Identity: a, Weight: 2}, {Identity: b, Weight: 1}}
	first, err := ReserveWithSpend(ctx, f.channel, "burst", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, a, first.KeyIdentity)
	require.NoError(t, Finish(ctx, first, &Observation{OfficialCNY: 500}))
	late, err := ReserveWithSpend(ctx, f.channel, "slow", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, b, late.KeyIdentity)
	f.server.SetTime(f.now.Add(16 * time.Minute))
	snapshot, err := ExchangeSpend(ctx, f.channel, plan.Period, "", nil)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	assert.Equal(t, SpendTotal{Paid: 500}, snapshot.Totals[a])
	assert.Zero(t, snapshot.Totals[b].Pending)
	require.NoError(t, Finish(ctx, late, &Observation{OfficialCNY: 0.5}))
	sameDay, err := ReserveWithSpend(ctx, f.channel, "after-burst", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, a, sameDay.KeyIdentity, "a completed burst must not starve a key for the rest of the day")
	plan.Period = "2026-12-19"
	fresh, err := ReserveWithSpend(ctx, f.channel, "tomorrow", candidates, "", plan)
	require.NoError(t, err)
	require.Equal(t, a, fresh.KeyIdentity)
	require.NoError(t, Finish(ctx, sameDay, &Observation{OfficialCNY: 800}))
	snapshot, err = ExchangeSpend(ctx, f.channel, plan.Period, "", nil)
	require.NoError(t, err)
	require.NotNil(t, snapshot)
	assert.Equal(t, map[string]SpendTotal{a: {Pending: 0.25}}, snapshot.Totals)
}

func TestOfficialSpendReplacesPeersWithoutEchoOrFeedback(t *testing.T) {
	f := useLedger(t, true)
	ctx := t.Context()
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	plan := &SpendPlan{Period: "2026-12-18", Estimate: 0.25}
	candidates := []Candidate{{Identity: a, Weight: 2}, {Identity: b, Weight: 1}}
	peer := &SpendSnapshot{Period: plan.Period, AsOf: f.now.UnixMilli(), Totals: map[string]SpendTotal{a: {Paid: 10, Recent: 5}}}
	answer, err := ExchangeSpend(ctx, f.channel, plan.Period, "satellite", peer)
	require.NoError(t, err)
	require.NotNil(t, answer)
	assert.Empty(t, answer.Totals)
	peer.AsOf--
	peer.Totals = nil
	_, err = ExchangeSpend(ctx, f.channel, plan.Period, "satellite", peer)
	require.NoError(t, err)
	r, err := ReserveWithSpend(ctx, f.channel, "joined", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, b, r.KeyIdentity)
	require.NoError(t, Finish(ctx, r, &Observation{OfficialCNY: 1}))
	view, err := ExchangeSpend(ctx, f.channel, plan.Period, "another", peer)
	require.NoError(t, err)
	require.NotNil(t, view)
	assert.Equal(t, map[string]SpendTotal{a: {Paid: 10, Recent: 5}, b: {Paid: 1, Recent: 1}}, view.Totals)
	local, err := ExchangeSpend(ctx, f.channel, plan.Period, "", nil)
	require.NoError(t, err)
	assert.Equal(t, map[string]SpendTotal{b: {Paid: 1, Recent: 1}}, local.Totals)
	f.server.SetTime(f.now.Add(3 * time.Minute))
	offline, err := ReserveWithSpend(ctx, f.channel, "offline", candidates, "", plan)
	require.NoError(t, err)
	assert.Equal(t, a, offline.KeyIdentity, "stale peer data cannot block local routing")
}
