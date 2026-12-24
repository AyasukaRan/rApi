package perfmetrics

import (
	"context"
	"maps"
	"math"
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
)

type dashboardDimension struct {
	user, model, group string
	channel            int
}
type dashboardCompleted struct {
	dimension dashboardDimension
	sample    Sample
	at        int64
	tokens    relaycommon.PerformanceTokenUsage
}
type dashboardSecondKey struct {
	dimension dashboardDimension
	ts        int64
}
type dashboardSecond struct {
	row    model.DashboardObservation
	hist   latencyHistogram
	sealed bool
	tokens *model.DashboardTokenDistribution
}

// Like the home live collector, sealed buckets are immutable and histograms are
// bounded. SQL and peer I/O run outside the relay path and outside activeMu.
type DashboardObserver struct {
	Node       string
	Instance   string
	queue      chan dashboardCompleted
	activeMu   sync.Mutex
	active     map[dashboardDimension]int64
	dropped    atomic.Int64
	buckets    map[dashboardSecondKey]*dashboardSecond
	lastSample int64
}

var dashboardObserver atomic.Pointer[DashboardObserver]

func NewDashboardObserver(node string) *DashboardObserver {
	return &DashboardObserver{Node: node, Instance: common.GetUUID(), queue: make(chan dashboardCompleted, 4096), active: map[dashboardDimension]int64{}, buckets: map[dashboardSecondKey]*dashboardSecond{}}
}

// StartDashboardObservations is opt-in independently of the existing metrics.
// Its stop function joins only these new workers, for clean isolated fixtures.
func StartDashboardObservations(parent context.Context) func() {
	ctx, cancel := context.WithCancel(parent)
	var workers sync.WaitGroup
	if common.ComponentEnabled(common.ComponentJobs) {
		startDashboardBusinessIndex(ctx, &workers)
	}
	stop := sync.OnceFunc(func() { cancel(); workers.Wait() })
	if !common.GetEnvOrDefaultBool("DASHBOARD_OBSERVATIONS_ENABLED", false) || common.NodeName == "" || len(common.NodeName) > 128 {
		return stop
	}
	if common.ComponentEnabled(common.ComponentSync) && (os.Getenv("SYNC_LANE") == "" || os.Getenv("SYNC_LANE") == "observations") {
		startDashboardObservationPeers(ctx, &workers)
	}
	if !common.ComponentEnabled(common.ComponentGateway) {
		return stop
	}
	observer := NewDashboardObserver(common.NodeName)
	if !dashboardObserver.CompareAndSwap(nil, observer) {
		return stop
	}
	workers.Go(func() {
		defer dashboardObserver.CompareAndSwap(observer, nil)
		defer func() {
			if recover() != nil {
				common.SysError("dashboard observation collector stopped unexpectedly")
				cancel()
			}
		}()
		observer.Run(ctx)
		// The HTTP server has already drained; persist the last two unsealed seconds.
		flushCtx, flushCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer flushCancel()
		sealedAt := time.Now().Add(2 * time.Second)
		for {
			if err := observer.Collect(flushCtx, sealedAt); err != nil {
				common.SysError("dashboard observation shutdown flush failed")
				return
			}
			pending := false
			for key := range observer.buckets {
				if key.ts < sealedAt.Unix()-1 {
					pending = true
					break
				}
			}
			if !pending {
				return
			}
		}
	})
	return stop
}

// BeginDashboardObservation has no database, network, sorting or token work.
// Its dimensions are captured at admission, before retries mutate RelayInfo.
func BeginDashboardObservation(info *relaycommon.RelayInfo, username string) func(context.Context, *relaycommon.RelayInfo, *types.NewAPIError) {
	observer := dashboardObserver.Load()
	if observer == nil || info == nil || info.IsChannelTest {
		return func(context.Context, *relaycommon.RelayInfo, *types.NewAPIError) {}
	}
	finishActive := observer.Begin(username, info.OriginModelName, info.UsingGroup, info.GetChannelID())
	var once sync.Once
	return func(ctx context.Context, final *relaycommon.RelayInfo, apiErr *types.NewAPIError) {
		once.Do(func() {
			finishActive()
			outcome := ClassifyRelayOutcome(ctx, final, apiErr)
			if !outcome.countsForHealth() || final == nil {
				return
			}
			sample := RelaySample(final, outcome == OutcomeSuccess, final.PerformanceOutputTokens)
			if sample.HasTtft {
				sample.GenerationMs = max(int64(0), sample.LatencyMs-sample.TtftMs)
			}
			observer.Record(username, sample, time.Now(), final.PerformanceTokenUsage)
		})
	}
}

// Begin is shared by the relay hook and isolated two-node lifecycle fixtures.
func (observer *DashboardObserver) Begin(user, modelName, group string, channel int) func() {
	if len(user) > 128 || len(modelName) > 128 || len(group) > 64 || channel < 0 {
		observer.dropped.Add(1)
		return func() {}
	}
	dimension := dashboardDimension{user: user, model: modelName, group: group, channel: channel}
	observer.activeMu.Lock()
	if _, found := observer.active[dimension]; !found && len(observer.active) >= 2048 {
		observer.activeMu.Unlock()
		observer.dropped.Add(1)
		return func() {}
	}
	observer.active[dimension]++
	observer.activeMu.Unlock()
	return sync.OnceFunc(func() { observer.activeMu.Lock(); observer.active[dimension]--; observer.activeMu.Unlock() })
}

func (observer *DashboardObserver) Record(user string, sample Sample, at time.Time, tokens ...relaycommon.PerformanceTokenUsage) {
	if len(user) > 128 || len(sample.Model) > 128 || len(sample.Group) > 64 || sample.ChannelID < 0 || sample.LatencyMs < 0 || sample.LatencyMs > 7*24*3600*1000 || sample.OutputTokens < 0 || sample.OutputTokens > math.MaxInt32 || sample.GenerationMs < 0 || sample.GenerationMs > sample.LatencyMs {
		observer.dropped.Add(1)
		return
	}
	event := dashboardCompleted{dimension: dashboardDimension{user: user, model: sample.Model, group: sample.Group, channel: sample.ChannelID}, sample: sample, at: at.Unix()}
	if len(tokens) > 0 && tokens[0].Recorded {
		usage := tokens[0]
		for _, count := range [...]int64{usage.Input, usage.Output, usage.CacheRead, usage.CacheWrite} {
			if count < 0 || count > math.MaxInt32 {
				observer.dropped.Add(1)
				return
			}
		}
		event.tokens = usage
	}
	select {
	case observer.queue <- event:
	default:
		observer.dropped.Add(1)
	}
}

func (observer *DashboardObserver) second(key dashboardSecondKey) *dashboardSecond {
	bucket := observer.buckets[key]
	if bucket == nil {
		if len(observer.buckets) >= 20000 {
			observer.dropped.Add(1)
			return nil
		}
		bucket = &dashboardSecond{row: model.DashboardObservation{NodeName: observer.Node, Instance: observer.Instance, Ts: key.ts, Username: key.dimension.user, ModelName: key.dimension.model, UseGroup: key.dimension.group, ChannelID: key.dimension.channel}, hist: latencyHistogram{}}
		observer.buckets[key] = bucket
	}
	return bucket
}

// Collect seals only past seconds; failed writes keep exactly the same keys so
// an ambiguous commit can safely be retried without double-counting requests.
func (observer *DashboardObserver) Collect(ctx context.Context, now time.Time) error {
	second := now.Unix()
	for range 4096 {
		select {
		case event := <-observer.queue:
			if event.at < observer.lastSample-1 {
				observer.dropped.Add(1)
				continue
			}
			key := dashboardSecondKey{dimension: event.dimension, ts: event.at}
			bucket := observer.second(key)
			if bucket == nil {
				continue
			}
			if bucket.sealed {
				observer.dropped.Add(1)
				continue
			}
			sample := event.sample
			bucket.row.Requests++
			if !sample.Success {
				bucket.row.Errors++
			}
			bucket.row.LatencySumMS += sample.LatencyMs
			if usage := event.tokens; usage.Recorded {
				if bucket.tokens == nil {
					bucket.tokens = &model.DashboardTokenDistribution{}
				}
				bucket.tokens.Observe([4]int64{usage.Input, usage.Output, usage.CacheRead, usage.CacheWrite})
			}
			if sample.HasTtft && sample.TtftMs >= 0 && sample.TtftMs <= sample.LatencyMs {
				bucket.row.TtftCount++
				bucket.row.TtftSumMS += sample.TtftMs
			}
			if sample.Success && sample.OutputTokens > 0 && sample.GenerationMs > 0 {
				bucket.row.OutputTokens += sample.OutputTokens
				bucket.row.GenerationMS += sample.GenerationMs
			}
			if !bucket.row.HistogramLimited {
				if bucket.hist[sample.LatencyMs] == 0 && len(bucket.hist) >= 256 {
					bucket.row.HistogramLimited = true
					clear(bucket.hist)
				} else {
					bucket.hist[sample.LatencyMs]++
				}
			}
		default:
			goto drained
		}
	}
drained:
	if second > observer.lastSample {
		observer.activeMu.Lock()
		active := maps.Clone(observer.active)
		for dimension, count := range observer.active {
			if count == 0 {
				delete(observer.active, dimension)
			}
		}
		observer.activeMu.Unlock()
		for dimension, count := range active {
			if bucket := observer.second(dashboardSecondKey{dimension: dimension, ts: second}); bucket != nil {
				bucket.row.Active = count
			}
		}
		// One node-wide heartbeat preserves real zero activity in otherwise quiet seconds.
		if bucket := observer.second(dashboardSecondKey{ts: second}); bucket != nil {
			bucket.row.Dropped = observer.dropped.Swap(0)
		}
		observer.lastSample = second
	}
	var batch []model.DashboardObservation
	var keys []dashboardSecondKey
	for key, bucket := range observer.buckets {
		if key.ts >= second-1 {
			continue
		}
		bucket.sealed = true
		var histogram [][2]int64
		for _, duration := range slices.Sorted(maps.Keys(bucket.hist)) {
			histogram = append(histogram, [2]int64{duration, bucket.hist[duration]})
		}
		var payload any = histogram
		if bucket.tokens != nil {
			payload = model.DashboardObservationHistogram{Version: 1, Latency: histogram, Tokens: bucket.tokens}
		}
		encoded, err := common.Marshal(payload)
		if err != nil {
			return err
		}
		row := bucket.row
		row.Histogram = encoded
		row.OriginKey = model.DashboardObservationKey(row)
		batch = append(batch, row)
		keys = append(keys, key)
		if len(batch) == 500 {
			break
		}
	}
	if err := model.SaveDashboardObservations(ctx, observer.Node, batch); err != nil {
		return err
	}
	for _, key := range keys {
		delete(observer.buckets, key)
	}
	return nil
}

func (observer *DashboardObserver) Run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	cleanup := time.NewTicker(time.Hour)
	defer cleanup.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			writeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			err := observer.Collect(writeCtx, now)
			cancel()
			if err != nil {
				continue
			}
		case now := <-cleanup.C:
			cleanupCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			model.DB.WithContext(cleanupCtx).Where("ts < ?", now.Add(-24*time.Hour).Unix()).Delete(&model.DashboardObservation{})
			cancel()
		}
	}
}
