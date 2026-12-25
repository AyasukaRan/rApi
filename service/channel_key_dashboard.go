package service

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/shopspring/decimal"
	"gorm.io/gorm"
)

// Management projections are populated off the relay and settlement paths.
// Only compact hourly totals are persisted. Per-second edges remain in memory.
type channelKeyDashboardKey struct {
	main, logs *gorm.DB
	channel    int
	hour       int64
}
type channelKeyDashboardAmount struct {
	Tokens, Cost               float64
	UnknownTokens, UnknownCost int64
	KnownCost                  int64
	Estimated, ConfirmedFree   int64
	native                     balanceSpend
}
type channelKeyDashboardSecond struct {
	at    int64
	key   string
	probe bool
}
type channelKeyFlowRoute struct {
	UserID                 int
	Username, Node         string
	TokenID                int
	Group, Model, Identity string
}
type channelKeyFlowAmount struct {
	Count, Tokens, Quota int64
}
type channelKeyFlowSecond struct {
	at    int64
	route channelKeyFlowRoute
}
type channelKeyDashboardHour struct {
	builtAt        time.Time
	source         model.ChannelKeyDashboardSource
	count          int64
	cursor         model.ChannelKeyDashboardCursor
	channelType    int
	labels         map[string]string
	amounts        map[string]channelKeyDashboardAmount
	seconds        map[channelKeyDashboardSecond]channelKeyDashboardAmount
	flow           map[channelKeyFlowRoute]channelKeyFlowAmount
	flowSeconds    map[channelKeyFlowSecond]channelKeyFlowAmount
	flowInvalid    bool
	flowLimited    bool
	detailed       bool
	persisted      bool
	balances       []model.ChannelBalanceSample
	balanceIDs     map[string]string
	sharedAccounts map[string]string
	targetWeights  map[string]int
	spend          balanceSpendHour
	probes         int64
	appliedAt      int64
}
type channelKeyDashboardEntry struct {
	used, checked, detailUsed time.Time
	queued, detailed          bool
	failed                    string
	published, working        *channelKeyDashboardHour
	ready                     chan struct{}
}

var channelKeyDashboardCache = struct {
	sync.Mutex
	// Serializes writers, including an explicit refresh. Readers never take
	// this lock, even while the projector is reading a large page.
	projector sync.Mutex
	once      sync.Once
	entries   map[channelKeyDashboardKey]*channelKeyDashboardEntry
	jobs      chan channelKeyDashboardKey
}{entries: map[channelKeyDashboardKey]*channelKeyDashboardEntry{}, jobs: make(chan channelKeyDashboardKey, 1024)}

// Subscribe to the first missing hour of an already authorized projection.
// Checking and subscribing under the publication lock avoids lost wakeups.
// The stream rechecks the remaining hours in memory before querying again.
func PendingChannelKeyHour(result *model.DashboardQueryResult) <-chan struct{} {
	from, to := (result.From+999)/1000, (result.To+999)/1000
	channelKeyDashboardCache.Lock()
	defer channelKeyDashboardCache.Unlock()
	for _, coverage := range result.Coverage {
		if coverage.Reason != "channel_key_aggregation_pending" {
			continue
		}
		for hour := from - from%3600; hour < to; hour += 3600 {
			key := channelKeyDashboardKey{model.DB, model.LOG_DB, coverage.ChannelID, hour}
			entry := channelKeyDashboardCache.entries[key]
			if entry == nil || !entry.queued || entry.failed != "" {
				continue
			}
			if entry.published != nil && (entry.published.detailed || hour >= from && hour+3600 <= to) {
				continue
			}
			if entry.ready == nil {
				entry.ready = make(chan struct{})
			}
			return entry.ready
		}
	}
	return nil
}

func IsChannelKeyDashboardMetric(metric string) bool {
	return metric == "channel_key_tokens" || metric == "channel_key_official_cost" || metric == "channel_account_balance_decrease"
}

func (amount channelKeyDashboardAmount) add(other channelKeyDashboardAmount) channelKeyDashboardAmount {
	amount.Tokens += other.Tokens
	amount.Cost += other.Cost
	amount.UnknownTokens += other.UnknownTokens
	amount.UnknownCost += other.UnknownCost
	amount.KnownCost += other.KnownCost
	amount.Estimated += other.Estimated
	amount.ConfirmedFree += other.ConfirmedFree
	return amount
}

// Called with the cache lock held. Pending hours also consume the global budget.
func channelKeyDashboardWithinCapacity() bool {
	seen := map[*channelKeyDashboardHour]bool{}
	seconds, cells, readings, spendCells := 0, 0, 0, 0
	for _, entry := range channelKeyDashboardCache.entries {
		for _, state := range []*channelKeyDashboardHour{entry.published, entry.working} {
			if state == nil || seen[state] {
				continue
			}
			seen[state] = true
			seconds += len(state.seconds)
			spendCells += len(state.spend.ByKey) * (len(state.spend.Cuts) + 1)
			cells += max(len(state.amounts), len(state.labels))
			for _, sample := range state.balances {
				readings += len(sample.KeyBalances)
			}
			if seconds > 250000 || cells > 131072 || readings > 250000 || spendCells > 1250000 {
				return false
			}
		}
	}
	return true
}

// Joint routes have their own budget so a high-cardinality flow cannot make
// the existing Key totals and balance history unavailable.
func channelKeyFlowWithinCapacity() bool {
	seen := map[*channelKeyDashboardHour]bool{}
	seconds, routes := 0, 0
	for _, entry := range channelKeyDashboardCache.entries {
		for _, state := range []*channelKeyDashboardHour{entry.published, entry.working} {
			if state == nil || seen[state] {
				continue
			}
			seen[state] = true
			seconds += len(state.flowSeconds)
			routes += len(state.flow)
			if seconds > 125000 || routes > 65536 {
				return false
			}
		}
	}
	return true
}

// Read only confirmed identities. An absent/invalid identity stays in an
// explicit unknown bucket; an index can be reassigned after a Key is replaced.
func channelKeyDashboardLog(log *model.Log, channelType int, currency string) (string, channelKeyDashboardAmount, string) {
	var metadata struct {
		Input    *int64 `json:"input_tokens_total"`
		Semantic string `json:"usage_semantic"`
		Cache    int64  `json:"cache_tokens"`
		Write    int64  `json:"cache_creation_tokens"`
		Write5m  int64  `json:"cache_creation_tokens_5m"`
		Write1h  int64  `json:"cache_creation_tokens_1h"`
		Write12h int64  `json:"cache_creation_tokens_12h"`
		Root     struct {
			Node string `json:"node_name"`
		} `json:"root_info"`
		Admin struct {
			Identity string `json:"official_usage_key_identity"`
			Local    bool   `json:"local_count_tokens"`
			Path     string `json:"usage_billing_path"`
			Routing  struct {
				Identity string `json:"key_identity"`
			} `json:"key_routing"`
		} `json:"admin_info"`
	}
	amount := channelKeyDashboardAmount{UnknownTokens: 1, UnknownCost: 1, native: balanceSpend{Requests: 1, Unknown: 1}}
	if common.UnmarshalJsonStr(log.Other, &metadata) != nil {
		return "unknown", amount, ""
	}
	identity := metadata.Admin.Identity
	if identity == "" {
		identity = metadata.Admin.Routing.Identity
	}
	decoded, err := hex.DecodeString(identity)
	if err != nil || len(decoded) != 32 {
		identity = "unknown"
	}
	input := int64(log.PromptTokens)
	valid := true
	for _, count := range []int64{input, metadata.Cache, metadata.Write, metadata.Write5m, metadata.Write1h, metadata.Write12h} {
		if count < 0 || count > common.MaxQuota {
			valid = false
		}
	}
	if metadata.Input != nil {
		input = *metadata.Input
	} else if metadata.Semantic == "anthropic" {
		input += metadata.Cache + max(metadata.Write, metadata.Write5m+metadata.Write1h+metadata.Write12h)
	}
	if valid && input >= 0 && input <= common.MaxQuota && log.CompletionTokens >= 0 && log.CompletionTokens <= common.MaxQuota {
		amount.Tokens, amount.UnknownTokens = float64(input)+float64(log.CompletionTokens), 0
	}
	if channelType == constant.ChannelTypeDeepSeek {
		cost, quote, err := DeepSeekOfficialLogCost(log, "CNY")
		if err == nil {
			amount.Cost, amount.UnknownCost, amount.KnownCost = cost.InexactFloat64(), 0, 1
			if quote.Tier == "rejected" {
				amount.ConfirmedFree = 1
			}
		} else if metadata.Admin.Local || slices.Contains([]string{usageBillingPathLocal, usageBillingPathOpenAIEstimated, usageBillingPathAnthropicEstimated}, metadata.Admin.Path) {
			// Local estimates are a subset of unconfirmed spend. They never
			// increase confirmed cost or rewrite what the customer paid.
			amount.Estimated = 1
		}
		if currency == "USD" {
			cost, quote, err = DeepSeekOfficialLogCost(log, currency)
		}
		if err == nil {
			amount.native.Amount, amount.native.Unknown = cost, 0
			if quote.Tier == "rejected" {
				amount.native.Free = 1
			}
		} else {
			amount.native.Estimated = amount.Estimated
		}
	}
	return identity, amount, metadata.Root.Node
}

// RefreshChannelKeyDashboardHour performs one bounded background slice. False
// means more pages remain, not an incomplete result that may be displayed as 0.
func RefreshChannelKeyDashboardHour(ctx context.Context, channelID int, hour int64, detailed ...bool) (bool, error) {
	channelKeyDashboardCache.projector.Lock()
	defer channelKeyDashboardCache.projector.Unlock()
	key := channelKeyDashboardKey{model.DB, model.LOG_DB, channelID, hour}
	if len(detailed) > 0 && detailed[0] {
		channelKeyDashboardCache.Lock()
		entry := channelKeyDashboardCache.entries[key]
		if entry == nil {
			entry = &channelKeyDashboardEntry{used: time.Now()}
			channelKeyDashboardCache.entries[key] = entry
		}
		entry.detailed, entry.detailUsed = true, time.Now()
		channelKeyDashboardCache.Unlock()
	}
	return refreshChannelKeyDashboardHour(ctx, key)
}

func (work *channelKeyDashboardHour) readBalanceRounds(ctx context.Context, key channelKeyDashboardKey, balanceChannel *model.Channel) error {
	work.sharedAccounts = balanceChannel.DashboardSharedAccounts(key.hour)
	var cursor int64
	for {
		rows, err := model.ListChannelKeyDashboardBalances(ctx, key.main, key.channel, key.hour, key.hour+3600+120, cursor)
		if err != nil {
			return err
		}
		for i := range rows {
			if err := common.UnmarshalJsonStr(rows[i].KeyBalancesJSON, &rows[i].KeyBalances); err != nil && rows[i].KeyBalancesJSON != "" {
				return err
			}
			rows[i].KeyBalancesJSON = ""
		}
		if err := model.PopulateChannelBalanceHistoryIdentities(balanceChannel, rows); err != nil {
			return err
		}
		work.balances = append(work.balances, rows...)
		if len(work.balances) > 4096 {
			return errors.New("channel balance dashboard capacity exceeded")
		}
		if len(rows) < 256 {
			break
		}
		cursor = rows[len(rows)-1].ID
	}
	if balanceChannel.Type == constant.ChannelTypeDeepSeek {
		work.spend = newBalanceSpendHour(key.hour, work.balances)
	}
	// Read a two-minute overlap only for the spend cuts of checks that
	// crossed the hour. The next hour owns the observation itself.
	work.balances = slices.DeleteFunc(work.balances, func(s model.ChannelBalanceSample) bool { return s.CheckedAt >= key.hour+3600 })
	if len(work.balances) > 0 {
		// Resolve the observed balance history against the same channel used
		// above. Key positions and masked previews can change between hours.
		history, err := balanceChannel.BalanceHistoryIdentityByKey()
		if err != nil {
			return err
		}
		work.balanceIDs = history
	}
	return nil
}

func refreshChannelKeyDashboardHour(ctx context.Context, key channelKeyDashboardKey) (bool, error) {
	channelKeyDashboardCache.Lock()
	entry := channelKeyDashboardCache.entries[key]
	if entry == nil {
		entry = &channelKeyDashboardEntry{used: time.Now()}
		channelKeyDashboardCache.entries[key] = entry
	}
	work, previous, detailed := entry.working, entry.published, entry.detailed
	channelKeyDashboardCache.Unlock()
	// A resumed scan must revalidate its original watermark. A newly checked
	// cache hit has not read any pages and can reuse that same check.
	resuming := work != nil
	if work == nil {
		var channel model.Channel
		if err := key.main.WithContext(ctx).First(&channel, key.channel).Error; err != nil {
			return false, err
		}
		views, _, err := channel.KeyConfiguration()
		if err != nil {
			return false, err
		}
		if len(views) > 256 {
			return false, errors.New("channel key dashboard capacity exceeded")
		}
		if previous == nil && !detailed {
			previous = loadChannelKeyHour(ctx, key, channel.Type)
		}
		last := 0
		if previous != nil {
			last = previous.source.LastID
		}
		source, err := model.ReadChannelKeyDashboardSource(ctx, key.logs, key.channel, key.hour, last)
		if err != nil {
			return false, err
		}
		work = &channelKeyDashboardHour{builtAt: time.Now(), source: source, channelType: channel.Type, labels: map[string]string{}, amounts: map[string]channelKeyDashboardAmount{}, flow: map[channelKeyFlowRoute]channelKeyFlowAmount{}, detailed: detailed}
		if err := work.readBalanceRounds(ctx, key, &channel); err != nil {
			return false, err
		}
		// Configuration belongs to this read, never to the historical
		// usage snapshot. Disabled members keep their past consumption.
		if channel.Type == constant.ChannelTypeDeepSeek && channel.ChannelInfo.IsMultiKey && channel.ChannelInfo.MultiKeyMode == constant.MultiKeyModeWeightedUsage {
			work.targetWeights = make(map[string]int, len(views))
			keys := channel.GetKeys()
			for _, view := range views {
				if view.Status == common.ChannelStatusEnabled {
					work.targetWeights[view.KeyIdentity] = channel.EffectiveRoutingWeightForKey(keys[view.KeyIndex])
				} else {
					work.targetWeights[view.KeyIdentity] = 0
				}
			}
			work.appliedAt = channel.RoutingTargetAppliedAt(work.targetWeights)
		}
		for _, view := range views {
			work.labels[view.KeyIdentity] = fmt.Sprintf("Key #%d · %s", view.KeyIndex+1, view.KeyPreview)
		}
		if detailed {
			work.seconds = map[channelKeyDashboardSecond]channelKeyDashboardAmount{}
			work.flowSeconds = map[channelKeyFlowSecond]channelKeyFlowAmount{}
		}
		if previous.canExtend(source, channel.Type, detailed) && work.spend.Currency == previous.spend.Currency &&
			(detailed || slices.Equal(work.spend.Cuts, previous.spend.Cuts)) {
			work.builtAt = previous.builtAt
			work.count, work.cursor.AfterID = previous.count, last
			work.persisted = previous.persisted && previous.count == source.Count
			work.flowInvalid = previous.flowInvalid
			work.flowLimited = previous.flowLimited
			work.probes = previous.probes
			if previous.spend.ByKey == nil || work.spend.ByKey == nil {
				work.spend.ByKey = nil
			} else if slices.Equal(work.spend.Cuts, previous.spend.Cuts) {
				for id, rows := range previous.spend.ByKey {
					work.spend.ByKey[id] = slices.Clone(rows)
				}
			} else {
				// An extra reading split the open hour. Re-bin its in-memory
				// seconds without fetching any log bodies again.
				for second, amount := range previous.seconds {
					work.spend.record(second.at, second.key, amount)
				}
				work.persisted = false
			}
			for id, amount := range previous.amounts {
				work.amounts[id] = amount
			}
			for route, amount := range previous.flow {
				work.flow[route] = amount
			}
			if detailed {
				for second, amount := range previous.seconds {
					work.seconds[second] = amount
				}
				for second, amount := range previous.flowSeconds {
					work.flowSeconds[second] = amount
				}
			}
		}
		// Start at this hour's first matching ID. Scanning the entire historical
		// primary key prefix can exhaust every slice before the first page.
		if source.FirstID > 0 {
			work.cursor.AfterID = max(work.cursor.AfterID, source.FirstID-1)
		}
		channelKeyDashboardCache.Lock()
		entry.working = work
		channelKeyDashboardCache.Unlock()
	}
	// A slice contains at most 16 pages. Requeueing continues from its cursor;
	// high-QPS hours are never truncated at a fixed total number of requests.
	exhausted := false
	for range 16 {
		if work.count == work.source.Count {
			break
		}
		rows, err := model.ListChannelKeyDashboardPage(ctx, key.logs, key.channel, key.hour, work.cursor, work.source.LastID)
		if err != nil {
			return false, err
		}
		// Keep one DB reader. Split only the CPU-heavy reference calculation
		// on large pages, then accumulate in log order
		// so a different CPU count cannot change rounding or the watermark.
		type projection struct {
			key, node string
			amount    channelKeyDashboardAmount
		}
		decoded := make([]projection, len(rows))
		decode := func(start, end int) {
			for i := start; i < end; i++ {
				p := &decoded[i]
				p.key, p.amount, p.node = channelKeyDashboardLog(&rows[i], work.channelType, work.spend.Currency)
			}
		}
		if lanes := min(3, runtime.GOMAXPROCS(0)/4, len(rows)/80); lanes > 1 && work.channelType == constant.ChannelTypeDeepSeek {
			var workers sync.WaitGroup
			for lane := 1; lane < lanes; lane++ {
				workers.Go(func() {
					decode(lane*len(rows)/lanes, (lane+1)*len(rows)/lanes)
				})
			}
			decode(0, len(rows)/lanes)
			workers.Wait()
		} else {
			decode(0, len(rows))
		}
		for i, item := range decoded {
			row := &rows[i]
			identity, amount, node := item.key, item.amount, item.node
			probe := row.Type == model.LogTypeTestConsume
			work.spend.record(row.CreatedAt, identity, amount)
			if probe {
				work.probes++
			} else {
				work.amounts[identity] = work.amounts[identity].add(amount)
			}
			if work.detailed {
				second := channelKeyDashboardSecond{row.CreatedAt, identity, probe}
				value := work.seconds[second].add(amount)
				value.native.add(amount.native)
				work.seconds[second] = value
			}
			// Keep the actual joint route, never allocate a user's usage using
			// the channel's marginal Key shares. Flow follows quota_data's token
			// and settled-charge basis and excludes failed attempts and tests.
			if !work.flowLimited && row.Type == model.LogTypeConsume && row.Group != "" {
				if row.PromptTokens < 0 || row.PromptTokens > common.MaxQuota || row.CompletionTokens < 0 || row.CompletionTokens > common.MaxQuota || row.Quota < 0 || row.Quota > common.MaxQuota {
					work.flowInvalid = true
				} else {
					route := channelKeyFlowRoute{row.UserId, row.Username, node, row.TokenId, row.Group, row.ModelName, identity}
					value := channelKeyFlowAmount{1, int64(row.PromptTokens) + int64(row.CompletionTokens), int64(row.Quota)}
					work.flow[route] = work.flow[route].add(value)
					if work.detailed {
						second := channelKeyFlowSecond{row.CreatedAt, route}
						work.flowSeconds[second] = work.flowSeconds[second].add(value)
					}
				}
			}
			work.count++
			work.cursor.CreatedAt, work.cursor.ID = row.CreatedAt, row.Id
		}
		if len(work.flow) > 20000 || len(work.flowSeconds) > 50000 {
			work.flowLimited, work.flow, work.flowSeconds = true, nil, nil
		}
		if len(work.amounts) > 2048 || len(work.seconds) > 100000 {
			return false, errors.New("channel key dashboard capacity exceeded")
		}
		if len(rows) == 0 {
			exhausted = true
			break
		}
		if work.count >= work.source.Count {
			break
		}
		if ctx.Err() != nil {
			return false, ctx.Err()
		}
	}
	channelKeyDashboardCache.Lock()
	if !channelKeyFlowWithinCapacity() {
		work.flowLimited, work.flow, work.flowSeconds = true, nil, nil
	}
	withinCapacity := channelKeyDashboardWithinCapacity()
	if !withinCapacity {
		entry.working = nil
	}
	channelKeyDashboardCache.Unlock()
	if !withinCapacity {
		return false, errors.New("channel key dashboard capacity exceeded")
	}
	if !exhausted && work.count < work.source.Count {
		return false, nil
	}
	if resuming || work.cursor.ID != 0 || exhausted {
		latest, err := model.ReadChannelKeyDashboardSource(ctx, key.logs, key.channel, key.hour, work.source.LastID)
		if err != nil {
			return false, err
		}
		if work.count != work.source.Count || latest.PrefixCount != work.count || latest.PrefixVersion != work.source.RowVersion {
			channelKeyDashboardCache.Lock()
			entry.working = nil
			channelKeyDashboardCache.Unlock()
			return false, nil
		}
	}
	// Never discard a completed fixed watermark solely because the shared
	// finance projector advanced. Retaining the source revision makes the next
	// refresh rebuild a corrected stable source, without starving busy hours.
	if !work.persisted {
		work.persisted = storeChannelKeyHour(ctx, key, work)
	}
	channelKeyDashboardCache.Lock()
	defer channelKeyDashboardCache.Unlock()
	// Never publish a non-detailed hour to satisfy a concurrently requested edge.
	if entry.detailed && !work.detailed {
		entry.working = nil
		return false, nil
	}
	if !channelKeyDashboardWithinCapacity() {
		entry.working = nil
		return false, errors.New("channel key dashboard capacity exceeded")
	}
	if entry.ready != nil {
		close(entry.ready)
		entry.ready = nil
	}
	entry.published, entry.working, entry.checked, entry.failed = work, nil, time.Now(), ""
	return true, nil
}

func channelKeyDashboardWorker(parent context.Context, warm bool) {
	var ticks <-chan time.Time
	var nextHistory time.Time
	if warm {
		ticker := time.NewTicker(15 * time.Second)
		defer ticker.Stop()
		ticks = ticker.C
		now := time.Now()
		warmChannelKeyHours(parent, now, true, true)
		nextHistory = now.Add(time.Minute)
	}
	for {
		var key channelKeyDashboardKey
		select {
		case <-parent.Done():
			return
		case now := <-ticks:
			history := !now.Before(nextHistory)
			warmChannelKeyHours(parent, now, history, false)
			if history {
				nextHistory = now.Add(time.Minute)
			}
			continue
		case key = <-channelKeyDashboardCache.jobs:
		}
		channelKeyDashboardCache.projector.Lock()
		ctx, cancel := context.WithTimeout(parent, 3*time.Second)
		done, err := refreshChannelKeyDashboardHour(ctx, key)
		cancel()
		channelKeyDashboardCache.Lock()
		entry := channelKeyDashboardCache.entries[key]
		entry.queued = false
		if entry.working != nil && !channelKeyFlowWithinCapacity() {
			entry.working.flowLimited, entry.working.flow, entry.working.flowSeconds = true, nil, nil
		}
		if !channelKeyDashboardWithinCapacity() {
			entry.working = nil
			err = errors.New("channel key dashboard capacity exceeded")
		}
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			// Preserve the cursor of already processed pages across IO timeouts.
			select {
			case channelKeyDashboardCache.jobs <- key:
				entry.queued = true
			default:
			}
		} else if err != nil {
			entry.failed, entry.checked, entry.working = "channel_key_aggregation_failed", time.Now(), nil
		} else if !done {
			select {
			case channelKeyDashboardCache.jobs <- key:
				entry.queued = true
			default:
			}
		}
		if !entry.queued && entry.ready != nil {
			close(entry.ready)
			entry.ready = nil
		}
		channelKeyDashboardCache.Unlock()
		channelKeyDashboardCache.projector.Unlock()
		// Yield between bounded slices; this worker must not monopolize database IO.
		time.Sleep(10 * time.Millisecond)
	}
}

func channelKeyDashboardHours(channelID int, from, to int64) (map[int64]*channelKeyDashboardHour, string) {
	channelKeyDashboardCache.once.Do(func() { go channelKeyDashboardWorker(context.Background(), false) })
	result := map[int64]*channelKeyDashboardHour{}
	status := ""
	channelKeyDashboardCache.Lock()
	defer channelKeyDashboardCache.Unlock()
	now := time.Now()
	for key, entry := range channelKeyDashboardCache.entries {
		if !entry.queued && now.Sub(entry.used) > 15*time.Minute {
			delete(channelKeyDashboardCache.entries, key)
			continue
		}
		if !entry.queued && entry.working == nil && entry.detailed && now.Sub(entry.detailUsed) > 2*time.Minute {
			entry.detailed = false
			if entry.published != nil {
				copy := *entry.published
				copy.seconds, copy.detailed = nil, false
				copy.flowSeconds = nil
				entry.published = &copy
			}
		}
	}
	for hour := from - from%3600; hour <= (to-1)-(to-1)%3600; hour += 3600 {
		key := channelKeyDashboardKey{model.DB, model.LOG_DB, channelID, hour}
		entry := channelKeyDashboardCache.entries[key]
		detailed := hour < from || hour+3600 > to
		if entry == nil {
			if len(channelKeyDashboardCache.entries) >= 1024 {
				status = "channel_key_aggregation_failed"
				continue
			}
			entry = &channelKeyDashboardEntry{}
			channelKeyDashboardCache.entries[key] = entry
		}
		entry.used, entry.detailed = now, entry.detailed || detailed
		if detailed {
			entry.detailUsed = now
		}
		interval := time.Minute
		if hour == now.Unix()/3600*3600 {
			interval = 15 * time.Second
		}
		if !entry.queued && (entry.checked.IsZero() || now.Sub(entry.checked) >= interval || (detailed && entry.published != nil && !entry.published.detailed)) {
			select {
			case channelKeyDashboardCache.jobs <- key:
				entry.queued = true
			default:
			}
		}
		if entry.failed != "" {
			status = entry.failed
		}
		if entry.published == nil || (detailed && !entry.published.detailed) {
			if status == "" {
				status = "channel_key_aggregation_pending"
			}
			continue
		}
		result[hour] = entry.published
	}
	return result, status
}

// QueryChannelKeyDashboard reads a bounded channel directory and cached
// aggregates. SSE never scans logs or waits for the background projection.
func QueryChannelKeyDashboard(ctx context.Context, query model.DashboardQuery) *model.DashboardQueryResult {
	result := &model.DashboardQueryResult{From: query.From, To: query.To, Series: []model.DashboardSeries{}, Coverage: []model.DashboardCoverage{}}
	allChannels, hasTargets := false, false
	var requested []int
	for _, target := range query.Queries {
		if target.Hide || (target.GroupBy != "" && target.GroupBy != "channel") || len(target.Filters.Users)+len(target.Filters.Models)+len(target.Filters.Groups)+len(target.Filters.Nodes) != 0 {
			continue
		}
		hasTargets = true
		allChannels = allChannels || len(target.Filters.Channels) == 0
		requested = append(requested, target.Filters.Channels...)
	}
	slices.Sort(requested)
	requested = slices.Compact(requested)
	channels := map[int]string{}
	var available []int
	directoryReason := ""
	if hasTargets {
		if !allChannels && len(requested) > 100 {
			directoryReason = "channel_key_scope_limit"
		} else {
			ids := requested
			if allChannels {
				ids = nil
			}
			read, cancel := context.WithTimeout(ctx, 500*time.Millisecond)
			catalog, err := model.ListChannelKeyDashboardChannels(read, ids)
			cancel()
			if err != nil {
				directoryReason = "channel_key_aggregation_failed"
			} else if len(catalog) > 100 {
				directoryReason = "channel_key_scope_limit"
			} else {
				for _, channel := range catalog {
					name := channel.Name
					if name == "" {
						name = fmt.Sprintf("#%d", channel.ID)
					}
					channels[channel.ID] = name
					available = append(available, channel.ID)
				}
			}
		}
	}
	type projection struct {
		hours  map[int64]*channelKeyDashboardHour
		reason string
	}
	projections := map[int]projection{}
	reserved := map[int]bool{}
	from, to := (query.From+999)/1000, (query.To+999)/1000
	hourCount := int64(0)
	if from < to {
		hourCount = ((to-1)/3600 - from/3600) + 1
	}
	points := 0
	for _, target := range query.Queries {
		if target.Hide {
			continue
		}
		coverage := model.DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "channel_history", Status: "unavailable", Unit: "short", EffectiveIntervalMS: max(3600000, (query.IntervalMS+3599999)/3600000*3600000)}
		if target.Metric != "channel_key_tokens" {
			coverage.Unit = "currency:financial:¥"
		}
		if target.Instant {
			coverage.EffectiveIntervalMS = query.To - query.From
		}
		if (target.GroupBy != "" && target.GroupBy != "channel") || len(target.Filters.Users)+len(target.Filters.Models)+len(target.Filters.Groups)+len(target.Filters.Nodes) != 0 {
			coverage.Reason = "channel_key_scope_unsupported"
			result.Coverage = append(result.Coverage, coverage)
			continue
		}
		if directoryReason != "" {
			coverage.Reason = directoryReason
			result.Coverage = append(result.Coverage, coverage)
			continue
		}
		selected := slices.Clone(target.Filters.Channels)
		if len(selected) == 0 {
			selected = available
		} else {
			slices.Sort(selected)
			selected = slices.Compact(selected)
		}
		newChannels := 0
		for _, id := range selected {
			if !reserved[id] {
				newChannels++
			}
		}
		if int64(len(reserved)+newChannels)*hourCount > 1024 {
			coverage.Reason = "channel_key_scope_limit"
			result.Coverage = append(result.Coverage, coverage)
			continue
		}
		if len(selected) == 0 {
			coverage.Status, coverage.Reason = "partial", "no_records"
			result.Coverage = append(result.Coverage, coverage)
		}
		for _, id := range selected {
			reserved[id] = true
			channelCoverage := coverage
			channelCoverage.ChannelID, channelCoverage.Channel = id, channels[id]
			if channelCoverage.Channel == "" {
				channelCoverage.Channel = fmt.Sprintf("#%d", id)
				channelCoverage.Reason = "channel_key_aggregation_failed"
				result.Coverage = append(result.Coverage, channelCoverage)
				continue
			}
			if points >= 50000 || len(result.Series) >= 2048 {
				channelCoverage.Reason = "channel_key_scope_limit"
				result.Coverage = append(result.Coverage, channelCoverage)
				continue
			}
			if from >= to {
				channelCoverage.Status, channelCoverage.Reason = "partial", "no_records"
				result.Coverage = append(result.Coverage, channelCoverage)
				continue
			}
			data, found := projections[id]
			if !found {
				data.hours, data.reason = channelKeyDashboardHours(id, from, to)
				projections[id] = data
			}
			channelCoverage.Reason = data.reason
			if data.reason != "" {
				result.Coverage = append(result.Coverage, channelCoverage)
				continue
			}
			channelCoverage.Status, channelCoverage.Reason = "partial", "channel_key_recorded_usage"
			channelCoverage.ObservedFrom, channelCoverage.ObservedUntil = max(query.From, from*1000), query.To
			var series []model.DashboardSeries
			if target.Metric == "channel_account_balance_decrease" {
				series = channelKeyDashboardBalances(query, target, data.hours, &channelCoverage)
			} else {
				series = channelKeyDashboardSeries(query, target, data.hours, &channelCoverage)
			}
			channelPoints := 0
			for _, item := range series {
				channelPoints += len(item.Points)
			}
			if points+channelPoints > 50000 || len(result.Series)+len(series) > 2048 {
				channelCoverage.Status, channelCoverage.Reason = "unavailable", "channel_key_scope_limit"
				channelCoverage.ObservedFrom, channelCoverage.ObservedUntil = 0, 0
			} else {
				for _, item := range series {
					item.Labels["channel_id"], item.Labels["channel"] = fmt.Sprint(id), channelCoverage.Channel
					result.Series = append(result.Series, item)
				}
				points += channelPoints
			}
			result.Coverage = append(result.Coverage, channelCoverage)
		}
	}
	return result
}

func channelKeyDashboardSeries(query model.DashboardQuery, target model.DashboardTarget, hours map[int64]*channelKeyDashboardHour, coverage *model.DashboardCoverage) []model.DashboardSeries {
	labels := map[string]string{}
	buckets := map[string]map[int64]channelKeyDashboardAmount{}
	from, to := (query.From+999)/1000, (query.To+999)/1000
	step := max(int64(1), coverage.EffectiveIntervalMS/1000)
	officialSupported := true
	identitiesInRange := map[string]bool{}
	for _, data := range hours {
		for id := range data.amounts {
			identitiesInRange[id] = true
		}
		for id := range data.labels {
			identitiesInRange[id] = true
		}
	}
	if !target.Instant {
		step = max(step, ((to-from)*int64(max(1, len(identitiesInRange)))+16000*3600-1)/(16000*3600)*3600)
		coverage.EffectiveIntervalMS = step * 1000
	}
	ordered := make([]int64, 0, len(hours))
	for hour := range hours {
		ordered = append(ordered, hour)
	}
	slices.Sort(ordered)
	var history map[string][][2]float64
	var windows []routingCostWindow
	var width int64
	limit := min(10000, 16000/max(1, len(identitiesInRange)))
	if target.Instant && target.Metric == "channel_key_official_cost" && len(ordered) > 0 {
		history = routingTargetHistory(hours, ordered, from, to)
		if len(hours[ordered[len(ordered)-1]].targetWeights) > 0 && limit > 0 {
			width = 300
			if to-from <= 3600 {
				width = 60
			}
			width = max(width, (to-from+int64(limit)-1)/int64(limit))
		}
	}
	for _, hour := range ordered {
		data := hours[hour]
		for key, label := range data.labels {
			labels[key] = label
		}
		officialSupported = officialSupported && data.channelType == constant.ChannelTypeDeepSeek
		amounts := data.amounts
		start := max(hour, from)
		var parts []routingCostWindow
		if width > 0 {
			parts = routingCostWindows(data, hour, start, min(to, hour+3600), width)
			windows = append(windows, parts...)
		}
		if hour < from || hour+3600 > to {
			amounts = map[string]channelKeyDashboardAmount{}
			for second, amount := range data.seconds {
				if !second.probe && second.at >= from && second.at < to {
					amounts[second.key] = amounts[second.key].add(amount)
					if len(parts) > 0 {
						cost := parts[(second.at-start)/width].amounts
						cost[second.key] = cost[second.key].add(amount)
					}
				}
			}
		}
		for key, amount := range amounts {
			if buckets[key] == nil {
				buckets[key] = map[int64]channelKeyDashboardAmount{}
			}
			bucket := max(from, hour-hour%step)
			if target.Instant {
				bucket = from
			}
			buckets[key][bucket] = buckets[key][bucket].add(amount)
		}
		if target.Metric == "channel_key_official_cost" {
			coverage.Reason = "channel_key_official_reference"
			if data.channelType != constant.ChannelTypeDeepSeek {
				coverage.Reason = "channel_key_official_price_unavailable"
			}
		}
	}
	for key := range labels {
		if buckets[key] == nil {
			buckets[key] = map[int64]channelKeyDashboardAmount{}
		}
	}
	identities := make([]string, 0, len(buckets))
	for id := range buckets {
		identities = append(identities, id)
	}
	slices.Sort(identities)
	var actual map[string][][3]float64
	var windowCosts [][2]float64
	if officialSupported && len(windows) > 0 {
		actual, windowCosts = routingActualHistory(windows, identities, limit, query.To)
	}
	series := make([]model.DashboardSeries, 0, len(identities))
	for _, id := range identities {
		label := labels[id]
		if label == "" {
			label = "Unknown key"
			coverage.Reason = "channel_key_identity_unknown"
		}
		item := model.DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{"key": label, "key_identity": id}, Points: []model.DashboardPoint{}}
		if target.Instant && len(ordered) > 0 {
			// Group numbers are local to one reconciliation. Use exactly one
			// snapshot for the entire channel, even across a midnight boundary.
			latest := hours[ordered[len(ordered)-1]]
			if weight, ok := latest.targetWeights[id]; ok && target.Metric == "channel_key_official_cost" {
				item.Labels["target_weight"] = strconv.Itoa(weight)
			}
			item.TargetHistory = history[id]
			item.ActualHistory = actual[id]
			// The dashboard needs one denominator per interval, independent
			// of the number of Keys and how the UI groups accounts.
			if len(series) == 0 {
				item.WindowCosts = windowCosts
			}
			if group := latest.sharedAccounts[id]; group != "" && latest.labels[id] != "" {
				item.Labels["shared_account"] = group
			}
		}
		for bucket := from - from%step; bucket < to; bucket += step {
			at := max(from, bucket)
			amount := buckets[id][at]
			value, unknown := amount.Tokens, amount.UnknownTokens
			if target.Metric == "channel_key_official_cost" {
				value, unknown = amount.Cost, amount.UnknownCost
			}
			if target.Metric == "channel_key_official_cost" && !officialSupported {
				unknown = 1
			}
			point := model.DashboardPoint{Ts: at * 1000}
			if target.Instant {
				point.Ts = query.From
			}
			if target.Metric == "channel_key_official_cost" {
				point.EstimatedCount = amount.Estimated
				point.ConfirmedFreeCount = amount.ConfirmedFree
			}
			if unknown == 0 {
				point.Value = &value
			} else if target.Metric == "channel_key_official_cost" {
				coverage.Reason = "channel_key_official_price_unavailable"
				point.UnconfirmedCount = amount.UnknownCost
				if amount.UnknownCost > 0 && amount.KnownCost > 0 {
					point.PartialValue = &value
				}
			}
			item.Points = append(item.Points, point)
			if target.Instant {
				break
			}
		}
		series = append(series, item)
	}
	return series
}

// Cost windows use the same confirmed CNY numerator as the Key table. A
// balance read provides a time boundary only, never the amount or a weight.
type routingCostWindow struct {
	from, to int64
	amounts  map[string]channelKeyDashboardAmount
}

func routingCostWindows(data *channelKeyDashboardHour, hour, start, end, width int64) []routingCostWindow {
	partial := start != hour || end != hour+3600
	if partial {
		// Only boundary hours retain seconds. The caller fills these windows
		// in the same pass used to restrict the table to the selected range.
		var windows []routingCostWindow
		for at := start; at < end; at += width {
			windows = append(windows, routingCostWindow{at, min(end, at+width), make(map[string]channelKeyDashboardAmount)})
		}
		return windows
	}
	whole := []routingCostWindow{{start, end, data.amounts}}
	s := &data.spend
	// Native slices include probes and can be USD. Fall back to the verified
	// user-only hourly CNY total if they aren't interchangeable.
	if width >= 3600 || data.probes != 0 || s.Currency != "CNY" || s.ByKey == nil || len(s.Cuts) == 0 || len(s.ByKey) != len(data.amounts) {
		return whole
	}
	var windows []routingCostWindow
	for i := 0; i <= len(s.Cuts); i++ {
		until := end
		if i < len(s.Cuts) {
			until = s.Cuts[i]
			// Several Keys may have been read a second apart in the same round.
			if until-start < width*4/5 || end-until < width/2 {
				continue
			}
		}
		amounts := make(map[string]channelKeyDashboardAmount, len(data.amounts))
		for id := range data.amounts {
			if s.ByKey[id] == nil {
				return whole
			}
			v, ok := s.span(hour, start, until, id, "CNY")
			if !ok {
				return whole
			}
			amounts[id] = channelKeyDashboardAmount{Cost: v.Amount.InexactFloat64(), KnownCost: v.Requests - v.Unknown, UnknownCost: v.Unknown}
		}
		windows = append(windows, routingCostWindow{start, until, amounts})
		start = until
	}
	return windows
}

// Bound the entire channel, combining money before dividing. Missing cost
// and a real zero are different. Never extrapolate across an empty window.
func routingActualHistory(windows []routingCostWindow, ids []string, limit int, untilMS int64) (map[string][][3]float64, [][2]float64) {
	if len(windows) == 0 || limit <= 0 {
		return nil, nil
	}
	var costs [][2]float64
	result := make(map[string][][3]float64, len(ids))
	stride := (len(windows) + limit - 1) / limit
	for batch := range slices.Chunk(windows, stride) {
		amounts := batch[0].amounts
		if len(batch) > 1 {
			amounts = make(map[string]channelKeyDashboardAmount)
			for _, w := range batch {
				for id, v := range w.amounts {
					amounts[id] = amounts[id].add(v)
				}
			}
		}
		var total float64
		for _, id := range ids {
			total += amounts[id].Cost
		}
		if total <= 0 {
			continue
		}
		start, end := batch[0].from*1000, min(untilMS, batch[len(batch)-1].to*1000)
		// Stabilize sub-unit roundoff from the open hour's unordered seconds.
		rounded := math.Round(total*1e8) / 1e8
		if rounded > 0 {
			costs = append(costs, [2]float64{float64(start), rounded})
		}
		for _, id := range ids {
			v := amounts[id]
			if v.UnknownCost > 0 && v.KnownCost == 0 {
				continue
			}
			share := math.Round(v.Cost/total*1e8) / 1e6
			result[id] = append(result[id], [3]float64{float64(start), float64(end), share})
		}
	}
	return result, costs
}

// Only record targets actually observed with a complete denominator. Keep the
// first and last observations in each bin for long ranges, never backfill.
func routingTargetHistory(hours map[int64]*channelKeyDashboardHour, ordered []int64, from, to int64) map[string][][2]float64 {
	latest := hours[ordered[len(ordered)-1]]
	if latest.channelType != constant.ChannelTypeDeepSeek || len(latest.targetWeights) == 0 {
		return nil
	}
	type snapshot struct {
		at     int64
		shares map[string]float64
	}
	var recorded []snapshot
	seen := map[int64]bool{}
	var lastObserved int64
	for _, hour := range ordered {
		data := hours[hour]
		for _, sample := range data.balances {
			if sample.CheckedAt < from || len(sample.KeyBalances) == 0 {
				continue
			}
			appliedAt := sample.KeyBalances[0].TargetAppliedAt
			if sample.CheckedAt >= to && (appliedAt < from || appliedAt >= to) {
				continue
			}
			weights := make(map[string]int, len(sample.KeyBalances))
			total := 0
			for _, key := range sample.KeyBalances {
				if key.TargetWeight == nil || key.TargetAppliedAt != appliedAt || key.HistoryIdentity == "" || *key.TargetWeight < 0 || *key.TargetWeight > 1000 {
					break
				}
				weights[key.HistoryIdentity] = *key.TargetWeight
				total += *key.TargetWeight
			}
			if total <= 0 || len(weights) != len(sample.KeyBalances) {
				continue
			}
			shares := make(map[string]float64, len(weights))
			for id, history := range data.balanceIDs {
				if weight, ok := weights[history]; ok {
					shares[id] = float64(weight) * 100 / float64(total)
				}
			}
			// Older jobs stamped their start time. A concurrent balance read
			// may still have observed the preceding target afterwards. Keep
			// the transition ordered after that observation, including on a
			// same-second tie. Never change a later manual observation.
			if appliedAt > 0 && appliedAt >= from && appliedAt < to && appliedAt <= sample.CheckedAt && !seen[appliedAt] {
				recorded = append(recorded, snapshot{max(appliedAt, lastObserved), shares})
				seen[appliedAt] = true
			}
			if sample.CheckedAt < to {
				recorded = append(recorded, snapshot{sample.CheckedAt, shares})
				lastObserved = sample.CheckedAt
			}
		}
	}
	if at := latest.appliedAt; at > 0 && at >= from && at < to && !seen[at] {
		total := 0
		for _, weight := range latest.targetWeights {
			total += weight
		}
		if total > 0 {
			shares := make(map[string]float64, len(latest.targetWeights))
			for id, n := range latest.targetWeights {
				shares[id] = float64(n) * 100 / float64(total)
			}
			recorded = append(recorded, snapshot{max(at, lastObserved), shares})
		}
	}
	slices.SortStableFunc(recorded, func(a, b snapshot) int { return cmp.Compare(a.at, b.at) })
	result := make(map[string][][2]float64)
	maxPoints := max(2, 16000/len(latest.targetWeights))
	stride := max(1, (len(recorded)*2+maxPoints-1)/maxPoints)
	for i, row := range recorded {
		if i+1 < len(recorded) && (row.at == recorded[i+1].at || i%stride != 0 && (i+1)%stride != 0) {
			continue
		}
		for id, share := range row.shares {
			result[id] = append(result[id], [2]float64{float64(row.at * 1000), share})
		}
	}
	return result
}

// Missing historical members must never assign a shared account's entire
// decrease to just its surviving keys. Use only the Key series' opaque IDs.
func dashboardAccountMembers(histories []string, keyByHistory map[string]string) string {
	keys := make([]string, len(histories))
	for i, history := range histories {
		key := keyByHistory[history]
		if key == "" {
			return ""
		}
		keys[i] = key
	}
	return strings.Join(keys, ",")
}

func channelKeyDashboardBalances(query model.DashboardQuery, target model.DashboardTarget, hours map[int64]*channelKeyDashboardHour, coverage *model.DashboardCoverage) []model.DashboardSeries {
	coverage.Source, coverage.Reason = "channel_history", "channel_balance_shared_inference"
	var samples []model.ChannelBalanceSample
	keyByHistory := make(map[string]string)
	latestHour := int64(0)
	for hour, data := range hours {
		latestHour = max(latestHour, hour)
		samples = append(samples, data.balances...)
		for key, history := range data.balanceIDs {
			if data.labels[key] != "" {
				keyByHistory[history] = key
			}
		}
	}
	slices.SortFunc(samples, func(a, b model.ChannelBalanceSample) int {
		if a.CheckedAt < b.CheckedAt {
			return -1
		}
		if a.CheckedAt > b.CheckedAt {
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	if latest := hours[latestHour]; latest != nil && latest.channelType == constant.ChannelTypeDeepSeek {
		known := map[string]string{}
		for history, id := range keyByHistory {
			if group := latest.sharedAccounts[id]; group != "" {
				known[history] = group
			}
		}
		alignSharedBalances(samples, known)
	}
	type observation struct {
		balance      decimal.Decimal
		currency     string
		at, sampleID int64
	}
	previous := map[string]observation{}
	previousConfiguration := ""
	values := map[string]map[int64]float64{}
	labels := map[string]string{}
	members := map[string]string{}
	external := map[string]float64{}
	unpriced := map[string]bool{}
	upperBound := map[string]bool{}
	from, to, step := (query.From+999)/1000, (query.To+999)/1000, max(int64(1), coverage.EffectiveIntervalMS/1000)
	coverage.ObservedFrom, coverage.ObservedUntil = 0, 0
	for _, sample := range samples {
		if sample.ConfigurationHash != previousConfiguration {
			previous = map[string]observation{}
		}
		previousConfiguration = sample.ConfigurationHash
		type interval struct {
			decrease             decimal.Decimal
			ids                  []string
			numbers              []int
			at, start, costStart int64
			currency             string
		}
		intervals := map[string]*interval{}
		current := map[string]observation{}
		for _, reading := range sample.KeyBalances {
			id := reading.HistoryIdentity
			if id == "" {
				continue
			}
			if _, duplicate := current[id]; duplicate {
				continue
			}
			point, valid := dailyWeightBalancePoint(reading, sample, false)
			if !valid {
				continue
			}
			amount, err := decimal.NewFromString(point.amount)
			if err != nil {
				continue
			}
			at := point.at
			if at >= to {
				continue
			}
			now := observation{balance: amount, currency: reading.RawCurrency, at: at, sampleID: sample.ID}
			current[id] = now
			before, exists := previous[id]
			if !exists || before.at < from || before.at >= now.at || before.currency != now.currency || now.balance.GreaterThan(before.balance) {
				continue
			}
			// Compare the same collection rounds: sequential Key lookups may
			// cross a second boundary. Equal native balances remain only the
			// user's shared-account heuristic, not a provider-confirmed identity.
			group := fmt.Sprintf("%s/%d/%d/%s/%s", now.currency, before.sampleID, now.sampleID, before.balance.String(), now.balance.String())
			entry := intervals[group]
			if entry == nil {
				entry = &interval{decrease: before.balance.Sub(now.balance), at: now.at, start: before.at, currency: now.currency}
				intervals[group] = entry
			}
			entry.start, entry.at = min(entry.start, before.at), max(entry.at, now.at)
			entry.costStart = max(entry.costStart, before.at)
			entry.ids = append(entry.ids, id)
			entry.numbers = append(entry.numbers, reading.Index+1)
		}
		previous = current // failures, removed keys and missing readings break continuity
		for _, entry := range intervals {
			decrease := entry.decrease
			rate := 1.0
			if entry.currency == "USD" {
				rate = operation_setting.USDExchangeRate
				if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
					continue
				}
				decrease = decrease.Mul(decimal.NewFromFloat(rate))
			}
			amount := decrease.InexactFloat64()
			if math.IsNaN(amount) || math.IsInf(amount, 0) {
				continue
			}
			if coverage.ObservedFrom == 0 || entry.start*1000 < coverage.ObservedFrom {
				coverage.ObservedFrom = entry.start * 1000
			}
			coverage.ObservedUntil = max(coverage.ObservedUntil, entry.at*1000)
			slices.Sort(entry.ids)
			slices.Sort(entry.numbers)
			numbers := make([]string, len(entry.numbers))
			for i, number := range entry.numbers {
				numbers[i] = strconv.Itoa(number)
			}
			hash := sha256.Sum256([]byte(strings.Join(entry.ids, "/")))
			id := hex.EncodeToString(hash[:])
			labels[id] = "Key #" + strings.Join(numbers, ",")
			if values[id] == nil {
				values[id] = map[int64]float64{}
				if target.Instant {
					members[id] = dashboardAccountMembers(entry.ids, keyByHistory)
				}
			}
			bucket := max(from, entry.at-entry.at%step)
			if target.Instant {
				bucket = from
				// Subtract only usage in the exact accepted intervals, including
				// probes. A top-up, gap or partial trailing minute cannot distort
				// the estimate by subtracting a whole calendar day's cost.
				ids := strings.Split(members[id], ",")
				spend, ok := accountSpend(hours, ids, entry.currency, entry.costStart, entry.at)
				unknown, complete := accountSpend(hours, []string{"unknown"}, entry.currency, entry.costStart, entry.at)
				if !ok || !complete || unknown.Requests > 0 {
					unpriced[id] = true
				} else {
					external[id] += amount - spend.Amount.InexactFloat64()*rate
					upperBound[id] = upperBound[id] || spend.Unknown > 0
				}
			}
			values[id][bucket] += amount
		}
	}
	ids := make([]string, 0, len(values))
	for id := range values {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	if len(ids) > 2048 {
		coverage.Status, coverage.Reason = "unavailable", "channel_key_aggregation_failed"
		return nil
	}
	if !target.Instant && int64(len(ids))*((to-from+step-1)/step) > 16000 {
		coverage.Status, coverage.Reason = "unavailable", "channel_key_aggregation_failed"
		coverage.ObservedFrom, coverage.ObservedUntil = 0, 0
		return nil
	}
	result := make([]model.DashboardSeries, 0, len(ids))
	for _, id := range ids {
		item := model.DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{"account": labels[id], "account_identity": id, "currency": "CNY"}, Points: []model.DashboardPoint{}}
		if members[id] != "" {
			item.Labels["account_keys"] = members[id]
		}
		for bucket := from - from%step; bucket < to; bucket += step {
			at := max(from, bucket)
			point := model.DashboardPoint{Ts: at * 1000}
			if target.Instant {
				point.Ts = query.From
			}
			if value, exists := values[id][at]; exists {
				point.Value = &value
				if target.Instant && !unpriced[id] && external[id] >= 0 {
					cost := external[id]
					point.ExternalUsage = &cost
					point.ExternalUpperBound = upperBound[id]
				}
			}
			item.Points = append(item.Points, point)
			if target.Instant {
				break
			}
		}
		result = append(result, item)
	}
	if len(result) == 0 {
		coverage.Status, coverage.Reason = "unavailable", "channel_balance_observations_missing"
	}
	return result
}
