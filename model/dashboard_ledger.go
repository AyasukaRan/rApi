package model

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/samber/hot"
	"gorm.io/gorm"
)

// The financial hour's existing revision fences repairs and mixed-version
// writers. These facts are advisory projections, never an accounting input.
type dashboardLedgerKey struct {
	Minute           int64
	UserID           int
	TokenID          int
	ClientTool       string
	FinanceNode      string
	FinanceNodeKnown bool
	User             string
	Model            string
	Group            string
	Channel          int
	Node             string // Empty means an unreceipted log from this database's local node.
}
type dashboardLedgerCell struct {
	Key     dashboardLedgerKey
	Seconds map[int]dashboardLedgerUsage
}
type dashboardLedgerUsage struct {
	Quota   int64
	Count   int64
	Finance DashboardFinance
}

func (usage *dashboardLedgerUsage) add(other dashboardLedgerUsage) error {
	if other.Quota < 0 || other.Count < 0 || other.Quota > int64(common.MaxWalletQuota)-usage.Quota || other.Count > int64(common.MaxWalletQuota)-usage.Count {
		return errDashboardLedgerLimit
	}
	usage.Quota += other.Quota
	usage.Count += other.Count
	usage.Finance.add(other.Finance)
	return nil
}

type dashboardLedgerHour struct {
	Version    int
	Source     string
	Complete   bool
	ComputedAt int64
	LogCount   int64
	LastID     int
	Cells      []dashboardLedgerCell
}
type dashboardLedgerWarmRequest struct {
	db   *gorm.DB
	hour int64
}

var dashboardLedgerWarmRequests = make(chan dashboardLedgerWarmRequest, 4096)
var errDashboardLedgerLimit = errors.New("dashboard ledger projection limit exceeded")

// Never wait for statistics from request completion or satellite import.
// A full queue loses only a hint; the existing historical sweep reconciles it.
func requestDashboardLedgerHour(hour int64) {
	if hour < 0 {
		return
	}
	select {
	case dashboardLedgerWarmRequests <- dashboardLedgerWarmRequest{LOG_DB, hour}:
	default:
	}
}

func dashboardLedgerSource() string {
	raw := os.Getenv("DASHBOARD_BUSINESS_SOURCE")
	if raw == "" {
		return ""
	}
	var source DashboardBusinessSource
	if common.UnmarshalJsonStr(raw, &source) != nil || source.Validate() != nil {
		return raw
	}
	encoded, err := common.Marshal(source)
	if err != nil {
		return raw
	}
	return string(encoded)
}

func decodeDashboardLedgerHour(row DashboardFinanceHour) (dashboardLedgerHour, bool) {
	var value dashboardLedgerHour
	if len(row.LedgerPayload) == 0 || len(row.LedgerPayload) > 8<<20 || row.LedgerRevision != row.Revision || common.Unmarshal(row.LedgerPayload, &value) != nil || value.Version != 2 || len(value.Cells) > 20000 {
		return value, false
	}
	// A receipt-partitioned ledger records every receipt's actual node, even
	// before the node appears in the dashboard filter. Expanding that filter
	// does not change historical attribution. Never reuse a different store,
	// a re-partitioned local source, or a source that lost a member.
	if current := dashboardLedgerSource(); value.Source != current {
		var prior, next DashboardBusinessSource
		if common.UnmarshalJsonStr(value.Source, &prior) != nil || prior.Validate() != nil ||
			common.UnmarshalJsonStr(current, &next) != nil || next.Validate() != nil ||
			prior.ID != next.ID || prior.LogLocalNode == "" || prior.LogLocalNode != next.LogLocalNode ||
			len(prior.Nodes) >= len(next.Nodes) {
			return value, false
		}
		for _, node := range prior.Nodes {
			if !slices.Contains(next.Nodes, node) {
				return value, false
			}
		}
		value.Source = current
	}
	return value, true
}
func dashboardLedgerCells(hour dashboardLedgerHour) map[dashboardLedgerKey]map[int]dashboardLedgerUsage {
	cells := make(map[dashboardLedgerKey]map[int]dashboardLedgerUsage, len(hour.Cells))
	for _, cell := range hour.Cells {
		cells[cell.Key] = cell.Seconds
	}
	return cells
}
func addDashboardLedgerLog(cells map[dashboardLedgerKey]map[int]dashboardLedgerUsage, log *Log, node string) error {
	var metadata struct {
		ClientTool string `json:"client_tool"`
		RootInfo   struct {
			NodeName *string `json:"node_name"`
		} `json:"root_info"`
	}
	_ = common.UnmarshalJsonStr(log.Other, &metadata)
	other := NewLogOther()
	other.SetPublic("client_tool", metadata.ClientTool)
	key := dashboardLedgerKey{Minute: log.CreatedAt / 60 * 60, UserID: log.UserId, TokenID: log.TokenId, ClientTool: other.ClientTool(), User: log.Username, Model: log.ModelName, Group: log.Group, Channel: log.ChannelId, Node: node, FinanceNodeKnown: metadata.RootInfo.NodeName != nil}
	if key.FinanceNodeKnown {
		key.FinanceNode = *metadata.RootInfo.NodeName
	}
	if cells[key] == nil {
		cells[key] = make(map[int]dashboardLedgerUsage)
	}
	if len(cells) > 20000 {
		return errDashboardLedgerLimit
	}
	finance, _ := recordedLogFinanceJSON(log.Quota, log.Other)
	second := int(log.CreatedAt % 60)
	value := cells[key][second]
	if err := value.add(dashboardLedgerUsage{Quota: int64(log.Quota), Count: 1, Finance: finance}); err != nil {
		return err
	}
	cells[key][second] = value
	return nil
}
func encodeDashboardLedgerHour(cells map[dashboardLedgerKey]map[int]dashboardLedgerUsage, complete bool, count int64, lastID int) ([]byte, error) {
	value := dashboardLedgerHour{Version: 2, Source: dashboardLedgerSource(), Complete: complete, ComputedAt: time.Now().UnixMilli(), LogCount: count, LastID: lastID, Cells: make([]dashboardLedgerCell, 0, len(cells))}
	for key, seconds := range cells {
		value.Cells = append(value.Cells, dashboardLedgerCell{key, seconds})
	}
	raw, err := common.Marshal(value)
	if len(raw) > 8<<20 {
		return nil, errDashboardLedgerLimit
	}
	return raw, err
}
func dashboardLedgerReceiptNodes(db *gorm.DB, ids []int) (map[int]string, error) {
	nodes := make(map[int]string)
	if len(ids) == 0 {
		return nodes, nil
	}
	// Standalone deployments without satellite synchronization have no receipt
	// table. It is required whenever the configured source owns remote nodes.
	var source DashboardBusinessSource
	configured := os.Getenv("DASHBOARD_BUSINESS_SOURCE")
	if configured == "" {
		return nodes, nil
	}
	if common.UnmarshalJsonStr(configured, &source) != nil || source.Validate() != nil {
		return nil, ErrDashboardInvalid
	}
	if len(source.Nodes) < 2 && source.LogLocalNode == "" {
		return nodes, nil
	}
	ready, err := DashboardBusinessIndexReady(db.Statement.Context)
	if err != nil {
		return nil, err
	}
	if !ready {
		return nil, ErrDashboardBusinessIndexPreparing
	}
	var receipts []struct {
		TargetID   int
		SourceNode string
	}
	if err := db.Table("satellite_log_receipts").Select("target_id, source_node").Where("kind = 'log' AND target_id > 0 AND target_id IN ?", ids).Scan(&receipts).Error; err != nil {
		return nil, err
	}
	for _, receipt := range receipts {
		if old := nodes[receipt.TargetID]; old != "" && old != receipt.SourceNode {
			return nil, ErrDashboardInvalid
		}
		nodes[receipt.TargetID] = receipt.SourceNode
	}
	return nodes, nil
}
func publishEmptyDashboardLedgerHour(ctx context.Context, hour int64) error {
	var row DashboardFinanceHour
	if err := LOG_DB.WithContext(ctx).Where("hour = ?", hour).First(&row).Error; err != nil {
		return err
	}
	raw, err := encodeDashboardLedgerHour(nil, true, 0, 0)
	if err != nil {
		return err
	}
	// The caller has observed this hour as empty. A subsequent append is picked
	// up by the committed-log hint or the continuous reconciliation sweep.
	db := LOG_DB.WithContext(ctx)
	source := db.Table("logs").Select("1").Where("type = ? AND created_at BETWEEN ? AND ?", LogTypeConsume, hour, hour+3599)
	updated := db.Model(&DashboardFinanceHour{}).Where("hour = ? AND revision = ? AND NOT EXISTS (?)", hour, row.Revision, source).Updates(map[string]any{"ledger_payload": raw, "ledger_revision": row.Revision})
	if updated.Error != nil {
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return errFinanceHourChanged
	}
	return nil
}

// The management query reads only compact published facts in one snapshot.
// Seconds retained inside minute cells give exact range edges without any raw
// log scan, token/body decoding, or writes on the request path.
func queryDashboardLedger(ctx context.Context, query DashboardQuery, target DashboardTarget) ([]DashboardSeries, DashboardCoverage) {
	coverage := DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "logs", Status: "unavailable", Reason: "ledger_snapshot_pending", Unit: "currency:financial:¥", EffectiveIntervalMS: 1000}
	empty := []DashboardSeries{{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []DashboardPoint{{Ts: query.To - 1}}}}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		coverage.Reason = "ledger_scope_unavailable"
		return empty, coverage
	}
	if target.Hide || !DashboardFinanceRollupEnabled() {
		return empty, coverage
	}
	var source DashboardBusinessSource
	if raw := os.Getenv("DASHBOARD_BUSINESS_SOURCE"); raw != "" {
		if common.UnmarshalJsonStr(raw, &source) != nil || source.Validate() != nil || (len(source.Nodes) > 1 && source.LogLocalNode == "") {
			coverage.Reason = "ledger_scope_unavailable"
			return empty, coverage
		}
	} else {
		source = DashboardBusinessSource{ID: "local", Nodes: []string{common.NodeName}, LogLocalNode: common.NodeName}
	}
	if source.LogLocalNode == "" && len(source.Nodes) == 1 {
		source.LogLocalNode = source.Nodes[0]
	}
	for _, node := range target.Filters.Nodes {
		if !slices.Contains(source.Nodes, node) {
			coverage.Reason = "ledger_scope_unavailable"
			return empty, coverage
		}
	}
	if !slices.Contains([]string{"", "user", "model", "group", "channel", "node"}, target.GroupBy) {
		coverage.Reason = "ledger_scope_unavailable"
		return empty, coverage
	}
	start, end := (query.From+999)/1000, (query.To+999)/1000
	asOf := (time.Now().Unix() + 1) * 1000
	snapshotTo := min(query.To, asOf)
	end = min(end, asOf/1000)
	if start >= end {
		zero := float64(0)
		if target.Instant {
			empty[0].Points[0].Value = &zero
			empty[0].Points[0].Ts = snapshotTo - 1
		} else {
			empty[0].Points = []DashboardPoint{}
		}
		coverage.Status, coverage.Reason = "ok", "ledger_snapshot"
		return empty, coverage
	}
	ownerIDs, ownerNames, err := ResolveDashboardUserFilters(ctx, target.Filters.Users)
	if err != nil {
		coverage.Reason = "ledger_scope_unavailable"
		return empty, coverage
	}
	totals := map[string]int64{}
	userFacts := map[dashboardLedgerKey]dashboardLedgerUsage{}
	buckets := map[string]map[int64]int64{}
	storedBuckets := 0
	step := max(int64(1), (query.IntervalMS+999)/1000, (query.To-query.From+1_999_999)/2_000_000)
	coverage.EffectiveIntervalMS = step * 1000
	precision := step
	if target.Instant {
		precision = 3600
	}
	computed, stale, err := visitDashboardLedger(ctx, start, end, precision, func(key dashboardLedgerKey, usage dashboardLedgerUsage, at int64) error {
		node := key.Node
		if node == "" {
			node = source.LogLocalNode
		}
		if (len(target.Filters.Users) > 0 && !ownerIDs[key.UserID] && !ownerNames[key.User]) || (len(target.Filters.Models) > 0 && !slices.Contains(target.Filters.Models, key.Model)) || (len(target.Filters.Groups) > 0 && !slices.Contains(target.Filters.Groups, key.Group)) || (len(target.Filters.Channels) > 0 && !slices.Contains(target.Filters.Channels, key.Channel)) || (len(target.Filters.Nodes) > 0 && !slices.Contains(target.Filters.Nodes, node)) {
			return nil
		}
		dimension := ""
		switch target.GroupBy {
		case "user":
			dimension = strconv.Itoa(key.UserID)
			if key.UserID == 0 {
				dimension = "name:" + key.User
			}
			userFacts[dashboardLedgerKey{UserID: key.UserID, User: key.User}] = dashboardLedgerUsage{}
		case "model":
			dimension = key.Model
		case "group":
			dimension = key.Group
		case "channel":
			dimension = strconv.Itoa(key.Channel)
		case "node":
			dimension = node
		}
		if _, known := totals[dimension]; !known && len(totals) >= 2048 {
			return ErrDashboardQueryLimit
		}
		if usage.Quota > int64(common.MaxWalletQuota)-totals[dimension] {
			return errDashboardLedgerLimit
		}
		totals[dimension] += usage.Quota
		if !target.Instant {
			if buckets[dimension] == nil {
				buckets[dimension] = map[int64]int64{}
			}
			bucket := at - at%step
			if _, known := buckets[dimension][bucket]; !known {
				storedBuckets++
				if storedBuckets > 50000 {
					return ErrDashboardQueryLimit
				}
			}
			buckets[dimension][bucket] += usage.Quota
		}
		return nil
	})
	if err != nil {
		if !errors.Is(err, ErrDashboardConsumedPending) {
			coverage.Reason = "ledger_snapshot_unavailable"
		}
		return empty, coverage
	}
	if len(totals) > 2048 {
		return empty, coverage
	}
	if len(totals) == 0 {
		totals[""] = 0
		buckets[""] = map[int64]int64{}
	}
	coverage.Status, coverage.Reason = "ok", "ledger_snapshot"
	if stale {
		coverage.Status, coverage.Reason = "partial", "ledger_snapshot_stale"
	}
	userLabels := map[int]string{}
	if target.GroupBy == "user" {
		userLabels, err = dashboardLedgerUserLabels(ctx, userFacts)
		if err != nil {
			coverage.Status, coverage.Reason = "unavailable", "ledger_scope_unavailable"
			return empty, coverage
		}
	}
	dimensions := make([]string, 0, len(totals))
	for dimension := range totals {
		dimensions = append(dimensions, dimension)
	}
	slices.Sort(dimensions)
	otherLabel := ""
	if target.TopN > 0 && len(dimensions) > target.TopN {
		slices.SortStableFunc(dimensions, func(a, b string) int {
			if totals[a] > totals[b] {
				return -1
			}
			if totals[a] < totals[b] {
				return 1
			}
			return 0
		})
		otherLabel = "Other"
		for _, name := range dimensions {
			if name == otherLabel {
				otherLabel += " (remaining)"
			}
		}
		totals[otherLabel] = 0
		buckets[otherLabel] = map[int64]int64{}
		for _, dimension := range dimensions[target.TopN:] {
			if totals[dimension] > int64(common.MaxWalletQuota)-totals[otherLabel] {
				coverage.Status, coverage.Reason = "unavailable", "ledger_snapshot_unavailable"
				return empty, coverage
			}
			totals[otherLabel] += totals[dimension]
			for at, quota := range buckets[dimension] {
				buckets[otherLabel][at] += quota
			}
		}
		dimensions = append(dimensions[:target.TopN], otherLabel)
	}
	series := make([]DashboardSeries, 0, len(dimensions))
	pointCount := 0
	for _, dimension := range dimensions {
		labels := map[string]string{}
		if target.GroupBy != "" {
			labels[target.GroupBy] = dimension
		}
		if target.GroupBy == "user" && dimension != otherLabel {
			if name, ok := strings.CutPrefix(dimension, "name:"); ok {
				labels["user"] = name
			} else {
				id, _ := strconv.Atoi(dimension)
				labels["user"] = userLabels[id]
				labels["user_id"] = dimension
			}
		}
		if dimension == otherLabel && otherLabel != "" {
			labels["is_other"] = "true"
		}
		item := DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: labels, Points: []DashboardPoint{}}
		if target.Instant {
			amount := float64(totals[dimension]) / common.QuotaPerUnit * operation_setting.USDExchangeRate
			if math.IsNaN(amount) || math.IsInf(amount, 0) {
				coverage.Status, coverage.Reason = "unavailable", "ledger_snapshot_unavailable"
				return empty, coverage
			}
			item.Points = append(item.Points, DashboardPoint{Ts: snapshotTo - 1, Value: &amount})
		} else {
			for at := start - start%step; at < end; at += step {
				amount := float64(buckets[dimension][at]) / common.QuotaPerUnit * operation_setting.USDExchangeRate
				if math.IsNaN(amount) || math.IsInf(amount, 0) {
					coverage.Status, coverage.Reason = "unavailable", "ledger_snapshot_unavailable"
					return empty, coverage
				}
				item.Points = append(item.Points, DashboardPoint{Ts: max(query.From, at*1000), Value: &amount})
			}
		}
		pointCount += len(item.Points)
		if pointCount > 50000 {
			coverage.Status, coverage.Reason = "unavailable", "ledger_snapshot_unavailable"
			return empty, coverage
		}
		series = append(series, item)
	}
	// Snapshot metadata is an optional, indivisible window. Pending, failed,
	// empty-future and older-than-window snapshots must not publish a partial
	// tuple that would invalidate unrelated metrics in the same response.
	if query.From > 0 && snapshotTo > query.From && computed >= query.From {
		coverage.SnapshotFrom, coverage.SnapshotTo, coverage.SnapshotComputedAt = query.From, snapshotTo, computed
	}
	return series, coverage
}

// Only fully covered hours can use collapsed seconds. The identity, channel,
// model, source, node and group remain distinct so filtering still happens
// against this request's current owner, before labels and invoice adjustments.
type dashboardHourTotals struct {
	computedAt int64
	values     map[dashboardLedgerKey]dashboardLedgerUsage
}

var dashboardTotalsByHour = hot.NewHotCache[logLedgerWindow, dashboardHourTotals](hot.LRU, 768).WithTTL(2 * time.Hour).Build()

// A minute projection is larger, so bound it separately. Keep it only for
// closed hours that a chart requested and check its revision on every read.
var dashboardMinutesByHour = hot.NewHotCache[logLedgerWindow, dashboardHourTotals](hot.LRU, 48).WithTTL(2 * time.Hour).Build()

// Called by the historical worker while the validated ledger is already
// decoded, or on a cold read. Cache only numeric totals and short labels.
func (row DashboardFinanceHour) summarizeLedgerHour(value dashboardLedgerHour, minutes bool) (dashboardHourTotals, bool) {
	if !value.Complete || value.LogCount != row.LogCount || value.LastID != row.LastID || row.Revision != row.LedgerRevision {
		return dashboardHourTotals{}, false
	}
	totals := dashboardHourTotals{computedAt: value.ComputedAt, values: make(map[dashboardLedgerKey]dashboardLedgerUsage)}
	labelBudget, keyBudget := 32<<10, 128
	if minutes {
		labelBudget, keyBudget = 96<<10, 1500
	}
	for _, cell := range value.Cells {
		key := cell.Key
		if key.Minute < row.Hour || key.Minute >= row.Hour+3600 || key.Minute%60 != 0 {
			return dashboardHourTotals{}, false
		}
		if len(cell.Seconds) == 0 {
			continue
		}
		if !minutes {
			key.Minute = row.Hour
		}
		sum, found := totals.values[key]
		if !found {
			labelBudget -= len(key.User) + len(key.Group) + len(key.Model) + len(key.ClientTool) + len(key.Node) + len(key.FinanceNode)
			if labelBudget < 0 || len(totals.values) >= keyBudget {
				return dashboardHourTotals{}, false
			}
		}
		for second, usage := range cell.Seconds {
			if second < 0 || second >= 60 || sum.add(usage) != nil {
				return dashboardHourTotals{}, false
			}
		}
		totals.values[key] = sum
	}
	window := row.logWindow(value.Source, row.Hour, row.Hour+3599)
	if minutes {
		dashboardMinutesByHour.Set(window, totals)
	} else {
		dashboardTotalsByHour.Set(window, totals)
	}
	return totals, true
}

func cachedDashboardHours(tx *gorm.DB, start, end int64, source string, minutes bool) (map[int64]dashboardHourTotals, error) {
	from, to := (start+3599)/3600*3600, end/3600*3600
	if from >= to {
		return nil, nil
	}
	// Read the revision in the same transaction as any uncached payloads.
	// Never serve a cached total for a deleted or invalidated projection.
	var rows []DashboardFinanceHour
	err := tx.Select("hour, revision, log_count, last_id").
		Where("hour >= ? AND hour < ? AND ledger_revision = revision AND ledger_payload IS NOT NULL", from, to).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	cache := dashboardTotalsByHour
	if minutes {
		cache = dashboardMinutesByHour
	}
	hits := make(map[int64]dashboardHourTotals, len(rows))
	for _, row := range rows {
		if value, found, _ := cache.Get(row.logWindow(source, start, end-1)); found {
			hits[row.Hour] = value
		}
	}
	return hits, nil
}

// Read one consistent snapshot, start inclusive and end exclusive. An absent
// or invalidated hour is unavailable, never silently zero.
func visitDashboardLedger(ctx context.Context, start, end, precision int64, visit func(dashboardLedgerKey, dashboardLedgerUsage, int64) error) (int64, bool, error) {
	now := time.Now().UnixMilli()
	computed, stale := now, false
	warmed := false
	useTotals := precision > 0 && precision%60 == 0
	minutes := useTotals && precision%3600 != 0
	if start < 0 || end < start {
		return 0, false, ErrDashboardInvalid
	}
	end = min(end, now/1000+1)
	if start >= end {
		return now, false, nil
	}
	if !DashboardFinanceRollupEnabled() {
		return 0, false, ErrDashboardConsumedPending
	}
	first, last := start/3600*3600, (end-1)/3600*3600
	if last-first > 31*86400 {
		return 0, false, ErrDashboardQueryLimit
	}
	opts := &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	if common.UsingLogDatabase(common.DatabaseTypeSQLite) {
		opts.Isolation = sql.LevelSerializable
	}
	err := LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var cached map[int64]dashboardHourTotals
		closedEnd := min(end, now/3_600_000*3600)
		if useTotals {
			var err error
			cached, err = cachedDashboardHours(tx, start, closedEnd, dashboardLedgerSource(), minutes)
			if err != nil {
				return err
			}
		}
		for page := first; page <= last; page += 6 * 3600 {
			pageEnd := min(last, page+5*3600)
			var missing []int64
			for hour := page; hour <= pageEnd; hour += 3600 {
				if _, ok := cached[hour]; !ok {
					missing = append(missing, hour)
				}
			}
			var rows []DashboardFinanceHour
			if len(missing) > 0 {
				if err := tx.Select("hour, revision, ledger_revision, log_count, last_id, ledger_payload").Where("hour IN ?", missing).Find(&rows).Error; err != nil {
					return err
				}
			}
			hours := make(map[int64]DashboardFinanceHour, len(rows))
			for _, row := range rows {
				hours[row.Hour] = row
			}
			for hour := page; hour <= pageEnd; hour += 3600 {
				totals, hit := cached[hour]
				var value dashboardLedgerHour
				if !hit {
					row, found := hours[hour]
					var valid bool
					value, valid = decodeDashboardLedgerHour(row)
					if !found || !valid || !value.Complete {
						requestDashboardLedgerHour(hour)
						return ErrDashboardConsumedPending
					}
					if useTotals && start <= hour && hour+3600 <= closedEnd {
						totals, hit = row.summarizeLedgerHour(value, minutes)
						warmed = warmed || hit
					}
				}
				if hit {
					computed = min(computed, totals.computedAt)
					for key, usage := range totals.values {
						if err := visit(key, usage, key.Minute); err != nil {
							return err
						}
					}
					continue
				}
				computed = min(computed, value.ComputedAt)
				if hour >= now/3_600_000*3600 {
					if now-value.ComputedAt > 60000 {
						requestDashboardLedgerHour(hour)
					}
					stale = stale || now-value.ComputedAt > 120000
				}
				for _, cell := range value.Cells {
					key := cell.Key
					if key.Minute < hour || key.Minute >= hour+3600 || key.Minute%60 != 0 {
						return ErrDashboardInvalid
					}
					if key.Minute+60 <= start || key.Minute >= end {
						continue
					}
					for second, usage := range cell.Seconds {
						if second < 0 || second >= 60 || usage.Quota < 0 || usage.Count < 0 {
							return ErrDashboardInvalid
						}
						at := key.Minute + int64(second)
						if at < start || at >= end {
							continue
						}
						if err := visit(key, usage, at); err != nil {
							return err
						}
					}
				}
			}
		}
		return nil
	}, opts)
	// A cold range can exceed a single read budget. Only report preparation
	// if we actually cached another validated revision. The next read checks
	// its revision again. Never return a subtotal or mask a failed store.
	if warmed && errors.Is(err, context.DeadlineExceeded) {
		return 0, false, ErrDashboardConsumedPending
	}
	return computed, stale, err
}

// ResolveDashboardUserFilters resolves current owners in one query. Database
// collation decides which names match; only unassigned names use historical
// labels, so renames and reused names cannot combine two owners' records.
func ResolveDashboardUserFilters(ctx context.Context, names []string) (map[int]bool, map[string]bool, error) {
	ids, historical := make(map[int]bool), make(map[string]bool)
	if len(names) == 0 {
		return ids, historical, nil
	}
	columns := []string{"id"}
	arguments := make([]any, 0, len(names))
	for _, name := range names {
		columns = append(columns, "CASE WHEN username = ? THEN 1 ELSE 0 END")
		arguments = append(arguments, name)
		historical[name] = true
	}
	rows, err := DB.WithContext(ctx).Model(&User{}).Select(strings.Join(columns, ", "), arguments...).Where("username IN ?", names).Rows()
	if err != nil {
		return nil, nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int
		matched := make([]bool, len(names))
		values := []any{&id}
		for i := range matched {
			values = append(values, &matched[i])
		}
		if err := rows.Scan(values...); err != nil {
			return nil, nil, err
		}
		ids[id] = true
		for i, matches := range matched {
			if matches {
				delete(historical, names[i])
			}
		}
	}
	return ids, historical, rows.Err()
}

// User reports group by account identity. Current names are labels; reused
// historic names must never merge the previous and the current account.
func dashboardLedgerUserLabel(labels map[int]string, id int, historical string) string {
	if id == 0 {
		return historical
	}
	if name := labels[id]; name != "" {
		return name
	}
	return historical + " (#" + strconv.Itoa(id) + ")"
}

func dashboardLedgerUserLabels(ctx context.Context, facts map[dashboardLedgerKey]dashboardLedgerUsage) (map[int]string, error) {
	labels := map[int]string{}
	for key := range facts {
		labels[key.UserID] = key.User + " (#" + strconv.Itoa(key.UserID) + ")"
	}
	ids := make([]int, 0, len(labels))
	for id := range labels {
		ids = append(ids, id)
	}
	for batch := range slices.Chunk(ids, 300) {
		var users []struct {
			ID       int
			Username string
		}
		if err := DB.WithContext(ctx).Model(&User{}).Select("id,username").Where("id IN ?", batch).Find(&users).Error; err != nil {
			return nil, err
		}
		for _, user := range users {
			labels[user.ID] = user.Username
		}
	}
	return labels, nil
}

type dashboardReportWindow struct {
	start, end int64
	username   string
	main, logs *gorm.DB
}

// WithDashboardReportSnapshot shares one immutable ledger read between the
// counts and finance columns of a single administrator response. Never reuse
// it for personal queries, a different interval, or a subsequent HTTP request.
func WithDashboardReportSnapshot(ctx context.Context, start, inclusiveEnd int64, username string) context.Context {
	if !DashboardFinanceRollupEnabled() || inclusiveEnd == math.MaxInt64 {
		return ctx
	}
	key := dashboardReportWindow{start, inclusiveEnd + 1, username, DB, LOG_DB}
	read := sync.OnceValues(func() (map[dashboardLedgerKey]dashboardLedgerUsage, error) {
		return readDashboardLedgerUsage(ctx, key.start, key.end, username, nil, 3600)
	})
	return context.WithValue(ctx, key, read)
}

func loadDashboardLedgerUsage(ctx context.Context, start, end int64, username string, userID *int) (map[dashboardLedgerKey]dashboardLedgerUsage, error) {
	if userID == nil {
		key := dashboardReportWindow{start, end, username, DB, LOG_DB}
		if read, ok := ctx.Value(key).(func() (map[dashboardLedgerKey]dashboardLedgerUsage, error)); ok {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			return read()
		}
	}
	return readDashboardLedgerUsage(ctx, start, end, username, userID, 3600)
}

func readDashboardLedgerUsage(ctx context.Context, start, end int64, username string, userID *int, bucketSeconds int64) (map[dashboardLedgerKey]dashboardLedgerUsage, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if userID == nil && username != "" {
		var id int
		if err := DB.WithContext(ctx).Model(&User{}).Where("username = ?", username).Limit(1).Pluck("id", &id).Error; err != nil {
			return nil, err
		}
		if id != 0 {
			userID = &id
		}
	}
	result := map[dashboardLedgerKey]dashboardLedgerUsage{}
	_, stale, err := visitDashboardLedger(ctx, start, end, bucketSeconds, func(key dashboardLedgerKey, usage dashboardLedgerUsage, at int64) error {
		if userID != nil && key.UserID != *userID {
			return nil
		}
		if userID == nil && username != "" && key.User != username {
			return nil
		}
		key.Minute = at - at%bucketSeconds
		sum := result[key]
		if err := sum.add(usage); err != nil {
			return err
		}
		result[key] = sum
		if len(result) > 20000 {
			return ErrDashboardQueryLimit
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if stale {
		return nil, ErrDashboardConsumedPending
	}
	return result, nil
}

func (key dashboardLedgerKey) financeKey() dashboardFinanceKey {
	return dashboardFinanceKey{CreatedAt: key.Minute, UserID: key.UserID, Username: key.User, ModelName: key.Model, ClientTool: key.ClientTool, UseGroup: key.Group, TokenID: key.TokenID, ChannelID: key.Channel, NodeName: key.FinanceNode, NodeKnown: key.FinanceNodeKnown}
}

// Poll primary keys rather than log bodies: writers and the jobs process may
// be separate. The overlap catches out-of-order commits without depending on
// an in-process notification. The ordinary hourly sweep remains the durable
// reconciliation path for arbitrarily old commits and direct SQL repairs.
func dashboardLedgerChangedHours(ctx context.Context, after int, overlap bool) ([]int64, int, error) {
	db := LOG_DB.WithContext(ctx)
	if after == 0 {
		var latest int
		if err := db.Table("logs").Select("COALESCE(MAX(id),0)").Scan(&latest).Error; err != nil {
			return nil, after, err
		}
		after = max(0, latest-4096)
	}
	lower, limit := after, 1024
	if overlap {
		lower = max(0, after-4096)
		limit = 4096
	}
	var rows []struct {
		ID        int
		CreatedAt int64
		Type      int
	}
	query := db.Table("logs").Select("id, created_at, type").Where("id > ?", lower).Order("id").Limit(limit)
	if overlap {
		query = query.Where("id <= ?", after)
	}
	if err := query.Scan(&rows).Error; err != nil {
		return nil, after, err
	}
	hours := make(map[int64]bool)
	for _, row := range rows {
		if !overlap {
			after = max(after, row.ID)
		}
		if row.Type == LogTypeConsume && row.CreatedAt >= 0 {
			hours[row.CreatedAt/3600*3600] = true
		}
	}
	result := make([]int64, 0, len(hours))
	for hour := range hours {
		result = append(result, hour)
	}
	slices.Sort(result)
	return result, after, nil
}

// Upgrade a complete cost hour without rewriting its entries. Metadata is
// decoded only in bounded background batches for the reporting dimensions.
func refreshDashboardLedgerOnly(ctx context.Context, state financeHourSource) error {
	db := LOG_DB.WithContext(ctx)
	ledger, valid := decodeDashboardLedgerHour(state.DashboardFinanceHour)
	if !valid {
		ledger = dashboardLedgerHour{}
	}
	cells := dashboardLedgerCells(ledger)
	for {
		type input struct {
			Log        `gorm:"embedded"`
			LegacyTest bool
		}
		var batch []input
		err := db.Table("logs").Select("id, created_at, user_id, token_id, username, model_name, channel_id, other, "+db.Statement.Quote("group")+", quota, CASE WHEN COALESCE(token_id, 0) = 0 AND token_name = ? AND content = ? THEN 1 ELSE 0 END AS legacy_test", "模型测试", "模型测试").
			Where("type = ? AND created_at BETWEEN ? AND ? AND id >= ? AND id > ? AND id <= ?", LogTypeConsume, state.Hour, state.Hour+3599, state.SourceMin, ledger.LastID, state.SourceMax).Order("id").Limit(256).Scan(&batch).Error
		if err != nil {
			return err
		}
		ids := make([]int, 0, len(batch))
		for _, log := range batch {
			ids = append(ids, log.Id)
		}
		nodes, err := dashboardLedgerReceiptNodes(db, ids)
		if err != nil {
			return err
		}
		for _, log := range batch {
			ledger.LastID, ledger.LogCount = log.Id, ledger.LogCount+1
			if !log.LegacyTest {
				if err := addDashboardLedgerLog(cells, &log.Log, nodes[log.Id]); err != nil {
					return err
				}
			}
		}
		done := len(batch) == 0 || ledger.LastID >= state.SourceMax
		reset := done && (ledger.LogCount != state.SourceCount || ledger.LastID != state.SourceMax)
		raw, err := encodeDashboardLedgerHour(cells, done && !reset, ledger.LogCount, ledger.LastID)
		if err != nil {
			return err
		}
		if reset {
			raw = nil
		}
		updated := db.Model(&DashboardFinanceHour{}).Where("hour = ? AND revision = ?", state.Hour, state.Revision).
			Updates(map[string]any{"revision": state.Revision + 1, "ledger_payload": raw, "ledger_revision": state.Revision + 1})
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected != 1 || reset {
			return errFinanceHourChanged
		}
		state.Revision++
		if done {
			return nil
		}
	}
}
