package model

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/samber/hot"
	"gorm.io/gorm"
)

// Only an unfiltered administrator model-log window has the same membership
// as the dashboard ledger. Self queries and filtered lists use their original
// predicates, including database-specific matching and ownership rules.
func (f LogFilter) allModelLogs() bool {
	return f.Category == "model" && (f.Source == LogSourceUsage || f.Source == "") &&
		f.Type == LogTypeUnknown && f.Result == "" && f.StartTimestamp > 0 &&
		(f.EndTimestamp == 0 || f.EndTimestamp >= f.StartTimestamp) &&
		f.Channel == 0 && f.RequestId == "" && f.UpstreamRequestId == "" &&
		f.Username == "" && f.TokenName == "" && f.ModelName == "" && f.Group == "" && f.IP == "" &&
		f.ResponseTransport == "" && f.RequestPath == "" && f.ReasoningEffort == "" && f.ClientTool == "" &&
		len(f.ModelNames)+len(f.ReasoningEfforts)+len(f.ResponseTransports)+len(f.RequestPaths)+
			len(f.ClientTools)+len(f.IPs)+len(f.Usernames)+len(f.TokenNames)+len(f.Channels)+len(f.Groups) == 0
}

// The result predicate is exhaustive for consume rows. The success tab
// can use that same ledger after removing all unsuccessful consumption,
// including cancellations that the separate failure tab intentionally hides.
func (f LogFilter) successfulModelLogs() bool {
	if f.Result != "success" {
		return false
	}
	f.Result = ""
	return f.allModelLogs()
}

// A ledger subset must be expressible in both the stored hourly cells and
// the raw log query. Names map to the current owner's ID once per request.
// Unassigned names and patterns keep the historical database lookup.
type logLedgerScope struct {
	userID, channel int
	model, group    string
}

func (f LogFilter) ledgerScope(ctx context.Context) (logLedgerScope, bool, error) {
	var scope logLedgerScope
	names := logFilterValues(f.Username, f.Usernames)
	models := logFilterValues(f.ModelName, f.ModelNames)
	groups := logFilterValues(f.Group, f.Groups)
	channels := logFilterChannels(f.Channel, f.Channels)
	if len(names) > 1 || len(models) > 1 || len(groups) > 1 || len(channels) > 1 {
		return scope, false, nil
	}
	f.Username, f.Usernames, f.ModelName, f.ModelNames = "", nil, "", nil
	f.Group, f.Groups, f.Channel, f.Channels = "", nil, 0, nil
	if !f.allModelLogs() && !f.successfulModelLogs() {
		return scope, false, nil
	}
	// MySQL text matching depends on the column's configured collation.
	if common.UsingLogDatabase(common.DatabaseTypeMySQL) && len(models)+len(groups) > 0 {
		return scope, false, nil
	}
	if len(models) > 0 {
		if strings.Contains(models[0], "%") {
			return scope, false, nil
		}
		scope.model = models[0]
	}
	if len(groups) > 0 {
		scope.group = groups[0]
	}
	if len(channels) > 0 {
		scope.channel = channels[0]
	}
	if len(names) > 0 {
		if strings.Contains(names[0], "%") {
			return scope, false, nil
		}
		if err := DB.WithContext(ctx).Model(&User{}).Where("username = ?", names[0]).Limit(1).Pluck("id", &scope.userID).Error; err != nil || scope.userID == 0 {
			return scope, false, err
		}
	}
	return scope, true, nil
}

func (s logLedgerScope) matches(key dashboardLedgerKey) bool {
	return (s.userID == 0 || key.UserID == s.userID) && (s.channel == 0 || key.Channel == s.channel) &&
		(s.model == "" || s.model == key.Model) && (s.group == "" || s.group == key.Group)
}

func (s logLedgerScope) apply(q *gorm.DB) *gorm.DB {
	if s.userID != 0 {
		q = q.Where("logs.user_id = ?", s.userID)
	}
	if s.channel != 0 {
		q = q.Where("logs.channel_id = ?", s.channel)
	}
	if s.model != "" {
		q = q.Where("logs.model_name = ?", s.model)
	}
	if s.group != "" {
		q = q.Where("logs."+logGroupCol+" = ?", s.group)
	}
	return q
}

func (f LogFilter) countModelFailures(db *gorm.DB) *gorm.DB {
	q := db.Model(&Log{}).Select("COUNT(*)").Where("logs.type = ? AND logs.created_at >= ?", LogTypeError, f.StartTimestamp)
	if f.EndTimestamp != 0 {
		q = q.Where("logs.created_at <= ?", f.EndTimestamp)
	}
	return f.retries.apply(q)
}

// Count the common case from the time/type index. Probe detection only needs
// rows with the legacy token signature, and hidden retries are always errors.
// A single statement keeps all three counts on the same database snapshot.
func (f LogFilter) countModelLogs(db *gorm.DB) (int64, error) {
	q := db.Model(&Log{}).Select("COUNT(*)").Where("logs.type = ? AND logs.created_at >= ?", LogTypeConsume, f.StartTimestamp)
	if f.EndTimestamp != 0 {
		q = q.Where("logs.created_at <= ?", f.EndTimestamp)
	}
	probes := q.Session(&gorm.Session{}).Where("(logs.token_id = 0 OR logs.token_id IS NULL) AND logs.token_name = ? AND logs.content = ?", "模型测试", "模型测试")
	var total int64
	if f.Result == "success" {
		excluded := applyLogSourceFilter(q.Session(&gorm.Session{})).Where(logResultFilterSQL()+" = ?", "failure")
		err := db.Raw("SELECT (?) - (?) - (?)", q, probes, excluded).Scan(&total).Error
		return total, err
	}
	err := db.Raw("SELECT (?) - (?) + (?)", q, probes, f.countModelFailures(db)).Scan(&total).Error
	return total, err
}

// A revision changes on every publication or edit. Inserts are separately
// checked against the source count on every read, including cache hits.
type logLedgerWindow struct {
	scope                              logLedgerScope
	db                                 *gorm.DB
	source                             string
	hour, revision, logCount, from, to int64
	lastID                             int
}

// Keep room for a month of full hours and the changing edges of live views.
// Each entry contains a numeric aggregate, never the underlying log rows.
var logLedgerTotals = hot.NewHotCache[logLedgerWindow, dashboardLedgerUsage](hot.LRU, 1024).WithTTL(2 * time.Hour).Build()

func (row DashboardFinanceHour) logWindow(source string, start, end int64) logLedgerWindow {
	return logLedgerWindow{db: LOG_DB, source: source, hour: row.Hour, revision: row.Revision,
		logCount: row.LogCount, lastID: row.LastID, from: max(row.Hour, start), to: min(row.Hour+3599, end)}
}

// Return just the published prefix. Never cache the unprojected tail or
// provider bill overlays: either may change while this revision stays valid.
func (w logLedgerWindow) published(tx *gorm.DB) (dashboardLedgerUsage, error) {
	if usage, ok, _ := logLedgerTotals.Get(w); ok {
		return usage, nil
	}
	var row DashboardFinanceHour
	err := tx.Select("hour,revision,ledger_revision,ledger_payload").Where("hour = ?", w.hour).Take(&row).Error
	if err != nil {
		return dashboardLedgerUsage{}, err
	}
	ledger, ok := decodeDashboardLedgerHour(row)
	if !ok || row.Revision != w.revision {
		return dashboardLedgerUsage{}, ErrDashboardConsumedPending
	}
	return w.cachePublishedTotal(ledger)
}

func (w logLedgerWindow) cachePublishedTotal(ledger dashboardLedgerHour) (dashboardLedgerUsage, error) {
	if !ledger.Complete || ledger.Source != w.source || ledger.LogCount != w.logCount || ledger.LastID != w.lastID {
		return dashboardLedgerUsage{}, ErrDashboardConsumedPending
	}
	var usage dashboardLedgerUsage
	for _, cell := range ledger.Cells {
		if !w.scope.matches(cell.Key) {
			continue
		}
		minute := cell.Key.Minute
		if minute < w.hour || minute >= w.hour+3600 || minute%60 != 0 {
			return dashboardLedgerUsage{}, ErrDashboardConsumedPending
		}
		for second, value := range cell.Seconds {
			if second < 0 || second >= 60 {
				return dashboardLedgerUsage{}, ErrDashboardConsumedPending
			}
			if at := minute + int64(second); at >= w.from && at <= w.to {
				if err := usage.add(value); err != nil {
					return dashboardLedgerUsage{}, err
				}
			}
		}
	}
	if usage.Count > w.logCount || usage.Finance.RecordedCount > usage.Count {
		return dashboardLedgerUsage{}, ErrDashboardConsumedPending
	}
	logLedgerTotals.Set(w, usage)
	return usage, nil
}

// Read only the small set of appends after a published watermark. Count
// the entire hour (including probes and out-of-range seconds) to detect
// a transaction that committed late with an ID below the watermark.
func (w logLedgerWindow) appendTail(tx *gorm.DB, usage *dashboardLedgerUsage, expected int64) error {
	rows, err := tx.Table("logs").
		Select("created_at,COALESCE(quota,0),other,COALESCE(user_id,0),COALESCE(channel_id,0),COALESCE(model_name,''),COALESCE("+logGroupCol+",''),CASE WHEN COALESCE(token_id,0)=0 AND token_name=? AND content=? THEN 1 ELSE 0 END", "模型测试", "模型测试").
		Where("type = ? AND created_at BETWEEN ? AND ? AND id > ?", LogTypeConsume, w.hour, w.hour+3599, w.lastID).
		Limit(int(expected) + 1).Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	var count int64
	for rows.Next() {
		var at int64
		var quota, probe int
		var raw sql.NullString
		var dims dashboardLedgerKey
		if err := rows.Scan(&at, &quota, &raw, &dims.UserID, &dims.Channel, &dims.Model, &dims.Group, &probe); err != nil {
			return err
		}
		count++
		if at < w.from || at > w.to || probe != 0 || !w.scope.matches(dims) {
			continue
		}
		finance, _ := recordedLogFinanceJSON(quota, raw.String)
		if err := usage.add(dashboardLedgerUsage{Quota: int64(quota), Count: 1, Finance: finance}); err != nil {
			return err
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if count != expected {
		return ErrDashboardConsumedPending
	}
	return nil
}

// The model-log UI includes both endpoints. Keep watermark validation,
// published data, tail and visible error count in one read-only snapshot.
func (f LogFilter) ledgerStat(ctx context.Context, scope logLedgerScope) (Stat, error) {
	opts := &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true}
	if common.UsingLogDatabase(common.DatabaseTypeSQLite) {
		opts.Isolation = sql.LevelSerializable
	}
	var sum dashboardLedgerUsage
	var stat Stat
	err := LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		first := f.StartTimestamp / 3600 * 3600
		last := f.EndTimestamp/3600*3600 + 3599
		const bucket = "created_at - (created_at % 3600)"
		// Avoid MIN/MAX(id) here. That would force a heap read per request
		// on databases whose covering index contains created_at and type.
		counts := tx.Table("logs").Select(bucket+" AS bucket,COUNT(*) AS source_count").
			Where("type = ? AND created_at BETWEEN ? AND ?", LogTypeConsume, first, last).Group(bucket)
		var hours []financeHourSource
		err := tx.Table("(?) AS src", counts).
			Select("src.bucket AS hour,src.source_count,h.revision,h.ledger_revision,h.log_count,h.last_id").
			Joins("LEFT JOIN dashboard_finance_hours h ON h.hour=src.bucket").Order("src.bucket").Scan(&hours).Error
		if err != nil {
			return err
		}
		source := dashboardLedgerSource()
		for _, row := range hours {
			key := row.logWindow(source, f.StartTimestamp, f.EndTimestamp)
			key.scope = scope
			diff := row.SourceCount - row.LogCount
			var part dashboardLedgerUsage
			err = ErrDashboardConsumedPending
			if row.LogCount > 0 && row.LastID > 0 && row.LedgerRevision == row.Revision && diff >= 0 && diff <= 2048 {
				part, err = key.published(tx)
				if err == nil && diff != 0 {
					err = key.appendTail(tx, &part, diff)
				}
			}
			if errors.Is(err, ErrDashboardConsumedPending) {
				// Missing, repaired or out-of-order hour: query only that slice
				// with the same authoritative join as the general log search.
				q := applyLogSourceFilter(tx.Model(&Log{})).Where("logs.type = ? AND logs.created_at BETWEEN ? AND ?", LogTypeConsume, key.from, key.to)
				raw, e := logFinanceStat(scope.apply(q))
				if e != nil {
					return e
				}
				part = dashboardLedgerUsage{Quota: int64(raw.Quota), Count: raw.Finance.RecordedCount + raw.Finance.UnrecordedCount, Finance: *raw.Finance}
			} else if err != nil {
				return err
			}
			if err := sum.add(part); err != nil {
				return err
			}
		}
		if f.Result == "success" {
			// Use the indexed minority in the same snapshot as the ledger.
			// Do not apply the failure tab's canceled=0 predicate here.
			q := applyLogSourceFilter(tx.Model(&Log{})).
				Where("logs.type = ? AND logs.created_at BETWEEN ? AND ?", LogTypeConsume, f.StartTimestamp, f.EndTimestamp).
				Where(logResultFilterSQL()+" = ?", "failure")
			excluded, err := logFinanceStat(scope.apply(q))
			if err != nil {
				return err
			}
			costs := excluded.Finance
			n := costs.RecordedCount + costs.UnrecordedCount
			if excluded.Quota < 0 || int64(excluded.Quota) > sum.Quota || n > sum.Count ||
				costs.FreeQuota > sum.Finance.FreeQuota || costs.EstimatedCount > sum.Finance.EstimatedCount ||
				costs.ActualCount > sum.Finance.ActualCount || costs.UnrecordedCount > sum.Count-sum.Finance.RecordedCount ||
				costs.CoveredRevenueQuota > sum.Finance.CoveredRevenueQuota || costs.CostQuota > sum.Finance.CostQuota+1e-6 {
				return errDashboardLedgerLimit
			}
			sum.Count -= n
			sum.Quota -= int64(excluded.Quota)
			sum.Finance.RecordedCount -= costs.RecordedCount
			sum.Finance.ActualCount -= costs.ActualCount
			sum.Finance.EstimatedCount -= costs.EstimatedCount
			sum.Finance.FreeQuota -= costs.FreeQuota
			sum.Finance.CostQuota = max(0, sum.Finance.CostQuota-costs.CostQuota)
			sum.Finance.CoveredRevenueQuota -= costs.CoveredRevenueQuota
			if sum.Finance.RecordedCount == 0 {
				sum.Finance.CostQuota = 0
			}
			sum.Finance.ProfitQuota = sum.Finance.CoveredRevenueQuota - sum.Finance.CostQuota
		}
		if f.Live {
			total := sum.Count
			if f.Result == "" {
				var failures int64
				if err := scope.apply(f.countModelFailures(tx)).Scan(&failures).Error; err != nil {
					return err
				}
				total += failures
			}
			stat.LiveTotal = &total
		}
		return nil
	}, opts)
	if err != nil {
		return Stat{}, err
	}
	if sum.Quota > math.MaxInt {
		return Stat{}, errDashboardLedgerLimit
	}
	sum.Finance.UnrecordedCount = sum.Count - sum.Finance.RecordedCount
	stat.Quota = int(sum.Quota)
	stat.Finance = &sum.Finance
	return stat, nil
}
