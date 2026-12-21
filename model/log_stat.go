package model

import (
	"context"
	"database/sql"
	"errors"
	"math"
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
	err := db.Raw("SELECT (?) - (?) + (?)", q, probes, f.countModelFailures(db)).Scan(&total).Error
	return total, err
}

// A revision changes on every publication or edit. Inserts are separately
// checked against the source count on every read, including cache hits.
type logLedgerWindow struct {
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
		return dashboardLedgerUsage{}, errDashboardConsumedPending
	}
	return w.cachePublishedTotal(ledger)
}

func (w logLedgerWindow) cachePublishedTotal(ledger dashboardLedgerHour) (dashboardLedgerUsage, error) {
	if !ledger.Complete || ledger.Source != w.source || ledger.LogCount != w.logCount || ledger.LastID != w.lastID {
		return dashboardLedgerUsage{}, errDashboardConsumedPending
	}
	var usage dashboardLedgerUsage
	for _, cell := range ledger.Cells {
		minute := cell.Key.Minute
		if minute < w.hour || minute >= w.hour+3600 || minute%60 != 0 {
			return dashboardLedgerUsage{}, errDashboardConsumedPending
		}
		for second, value := range cell.Seconds {
			if second < 0 || second >= 60 {
				return dashboardLedgerUsage{}, errDashboardConsumedPending
			}
			if at := minute + int64(second); at >= w.from && at <= w.to {
				if err := usage.add(value); err != nil {
					return dashboardLedgerUsage{}, err
				}
			}
		}
	}
	if usage.Count > w.logCount || usage.Finance.RecordedCount > usage.Count {
		return dashboardLedgerUsage{}, errDashboardConsumedPending
	}
	logLedgerTotals.Set(w, usage)
	return usage, nil
}

// Read only the small set of appends after a published watermark. Count
// the entire hour (including probes and out-of-range seconds) to detect
// a transaction that committed late with an ID below the watermark.
func (w logLedgerWindow) appendTail(tx *gorm.DB, usage *dashboardLedgerUsage, expected int64) error {
	rows, err := tx.Table("logs").
		Select("created_at,COALESCE(quota,0),other,CASE WHEN COALESCE(token_id,0)=0 AND token_name=? AND content=? THEN 1 ELSE 0 END", "模型测试", "模型测试").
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
		if err := rows.Scan(&at, &quota, &raw, &probe); err != nil {
			return err
		}
		count++
		if at < w.from || at > w.to || probe != 0 {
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
		return errDashboardConsumedPending
	}
	return nil
}

// The model-log UI includes both endpoints. Keep watermark validation,
// published data, tail and visible error count in one read-only snapshot.
func (f LogFilter) ledgerStat(ctx context.Context) (Stat, error) {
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
			diff := row.SourceCount - row.LogCount
			var part dashboardLedgerUsage
			err = errDashboardConsumedPending
			if row.LogCount > 0 && row.LastID > 0 && row.LedgerRevision == row.Revision && diff >= 0 && diff <= 2048 {
				part, err = key.published(tx)
				if err == nil && diff != 0 {
					err = key.appendTail(tx, &part, diff)
				}
			}
			if errors.Is(err, errDashboardConsumedPending) {
				// Missing, repaired or out-of-order hour: query only that slice
				// with the same authoritative join as the general log search.
				q := applyLogSourceFilter(tx.Model(&Log{})).Where("logs.type = ? AND logs.created_at BETWEEN ? AND ?", LogTypeConsume, key.from, key.to)
				raw, e := logFinanceStat(q)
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
		if f.Live {
			var failures int64
			if err := f.countModelFailures(tx).Scan(&failures).Error; err != nil {
				return err
			}
			total := sum.Count + failures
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
