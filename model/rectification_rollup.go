package model

import (
	"context"
	"database/sql"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm/clause"
)

const (
	rectificationDay     int64 = 24 * 60 * 60
	rectificationVersion       = 2
)

// RectificationSnapshot is a disposable projection on the primary database,
// including when logs are on a separate ClickHouse server. Positive keys are
// closed minutes. Key zero publishes one complete report to management nodes.
// No relay, settlement, or satellite writer depends on this table.
type RectificationSnapshot struct {
	Bucket  int64 `gorm:"primaryKey;autoIncrement:false"`
	Version int
	Payload []byte
}

func RecentRectificationActivity(ctx context.Context) (*RectificationActivity, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	var row RectificationSnapshot
	if err := DB.WithContext(ctx).Where("bucket = ? AND version IN ?", 0, []int{1, rectificationVersion}).Limit(1).Find(&row).Error; err != nil {
		return nil, err
	}
	report := &RectificationActivity{RectificationTotals: RectificationTotals{Rules: make(map[string]RectificationCounts)}, Nodes: []RectificationNode{}}
	if len(row.Payload) != 0 {
		if err := common.Unmarshal(row.Payload, report); err != nil {
			return nil, err
		}
		report.Stale = row.Version != rectificationVersion || report.AsOf < common.GetTimestamp()-180
	}
	return report, nil
}

func saveRectificationSnapshot(ctx context.Context, bucket int64, value any) error {
	payload, err := common.Marshal(value)
	if err != nil {
		return err
	}
	row := RectificationSnapshot{Bucket: bucket, Version: rectificationVersion, Payload: payload}
	return DB.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "bucket"}},
		DoUpdates: clause.AssignmentColumns([]string{"version", "payload"}),
	}).Create(&row).Error
}

type rectificationSource struct {
	Bucket   int64
	Total    int64
	FirstID  int64
	LastID   int64
	Revision int64
}

type rectificationMinute struct {
	Source rectificationSource
	Nodes  map[string]*rectificationMinuteNode
}

// RectificationRollup has one owner, the primary jobs worker. A failed pass
// cannot replace a good report. Restarting reuses verified minutes.
type RectificationRollup struct {
	minutes    map[int64]*rectificationMinute
	lastEnd    int64
	lastID     int64
	auditStart int64
	pace       <-chan time.Time
}

func (p *RectificationRollup) restore(ctx context.Context, start, end int64) error {
	rows, err := DB.WithContext(ctx).Model(&RectificationSnapshot{}).Select("bucket", "payload").
		Where("bucket >= ? AND bucket < ? AND version = ?", start, end, rectificationVersion).Rows()
	if err != nil {
		return err
	}
	defer rows.Close()
	minutes := make(map[int64]*rectificationMinute)
	for rows.Next() {
		var key int64
		var raw []byte
		if err := rows.Scan(&key, &raw); err != nil {
			return err
		}
		var m rectificationMinute
		if common.Unmarshal(raw, &m) != nil || m.Source.Bucket != key || m.Nodes == nil {
			continue
		}
		// A torn or invalid cache entry must be read again from the logs.
		valid := true
		for _, node := range m.Nodes {
			if node == nil || node.Scanned < 1 || node.LastLogAt < key || node.LastLogAt >= key+60 {
				valid = false
				break
			}
		}
		if valid {
			minutes[key] = &m
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	p.minutes = minutes
	return nil
}

// Read from the time index, streaming a single changed minute at a time.
// Keep the signature and the payload separate so unchanged minutes require
// no JSON reads. A racing insert will invalidate the signature on recheck.
func projectRectificationMinute(ctx context.Context, source rectificationSource) (*rectificationMinute, error) {
	db := LOG_DB.WithContext(ctx)
	q := db.Model(&Log{}).Table("?", clause.Table{Name: db.NamingStrategy.TableName("logs"), Alias: "logs"}).
		Select("created_at", "type", "request_id", "other", "completion_tokens").
		Where("created_at >= ? AND created_at < ? AND type IN ?", source.Bucket, source.Bucket+60, []int{LogTypeConsume, LogTypeError})
	rows, err := applyLogSourceFilter(q).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	m := &rectificationMinute{Source: source, Nodes: make(map[string]*rectificationMinuteNode)}
	for rows.Next() {
		var at int64
		var kind int
		var request, other sql.NullString
		var output sql.NullInt64
		if err := rows.Scan(&at, &kind, &request, &other, &output); err != nil {
			return nil, err
		}
		m.addLog(at, kind, request.String, other.String, output.Int64)
	}
	return m, rows.Err()
}

func (p *RectificationRollup) reconcile(ctx context.Context, start, end int64) error {
	if start >= end {
		return nil
	}
	const bucket = "created_at - (created_at % 60)"
	selects := bucket + " AS bucket, COUNT(*) AS total, MIN(id) AS first_id, MAX(id) AS last_id"
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		// Include in-place corrections without reading large TOAST values.
		selects += ", SUM(CAST(CAST(xmin AS TEXT) AS BIGINT)) AS revision"
	}
	var sources []rectificationSource
	err := LOG_DB.WithContext(ctx).Model(&Log{}).Select(selects).
		Where("created_at >= ? AND created_at < ? AND type IN ?", start, end, []int{LogTypeConsume, LogTypeError}).
		Group(bucket).Order("bucket DESC").Scan(&sources).Error
	if err != nil {
		return err
	}
	seen := make(map[int64]bool, len(sources))
	for _, source := range sources {
		seen[source.Bucket] = true
		if previous := p.minutes[source.Bucket]; previous != nil && previous.Source == source {
			continue
		}
		// Pace catch-up without holding a database connection between reads.
		if p.pace != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-p.pace:
			}
		}
		batch, cancel := context.WithTimeout(ctx, 10*time.Second)
		m, err := projectRectificationMinute(batch, source)
		if err == nil {
			err = saveRectificationSnapshot(batch, source.Bucket, m)
		}
		cancel()
		if err != nil {
			return err
		}
		p.minutes[source.Bucket] = m
	}
	for key := start; key < end; key += 60 {
		if seen[key] || p.minutes[key] == nil {
			continue
		}
		if err := DB.WithContext(ctx).Where("bucket = ?", key).Delete(&RectificationSnapshot{}).Error; err != nil {
			return err
		}
		delete(p.minutes, key)
	}
	return nil
}

// Refresh moves the 24-hour window to the last closed minute. Look up late
// deliveries by insertion ID as well as by event time. A rotating check catches
// out-of-order commits, retention deletes and logs without monotonic IDs.
func (p *RectificationRollup) Refresh(ctx context.Context, now int64) error {
	end := now - now%60
	start := end - rectificationDay
	if p.minutes == nil {
		if err := p.restore(ctx, start, end); err != nil {
			return err
		}
	}
	var high int64
	if !common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		if err := LOG_DB.WithContext(ctx).Model(&Log{}).Select("COALESCE(MAX(id),0)").Scan(&high).Error; err != nil {
			return err
		}
	}
	if p.lastEnd <= start || p.lastEnd > end || high < p.lastID {
		for until := end; until > start; until -= 3600 {
			if err := p.reconcile(ctx, until-3600, until); err != nil {
				return err
			}
		}
		p.auditStart = start
	} else {
		recent := max(start, p.lastEnd-180)
		if err := p.reconcile(ctx, recent, end); err != nil {
			return err
		}
		if high > p.lastID {
			var late []int64
			if err := LOG_DB.WithContext(ctx).Model(&Log{}).
				Where("id > ? AND id <= ? AND created_at >= ? AND created_at < ?", p.lastID, high, start, recent).
				Distinct().Pluck("created_at", &late).Error; err != nil {
				return err
			}
			for i, t := range late {
				late[i] = t - t%60
			}
			slices.Sort(late)
			for _, key := range slices.Compact(late) {
				if err := p.reconcile(ctx, key, key+60); err != nil {
					return err
				}
			}
		}
		if p.auditStart >= recent || p.auditStart < start {
			p.auditStart = start
		}
		until := min(p.auditStart+3600, recent)
		if err := p.reconcile(ctx, p.auditStart, until); err != nil {
			return err
		}
		p.auditStart = until
	}
	for key := range p.minutes {
		if key < start || key >= end {
			delete(p.minutes, key)
		}
	}
	if err := DB.WithContext(ctx).Where("bucket > 0 AND bucket < ?", start).Delete(&RectificationSnapshot{}).Error; err != nil {
		return err
	}
	if err := saveRectificationSnapshot(ctx, 0, p.report(end)); err != nil {
		return err
	}
	p.lastEnd, p.lastID = end, high
	return nil
}

func WarmRectificationActivity(ctx context.Context) {
	// A single primary worker issues at most 25 minute reads per second,
	// independently of browser count, relay volume and satellite retries.
	ticker := time.NewTicker(40 * time.Millisecond)
	defer ticker.Stop()
	p := RectificationRollup{pace: ticker.C}
	for ctx.Err() == nil {
		round, cancel := context.WithTimeout(ctx, 3*time.Minute)
		err := p.Refresh(round, common.GetTimestamp())
		cancel()
		if ctx.Err() != nil {
			return
		}
		next := time.Until(time.Unix(p.lastEnd+65, 0))
		if err != nil {
			common.SysError(common.LogText("Failed to refresh rectification statistics: %s", err.Error()))
			next = 15 * time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(max(time.Second, next)):
		}
	}
}
