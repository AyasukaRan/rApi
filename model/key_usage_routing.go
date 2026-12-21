package model

import (
	"cmp"
	"context"
	"slices"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Every archive writer changes the affected versions in the same transaction
// as the attempts. Receivers can safely cache closed five-minute buckets
// across processes, including empty buckets that later receive a delayed batch.
// Slots wrap after more than a day. A collision only invalidates an extra bucket.
const (
	keyUsageBucketMS     = int64(300_000)
	keyUsageVersionSlots = 512
)

type KeyUsageBucketVersion struct {
	Slot  int64  `gorm:"primaryKey;autoIncrement:false"`
	Stamp string `gorm:"type:varchar(32);not null"`
}

func invalidateKeyUsageBuckets(tx *gorm.DB, rows []KeyUsageArchive) error {
	var touched [keyUsageVersionSlots]bool
	var versions []KeyUsageBucketVersion
	for _, row := range rows {
		slot := row.StartedAt / keyUsageBucketMS % keyUsageVersionSlots
		if !touched[slot] {
			touched[slot] = true
			versions = append(versions, KeyUsageBucketVersion{Slot: slot, Stamp: common.GetUUID()})
		}
	}
	slices.SortFunc(versions, func(a, b KeyUsageBucketVersion) int { return cmp.Compare(a.Slot, b.Slot) })
	return tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "slot"}},
		DoUpdates: clause.AssignmentColumns([]string{"stamp"}),
	}).Create(&versions).Error
}

func keyUsageBucketStamps(tx *gorm.DB) ([keyUsageVersionSlots]string, error) {
	var stamps [keyUsageVersionSlots]string
	var versions []KeyUsageBucketVersion
	if err := tx.Find(&versions).Error; err != nil {
		return stamps, err
	}
	for _, version := range versions {
		if version.Slot < 0 || version.Slot >= keyUsageVersionSlots || version.Stamp == "" {
			return stamps, keyusage.ErrConflict
		}
		stamps[version.Slot] = version.Stamp
	}
	return stamps, nil
}

type keyUsageRoutingRow struct {
	Bucket      int64
	ChannelID   int
	KeyIdentity string
	Tokens      int64
	Cost        float64
	Unknown     int64
	Attempts    int64
}

type keyUsageRoutingBucket struct {
	stamp string
	rows  []keyUsageRoutingRow
}

type keyUsageRollingWindow struct {
	db      *gorm.DB
	buckets map[int64]keyUsageRoutingBucket
}

var publishedKeyUsageWindow atomic.Pointer[keyUsageRollingWindow]

// SatelliteRoutingTotals reads the last day of confirmed satellite attempts.
// The first and last partial buckets always use exact millisecond bounds.
// The primary's own live totals are added separately by the publisher.
func SatelliteRoutingTotals(ctx context.Context, now int64) (*keyusage.RoutingSnapshot, error) {
	db := DB
	if db == nil || common.IsSatellite() || now < (24*time.Hour).Milliseconds() {
		return nil, keyusage.ErrUnavailable
	}
	tx := db.WithContext(ctx)
	var channels []int
	if err := tx.Model(&Channel{}).Pluck("id", &channels).Error; err != nil {
		return nil, err
	}
	snapshot := &keyusage.RoutingSnapshot{AsOf: now, Channels: make(map[int]map[string]keyusage.RoutingTotal, len(channels))}
	for _, channel := range channels {
		snapshot.Channels[channel] = make(map[string]keyusage.RoutingTotal)
	}
	stamps, err := keyUsageBucketStamps(tx)
	if err != nil {
		return nil, err
	}

	from, until := now-(24*time.Hour).Milliseconds()+1, now+90_001
	first, last := from/keyUsageBucketMS*keyUsageBucketMS, (until-1)/keyUsageBucketMS*keyUsageBucketMS
	before := publishedKeyUsageWindow.Load()
	next := &keyUsageRollingWindow{db: db, buckets: make(map[int64]keyUsageRoutingBucket)}
	if before != nil && before.db == db {
		for at, bucket := range before.buckets {
			if at >= from && at+keyUsageBucketMS <= until && stamps[at/keyUsageBucketMS%keyUsageVersionSlots] == bucket.stamp {
				next.buckets[at] = bucket
			}
		}
	}
	// Only publish completed interior buckets. A partial right edge will
	// become an interior bucket later, so never reuse its prefix.
	defer publishedKeyUsageWindow.Store(next)
	cachedRows := 0
	for _, b := range next.buckets {
		cachedRows += len(b.rows)
	}
	for at := first; at <= last; {
		if bucket, ok := next.buckets[at]; ok {
			for _, row := range bucket.rows {
				row.addTo(snapshot)
			}
			at += keyUsageBucketMS
			continue
		}
		// Limit cold scans to one hour so the time index stays useful. If a
		// scan times out, the next refresh can resume from completed ranges.
		stop := at + keyUsageBucketMS
		for stop <= last && stop-at < time.Hour.Milliseconds() {
			if _, ok := next.buckets[stop]; ok {
				break
			}
			stop += keyUsageBucketMS
		}
		const groupTime = "started_at - (started_at % 300000)"
		var rows []keyUsageRoutingRow
		err := tx.Model(&KeyUsageArchive{}).
			Select(groupTime+" AS bucket, channel_id, key_identity, SUM(input_tokens) + SUM(output_tokens) AS tokens, COALESCE(SUM(cost_usd), 0) AS cost, COUNT(*) - COUNT(cost_usd) AS unknown, COUNT(*) AS attempts").
			Where("started_at >= ? AND started_at < ? AND source_node <> ?", max(from, at), min(until, stop), "primary").
			Group(groupTime + ", channel_id, key_identity").Scan(&rows).Error
		if err != nil {
			return nil, err
		}
		// Bound retained group data even when credentials rotate rapidly.
		// Uncached ranges still contribute in full to this snapshot.
		if cachedRows+len(rows) <= 100000 {
			for t := max(first+keyUsageBucketMS, at); t < min(stop, last); t += keyUsageBucketMS {
				next.buckets[t] = keyUsageRoutingBucket{stamp: stamps[t/keyUsageBucketMS%keyUsageVersionSlots]}
			}
		}
		for _, row := range rows {
			row.addTo(snapshot)
			if b, ok := next.buckets[row.Bucket]; ok {
				b.rows = append(b.rows, row)
				next.buckets[row.Bucket] = b
				cachedRows++
			}
		}
		at = stop
	}
	return snapshot, nil
}

func (row keyUsageRoutingRow) addTo(snapshot *keyusage.RoutingSnapshot) {
	keys := snapshot.Channels[row.ChannelID]
	if keys == nil {
		return
	}
	t := keys[row.KeyIdentity]
	t.Tokens += row.Tokens
	t.CostUSD += row.Cost
	t.Unknown += row.Unknown
	t.Attempts += row.Attempts
	keys[row.KeyIdentity] = t
}
