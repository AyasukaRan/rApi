package model

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const satelliteLocalLogCleanupKind = "local_log_gc"

// Only a verified primary ACK creates a local cleanup receipt. It commits with
// removal of that exact outbox event, without retaining another payload copy.
func queueAcknowledgedSatelliteLogCleanup(tx *gorm.DB, rows []SatelliteLogOutbox) error {
	if !common.IsSatellite() {
		return nil
	}
	node := common.SatelliteNodeID()
	if !validSatelliteNodeID(node) || len(rows) > 128 {
		return errors.New("invalid satellite log cleanup acknowledgement")
	}
	receipts := make([]SatelliteLogReceipt, 0, len(rows))
	for _, row := range rows {
		if row.Kind != "log" {
			continue
		}
		id, err := strconv.Atoi(row.SourceID)
		if err != nil || id <= 0 || strconv.Itoa(id) != row.SourceID {
			return errors.New("invalid satellite log cleanup identity")
		}
		receipts = append(receipts, SatelliteLogReceipt{SourceNode: node, Kind: satelliteLocalLogCleanupKind, SourceID: row.SourceID, TargetID: id, CreatedAt: time.Now().Unix()})
	}
	if len(receipts) == 0 {
		return nil
	}
	return tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipts).Error
}

// CleanupAcknowledgedSatelliteLogs removes local copies only after their ACK
// and the node's configured consume-log retention period.
// The caller keeps the cursor so protected recovery/failure rows cannot starve
// later successes. Each call examines at most 128 receipts; empty cursor wraps.
func CleanupAcknowledgedSatelliteLogs(ctx context.Context, afterSourceID string) (nextSourceID string, deleted int, err error) {
	if !common.IsSatellite() {
		return "", 0, nil
	}
	retentionHours := 0
	if common.GetEnvOrDefaultString("SATELLITE_CONSUME_LOG_RETENTION_HOURS", "") != "" {
		retentionHours = common.GetEnvOrDefault("SATELLITE_CONSUME_LOG_RETENTION_HOURS", -1)
	}
	if retentionHours < 0 || retentionHours > 365*24 {
		return afterSourceID, 0, errors.New("invalid satellite consume log retention hours")
	}
	node := common.SatelliteNodeID()
	if LOG_DB == nil || !validSatelliteNodeID(node) || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return afterSourceID, 0, errors.New("satellite log cleanup storage unavailable")
	}
	db := satelliteLogStore(LOG_DB).WithContext(ctx)
	var receipts []SatelliteLogReceipt
	if err := db.Select("source_id", "target_id").Where("source_node = ? AND kind = ? AND source_id > ?", node, satelliteLocalLogCleanupKind, afterSourceID).
		Order("source_id").Limit(128).Find(&receipts).Error; err != nil {
		return afterSourceID, 0, err
	}
	if len(receipts) == 0 {
		return "", 0, nil
	}
	if len(receipts) == 128 {
		nextSourceID = receipts[len(receipts)-1].SourceID
	}
	ids := make([]int, 0, len(receipts))
	for _, receipt := range receipts {
		id, err := strconv.Atoi(receipt.SourceID)
		if err != nil || id <= 0 || id != receipt.TargetID || strconv.Itoa(id) != receipt.SourceID {
			return afterSourceID, 0, errors.New("invalid satellite log cleanup identity")
		}
		ids = append(ids, id)
	}
	var rows []struct {
		Log
		Result string
	}
	// Other can contain a large request body. Evaluate only the established
	// terminal result expression for these exact IDs; never load Other into Go.
	if err := db.Model(&Log{}).Table("?", clause.Table{Name: db.NamingStrategy.TableName("logs"), Alias: "logs"}).
		Select("logs.id, logs.user_id, logs.created_at, logs.type, logs.quota, logs.daily_quota_recorded, logs.daily_quota_started_at, "+logResultFilterSQL()+" AS result").
		Where("logs.id IN ?", ids).Find(&rows).Error; err != nil {
		return afterSourceID, 0, err
	}
	now := time.Now().Unix()
	day := DailyQuotaDay(now)
	consumeCutoff := now - int64(retentionHours)*3600
	protected := make(map[int]bool, len(rows))
	oldNonSuccessIDs := make([]int, 0, len(rows))
	for _, row := range rows {
		// Match PrepareDailyQuotaHistory, including zero-charge final records
		// carrying private recovery metadata and legacy NULL recorded flags.
		recovery := row.UserId > 0 && (row.Type == LogTypeConsume || row.Type == LogTypeRefund) && !row.DailyQuotaRecorded &&
			(row.DailyQuotaStartedAt > 0 || row.CreatedAt >= day && row.Quota != 0)
		// Failed HTTP 200 streams also feed trace priority classification. Keep
		// all non-success records for a day so delayed trace writers can use them.
		nonSuccess := row.Type != LogTypeConsume || row.Result != "success"
		retainedConsume := retentionHours > 0 && row.Type == LogTypeConsume && row.CreatedAt > consumeCutoff
		protected[row.Id] = recovery || retainedConsume || nonSuccess && row.CreatedAt > now-86400
		if nonSuccess && row.CreatedAt <= now-86400 {
			oldNonSuccessIDs = append(oldNonSuccessIDs, row.Id)
		}
	}
	if len(oldNonSuccessIDs) > 0 {
		var pendingTraces []SatelliteLogOutbox
		if err := db.Select("id").Where("kind IN ?", []string{"trace", "trace_chunk"}).Limit(1).Find(&pendingTraces).Error; err != nil {
			return afterSourceID, 0, err
		}
		if len(pendingTraces) > 0 {
			// A delayed HTTP 200 failure still classifies its queued trace legs.
			for _, id := range oldNonSuccessIDs {
				protected[id] = true
			}
		}
	}
	eligibleIDs := make([]int, 0, len(receipts))
	eligibleSources := make([]string, 0, len(receipts))
	for _, receipt := range receipts {
		if !protected[receipt.TargetID] {
			eligibleIDs = append(eligibleIDs, receipt.TargetID)
			eligibleSources = append(eligibleSources, receipt.SourceID)
		}
	}
	if len(eligibleIDs) == 0 {
		return nextSourceID, 0, nil
	}
	err = db.Transaction(func(tx *gorm.DB) error {
		logTable := tx.NamingStrategy.TableName("logs")
		receiptTable := tx.NamingStrategy.TableName("satellite_log_receipts")
		// Recheck pending delivery and financial recovery inside the deletion
		// transaction. Clearing local logs never clears either accounting outbox.
		sources := tx.Model(&SatelliteLogReceipt{}).Select("source_id").Where("source_node = ? AND kind = ? AND source_id IN ? AND target_id = ?", node, satelliteLocalLogCleanupKind, eligibleSources, clause.Column{Table: logTable, Name: "id"})
		pending := tx.Model(&SatelliteLogOutbox{}).Select("1").Where("kind = ? AND source_id IN (?)", "log", sources)
		deletion := tx.Where("id IN ?", eligibleIDs).Where("EXISTS (?)", sources).Where("NOT EXISTS (?)", pending).
			Where("NOT (user_id > 0 AND type IN ? AND COALESCE(daily_quota_recorded, ?) = ? AND (COALESCE(daily_quota_started_at, 0) > 0 OR (created_at >= ? AND quota <> 0)))", []int{LogTypeConsume, LogTypeRefund}, false, false, day)
		if retentionHours > 0 {
			// The row may have changed since selection; ACK alone cannot bypass retention.
			deletion = deletion.Where("(type <> ? OR created_at <= ?)", LogTypeConsume, consumeCutoff)
		}
		if len(oldNonSuccessIDs) > 0 {
			pendingTraces := tx.Model(&SatelliteLogOutbox{}).Select("1").Where("kind IN ?", []string{"trace", "trace_chunk"})
			deletion = deletion.Where("(id NOT IN ? OR NOT EXISTS (?))", oldNonSuccessIDs, pendingTraces)
		}
		result := deletion.Delete(&Log{})
		if result.Error != nil {
			return result.Error
		}
		deleted = int(result.RowsAffected)
		remaining := tx.Model(&Log{}).Select("1").Where("id = ?", clause.Column{Table: receiptTable, Name: "target_id"})
		pending = tx.Model(&SatelliteLogOutbox{}).Select("1").Where("kind = ? AND source_id = ?", "log", clause.Column{Table: receiptTable, Name: "source_id"})
		return tx.Where("source_node = ? AND kind = ? AND source_id IN ?", node, satelliteLocalLogCleanupKind, eligibleSources).
			Where("NOT EXISTS (?)", remaining).Where("NOT EXISTS (?)", pending).Delete(&SatelliteLogReceipt{}).Error
	})
	if err != nil {
		return afterSourceID, 0, err
	}
	return nextSourceID, deleted, nil
}
