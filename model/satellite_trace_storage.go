package model

import (
	"context"
	"errors"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	satelliteLocalSpoolKind        = "local_spool"
	satelliteLocalSpoolCleanupKind = "local_spool_gc"
)

func storeSatelliteTraceBody(trace *RequestTrace, body string) error {
	// Include current headers and routing metadata, with room for the bounded
	// conversation labels added by the writer after storing the body.
	metadata := *trace
	metadata.Body = ""
	meta, metaErr := common.Marshal(satelliteTraceRecord{RequestTrace: metadata, PayloadUserID: trace.TracePayloadUserID})
	if metaErr != nil {
		return errors.New("satellite trace body exceeds the delivery limit")
	}
	node := common.SatelliteNodeID()
	if !validSatelliteNodeID(node) {
		return errors.New("invalid satellite trace spool node")
	}
	maxJSONBytes := SatelliteLogEventMaxBytes - (16 << 10) - len(meta)
	ref, err := storeSatelliteTraceSpool(body, maxJSONBytes, func(value string) error {
		ref, err := parseSatelliteTraceSpoolRef(value)
		if err != nil {
			return err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		return satelliteLogStore(LOG_DB).WithContext(ctx).Create(&SatelliteLogReceipt{
			SourceNode: node, Kind: satelliteLocalSpoolKind, SourceID: ref.ID,
			PayloadHash: ref.Digest, CreatedAt: time.Now().Unix(),
		}).Error
	})
	if err != nil {
		return err
	}
	trace.Body, trace.BodyEncoding = ref, satelliteTraceSpoolEncoding
	return nil
}

// Publication claims the staged file in the same transaction as its trace and
// outbox. GC locks this same receipt before reclaiming an abandoned publication.
func linkSatelliteTraceSpool(tx *gorm.DB, trace *RequestTrace) error {
	if trace.BodyEncoding != satelliteTraceSpoolEncoding {
		return nil
	}
	ref, err := parseSatelliteTraceSpoolRef(trace.Body)
	if err != nil {
		return err
	}
	var receipt SatelliteLogReceipt
	node := common.SatelliteNodeID()
	if err := lockForUpdate(tx).Where("source_node = ? AND kind = ? AND source_id = ?", node, satelliteLocalSpoolKind, ref.ID).First(&receipt).Error; err != nil {
		return err
	}
	if receipt.PayloadHash != ref.Digest || receipt.TargetID != 0 {
		return errors.New("satellite trace spool publication conflicts with its receipt")
	}
	result := tx.Model(&SatelliteLogReceipt{}).
		Where("source_node = ? AND kind = ? AND source_id = ? AND target_id = ? AND payload_hash = ?", node, satelliteLocalSpoolKind, ref.ID, 0, ref.Digest).
		Update("target_id", trace.Id)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errors.New("satellite trace spool publication lost its registration")
	}
	return nil
}

func queueAcknowledgedSatelliteTraceSpoolCleanup(tx *gorm.DB, ids []int) error {
	var traces []RequestTrace
	if err := tx.Select("id, body, body_encoding, status").Where("id IN ? AND body_encoding = ?", ids, satelliteTraceSpoolEncoding).Find(&traces).Error; err != nil {
		return err
	}
	receipts := make([]SatelliteLogReceipt, 0, len(traces))
	failedIDs := make([]int, 0, len(traces))
	node, now := common.SatelliteNodeID(), time.Now().Unix()
	for _, trace := range traces {
		ref, err := parseSatelliteTraceSpoolRef(trace.Body)
		if err != nil {
			return err
		}
		receipts = append(receipts, SatelliteLogReceipt{SourceNode: node, Kind: satelliteLocalSpoolCleanupKind,
			SourceID: ref.ID, TargetID: trace.Id, PayloadHash: ref.Digest, CreatedAt: now})
		if trace.Status >= 400 {
			failedIDs = append(failedIDs, trace.Id)
		}
	}
	for start := 0; start < len(receipts); start += 64 {
		batch := receipts[start:min(start+64, len(receipts))]
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&batch).Error; err != nil {
			return err
		}
		pairs := make([]clause.Expression, 0, len(batch))
		for _, receipt := range batch {
			pairs = append(pairs, clause.And(clause.Eq{Column: "source_id", Value: receipt.SourceID}, clause.Eq{Column: "target_id", Value: receipt.TargetID}))
		}
		if err := tx.Where("source_node = ? AND kind = ?", node, satelliteLocalSpoolKind).Where(clause.Or(pairs...)).
			Delete(&SatelliteLogReceipt{}).Error; err != nil {
			return err
		}
	}
	// Failed legs retain their status for delayed error classification, never
	// a dangling local body reference after the primary owns the complete body.
	if len(failedIDs) > 0 {
		return tx.Model(&RequestTrace{}).Where("id IN ?", failedIDs).
			Updates(map[string]any{"body": "", "body_encoding": "", "truncated": true}).Error
	}
	return nil
}

const SatelliteTraceCleanupBatch = 256

// CleanupAcknowledgedSatelliteTraceSpool consumes only durable ACK receipts.
// Publication and ACK exchange the live and cleanup receipts atomically.
// Directory sync precedes receipt deletion so retries after a crash are safe.
func CleanupAcknowledgedSatelliteTraceSpool(ctx context.Context) (int, error) {
	if !common.IsSatellite() || strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_DIR")) == "" {
		return 0, nil
	}
	node := common.SatelliteNodeID()
	if LOG_DB == nil || !validSatelliteNodeID(node) {
		return 0, errors.New("satellite trace spool cleanup unavailable")
	}
	db := satelliteLogStore(LOG_DB).WithContext(ctx)
	var ids []string
	if err := db.Model(&SatelliteLogReceipt{}).
		Where("source_node = ? AND kind = ? AND target_id > 0", node, satelliteLocalSpoolCleanupKind).
		Order("source_id").Limit(SatelliteTraceCleanupBatch).Pluck("source_id", &ids).Error; err != nil || len(ids) == 0 {
		return 0, err
	}
	// Fail closed on contradictory metadata, even during a mixed-version rollout.
	var live int64
	if err := db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id IN ?", node, satelliteLocalSpoolKind, ids).Count(&live).Error; err != nil {
		return 0, err
	}
	if live != 0 {
		return 0, errors.New("acknowledged satellite trace spool still has live references")
	}
	if err := removeAcknowledgedTraceSpoolFiles(ctx, ids); err != nil {
		return 0, err
	}
	result := db.Where("source_node = ? AND kind = ? AND source_id IN ?", node, satelliteLocalSpoolCleanupKind, ids).Delete(&SatelliteLogReceipt{})
	return int(result.RowsAffected), result.Error
}

// CleanupSatelliteTraceSpool checks abandoned publications independently of ACKs.
func CleanupSatelliteTraceSpool(ctx context.Context, afterID string) (string, int, error) {
	if !common.IsSatellite() || strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_DIR")) == "" {
		return "", 0, nil
	}
	node := common.SatelliteNodeID()
	if LOG_DB == nil || !validSatelliteNodeID(node) {
		return afterID, 0, errors.New("satellite trace spool cleanup unavailable")
	}
	db := satelliteLogStore(LOG_DB).WithContext(ctx)
	deleted := 0
	var staged []SatelliteLogReceipt
	if err := db.Where("source_node = ? AND kind = ? AND target_id = ? AND created_at < ?", node, satelliteLocalSpoolKind, 0, time.Now().Unix()-3600).
		Order("source_id").Limit(64).Find(&staged).Error; err != nil {
		return afterID, deleted, err
	}
	// List under the directory lock, but do not hold up publishers while
	// acquiring a database connection and checking the whole page.
	var files []satelliteTraceSpoolFile
	if err := withSatelliteTraceSpoolLock(func() error {
		var err error
		files, err = listSatelliteTraceSpoolFilesLocked(afterID, 64)
		return err
	}); err != nil {
		return afterID, 0, err
	}
	next := ""
	if len(files) == 64 {
		next = files[len(files)-1].ID
	}
	cutoff := time.Now().Unix() - 3600
	aged := make([]string, 0, len(files))
	for _, file := range files {
		if file.ModTime <= cutoff {
			aged = append(aged, file.ID)
		}
	}
	var live []string
	if len(aged) != 0 {
		if err := db.Model(&SatelliteLogReceipt{}).
			Where("source_node = ? AND kind = ? AND source_id IN ? AND target_id > 0", node, satelliteLocalSpoolKind, aged).
			Pluck("source_id", &live).Error; err != nil {
			return afterID, 0, err
		}
	}
	// Staged registrations can also outlive their files. Check both sets
	// once, even if the same ID appeared as a temporary and a published file.
	for _, receipt := range staged {
		aged = append(aged, receipt.SourceID)
	}
	if len(aged) == 0 {
		return next, 0, nil
	}
	slices.Sort(aged)
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return afterID, 0, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return afterID, 0, errors.New("satellite trace spool directory cannot be opened")
	}
	defer root.Close()
	for _, id := range slices.Compact(aged) {
		if slices.Contains(live, id) {
			continue
		}
		if !satelliteTraceSpoolValidID(id) {
			err = errors.New("satellite trace spool ID is invalid")
			break
		}
		// Recheck under both locks. A slow database defers this orphan
		// instead of consuming the entire 250 ms writer admission budget.
		err = withSatelliteTraceSpoolLock(func() error {
			check, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
			defer cancel()
			reclaim, err := revokeOrphanTracePublication(db.WithContext(check), node, id)
			if err != nil || !reclaim {
				return err
			}
			if err := unlinkSatelliteTraceSpoolIDsLocked(root, []string{id}); err != nil {
				return err
			}
			deleted++
			return nil
		})
		if err != nil {
			break
		}
	}
	if deleted > 0 {
		err = errors.Join(err, syncSatelliteTraceSpoolDirectory(root))
	}
	if err != nil {
		return afterID, deleted, err
	}
	return next, deleted, nil
}

// The caller holds the directory lock. Commit removal of publication rights
// before unlink: a rolled-back transaction must never expose a missing body.
func revokeOrphanTracePublication(db *gorm.DB, node, id string) (bool, error) {
	reclaim := false
	err := db.Transaction(func(tx *gorm.DB) error {
		var receipt SatelliteLogReceipt
		err := lockForUpdate(tx).Where("source_node = ? AND kind = ? AND source_id = ?", node, satelliteLocalSpoolKind, id).First(&receipt).Error
		if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
			return err
		}
		registered := err == nil
		if err == nil && (receipt.TargetID != 0 || receipt.CreatedAt > time.Now().Unix()-3600) {
			return nil
		}
		var acknowledged int64
		if err := tx.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", node, satelliteLocalSpoolCleanupKind, id).Count(&acknowledged).Error; err != nil {
			return err
		}
		if acknowledged != 0 {
			return nil
		}
		result := tx.Where("source_node = ? AND kind = ? AND source_id = ? AND target_id = ?", node, satelliteLocalSpoolKind, id, 0).Delete(&SatelliteLogReceipt{})
		if result.Error != nil {
			return result.Error
		}
		if registered && result.RowsAffected != 1 {
			return nil
		}
		reclaim = true
		return nil
	})
	return reclaim && err == nil, err
}
