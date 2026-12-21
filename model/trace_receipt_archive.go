package model

import (
	"bytes"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// A page is lossless. For every canonical decimal trace ID the slot retains
// its original digest, destination row and timestamp. No financial, quota,
// usage or legacy chunk receipt shares this namespace.
const (
	traceReceiptSlots     = 64
	traceReceiptEntrySize = 48
	TraceReceiptGrace     = 2 * 86400
)

type TraceReceiptPage struct {
	SourceNode string `gorm:"type:varchar(64);primaryKey"`
	PageNumber int64  `gorm:"primaryKey;autoIncrement:false"`
	Entries    []byte `gorm:"not null"`
}

func traceReceiptSlot(id string) (int64, int, error) {
	n, err := strconv.ParseInt(id, 10, 64)
	if err != nil || n < 1 || strconv.FormatInt(n, 10) != id {
		return 0, 0, errors.New("invalid numeric trace receipt")
	}
	return n / traceReceiptSlots, int(n%traceReceiptSlots) * traceReceiptEntrySize, nil
}

// A successful claim waits out any concurrent move of the original hot row.
// Check its compact successor before inserting a second trace. MySQL needs a
// current locking read even when a wire lookup established an earlier snapshot.
func archivedTraceReplay(tx *gorm.DB, r SatelliteLogReceipt, legacyHash string) (bool, error) {
	page, start, err := traceReceiptSlot(r.SourceID)
	if err != nil {
		return false, err
	}
	var proof TraceReceiptPage
	q := tx
	if common.UsingLogDatabase(common.DatabaseTypeMySQL) {
		q = lockForUpdate(tx)
	}
	result := q.Where("source_node = ? AND page_number = ?", r.SourceNode, page).Limit(1).Find(&proof)
	if result.Error != nil || result.RowsAffected == 0 {
		return false, result.Error
	}
	if len(proof.Entries) != traceReceiptSlots*traceReceiptEntrySize {
		return false, errors.New("invalid trace receipt page")
	}
	entry := proof.Entries[start : start+traceReceiptEntrySize]
	if bytes.Equal(entry, make([]byte, traceReceiptEntrySize)) {
		return false, nil
	}
	hash := hex.EncodeToString(entry[:32])
	if binary.BigEndian.Uint64(entry[32:]) == 0 || binary.BigEndian.Uint64(entry[40:]) == 0 || (hash != r.PayloadHash && hash != legacyHash) {
		return false, errors.New("satellite trace conflicts with archived receipt")
	}
	// Only our transaction's fresh claim can have this digest and target=0.
	deleted := tx.Where("source_node=? AND kind=? AND source_id=? AND payload_hash=? AND target_id=0", r.SourceNode, "trace", r.SourceID, r.PayloadHash).Delete(&SatelliteLogReceipt{})
	if deleted.Error != nil {
		return false, deleted.Error
	}
	if deleted.RowsAffected != 1 {
		return false, errors.New("inconsistent replay claim")
	}
	return true, nil
}

// The PostgreSQL maintenance role has access only to this updatable
// trace-only view. It has no DELETE privileges on the underlying ledger.
func TraceReceiptStore(db *gorm.DB) *gorm.DB {
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		return db.Model(&SatelliteLogReceipt{}).Table("rapi_retirable_trace_receipts")
	}
	return db.Model(&SatelliteLogReceipt{})
}

// CompactTraceReceipts is called only by the maintenance process after
// writing and verifying a copy of the original receipts in object storage.
// Every row is rechecked under lock. Readers observe the old or new form.
func CompactTraceReceipts(db *gorm.DB, node string, verified []SatelliteLogReceipt, cutoff int64) error {
	if node == "" || len(verified) == 0 || len(verified) > 256 || cutoff <= 0 || cutoff > time.Now().Unix()-TraceReceiptGrace {
		return errors.New("invalid receipt compaction window")
	}
	expected := make(map[string]SatelliteLogReceipt, len(verified))
	ids := make([]string, 0, len(verified))
	for _, r := range verified {
		if r.SourceNode != node || r.Kind != "trace" || r.CreatedAt <= 0 || r.CreatedAt >= cutoff || r.TargetID <= 0 || !satelliteTraceSpoolValidID(r.PayloadHash) {
			return errors.New("invalid trace receipt")
		}
		if _, _, err := traceReceiptSlot(r.SourceID); err != nil {
			return err
		}
		expected[r.SourceID] = r
		ids = append(ids, r.SourceID)
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var rows []SatelliteLogReceipt
		claims := TraceReceiptStore(tx).Where("source_node=? AND kind=? AND source_id IN ?", node, "trace", ids)
		if err := lockForUpdate(claims.Session(&gorm.Session{})).Order("source_id").Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) != len(ids) {
			return errors.New("trace receipts changed")
		}
		targets := make([]int, 0, len(rows))
		pages := map[int64]*TraceReceiptPage{}
		var numbers []int64
		for _, r := range rows {
			if r != expected[r.SourceID] {
				return errors.New("trace receipt changed after verification")
			}
			targets = append(targets, r.TargetID)
			page, _, err := traceReceiptSlot(r.SourceID)
			if err != nil {
				return err
			}
			if pages[page] == nil {
				pages[page] = &TraceReceiptPage{SourceNode: node, PageNumber: page, Entries: make([]byte, traceReceiptSlots*traceReceiptEntrySize)}
				numbers = append(numbers, page)
			}
		}
		// Defer missing or still-hot targets. They might be late arrivals.
		var ready int64
		if err := tx.Model(&RequestTrace{}).Where("id IN ? AND body_encoding IN ?", targets, []string{archivedDetail, archivedEmpty}).Count(&ready).Error; err != nil {
			return err
		}
		if ready != int64(len(rows)) {
			return errors.New("trace receipt target not archived")
		}
		slices.Sort(numbers)
		values := make([]TraceReceiptPage, 0, len(pages))
		for _, n := range numbers {
			values = append(values, *pages[n])
		}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&values).Error; err != nil {
			return err
		}
		values = nil
		if err := lockForUpdate(tx).Where("source_node=? AND page_number IN ?", node, numbers).Order("page_number").Find(&values).Error; err != nil {
			return err
		}
		if len(values) != len(numbers) {
			return errors.New("trace receipt pages missing")
		}
		for i := range values {
			p := &values[i]
			if len(p.Entries) != traceReceiptSlots*traceReceiptEntrySize || p.PageNumber != numbers[i] {
				return errors.New("invalid stored receipt page")
			}
			pages[p.PageNumber] = p
		}
		for _, r := range rows {
			n, start, err := traceReceiptSlot(r.SourceID)
			if err != nil {
				return err
			}
			entry := pages[n].Entries[start : start+traceReceiptEntrySize]
			if !bytes.Equal(entry, make([]byte, traceReceiptEntrySize)) {
				return errors.New("duplicate proof in trace receipt page")
			}
			if _, err := hex.Decode(entry[:32], []byte(r.PayloadHash)); err != nil {
				return err
			}
			binary.BigEndian.PutUint64(entry[32:], uint64(r.TargetID))
			binary.BigEndian.PutUint64(entry[40:], uint64(r.CreatedAt))
		}
		if err := tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "source_node"}, {Name: "page_number"}}, DoUpdates: clause.AssignmentColumns([]string{"entries"})}).Create(&values).Error; err != nil {
			return err
		}
		result := claims.Delete(&SatelliteLogReceipt{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != int64(len(rows)) {
			return errors.New("trace receipt retirement count mismatch")
		}
		return nil
	})
}
