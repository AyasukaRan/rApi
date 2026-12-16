package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"slices"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const quotaBatchSize = 64

// QuotaBatch freezes a background flush before applying it. Applied IDs and
// hashes are retained: deleting a receipt would make an uncertain retry unsafe.
// This does not make the preceding request-side RAM aggregation durable.
type QuotaBatch struct {
	ID          string `gorm:"type:varchar(40);primaryKey"`
	PayloadHash string `gorm:"type:varchar(64)"`
	Payload     string `gorm:"type:text"`
	Applied     bool   `gorm:"index:idx_quota_batch_pending,priority:1"`
	CreatedAt   int64  `gorm:"index:idx_quota_batch_pending,priority:2"`
	Skipped     string `gorm:"type:text"`
}

type quotaBatchChange struct {
	Entity   string `json:"entity"`
	ID       int    `json:"id"`
	Quota    int64  `json:"quota"`
	Used     int64  `json:"used"`
	Requests int64  `json:"requests"`
}

type quotaBatchPayload struct {
	Version int                `json:"version"`
	Changes []quotaBatchChange `json:"changes"`
}

func newQuotaBatches(stores []map[int]int) ([]QuotaBatch, error) {
	users := make(map[int]quotaBatchChange)
	for _, kind := range []int{BatchUpdateTypeUserQuota, BatchUpdateTypeUsedQuota, BatchUpdateTypeRequestCount} {
		for id, value := range stores[kind] {
			change := users[id]
			change.Entity, change.ID = "user", id
			switch kind {
			case BatchUpdateTypeUserQuota:
				change.Quota = int64(value)
			case BatchUpdateTypeUsedQuota:
				change.Used = int64(value)
			case BatchUpdateTypeRequestCount:
				change.Requests = int64(value)
			}
			users[id] = change
		}
	}
	changes := make([]quotaBatchChange, 0, len(users)+len(stores[BatchUpdateTypeTokenQuota])+len(stores[BatchUpdateTypeChannelUsedQuota]))
	for _, change := range users {
		changes = append(changes, change)
	}
	for id, value := range stores[BatchUpdateTypeTokenQuota] {
		if value == math.MinInt {
			return nil, errors.New("batch token quota cannot be negated safely")
		}
		changes = append(changes, quotaBatchChange{Entity: "token", ID: id, Quota: int64(value), Used: -int64(value)})
	}
	for id, value := range stores[BatchUpdateTypeChannelUsedQuota] {
		changes = append(changes, quotaBatchChange{Entity: "channel", ID: id, Used: int64(value)})
	}
	// Every worker takes entity locks in the same order. A user's three counters
	// stay in one mutation even when a large snapshot is split into small batches.
	order := map[string]int{"user": 0, "token": 1, "channel": 2}
	slices.SortFunc(changes, func(a, b quotaBatchChange) int {
		if order[a.Entity] != order[b.Entity] {
			return order[a.Entity] - order[b.Entity]
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	var batches []QuotaBatch
	for offset := 0; offset < len(changes); offset += quotaBatchSize {
		payload, err := common.Marshal(quotaBatchPayload{Version: 1, Changes: changes[offset:min(offset+quotaBatchSize, len(changes))]})
		if err != nil {
			return nil, err
		}
		// Keep the payload below MySQL TEXT's limit on every supported dialect.
		if len(payload) > 32*1024 {
			return nil, errors.New("batch quota payload exceeds its bound")
		}
		batches = append(batches, QuotaBatch{ID: common.GetUUID(), PayloadHash: fmt.Sprintf("%x", sha256.Sum256(payload)), Payload: string(payload), CreatedAt: common.GetTimestamp()})
	}
	return batches, nil
}

func persistQuotaBatch(ctx context.Context, batch QuotaBatch) error {
	if err := DB.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&batch).Error; err != nil {
		return err
	}
	var stored QuotaBatch
	if err := DB.WithContext(ctx).Select("id", "payload_hash").First(&stored, "id = ?", batch.ID).Error; err != nil {
		return err
	}
	if stored.PayloadHash != batch.PayloadHash {
		return errors.New("quota batch identity has a different payload")
	}
	return nil
}

func applyQuotaBatch(ctx context.Context, expected QuotaBatch) error {
	return DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// The conditional UPDATE is also SQLite's write fence. A second worker
		// can only observe applied=true after this entire transaction commits.
		claim := tx.Model(&QuotaBatch{}).Where("id = ? AND applied = ?", expected.ID, false).Update("applied", true)
		if claim.Error != nil {
			return claim.Error
		}
		var batch QuotaBatch
		if err := tx.First(&batch, "id = ?", expected.ID).Error; err != nil {
			return err
		}
		if batch.PayloadHash != expected.PayloadHash {
			return errors.New("quota batch identity has a different payload")
		}
		if claim.RowsAffected == 0 {
			return nil
		}
		if fmt.Sprintf("%x", sha256.Sum256([]byte(batch.Payload))) != batch.PayloadHash {
			return errors.New("quota batch payload checksum mismatch")
		}
		var payload quotaBatchPayload
		if err := common.UnmarshalJsonStr(batch.Payload, &payload); err != nil {
			return err
		}
		if payload.Version != 1 || len(payload.Changes) == 0 || len(payload.Changes) > quotaBatchSize {
			return errors.New("invalid quota batch payload")
		}
		var skipped []string
		for _, change := range payload.Changes {
			if err := applyQuotaBatchChange(tx, change); errors.Is(err, gorm.ErrRecordNotFound) {
				// Preserve the old scoped-update behavior for deleted users/keys,
				// but retain their non-secret identities instead of silently losing
				// the reason, or permanently blocking unrelated pending charges.
				skipped = append(skipped, fmt.Sprintf("%s:%d", change.Entity, change.ID))
			} else if err != nil {
				return err
			}
		}
		encoded, err := common.Marshal(skipped)
		if err != nil {
			return err
		}
		return tx.Model(&QuotaBatch{}).Where("id = ?", batch.ID).Updates(map[string]any{"payload": "", "skipped": string(encoded)}).Error
	})
}

func applyQuotaBatchChange(tx *gorm.DB, change quotaBatchChange) error {
	if change.Requests < 0 {
		return errors.New("invalid quota batch entity")
	}
	var quota, used, requests int64
	var entity any
	switch change.Entity {
	case "user":
		var row User
		if err := lockForUpdate(tx).Select("id", "quota", "used_quota", "request_count").First(&row, change.ID).Error; err != nil {
			return err
		}
		entity, quota, used, requests = &User{}, int64(row.Quota), int64(row.UsedQuota), int64(row.RequestCount)
	case "token":
		if change.Quota == math.MinInt64 || change.Used != -change.Quota || change.Requests != 0 {
			return errors.New("invalid quota batch token delta")
		}
		var row Token
		if err := lockForUpdate(tx).Select("id", "remain_quota", "used_quota").First(&row, change.ID).Error; err != nil {
			return err
		}
		entity, quota, used = &Token{}, int64(row.RemainQuota), int64(row.UsedQuota)
	case "channel":
		if change.Quota != 0 || change.Requests != 0 {
			return errors.New("invalid quota batch channel delta")
		}
		var row Channel
		if err := lockForUpdate(tx).Select("id", "used_quota").First(&row, change.ID).Error; err != nil {
			return err
		}
		entity, used = &Channel{}, row.UsedQuota
	default:
		return errors.New("invalid quota batch entity kind")
	}
	quota, err := addBatchQuotaDelta(quota, change.Quota)
	if err != nil {
		return err
	}
	used, err = addBatchQuotaDelta(used, change.Used)
	if err != nil {
		return err
	}
	requests, err = addBatchQuotaDelta(requests, change.Requests)
	if err != nil {
		return err
	}
	updates := map[string]any{"used_quota": used}
	switch change.Entity {
	case "user":
		updates["quota"], updates["request_count"] = quota, requests
	case "token":
		updates["remain_quota"], updates["accessed_time"] = quota, common.GetTimestamp()
	}
	// The locked row exists. MySQL may report zero changed rows for zero
	// deltas, which must not be mistaken for a deleted account.
	return tx.Model(entity).Where("id = ?", change.ID).Updates(updates).Error
}

// Accumulated usage retains its existing int64 range; the smaller wallet
// conversion limit is not a lifetime-usage limit. SQLite must not promote an
// overflowing integer expression to REAL and silently round a financial value.
func addBatchQuotaDelta(value, delta int64) (int64, error) {
	if (delta > 0 && value > math.MaxInt64-delta) || (delta < 0 && value < math.MinInt64-delta) {
		return 0, errors.New("batch quota integer overflow")
	}
	return value + delta, nil
}
