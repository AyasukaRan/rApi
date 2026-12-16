package model

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"

	"github.com/bytedance/gopkg/util/gopool"
	"gorm.io/gorm"
)

const (
	BatchUpdateTypeUserQuota = iota
	BatchUpdateTypeTokenQuota
	BatchUpdateTypeUsedQuota
	BatchUpdateTypeChannelUsedQuota
	BatchUpdateTypeRequestCount
	BatchUpdateTypeCount // if you add a new type, you need to add a new map and a new lock
)

var batchUpdateStores []map[int]int
var batchUpdateLocks []sync.Mutex
var batchUpdateFlushLock sync.Mutex
var batchUpdateSnapshot []map[int]int
var batchUpdatePending []QuotaBatch
var batchUpdateCursor QuotaBatch
var batchUpdateUpper QuotaBatch

func init() {
	for range BatchUpdateTypeCount {
		batchUpdateStores = append(batchUpdateStores, make(map[int]int))
		batchUpdateLocks = append(batchUpdateLocks, sync.Mutex{})
	}
}

// InitBatchUpdater returns a repeatable shutdown function. It first joins the
// periodic writer, then drains the same frozen intents under the shared flush
// lock. A failed final persistence keeps its original snapshot and batch IDs.
func InitBatchUpdater() func(context.Context) error {
	stop := make(chan struct{})
	done := make(chan struct{})
	var requestStop sync.Once
	interval := time.Duration(common.BatchUpdateInterval) * time.Second
	gopool.Go(func() {
		defer close(done)
		// Recover durable work even when no new requests arrive after restart.
		if err := batchUpdate(); err != nil {
			common.SysError(common.LogText("batch quota recovery failed: %s", err.Error()))
		}
		timer := time.NewTimer(interval)
		defer timer.Stop()
		for {
			select {
			case <-stop:
				return
			case <-timer.C:
				if err := batchUpdate(); err != nil {
					common.SysError(common.LogText("batch quota flush failed: %s", err.Error()))
				}
				timer.Reset(interval)
			}
		}
	})
	return func(ctx context.Context) error {
		requestStop.Do(func() { close(stop) })
		select {
		case <-done:
			return flushQuotaBatches(ctx, true)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func addNewRecord(type_ int, id int, value int) {
	batchUpdateLocks[type_].Lock()
	defer batchUpdateLocks[type_].Unlock()
	old, ok := batchUpdateStores[type_][id]
	if !ok {
		batchUpdateStores[type_][id] = value
		return
	}

	sum := old + value
	if (value > 0 && sum < old) || (value < 0 && sum > old) {
		common.SysError(common.LogText("batch update overflow: type=%d id=%d old=%d value=%d", type_, id, old, value))
		if value > 0 {
			sum = math.MaxInt
		} else {
			sum = math.MinInt
		}
	}
	batchUpdateStores[type_][id] = sum
}

func batchUpdate() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return flushQuotaBatches(ctx, false)
}

func flushQuotaBatches(ctx context.Context, drain bool) error {
	batchUpdateFlushLock.Lock()
	defer batchUpdateFlushLock.Unlock()
	if drain {
		batchUpdateCursor = QuotaBatch{}
		batchUpdateUpper = QuotaBatch{}
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if len(batchUpdatePending) == 0 && batchUpdateSnapshot == nil {
			batchUpdateSnapshot = make([]map[int]int, BatchUpdateTypeCount)
			for i := range BatchUpdateTypeCount {
				batchUpdateLocks[i].Lock()
				batchUpdateSnapshot[i] = batchUpdateStores[i]
				batchUpdateStores[i] = make(map[int]int)
				batchUpdateLocks[i].Unlock()
			}
		}
		if batchUpdateSnapshot != nil {
			var err error
			batchUpdatePending, err = newQuotaBatches(batchUpdateSnapshot)
			if err != nil {
				return err
			}
			batchUpdateSnapshot = nil
		}
		// Keep an uncertain INSERT's original ID in memory. Retrying its
		// immutable intent is safe even if the database committed before the
		// connection failed. No SQL or serialization holds an ingress lock.
		persistCount := min(quotaBatchSize, len(batchUpdatePending))
		if drain {
			persistCount = len(batchUpdatePending)
		}
		for range persistCount {
			if err := persistQuotaBatch(ctx, batchUpdatePending[0]); err != nil {
				return fmt.Errorf("persist quota batch %s: %w", batchUpdatePending[0].ID, err)
			}
			batchUpdatePending[0] = QuotaBatch{}
			batchUpdatePending = batchUpdatePending[1:]
		}
		if drain {
			// A failed apply must not leave later request deltas only in RAM at exit.
			hasQueued := false
			for i := range BatchUpdateTypeCount {
				batchUpdateLocks[i].Lock()
				hasQueued = hasQueued || len(batchUpdateStores[i]) > 0
				batchUpdateLocks[i].Unlock()
			}
			if hasQueued {
				continue
			}
		}
		// Freeze each round's tail so continuous new writes cannot starve failures.
		if batchUpdateUpper.ID == "" {
			if err := DB.WithContext(ctx).Where("applied = ?", false).Order("created_at DESC, id DESC").Limit(1).Find(&batchUpdateUpper).Error; err != nil {
				return err
			}
		}
		var pending []QuotaBatch
		query := DB.WithContext(ctx).Where("applied = ?", false).Order("created_at, id").Limit(quotaBatchSize)
		if batchUpdateUpper.ID != "" {
			query = query.Where("created_at < ? OR (created_at = ? AND id <= ?)", batchUpdateUpper.CreatedAt, batchUpdateUpper.CreatedAt, batchUpdateUpper.ID)
		}
		if batchUpdateCursor.ID != "" {
			query = query.Where("created_at > ? OR (created_at = ? AND id > ?)", batchUpdateCursor.CreatedAt, batchUpdateCursor.CreatedAt, batchUpdateCursor.ID)
		}
		if err := query.Find(&pending).Error; err != nil {
			return err
		}
		if len(pending) == 0 && batchUpdateCursor.ID != "" {
			batchUpdateCursor = QuotaBatch{}
			batchUpdateUpper = QuotaBatch{}
			continue
		}
		var failures []error
		for _, batch := range pending {
			// Failed batches retain their intent but yield a turn to later work.
			batchUpdateCursor = QuotaBatch{ID: batch.ID, CreatedAt: batch.CreatedAt}
			if err := applyQuotaBatch(ctx, batch); err != nil {
				failures = append(failures, fmt.Errorf("apply quota batch %s: %w", batch.ID, err))
			}
		}
		if len(failures) > 0 {
			return errors.Join(failures...)
		}
		if len(pending) > 0 {
			common.SysLog(common.LogText("batch update finished"))
		}
		if !drain {
			return nil
		}
		if len(batchUpdatePending) == 0 && len(pending) < quotaBatchSize {
			hasQueued := false
			for i := range BatchUpdateTypeCount {
				batchUpdateLocks[i].Lock()
				hasQueued = hasQueued || len(batchUpdateStores[i]) > 0
				batchUpdateLocks[i].Unlock()
			}
			if !hasQueued {
				return nil
			}
		}
	}
}

func RecordExist(err error) (bool, error) {
	if err == nil {
		return true, nil
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return false, nil
	}
	return false, err
}

func shouldUpdateRedis(fromDB bool, err error) bool {
	return common.RedisEnabled && fromDB && err == nil
}
