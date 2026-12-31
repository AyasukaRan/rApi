package model

import (
	"context"
	"errors"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/ledgerstats"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

var errLedgerSyncDeferred = errors.New("account snapshot deferred due to contention")

// One item owns at most one account. Finish other accounts before retrying a
// busy one. Never sleep with a transaction, row lock or pool slot held.
// The final attempt also runs under contention so a popular account cannot
// starve forever. A failed round is not acknowledged and the next pull will
// bring a fresh cumulative snapshot, including any unconfirmed revisions.
func applyLedgerSnapshots[T any](ctx context.Context, items []T, owner func(T) int, apply func(*gorm.DB, T) error) error {
	var retry []T
	var firstErr error
	for pass, delay := range [...]time.Duration{0, 15 * time.Millisecond, 55 * time.Millisecond, 140 * time.Millisecond} {
		if len(items) == 0 {
			return firstErr
		}
		if delay > 0 {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(delay):
			}
		}
		retry = retry[:0]
		for _, item := range items {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			id := owner(item)
			if id > 0 && pass < 3 && LedgerAdmissionQueued(id) {
				ledgerstats.DeferSync()
				retry = append(retry, item)
				continue
			}
			err := snapshotTransaction(ctx, func(tx *gorm.DB) error {
				return apply(tx, item)
			})
			if errors.Is(err, errLedgerSyncDeferred) {
				ledgerstats.DeferSync()
				retry = append(retry, item)
				continue
			}
			if err != nil && firstErr == nil {
				firstErr = err
			}
		}
		// Retry writes only to earlier slots of our own scratch slice. The
		// received snapshot stays immutable, including on partial completion.
		items = retry
	}
	if firstErr != nil {
		return firstErr
	}
	if len(items) != 0 {
		return errLedgerSyncDeferred
	}
	return nil
}

func snapshotTransaction(ctx context.Context, apply func(*gorm.DB) error) error {
	defer ledgerstats.ObserveSync(time.Now())
	// MySQL 5.7 has no NOWAIT. Bound the background operation itself without
	// changing connection-wide settings or any user's transaction deadline.
	work, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	err := DB.WithContext(work).Session(&gorm.Session{Logger: logger.Default.LogMode(logger.Silent)}).Transaction(func(tx *gorm.DB) error {
		if common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
			if err := tx.Exec("SET LOCAL lock_timeout = '12ms'").Error; err != nil {
				return err
			}
		}
		return apply(tx)
	})
	if err == nil {
		return nil
	}
	var dbErr interface{ SQLState() string }
	if ctx.Err() == nil && (errors.Is(work.Err(), context.DeadlineExceeded) ||
		errors.As(err, &dbErr) && (dbErr.SQLState() == "55P03" || dbErr.SQLState() == "40P01" || dbErr.SQLState() == "40001")) {
		return errLedgerSyncDeferred
	}
	return err
}
