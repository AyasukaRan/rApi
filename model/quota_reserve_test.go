package model

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

func createReserveTestUser(t *testing.T, quota int) User {
	t.Helper()
	user := User{
		Username:    "reserve-user-" + common.GetRandomString(6),
		Password:    "unused-password-hash",
		Role:        common.RoleCommonUser,
		Status:      common.UserStatusEnabled,
		Group:       "default",
		AuthVersion: 1,
		Quota:       quota,
		AffCode:     "reserve-aff-" + common.GetRandomString(8),
	}
	require.NoError(t, DB.Create(&user).Error)
	return user
}

func createReserveTestToken(t *testing.T, remainQuota int) Token {
	t.Helper()
	token := Token{
		UserId:      1,
		Key:         "reserve-token-" + common.GetRandomString(8),
		Name:        "reserve-test",
		Status:      common.TokenStatusEnabled,
		ExpiredTime: -1,
		RemainQuota: remainQuota,
	}
	require.NoError(t, token.Insert())
	return token
}

func getUserQuotaFromDB(t *testing.T, id int) int {
	t.Helper()
	var user User
	require.NoError(t, DB.Select("quota").First(&user, id).Error)
	return user.Quota
}

func getTokenFromDB(t *testing.T, id int) Token {
	t.Helper()
	var token Token
	require.NoError(t, DB.First(&token, id).Error)
	return token
}

func resetBatchUpdateTestState(t *testing.T) {
	t.Helper()
	oldBatchEnabled := common.BatchUpdateEnabled
	common.BatchUpdateEnabled = false
	batchUpdateFlushLock.Lock()
	batchUpdateSnapshot, batchUpdatePending = nil, nil
	batchUpdateCursor = QuotaBatch{}
	batchUpdateUpper = QuotaBatch{}
	batchUpdateFlushLock.Unlock()
	for i := range BatchUpdateTypeCount {
		batchUpdateLocks[i].Lock()
		batchUpdateStores[i] = make(map[int]int)
		batchUpdateLocks[i].Unlock()
	}
	t.Cleanup(func() {
		common.BatchUpdateEnabled = oldBatchEnabled
		batchUpdateFlushLock.Lock()
		batchUpdateSnapshot, batchUpdatePending = nil, nil
		batchUpdateCursor = QuotaBatch{}
		batchUpdateUpper = QuotaBatch{}
		batchUpdateFlushLock.Unlock()
		for i := range BatchUpdateTypeCount {
			batchUpdateLocks[i].Lock()
			batchUpdateStores[i] = make(map[int]int)
			batchUpdateLocks[i].Unlock()
		}
	})
}

func TestTryReserveQuotaWithoutRedis(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)

	user := createReserveTestUser(t, 100)
	reserved, err := TryReserveUserQuota(user.Id, 60)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.Equal(t, 40, getUserQuotaFromDB(t, user.Id))

	reserved, err = TryReserveUserQuota(user.Id, 41)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 40, getUserQuotaFromDB(t, user.Id))

	token := createReserveTestToken(t, 80)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 25, false)
	require.NoError(t, err)
	assert.True(t, reserved)
	reloaded := getTokenFromDB(t, token.Id)
	assert.Equal(t, 55, reloaded.RemainQuota)
	assert.Equal(t, 25, reloaded.UsedQuota)

	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 56, false)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 55, getTokenFromDB(t, token.Id).RemainQuota)
}

func TestRedisBatchReserveNeverFallsBackToStaleDatabaseBalance(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)
	common.BatchUpdateEnabled = true

	user := createReserveTestUser(t, 10)
	reserved, err := TryReserveUserQuota(user.Id, 8)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.Equal(t, 10, getUserQuotaFromDB(t, user.Id), "batch delta is not flushed yet")

	reserved, err = TryReserveUserQuota(user.Id, 3)
	require.NoError(t, err)
	assert.False(t, reserved, "stale DB balance must not authorize a second spend")
	cachedUser, err := GetUserCache(user.Id)
	require.NoError(t, err)
	assert.Equal(t, 2, cachedUser.Quota)

	token := createReserveTestToken(t, 9)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 7, false)
	require.NoError(t, err)
	assert.True(t, reserved)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 3, false)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 9, getTokenFromDB(t, token.Id).RemainQuota)

	previousInterval := common.BatchUpdateInterval
	common.BatchUpdateInterval = 3600
	t.Cleanup(func() { common.BatchUpdateInterval = previousInterval })
	stop := InitBatchUpdater()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	require.NoError(t, stop(ctx))
	require.NoError(t, stop(ctx), "a second stop must not reapply the deltas")
	assert.Equal(t, 2, getUserQuotaFromDB(t, user.Id))
	reloadedToken := getTokenFromDB(t, token.Id)
	assert.Equal(t, 2, reloadedToken.RemainQuota)
	assert.Equal(t, 7, reloadedToken.UsedQuota)
}

func TestBatchUpdateAccumulatesTwoMaximumRequestCharges(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	common.BatchUpdateEnabled = true

	user := createReserveTestUser(t, common.MaxQuota*2+100)
	require.NoError(t, DecreaseUserQuota(user.Id, common.MaxQuota, false))
	require.NoError(t, DecreaseUserQuota(user.Id, common.MaxQuota, false))

	batchUpdate()
	assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
}

func TestBatchUpdateRetriesFailedChargesDatabaseMatrix(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "primary")
	previousRedis := common.RedisEnabled
	common.RedisEnabled = false
	t.Cleanup(func() { common.RedisEnabled = previousRedis })
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var driver gorm.Dialector
			switch dialect {
			case "sqlite":
				driver = sqlite.Open(filepath.Join(t.TempDir(), "quota-batch.db") + "?_pragma=busy_timeout(5000)")
			case "mysql":
				dsn := os.Getenv("TEST_MYSQL_DSN")
				if dsn == "" {
					t.Skip("TEST_MYSQL_DSN is not configured")
				}
				driver = mysql.Open(dsn)
			case "postgres":
				dsn := os.Getenv("TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("TEST_POSTGRES_DSN is not configured")
				}
				driver = postgres.Open(dsn)
			}
			db, err := gorm.Open(driver, &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: "batch_retry_test_"}})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(4)
			previousDB, previousType := DB, common.MainDatabaseType()
			DB = db
			common.SetMainDatabaseType(common.DatabaseType(dialect))
			initCol()
			t.Cleanup(func() {
				DB = previousDB
				common.SetMainDatabaseType(previousType)
				initCol()
				assert.NoError(t, db.Migrator().DropTable(&QuotaBatch{}, &Token{}, &User{}, &Channel{}))
				assert.NoError(t, sqlDB.Close())
			})
			recorder := &migrationSQLRecorder{}
			migration := db.Session(&gorm.Session{Logger: recorder})
			// Fresh receipt storage and its second startup must be stable.
			require.NoError(t, migration.AutoMigrate(&QuotaBatch{}))
			recorder.reset()
			require.NoError(t, migration.AutoMigrate(&QuotaBatch{}))
			require.Empty(t, recorder.schemaMutations(), "fresh repeat migration must not change columns or indexes")
			require.NoError(t, db.Migrator().DropTable(&QuotaBatch{}))
			require.NoError(t, db.AutoMigrate(&User{}, &Token{}, &Channel{}))
			// The released schema has these accounts but no batch receipts.
			// Add the table, repeat startup, and preserve data and key uniqueness.
			legacy := createReserveTestUser(t, 123)
			legacyToken := createReserveTestToken(t, 456)
			require.False(t, db.Migrator().HasTable(&QuotaBatch{}))
			require.NoError(t, migration.AutoMigrate(&QuotaBatch{}))
			recorder.reset()
			require.NoError(t, migration.AutoMigrate(&QuotaBatch{}))
			require.Empty(t, recorder.schemaMutations(), "upgrade repeat migration must not change columns or indexes")
			require.Equal(t, 123, getUserQuotaFromDB(t, legacy.Id))
			require.Equal(t, 456, getTokenFromDB(t, legacyToken.Id).RemainQuota)
			require.Error(t, db.Create(&Token{Key: legacyToken.Key, UserId: legacy.Id}).Error)
			require.True(t, db.Migrator().HasIndex(&QuotaBatch{}, "idx_quota_batch_pending"))
			query := "SELECT version()"
			if dialect == "sqlite" {
				query = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(query).Scan(&version).Error)
			t.Logf("database version: %s", version)

			for _, failedEntity := range []string{"users", "tokens", "channels"} {
				t.Run(failedEntity, func(t *testing.T) {
					resetBatchUpdateTestState(t)
					common.BatchUpdateEnabled = true
					user := createReserveTestUser(t, 100)
					token := createReserveTestToken(t, 100)
					require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
					channel := Channel{Name: "batch-retry", Key: "unused-upstream-key"}
					require.NoError(t, db.Create(&channel).Error)
					require.NoError(t, DecreaseUserQuota(user.Id, 20, false))
					require.NoError(t, DecreaseTokenQuota(token.Id, token.Key, 20))
					UpdateUserUsedQuotaAndRequestCount(user.Id, 20)
					UpdateChannelUsedQuota(channel.Id, 20)

					// Reject one entity's write before execution; the next flush
					// must recover it without replaying any successful entity.
					injected := 0
					const callback = "test:batch_quota_write_failure"
					require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table == "batch_retry_test_"+failedEntity {
							injected++
							tx.AddError(errors.New("injected batch quota write failure"))
						}
					}))
					t.Cleanup(func() { assert.NoError(t, db.Callback().Update().Remove(callback)) })
					require.Error(t, batchUpdate())
					require.Positive(t, injected, "the intended write must actually fail")
					require.NoError(t, db.Callback().Update().Remove(callback))
					switch failedEntity {
					case "users":
						require.NoError(t, db.First(&user, user.Id).Error)
						assert.Equal(t, 100, user.Quota)
						assert.Zero(t, user.UsedQuota)
						assert.Zero(t, user.RequestCount)
					case "tokens":
						token = getTokenFromDB(t, token.Id)
						assert.Equal(t, 100, token.RemainQuota)
						assert.Zero(t, token.UsedQuota)
					case "channels":
						require.NoError(t, db.First(&channel, channel.Id).Error)
						assert.Zero(t, channel.UsedQuota)
					}
					// Failure after any earlier entity update rolls back the
					// whole small batch and its applied marker.
					require.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
					require.Equal(t, 100, getTokenFromDB(t, token.Id).RemainQuota)
					require.NoError(t, db.First(&channel, channel.Id).Error)
					require.Zero(t, channel.UsedQuota)

					// No new requests are queued. Retry and an additional flush
					// must persist the original charge exactly once.
					for flush := 2; flush <= 3; flush++ {
						require.NoError(t, batchUpdate())
						require.NoError(t, db.First(&user, user.Id).Error)
						token = getTokenFromDB(t, token.Id)
						require.NoError(t, db.First(&channel, channel.Id).Error)
						assert.Equal(t, 80, user.Quota, "flush %d: wallet charge", flush)
						assert.Equal(t, 20, user.UsedQuota, "flush %d: user consumption", flush)
						assert.Equal(t, 1, user.RequestCount, "flush %d: request count", flush)
						assert.Equal(t, 80, token.RemainQuota, "flush %d: token balance", flush)
						assert.Equal(t, 20, token.UsedQuota, "flush %d: token consumption", flush)
						assert.Equal(t, int64(20), channel.UsedQuota, "flush %d: channel consumption", flush)
					}
				})
			}
			testQuotaBatchRecovery(t, db)
			testQuotaBatchPartitionRecovery(t, db)
			testQuotaBatchDrainRecovery(t, db)
		})
	}

}

// Wrap a real transaction: Commit reaches the database, but its caller sees a
// failed acknowledgement. This is deliberately different from a rolled-back SQL.
type quotaBatchCommitFault struct {
	gorm.ConnPool
	fail atomic.Bool
}

func (pool *quotaBatchCommitFault) BeginTx(ctx context.Context, options *sql.TxOptions) (gorm.ConnPool, error) {
	beginner, ok := pool.ConnPool.(gorm.TxBeginner)
	if !ok {
		return nil, errors.New("quota batch fixture requires a transactional connection")
	}
	tx, err := beginner.BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return &quotaBatchCommitFaultTx{ConnPool: tx, tx: tx, fail: &pool.fail}, nil
}

type quotaBatchCommitFaultTx struct {
	gorm.ConnPool
	tx   *sql.Tx
	fail *atomic.Bool
}

func (tx *quotaBatchCommitFaultTx) Commit() error {
	if err := tx.tx.Commit(); err != nil {
		return err
	}
	if tx.fail.CompareAndSwap(true, false) {
		return errors.New("injected lost COMMIT acknowledgement")
	}
	return nil
}

func (tx *quotaBatchCommitFaultTx) Rollback() error { return tx.tx.Rollback() }

func testQuotaBatchRecovery(t *testing.T, db *gorm.DB) {
	for _, phase := range []string{"intent_ack", "apply_ack", "restart", "restart_disabled", "invalid_page_fairness", "continuous_enqueue_fairness", "concurrent", "payload_conflict", "deleted", "deleted_token", "missing_identifier", "negative_balance", "credit", "large_usage", "overflow", "zero_delta", "shutdown_failure", "shutdown_retry", "shutdown_retry_ack", "shutdown_cancelled", "shutdown_snapshot_failure"} {
		t.Run(phase, func(t *testing.T) {
			resetBatchUpdateTestState(t)
			common.BatchUpdateEnabled = true
			user := createReserveTestUser(t, 100)
			stores := make([]map[int]int, BatchUpdateTypeCount)
			for i := range stores {
				stores[i] = make(map[int]int)
			}
			stores[BatchUpdateTypeUserQuota][user.Id] = -20
			stores[BatchUpdateTypeUsedQuota][user.Id] = 20
			stores[BatchUpdateTypeRequestCount][user.Id] = 1
			var token Token
			var channel Channel
			switch phase {
			case "deleted_token", "credit":
				token = createReserveTestToken(t, 100)
				require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
				stores[BatchUpdateTypeTokenQuota][token.Id] = -20
				if phase == "credit" {
					channel = Channel{Name: "batch-credit", Key: "unused-upstream-key"}
					require.NoError(t, db.Create(&channel).Error)
					stores[BatchUpdateTypeChannelUsedQuota][channel.Id] = -20
					stores[BatchUpdateTypeTokenQuota][token.Id] = 20
					stores[BatchUpdateTypeUserQuota][user.Id] = 20
					stores[BatchUpdateTypeUsedQuota][user.Id] = -20
					stores[BatchUpdateTypeRequestCount][user.Id] = 0
				}
			case "negative_balance":
				stores[BatchUpdateTypeUserQuota][user.Id] = -150
				stores[BatchUpdateTypeUsedQuota][user.Id] = 150
			case "missing_identifier":
				stores[BatchUpdateTypeChannelUsedQuota][0] = 20
			case "large_usage":
				require.NoError(t, db.Model(&user).Update("used_quota", math.MaxInt-1).Error)
				stores[BatchUpdateTypeUsedQuota][user.Id] = 1
			case "overflow":
				require.NoError(t, db.Model(&user).Update("quota", math.MaxInt).Error)
				stores[BatchUpdateTypeUserQuota][user.Id] = 1
			}
			if phase == "zero_delta" {
				stores[BatchUpdateTypeUserQuota][user.Id] = 0
				stores[BatchUpdateTypeUsedQuota][user.Id] = 0
				stores[BatchUpdateTypeRequestCount][user.Id] = 0
			}
			batches, err := newQuotaBatches(stores)
			require.NoError(t, err)
			require.Len(t, batches, 1)
			batch := batches[0]
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()

			if phase == "shutdown_retry" || phase == "shutdown_retry_ack" || phase == "shutdown_cancelled" || phase == "shutdown_snapshot_failure" {
				interval := common.BatchUpdateInterval
				common.BatchUpdateInterval = 3600
				t.Cleanup(func() { common.BatchUpdateInterval = interval; DB = db })
				ready := make(chan struct{})
				var readyOnce sync.Once
				const startup = "test:final-drain-startup"
				require.NoError(t, db.Callback().Query().After("gorm:query").Register(startup, func(tx *gorm.DB) {
					if tx.Statement.Table == "batch_retry_test_quota_batches" {
						readyOnce.Do(func() { close(ready) })
					}
				}))
				t.Cleanup(func() { require.NoError(t, db.Callback().Query().Remove(startup)) })
				fault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
				wrapped := db.Session(&gorm.Session{Context: ctx, NewDB: true})
				wrapped.ConnPool, wrapped.Statement.ConnPool = fault, fault
				if phase == "shutdown_retry_ack" {
					DB = wrapped
				}
				stop := InitBatchUpdater()
				defer func() { _ = stop(context.Background()) }()
				select {
				case <-ready:
				case <-ctx.Done():
					t.Fatal("background batch initialization did not complete")
				}
				batchUpdateFlushLock.Lock()
				batchUpdateFlushLock.Unlock()
				addNewRecord(BatchUpdateTypeUserQuota, user.Id, -20)
				addNewRecord(BatchUpdateTypeUsedQuota, user.Id, 20)
				addNewRecord(BatchUpdateTypeRequestCount, user.Id, 1)
				if phase == "shutdown_snapshot_failure" {
					addNewRecord(BatchUpdateTypeTokenQuota, 1, math.MinInt)
					require.ErrorContains(t, stop(ctx), "cannot be negated")
					require.NotNil(t, batchUpdateSnapshot)
					require.Empty(t, batchUpdatePending)
					assert.Equal(t, -20, batchUpdateSnapshot[BatchUpdateTypeUserQuota][user.Id])
					require.ErrorContains(t, stop(ctx), "cannot be negated")
					assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
					return
				}
				var fail atomic.Bool
				const failure = "test:final-drain-persist"
				if phase == "shutdown_retry" {
					fail.Store(true)
					require.NoError(t, db.Callback().Create().Before("gorm:create").Register(failure, func(tx *gorm.DB) {
						if tx.Statement.Table == "batch_retry_test_quota_batches" && fail.Load() {
							tx.AddError(errors.New("final persistence unavailable"))
						}
					}))
					t.Cleanup(func() { require.NoError(t, db.Callback().Create().Remove(failure)) })
					require.ErrorContains(t, stop(ctx), "final persistence unavailable")
				} else if phase == "shutdown_retry_ack" {
					fault.fail.Store(true)
					require.ErrorContains(t, stop(ctx), "lost COMMIT")
					assert.False(t, fault.fail.Load())
				} else {
					cancelled, cancel := context.WithCancel(ctx)
					cancel()
					require.ErrorIs(t, stop(cancelled), context.Canceled)
				}
				if phase != "shutdown_cancelled" {
					require.Len(t, batchUpdatePending, 1)
					original := batchUpdatePending[0]
					assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
					fail.Store(false)
					require.NoError(t, stop(ctx))
					var receipt QuotaBatch
					require.NoError(t, db.First(&receipt, "id = ?", original.ID).Error)
					assert.Equal(t, original.PayloadHash, receipt.PayloadHash)
					assert.True(t, receipt.Applied)
				} else {
					require.NoError(t, stop(ctx))
				}
				require.NoError(t, stop(ctx))
				require.NoError(t, db.First(&user, user.Id).Error)
				assert.Equal(t, 80, user.Quota)
				assert.Equal(t, 20, user.UsedQuota)
				assert.Equal(t, 1, user.RequestCount)
				require.Empty(t, batchUpdatePending)
				return
			}
			if phase == "continuous_enqueue_fairness" {
				batch.CreatedAt = 1
				require.NoError(t, persistQuotaBatch(ctx, batch))
				const callback = "test:batch-old-transient-failure"
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
					if tx.Statement.Table == "batch_retry_test_users" {
						tx.AddError(errors.New("injected old batch transient failure"))
					}
				}))
				t.Cleanup(func() { assert.NoError(t, db.Callback().Update().Remove(callback)) })
				require.ErrorContains(t, batchUpdate(), "old batch transient failure")
				require.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
				require.NoError(t, db.Callback().Update().Remove(callback))
				later := createReserveTestUser(t, 100)
				for range 3 {
					addNewRecord(BatchUpdateTypeUserQuota, later.Id, -1)
					require.NoError(t, batchUpdate())
				}
				require.Equal(t, 80, getUserQuotaFromDB(t, user.Id), "new requests must not indefinitely defer an older failed charge")
				require.NoError(t, flushQuotaBatches(ctx, true))
				require.Equal(t, 97, getUserQuotaFromDB(t, later.Id))
				require.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
				return
			}
			if phase == "invalid_page_fairness" {
				invalidIDs := make([]string, quotaBatchSize)
				t.Cleanup(func() {
					assert.NoError(t, db.Where("id IN ?", invalidIDs).Delete(&QuotaBatch{}).Error)
				})
				for i := range quotaBatchSize {
					invalid := batch
					invalid.ID, invalid.CreatedAt, invalid.PayloadHash = fmt.Sprintf("invalid-%02d", i), 1, "invalid"
					invalidIDs[i] = invalid.ID
					require.NoError(t, persistQuotaBatch(ctx, invalid))
				}
				batch.CreatedAt = 2
				require.NoError(t, persistQuotaBatch(ctx, batch))
				require.ErrorContains(t, batchUpdate(), "checksum mismatch")
				require.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
				require.NoError(t, batchUpdate())
				require.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
				var pendingCount int64
				require.NoError(t, db.Model(&QuotaBatch{}).Where("applied = ?", false).Count(&pendingCount).Error)
				assert.Equal(t, int64(quotaBatchSize), pendingCount)
				require.ErrorContains(t, batchUpdate(), "checksum mismatch", "rotation must revisit failures without reapplying the valid charge")
				require.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
				require.ErrorContains(t, flushQuotaBatches(ctx, true), "checksum mismatch", "shutdown must not skip failures behind the background cursor")
				return
			}
			if phase == "intent_ack" || phase == "apply_ack" {
				fault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
				wrapped := db.Session(&gorm.Session{Context: ctx, NewDB: true})
				wrapped.ConnPool, wrapped.Statement.ConnPool = fault, fault
				DB = wrapped
				t.Cleanup(func() { DB = db })
				if phase == "intent_ack" {
					batchUpdatePending = batches
					fault.fail.Store(true)
					require.ErrorContains(t, batchUpdate(), "lost COMMIT")
					var pending []QuotaBatch
					require.NoError(t, db.Where("applied = ?", false).Find(&pending).Error)
					require.Len(t, pending, 1)
					require.Equal(t, batch.ID, pending[0].ID)
					require.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
					require.NoError(t, batchUpdate())
				} else {
					require.NoError(t, persistQuotaBatch(ctx, batch))
					fault.fail.Store(true)
					require.ErrorContains(t, applyQuotaBatch(ctx, batch), "lost COMMIT")
					require.Equal(t, 80, getUserQuotaFromDB(t, user.Id), "the failed ACK followed a real commit")
				}
			} else {
				require.NoError(t, persistQuotaBatch(ctx, batch))
			}
			switch phase {
			case "restart", "restart_disabled":
				// Discard all process-local work; only the persisted intent can
				// explain recovery when the new worker starts without requests.
				batchUpdatePending, batchUpdateSnapshot = nil, nil
				batchUpdateCursor = QuotaBatch{}
				batchUpdateUpper = QuotaBatch{}
				if phase == "restart_disabled" {
					common.BatchUpdateEnabled = false
				}
				oldInterval := common.BatchUpdateInterval
				common.BatchUpdateInterval = 3600
				t.Cleanup(func() { common.BatchUpdateInterval = oldInterval })
				require.NoError(t, InitBatchUpdater()(ctx))
			case "concurrent":
				firstClaimed, secondStarted, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
				releaseFirst := sync.OnceFunc(func() { close(release) })
				defer releaseFirst()
				var attempts atomic.Int32
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:batch-concurrent-before", func(tx *gorm.DB) {
					values, ok := tx.Statement.Dest.(map[string]any)
					if ok && values["applied"] == true && tx.Statement.Table == "batch_retry_test_quota_batches" && attempts.Add(1) == 2 {
						close(secondStarted)
					}
				}))
				require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:batch-concurrent-after", func(tx *gorm.DB) {
					values, ok := tx.Statement.Dest.(map[string]any)
					if ok && values["applied"] == true && tx.Statement.Table == "batch_retry_test_quota_batches" && tx.RowsAffected == 1 {
						close(firstClaimed)
						select {
						case <-release:
						case <-ctx.Done():
							tx.AddError(ctx.Err())
						}
					}
				}))
				t.Cleanup(func() {
					assert.NoError(t, db.Callback().Update().Remove("test:batch-concurrent-before"))
					assert.NoError(t, db.Callback().Update().Remove("test:batch-concurrent-after"))
				})
				results := make(chan error, 2)
				go func() { results <- applyQuotaBatch(ctx, batch) }()
				select {
				case <-firstClaimed:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				go func() { results <- applyQuotaBatch(ctx, batch) }()
				select {
				case <-secondStarted:
				case <-ctx.Done():
					t.Fatal(ctx.Err())
				}
				releaseFirst()
				require.NoError(t, <-results)
				require.NoError(t, <-results)
			case "payload_conflict":
				other := batch
				other.PayloadHash = "different-payload"
				require.ErrorContains(t, persistQuotaBatch(ctx, other), "different payload")
				require.ErrorContains(t, applyQuotaBatch(ctx, other), "different payload")
				require.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
			case "deleted":
				require.NoError(t, db.Delete(&user).Error)
			case "deleted_token":
				require.NoError(t, db.Delete(&token).Error)
			case "overflow":
				require.Error(t, applyQuotaBatch(ctx, batch))
				require.Equal(t, math.MaxInt, getUserQuotaFromDB(t, user.Id))
				var receipt QuotaBatch
				require.NoError(t, db.First(&receipt, "id = ?", batch.ID).Error)
				assert.False(t, receipt.Applied)
				assert.Equal(t, batch.Payload, receipt.Payload, "failed intent must remain recoverable")
				require.NoError(t, db.Delete(&receipt).Error)
				return
			case "shutdown_failure":
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:batch-stop-failure", func(tx *gorm.DB) {
					if tx.Statement.Table == "batch_retry_test_users" {
						tx.AddError(errors.New("injected shutdown write failure"))
					}
				}))
				oldInterval := common.BatchUpdateInterval
				common.BatchUpdateInterval = 3600
				t.Cleanup(func() {
					common.BatchUpdateInterval = oldInterval
					assert.NoError(t, db.Callback().Update().Remove("test:batch-stop-failure"))
				})
				require.ErrorContains(t, InitBatchUpdater()(ctx), "shutdown write failure")
				require.NoError(t, db.Callback().Update().Remove("test:batch-stop-failure"))
			}
			for range 2 {
				require.NoError(t, applyQuotaBatch(ctx, batch))
			}
			var receipt QuotaBatch
			require.NoError(t, db.First(&receipt, "id = ?", batch.ID).Error)
			assert.True(t, receipt.Applied)
			assert.Empty(t, receipt.Payload, "retain a compact receipt, not delivered payloads")
			assert.Equal(t, batch.PayloadHash, receipt.PayloadHash)
			if phase == "deleted" {
				assert.JSONEq(t, fmt.Sprintf(`["user:%d"]`, user.Id), receipt.Skipped)
			} else {
				require.NoError(t, db.First(&user, user.Id).Error)
				switch phase {
				case "zero_delta":
					assert.Equal(t, 100, user.Quota)
					assert.Zero(t, user.UsedQuota)
					assert.Zero(t, user.RequestCount)
				case "negative_balance":
					assert.Equal(t, -50, user.Quota, "settlement may overdraw a wallet")
					assert.Equal(t, 150, user.UsedQuota)
					assert.Equal(t, 1, user.RequestCount)
				case "large_usage":
					assert.Equal(t, 80, user.Quota)
					assert.Equal(t, math.MaxInt, user.UsedQuota, "lifetime usage is not limited to wallet conversion bounds")
					assert.Equal(t, 1, user.RequestCount)
				case "credit":
					assert.Equal(t, 120, user.Quota)
					assert.Equal(t, -20, user.UsedQuota)
					assert.Zero(t, user.RequestCount)
					token = getTokenFromDB(t, token.Id)
					assert.Equal(t, 120, token.RemainQuota)
					assert.Equal(t, -20, token.UsedQuota)
					require.NoError(t, db.First(&channel, channel.Id).Error)
					assert.EqualValues(t, -20, channel.UsedQuota)
				default:
					assert.Equal(t, 80, user.Quota)
					assert.Equal(t, 20, user.UsedQuota)
					assert.Equal(t, 1, user.RequestCount)
				}
				if phase == "deleted_token" {
					assert.JSONEq(t, fmt.Sprintf(`["token:%d"]`, token.Id), receipt.Skipped)
					require.NoError(t, db.Unscoped().First(&token, token.Id).Error)
					assert.Equal(t, 100, token.RemainQuota)
					assert.Zero(t, token.UsedQuota)
				} else if phase == "missing_identifier" {
					assert.JSONEq(t, `["channel:0"]`, receipt.Skipped)
				}
			}
		})
	}
}

func testQuotaBatchPartitionRecovery(t *testing.T, db *gorm.DB) {
	t.Run("partition_restart", func(t *testing.T) {
		resetBatchUpdateTestState(t)
		common.BatchUpdateEnabled = true
		users := make([]User, quotaBatchSize+1)
		for i := range users {
			balance := 100
			if i == quotaBatchSize {
				balance = 1000
			}
			users[i] = createReserveTestUser(t, balance)
			addNewRecord(BatchUpdateTypeUserQuota, users[i].Id, -20)
			UpdateUserUsedQuotaAndRequestCount(users[i].Id, 20)
		}
		require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:batch-partition", func(tx *gorm.DB) {
			values, ok := tx.Statement.Dest.(map[string]any)
			if ok && tx.Statement.Table == "batch_retry_test_users" && values["quota"] == int64(980) {
				tx.AddError(errors.New("injected second batch failure"))
			}
		}))
		t.Cleanup(func() { assert.NoError(t, db.Callback().Update().Remove("test:batch-partition")) })
		require.ErrorContains(t, batchUpdate(), "second batch failure")
		for i := range users {
			var got User
			require.NoError(t, db.First(&got, users[i].Id).Error)
			if i == quotaBatchSize {
				assert.Equal(t, 1000, got.Quota)
				assert.Zero(t, got.UsedQuota)
				assert.Zero(t, got.RequestCount)
			} else {
				assert.Equal(t, 80, got.Quota)
				assert.Equal(t, 20, got.UsedQuota)
				assert.Equal(t, 1, got.RequestCount)
			}
		}
		var pending []QuotaBatch
		require.NoError(t, db.Where("applied = ?", false).Find(&pending).Error)
		require.Len(t, pending, 1)
		batchUpdateSnapshot, batchUpdatePending = nil, nil
		require.NoError(t, db.Callback().Update().Remove("test:batch-partition"))
		for range 2 {
			require.NoError(t, batchUpdate())
		}
		for i := range users {
			var got User
			require.NoError(t, db.First(&got, users[i].Id).Error)
			want := 80
			if i == quotaBatchSize {
				want = 980
			}
			assert.Equal(t, want, got.Quota)
			assert.Equal(t, 20, got.UsedQuota)
			assert.Equal(t, 1, got.RequestCount)
		}
	})
}

func testQuotaBatchDrainRecovery(t *testing.T, db *gorm.DB) {
	for _, queued := range []bool{false, true} {
		name := "shutdown_persist_all_pending"
		if queued {
			name = "shutdown_persist_later_queue"
		}
		t.Run(name, func(t *testing.T) {
			resetBatchUpdateTestState(t)
			user := createReserveTestUser(t, 1000)
			stores := make([]map[int]int, BatchUpdateTypeCount)
			stores[BatchUpdateTypeUserQuota] = map[int]int{user.Id: -1}
			batches, err := newQuotaBatches(stores)
			require.NoError(t, err)
			require.Len(t, batches, 1)
			count := quotaBatchSize + 1
			var later User
			if queued {
				count = 1
				later = createReserveTestUser(t, 100)
				addNewRecord(BatchUpdateTypeUserQuota, later.Id, -7)
			}
			for range count {
				batch := batches[0]
				batch.ID = common.GetUUID()
				batchUpdatePending = append(batchUpdatePending, batch)
			}
			const callback = "test:batch-drain-apply-failure"
			require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
				if tx.Statement.Table == "batch_retry_test_users" {
					tx.AddError(errors.New("injected drain apply failure"))
				}
			}))
			t.Cleanup(func() { assert.NoError(t, db.Callback().Update().Remove(callback)) })
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			require.ErrorContains(t, flushQuotaBatches(ctx, true), "drain apply failure")
			require.Empty(t, batchUpdatePending, "graceful exit must persist every pending intent before applying any")
			require.Nil(t, batchUpdateSnapshot)
			for _, store := range batchUpdateStores {
				require.Empty(t, store, "later queued deltas must also survive an apply failure at exit")
			}
			wantPending := count
			if queued {
				wantPending++
			}
			var durable int64
			require.NoError(t, db.Model(&QuotaBatch{}).Where("applied = ?", false).Count(&durable).Error)
			require.EqualValues(t, wantPending, durable)
			// Simulate restart: the database alone must explain every recovery.
			batchUpdatePending, batchUpdateSnapshot = nil, nil
			batchUpdateCursor, batchUpdateUpper = QuotaBatch{}, QuotaBatch{}
			require.NoError(t, db.Callback().Update().Remove(callback))
			for range 2 {
				require.NoError(t, flushQuotaBatches(ctx, true))
			}
			require.Equal(t, 1000-count, getUserQuotaFromDB(t, user.Id))
			if queued {
				require.Equal(t, 93, getUserQuotaFromDB(t, later.Id))
			}
		})
	}
}

func TestBatchUpdateAccumulatorSaturatesOverflow(t *testing.T) {
	resetBatchUpdateTestState(t)

	addNewRecord(BatchUpdateTypeUserQuota, 1, math.MaxInt)
	addNewRecord(BatchUpdateTypeUserQuota, 1, 1)
	batchUpdateLocks[BatchUpdateTypeUserQuota].Lock()
	assert.Equal(t, math.MaxInt, batchUpdateStores[BatchUpdateTypeUserQuota][1])
	batchUpdateLocks[BatchUpdateTypeUserQuota].Unlock()

	batchUpdateLocks[BatchUpdateTypeUserQuota].Lock()
	batchUpdateStores[BatchUpdateTypeUserQuota] = make(map[int]int)
	batchUpdateLocks[BatchUpdateTypeUserQuota].Unlock()
	addNewRecord(BatchUpdateTypeUserQuota, 1, math.MinInt)
	addNewRecord(BatchUpdateTypeUserQuota, 1, -1)
	batchUpdateLocks[BatchUpdateTypeUserQuota].Lock()
	assert.Equal(t, math.MinInt, batchUpdateStores[BatchUpdateTypeUserQuota][1])
	batchUpdateLocks[BatchUpdateTypeUserQuota].Unlock()
}

func TestReserveFallsBackToDatabaseWhenRedisIsUnavailable(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	server := useUserCacheMiniRedis(t)

	user := createReserveTestUser(t, 20)
	require.NoError(t, populateUserCache(user))
	server.Close()

	// Redis 故障时降级为数据库条件更新：服务保持可用且不会超扣。
	reserved, err := TryReserveUserQuota(user.Id, 5)
	require.NoError(t, err)
	assert.True(t, reserved)
	assert.Equal(t, 15, getUserQuotaFromDB(t, user.Id))

	reserved, err = TryReserveUserQuota(user.Id, 16)
	require.NoError(t, err)
	assert.False(t, reserved)
	assert.Equal(t, 15, getUserQuotaFromDB(t, user.Id))
}

func TestSynchronousReserveCompensatesCacheWhenPersistenceFails(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	useUserCacheMiniRedis(t)

	user := createReserveTestUser(t, 10)
	require.NoError(t, populateUserCache(user))
	require.NoError(t, DB.Delete(&user).Error)

	reserved, err := TryReserveUserQuota(user.Id, 6)
	assert.False(t, reserved)
	assert.NoError(t, err, "a missing row cannot satisfy conditional admission")
	cached, cacheErr := cacheGetUserBase(user.Id)
	require.NoError(t, cacheErr)
	assert.Equal(t, 10, cached.Quota)

	token := createReserveTestToken(t, 12)
	_, err = GetTokenByKey(token.Key, true)
	require.NoError(t, err)
	require.NoError(t, DB.Delete(&token).Error)
	reserved, err = TryReserveTokenQuota(token.Id, token.Key, 7, false)
	assert.False(t, reserved)
	assert.NoError(t, err, "a missing row cannot satisfy conditional admission")
	cachedToken, cacheErr := cacheGetTokenByKey(token.Key)
	require.NoError(t, cacheErr)
	assert.Equal(t, 12, cachedToken.RemainQuota)
	assert.Zero(t, cachedToken.UsedQuota)
}

func TestTokenCacheInitPreservesLiveQuotaAndFenceBlocksStaleSnapshot(t *testing.T) {
	truncateTables(t)
	resetBatchUpdateTestState(t)
	server := useUserCacheMiniRedis(t)

	token := createReserveTestToken(t, 100)
	loaded, err := GetTokenByKey(token.Key, true)
	require.NoError(t, err)
	stale := *loaded

	result, err := cacheApplyTokenQuotaDelta(token.Id, token.Key, -70)
	require.NoError(t, err)
	require.Equal(t, cacheQuotaOK, result)

	// 已存在的哈希只刷新 TTL：数据库快照不得覆盖已被原子预扣的余额。
	code, err := cacheInitToken(stale)
	require.NoError(t, err)
	assert.Equal(t, 2, code)
	cached, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 30, cached.RemainQuota)

	// 变更期间：fence 删除缓存并拦截并发读者手中的过期快照。
	require.NoError(t, invalidateTokenCacheForMutation(token.Key))
	code, err = cacheInitToken(stale)
	require.NoError(t, err)
	assert.Zero(t, code, "the pre-mutation snapshot must not be published while fenced")
	_, err = cacheGetTokenByKey(token.Key)
	assert.Error(t, err)

	// fence 过期后可重新从数据库水合。
	server.FastForward(time.Duration(tokenCacheFenceSeconds+1) * time.Second)
	fresh, err := GetTokenByKey(token.Key, false)
	require.NoError(t, err)
	assert.Equal(t, 100, fresh.RemainQuota)
	cached, err = cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 100, cached.RemainQuota)
}

func TestSatelliteAccountLedgerAdmission(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "satellite")
	synctest.Test(t, func(t *testing.T) {
		front, err := enterLedgerAccount(t.Context(), 7, true)
		require.NoError(t, err)
		shortAdmission, stop := context.WithCancel(t.Context())
		blocked := make(chan error, 1)
		go func() {
			_, err := enterLedgerAccount(shortAdmission, 7, true)
			blocked <- err
		}()
		synctest.Wait()
		require.True(t, LedgerAdmissionQueued(7))
		require.False(t, LedgerAdmissionQueued(8))
		stop()
		require.ErrorIs(t, <-blocked, context.Canceled)
		require.False(t, LedgerAdmissionQueued(7))
		terminal, err := enterLedgerAccount(t.Context(), 7, false)
		require.NoError(t, err, "new requests must leave room for an existing charge")
		terminal()
		front()
		a, err := enterLedgerAccount(t.Context(), 7, false)
		require.NoError(t, err)
		b, err := enterLedgerAccount(t.Context(), 7, false)
		require.NoError(t, err)
		defer b()
		err = snapshotTransaction(t.Context(), 7, true, func(*gorm.DB) error {
			t.Fatal("reconciliation must wait outside SQL while both account slots are occupied")
			return nil
		})
		require.ErrorIs(t, err, errLedgerSyncDeferred)
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		waiters := make(chan error, 3)
		go func() {
			_, err := ReserveRequestSettlement(ctx, RequestReservation{RequestID: "waiting", Funding: "wallet", UserID: 7, StartedAt: 1, Target: 1})
			waiters <- err
		}()
		go func() {
			_, err := StageDailyQuotaOperation(ctx, "waiting", 7, time.Now().Unix(), "observe", 1)
			waiters <- err
		}()
		go func() {
			_, err := ApplyUserRequestSettlement(ctx, "waiting", 7)
			waiters <- err
		}()
		synctest.Wait()
		require.Empty(t, waiters, "all three operations wait outside the SQL pool")
		other, err := enterLedgerAccount(t.Context(), 8, false)
		require.NoError(t, err)
		other()
		// Timing out cannot grant an extra SQL connection. Keep other
		// accounts independent even beyond the old 2.3 second fallback.
		short, release := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer release()
		fast, err := enterLedgerAccount(short, 7, false)
		require.ErrorIs(t, err, context.DeadlineExceeded)
		require.Nil(t, fast)
		admission := DailyQuotaOperation{UserID: 7, RequestID: "waiting-new", StartedAt: time.Now().Unix(), Action: "reserve", Revision: 1, Amount: 1}
		require.ErrorIs(t, AdmitDailyQuota(t.Context(), admission, true, 0), ErrAccountAdmissionBusy)
		synctest.Wait()
		require.Empty(t, waiters)
		other, err = enterLedgerAccount(t.Context(), 8, false)
		require.NoError(t, err)
		other()
		cancel()
		for range 3 {
			require.ErrorIs(t, <-waiters, context.Canceled)
		}
		a()
		next, err := enterLedgerAccount(t.Context(), 7, false)
		require.NoError(t, err)
		next()
	})
}

func TestLedgerWaitBeforeParsing(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "satellite")
	synctest.Test(t, func(t *testing.T) {
		front, err := enterLedgerAccount(t.Context(), 7, true)
		require.NoError(t, err)
		wait, stop := context.WithCancel(t.Context())
		defer stop()
		holding := make(chan func(), 3)
		for range 3 {
			go func() {
				release, _ := enterLedgerAccount(wait, 7, true)
				holding <- release
			}()
		}
		synctest.Wait()
		otherWait, err := WaitForLedgerCapacity(t.Context(), 8)
		require.NoError(t, err)
		assert.Zero(t, otherWait, "another account must not join this queue")
		cancelled, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = WaitForLedgerCapacity(cancelled, 7)
		require.ErrorIs(t, err, context.Canceled)
		results := make(chan error, 2)
		for range 2 {
			go func() {
				_, err := WaitForLedgerCapacity(t.Context(), 7)
				results <- err
			}()
		}
		synctest.Wait()
		require.Empty(t, results)
		_, err = enterLedgerAccount(cancelled, 7, true)
		require.ErrorIs(t, err, context.Canceled)
		synctest.Wait()
		require.Empty(t, results, "a cancelled waiter did not create ledger capacity")
		front()
		synctest.Wait()
		require.Len(t, results, 1, "one admission completion only allows one more body to be decoded")
		require.NoError(t, <-results)
		require.ErrorIs(t, <-results, ErrAccountAdmissionBusy)
		// A request that spent its budget before parsing must not wait again.
		op := DailyQuotaOperation{UserID: 7, RequestID: "early", StartedAt: time.Now().Unix(), Action: "reserve", Revision: 1, Amount: 1}
		require.ErrorIs(t, AdmitDailyQuota(t.Context(), op, true, ledgerAdmissionTimeout), ErrAccountAdmissionBusy)
		stop()
		synctest.Wait()
		for range 3 {
			if leave := <-holding; leave != nil {
				leave()
			}
		}
		elapsed, err := WaitForLedgerCapacity(t.Context(), 7)
		require.NoError(t, err)
		assert.Zero(t, elapsed, "stale pressure must not outlive the queue")
	})
}

func TestRequestSettlementDatabaseMatrix(t *testing.T) {
	previousDB, previousLog := DB, LOG_DB
	previousMainType, previousLogType := common.MainDatabaseType(), common.LogDatabaseType()
	previousRedis, previousExport := common.RedisEnabled, common.DataExportEnabled
	previousStoreReady := requestSettlementStoreReady.Load()
	common.RedisEnabled, common.DataExportEnabled = false, false
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Cleanup(func() {
		DB, LOG_DB = previousDB, previousLog
		common.SetDatabaseTypes(previousMainType, previousLogType)
		common.RedisEnabled, common.DataExportEnabled = previousRedis, previousExport
		requestSettlementStoreReady.Store(previousStoreReady)
		initCol()
	})
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var driver gorm.Dialector
			switch dialect {
			case "sqlite":
				driver = sqlite.Open(filepath.Join(t.TempDir(), "request.db") + "?_pragma=busy_timeout(5000)")
			case "mysql":
				require.NotEmpty(t, os.Getenv("TEST_MYSQL_DSN"))
				driver = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
			case "postgres":
				require.NotEmpty(t, os.Getenv("TEST_POSTGRES_DSN"))
				driver = postgres.Open(os.Getenv("TEST_POSTGRES_DSN"))
			}
			db, err := gorm.Open(driver, &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(4)
			if dialect == "sqlite" {
				sqlDB.SetMaxOpenConns(1)
			}
			var logDriver gorm.Dialector
			switch dialect {
			case "sqlite":
				logDriver = sqlite.Open(filepath.Join(t.TempDir(), "request-logs.db") + "?_pragma=busy_timeout(5000)")
			case "mysql":
				require.NotEmpty(t, os.Getenv("TEST_MYSQL_LOG_DSN"))
				logDriver = mysql.Open(os.Getenv("TEST_MYSQL_LOG_DSN"))
			case "postgres":
				require.NotEmpty(t, os.Getenv("TEST_POSTGRES_LOG_DSN"))
				logDriver = postgres.Open(os.Getenv("TEST_POSTGRES_LOG_DSN"))
			}
			separateLogs, err := gorm.Open(logDriver, &gorm.Config{})
			require.NoError(t, err)
			logSQL, err := separateLogs.DB()
			require.NoError(t, err)
			logSQL.SetMaxOpenConns(1)
			t.Cleanup(func() { assert.NoError(t, logSQL.Close()) })
			require.NoError(t, separateLogs.AutoMigrate(&Log{}, &SatelliteLogReceipt{}, &SatelliteLogOutbox{}))
			DB, LOG_DB = db, db
			common.SetDatabaseTypes(common.DatabaseType(dialect), common.DatabaseType(dialect))
			initCol()
			t.Cleanup(func() { assert.NoError(t, sqlDB.Close()) })
			tables := []any{&RequestSettlement{}, &SatelliteLogReceipt{}, &SatelliteLogOutbox{}, &SatelliteAccountingState{}, &SubscriptionPreConsumeRecord{}, &UserSubscription{}, &SubscriptionPlan{}, &User{}, &Token{}, &Channel{}, &Log{}, &UserDailyQuota{}, &DailyQuotaNodeUsage{}, &DailyQuotaChannelUsage{}, &DailyQuotaRequest{}, &DailyQuotaOutbox{}, &DailyQuotaHistoryState{}, &RequestRealtimeReceipt{}}
			require.NoError(t, db.Migrator().DropTable(tables...))
			require.NoError(t, db.AutoMigrate(tables[1:len(tables)-1]...))
			legacy := createReserveTestUser(t, 123)
			legacyToken := createReserveTestToken(t, 456)
			require.False(t, db.Migrator().HasTable(&RequestSettlement{}))
			require.NoError(t, InitRequestSettlementStore())
			assertRequestSettlementIndexes(t, db)
			recorder := &migrationSQLRecorder{}
			DB = db.Session(&gorm.Session{Logger: recorder})
			require.NoError(t, InitRequestSettlementStore())
			require.Empty(t, recorder.schemaMutations(), "repeated upgrade must not change columns or indexes")
			DB = db
			require.Equal(t, 123, getUserQuotaFromDB(t, legacy.Id))
			require.Equal(t, 456, getTokenFromDB(t, legacyToken.Id).RemainQuota)
			require.Error(t, db.Create(&Token{Key: legacyToken.Key, UserId: legacy.Id}).Error)
			require.True(t, db.Migrator().HasIndex(&RequestSettlement{}, "idx_request_settlement_pending"))
			// Model the pre-index schema independently of the older LogPayload
			// upgrade below. Equal grant/state pairs must remain legal records.
			indexRows := []RequestSettlement{
				{RequestID: "legacy-index-a", UserID: legacy.Id, TokenID: legacyToken.Id, SubscriptionID: 7, Funding: "subscription", State: "reserved", ReservedQuota: 3, Payload: "legacy-financial-bytes", PayloadHash: "legacy-hash", LogPayload: "legacy-diagnostic"},
				{RequestID: "legacy-index-b", UserID: legacy.Id, TokenID: legacyToken.Id, SubscriptionID: 7, Funding: "subscription", State: "reserved", ReservedQuota: 5},
			}
			require.NoError(t, db.Create(&indexRows).Error)
			require.NoError(t, db.Migrator().DropIndex(&RequestSettlement{}, "idx_request_settlement_subscription_state"))
			require.False(t, db.Migrator().HasIndex(&RequestSettlement{}, "idx_request_settlement_subscription_state"))
			require.NoError(t, InitRequestSettlementStore())
			assertRequestSettlementIndexes(t, db)
			var preserved []RequestSettlement
			require.NoError(t, db.Where("request_id IN ?", []string{"legacy-index-a", "legacy-index-b"}).Order("request_id").Find(&preserved).Error)
			assert.Equal(t, indexRows, preserved, "adding the lookup index must preserve every existing financial field")
			duplicate := indexRows[0]
			require.Error(t, db.Create(&duplicate).Error, "request identity uniqueness must survive index migration")
			recorder.reset()
			DB = db.Session(&gorm.Session{Logger: recorder})
			require.NoError(t, InitRequestSettlementStore())
			require.Empty(t, recorder.schemaMutations(), "repeated index upgrade must be stable")
			DB = db
			assertRequestSettlementIndexes(t, db)
			preserved = nil
			require.NoError(t, db.Where("request_id IN ?", []string{"legacy-index-a", "legacy-index-b"}).Order("request_id").Find(&preserved).Error)
			assert.Equal(t, indexRows, preserved)
			// Upgrade the already-deployed draft schema too, preserving its pending payload.
			legacyIntent := RequestSettlement{RequestID: "legacy-intent", UserID: legacy.Id, TokenID: legacyToken.Id, Funding: "wallet", State: "reserved", Payload: "", PayloadHash: "", ReservedQuota: 10}
			require.NoError(t, db.Create(&legacyIntent).Error)
			require.NoError(t, db.Migrator().DropColumn(&RequestSettlement{}, "LogPayload"))
			require.NoError(t, InitRequestSettlementStore())
			var upgraded RequestSettlement
			require.NoError(t, db.First(&upgraded, "request_id = ?", legacyIntent.RequestID).Error)
			assert.Equal(t, legacyIntent.RequestID, upgraded.RequestID)
			assert.Equal(t, 10, upgraded.ReservedQuota)
			assert.Equal(t, "reserved", upgraded.State)
			assert.Empty(t, upgraded.LogPayload)
			recorder.reset()
			DB = db.Session(&gorm.Session{Logger: recorder})
			require.NoError(t, InitRequestSettlementStore())
			require.Empty(t, recorder.schemaMutations())
			DB = db
			require.NoError(t, db.Migrator().DropTable(&RequestSettlement{}))
			require.NoError(t, InitRequestSettlementStore())
			recorder.reset()
			DB = db.Session(&gorm.Session{Logger: recorder})
			require.NoError(t, InitRequestSettlementStore())
			require.Empty(t, recorder.schemaMutations(), "repeated fresh migration must be stable")
			DB = db
			assertRequestSettlementIndexes(t, db)
			// Migration rehearsal drops/recreates the same table in this process.
			// Discard driver statement caches made against the previous shape.
			sqlDB.SetMaxIdleConns(0)
			sqlDB.SetMaxIdleConns(2)
			query := "SELECT version()"
			if dialect == "sqlite" {
				query = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(query).Scan(&version).Error)
			t.Logf("database version: %s", version)
			if dialect == "mysql" {
				var isolation string
				require.NoError(t, db.Raw("SELECT @@tx_isolation").Scan(&isolation).Error)
				require.Equal(t, "REPEATABLE-READ", strings.ToUpper(isolation), "daily snapshot regressions require real MySQL repeatable read")
				t.Logf("database transaction isolation: %s", isolation)
			}
			for _, scenario := range []string{"wallet", "subscription", "free_allowance", "reserve_ack", "intent_ack", "apply_ack", "token_failure", "funding_failure", "log_failure", "log_ack", "concurrent", "payload_conflict", "refund", "satellite", "dual_log_failure", "dual_log_ack", "dual_primary_ack", "dual_satellite", "zero_reservation", "subscription_retention", "subscription_reset", "free_reset", "daily_quota", "daily_failure", "free_deleted", "metadata_large", "metadata_invalid"} {
				t.Run(scenario, func(t *testing.T) {
					DB, LOG_DB = db, db
					if strings.HasPrefix(scenario, "dual_") {
						LOG_DB = separateLogs
					}
					logStore := LOG_DB
					t.Cleanup(func() { DB, LOG_DB = db, db })
					t.Setenv("SATELLITE_ROLE", "primary")
					if scenario == "satellite" || scenario == "dual_satellite" {
						t.Setenv("SATELLITE_ROLE", "satellite")
						t.Setenv("SATELLITE_NODE_ID", "request-test-"+scenario)
					}
					user := createReserveTestUser(t, 100)
					token := createReserveTestToken(t, 100)
					require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
					channel := Channel{Name: "request-test", Key: "unused-test-key"}
					require.NoError(t, db.Create(&channel).Error)
					funding := "wallet"
					var sub UserSubscription
					if scenario == "subscription" || strings.HasPrefix(scenario, "free_") || strings.HasPrefix(scenario, "subscription_") {
						funding = "subscription"
						free := strings.HasPrefix(scenario, "free_")
						if free {
							funding = "free_allowance"
						}
						plan := SubscriptionPlan{Title: "request-test", TotalAmount: 100, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "test-*"}
						if free {
							plan.TotalAmount = 12
						}
						require.NoError(t, db.Create(&plan).Error)
						sub = UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: plan.TotalAmount, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: free, ApplicableModels: "test-*", AllowWalletOverflow: true}
						require.NoError(t, db.Create(&sub).Error)
					}
					id := "request-" + common.GetUUID()
					spec := RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: funding, ModelName: "test-model", StartedAt: common.GetTimestamp(), Target: 10, RequireQuota: true}
					if scenario == "zero_reservation" {
						spec.Target = 0
					}
					fault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
					wrapped := db.Session(&gorm.Session{Context: t.Context(), NewDB: true})
					wrapped.ConnPool, wrapped.Statement.ConnPool = fault, fault
					if scenario == "reserve_ack" {
						DB = wrapped
						fault.fail.Store(true)
						_, err := ReserveRequestSettlement(t.Context(), spec)
						require.ErrorContains(t, err, "lost COMMIT")
						DB = db
					}
					reserved, err := ReserveRequestSettlement(t.Context(), spec)
					require.NoError(t, err)
					require.Equal(t, spec.Target, reserved.ReservedQuota)
					require.Equal(t, 100-spec.Target, getTokenFromDB(t, token.Id).RemainQuota)
					if scenario == "free_deleted" {
						require.NoError(t, db.Delete(&user).Error)
						require.NoError(t, db.Delete(&token).Error)
						next := spec
						next.RequestID += "-new"
						_, err := ReserveRequestSettlement(t.Context(), next)
						require.ErrorIs(t, err, gorm.ErrRecordNotFound, "a deleted owner cannot reserve new work")
					}
					payload := RequestSettlementPayload{Version: 1, Actual: 20, ChannelID: channel.Id, CountUsage: true, Log: &Log{UserId: user.Id, TokenId: token.Id, ChannelId: channel.Id, RequestId: id, CreatedAt: common.GetTimestamp(), Type: LogTypeConsume, ModelName: "test-model", Quota: 20, Other: "{}"}}
					if strings.HasPrefix(scenario, "metadata_") {
						other := NewLogOther()
						other.SetPublic("billing_source", "wallet")
						other.SetPublic("cache_tokens", 7)
						other.SetPublic("billing_tokens", map[string]float64{"input": 15, "output": 5})
						other.SetAdmin("cost", map[string]any{"cost_quota": 3, "revenue_quota": 20, "profit_quota": 17, "estimated": true})
						var content []*common.Message
						if scenario == "metadata_large" {
							other.SetAdmin("diagnostic", strings.Repeat("x", 2<<20))
							content = []*common.Message{common.NewMessage(strings.Repeat("诊断", 1000))}
						} else {
							other.SetAdmin("diagnostic", func() {})
						}
						ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
						ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
						ctx.Set(common.RequestIdKey, id)
						ctx.Set("username", user.Username)
						payload.Log = BuildConsumeLog(ctx, user.Id, RecordConsumeLogParams{Quota: 20, PromptTokens: 15, CompletionTokens: 5, ChannelId: channel.Id, TokenId: token.Id, ModelName: "test-model", Other: other, Content: content}, false)
					}
					if strings.HasPrefix(scenario, "daily_") {
						_, err := StageDailyQuotaOperation(t.Context(), id, user.Id, spec.StartedAt, "reserve", 10)
						require.NoError(t, err)
						payload.DailyQuota = true
					}
					if scenario == "refund" {
						payload = RequestSettlementPayload{Version: 1, Refund: true}
					}
					if scenario == "subscription_retention" {
						require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).UpdateColumn("updated_at", common.GetTimestamp()-10*86400).Error)
						_, err := CleanupSubscriptionPreConsumeRecords(7 * 86400)
						require.NoError(t, err)
						var retained int64
						require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).Count(&retained).Error)
						require.EqualValues(t, 1, retained)
					}
					if scenario == "subscription_reset" || scenario == "free_reset" {
						require.NoError(t, db.Model(&sub).Updates(map[string]any{"amount_used": 3, "reset_generation": 1}).Error)
					}
					if scenario == "intent_ack" {
						DB = wrapped
						fault.fail.Store(true)
						require.ErrorContains(t, StageRequestSettlement(t.Context(), id, payload), "lost COMMIT")
						DB = db
					}
					require.NoError(t, StageRequestSettlement(t.Context(), id, payload))
					if scenario == "satellite" || scenario == "dual_satellite" {
						_, err = ApplyUserRequestSettlement(t.Context(), id, user.Id+1)
						require.ErrorIs(t, err, ErrRequestSettlementConflict)
						var pending RequestSettlement
						require.NoError(t, db.First(&pending, "request_id = ?", id).Error)
						require.Equal(t, "pending", pending.State)
						_, err = ApplyUserRequestSettlement(t.Context(), id, user.Id)
						require.NoError(t, err)
					}
					if scenario == "payload_conflict" {
						wrong := payload
						wrong.Actual, wrong.Log = 21, nil
						require.ErrorIs(t, StageRequestSettlement(t.Context(), id, wrong), ErrRequestSettlementConflict)
					}
					if scenario == "token_failure" || scenario == "funding_failure" {
						table := "tokens"
						if scenario == "funding_failure" {
							table = "users"
						}
						const callback = "test:request-accounting-failure"
						require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
							if tx.Statement.Table == table {
								tx.AddError(errors.New("injected request accounting failure"))
							}
						}))
						_, err = ApplyRequestSettlement(t.Context(), id)
						require.ErrorContains(t, err, "injected request accounting failure")
						require.NoError(t, db.Callback().Update().Remove(callback))
						require.Equal(t, 90, getUserQuotaFromDB(t, user.Id), "all terminal financial changes roll back")
						require.Equal(t, 90, getTokenFromDB(t, token.Id).RemainQuota)
						var pending RequestSettlement
						require.NoError(t, db.First(&pending, "request_id = ?", id).Error)
						require.Equal(t, "pending", pending.State)
					}
					if scenario == "apply_ack" {
						DB = wrapped
						fault.fail.Store(true)
						_, err = ApplyRequestSettlement(t.Context(), id)
						require.ErrorContains(t, err, "lost COMMIT")
						DB = db
					}
					if scenario == "daily_failure" {
						const callback = "test:daily-settlement-failure"
						require.NoError(t, db.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
							if tx.Statement.Table == "daily_quota_outboxes" {
								tx.AddError(errors.New("injected daily quota failure"))
							}
						}))
						_, err := ApplyRequestSettlement(t.Context(), id)
						require.ErrorContains(t, err, "injected daily quota failure")
						require.NoError(t, db.Callback().Create().Remove(callback))
						require.Equal(t, 90, getUserQuotaFromDB(t, user.Id))
						require.Equal(t, 90, getTokenFromDB(t, token.Id).RemainQuota)
					}
					if scenario == "concurrent" {
						results := make(chan error, 2)
						for range 2 {
							go func() { _, err := ApplyRequestSettlement(t.Context(), id); results <- err }()
						}
						for range 2 {
							require.NoError(t, <-results)
						}
					}
					// A new session knows only the persisted request identity, not
					// any in-memory fundingSettled flag or original delta.
					for range 2 {
						_, err = ApplyRequestSettlement(t.Context(), id)
						require.NoError(t, err)
					}
					if scenario == "log_failure" || scenario == "dual_log_failure" {
						const callback = "test:request-log-failure"
						require.NoError(t, logStore.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
							if tx.Statement.Table == "logs" {
								tx.AddError(errors.New("injected request log failure"))
							}
						}))
						require.ErrorContains(t, DeliverRequestSettlementLog(t.Context(), id), "injected request log failure")
						require.NoError(t, logStore.Callback().Create().Remove(callback))
					}
					if scenario == "log_ack" || scenario == "dual_log_ack" {
						logFault := &quotaBatchCommitFault{ConnPool: logStore.ConnPool}
						logWrapped := logStore.Session(&gorm.Session{Context: t.Context(), NewDB: true})
						logWrapped.ConnPool, logWrapped.Statement.ConnPool = logFault, logFault
						LOG_DB = logWrapped
						logFault.fail.Store(true)
						require.ErrorContains(t, DeliverRequestSettlementLog(t.Context(), id), "lost COMMIT")
						LOG_DB = logStore
					}
					if scenario == "dual_primary_ack" {
						DB = wrapped
						fault.fail.Store(true)
						require.ErrorContains(t, DeliverRequestSettlementLog(t.Context(), id), "lost COMMIT")
						DB = db
					}
					for range 2 {
						require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
					}
					var current User
					require.NoError(t, db.Unscoped().First(&current, user.Id).Error)
					var currentToken Token
					require.NoError(t, db.Unscoped().First(&currentToken, token.Id).Error)
					if scenario == "free_deleted" {
						assert.True(t, current.DeletedAt.Valid, "terminal accounting must not restore a deleted user")
						assert.True(t, currentToken.DeletedAt.Valid, "terminal accounting must not restore a deleted token")
					}
					require.NoError(t, db.First(&channel, channel.Id).Error)
					wantWallet, wantLogs, wantCount := 80, int64(1), 1
					if funding == "subscription" {
						wantWallet = 100
					}
					if funding == "free_allowance" {
						wantWallet = 92
					}
					if scenario == "free_reset" {
						wantWallet = 90
					}
					if scenario == "refund" {
						wantWallet, wantLogs, wantCount = 100, 0, 0
					}
					assert.Equal(t, wantWallet, current.Quota)
					assert.Equal(t, payload.Actual, current.UsedQuota)
					assert.Equal(t, wantCount, current.RequestCount)
					assert.Equal(t, 100-payload.Actual, currentToken.RemainQuota)
					assert.Equal(t, payload.Actual, currentToken.UsedQuota)
					assert.Equal(t, int64(payload.Actual), channel.UsedQuota)
					var logs int64
					require.NoError(t, logStore.Model(&Log{}).Where("request_id = ?", id).Count(&logs).Error)
					assert.Equal(t, wantLogs, logs)
					if strings.HasPrefix(scenario, "metadata_") {
						var saved Log
						require.NoError(t, logStore.Where("request_id = ?", id).First(&saved).Error)
						assert.Equal(t, 20, saved.Quota)
						assert.Equal(t, 15, saved.PromptTokens)
						assert.Equal(t, 5, saved.CompletionTokens)
						assert.LessOrEqual(t, len(saved.Content), 4096)
						assert.Less(t, len(saved.Other), 128<<10)
						var metadata map[string]any
						require.NoError(t, common.UnmarshalJsonStr(saved.Other, &metadata))
						assert.Equal(t, "wallet", metadata["billing_source"])
						assert.Equal(t, float64(7), metadata["cache_tokens"])
						assert.Equal(t, map[string]any{"input": float64(15), "output": float64(5)}, metadata["billing_tokens"])
						admin := metadata["admin_info"].(map[string]any)
						assert.Equal(t, true, admin["request_settlement_metadata_truncated"])
						assert.Equal(t, map[string]any{"cost_quota": float64(3), "revenue_quota": float64(20), "profit_quota": float64(17), "estimated": true}, admin["cost"])
						assert.NotContains(t, admin, "diagnostic")
						reason := "size_limit"
						if scenario == "metadata_invalid" {
							reason = "encoding_error"
						}
						assert.Equal(t, reason, admin["request_settlement_metadata_reason"])
					}
					if payload.DailyQuota {
						var budget UserDailyQuota
						require.NoError(t, db.Where("user_id = ? AND day = ?", user.Id, DailyQuotaDay(spec.StartedAt)).First(&budget).Error)
						assert.EqualValues(t, 20, budget.Used)
						assert.Zero(t, budget.Reserved)
						var operation DailyQuotaOutbox
						require.NoError(t, db.First(&operation, "request_id = ?", id).Error)
						assert.EqualValues(t, 2, operation.Revision, "terminal replay must not create a new daily operation")
						assert.Equal(t, "settle", operation.Action)
						assert.True(t, operation.Pending)
					}
					if sub.Id > 0 {
						require.NoError(t, db.First(&sub, sub.Id).Error)
						wantUsed := min(int64(20), sub.AmountTotal)
						if scenario == "subscription_reset" || scenario == "free_reset" {
							wantUsed = 3
						}
						assert.Equal(t, wantUsed, sub.AmountUsed)
					}
					if scenario == "satellite" || scenario == "dual_satellite" {
						var saved Log
						require.NoError(t, logStore.Where("request_id = ?", id).First(&saved).Error)
						var outbox []SatelliteLogOutbox
						require.NoError(t, logStore.Where("kind = ? AND source_id = ?", "log", fmt.Sprint(saved.Id)).Find(&outbox).Error)
						require.Len(t, outbox, 1)
						deltas, err := GetSatelliteAccountingDeltas(t.Context())
						require.NoError(t, err)
						require.Len(t, deltas, 3)
						for _, delta := range deltas {
							if delta.Entity == "user" {
								assert.Equal(t, int64(-20), delta.QuotaDelta)
								assert.Equal(t, int64(20), delta.UsedQuotaDelta)
								assert.Equal(t, int64(1), delta.RequestCountDelta)
							}
						}
					}
				})
			}
			t.Run("satellite_daily_locking", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "daily-locking")
				ctx, now := t.Context(), common.GetTimestamp()
				user, other := createReserveTestUser(t, 100), createReserveTestUser(t, 100)
				const id = "daily-locking"
				userReads, identityReads, identityWrites := 0, 0, 0
				require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:daily_locking", func(tx *gorm.DB) {
					if tx.Statement.Schema == nil {
						return
					}
					switch tx.Statement.Schema.Name {
					case "User":
						userReads++
					case "DailyQuotaRequest", "DailyQuotaOutbox":
						identityReads++
					}
				}))
				t.Cleanup(func() { require.NoError(t, db.Callback().Query().Remove("test:daily_locking")) })
				require.NoError(t, db.Callback().Create().After("gorm:create").Register("test:observation_writes", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && (tx.Statement.Schema.Name == "DailyQuotaRequest" || tx.Statement.Schema.Name == "DailyQuotaOutbox") {
						identityWrites++
					}
				}))
				t.Cleanup(func() { require.NoError(t, db.Callback().Create().Remove("test:observation_writes")) })
				first, err := StageDailyQuotaOperation(ctx, id, user.Id, now, "observe", 10)
				require.NoError(t, err)
				assert.Equal(t, 1, userReads)
				if dialect == "postgres" {
					assert.Zero(t, identityReads, "new identities are returned by their inserts")
					assert.Equal(t, 2, identityWrites, "first observation writes each identity once")
				} else {
					assert.Equal(t, 2, identityReads)
					assert.Equal(t, 4, identityWrites)
				}
				var observed DailyQuotaRequest
				require.NoError(t, db.First(&observed, "node_id = ? AND request_id = ?", DailyQuotaNodeID(), id).Error)
				assert.Equal(t, DailyQuotaRequest{NodeID: DailyQuotaNodeID(), RequestID: id, UserID: user.Id, Day: DailyQuotaDay(now), Revision: 1,
					Action: "observe", Amount: 10, Reserved: 10, NodeRevision: 1, NodeReserved: 10}, observed)
				require.NoError(t, AcknowledgeDailyQuotaOperation(ctx, id, first.Revision))
				replay, err := StageDailyQuotaOperation(ctx, id, user.Id, now, "observe", 10)
				require.NoError(t, err)
				assert.Equal(t, first, replay)
				var initial DailyQuotaOutbox
				require.NoError(t, db.First(&initial, "request_id = ?", id).Error)
				assert.False(t, initial.Pending, "retry must preserve a previous ACK")
				assert.EqualValues(t, 1, initial.LocalRevision)
				_, err = StageDailyQuotaOperation(ctx, id, other.Id, now, "observe", 10)
				require.ErrorIs(t, err, ErrDailyQuotaUnavailable)
				_, err = StageDailyQuotaOperation(ctx, id, other.Id, now, "reserve", 10)
				require.ErrorIs(t, err, ErrDailyQuotaUnavailable)
				_, err = StageDailyQuotaOperation(ctx, id, user.Id, now-86400, "observe", 10)
				require.ErrorIs(t, err, ErrDailyQuotaUnavailable)
				_, err = ReserveRequestSettlement(ctx, RequestReservation{RequestID: id, UserID: user.Id, Funding: "wallet", StartedAt: now, Target: 10, RequireQuota: true})
				require.NoError(t, err)
				require.NoError(t, StageRequestSettlement(ctx, id, RequestSettlementPayload{Version: 1, Actual: 7, DailyQuota: true}))
				userReads = 0
				_, err = ApplyUserRequestSettlement(ctx, id, user.Id)
				require.NoError(t, err)
				if dialect == "postgres" {
					assert.Equal(t, 1, userReads, "the settlement already holds its user's row")
				} else {
					assert.Equal(t, 2, userReads)
				}
				_, err = ApplyRequestSettlement(ctx, id)
				require.NoError(t, err)
				assert.Equal(t, 93, getUserQuotaFromDB(t, user.Id))
				require.NoError(t, StageRequestSettlement(ctx, id, RequestSettlementPayload{Version: 1, Actual: 7, DailyQuota: true}))
				require.ErrorIs(t, StageRequestSettlement(ctx, id, RequestSettlementPayload{Version: 1, Actual: 8, DailyQuota: true}), ErrRequestSettlementConflict)
				_, err = ApplyUserRequestSettlement(ctx, id, other.Id)
				require.ErrorIs(t, err, ErrRequestSettlementConflict)
				_, err = StageDailyQuotaOperation(ctx, id, user.Id, now, "reserve", 20)
				require.ErrorIs(t, err, ErrDailyQuotaUnavailable, "a late request must not reopen settled usage")
				var budget UserDailyQuota
				require.NoError(t, db.Where("user_id = ? AND day = ?", user.Id, DailyQuotaDay(now)).First(&budget).Error)
				assert.EqualValues(t, 7, budget.Used)
				assert.Zero(t, budget.Reserved)
				require.EqualValues(t, 2, budget.Revision)
				var event DailyQuotaOutbox
				require.NoError(t, db.First(&event, "request_id = ?", id).Error)
				assert.EqualValues(t, 2, event.Revision)
				assert.Equal(t, "settle", event.Action)
				assert.True(t, event.Pending)

				// A first terminal event still seeds both rows. An expired unknown
				// identity must not create a new daily ledger entry.
				_, err = StageDailyQuotaOperation(ctx, "terminal-first", other.Id, now, "release", 0)
				require.NoError(t, err)
				var released DailyQuotaRequest
				require.NoError(t, db.Where("node_id = ? AND request_id = ?", DailyQuotaNodeID(), "terminal-first").First(&released).Error)
				assert.Equal(t, "release", released.Action)
				assert.EqualValues(t, 1, released.Revision)
				_, err = StageDailyQuotaOperation(ctx, "expired", other.Id, now-32*86400, "settle", 7)
				require.NoError(t, err)
				var count int64
				require.NoError(t, db.Model(&DailyQuotaRequest{}).Where("request_id = ?", "expired").Count(&count).Error)
				assert.Zero(t, count)

				// Fail the second aggregate after the first write. Neither early
				// identity nor the change to the first aggregate may escape.
				require.NoError(t, db.Model(&DailyQuotaNodeUsage{}).Where("node_id = ? AND user_id = ? AND day = ?", DailyQuotaNodeID(), other.Id, DailyQuotaDay(now)).Update("reserved", common.MaxWalletQuota).Error)
				_, err = StageDailyQuotaOperation(ctx, "overflow", other.Id, now, "observe", 1)
				require.ErrorIs(t, err, ErrDailyQuotaUnavailable)
				for _, table := range []any{&DailyQuotaRequest{}, &DailyQuotaOutbox{}} {
					require.NoError(t, db.Model(table).Where("request_id = ?", "overflow").Count(&count).Error)
					assert.Zero(t, count)
				}
				var rolledBack UserDailyQuota
				require.NoError(t, db.First(&rolledBack, "user_id = ? AND day = ?", other.Id, DailyQuotaDay(now)).Error)
				assert.Zero(t, rolledBack.Reserved)
				assert.EqualValues(t, 1, rolledBack.Revision)

				// Local spend 7 + external spend 20 + external holds 3 leave 10.
				// A refused first reservation must not publish either identity.
				require.NoError(t, MarkDailyQuotaProjectionReady(ctx))
				require.NoError(t, db.Model(&User{}).Where("id = ?", user.Id).Update("daily_quota_limit", 40).Error)
				require.NoError(t, ApplyDailyQuotaSnapshot(ctx, &DailyQuotaSnapshot{
					Day: DailyQuotaDay(now), ObservedAt: now, Ready: true,
					Users: []DailyQuotaAnchor{{UserID: user.Id, Revision: 1, Used: 20, Reserved: 3}},
				}))
				op := DailyQuotaOperation{UserID: user.Id, RequestID: "capped", ChannelID: 11, StartedAt: now, Action: "reserve", Amount: 11}
				_, err = StageDailyQuota(ctx, op)
				require.ErrorIs(t, err, ErrDailyQuotaExceeded)
				for _, table := range []any{&DailyQuotaRequest{}, &DailyQuotaOutbox{}} {
					require.NoError(t, db.Model(table).Where("request_id = ?", op.RequestID).Count(&count).Error)
					assert.Zero(t, count)
				}
				op.Amount = 10
				oldPolicy := publishedChannelDaily.Swap(&channelDailyPolicy{user.Id: {11: 9}})
				t.Cleanup(func() { publishedChannelDaily.Store(oldPolicy) })
				_, err = StageDailyQuota(ctx, op)
				require.ErrorIs(t, err, ErrChannelDailyQuotaExceeded)
				publishedChannelDaily.Store(&channelDailyPolicy{user.Id: {11: 10}})
				placed, err := StageDailyQuota(ctx, op)
				require.NoError(t, err)
				require.EqualValues(t, 1, placed.Revision)
				require.NoError(t, AcknowledgeDailyQuotaOperation(ctx, placed.RequestID, placed.Revision))
				again, err := StageDailyQuota(ctx, op)
				require.NoError(t, err)
				assert.Equal(t, placed, again)
				var acknowledged DailyQuotaOutbox
				require.NoError(t, db.First(&acknowledged, "request_id = ?", placed.RequestID).Error)
				assert.False(t, acknowledged.Pending)
				publishedChannelDaily.Store(oldPolicy)
				op.RequestID, op.Amount = "capped-excess", 1
				_, err = StageDailyQuota(ctx, op)
				require.ErrorIs(t, err, ErrDailyQuotaExceeded)
				var total UserDailyQuota
				require.NoError(t, db.First(&total, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(now)).Error)
				assert.EqualValues(t, 7, total.Used)
				assert.EqualValues(t, 10, total.Reserved)
				assert.EqualValues(t, 3, total.Revision)
				used, held, err := channelDailyBudget(db, user.Id, placed.ChannelID, DailyQuotaDay(now), false)
				require.NoError(t, err)
				assert.Zero(t, used)
				assert.EqualValues(t, 10, held)
			})
			t.Run("terminal_intent", func(t *testing.T) { testRequestSettlementIntents(t, db, separateLogs) })
			t.Run("observed_terminal", func(t *testing.T) { testObservedRequestTerminals(t, db, separateLogs) })
			t.Run("computed_terminal", func(t *testing.T) { testDurableRequestTerminalLayouts(t, db, separateLogs, 1) })
			t.Run("legacy_receiver_reduction", func(t *testing.T) { testLegacyReceiverReductions(t, db) })
			t.Run("durable_free_held", func(t *testing.T) { testDurableFreeAllowanceHeld(t, db) })
			t.Run("grant_lifecycle", func(t *testing.T) {
				for _, scenario := range []string{"delete_vs_reserve", "cancel_vs_reserve", "expire_vs_apply", "delete_vs_apply", "legacy_without_store"} {
					t.Run(scenario, func(t *testing.T) { testRequestGrantLifecycle(t, db, separateLogs, scenario) })
				}
			})
			t.Run("redis_projection", func(t *testing.T) { testRequestSettlementRedis(t, db) })
			t.Run("compatible_admission", func(t *testing.T) { testCompatibleQuotaAdmission(t, db) })
			t.Run("satellite_cache_refill", func(t *testing.T) { testSatelliteSettlementCacheRefill(t, db) })
			t.Run("mixed_process", func(t *testing.T) { testRequestSettlementMixedProcesses(t, db, separateLogs, "satellite") })
			t.Run("mixed_primary", func(t *testing.T) { testRequestSettlementMixedProcesses(t, db, separateLogs, "primary") })
			t.Run("daily_concurrency", func(t *testing.T) {
				for _, scenario := range []string{"first_outbox_gap", "first_request_gap", "snapshot_revision"} {
					t.Run(scenario, func(t *testing.T) { testDailyQuotaConcurrency(t, db, scenario) })
				}
			})
			t.Run("realtime", func(t *testing.T) { testRequestRealtimeSettlement(t, db, separateLogs) })
			require.NoError(t, db.Migrator().DropTable(tables...))
		})
	}
}

func testCompatibleQuotaAdmission(t *testing.T, db *gorm.DB) {
	t.Helper()
	resetBatchUpdateTestState(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
	t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "false")
	address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
	require.NotEmpty(t, address, "use a dedicated isolated real Redis container")
	client := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
	require.NoError(t, client.Ping(t.Context()).Err())
	require.NoError(t, client.FlushDB(t.Context()).Err())
	oldClient, oldEnabled := common.RDB, common.RedisEnabled
	common.RDB, common.RedisEnabled = client, true
	t.Cleanup(func() { common.RDB, common.RedisEnabled = oldClient, oldEnabled; assert.NoError(t, client.Close()) })

	for _, entity := range []string{"wallet", "token"} {
		t.Run(entity, func(t *testing.T) {
			for _, scenario := range []string{"success", "sql_first", "cache_first", "sql_error", "cache_insufficient"} {
				t.Run(scenario, func(t *testing.T) {
					user := createReserveTestUser(t, 100)
					token := createReserveTestToken(t, 100)
					require.NoError(t, populateUserCache(user))
					_, err := cacheInitToken(token)
					require.NoError(t, err)
					reserveSQL := func() (bool, error) {
						if entity == "wallet" {
							return reserveUserQuotaDB(user.Id, 60)
						}
						return reserveTokenQuotaDB(token.Id, 60, false)
					}
					cacheKey, cacheField, table := getUserCacheKey(user.Id), "Quota", "users"
					if entity == "token" {
						cacheKey, cacheField, table = getTokenCacheKey(token.Key), "RemainQuota", "tokens"
					}
					wantSQL, wantCache := 40, 40
					if scenario == "sql_first" {
						reserved, err := reserveSQL()
						require.NoError(t, err)
						require.True(t, reserved)
						wantCache = 100
					} else if scenario == "cache_insufficient" {
						require.NoError(t, client.HSet(t.Context(), cacheKey, cacheField, 40).Err())
						wantSQL = 100
					} else if scenario == "sql_error" {
						wantSQL, wantCache = 100, 100
					} else if scenario == "cache_first" {
						wantCache = 80
					}
					injected := errors.New("injected compatible admission SQL failure")
					var reached atomic.Bool
					if scenario == "cache_first" || scenario == "sql_error" {
						callback := "test:compatible-admission"
						// Run before GORM starts this reservation's transaction, after
						// its Redis debit. The competing SQL reservation can commit
						// on the single-connection SQLite fixture without lock waits.
						require.NoError(t, db.Callback().Update().Before("gorm:begin_transaction").Register(callback, func(tx *gorm.DB) {
							if tx.Statement.Table != table || !reached.CompareAndSwap(false, true) {
								return
							}
							if scenario == "sql_error" {
								tx.AddError(injected)
								return
							}
							reserved, err := reserveSQL()
							require.NoError(t, err)
							require.True(t, reserved)
							// An unrelated cache hold must survive compensation of
							// only the losing request's temporary reservation.
							var held cacheQuotaResult
							if entity == "wallet" {
								held, err = cacheApplyUserQuotaDelta(user.Id, -20)
							} else {
								held, err = cacheApplyTokenQuotaDelta(token.Id, token.Key, -20)
							}
							require.NoError(t, err)
							require.Equal(t, cacheQuotaOK, held)
						}))
						t.Cleanup(func() { assert.NoError(t, db.Callback().Update().Remove(callback)) })
					}
					var reserved bool
					if entity == "wallet" {
						reserved, err = TryReserveUserQuota(user.Id, 60)
					} else {
						reserved, err = TryReserveTokenQuota(token.Id, token.Key, 60, false)
					}
					if scenario == "sql_error" {
						require.ErrorIs(t, err, injected)
					} else {
						require.NoError(t, err)
					}
					assert.Equal(t, scenario == "success", reserved)
					if scenario == "cache_first" || scenario == "sql_error" {
						assert.True(t, reached.Load())
					}
					if entity == "wallet" {
						assert.Equal(t, wantSQL, getUserQuotaFromDB(t, user.Id))
					} else {
						stored := getTokenFromDB(t, token.Id)
						assert.Equal(t, wantSQL, stored.RemainQuota)
						assert.Equal(t, 100-wantSQL, stored.UsedQuota)
						used, err := client.HGet(t.Context(), cacheKey, "UsedQuota").Int()
						require.NoError(t, err)
						if scenario == "cache_insufficient" {
							assert.Zero(t, used)
						} else {
							assert.Equal(t, 100-wantCache, used)
						}
					}
					cached, err := client.HGet(t.Context(), cacheKey, cacheField).Int()
					require.NoError(t, err)
					assert.Equal(t, wantCache, cached)
				})
			}
		})
	}

	for _, tc := range []struct {
		name                             string
		actualUnlimited, callerUnlimited bool
		sqlQuota, cacheQuota             int
		reserved                         bool
	}{
		{"stale_unlimited", false, true, 40, 100, false},
		{"stale_unlimited_with_legacy_hold", false, true, 100, 20, false},
		{"actual_unlimited", true, true, -20, -20, true},
		{"stale_limited", true, false, 0, 100, true},
		{"unlimited_cache_insufficient", true, false, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := createReserveTestToken(t, tc.sqlQuota)
			require.NoError(t, db.Model(&token).Update("unlimited_quota", tc.actualUnlimited).Error)
			token.RemainQuota, token.UnlimitedQuota = tc.cacheQuota, tc.callerUnlimited
			if tc.name == "stale_unlimited_with_legacy_hold" {
				token.UsedQuota = 80
			}
			_, err := cacheInitToken(token)
			require.NoError(t, err)
			reserved, err := TryReserveTokenQuota(token.Id, token.Key, 60, tc.callerUnlimited)
			require.NoError(t, err)
			assert.Equal(t, tc.reserved, reserved)
			charged := 0
			if tc.reserved {
				charged = 60
			}
			stored := getTokenFromDB(t, token.Id)
			assert.Equal(t, tc.sqlQuota-charged, stored.RemainQuota)
			assert.Equal(t, charged, stored.UsedQuota)
			cached, err := cacheGetTokenByKey(token.Key)
			require.NoError(t, err)
			assert.Equal(t, tc.cacheQuota-charged, cached.RemainQuota)
			assert.Equal(t, token.UsedQuota+charged, cached.UsedQuota)
			if tc.name == "stale_unlimited_with_legacy_hold" {
				// Finish the old writer's already-admitted 80 after the new
				// stale-unlimited request loses. Its hold remains fully funded.
				require.NoError(t, persistTokenQuotaDelta(token.Id, -80))
				stored = getTokenFromDB(t, token.Id)
				assert.Equal(t, 20, stored.RemainQuota)
				assert.Equal(t, 80, stored.UsedQuota)
			}
		})
	}

	for _, scenario := range []string{"free_reserve_sql_insufficient", "free_terminal_extra", "free_refund"} {
		t.Run(scenario, func(t *testing.T) {
			user := createReserveTestUser(t, 40)
			plan := SubscriptionPlan{Title: "compatible-free", TotalAmount: 10, QuotaResetPeriod: "never", FreeAllowance: true, ApplicableModels: "test-*"}
			require.NoError(t, db.Create(&plan).Error)
			sub := UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 10, AmountUsed: 10, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: true, ApplicableModels: "test-*", AllowWalletOverflow: true}
			require.NoError(t, db.Create(&sub).Error)
			user.Quota = 100
			require.NoError(t, populateUserCache(user))
			id := "compatible-free-" + common.GetUUID()
			wantSQL, wantCache := 40, 100
			if scenario == "free_reserve_sql_insufficient" {
				_, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 60, "reserve")
				require.ErrorIs(t, err, ErrFreeAllowanceWalletInsufficient)
				var count int64
				require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).Count(&count).Error)
				assert.Zero(t, count)
			} else {
				_, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 30, "reserve")
				require.NoError(t, err)
				if scenario == "free_terminal_extra" {
					// Completed upstream usage still costs 60, despite only 10
					// remaining after admission. Do not cap an actual settlement.
					for range 2 {
						result, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 60, "settle")
						require.NoError(t, err)
						assert.EqualValues(t, 60, result.WalletQuota)
					}
					wantSQL, wantCache = -20, 40
				} else {
					for range 2 {
						_, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 0, "refund")
						require.NoError(t, err)
					}
				}
			}
			assert.Equal(t, wantSQL, getUserQuotaFromDB(t, user.Id))
			cached, err := cacheGetUserBase(user.Id)
			require.NoError(t, err)
			assert.Equal(t, wantCache, cached.Quota)
			require.NoError(t, db.First(&sub, sub.Id).Error)
			assert.EqualValues(t, 10, sub.AmountUsed)
		})
	}
}

func testDurableFreeAllowanceHeld(t *testing.T, db *gorm.DB) {
	t.Helper()
	DB, LOG_DB = db, db
	t.Cleanup(func() { DB, LOG_DB = db, db })
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "true")
	for _, role := range []string{"primary", "satellite"} {
		t.Run(role, func(t *testing.T) {
			t.Setenv("SATELLITE_ROLE", role)
			t.Setenv("SATELLITE_NODE_ID", "held-"+common.GetUUID())
			for _, version := range []int{1, 2} {
				t.Run(fmt.Sprintf("v%d", version), func(t *testing.T) {
					for _, tc := range []struct {
						name                                      string
						initialUsed, actual, wantFree, wantWallet int64
						overflow                                  bool
					}{
						{"reduce", 0, 3, 3, 0, true},
						{"extra", 0, 6, 5, 1, true},
						{"zero", 0, 0, 0, 0, true},
						{"wallet_credit", 27, 1, 1, 0, true},
						{"no_overflow", 0, 6, 6, 0, false},
					} {
						t.Run(tc.name, func(t *testing.T) {
							user := createReserveTestUser(t, 100)
							token := createReserveTestToken(t, 100)
							require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
							plan := SubscriptionPlan{Title: "held-free", TotalAmount: 30, QuotaResetPeriod: "never", FreeAllowance: true, ApplicableModels: "test-*"}
							require.NoError(t, db.Create(&plan).Error)
							now := common.GetTimestamp()
							sub := UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 30, AmountUsed: tc.initialUsed, Status: "active", StartTime: now - 100, EndTime: now + 3600, LastResetTime: now - 100, ResetGeneration: 7, FreeAllowance: true, ApplicableModels: "test-*", AllowWalletOverflow: tc.overflow}
							require.NoError(t, db.Create(&sub).Error)
							id := "held-free-" + common.GetUUID()
							spec := RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: "free_allowance", ModelName: "test-model", StartedAt: now, Target: 5, RequireQuota: true}
							parent, err := ReserveRequestSettlement(t.Context(), spec)
							require.NoError(t, err)
							held := min(int64(5), 30-tc.initialUsed)
							assert.Equal(t, held, parent.FreeReserved)
							assert.EqualValues(t, 5-held, parent.WalletReserved)
							// Apply the real accounting direction for each role. The
							// satellite anchor excludes its still-unacknowledged reservation.
							for _, external := range []int64{20, 40, 40} {
								if role == "primary" {
									delta := SatelliteAccountingDelta{Entity: "subscription", EntityID: sub.Id, Generation: 7, Revision: external / 20, UsedQuotaDelta: external}
									require.NoError(t, ApplySatelliteAccountingDeltas(t.Context(), "other-held-node", []SatelliteAccountingDelta{delta}))
								} else {
									anchor := SatelliteAccountingAnchor{Entity: "subscription", EntityID: sub.Id, Generation: 7, UsedQuota: tc.initialUsed + external, Acknowledged: SatelliteAccountingDelta{Entity: "subscription", EntityID: sub.Id, Generation: 7}}
									require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
										return ReconcileSatelliteAccountingAnchors(tx, []SatelliteAccountingAnchor{anchor})
									}))
								}
								require.NoError(t, db.First(&sub, sub.Id).Error)
								assert.EqualValues(t, tc.initialUsed+held+external, sub.AmountUsed)
							}
							if !tc.overflow {
								unadmitted := spec
								unadmitted.RequestID += "-new"
								unadmitted.Target = 1
								_, err := ReserveRequestSettlement(t.Context(), unadmitted)
								require.ErrorIs(t, err, ErrFreeAllowanceWalletInsufficient, "terminal overage cannot admit a new request")
							}
							payload := RequestSettlementPayload{Version: version, ActualObserved: version == 2, Actual: int(tc.actual), CountUsage: true,
								ObservedUsage: &RequestSettlementUsage{PromptTokens: int(tc.actual)},
								Log:           &Log{UserId: user.Id, TokenId: token.Id, RequestId: id, Type: LogTypeConsume, CreatedAt: now, ModelName: "test-model", Quota: int(tc.actual), PromptTokens: int(tc.actual), Other: "{}"}}
							require.NoError(t, StageRequestSettlement(t.Context(), id, payload))
							for range 2 {
								_, err := ApplyRequestSettlement(t.Context(), id)
								require.NoError(t, err)
								require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
							}
							require.NoError(t, db.First(&parent, "request_id = ?", id).Error)
							assert.Equal(t, "settled", parent.State)
							assert.True(t, parent.LogDelivered)
							assert.Equal(t, tc.wantFree, parent.FreeQuota)
							assert.Equal(t, tc.wantWallet, parent.WalletQuota)
							assert.Equal(t, 100-int(tc.wantWallet), getUserQuotaFromDB(t, user.Id))
							require.NoError(t, db.First(&user, user.Id).Error)
							assert.EqualValues(t, tc.actual, user.UsedQuota)
							assert.Equal(t, 1, user.RequestCount)
							token = getTokenFromDB(t, token.Id)
							assert.EqualValues(t, 100-tc.actual, token.RemainQuota)
							assert.EqualValues(t, tc.actual, token.UsedQuota)
							require.NoError(t, db.First(&sub, sub.Id).Error)
							assert.EqualValues(t, tc.initialUsed+40+tc.wantFree, sub.AmountUsed)
							assert.EqualValues(t, 7, sub.ResetGeneration)
							var record SubscriptionPreConsumeRecord
							require.NoError(t, db.First(&record, "request_id = ?", id).Error)
							assert.Equal(t, "settled", record.Status)
							assert.Equal(t, tc.wantFree, record.PreConsumed)
							assert.Equal(t, tc.wantWallet, record.WalletQuota)
							var logs []Log
							require.NoError(t, db.Where("request_id = ?", id).Find(&logs).Error)
							require.Len(t, logs, 1)
							assert.EqualValues(t, tc.actual, logs[0].Quota)
						})
					}
				})
			}
		})
	}
}

func testLegacyReceiverReductions(t *testing.T, db *gorm.DB) {
	t.Helper()
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
	t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "false")
	resetBatchUpdateTestState(t)
	require.NoError(t, db.AutoMigrate(&Task{}, &TaskSettlement{}))
	sqlDB, err := db.DB()
	require.NoError(t, err)
	previousMaxOpen := sqlDB.Stats().MaxOpenConnections
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { sqlDB.SetMaxOpenConns(previousMaxOpen); DB = db })
	for _, scenario := range []string{
		"paid_reduce", "paid_positive_denied", "paid_refund", "paid_refund_atomic", "paid_period_refund", "paid_add_overflow",
		"paid_refund_deleted", "paid_refund_delete_race", "paid_missing_parent",
		"free_reduce", "free_refund", "free_overflow", "free_positive_denied", "free_new_denied", "free_new_wallet", "free_period_settle",
		"free_invalid_held", "free_invalid_wallet", "free_invalid_reserved_sum", "free_invalid_used", "task_reduce", "task_refund", "task_positive_denied",
	} {
		t.Run(scenario, func(t *testing.T) {
			// A bounded context also makes a nested transaction fail instead of
			// hanging forever when this single-connection pool is exhausted.
			ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			DB = db.WithContext(ctx)
			t.Cleanup(func() { DB = db })
			free := strings.HasPrefix(scenario, "free_")
			user := createReserveTestUser(t, 100)
			plan := SubscriptionPlan{Title: "receiver-reduction", TotalAmount: 30, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "test-*"}
			require.NoError(t, DB.Create(&plan).Error)
			now := common.GetTimestamp()
			sub := UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 30, Status: "active", StartTime: now - 100, EndTime: now + 3600, LastResetTime: now - 100, ResetGeneration: 7, FreeAllowance: free, ApplicableModels: "test-*", AllowWalletOverflow: scenario == "free_overflow" || scenario == "free_new_wallet"}
			require.NoError(t, DB.Create(&sub).Error)
			id := "receiver-reduction-" + common.GetUUID()
			if free {
				reserved, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 5, "reserve")
				require.NoError(t, err)
				require.EqualValues(t, 5, reserved.FreeQuota)
				require.Zero(t, reserved.WalletQuota)
			} else {
				_, err := PreConsumeUserSubscription(id, user.Id, "test-model", 0, 5)
				require.NoError(t, err)
			}
			var record SubscriptionPreConsumeRecord
			require.NoError(t, DB.First(&record, "request_id = ?", id).Error)
			require.Equal(t, sub.LastResetTime, record.PeriodStart)
			require.Equal(t, sub.ResetGeneration, record.PeriodGeneration)
			node := "qa-receiver-" + common.GetUUID()
			for _, revision := range []int64{1, 2, 2} {
				delta := SatelliteAccountingDelta{Entity: "subscription", EntityID: sub.Id, Generation: 7, Revision: revision, UsedQuotaDelta: 20 * revision}
				require.NoError(t, ApplySatelliteAccountingDeltas(ctx, node, []SatelliteAccountingDelta{delta}))
				require.NoError(t, DB.First(&sub, sub.Id).Error)
				assert.EqualValues(t, 5+20*revision, sub.AmountUsed, "a repeated cumulative revision must not count twice")
			}
			wantUsed, wantWallet, parentDeleted := int64(45), 100, false
			if strings.Contains(scenario, "_period_") {
				require.NoError(t, DB.Model(&sub).Updates(map[string]any{"amount_used": 3, "reset_generation": 8, "last_reset_time": now}).Error)
				wantUsed = 3
			}
			switch scenario {
			case "paid_reduce":
				require.NoError(t, PostConsumeUserSubscriptionDelta(sub.Id, -2))
				wantUsed = 43
			case "paid_positive_denied":
				require.ErrorContains(t, PostConsumeUserSubscriptionDelta(sub.Id, 1), "exceeds total")
				_, err := PreConsumeUserSubscription(id+"-new", user.Id, "test-model", 0, 1)
				require.ErrorContains(t, err, "quota insufficient")
			case "paid_add_overflow":
				require.ErrorIs(t, PostConsumeUserSubscriptionDelta(sub.Id, math.MaxInt64), ErrSatelliteAccounting)
			case "paid_refund_deleted", "paid_refund_delete_race", "paid_missing_parent":
				if scenario == "paid_refund_delete_race" {
					const callback = "test:completed-refund-parent-removal"
					var fire atomic.Bool
					fire.Store(true)
					require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table != "subscription_pre_consume_records" || !fire.CompareAndSwap(true, false) {
							return
						}
						if err := RefundSubscriptionPreConsume(id); err != nil {
							tx.AddError(err)
							return
						}
						if err := DB.First(&sub, sub.Id).Error; err != nil {
							tx.AddError(err)
							return
						}
						assert.EqualValues(t, 40, sub.AmountUsed)
						tx.AddError(DB.Delete(&sub).Error)
					}))
					t.Cleanup(func() { _ = db.Callback().Query().Remove(callback) })
					require.NoError(t, RefundSubscriptionPreConsume(id), "the initial consumed receipt becomes completed before its parent lock")
					require.False(t, fire.Load())
					require.NoError(t, db.Callback().Query().Remove(callback))
				} else {
					if scenario == "paid_refund_deleted" {
						require.NoError(t, RefundSubscriptionPreConsume(id))
						require.NoError(t, DB.First(&sub, sub.Id).Error)
						assert.EqualValues(t, 40, sub.AmountUsed)
					}
					require.NoError(t, DB.Delete(&sub).Error)
					if scenario == "paid_missing_parent" {
						require.ErrorIs(t, RefundSubscriptionPreConsume(id), gorm.ErrRecordNotFound)
					} else {
						require.NoError(t, RefundSubscriptionPreConsume(id))
					}
				}
				parentDeleted = true
				require.NoError(t, DB.First(&record, record.Id).Error)
				if scenario == "paid_missing_parent" {
					assert.Equal(t, "consumed", record.Status, "a missing parent cannot manufacture a refund receipt")
				} else {
					assert.Equal(t, "refunded", record.Status)
				}
			case "paid_refund", "paid_refund_atomic", "paid_period_refund":
				if scenario == "paid_refund_atomic" {
					const callback = "test:receiver-refund-record"
					require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table == "subscription_pre_consume_records" {
							tx.AddError(errors.New("refund receipt write failed"))
						}
					}))
					t.Cleanup(func() { _ = db.Callback().Update().Remove(callback) })
					require.ErrorContains(t, RefundSubscriptionPreConsume(id), "refund receipt write failed")
					require.NoError(t, DB.First(&sub, sub.Id).Error)
					require.EqualValues(t, 45, sub.AmountUsed, "failed receipt must roll back the quota reduction")
					require.NoError(t, DB.First(&record, record.Id).Error)
					require.Equal(t, "consumed", record.Status)
					require.NoError(t, db.Callback().Update().Remove(callback))
				}
				require.NoError(t, RefundSubscriptionPreConsume(id))
				require.NoError(t, RefundSubscriptionPreConsume(id))
				require.NoError(t, DB.First(&record, record.Id).Error)
				assert.Equal(t, "refunded", record.Status)
				if scenario != "paid_period_refund" {
					wantUsed = 40
				}
			case "free_reduce", "free_refund", "free_overflow", "free_positive_denied", "free_new_denied", "free_new_wallet", "free_period_settle":
				target, action, requestID := int64(3), "settle", id
				wantFree, wantFundedWallet := int64(3), int64(0)
				if scenario == "free_refund" {
					target, wantFree, action = 0, 0, "refund"
				} else if scenario == "free_overflow" || scenario == "free_positive_denied" {
					target, wantFree, wantFundedWallet = 6, 5, 1
				} else if strings.HasPrefix(scenario, "free_new_") {
					target, wantFree, wantFundedWallet, requestID, action = 1, 0, 1, id+"-new", "reserve"
				}
				funded, err := UpdateFreeAllowanceFunding(requestID, user.Id, "test-model", target, action)
				if strings.HasSuffix(scenario, "_denied") {
					require.ErrorIs(t, err, ErrFreeAllowanceWalletInsufficient)
					require.NoError(t, DB.First(&record, record.Id).Error)
					assert.Equal(t, "reserved", record.Status)
					assert.EqualValues(t, 5, record.PreConsumed)
					assert.Zero(t, record.WalletQuota)
					break
				}
				require.NoError(t, err)
				assert.Equal(t, wantFree, funded.FreeQuota)
				assert.Equal(t, wantFundedWallet, funded.WalletQuota)
				_, err = UpdateFreeAllowanceFunding(requestID, user.Id, "test-model", target, action)
				require.NoError(t, err, "the same target must be idempotent")
				wantWallet -= int(wantFundedWallet)
				if scenario != "free_period_settle" && !strings.HasPrefix(scenario, "free_new_") {
					wantUsed += wantFree - 5
				}
			case "free_invalid_held", "free_invalid_wallet", "free_invalid_reserved_sum", "free_invalid_used":
				updates := map[string]any{"pre_consumed": int64(math.MaxInt64)}
				if scenario == "free_invalid_wallet" {
					updates = map[string]any{"wallet_quota": int64(math.MaxInt64)}
				} else if scenario == "free_invalid_reserved_sum" {
					updates = map[string]any{"pre_consumed": int64(common.MaxQuota), "wallet_quota": int64(1)}
				}
				if scenario == "free_invalid_used" {
					wantUsed = math.MaxInt64
					require.NoError(t, DB.Model(&sub).Update("amount_used", wantUsed).Error)
				} else {
					require.NoError(t, DB.Model(&record).Updates(updates).Error)
				}
				_, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 3, "settle")
				require.ErrorIs(t, err, ErrSatelliteAccounting)
				require.NoError(t, DB.First(&record, record.Id).Error)
				assert.Equal(t, "reserved", record.Status)
			case "task_reduce", "task_refund", "task_positive_denied":
				token := createReserveTestToken(t, 100)
				require.NoError(t, DB.Model(&token).Update("user_id", user.Id).Error)
				reserved, err := TryReserveTokenQuota(token.Id, token.Key, 5, false)
				require.NoError(t, err)
				require.True(t, reserved)
				require.NoError(t, DB.Model(&user).Update("used_quota", 5).Error)
				channel := Channel{Name: "receiver-task", Key: "unused", UsedQuota: 5}
				require.NoError(t, DB.Create(&channel).Error)
				task := Task{UserId: user.Id, ChannelId: channel.Id, Quota: 5, Status: TaskStatusInProgress, PrivateData: TaskPrivateData{BillingSource: "subscription", SubscriptionId: sub.Id, TokenId: token.Id}}
				require.NoError(t, DB.Create(&task).Error)
				t.Cleanup(func() {
					assert.NoError(t, db.Where("entity = ? AND task_id = ?", "task", task.ID).Delete(&TaskSettlement{}).Error)
					assert.NoError(t, db.Delete(&task).Error)
				})
				actual := 3
				if scenario == "task_refund" {
					actual = 0
				} else if scenario == "task_positive_denied" {
					actual = 6
				}
				task.Status = TaskStatusSuccess
				won, err := CommitTaskTerminal(ctx, &task, TaskStatusInProgress, actual, nil, false)
				require.NoError(t, err)
				require.True(t, won)
				won, err = CommitTaskTerminal(ctx, &task, TaskStatusInProgress, actual, nil, false)
				require.NoError(t, err)
				assert.False(t, won, "terminal task CAS must not stage another settlement")
				delta, err := ApplyTaskSettlement(ctx, "task", task.ID)
				var intent TaskSettlement
				if scenario == "task_positive_denied" {
					require.ErrorContains(t, err, "exceeds total")
					assert.Zero(t, delta)
					actual = 5
				} else {
					require.NoError(t, err)
					assert.Equal(t, actual-5, delta)
					delta, err = ApplyTaskSettlement(ctx, "task", task.ID)
					require.NoError(t, err)
					assert.Zero(t, delta, "receipt replay must not reduce twice")
					wantUsed += int64(actual - 5)
				}
				require.NoError(t, DB.First(&intent, "entity = ? AND task_id = ?", "task", task.ID).Error)
				assert.Equal(t, scenario != "task_positive_denied", intent.Settled)
				require.NoError(t, DB.First(&task, task.ID).Error)
				assert.Equal(t, actual, task.Quota)
				require.NoError(t, DB.First(&user, user.Id).Error)
				assert.Equal(t, actual, user.UsedQuota)
				require.NoError(t, DB.First(&channel, channel.Id).Error)
				assert.EqualValues(t, actual, channel.UsedQuota)
				token = getTokenFromDB(t, token.Id)
				assert.Equal(t, actual, token.UsedQuota)
				assert.Equal(t, 100-actual, token.RemainQuota)
			}
			if parentDeleted {
				var count int64
				require.NoError(t, DB.Model(&UserSubscription{}).Where("id = ?", sub.Id).Count(&count).Error)
				assert.Zero(t, count)
			} else {
				require.NoError(t, DB.First(&sub, sub.Id).Error)
				assert.Equal(t, wantUsed, sub.AmountUsed)
			}
			assert.Equal(t, wantWallet, getUserQuotaFromDB(t, user.Id))
			var received SatelliteAccountingState
			require.NoError(t, DB.First(&received, "node_id = ? AND entity = ? AND entity_id = ? AND generation = ?", node, "subscription", sub.Id, 7).Error)
			assert.EqualValues(t, 2, received.Revision)
			assert.EqualValues(t, 40, received.UsedQuotaDelta, "local settlement must not rewrite the received cumulative counter")
		})
	}
}

// The server applies EVAL, but its caller loses the reply. SQL receipts must
// remain authoritative; an uncertain cache write must never replay money.
type requestRedisReplyFault struct {
	fail             atomic.Bool
	pause            atomic.Bool
	entered          chan struct{}
	resume           chan struct{}
	invalidation     bool
	projectionKey    string
	beforeProjection func()
	projectionSeen   atomic.Bool
}

func (h *requestRedisReplyFault) BeforeProcess(ctx context.Context, cmd redis.Cmder) (context.Context, error) {
	args := cmd.Args()
	walletProjection := h.projectionKey != "" && ((cmd.Name() == "eval" && len(args) > 3 && args[1] == userQuotaDeltaScript && args[3] == h.projectionKey) || (cmd.Name() == "del" && len(args) > 1 && args[1] == h.projectionKey))
	if walletProjection && h.beforeProjection != nil && h.projectionSeen.CompareAndSwap(false, true) {
		h.beforeProjection()
	}
	if cmd.Name() == "eval" && h.pause.CompareAndSwap(true, false) {
		close(h.entered)
		select {
		case <-h.resume:
		case <-ctx.Done():
			return ctx, ctx.Err()
		}
	}
	return ctx, nil
}
func (h *requestRedisReplyFault) AfterProcess(_ context.Context, cmd redis.Cmder) error {
	operation := "eval"
	if h.invalidation {
		operation = "del"
	}
	if cmd.Name() == operation && cmd.Err() == nil && h.fail.CompareAndSwap(true, false) {
		return errors.New("injected lost Redis acknowledgement")
	}
	return nil
}
func (h *requestRedisReplyFault) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (h *requestRedisReplyFault) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

func testRequestSettlementRedis(t *testing.T, db *gorm.DB) {
	t.Helper()
	address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
	require.NotEmpty(t, address, "use a dedicated isolated real Redis container")
	client := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
	require.NoError(t, client.Ping(t.Context()).Err())
	// Each SQL engine starts its own ID sequence in this owned Redis fixture.
	require.NoError(t, client.FlushDB(t.Context()).Err())
	oldClient, oldEnabled := common.RDB, common.RedisEnabled
	common.RDB, common.RedisEnabled = client, true
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	t.Cleanup(func() { common.RDB, common.RedisEnabled = oldClient, oldEnabled; assert.NoError(t, client.Close()) })
	user := createReserveTestUser(t, 100)
	token := createReserveTestToken(t, 100)
	require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
	token.UserId = user.Id
	require.NoError(t, populateUserCache(user))
	_, err := cacheInitToken(token)
	require.NoError(t, err)
	fault := &requestRedisReplyFault{}
	client.AddHook(fault)
	fault.fail.Store(true)
	spec := RequestReservation{RequestID: "redis-" + common.GetUUID(), UserID: user.Id, TokenID: token.Id, Funding: "wallet", StartedAt: common.GetTimestamp(), Target: 10, RequireQuota: true}
	_, err = ReserveRequestSettlement(t.Context(), spec)
	require.NoError(t, err, "cache reply failure must not undo the committed reservation")
	require.False(t, fault.fail.Load(), "fault must reach a successful real Redis write")
	_, err = ReserveRequestSettlement(t.Context(), spec)
	require.NoError(t, err)
	assert.Equal(t, 90, getUserQuotaFromDB(t, user.Id))
	assert.Equal(t, 90, getTokenFromDB(t, token.Id).RemainQuota)
	cachedUser, err := GetUserCache(user.Id)
	require.NoError(t, err)
	assert.Equal(t, 90, cachedUser.Quota)
	cachedToken, err := cacheGetTokenByKey(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 90, cachedToken.RemainQuota)

	// Stale quota counters are not auth metadata. Low counters cannot reject
	// a funded SQL account, while status/expiry/missing credentials still do.
	require.NoError(t, client.HSet(t.Context(), getTokenCacheKey(token.Key), "RemainQuota", 0).Err())
	validated, err := ValidateUserToken(token.Key)
	require.NoError(t, err)
	assert.Equal(t, 90, validated.RemainQuota)
	require.NoError(t, db.Model(&token).Update("remain_quota", 0).Error)
	_, err = ValidateUserToken(token.Key)
	require.ErrorIs(t, err, ErrTokenInvalid)
	require.NoError(t, client.HSet(t.Context(), getTokenCacheKey(token.Key), "RemainQuota", 100).Err())
	require.NoError(t, db.Model(&token).Update("unlimited_quota", true).Error)
	staleUnlimited := getTokenFromDB(t, token.Id)
	require.NoError(t, client.Del(t.Context(), getTokenCacheKey(token.Key)).Err())
	_, err = cacheInitToken(staleUnlimited)
	require.NoError(t, err)
	require.NoError(t, db.Model(&token).Update("unlimited_quota", false).Error)
	validated, err = ValidateUserToken(token.Key)
	require.NoError(t, err)
	require.True(t, validated.UnlimitedQuota, "the fixture must actually contain stale unlimited metadata")
	spec.RequestID = "redis-" + common.GetUUID()
	_, err = ReserveRequestSettlement(t.Context(), spec)
	require.ErrorIs(t, err, ErrRequestTokenInsufficient, "SQL limit wins over stale unlimited metadata and a high cache")
	assert.Equal(t, 90, getUserQuotaFromDB(t, user.Id), "token rejection rolls back the wallet reservation")
	for _, status := range []int{common.TokenStatusDisabled, common.TokenStatusExpired, common.TokenStatusExhausted} {
		blocked := createReserveTestToken(t, 100)
		require.NoError(t, db.Model(&blocked).Update("status", status).Error)
		_, err := ValidateUserToken(blocked.Key)
		require.ErrorIs(t, err, ErrTokenInvalid)
	}
	expired := createReserveTestToken(t, 100)
	require.NoError(t, db.Model(&expired).Update("expired_time", common.GetTimestamp()-1).Error)
	_, err = ValidateUserToken(expired.Key)
	require.ErrorIs(t, err, ErrTokenInvalid)
	_, err = ValidateUserToken("unassigned-" + common.GetUUID())
	require.ErrorIs(t, err, ErrTokenInvalid)

	// A lost SQL COMMIT ACK may leave a stale cache, but retry by the same
	// request identity cannot apply the reservation twice to either balance.
	require.NoError(t, db.Model(&token).Update("remain_quota", 90).Error)
	spec.RequestID = "redis-" + common.GetUUID()
	sqlFault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
	wrapped := db.Session(&gorm.Session{Context: t.Context(), NewDB: true})
	wrapped.ConnPool, wrapped.Statement.ConnPool = sqlFault, sqlFault
	DB = wrapped
	sqlFault.fail.Store(true)
	_, err = ReserveRequestSettlement(t.Context(), spec)
	require.ErrorContains(t, err, "lost COMMIT")
	DB = db
	_, err = ReserveRequestSettlement(t.Context(), spec)
	require.NoError(t, err)
	assert.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
	assert.Equal(t, 80, getTokenFromDB(t, token.Id).RemainQuota)
	actual, err := GetUserQuota(user.Id, true)
	require.NoError(t, err)
	assert.Equal(t, 80, actual, "new admission reads SQL rather than stale quota projections")

	t.Run("mixed_admission", func(t *testing.T) {
		user := createReserveTestUser(t, 100)
		token := createReserveTestToken(t, 100)
		plan := SubscriptionPlan{Title: "mixed-admission", TotalAmount: 10, QuotaResetPeriod: "never", FreeAllowance: true, ApplicableModels: "test-*"}
		require.NoError(t, db.Create(&plan).Error)
		sub := UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 10, AmountUsed: 10, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: true, ApplicableModels: "test-*", AllowWalletOverflow: true}
		require.NoError(t, db.Create(&sub).Error)
		require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
		token.UserId = user.Id
		require.NoError(t, populateUserCache(user))
		_, err := cacheInitToken(token)
		require.NoError(t, err)
		fault.entered, fault.resume = make(chan struct{}), make(chan struct{})
		fault.pause.Store(true)
		release := sync.OnceFunc(func() { close(fault.resume) })
		done := make(chan struct{})
		var reserveErr error
		go func() {
			_, reserveErr = ReserveRequestSettlement(t.Context(), RequestReservation{
				RequestID: "mixed-" + common.GetUUID(), UserID: user.Id, TokenID: token.Id,
				Funding: "wallet", StartedAt: common.GetTimestamp(), Target: 80, RequireQuota: true,
			})
			close(done)
		}()
		defer func() { release(); <-done }()
		select {
		case <-fault.entered:
		case <-done:
			t.Fatalf("reservation did not reach cache projection: %v", reserveErr)
		case <-t.Context().Done():
			t.Fatal("reservation did not reach cache projection")
		}
		// The SQL commit has deducted 80, while both Redis projections still
		// contain 100. Legacy image/task reservations must consult that same SQL.
		assert.Equal(t, 20, getUserQuotaFromDB(t, user.Id))
		assert.Equal(t, 20, getTokenFromDB(t, token.Id).RemainQuota)
		cachedUser, err := GetUserCache(user.Id)
		require.NoError(t, err)
		assert.Equal(t, 100, cachedUser.Quota)
		cachedToken, err := cacheGetTokenByKey(token.Key)
		require.NoError(t, err)
		assert.Equal(t, 100, cachedToken.RemainQuota)
		reserved, err := TryReserveUserQuota(user.Id, 50)
		require.NoError(t, err)
		assert.False(t, reserved, "legacy wallet admission must reject stale Redis quota")
		reserved, err = TryReserveTokenQuota(token.Id, token.Key, 50, false)
		require.NoError(t, err)
		assert.False(t, reserved, "legacy token admission must reject stale Redis quota")
		_, err = UpdateFreeAllowanceFunding("mixed-free-"+common.GetUUID(), user.Id, "test-model", 50, "reserve")
		assert.ErrorIs(t, err, ErrFreeAllowanceWalletInsufficient, "legacy free allowance overflow must share SQL wallet admission")
		assert.Equal(t, 20, getUserQuotaFromDB(t, user.Id))
		assert.Equal(t, 20, getTokenFromDB(t, token.Id).RemainQuota)
		release()
		<-done
		require.NoError(t, reserveErr)
		cachedUser, err = GetUserCache(user.Id)
		require.NoError(t, err)
		assert.Equal(t, 20, cachedUser.Quota)
		cachedToken, err = cacheGetTokenByKey(token.Key)
		require.NoError(t, err)
		assert.Equal(t, 20, cachedToken.RemainQuota)
	})

	for _, account := range []string{"wallet", "token"} {
		t.Run("legacy_"+account, func(t *testing.T) {
			user := createReserveTestUser(t, 100)
			token := createReserveTestToken(t, 100)
			require.NoError(t, populateUserCache(user))
			_, err := cacheInitToken(token)
			require.NoError(t, err)
			reserve := func(quota int) (bool, error) {
				if account == "wallet" {
					return TryReserveUserQuota(user.Id, quota)
				}
				return TryReserveTokenQuota(token.Id, token.Key, quota, false)
			}
			read := func() (int, int) {
				if account == "wallet" {
					cached, err := GetUserCache(user.Id)
					require.NoError(t, err)
					return getUserQuotaFromDB(t, user.Id), cached.Quota
				}
				cached, err := cacheGetTokenByKey(token.Key)
				require.NoError(t, err)
				return getTokenFromDB(t, token.Id).RemainQuota, cached.RemainQuota
			}
			for _, amount := range []int{-1, 0} {
				reserved, err := reserve(amount)
				if amount < 0 {
					require.Error(t, err)
					assert.False(t, reserved)
				} else {
					require.NoError(t, err)
					assert.True(t, reserved)
				}
			}
			injected := errors.New("injected conditional reservation failure")
			var failSQL atomic.Bool
			callback := "test:mixed_admission:" + account
			require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
				if failSQL.CompareAndSwap(true, false) {
					tx.AddError(injected)
				}
			}))
			defer func() { assert.NoError(t, db.Callback().Update().Remove(callback)) }()
			failSQL.Store(true)
			reserved, err := reserve(10)
			require.ErrorIs(t, err, injected)
			assert.False(t, reserved)
			assert.False(t, failSQL.Load(), "failure must reach the real SQL write")
			durable, projected := read()
			assert.Equal(t, 100, durable)
			assert.Equal(t, 100, projected, "failed SQL must not change the cache")
			reserved, err = reserve(10)
			require.NoError(t, err)
			assert.True(t, reserved)
			durable, projected = read()
			assert.Equal(t, 90, durable)
			assert.Equal(t, 90, projected)
			fault.fail.Store(true)
			reserved, err = reserve(10)
			require.NoError(t, err, "lost projection ACK must not undo or replay a SQL debit")
			assert.True(t, reserved)
			assert.False(t, fault.fail.Load())
			durable, projected = read()
			assert.Equal(t, 80, durable)
			assert.Equal(t, 80, projected)
			reserved, err = reserve(81)
			require.NoError(t, err)
			assert.False(t, reserved)
			durable, projected = read()
			assert.Equal(t, 80, durable)
			assert.Equal(t, 80, projected)
		})
	}
	for _, tc := range []struct {
		name              string
		callerUnlimited   bool
		databaseUnlimited bool
		remain            int
		allowed           bool
	}{
		{"stale_unlimited", true, false, 20, false},
		{"stale_limited", false, true, -10, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			token := createReserveTestToken(t, tc.remain)
			require.NoError(t, db.Model(&token).Update("unlimited_quota", tc.databaseUnlimited).Error)
			token.UnlimitedQuota = tc.callerUnlimited
			_, err := cacheInitToken(token)
			require.NoError(t, err)
			reserved, err := TryReserveTokenQuota(token.Id, token.Key, 50, tc.callerUnlimited)
			require.NoError(t, err)
			require.Equal(t, tc.allowed, reserved, "SQL token metadata must decide admission")
			wantRemain, wantUsed := tc.remain, 0
			if tc.allowed {
				wantRemain -= 50
				wantUsed = 50
			}
			saved := getTokenFromDB(t, token.Id)
			assert.Equal(t, wantRemain, saved.RemainQuota)
			assert.Equal(t, wantUsed, saved.UsedQuota)
			cached, err := cacheGetTokenByKey(token.Key)
			require.NoError(t, err)
			assert.Equal(t, wantRemain, cached.RemainQuota)
			if !tc.allowed {
				return
			}
			fault.fail.Store(true)
			reserved, err = TryReserveTokenQuota(token.Id, token.Key, 10, tc.callerUnlimited)
			require.NoError(t, err, "lost cache ACK must not replay the SQL debit")
			require.True(t, reserved)
			assert.False(t, fault.fail.Load())
			assert.Equal(t, wantRemain-10, getTokenFromDB(t, token.Id).RemainQuota)
			cached, err = cacheGetTokenByKey(token.Key)
			require.NoError(t, err)
			assert.Equal(t, wantRemain-10, cached.RemainQuota)

			injected := errors.New("injected committed token reservation ACK loss")
			var loseSQLReply atomic.Bool
			callback := "test:unlimited_admission_ack"
			require.NoError(t, db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register(callback, func(tx *gorm.DB) {
				if tx.Statement.Table == "tokens" && loseSQLReply.CompareAndSwap(true, false) {
					tx.AddError(injected)
				}
			}))
			defer func() { assert.NoError(t, db.Callback().Update().Remove(callback)) }()
			loseSQLReply.Store(true)
			_, err = TryReserveTokenQuota(token.Id, token.Key, 10, tc.callerUnlimited)
			require.ErrorIs(t, err, injected)
			assert.False(t, loseSQLReply.Load(), "failure must follow the SQL commit")
			saved = getTokenFromDB(t, token.Id)
			assert.Equal(t, wantRemain-20, saved.RemainQuota, "ambiguous SQL ACK must not blindly repeat an incremental debit")
			assert.Equal(t, wantUsed+20, saved.UsedQuota)
			cached, err = cacheGetTokenByKey(token.Key)
			require.NoError(t, err)
			assert.Equal(t, wantRemain-10, cached.RemainQuota, "unconfirmed SQL commit must not project a guessed debit")
		})
	}
	t.Run("legacy_free_allowance", func(t *testing.T) {
		user := createReserveTestUser(t, 100)
		plan := SubscriptionPlan{Title: "legacy-free", TotalAmount: 10, QuotaResetPeriod: "never", FreeAllowance: true, ApplicableModels: "test-*"}
		require.NoError(t, db.Create(&plan).Error)
		sub := UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 10, AmountUsed: 10, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: true, ApplicableModels: "test-*", AllowWalletOverflow: true}
		require.NoError(t, db.Create(&sub).Error)
		require.NoError(t, populateUserCache(user))
		id := "legacy-free-" + common.GetUUID()
		injected := errors.New("injected free allowance record failure")
		var failSQL atomic.Bool
		callback := "test:mixed_admission:free_allowance"
		require.NoError(t, db.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "subscription_pre_consume_records" && failSQL.CompareAndSwap(true, false) {
				tx.AddError(injected)
			}
		}))
		defer func() { assert.NoError(t, db.Callback().Create().Remove(callback)) }()
		failSQL.Store(true)
		_, err := UpdateFreeAllowanceFunding(id, user.Id, "test-model", 10, "reserve")
		require.ErrorIs(t, err, injected)
		assert.False(t, failSQL.Load(), "failure must occur after the transactional wallet debit")
		assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
		cached, err := GetUserCache(user.Id)
		require.NoError(t, err)
		assert.Equal(t, 100, cached.Quota)
		fault.fail.Store(true)
		for range 2 {
			_, err = UpdateFreeAllowanceFunding(id, user.Id, "test-model", 10, "reserve")
			require.NoError(t, err, "cache acknowledgement loss must not undo or replay committed funding")
			assert.Equal(t, 90, getUserQuotaFromDB(t, user.Id))
			cached, err = GetUserCache(user.Id)
			require.NoError(t, err)
			assert.Equal(t, 90, cached.Quota)
		}
		assert.False(t, fault.fail.Load())
		for range 2 {
			_, err = UpdateFreeAllowanceFunding(id, user.Id, "test-model", 0, "refund")
			require.NoError(t, err)
			assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
			cached, err = GetUserCache(user.Id)
			require.NoError(t, err)
			assert.Equal(t, 100, cached.Quota)
		}
	})
}

// Run beside the primary projection checks using the same real Redis/SQL matrix.
func testSatelliteSettlementCacheRefill(t *testing.T, db *gorm.DB) {
	t.Helper()
	address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
	require.NotEmpty(t, address)
	for _, tc := range []struct {
		name             string
		reserved, actual int
		terminal, refund bool
	}{
		{"reserve", 40, 40, false, false},
		{"terminal_debit", 10, 60, true, false},
		{"terminal_credit", 60, 10, true, false},
		{"refund", 60, 0, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "refill-"+common.GetUUID())
			t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
			client := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
			control := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
			oldClient, oldEnabled, oldBatch := common.RDB, common.RedisEnabled, common.BatchUpdateEnabled
			common.RDB, common.RedisEnabled, common.BatchUpdateEnabled = client, true, false
			t.Cleanup(func() {
				common.RDB, common.RedisEnabled, common.BatchUpdateEnabled = oldClient, oldEnabled, oldBatch
				assert.NoError(t, client.Close())
				assert.NoError(t, control.Close())
			})
			user := createReserveTestUser(t, 100)
			token := createReserveTestToken(t, 100)
			require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
			token.UserId = user.Id
			cacheKeys := []string{getUserCacheKey(user.Id), getUserAuthFenceKey(user.Id), getUserAuthVersionKey(user.Id), getTokenCacheKey(token.Key), getTokenCacheFenceKey(token.Key)}
			require.NoError(t, control.Del(t.Context(), cacheKeys...).Err())
			t.Cleanup(func() { assert.NoError(t, control.Del(context.Background(), cacheKeys...).Err()) })
			spec := RequestReservation{RequestID: "refill-" + common.GetUUID(), UserID: user.Id, TokenID: token.Id, Funding: "wallet", StartedAt: common.GetTimestamp(), Target: tc.reserved, RequireQuota: true}
			if tc.terminal {
				_, err := ReserveRequestSettlement(t.Context(), spec)
				require.NoError(t, err)
			}
			want := 100 - tc.actual
			fault := &requestRedisReplyFault{invalidation: true, projectionKey: getUserCacheKey(user.Id)}
			fault.beforeProjection = func() {
				// Another reader refills after the SQL commit but before this
				// caller's cache operation. Expiry, not a wait, opens that window.
				for _, key := range []string{getUserCacheKey(user.Id), getTokenCacheKey(token.Key), getTokenCacheFenceKey(token.Key)} {
					require.NoError(t, control.PExpireAt(t.Context(), key, time.Unix(1, 0)).Err())
				}
				quota, err := GetUserQuota(user.Id, false)
				require.NoError(t, err)
				require.Equal(t, want, quota, "the SQL commit must precede projection")
				cached, err := GetTokenByKey(token.Key, false)
				require.NoError(t, err)
				require.Equal(t, want, cached.RemainQuota)
			}
			client.AddHook(fault)
			fault.fail.Store(true)
			if tc.terminal {
				require.NoError(t, StageRequestSettlement(t.Context(), spec.RequestID, RequestSettlementPayload{Version: 1, Actual: tc.actual, Refund: tc.refund}))
			}
			for range 2 {
				if tc.terminal {
					_, err := ApplyRequestSettlement(t.Context(), spec.RequestID)
					require.NoError(t, err, "a lost invalidation ACK must not replay money")
				} else {
					_, err := ReserveRequestSettlement(t.Context(), spec)
					require.NoError(t, err, "a lost invalidation ACK must not replay money")
				}
			}
			require.True(t, fault.projectionSeen.Load(), "the refill must occur before the cache operation")
			quota, err := GetUserQuota(user.Id, false)
			require.NoError(t, err)
			assert.Equal(t, want, quota, "old readers must not see this charge or credit projected twice")
			cached, err := GetTokenByKey(token.Key, false)
			require.NoError(t, err)
			assert.Equal(t, want, cached.RemainQuota)
			assert.Equal(t, tc.actual, cached.UsedQuota)
			assert.Equal(t, want, getUserQuotaFromDB(t, user.Id))
			assert.Equal(t, want, getTokenFromDB(t, token.Id).RemainQuota)
			require.False(t, fault.fail.Load(), "the real Redis invalidation must lose its acknowledgement")
		})
	}
}

func assertRequestSettlementIndexes(t *testing.T, db *gorm.DB) {
	t.Helper()
	indexes, err := db.Migrator().GetIndexes(&RequestSettlement{})
	require.NoError(t, err)
	byName := make(map[string]gorm.Index, len(indexes))
	for _, index := range indexes {
		byName[index.Name()] = index
	}
	for name, expected := range map[string][]string{
		"idx_request_settlement_pending":            {"state", "log_delivered", "created_at"},
		"idx_request_settlement_subscription_state": {"subscription_id", "state"},
	} {
		index, exists := byName[name]
		require.True(t, exists, "missing financial index %s", name)
		var columns []string
		if db.Dialector.Name() == "postgres" {
			// The PostgreSQL driver's GetIndexes does not retain key order.
			require.NoError(t, db.Raw(`
SELECT attribute.attname
FROM pg_catalog.pg_index AS index_meta
CROSS JOIN LATERAL unnest(index_meta.indkey) WITH ORDINALITY AS index_column(attnum, ordinal_position)
JOIN pg_catalog.pg_attribute AS attribute
  ON attribute.attrelid = index_meta.indrelid AND attribute.attnum = index_column.attnum
WHERE index_meta.indexrelid = to_regclass(?)
ORDER BY index_column.ordinal_position`, name).Scan(&columns).Error)
		} else {
			columns = index.Columns()
		}
		assert.Equal(t, expected, columns, name)
		unique, known := index.Unique()
		require.True(t, known, name)
		assert.False(t, unique, "grant/state and pending indexes are not identity constraints")
	}
}

func testObservedRequestTerminals(t *testing.T, db, separateLogs *gorm.DB) {
	t.Helper()
	require.NoError(t, db.AutoMigrate(&DailyQuotaHistoryState{}))
	previousJournal := requestIntentStore.Load()
	t.Cleanup(func() { requestIntentStore.Store(previousJournal); DB, LOG_DB = db, db })
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	t.Run("version_contract", func(t *testing.T) {
		legacy := RequestSettlementPayload{Version: 1, Actual: 7, ChannelID: 3, CountUsage: true, DailyQuota: true}
		const legacyBytes = `{"Version":1,"Actual":7,"ChannelID":3,"CountUsage":true,"DailyQuota":true,"Refund":false,"Log":null}`
		raw, err := common.Marshal(legacy)
		require.NoError(t, err)
		assert.Equal(t, legacyBytes, string(raw))
		intent, err := NewRequestSettlementIntent("compat-v1", legacy)
		require.NoError(t, err)
		raw, err = common.Marshal(intent)
		require.NoError(t, err)
		assert.Equal(t, `{"Version":1,"RequestID":"compat-v1","Actual":7,"ChannelID":3,"CountUsage":true,"DailyQuota":true,"Refund":false,"ObservedUsage":null,"Log":null}`, string(raw))
		_, hash, err := requestIntentBytes(intent)
		require.NoError(t, err)
		assert.Equal(t, fmt.Sprintf("%x", sha256.Sum256([]byte(legacyBytes))), hash)
		legacy.ObservedUsage = &RequestSettlementUsage{PromptTokens: 5, CompletionTokens: 2}
		turn, err := NewRequestRealtimeIntent("compat-rt", 1, "turn", 7, legacy)
		require.NoError(t, err, "Realtime remains a version-one contract")
		// Freeze the pre-V2 financial bytes as well as the disk envelope. A
		// default-false marker must not alter an already-issued Realtime hash.
		const legacyRealtimePayload = `{"Version":1,"Actual":7,"ChannelID":3,"CountUsage":true,"DailyQuota":true,"Refund":false,"ObservedUsage":{"PromptTokens":5,"CompletionTokens":2},"RealtimeSequence":1,"Log":null}`
		const legacyRealtimeIntent = `{"Version":1,"RequestID":"compat-rt","Actual":7,"ChannelID":3,"CountUsage":true,"DailyQuota":true,"Refund":false,"ObservedUsage":{"PromptTokens":5,"CompletionTokens":2},"Log":null,"RealtimeSequence":1,"Realtime":{"Sequence":1,"TurnID":"9b473845f684444f80a26586ae298d2ba491752cc70b893cc653d943b6fa2ac2","TurnQuota":7}}`
		const legacyRealtimeHash = "4ec0335c4a5a54914056fa29bf6ed5e13d91bad8ea174f3f0752ac3b734f1620"
		const legacyRealtimeEnvelope = `{"Intent":` + legacyRealtimeIntent + `,"Hash":"` + legacyRealtimeHash + `"}`
		raw, err = common.Marshal(turn.Payload())
		require.NoError(t, err)
		assert.Equal(t, legacyRealtimePayload, string(raw))
		raw, err = common.Marshal(turn)
		require.NoError(t, err)
		assert.Equal(t, legacyRealtimeIntent, string(raw))
		raw, hash, err = requestIntentBytes(turn)
		require.NoError(t, err)
		assert.Equal(t, legacyRealtimeHash, hash)
		assert.Equal(t, legacyRealtimeEnvelope, string(raw))

		user := createReserveTestUser(t, 100)
		token := createReserveTestToken(t, 100)
		require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
		id := "observed-contract-" + common.GetUUID()
		spec := RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: "wallet", StartedAt: common.GetTimestamp(), Target: 20, RequireQuota: true}
		_, err = ReserveRequestSettlement(t.Context(), spec)
		require.NoError(t, err)
		valid := RequestSettlementPayload{Version: 2, Actual: 40, ActualObserved: true, CountUsage: true, ObservedUsage: &RequestSettlementUsage{PromptTokens: 30, CompletionTokens: 10}, Log: &Log{UserId: user.Id, TokenId: token.Id, RequestId: id, Type: LogTypeConsume, Quota: 40, PromptTokens: 30, CompletionTokens: 10}}
		for _, invalid := range []string{"v1_marker", "v2_unmarked", "missing_usage_with_log", "negative_usage", "prompt_mismatch", "completion_mismatch", "refund", "realtime_sequence"} {
			payload := valid
			switch invalid {
			case "v1_marker":
				payload.Version = 1
			case "v2_unmarked":
				payload.ActualObserved = false
			case "missing_usage_with_log":
				payload.ObservedUsage = nil
			case "negative_usage":
				payload.ObservedUsage = &RequestSettlementUsage{PromptTokens: -1}
			case "prompt_mismatch":
				payload.ObservedUsage = &RequestSettlementUsage{PromptTokens: 31, CompletionTokens: 10}
			case "completion_mismatch":
				payload.ObservedUsage = &RequestSettlementUsage{PromptTokens: 30, CompletionTokens: 11}
			case "refund":
				payload.Actual, payload.Refund, payload.CountUsage, payload.Log = 0, true, false, nil
			case "realtime_sequence":
				payload.RealtimeSequence = 1
			}
			_, err := NewRequestSettlementIntent(id, payload)
			require.Error(t, err, invalid)
			require.Error(t, StageRequestSettlement(t.Context(), id, payload), invalid)
		}
		for _, mutation := range []string{"log_usage", "realtime"} {
			mutated, err := NewRequestSettlementIntent(id, valid)
			require.NoError(t, err)
			if mutation == "log_usage" {
				mutated.Log.PromptTokens++
			} else {
				mutated.Realtime = &RequestRealtimeCheckpoint{Sequence: 1, TurnID: strings.Repeat("a", 64), TurnQuota: 40}
			}
			require.Error(t, StageRequestSettlementIntent(t.Context(), mutated, nil), "mutated intent must be validated even without a diagnostic log: %s", mutation)
		}
		var parent RequestSettlement
		require.NoError(t, db.First(&parent, "request_id = ?", id).Error)
		assert.Equal(t, "reserved", parent.State)
		assert.Empty(t, parent.PayloadHash)
		spec.RequestID, spec.Realtime, spec.Target = id+"-rt", true, 0
		_, err = ReserveRequestSettlement(t.Context(), spec)
		require.NoError(t, err)
		valid.Log = nil
		require.ErrorIs(t, StageRequestSettlement(t.Context(), spec.RequestID, valid), ErrRequestSettlementConflict)
		_, err = NewRequestRealtimeIntent(id, 1, "turn", 40, valid)
		require.Error(t, err, "ordinary V2 must not become a Realtime checkpoint")
		assert.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
		assert.Equal(t, 80, getTokenFromDB(t, token.Id).RemainQuota)
		content, err := common.Marshal([]*common.Message{common.NewMessage("diagnostic-only-secret")})
		require.NoError(t, err)
		diagnostic := valid
		diagnostic.Log = &Log{UserId: user.Id, TokenId: token.Id, RequestId: id, Type: LogTypeConsume, Quota: 40, PromptTokens: 30, CompletionTokens: 10, Content: string(content), Other: `{"billing_source":"wallet","model_ratio":1,"diagnostic":{"duration_ms":123}}`}
		canonical, err := NewRequestSettlementIntent(id, diagnostic)
		require.NoError(t, err)
		_, financialHash, err := requestIntentBytes(canonical)
		require.NoError(t, err)
		require.NoError(t, StageRequestSettlement(t.Context(), id, diagnostic))
		require.NoError(t, db.First(&parent, "request_id = ?", id).Error)
		assert.Equal(t, financialHash, parent.PayloadHash)
		assert.NotContains(t, parent.Payload, "diagnostic-only-secret")
		assert.NotContains(t, parent.Payload, "duration_ms")
		var enhanced Log
		require.NoError(t, common.UnmarshalJsonStr(parent.LogPayload, &enhanced))
		assert.Equal(t, diagnostic.Log.Content, enhanced.Content)
		assert.Equal(t, diagnostic.Log.Other, enhanced.Other)
		changedLog := *diagnostic.Log
		changedLog.Content, changedLog.Other = "different diagnostic", `{"billing_source":"wallet","model_ratio":1,"diagnostic":{"duration_ms":999}}`
		diagnostic.Log = &changedLog
		require.NoError(t, StageRequestSettlement(t.Context(), id, diagnostic), "diagnostics cannot change the financial identity")
		require.NoError(t, db.First(&parent, "request_id = ?", id).Error)
		assert.Equal(t, financialHash, parent.PayloadHash)
		changedLog.Other = `{"billing_source":"wallet","model_ratio":2}`
		require.ErrorIs(t, StageRequestSettlement(t.Context(), id, diagnostic), ErrRequestSettlementConflict, "fixed billing facts remain part of the identity")
	})
	testDurableRequestTerminalLayouts(t, db, separateLogs, 2)
}

func testDurableRequestTerminalLayouts(t *testing.T, db, separateLogs *gorm.DB, version int) {
	t.Helper()
	require.NoError(t, db.AutoMigrate(&DailyQuotaHistoryState{}))
	previousJournal := requestIntentStore.Load()
	t.Cleanup(func() { requestIntentStore.Store(previousJournal); DB, LOG_DB = db, db })
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	scenarios := []string{"paid_ack", "free_no_overflow", "free_overflow", "paid_reset", "free_reset", "no_log", "identity", "journal_recovery"}
	if version == 1 {
		scenarios = []string{"paid_ack", "free_no_overflow", "free_overflow", "paid_reset", "free_reset", "free_due_reset", "no_log", "zero_terminal", "journal_recovery"}
	}
	for _, layout := range []string{"shared", "separate"} {
		t.Run(layout, func(t *testing.T) {
			for _, scenario := range scenarios {
				t.Run(scenario, func(t *testing.T) {
					logDB := db
					if layout == "separate" {
						logDB = separateLogs
					}
					funding := "subscription"
					if strings.HasPrefix(scenario, "free_") {
						funding = "free_allowance"
					}
					if scenario == "no_log" {
						funding = "wallet"
					}
					testDurableRequestTerminal(t, db, logDB, scenario, funding, version)
					if scenario == "identity" || version == 1 && (scenario == "zero_terminal" || scenario == "journal_recovery") {
						testDurableRequestTerminal(t, db, logDB, scenario, "free_allowance", version)
					}
				})
			}
		})
	}
}

func testDurableRequestTerminal(t *testing.T, db, logDB *gorm.DB, scenario, funding string, version int) {
	t.Helper()
	DB, LOG_DB = db, logDB
	t.Cleanup(func() { DB, LOG_DB = db, db })
	actual, prompt, completion := 40, 30, 10
	if scenario == "zero_terminal" {
		actual, prompt, completion = 0, 0, 0
	}
	user := createReserveTestUser(t, 100)
	require.NoError(t, db.Model(&user).Update("daily_quota_limit", 30).Error)
	token := createReserveTestToken(t, 100)
	require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
	channel := Channel{Name: "observed-terminal", Key: "unused"}
	require.NoError(t, db.Create(&channel).Error)
	var sub UserSubscription
	if funding != "wallet" {
		free := funding == "free_allowance"
		plan := SubscriptionPlan{Title: "observed-terminal", TotalAmount: 30, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "test-*"}
		if scenario == "free_due_reset" {
			plan.QuotaResetPeriod, plan.QuotaResetCustomSeconds = SubscriptionResetCustom, 3600
		}
		require.NoError(t, db.Create(&plan).Error)
		sub = UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 30, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: free, ApplicableModels: "test-*", AllowWalletOverflow: scenario == "free_overflow" || scenario == "free_due_reset"}
		if scenario == "free_due_reset" {
			sub.StartTime, sub.LastResetTime = common.GetTimestamp()-7200, common.GetTimestamp()-7200
			sub.NextResetTime = common.GetTimestamp() + 3600
		}
		require.NoError(t, db.Create(&sub).Error)
	}
	id := "observed-" + common.GetUUID()
	spec := RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: funding, ModelName: "test-model", StartedAt: common.GetTimestamp(), Target: 20, RequireQuota: true}
	state := DailyQuotaHistoryState{NodeID: "primary", ReadyDay: DailyQuotaDay(spec.StartedAt), ProjectionReady: true}
	require.NoError(t, db.Where("node_id = ?", state.NodeID).Assign(state).FirstOrCreate(&state).Error)
	_, err := ReserveRequestSettlement(t.Context(), spec)
	require.NoError(t, err)
	_, err = StageDailyQuotaOperation(t.Context(), id, user.Id, spec.StartedAt, "reserve", 20)
	require.NoError(t, err)
	if funding != "wallet" && !sub.AllowWalletOverflow {
		more := spec
		more.Target = 40
		_, err = ReserveRequestSettlement(t.Context(), more)
		require.Error(t, err, "observed terminal accounting must not relax further admission")
		more.RequestID += "-new"
		_, err = ReserveRequestSettlement(t.Context(), more)
		require.Error(t, err, "an unadmitted request cannot exceed the grant")
		var rejected int64
		require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", more.RequestID).Count(&rejected).Error)
		assert.Zero(t, rejected)
	}
	wantDailyRevision := int64(2)
	if scenario == "paid_ack" || version == 1 && scenario == "free_no_overflow" {
		spec.Target = 25
		_, err = ReserveRequestSettlement(t.Context(), spec)
		require.NoError(t, err)
		_, err = StageDailyQuotaOperation(t.Context(), id, user.Id, spec.StartedAt, "reserve", 25)
		require.NoError(t, err)
		wantDailyRevision = 3
	}
	if scenario == "paid_reset" || scenario == "free_reset" {
		require.NoError(t, db.Model(&sub).Updates(map[string]any{"amount_used": 3, "reset_generation": 1}).Error)
	}
	if scenario == "free_due_reset" {
		sub.NextResetTime = common.GetTimestamp() - 1
		require.NoError(t, db.Model(&sub).Update("next_reset_time", sub.NextResetTime).Error)
	}
	periodStart, periodNext, generation := sub.LastResetTime, sub.NextResetTime, sub.ResetGeneration
	payload := RequestSettlementPayload{Version: version, ActualObserved: version == 2, Actual: actual, ChannelID: channel.Id, CountUsage: true, DailyQuota: true, ObservedUsage: &RequestSettlementUsage{PromptTokens: prompt, CompletionTokens: completion}, Log: &Log{UserId: user.Id, TokenId: token.Id, ChannelId: channel.Id, RequestId: id, Type: LogTypeConsume, CreatedAt: spec.StartedAt, ModelName: "test-model", Quota: actual, PromptTokens: prompt, CompletionTokens: completion, Other: "{}"}}
	if version == 1 {
		payload.Log.Other = `{"admin_info":{"local_count_tokens":true,"cost_unconfirmed":true}}`
	}
	if scenario == "no_log" {
		payload.Log = nil
		if version == 1 {
			payload.ObservedUsage = nil
		}
	}
	rawPayload, err := common.Marshal(payload)
	require.NoError(t, err)
	if version == 1 {
		assert.NotContains(t, string(rawPayload), `"ActualObserved"`)
	}
	intent, err := NewRequestSettlementIntent(id, payload)
	require.NoError(t, err)
	assert.Equal(t, version, intent.Version)
	assert.Equal(t, version == 2, intent.ActualObserved)
	_, expectedHash, err := requestIntentBytes(intent)
	require.NoError(t, err)
	if version == 1 && scenario != "journal_recovery" {
		expectedHash = fmt.Sprintf("%x", sha256.Sum256(rawPayload))
	}
	if scenario == "journal_recovery" {
		directory := t.TempDir()
		t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", directory)
		require.NoError(t, InitRequestSettlementJournal())
		require.NoError(t, publishRequestSettlementIntentForTest(intent))
		const callback = "test:observed-journal-sql-failure"
		require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
			if tx.Statement.Table == "request_settlements" {
				tx.AddError(errors.New("observed SQL unavailable"))
			}
		}))
		err = StageRequestSettlementIntent(t.Context(), intent, payload.Log)
		require.NoError(t, db.Callback().Update().Remove(callback))
		require.ErrorContains(t, err, "observed SQL unavailable")
		journalName := requestIntentFilename(intent)
		saved, err := os.ReadFile(filepath.Join(directory, journalName[:1], journalName+".json"))
		require.NoError(t, err)
		var envelope requestIntentEnvelope
		require.NoError(t, common.Unmarshal(saved, &envelope))
		assert.Equal(t, expectedHash, envelope.Hash)
		assert.Equal(t, version, envelope.Intent.Version)
		assert.Equal(t, version == 2, envelope.Intent.ActualObserved)
		input := filepath.Join(t.TempDir(), "observed-fixture.json")
		raw, err := common.Marshal(intent)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(input, raw, 0600))
		executable, err := os.Executable()
		require.NoError(t, err)
		engine := db.Dialector.Name()
		dsn, logDSN := os.Getenv("TEST_MYSQL_DSN"), os.Getenv("TEST_MYSQL_LOG_DSN")
		if engine == "postgres" {
			dsn, logDSN = os.Getenv("TEST_POSTGRES_DSN"), os.Getenv("TEST_POSTGRES_LOG_DSN")
		}
		if engine == "sqlite" {
			dsn, logDSN = db.Dialector.(*sqlite.Dialector).DSN, logDB.Dialector.(*sqlite.Dialector).DSN
		}
		if logDB == db {
			logDSN = dsn
		}
		command := exec.CommandContext(t.Context(), executable, "-test.run=^TestRequestSettlementIntentProcess$", "-test.count=1")
		command.Env = append(os.Environ(), "REQUEST_SETTLEMENT_ENABLED=false", "TEST_REQUEST_INTENT_PROCESS_INPUT="+input, "TEST_REQUEST_INTENT_PROCESS_MODE=recover", "TEST_REQUEST_INTENT_PROCESS_ENGINE="+engine, "TEST_REQUEST_INTENT_PROCESS_MAIN="+dsn, "TEST_REQUEST_INTENT_PROCESS_LOG="+logDSN, "GORACE=atexit_sleep_ms=0")
		output, err := command.CombinedOutput()
		require.NoError(t, err, string(output))
	} else {
		require.NoError(t, StageRequestSettlement(t.Context(), id, payload))
		require.NoError(t, StageRequestSettlement(t.Context(), id, payload))
		if version == 1 {
			var frozen RequestSettlement
			require.NoError(t, db.First(&frozen, "request_id = ?", id).Error)
			assert.Equal(t, string(rawPayload), frozen.Payload, "V1 direct Stage retains its original raw protocol")
			assert.Equal(t, expectedHash, frozen.PayloadHash)
		}
		wrong := payload
		wrong.Actual, wrong.Log = 41, nil
		require.ErrorIs(t, StageRequestSettlement(t.Context(), id, wrong), ErrRequestSettlementConflict)
	}
	if scenario == "identity" {
		other := createReserveTestUser(t, 100)
		require.NoError(t, db.First(&sub, sub.Id).Error)
		anotherSub := sub
		anotherSub.Id = 0
		require.NoError(t, db.Create(&anotherSub).Error)
		type terminalBaselineFault struct {
			model          any
			where, column  string
			key            any
			wrong, correct any
		}
		targets := []terminalBaselineFault{
			{&RequestSettlement{}, "request_id = ?", "user_id", id, other.Id, user.Id},
			{&UserSubscription{}, "id = ?", "user_id", sub.Id, other.Id, user.Id},
			{&SubscriptionPreConsumeRecord{}, "request_id = ?", "user_id", id, other.Id, user.Id},
			{&RequestSettlement{}, "request_id = ?", "subscription_id", id, anotherSub.Id, sub.Id},
			{&SubscriptionPreConsumeRecord{}, "request_id = ?", "user_subscription_id", id, anotherSub.Id, sub.Id},
		}
		status := "consumed"
		if funding == "free_allowance" {
			status = "reserved"
		}
		for _, terminal := range []string{"settled", "refunded"} {
			targets = append(targets, terminalBaselineFault{&SubscriptionPreConsumeRecord{}, "request_id = ?", "status", id, terminal, status})
		}
		if funding == "free_allowance" {
			for _, mismatch := range []struct {
				model          any
				column         string
				wrong, correct int
			}{
				{&SubscriptionPreConsumeRecord{}, "pre_consumed", 21, 20},
				{&SubscriptionPreConsumeRecord{}, "wallet_quota", 1, 0},
				{&RequestSettlement{}, "free_reserved", 19, 20},
				{&RequestSettlement{}, "wallet_reserved", 1, 0},
				{&RequestSettlement{}, "reserved_quota", 21, 20},
			} {
				targets = append(targets, terminalBaselineFault{mismatch.model, "request_id = ?", mismatch.column, id, mismatch.wrong, mismatch.correct})
			}
			// The final wallet case makes both persisted baselines match. A
			// no-overflow grant must still reject a nonzero wallet reservation.
			targets = append(targets, terminalBaselineFault{&SubscriptionPreConsumeRecord{}, "request_id = ?", "matched_wallet_baseline", id, 1, 0})
		}
		for _, target := range targets {
			if target.column == "matched_wallet_baseline" {
				require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", id).Updates(map[string]any{"free_reserved": 19, "wallet_reserved": 1}).Error)
				require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).Updates(map[string]any{"pre_consumed": 19, "wallet_quota": 1}).Error)
			} else {
				require.NoError(t, db.Model(target.model).Where(target.where, target.key).Update(target.column, target.wrong).Error)
			}
			if target.column == "status" && target.wrong == "settled" {
				require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).Update("settled_quota", 40).Error)
			}
			_, err := ApplyRequestSettlement(t.Context(), id)
			require.Error(t, err, "%s: %s", funding, target.column)
			if target.column == "matched_wallet_baseline" {
				require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", id).Updates(map[string]any{"free_reserved": 20, "wallet_reserved": 0}).Error)
				require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).Updates(map[string]any{"pre_consumed": 20, "wallet_quota": 0}).Error)
			} else {
				require.NoError(t, db.Model(target.model).Where(target.where, target.key).Update(target.column, target.correct).Error)
			}
			if target.column == "status" {
				require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", id).Update("settled_quota", 0).Error)
			}
			var pending RequestSettlement
			require.NoError(t, db.First(&pending, "request_id = ?", id).Error)
			assert.Equal(t, "pending", pending.State)
			assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
			assert.Equal(t, 100, getUserQuotaFromDB(t, other.Id))
			assert.Equal(t, 80, getTokenFromDB(t, token.Id).RemainQuota)
			require.NoError(t, db.First(&sub, sub.Id).Error)
			assert.EqualValues(t, 20, sub.AmountUsed)
			require.NoError(t, db.First(&anotherSub, anotherSub.Id).Error)
			assert.EqualValues(t, 20, anotherSub.AmountUsed)
			var daily UserDailyQuota
			require.NoError(t, db.First(&daily, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(spec.StartedAt)).Error)
			assert.Zero(t, daily.Used)
			assert.EqualValues(t, 20, daily.Reserved)
		}
	}
	if scenario == "paid_ack" || version == 1 && scenario == "free_no_overflow" {
		fault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
		wrapped := db.Session(&gorm.Session{Context: t.Context(), NewDB: true})
		wrapped.ConnPool, wrapped.Statement.ConnPool = fault, fault
		DB = wrapped
		fault.fail.Store(true)
		_, err = ApplyRequestSettlement(t.Context(), id)
		DB = db
		require.ErrorContains(t, err, "lost COMMIT")
	}
	for range 2 {
		_, err = ApplyRequestSettlement(t.Context(), id)
		require.NoError(t, err)
		require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
	}
	var settled RequestSettlement
	require.NoError(t, db.First(&settled, "request_id = ?", id).Error)
	assert.Equal(t, "settled", settled.State)
	assert.True(t, settled.LogDelivered)
	assert.Equal(t, actual, settled.ActualQuota)
	assert.Equal(t, expectedHash, settled.PayloadHash, "recovery cannot rewrite the original financial identity")
	wantWallet, wantFree, wantSub := 100, int64(0), int64(actual)
	if funding == "wallet" {
		wantWallet = 100 - actual
	}
	if funding == "free_allowance" {
		wantFree = int64(actual)
	}
	if scenario == "free_overflow" || scenario == "free_due_reset" {
		wantWallet, wantFree, wantSub = 90, 30, 30
	}
	if scenario == "paid_reset" || scenario == "free_reset" {
		wantSub = 3
	}
	assert.Equal(t, wantWallet, getUserQuotaFromDB(t, user.Id))
	assert.EqualValues(t, 100-wantWallet, settled.WalletQuota)
	assert.Equal(t, wantFree, settled.FreeQuota)
	var current User
	require.NoError(t, db.First(&current, user.Id).Error)
	assert.Equal(t, actual, current.UsedQuota)
	assert.Equal(t, 1, current.RequestCount)
	currentToken := getTokenFromDB(t, token.Id)
	assert.Equal(t, 100-actual, currentToken.RemainQuota)
	assert.Equal(t, actual, currentToken.UsedQuota)
	require.NoError(t, db.First(&channel, channel.Id).Error)
	assert.EqualValues(t, actual, channel.UsedQuota)
	if sub.Id > 0 {
		require.NoError(t, db.First(&sub, sub.Id).Error)
		assert.Equal(t, wantSub, sub.AmountUsed)
		if scenario == "free_due_reset" {
			assert.Equal(t, periodStart, sub.LastResetTime)
			assert.Equal(t, periodNext, sub.NextResetTime)
			assert.Equal(t, generation, sub.ResetGeneration, "terminal settlement must not lazily reset the grant")
		}
		var record SubscriptionPreConsumeRecord
		require.NoError(t, db.First(&record, "request_id = ?", id).Error)
		if funding == "subscription" {
			assert.Equal(t, "consumed", record.Status)
			assert.EqualValues(t, 20, record.PreConsumed, "parent cumulative reservation, not this initial record, determines the delta")
		} else {
			assert.Equal(t, "settled", record.Status)
			assert.EqualValues(t, actual, record.SettledQuota)
		}
	}
	var daily UserDailyQuota
	require.NoError(t, db.First(&daily, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(spec.StartedAt)).Error)
	assert.EqualValues(t, actual, daily.Used)
	assert.Zero(t, daily.Reserved)
	_, err = StageDailyQuotaOperation(t.Context(), id+"-after", user.Id, spec.StartedAt, "reserve", 1)
	if actual > 30 {
		require.ErrorIs(t, err, ErrDailyQuotaExceeded, "terminal overage does not authorize another request")
	} else {
		require.NoError(t, err, "zero-cost terminal is not an exhausted budget")
		_, err = StageDailyQuotaOperation(t.Context(), id+"-after", user.Id, spec.StartedAt, "release", 0)
		require.NoError(t, err)
	}
	var operation DailyQuotaOutbox
	require.NoError(t, db.First(&operation, "request_id = ?", id).Error)
	assert.Equal(t, wantDailyRevision, operation.Revision)
	var logs []Log
	require.NoError(t, logDB.Where("request_id = ?", id).Find(&logs).Error)
	if scenario == "no_log" {
		assert.Empty(t, logs)
	} else {
		require.Len(t, logs, 1)
		assert.Equal(t, actual, logs[0].Quota)
		assert.Equal(t, prompt, logs[0].PromptTokens)
		assert.Equal(t, completion, logs[0].CompletionTokens)
		if version == 1 {
			var metadata struct {
				Admin struct {
					LocalCount bool `json:"local_count_tokens"`
					Verified   bool `json:"upstream_usage_verified"`
				} `json:"admin_info"`
			}
			require.NoError(t, common.UnmarshalJsonStr(logs[0].Other, &metadata))
			assert.True(t, metadata.Admin.LocalCount)
			assert.False(t, metadata.Admin.Verified, "estimated terminal usage must not become verified upstream usage")
		}
	}
}

// Financial restart cases use the same real databases as reservation/apply.
func testRequestSettlementIntents(t *testing.T, db, separateLogs *gorm.DB) {
	t.Helper()
	previousJournal := requestIntentStore.Load()
	t.Cleanup(func() { requestIntentStore.Store(previousJournal); DB, LOG_DB = db, db })
	t.Setenv("SATELLITE_ROLE", "primary")
	for _, layout := range []string{"shared", "separate"} {
		t.Run(layout, func(t *testing.T) {
			for _, scenario := range []string{"observed_usage", "file_sync_failure", "rename_failure", "directory_sync_failure", "sql_failure", "sql_ack", "concurrent_recovery", "disabled_recovery", "conflict", "corrupt_record", "capacity", "double_failure", "enhanced_log", "invalid_enhanced_log", "enhanced_replay", "process_restart", "active_owner", "active_owner_satellite", "diagnostic_hash", "invalid_optional_fact"} {
				t.Run(scenario, func(t *testing.T) {
					DB, LOG_DB = db, db
					if layout == "separate" {
						LOG_DB = separateLogs
					}
					logDB := LOG_DB
					t.Setenv("SATELLITE_ROLE", "primary")
					if scenario == "active_owner_satellite" {
						t.Setenv("SATELLITE_ROLE", "satellite")
						t.Setenv("SATELLITE_NODE_ID", "terminal-owner-test")
					}
					t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
					directory := t.TempDir()
					t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", directory)
					require.NoError(t, InitRequestSettlementJournal())
					user := createReserveTestUser(t, 100)
					token := createReserveTestToken(t, 100)
					require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
					id := "terminal-" + common.GetUUID()
					_, err := ReserveRequestSettlement(t.Context(), RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: "wallet", StartedAt: common.GetTimestamp(), Target: 10, RequireQuota: true})
					require.NoError(t, err)
					payload := RequestSettlementPayload{Version: 1, Actual: 20, CountUsage: true, Log: &Log{UserId: user.Id, TokenId: token.Id, RequestId: id, Type: LogTypeConsume, CreatedAt: common.GetTimestamp(), ModelName: "fixed-model", Quota: 20, PromptTokens: 15, CompletionTokens: 5, Content: "PRIVATE_REQUEST_BODY", Other: `{"cache_tokens":7,"cache_creation_tokens":2,"billing_source":"wallet","billing_tokens":{"p":8,"c":5,"cr":7},"admin_info":{"cost":{"cost_quota":3,"revenue_quota":20,"profit_quota":17,"estimated":true},"official_usage_key_identity":"fixed-key-digest","upstream_usage_verified":true,"trace_id":"trace-link","request_body":"PRIVATE_REQUEST_BODY"},"plugin":{"body":"PRIVATE_REQUEST_BODY"}}`}}
					if scenario == "invalid_optional_fact" {
						other := NewLogOther()
						other.SetPublic("cache_tokens", 7)
						other.SetPublic("cache_creation_tokens", 2)
						other.SetPublic("billing_tokens", map[string]any{"p": 8, "c": 5, "cr": 7})
						other.SetAdmin("cost", map[string]any{"cost_quota": 3, "revenue_quota": 20, "profit_quota": 17, "estimated": true})
						other.SetAdmin("official_usage_key_identity", "fixed-key-digest")
						other.SetAdmin("key_routing", func() {})
						payload.Log.Other = requestSettlementLogOther(other, false)
					}
					intent, err := NewRequestSettlementIntent(id, payload)
					require.NoError(t, err)
					if scenario == "diagnostic_hash" {
						changed := *payload.Log
						changed.UseTime = 19
						changed.IsStream = true
						changed.UpstreamRequestId = "different-upstream-diagnostic"
						var other map[string]any
						require.NoError(t, common.UnmarshalJsonStr(changed.Other, &other))
						other["frt"] = 123
						other["client_tool"] = "different-client"
						other["request_path"] = "/v1/test"
						other["stream_status"] = map[string]any{"status": "different"}
						other["admin_info"].(map[string]any)["trace_id"] = "different-trace"
						raw, err := common.Marshal(other)
						require.NoError(t, err)
						changed.Other = string(raw)
						_, hash, err := requestIntentBytes(intent)
						require.NoError(t, err)
						assert.True(t, requestIntentLogMatches(id, intent.Payload(), &changed, hash), "pure diagnostics cannot change financial ownership")
						other["root_info"] = map[string]any{"node_name": "other-billing-owner"}
						raw, err = common.Marshal(other)
						require.NoError(t, err)
						changed.Other = string(raw)
						assert.False(t, requestIntentLogMatches(id, intent.Payload(), &changed, hash), "node ownership is a financial identity")
					}

					digest := fmt.Sprintf("%x", sha256.Sum256([]byte(id)))
					path := filepath.Join(directory, digest[:1], digest+".json")
					journal := requestIntentStore.Load()
					faulty := *journal
					switch scenario {
					case "file_sync_failure", "double_failure":
						faulty.syncFile = func(*os.File) error { return syscall.ENOSPC }
					case "rename_failure":
						faulty.rename = func(*os.Root, string, string) error { return syscall.EIO }
					case "directory_sync_failure":
						faulty.syncDirectory = func(*os.Root) error { return syscall.EIO }
					case "capacity":
						for i := range requestIntentShardLimit {
							require.NoError(t, os.WriteFile(filepath.Join(directory, digest[:1], fmt.Sprintf("retained-%04d.bad", i)), nil, 0600))
						}
					}
					requestIntentStore.Store(&faulty)
					if scenario == "process_restart" {
						input := filepath.Join(t.TempDir(), "financial-fixture.json")
						raw, err := common.Marshal(intent)
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(input, raw, 0600))
						executable, err := os.Executable()
						require.NoError(t, err)
						command := exec.CommandContext(t.Context(), executable, "-test.run=^TestRequestSettlementIntentProcess$", "-test.count=1")
						command.Env = append(os.Environ(), "TEST_REQUEST_INTENT_PROCESS_INPUT="+input, "GORACE=atexit_sleep_ms=0")
						output, err := command.CombinedOutput()
						require.NoError(t, err, string(output))
						_, err = os.Stat(path)
						require.NoError(t, err)
					}
					if strings.HasPrefix(scenario, "active_owner") {
						owner, err := PublishRequestSettlementIntent(intent)
						require.NoError(t, err)
						require.NotNil(t, owner)
						defer owner.Close()
						input := filepath.Join(t.TempDir(), "financial-fixture.json")
						raw, err := common.Marshal(intent)
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(input, raw, 0600))
						executable, err := os.Executable()
						require.NoError(t, err)
						engine := db.Dialector.Name()
						dsn, logDSN := os.Getenv("TEST_MYSQL_DSN"), os.Getenv("TEST_MYSQL_LOG_DSN")
						if engine == "postgres" {
							dsn, logDSN = os.Getenv("TEST_POSTGRES_DSN"), os.Getenv("TEST_POSTGRES_LOG_DSN")
						}
						if engine == "sqlite" {
							dsn = db.Dialector.(*sqlite.Dialector).DSN
							logDSN = logDB.Dialector.(*sqlite.Dialector).DSN
						}
						if layout == "shared" {
							logDSN = dsn
						}
						command := exec.CommandContext(t.Context(), executable, "-test.run=^TestRequestSettlementIntentProcess$", "-test.count=1")
						command.Env = append(os.Environ(), "TEST_REQUEST_INTENT_PROCESS_INPUT="+input, "TEST_REQUEST_INTENT_PROCESS_MODE=recover", "TEST_REQUEST_INTENT_PROCESS_ENGINE="+engine, "TEST_REQUEST_INTENT_PROCESS_MAIN="+dsn, "TEST_REQUEST_INTENT_PROCESS_LOG="+logDSN, "GORACE=atexit_sleep_ms=0")
						output, err := command.CombinedOutput()
						require.NoError(t, err, string(output))
						var reserved RequestSettlement
						require.NoError(t, db.First(&reserved, "request_id = ?", id).Error)
						assert.Equal(t, "reserved", reserved.State, "live owner must be skipped by another process")
						var count int64
						require.NoError(t, logDB.Model(&Log{}).Where("request_id = ?", id).Count(&count).Error)
						assert.Zero(t, count)
						require.NoError(t, StageRequestSettlementIntent(t.Context(), intent, payload.Log))
						require.NoError(t, owner.Close())
					}
					err = publishRequestSettlementIntentForTest(intent)
					fsFailure := scenario == "file_sync_failure" || scenario == "rename_failure" || scenario == "directory_sync_failure" || scenario == "capacity" || scenario == "double_failure"
					if fsFailure {
						require.Error(t, err)
					} else {
						require.NoError(t, err)
					}
					if !fsFailure {
						encoded, err := os.ReadFile(path)
						require.NoError(t, err)
						assert.NotContains(t, string(encoded), "PRIVATE_REQUEST_BODY")
						assert.NotContains(t, string(encoded), "plugin")
						stat, err := os.Stat(path)
						require.NoError(t, err)
						assert.EqualValues(t, 0600, stat.Mode().Perm())
					}
					if scenario == "conflict" {
						other := *intent
						other.Actual = 21
						require.ErrorIs(t, publishRequestSettlementIntentForTest(&other), ErrRequestSettlementConflict)
					}
					if scenario == "corrupt_record" {
						require.NoError(t, os.WriteFile(filepath.Join(directory, digest[:1], "00000.tmp"), []byte("partial"), 0600))
					}
					const faultName = "test:terminal-intent-stage"
					if scenario == "sql_failure" || scenario == "double_failure" {
						require.NoError(t, db.Callback().Update().Before("gorm:update").Register(faultName, func(tx *gorm.DB) {
							if tx.Statement.Table == "request_settlements" {
								tx.AddError(errors.New("SQL unavailable"))
							}
						}))
						require.ErrorContains(t, StageRequestSettlementIntent(t.Context(), intent, nil), "SQL unavailable")
						require.NoError(t, db.Callback().Update().Remove(faultName))
						var reserved RequestSettlement
						require.NoError(t, db.First(&reserved, "request_id = ?", id).Error)
						assert.Equal(t, "reserved", reserved.State)
						assert.Equal(t, 90, getUserQuotaFromDB(t, user.Id))
						assert.Zero(t, reserved.ActualQuota)
					}
					if scenario == "sql_ack" {
						fault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
						wrapped := db.Session(&gorm.Session{Context: t.Context(), NewDB: true})
						wrapped.ConnPool, wrapped.Statement.ConnPool = fault, fault
						DB = wrapped
						fault.fail.Store(true)
						require.ErrorContains(t, StageRequestSettlementIntent(t.Context(), intent, nil), "lost COMMIT")
						DB = db
						_, err := os.Stat(path)
						require.NoError(t, err, "an ambiguous SQL ACK retains the file")
					}
					if scenario == "enhanced_log" || scenario == "enhanced_replay" {
						require.NoError(t, StageRequestSettlementIntent(t.Context(), intent, payload.Log))
						var staged RequestSettlement
						require.NoError(t, db.First(&staged, "request_id = ?", id).Error)
						assert.Contains(t, staged.LogPayload, "PRIVATE_REQUEST_BODY")
						assert.NotContains(t, staged.Payload, "PRIVATE_REQUEST_BODY")
						if scenario == "enhanced_replay" {
							require.NoError(t, publishRequestSettlementIntentForTest(intent))
							require.NoError(t, StageRequestSettlementIntent(t.Context(), intent, nil))
							var again RequestSettlement
							require.NoError(t, db.First(&again, "request_id = ?", id).Error)
							assert.Equal(t, staged.LogPayload, again.LogPayload)
						}
					}
					if scenario == "invalid_enhanced_log" {
						wrong := *payload.Log
						wrong.Quota = 21
						require.NoError(t, StageRequestSettlementIntent(t.Context(), intent, &wrong))
						var staged RequestSettlement
						require.NoError(t, db.First(&staged, "request_id = ?", id).Error)
						assert.Empty(t, staged.LogPayload)
						// Corrupt optional diagnostics also cannot block already-staged accounting.
						require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", id).Update("log_payload", `{"quota":999}`).Error)
					}
					if scenario == "double_failure" {
						// Simulate the unflushed temporary bytes being lost with the failed disk.
						require.NoError(t, os.Remove(filepath.Join(directory, digest[:1], digest+".tmp")))
					}
					require.NoError(t, InitRequestSettlementJournal()) // fresh object, same persistent mount
					if scenario == "capacity" {
						require.NoError(t, StageRequestSettlementIntent(t.Context(), intent, nil), "healthy SQL still accepts a terminal intent when disk is full")
					} else {
						cursor := RequestIntentCursor{}
						for range 16 {
							cursor = RecoverRequestSettlementIntents(t.Context(), cursor)
						}
					}
					if scenario == "double_failure" {
						var reserved RequestSettlement
						require.NoError(t, db.First(&reserved, "request_id = ?", id).Error)
						assert.Equal(t, "reserved", reserved.State)
						assert.Empty(t, reserved.PayloadHash)
						assert.Equal(t, 90, getUserQuotaFromDB(t, user.Id))
						return // unknown final usage is not invented by recovery
					}
					if scenario == "concurrent_recovery" {
						require.NoError(t, publishRequestSettlementIntentForTest(intent))
						var wg sync.WaitGroup
						for range 4 {
							wg.Go(func() {
								cursor := RequestIntentCursor{}
								for range 16 {
									cursor = RecoverRequestSettlementIntents(t.Context(), cursor)
								}
							})
						}
						wg.Wait()
					}
					row, err := ApplyRequestSettlement(t.Context(), id)
					require.NoError(t, err)
					assert.Equal(t, 20, row.ActualQuota)
					require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
					require.NoError(t, StageRequestSettlementIntent(t.Context(), intent, nil))
					_, err = ApplyRequestSettlement(t.Context(), id)
					require.NoError(t, err)
					require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
					assert.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
					assert.Equal(t, 80, getTokenFromDB(t, token.Id).RemainQuota)
					var logs []Log
					require.NoError(t, logDB.Where("request_id = ?", id).Find(&logs).Error)
					require.Len(t, logs, 1)
					saved := logs[0]
					if strings.HasPrefix(scenario, "enhanced_") || strings.HasPrefix(scenario, "active_owner") {
						assert.Equal(t, "PRIVATE_REQUEST_BODY", saved.Content)
						assert.Contains(t, saved.Other, "plugin")
					} else {
						assert.Empty(t, saved.Content)
					}
					assert.Equal(t, 15, saved.PromptTokens)
					assert.Equal(t, 5, saved.CompletionTokens)
					assert.Equal(t, 20, saved.Quota)
					var facts map[string]any
					require.NoError(t, common.UnmarshalJsonStr(saved.Other, &facts))
					assert.Equal(t, float64(7), facts["cache_tokens"])
					assert.Equal(t, float64(2), facts["cache_creation_tokens"])
					admin := facts["admin_info"].(map[string]any)
					assert.Equal(t, "fixed-key-digest", admin["official_usage_key_identity"])
					assert.Equal(t, float64(3), admin["cost"].(map[string]any)["cost_quota"])
					if strings.HasPrefix(scenario, "enhanced_") || strings.HasPrefix(scenario, "active_owner") {
						assert.Equal(t, "trace-link", admin["trace_id"])
					} else {
						assert.NotContains(t, admin, "trace_id")
						assert.NotContains(t, admin, "request_body")
					}
					if scenario == "active_owner_satellite" {
						var outbox []SatelliteLogOutbox
						require.NoError(t, logDB.Where("kind = ? AND source_id = ?", "log", fmt.Sprint(saved.Id)).Find(&outbox).Error)
						require.Len(t, outbox, 1)
						assert.Contains(t, outbox[0].Payload, "PRIVATE_REQUEST_BODY")
						assert.Contains(t, outbox[0].Payload, "trace-link")
					}
					_, err = os.Stat(path)
					assert.ErrorIs(t, err, os.ErrNotExist)
					if scenario == "corrupt_record" {
						_, err := os.Stat(filepath.Join(directory, digest[:1], "00000.tmp"))
						assert.NoError(t, err, "invalid financial data is never trace-GC'd")
					}
				})
			}
		})
	}
}

// Invoked only as a subprocess by the real-DB matrix; exit bypasses defer cleanup.
func TestRequestSettlementIntentProcess(t *testing.T) {
	input := os.Getenv("TEST_REQUEST_INTENT_PROCESS_INPUT")
	if input == "" {
		return
	}
	raw, err := os.ReadFile(input)
	require.NoError(t, err)
	var intent RequestSettlementIntent
	require.NoError(t, common.Unmarshal(raw, &intent))
	require.NoError(t, InitRequestSettlementJournal())
	if requestID := os.Getenv("TEST_REQUEST_REALTIME_OWNER"); requestID != "" {
		owner, err := AcquireRequestRealtimeOwner(requestID)
		require.NoError(t, err)
		require.NotNil(t, owner)
		// The publisher exits below without running cleanup, like a lost worker.
		defer owner.Close()
	}
	mode := os.Getenv("TEST_REQUEST_INTENT_PROCESS_MODE")
	if mode == "recover" || mode == "realtime_sql_failure" || mode == "stage_only" || mode == "apply_only" {
		engine := os.Getenv("TEST_REQUEST_INTENT_PROCESS_ENGINE")
		if mode == "stage_only" || mode == "apply_only" {
			require.NotEmpty(t, os.Getenv("TEST_REQUEST_INTENT_PROCESS_MAIN"))
			require.NotEmpty(t, os.Getenv("TEST_REQUEST_INTENT_PROCESS_LOG"))
			require.Nil(t, intent.Realtime, "ordinary startup fixtures must not execute a Realtime checkpoint")
			require.Zero(t, intent.RealtimeSequence)
		}
		open := func(dsn string) *gorm.DB {
			var driver gorm.Dialector
			switch engine {
			case "sqlite":
				driver = sqlite.Open(dsn)
			case "mysql":
				driver = mysql.Open(dsn)
			case "postgres":
				driver = postgres.Open(dsn)
			default:
				t.Fatal("unexpected engine")
			}
			database, err := gorm.Open(driver, &gorm.Config{})
			require.NoError(t, err)
			return database
		}
		DB, LOG_DB = open(os.Getenv("TEST_REQUEST_INTENT_PROCESS_MAIN")), open(os.Getenv("TEST_REQUEST_INTENT_PROCESS_LOG"))
		common.SetDatabaseTypes(common.DatabaseType(engine), common.DatabaseType(engine))
		// Match the real-DB matrix fixture; these stores do not include the
		// optional dashboard export tables, and parent globals do not cross exec.
		common.RedisEnabled, common.DataExportEnabled = false, false
		initCol()
		if mode == "stage_only" || mode == "apply_only" {
			require.NoError(t, InitRequestSettlementStore())
			require.NoError(t, StageRequestSettlementIntent(t.Context(), &intent, nil))
			wantState := "pending"
			if mode == "apply_only" {
				_, err := ApplyRequestSettlement(t.Context(), intent.RequestID)
				require.NoError(t, err)
				wantState = "settled"
			}
			var row RequestSettlement
			require.NoError(t, DB.First(&row, "request_id = ?", intent.RequestID).Error)
			require.Equal(t, wantState, row.State)
			require.False(t, row.LogDelivered, "startup fixture generation must leave delivery to the actual jobs binary")
			var logs int64
			require.NoError(t, LOG_DB.Model(&Log{}).Where("request_id = ?", intent.RequestID).Count(&logs).Error)
			require.Zero(t, logs)
			return
		}
		if mode == "realtime_sql_failure" {
			owner, err := PublishRequestSettlementIntent(&intent)
			require.NoError(t, err)
			require.NotNil(t, owner)
			require.NoError(t, DB.Callback().Create().Before("gorm:create").Register("test:realtime-process-sql", func(tx *gorm.DB) {
				if tx.Statement.Table == "request_realtime_receipts" {
					tx.AddError(errors.New("realtime SQL unavailable"))
				}
			}))
			_, err = ApplyRequestRealtimeIntent(t.Context(), &intent)
			require.ErrorContains(t, err, "realtime SQL unavailable")
			os.Exit(0)
		}
		cursor := RequestIntentCursor{}
		for range 16 {
			cursor = RecoverRequestSettlementIntents(t.Context(), cursor)
		}
		var row RequestSettlement
		require.NoError(t, DB.First(&row, "request_id = ?", intent.RequestID).Error)
		if row.State != "reserved" {
			_, err := ApplyRequestSettlement(t.Context(), intent.RequestID)
			require.NoError(t, err)
			require.NoError(t, DeliverRequestSettlementLog(t.Context(), intent.RequestID))
		}
		return
	}
	owner, err := PublishRequestSettlementIntent(&intent)
	require.NoError(t, err)
	require.NotNil(t, owner)
	os.Exit(0)
}

func publishRequestSettlementIntentForTest(intent *RequestSettlementIntent) error {
	owner, err := PublishRequestSettlementIntent(intent)
	if owner != nil {
		err = errors.Join(err, owner.Close())
	}
	return err
}

func testRequestRealtimeSettlement(t *testing.T, db, separateLogs *gorm.DB) {
	t.Helper()
	previousJournal := requestIntentStore.Load()
	t.Cleanup(func() { requestIntentStore.Store(previousJournal); DB, LOG_DB = db, db })
	for _, layout := range []string{"shared", "separate"} {
		t.Run(layout, func(t *testing.T) {
			for _, scenario := range []string{"wallet_ack", "atomic_failure", "turn_conflict", "final_before_turn", "subscription", "free_allowance", "subscription_reset", "free_reset", "journal_exit", "active_owner", "zero_quota", "fixed_session", "final_reprice", "free_overflow_debt", "initial_rejection", "subscription_overflow", "free_no_overflow"} {
				t.Run(scenario, func(t *testing.T) {
					DB, LOG_DB = db, db
					if layout == "separate" {
						LOG_DB = separateLogs
					}
					logDB := LOG_DB
					t.Cleanup(func() { DB, LOG_DB = db, db })
					t.Setenv("SATELLITE_ROLE", "satellite")
					t.Setenv("SATELLITE_NODE_ID", "realtime-"+common.GetUUID())
					t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
					directory := t.TempDir()
					t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", directory)
					require.NoError(t, InitRequestSettlementJournal())
					id := "realtime-" + common.GetUUID()
					user := createReserveTestUser(t, 100)
					token := createReserveTestToken(t, 100)
					require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
					channel := Channel{Name: "realtime-fixture", Key: "unused"}
					require.NoError(t, db.Create(&channel).Error)
					funding := "wallet"
					var sub UserSubscription
					if scenario == "subscription" || scenario == "subscription_reset" || scenario == "free_allowance" || scenario == "free_reset" || scenario == "free_overflow_debt" || scenario == "subscription_overflow" || scenario == "free_no_overflow" {
						free := strings.HasPrefix(scenario, "free_")
						funding = "subscription"
						if free {
							funding = "free_allowance"
						}
						total := int64(100)
						if free {
							total = 20
						}
						if scenario == "subscription_overflow" {
							total = 30
						}
						plan := SubscriptionPlan{Title: "realtime-plan", TotalAmount: total, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "test-*"}
						require.NoError(t, db.Create(&plan).Error)
						sub = UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: total, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: free, ApplicableModels: "test-*", AllowWalletOverflow: true}
						if scenario == "free_no_overflow" {
							sub.AllowWalletOverflow = false
						}
						require.NoError(t, db.Create(&sub).Error)
					}
					initialQuota := 30
					if scenario == "free_no_overflow" {
						initialQuota = 10
					}
					started := common.GetTimestamp()
					require.NoError(t, db.Model(&user).Update("daily_quota_limit", 35).Error)
					require.NoError(t, db.AutoMigrate(&DailyQuotaHistoryState{}))
					require.NoError(t, db.Create(&DailyQuotaHistoryState{NodeID: DailyQuotaNodeID(), ReadyDay: DailyQuotaDay(started), ProjectionReady: true}).Error)
					_, err := StageDailyQuotaOperation(t.Context(), id, user.Id, started, "reserve", int64(initialQuota))
					require.NoError(t, err)
					sessionOwner, err := AcquireRequestRealtimeOwner(id)
					require.NoError(t, err)
					require.NotNil(t, sessionOwner)
					defer sessionOwner.Close()
					spec := RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: funding, ModelName: "test-model", StartedAt: started, Target: initialQuota, RequireQuota: true, Realtime: true, RealtimeOwnerConfirmed: true}
					if scenario == "initial_rejection" {
						digest := fmt.Sprintf("%x", sha256.Sum256([]byte(id)))
						ownerPath := filepath.Join(directory, digest[:1], digest+".owner")
						rejected := spec
						rejected.Target = 101
						for attempt := range 2 {
							_, rejectedErr := ReserveRequestSettlement(t.Context(), rejected)
							require.ErrorIs(t, rejectedErr, ErrRequestWalletInsufficient)
							require.True(t, RequestReservationDefinitelyRejected(rejectedErr))
							ambiguous := errors.Join(errors.New("an earlier COMMIT acknowledgement was lost"), rejectedErr)
							require.False(t, RequestReservationDefinitelyRejected(ambiguous))
							require.NoError(t, AbandonRequestRealtimeOwner(t.Context(), id, sessionOwner, ambiguous))
							_, err := os.Stat(ownerPath)
							require.NoError(t, err, "a joined unknown result cannot prove the owner is disposable")
							require.NoError(t, AbandonRequestRealtimeOwner(t.Context(), id, sessionOwner, rejectedErr))
							_, err = os.Stat(ownerPath)
							require.ErrorIs(t, err, os.ErrNotExist)
							require.NoError(t, sessionOwner.Close())
							if attempt == 0 {
								sessionOwner, err = AcquireRequestRealtimeOwner(id)
								require.NoError(t, err)
								require.NotNil(t, sessionOwner)
								defer sessionOwner.Close()
							}
						}
						_, err := StageDailyQuotaOperation(t.Context(), id, user.Id, started, "release", 0)
						require.NoError(t, err)
						assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
						assert.Equal(t, 100, getTokenFromDB(t, token.Id).RemainQuota)
						var parents, receipts, logs int64
						require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", id).Count(&parents).Error)
						assert.Zero(t, parents)
						require.NoError(t, db.Model(&RequestRealtimeReceipt{}).Where("request_id = ?", id).Count(&receipts).Error)
						assert.Zero(t, receipts)
						require.NoError(t, logDB.Model(&Log{}).Where("request_id = ?", id).Count(&logs).Error)
						assert.Zero(t, logs)
						var budget UserDailyQuota
						require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
						assert.Zero(t, budget.Used)
						assert.Zero(t, budget.Reserved)
						return
					}
					fault := &quotaBatchCommitFault{ConnPool: db.ConnPool}
					wrapped := db.Session(&gorm.Session{Context: t.Context(), NewDB: true})
					wrapped.ConnPool, wrapped.Statement.ConnPool = fault, fault
					if scenario == "wallet_ack" {
						DB = wrapped
						fault.fail.Store(true)
						_, err := ReserveRequestSettlement(t.Context(), spec)
						require.ErrorContains(t, err, "lost COMMIT")
						require.False(t, fault.fail.Load())
						DB = db
						require.False(t, RequestReservationDefinitelyRejected(err), "unknown COMMIT cannot be treated as a rollback")
						require.NoError(t, AbandonRequestRealtimeOwner(t.Context(), id, sessionOwner, err))
						digest := fmt.Sprintf("%x", sha256.Sum256([]byte(id)))
						_, ownerErr := os.Stat(filepath.Join(directory, digest[:1], digest+".owner"))
						require.NoError(t, ownerErr, "committed initial reservation keeps its recovery owner")
						assert.Equal(t, 70, getUserQuotaFromDB(t, user.Id))
						assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)
					}
					reserved, err := ReserveRequestSettlement(t.Context(), spec)
					require.NoError(t, err)
					require.Equal(t, initialQuota, reserved.ReservedQuota)
					if scenario == "free_overflow_debt" {
						require.True(t, sub.AllowWalletOverflow)
						require.Equal(t, 90, getUserQuotaFromDB(t, user.Id))
						// Another admitted operation consumes the remaining wallet before
						// this session's observed usage arrives. That usage still has a cost.
						require.NoError(t, DecreaseUserQuota(user.Id, 90, false))
						require.Zero(t, getUserQuotaFromDB(t, user.Id))
					}
					if strings.HasSuffix(scenario, "_reset") {
						require.NoError(t, db.Model(&sub).Updates(map[string]any{"amount_used": 3, "reset_generation": 1}).Error)
					}
					payload := func(actual int, sequence int64) RequestSettlementPayload {
						return RequestSettlementPayload{Version: 1, Actual: actual, ChannelID: channel.Id, CountUsage: true, DailyQuota: true, RealtimeSequence: sequence, ObservedUsage: &RequestSettlementUsage{PromptTokens: actual - 5, CompletionTokens: 5}, Log: &Log{UserId: user.Id, TokenId: token.Id, RequestId: id, Type: LogTypeConsume, CreatedAt: started, ModelName: "test-model", ChannelId: channel.Id, Quota: actual, PromptTokens: actual - 5, CompletionTokens: 5, Other: "{}"}}
					}
					firstActual, observedActual, finalActual := 20, 40, 40
					if scenario == "zero_quota" {
						firstActual, observedActual, finalActual = 0, 0, 0
					}
					if scenario == "fixed_session" {
						observedActual, finalActual = 20, 20
					}
					if scenario == "final_reprice" {
						finalActual = 25
					}
					if scenario == "free_no_overflow" {
						observedActual, finalActual = 30, 30
					}
					firstPayload := payload(firstActual, 1)
					firstPayload.Log.PromptTokens = 15
					firstPayload.ObservedUsage.PromptTokens = 15
					secondPayload := payload(observedActual, 2)
					secondPayload.Log.PromptTokens = 35
					secondPayload.ObservedUsage.PromptTokens = 35
					first, err := NewRequestRealtimeIntent(id, 1, "response-one", firstActual, firstPayload)
					require.NoError(t, err)
					second, err := NewRequestRealtimeIntent(id, 2, "response-two", observedActual-firstActual, secondPayload)
					require.NoError(t, err)
					applyTurn := func(intent *RequestSettlementIntent) (*RequestSettlement, error) {
						owner, err := PublishRequestSettlementIntent(intent)
						require.NoError(t, err)
						require.NotNil(t, owner)
						defer owner.Close()
						return ApplyRequestRealtimeIntent(t.Context(), intent)
					}
					finalPayload := payload(finalActual, 2)
					finalPayload.Log.PromptTokens = 35
					finalPayload.ObservedUsage.PromptTokens = 35
					final, err := NewRequestSettlementIntent(id, finalPayload)
					require.NoError(t, err)
					if scenario == "journal_exit" {
						// One turn observes 40, survives failed SQL in the publisher, and is
						// recovered after that process has exited with no in-memory state.
						first, err = NewRequestRealtimeIntent(id, 1, "response-one", 40, payload(40, 1))
						require.NoError(t, err)
						require.NoError(t, sessionOwner.Close())
						input := filepath.Join(t.TempDir(), "realtime-intent.json")
						raw, err := common.Marshal(first)
						require.NoError(t, err)
						require.NoError(t, os.WriteFile(input, raw, 0600))
						executable, err := os.Executable()
						require.NoError(t, err)
						command := exec.CommandContext(t.Context(), executable, "-test.run=^TestRequestSettlementIntentProcess$", "-test.count=1")
						engine, dsn, logDSN := db.Dialector.Name(), os.Getenv("TEST_MYSQL_DSN"), os.Getenv("TEST_MYSQL_LOG_DSN")
						if engine == "postgres" {
							dsn, logDSN = os.Getenv("TEST_POSTGRES_DSN"), os.Getenv("TEST_POSTGRES_LOG_DSN")
						}
						if engine == "sqlite" {
							dsn, logDSN = db.Dialector.(*sqlite.Dialector).DSN, logDB.Dialector.(*sqlite.Dialector).DSN
						}
						if layout == "shared" {
							logDSN = dsn
						}
						command.Env = append(os.Environ(), "TEST_REQUEST_INTENT_PROCESS_INPUT="+input, "TEST_REQUEST_REALTIME_OWNER="+id, "TEST_REQUEST_INTENT_PROCESS_MODE=realtime_sql_failure", "TEST_REQUEST_INTENT_PROCESS_ENGINE="+engine, "TEST_REQUEST_INTENT_PROCESS_MAIN="+dsn, "TEST_REQUEST_INTENT_PROCESS_LOG="+logDSN, "GORACE=atexit_sleep_ms=0")
						output, err := command.CombinedOutput()
						require.NoError(t, err, "%s", output)
						t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
						assert.Equal(t, 70, getUserQuotaFromDB(t, user.Id))
						assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)
						var failed RequestSettlement
						require.NoError(t, db.First(&failed, "request_id = ?", id).Error)
						assert.Zero(t, failed.RealtimeSequence)
						cursor := RequestIntentCursor{}
						for range 32 {
							cursor = RecoverRequestSettlementIntents(t.Context(), cursor)
						}
						var recovered RequestSettlement
						require.NoError(t, db.First(&recovered, "request_id = ?", id).Error)
						require.Equal(t, "settled", recovered.State, "owner-free confirmed cumulative usage must recover to one final log")
					} else {
						if scenario == "final_before_turn" {
							_, err := applyTurn(second)
							require.ErrorIs(t, err, ErrRequestRealtimePending)
							require.NoError(t, StageRequestSettlementIntent(t.Context(), final, final.Payload().Log))
							_, err = ApplyRequestSettlement(t.Context(), id)
							require.ErrorIs(t, err, ErrRequestRealtimePending)
							assert.Equal(t, 70, getUserQuotaFromDB(t, user.Id))
							assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)
						}
						if scenario == "atomic_failure" {
							for _, table := range []string{"tokens", "daily_quota_outboxes"} {
								const callback = "test:realtime-atomic-write"
								active := true
								t.Cleanup(func() {
									if active {
										if table == "tokens" {
											_ = db.Callback().Update().Remove(callback)
										} else {
											_ = db.Callback().Create().Remove(callback)
										}
									}
								})
								if table == "tokens" {
									require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
										if tx.Statement.Table == table {
											tx.AddError(errors.New("realtime atomic failure"))
										}
									}))
								} else {
									require.NoError(t, db.Callback().Create().Before("gorm:create").Register(callback, func(tx *gorm.DB) {
										if tx.Statement.Table == table {
											tx.AddError(errors.New("realtime atomic failure"))
										}
									}))
								}
								_, err := applyTurn(first)
								require.ErrorContains(t, err, "realtime atomic failure")
								if table == "tokens" {
									require.NoError(t, db.Callback().Update().Remove(callback))
								} else {
									require.NoError(t, db.Callback().Create().Remove(callback))
								}
								active = false
								assert.Equal(t, 70, getUserQuotaFromDB(t, user.Id))
								assert.Equal(t, 70, getTokenFromDB(t, token.Id).RemainQuota)
								var n int64
								require.NoError(t, db.Model(&RequestRealtimeReceipt{}).Where("request_id = ?", id).Count(&n).Error)
								assert.Zero(t, n, "failed money/token/daily transaction cannot publish a successful turn receipt")
								var budget UserDailyQuota
								require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
								assert.Zero(t, budget.Used)
								assert.EqualValues(t, 30, budget.Reserved)
							}
						}
						if scenario == "wallet_ack" {
							DB = wrapped
							fault.fail.Store(true)
							_, err := applyTurn(first)
							require.ErrorContains(t, err, "lost COMMIT")
							require.False(t, fault.fail.Load())
							DB = db
							assert.Equal(t, 80, getUserQuotaFromDB(t, user.Id))
							assert.Equal(t, 80, getTokenFromDB(t, token.Id).RemainQuota)
							var budget UserDailyQuota
							require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
							assert.EqualValues(t, 20, budget.Used)
							assert.Zero(t, budget.Reserved)
						}
						_, err = applyTurn(first)
						require.NoError(t, err)
						_, err = applyTurn(first)
						require.NoError(t, err)
						if scenario == "free_overflow_debt" {
							assert.Equal(t, 10, getUserQuotaFromDB(t, user.Id), "the first observed turn releases the unused wallet reservation")
						}
						var live User
						require.NoError(t, db.First(&live, user.Id).Error)
						assert.Zero(t, live.UsedQuota)
						assert.Zero(t, live.RequestCount)
						if scenario == "turn_conflict" {
							changed, err := NewRequestRealtimeIntent(id, 1, "response-one", 21, payload(21, 1))
							require.NoError(t, err)
							_, err = ApplyRequestRealtimeIntent(t.Context(), changed)
							require.ErrorIs(t, err, ErrRequestSettlementConflict)
							changed, err = NewRequestRealtimeIntent(id, 2, "response-one", 20, payload(40, 2))
							require.NoError(t, err)
							_, err = ApplyRequestRealtimeIntent(t.Context(), changed)
							require.ErrorIs(t, err, ErrRequestSettlementConflict)
						}
						if scenario == "active_owner" {
							require.NoError(t, publishRequestSettlementIntentForTest(second))
							input := filepath.Join(t.TempDir(), "realtime-intent.json")
							raw, err := common.Marshal(first)
							require.NoError(t, err)
							require.NoError(t, os.WriteFile(input, raw, 0600))
							executable, err := os.Executable()
							require.NoError(t, err)
							engine, dsn, logDSN := db.Dialector.Name(), os.Getenv("TEST_MYSQL_DSN"), os.Getenv("TEST_MYSQL_LOG_DSN")
							if engine == "postgres" {
								dsn, logDSN = os.Getenv("TEST_POSTGRES_DSN"), os.Getenv("TEST_POSTGRES_LOG_DSN")
							}
							if engine == "sqlite" {
								dsn, logDSN = db.Dialector.(*sqlite.Dialector).DSN, logDB.Dialector.(*sqlite.Dialector).DSN
							}
							if layout == "shared" {
								logDSN = dsn
							}
							command := exec.CommandContext(t.Context(), executable, "-test.run=^TestRequestSettlementIntentProcess$", "-test.count=1")
							command.Env = append(os.Environ(), "TEST_REQUEST_INTENT_PROCESS_INPUT="+input, "TEST_REQUEST_INTENT_PROCESS_MODE=recover", "TEST_REQUEST_INTENT_PROCESS_ENGINE="+engine, "TEST_REQUEST_INTENT_PROCESS_MAIN="+dsn, "TEST_REQUEST_INTENT_PROCESS_LOG="+logDSN, "GORACE=atexit_sleep_ms=0")
							output, err := command.CombinedOutput()
							require.NoError(t, err, "%s", output)
							var active RequestSettlement
							require.NoError(t, db.First(&active, "request_id = ?", id).Error)
							assert.Equal(t, "reserved", active.State)
							assert.EqualValues(t, 2, active.RealtimeSequence)
							assert.Equal(t, 40, active.RealtimeActual)
							var n int64
							require.NoError(t, logDB.Model(&Log{}).Where("request_id = ?", id).Count(&n).Error)
							assert.Zero(t, n, "a worker cannot finalize a live Realtime owner")
						}
						if scenario == "subscription_overflow" || scenario == "free_no_overflow" {
							DB = wrapped
							fault.fail.Store(true)
							_, err := applyTurn(second)
							require.ErrorContains(t, err, "lost COMMIT")
							require.False(t, fault.fail.Load())
							DB = db
							require.NoError(t, db.First(&sub, sub.Id).Error)
							assert.EqualValues(t, observedActual, sub.AmountUsed)
							assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id), "observed overage stays on its selected subscription")
							assert.Equal(t, 100-observedActual, getTokenFromDB(t, token.Id).RemainQuota)
							var budget UserDailyQuota
							require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
							assert.EqualValues(t, observedActual, budget.Used)
							assert.Zero(t, budget.Reserved)
						}
						_, err = applyTurn(second)
						require.NoError(t, err)
						_, err = applyTurn(second)
						require.NoError(t, err)
						if scenario == "free_overflow_debt" {
							assert.Equal(t, -10, getUserQuotaFromDB(t, user.Id), "already observed usage must be recorded even when the wallet is exhausted")
						}
						if observedActual >= 35 {
							_, err = StageDailyQuotaOperation(t.Context(), id+"-next", user.Id, started, "reserve", 1)
							require.ErrorIs(t, err, ErrDailyQuotaExceeded, "observed usage is recorded even above the daily admission limit")
						}
						require.NoError(t, StageRequestSettlementIntent(t.Context(), final, final.Payload().Log))
					}
					if scenario == "wallet_ack" {
						DB = wrapped
						fault.fail.Store(true)
						_, err := ApplyRequestSettlement(t.Context(), id)
						require.ErrorContains(t, err, "lost COMMIT")
						require.False(t, fault.fail.Load())
						DB = db
						var committed User
						require.NoError(t, db.First(&committed, user.Id).Error)
						assert.Equal(t, 60, committed.Quota)
						assert.Equal(t, 40, committed.UsedQuota)
						assert.Equal(t, 1, committed.RequestCount)
						assert.Equal(t, 60, getTokenFromDB(t, token.Id).RemainQuota)
					}
					for range 2 {
						_, err := ApplyRequestSettlement(t.Context(), id)
						require.NoError(t, err)
						require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
					}
					_, err = ApplyRequestRealtimeIntent(t.Context(), first)
					require.NoError(t, err, "a confirmed old turn remains replayable after final delivery")
					if scenario != "journal_exit" {
						_, err = ApplyRequestRealtimeIntent(t.Context(), second)
						require.NoError(t, err)
					}
					if scenario == "turn_conflict" {
						changed := payload(41, 2)
						intent, err := NewRequestSettlementIntent(id, changed)
						require.NoError(t, err)
						require.ErrorIs(t, StageRequestSettlementIntent(t.Context(), intent, changed.Log), ErrRequestSettlementConflict)
					}
					wantWallet := 100 - finalActual
					if funding == "subscription" {
						wantWallet = 100
					}
					if funding == "free_allowance" {
						wantWallet = 80
					}
					if scenario == "free_overflow_debt" {
						wantWallet = -10
					}
					if scenario == "free_no_overflow" {
						wantWallet = 100
					}
					var current User
					require.NoError(t, db.First(&current, user.Id).Error)
					assert.Equal(t, wantWallet, current.Quota)
					assert.Equal(t, finalActual, current.UsedQuota)
					assert.Equal(t, 1, current.RequestCount)
					currentToken := getTokenFromDB(t, token.Id)
					assert.Equal(t, 100-finalActual, currentToken.RemainQuota)
					assert.Equal(t, finalActual, currentToken.UsedQuota)
					require.NoError(t, db.First(&channel, channel.Id).Error)
					assert.EqualValues(t, finalActual, channel.UsedQuota)
					var budget UserDailyQuota
					require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
					assert.EqualValues(t, finalActual, budget.Used)
					assert.Zero(t, budget.Reserved)
					var receipts []RequestRealtimeReceipt
					require.NoError(t, db.Where("request_id = ?", id).Find(&receipts).Error)
					wantReceipts := 2
					if scenario == "journal_exit" {
						wantReceipts = 1
					}
					assert.Len(t, receipts, wantReceipts)
					var logs []Log
					require.NoError(t, logDB.Where("request_id = ?", id).Find(&logs).Error)
					require.Len(t, logs, 1)
					assert.Equal(t, finalActual, logs[0].Quota)
					assert.Equal(t, 35, logs[0].PromptTokens)
					assert.Equal(t, 5, logs[0].CompletionTokens)
					var outbox int64
					require.NoError(t, logDB.Model(&SatelliteLogOutbox{}).Where("kind = ? AND source_id = ?", "log", fmt.Sprint(logs[0].Id)).Count(&outbox).Error)
					assert.EqualValues(t, 1, outbox)
					if sub.Id > 0 {
						require.NoError(t, db.First(&sub, sub.Id).Error)
						wantUsed := int64(40)
						if funding == "free_allowance" {
							wantUsed = 20
						}
						if scenario == "free_no_overflow" {
							wantUsed = 30
						}
						if strings.HasSuffix(scenario, "_reset") {
							wantUsed = 3
						}
						assert.Equal(t, wantUsed, sub.AmountUsed)
					}
					var settled RequestSettlement
					require.NoError(t, db.First(&settled, "request_id = ?", id).Error)
					assert.Equal(t, "settled", settled.State)
					assert.True(t, settled.LogDelivered)
					assert.Equal(t, initialQuota, settled.InitialReservedQuota)
					assert.Equal(t, observedActual, settled.RealtimeActual)
					if scenario == "subscription_overflow" || scenario == "free_no_overflow" {
						next := spec
						next.RequestID = id + "-next-funding"
						next.Target = 1
						next.Realtime, next.RealtimeOwnerConfirmed = false, false
						_, err := ReserveRequestSettlement(t.Context(), next)
						require.Error(t, err, "settling already observed overage must not relax new request admission")
						var rejected int64
						require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", next.RequestID).Count(&rejected).Error)
						assert.Zero(t, rejected)
						require.NoError(t, db.First(&sub, sub.Id).Error)
						assert.EqualValues(t, finalActual, sub.AmountUsed)
						assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
						assert.Equal(t, 100-finalActual, getTokenFromDB(t, token.Id).RemainQuota)
						assert.Zero(t, settled.WalletQuota, "no-overflow funding cannot silently switch to wallet")
					}
				})
			}
		})
	}
}

type mixedRequestProcessFixture struct {
	Dialect, MainDSN, LogDSN                            string
	CryptoSecret                                        string
	Node, RequestID, TokenKey, Barrier, Action, Funding string
	Role                                                string
	UserID, TokenID, ChannelID, SubscriptionID          int
	Target, Actual                                      int
	StartedAt                                           int64
	PauseProjection                                     bool
	PauseDailySnapshot                                  bool
	PauseAdminBeforeUser                                bool
	SQLAuthority, Batch                                 bool
	Snapshot                                            *DailyQuotaSnapshot
}

// Both workers use the same real stores but independently fixed feature flags.
// Redis lists are barriers, not timing assumptions about when a commit happened.
func startMixedRequestProcess(t *testing.T, fixture mixedRequestProcessFixture, enabled bool) func() {
	t.Helper()
	directory := t.TempDir()
	input := filepath.Join(directory, "fixture.json")
	raw, err := common.Marshal(fixture)
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(input, raw, 0600))
	executable, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithCancel(t.Context())
	command := exec.CommandContext(ctx, executable, "-test.run=^TestRequestSettlementMixedProcess$", "-test.count=1")
	command.Env = append(os.Environ(), "TEST_REQUEST_MIXED_FIXTURE="+input, fmt.Sprintf("REQUEST_SETTLEMENT_ENABLED=%t", enabled), fmt.Sprintf("REQUEST_QUOTA_SQL_AUTHORITY=%t", fixture.SQLAuthority), "GORACE=atexit_sleep_ms=0")
	output, err := os.OpenFile(filepath.Join(directory, "process.log"), os.O_CREATE|os.O_WRONLY, 0600)
	require.NoError(t, err)
	command.Stdout, command.Stderr = output, output
	require.NoError(t, command.Start())
	done := make(chan struct{})
	var processErr error
	go func() { processErr = command.Wait(); _ = output.Close(); close(done) }()
	t.Cleanup(func() {
		cancel()
		<-done
		if processErr != nil {
			contents, err := os.ReadFile(filepath.Join(directory, "process.log"))
			if err == nil {
				t.Logf("mixed process %s: %v\n%s", fixture.Action, processErr, contents)
			}
		}
	})
	return func() {
		t.Helper()
		<-done
		contents, err := os.ReadFile(filepath.Join(directory, "process.log"))
		require.NoError(t, err)
		require.NoError(t, processErr, "%s", contents)
	}
}

type mixedRequestProjectionBarrier struct {
	control *redis.Client
	prefix  string
	userKey string
	paused  atomic.Bool
}

func (h *mixedRequestProjectionBarrier) BeforeProcess(ctx context.Context, command redis.Cmder) (context.Context, error) {
	args := command.Args()
	walletProjection := command.Name() == "eval" && len(args) > 1 && args[1] == userQuotaDeltaScript
	if common.IsSatellite() {
		walletProjection = command.Name() == "del" && len(args) > 1 && args[1] == h.userKey
	}
	if walletProjection && h.paused.CompareAndSwap(false, true) {
		if err := h.control.LPush(ctx, h.prefix+":committed", "ready").Err(); err != nil {
			return ctx, err
		}
		if _, err := h.control.BLPop(ctx, 20*time.Second, h.prefix+":project").Result(); err != nil {
			return ctx, err
		}
	}
	return ctx, nil
}
func (*mixedRequestProjectionBarrier) AfterProcess(context.Context, redis.Cmder) error { return nil }
func (*mixedRequestProjectionBarrier) BeforeProcessPipeline(ctx context.Context, _ []redis.Cmder) (context.Context, error) {
	return ctx, nil
}
func (*mixedRequestProjectionBarrier) AfterProcessPipeline(context.Context, []redis.Cmder) error {
	return nil
}

func testRequestSettlementMixedProcesses(t *testing.T, db, separateLogs *gorm.DB, role string) {
	t.Helper()
	address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
	require.NotEmpty(t, address)
	client := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
	require.NoError(t, client.Ping(t.Context()).Err())
	oldClient, oldRedis, oldBatch := common.RDB, common.RedisEnabled, common.BatchUpdateEnabled
	common.RDB, common.RedisEnabled, common.BatchUpdateEnabled = client, true, false
	t.Cleanup(func() {
		DB, LOG_DB = db, db
		common.RDB, common.RedisEnabled, common.BatchUpdateEnabled = oldClient, oldRedis, oldBatch
		assert.NoError(t, client.Close())
	})
	require.NoError(t, db.AutoMigrate(&DailyQuotaHistoryState{}))
	require.NoError(t, separateLogs.AutoMigrate(&User{}, &Token{}, &Channel{}, &SubscriptionPlan{}, &UserSubscription{}, &SatelliteAccountingState{}, &UserDailyQuota{}, &DailyQuotaNodeUsage{}, &DailyQuotaChannelUsage{}, &DailyQuotaRequest{}, &DailyQuotaHistoryState{}))
	scenarios := []string{"projection_low", "competing_low_balance", "legacy_positive", "legacy_negative", "legacy_refund", "subscription_reset", "free_reset"}
	if role == "primary" {
		scenarios = []string{"projection_low", "competing_low_balance", "free_overflow", "legacy_negative", "subscription_reset", "subscription_refund", "batch_guard"}
	}
	for _, layout := range []string{"shared", "separate"} {
		t.Run(layout, func(t *testing.T) {
			for _, scenario := range scenarios {
				t.Run(scenario, func(t *testing.T) {
					DB, LOG_DB = db, db
					if layout == "separate" {
						LOG_DB = separateLogs
					}
					logDB := LOG_DB
					t.Cleanup(func() { DB, LOG_DB = db, db; common.RedisEnabled = true })
					t.Setenv("SATELLITE_ROLE", role)
					node := "mixed-" + common.GetUUID()
					t.Setenv("SATELLITE_NODE_ID", node)
					t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
					t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "false")
					user := createReserveTestUser(t, 100)
					token := createReserveTestToken(t, 100)
					token.UserId = user.Id
					require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
					channel := Channel{Name: "mixed-process", Key: "unused"}
					require.NoError(t, db.Create(&channel).Error)
					require.NoError(t, separateLogs.Create(&user).Error)
					require.NoError(t, separateLogs.Create(&token).Error)
					require.NoError(t, separateLogs.Create(&channel).Error)
					funding := "wallet"
					var sub UserSubscription
					if scenario == "subscription_reset" || scenario == "subscription_refund" || scenario == "free_reset" || scenario == "free_overflow" {
						free := scenario == "free_reset" || scenario == "free_overflow"
						funding = "subscription"
						if free {
							funding = "free_allowance"
						}
						plan := SubscriptionPlan{Title: "mixed-period", TotalAmount: 100, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "test-*"}
						require.NoError(t, db.Create(&plan).Error)
						sub = UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 100, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: free, ApplicableModels: "test-*", AllowWalletOverflow: true}
						if scenario == "free_overflow" {
							sub.AmountUsed = sub.AmountTotal
							funding = "wallet"
						}
						require.NoError(t, db.Create(&sub).Error)
						require.NoError(t, separateLogs.Create(&plan).Error)
						require.NoError(t, separateLogs.Create(&sub).Error)
					}
					// Each engine can reuse SQL IDs while sharing the test Redis.
					// Cache hydration intentionally preserves a live quota, so remove
					// only this fixture's hashes and fences before seeding its balance.
					cacheKeys := []string{getUserCacheKey(user.Id), getUserAuthFenceKey(user.Id), getUserAuthVersionKey(user.Id), getTokenCacheKey(token.Key), getTokenCacheFenceKey(token.Key)}
					require.NoError(t, client.Del(t.Context(), cacheKeys...).Err())
					t.Cleanup(func() { assert.NoError(t, client.Del(context.Background(), cacheKeys...).Err()) })
					require.NoError(t, populateUserCache(user))
					_, err := cacheInitToken(token)
					require.NoError(t, err)
					cachedUser, err := GetUserCache(user.Id)
					require.NoError(t, err)
					require.Equal(t, 100, cachedUser.Quota)
					cachedToken, err := cacheGetTokenByKey(token.Key)
					require.NoError(t, err)
					require.Equal(t, 100, cachedToken.RemainQuota)
					started := common.GetTimestamp()
					limit := 100
					if role == "primary" {
						limit = 200 // A stale wallet/token, not the daily guard, must reject 80+50.
					}
					require.NoError(t, db.Model(&user).Update("daily_quota_limit", limit).Error)
					for _, store := range []*gorm.DB{db, separateLogs} {
						state := DailyQuotaHistoryState{NodeID: DailyQuotaNodeID(), ReadyDay: DailyQuotaDay(started), ProjectionReady: true}
						require.NoError(t, store.Where("node_id = ?", state.NodeID).Assign(state).FirstOrCreate(&state).Error)
					}
					fixture := mixedRequestProcessFixture{Dialect: db.Dialector.Name(), CryptoSecret: common.CryptoSecret, Role: role, SQLAuthority: role == "primary", Node: node, RequestID: node + "-new", TokenKey: token.Key, Barrier: node, Action: "durable", Funding: funding, UserID: user.Id, TokenID: token.Id, ChannelID: channel.Id, SubscriptionID: sub.Id, Target: 10, Actual: 20, StartedAt: started}
					switch fixture.Dialect {
					case "sqlite":
						fixture.MainDSN, fixture.LogDSN = db.Dialector.(*sqlite.Dialector).DSN, logDB.Dialector.(*sqlite.Dialector).DSN
					case "mysql":
						fixture.MainDSN, fixture.LogDSN = os.Getenv("TEST_MYSQL_DSN"), os.Getenv("TEST_MYSQL_LOG_DSN")
					case "postgres":
						fixture.MainDSN, fixture.LogDSN = os.Getenv("TEST_POSTGRES_DSN"), os.Getenv("TEST_POSTGRES_LOG_DSN")
					}
					if layout == "shared" {
						fixture.LogDSN = fixture.MainDSN
					}
					fixture.PauseDailySnapshot = role == "primary" && fixture.Dialect != "sqlite" && (scenario == "legacy_negative" || scenario == "subscription_reset")
					legacy := fixture
					legacy.RequestID = node + "-old"
					legacy.Action = "legacy"
					legacy.Actual = 5
					if scenario == "legacy_positive" {
						legacy.Actual = 30
					}
					if scenario == "legacy_refund" || scenario == "subscription_refund" {
						legacy.Actual = 0
					}
					if scenario == "batch_guard" {
						legacy.Action, legacy.SQLAuthority, legacy.Batch = "batch_guard", false, true
						startMixedRequestProcess(t, legacy, false)()
						assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
						assert.Equal(t, 100, getTokenFromDB(t, token.Id).RemainQuota)
						return
					}
					if scenario == "projection_low" || scenario == "competing_low_balance" || scenario == "free_overflow" {
						fixture.Target, fixture.Actual, fixture.PauseProjection = 60, 60, true
						if scenario != "projection_low" {
							fixture.Target, fixture.Actual = 80, 80
						}
						legacy.Action = scenario
						waitNew := startMixedRequestProcess(t, fixture, true)
						_, err := client.BLPop(t.Context(), 20*time.Second, node+":committed").Result()
						require.NoError(t, err)
						t.Logf("%s: durable SQL committed; Redis projection paused", role)
						waitOld := startMixedRequestProcess(t, legacy, false)
						_, err = client.BLPop(t.Context(), 20*time.Second, node+":hydrated").Result()
						require.NoError(t, err)
						t.Logf("%s: legacy worker completed stale-cache check; releasing projection", role)
						require.NoError(t, client.LPush(t.Context(), node+":project", "continue").Err())
						waitNew()
						require.NoError(t, client.LPush(t.Context(), node+":observe", "continue").Err())
						waitOld()
					} else {
						waitOld := startMixedRequestProcess(t, legacy, false)
						_, err := client.BLPop(t.Context(), 20*time.Second, legacy.RequestID+":reserved").Result()
						require.NoError(t, err)
						waitNew := startMixedRequestProcess(t, fixture, true)
						_, err = client.BLPop(t.Context(), 20*time.Second, fixture.RequestID+":reserved").Result()
						require.NoError(t, err)
						if scenario == "subscription_reset" || scenario == "free_reset" {
							require.NoError(t, db.Model(&sub).Updates(map[string]any{"amount_used": 3, "reset_generation": 1}).Error)
							require.NoError(t, separateLogs.Model(&sub).Updates(map[string]any{"amount_used": 3, "reset_generation": 1}).Error)
						}
						if fixture.PauseDailySnapshot {
							require.NoError(t, client.LPush(t.Context(), fixture.RequestID+":finish", "continue").Err())
							_, err = client.BLPop(t.Context(), 20*time.Second, node+":daily_snapshot").Result()
							require.NoError(t, err)
							t.Log("durable transaction snapshot established; committing legacy daily settlement before its user lock")
							require.NoError(t, client.LPush(t.Context(), legacy.RequestID+":finish", "continue").Err())
							waitOld()
							require.NoError(t, client.LPush(t.Context(), node+":daily_commit", "continue").Err())
						} else {
							require.NoError(t, client.LPush(t.Context(), legacy.RequestID+":finish", "continue").Err())
							// SQLite cannot upgrade two concurrent read transactions into
							// writers; exercise the accepted-request interleaving in order.
							if fixture.Dialect == "sqlite" {
								waitOld()
							}
							require.NoError(t, client.LPush(t.Context(), fixture.RequestID+":finish", "continue").Err())
						}
						waitOld()
						waitNew()
					}
					actual := fixture.Actual + legacy.Actual
					count := 2
					wallet := 100 - actual
					if scenario == "legacy_refund" || scenario == "subscription_refund" {
						count = 1
					}
					if scenario == "projection_low" {
						actual, count, wallet = 60, 1, 45
						if role == "primary" {
							wallet = 40
						}
					}
					if scenario == "competing_low_balance" || scenario == "free_overflow" {
						actual, count, wallet = 80, 1, 20
					}
					if scenario == "subscription_reset" || scenario == "subscription_refund" {
						wallet = 100
					}
					if scenario == "free_reset" {
						wallet = 90
					}
					assert.Equal(t, wallet, getUserQuotaFromDB(t, user.Id))
					currentToken := getTokenFromDB(t, token.Id)
					assert.Equal(t, 100-actual, currentToken.RemainQuota)
					assert.Equal(t, actual, currentToken.UsedQuota)
					var current User
					require.NoError(t, db.First(&current, user.Id).Error)
					assert.Equal(t, actual, current.UsedQuota)
					assert.Equal(t, count, current.RequestCount)
					var currentChannel Channel
					require.NoError(t, db.First(&currentChannel, channel.Id).Error)
					assert.EqualValues(t, actual, currentChannel.UsedQuota)
					var budget UserDailyQuota
					require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
					assert.EqualValues(t, actual, budget.Used)
					assert.Zero(t, budget.Reserved)
					var nodeBudget DailyQuotaNodeUsage
					require.NoError(t, db.First(&nodeBudget, "node_id = ? AND user_id = ? AND day = ?", DailyQuotaNodeID(), user.Id, DailyQuotaDay(started)).Error)
					assert.EqualValues(t, actual, nodeBudget.Used)
					assert.Zero(t, nodeBudget.Reserved)
					var logs []Log
					require.NoError(t, logDB.Where("user_id = ? AND type = ?", user.Id, LogTypeConsume).Find(&logs).Error)
					require.Len(t, logs, count)
					loggedQuota := 0
					for _, log := range logs {
						loggedQuota += log.Quota
						var n int64
						require.NoError(t, logDB.Model(&SatelliteLogOutbox{}).Where("kind = ? AND source_id = ?", "log", fmt.Sprint(log.Id)).Count(&n).Error)
						if role == "primary" {
							assert.Zero(t, n, "primary logs must not be queued as satellite uploads")
						} else {
							assert.EqualValues(t, 1, n)
						}
					}
					assert.Equal(t, actual, loggedQuota)
					if sub.Id > 0 {
						require.NoError(t, db.First(&sub, sub.Id).Error)
						wantUsed := 3
						if scenario == "subscription_refund" {
							wantUsed = fixture.Actual
							var reservation SubscriptionPreConsumeRecord
							require.NoError(t, db.First(&reservation, "request_id = ?", legacy.RequestID).Error)
							assert.Equal(t, "refunded", reservation.Status)
						}
						if scenario == "free_overflow" {
							wantUsed = 100
							var rejected int64
							require.NoError(t, db.Model(&SubscriptionPreConsumeRecord{}).Where("request_id = ?", legacy.RequestID).Count(&rejected).Error)
							assert.Zero(t, rejected, "rejected wallet overflow cannot leave a free reservation")
						}
						assert.EqualValues(t, wantUsed, sub.AmountUsed)
					}
					var daily []DailyQuotaOutbox
					require.NoError(t, db.Where("request_id IN ?", []string{fixture.RequestID, legacy.RequestID}).Find(&daily).Error)
					wantDaily := 2
					if fixture.PauseProjection {
						wantDaily = 1
					}
					require.Len(t, daily, wantDaily)
					for _, row := range daily {
						assert.EqualValues(t, 2, row.Revision)
						assert.True(t, row.Pending)
						wantAmount := fixture.Actual
						if row.RequestID == legacy.RequestID {
							wantAmount = legacy.Actual
						}
						assert.EqualValues(t, wantAmount, row.Amount)
						var request DailyQuotaRequest
						require.NoError(t, db.First(&request, "node_id = ? AND request_id = ?", DailyQuotaNodeID(), row.RequestID).Error)
						assert.EqualValues(t, 2, request.Revision)
						assert.Equal(t, row.Action, request.Action)
						assert.Equal(t, row.Amount, request.Amount)
						assert.Zero(t, request.Reserved)
					}
					if role == "primary" {
						var settled RequestSettlement
						require.NoError(t, db.First(&settled, "request_id = ?", fixture.RequestID).Error)
						assert.Equal(t, "settled", settled.State)
						assert.True(t, settled.LogDelivered)
						assert.Equal(t, fixture.Actual, settled.ActualQuota)
						var receipts int64
						require.NoError(t, logDB.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "request-settlement", "request_settle", fixture.RequestID).Count(&receipts).Error)
						assert.EqualValues(t, 1, receipts, "replayed durable final must have one log delivery receipt")
						var accounting int64
						require.NoError(t, db.Model(&SatelliteAccountingState{}).Where("node_id = ?", node).Count(&accounting).Error)
						assert.Zero(t, accounting, "primary local settlement is not a satellite accounting upload")
						return
					}
					deltas, err := GetSatelliteAccountingDeltas(t.Context())
					require.NoError(t, err)
					for _, delta := range deltas {
						if delta.Entity == "user" {
							assert.EqualValues(t, wallet-100, delta.QuotaDelta)
							assert.EqualValues(t, actual, delta.UsedQuotaDelta)
							assert.EqualValues(t, count, delta.RequestCountDelta)
						}
						if delta.Entity == "token" {
							assert.EqualValues(t, -actual, delta.QuotaDelta)
							assert.EqualValues(t, actual, delta.UsedQuotaDelta)
						}
						if delta.Entity == "subscription" {
							expected := int64(actual)
							if scenario == "free_reset" {
								expected = 15
							}
							assert.Zero(t, delta.Generation)
							assert.Equal(t, expected, delta.UsedQuotaDelta)
						}
					}
					// Receiver stores are independent: a duplicated cumulative upload and
					// duplicated daily operation must converge without charging twice.
					DB, common.RedisEnabled = separateLogs, false
					for range 2 {
						require.NoError(t, ApplySatelliteAccountingDeltas(t.Context(), node, deltas))
						for _, row := range daily {
							require.NoError(t, ApplyDailyQuotaOperation(t.Context(), node, DailyQuotaOperation{RequestID: row.RequestID, UserID: row.UserID, StartedAt: row.StartedAt, Revision: row.Revision, Action: row.Action, Amount: row.Amount}))
						}
					}
					assert.Equal(t, wallet, getUserQuotaFromDB(t, user.Id))
					assert.Equal(t, 100-actual, getTokenFromDB(t, token.Id).RemainQuota)
					var received User
					require.NoError(t, separateLogs.First(&received, user.Id).Error)
					assert.Equal(t, actual, received.UsedQuota)
					assert.Equal(t, count, received.RequestCount)
					var receivedDaily UserDailyQuota
					require.NoError(t, separateLogs.First(&receivedDaily, "user_id = ? AND day = ?", user.Id, DailyQuotaDay(started)).Error)
					assert.EqualValues(t, actual, receivedDaily.Used)
					assert.Zero(t, receivedDaily.Reserved)
					if sub.Id > 0 {
						require.NoError(t, separateLogs.First(&sub, sub.Id).Error)
						assert.EqualValues(t, 3, sub.AmountUsed, "late old-period changes cannot consume the new period")
					}
					DB, LOG_DB, common.RedisEnabled = db, db, true
				})
			}
		})
	}
}

func testRequestGrantLifecycle(t *testing.T, db, separateLogs *gorm.DB, scenario string) {
	t.Helper()
	require.NotEmpty(t, os.Getenv("TEST_REQUEST_REDIS_ADDR"), "grant interleavings require the isolated Redis fixture")
	store := db
	if scenario == "legacy_without_store" {
		store = separateLogs
		require.False(t, store.Migrator().HasTable(&RequestSettlement{}))
		require.NoError(t, store.AutoMigrate(&User{}, &SubscriptionPlan{}, &UserSubscription{}, &SubscriptionPreConsumeRecord{}))
	}
	DB, LOG_DB = store, store
	t.Cleanup(func() { DB, LOG_DB = db, db })
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	user := createReserveTestUser(t, 100)
	require.NoError(t, store.Model(&user).Update("group", "grant-premium").Error)
	plan := SubscriptionPlan{Title: "grant-lifecycle", TotalAmount: 30, QuotaResetPeriod: "never", UpgradeGroup: "grant-premium"}
	require.NoError(t, store.Create(&plan).Error)
	started := common.GetTimestamp()
	sub := UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 30, Status: "active", StartTime: started - 1, EndTime: started + 3600, UpgradeGroup: "grant-premium", PrevUserGroup: "default", DowngradeGroup: "default"}
	require.NoError(t, store.Create(&sub).Error)
	if scenario == "legacy_without_store" {
		_, err := AdminDeleteUserSubscription(sub.Id)
		require.NoError(t, err)
		var current User
		require.NoError(t, store.First(&current, user.Id).Error)
		assert.Equal(t, "default", current.Group)
		// A deleted account may still have grant metadata to cancel or remove.
		sub.Id = 0
		require.NoError(t, store.Create(&sub).Error)
		require.NoError(t, store.Unscoped().Delete(&user).Error)
		_, err = AdminInvalidateUserSubscription(sub.Id)
		require.NoError(t, err)
		_, err = AdminDeleteUserSubscription(sub.Id)
		require.NoError(t, err)
		// First enablement can race a delete that observed the old schema.
		// Pause before its user lock, migrate and reserve through the real API,
		// then require the delete's locked view to see the new pending owner.
		user = createReserveTestUser(t, 100)
		sub.Id, sub.UserId, sub.Status, sub.EndTime = 0, user.Id, "active", started+3600
		require.NoError(t, store.Create(&sub).Error)
		requestID := "grant-migration-" + common.GetUUID()
		fixture := mixedRequestProcessFixture{Dialect: store.Dialector.Name(), CryptoSecret: common.CryptoSecret, Role: "primary", SQLAuthority: true, Node: requestID, RequestID: requestID, Barrier: requestID, UserID: user.Id, SubscriptionID: sub.Id, StartedAt: started, Action: "grant_delete", Funding: "migration_visible", PauseAdminBeforeUser: store.Dialector.Name() != "sqlite"}
		switch fixture.Dialect {
		case "sqlite":
			fixture.MainDSN = store.Dialector.(*sqlite.Dialector).DSN
		case "mysql":
			fixture.MainDSN = os.Getenv("TEST_MYSQL_LOG_DSN")
		case "postgres":
			fixture.MainDSN = os.Getenv("TEST_POSTGRES_LOG_DSN")
		}
		fixture.LogDSN = fixture.MainDSN
		address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
		require.NotEmpty(t, address)
		control := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
		require.NoError(t, control.Ping(t.Context()).Err())
		t.Cleanup(func() { assert.NoError(t, control.Close()) })
		// These two tables were absent at entry and belong solely to this case.
		t.Cleanup(func() { assert.NoError(t, store.Migrator().DropTable(&RequestRealtimeReceipt{}, &RequestSettlement{})) })
		var waitDelete func()
		if fixture.PauseAdminBeforeUser {
			waitDelete = startMixedRequestProcess(t, fixture, false)
			_, err = control.BLPop(t.Context(), 20*time.Second, requestID+":admin_user_wait").Result()
			require.NoError(t, err)
		}
		require.NoError(t, InitRequestSettlementStore())
		_, err = ReserveRequestSettlement(t.Context(), RequestReservation{RequestID: requestID, UserID: user.Id, Funding: "subscription", StartedAt: started, ModelName: "test-model", Target: 20, RequireQuota: true})
		require.NoError(t, err)
		if waitDelete != nil {
			require.NoError(t, control.LPush(t.Context(), requestID+":admin_continue", "continue").Err())
			waitDelete()
		} else {
			startMixedRequestProcess(t, fixture, false)()
		}
		require.NoError(t, store.First(&sub, sub.Id).Error)
		assert.EqualValues(t, 20, sub.AmountUsed)
		require.NoError(t, StageRequestSettlement(t.Context(), requestID, RequestSettlementPayload{Version: 1, Refund: true}))
		_, err = ApplyRequestSettlement(t.Context(), requestID)
		require.NoError(t, err)
		require.NoError(t, DeliverRequestSettlementLog(t.Context(), requestID))
		_, err = AdminDeleteUserSubscription(sub.Id)
		require.NoError(t, err)
		return
	}
	id := "grant-" + common.GetUUID()
	// Retained ownership protects a grant even when its monetary reservation
	// is zero; deletion must not key the guard only on a positive amount.
	zero := RequestSettlement{RequestID: id + "-zero", UserID: user.Id, SubscriptionID: sub.Id, Funding: "subscription", State: "reserved", StartedAt: started}
	require.NoError(t, db.Create(&zero).Error)
	for _, state := range []any{"reserved", "pending", "future-terminal", "unknown", "", nil} {
		require.NoError(t, db.Model(&zero).Update("state", state).Error)
		_, err := AdminDeleteUserSubscription(sub.Id)
		require.ErrorContains(t, err, "A subscription with pending requests cannot be deleted", "state=%v", state)
	}
	require.NoError(t, db.Delete(&zero).Error)
	token := createReserveTestToken(t, 100)
	require.NoError(t, db.Model(&token).Update("user_id", user.Id).Error)
	spec := RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: "subscription", ModelName: "test-model", StartedAt: started, Target: 20, RequireQuota: true}
	payload := RequestSettlementPayload{Version: 1, Actual: 40, CountUsage: true, ObservedUsage: &RequestSettlementUsage{PromptTokens: 30, CompletionTokens: 10}, Log: &Log{UserId: user.Id, TokenId: token.Id, RequestId: id, CreatedAt: started, Type: LogTypeConsume, ModelName: "test-model", Quota: 40, PromptTokens: 30, CompletionTokens: 10, Other: `{"admin_info":{"local_count_tokens":true}}`}}
	applying := strings.HasSuffix(scenario, "_apply")
	if applying {
		_, err := ReserveRequestSettlement(t.Context(), spec)
		require.NoError(t, err)
		require.NoError(t, StageRequestSettlement(t.Context(), id, payload))
		if scenario == "expire_vs_apply" {
			require.NoError(t, db.Model(&sub).Update("end_time", started-1).Error)
		}
	}
	fixture := mixedRequestProcessFixture{Dialect: db.Dialector.Name(), CryptoSecret: common.CryptoSecret, Role: "primary", SQLAuthority: true, Node: id, RequestID: id, Barrier: id, UserID: user.Id, TokenID: token.Id, TokenKey: token.Key, SubscriptionID: sub.Id, StartedAt: started, Target: 20, Action: "grant_reserve"}
	if applying {
		fixture.Action = "grant_apply"
	}
	switch fixture.Dialect {
	case "sqlite":
		fixture.MainDSN = db.Dialector.(*sqlite.Dialector).DSN
	case "mysql":
		fixture.MainDSN = os.Getenv("TEST_MYSQL_DSN")
	case "postgres":
		fixture.MainDSN = os.Getenv("TEST_POSTGRES_DSN")
	}
	fixture.LogDSN = fixture.MainDSN
	fixture.PauseDailySnapshot = fixture.Dialect != "sqlite"
	admin := fixture
	admin.Action = "grant_delete"
	if scenario == "cancel_vs_reserve" {
		admin.Action = "grant_cancel"
	}
	if scenario == "expire_vs_apply" {
		admin.Action = "grant_expire"
	}
	admin.Funding = scenario // Expected admin outcome, not a source selection.
	if fixture.Dialect == "sqlite" {
		// SQLite writer serialization is exercised explicitly in order.
		startMixedRequestProcess(t, fixture, true)()
		startMixedRequestProcess(t, admin, false)()
	} else {
		control := redis.NewClient(&redis.Options{Addr: os.Getenv("TEST_REQUEST_REDIS_ADDR"), MaxRetries: -1})
		require.NoError(t, control.Ping(t.Context()).Err())
		t.Cleanup(func() { assert.NoError(t, control.Close()) })
		waitFinancial := startMixedRequestProcess(t, fixture, true)
		_, err := control.BLPop(t.Context(), 20*time.Second, id+":financial_user_locked").Result()
		require.NoError(t, err)
		if !applying {
			var parents int64
			require.NoError(t, db.Model(&RequestSettlement{}).Where("request_id = ?", id).Count(&parents).Error)
			assert.Zero(t, parents, "the first reservation is still uncommitted when administration begins")
		}
		waitAdmin := startMixedRequestProcess(t, admin, false)
		_, err = control.BLPop(t.Context(), 20*time.Second, id+":admin_user_wait").Result()
		require.NoError(t, err)
		require.NoError(t, control.LPush(t.Context(), id+":financial_continue", "continue").Err())
		waitFinancial()
		waitAdmin()
	}
	if scenario == "cancel_vs_reserve" || scenario == "expire_vs_apply" {
		require.NoError(t, db.First(&sub, sub.Id).Error)
		want := "cancelled"
		if scenario == "expire_vs_apply" {
			want = "expired"
		}
		assert.Equal(t, want, sub.Status)
		var current User
		require.NoError(t, db.First(&current, user.Id).Error)
		assert.Equal(t, "default", current.Group)
		next := spec
		next.RequestID, next.Target = id+"-after-cancel", 1
		_, err := ReserveRequestSettlement(t.Context(), next)
		require.Error(t, err, "cancelled or expired grants must reject new admission")
	}
	require.NoError(t, StageRequestSettlement(t.Context(), id, payload))
	_, err := ApplyRequestSettlement(t.Context(), id)
	require.NoError(t, err, "cancel/expiry must not prevent settlement of already-admitted work")
	var settled RequestSettlement
	require.NoError(t, db.First(&settled, "request_id = ?", id).Error)
	assert.False(t, settled.LogDelivered)
	assert.EqualValues(t, 40, settled.SubscriptionUsed)
	if scenario != "delete_vs_apply" {
		_, err = AdminDeleteUserSubscription(sub.Id)
		require.NoError(t, err, "the last financial terminal allows deletion before log delivery")
	}
	var grants int64
	require.NoError(t, db.Model(&UserSubscription{}).Where("id = ?", sub.Id).Count(&grants).Error)
	assert.Zero(t, grants)
	for range 2 {
		require.NoError(t, DeliverRequestSettlementLog(t.Context(), id))
	}
	assert.Equal(t, 100, getUserQuotaFromDB(t, user.Id))
	assert.Equal(t, 60, getTokenFromDB(t, token.Id).RemainQuota)
	var current User
	require.NoError(t, db.First(&current, user.Id).Error)
	assert.Equal(t, 40, current.UsedQuota)
	assert.Equal(t, 1, current.RequestCount)
	assert.Equal(t, "default", current.Group)
	var logs []Log
	require.NoError(t, db.Where("request_id = ?", id).Find(&logs).Error)
	require.Len(t, logs, 1)
	assert.Equal(t, 40, logs[0].Quota)
	if scenario == "delete_vs_reserve" {
		orphan := createReserveTestUser(t, 100)
		sub.Id, sub.UserId, sub.AmountUsed, sub.Status, sub.EndTime = 0, orphan.Id, 0, "active", started+3600
		require.NoError(t, db.Create(&sub).Error)
		pending := RequestSettlement{RequestID: id + "-orphan", UserID: orphan.Id, SubscriptionID: sub.Id, Funding: "subscription", State: "reserved", StartedAt: started}
		require.NoError(t, db.Create(&pending).Error)
		require.NoError(t, db.Unscoped().Delete(&orphan).Error)
		_, err := AdminDeleteUserSubscription(sub.Id)
		require.ErrorContains(t, err, "A subscription with pending requests cannot be deleted")
		require.NoError(t, db.Delete(&pending).Error)
		_, err = AdminDeleteUserSubscription(sub.Id)
		require.NoError(t, err, "an orphan with no monetary owner remains removable metadata")
	}
}

func testDailyQuotaConcurrency(t *testing.T, db *gorm.DB, scenario string) {
	t.Helper()
	DB, LOG_DB = db, db
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, db.AutoMigrate(&DailyQuotaHistoryState{}))
	address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
	require.NotEmpty(t, address)
	control := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
	require.NoError(t, control.Ping(t.Context()).Err())
	t.Cleanup(func() { assert.NoError(t, control.Close()) })
	started := common.GetTimestamp()
	day := DailyQuotaDay(started)
	prefix := "daily-gap-" + common.GetUUID()
	users := []User{createReserveTestUser(t, 100), createReserveTestUser(t, 100)}
	for _, user := range users {
		require.NoError(t, db.Model(&user).Update("daily_quota_limit", 30).Error)
	}
	state := DailyQuotaHistoryState{NodeID: "primary", ReadyDay: day, ProjectionReady: true}
	require.NoError(t, db.Where("node_id = ?", state.NodeID).Assign(state).FirstOrCreate(&state).Error)
	fixture := mixedRequestProcessFixture{Dialect: db.Dialector.Name(), CryptoSecret: common.CryptoSecret, Role: "primary", SQLAuthority: true, Node: prefix, Barrier: prefix, StartedAt: started, Target: 10, Actual: 7}
	switch fixture.Dialect {
	case "sqlite":
		fixture.MainDSN = db.Dialector.(*sqlite.Dialector).DSN
	case "mysql":
		fixture.MainDSN = os.Getenv("TEST_MYSQL_DSN")
	case "postgres":
		fixture.MainDSN = os.Getenv("TEST_POSTGRES_DSN")
	}
	fixture.LogDSN = fixture.MainDSN
	if scenario == "snapshot_revision" {
		for _, user := range users {
			require.NoError(t, db.Create(&UserDailyQuota{UserID: user.Id, Day: day, Used: 3, Reserved: 2, ExternalUsed: 10, ExternalReserved: 4, SnapshotRevision: 1, SnapshotReady: true}).Error)
		}
		fixture.Role, fixture.Action = "satellite", "daily_snapshot"
		fixture.PauseDailySnapshot = fixture.Dialect != "sqlite"
		fixture.Snapshot = &DailyQuotaSnapshot{Day: day, ObservedAt: started, Ready: true, Users: []DailyQuotaAnchor{
			{UserID: users[0].Id, Revision: 2, Used: 20, Reserved: 10, OwnUsed: 3, OwnReserved: 2},
			{UserID: users[1].Id, Revision: 2, Used: 20, Reserved: 10, OwnUsed: 3, OwnReserved: 2},
		}}
		newer := fixture
		newer.PauseDailySnapshot = false
		newer.Snapshot = &DailyQuotaSnapshot{Day: day, ObservedAt: started, Ready: true, Users: []DailyQuotaAnchor{{UserID: users[1].Id, Revision: 3, Used: 40, Reserved: 12, OwnUsed: 3, OwnReserved: 2}}}
		if fixture.Dialect == "sqlite" {
			// SQLite serializes writers: prove older replay semantics, not two
			// simultaneously suspended write transactions.
			startMixedRequestProcess(t, newer, false)()
			startMixedRequestProcess(t, fixture, false)()
		} else {
			waitOld := startMixedRequestProcess(t, fixture, false)
			_, err := control.BLPop(t.Context(), 20*time.Second, prefix+":daily_snapshot").Result()
			require.NoError(t, err)
			startMixedRequestProcess(t, newer, false)()
			require.NoError(t, control.LPush(t.Context(), prefix+":daily_commit", "continue").Err())
			waitOld()
		}
		for i, user := range users {
			var budget UserDailyQuota
			require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, day).Error)
			assert.EqualValues(t, 3, budget.Used)
			assert.EqualValues(t, 2, budget.Reserved)
			assert.EqualValues(t, 2+i, budget.SnapshotRevision)
			assert.EqualValues(t, 17+20*i, budget.ExternalUsed)
			assert.EqualValues(t, 8+2*i, budget.ExternalReserved)
		}
		return
	}

	// Legitimate committed sentinel requests bound the same initial index gap
	// for distinct users and new request IDs; no user-row lock serializes them.
	for i, suffix := range []string{"0", "3"} {
		_, err := StageDailyQuotaOperation(t.Context(), prefix+suffix, users[i].Id, started, "reserve", 0)
		require.NoError(t, err)
	}
	fixture.Action = "daily_" + scenario
	fixture.PauseDailySnapshot = fixture.Dialect != "sqlite"
	fixtures := []mixedRequestProcessFixture{fixture, fixture}
	for i := range fixtures {
		fixtures[i].UserID, fixtures[i].RequestID = users[i].Id, fmt.Sprintf("%s%d", prefix, i+1)
	}
	if fixture.Dialect == "sqlite" {
		for _, worker := range fixtures {
			startMixedRequestProcess(t, worker, false)()
		}
	} else {
		waitFirst := startMixedRequestProcess(t, fixtures[0], false)
		waitSecond := startMixedRequestProcess(t, fixtures[1], false)
		for range 2 {
			_, err := control.BLPop(t.Context(), 20*time.Second, prefix+":daily_gap").Result()
			require.NoError(t, err)
		}
		for _, worker := range fixtures {
			require.NoError(t, control.LPush(t.Context(), worker.RequestID+":daily_gap_continue", "continue").Err())
		}
		waitFirst()
		waitSecond()
	}
	for _, worker := range fixtures {
		var budget UserDailyQuota
		require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", worker.UserID, day).Error)
		assert.EqualValues(t, 7, budget.Used)
		assert.Zero(t, budget.Reserved)
		var request DailyQuotaRequest
		require.NoError(t, db.First(&request, "node_id = ? AND request_id = ?", "primary", worker.RequestID).Error)
		assert.EqualValues(t, 2, request.Revision)
		assert.EqualValues(t, 7, request.Amount)
		assert.Equal(t, "settle", request.Action)
		assert.Zero(t, request.Reserved)
		if scenario == "first_outbox_gap" {
			var outbox DailyQuotaOutbox
			require.NoError(t, db.First(&outbox, "request_id = ?", worker.RequestID).Error)
			assert.EqualValues(t, 2, outbox.Revision)
			assert.True(t, outbox.Pending)
		}
	}
	// These are the identity/rollback boundaries of the new initial rows,
	// exercised once per engine beside the direct-import gap case.
	if scenario != "first_request_gap" {
		return
	}
	zeroID, rejectedID := prefix+"zero", prefix+"rejected"
	op, err := StageDailyQuotaOperation(t.Context(), zeroID, users[0].Id, started, "reserve", 0)
	require.NoError(t, err)
	assert.EqualValues(t, 1, op.Revision)
	require.NoError(t, AcknowledgeDailyQuotaOperation(t.Context(), zeroID, 1))
	op, err = StageDailyQuotaOperation(t.Context(), zeroID, users[0].Id, started, "reserve", 0)
	require.NoError(t, err)
	assert.EqualValues(t, 1, op.Revision)
	var zeroOutbox DailyQuotaOutbox
	require.NoError(t, db.First(&zeroOutbox, "request_id = ?", zeroID).Error)
	assert.EqualValues(t, 1, zeroOutbox.Revision)
	assert.False(t, zeroOutbox.Pending, "replay must not re-arm an acknowledged operation")
	var zeroRequest DailyQuotaRequest
	require.NoError(t, db.First(&zeroRequest, "node_id = ? AND request_id = ?", "primary", zeroID).Error)
	assert.EqualValues(t, 1, zeroRequest.Revision)
	assert.Equal(t, "reserve", zeroRequest.Action)
	_, err = StageDailyQuotaOperation(t.Context(), rejectedID, users[0].Id, started, "reserve", 30)
	require.ErrorIs(t, err, ErrDailyQuotaExceeded)
	for _, row := range []any{&DailyQuotaRequest{}, &DailyQuotaOutbox{}} {
		var count int64
		require.NoError(t, db.Model(row).Where("request_id = ?", rejectedID).Count(&count).Error)
		assert.Zero(t, count, "rejected admission must roll back its initial row")
	}
	old := DailyQuotaOperation{RequestID: prefix + "old", UserID: users[0].Id, StartedAt: started - 31*86400, Revision: 1, Action: "history", Amount: 5}
	require.NoError(t, ApplyDailyQuotaOperation(t.Context(), "primary", old))
	var oldCount int64
	require.NoError(t, db.Model(&DailyQuotaRequest{}).Where("request_id = ?", old.RequestID).Count(&oldCount).Error)
	assert.Zero(t, oldCount, "unknown expired history remains ignored")
	require.NoError(t, db.Model(&UserDailyQuota{}).Where("user_id = ? AND day = ?", users[0].Id, DailyQuotaDay(old.StartedAt)).Count(&oldCount).Error)
	assert.Zero(t, oldCount, "ignored history cannot create a daily budget")
	_, err = StageDailyQuotaOperation(t.Context(), zeroID, users[1].Id, started, "reserve", 0)
	require.ErrorIs(t, err, ErrDailyQuotaUnavailable)
	_, err = StageDailyQuotaOperation(t.Context(), zeroID, users[0].Id, started-86400, "reserve", 0)
	require.ErrorIs(t, err, ErrDailyQuotaUnavailable)
	conflict := DailyQuotaOperation{RequestID: fixtures[0].RequestID, UserID: users[1].Id, StartedAt: started, Revision: 3, Action: "settle", Amount: 9}
	require.ErrorIs(t, ApplyDailyQuotaOperation(t.Context(), "primary", conflict), ErrDailyQuotaUnavailable)
	conflict.UserID, conflict.StartedAt = users[0].Id, started-86400
	require.ErrorIs(t, ApplyDailyQuotaOperation(t.Context(), "primary", conflict), ErrDailyQuotaUnavailable)
	for _, row := range []any{&DailyQuotaRequest{}, &DailyQuotaOutbox{}} {
		var count int64
		require.NoError(t, db.Model(row).Where("request_id LIKE ? AND revision = ?", prefix+"%", 0).Count(&count).Error)
		assert.Zero(t, count, "no completed operation may expose an initial revision-zero row")
	}
}

func TestRequestSettlementMixedProcess(t *testing.T) {
	path := os.Getenv("TEST_REQUEST_MIXED_FIXTURE")
	if path == "" {
		return
	}
	var fixture mixedRequestProcessFixture
	raw, err := os.ReadFile(path)
	require.NoError(t, err)
	require.NoError(t, common.Unmarshal(raw, &fixture))
	common.CryptoSecret = fixture.CryptoSecret
	open := func(dsn string) *gorm.DB {
		var driver gorm.Dialector
		switch fixture.Dialect {
		case "sqlite":
			driver = sqlite.Open(dsn)
		case "mysql":
			driver = mysql.Open(dsn)
		case "postgres":
			driver = postgres.Open(dsn)
		default:
			t.Fatal("unknown test database")
		}
		db, err := gorm.Open(driver, &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		sqlDB.SetMaxOpenConns(1)
		t.Cleanup(func() { assert.NoError(t, sqlDB.Close()) })
		return db
	}
	DB, LOG_DB = open(fixture.MainDSN), open(fixture.LogDSN)
	common.SetDatabaseTypes(common.DatabaseType(fixture.Dialect), common.DatabaseType(fixture.Dialect))
	initCol()
	if fixture.Dialect == "mysql" && fixture.PauseDailySnapshot {
		var isolation string
		require.NoError(t, DB.Raw("SELECT @@tx_isolation").Scan(&isolation).Error)
		require.Equal(t, "REPEATABLE-READ", strings.ToUpper(isolation))
	}
	t.Setenv("SATELLITE_ROLE", fixture.Role)
	t.Setenv("SATELLITE_NODE_ID", fixture.Node)
	common.BatchUpdateEnabled, common.DataExportEnabled = fixture.Batch, false
	common.RDB = redis.NewClient(&redis.Options{Addr: os.Getenv("TEST_REQUEST_REDIS_ADDR"), MaxRetries: -1})
	common.RedisEnabled = true
	control := redis.NewClient(&redis.Options{Addr: os.Getenv("TEST_REQUEST_REDIS_ADDR"), MaxRetries: -1})
	t.Cleanup(func() { assert.NoError(t, common.RDB.Close()); assert.NoError(t, control.Close()) })
	if strings.HasPrefix(fixture.Action, "grant_") {
		common.RedisEnabled = false
		financial := fixture.Action == "grant_reserve" || fixture.Action == "grant_apply"
		if fixture.PauseDailySnapshot || fixture.PauseAdminBeforeUser {
			var once atomic.Bool
			const callback = "test:grant-lifecycle"
			hook := func(tx *gorm.DB) {
				if tx.Error != nil || tx.Statement.Table != "users" {
					return
				}
				if _, locked := tx.Statement.Clauses["FOR"]; !locked {
					return
				}
				if !financial {
					// Expiration may visit other fixture users first; only the
					// competing owner's lock is evidence for this interleaving.
					where, ok := tx.Statement.Clauses["WHERE"].Expression.(clause.Where)
					if !ok {
						return
					}
					matched := false
					for _, expression := range where.Exprs {
						if item, ok := expression.(clause.Expr); ok && item.SQL == "id = ?" && len(item.Vars) == 1 {
							id, ok := item.Vars[0].(int)
							matched = ok && id == fixture.UserID
						}
					}
					if !matched {
						return
					}
				}
				if !once.CompareAndSwap(false, true) {
					return
				}
				ctx := tx.Statement.Context
				ready := fixture.Barrier + ":admin_user_wait"
				if financial {
					ready = fixture.Barrier + ":financial_user_locked"
				}
				if err := control.LPush(ctx, ready, "ready").Err(); err != nil {
					tx.AddError(err)
					return
				}
				if financial {
					_, err := control.BLPop(ctx, 20*time.Second, fixture.Barrier+":financial_continue").Result()
					tx.AddError(err)
				} else if fixture.PauseAdminBeforeUser {
					_, err := control.BLPop(ctx, 20*time.Second, fixture.Barrier+":admin_continue").Result()
					tx.AddError(err)
				}
			}
			if financial {
				require.NoError(t, DB.Callback().Query().After("gorm:query").Register(callback, hook))
			} else {
				require.NoError(t, DB.Callback().Query().Before("gorm:query").Register(callback, hook))
			}
			defer DB.Callback().Query().Remove(callback)
		}
		switch fixture.Action {
		case "grant_reserve":
			_, err := ReserveRequestSettlement(t.Context(), RequestReservation{RequestID: fixture.RequestID, UserID: fixture.UserID, TokenID: fixture.TokenID, Funding: "subscription", ModelName: "test-model", StartedAt: fixture.StartedAt, Target: fixture.Target, RequireQuota: true})
			require.NoError(t, err)
		case "grant_apply":
			_, err := ApplyRequestSettlement(t.Context(), fixture.RequestID)
			require.NoError(t, err)
		case "grant_delete":
			_, err := AdminDeleteUserSubscription(fixture.SubscriptionID)
			if fixture.Funding == "delete_vs_reserve" || fixture.Funding == "migration_visible" {
				require.ErrorContains(t, err, "A subscription with pending requests cannot be deleted")
			} else {
				require.NoError(t, err)
			}
		case "grant_cancel":
			_, err := AdminInvalidateUserSubscription(fixture.SubscriptionID)
			require.NoError(t, err)
		case "grant_expire":
			_, err := ExpireDueSubscriptions(10000)
			require.NoError(t, err)
		}
		return
	}
	if strings.HasPrefix(fixture.Action, "daily_") {
		if fixture.PauseDailySnapshot {
			modelName := "DailyQuotaRequest"
			if fixture.Action == "daily_first_outbox_gap" {
				modelName = "DailyQuotaOutbox"
			}
			if fixture.Action == "daily_snapshot" {
				modelName = "UserDailyQuota"
			}
			table := DB.NamingStrategy.TableName(modelName)
			var paused atomic.Bool
			const callback = "test:daily-concurrency"
			require.NoError(t, DB.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
				if tx.Error != nil || tx.Statement.Table != table || !paused.CompareAndSwap(false, true) {
					return
				}
				ready, resume := fixture.Barrier+":daily_gap", fixture.RequestID+":daily_gap_continue"
				if fixture.Action == "daily_snapshot" {
					ready, resume = fixture.Barrier+":daily_snapshot", fixture.Barrier+":daily_commit"
				}
				ctx := tx.Statement.Context
				if err := control.LPush(ctx, ready, "ready").Err(); err != nil {
					tx.AddError(err)
					return
				}
				_, err := control.BLPop(ctx, 20*time.Second, resume).Result()
				tx.AddError(err)
			}))
			defer DB.Callback().Query().Remove(callback)
		}
		if fixture.Action == "daily_snapshot" {
			for range 2 {
				require.NoError(t, ApplyDailyQuotaSnapshot(t.Context(), fixture.Snapshot))
			}
			return
		}
		if fixture.Action == "daily_first_outbox_gap" {
			op, err := StageDailyQuotaOperation(t.Context(), fixture.RequestID, fixture.UserID, fixture.StartedAt, "reserve", int64(fixture.Target))
			require.NoError(t, err)
			assert.EqualValues(t, 1, op.Revision)
			for range 2 {
				op, err = StageDailyQuotaOperation(t.Context(), fixture.RequestID, fixture.UserID, fixture.StartedAt, "settle", int64(fixture.Actual))
				require.NoError(t, err)
				assert.EqualValues(t, 2, op.Revision)
			}
		} else {
			op := DailyQuotaOperation{RequestID: fixture.RequestID, UserID: fixture.UserID, StartedAt: fixture.StartedAt, Revision: 1, Action: "reserve", Amount: int64(fixture.Target)}
			require.NoError(t, ApplyDailyQuotaOperation(t.Context(), "primary", op, true))
			op.Revision, op.Action, op.Amount = 2, "settle", int64(fixture.Actual)
			for range 2 {
				require.NoError(t, ApplyDailyQuotaOperation(t.Context(), "primary", op))
			}
		}
		return
	}
	if fixture.Action == "batch_guard" {
		require.False(t, common.IsSatellite())
		require.False(t, RequestSettlementEnabled())
		require.False(t, RequestQuotaSQLAuthoritative())
		reserved, err := TryReserveUserQuota(fixture.UserID, 80)
		require.NoError(t, err)
		require.True(t, reserved)
		reserved, err = TryReserveTokenQuota(fixture.TokenID, fixture.TokenKey, 80, false)
		require.NoError(t, err)
		require.True(t, reserved)
		assert.Equal(t, 100, getUserQuotaFromDB(t, fixture.UserID))
		assert.Equal(t, 100, getTokenFromDB(t, fixture.TokenID).RemainQuota)
		quota, err := GetUserQuotaForAdmission(fixture.UserID, 50)
		require.NoError(t, err)
		assert.Equal(t, 20, quota, "unflushed batch reservations remain authoritative in Redis")
		reserved, err = TryReserveUserQuota(fixture.UserID, 50)
		require.NoError(t, err)
		assert.False(t, reserved)
		reserved, err = TryReserveTokenQuota(fixture.TokenID, fixture.TokenKey, 50, false)
		require.NoError(t, err)
		assert.False(t, reserved)
		require.NoError(t, control.HSet(t.Context(), getTokenCacheKey(fixture.TokenKey), "RemainQuota", 0).Err())
		_, err = ValidateUserToken(fixture.TokenKey)
		require.ErrorIs(t, err, ErrTokenInvalid, "batch admission must not replace a spent cache with unflushed SQL")
		return
	}
	if fixture.Role == "primary" {
		require.False(t, common.IsSatellite())
		require.True(t, RequestQuotaSQLAuthoritative())
	}
	if fixture.Action == "projection_low" || fixture.Action == "competing_low_balance" || fixture.Action == "free_overflow" {
		require.False(t, RequestSettlementEnabled())
		if fixture.Action == "projection_low" {
			wantWallet := 45
			if fixture.Role == "primary" {
				wantWallet = 40
				require.NoError(t, control.PExpireAt(t.Context(), getUserCacheKey(fixture.UserID), time.Unix(1, 0)).Err())
			} else {
				require.NoError(t, IncreaseUserQuota(fixture.UserID, 5, false))
			}
			// Expire the token hash through Redis expiry (no mutation fence).
			require.NoError(t, control.PExpireAt(t.Context(), getTokenCacheKey(fixture.TokenKey), time.Unix(1, 0)).Err())
			user, err := GetUserCache(fixture.UserID)
			require.NoError(t, err)
			require.Equal(t, wantWallet, user.Quota)
			token, err := GetTokenByKey(fixture.TokenKey, false)
			require.NoError(t, err)
			require.Equal(t, 40, token.RemainQuota)
		} else if fixture.Action == "free_overflow" {
			cached, err := GetUserCache(fixture.UserID)
			require.NoError(t, err)
			require.Equal(t, 100, cached.Quota)
			require.Equal(t, 20, getUserQuotaFromDB(t, fixture.UserID))
			_, err = UpdateFreeAllowanceFunding(fixture.RequestID, fixture.UserID, "test-model", 50, "reserve")
			require.ErrorIs(t, err, ErrFreeAllowanceWalletInsufficient)
		} else {
			if fixture.Role == "primary" {
				cached, err := GetUserCache(fixture.UserID)
				require.NoError(t, err)
				require.Equal(t, 100, cached.Quota)
				require.Equal(t, 20, getUserQuotaFromDB(t, fixture.UserID))
				cachedToken, err := cacheGetTokenByKey(fixture.TokenKey)
				require.NoError(t, err)
				require.Equal(t, 100, cachedToken.RemainQuota)
				require.Equal(t, 20, getTokenFromDB(t, fixture.TokenID).RemainQuota)
			}
			reserved, err := TryReserveUserQuota(fixture.UserID, 50)
			require.NoError(t, err)
			assert.False(t, reserved)
			reserved, err = TryReserveTokenQuota(fixture.TokenID, fixture.TokenKey, 50, false)
			require.NoError(t, err)
			assert.False(t, reserved)
			dailyAmount := int64(50)
			if fixture.Role == "primary" {
				dailyAmount = 150
			}
			_, err = StageDailyQuotaOperation(t.Context(), fixture.RequestID, fixture.UserID, fixture.StartedAt, "reserve", dailyAmount)
			require.ErrorIs(t, err, ErrDailyQuotaExceeded)
		}
		require.NoError(t, control.LPush(t.Context(), fixture.Barrier+":hydrated", "ready").Err())
		_, err = control.BLPop(t.Context(), 20*time.Second, fixture.Barrier+":observe").Result()
		require.NoError(t, err)
		if fixture.Action == "projection_low" {
			wantWallet := 45
			if fixture.Role == "primary" {
				wantWallet = 40
			}
			cachedUser, err := GetUserCache(fixture.UserID)
			require.NoError(t, err)
			if fixture.Role == "primary" {
				assert.Equal(t, wantWallet-60, cachedUser.Quota)
				cachedToken, err := cacheGetTokenByKey(fixture.TokenKey)
				require.NoError(t, err)
				assert.Equal(t, -20, cachedToken.RemainQuota)
			} else {
				assert.Equal(t, wantWallet, cachedUser.Quota, "late invalidation must not subtract a debit already included in the refill")
				cachedToken, err := GetTokenByKey(fixture.TokenKey, false)
				require.NoError(t, err)
				assert.Equal(t, 40, cachedToken.RemainQuota, "the old token lookup must work without the new admission fallback")
			}
			quota, err := GetUserQuotaForAdmission(fixture.UserID, 1)
			require.NoError(t, err)
			assert.Equal(t, wantWallet, quota)
			token, err := ValidateUserToken(fixture.TokenKey)
			require.NoError(t, err)
			assert.Equal(t, 40, token.RemainQuota)
			if fixture.Role == "primary" {
				// A low projection must not prevent an actual legacy admission;
				// refund its reservation so only the durable request remains charged.
				reserved, err := TryReserveUserQuota(fixture.UserID, 10)
				require.NoError(t, err)
				require.True(t, reserved)
				reserved, err = TryReserveTokenQuota(fixture.TokenID, fixture.TokenKey, 10, false)
				require.NoError(t, err)
				require.True(t, reserved)
				assert.Equal(t, 30, getUserQuotaFromDB(t, fixture.UserID))
				assert.Equal(t, 30, getTokenFromDB(t, fixture.TokenID).RemainQuota)
				require.NoError(t, IncreaseUserQuota(fixture.UserID, 10, false))
				require.NoError(t, IncreaseTokenQuota(fixture.TokenID, fixture.TokenKey, 10))
			}
		}
		return
	}
	if fixture.Action == "durable" {
		require.True(t, RequestSettlementEnabled())
		if fixture.PauseProjection {
			common.RDB.AddHook(&mixedRequestProjectionBarrier{control: control, prefix: fixture.Barrier, userKey: getUserCacheKey(fixture.UserID)})
		}
	} else {
		require.False(t, RequestSettlementEnabled())
	}
	_, err = StageDailyQuotaOperation(t.Context(), fixture.RequestID, fixture.UserID, fixture.StartedAt, "reserve", int64(fixture.Target))
	require.NoError(t, err)
	if fixture.Action == "durable" {
		_, err = ReserveRequestSettlement(t.Context(), RequestReservation{RequestID: fixture.RequestID, UserID: fixture.UserID, TokenID: fixture.TokenID, Funding: fixture.Funding, ModelName: "test-model", StartedAt: fixture.StartedAt, Target: fixture.Target, RequireQuota: true})
		require.NoError(t, err)
	} else {
		reserved, err := TryReserveTokenQuota(fixture.TokenID, fixture.TokenKey, fixture.Target, false)
		require.NoError(t, err)
		require.True(t, reserved)
		switch fixture.Funding {
		case "wallet":
			reserved, err = TryReserveUserQuota(fixture.UserID, fixture.Target)
			require.NoError(t, err)
			require.True(t, reserved)
		case "subscription":
			_, err = PreConsumeUserSubscription(fixture.RequestID, fixture.UserID, "test-model", 0, int64(fixture.Target))
			require.NoError(t, err)
		case "free_allowance":
			_, err = UpdateFreeAllowanceFunding(fixture.RequestID, fixture.UserID, "test-model", int64(fixture.Target), "reserve")
			require.NoError(t, err)
		}
	}
	if !fixture.PauseProjection {
		require.NoError(t, control.LPush(t.Context(), fixture.RequestID+":reserved", "ready").Err())
		_, err = control.BLPop(t.Context(), 20*time.Second, fixture.RequestID+":finish").Result()
		require.NoError(t, err)
	}
	log := &Log{UserId: fixture.UserID, TokenId: fixture.TokenID, RequestId: fixture.RequestID, Type: LogTypeConsume, CreatedAt: fixture.StartedAt, ModelName: "test-model", ChannelId: fixture.ChannelID, Quota: fixture.Actual, PromptTokens: fixture.Actual, Other: "{}"}
	if fixture.Action == "durable" {
		payload := RequestSettlementPayload{Version: 1, Actual: fixture.Actual, ChannelID: fixture.ChannelID, CountUsage: true, DailyQuota: true, Log: log}
		require.NoError(t, StageRequestSettlement(t.Context(), fixture.RequestID, payload))
		if fixture.PauseDailySnapshot {
			var paused atomic.Bool
			const callback = "test:mixed-daily-snapshot"
			require.NoError(t, DB.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
				if tx.Error != nil || tx.Statement.Table != "request_settlements" || !paused.CompareAndSwap(false, true) {
					return
				}
				ctx := tx.Statement.Context
				if err := control.LPush(ctx, fixture.Barrier+":daily_snapshot", "ready").Err(); err != nil {
					tx.AddError(err)
					return
				}
				_, err := control.BLPop(ctx, 20*time.Second, fixture.Barrier+":daily_commit").Result()
				tx.AddError(err)
			}))
			defer DB.Callback().Query().Remove(callback)
		}
		for range 2 {
			_, err := ApplyRequestSettlement(t.Context(), fixture.RequestID)
			require.NoError(t, err)
			require.NoError(t, DeliverRequestSettlementLog(t.Context(), fixture.RequestID))
		}
		return
	}
	delta := fixture.Actual - fixture.Target
	switch fixture.Funding {
	case "wallet":
		if delta > 0 {
			require.NoError(t, DecreaseUserQuota(fixture.UserID, delta, false))
		} else {
			require.NoError(t, IncreaseUserQuota(fixture.UserID, -delta, false))
		}
	case "subscription":
		if fixture.Actual == 0 {
			require.NoError(t, RefundSubscriptionPreConsume(fixture.RequestID))
			require.NoError(t, RefundSubscriptionPreConsume(fixture.RequestID))
		} else {
			require.NoError(t, PostConsumeUserSubscriptionDeltaForRequest(fixture.SubscriptionID, fixture.RequestID, int64(delta)))
		}
	case "free_allowance":
		action := "settle"
		if fixture.Actual == 0 {
			action = "refund"
		}
		_, err := UpdateFreeAllowanceFunding(fixture.RequestID, fixture.UserID, "test-model", int64(fixture.Actual), action)
		require.NoError(t, err)
	}
	if delta > 0 {
		require.NoError(t, DecreaseTokenQuota(fixture.TokenID, fixture.TokenKey, delta))
	} else {
		require.NoError(t, IncreaseTokenQuota(fixture.TokenID, fixture.TokenKey, -delta))
	}
	action := "settle"
	if fixture.Actual == 0 {
		action = "release"
	}
	_, err = StageDailyQuotaOperation(t.Context(), fixture.RequestID, fixture.UserID, fixture.StartedAt, action, int64(fixture.Actual))
	require.NoError(t, err)
	if fixture.Actual > 0 {
		UpdateUserUsedQuotaAndRequestCount(fixture.UserID, fixture.Actual)
		UpdateChannelUsedQuota(fixture.ChannelID, fixture.Actual)
		if common.IsSatellite() {
			require.NoError(t, createSatelliteLog(log))
		} else {
			require.NoError(t, LOG_DB.Create(log).Error)
		}
	}
}
