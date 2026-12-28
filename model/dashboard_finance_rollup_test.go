package model

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Dedicated DSNs must point to empty test databases. The log handle can be
// separate from the primary database in production, so leave DB untouched.
func TestDashboardFinanceRollup(t *testing.T) {
	for _, dialect := range []struct{ name, env string }{
		{"sqlite", ""}, {"mysql", "FINANCE_TEST_MYSQL_DSN"}, {"postgres", "FINANCE_TEST_POSTGRES_DSN"},
	} {
		t.Run(dialect.name, func(t *testing.T) {
			dsn := "local"
			if dialect.env != "" {
				dsn = os.Getenv(dialect.env)
				if dsn == "" {
					t.Skipf("%s is not configured", dialect.env)
				}
			} else {
				prev := common.SQLitePath
				common.SQLitePath = filepath.Join(t.TempDir(), "finance.db")
				t.Cleanup(func() { common.SQLitePath = prev })
			}
			t.Setenv("FINANCE_MATRIX_DSN", dsn)
			db, kind, err := chooseDB("FINANCE_MATRIX_DSN", true)
			require.NoError(t, err)
			conn, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			for _, table := range []string{"logs", "dashboard_finance_hours", "dashboard_finance_entries"} {
				require.False(t, db.Migrator().HasTable(table), "use an empty, dedicated test database")
			}
			prevDB, prevKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(kind)
			initCol()
			t.Cleanup(func() {
				LOG_DB = prevDB
				common.SetLogDatabaseType(prevKind)
				initCol()
			})
			require.NoError(t, db.AutoMigrate(&Log{}))
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable("logs", "dashboard_finance_hours", "dashboard_finance_entries"))
			})

			const first int64 = 24 * 3600
			const next = first + 3600
			metadata := func(cost int) string {
				return fmt.Sprintf(`{"client_tool":"curl","root_info":{"node_name":"node"},"admin_info":{"cost":{"cost_ratio":1,"base_quota":100,"revenue_quota":100,"estimated":true,"cost_quota":%d,"profit_quota":%d}}}`, cost, 100-cost)
			}
			a := Log{Id: 100, CreatedAt: first + 10, Type: LogTypeConsume, Quota: 100, Username: "alice", ModelName: "model", Other: metadata(25)}
			require.NoError(t, db.Create(&a).Error)
			require.NoError(t, MigrateDashboardFinance())
			require.NoError(t, MigrateDashboardFinance())

			check := func(user string, hour int64, n int64, cost float64) {
				t.Helper()
				rows, err := loadDashboardFinanceHours(t.Context(), hour, hour, user)
				require.NoError(t, err)
				var recorded DashboardFinance
				for _, row := range rows {
					recorded.add(row)
				}
				assert.Equal(t, n, recorded.RecordedCount)
				assert.Equal(t, cost, recorded.CostQuota)
				assert.Equal(t, float64(n)*100-cost, recorded.ProfitQuota)
			}
			check("alice", first, 1, 25)
			// Reconstruct the released hour schema, retaining real facts,
			// watermark, PK and installed invalidation triggers before upgrade.
			var beforeUpgrade DashboardFinanceHour
			require.NoError(t, db.First(&beforeUpgrade, "hour = ?", first).Error)
			if kind == common.DatabaseTypeSQLite {
				require.NoError(t, db.Exec("ALTER TABLE dashboard_finance_hours DROP COLUMN ledger_payload").Error)
				require.NoError(t, db.Exec("ALTER TABLE dashboard_finance_hours DROP COLUMN ledger_revision").Error)
			} else {
				require.NoError(t, db.Migrator().DropColumn(&DashboardFinanceHour{}, "LedgerPayload"))
				require.NoError(t, db.Migrator().DropColumn(&DashboardFinanceHour{}, "LedgerRevision"))
			}
			require.NoError(t, MigrateDashboardFinance())
			require.NoError(t, MigrateDashboardFinance())
			var afterUpgrade DashboardFinanceHour
			require.NoError(t, db.First(&afterUpgrade, "hour = ?", first).Error)
			assert.Equal(t, beforeUpgrade.Payload, afterUpgrade.Payload)
			assert.Equal(t, beforeUpgrade.Revision, afterUpgrade.Revision)
			assert.Equal(t, beforeUpgrade.LastID, afterUpgrade.LastID)
			assert.Empty(t, afterUpgrade.LedgerPayload)
			upgradedLedger, valid := decodeDashboardLedgerHour(afterUpgrade)
			assert.False(t, valid && upgradedLedger.Complete)
			names, err := dashboardFinanceTriggers()
			require.NoError(t, err)
			require.Len(t, names, 2)
			// Upgrade the released projection table, retaining its existing
			// facts and treating absent allowance deductions as zero.
			type legacyFinanceEntry struct {
				LogID     int `gorm:"primaryKey;autoIncrement:false"`
				CostQuota *float64
				Estimated bool
			}
			require.NoError(t, db.Migrator().DropTable(&DashboardFinanceEntry{}))
			require.NoError(t, db.Table("dashboard_finance_entries").Migrator().CreateTable(&legacyFinanceEntry{}))
			legacyCost := float64(25)
			require.NoError(t, db.Table("dashboard_finance_entries").Create(&legacyFinanceEntry{LogID: a.Id, CostQuota: &legacyCost, Estimated: true}).Error)
			require.NoError(t, MigrateDashboardFinance())
			require.NoError(t, MigrateDashboardFinance())
			var upgraded DashboardFinanceEntry
			require.NoError(t, db.First(&upgraded, "log_id = ?", a.Id).Error)
			assert.Nil(t, upgraded.FreeQuota)
			require.NotNil(t, upgraded.CostQuota)
			assert.Equal(t, legacyCost, *upgraded.CostQuota)
			assert.Error(t, db.Create(&DashboardFinanceEntry{LogID: a.Id}).Error, "migration must retain log ID uniqueness")
			upgradeStat, err := SumUsedQuota(t.Context(), LogFilter{StartTimestamp: first, EndTimestamp: first + 3599}, nil, true)
			require.NoError(t, err)
			assert.Equal(t, &DashboardFinance{CostQuota: 25, CoveredRevenueQuota: 100, ProfitQuota: 75, RecordedCount: 1, EstimatedCount: 1}, upgradeStat.Finance)
			if kind == common.DatabaseTypeMySQL {
				check("ALICE", first, 1, 25)
			} else {
				check("ALICE", first, 0, 0)
			}
			b := Log{Id: 300, CreatedAt: first + 20, Type: LogTypeConsume, Quota: 100, Username: "bob", ModelName: "model", Other: metadata(0)}
			require.NoError(t, db.Create(&b).Error)
			check("", first, 2, 25)
			check("bob", first, 1, 0)

			// A transaction with an older allocated ID can commit after the
			// higher watermark was read. The maximum ID is unchanged.
			late := Log{Id: 200, CreatedAt: first + 15, Type: LogTypeConsume, Quota: 100, Username: "bob", ModelName: "model", Other: metadata(5)}
			require.NoError(t, db.Create(&late).Error)
			check("bob", first, 2, 5)
			require.NoError(t, db.Delete(&late).Error)

			// Historical billing and source backfills can write directly with SQL.
			require.NoError(t, db.Table("logs").Where("id = ?", a.Id).Update("other", metadata(130)).Error)
			check("alice", first, 1, 130)
			require.NoError(t, db.Table("logs").Where("id = ?", a.Id).Update("created_at", next+1).Error)
			check("alice", first, 0, 0)
			check("alice", next, 1, 130)
			require.NoError(t, db.Delete(&b).Error)
			check("", first, 0, 0)
			require.NoError(t, MigrateDashboardFinance())
			check("", next, 1, 130)

			// Legacy dashboards skipped malformed client metadata. Log stats
			// validate only the cost snapshot, including after a warm read.
			invalidSource := strings.Replace(metadata(20), `"client_tool":"curl"`, `"client_tool":{}`, 1)
			require.NoError(t, db.Table("logs").Where("id = ?", a.Id).Update("other", invalidSource).Error)
			for range 2 {
				stat, err := SumUsedQuota(t.Context(), LogFilter{Source: LogSourceUsage, StartTimestamp: next, EndTimestamp: next + 3599}, nil, true)
				require.NoError(t, err)
				require.NotNil(t, stat.Finance)
				assert.EqualValues(t, 1, stat.Finance.RecordedCount)
				assert.Equal(t, 20.0, stat.Finance.CostQuota)
				check("", next, 0, 0)
			}
			// Remove a guard as can happen after restoring a backup under an
			// account that cannot create triggers. A later migration must
			// discard facts calculated before the unguarded edit.
			drop := "DROP TRIGGER dashboard_finance_log_update_v1"
			if kind == common.DatabaseTypePostgreSQL {
				drop += " ON logs"
			}
			_, err = conn.ExecContext(t.Context(), drop)
			require.NoError(t, err)
			require.NoError(t, db.Model(&a).Update("other", metadata(23)).Error)
			require.NoError(t, MigrateDashboardFinance())
			require.NoError(t, MigrateDashboardFinance())
			check("", next, 1, 23)
			stat, err := SumUsedQuota(t.Context(), LogFilter{StartTimestamp: next, EndTimestamp: next + 3599}, nil, true)
			require.NoError(t, err)
			assert.Equal(t, 23.0, stat.Finance.CostQuota)

			// Move that already-warm bill into another hour precisely as its
			// pending neighbour is being refreshed. A report must count it once.
			last := next + 3600
			require.NoError(t, db.Create(&Log{CreatedAt: last + 1, Type: LogTypeConsume, Quota: 100, Other: metadata(7)}).Error)
			moved := false
			hook := "test:move_bill_during_rollup"
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register(hook, func(tx *gorm.DB) {
				if moved || tx.Statement.Table != "dashboard_finance_hours" {
					return
				}
				moved = true
				tx.AddError(tx.Session(&gorm.Session{NewDB: true}).Model(&Log{}).Where("id = ?", a.Id).Update("created_at", last+2).Error)
			}))
			t.Cleanup(func() { _ = db.Callback().Create().Remove(hook) })
			cells, err := loadDashboardFinanceHours(t.Context(), next, last, "")
			require.NoError(t, err)
			require.True(t, moved)
			var total DashboardFinance
			for key, cell := range cells {
				assert.Equal(t, last, key.CreatedAt)
				total.add(cell)
			}
			assert.EqualValues(t, 2, total.RecordedCount)
			assert.Equal(t, 30.0, total.CostQuota)

			t.Run("ledger", func(t *testing.T) { testDashboardLedgerProjection(t, db) })
			for _, tc := range []struct {
				name             string
				databaseError    error
				cancel, deadline bool
			}{
				{name: "cancel-retains-transaction-error", databaseError: sql.ErrTxDone, cancel: true},
				{name: "cancel-retains-driver-error", databaseError: driver.ErrBadConn, cancel: true},
				{name: "deadline-retains-transaction-error", databaseError: sql.ErrTxDone, deadline: true},
				{name: "active-context-keeps-driver-error", databaseError: driver.ErrBadConn},
			} {
				t.Run(tc.name, func(t *testing.T) {
					work, cancel := context.WithCancel(t.Context())
					if tc.deadline {
						cancel()
						work, cancel = context.WithDeadline(t.Context(), time.Unix(0, 0))
					}
					t.Cleanup(cancel)
					callback := "test:finance_context_error"
					require.NoError(t, db.Callback().Create().Before("gorm:begin_transaction").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table == "dashboard_finance_hours" && tx.Statement.Context == work {
							if tc.cancel {
								cancel()
							}
							tx.AddError(tc.databaseError)
						}
					}))
					t.Cleanup(func() { require.NoError(t, db.Callback().Create().Remove(callback)) })
					err := refreshDashboardFinanceHour(work, last)
					require.ErrorIs(t, err, tc.databaseError)
					if tc.cancel || tc.deadline {
						require.Error(t, work.Err())
						assert.ErrorIs(t, err, work.Err())
					} else {
						assert.NoError(t, work.Err())
						assert.NotErrorIs(t, err, context.Canceled)
						assert.NotErrorIs(t, err, context.DeadlineExceeded)
					}
				})
			}
			t.Run("successful-refresh-survives-later-cancel", func(t *testing.T) {
				require.NoError(t, refreshDashboardFinanceHour(t.Context(), last))
				work, cancel := context.WithCancel(t.Context())
				t.Cleanup(cancel)
				callback := "test:finance_cancel_after_commit"
				require.NoError(t, db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register(callback, func(tx *gorm.DB) {
					if tx.Statement.Table == "dashboard_finance_hours" && tx.Statement.Context == work && tx.Error == nil {
						cancel()
					}
				}))
				t.Cleanup(func() { require.NoError(t, db.Callback().Update().Remove(callback)) })
				require.NoError(t, refreshDashboardFinanceHour(work, last))
				require.ErrorIs(t, work.Err(), context.Canceled)
				var published DashboardFinanceHour
				require.NoError(t, db.First(&published, "hour = ?", last).Error)
				ledger, valid := decodeDashboardLedgerHour(published)
				assert.True(t, valid && ledger.Complete)
			})
			t.Run("model-log-stat", func(t *testing.T) { testModelLogLedgerStat(t, db) })
		})
	}
}

func testModelLogLedgerStat(t *testing.T, db *gorm.DB) {
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", "")
	const day int64 = 60 * 86400
	const estimated = `{"free_quota":20,"admin_info":{"cost":{"free_quota":20,"cost_ratio":1,"base_quota":100,"cost_quota":25,"revenue_quota":80,"profit_quota":55,"estimated":true}}}`
	const actual = `{"admin_info":{"cost":{"source":"upstream_bill","cost_quota":7,"revenue_quota":50,"profit_quota":43,"estimated":false}}}`
	initial := []Log{
		{Id: 60001, CreatedAt: day + 1, Type: LogTypeConsume, Quota: 10, ModelName: "earlier"},
		{Id: 60003, CreatedAt: day + 10, Type: LogTypeConsume, Quota: 100, ModelName: "ds", Other: estimated},
		{Id: 60004, CreatedAt: day + 11, Type: LogTypeConsume, Quota: 500, TokenName: "模型测试", Content: "模型测试"},
		{Id: 60005, CreatedAt: day + 12, Type: LogTypeTestConsume, Quota: 800},
		{Id: 60006, CreatedAt: day + 13, Type: LogTypeError},
		{Id: 60007, CreatedAt: day + 14, Type: LogTypeError, RequestId: "failure-without-trace-store"},
		{Id: 60008, CreatedAt: day + 3600, Type: LogTypeConsume, Quota: 50, Other: actual, TokenId: 10, TokenName: "模型测试", Content: "模型测试"},
		{Id: 60009, CreatedAt: day + 3601, Type: LogTypeConsume, Quota: 900},
	}
	require.NoError(t, db.Create(&initial).Error)
	f := LogFilter{Source: LogSourceUsage, Category: "model", Live: true, AdminSelfView: true, StartTimestamp: day + 10, EndTimestamp: day + 3600,
		ModelNames: []string{}, retries: &logRetryProjection{hidden: []int{60006}}}
	verify := func(quota int, count int64, free int64, cost, profit float64, recorded, missing int64) {
		t.Helper()
		stat, err := SumUsedQuota(t.Context(), f, nil, true)
		require.NoError(t, err)
		require.NotNil(t, stat.LiveTotal)
		require.NotNil(t, stat.Finance)
		assert.Equal(t, quota, stat.Quota)
		assert.Equal(t, count, *stat.LiveTotal)
		assert.Equal(t, free, stat.Finance.FreeQuota)
		assert.InDelta(t, cost, stat.Finance.CostQuota, 1e-8)
		assert.InDelta(t, profit, stat.Finance.ProfitQuota, 1e-8)
		assert.Equal(t, recorded, stat.Finance.RecordedCount)
		assert.Equal(t, missing, stat.Finance.UnrecordedCount)
		rows, total, err := GetAllLogs(f, 0, 100)
		require.NoError(t, err)
		assert.Equal(t, count, total)
		assert.Len(t, rows, int(count))
	}
	verify(150, 3, 20, 32, 98, 2, 0)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), day))
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), day+3600))
	verify(150, 3, 20, 32, 98, 2, 0)

	// This dedicated log database has no trace table. An unbilled failure
	// must not make a spending report depend on a retry chain or trace body.
	full := LogFilter{Source: LogSourceUsage, Category: "model", StartTimestamp: day, EndTimestamp: day + 3599}
	checkFullHour := func(quota int, free int64, cost float64) {
		t.Helper()
		report, err := SumUsedQuota(t.Context(), full, nil, true)
		require.NoError(t, err)
		require.NotNil(t, report.Finance)
		assert.Nil(t, report.LiveTotal)
		assert.Equal(t, quota, report.Quota)
		assert.Equal(t, free, report.Finance.FreeQuota)
		assert.InDelta(t, cost, report.Finance.CostQuota, 1e-8)
	}
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), day))
	checkFullHour(110, 20, 25)
	tail := []Log{
		{Id: 60010, CreatedAt: day + 15, Type: LogTypeConsume, Quota: 12, Other: `{"free_quota":5}`},
		{Id: 60011, CreatedAt: day + 2, Type: LogTypeConsume, Quota: 80},
		{Id: 60012, CreatedAt: day + 17, Type: LogTypeConsume, Quota: 60, TokenName: "模型测试", Content: "模型测试"},
	}
	require.NoError(t, db.Create(&tail).Error)
	verify(162, 4, 25, 32, 98, 2, 1)
	checkFullHour(202, 25, 25)
	// The late ID is below the cached watermark. Recomputing only its
	// affected hour must still include both it and the unprojected tail.
	require.NoError(t, db.Create(&Log{Id: 60002, CreatedAt: day + 18, Type: LogTypeConsume, Quota: 50, Other: actual}).Error)
	verify(212, 5, 25, 39, 141, 3, 1)
	checkFullHour(252, 25, 32)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), day))
	verify(212, 5, 25, 39, 141, 3, 1)
	filtered := f
	filtered.ModelNames = []string{"ds"}
	subset, err := SumUsedQuota(t.Context(), filtered, nil, true)
	require.NoError(t, err)
	assert.Equal(t, 100, subset.Quota)
	owner := 99
	personal, err := SumUsedQuota(t.Context(), f, &owner, true)
	require.NoError(t, err)
	assert.Zero(t, personal.Quota)
	require.NoError(t, db.Model(&Log{}).Where("id = ?", 60003).Update("other", "{}").Error)
	verify(212, 5, 5, 14, 86, 2, 2)
	checkFullHour(252, 5, 7)
	require.NoError(t, db.Delete(&Log{}, 60002).Error)
	verify(162, 4, 5, 7, 43, 1, 2)
	checkFullHour(202, 5, 0)
	f.Live = false
	stat, err := SumUsedQuota(t.Context(), f, nil, true)
	require.NoError(t, err)
	assert.Nil(t, stat.LiveTotal)
	assert.Equal(t, 162, stat.Quota)

	require.NoError(t, MigrateLogFilterIndexes())
	// Include an already projected failed stream, a canceled bill in the
	// tail, and a later success with non-fatal stream diagnostics.
	const cancel = `{"stream_status":{"response_status":"cancelled"},"free_quota":3}`
	failed := `{"stream_status":{"response_status":"failed"},` + estimated[1:]
	const completed = `{"stream_status":{"response_status":"completed","end_reason":"scanner_error"}}`
	require.NoError(t, db.Create(&Log{Id: 60013, CreatedAt: day + 19, Type: LogTypeConsume, Quota: 100, Other: failed}).Error)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), day))
	require.NoError(t, db.Create(&[]Log{
		{Id: 60014, CreatedAt: day + 20, Type: LogTypeConsume, Quota: 15, Other: cancel},
		{Id: 60015, CreatedAt: day + 21, Type: LogTypeConsume, Quota: 3, Other: completed},
		{Id: 60016, CreatedAt: day + 22, Type: LogTypeConsume, Quota: 100, TokenName: "模型测试", Content: "模型测试", Other: failed},
	}).Error)
	f.Result, f.Live, f.retries = "success", true, nil
	success, err := SumUsedQuota(t.Context(), f, nil, true)
	require.NoError(t, err)
	require.NotNil(t, success.LiveTotal)
	assert.EqualValues(t, 4, *success.LiveTotal)
	assert.Equal(t, 165, success.Quota)
	require.NotNil(t, success.Finance)
	assert.EqualValues(t, 5, success.Finance.FreeQuota)
	assert.EqualValues(t, 1, success.Finance.ActualCount)
	assert.Zero(t, success.Finance.EstimatedCount)
	assert.EqualValues(t, 3, success.Finance.UnrecordedCount)
	assert.InDelta(t, 7, success.Finance.CostQuota, 1e-8)
	assert.InDelta(t, 43, success.Finance.ProfitQuota, 1e-8)
	f.retries = &logRetryProjection{}
	rows, total, err := GetAllLogs(f, 0, 100)
	require.NoError(t, err)
	assert.Equal(t, *success.LiveTotal, total)
	assert.Len(t, rows, 4)
	f.StartTimestamp, f.EndTimestamp = day+19, day+20
	empty, err := SumUsedQuota(t.Context(), f, nil, true)
	require.NoError(t, err)
	require.NotNil(t, empty.LiveTotal)
	assert.Zero(t, *empty.LiveTotal)
	assert.Zero(t, empty.Quota)
	assert.Equal(t, &DashboardFinance{}, empty.Finance)

	originalDB := DB
	DB = db
	t.Cleanup(func() { DB = originalDB })
	require.NoError(t, db.AutoMigrate(&User{}))
	t.Cleanup(func() { assert.NoError(t, db.Migrator().DropTable(&User{})) })
	require.NoError(t, db.Create(&User{Id: 61, Username: "renamed", AffCode: "test61"}).Error)
	require.NoError(t, db.Create(&User{Id: 62, Username: "other", AffCode: "test62"}).Error)
	// One user was renamed and another previously used their current name.
	// The two filtered reports must not share cached totals, even after repair.
	require.NoError(t, db.Create(&[]Log{
		{Id: 60017, CreatedAt: day + 31, Type: LogTypeConsume, UserId: 61, Username: "former", Quota: 100, Other: estimated, ChannelId: 2, ModelName: "ds", Group: "pro"},
		{Id: 60018, CreatedAt: day + 32, Type: LogTypeConsume, UserId: 62, Username: "renamed", Quota: 19},
		{Id: 60019, CreatedAt: day + 33, Type: LogTypeConsume, UserId: 62, Quota: 100, Other: failed},
		{Id: 60020, CreatedAt: day + 33, Type: LogTypeError, UserId: 61},
	}).Error)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), day))
	require.NoError(t, db.Create(&[]Log{
		{Id: 60021, CreatedAt: day + 34, Type: LogTypeConsume, UserId: 61, Quota: 15, Other: cancel},
		{Id: 60022, CreatedAt: day + 35, Type: LogTypeConsume, UserId: 61, Quota: 12},
		{Id: 60023, CreatedAt: day + 36, Type: LogTypeConsume, UserId: 62, Quota: 7},
	}).Error)
	f.StartTimestamp, f.EndTimestamp = day+31, day+36
	for _, tc := range []struct {
		user, result string
		quota        int
		count        int64
	}{{"renamed", "", 127, 4}, {"other", "", 126, 3}, {"renamed", "success", 112, 2}, {"other", "success", 26, 2}, {"renamed", "", 127, 4}} {
		f.Usernames, f.Result = []string{tc.user}, tc.result
		report, err := SumUsedQuota(t.Context(), f, nil, true)
		require.NoError(t, err)
		assert.Equal(t, tc.quota, report.Quota)
		require.NotNil(t, report.LiveTotal)
		assert.Equal(t, tc.count, *report.LiveTotal)
	}
	f.ModelName, f.Channel, f.Group = "ds", 2, "pro"
	scope, err := SumUsedQuota(t.Context(), f, nil, true)
	require.NoError(t, err)
	assert.Equal(t, 100, scope.Quota)
	assert.EqualValues(t, 20, scope.Finance.FreeQuota)
	assert.InDelta(t, 25, scope.Finance.CostQuota, 1e-8)
}

func TestRecordedLogFinanceAllowance(t *testing.T) {
	const cost = `"admin_info":{"cost":{"cost_ratio":0,"base_quota":100,"free_quota":100,"cost_quota":0,"revenue_quota":0,"profit_quota":0,"estimated":true}}`
	for _, tc := range []struct {
		name, other string
		free        int64
		known       bool
	}{
		{"fully free", `{"free_quota":100,` + cost + `}`, 100, true},
		{"missing cost", `{"free_quota":100}`, 100, false},
		{"invalid cost", `{"free_quota":100,"admin_info":{"cost":"invalid"}}`, 100, false},
		{"cost mismatch", `{"free_quota":50,` + cost + `}`, 50, false},
		{"cost cannot imply free", `{` + cost + `}`, 0, false},
		{"negative allowance", `{"free_quota":-1}`, 0, false},
		{"allowance exceeds usage", `{"free_quota":101}`, 0, false},
		{"fractional allowance", `{"free_quota":0.5}`, 0, false},
		{"invalid source metadata", `{"client_tool":{},"free_quota":100,` + cost + `}`, 100, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			finance, known := recordedLogFinanceJSON(100, tc.other)
			assert.Equal(t, tc.known, known)
			assert.Equal(t, tc.free, finance.FreeQuota)
			assert.Zero(t, finance.ProfitQuota)
			entry := projectDashboardLogFinance(&Log{Quota: 100, Other: tc.other}, make(map[dashboardFinanceKey]DashboardFinance))
			require.NotNil(t, entry.FreeQuota)
			assert.Equal(t, tc.free, *entry.FreeQuota)
			assert.Equal(t, tc.known, entry.CostQuota != nil)
		})
	}
}

func testDashboardLedgerProjection(t *testing.T, db *gorm.DB) {
	primary, kind := DB, common.MainDatabaseType()
	DB = db
	common.SetMainDatabaseType(common.LogDatabaseType())
	initCol()
	require.NoError(t, db.AutoMigrate(&User{}))
	t.Cleanup(func() {
		assert.NoError(t, db.Migrator().DropTable(&User{}))
		DB = primary
		common.SetMainDatabaseType(kind)
		initCol()
	})

	const hour int64 = 30 * 86400
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"ledger-test","nodes":["home","us"],"log_local_node":"home"}`)
	require.NoError(t, db.AutoMigrate(&SatelliteLogReceipt{}))
	require.NoError(t, PrepareDashboardBusinessIndex(t.Context()))
	t.Cleanup(func() { assert.NoError(t, db.Migrator().DropTable(&SatelliteLogReceipt{})) })
	rows := []Log{
		{Id: 10000, CreatedAt: hour + 10, Type: LogTypeConsume, Quota: 100, Username: "alice", ModelName: "ds", Group: "g", ChannelId: 2, Other: `{}`},
		{Id: 10002, CreatedAt: hour + 20, Type: LogTypeConsume, Quota: 200, Username: "alice", ModelName: "ds", Group: "g", ChannelId: 2, Other: `{"free_quota":200}`},
		{Id: 10003, CreatedAt: hour + 70, Type: LogTypeConsume, Quota: 300, Username: "bob", ModelName: "other", Group: "h", ChannelId: 3, Other: `{"stream_status":{"response_status":"cancelled"}}`},
		{Id: 10004, CreatedAt: hour + 80, Type: LogTypeConsume, Quota: 900, TokenName: "模型测试", Content: "模型测试", Other: `{}`},
		{Id: 10005, CreatedAt: hour + 90, Type: LogTypeTestConsume, Quota: 800, Other: `{}`},
		{Id: 10006, CreatedAt: hour + 95, Type: LogTypeError, Quota: 700, Other: `{}`},
		{Id: 10007, CreatedAt: hour + 96, Type: LogTypeRefund, Quota: 600, Other: `{}`},
	}
	require.NoError(t, db.Create(&rows).Error)
	require.NoError(t, db.Create(&SatelliteLogReceipt{SourceNode: "us", Kind: "log", SourceID: "200", TargetID: 10002, PayloadHash: "hash", CreatedAt: hour + 20}).Error)
	query := DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 5000}
	t.Run("report-money-and-owner-contract", func(t *testing.T) { testDashboardLedgerReports(t, db) })
	target := DashboardTarget{RefID: "A", Metric: "ledger_billed_cny", Instant: true}
	query.Queries = []DashboardTarget{target}
	get := func(filters DashboardFilters, from, to int64) ([]DashboardSeries, DashboardCoverage) {
		t.Helper()
		q := query
		q.From, q.To = from, to
		item := target
		item.Filters = filters
		return queryDashboardLedger(t.Context(), q, item)
	}
	series, coverage := get(DashboardFilters{}, query.From, query.To)
	assert.Equal(t, "ledger_snapshot_pending", coverage.Reason)
	assertDashboardLedgerSnapshotJSON(t, coverage, false)
	require.Len(t, series, 1)
	assert.Nil(t, series[0].Points[0].Value, "missing projection is not zero")
	t.Run("pending-ledger-keeps-other-metrics-readable", func(t *testing.T) {
		mixed := query
		mixed.Queries = []DashboardTarget{target, {RefID: "B", Metric: "requests", Instant: true}}
		result, err := QueryDashboardData(t.Context(), mixed)
		require.NoError(t, err)
		require.Len(t, result.Coverage, 2)
		assert.Equal(t, "ledger_snapshot_pending", result.Coverage[0].Reason)
		assertDashboardLedgerSnapshotJSON(t, result.Coverage[0], false)
		assert.NotEqual(t, "unavailable", result.Coverage[1].Status)
		require.Len(t, result.Series, 2)
		require.NotEmpty(t, result.Series[1].Points)
		mixed.Queries = mixed.Queries[1:]
		independent, err := QueryDashboardData(t.Context(), mixed)
		require.NoError(t, err)
		require.Len(t, independent.Series, 1)
		require.Len(t, independent.Coverage, 1)
		assert.Equal(t, independent.Series[0], result.Series[1])
		assert.Equal(t, independent.Coverage[0], result.Coverage[1])
	})
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	expected, err := SumUsedQuota(t.Context(), LogFilter{Source: LogSourceUsage, StartTimestamp: hour, EndTimestamp: hour + 3599}, nil, false)
	require.NoError(t, err)
	assert.Equal(t, 600, expected.Quota)
	factor := operation_setting.USDExchangeRate / common.QuotaPerUnit
	for _, tc := range []struct {
		name     string
		filters  DashboardFilters
		from, to int64
		quota    float64
	}{
		{"all", DashboardFilters{}, query.From, query.To, 600},
		{"unknown-cost-and-free", DashboardFilters{Users: []string{"alice"}}, query.From, query.To, 300},
		{"cancelled-still-charged", DashboardFilters{Users: []string{"bob"}}, query.From, query.To, 300},
		{"remote", DashboardFilters{Nodes: []string{"us"}}, query.From, query.To, 200},
		{"local", DashboardFilters{Nodes: []string{"home"}}, query.From, query.To, 400},
		{"group-model-channel", DashboardFilters{Groups: []string{"g"}, Models: []string{"ds"}, Channels: []int{2}}, query.From, query.To, 300},
		{"exact-left-edge", DashboardFilters{}, (hour+10)*1000 + 1, (hour + 70) * 1000, 200},
		{"inclusive-second-via-exclusive-end", DashboardFilters{}, (hour + 10) * 1000, (hour+20)*1000 + 1, 300},
	} {
		t.Run(tc.name, func(t *testing.T) {
			values, cov := get(tc.filters, tc.from, tc.to)
			assert.Equal(t, "ok", cov.Status)
			assertDashboardLedgerSnapshotJSON(t, cov, true)
			require.Len(t, values, 1)
			require.NotNil(t, values[0].Points[0].Value)
			assert.InDelta(t, tc.quota*factor, *values[0].Points[0].Value, 1e-10)
		})
	}
	t.Run("add-receipted-node-without-losing-published-history", func(t *testing.T) {
		t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"ledger-test","nodes":["home","us","new"],"log_local_node":"home"}`)
		values, cov := get(DashboardFilters{Nodes: []string{"us"}}, query.From, query.To)
		require.Equal(t, "ok", cov.Status)
		require.Len(t, values, 1)
		require.NotNil(t, values[0].Points[0].Value)
		assert.InDelta(t, 200*factor, *values[0].Points[0].Value, 1e-10)
		for _, incompatible := range []string{
			`{"id":"other","nodes":["home","us","new"],"log_local_node":"home"}`,
			`{"id":"ledger-test","nodes":["home","us","new"],"log_local_node":"new"}`,
			`{"id":"ledger-test","nodes":["home","new"],"log_local_node":"home"}`,
		} {
			t.Setenv("DASHBOARD_BUSINESS_SOURCE", incompatible)
			_, cov = get(DashboardFilters{}, query.From, query.To)
			assert.Equal(t, "unavailable", cov.Status)
		}
	})
	// Warm reads must not scan raw logs, including exact partial-minute edges.
	hook := "test:ledger_no_raw_read"
	require.NoError(t, db.Callback().Query().Before("gorm:query").Register(hook, func(tx *gorm.DB) {
		if tx.Statement.Table == "logs" {
			tx.AddError(fmt.Errorf("unexpected raw log read"))
		}
	}))
	_, coverage = get(DashboardFilters{}, (hour+10)*1000, (hour+21)*1000)
	assert.Equal(t, "ok", coverage.Status)
	require.NoError(t, db.Callback().Query().Remove(hook))
	// Reconciled closed hours do not become stale just because their immutable
	// facts were computed before the current display interval.
	var oldHour DashboardFinanceHour
	require.NoError(t, db.First(&oldHour, "hour = ?", hour).Error)
	historical, valid := decodeDashboardLedgerHour(oldHour)
	require.True(t, valid)
	historical.ComputedAt = time.Now().Add(-24 * time.Hour).UnixMilli()
	oldRaw, err := common.Marshal(historical)
	require.NoError(t, err)
	require.NoError(t, db.Model(&DashboardFinanceHour{}).Where("hour = ?", hour).Update("ledger_payload", oldRaw).Error)
	_, coverage = get(DashboardFilters{}, query.From, query.To)
	assert.Equal(t, "ok", coverage.Status)

	// A committed lower ID arrives after the higher watermark. Count mismatch
	// rebuilds the hour and repeated reconciliation cannot double it.
	late := Log{Id: 10001, CreatedAt: hour + 15, Type: LogTypeConsume, Quota: 50, Username: "alice", ModelName: "ds", Group: "g", ChannelId: 2, Other: `{}`}
	require.NoError(t, db.Session(&gorm.Session{NewDB: true}).Create(&late).Error)
	changed, _, err := dashboardLedgerChangedHours(t.Context(), 10007, true)
	require.NoError(t, err)
	assert.Contains(t, changed, hour, "a different writer handle never calls the local hint")
	for range 2 {
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	}
	series, coverage = get(DashboardFilters{}, query.From, query.To)
	require.Equal(t, "ok", coverage.Status)
	require.NotNil(t, series[0].Points[0].Value)
	assert.InDelta(t, 650*factor, *series[0].Points[0].Value, 1e-10)
	// An old writer advances only the original revision: mixed versions must
	// invalidate the ledger instead of serving a partial or zero amount.
	require.NoError(t, db.Model(&DashboardFinanceHour{}).Where("hour = ?", hour).Update("revision", gorm.Expr("revision + 1")).Error)
	series, coverage = get(DashboardFilters{}, query.From, query.To)
	assert.Equal(t, "ledger_snapshot_pending", coverage.Reason)
	assert.Nil(t, series[0].Points[0].Value)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	require.NoError(t, db.Model(&Log{}).Where("id = ?", 10000).Update("quota", 125).Error)
	series, coverage = get(DashboardFilters{}, query.From, query.To)
	assert.Equal(t, "ledger_snapshot_pending", coverage.Reason)
	assert.Nil(t, series[0].Points[0].Value)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	series, coverage = get(DashboardFilters{}, query.From, query.To)
	require.Equal(t, "ok", coverage.Status)
	require.NotNil(t, series[0].Points[0].Value)
	assert.InDelta(t, 675*factor, *series[0].Points[0].Value, 1e-10)
	// Empty hours are zero only after an explicit background scan. An append
	// later fills that previously empty hour without relying on max IDs alone.
	emptyHour := hour + 3600
	series, coverage = get(DashboardFilters{}, emptyHour*1000, (emptyHour+3600)*1000)
	assert.Equal(t, "ledger_snapshot_pending", coverage.Reason)
	assert.Nil(t, series[0].Points[0].Value)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), emptyHour))
	series, coverage = get(DashboardFilters{}, emptyHour*1000, (emptyHour+3600)*1000)
	require.Equal(t, "ok", coverage.Status)
	require.NotNil(t, series[0].Points[0].Value)
	assert.Zero(t, *series[0].Points[0].Value)
	require.NoError(t, db.Create(&Log{CreatedAt: emptyHour + 1, Type: LogTypeConsume, Quota: 5, Other: `{}`}).Error)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), emptyHour))
	series, coverage = get(DashboardFilters{}, emptyHour*1000, (emptyHour+3600)*1000)
	require.Equal(t, "ok", coverage.Status)
	require.NotNil(t, series[0].Points[0].Value)
	assert.InDelta(t, 5*factor, *series[0].Points[0].Value, 1e-10)
	require.NoError(t, db.Model(&Log{}).Where("id = ?", 10000).Update("created_at", emptyHour+2).Error)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), emptyHour))
	series, coverage = get(DashboardFilters{}, query.From, (emptyHour+3600)*1000)
	require.Equal(t, "ok", coverage.Status)
	require.NotNil(t, series[0].Points[0].Value)
	assert.InDelta(t, 680*factor, *series[0].Points[0].Value, 1e-10)
	// A source read observed an empty hour, then an edit moved a bill into it
	// before publication. Even a fresh revision must not publish a zero.
	contested := hour + 3*3600
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), contested))
	require.NoError(t, db.Model(&Log{}).Where("id = ?", 10000).Update("created_at", contested+10).Error)
	require.ErrorIs(t, publishEmptyDashboardLedgerHour(t.Context(), contested), errFinanceHourChanged)
	values, cov := get(DashboardFilters{}, contested*1000, (contested+3600)*1000)
	assert.Equal(t, "ledger_snapshot_pending", cov.Reason)
	assert.Nil(t, values[0].Points[0].Value)

	t.Run("single-source-without-local-override", func(t *testing.T) {
		t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"one","nodes":["home"]}`)
		standalone := hour + 5*3600
		require.NoError(t, db.Create(&Log{CreatedAt: standalone + 1, Type: LogTypeConsume, Quota: 7, Other: `{}`}).Error)
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), standalone))
		values, cov := get(DashboardFilters{Nodes: []string{"home"}}, standalone*1000, (standalone+3600)*1000)
		require.Equal(t, "ok", cov.Status)
		require.NotNil(t, values[0].Points[0].Value)
		assert.InDelta(t, 7*factor, *values[0].Points[0].Value, 1e-10)
	})

	t.Run("undeclared-receipt-node-remains-in-ledger", func(t *testing.T) {
		retainedHour := hour + 6*3600
		retained := Log{CreatedAt: retainedHour + 1, Type: LogTypeConsume, Quota: 12, Other: `{}`}
		require.NoError(t, db.Create(&retained).Error)
		require.NoError(t, db.Create(&SatelliteLogReceipt{SourceNode: "retired", Kind: "log", SourceID: "retained", TargetID: retained.Id, PayloadHash: "hash", CreatedAt: retainedHour + 1}).Error)
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), retainedHour))
		values, cov := get(DashboardFilters{}, retainedHour*1000, (retainedHour+3600)*1000)
		require.Equal(t, "ok", cov.Status)
		require.NotNil(t, values[0].Points[0].Value)
		assert.InDelta(t, 12*factor, *values[0].Points[0].Value, 1e-10)
		logs, err := SumUsedQuota(t.Context(), LogFilter{Source: LogSourceUsage, StartTimestamp: retainedHour, EndTimestamp: retainedHour + 3599}, nil, false)
		require.NoError(t, err)
		assert.Equal(t, 12, logs.Quota)
		q, grouped := query, target
		q.From, q.To, grouped.GroupBy = retainedHour*1000, (retainedHour+3600)*1000, "node"
		values, cov = queryDashboardLedger(t.Context(), q, grouped)
		require.Equal(t, "ok", cov.Status)
		require.Len(t, values, 1)
		assert.Equal(t, "retired", values[0].Labels["node"])
		require.NotNil(t, values[0].Points[0].Value)
		assert.InDelta(t, 12*factor, *values[0].Points[0].Value, 1e-10)
		values, cov = get(DashboardFilters{Nodes: []string{"home"}}, q.From, q.To)
		require.Equal(t, "ok", cov.Status)
		require.NotNil(t, values[0].Points[0].Value)
		assert.Zero(t, *values[0].Points[0].Value)
		values, cov = get(DashboardFilters{Nodes: []string{"retired"}}, q.From, q.To)
		assert.Equal(t, "ledger_scope_unavailable", cov.Reason)
		assert.Nil(t, values[0].Points[0].Value)
	})

	// An upgrade resumes its own 256-row cursor without rewriting completed
	// cost facts. A new append between batches must not skip its old prefix.
	upgradeHour := hour + 4*3600
	upgradeRows := make([]Log, 257)
	for i := range upgradeRows {
		upgradeRows[i] = Log{Id: 13000 + i, CreatedAt: upgradeHour + 10, Type: LogTypeConsume, Quota: 1, Other: `{}`}
	}
	require.NoError(t, db.CreateInBatches(&upgradeRows, 100).Error)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), upgradeHour))
	var costBefore DashboardFinanceHour
	require.NoError(t, db.First(&costBefore, "hour = ?", upgradeHour).Error)
	require.NoError(t, db.Model(&DashboardFinanceHour{}).Where("hour = ?", upgradeHour).Update("ledger_payload", nil).Error)
	partial, stop := context.WithCancel(t.Context())
	callback := "test:ledger_upgrade_pause"
	require.NoError(t, db.Callback().Update().After("gorm:update").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Table == "dashboard_finance_hours" {
			stop()
		}
	}))
	err = refreshDashboardFinanceHour(partial, upgradeHour)
	require.ErrorIs(t, err, context.Canceled)
	require.NoError(t, db.Callback().Update().Remove(callback))
	var paused DashboardFinanceHour
	require.NoError(t, db.First(&paused, "hour = ?", upgradeHour).Error)
	assert.Equal(t, costBefore.Payload, paused.Payload)
	assert.Equal(t, costBefore.LogCount, paused.LogCount)
	assert.Equal(t, costBefore.LastID, paused.LastID)
	saved, valid := decodeDashboardLedgerHour(paused)
	require.True(t, valid)
	assert.False(t, saved.Complete)
	assert.EqualValues(t, 256, saved.LogCount)
	require.NoError(t, db.Create(&Log{Id: 13257, CreatedAt: upgradeHour + 11, Type: LogTypeConsume, Quota: 2, Other: `{}`}).Error)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), upgradeHour))
	values, cov = get(DashboardFilters{}, upgradeHour*1000, (upgradeHour+3600)*1000)
	require.Equal(t, "ok", cov.Status)
	require.NotNil(t, values[0].Points[0].Value)
	assert.InDelta(t, 259*factor, *values[0].Points[0].Value, 1e-10)

	// A normal live append can span several pages. Interrupt the second
	// page: a reader must still see the last complete publication, never an
	// unfinished prefix or a synthetic zero. Retrying counts each charge once.
	for i := range upgradeRows {
		upgradeRows[i].Id += 1000
	}
	require.NoError(t, db.CreateInBatches(&upgradeRows, 100).Error)
	interrupted := fmt.Errorf("interrupted ledger append")
	const interrupt = "test:interrupt_live_entries"
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register(interrupt, func(tx *gorm.DB) {
		if tx.Statement.Table != "dashboard_finance_entries" {
			return
		}
		if entries, ok := tx.Statement.ReflectValue.Interface().([]DashboardFinanceEntry); ok {
			for _, entry := range entries {
				if entry.LogID == upgradeRows[256].Id {
					tx.AddError(interrupted)
				}
			}
		}
	}))
	err = refreshDashboardFinanceHour(t.Context(), upgradeHour)
	require.NoError(t, db.Callback().Create().Remove(interrupt))
	require.ErrorIs(t, err, interrupted)
	values, cov = get(DashboardFilters{}, upgradeHour*1000, (upgradeHour+3600)*1000)
	require.Equal(t, "ok", cov.Status)
	require.NotNil(t, values[0].Points[0].Value)
	assert.InDelta(t, 259*factor, *values[0].Points[0].Value, 1e-10)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), upgradeHour))
	values, cov = get(DashboardFilters{}, upgradeHour*1000, (upgradeHour+3600)*1000)
	require.Equal(t, "ok", cov.Status)
	require.NotNil(t, values[0].Points[0].Value)
	assert.InDelta(t, 516*factor, *values[0].Points[0].Value, 1e-10)
}

func testDashboardLedgerReports(t *testing.T, db *gorm.DB) {
	primary, kind := DB, common.MainDatabaseType()
	DB = db
	common.SetMainDatabaseType(common.LogDatabaseType())
	initCol()
	t.Cleanup(func() { DB = primary; common.SetMainDatabaseType(kind); initCol() })
	require.NoError(t, db.AutoMigrate(&QuotaData{}))
	t.Cleanup(func() { assert.NoError(t, db.Migrator().DropTable(&QuotaData{})) })
	require.NoError(t, db.Create(&User{Id: 42, Username: "renamed", AffCode: "ledger-owner-42"}).Error)
	require.NoError(t, db.Create(&User{Id: 43, Username: "old-name", AffCode: "ledger-owner-43"}).Error)
	const hour int64 = 32 * 86400
	logs := []Log{
		{Id: 15000, CreatedAt: hour + 10, Type: LogTypeConsume, UserId: 42, Username: "old-name", ModelName: "ds", Group: "g", Quota: 100, Other: `{"client_tool":"curl","free_quota":20,"admin_info":{"cost":{"free_quota":20,"cost_ratio":1,"base_quota":100,"cost_quota":30,"revenue_quota":80,"profit_quota":50,"estimated":true}}}`},
		{Id: 15001, CreatedAt: hour + 20, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Group: "g", Quota: 200, Other: `{"client_tool":"curl"}`},
		{Id: 15002, CreatedAt: hour + 21, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Group: "g", Quota: 70, Other: `{}`},
		{Id: 15003, CreatedAt: hour + 30, Type: LogTypeConsume, UserId: 43, Username: "old-name", ModelName: "ds", Group: "g", Quota: 900, Other: `{}`},
	}
	require.NoError(t, db.Create(&logs).Error)
	// The statistics cache deliberately disagrees and has no row for the old name.
	require.NoError(t, db.Create(&QuotaData{UserID: 42, Username: "renamed", ModelName: "ds", CreatedAt: hour, Count: 99, Quota: 99999, TokenUsed: 77}).Error)
	_, err := GetQuotaDataByUserId(42, hour, hour+20)
	require.ErrorIs(t, err, ErrDashboardConsumedPending)
	// A fixed period must become usable as soon as its ledger is published.
	// A preceding "preparing" response must not keep the report blank.
	request := DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 5000,
		Queries: []DashboardTarget{
			{RefID: "users", Metric: "consumed_revenue_cny", GroupBy: "user", Instant: true, Filters: DashboardFilters{Users: []string{"renamed"}}},
			{RefID: "models", Metric: "consumed_revenue_cny", GroupBy: "model", Instant: true, Filters: DashboardFilters{Users: []string{"renamed"}}},
			{RefID: "calls", Metric: "consumed_requests", GroupBy: "source", Instant: true, Filters: DashboardFilters{Users: []string{"renamed"}}},
		}}
	firstReport, err := QueryDashboardConsumedReports(t.Context(), request)
	require.NoError(t, err)
	require.Equal(t, "consumed_report_pending", firstReport.Coverage[0].Reason)
	assert.NotEqual(t, "unavailable", firstReport.Coverage[2].Status)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	finished, err := QueryDashboardConsumedReports(t.Context(), request)
	require.NoError(t, err)
	require.NotEqual(t, "unavailable", finished.Coverage[0].Status, "published user view must replace pending immediately")
	for _, ref := range []string{"users", "models"} {
		var revenue float64
		for _, series := range finished.Series {
			if series.RefID == ref {
				require.NotNil(t, series.Points[0].Value)
				revenue += *series.Points[0].Value
			}
		}
		assert.InDelta(t, 350/common.QuotaPerUnit*operation_setting.USDExchangeRate, revenue, 1e-10)
	}
	rows, err := GetQuotaDataByUserId(42, hour, hour+20)
	require.NoError(t, err)
	var quota, count, tokens int
	for _, row := range rows {
		assert.Equal(t, 42, row.UserID)
		quota += row.Quota
		count += row.Count
		tokens += row.TokenUsed
	}
	assert.Equal(t, 300, quota)
	assert.Equal(t, 2, count)
	assert.Equal(t, 77, tokens)
	rows, err = GetQuotaDataByUsername("renamed", hour, hour+20)
	require.NoError(t, err)
	quota = 0
	for _, row := range rows {
		quota += row.Quota
	}
	assert.Equal(t, 300, quota, "current username selects the stable owner including former labels")
	rows, err = GetQuotaDataByUsername("old-name", hour, hour+30)
	require.NoError(t, err)
	quota = 0
	for _, row := range rows {
		quota += row.Quota
		assert.Equal(t, 43, row.UserID)
	}
	assert.Equal(t, 900, quota, "a reused username cannot expose the former account")
	rows, err = GetQuotaDataByUserId(42, hour+20, hour+20)
	require.NoError(t, err)
	quota = 0
	for _, row := range rows {
		quota += row.Quota
	}
	assert.Equal(t, 200, quota, "legacy API integer end includes that exact second")
	source, err := GetSourceQuotaData(hour, hour+20, "", 42, common.RoleCommonUser, false)
	require.NoError(t, err)
	require.Len(t, source, 1)
	assert.Empty(t, source[0].ClientTool)
	assert.EqualValues(t, 300, source[0].Quota)
	flow, err := GetFlowQuotaData(hour, hour+20, "", 42, common.RoleCommonUser)
	require.NoError(t, err)
	require.Len(t, flow, 1)
	assert.Equal(t, 300, flow[0].Quota)
	assert.Zero(t, flow[0].UserID)
	// Money and its denominator come from the same exact snapshot even when
	// the old hourly counters have not been exported yet.
	loaded := loadDashboardConsumedReports(t.Context(), hour, hour+20, "renamed", map[string]bool{"model": true}, 3600)
	require.NoError(t, loaded["model"].err)
	report := loaded["model"].report
	require.True(t, report.LedgerReady)
	require.True(t, report.FinanceReady)
	value := report.Values[dashboardConsumedKey{hour, "ds"}]
	assert.Equal(t, 300.0, value.Quota)
	assert.Equal(t, 2.0, value.LedgerCount)
	assert.Equal(t, 280.0, value.Revenue)
	assert.Equal(t, 30.0, value.Cost)
	assert.Equal(t, 80.0, value.Covered)
	assert.Equal(t, 1.0, value.Unrecorded)
	require.NotNil(t, value.value("consumed_mean_billed_cny", true))
	assert.InDelta(t, 150/common.QuotaPerUnit*operation_setting.USDExchangeRate, *value.value("consumed_mean_billed_cny", true), 1e-10)
	assert.Nil(t, value.value("consumed_upstream_cost_cny", false), "unknown costs stay unknown")
	t.Run("short trends include both partial hours in one ledger snapshot", func(t *testing.T) {
		const base int64 = 55 * 86400
		rows := []Log{
			{CreatedAt: base + 2699, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 900, Other: `{"client_tool":"cli"}`},
			{CreatedAt: base + 2700, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 100, Other: `{"client_tool":"cli","free_quota":20,"admin_info":{"cost":{"free_quota":20,"cost_ratio":1,"base_quota":100,"cost_quota":30,"revenue_quota":80,"profit_quota":50,"estimated":true}}}`},
			{CreatedAt: base + 2710, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 200, Other: `{"client_tool":"cli"}`},
			{CreatedAt: base + 3600, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 60, Other: `{"client_tool":"cli"}`},
			{CreatedAt: base + 6299, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 120, Other: `{"client_tool":"cli"}`},
			{CreatedAt: base + 6300, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 900, Other: `{"client_tool":"cli"}`},
		}
		require.NoError(t, db.Create(&rows).Error)
		for _, h := range []int64{base, base + 3600} {
			require.NoError(t, refreshDashboardFinanceHour(t.Context(), h))
		}
		// The legacy token cache is hourly, with an intentionally different count.
		require.NoError(t, db.Create(&QuotaData{UserID: 42, Username: "renamed", ModelName: "ds", ClientTool: "cli", CreatedAt: base + 3600, Count: 99, TokenUsed: 990}).Error)
		q := DashboardQuery{From: (base + 2700) * 1000, To: (base + 6300) * 1000, IntervalMS: 5000, Queries: []DashboardTarget{
			{RefID: "calls", Metric: "consumed_requests", GroupBy: "source"},
			{RefID: "table", Metric: "consumed_requests", GroupBy: "model", Instant: true},
			{RefID: "revenue", Metric: "consumed_revenue_cny", GroupBy: "user", TopN: 10},
			{RefID: "mean", Metric: "consumed_mean_billed_cny", GroupBy: "model"},
			{RefID: "tokens", Metric: "consumed_mean_tokens", GroupBy: "model", Instant: true},
		}}
		result, err := QueryDashboardConsumedReports(t.Context(), q)
		require.NoError(t, err)
		require.Len(t, result.Series, 5)
		byRef := make(map[string][]DashboardPoint)
		for _, s := range result.Series {
			byRef[s.RefID] = s.Points
		}
		for _, ref := range []string{"calls", "revenue", "mean"} {
			points := byRef[ref]
			require.Len(t, points, 60)
			assert.Equal(t, q.From, points[0].Ts)
			assert.Equal(t, q.To-60_000, points[59].Ts)
		}
		factor := operation_setting.USDExchangeRate / common.QuotaPerUnit
		for _, row := range []struct {
			ref   string
			at    int
			value float64
		}{
			{"table", 0, 4}, {"calls", 0, 2}, {"calls", 1, 0}, {"calls", 15, 1}, {"calls", 59, 1},
			{"revenue", 0, 280 * factor}, {"revenue", 15, 60 * factor}, {"revenue", 59, 120 * factor},
			{"mean", 0, 150 * factor}, {"mean", 59, 120 * factor}, {"tokens", 0, 10},
		} {
			p := byRef[row.ref][row.at]
			require.NotNil(t, p.Value)
			assert.InDelta(t, row.value, *p.Value, 1e-10, row.ref)
		}
		assert.Nil(t, byRef["mean"][1].Value, "an empty minute has no per-request average")
		assert.Equal(t, "ledger_snapshot", result.Coverage[0].Reason)
		assert.EqualValues(t, 60000, result.Coverage[0].EffectiveIntervalMS)

		// Closed-hour cache hits must preserve minute positions. An hourly
		// reader cannot repurpose these cells as separate full hours.
		q.From, q.To = base*1000, (base+7200)*1000
		q.Queries = q.Queries[:1]
		for range 2 {
			full, err := QueryDashboardConsumedReports(t.Context(), q)
			require.NoError(t, err)
			require.Len(t, full.Series, 1)
			p := full.Series[0].Points
			require.Len(t, p, 120)
			for _, i := range []int{44, 45, 60, 104, 105} {
				require.NotNil(t, p[i].Value)
			}
			assert.Equal(t, 1.0, *p[44].Value)
			assert.Equal(t, 2.0, *p[45].Value)
			assert.Equal(t, 1.0, *p[60].Value)
			assert.Equal(t, 1.0, *p[104].Value)
			assert.Equal(t, 1.0, *p[105].Value)
		}
		q.IntervalMS = 3600000
		q.Queries[0].Metric = "consumed_billed_cny"
		total, err := QueryDashboardConsumedReports(t.Context(), q)
		require.NoError(t, err)
		require.Len(t, total.Series, 1)
		require.Len(t, total.Series[0].Points, 2)
		for i, amount := range []float64{1200, 1080} {
			paid := total.Series[0].Points[i].Value
			require.NotNil(t, paid)
			assert.InDelta(t, amount*factor, *paid, 1e-10)
		}
	})

	t.Run("monthly model and source charts keep every group and the instant table", func(t *testing.T) {
		const start = 90 * 86400
		// Even a single populated hour produces 78 complete trend series
		// across the selected month, including all the empty hours.
		rows := make([]QuotaData, 43)
		for i := range rows {
			rows[i] = QuotaData{CreatedAt: start + 3600, ModelName: fmt.Sprintf("m%d", i%35), ClientTool: fmt.Sprintf("s%d", i), Count: 1}
		}
		require.NoError(t, db.Create(&rows).Error)
		q := DashboardQuery{From: (start + 30) * 1000, To: (start + 30*86400 + 30) * 1000, IntervalMS: 5000,
			Queries: []DashboardTarget{
				{RefID: "table", Metric: "consumed_requests", GroupBy: "model", Instant: true},
				{RefID: "sources", Metric: "consumed_requests", GroupBy: "source"},
				{RefID: "models", Metric: "consumed_requests", GroupBy: "model"},
			}}
		got, err := QueryDashboardConsumedReports(t.Context(), q)
		require.NoError(t, err)
		require.Len(t, got.Coverage, 3)
		assert.EqualValues(t, 7200000, got.Coverage[1].EffectiveIntervalMS)
		counts, sums := map[string]int{}, map[string]float64{}
		for _, series := range got.Series {
			counts[series.RefID]++
			require.NotEmpty(t, series.Points)
			assert.Equal(t, q.From, series.Points[0].Ts)
			if series.RefID == "table" {
				require.Len(t, series.Points, 1)
			} else {
				require.Len(t, series.Points, 361)
				assert.Equal(t, q.To-30000, series.Points[360].Ts)
			}
			for _, p := range series.Points {
				if p.Value != nil {
					sums[series.RefID] += *p.Value
				}
			}
		}
		assert.Equal(t, map[string]int{"table": 35, "models": 35, "sources": 43}, counts)
		assert.Equal(t, map[string]float64{"table": 43, "models": 43, "sources": 43}, sums)
	})
	t.Run("live-range-reuses-closed-hours-and-invalidates-repaired-amounts", func(t *testing.T) {
		const bucket int64 = 38 * 86400
		invoices := []Log{
			{CreatedAt: bucket + 1, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 12, Other: "{}"},
			{CreatedAt: bucket + 121, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 7, Other: "{}"},
			{CreatedAt: bucket + 3601, Type: LogTypeConsume, UserId: 43, Username: "old-name", ModelName: "ds", Quota: 81, Other: "{}"},
			{CreatedAt: bucket + 3602, Type: LogTypeConsume, UserId: 42, Username: "renamed", ModelName: "ds", Quota: 5, Other: "{}"},
		}
		require.NoError(t, db.Create(&invoices).Error)
		for _, h := range []int64{bucket, bucket + 3600} {
			require.NoError(t, refreshDashboardFinanceHour(t.Context(), h))
		}
		q := DashboardQuery{From: bucket * 1000, To: (bucket + 3602) * 1000, IntervalMS: 5000,
			Queries: []DashboardTarget{{RefID: "user", Metric: "consumed_revenue_cny", GroupBy: "user", Instant: true},
				{RefID: "model", Metric: "consumed_revenue_cny", GroupBy: "model", Instant: true},
				{RefID: "source", Metric: "consumed_revenue_cny", GroupBy: "source", Instant: true}}}
		factor := operation_setting.USDExchangeRate / common.QuotaPerUnit
		check := func(want float64) {
			t.Helper()
			result, err := QueryDashboardConsumedReports(t.Context(), q)
			require.NoError(t, err)
			sums := map[string]float64{}
			for _, s := range result.Series {
				require.NotNil(t, s.Points[0].Value)
				sums[s.RefID] += *s.Points[0].Value
			}
			for _, target := range q.Queries {
				assert.InDelta(t, want*factor, sums[target.RefID], 1e-10, target.RefID)
			}
		}
		check(100)
		// Other panels leave just two points for a table and a trend. The
		// second partial hour has one billed request, the first has two.
		short := q
		short.Queries = []DashboardTarget{
			{RefID: "total", Metric: "consumed_billed_cny", Instant: true},
			{RefID: "mean", Metric: "consumed_mean_billed_cny"},
		}
		combined, err := QueryDashboardConsumedReportsWithBudget(t.Context(), short, 2)
		require.NoError(t, err)
		require.Len(t, combined.Series, 2)
		require.Len(t, combined.Coverage, 2)
		assert.EqualValues(t, 7200000, combined.Coverage[1].EffectiveIntervalMS)
		for i, want := range []float64{100, 100.0 / 3} {
			require.Len(t, combined.Series[i].Points, 1)
			require.NotNil(t, combined.Series[i].Points[0].Value)
			assert.InDelta(t, want*factor, *combined.Series[i].Points[0].Value, 1e-10)
		}
		_, err = QueryDashboardConsumedReportsWithBudget(t.Context(), short, 1)
		require.ErrorIs(t, err, ErrDashboardQueryLimit)
		q.To += 1000
		check(105)
		q.From += 2000
		check(93)
		q.From = bucket * 1000
		// A ledger correction between the count and finance reads must not
		// mix revisions within one response or leak into another scope.
		reportCtx := WithDashboardReportSnapshot(t.Context(), bucket, bucket+3599, "")
		before, err := GetAllQuotaDatesContext(reportCtx, bucket, bucket+3599, "")
		require.NoError(t, err)
		require.Len(t, before, 1)
		assert.Equal(t, 19, before[0].Quota)
		require.NoError(t, db.Model(&Log{}).Where("id = ?", invoices[0].Id).Update("quota", 22).Error)
		require.NoError(t, AttachQuotaFinance(reportCtx, before, bucket, bucket+3599, "", false))
		require.NotNil(t, before[0].Finance)
		assert.EqualValues(t, 2, before[0].Finance.UnrecordedCount)
		_, err = GetQuotaDataByUserIdContext(reportCtx, 42, bucket, bucket+3599)
		require.ErrorIs(t, err, ErrDashboardConsumedPending)
		_, err = GetAllQuotaDatesContext(reportCtx, bucket, bucket+3599, "renamed")
		require.ErrorIs(t, err, ErrDashboardConsumedPending)
		_, err = GetAllQuotaDatesContext(reportCtx, bucket, bucket+120, "")
		require.ErrorIs(t, err, ErrDashboardConsumedPending)
		pending, err := QueryDashboardConsumedReports(t.Context(), q)
		require.NoError(t, err)
		for _, coverage := range pending.Coverage {
			assert.Equal(t, "consumed_report_pending", coverage.Reason)
		}
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), bucket))
		check(115)
		after, err := GetAllQuotaDatesContext(WithDashboardReportSnapshot(t.Context(), bucket, bucket+3599, ""), bucket, bucket+3599, "")
		require.NoError(t, err)
		require.Len(t, after, 1)
		assert.Equal(t, 29, after[0].Quota)
		q.Queries[0].Filters.Users = []string{"renamed"}
		filtered, err := QueryDashboardConsumedReports(t.Context(), q)
		require.NoError(t, err)
		require.Equal(t, "renamed", filtered.Series[0].Labels["user"])
		require.NotNil(t, filtered.Series[0].Points[0].Value)
		assert.InDelta(t, 34*factor, *filtered.Series[0].Points[0].Value, 1e-10)
	})
	costs, err := getDashboardFinance(t.Context(), hour+20, hour+20, "renamed")
	require.NoError(t, err)
	for _, cost := range costs {
		assert.Zero(t, cost.FreeQuota)
		assert.Zero(t, cost.RecordedCount)
	}

	rows, err = GetQuotaDataByUsername("renamed", hour, hour+20)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	require.NoError(t, AttachQuotaFinance(t.Context(), rows, hour, hour+20, "renamed", false))
	require.NotNil(t, rows[0].Finance)
	assert.EqualValues(t, 20, rows[0].Finance.FreeQuota)
	assert.Equal(t, 30.0, rows[0].Finance.CostQuota)
	users, err := GetQuotaDataGroupByUser(hour, hour+30)
	require.NoError(t, err)
	require.Len(t, users, 2)
	require.NoError(t, AttachQuotaFinance(t.Context(), users, hour, hour+30, "", true))
	for _, user := range users {
		if user.UserID == 42 {
			assert.Equal(t, "renamed", user.Username)
			assert.Equal(t, 370, user.Quota)
			assert.EqualValues(t, 20, user.Finance.FreeQuota)
		} else {
			assert.Equal(t, 43, user.UserID)
			assert.Equal(t, 900, user.Quota)
			assert.Zero(t, user.Finance.FreeQuota)
		}
	}
	q := DashboardQuery{From: (hour + 10) * 1000, To: (hour+20)*1000 + 1, IntervalMS: 5000}
	for _, metric := range []string{"ledger_billed_cny", "quota"} {
		target := DashboardTarget{RefID: "A", Metric: metric, Instant: true, Filters: DashboardFilters{Users: []string{"renamed"}}}
		q.Queries = []DashboardTarget{target}
		series, coverage := queryDashboardLedger(t.Context(), q, target)
		require.Equal(t, "ok", coverage.Status)
		require.NotNil(t, series[0].Points[0].Value)
		assert.InDelta(t, 300/common.QuotaPerUnit*operation_setting.USDExchangeRate, *series[0].Points[0].Value, 1e-10)
		target.Instant = false
		target.GroupBy = "user"
		target.TopN = 1
		target.Filters = DashboardFilters{}
		q.To = (hour + 31) * 1000
		series, coverage = queryDashboardLedger(t.Context(), q, target)
		require.Equal(t, "ok", coverage.Status)
		require.Len(t, series, 2)
		sum := 0.0
		for _, item := range series {
			for _, point := range item.Points {
				require.NotNil(t, point.Value)
				sum += *point.Value
			}
		}
		assert.InDelta(t, 1270/common.QuotaPerUnit*operation_setting.USDExchangeRate, sum, 1e-10)
		q.To = (hour+20)*1000 + 1
	}
	assert.False(t, IsDashboardBusinessMetric("quota"), "ledger totals must not trigger raw federated scans")
	t.Run("clickhouse-legacy-only-capability", func(t *testing.T) {
		prev := common.LogDatabaseType()
		common.SetLogDatabaseType(common.DatabaseTypeClickHouse)
		t.Cleanup(func() { common.SetLogDatabaseType(prev) })
		rows, err := GetQuotaDataByUserId(42, hour, hour+20)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Equal(t, 99999, rows[0].Quota)
		_, coverage := queryDashboardLedger(t.Context(), q, DashboardTarget{RefID: "A", Metric: "ledger_billed_cny", Instant: true})
		assert.Equal(t, "ledger_scope_unavailable", coverage.Reason)
		assertDashboardLedgerSnapshotJSON(t, coverage, false)
	})

	t.Run("future-window-uses-current-as-of", func(t *testing.T) {
		live := time.Now().Unix() / 3600 * 3600
		require.NoError(t, db.Create(&Log{CreatedAt: live, Type: LogTypeConsume, Quota: 9, Other: `{}`}).Error)
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), live))
		q := DashboardQuery{From: live * 1000, To: (live + 3*3600) * 1000, IntervalMS: 3600000}
		target := DashboardTarget{RefID: "F", Metric: "ledger_billed_cny"}
		values, coverage := queryDashboardLedger(t.Context(), q, target)
		require.Equal(t, "ok", coverage.Status)
		require.Len(t, values, 1)
		require.Len(t, values[0].Points, 1)
		assert.LessOrEqual(t, coverage.SnapshotTo, (time.Now().Unix()+1)*1000)
		assertDashboardLedgerSnapshotJSON(t, coverage, true)
		assert.InDelta(t, 9/common.QuotaPerUnit*operation_setting.USDExchangeRate, *values[0].Points[0].Value, 1e-10)
		q.From = (live + 2*3600) * 1000
		values, coverage = queryDashboardLedger(t.Context(), q, target)
		require.Equal(t, "ok", coverage.Status)
		require.Len(t, values, 1)
		assert.Empty(t, values[0].Points)
		assertDashboardLedgerSnapshotJSON(t, coverage, false)
		target.Instant = true
		values, coverage = queryDashboardLedger(t.Context(), q, target)
		require.Equal(t, "ok", coverage.Status)
		require.NotNil(t, values[0].Points[0].Value)
		assert.Zero(t, *values[0].Points[0].Value)
		assertDashboardLedgerSnapshotJSON(t, coverage, false)
	})

	t.Run("quota-query-budget-is-shared-by-targets", func(t *testing.T) {
		const bucket int64 = 34 * 86400
		for _, name := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "m", "n"} {
			require.NoError(t, db.Create(&Log{CreatedAt: bucket, Type: LogTypeConsume, Quota: 1, ModelName: name, Other: `{}`}).Error)
		}
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), bucket))
		q := DashboardQuery{From: bucket * 1000, To: (bucket + 3600) * 1000, IntervalMS: 1000, Queries: []DashboardTarget{{RefID: "A", Metric: "quota", GroupBy: "model"}, {RefID: "B", Metric: "quota", GroupBy: "model"}}}
		_, err := QueryDashboardData(t.Context(), q)
		require.ErrorIs(t, err, ErrDashboardQueryLimit)
	})
	t.Run("lower-id-commit-moves-seek-bound", func(t *testing.T) {
		const bucket int64 = 35 * 86400
		require.NoError(t, db.Create(&[]Log{{Id: 20000, CreatedAt: bucket + 1, Type: LogTypeConsume, Quota: 11, Other: `{}`}, {Id: 20002, CreatedAt: bucket + 2, Type: LogTypeConsume, Quota: 13, Other: `{}`}}).Error)
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), bucket))
		q := DashboardQuery{From: bucket * 1000, To: (bucket + 3600) * 1000, IntervalMS: 1000}
		checkAmount := func(quota float64) {
			t.Helper()
			values, coverage := queryDashboardLedger(t.Context(), q, DashboardTarget{RefID: "A", Metric: "ledger_billed_cny", Instant: true})
			require.Equal(t, "ok", coverage.Status)
			require.NotNil(t, values[0].Points[0].Value)
			assert.InDelta(t, quota/common.QuotaPerUnit*operation_setting.USDExchangeRate, *values[0].Points[0].Value, 1e-10)
		}
		// A late commit below the original minimum, a gap in the prefix, and
		// an ordinary append arrive together. Failure must leave the previous
		// publication readable and roll back all three entry writes.
		require.NoError(t, db.Create(&[]Log{
			{Id: 19999, CreatedAt: bucket + 3, Type: LogTypeConsume, Quota: 17, Other: `{}`},
			{Id: 20001, CreatedAt: bucket + 4, Type: LogTypeConsume, Quota: 19, Other: `{}`},
			{Id: 20003, CreatedAt: bucket + 5, Type: LogTypeConsume, Quota: 23, Other: `{}`},
		}).Error)
		const reject = "test:interrupt_late_commit"
		interrupted := fmt.Errorf("interrupted late ledger append")
		require.NoError(t, db.Callback().Create().Before("gorm:create").Register(reject, func(tx *gorm.DB) {
			if tx.Statement.Table == "dashboard_finance_entries" {
				tx.AddError(interrupted)
			}
		}))
		err := refreshDashboardFinanceHour(t.Context(), bucket)
		require.NoError(t, db.Callback().Create().Remove(reject))
		require.ErrorIs(t, err, interrupted)
		checkAmount(24)
		var entries int64
		require.NoError(t, db.Model(&DashboardFinanceEntry{}).Where("log_id BETWEEN ? AND ?", 19999, 20003).Count(&entries).Error)
		assert.EqualValues(t, 2, entries)
		for range 2 {
			require.NoError(t, refreshDashboardFinanceHour(t.Context(), bucket))
			checkAmount(83)
		}
		// A much older missing ID must still get a full reconciliation.
		require.NoError(t, db.Create(&Log{Id: 9500, CreatedAt: bucket + 6, Type: LogTypeConsume, Quota: 29, Other: `{}`}).Error)
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), bucket))
		checkAmount(112)
	})

	t.Run("interrupted-cold-ledger-resumes-without-partial-total", func(t *testing.T) {
		const start int64 = 85 * 86400
		for i := range int64(7) {
			require.NoError(t, db.Create(&Log{CreatedAt: start + i*3600, Type: LogTypeConsume, Quota: 1, Other: `{}`}).Error)
			require.NoError(t, refreshDashboardFinanceHour(t.Context(), start+i*3600))
		}
		// Interrupt the next page only after a closed hour has actually
		// contributed to this read. Its summary can be reused on retry.
		seen := false
		const reject = "test:interrupt_cold_ledger"
		require.NoError(t, db.Callback().Query().Before("gorm:query").Register(reject, func(tx *gorm.DB) {
			if seen && tx.Statement.Table == "dashboard_finance_hours" {
				tx.AddError(context.DeadlineExceeded)
			}
		}))
		_, _, err := visitDashboardLedger(t.Context(), start, start+7*3600, 3600, func(_ dashboardLedgerKey, _ dashboardLedgerUsage, _ int64) error {
			seen = true
			return nil
		})
		require.NoError(t, db.Callback().Query().Remove(reject))
		require.True(t, seen)
		require.ErrorIs(t, err, ErrDashboardConsumedPending)
		q := DashboardQuery{From: start * 1000, To: (start + 7*3600) * 1000, IntervalMS: 3600000}
		values, coverage := queryDashboardLedger(t.Context(), q, DashboardTarget{RefID: "A", Metric: "ledger_billed_cny", Instant: true})
		require.Equal(t, "ok", coverage.Status)
		require.NotNil(t, values[0].Points[0].Value)
		assert.InDelta(t, 7/common.QuotaPerUnit*operation_setting.USDExchangeRate, *values[0].Points[0].Value, 1e-10)
	})
	t.Run("legacy-zero-user-id-costs-stay-with-historical-name", func(t *testing.T) {
		const bucket int64 = 36 * 86400
		require.NoError(t, db.Create(&[]Log{
			{CreatedAt: bucket, Type: LogTypeConsume, Username: "ghost-a", Quota: 100, Other: `{"free_quota":20,"admin_info":{"cost":{"free_quota":20,"cost_ratio":1,"base_quota":100,"cost_quota":30,"revenue_quota":80,"profit_quota":50,"estimated":true}}}`},
			{CreatedAt: bucket, Type: LogTypeConsume, Username: "ghost-b", Quota: 50, Other: `{"free_quota":10,"admin_info":{"cost":{"free_quota":10,"cost_ratio":1,"base_quota":50,"cost_quota":15,"revenue_quota":40,"profit_quota":25,"estimated":true}}}`},
		}).Error)
		require.NoError(t, refreshDashboardFinanceHour(t.Context(), bucket))
		users, err := GetQuotaDataGroupByUser(bucket, bucket)
		require.NoError(t, err)
		require.Len(t, users, 2)
		require.NoError(t, AttachQuotaFinance(t.Context(), users, bucket, bucket, "", true))
		for _, user := range users {
			if user.Username == "ghost-a" {
				assert.EqualValues(t, 20, user.Finance.FreeQuota)
				assert.Equal(t, 30.0, user.Finance.CostQuota)
			} else {
				assert.Equal(t, "ghost-b", user.Username)
				assert.EqualValues(t, 10, user.Finance.FreeQuota)
				assert.Equal(t, 15.0, user.Finance.CostQuota)
			}
		}
	})
	var projected DashboardFinanceHour
	require.NoError(t, db.First(&projected, "hour = ?", hour).Error)
	saved, valid := decodeDashboardLedgerHour(projected)
	require.True(t, valid)
	saved.Version = 1
	raw, err := common.Marshal(saved)
	require.NoError(t, err)
	require.NoError(t, db.Model(&DashboardFinanceHour{}).Where("hour = ?", hour).Update("ledger_payload", raw).Error)
	_, err = GetQuotaDataByUserId(42, hour, hour+20)
	require.ErrorIs(t, err, ErrDashboardConsumedPending)
	require.NoError(t, refreshDashboardFinanceHour(t.Context(), hour))
	var rebuilt DashboardFinanceHour
	require.NoError(t, db.First(&rebuilt, "hour = ?", hour).Error)
	assert.Equal(t, projected.Payload, rebuilt.Payload, "v2 upgrades preserve existing cost facts")
	rows, err = GetQuotaDataByUserId(42, hour, hour+20)
	require.NoError(t, err)
	quota = 0
	for _, row := range rows {
		quota += row.Quota
	}
	assert.Equal(t, 300, quota)
}

func assertDashboardLedgerSnapshotJSON(t *testing.T, coverage DashboardCoverage, present bool) {
	t.Helper()
	raw, err := common.Marshal(coverage)
	require.NoError(t, err)
	var fields map[string]any
	require.NoError(t, common.Unmarshal(raw, &fields))
	for _, name := range []string{"snapshot_from", "snapshot_to", "snapshot_computed_at"} {
		if present {
			assert.Contains(t, fields, name)
		} else {
			assert.NotContains(t, fields, name)
		}
	}
	if present {
		assert.Positive(t, coverage.SnapshotFrom)
		assert.Greater(t, coverage.SnapshotTo, coverage.SnapshotFrom)
		assert.LessOrEqual(t, coverage.SnapshotTo-coverage.SnapshotFrom, int64(31*86400_000))
		assert.GreaterOrEqual(t, coverage.SnapshotComputedAt, coverage.SnapshotFrom)
	}
}
