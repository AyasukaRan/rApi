package model

import (
	"errors"
	"maps"
	"math"
	"os"
	"strconv"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/system_setting"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

func TestRequestPolicyDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var driver gorm.Dialector
			switch dialect {
			case "sqlite":
				driver = sqlite.Open(":memory:")
			case "mysql":
				dsn := os.Getenv("TEST_MYSQL_DSN")
				if dsn == "" {
					t.Skip("TEST_MYSQL_DSN not configured")
				}
				driver = mysql.Open(dsn)
			case "postgres":
				dsn := os.Getenv("TEST_POSTGRES_DSN")
				if dsn == "" {
					t.Skip("TEST_POSTGRES_DSN not configured")
				}
				driver = postgres.Open(dsn)
			}
			db, err := gorm.Open(driver, &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: "policy_test_"}})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			previousDB, previousType, previousSnapshot := DB, common.MainDatabaseType(), CurrentRequestPolicy()
			previousPasskey, previousServer := *system_setting.GetPasskeySettings(), system_setting.ServerAddress
			*system_setting.GetPasskeySettings() = system_setting.PasskeySettings{}
			system_setting.ServerAddress = "https://policy.example.test"
			common.OptionMapRWMutex.Lock()
			previousOptions := maps.Clone(common.OptionMap)
			common.OptionMap = maps.Clone(previousSnapshot.Options)
			common.OptionMapRWMutex.Unlock()
			DB = db
			common.SetMainDatabaseType(common.DatabaseType(dialect))
			initCol()
			t.Cleanup(func() {
				require.NoError(t, db.Migrator().DropTable(&Option{}))
				for k, v := range previousSnapshot.Options {
					require.NoError(t, updateOptionMap(k, v))
				}
				requestPolicySnapshot.Store(previousSnapshot)
				*system_setting.GetPasskeySettings(), system_setting.ServerAddress = previousPasskey, previousServer
				common.OptionMapRWMutex.Lock()
				common.OptionMap = previousOptions
				common.OptionMapRWMutex.Unlock()
				DB = previousDB
				common.SetMainDatabaseType(previousType)
				initCol()
				require.NoError(t, sqlDB.Close())
			})
			require.NoError(t, db.AutoMigrate(&Option{}))
			require.NoError(t, db.AutoMigrate(&Option{}))
			t.Run("rectification activity from log database", func(t *testing.T) {
				testRectificationActivityWindow(t, db, dialect)
			})
			var version string
			query := "SELECT version()"
			if dialect == "sqlite" {
				query = "SELECT sqlite_version()"
			}
			require.NoError(t, db.Raw(query).Scan(&version).Error)
			t.Logf("database version: %s", version)
			// These keys predate request policies and must survive the upgrade.
			require.NoError(t, db.Create(&[]Option{
				{Key: "monitor_setting.auto_update_balance_enabled", Value: "true"},
				{Key: operation_setting.AutoUpdateBalanceMinutesOptionKey, Value: "12.5"},
				{Key: "monitor_setting.channel_test_mode", Value: "scheduled_all"},
				{Key: "AutomaticEnableChannelEnabled", Value: "false"},
			}).Error)
			require.NoError(t, LoadOptionsFromDatabase())
			require.NoError(t, LoadOptionsFromDatabase())
			const order = "rectification.deepseek_assistant_tool_order"
			assert.Equal(t, "apply", CurrentRequestPolicy().Options[order])
			require.NoError(t, UpdateRequestPolicyOptions(map[string]string{order: "observe"}))
			first := CurrentRequestPolicy()
			require.NoError(t, LoadOptionsFromDatabase())
			assert.Equal(t, "observe", CurrentRequestPolicy().Options[order])
			require.Error(t, UpdateRequestPolicyOptions(map[string]string{order: "off", "rectification.unknown": "apply"}))
			require.Error(t, UpdateRequestPolicyOptions(map[string]string{order: "unknown"}))
			require.Error(t, UpdateOption("rectification.enabled", "yes"))
			require.NoError(t, LoadOptionsFromDatabase())
			assert.Equal(t, "observe", CurrentRequestPolicy().Options[order])
			require.NoError(t, UpdateOptionsBulk(map[string]string{order: "off", "rectification.enabled": "false"}))
			assert.Equal(t, "off", CurrentRequestPolicy().Options[order])
			assert.Equal(t, "observe", first.Options[order], "published snapshot stays immutable for in-flight requests")
			require.NoError(t, UpdateRequestPolicyOptions(map[string]string{order: "apply", "rectification.enabled": "true"}))
			assert.Equal(t, "true", CurrentRequestPolicy().Options["monitor_setting.auto_update_balance_enabled"])
			assert.Equal(t, "12.5", CurrentRequestPolicy().Options[operation_setting.AutoUpdateBalanceMinutesOptionKey])
			require.NoError(t, UpdateRequestPolicyOptions(map[string]string{
				"monitor_setting.auto_update_balance_enabled":       "false",
				operation_setting.AutoUpdateBalanceMinutesOptionKey: "1.5",
			}))
			assert.False(t, operation_setting.GetMonitorSetting().AutoUpdateBalanceEnabled)
			assert.Equal(t, 1.5, operation_setting.GetMonitorSetting().AutoUpdateBalanceMinutes)
			assert.Equal(t, "scheduled_all", CurrentRequestPolicy().Options["monitor_setting.channel_test_mode"])
			assert.False(t, common.AutomaticEnableChannelEnabled, "monitoring changes do not enable channels")
			for _, value := range []string{"0", "10081", "NaN", "+Inf", "bad"} {
				assert.Error(t, UpdateRequestPolicyOptions(map[string]string{operation_setting.AutoUpdateBalanceMinutesOptionKey: value}))
			}
			assert.Error(t, UpdateRequestPolicyOptions(map[string]string{"monitor_setting.auto_update_balance_enabled": "bad"}))
			rules := `[{"name":"session","model_regex":[".*"],"key_sources":[{"type":"request_header","key":"X-Session"}],"ttl_seconds":0,"skip_retry_on_failure":false,"include_using_group":false,"param_override_template":{"temperature":0},"future_field":{"enabled":false}}]`
			require.NoError(t, UpdateRequestPolicyOptions(map[string]string{"RetryTimes": "2", "channel_affinity_setting.rules": rules}))
			assert.Equal(t, 2, CurrentRequestPolicy().RetryTimes)
			assert.Equal(t, 2, common.RetryTimes, "the runtime global follows the same write")
			require.NoError(t, UpdateOption("AutomaticRetryStatusCodes", "429,500-503"))
			assert.Equal(t, "429,500-503", CurrentRequestPolicy().Options["AutomaticRetryStatusCodes"])
			assert.Equal(t, "429,500-503", operation_setting.AutomaticRetryStatusCodesToString())
			assert.Error(t, UpdateRequestPolicyOptions(map[string]string{"request_policy_setting.mode": "off"}), "the removed mode switch is not a policy option")
			assert.False(t, CurrentRequestPolicy().Affinity.Rules[0].SkipRetryOnFailure)
			assert.Equal(t, rules, CurrentRequestPolicy().Options["channel_affinity_setting.rules"])
			LoadOptionsFromDatabase()
			LoadOptionsFromDatabase()
			assert.Equal(t, rules, CurrentRequestPolicy().Options["channel_affinity_setting.rules"], "legacy rule JSON survives reloads without dropping extension fields")
			require.NoError(t, UpdateRequestPolicyOptions(map[string]string{"channel_affinity_setting.session_mode": "strict"}))
			require.NoError(t, UpdateOptionsBulk(map[string]string{"ServerAddress": system_setting.ServerAddress, "RetryTimes": "3"}))
			assert.Equal(t, 3, CurrentRequestPolicy().RetryTimes, "mixed passkey/policy writes publish the policy snapshot")
			assert.Equal(t, 3, common.RetryTimes)
			require.NoError(t, UpdateOptionsBulk(map[string]string{"ServerAddress": system_setting.ServerAddress, "RetryTimes": "2"}))
			assert.Error(t, UpdateOptionsBulk(map[string]string{"ServerAddress": "https://invalid-batch.example.test", "RetryTimes": "-1"}))
			assert.Equal(t, "https://policy.example.test", system_setting.ServerAddress, "invalid mixed writes change neither domain nor policy")
			require.NoError(t, LoadOptionsFromDatabase())
			require.NoError(t, LoadOptionsFromDatabase())
			assert.Equal(t, "strict", CurrentRequestPolicy().Affinity.SessionMode)
			assert.Equal(t, rules, CurrentRequestPolicy().Options["channel_affinity_setting.rules"], "a global mode never rewrites rule fields")
			snapshot := CurrentRequestPolicy()
			assert.Error(t, UpdateRequestPolicyOptions(map[string]string{"channel_affinity_setting.session_mode": "unknown"}))
			assert.Same(t, snapshot, CurrentRequestPolicy())
			for _, value := range []string{"-1", "1.5", "bad", strconv.Itoa(math.MaxInt)} {
				assert.Error(t, UpdateRequestPolicyOptions(map[string]string{"RetryTimes": value}))
				assert.Same(t, snapshot, CurrentRequestPolicy())
			}
			assert.Error(t, UpdateRequestPolicyOptions(map[string]string{"channel_affinity_setting.rules": "[", "RetryTimes": "8"}))
			assert.Same(t, snapshot, CurrentRequestPolicy())
			var option Option
			require.NoError(t, db.Where(map[string]any{"key": "RetryTimes"}).First(&option).Error)
			assert.Equal(t, "2", option.Value)
			require.NoError(t, db.Callback().Update().Before("gorm:update").Register("policy_fail", func(tx *gorm.DB) {
				if tx.Statement.Table == "policy_test_options" {
					tx.AddError(errors.New("save rejected"))
				}
			}))
			assert.Error(t, UpdateRequestPolicyOptions(map[string]string{"RetryTimes": "8", "channel_affinity_setting.session_mode": "off"}))
			assert.Same(t, snapshot, CurrentRequestPolicy())
			require.NoError(t, db.Callback().Update().Remove("policy_fail"))
			option = Option{}
			require.NoError(t, db.Where(map[string]any{"key": "RetryTimes"}).First(&option).Error)
			assert.Equal(t, "2", option.Value)
			LoadOptionsFromDatabase()
			assert.Equal(t, "strict", CurrentRequestPolicy().Affinity.SessionMode, "a failed save keeps the persisted global mode")
		})
	}
}

func TestRectificationExecutionAndTerminalResults(t *testing.T) {
	const end int64 = 1800000000
	const applied = `{"rule":"deepseek_chat_tool_order","decision":{"action":"rectify","source":"deepseek_rectifier_v1"}}`
	const rejected = `{"decision":{"action":"failure"},"status":422,"error_source":"upstream"}`
	const skipped = `{"rule":"deepseek_chat_tool_order","decision":{"action":"skip","source":"deepseek_rectifier_v1"}}`
	const editError = `{"rule":"deepseek_chat_tool_order","decision":{"action":"rectify_failed","source":"deepseek_rectifier_v1"}}`
	minute := &rectificationMinute{Nodes: map[string]*rectificationMinuteNode{}}
	for _, tc := range []struct {
		key, events, terminal string
		code, kind            int
	}{
		{"reset", applied, `"stream_status":{"response_status":"failed","end_reason":"scanner_error"}`, 200, LogTypeConsume},
		{"cap", applied, `"stream_status":{"response_status":"incomplete","incomplete_reason":"max_output_tokens"}`, 200, LogTypeConsume},
		{"legacy", applied, `"stream_status":{"response_status":"incomplete","status":"ok"},"model_parameters":{"max_output_tokens":240}`, 200, LogTypeConsume},
		{"rejected", applied + "," + rejected, `"status_code":422`, 0, LogTypeError},
		{"skip", skipped, `"status_code":422`, 0, LogTypeError},
		{"edit-error", editError, `"status_code":400`, 0, LogTypeError},
		{"recovered", applied + "," + rejected + `,{"decision":{"action":"attempt"}},` + applied, `"status_code":200`, 200, LogTypeConsume},
		{"fallback", applied + "," + rejected + `,{"decision":{"action":"attempt"}}`, `"status_code":200`, 200, LogTypeConsume},
		{"unconfirmed", applied, `"status_code":502`, 0, LogTypeError},
	} {
		other := `{"admin_info":{"request_policy":[` + tc.events + `],"deepseek_upstream_http_status":` + strconv.Itoa(tc.code) + `},` + tc.terminal + `}`
		minute.addLog(end-1, tc.kind, tc.key, other, 240)
	}
	p := RectificationRollup{minutes: map[int64]*rectificationMinute{end - 60: minute}}
	r := p.report(end)
	assert.Equal(t, 1, r.ExecutionErrors)
	stats := r.Rules["deepseek_chat_tool_order"]
	assert.Equal(t, 7, stats.Applied)
	assert.Equal(t, 1, stats.Skipped)
	assert.Equal(t, 1, stats.ExecutionFailed)
	assert.Equal(t, 4, stats.Accepted)
	assert.Equal(t, 2, stats.Rejected)
	assert.Equal(t, 1, stats.Unconfirmed)
	assert.Equal(t, 2, stats.Limited)
	assert.Equal(t, 2, stats.Succeeded)
	assert.Equal(t, 3, stats.Failed)
	require.NotNil(t, stats.AcceptanceRate)
	require.NotNil(t, stats.SuccessRate)
	assert.InDelta(t, 66.6667, *stats.AcceptanceRate, 0.001)
	assert.Equal(t, 40.0, *stats.SuccessRate)
}

func testRectificationActivityWindow(t *testing.T, db *gorm.DB, dialect string) {
	previousLog, logType := LOG_DB, common.LogDatabaseType()
	LOG_DB = db
	common.SetLogDatabaseType(common.DatabaseType(dialect))
	t.Cleanup(func() {
		LOG_DB = previousLog
		common.SetLogDatabaseType(logType)
		require.NoError(t, db.Migrator().DropTable(&Log{}, &RectificationSnapshot{}))
	})
	require.NoError(t, db.AutoMigrate(&Log{}, &RectificationSnapshot{}))
	var projector RectificationRollup
	const event = `{"decision":{"source":"deepseek_rectifier_v1","action":"rectify"},"rule":"deepseek_chat_tool_order"}`
	const name = "deepseek_chat_tool_order"
	const now int64 = 1797919200
	const remote = `"root_info":{"node_name":"ran-us2b"}`
	pending, err := RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.False(t, pending.Ready)
	require.NoError(t, db.Create(&[]Log{
		{CreatedAt: now - 7, Type: LogTypeConsume, RequestId: "shared", Other: `{` + remote + `,"admin_info":{"request_policy":[{"rectification":{"duration_us":420}},` + event + `,` + event + `]}}`},
		{CreatedAt: now - 1, Type: LogTypeError, Other: `{"admin_info":{"request_policy":[{"rectification":{"duration_us":760}}]}}`},
		{CreatedAt: now - 2, Type: LogTypeManage, Other: `{"admin_info":{"request_policy":[` + event + `]}}`},
	}).Error)
	require.NoError(t, projector.Refresh(t.Context(), now))
	report, err := RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 2, report.Scanned)
	assert.Equal(t, 1, report.Matched)
	require.NotNil(t, report.P95US)
	assert.Equal(t, int64(760), *report.P95US)
	perfect := 100.0
	assert.Equal(t, RectificationCounts{Applied: 1, Unconfirmed: 1, Succeeded: 1, SuccessRate: &perfect, LastAt: now - 7}, report.Rules[name])
	// A quiet rule on a remote node must remain visible after a busy
	// primary fills what used to be the 1,000-row activity sample.
	unrelated := make([]Log, 1001)
	for i := range unrelated {
		unrelated[i] = Log{CreatedAt: now - 3, Type: LogTypeConsume, Other: `{"root_info":{"node_name":"primary"}}`}
	}
	require.NoError(t, db.CreateInBatches(unrelated, 25).Error)
	require.NoError(t, projector.Refresh(t.Context(), now))
	report, err = RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 1003, report.Scanned)
	assert.Equal(t, 1, report.Matched)
	assert.True(t, report.Ready)
	assert.Equal(t, now, report.AsOf)
	assert.NotContains(t, report.Rules, "untrusted")
	require.Len(t, report.Nodes, 3)
	assert.Equal(t, "ran-us2b", report.Nodes[2].Node)
	assert.Equal(t, 1, report.Nodes[2].Rules[name].Succeeded)

	// Late delivery, an intermediate failed retry, and a duplicate
	// across minutes must all resolve to the final request once.
	const hit = `"admin_info":{"request_policy":[` + event + `]}`
	const match = `{` + remote + `,` + hit + `}`
	const observe = `{"decision":{"source":"deepseek_rectifier_v1","action":"observe"},"rule":"deepseek_repeated_call_id"}`
	require.NoError(t, db.Create(&[]Log{
		{CreatedAt: now - 7200, Type: LogTypeError, RequestId: "late", Other: match},
		{CreatedAt: now - 7201, Type: LogTypeError, RequestId: "shared", Other: `{` + remote + `,"admin_info":{"request_policy":[` + event + `,{"decision":{"action":"retry"}}]}}`},
		{CreatedAt: now - 300, Type: LogTypeConsume, RequestId: "shared", Other: match},
		{CreatedAt: now - 310, Type: LogTypeConsume, RequestId: "canceled", Other: `{` + remote + `,` + hit + `,"status_code":"499"}`},
		{CreatedAt: now - 7202, Type: LogTypeConsume, RequestId: "broken", Other: `{` + remote + `,` + hit + `,"stream_status":{"response_status":"failed"}}`},
		{CreatedAt: now - 310, Type: LogTypeError, RequestId: "observed", Other: `{` + remote + `,"admin_info":{"request_policy":[` + observe + `]}}`},
		{CreatedAt: now - rectificationDay, Type: LogTypeConsume, RequestId: "other", Other: `{"root_info":{"node_name":"primary"},` + hit + `}`},
		{CreatedAt: now - rectificationDay - 1, Type: LogTypeConsume, RequestId: "expired", Other: match},
		{CreatedAt: now, Type: LogTypeConsume, RequestId: "next", Other: match},
	}).Error)
	require.NoError(t, projector.Refresh(t.Context(), now+30))
	report, err = RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, 6, report.Matched)
	half := 50.0
	assert.Equal(t, RectificationCounts{Applied: 5, Unconfirmed: 5, Succeeded: 2, Failed: 2, Canceled: 1, SuccessRate: &half, LastAt: now - 7}, report.Rules[name])
	assert.Equal(t, RectificationCounts{Observed: 1, LastAt: now - 310}, report.Rules["deepseek_repeated_call_id"])
	require.Len(t, report.Nodes, 3)
	assert.Equal(t, 5, report.Nodes[2].Matched)
	assert.Equal(t, 2, report.Nodes[2].Rules[name].Failed)

	require.NoError(t, db.AutoMigrate(&RectificationSnapshot{}))
	var restarted RectificationRollup
	require.NoError(t, restarted.Refresh(t.Context(), now))
	again, err := RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, report, again)
	require.NoError(t, restarted.Refresh(t.Context(), now+60))
	shifted, err := RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, now, shifted.Rules[name].LastAt)
	assert.Equal(t, 6, shifted.Matched)
	require.Len(t, shifted.Nodes, 3)
	assert.Empty(t, shifted.Nodes[1].Rules)
	assert.Equal(t, 2, shifted.Nodes[2].Rules[name].Succeeded)

	// A report request must never depend on raw log access. A failed
	// refresh leaves the most recent complete window available.
	require.NoError(t, db.Migrator().DropTable(&Log{}))
	require.Error(t, restarted.Refresh(t.Context(), now+120))
	retained, err := RecentRectificationActivity(t.Context())
	require.NoError(t, err)
	assert.Equal(t, shifted, retained)
}
