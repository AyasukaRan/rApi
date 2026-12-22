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
				previousLog, logType := LOG_DB, common.LogDatabaseType()
				LOG_DB = db
				common.SetLogDatabaseType(common.DatabaseType(dialect))
				t.Cleanup(func() {
					LOG_DB = previousLog
					common.SetLogDatabaseType(logType)
					require.NoError(t, db.Migrator().DropTable(&Log{}))
				})
				require.NoError(t, db.AutoMigrate(&Log{}))
				const event = `{"decision":{"source":"deepseek_rectifier_v1","action":"rectify"},"rule":"deepseek_chat_tool_order"}`
				now := common.GetTimestamp()
				require.NoError(t, db.Create(&[]Log{
					{CreatedAt: now - 7, Type: LogTypeConsume, Other: `{"admin_info":{"request_policy":[{"rectification":{"duration_us":420}},` + event + `,` + event + `]}}`},
					{CreatedAt: now - 1, Type: LogTypeError, Other: `{"admin_info":{"request_policy":[{"rectification":{"duration_us":760}}]}}`},
					{CreatedAt: now - 2, Type: LogTypeManage, Other: `{"admin_info":{"request_policy":[` + event + `]}}`},
				}).Error)
				report, err := RecentRectificationActivity(t.Context())
				require.NoError(t, err)
				assert.Equal(t, 2, report.Scanned)
				assert.Equal(t, 1, report.Matched)
				require.NotNil(t, report.P95US)
				assert.Equal(t, int64(760), *report.P95US)
				assert.Equal(t, RectificationCounts{Applied: 1, LastAt: now - 7}, report.Rules["deepseek_chat_tool_order"])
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
