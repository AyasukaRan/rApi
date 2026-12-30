package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	taskdto "github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestNegativeBalancesAreExcludedFromRelay(t *testing.T) {
	t.Run("task_routes_without_initial_channel", func(t *testing.T) {
		for _, route := range []struct{ method, path string }{
			{http.MethodPost, "/mj/notify"},
			{http.MethodGet, "/mj/task/example/fetch"},
			{http.MethodGet, "/v1/videos/example"},
			{http.MethodPost, "/v1/videos/example/remix"},
		} {
			engine := gin.New()
			engine.Handle(route.method, route.path, middleware.Distribute(), func(c *gin.Context) {
				assert.False(t, common.GetContextKeyTime(c, constant.ContextKeyRequestStartTime).IsZero())
				c.Status(http.StatusNoContent)
			})
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(route.method, route.path, nil))
			assert.Equal(t, http.StatusNoContent, recorder.Code, "%s %s: %s", route.method, route.path, recorder.Body.String())
		}
	})
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, db.AutoMigrate(&model.ChannelBalanceSample{}))
			var debtCents, queries atomic.Int64
			var rejectDebt atomic.Bool
			debtCents.Store(-68088)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				queries.Add(1)
				key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				if key == "unknown" || rejectDebt.Load() && strings.HasPrefix(key, "debt") {
					w.WriteHeader(http.StatusUnauthorized)
					return
				}
				balance := float64(25)
				if strings.HasPrefix(key, "debt") {
					balance = float64(debtCents.Load()) / 100
				} else if key == "zero" {
					balance = 0
				}
				if strings.HasSuffix(r.URL.Path, "/subscription") {
					fmt.Fprintf(w, `{"hard_limit_usd":%v}`, balance)
				} else {
					fmt.Fprint(w, `{"total_usage":0}`)
				}
			}))
			t.Cleanup(server.Close)
			channels := make([]*model.Channel, 0, 4)
			for i, keys := range []string{"debt-a", "debt-a\nfunds\ndebt-b", "zero", "unknown"} {
				priority := int64(100 - 10*i)
				channel := &model.Channel{Name: fmt.Sprintf("balance-route-%d", i), Type: constant.ChannelTypeOpenAI, Key: keys, BaseURL: &server.URL, Models: "balance-model", Group: "default", Status: common.ChannelStatusEnabled, Priority: &priority}
				if i == 1 {
					channel.ChannelInfo = model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModePolling}
				}
				require.NoError(t, db.Create(channel).Error)
				require.NoError(t, channel.UpdateAbilities(db))
				_, err := updateChannelBalance(channel)
				if i == 3 {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
				}
				channels = append(channels, channel)
			}
			single, multi := channels[0], channels[1]
			assert.False(t, single.HasRelayBalance())
			assert.True(t, multi.HasRelayBalance())
			assert.True(t, channels[2].HasRelayBalance(), "zero does not establish a negative balance")
			assert.True(t, channels[3].HasRelayBalance(), "a failed query does not establish a negative balance")
			for _, cached := range []bool{false, true} {
				t.Run(fmt.Sprintf("memory_cache_%t", cached), func(t *testing.T) {
					common.MemoryCacheEnabled = cached
					model.InitChannelCache()
					selected, err := model.GetRandomSatisfiedChannel("default", "balance-model", 0, nil)
					require.NoError(t, err)
					require.NotNil(t, selected)
					assert.Equal(t, multi.Id, selected.Id, "skip the higher-priority exhausted channel")
					for range 3 {
						key, index, apiErr := selected.GetNextRelayKey()
						require.Nil(t, apiErr)
						assert.Equal(t, "funds", key)
						assert.Equal(t, 1, index)
					}
				})
			}
			common.MemoryCacheEnabled = false
			context, _ := gin.CreateTestContext(httptest.NewRecorder())
			context.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			apiErr := middleware.SetupContextForSelectedChannel(context, single, "balance-model")
			require.NotNil(t, apiErr, "explicitly selected channels must enforce the same balance rule")
			assert.NotContains(t, context.GetHeader("Authorization"), "debt")
			key, _, apiErr := single.GetNextEnabledKey()
			require.Nil(t, apiErr, "administrative balance reads must remain available for recovery")
			assert.Equal(t, "debt-a", key)

			for _, test := range []struct {
				name    string
				channel *model.Channel
				setting dto.ChannelSettings
				blocked bool
				key     string
			}{
				{name: "batch_reuses_main_account", channel: single, blocked: true},
				{name: "batch_independent_key", channel: single, setting: dto.ChannelSettings{BatchKey: "batch-funds"}, key: "batch-funds"},
				{name: "batch_same_debt_key", channel: single, setting: dto.ChannelSettings{BatchKey: "debt-a"}, blocked: true},
				{name: "batch_independent_account_host", channel: single, setting: dto.ChannelSettings{BatchBaseURL: "https://batch-account.invalid", BatchKey: "batch-funds"}, key: "batch-funds"},
				{name: "batch_overrides_to_negative_key", channel: multi, setting: dto.ChannelSettings{BatchKey: "debt-a"}, blocked: true},
				{name: "batch_overrides_to_funded_key", channel: multi, setting: dto.ChannelSettings{BatchKey: "funds"}, key: "funds"},
			} {
				t.Run(test.name, func(t *testing.T) {
					batchChannel := *test.channel
					test.setting.BatchEnabled = true
					batchChannel.SetSetting(test.setting)
					require.NoError(t, db.Model(test.channel).Update("setting", batchChannel.Setting).Error)
					t.Cleanup(func() { require.NoError(t, db.Model(test.channel).Update("setting", test.channel.Setting).Error) })
					filters := []taskdto.ChannelFilter{{Kind: taskdto.FilterBatchCapable}}
					allowed, _ := model.ChannelSatisfiesFilters(&batchChannel, "balance-model", filters)
					assert.Equal(t, !test.blocked, allowed, "candidate filtering must evaluate the credential actually sent by batch")
					ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
					ctx.Request = httptest.NewRequest(http.MethodPost, "/v1/batches", nil)
					common.SetContextKey(ctx, constant.ContextKeyUsingGroup, "default")
					service.GetChannelConstraints(ctx).AddFilter(filters[0])
					setupErr := middleware.SetupContextForSelectedChannel(ctx, &batchChannel, "balance-model")
					if test.blocked {
						require.NotNil(t, setupErr)
						assert.Equal(t, model.ErrorCodeChannelBalanceUnavailable, setupErr.GetErrorCode())
						assert.False(t, service.ShouldDisableChannel(setupErr), "balance filtering must not trigger automatic disablement")
					} else {
						require.Nil(t, setupErr)
						assert.Equal(t, test.key, common.GetContextKeyString(ctx, constant.ContextKeyChannelKey))
					}
				})
			}

			// A manually disabled funded key is never used to rescue an exhausted channel.
			multi.ChannelInfo.MultiKeyStatusList = map[int]int{1: common.ChannelStatusManuallyDisabled}
			require.NoError(t, multi.SaveChannelInfo())
			assert.False(t, multi.HasRelayBalance())
			for _, cached := range []bool{false, true} {
				common.MemoryCacheEnabled = cached
				model.InitChannelCache()
				selected, err := model.GetRandomSatisfiedChannel("default", "balance-model", 0, nil)
				require.NoError(t, err)
				require.NotNil(t, selected)
				assert.Equal(t, channels[2].Id, selected.Id)
			}

			// Disabling balance queries stops upstream reads while retaining the known debt.
			setting := `{"balance_query_disabled":true}`
			single.Setting = &setting
			require.NoError(t, db.Model(single).Update("setting", setting).Error)
			beforeQueries := queries.Load()
			_, err := updateChannelBalance(single)
			require.ErrorIs(t, err, model.ErrChannelBalanceQueryDisabled)
			assert.Equal(t, beforeQueries, queries.Load())
			assert.False(t, single.HasRelayBalance())
			setting = `{}`
			require.NoError(t, db.Model(single).Update("setting", setting).Error)

			// A completed positive reading restores routing immediately, including cached channels.
			debtCents.Store(4200)
			_, err = updateChannelBalance(single)
			require.NoError(t, err)
			assert.True(t, single.HasRelayBalance())
			selected, err := model.GetRandomSatisfiedChannel("default", "balance-model", 0, nil)
			require.NoError(t, err)
			require.NotNil(t, selected)
			assert.Equal(t, single.Id, selected.Id)

			// Reordered/replaced credentials cannot inherit another key's balance by position.
			debtCents.Store(-100)
			_, err = updateChannelBalance(single)
			require.NoError(t, err)
			assert.False(t, single.HasRelayBalance())
			single.Key = "replacement"
			require.NoError(t, db.Model(single).Update("key", single.Key).Error)
			assert.True(t, single.HasRelayBalance())
			multi.Key = "funds\ndebt-a\ndebt-b"
			multi.Keys = nil
			require.NoError(t, db.Model(multi).Update("key", multi.Key).Error)
			key, index, apiErr := multi.GetNextRelayKey()
			require.Nil(t, apiErr)
			assert.NotEqual(t, 1, index, "manual status remains bound to its configured position")
			assert.NotEmpty(t, key)

			// Partial readings filter known debt while an unqueried key remains eligible.
			debtCents.Store(-100)
			multi.Key = "debt-a\nunknown\ndebt-b"
			multi.Keys = nil
			multi.ChannelInfo.MultiKeyStatusList = nil
			require.NoError(t, db.Model(multi).Update("key", multi.Key).Error)
			require.NoError(t, multi.SaveChannelInfo())
			_, err = updateChannelBalance(multi)
			require.NoError(t, err)
			key, index, apiErr = multi.GetNextRelayKey()
			require.Nil(t, apiErr)
			assert.Equal(t, "unknown", key)
			assert.Equal(t, 1, index)
			// Upgrade an old JSON observation without a last-known field.
			var previousSample model.ChannelBalanceSample
			require.NoError(t, db.Where("channel_id = ?", multi.Id).Order("id DESC").First(&previousSample).Error)
			require.NoError(t, db.Model(&previousSample).Update("key_balances_json", `[{"index":0,"balance":-1},{"index":1,"balance":null,"error":"balance_query_failed"},{"index":2,"balance":-1}]`).Error)
			rejectDebt.Store(true)
			_, err = updateChannelBalance(multi)
			require.Error(t, err)
			assert.True(t, multi.HasRelayBalance(), "the never-observed key remains available while known debt stays excluded")
			monitor, err := model.GetChannelBalanceMonitor(multi.Id)
			require.NoError(t, err)
			require.Len(t, monitor.KeyBalances, 3)
			assert.False(t, monitor.Success)
			assert.Nil(t, monitor.KeyBalances[0].Balance, "the current failed reading must remain visible as unknown")
			assert.NotEmpty(t, monitor.KeyBalances[0].Error)
			require.NotNil(t, monitor.KeyBalances[0].LastKnownBalance)
			assert.Equal(t, float64(-1), *monitor.KeyBalances[0].LastKnownBalance)
			assert.Nil(t, monitor.KeyBalances[1].LastKnownBalance)
			multi.ChannelInfo.MultiKeyMode = constant.MultiKeyModeRandom
			multi.ChannelInfo.MultiKeyStatusList = map[int]int{1: common.ChannelStatusManuallyDisabled, 2: common.ChannelStatusManuallyDisabled}
			require.NoError(t, multi.SaveChannelInfo())
			for _, mode := range []constant.MultiKeyMode{constant.MultiKeyModeRandom, constant.MultiKeyModePolling, ""} {
				multi.ChannelInfo.MultiKeyMode = mode
				_, _, apiErr = multi.GetNextRelayKey()
				require.NotNil(t, apiErr, "a failed query cannot make the only enabled, previously negative key eligible")
				assert.Equal(t, model.ErrorCodeChannelBalanceUnavailable, apiErr.GetErrorCode())
			}
			model.InvalidateChannelBalanceRouting(multi.Id)
			assert.False(t, multi.HasRelayBalance(), "a cold cache must recover the retained negative value from SQL")
			_, err = updateChannelBalance(multi)
			require.Error(t, err)
			assert.False(t, multi.HasRelayBalance(), "consecutive failures must retain the same last-known debt")
			rejectDebt.Store(false)
			for _, cents := range []int64{0, 2500} {
				debtCents.Store(cents)
				_, err = updateChannelBalance(multi)
				require.NoError(t, err)
				assert.True(t, multi.HasRelayBalance(), "a new zero or positive observation restores the enabled key immediately")
				key, index, apiErr = multi.GetNextRelayKey()
				require.Nil(t, apiErr)
				assert.Equal(t, "debt-a", key)
				assert.Equal(t, 0, index)
				monitor, err = model.GetChannelBalanceMonitor(multi.Id)
				require.NoError(t, err)
				require.NotNil(t, monitor.KeyBalances[0].LastKnownBalance)
				assert.Equal(t, float64(cents)/100, *monitor.KeyBalances[0].LastKnownBalance)
			}
			for _, channel := range channels {
				var stored model.Channel
				require.NoError(t, db.First(&stored, channel.Id).Error)
				assert.Equal(t, common.ChannelStatusEnabled, stored.Status, "balance filtering must not change channel enablement")
			}
		})
	}
}

func channelWithSetting(channelType int, setting string) *model.Channel {
	channel := &model.Channel{Type: channelType}
	if setting != "" {
		channel.Setting = &setting
	}
	return channel
}

// A gateway can relay one provider's protocol while billing through another's
// API, so the channel's own type must not be the only thing that decides how
// its balance is read.
func TestResolveBalanceQueryHonoursTheChannelOverride(t *testing.T) {
	cases := []struct {
		name        string
		channelType int
		setting     string
		wantType    int
		wantBaseURL string
	}{
		{
			name:        "no override follows the channel type",
			channelType: constant.ChannelTypeGemini,
			wantType:    constant.ChannelTypeGemini,
		},
		{
			name:        "a Gemini channel can be billed through the OpenAI API",
			channelType: constant.ChannelTypeGemini,
			setting:     `{"balance_query_type":"openai"}`,
			wantType:    constant.ChannelTypeOpenAI,
		},
		{
			name:        "the query address overrides the relay address",
			channelType: constant.ChannelTypeGemini,
			setting:     `{"balance_query_type":"openai","balance_query_base_url":"https://billing.example.com/"}`,
			wantType:    constant.ChannelTypeOpenAI,
			wantBaseURL: "https://billing.example.com",
		},
		{
			name:        "an unknown override is ignored rather than failing the query",
			channelType: constant.ChannelTypeGemini,
			setting:     `{"balance_query_type":"not-a-provider"}`,
			wantType:    constant.ChannelTypeGemini,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			queryType, baseURL := resolveBalanceQuery(
				channelWithSetting(testCase.channelType, testCase.setting))
			assert.Equal(t, testCase.wantType, queryType)
			assert.Equal(t, testCase.wantBaseURL, baseURL)
		})
	}
}

// The override is rejected at save time so an unusable value cannot be stored,
// while an empty one keeps meaning "use the channel's type".
func TestValidateSettingsRejectsAnUnknownBalanceQuery(t *testing.T) {
	require.True(t, constant.IsValidBalanceQueryType(""))
	require.True(t, constant.IsValidBalanceQueryType("OpenAI"))
	require.False(t, constant.IsValidBalanceQueryType("not-a-provider"))

	err := channelWithSetting(constant.ChannelTypeGemini,
		`{"balance_query_type":"not-a-provider"}`).ValidateSettings()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "balance_query_type")

	err = channelWithSetting(constant.ChannelTypeGemini,
		`{"balance_query_base_url":"ftp://billing.example.com"}`).ValidateSettings()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "balance_query_base_url")

	require.NoError(t, channelWithSetting(constant.ChannelTypeGemini,
		`{"balance_query_type":"openai","balance_query_base_url":"https://billing.example.com"}`).ValidateSettings())

}

func TestNewAPIBalanceOverrideUsesAvailableUserQuota(t *testing.T) {
	for _, tc := range []struct {
		name          string
		channelType   int
		queryType     string
		overrideURL   bool
		userQuota     bool
		wantBalance   float64
		wantUnlimited bool
	}{
		{"legacy remains unchanged", constant.ChannelTypeOpenAI, "", false, true, 99999990.746602, false},
		{"native New API", constant.ChannelTypeNewAPI, "", false, true, 90.746602, false},
		{"OpenAI relay with New API balance", constant.ChannelTypeOpenAI, "newapi", false, true, 90.746602, false},
		{"independent balance address", constant.ChannelTypeOpenAI, "newapi", true, true, 90.746602, false},
		{"unlimited key without user quota", constant.ChannelTypeOpenAI, "newapi", true, false, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requestPaths := make(chan string, 2)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requestPaths <- r.URL.Path
				w.Header().Set("Content-Type", "application/json")
				if strings.HasSuffix(r.URL.Path, "/api/status") {
					assert.Empty(t, r.Header.Get("Authorization"))
					fmt.Fprint(w, `{"data":{"quota_per_unit":500000}}`)
					return
				}
				assert.Equal(t, "Bearer fixture-key", r.Header.Get("Authorization"))
				switch {
				case strings.HasSuffix(r.URL.Path, "/api/usage/token/"):
					if tc.userQuota {
						fmt.Fprint(w, `{"code":true,"data":{"unlimited_quota":true,"total_available":100000000,"user_quota":{"total_available":45373301}}}`)
					} else {
						fmt.Fprint(w, `{"code":true,"data":{"unlimited_quota":true,"total_available":100000000}}`)
					}
				case strings.HasSuffix(r.URL.Path, "/subscription"):
					fmt.Fprint(w, `{"hard_limit_usd":100000000}`)
				case strings.HasSuffix(r.URL.Path, "/usage"):
					fmt.Fprint(w, `{"total_usage":925.3398}`)
				default:
					http.NotFound(w, r)
				}
			}))
			t.Cleanup(server.Close)
			baseURL := server.URL + "/relay"
			channel := &model.Channel{Type: tc.channelType, Key: "fixture-key", BaseURL: &baseURL}
			setting := dto.ChannelSettings{BalanceQueryType: tc.queryType, BalanceRechargeMultiplier: common.GetPointer(10.0)}
			pathPrefix := "/relay"
			if tc.overrideURL {
				setting.BalanceQueryBaseURL = server.URL + "/billing/"
				pathPrefix = "/billing"
			}
			channel.SetSetting(setting)
			require.NoError(t, channel.ValidateSettings())
			balance, err := updateStandardChannelBalance(context.Background(), channel)
			paths := make([]string, 0, len(requestPaths))
			for len(requestPaths) > 0 {
				paths = append(paths, <-requestPaths)
			}
			if tc.wantUnlimited {
				require.ErrorContains(t, err, "Allow querying user quota")
				assert.Zero(t, balance)
				assert.Equal(t, []string{pathPrefix + "/api/usage/token/"}, paths)
			} else {
				require.NoError(t, err)
				assert.InDelta(t, tc.wantBalance, balance, 0.00000001, "return raw balance; the recharge multiplier only applies when displaying it")
				if tc.queryType == "newapi" || tc.channelType == constant.ChannelTypeNewAPI {
					assert.Equal(t, []string{pathPrefix + "/api/usage/token/", pathPrefix + "/api/status"}, paths)
				} else {
					assert.Equal(t, []string{pathPrefix + "/v1/dashboard/billing/subscription", pathPrefix + "/v1/dashboard/billing/usage"}, paths)
				}
			}
			assert.Equal(t, tc.channelType, channel.Type)
			assert.Equal(t, server.URL+"/relay", channel.GetBaseURL())
			assert.Equal(t, "fixture-key", channel.Key)
		})
	}
}

// billingServerForKeys serves the OpenAI billing endpoints, giving each key the
// hard limit registered for it and rejecting any key that has none.
func billingServerForKeys(t *testing.T, hardLimits map[string]float64) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
		hardLimit, ok := hardLimits[key]
		if !ok {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/subscription") {
			fmt.Fprintf(w, `{"has_payment_method":true,"hard_limit_usd":%v}`, hardLimit)
			return
		}
		fmt.Fprint(w, `{"total_usage":0}`)
	}))
	t.Cleanup(server.Close)
	return server
}

func multiKeyChannelForBalance(t *testing.T, baseURL string, keys ...string) *model.Channel {
	t.Helper()
	originalDB := model.DB
	database, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, database.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
	sqlDB, err := database.DB()
	require.NoError(t, err)
	originalType := common.MainDatabaseType()
	common.SetMainDatabaseType(common.DatabaseTypeSQLite)
	model.DB = database
	t.Cleanup(func() {
		model.DB = originalDB
		common.SetMainDatabaseType(originalType)
		require.NoError(t, sqlDB.Close())
	})

	channel := &model.Channel{
		Type:    constant.ChannelTypeOpenAI,
		Name:    "multi-key",
		Key:     strings.Join(keys, "\n"),
		BaseURL: &baseURL,
		ChannelInfo: model.ChannelInfo{
			IsMultiKey:   true,
			MultiKeySize: len(keys),
		},
	}
	require.NoError(t, database.Create(channel).Error)
	return channel
}

func TestMultiKeyBalanceSumsEveryKey(t *testing.T) {
	server := billingServerForKeys(t, map[string]float64{
		"key-a": 3, "key-b": 4, "key-c": 5,
	})
	channel := multiKeyChannelForBalance(t, server.URL, "key-a", "key-b", "key-c")
	// Disabled keys still own upstream funds, and their state must survive.
	channel.ChannelInfo.MultiKeyStatusList = map[int]int{1: common.ChannelStatusManuallyDisabled}
	require.NoError(t, channel.SaveChannelInfo())

	result, err := updateChannelBalance(channel)
	require.NoError(t, err)
	assert.Equal(t, float64(12), result.Balance)
	assert.False(t, result.Partial)
	require.Len(t, result.KeyBalances, 3)
	for index, balance := range []float64{3, 4, 5} {
		assert.Equal(t, index, result.KeyBalances[index].Index)
		require.NotNil(t, result.KeyBalances[index].Balance)
		assert.Equal(t, balance, *result.KeyBalances[index].Balance)
	}

	var stored model.Channel
	require.NoError(t, model.DB.First(&stored, channel.Id).Error)
	assert.Equal(t, float64(12), stored.Balance)
	assert.Equal(t, channel.ChannelInfo.MultiKeyStatusList, stored.ChannelInfo.MultiKeyStatusList)
	monitor, err := model.GetChannelBalanceMonitor(channel.Id)
	require.NoError(t, err)
	require.NotNil(t, monitor)
	assert.Equal(t, result.Monitor, monitor)
	assert.Equal(t, result.KeyBalances, monitor.KeyBalances)
}

func TestChannelBalanceAggregationModes(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db, _ := newAuditTestDatabase(t, dialect.kind, os.Getenv(dialect.env))
			oldDB, oldKind := model.DB, common.MainDatabaseType()
			model.DB = db
			common.SetMainDatabaseType(common.DatabaseType(dialect.kind))
			t.Cleanup(func() { model.DB = oldDB; common.SetMainDatabaseType(oldKind) })
			require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
			for _, tc := range []struct {
				name     string
				mode     constant.MultiKeyMode
				balances []float64
				multi    bool
				want     float64
			}{
				{"failover duplicates", constant.MultiKeyModeFailover, []float64{100, 100, 200}, true, 300},
				{"failover identical", constant.MultiKeyModeFailover, []float64{20.66160738, 20.66160738, 20.66160738}, true, 20.66160738},
				{"polling", constant.MultiKeyModePolling, []float64{100, 100, 200}, true, 400},
				{"random", constant.MultiKeyModeRandom, []float64{100, 100, 200}, true, 400},
				{"unrounded precision", constant.MultiKeyModeFailover, []float64{1.000001, 1.000002, 1.000001}, true, 2.000003},
				{"zero and debt", constant.MultiKeyModeFailover, []float64{-5, 0, -5}, true, 0},
				{"debt does not offset", constant.MultiKeyModeFailover, []float64{-5, 10, 10}, true, 10},
				{"single debt", constant.MultiKeyModeFailover, []float64{-5}, false, -5},
			} {
				t.Run(tc.name, func(t *testing.T) {
					keys := make([]string, len(tc.balances))
					limits := make(map[string]float64)
					for i, balance := range tc.balances {
						keys[i] = fmt.Sprintf("fixture-%d", i)
						limits[keys[i]] = balance
					}
					server := billingServerForKeys(t, limits)
					channel := &model.Channel{Name: tc.name, Type: constant.ChannelTypeOpenAI, Key: strings.Join(keys, "\n"), BaseURL: &server.URL,
						ChannelInfo: model.ChannelInfo{IsMultiKey: tc.multi, MultiKeySize: len(keys), MultiKeyMode: tc.mode, MultiKeyStatusList: map[int]int{0: common.ChannelStatusManuallyDisabled}}}
					require.NoError(t, db.Create(channel).Error)
					result, err := updateChannelBalance(channel)
					require.NoError(t, err)
					assert.Equal(t, tc.want, result.Balance)
					assert.Equal(t, common.GetPointer(tc.want), result.Monitor.Balance)
					monitor, err := model.GetChannelBalanceMonitor(channel.Id)
					require.NoError(t, err)
					assert.Equal(t, result.Monitor, monitor)
					var stored model.Channel
					require.NoError(t, db.First(&stored, channel.Id).Error)
					assert.Equal(t, tc.want, stored.Balance)
					assert.Equal(t, channel.ChannelInfo, stored.ChannelInfo)
					for i, balance := range tc.balances {
						assert.Equal(t, common.GetPointer(balance), monitor.KeyBalances[i].Balance)
					}
				})
			}
			t.Run("shared DeepSeek wallets count once even across a top-up", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "primary")
				ch := &model.Channel{Name: t.Name(), Type: constant.ChannelTypeDeepSeek, Key: "fixture-a\nfixture-b\nfixture-c\nfixture-d",
					ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 4, MultiKeyMode: constant.MultiKeyModeWeightedUsage,
						DailyBalanceWeighting: &model.ChannelDailyBalanceWeighting{Enabled: true}}}
				require.NoError(t, db.Create(ch).Error)
				now := common.GetTimestamp()
				first := &model.ChannelBalanceSample{CheckedAt: now - 600, StartedAt: 1, Success: true, KeyBalances: []model.ChannelKeyBalance{
					{Index: 0, Balance: common.GetPointer(90.0)}, {Index: 1, Balance: common.GetPointer(90.0)},
					{Index: 2, Balance: common.GetPointer(90.0)}, {Index: 3, Balance: common.GetPointer(25.0)},
				}}
				require.NoError(t, model.RecordChannelBalanceSample(ch, first))
				assert.Equal(t, 295.0, first.KnownBalance, "one matching amount does not prove an account")
				weights := &model.ChannelDailyWeightResult{Status: "balance_increased", Source: model.RollingBalanceSource, AppliedSource: model.RollingBalanceSource,
					StartedAt: now - 86400, EndedAt: now - 300, CheckedAt: now - 200, BalanceConfigurationHash: first.ConfigurationHash,
					Accounts: []model.ChannelDailyAccountUsage{
						{Account: "1", Status: "ready", Currency: "CNY", KeyIdentities: []string{ch.KeyIdentity("fixture-a"), ch.KeyIdentity("fixture-c")}},
						{Account: "2", Status: "ready", Currency: "CNY", KeyIdentities: []string{ch.KeyIdentity("fixture-b")}},
						{Account: "3", Status: "ready", Currency: "CNY", KeyIdentities: []string{ch.KeyIdentity("fixture-d")}},
					}}
				ch.ChannelInfo.DailyBalanceWeights = weights
				require.NoError(t, db.Model(ch).Update("channel_info", ch.ChannelInfo).Error)
				listed := &model.Channel{Id: ch.Id, Type: ch.Type, Balance: 295, OtherInfo: `{"balance_detail":{"amount":295,"currency":"CNY"}}`}
				require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{listed}))
				assert.Equal(t, 205.0, listed.Balance)
				require.NotNil(t, listed.GetBalanceDetail())
				assert.Equal(t, common.GetPointer(205.0), listed.GetBalanceDetail().Amount, "list detail must not override the projected amount")
				second := &model.ChannelBalanceSample{CheckedAt: now, StartedAt: 2, Success: true, KeyBalances: []model.ChannelKeyBalance{
					{Index: 0, ObservedAt: now, ObservedNanos: 200, Balance: common.GetPointer(89.95)},
					{Index: 1, ObservedAt: now, Balance: common.GetPointer(89.95)},
					{Index: 2, ObservedAt: now, ObservedNanos: 100, Balance: common.GetPointer(90.0)},
					{Index: 3, ObservedAt: now, Balance: common.GetPointer(-1.0)},
				}}
				require.NoError(t, model.RecordChannelBalanceSample(ch, second))
				assert.Equal(t, 179.9, second.KnownBalance, "take the last observation of this wallet and keep the other wallet with an identical amount")
				var saved model.Channel
				require.NoError(t, db.First(&saved, ch.Id).Error)
				assert.Equal(t, 179.9, saved.Balance)
				assert.Equal(t, common.GetPointer(90.0), second.KeyBalances[2].Balance)
				partial := &model.ChannelBalanceSample{CheckedAt: now + 1, StartedAt: 3, Partial: true, KeyBalances: []model.ChannelKeyBalance{
					{Index: 0, Error: "balance_query_failed"}, {Index: 1, Balance: common.GetPointer(60.0)},
					{Index: 2, RawCurrency: "CNY", Balance: common.GetPointer(50.0)}, {Index: 3, Balance: common.GetPointer(0.0)},
				}}
				require.NoError(t, model.RecordChannelBalanceSample(ch, partial))
				monitor, err := model.GetChannelBalanceMonitor(ch.Id)
				require.NoError(t, err)
				assert.Equal(t, common.GetPointer(179.9), monitor.Balance)
				assert.Equal(t, 110.0, monitor.KnownBalance)
				assert.Equal(t, now, monitor.BalanceUpdatedTime)
				assert.Equal(t, "balance_query_failed", monitor.KeyBalances[0].Error)
				assert.Equal(t, common.GetPointer(89.95), monitor.KeyBalances[0].LastKnownBalance)
				assert.Equal(t, common.GetPointer(2), monitor.KeyBalances[0].AccountIndex)
				assert.Equal(t, common.GetPointer(2), monitor.KeyBalances[2].AccountIndex)
				history, err := model.ListChannelBalanceSamples(ch.Id, 0, 0, 10)
				require.NoError(t, err)
				require.Len(t, history, 3)
				require.NoError(t, model.PopulateChannelBalanceHistoryIdentities(ch, history))
				require.NoError(t, ch.ProjectBalanceHistory(history))
				assert.Equal(t, common.GetPointer(205.0), history[0].Balance)
				assert.Equal(t, common.GetPointer(179.9), history[2].Balance)
				assert.Equal(t, 110.0, history[2].KnownBalance)
				original, err := model.ListChannelBalanceSamples(ch.Id, 0, 0, 10)
				require.NoError(t, err)
				assert.Equal(t, common.GetPointer(295.0), original[0].Balance, "legacy samples are read-only")

				// An expired allocation window doesn't multiply an unchanged wallet.
				weights.StartedAt -= 2 * 86400
				weights.EndedAt -= 2 * 86400
				require.NoError(t, db.Model(ch).Update("channel_info", ch.ChannelInfo).Error)
				after := &model.ChannelBalanceSample{CheckedAt: now + 2, StartedAt: 4, Success: true, KeyBalances: []model.ChannelKeyBalance{
					{Index: 0, RawCurrency: "CNY", Balance: common.GetPointer(50.0)}, {Index: 1, Balance: common.GetPointer(50.0)},
					{Index: 2, RawCurrency: "CNY", Balance: common.GetPointer(50.0)}, {Index: 3, Balance: common.GetPointer(0.0)},
				}}
				require.NoError(t, model.RecordChannelBalanceSample(ch, after))
				assert.Equal(t, 100.0, after.KnownBalance)
				ch.Key = "fixture-replaced\nfixture-b\nfixture-c\nfixture-d"
				require.NoError(t, db.Model(ch).Update("key", ch.Key).Error)
				changed := &model.ChannelBalanceSample{CheckedAt: now + 3, StartedAt: 5, Success: true, KeyBalances: after.KeyBalances}
				require.NoError(t, model.RecordChannelBalanceSample(ch, changed))
				assert.Equal(t, 150.0, changed.KnownBalance, "replacement at the same position gets its own balance")
				assert.Nil(t, changed.KeyBalances[0].AccountIndex)
			})
			t.Run("old snapshots partial checks and mode edits", func(t *testing.T) {
				server := billingServerForKeys(t, map[string]float64{"a": 100, "b": 100, "c": 200})
				channel := &model.Channel{Name: t.Name(), Type: constant.ChannelTypeOpenAI, Key: "a\nb\nc", BaseURL: &server.URL,
					ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModePolling}}
				require.NoError(t, db.Create(channel).Error)
				result, err := updateChannelBalance(channel)
				require.NoError(t, err)
				require.Equal(t, 400.0, result.Balance)
				channel.ChannelInfo.MultiKeyMode = constant.MultiKeyModeFailover
				require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
				listed := &model.Channel{Id: channel.Id, Balance: 400, BalanceUpdatedTime: result.Monitor.CheckedAt}
				require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{listed}))
				assert.Equal(t, 300.0, listed.Balance, "read projection fixes legacy totals without querying the provider")
				assert.Equal(t, common.GetPointer(300.0), listed.BalanceMonitor.Balance)
				partial := &model.ChannelBalanceSample{StartedAt: time.Now().UnixNano(), CheckedAt: result.Monitor.CheckedAt + 1, Partial: true,
					KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(90.0)}, {Index: 1, Error: "balance_query_failed"}, {Index: 2, Balance: common.GetPointer(150.0)}}}
				require.NoError(t, model.RecordChannelBalanceSample(channel, partial))
				assert.Equal(t, common.GetPointer(300.0), partial.Balance)
				assert.Equal(t, 240.0, partial.KnownBalance)
				channel.ChannelInfo.MultiKeyMode = constant.MultiKeyModePolling
				require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
				monitor, err := model.GetChannelBalanceMonitor(channel.Id)
				require.NoError(t, err)
				assert.Equal(t, common.GetPointer(400.0), monitor.Balance, "do not combine the latest 90/150 with an older per-key 100")
				assert.Equal(t, result.Monitor.CheckedAt, monitor.BalanceUpdatedTime)
				failed := &model.ChannelBalanceSample{StartedAt: time.Now().UnixNano(), CheckedAt: partial.CheckedAt + 1,
					KeyBalances: []model.ChannelKeyBalance{{Index: 0, Error: "balance_query_failed"}, {Index: 1, Error: "balance_query_failed"}, {Index: 2, Error: "balance_query_failed"}}}
				require.NoError(t, model.RecordChannelBalanceSample(channel, failed))
				channel.ChannelInfo.MultiKeyMode = constant.MultiKeyModeFailover
				require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
				monitor, err = model.GetChannelBalanceMonitor(channel.Id)
				require.NoError(t, err)
				assert.Equal(t, common.GetPointer(300.0), monitor.Balance)
				assert.False(t, monitor.Success)
				history, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
				require.NoError(t, err)
				require.Len(t, history, 3)
				assert.Equal(t, 400.0, history[0].KnownBalance, "history remains evidence of the original check")
				assert.Equal(t, result.KeyBalances, history[0].KeyBalances)
				legacy := &model.Channel{Name: "legacy distinct without readings", Type: constant.ChannelTypeOpenAI, Key: "x\ny", Balance: 400, BalanceUpdatedTime: 123,
					ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyMode: constant.MultiKeyModeFailover}}
				require.NoError(t, db.Create(legacy).Error)
				require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{legacy}))
				assert.Nil(t, legacy.BalanceMonitor.Balance)
				assert.Zero(t, legacy.BalanceUpdatedTime)
				legacy.ChannelInfo.MultiKeyMode = constant.MultiKeyModePolling
				require.NoError(t, db.Model(legacy).Update("channel_info", legacy.ChannelInfo).Error)
				old := &model.ChannelBalanceSample{StartedAt: 1, CheckedAt: 123, Success: true, KnownBalance: 400}
				require.NoError(t, model.RecordChannelBalanceSample(legacy, old))
				require.NoError(t, db.Model(old).Update("key_balances_json", "").Error)
				legacy.ChannelInfo.MultiKeyMode = constant.MultiKeyModeFailover
				require.NoError(t, db.Model(legacy).Update("channel_info", legacy.ChannelInfo).Error)
				require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{legacy}))
				assert.Nil(t, legacy.BalanceMonitor.Balance)
				assert.Zero(t, legacy.BalanceMonitor.CheckedAt, "legacy aggregate without raw readings remains unknown")
				legacyHistory, err := model.ListChannelBalanceSamples(legacy.Id, 0, 0, 100)
				require.NoError(t, err)
				require.Len(t, legacyHistory, 1)
				assert.Empty(t, legacyHistory[0].KeyBalances)
				assert.Equal(t, 400.0, legacyHistory[0].KnownBalance)
			})
			t.Run("locked mode and email amounts", func(t *testing.T) {
				channel := &model.Channel{Name: t.Name(), Type: constant.ChannelTypeOpenAI, Key: "a\nb\nc",
					ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModePolling}}
				channel.SetSetting(dto.ChannelSettings{BalanceEmailEnabled: true, BalanceEmailThreshold: common.GetPointer(350.0)})
				var switchMode atomic.Bool
				switchMode.Store(true)
				failoverInfo := channel.ChannelInfo
				failoverInfo.MultiKeyMode = constant.MultiKeyModeFailover
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
					if switchMode.Swap(false) {
						if err := db.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("channel_info", failoverInfo).Error; err != nil {
							t.Error(err)
							w.WriteHeader(http.StatusInternalServerError)
							return
						}
					}
					if strings.HasSuffix(request.URL.Path, "/subscription") {
						balance := 100
						if request.Header.Get("Authorization") == "Bearer c" {
							balance = 200
						}
						fmt.Fprintf(w, `{"hard_limit_usd":%d}`, balance)
					} else {
						fmt.Fprint(w, `{"total_usage":0}`)
					}
				}))
				t.Cleanup(server.Close)
				channel.BaseURL = &server.URL
				require.NoError(t, db.Create(channel).Error)
				notice, err := queryChannelBalance(context.Background(), channel, true)
				require.NoError(t, err)
				assert.Equal(t, 300.0, notice.Balance, "mode switched after query began is resolved under the channel row lock")
				delivered, err := notice.sample.DeliverBalanceEmail(1, func(*model.Channel) error { assert.Equal(t, 300.0, notice.sample.KnownBalance); return nil })
				require.NoError(t, err)
				assert.True(t, delivered)
				notice, err = queryChannelBalance(context.Background(), channel, true)
				require.NoError(t, err)
				delivered, err = notice.sample.DeliverBalanceEmail(1, func(*model.Channel) error { t.Error("duplicate low-balance notice"); return nil })
				require.NoError(t, err)
				assert.False(t, delivered)
				require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error) // polling again
				delivered, err = notice.sample.DeliverBalanceEmail(2, func(*model.Channel) error { t.Error("mode changed before email delivery"); return nil })
				require.NoError(t, err)
				assert.False(t, delivered)
				notice, err = queryChannelBalance(context.Background(), channel, true)
				require.NoError(t, err)
				assert.Equal(t, 400.0, notice.Balance)
				assert.Nil(t, notice.sample.EmailState, "400 is above the threshold")
				require.NoError(t, db.Model(channel).Update("channel_info", failoverInfo).Error)
				notice, err = queryChannelBalance(context.Background(), channel, true)
				require.NoError(t, err)
				delivered, err = notice.sample.DeliverBalanceEmail(1, func(*model.Channel) error { assert.Equal(t, 300.0, notice.sample.KnownBalance); return nil })
				require.NoError(t, err)
				assert.True(t, delivered, "the new low-balance episode is rearmed")
			})
		})
	}
}

func TestMultiKeyBalanceDoesNotOffsetAvailableFunds(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, db.AutoMigrate(&model.ChannelBalanceSample{}))
			balances := map[string]float64{"debt-a": -680.88, "funds": 101158.01, "debt-b": -680.88, "zero": 0}
			server := billingServerForKeys(t, balances)
			for _, tc := range []struct {
				name           string
				keys           []string
				multi, partial bool
				want           float64
			}{
				{"mixed", []string{"debt-a", "funds", "debt-b"}, true, false, 101158.01},
				{"nonpositive", []string{"debt-a", "debt-b", "zero"}, true, false, 0},
				{"partial", []string{"debt-a", "funds", "revoked"}, true, true, 101158.01},
				{"negative_and_failed", []string{"debt-a", "revoked"}, true, true, 0},
				{"one_multi_key", []string{"debt-a"}, true, false, 0},
				{"single_account", []string{"debt-a"}, false, false, -680.88},
			} {
				t.Run(tc.name, func(t *testing.T) {
					channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: tc.name, Key: strings.Join(tc.keys, "\n"), BaseURL: &server.URL, Balance: 40, BalanceUpdatedTime: 100, ChannelInfo: model.ChannelInfo{IsMultiKey: tc.multi, MultiKeySize: len(tc.keys)}}
					require.NoError(t, db.Create(channel).Error)
					result, err := updateChannelBalance(channel)
					require.NoError(t, err)
					assert.Equal(t, tc.want, result.Balance)
					assert.Equal(t, tc.partial, result.Partial)
					assert.Equal(t, !tc.partial, result.Monitor.Success, "negative numbers are successful balance readings")
					for i, key := range tc.keys {
						if value, ok := balances[key]; ok {
							require.NotNil(t, result.KeyBalances[i].Balance)
							assert.Equal(t, value, *result.KeyBalances[i].Balance)
							assert.Empty(t, result.KeyBalances[i].Error)
						}
					}
					monitor, err := model.GetChannelBalanceMonitor(channel.Id)
					require.NoError(t, err)
					assert.Equal(t, result.Monitor, monitor)
					assert.Equal(t, tc.want, monitor.KnownBalance)
					stored, err := model.GetChannelById(channel.Id, false)
					require.NoError(t, err)
					wantComplete := tc.want
					if tc.partial {
						wantComplete = 40
						assert.EqualValues(t, 100, monitor.BalanceUpdatedTime)
					}
					assert.Equal(t, wantComplete, stored.Balance)
					require.NotNil(t, monitor.Balance)
					assert.Equal(t, wantComplete, *monitor.Balance)
					history, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
					require.NoError(t, err)
					require.Len(t, history, 1)
					assert.Equal(t, tc.want, history[0].KnownBalance)
					assert.Equal(t, result.KeyBalances, history[0].KeyBalances)
				})
			}
		})
	}
}

func TestAdvancedCustomNegativeBalanceIsNumeric(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, `{"object":"credit_summary","total_available":-680.88}`)
	}))
	t.Cleanup(server.Close)
	other := dto.ChannelOtherSettings{AdvancedCustom: &dto.AdvancedCustomConfig{Routes: []dto.AdvancedCustomRoute{{IncomingPath: dto.AdvancedCustomBalancePath, UpstreamPath: "/balance"}}}}
	encoded, err := common.Marshal(other)
	require.NoError(t, err)
	channel := &model.Channel{Type: constant.ChannelTypeAdvancedCustom, Key: "fixture", BaseURL: &server.URL, OtherSettings: string(encoded)}
	result, err := fetchAdvancedCustomBalance(context.Background(), channel)
	require.NoError(t, err)
	assert.Equal(t, -680.88, result.Balance)
	assert.Empty(t, result.RawResponse)
}

func TestMultiKeyBalancePartialFailurePreservesCompleteBalance(t *testing.T) {
	server := billingServerForKeys(t, map[string]float64{"key-a": 7})
	channel := multiKeyChannelForBalance(t, server.URL, "key-a", "revoked")
	channel.Balance = 20
	channel.BalanceUpdatedTime = 100
	require.NoError(t, model.DB.Save(channel).Error)

	legacy, err := model.GetChannelBalanceMonitor(channel.Id)
	require.NoError(t, err)
	require.NotNil(t, legacy)
	require.NotNil(t, legacy.Balance)
	assert.Equal(t, float64(20), *legacy.Balance)
	assert.Equal(t, int64(100), legacy.BalanceUpdatedTime)

	result, err := updateChannelBalance(channel)
	require.NoError(t, err)
	assert.Equal(t, float64(7), result.Balance)
	assert.True(t, result.Partial)
	require.Len(t, result.KeyBalances, 2)
	require.NotNil(t, result.KeyBalances[0].Balance)
	assert.Equal(t, float64(7), *result.KeyBalances[0].Balance)
	assert.Nil(t, result.KeyBalances[1].Balance)
	assert.Equal(t, "balance_query_failed", result.KeyBalances[1].Error)

	var stored model.Channel
	require.NoError(t, model.DB.First(&stored, channel.Id).Error)
	assert.Equal(t, float64(20), stored.Balance)
	assert.Equal(t, int64(100), stored.BalanceUpdatedTime)
	monitor, err := model.GetChannelBalanceMonitor(channel.Id)
	require.NoError(t, err)
	require.NotNil(t, monitor.Balance)
	assert.Equal(t, float64(20), *monitor.Balance)
	assert.Equal(t, float64(7), monitor.KnownBalance)
	assert.True(t, monitor.Partial)
	assert.False(t, monitor.Success)
}

func TestMultiKeyBalanceAllFailuresRemainObservable(t *testing.T) {
	server := billingServerForKeys(t, map[string]float64{})
	channel := multiKeyChannelForBalance(t, server.URL, "revoked-a", "revoked-b")
	channel.Balance = 9
	channel.BalanceUpdatedTime = 100
	require.NoError(t, model.DB.Save(channel).Error)

	result, err := updateChannelBalance(channel)
	require.Error(t, err)
	require.NotNil(t, result.Monitor)
	assert.False(t, result.Monitor.Success)
	assert.False(t, result.Monitor.Partial)
	assert.Equal(t, int64(100), result.Monitor.BalanceUpdatedTime)

	var stored model.Channel
	require.NoError(t, model.DB.First(&stored, channel.Id).Error)
	assert.Equal(t, float64(9), stored.Balance)
	assert.Equal(t, int64(100), stored.BalanceUpdatedTime)
	samples, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
	require.NoError(t, err)
	require.Len(t, samples, 1)
	assert.False(t, samples[0].Success)
	require.Len(t, samples[0].KeyBalances, 2)
	assert.Nil(t, samples[0].KeyBalances[0].Balance)
	assert.Nil(t, samples[0].KeyBalances[1].Balance)
	encoded, err := common.Marshal(samples)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "revoked-a")
	assert.NotContains(t, string(encoded), "revoked-b")
	assert.NotContains(t, string(encoded), "ConfigurationHash")
}

func TestMultiKeyBalanceFirstPartialResultHasNoCompleteTotal(t *testing.T) {
	server := billingServerForKeys(t, map[string]float64{"key-a": 7})
	channel := multiKeyChannelForBalance(t, server.URL, "key-a", "revoked")
	result, err := updateChannelBalance(channel)
	require.NoError(t, err)
	require.NotNil(t, result.Monitor)
	assert.Nil(t, result.Monitor.Balance)
	assert.Zero(t, result.Monitor.BalanceUpdatedTime)
	assert.Equal(t, float64(7), result.Monitor.KnownBalance)
	assert.True(t, result.Monitor.Partial)
}

func TestBalanceErrorsDoNotExposeUpstreamCredentials(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Simulate a gateway echoing credentials inside a non-numeric value.
		fmt.Fprintf(w, `{"hard_limit_usd":%q}`, r.Header.Get("Authorization"))
	}))
	t.Cleanup(server.Close)
	channel := multiKeyChannelForBalance(t, server.URL, "secret-billing-key-a", "secret-billing-key-b")
	result, err := updateChannelBalance(channel)
	require.Error(t, err)
	encoded, marshalErr := common.Marshal(result.Monitor)
	require.NoError(t, marshalErr)
	assert.NotContains(t, string(encoded), "secret-billing-key")
	assert.NotContains(t, err.Error(), "secret-billing-key")
	assert.NotContains(t, string(encoded), "Bearer")
	assert.Contains(t, string(encoded), "balance_query_failed")
}

func TestMultiKeyBalanceInvalidatesReorderedAndReplacedKeys(t *testing.T) {
	server := billingServerForKeys(t, map[string]float64{"key-a": 3, "key-b": 4})
	channel := multiKeyChannelForBalance(t, server.URL, "key-a", "key-b")
	_, err := updateChannelBalance(channel)
	require.NoError(t, err)

	// Background model discovery and relay-only settings do not change which
	// upstream accounts produced the balances.
	require.NoError(t, model.DB.Model(channel).Updates(map[string]any{
		"settings": `{"upstream_model_update_last_check_time":1234}`,
		"setting":  `{"system_prompt":"Updated prompt"}`,
	}).Error)
	unchanged, err := model.GetChannelBalanceMonitor(channel.Id)
	require.NoError(t, err)
	assert.False(t, unchanged.ConfigurationChanged)
	require.NotNil(t, unchanged.Balance)
	assert.Equal(t, float64(7), *unchanged.Balance)

	for _, keys := range []string{"key-b\nkey-a", "new-key\nkey-b"} {
		require.NoError(t, model.DB.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("key", keys).Error)
		monitor, err := model.GetChannelBalanceMonitor(channel.Id)
		require.NoError(t, err)
		require.NotNil(t, monitor)
		assert.True(t, monitor.ConfigurationChanged)
		assert.Nil(t, monitor.Balance)
		assert.Empty(t, monitor.KeyBalances)
		_, err = updateChannelBalance(channel) // old in-flight configuration
		require.ErrorIs(t, err, model.ErrChannelBalanceConfigurationChanged)
	}
	samples, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
	require.NoError(t, err)
	assert.Len(t, samples, 1)
}

func TestChannelBalanceKeyAccounts(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, db.AutoMigrate(&model.ChannelBalanceSample{}))
			server := billingServerForKeys(t, map[string]float64{"private-account-a": 3, "private-account-b": 4, "private-account-c": 5})
			channel := &model.Channel{
				Type: constant.ChannelTypeOpenAI, Name: "key accounts", Group: "discount,max",
				Key: "private-account-a\nprivate-account-b\nprivate-account-c", BaseURL: &server.URL,
				ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3},
			}
			require.NoError(t, db.Create(channel).Error)
			a, b, c := channel.KeyIdentity("private-account-a"), channel.KeyIdentity("private-account-b"), channel.KeyIdentity("private-account-c")
			channel.ChannelInfo.KeyOrder = []string{c, b, a}
			channel.ChannelInfo.KeyGroups = map[string][]string{a: {"discount"}, c: {"removed-group"}}
			channel.ChannelInfo.MultiKeyStatusList = map[int]int{2: common.ChannelStatusManuallyDisabled}
			require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
			expected := []model.ChannelKeyAccount{
				{Index: 2, Groups: []string{}, Status: common.ChannelStatusManuallyDisabled},
				{Index: 1, Groups: []string{"discount", "max"}, Status: common.ChannelStatusEnabled},
				{Index: 0, Groups: []string{"discount"}, Status: common.ChannelStatusEnabled},
			}
			// List responses omit keys; the batched private read still supplies
			// current accounts without turning a missing sample into a failure.
			listed := &model.Channel{Id: channel.Id}
			require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{listed}))
			require.NotNil(t, listed.BalanceMonitor)
			assert.Equal(t, expected, listed.BalanceMonitor.KeyAccounts)
			assert.Zero(t, listed.BalanceMonitor.CheckedAt)
			assert.Empty(t, listed.BalanceMonitor.KeyBalances)
			assert.Nil(t, listed.BalanceMonitor.Balance)
			assert.False(t, listed.BalanceMonitor.ConfigurationChanged)
			assert.False(t, listed.BalanceMonitor.Partial)

			result, err := updateChannelBalance(channel)
			require.NoError(t, err)
			assert.Equal(t, expected, result.Monitor.KeyAccounts)
			require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{listed}))
			assert.Equal(t, result.Monitor, listed.BalanceMonitor)

			// Reordering, status, and group edits change display metadata while
			// retaining readings for the same physical account indexes.
			channel.Group = "max,new-group"
			channel.ChannelInfo.KeyOrder = []string{a, c, b}
			channel.ChannelInfo.KeyGroups[a] = []string{"max", "removed-group"}
			channel.ChannelInfo.MultiKeyStatusList = map[int]int{1: common.ChannelStatusAutoDisabled}
			require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
			require.NoError(t, db.Model(channel).Update("group", channel.Group).Error)
			expected = []model.ChannelKeyAccount{
				{Index: 0, Groups: []string{"max"}, Status: common.ChannelStatusEnabled},
				{Index: 2, Groups: []string{}, Status: common.ChannelStatusEnabled},
				{Index: 1, Groups: []string{"max", "new-group"}, Status: common.ChannelStatusAutoDisabled},
			}
			require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{listed}))
			assert.Equal(t, expected, listed.BalanceMonitor.KeyAccounts)
			assert.Equal(t, result.KeyBalances, listed.BalanceMonitor.KeyBalances)
			assert.False(t, listed.BalanceMonitor.ConfigurationChanged)
			encoded, err := common.Marshal(listed.BalanceMonitor)
			require.NoError(t, err)
			for _, secret := range []string{"private-account-a", "private-account-b", "private-account-c", a, b, c, "key_identity", "key_preview", "upstream_cost_ratio"} {
				assert.NotContains(t, string(encoded), secret)
			}

			require.NoError(t, db.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("key", "replacement-account\nprivate-account-b\nprivate-account-c").Error)
			expected = []model.ChannelKeyAccount{
				{Index: 2, Groups: []string{}, Status: common.ChannelStatusEnabled},
				{Index: 1, Groups: []string{"max", "new-group"}, Status: common.ChannelStatusAutoDisabled},
				{Index: 0, Groups: []string{"max", "new-group"}, Status: common.ChannelStatusEnabled},
			}
			for _, snapshot := range []*model.Channel{listed, channel} {
				require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{snapshot}))
				assert.Equal(t, expected, snapshot.BalanceMonitor.KeyAccounts)
				assert.True(t, snapshot.BalanceMonitor.ConfigurationChanged)
				assert.Empty(t, snapshot.BalanceMonitor.KeyBalances)
				assert.Nil(t, snapshot.BalanceMonitor.Balance)
			}
			history, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 10)
			require.NoError(t, err)
			require.Len(t, history, 1)
			assert.Equal(t, result.KeyBalances, history[0].KeyBalances)
			require.NoError(t, db.Delete(&model.Channel{}, channel.Id).Error)
			require.NoError(t, model.PopulateChannelBalanceMonitors([]*model.Channel{listed}))
			assert.Equal(t, []model.ChannelKeyAccount{}, listed.BalanceMonitor.KeyAccounts, "a channel deleted during a list read must still return an array")
		})
	}
}

func TestChannelBalanceHistoryAndNewerCheckProtection(t *testing.T) {
	channel := multiKeyChannelForBalance(t, "https://example.invalid", "key-a")
	channel.UsedQuota = 1234
	require.NoError(t, model.DB.Save(channel).Error)
	first := &model.ChannelBalanceSample{StartedAt: 10, CheckedAt: 100, Success: true, KnownBalance: 12, KeyBalances: []model.ChannelKeyBalance{}}
	require.NoError(t, model.RecordChannelBalanceSample(channel, first))
	second := &model.ChannelBalanceSample{StartedAt: 20, CheckedAt: 200, Partial: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Error: "balance_query_failed"}}}
	require.NoError(t, model.RecordChannelBalanceSample(channel, second))
	stale := &model.ChannelBalanceSample{StartedAt: 15, CheckedAt: 250, Success: true, KnownBalance: 99}
	require.Error(t, model.RecordChannelBalanceSample(channel, stale))
	samples, err := model.ListChannelBalanceSamples(channel.Id, 0, 200, 100)
	require.NoError(t, err)
	require.Len(t, samples, 2)
	assert.Equal(t, int64(100), samples[0].CheckedAt)
	assert.Equal(t, int64(200), samples[1].CheckedAt)
	assert.Equal(t, int64(1234), samples[1].UsedQuota)
	require.NotNil(t, samples[1].Balance)
	assert.Equal(t, float64(12), *samples[1].Balance)
	assert.Equal(t, int64(100), samples[1].BalanceUpdatedTime)
	samples, err = model.ListChannelBalanceSamples(channel.Id, 150, 300, 1)
	require.NoError(t, err)
	require.Len(t, samples, 1)
	assert.Equal(t, int64(200), samples[0].CheckedAt)
}

func TestBalanceSweepMonitorsDisabledChannelsWithoutChangingStatus(t *testing.T) {
	server := billingServerForKeys(t, map[string]float64{"key-a": 0})
	channel := multiKeyChannelForBalance(t, server.URL, "key-a")
	channel.Status = common.ChannelStatusManuallyDisabled
	channel.ChannelInfo.MultiKeyStatusList = map[int]int{0: common.ChannelStatusManuallyDisabled}
	require.NoError(t, model.DB.Save(channel).Error)
	summary, err := updateAllChannelsBalance(context.Background(), nil)
	require.NoError(t, err)
	assert.Equal(t, channelBalanceSummary{Total: 1, Succeeded: 1}, summary)
	var stored model.Channel
	require.NoError(t, model.DB.First(&stored, channel.Id).Error)
	assert.Equal(t, common.ChannelStatusManuallyDisabled, stored.Status)
	assert.Equal(t, channel.ChannelInfo.MultiKeyStatusList, stored.ChannelInfo.MultiKeyStatusList)
	assert.Zero(t, stored.Balance)
}

func TestBalanceSweepCancellationDoesNotWriteFailure(t *testing.T) {
	channel := multiKeyChannelForBalance(t, "https://example.invalid", "key-a")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := updateChannelBalanceWithContext(ctx, channel)
	require.ErrorIs(t, err, context.Canceled)
	samples, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
	require.NoError(t, err)
	assert.Empty(t, samples)
}

func TestChannelBalanceQuerySwitch(t *testing.T) {
	previousInterval := common.RequestInterval
	common.RequestInterval = 0
	t.Cleanup(func() { common.RequestInterval = previousInterval })
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			database := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, database.AutoMigrate(&model.ChannelBalanceSample{}))
			var requests, disableAt atomic.Int64
			var channelID int
			var disabledSetting string
			disableResults := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == disableAt.Load() {
					// Close the switch after a query has started but before its
					// response is available to the balance collector.
					disableResults <- database.Model(&model.Channel{}).Where("id = ?", channelID).Update("setting", disabledSetting).Error
				}
				if strings.HasSuffix(r.URL.Path, "/subscription") {
					fmt.Fprint(w, `{"has_payment_method":true,"hard_limit_usd":5}`)
					return
				}
				fmt.Fprint(w, `{"total_usage":0}`)
			}))
			t.Cleanup(server.Close)
			channel := &model.Channel{
				Type: constant.ChannelTypeOpenAI, Name: "balance query switch", Key: "key-a\nkey-b", BaseURL: &server.URL,
				Status: common.ChannelStatusManuallyDisabled, Balance: 17, BalanceUpdatedTime: 100, UsedQuota: 1234,
				ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyPollingIndex: 1, MultiKeyStatusList: map[int]int{1: common.ChannelStatusManuallyDisabled}},
			}
			setting := dto.ChannelSettings{SystemPrompt: "preserve prompt", HTTPProtocol: "http1", BalanceQueryType: "openai", BatchEnabled: true}
			channel.SetSetting(setting)
			require.NoError(t, channel.ValidateSettings())
			require.NoError(t, database.Create(channel).Error)
			channelID = channel.Id
			staleEnabled := *channel

			result, err := updateChannelBalance(channel)
			require.NoError(t, err, "old configurations without the flag allow balance queries")
			assert.Equal(t, int64(4), requests.Load())
			assert.Equal(t, float64(10), result.Balance)
			beforeMonitor := result.Monitor
			var before model.Channel
			require.NoError(t, database.First(&before, channel.Id).Error)
			beforeSamples, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
			require.NoError(t, err)
			require.Len(t, beforeSamples, 1)

			setting.BalanceQueryDisabled = true
			channel.SetSetting(setting)
			disabledSetting = *channel.Setting
			require.NoError(t, channel.ValidateSettings())
			require.NoError(t, database.Model(channel).Update("setting", disabledSetting).Error)
			staleDisabled := *channel
			engine := gin.New()
			engine.GET("/balance/:id", UpdateChannelBalance)
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/balance/%d", channel.Id), nil))
			var response struct {
				Success bool   `json:"success"`
				Message string `json:"message"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			assert.Equal(t, http.StatusOK, recorder.Code)
			assert.False(t, response.Success)
			assert.Equal(t, model.ErrChannelBalanceQueryDisabled.Error(), response.Message)
			_, err = updateChannelBalance(&staleEnabled)
			require.ErrorIs(t, err, model.ErrChannelBalanceQueryDisabled)
			summary, err := updateAllChannelsBalance(context.Background(), nil)
			require.NoError(t, err)
			assert.Equal(t, channelBalanceSummary{Total: 1, Skipped: 1}, summary)
			require.ErrorIs(t, model.RecordChannelBalanceSample(&staleEnabled, &model.ChannelBalanceSample{
				StartedAt: time.Now().UnixNano(), CheckedAt: common.GetTimestamp(), Success: true, KnownBalance: 99,
			}), model.ErrChannelBalanceQueryDisabled)
			assert.Equal(t, int64(4), requests.Load(), "disabled manual and batch calls must issue no upstream requests")
			afterMonitor, err := model.GetChannelBalanceMonitor(channel.Id)
			require.NoError(t, err)
			assert.Equal(t, beforeMonitor, afterMonitor, "the switch must not invalidate the prior balance or refresh its timestamp")
			afterSamples, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
			require.NoError(t, err)
			assert.Equal(t, beforeSamples, afterSamples, "skipped queries must not add failure records")
			var stored model.Channel
			require.NoError(t, database.First(&stored, channel.Id).Error)
			before.Setting = stored.Setting
			assert.Equal(t, before, stored, "changing the switch must preserve keys, routing state, polling state and historical usage")
			var restoredSetting dto.ChannelSettings
			require.NoError(t, common.UnmarshalJsonStr(*stored.Setting, &restoredSetting))
			assert.Equal(t, setting, restoredSetting, "the flag round-trip must preserve other channel settings")

			setting.BalanceQueryDisabled = false
			channel.SetSetting(setting)
			require.NoError(t, database.Model(channel).Update("setting", *channel.Setting).Error)
			result, err = updateChannelBalance(&staleDisabled)
			require.NoError(t, err, "reopening takes effect even when the caller holds a disabled snapshot")
			assert.Equal(t, int64(8), requests.Load())
			assert.Equal(t, float64(10), result.Balance)

			first := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: "first in sweep", Key: "key-c", BaseURL: &server.URL, Priority: common.GetPointer(int64(10))}
			require.NoError(t, database.Create(first).Error)
			summary, err = updateAllChannelsBalance(context.Background(), func(processed, total int) {
				if processed == 1 {
					require.NoError(t, database.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("setting", disabledSetting).Error)
				}
			})
			require.NoError(t, err)
			assert.Equal(t, channelBalanceSummary{Total: 2, Succeeded: 1, Skipped: 1}, summary)
			assert.Equal(t, int64(10), requests.Load(), "a sweep must recheck a queued channel after fetching its old snapshot")

			for _, keyNumber := range []int64{1, 2} {
				require.NoError(t, database.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("setting", *channel.Setting).Error)
				beforeSamples, err = model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
				require.NoError(t, err)
				beforeMonitor, err = model.GetChannelBalanceMonitor(channel.Id)
				require.NoError(t, err)
				beforeRequests := requests.Load()
				disableAt.Store(beforeRequests + keyNumber*2)
				_, err = updateChannelBalance(channel)
				require.ErrorIs(t, err, model.ErrChannelBalanceQueryDisabled)
				require.NoError(t, <-disableResults)
				assert.Equal(t, beforeRequests+keyNumber*2, requests.Load(), "closing during a check must stop any remaining keys")
				afterSamples, err = model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
				require.NoError(t, err)
				assert.Equal(t, beforeSamples, afterSamples, "an in-flight response must not persist after the switch closes")
				afterMonitor, err = model.GetChannelBalanceMonitor(channel.Id)
				require.NoError(t, err)
				assert.Equal(t, beforeMonitor, afterMonitor)
			}
		})
	}
}

func TestBalanceScheduleIntervalValidation(t *testing.T) {
	t.Setenv("CHANNEL_UPDATE_FREQUENCY", "")
	setting := operation_setting.GetMonitorSetting()
	original := *setting
	t.Cleanup(func() { *setting = original })
	setting.AutoUpdateBalanceEnabled = true
	setting.AutoUpdateBalanceMinutes = 15
	assert.True(t, (channelBalanceHandler{}).Enabled())
	assert.Equal(t, 15*time.Minute, (channelBalanceHandler{}).Interval())
	for _, value := range []string{"0", "-1", "NaN", "+Inf", "10081"} {
		require.Error(t, operation_setting.ValidateAutoUpdateBalanceMinutes(value))
	}
	require.NoError(t, operation_setting.ValidateAutoUpdateBalanceMinutes("1"))
	require.NoError(t, operation_setting.ValidateAutoUpdateBalanceMinutes("60"))
	t.Setenv("CHANNEL_UPDATE_FREQUENCY", "90")
	assert.Equal(t, 90*time.Minute, (channelBalanceHandler{}).Interval())
}

// The existing Channel schema is unchanged: BalanceMonitor is gorm:"-".
// Upgrades start with that released schema and populated channel state; fresh
// installs create both tables together. Both paths migrate twice with data.
// The preceding release had the same observation columns/indexes but no mail state.
type preEmailBalanceSample struct {
	ID                 int64  `gorm:"primaryKey"`
	ChannelID          int    `gorm:"index:idx_channel_balance_time,priority:1"`
	CheckedAt          int64  `gorm:"type:bigint;index:idx_channel_balance_time,priority:2"`
	StartedAt          int64  `gorm:"type:bigint"`
	ConfigurationHash  string `gorm:"type:varchar(64)"`
	Balance            *float64
	BalanceUpdatedTime int64 `gorm:"type:bigint"`
	KnownBalance       float64
	Partial            bool
	Success            bool
	UsedQuota          int64
	KeyBalancesJSON    string `gorm:"type:text"`
}

func (preEmailBalanceSample) TableName() string { return "channel_balance_samples" }

func TestChannelBalanceEmailNotifications(t *testing.T) {
	require.NoError(t, i18n.Init())
	limits := map[string]float64{"a": 7, "b": -3}
	server := billingServerForKeys(t, limits)
	channel := multiKeyChannelForBalance(t, server.URL, "a", "b")
	channel.Name = "A <key>"
	require.NoError(t, model.DB.Save(channel).Error)
	require.NoError(t, model.DB.AutoMigrate(&model.User{}, &model.Ability{}))
	on := true
	for _, user := range []struct {
		name       string
		role       int
		subscribed *bool
		address    string
	}{
		{"root", common.RoleRootUser, nil, ""},
		{"admin", common.RoleAdminUser, &on, "notice@example.com"},
		{"not-watching", common.RoleAdminUser, nil, ""},
		{"normal", common.RoleCommonUser, &on, ""},
	} {
		setting, err := common.Marshal(dto.UserSetting{NotifyType: dto.NotifyTypeWebhook, ChannelNotifyEnabled: user.subscribed, NotificationEmail: user.address, Language: "en"})
		require.NoError(t, err)
		require.NoError(t, model.DB.Create(&model.User{Username: user.name, Role: user.role, Status: common.UserStatusEnabled, Email: user.name + "@example.com", AffCode: user.name, Setting: string(setting)}).Error)
	}
	configureEmailDelivery(t, map[string]string{"EmailProvider": "resend", "ResendApiKey": "test-key", "ResendFrom": "sender@example.com"})
	recipients := map[string]int{}
	failRoot := true
	original := http.DefaultTransport
	http.DefaultTransport = emailHTTPTransport(func(request *http.Request) (*http.Response, error) {
		if request.URL.Host != "api.resend.com" {
			return original.RoundTrip(request)
		}
		var body struct {
			To   []string
			HTML string
		}
		require.NoError(t, common.DecodeJson(request.Body, &body))
		require.Len(t, body.To, 1)
		to := body.To[0]
		recipients[to]++
		assert.Contains(t, body.HTML, "A &lt;key&gt;")
		assert.Contains(t, body.HTML, "7 USD")
		status := 200
		if failRoot && to == "root@example.com" {
			status = 503
		}
		return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(`{"id":"example"}`))}, nil
	})
	run := func(task string, wantSent, wantFailure int) channelBalanceSummary {
		t.Helper()
		result, err := refreshChannelBalances(context.Background(), nil, task != "")
		require.NoError(t, err)
		assert.Equal(t, wantSent, result.EmailsSent)
		assert.Equal(t, wantFailure, result.EmailFailedChannels)
		return result
	}
	save := func(enabled bool, threshold *float64) {
		t.Helper()
		channel.Setting = nil
		channel.SetSetting(dto.ChannelSettings{BalanceEmailEnabled: enabled, BalanceEmailThreshold: threshold})
		require.NoError(t, channel.Update())
	}
	run("opted-out", 0, 0)
	save(true, common.GetPointer(8.0))
	run("", 0, 0) // Manual batch does not alert.
	partial := limits["b"]
	delete(limits, "b")
	assert.Equal(t, 1, run("partial", 0, 0).Partial)
	limits["b"] = partial
	run("low", 1, 1)
	failRoot = false
	run("retry", 1, 0)
	// A previous release stored a task ID alongside the same low-balance episode.
	var stored model.ChannelBalanceSample
	require.NoError(t, model.DB.Where("channel_id = ?", channel.Id).Last(&stored).Error)
	stateJSON, err := common.Marshal(stored.EmailState)
	require.NoError(t, err)
	var legacy map[string]json.RawMessage
	require.NoError(t, common.Unmarshal(stateJSON, &legacy))
	legacy["task"] = json.RawMessage(`"old-run"`)
	stateJSON, err = common.Marshal(legacy)
	require.NoError(t, err)
	require.NoError(t, model.DB.Table("channel_balance_samples").Where("id = ?", stored.ID).UpdateColumn("email_state", string(stateJSON)).Error)
	run("still-low", 0, 0)
	assert.Equal(t, map[string]int{"root@example.com": 2, "notice@example.com": 1}, recipients)
	// An older release notified exactly at eight, then retained that reading
	// through a partial check. The first new reading of seven must alert again.
	var last model.ChannelBalanceSample
	require.NoError(t, model.DB.Where("channel_id = ?", channel.Id).Last(&last).Error)
	require.NoError(t, model.DB.Model(&last).Updates(map[string]any{"success": false, "partial": true, "known_balance": 0, "balance": 8.0}).Error)
	run("old-equality-followed-by-partial", 2, 0)
	save(false, common.GetPointer(8.0))
	save(true, common.GetPointer(8.0))
	run("re-enabled", 2, 0)
	limits["a"] = 8
	run("at-threshold", 0, 0) // Exactly the threshold recovers.
	limits["a"] = 7
	run("low-again", 2, 0)
	limits["a"] = 8
	run("", 0, 0) // Manual recovery also re-arms the alert.
	limits["a"] = 7
	run("low-after-manual-recovery", 2, 0)
	save(true, nil) // Simulate a channel stored by the release that allowed this.
	assert.Error(t, channel.ValidateSettings())
	assert.Equal(t, 1, run("legacy-nil-threshold", 0, 0).Succeeded)
	save(false, nil)
	require.NoError(t, channel.ValidateSettings())
	save(true, common.GetPointer(0.0))
	require.NoError(t, channel.ValidateSettings())
	limits["a"] = -10
	run("zero-at-zero-threshold", 0, 0) // Separate accounts cannot subtract from the available multi-key total.
	limits["a"], limits["b"] = 0.1, 0.2
	save(true, common.GetPointer(0.3))
	run("decimal-boundary", 0, 0)
}

func TestLegacyChannelBalanceEmailInheritedSettings(t *testing.T) {
	db := setupModelListControllerTestDB(t)
	require.NoError(t, db.AutoMigrate(&model.AuditLog{}, &model.Log{}))
	source := newAdvancedCustomModelListChannel("http://127.0.0.1:1", "key", "/saved/models", nil)
	source.Name, source.Models, source.Group = "legacy notifications", "old-model", "default"
	const original = `{"balance_email_enabled":true,"balance_email_threshold":null,"system_prompt":"kept","future":{"number":9007199254740993}}`
	source.Setting = common.GetPointer(original)
	require.NoError(t, db.Create(source).Error)
	proxy := "http://127.0.0.1:9999"
	preview, err := buildAdvancedCustomModelPreviewChannel(fetchModelsRequest{ChannelID: source.Id, Proxy: &proxy})
	require.NoError(t, err)
	assert.False(t, preview.GetSetting().BalanceEmailEnabled)
	assert.Equal(t, proxy, preview.GetSetting().Proxy)
	assert.Contains(t, *preview.Setting, `"future":{"number":9007199254740993}`)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Params = gin.Params{{Key: "id", Value: fmt.Sprint(source.Id)}}
	ctx.Request = httptest.NewRequest(http.MethodPost, "/api/channel/copy", nil)
	CopyChannel(ctx)
	var copied struct {
		Success bool
		Message string
		Data    struct{ ID int }
	}
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &copied))
	require.True(t, copied.Success, copied.Message)
	var clone model.Channel
	require.NoError(t, db.First(&clone, copied.Data.ID).Error)
	assert.False(t, clone.GetSetting().BalanceEmailEnabled)
	assert.Equal(t, "kept", clone.GetSetting().SystemPrompt)
	assert.Contains(t, *clone.Setting, `"future":{"number":9007199254740993}`)
	recorder = httptest.NewRecorder()
	ctx, _ = gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodPut, "/api/channel/", strings.NewReader(fmt.Sprintf(`{"id":%d,"name":"renamed"}`, source.Id)))
	UpdateChannel(ctx)
	var edited struct {
		Success bool
		Message string
	}
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &edited))
	require.True(t, edited.Success, edited.Message)
	var unchanged model.Channel
	require.NoError(t, db.First(&unchanged, source.Id).Error)
	assert.Equal(t, original, *unchanged.Setting)
	assert.Equal(t, "renamed", unchanged.Name)
}

func TestChannelBalanceDatabaseMatrix(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		for _, upgrade := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/upgrade=%t", dialect.kind, upgrade), func(t *testing.T) {
				if dialect.env != "" && os.Getenv(dialect.env) == "" {
					t.Skip("set " + dialect.env + " to run this database")
				}
				database, _ := newAuditTestDatabase(t, dialect.kind, os.Getenv(dialect.env))
				originalDB, originalKind := model.DB, common.MainDatabaseType()
				model.DB = database
				common.SetMainDatabaseType(common.DatabaseType(dialect.kind))
				t.Cleanup(func() {
					model.DB = originalDB
					common.SetMainDatabaseType(originalKind)
				})
				versionQuery := "SELECT version()"
				if dialect.kind == "sqlite" {
					versionQuery = "SELECT sqlite_version()"
				}
				var version string
				require.NoError(t, database.Raw(versionQuery).Scan(&version).Error)
				t.Logf("database version: %s", version)
				server := billingServerForKeys(t, map[string]float64{"key-a": 5, "key-b": 8})
				channel := &model.Channel{
					Type: constant.ChannelTypeOpenAI, Name: "balance migration fixture",
					Key: "key-a\nkey-b", BaseURL: &server.URL,
					Balance: 42, BalanceUpdatedTime: 100, UsedQuota: 9876,
					Status:      common.ChannelStatusManuallyDisabled,
					ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyStatusList: map[int]int{1: common.ChannelStatusManuallyDisabled}},
				}
				if upgrade {
					require.NoError(t, database.AutoMigrate(&model.Channel{}))
					require.False(t, database.Migrator().HasTable(&model.ChannelBalanceSample{}))
					require.NoError(t, database.AutoMigrate(&preEmailBalanceSample{}))
					require.NoError(t, database.Create(&preEmailBalanceSample{ChannelID: 9999, StartedAt: 90, CheckedAt: 99, KnownBalance: 4.5, Balance: common.GetPointer(4.5), BalanceUpdatedTime: 99, Success: true, KeyBalancesJSON: `[{"index":0,"balance":4.5}]`}).Error)
					require.False(t, database.Migrator().HasColumn(&model.ChannelBalanceSample{}, "EmailState"))
					require.NoError(t, database.Create(channel).Error)
				}
				for pass := 0; pass < 2; pass++ {
					require.NoError(t, database.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
				}
				if !upgrade {
					require.NoError(t, database.Create(channel).Error)
				}
				require.True(t, database.Migrator().HasColumn(&model.ChannelBalanceSample{}, "EmailState"))
				if upgrade {
					var old model.ChannelBalanceSample
					require.NoError(t, database.Where("channel_id = ?", 9999).First(&old).Error)
					require.NotNil(t, old.Balance)
					assert.Equal(t, 4.5, *old.Balance)
					assert.Nil(t, old.EmailState)
					assert.Equal(t, `[{"index":0,"balance":4.5}]`, old.KeyBalancesJSON)
				}
				var persisted model.Channel
				require.NoError(t, database.First(&persisted, channel.Id).Error)
				assert.Equal(t, channel.Key, persisted.Key)
				assert.Equal(t, channel.UsedQuota, persisted.UsedQuota)
				assert.Equal(t, channel.Balance, persisted.Balance)
				assert.Equal(t, channel.ChannelInfo, persisted.ChannelInfo)
				require.True(t, database.Migrator().HasIndex(&model.ChannelBalanceSample{}, "idx_channel_balance_time"))
				result, err := updateChannelBalance(channel)
				require.NoError(t, err)
				assert.Equal(t, float64(13), result.Balance)
				require.NoError(t, database.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
				require.NoError(t, database.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
				monitor, err := model.GetChannelBalanceMonitor(channel.Id)
				require.NoError(t, err)
				require.NotNil(t, monitor)
				require.NotNil(t, monitor.Balance)
				assert.Equal(t, float64(13), *monitor.Balance)
				assert.True(t, monitor.Success)
				assert.False(t, monitor.Partial)
				channel.SetSetting(dto.ChannelSettings{BalanceEmailEnabled: true, BalanceEmailThreshold: common.GetPointer(14.0)})
				require.NoError(t, database.Model(channel).Update("setting", channel.Setting).Error)
				notice, err := queryChannelBalance(context.Background(), channel, true)
				require.NoError(t, err)
				delivered, err := notice.sample.DeliverBalanceEmail(2, func(*model.Channel) error { return fmt.Errorf("mail failed") })
				assert.Error(t, err)
				assert.False(t, delivered)
				delivered, err = notice.sample.DeliverBalanceEmail(2, func(*model.Channel) error { return nil })
				require.NoError(t, err)
				assert.True(t, delivered)
				delivered, err = notice.sample.DeliverBalanceEmail(2, func(*model.Channel) error { t.Fatal("duplicate delivery"); return nil })
				require.NoError(t, err)
				assert.False(t, delivered)
				assert.Equal(t, result.KeyBalances, monitor.KeyBalances)

				failed := &model.ChannelBalanceSample{StartedAt: time.Now().UnixNano(), CheckedAt: result.Monitor.CheckedAt + 1, Partial: true, KnownBalance: 5,
					KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(float64(5))}, {Index: 1, Error: "balance_query_failed"}}}
				require.NoError(t, model.RecordChannelBalanceSample(channel, failed))
				samples, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
				require.NoError(t, err)
				require.Len(t, samples, 3)
				assert.Equal(t, channel.UsedQuota, samples[2].UsedQuota)
				assert.Equal(t, notice.Monitor.BalanceUpdatedTime, samples[2].BalanceUpdatedTime)
				require.NotNil(t, samples[2].Balance)
				assert.Equal(t, float64(13), *samples[2].Balance)
				require.NoError(t, database.First(&persisted, channel.Id).Error)
				assert.Equal(t, common.ChannelStatusManuallyDisabled, persisted.Status)
				assert.Equal(t, channel.ChannelInfo, persisted.ChannelInfo)
				require.NoError(t, database.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("key", "key-b\nkey-a").Error)
				monitor, err = model.GetChannelBalanceMonitor(channel.Id)
				require.NoError(t, err)
				assert.True(t, monitor.ConfigurationChanged)
				assert.Nil(t, monitor.Balance)
				require.ErrorIs(t, model.RecordChannelBalanceSample(channel, &model.ChannelBalanceSample{StartedAt: time.Now().UnixNano()}), model.ErrChannelBalanceConfigurationChanged)
			})
		}
	}
}

func TestChannelDailyBalanceBoundaryDatabaseMatrix(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "primary")
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			database := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, database.AutoMigrate(&model.ChannelBalanceSample{}, &model.SystemTask{}, &model.SystemTaskLock{}))
			channel := &model.Channel{Type: constant.ChannelTypeDeepSeek, Name: "midnight balance fixture", Key: "fixture-cny\nfixture-usd\nfixture-cny-shared",
				ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModeWeightedUsage,
					DailyBalanceWeighting: &model.ChannelDailyBalanceWeighting{Enabled: true}}}
			require.NoError(t, database.Create(channel).Error)
			client, err := service.GetHttpClientWithProxySettings("", dto.ChannelSettings{})
			require.NoError(t, err)
			originalTransport, originalRate := client.Transport, operation_setting.USDExchangeRate
			t.Cleanup(func() { client.Transport, operation_setting.USDExchangeRate = originalTransport, originalRate })
			operation_setting.USDExchangeRate = 7
			var mu sync.Mutex
			queries := map[string]int{}
			arrived := make(chan struct{})
			var failUSD atomic.Bool
			client.Transport = emailHTTPTransport(func(request *http.Request) (*http.Response, error) {
				assert.Equal(t, "https://api.deepseek.com/user/balance", request.URL.String())
				key := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
				mu.Lock()
				queries[key]++
				if len(queries) == 3 && queries[key] == 1 {
					close(arrived)
				}
				mu.Unlock()
				// A provider may settle another debit between two requests. Every
				// credential in this round must start before any response is ready.
				select {
				case <-arrived:
				case <-request.Context().Done():
					return nil, request.Context().Err()
				}
				if key == "fixture-usd" && failUSD.Load() {
					return nil, context.DeadlineExceeded
				}
				response := `{"balance_infos":[{"currency":"CNY","total_balance":"90.01234567890123456789"}]}`
				if key == "fixture-usd" {
					response = `{"balance_infos":[{"currency":"USD","total_balance":"12.34567890123456789"}]}`
				}
				return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(response))}, nil
			})
			before := common.GetTimestamp()
			probes, stop := context.WithTimeout(t.Context(), 5*time.Second)
			defer stop()
			result, err := updateChannelBalanceWithContext(probes, channel)
			require.NoError(t, err)
			require.Len(t, result.KeyBalances, 3)
			assert.Equal(t, map[string]int{"fixture-cny": 1, "fixture-usd": 1, "fixture-cny-shared": 1}, queries, "equal balances must not deduplicate different credentials")
			assert.Equal(t, "90.01234567890123456789", result.KeyBalances[0].RawBalance)
			assert.Equal(t, "CNY", result.KeyBalances[0].RawCurrency)
			assert.Equal(t, "12.34567890123456789", result.KeyBalances[1].RawBalance)
			assert.Equal(t, "USD", result.KeyBalances[1].RawCurrency)
			assert.InDelta(t, 86.41975230864197, *result.KeyBalances[1].Balance, 1e-12)
			for _, key := range result.KeyBalances {
				assert.Zero(t, key.BoundaryAt, "ordinary probes never claim to be midnight observations")
				assert.GreaterOrEqual(t, key.ObservedAt, before)
				assert.LessOrEqual(t, key.ObservedAt, common.GetTimestamp())
			}

			boundaryAt := time.Date(2026, 12, 4, 0, 0, 0, 0, time.FixedZone("CST", 8*3600)).Unix()
			boundary := &model.ChannelBalanceSample{StartedAt: result.sample.StartedAt + 1, CheckedAt: boundaryAt + 5, Success: true,
				KeyBalances: append([]model.ChannelKeyBalance(nil), result.KeyBalances...)}
			for i := range boundary.KeyBalances {
				boundary.KeyBalances[i].BoundaryAt = boundaryAt
				boundary.KeyBalances[i].ObservedAt = boundaryAt + 5
			}
			require.NoError(t, model.RecordChannelBalanceSample(channel, boundary))
			olderHourly := &model.ChannelBalanceSample{StartedAt: result.sample.StartedAt, CheckedAt: boundaryAt + 6, Success: true, KeyBalances: result.KeyBalances}
			require.Error(t, model.RecordChannelBalanceSample(channel, olderHourly))
			_, err = updateChannelBalance(channel)
			require.NoError(t, err)
			var stored model.ChannelBalanceSample
			require.NoError(t, database.First(&stored, boundary.ID).Error)
			var readings []model.ChannelKeyBalance
			require.NoError(t, common.UnmarshalJsonStr(stored.KeyBalancesJSON, &readings))
			assert.Equal(t, boundary.KeyBalances, readings, "subsequent hourly probes cannot rewrite the boundary evidence")
			monitor, err := model.GetChannelBalanceMonitor(channel.Id)
			require.NoError(t, err)
			for _, key := range monitor.KeyBalances {
				assert.Zero(t, key.BoundaryAt)
			}

			handler := channelDailyBalanceBoundaryHandler{}
			for _, tc := range []struct {
				name   string
				offset int64
				latest *model.SystemTask
				want   bool
			}{
				{"midnight", 0, nil, true}, {"within tolerance", 120, nil, true}, {"too late", 121, nil, false},
				{"yesterday task", 20, &model.SystemTask{CreatedAt: boundaryAt - 86400}, true},
				{"already attempted today", 20, &model.SystemTask{CreatedAt: boundaryAt, Status: model.SystemTaskStatusFailed}, false},
			} {
				t.Run(tc.name, func(t *testing.T) {
					due, err := handler.ShouldSchedule(time.Unix(boundaryAt+tc.offset, 0), tc.latest)
					require.NoError(t, err)
					assert.Equal(t, tc.want, due)
				})
			}
			// A delayed task records missing evidence without spending another API call.
			missedAt := model.DailyQuotaDay(common.GetTimestamp()) - 86400
			missed, err := snapshotChannelDailyBalances(context.Background(), missedAt, nil)
			require.NoError(t, err)
			assert.Equal(t, 1, missed.Failed)
			assert.Equal(t, map[string]int{"fixture-cny": 2, "fixture-usd": 2, "fixture-cny-shared": 2}, queries)
			monitor, err = model.GetChannelBalanceMonitor(channel.Id)
			require.NoError(t, err)
			for _, key := range monitor.KeyBalances {
				assert.Equal(t, missedAt, key.BoundaryAt)
				assert.Equal(t, "balance_boundary_missed", key.Error)
				assert.Empty(t, key.RawBalance)
				assert.Zero(t, key.ObservedAt)
			}

			rolling := channelRollingBalanceHandler{}
			settings := operation_setting.GetMonitorSetting()
			prior := *settings
			t.Cleanup(func() { *settings = prior })
			settings.AutoUpdateBalanceEnabled, settings.AutoUpdateBalanceMinutes = true, 60
			at := time.Unix(boundaryAt+3600, 0)
			due, err := rolling.ShouldSchedule(at, nil)
			require.NoError(t, err)
			assert.True(t, due, "opted-in channels get a separate five-minute balance check")
			for _, delta := range []int64{0, 120, 86400 - 60} {
				due, err = rolling.ShouldSchedule(time.Unix(boundaryAt+delta, 0), nil)
				require.NoError(t, err)
				assert.False(t, due, "do not compete with the midnight capture")
			}
			due, err = rolling.ShouldSchedule(at, &model.SystemTask{CreatedAt: at.Unix() - 299})
			require.NoError(t, err)
			assert.False(t, due)
			settings.AutoUpdateBalanceMinutes = 3
			assert.False(t, rolling.Enabled(), "do not duplicate an existing faster schedule")
			settings.AutoUpdateBalanceMinutes = 60
			for _, taskType := range []string{handler.Type(), (channelDailyWeightReconcileHandler{}).Type(), rolling.Type()} {
				task, err := model.CreateSystemTask(taskType, channelDailyBalanceBoundaryPayload{BoundaryAt: boundaryAt}, nil)
				require.NoError(t, err)
				_, claimed, err := model.ClaimSystemTask(task.ID, taskType, "boundary-fixture", common.GetTimestamp()+60)
				require.NoError(t, err)
				assert.True(t, claimed, "accounting and snapshots have independent leases")
				_, claimed, err = model.ClaimSystemTask(task.ID, taskType, "other-runner", common.GetTimestamp()+60)
				require.NoError(t, err)
				assert.False(t, claimed)
			}
			failUSD.Store(true)
			partial, err := updateChannelBalance(channel)
			require.NoError(t, err)
			require.True(t, partial.Partial)
			require.Len(t, partial.KeyBalances, 3)
			for i, reading := range partial.KeyBalances {
				assert.Equal(t, i, reading.Index)
				if i == 1 {
					assert.Nil(t, reading.Balance)
					assert.Equal(t, "balance_query_failed", reading.Error)
					assert.Empty(t, reading.RawBalance)
					continue
				}
				assert.Equal(t, "CNY", reading.RawCurrency)
				assert.Equal(t, "90.01234567890123456789", reading.RawBalance)
			}
			channel.ChannelInfo.DailyBalanceWeighting.Enabled = false
			require.NoError(t, database.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
			due, err = rolling.ShouldSchedule(at, nil)
			require.NoError(t, err)
			assert.False(t, due)
			due, err = handler.ShouldSchedule(time.Unix(boundaryAt, 0), nil)
			require.NoError(t, err)
			assert.False(t, due)
			t.Setenv("SATELLITE_ROLE", "satellite")
			assert.False(t, rolling.Enabled())
			due, err = handler.ShouldSchedule(time.Unix(boundaryAt, 0), nil)
			require.NoError(t, err)
			assert.False(t, due)
			_, err = snapshotChannelDailyBalances(context.Background(), boundaryAt, nil)
			require.Error(t, err)
			assert.Equal(t, map[string]int{"fixture-cny": 3, "fixture-usd": 3, "fixture-cny-shared": 3}, queries)
		})
	}
}

func TestChannelBalanceHistoryAccountIdentity(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			database := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, database.AutoMigrate(&model.ChannelBalanceSample{}))
			channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: "balance identities", Key: "private-account-a\nprivate-account-b", ChannelInfo: model.ChannelInfo{IsMultiKey: true}}
			require.NoError(t, database.Create(channel).Error)
			sample := model.ChannelBalanceSample{StartedAt: 1, CheckedAt: 100, Success: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(100.0)}, {Index: 1, Balance: common.GetPointer(200.0)}}}
			require.NoError(t, model.RecordChannelBalanceSample(channel, &sample))
			firstIdentity := sample.KeyBalances[0].HistoryIdentity
			secondIdentity := sample.KeyBalances[1].HistoryIdentity
			require.NotEmpty(t, firstIdentity)
			require.NotEqual(t, firstIdentity, secondIdentity)
			// The released format has only numeric positions. Retain it unchanged on disk.
			legacy := `[{"index":0,"balance":100},{"index":1,"balance":200}]`
			require.NoError(t, database.Model(&sample).Update("key_balances_json", legacy).Error)
			channel.Key += "\nprivate-account-c"
			channel.Keys = nil
			require.NoError(t, database.Model(channel).Update("key", channel.Key).Error)
			appended := model.ChannelBalanceSample{StartedAt: 2, CheckedAt: 86500, Success: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(90.0)}, {Index: 1, Balance: common.GetPointer(180.0)}, {Index: 2, Balance: common.GetPointer(300.0)}}}
			require.NoError(t, model.RecordChannelBalanceSample(channel, &appended))
			assert.Equal(t, firstIdentity, appended.KeyBalances[0].HistoryIdentity)
			assert.Equal(t, secondIdentity, appended.KeyBalances[1].HistoryIdentity)
			history, err := model.ListChannelBalanceSamples(channel.Id, 0, 0, 100)
			require.NoError(t, err)
			require.NoError(t, model.PopulateChannelBalanceHistoryIdentities(channel, history))
			assert.Equal(t, firstIdentity, history[0].KeyBalances[0].HistoryIdentity, "an exact legacy configuration hash verifies the unchanged prefix")
			var stored model.ChannelBalanceSample
			require.NoError(t, database.First(&stored, sample.ID).Error)
			assert.Equal(t, legacy, stored.KeyBalancesJSON, "read projection must not rewrite historical readings")
			// Once verified identities are recorded, reordering and replacement are independent per key.
			channel.Key = "private-account-b\nprivate-account-a\nprivate-account-c"
			channel.Keys = nil
			require.NoError(t, database.Model(channel).Update("key", channel.Key).Error)
			reordered := model.ChannelBalanceSample{StartedAt: 3, CheckedAt: 172900, Success: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(160.0)}, {Index: 1, Balance: common.GetPointer(80.0)}}}
			require.NoError(t, model.RecordChannelBalanceSample(channel, &reordered))
			assert.Equal(t, secondIdentity, reordered.KeyBalances[0].HistoryIdentity)
			assert.Equal(t, firstIdentity, reordered.KeyBalances[1].HistoryIdentity)
			channel.Key = "private-replacement\nprivate-account-a\nprivate-account-c"
			channel.Keys = nil
			require.NoError(t, database.Model(channel).Update("key", channel.Key).Error)
			replaced := model.ChannelBalanceSample{StartedAt: 4, CheckedAt: 259300, Success: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(500.0)}, {Index: 1, Balance: common.GetPointer(70.0)}}}
			require.NoError(t, model.RecordChannelBalanceSample(channel, &replaced))
			assert.NotEqual(t, secondIdentity, replaced.KeyBalances[0].HistoryIdentity)
			assert.Equal(t, firstIdentity, replaced.KeyBalances[1].HistoryIdentity)
			channel.Key = "private-account-a\nprivate-account-c"
			channel.Keys = nil
			require.NoError(t, database.Model(channel).Update("key", channel.Key).Error)
			removed := model.ChannelBalanceSample{StartedAt: 5, CheckedAt: 300000, Success: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(65.0)}}}
			require.NoError(t, model.RecordChannelBalanceSample(channel, &removed))
			assert.Equal(t, firstIdentity, removed.KeyBalances[0].HistoryIdentity, "removing another key preserves this account")
			channel.BaseURL = common.GetPointer("https://different-account-context.example")
			require.NoError(t, database.Model(channel).Update("base_url", channel.BaseURL).Error)
			changedContext := model.ChannelBalanceSample{StartedAt: 6, CheckedAt: 345700, Success: true, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(65.0)}}}
			require.NoError(t, model.RecordChannelBalanceSample(channel, &changedContext))
			assert.NotEqual(t, firstIdentity, changedContext.KeyBalances[0].HistoryIdentity, "same credential at another balance source must not be joined")
			unknown := []model.ChannelBalanceSample{{ConfigurationHash: "unverifiable-old-configuration", KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(100.0)}}}}
			require.NoError(t, model.PopulateChannelBalanceHistoryIdentities(channel, unknown))
			assert.Empty(t, unknown[0].KeyBalances[0].HistoryIdentity)
			encoded, err := common.Marshal(changedContext.KeyBalances)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "private-")
			assert.NotContains(t, string(encoded), "different-account-context")
		})
	}
}

func TestChannelMonitoringDailyBalanceHistory(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			database := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, database.AutoMigrate(&model.ChannelBalanceSample{}, &model.ChannelPerfMetric{}, &model.Log{}))
			channel := &model.Channel{Type: constant.ChannelTypeDeepSeek, Name: "daily balance history", Key: "private-balance-history-key"}
			empty := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: "no balance history", Key: "private-empty-balance-key"}
			require.NoError(t, database.Create(channel).Error)
			require.NoError(t, database.Create(empty).Error)
			now := time.Now().Unix()
			samples := make([]model.ChannelBalanceSample, 0, 6)
			for index, age := range []int64{31 * 86400, 29 * 86400, 4 * 86400, 49 * 3600, 23 * 3600, 60} {
				sample := model.ChannelBalanceSample{
					StartedAt: (now - age) * int64(time.Second), CheckedAt: now - age, Success: true,
					KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(100.0 - float64(index))}},
				}
				require.NoError(t, model.RecordChannelBalanceSample(channel, &sample))
				if index < 2 {
					require.NoError(t, database.Model(&sample).Update("configuration_hash", "previous-account").Error)
				}
				samples = append(samples, sample)
			}
			engine := gin.New()
			engine.GET("/api/channel/monitoring/:id", GetChannelMonitoring)
			for _, test := range []struct {
				name    string
				channel *model.Channel
				hours   int
				count   int
			}{
				{"24h curve keeps older daily observations", channel, 24, 2},
				{"30d curve and daily history share a boundary", channel, 720, 5},
				{"empty history remains an empty array", empty, 24, 0},
			} {
				t.Run(test.name, func(t *testing.T) {
					recorder := httptest.NewRecorder()
					engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/channel/monitoring/%d?hours=%d", test.channel.Id, test.hours), nil))
					require.Equal(t, http.StatusOK, recorder.Code)
					var response struct {
						Success bool `json:"success"`
						Data    struct {
							History      []model.ChannelBalanceSample `json:"balance_history"`
							DailyHistory []model.ChannelBalanceSample `json:"balance_daily_history"`
						} `json:"data"`
					}
					require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
					require.True(t, response.Success, recorder.Body.String())
					require.NotNil(t, response.Data.History)
					require.NotNil(t, response.Data.DailyHistory)
					require.Len(t, response.Data.History, test.count)
					if test.channel == empty {
						assert.Empty(t, response.Data.DailyHistory)
						return
					}
					require.Len(t, response.Data.DailyHistory, 5)
					for index, sample := range response.Data.DailyHistory {
						assert.Equal(t, samples[index+1].ID, sample.ID, "history remains ordered and excludes samples older than 30 days")
						assert.Equal(t, []int{1, 2, 2, 2, 2}[index], sample.ConfigurationSegment, "old account readings must remain a separate segment")
					}
					if test.hours == 24 {
						assert.Less(t, response.Data.History[1].CheckedAt-response.Data.History[0].CheckedAt, int64(86400))
						assert.Equal(t, response.Data.DailyHistory[3:], response.Data.History)
					} else {
						assert.Equal(t, response.Data.DailyHistory, response.Data.History)
					}
					for _, secret := range []string{channel.Key, empty.Key, samples[5].ConfigurationHash, "configuration_hash", "key_balances_json"} {
						assert.NotContains(t, recorder.Body.String(), secret)
					}
					compact := httptest.NewRecorder()
					engine.ServeHTTP(compact, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/channel/monitoring/%d?hours=%d&compact_balances=true", test.channel.Id, test.hours), nil))
					require.Equal(t, http.StatusOK, compact.Code)
					response.Data.History, response.Data.DailyHistory = nil, nil
					require.NoError(t, common.Unmarshal(compact.Body.Bytes(), &response))
					require.True(t, response.Success)
					require.Len(t, response.Data.History, test.count)
					if test.hours == 720 {
						assert.Nil(t, response.Data.DailyHistory, "the same history is sent only once")
					} else {
						require.Len(t, response.Data.DailyHistory, 3)
						for i, j := range []int{1, 2, 5} {
							assert.Equal(t, samples[j].ID, response.Data.DailyHistory[i].ID)
						}
					}
				})
			}
		})
	}
}

func TestDailyBalanceEndpointsPreserveRechargesAndGaps(t *testing.T) {
	var history []model.ChannelBalanceSample
	for i, value := range []float64{100, 98, 92, 110, 108, 107, 0, 106, 105, 104} {
		history = append(history, model.ChannelBalanceSample{ID: int64(i + 1), CheckedAt: int64(i+1) * 300, Success: i != 6, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: &value}}})
	}
	var ids []int64
	for _, sample := range dailyBalanceEndpoints(history) {
		ids = append(ids, sample.ID)
	}
	assert.Equal(t, []int64{1, 3, 4, 6, 7, 8, 10}, ids)
}

func TestChannelMonitoringReadAPIs(t *testing.T) {
	database := modelManagementDB(t, "sqlite", "")
	require.NoError(t, database.AutoMigrate(&model.ChannelBalanceSample{}, &model.ChannelPerfMetric{}))
	channel := &model.Channel{
		Type: constant.ChannelTypeOpenAI, Name: "monitored", UsedQuota: 1234,
		Key: "private-balance-key-a\nprivate-balance-key-b", BaseURL: common.GetPointer("https://billing.example.invalid"),
		ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2},
	}
	require.NoError(t, database.Create(channel).Error)
	originalLogDB, originalLogType := model.LOG_DB, common.LogDatabaseType()
	logDB, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, logDB.AutoMigrate(&model.Log{}))
	logConnection, err := logDB.DB()
	require.NoError(t, err)
	model.LOG_DB = logDB
	common.SetLogDatabaseType(common.DatabaseTypeSQLite)
	t.Cleanup(func() {
		model.LOG_DB = originalLogDB
		common.SetLogDatabaseType(originalLogType)
		require.NoError(t, logConnection.Close())
	})
	now := time.Now().Unix()
	sample := &model.ChannelBalanceSample{
		StartedAt: time.Now().UnixNano(), CheckedAt: now - 10, Success: true, KnownBalance: 12,
		KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(float64(7))}, {Index: 1, Balance: common.GetPointer(float64(5))}},
	}
	require.NoError(t, model.RecordChannelBalanceSample(channel, sample))
	legacy := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: "legacy", Key: "private-legacy-key", Balance: 27.5, BalanceUpdatedTime: now - 60}
	require.NoError(t, model.DB.Create(legacy).Error)
	require.NoError(t, model.UpsertChannelPerfMetric(&model.ChannelPerfMetric{
		ModelName: "monitor-api-model", Group: "default", ChannelID: channel.Id,
		Source: perfmetrics.SourceRequest, BucketTs: now / 3600 * 3600, RequestCount: 2, SuccessCount: 1,
	}))
	require.NoError(t, logDB.Create(&[]model.Log{
		{ChannelId: channel.Id, CreatedAt: now, Type: model.LogTypeConsume, Quota: 500, PromptTokens: 20, CompletionTokens: 10},
		{ChannelId: channel.Id, CreatedAt: now, Type: model.LogTypeRefund, Quota: 50},
		{ChannelId: channel.Id, CreatedAt: now, Type: model.LogTypeConsume, Quota: 100, TokenId: 0, TokenName: "模型测试", Content: "模型测试"},
		{ChannelId: 999, CreatedAt: now, Type: model.LogTypeConsume, Quota: 999},
	}).Error)

	gin.SetMode(gin.TestMode)
	engine := gin.New()
	engine.GET("/api/channel/monitoring/:id", GetChannelMonitoring)
	engine.GET("/api/channel/", GetAllChannels)
	engine.GET("/api/channel/search", SearchChannels)
	for _, test := range []struct {
		name    string
		channel *model.Channel
		history int
		balance float64
	}{
		{"monitored", channel, 1, 12},
		{"legacy balance without monitoring history", legacy, 0, 27.5},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, fmt.Sprintf("/api/channel/monitoring/%d?hours=24", test.channel.Id), nil))
			require.Equal(t, http.StatusOK, recorder.Code)
			var response struct {
				Success bool `json:"success"`
				Data    struct {
					Balance   *model.ChannelBalanceMonitor   `json:"balance"`
					History   []model.ChannelBalanceSample   `json:"balance_history"`
					Usage     perfmetrics.ChannelUsageResult `json:"usage"`
					UsedQuota int64                          `json:"used_quota"`
				} `json:"data"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			require.True(t, response.Success)
			require.NotNil(t, response.Data.Balance)
			require.NotNil(t, response.Data.Balance.Balance)
			assert.Equal(t, test.balance, *response.Data.Balance.Balance)
			assert.Len(t, response.Data.History, test.history)
			assert.Equal(t, test.channel.Id, response.Data.Usage.ChannelID)
			if test.history > 0 {
				assert.EqualValues(t, 1234, response.Data.UsedQuota)
				assert.EqualValues(t, 2, response.Data.Usage.RequestCount)
				assert.EqualValues(t, 1, response.Data.Usage.SuccessCount)
				assert.EqualValues(t, 450, response.Data.Usage.RecordedUsedQuota)
				assert.EqualValues(t, 20, response.Data.Usage.RecordedInputTokens)
				assert.EqualValues(t, 10, response.Data.Usage.RecordedOutputTokens)
				assert.EqualValues(t, 2, response.Data.Usage.BillingRecordCount)
				assert.Equal(t, sample.KeyBalances, response.Data.Balance.KeyBalances)
			} else {
				assert.Equal(t, legacy.BalanceUpdatedTime, response.Data.Balance.BalanceUpdatedTime)
				assert.Zero(t, response.Data.Usage.RecordedUsedQuota)
			}
			for _, secret := range []string{"private-balance-key-a", "private-balance-key-b", "private-legacy-key", sample.ConfigurationHash, "configuration_hash", "key_balances_json"} {
				assert.NotContains(t, recorder.Body.String(), secret)
			}
		})
	}
	for _, path := range []string{"/api/channel/", "/api/channel/search?keyword=monitored"} {
		t.Run(path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
			var response struct {
				Success bool `json:"success"`
				Data    struct {
					Items []model.Channel `json:"items"`
				} `json:"data"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			require.True(t, response.Success)
			require.NotEmpty(t, response.Data.Items)
			for _, item := range response.Data.Items {
				assert.Empty(t, item.Key)
				require.NotNil(t, item.BalanceMonitor)
			}
			for _, secret := range []string{"private-balance-key-a", "private-balance-key-b", "private-legacy-key", sample.ConfigurationHash, "configuration_hash"} {
				assert.NotContains(t, recorder.Body.String(), secret)
			}
		})
	}
	for _, path := range []string{"bad", "0", "-1", "1?hours=721", "1?hours=0", "1?hours=invalid"} {
		t.Run("rejects "+path, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/api/channel/monitoring/"+path, nil))
			assert.Equal(t, http.StatusBadRequest, recorder.Code)
			assert.Contains(t, recorder.Body.String(), `"success":false`)
		})
	}
}
