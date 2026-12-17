package controller

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	kitdto "github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func probeRoutingContext(modelName, group string) (*gin.Context, *httptest.ResponseRecorder) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]}`, modelName)))
	c.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(c, constant.ContextKeyUsingGroup, group)
	common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
	common.SetContextKey(c, constant.ContextKeyTokenAutoGroups, []string{"default", "vip"})
	return c, recorder
}

func requireProbeRoutingError(t *testing.T, apiErr *types.NewAPIError, message string) {
	t.Helper()
	require.NotNil(t, apiErr)
	assert.Equal(t, http.StatusServiceUnavailable, apiErr.StatusCode)
	assert.Equal(t, model.ErrorCodeChannelProbeUnavailable, apiErr.GetErrorCode())
	assert.Contains(t, apiErr.Error(), message)
	assert.True(t, types.IsSkipRetryError(apiErr))
	assert.False(t, service.ShouldDisableChannel(apiErr))
	info := &relaycommon.RelayInfo{}
	assert.Equal(t, perfmetrics.OutcomeIgnored, perfmetrics.ClassifyRelayOutcome(nil, info, apiErr))
	assert.Nil(t, perfmetrics.RelayObservation(nil, info, apiErr))
}

func TestFailoverKeyRecoveryDatabaseMatrix(t *testing.T) {
	require.NoError(t, i18n.Init())
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, db.AutoMigrate(&model.ChannelModelActivity{}, &model.Log{}))
			previousConfig := config.GlobalConfig.ExportAllConfigs()
			previousGroups, previousLogs := ratio_setting.GroupRatio2JSONString(), common.LogConsumeEnabled
			previousStreamingTimeout := constant.StreamingTimeout
			t.Setenv("CHANNEL_TEST_ENABLED", "")
			t.Setenv("CHANNEL_TEST_FREQUENCY", "")
			require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"monitor_setting.auto_test_channel_enabled": "false", "perf_metrics_setting.enabled": "false"}))
			common.LogConsumeEnabled = false
			constant.StreamingTimeout = 30
			t.Cleanup(func() {
				common.LogConsumeEnabled = previousLogs
				constant.StreamingTimeout = previousStreamingTimeout
				require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(previousGroups))
				require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"monitor_setting.auto_test_channel_enabled": previousConfig["monitor_setting.auto_test_channel_enabled"], "perf_metrics_setting.enabled": previousConfig["perf_metrics_setting.enabled"]}))
			})
			require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1}`))
			require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(`{"recovery-model":0}`))
			user := &model.User{Username: "recovery-root", Password: "unused", Role: common.RoleRootUser, Status: common.UserStatusEnabled, Group: "default", AffCode: "recoveryroot"}
			require.NoError(t, db.Create(user).Error)
			requests := make(chan string, 8)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				requests <- strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer ")
				w.Header().Set("Content-Type", "text/event-stream")
				_, _ = io.WriteString(w, "data: {\"id\":\"recovered\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"OK\"},\"finish_reason\":null}]}\n\ndata: {\"id\":\"recovered\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\ndata: [DONE]\n\n")
			}))
			t.Cleanup(upstream.Close)
			channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: "recovery", Key: "recovery-primary\nrecovery-backup\nrecovery-disabled", Models: "recovery-model", Group: "default", BaseURL: common.GetPointer(upstream.URL), Status: common.ChannelStatusEnabled,
				ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModeFailover, MultiKeyStatusList: map[int]int{2: common.ChannelStatusManuallyDisabled}}}
			require.NoError(t, channel.Insert())
			t.Cleanup(func() { model.InvalidateChannelProbeRouting(channel.Id) })
			now := time.Now()
			failedAt := now.Add(-2 * time.Minute).UnixMilli()
			require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-primary", failedAt, 503, "recovery-primary upstream unavailable"))
			require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-disabled", failedAt, 503, "disabled key unavailable"))
			for _, cached := range []bool{false, true} {
				common.MemoryCacheEnabled = cached
				model.InitChannelCache()
				model.InvalidateChannelProbeRouting(channel.Id)
				selected, err := model.GetRandomSatisfiedChannel("default", channel.Models, 0, nil)
				require.NoError(t, err)
				require.NotNil(t, selected)
				key, _, apiErr := selected.GetNextRelayKeyForModel(channel.Models, false)
				require.Nil(t, apiErr)
				assert.Equal(t, "recovery-backup", key, "a new request must skip the persisted failed key")
			}
			common.MemoryCacheEnabled = false
			for _, source := range []string{"request", "probe"} {
				require.NoError(t, model.RecordChannelKeyObservation(channel, channel.Models, "recovery-primary", now.UnixMilli(), common.GetPointer(true), 200, "", source, failedAt-1))
				model.InvalidateChannelProbeRouting(channel.Id)
				require.NotNil(t, channel.RelayCredentialProbeError(channel.Models, "recovery-primary"), "a success started before the failure cannot recover it")
			}
			oldMode := *channel
			oldMode.ChannelInfo.MultiKeyMode = constant.MultiKeyModePolling
			require.NoError(t, model.RecordChannelKeyObservation(&oldMode, channel.Models, "recovery-primary", now.UnixMilli(), common.GetPointer(true), 200, "", "request", failedAt-1))
			model.InvalidateChannelProbeRouting(channel.Id)
			require.NotNil(t, channel.RelayCredentialProbeError(channel.Models, "recovery-primary"), "an in-flight request started before switching to failover cannot clear the new gate")
			t.Run("stale_cache_cannot_migrate_success_over_remote_failure", func(t *testing.T) {
				remote := *channel
				remote.Id = 0
				require.NoError(t, db.Create(&remote).Error)
				t.Cleanup(func() {
					require.NoError(t, db.Delete(&remote).Error)
					model.InvalidateChannelProbeRouting(remote.Id)
				})
				id, err := model.ChannelKeyObservationID(&remote, remote.Models, "recovery-primary")
				require.NoError(t, err)
				require.NoError(t, db.Create(&model.ChannelKeyObservation{ID: id, ChannelID: remote.Id, ModelName: remote.Models, ObservedAt: failedAt + 100, Success: true, Source: "request"}).Error)
				require.Nil(t, remote.RelayCredentialProbeError(remote.Models, "recovery-primary"), "warm this node's cache before the remote failure")
				model.DB = db.Session(&gorm.Session{NewDB: true})
				err = model.RecordChannelKeyRoutingFailure(&remote, remote.Models, "recovery-primary", failedAt, 503, "remote failure")
				model.DB = db
				require.NoError(t, err)
				stale := remote
				stale.ChannelInfo.MultiKeyMode = constant.MultiKeyModePolling
				require.NoError(t, model.RecordChannelKeyObservation(&stale, stale.Models, "recovery-primary", failedAt+200, common.GetPointer(true), 200, "", "request", failedAt-1))
				require.NotNil(t, remote.RelayCredentialProbeError(remote.Models, "recovery-primary"), "cold-path migration must refresh this node with the real state")
				model.InvalidateChannelProbeRouting(remote.Id)
				failure := remote.RelayCredentialProbeError(remote.Models, "recovery-primary")
				require.NotNil(t, failure, "raw completion time must not overwrite another node's failed state")
				assert.Equal(t, failedAt, failure.ObservedAt)
				require.NoError(t, model.RecordChannelKeyObservation(&stale, stale.Models, "recovery-primary", failedAt+201, common.GetPointer(true), 200, "", "request", failedAt))
				require.NotNil(t, remote.RelayCredentialProbeError(remote.Models, "recovery-primary"), "failure still wins an equal start-time tie")
			})
			candidates, err := model.GetChannelKeyRecoveryCandidates(now, time.Minute)
			require.NoError(t, err)
			require.Len(t, candidates, 1)
			assert.Equal(t, 0, candidates[0].KeyIndex)
			assert.Equal(t, channel.KeyIdentity("recovery-primary"), candidates[0].KeyIdentity)
			rows, err := model.GetChannelKeyObservations([]int{channel.Id}, channel.Models)
			require.NoError(t, err)
			require.Len(t, rows, 1, "routing state remains private rather than a second diagnostic key")
			assert.Equal(t, now.UnixMilli(), rows[0].ObservedAt, "diagnostics retain completion time")
			failure := channel.RelayCredentialProbeError(channel.Models, "recovery-primary")
			require.NotNil(t, failure)
			assert.NotContains(t, failure.Message, "recovery-primary")

			// A busy backup and disabled full monitoring must not prevent recovery.
			require.NoError(t, model.RecordChannelModelRequest(channel.Id, channel.Models, now.UnixMilli(), now.Add(10*time.Minute).UnixMilli(), nil))
			due, err := (channelTestHandler{}).ShouldSchedule(now, nil)
			require.NoError(t, err)
			assert.True(t, due)
			summary, err := runChannelTestTask(context.Background(), "", false, nil, true)
			require.NoError(t, err)
			assert.Equal(t, channelTestSummary{Tested: 1, Succeeded: 1}, summary)
			require.Len(t, requests, 1, "only the blocked enabled key is probed")
			assert.Equal(t, "recovery-primary", <-requests)
			model.InvalidateChannelProbeRouting(channel.Id)
			assert.Nil(t, channel.RelayCredentialProbeError(channel.Models, "recovery-primary"))
			var current model.Channel
			require.NoError(t, db.First(&current, channel.Id).Error)
			assert.Equal(t, common.ChannelStatusManuallyDisabled, current.ChannelInfo.MultiKeyStatusList[2])
			key, _, apiErr := current.GetNextRelayKeyForModel(channel.Models, false)
			require.Nil(t, apiErr)
			assert.Equal(t, "recovery-primary", key, "new unbound requests may use a recovered primary")
			due, err = (channelTestHandler{}).ShouldSchedule(time.Now(), nil)
			require.NoError(t, err)
			assert.False(t, due, "disabled full monitoring cannot enqueue healthy-key probes")
			// Weighted routing uses the same recovery gate, even when the full
			// channel test schedule is disabled.
			weighted := *channel
			weighted.Id = 0
			weighted.ChannelInfo.MultiKeyMode = constant.MultiKeyModeWeightedUsage
			require.NoError(t, db.Create(&weighted).Error)
			require.NoError(t, model.RecordChannelKeyRoutingFailure(&weighted, weighted.Models, "recovery-primary", failedAt, 503, "weighted recovery"))
			model.InvalidateChannelProbeRouting(weighted.Id)
			summary, err = runChannelTestTask(context.Background(), "", false, nil, true)
			require.NoError(t, err)
			assert.Equal(t, channelTestSummary{Tested: 1, Succeeded: 1}, summary)
			require.Len(t, requests, 1)
			assert.Equal(t, "recovery-primary", <-requests)
			model.InvalidateChannelProbeRouting(weighted.Id)
			assert.Nil(t, weighted.RelayCredentialProbeError(weighted.Models, "recovery-primary"))
			require.NoError(t, db.Delete(&weighted).Error)
			t.Run("satellite_runtime_route_and_recovery_only", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "primary")
				t.Setenv("SATELLITE_DIRECT_UPSTREAM", "false")
				previousSetting := channel.Setting
				storedSetting := `{"proxy":"http://192.0.2.120:7890"}`
				channel.Setting = &storedSetting
				require.NoError(t, db.Model(channel).Update("setting", storedSetting).Error)
				t.Cleanup(func() {
					channel.Setting = previousSetting
					require.NoError(t, db.Model(channel).Update("setting", previousSetting).Error)
					require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"monitor_setting.auto_test_channel_enabled": "false"}))
					model.InvalidateChannelProbeRouting(channel.Id)
				})
				billingIdentity := channel.Sub2APIConnectionIdentity()
				oldIdentity, err := model.ChannelKeyObservationID(channel, channel.Models, "recovery-primary")
				require.NoError(t, err)
				require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-primary", failedAt, 500, "old proxy unreachable"))
				require.NotNil(t, channel.RelayCredentialProbeError(channel.Models, "recovery-primary"))
				t.Setenv("SATELLITE_DIRECT_UPSTREAM", "true")
				primaryIdentity, err := model.ChannelKeyObservationID(channel, channel.Models, "recovery-primary")
				require.NoError(t, err)
				assert.Equal(t, oldIdentity, primaryIdentity, "the satellite option cannot alter primary routing")
				t.Setenv("SATELLITE_ROLE", "satellite")
				runtimeIdentity, err := model.ChannelKeyObservationID(channel, channel.Models, "recovery-primary")
				require.NoError(t, err)
				assert.NotEqual(t, oldIdentity, runtimeIdentity)
				assert.Nil(t, channel.RelayCredentialProbeError(channel.Models, "recovery-primary"), "old proxy failures must not reject the new direct route")
				assert.Equal(t, billingIdentity, channel.Sub2APIConnectionIdentity(), "supplier billing identity must stay unchanged")
				assert.Equal(t, storedSetting, *channel.Setting)

				require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"monitor_setting.auto_test_channel_enabled": "true"}))
				due, err := (channelTestHandler{}).ShouldSchedule(time.Now(), nil)
				require.NoError(t, err)
				assert.False(t, due, "inherited full-monitoring settings must not schedule healthy satellite probes")
				require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-primary", failedAt, 503, "direct upstream unavailable"))
				due, err = (channelTestHandler{}).ShouldSchedule(time.Now(), nil)
				require.NoError(t, err)
				assert.True(t, due)
				// A legacy manual payload must also remain recovery-only.
				summary, err := runChannelTestTask(context.Background(), "", true, nil, false)
				require.NoError(t, err)
				assert.Equal(t, channelTestSummary{Tested: 1, Succeeded: 1}, summary)
				require.Len(t, requests, 1)
				assert.Equal(t, "recovery-primary", <-requests)
				assert.Nil(t, channel.RelayCredentialProbeError(channel.Models, "recovery-primary"))
				due, err = (channelTestHandler{}).ShouldSchedule(time.Now(), nil)
				require.NoError(t, err)
				assert.False(t, due)
				summary, err = runChannelTestTask(context.Background(), "", true, nil, false)
				require.NoError(t, err)
				assert.Equal(t, channelTestSummary{}, summary)
				assert.Empty(t, requests, "healthy and administrator-disabled credentials must not be probed")
				var stored model.Channel
				require.NoError(t, db.First(&stored, channel.Id).Error)
				assert.Equal(t, storedSetting, *stored.Setting)
				assert.Equal(t, common.ChannelStatusManuallyDisabled, stored.ChannelInfo.MultiKeyStatusList[2])
			})
			// Use newer synthetic failures after the completed recovery above.
			fairAt := time.Now().Add(time.Second).UnixMilli()
			require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-primary", fairAt, 503, "first"))
			require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-backup", fairAt-1, 503, "second"))
			fairNow := time.UnixMilli(fairAt).Add(2 * time.Minute)
			candidates, err = model.GetChannelKeyRecoveryCandidates(fairNow, time.Minute)
			require.NoError(t, err)
			require.Len(t, candidates, 2)
			assert.Equal(t, 1, candidates[0].KeyIndex, "oldest untested failure is recovered first")
			require.NoError(t, model.RecordChannelKeyObservation(channel, channel.Models, "recovery-backup", fairAt+1, common.GetPointer(false), 504, "probe timeout", "probe"))
			candidates, err = model.GetChannelKeyRecoveryCandidates(fairNow, time.Minute)
			require.NoError(t, err)
			require.Len(t, candidates, 2)
			assert.Equal(t, 0, candidates[0].KeyIndex, "a completed failed probe moves behind waiting keys")
			for _, key := range []string{"recovery-primary", "recovery-backup"} {
				require.NoError(t, model.RecordChannelKeyObservation(channel, channel.Models, key, fairAt+2, common.GetPointer(true), 200, "", "probe"))
			}

			// Current identity, status and endpoint eligibility are rechecked.
			for _, fixture := range []struct {
				name, models string
				status       int
				mode         constant.MultiKeyMode
			}{
				{"polling", "recovery-model", common.ChannelStatusEnabled, constant.MultiKeyModePolling},
				{"disabled", "recovery-model", common.ChannelStatusManuallyDisabled, constant.MultiKeyModeFailover},
				{"image", "gpt-image-1", common.ChannelStatusEnabled, constant.MultiKeyModeFailover},
				{"tool", constant.DeepSeekSearchModel, common.ChannelStatusEnabled, constant.MultiKeyModeFailover},
			} {
				other := &model.Channel{Type: constant.ChannelTypeOpenAI, Name: fixture.name, Key: "other-primary\nother-backup", Models: fixture.models, Group: "default", Status: fixture.status, ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeyMode: fixture.mode}}
				require.NoError(t, db.Create(other).Error)
				require.NoError(t, model.RecordChannelKeyObservation(other, other.Models, "other-primary", failedAt, common.GetPointer(false), 503, "fixture failed", "probe"))
			}
			eligible, err := channelKeyRecoveryCandidates(time.Now())
			require.NoError(t, err)
			assert.Empty(t, eligible)
			require.NoError(t, model.RecordChannelKeyRoutingFailure(channel, channel.Models, "recovery-primary", fairAt+3, 503, "failure"))
			require.NoError(t, db.Model(channel).Update("key", "replacement-primary\nrecovery-backup\nrecovery-disabled").Error)
			eligible, err = channelKeyRecoveryCandidates(time.Now().Add(2 * time.Minute))
			require.NoError(t, err)
			assert.Empty(t, eligible, "a replaced credential never inherits recovery work")
		})
	}
}

func TestGroupKeyRoutingDatabaseMatrix(t *testing.T) {
	require.NoError(t, i18n.Init())
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			channel := &model.Channel{Name: "routing configuration", Type: constant.ChannelTypeOpenAI, Key: "routing-first-secret\nrouting-second-secret\nrouting-first-secret", Group: "default,vip", Models: "routing-model", Status: common.ChannelStatusEnabled, Priority: common.GetPointer(int64(10)), ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3}}
			require.NoError(t, channel.Insert())
			require.NoError(t, model.SetChannelKeyGroups(channel.Id, 1, channel.KeyIdentity("routing-second-secret"), []string{"vip"}))
			order, err := model.GetGroupKeyRouting("default")
			require.NoError(t, err)
			require.Len(t, order.Items, 1, "duplicate credentials collapse; keys for another group stay out")
			assert.Nil(t, order.Items[0].Priority)
			assert.EqualValues(t, 10, order.Items[0].EffectivePriority)
			encoded, err := common.Marshal(order)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "routing-first-secret")
			assert.NotContains(t, string(encoded), "routing-second-secret")

			// A concurrent cost edit must survive a routing-only write.
			require.NoError(t, model.SetChannelKeyCostRatio(channel.Id, 0, channel.KeyIdentity("routing-first-secret"), common.GetPointer(0.3)))
			change := model.GroupKeyRoutingChange{ChannelID: channel.Id, KeyIdentity: order.Items[0].KeyIdentity, Priority: common.GetPointer(int64(-2))}
			updated, err := model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: order.Revision, Items: []model.GroupKeyRoutingChange{change}})
			require.NoError(t, err)
			assert.EqualValues(t, -2, updated.Items[0].EffectivePriority)
			stored, err := model.GetChannelById(channel.Id, true)
			require.NoError(t, err)
			assert.Equal(t, 0.3, *stored.UpstreamCostRatioForKey("routing-first-secret"))
			_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: order.Revision, Items: []model.GroupKeyRoutingChange{change}})
			require.Error(t, err, "a stale editor cannot overwrite a newer routing policy")

			invalid := model.GroupKeyRoutingChange{ChannelID: channel.Id, KeyIdentity: channel.KeyIdentity("routing-second-secret"), Priority: common.GetPointer(int64(-1))}
			change.Priority = common.GetPointer(int64(0))
			_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: updated.Revision, Items: []model.GroupKeyRoutingChange{change, invalid}})
			require.Error(t, err, "group membership is validated before any row is changed")
			unchanged, err := model.GetGroupKeyRouting("default")
			require.NoError(t, err)
			assert.Equal(t, updated.Revision, unchanged.Revision)
			_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: unchanged.Revision, Items: []model.GroupKeyRoutingChange{change, change}})
			require.Error(t, err, "duplicate changes must not bypass atomic validation")
			change.Priority = common.GetPointer(int64(2147483648))
			_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: unchanged.Revision, Items: []model.GroupKeyRoutingChange{change}})
			require.Error(t, err, "reject priorities outside the supported range")

			// Reordering the list changes positions, never physical-key ownership.
			stored.Key = "routing-second-secret\nrouting-first-secret"
			require.NoError(t, stored.Update())
			reordered, err := model.GetGroupKeyRouting("default")
			require.NoError(t, err)
			require.Len(t, reordered.Items, 1)
			assert.Equal(t, order.Items[0].KeyIdentity, reordered.Items[0].KeyIdentity)
			assert.EqualValues(t, -2, reordered.Items[0].EffectivePriority)
			change.Priority = nil
			reset, err := model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: reordered.Revision, Items: []model.GroupKeyRoutingChange{change}})
			require.NoError(t, err)
			assert.Nil(t, reset.Items[0].Priority)
			assert.EqualValues(t, 10, reset.Items[0].EffectivePriority)

			for _, cached := range []bool{false, true} {
				common.MemoryCacheEnabled = cached
				single := &model.Channel{Name: "single fresh permission", Type: constant.ChannelTypeOpenAI, Key: "single-scoped-key", Models: "routing-model", Group: "default", Status: common.ChannelStatusEnabled}
				single.ChannelInfo.KeyGroupPriorities = map[string]map[string]int64{}
				require.NoError(t, single.Insert())
				current, err := model.GetGroupKeyRouting("default")
				require.NoError(t, err)
				_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: current.Revision, Items: []model.GroupKeyRoutingChange{{ChannelID: single.Id, KeyIdentity: single.KeyIdentity(single.Key), Priority: common.GetPointer(int64(50))}}})
				require.NoError(t, err)
				model.InitChannelCache()
				candidates, enabled, err := model.GetGroupKeyCandidates("default", "routing-model", nil, single.Id)
				require.NoError(t, err)
				require.True(t, enabled)
				require.Len(t, candidates, 1)
				require.NoError(t, model.DB.Model(single).Update("group", "vip").Error)
				c, _ := probeRoutingContext("routing-model", "default")
				apiErr := middleware.SetupContextForSelectedChannel(c, candidates[0], "routing-model")
				require.NotNil(t, apiErr)
				assert.Equal(t, model.ErrorCodeChannelGroupUnavailable, apiErr.GetErrorCode(), "a cached single-key candidate cannot retain revoked group permission")
				require.NoError(t, single.Delete())
			}
			for _, cached := range []bool{false, true} {
				t.Run(fmt.Sprintf("polling_reservation/cache=%t", cached), func(t *testing.T) {
					common.MemoryCacheEnabled = cached
					channel := &model.Channel{Name: "polling reservation", Type: constant.ChannelTypeOpenAI, Key: "polling-key-a\npolling-key-b\npolling-key-c", Models: "polling-reservation-model", Group: "default", Status: common.ChannelStatusEnabled, Priority: common.GetPointer(int64(20)), ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModePolling}}
					require.NoError(t, channel.Insert())
					t.Cleanup(func() { require.NoError(t, channel.Delete()) })
					order, err := model.GetGroupKeyRouting("default")
					require.NoError(t, err)
					_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: order.Revision, Items: []model.GroupKeyRoutingChange{{ChannelID: channel.Id, KeyIdentity: channel.KeyIdentity("polling-key-a"), Priority: common.GetPointer(int64(20))}}})
					require.NoError(t, err)
					model.InitChannelCache()
					var contexts []*gin.Context
					var selected []*model.Channel
					for range 2 {
						c, _ := probeRoutingContext(channel.Models, "default")
						candidate, _, selectErr := service.SelectChannelForRequest(c, channel.Models, &service.RetryParam{Ctx: c, TokenGroup: "default", ModelName: channel.Models})
						require.Nil(t, selectErr)
						require.NotNil(t, candidate)
						contexts = append(contexts, c)
						selected = append(selected, candidate)
					}
					// Both requests choose before either reaches setup. Reverse
					// completion order must neither repeat a key nor rewind polling.
					for _, index := range []int{1, 0} {
						require.Nil(t, middleware.SetupContextForSelectedChannel(contexts[index], selected[index], channel.Models))
					}
					assert.Equal(t, "polling-key-a", common.GetContextKeyString(contexts[0], constant.ContextKeyChannelKey))
					assert.Equal(t, "polling-key-b", common.GetContextKeyString(contexts[1], constant.ContextKeyChannelKey))
					third, _ := probeRoutingContext(channel.Models, "default")
					candidate, _, selectErr := service.SelectChannelForRequest(third, channel.Models, &service.RetryParam{Ctx: third, TokenGroup: "default", ModelName: channel.Models})
					require.Nil(t, selectErr)
					require.NotNil(t, candidate)
					require.Nil(t, middleware.SetupContextForSelectedChannel(third, candidate, channel.Models))
					assert.Equal(t, "polling-key-c", common.GetContextKeyString(third, constant.ContextKeyChannelKey))
				})
			}
		})
	}
}

func deepSeekFixtureClient(t *testing.T) *http.Client {
	t.Helper()
	policy := service.NormalizeHTTPTransportPolicy(kitdto.ChannelSettings{})
	policy.DeepSeek = true
	client, err := service.GetHttpClientWithProxyPolicy("", policy)
	require.NoError(t, err)
	return client
}

func deepSeekRoutingFixtureDB(t *testing.T, kind, dsn string) *gorm.DB {
	t.Helper()
	db := modelManagementDB(t, kind, dsn)
	require.NoError(t, db.AutoMigrate(&model.PerfMetric{}, &model.ChannelPerfMetric{}, &model.ChannelModelActivity{}, &model.ChannelBalanceSample{}, &model.Log{}))
	if kind == "sqlite" {
		// The asynchronous observation worker and routing fixture both write
		// to this isolated SQLite file. Serialize them to avoid SQLITE_BUSY.
		pool, err := db.DB()
		require.NoError(t, err)
		pool.SetMaxOpenConns(1)
	}
	return db
}

func TestGroupKeyTierFailoverDatabaseMatrix(t *testing.T) {
	require.NoError(t, i18n.Init())
	previousHeaderLimit := common.MultiKeyFailoverResponseHeaderTimeout
	// This matrix supplies a fake transport; real header deadlines have their
	// own Relay integration coverage in relay_stream_test.go.
	common.MultiKeyFailoverResponseHeaderTimeout = 0
	t.Cleanup(func() { common.MultiKeyFailoverResponseHeaderTimeout = previousHeaderLimit })
	previousRetries, previousDisable := common.RetryTimes, common.AutomaticDisableChannelEnabled
	previousCount, previousLogs, previousTrace, previousErrors := constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled
	previousGroups := ratio_setting.GroupRatio2JSONString()
	previousUsableGroups, previousAutoLimit := setting.UserUsableGroups2JSONString(), setting.GetMaxTokenAutoGroups()
	affinity := operation_setting.GetChannelAffinitySetting()
	previousAffinity := *affinity
	affinity.Enabled = false
	require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(`{"default":"Default","vip":"VIP"}`))
	require.NoError(t, setting.UpdateMaxTokenAutoGroups("2"))
	common.AutomaticDisableChannelEnabled = false
	constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled = false, false, false, false
	t.Cleanup(func() {
		common.RetryTimes, common.AutomaticDisableChannelEnabled = previousRetries, previousDisable
		constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled = previousCount, previousLogs, previousTrace, previousErrors
		require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(previousGroups))
		require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(previousUsableGroups))
		require.NoError(t, setting.UpdateMaxTokenAutoGroups(fmt.Sprint(previousAutoLimit)))
		*affinity = previousAffinity
	})
	service.InitHttpClient()
	client := deepSeekFixtureClient(t)
	previousTransport := client.Transport
	t.Cleanup(func() { client.Transport = previousTransport })
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := deepSeekRoutingFixtureDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"perf_metrics_setting.enabled": "false", "quota_setting.enable_free_model_pre_consume": "false"}))
			require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1,"vip":2}`))
			require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(`{"deepseek-flash":0}`))
			user := &model.User{Username: "tier-routing-user", Password: "unused", Group: "default", Status: common.UserStatusEnabled, Quota: 1000, AffCode: "tierrouting"}
			require.NoError(t, db.Create(user).Error)
			for _, cached := range []bool{false, true} {
				for _, test := range []struct {
					name, unavailable, affinityMode                         string
					singleChannel, invalid, auto, pinned, written, canceled bool
					allFail, normalized                                     bool
					keyFailover, noGroupRouting, splitKeyGroups             bool
					mirrors, staleMode                                      bool
					retries, calls, status                                  int
				}{
					{name: "cross_channel_tiers", retries: 3, calls: 4, status: 200},
					{name: "ordered_keys_respect_group_tiers", keyFailover: true, retries: 3, calls: 4, status: 200},
					{name: "ordered_keys_fall_back_within_channel", keyFailover: true, noGroupRouting: true, singleChannel: true, retries: 3, calls: 3, status: 200},
					{name: "ordered_keys_respect_global_budget", keyFailover: true, noGroupRouting: true, singleChannel: true, retries: 1, calls: 2, status: 503},
					{name: "ordered_keys_never_repeat_after_exhaustion", keyFailover: true, noGroupRouting: true, singleChannel: true, allFail: true, retries: 5, calls: 3, status: 503},
					{name: "ordered_keys_then_lower_channel_priority", keyFailover: true, noGroupRouting: true, allFail: true, retries: 3, calls: 4, status: 200},
					{name: "ordered_keys_skip_exhausted_channel_mirrors", keyFailover: true, noGroupRouting: true, allFail: true, mirrors: true, retries: 3, calls: 3, status: 200},
					{name: "ordered_keys_use_fresh_mode_with_stale_channel_cache", keyFailover: true, noGroupRouting: true, singleChannel: true, staleMode: true, retries: 3, calls: 3, status: 200},
					{name: "ordered_keys_skip_disabled_primary", keyFailover: true, noGroupRouting: true, singleChannel: true, unavailable: "disabled", retries: 3, calls: 2, status: 200},
					{name: "ordered_keys_never_replay_written_response", keyFailover: true, noGroupRouting: true, singleChannel: true, written: true, retries: 3, calls: 1, status: 200},
					{name: "ordered_keys_never_replay_cancelled_request", keyFailover: true, noGroupRouting: true, singleChannel: true, canceled: true, retries: 3, calls: 1, status: 503},
					{name: "ordered_keys_preserve_auto_group_retry", keyFailover: true, noGroupRouting: true, singleChannel: true, auto: true, allFail: true, retries: 1, calls: 3, status: 200},
					{name: "ordered_keys_exhaustion_is_group_scoped", keyFailover: true, noGroupRouting: true, singleChannel: true, auto: true, allFail: true, splitKeyGroups: true, retries: 3, calls: 2, status: 200},
					{name: "normalized_backup_follows_all_exact_tiers", normalized: true, retries: 3, calls: 4, status: 200},
					{name: "lower_preferred_affinity_does_not_override_tier", affinityMode: "prefer", retries: 3, calls: 4, status: 200},
					{name: "strict_affinity_stays_on_bound_channel", affinityMode: "strict", retries: 3, calls: 1, status: 503},
					{name: "single_channel_tiers", singleChannel: true, retries: 3, calls: 3, status: 200},
					{name: "disabled_first_key_is_skipped", unavailable: "disabled", retries: 3, calls: 3, status: 200},
					{name: "negative_balance_key_is_skipped", unavailable: "balance", retries: 3, calls: 3, status: 200},
					{name: "failed_probe_key_is_skipped", unavailable: "probe", retries: 3, calls: 3, status: 200},
					{name: "invalid_cross_channel_respects_zero_budget", invalid: true, retries: 0, calls: 1, status: 503},
					{name: "global_retry_limit", retries: 1, calls: 2, status: 503},
					{name: "invalid_key_cannot_skip_same_tier_channel", invalid: true, retries: 3, calls: 4, status: 200},
					{name: "auto_group_stays_bound", auto: true, allFail: true, retries: 3, calls: 4, status: 503},
					{name: "single_attempt_pin", pinned: true, retries: 3, calls: 1, status: 503},
					{name: "started_response_is_not_replayed", written: true, retries: 3, calls: 1, status: 200},
					{name: "cancelled_request_is_not_replayed", canceled: true, retries: 3, calls: 1, status: 503},
				} {
					t.Run(fmt.Sprintf("cache=%t/%s", cached, test.name), func(t *testing.T) {
						common.MemoryCacheEnabled, common.RetryTimes = cached, test.retries
						requestModel := "deepseek-flash"
						if test.normalized {
							requestModel += "@thinking:on"
						}
						caseAffinity := *affinity
						t.Cleanup(func() { *affinity = caseAffinity })
						channelA := &model.Channel{Name: "tier-A", Type: constant.ChannelTypeDeepSeek, Key: "tier-key-a1\ntier-key-a2\ntier-key-a3", Models: requestModel, Group: "default", Status: common.ChannelStatusEnabled, BaseURL: common.GetPointer("https://api.deepseek.com"), ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModePolling}}
						channelB := &model.Channel{Name: "tier-B", Type: constant.ChannelTypeDeepSeek, Key: "tier-key-b1", Models: "deepseek-flash", Group: "default", Status: common.ChannelStatusEnabled, BaseURL: channelA.BaseURL}
						if test.keyFailover && !test.staleMode {
							channelA.ChannelInfo.MultiKeyMode = constant.MultiKeyModeFailover
						}
						if test.mirrors {
							channelA.SetSetting(kitdto.ChannelSettings{EndpointMode: "failover", AdditionalBaseURLs: []string{"https://key-failover-mirror.invalid"}})
						}
						if test.noGroupRouting {
							channelA.Priority, channelB.Priority = common.GetPointer(int64(20)), common.GetPointer(int64(10))
						}
						if test.splitKeyGroups {
							channelA.Group = "default,vip"
						}
						if test.invalid {
							channelA.Weight = common.GetPointer(uint(100))
							channelB.Weight = common.GetPointer(uint(0))
						}
						channels := []*model.Channel{channelA}
						if !test.singleChannel {
							channels = append(channels, channelB)
						}
						if test.auto && !test.splitKeyGroups {
							channels = append(channels, &model.Channel{Name: "other-group", Type: constant.ChannelTypeDeepSeek, Key: "other-group-key", Models: "deepseek-flash", Group: "vip", Status: common.ChannelStatusEnabled, BaseURL: channelA.BaseURL})
						}
						for _, channel := range channels {
							require.NoError(t, channel.Insert())
							t.Cleanup(func() {
								require.NoError(t, channel.Delete())
								model.InvalidateChannelProbeRouting(channel.Id)
							})
						}
						if test.keyFailover {
							channelA.ChannelInfo.KeyOrder = []string{channelA.KeyIdentity("tier-key-a2"), channelA.KeyIdentity("tier-key-a1"), channelA.KeyIdentity("tier-key-a3")}
							if test.splitKeyGroups {
								channelA.ChannelInfo.KeyGroups = map[string][]string{channelA.KeyIdentity("tier-key-a1"): {"vip"}, channelA.KeyIdentity("tier-key-a2"): {"default"}, channelA.KeyIdentity("tier-key-a3"): {"vip"}}
							}
							require.NoError(t, db.Model(channelA).Update("channel_info", channelA.ChannelInfo).Error)
						}
						order, err := model.GetGroupKeyRouting("default")
						require.NoError(t, err)
						changes := []model.GroupKeyRoutingChange{
							{ChannelID: channelA.Id, KeyIdentity: channelA.KeyIdentity("tier-key-a1"), Priority: common.GetPointer(int64(0))},
							{ChannelID: channelA.Id, KeyIdentity: channelA.KeyIdentity("tier-key-a2"), Priority: common.GetPointer(int64(0))},
							{ChannelID: channelA.Id, KeyIdentity: channelA.KeyIdentity("tier-key-a3"), Priority: common.GetPointer(int64(-2))},
						}
						if !test.singleChannel {
							priority := int64(-1)
							if test.normalized {
								priority = 100
							}
							if test.invalid {
								priority = 0
								changes[1].Priority = common.GetPointer(int64(-1))
							}
							changes = append(changes, model.GroupKeyRoutingChange{ChannelID: channelB.Id, KeyIdentity: channelB.KeyIdentity("tier-key-b1"), Priority: &priority})
						}
						if !test.noGroupRouting {
							_, err = model.SetGroupKeyRouting(model.GroupKeyRoutingUpdate{Group: "default", Revision: order.Revision, Items: changes})
							require.NoError(t, err)
						}
						switch test.unavailable {
						case "disabled":
							_, err = model.UpdateChannelStatusWithError(channelA.Id, "tier-key-a1", common.ChannelStatusManuallyDisabled, "fixture disabled")
							require.NoError(t, err)
						case "balance":
							require.NoError(t, model.RecordChannelBalanceSample(channelA, &model.ChannelBalanceSample{Success: true, KnownBalance: 2, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(float64(-1))}, {Index: 1, Balance: common.GetPointer(float64(1))}, {Index: 2, Balance: common.GetPointer(float64(1))}}}))
						case "probe":
							require.NoError(t, model.RecordChannelKeyObservation(channelA, "deepseek-flash", "tier-key-a1", time.Now().UnixMilli(), common.GetPointer(false), 503, "fixture probe failure", "probe"))
						}
						model.InitChannelCache()
						if test.staleMode {
							channelA.ChannelInfo.MultiKeyMode = constant.MultiKeyModeFailover
							require.NoError(t, db.Model(channelA).Update("channel_info", channelA.ChannelInfo).Error)
						}
						group := "default"
						if test.auto {
							group = "auto"
						}
						c, recorder := probeRoutingContext(requestModel, group)
						common.SetContextKey(c, constant.ContextKeyUserId, user.Id)
						common.SetContextKey(c, constant.ContextKeyTokenGroup, group)
						common.SetContextKey(c, constant.ContextKeyTokenCrossGroupRetry, test.auto)
						ctx, cancel := context.WithCancel(c.Request.Context())
						defer cancel()
						c.Request = c.Request.WithContext(ctx)
						if test.pinned {
							service.GetChannelConstraints(c).AddPin(dto.ChannelPin{ChannelId: channelA.Id, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt})
						}
						if test.affinityMode != "" {
							policy, err := model.BuildRequestPolicy(map[string]string{"channel_affinity_setting.enabled": "true", "channel_affinity_setting.session_mode": test.affinityMode, "channel_affinity_setting.rules": `[{"name":"session","model_regex":[".*"],"key_sources":[{"type":"request_header","key":"X-Session"}],"session_mode":"inherit"}]`})
							require.NoError(t, err)
							*affinity = policy.Affinity
							seed, _ := probeRoutingContext(requestModel, group)
							seed.Request.Header.Set("X-Session", t.Name())
							_, _ = service.GetPreferredChannelByAffinity(seed, requestModel, group)
							service.RecordChannelAffinity(seed, channelB.Id)
							t.Cleanup(func() { service.ClearCurrentChannelAffinityCache(seed) })
							c.Request.Header.Set("X-Session", t.Name())
						}
						var used []string
						client.Transport = channelProbeTestTransport(func(request *http.Request) (*http.Response, error) {
							key := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
							used = append(used, key)
							if test.written {
								c.Writer.WriteHeaderNow()
							}
							if test.canceled {
								cancel()
							}
							status := http.StatusServiceUnavailable
							body := `{"error":{"type":"server_error","message":"fixture tier unavailable"}}`
							if test.invalid {
								status = http.StatusUnauthorized
								body = `{"error":{"message":"Authentication Fails, Your api key: ****test is invalid","type":"authentication_error","code":"invalid_request_error"}}`
							}
							if (key == "tier-key-a3" && !test.allFail && !test.normalized) || key == "other-group-key" || (test.normalized && key == "tier-key-b1") || (test.noGroupRouting && !test.singleChannel && key == "tier-key-b1") || (test.splitKeyGroups && key == "tier-key-a1") {
								status = http.StatusOK
								body = `{"id":"chat_fixture","model":"deepseek-flash","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`
							}
							return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
						})
						selected, _, selectErr := service.SelectChannelForRequest(c, requestModel, &service.RetryParam{Ctx: c, TokenGroup: group, ModelName: requestModel, Retry: common.GetPointer(0)})
						require.Nil(t, selectErr)
						require.NotNil(t, selected)
						if test.affinityMode == "prefer" {
							assert.Equal(t, channelA.Id, selected.Id)
							assert.False(t, service.ShouldSkipRetryAfterChannelAffinityFailure(c))
							_, logged := c.Get("channel_affinity_log_info")
							assert.False(t, logged, "the unused affinity channel must not be recorded as selected")
						}
						require.Nil(t, middleware.SetupContextForSelectedChannel(c, selected, requestModel))
						Relay(c, types.RelayFormatOpenAI)
						assert.Equal(t, test.status, recorder.Code, recorder.Body.String())
						require.Len(t, used, test.calls)
						if !test.noGroupRouting {
							assert.NotContains(t, used, "other-group-key", "fallback must never switch to a different billing group")
						}
						if test.keyFailover {
							expected := []string{"tier-key-a2", "tier-key-a1", "tier-key-a3"}
							if test.splitKeyGroups {
								expected = []string{"tier-key-a2", "tier-key-a1"}
							} else if test.mirrors {
								expected = []string{"tier-key-a2", "tier-key-a2", "tier-key-b1"}
							} else if test.auto {
								expected = []string{"tier-key-a2", "tier-key-a1", "other-group-key"}
							} else if !test.noGroupRouting {
								expected = []string{"tier-key-a2", "tier-key-a1", "tier-key-b1", "tier-key-a3"}
							} else if !test.singleChannel {
								expected = append(expected, "tier-key-b1")
							} else if test.unavailable != "" {
								expected = []string{"tier-key-a2", "tier-key-a3"}
							}
							assert.Equal(t, expected[:test.calls], used)
							return
						}
						if test.normalized {
							assert.Equal(t, []string{"tier-key-a1", "tier-key-a2", "tier-key-a3", "tier-key-b1"}, used)
							return
						}
						if test.affinityMode == "strict" {
							assert.Equal(t, []string{"tier-key-b1"}, used)
							return
						}
						if test.unavailable != "" {
							assert.Equal(t, []string{"tier-key-a2", "tier-key-b1", "tier-key-a3"}, used)
							return
						}
						if len(used) >= 2 {
							firstTier := []string{"tier-key-a1", "tier-key-a2"}
							if test.invalid {
								firstTier[1] = "tier-key-b1"
							}
							assert.ElementsMatch(t, firstTier, used[:2], "all first-tier keys must precede any backup")
						}
						if len(used) == 4 {
							middle := "tier-key-b1"
							if test.invalid {
								middle = "tier-key-a2"
							}
							assert.Equal(t, middle, used[2])
							assert.Equal(t, "tier-key-a3", used[3])
						}
					})
				}
			}
		})
	}
}

func TestDeepSeekInvalidKeyFailoverDatabaseMatrix(t *testing.T) {
	require.NoError(t, i18n.Init())
	previousRetries, previousDisable := common.RetryTimes, common.AutomaticDisableChannelEnabled
	previousCount, previousLogs, previousTrace := constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled
	previousErrorLogs := constant.ErrorLogEnabled
	common.RetryTimes, common.AutomaticDisableChannelEnabled = 0, false
	constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled = false, false, false, false
	t.Cleanup(func() {
		common.RetryTimes, common.AutomaticDisableChannelEnabled = previousRetries, previousDisable
		constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled = previousCount, previousLogs, previousTrace, previousErrorLogs
	})
	service.InitHttpClient()
	dsClient := deepSeekFixtureClient(t)
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := deepSeekRoutingFixtureDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"perf_metrics_setting.enabled": "false", "quota_setting.enable_free_model_pre_consume": "false"}))
			require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1,"fallback":1}`))
			require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(`{"deepseek-flash":0}`))
			user := &model.User{Username: "invalid-key-user", Password: "unused", Group: "default", Status: common.UserStatusEnabled, Quota: 1000, AffCode: "badkey"}
			require.NoError(t, db.Create(user).Error)
			for _, cached := range []bool{false, true} {
				for _, test := range []struct {
					name                                            string
					chat, duplicate, allBad, single, strict         bool
					cancel, written, changed, custom, otherProvider bool
					groupRestricted, autoGroup                      bool
					wantCalls, wantStatus, wantDisabled, retries    int
				}{
					{name: "responses_zero_global_retries", wantCalls: 2, wantStatus: 200, wantDisabled: 1},
					{name: "auto_group_keeps_selected_group_on_key_retry", autoGroup: true, wantCalls: 2, wantStatus: 200, wantDisabled: 1},
					{name: "auto_group_rejects_key_for_another_group", autoGroup: true, groupRestricted: true, wantCalls: 1, wantStatus: 503, wantDisabled: 1},
					{name: "chat_zero_global_retries", chat: true, wantCalls: 2, wantStatus: 200, wantDisabled: 1},
					{name: "duplicate_physical_key", duplicate: true, wantCalls: 2, wantStatus: 200, wantDisabled: 2},
					{name: "all_keys_rejected", allBad: true, wantCalls: 2, wantStatus: 503, wantDisabled: 2},
					{name: "exhausted_keys_use_cross_channel_budget", allBad: true, retries: 3, wantCalls: 3, wantStatus: 200, wantDisabled: 2},
					{name: "single_attempt_pin", single: true, wantCalls: 1, wantStatus: 503, wantDisabled: 1},
					{name: "strict_same_channel", strict: true, wantCalls: 2, wantStatus: 200, wantDisabled: 1},
					{name: "remaining_key_not_allowed_for_group", groupRestricted: true, wantCalls: 1, wantStatus: 503, wantDisabled: 1},
					{name: "client_cancelled", cancel: true, wantCalls: 1, wantStatus: 503, wantDisabled: 1},
					{name: "response_already_written", written: true, wantCalls: 1, wantStatus: 200, wantDisabled: 1},
					{name: "account_changed_during_request", changed: true, wantCalls: 1, wantStatus: 503},
					{name: "custom_endpoint_unchanged", custom: true, wantCalls: 1, wantStatus: 401},
					{name: "other_provider_unchanged", otherProvider: true, wantCalls: 1, wantStatus: 401},
				} {
					t.Run(fmt.Sprintf("cache=%t/%s", cached, test.name), func(t *testing.T) {
						common.MemoryCacheEnabled = cached
						common.RetryTimes = test.retries
						keys := "fixture-invalid-key\nfixture-healthy-key"
						if test.duplicate {
							keys = "fixture-invalid-key\nfixture-invalid-key\nfixture-healthy-key"
						}
						channel := &model.Channel{Type: constant.ChannelTypeDeepSeek, Key: keys, Models: "deepseek-flash", Group: "default", Status: common.ChannelStatusEnabled, AutoBan: common.GetPointer(1), BaseURL: common.GetPointer("https://api.deepseek.com"), ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: len(strings.Split(keys, "\n")), MultiKeyMode: constant.MultiKeyModePolling}}
						if test.custom {
							channel.BaseURL = common.GetPointer("https://custom.invalid")
						}
						if test.otherProvider {
							channel.Type = constant.ChannelTypeOpenAI
						}
						if test.groupRestricted {
							channel.Group = "default,vip"
						}
						if test.retries > 0 {
							channel.Group = "fallback"
						}
						require.NoError(t, channel.Insert())
						if test.groupRestricted {
							require.NoError(t, model.SetChannelKeyGroups(channel.Id, 1, channel.KeyIdentity("fixture-healthy-key"), []string{"vip"}))
						}
						if test.retries > 0 {
							fallback := &model.Channel{Type: constant.ChannelTypeDeepSeek, Key: "fixture-fallback-key", Models: "deepseek-flash", Group: channel.Group, Status: common.ChannelStatusEnabled, BaseURL: channel.BaseURL}
							require.NoError(t, fallback.Insert())
							t.Cleanup(func() {
								require.NoError(t, db.Delete(fallback).Error)
								require.NoError(t, db.Where("channel_id = ?", fallback.Id).Delete(&model.Ability{}).Error)
							})
						}
						model.InitChannelCache()
						t.Cleanup(func() { model.InvalidateChannelProbeRouting(channel.Id) })
						usingGroup := channel.GetGroups()[0]
						c, recorder := probeRoutingContext("deepseek-flash", usingGroup)
						format := types.RelayFormatOpenAI
						if !test.chat {
							format = types.RelayFormatOpenAIResponses
							c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"deepseek-flash","input":"hello"}`))
							c.Request.Header.Set("Content-Type", "application/json")
						}
						ctx, cancel := context.WithCancel(c.Request.Context())
						defer cancel()
						c.Request = c.Request.WithContext(ctx)
						common.SetContextKey(c, constant.ContextKeyUserId, user.Id)
						common.SetContextKey(c, constant.ContextKeyTokenGroup, usingGroup)
						if test.autoGroup {
							common.SetContextKey(c, constant.ContextKeyUsingGroup, "auto")
							common.SetContextKey(c, constant.ContextKeyTokenGroup, "auto")
							common.SetContextKey(c, constant.ContextKeyAutoGroup, usingGroup)
						}
						if test.single {
							service.GetChannelConstraints(c).AddPin(dto.ChannelPin{ChannelId: channel.Id, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt})
						}
						if test.strict {
							service.RequestPolicy(c).SessionMode = "strict"
							c.Set("channel_affinity_skip_retry_on_failure", true)
							require.True(t, service.ShouldSkipRetryAfterChannelAffinityFailure(c))
						}
						var used []string
						client := dsClient
						if test.otherProvider {
							client = service.GetHttpClient()
						}
						previousTransport := client.Transport
						t.Cleanup(func() { client.Transport = previousTransport })
						client.Transport = channelProbeTestTransport(func(request *http.Request) (*http.Response, error) {
							key := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
							used = append(used, key)
							if len(used) == 1 {
								if test.changed {
									require.NoError(t, db.Model(channel).Update("base_url", "https://replacement.invalid").Error)
								}
								if test.cancel {
									cancel()
								}
								if test.written {
									c.Writer.WriteHeaderNow()
								}
							}
							status := http.StatusOK
							body := `{"id":"resp_fixture","object":"response","status":"completed","model":"deepseek-flash","output":[{"id":"msg_fixture","type":"message","role":"assistant","content":[{"type":"output_text","text":"OK"}]}],"usage":{"input_tokens":5,"output_tokens":2,"total_tokens":7}}`
							if test.chat {
								body = `{"id":"chat_fixture","model":"deepseek-flash","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`
							}
							if key == "fixture-invalid-key" || (test.allBad && key != "fixture-fallback-key") {
								status = http.StatusUnauthorized
								body = `{"error":{"message":"Authentication Fails, Your api key: ****test is invalid","type":"authentication_error","code":"invalid_request_error"}}`
							}
							return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
						})
						require.Nil(t, middleware.SetupContextForSelectedChannel(c, channel, "deepseek-flash"))
						Relay(c, format)
						assert.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
						require.Len(t, used, test.wantCalls)
						assert.Equal(t, "fixture-invalid-key", used[0])
						if len(used) > 1 {
							assert.Equal(t, "fixture-healthy-key", used[1])
						}
						if test.retries > 0 {
							assert.Equal(t, "fixture-fallback-key", used[2])
						}
						stored, err := model.GetChannelById(channel.Id, true)
						require.NoError(t, err)
						assert.Len(t, stored.ChannelInfo.MultiKeyStatusList, test.wantDisabled)
						if test.allBad {
							assert.Equal(t, common.ChannelStatusAutoDisabled, stored.Status)
						} else {
							assert.Equal(t, common.ChannelStatusEnabled, stored.Status)
						}
						if test.wantStatus == 200 && !test.written && !test.allBad {
							assert.Contains(t, recorder.Body.String(), "OK")
							assert.Equal(t, []string{fmt.Sprint(channel.Id), fmt.Sprint(channel.Id)}, c.GetStringSlice("use_channel"))
							for range 2 {
								key, _, apiErr := stored.GetNextRelayKeyForModel("deepseek-flash", false, "default")
								require.Nil(t, apiErr)
								assert.Equal(t, "fixture-healthy-key", key, "later requests must not revive the invalid credential")
							}
						}
						assert.NotContains(t, recorder.Body.String(), "fixture-invalid-key")
					})
				}
			}
		})
	}
}

func TestChannelEndpointExhaustionLanguage(t *testing.T) {
	require.NoError(t, i18n.Init())
	for _, test := range []struct{ language, message string }{
		{"en", "No channel request address is available"},
		{"zh-CN", "没有可用的渠道请求地址"},
		{"zh-TW", "沒有可用的渠道請求位址"},
	} {
		t.Run(test.language, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			c.Request.Header.Set("Accept-Language", test.language)
			channel := &model.Channel{Id: -1, BaseURL: common.GetPointer("https://exhaustion-primary.invalid")}
			channel.SetSetting(kitdto.ChannelSettings{EndpointMode: "failover", AdditionalBaseURLs: []string{"https://exhaustion-backup.invalid"}})
			common.SetContextKey(c, constant.ContextKeyChannelId, channel.Id)
			for attempt := range 2 {
				endpoint, err := service.SelectChannelEndpoint(c, channel)
				require.NoError(t, err)
				target, err := url.Parse(endpoint + "/v1/chat/completions")
				require.NoError(t, err)
				service.RecordChannelEndpointRequest(c, target)
				failed, retry := service.FailChannelEndpoint(c, channel, types.NewErrorWithStatusCode(errors.New("fixture mirror unavailable"), types.ErrorCodeDoRequestFailed, http.StatusBadGateway))
				assert.True(t, failed)
				assert.Equal(t, attempt == 0, retry)
			}
			_, err := service.SelectChannelEndpoint(c, channel)
			assert.EqualError(t, err, test.message)
		})
	}
}

func TestChannelEndpointFailover(t *testing.T) {
	require.NoError(t, i18n.Init())
	db := modelManagementDB(t, "sqlite", "")
	require.NoError(t, db.AutoMigrate(&model.PerfMetric{}, &model.ChannelPerfMetric{}, &model.ChannelModelActivity{}, &model.ChannelBalanceSample{}, &model.Log{}))
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"perf_metrics_setting.enabled": "false", "quota_setting.enable_free_model_pre_consume": "false"}))
	require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1}`))
	require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(`{"deepseek-flash":0}`))
	previousRetries, previousDisable := common.RetryTimes, common.AutomaticDisableChannelEnabled
	previousCount, previousLogs, previousTrace, previousErrors := constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled
	common.RetryTimes, common.AutomaticDisableChannelEnabled = 0, false
	constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled = false, false, false, false
	t.Cleanup(func() {
		common.RetryTimes, common.AutomaticDisableChannelEnabled = previousRetries, previousDisable
		constant.CountToken, common.LogConsumeEnabled, common.RequestTraceEnabled, constant.ErrorLogEnabled = previousCount, previousLogs, previousTrace, previousErrors
	})
	service.InitHttpClient()
	client := service.GetHttpClient()
	previousTransport := client.Transport
	t.Cleanup(func() { client.Transport = previousTransport })
	user := &model.User{Username: "mirror-user", Password: "unused", Group: "default", Status: common.UserStatusEnabled, Quota: 1000, AffCode: "mirror"}
	require.NoError(t, db.Create(user).Error)
	for _, test := range []struct {
		name                                                                    string
		status                                                                  int
		network, allFailed, single, cancel, written, absolute, probe, scheduled bool
		wantCalls, wantStatus                                                   int
	}{
		{name: "primary_503", status: 503, wantCalls: 2, wantStatus: 200},
		{name: "network_error", network: true, wantCalls: 2, wantStatus: 200},
		{name: "all_mirrors_failed", status: 502, allFailed: true, wantCalls: 2, wantStatus: 502},
		{name: "rate_limit_not_mirror_failure", status: 429, wantCalls: 1, wantStatus: 429},
		{name: "business_error_not_mirror_failure", status: 400, wantCalls: 1, wantStatus: 400},
		{name: "explicit_single_attempt", status: 503, single: true, wantCalls: 1, wantStatus: 503},
		{name: "cancelled", status: 503, cancel: true, wantCalls: 1, wantStatus: 503},
		{name: "already_written", status: 503, written: true, wantCalls: 1, wantStatus: 200},
		{name: "absolute_route_not_attributed", status: 503, absolute: true, wantCalls: 1, wantStatus: 503},
		{name: "manual_probe_uses_backup", status: 503, probe: true, wantCalls: 2, wantStatus: 200},
		{name: "scheduled_probe_uses_backup", status: 503, probe: true, scheduled: true, wantCalls: 2, wantStatus: 200},
	} {
		t.Run(test.name, func(t *testing.T) {
			primary, backup := "https://"+test.name+".primary.invalid", "https://"+test.name+".backup.invalid"
			settings := kitdto.ChannelSettings{EndpointMode: "failover", AdditionalBaseURLs: []string{backup}}
			channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Key: "mirror-key\nmirror-key", Models: "deepseek-flash", Group: "default", Status: common.ChannelStatusEnabled, BaseURL: &primary, ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyMode: constant.MultiKeyModePolling}}
			if test.probe {
				channel.Key, channel.ChannelInfo = "mirror-key", model.ChannelInfo{}
			}
			if test.absolute {
				channel.Type = constant.ChannelTypeAdvancedCustom
				channel.SetOtherSettings(kitdto.ChannelOtherSettings{AdvancedCustom: &kitdto.AdvancedCustomConfig{Routes: []kitdto.AdvancedCustomRoute{{IncomingPath: "/v1/chat/completions", UpstreamPath: primary + "/v1/chat/completions", Converter: "none"}}}})
			}
			encoded, err := common.Marshal(settings)
			require.NoError(t, err)
			channel.Setting = common.GetPointer(string(encoded))
			require.NoError(t, channel.Insert())
			model.InitChannelCache()
			c, recorder := probeRoutingContext("deepseek-flash", "default")
			common.SetContextKey(c, constant.ContextKeyUserId, user.Id)
			common.SetContextKey(c, constant.ContextKeyTokenGroup, "default")
			ctx, cancel := context.WithCancel(c.Request.Context())
			defer cancel()
			c.Request = c.Request.WithContext(ctx)
			if test.single {
				service.GetChannelConstraints(c).AddPin(dto.ChannelPin{ChannelId: channel.Id, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt})
			}
			var targets, keys []string
			client.Transport = channelProbeTestTransport(func(request *http.Request) (*http.Response, error) {
				targets = append(targets, request.URL.Scheme+"://"+request.URL.Host)
				keys = append(keys, request.Header.Get("Authorization"))
				if test.cancel {
					cancel()
				}
				if test.written {
					c.Writer.WriteHeaderNow()
				}
				status := http.StatusOK
				body := `{"id":"chat_fixture","model":"deepseek-flash","object":"chat.completion","choices":[{"index":0,"message":{"role":"assistant","content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":5,"completion_tokens":2,"total_tokens":7}}`
				if request.URL.Host == strings.TrimPrefix(primary, "https://") || test.allFailed {
					if test.network {
						return nil, errors.New("fixture connection failure")
					}
					status, body = test.status, `{"error":{"type":"server_error","message":"fixture upstream unavailable"}}`
				}
				return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(body)), Request: request}, nil
			})
			if test.probe {
				probeCtx := context.Background()
				if test.scheduled {
					probeCtx = context.WithValue(probeCtx, channelIdleProbeIntervalKey{}, time.Minute)
				}
				result := testChannelModel(probeCtx, channel, user.Id, "deepseek-flash", "", false)
				require.NoError(t, result.localErr)
				require.Nil(t, result.newAPIError)
				require.NotNil(t, result.sample)
				assert.True(t, result.sample.Success, "only the final successful mirror outcome may be published")
				assert.Nil(t, channel.RelayCredentialProbeError("deepseek-flash", "mirror-key"), "the failed primary must not gate the healthy credential")
			} else {
				require.Nil(t, middleware.SetupContextForSelectedChannel(c, channel, "deepseek-flash"))
				Relay(c, types.RelayFormatOpenAI)
				assert.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
			}
			require.Len(t, targets, test.wantCalls)
			assert.Equal(t, primary, targets[0])
			if test.wantCalls == 2 {
				assert.Equal(t, backup, targets[1])
				assert.Equal(t, keys[0], keys[1], "the same key may be used at a different mirror")
			}
			if test.wantStatus == 200 && !test.written {
				next, _ := probeRoutingContext("deepseek-flash", "default")
				selected, err := service.SelectChannelEndpoint(next, channel)
				require.NoError(t, err)
				assert.Equal(t, backup, selected, "new requests temporarily avoid the failed primary")
			}
		})
	}
}

func TestGroupScopedCredentialAvailability(t *testing.T) {
	require.NoError(t, i18n.Init())
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			require.NoError(t, db.AutoMigrate(&model.ChannelModelActivity{}, &model.ChannelBalanceSample{}))
			previousGroups, previousRatios := setting.UserUsableGroups2JSONString(), ratio_setting.GroupRatio2JSONString()
			previousLimit := setting.GetMaxTokenAutoGroups()
			affinity := operation_setting.GetChannelAffinitySetting()
			previousAffinity := *affinity
			t.Cleanup(func() {
				require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(previousGroups))
				require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(previousRatios))
				require.NoError(t, setting.UpdateMaxTokenAutoGroups(fmt.Sprint(previousLimit)))
				*affinity = previousAffinity
			})
			require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(`{"default":"Default","vip":"VIP"}`))
			require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1,"vip":1}`))
			require.NoError(t, setting.UpdateMaxTokenAutoGroups("2"))
			for _, cached := range []bool{false, true} {
				for _, failure := range []string{"disabled", "balance", "probe"} {
					t.Run(fmt.Sprintf("cache=%t/%s", cached, failure), func(t *testing.T) {
						common.MemoryCacheEnabled = cached
						name := fmt.Sprintf("group-health-%t-%s", cached, failure)
						channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Key: "group-default-key\ngroup-vip-key", Models: name, Group: "default,vip", Status: common.ChannelStatusEnabled, Priority: common.GetPointer(int64(20)), ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyMode: constant.MultiKeyModePolling}}
						require.NoError(t, channel.Insert())
						require.NoError(t, model.SetChannelKeyGroups(channel.Id, 0, channel.KeyIdentity("group-default-key"), []string{"default"}))
						require.NoError(t, model.SetChannelKeyGroups(channel.Id, 1, channel.KeyIdentity("group-vip-key"), []string{"vip"}))
						var err error
						channel, err = model.GetChannelById(channel.Id, true)
						require.NoError(t, err)
						switch failure {
						case "disabled":
							_, err = model.UpdateChannelStatusWithError(channel.Id, "group-default-key", common.ChannelStatusAutoDisabled, "fixture invalid credential")
							require.NoError(t, err)
						case "balance":
							require.NoError(t, model.RecordChannelBalanceSample(channel, &model.ChannelBalanceSample{Success: true, KnownBalance: 2, KeyBalances: []model.ChannelKeyBalance{{Index: 0, Balance: common.GetPointer(float64(-1))}, {Index: 1, Balance: common.GetPointer(float64(1))}}}))
						case "probe":
							require.NoError(t, model.RecordChannelKeyObservation(channel, name, "group-default-key", time.Now().UnixMilli(), common.GetPointer(false), 503, "default credential unavailable", "probe"))
						}
						model.InitChannelCache()
						for _, routing := range []string{"ordinary", "pin", "strict_affinity"} {
							affinity.Enabled = false
							c, _ := probeRoutingContext(name, "auto")
							if routing == "pin" {
								service.GetChannelConstraints(c).AddPin(dto.ChannelPin{ChannelId: channel.Id, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt})
							}
							if routing == "strict_affinity" {
								policy, err := model.BuildRequestPolicy(map[string]string{"channel_affinity_setting.enabled": "true", "channel_affinity_setting.session_mode": "strict", "channel_affinity_setting.rules": `[{"name":"session","model_regex":[".*"],"key_sources":[{"type":"request_header","key":"X-Session"}],"session_mode":"inherit"}]`})
								require.NoError(t, err)
								*affinity = policy.Affinity
								seed, _ := probeRoutingContext(name, "auto")
								seed.Request.Header.Set("X-Session", t.Name())
								_, _ = service.GetPreferredChannelByAffinity(seed, name, "auto")
								service.RecordChannelAffinity(seed, channel.Id)
								c.Request.Header.Set("X-Session", t.Name())
								t.Cleanup(func() { service.ClearCurrentChannelAffinityCache(seed) })
							}
							selected, group, selectErr := service.SelectChannelForRequest(c, name, &service.RetryParam{Ctx: c, ModelName: name, TokenGroup: "auto", Retry: common.GetPointer(0)})
							require.Nil(t, selectErr, routing)
							require.NotNil(t, selected, routing)
							assert.Equal(t, channel.Id, selected.Id, routing)
							assert.Equal(t, "vip", group, routing)
							require.Nil(t, middleware.SetupContextForSelectedChannel(c, selected, name), routing)
							assert.Equal(t, "group-vip-key", common.GetContextKeyString(c, constant.ContextKeyChannelKey), routing)
						}
						affinity.Enabled = false
						fallback := &model.Channel{Type: constant.ChannelTypeOpenAI, Key: "other-default-key", Models: name, Group: "default", Status: common.ChannelStatusEnabled}
						require.NoError(t, fallback.Insert())
						model.InitChannelCache()
						selected, err := model.GetRandomSatisfiedChannel("default", name, 0, nil)
						require.NoError(t, err)
						require.NotNil(t, selected)
						assert.Equal(t, fallback.Id, selected.Id, "a higher priority channel with no usable key in this group must not mask a healthy channel")
						var abilities int64
						require.NoError(t, db.Model(&model.Ability{}).Where("channel_id = ? and enabled = ?", channel.Id, true).Count(&abilities).Error)
						assert.EqualValues(t, 2, abilities, "temporary health must not remove either group's catalog permission")
					})
				}
			}
		})
	}
}

func TestConcurrentKeySuccessRespectsProbe(t *testing.T) {
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env + " to run this database")
			}
			db := modelManagementDB(t, dialect.kind, os.Getenv(dialect.env))
			channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Key: "fixture-key-success", Models: "flash"}
			require.NoError(t, db.Create(channel).Error)
			t.Cleanup(func() { model.InvalidateChannelProbeRouting(channel.Id) })
			const alias = "flash@effort:high"
			const newest = 1000
			results := make(chan error, newest+1)
			start := make(chan struct{})
			for call := 1; call <= newest; call++ {
				go func() {
					<-start
					code := 200
					if call == newest {
						code = 201
					}
					results <- model.RecordChannelKeyObservation(channel, alias, channel.Key, int64(call), common.GetPointer(true), code, "", "request")
				}()
			}
			go func() {
				<-start
				results <- model.RecordChannelKeyObservation(channel, "flash", channel.Key, newest, common.GetPointer(false), 503, "unavailable", "probe")
			}()
			close(start)
			var firstError error
			for range cap(results) {
				if err := <-results; err != nil && firstError == nil {
					firstError = err
				}
			}
			require.NoError(t, firstError)
			rows, err := model.GetChannelKeyObservations([]int{channel.Id}, alias)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			assert.EqualValues(t, newest, rows[0].ObservedAt)
			assert.Equal(t, 201, rows[0].StatusCode)
			model.InvalidateChannelProbeRouting(channel.Id)
			require.NotNil(t, channel.RelayProbeError(alias, nil), "the probe wins the tie regardless of commit order")
			require.NoError(t, model.RecordChannelKeyObservation(channel, alias, channel.Key, newest+1, common.GetPointer(false), 502, "request failed", "request"))
			require.NotNil(t, channel.RelayProbeError(alias, nil))
			require.NoError(t, model.RecordChannelKeyObservation(channel, alias, channel.Key, newest+2, common.GetPointer(true), 200, "", "request"))
			require.Nil(t, channel.RelayProbeError(alias, nil), "later success immediately recovers the shared route")
		})
	}
}

func TestSQLiteKeyObservationPreservesConcurrentProbe(t *testing.T) {
	db := modelManagementDB(t, "sqlite", "")
	require.NoError(t, db.Exec("PRAGMA journal_mode=WAL").Error)
	replica, err := gorm.Open(sqlite.Open(common.SQLitePath), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := replica.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
	channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Key: "fixture-key", Models: "flash"}
	require.NoError(t, db.Create(channel).Error)
	t.Cleanup(func() { model.InvalidateChannelProbeRouting(channel.Id) })
	id, err := model.ChannelKeyObservationID(channel, "flash", channel.Key)
	require.NoError(t, err)

	// An older replica commits its probe between the compatibility read and
	// the first write. SQLite must discard that read snapshot and see the probe.
	wroteProbe := false
	require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:concurrent_probe", func(tx *gorm.DB) {
		if _, inTransaction := tx.Statement.ConnPool.(gorm.TxCommitter); !inTransaction || wroteProbe {
			return
		}
		wroteProbe = true
		tx.AddError(replica.Create(&model.ChannelKeyObservation{
			ID: id, ChannelID: channel.Id, ModelName: "flash", ObservedAt: 10,
			Success: false, StatusCode: 503, ErrorText: "probe unavailable", Source: "probe",
		}).Error)
	}))
	require.NoError(t, model.RecordChannelKeyObservation(channel, "flash", channel.Key, 20, common.GetPointer(false), 502, "request failed", "request"))
	require.True(t, wroteProbe)
	rows, err := model.GetChannelKeyObservations([]int{channel.Id}, "flash")
	require.NoError(t, err)
	require.Len(t, rows, 1)
	assert.EqualValues(t, 20, rows[0].ObservedAt)
	assert.Equal(t, "request", rows[0].Source)
	model.InvalidateChannelProbeRouting(channel.Id)
	blocked := channel.RelayCredentialProbeError("flash", channel.Key)
	require.NotNil(t, blocked)
	assert.EqualValues(t, 10, blocked.ObservedAt)
	assert.Equal(t, 503, blocked.StatusCode)
}

func TestSQLiteKeyObservationRetriesBusyCommit(t *testing.T) {
	db := modelManagementDB(t, "sqlite", "")
	pool, err := db.DB()
	require.NoError(t, err)
	pool.SetMaxOpenConns(1)
	require.NoError(t, db.Exec("PRAGMA busy_timeout=0").Error)
	channel := &model.Channel{Type: constant.ChannelTypeOpenAI, Key: "fixture-key", Models: "flash"}
	require.NoError(t, db.Create(channel).Error)
	t.Cleanup(func() { model.InvalidateChannelProbeRouting(channel.Id) })

	replica, err := gorm.Open(sqlite.Open(common.SQLitePath), &gorm.Config{})
	require.NoError(t, err)
	readerPool, err := replica.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, readerPool.Close()) })
	reader := replica.Begin()
	require.NoError(t, reader.Error)
	defer reader.Rollback()
	var rows int64
	require.NoError(t, reader.Model(&model.ChannelKeyObservation{}).Count(&rows).Error)

	// A rollback-journal reader can coexist with the write, but prevents its
	// commit. Release the reader once the observation retries on the same pool.
	writes := 0
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:release_reader", func(tx *gorm.DB) {
		writes++
		if writes == 2 {
			tx.AddError(reader.Rollback().Error)
		}
	}))
	require.NoError(t, model.RecordChannelKeyObservation(channel, "flash", channel.Key, 20, common.GetPointer(false), 502, "request failed", "request"))
	observations, err := model.GetChannelKeyObservations([]int{channel.Id}, "flash")
	require.NoError(t, err)
	require.Len(t, observations, 1)
	assert.EqualValues(t, 20, observations[0].ObservedAt)
	assert.Equal(t, 502, observations[0].StatusCode)
}

func TestChannelProbeRoutingDatabaseMatrix(t *testing.T) {
	require.NoError(t, i18n.Init())
	for _, dialect := range []struct{ kind, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.kind, func(t *testing.T) {
			dsn := os.Getenv(dialect.env)
			if dialect.env != "" && dsn == "" {
				t.Skipf("%s not configured", dialect.env)
			}
			db := modelManagementDB(t, dialect.kind, dsn)
			require.NoError(t, db.AutoMigrate(&model.ChannelModelActivity{}))
			groups, ratios := setting.UserUsableGroups2JSONString(), ratio_setting.GroupRatio2JSONString()
			previousMaxGroups := setting.GetMaxTokenAutoGroups()
			affinity := operation_setting.GetChannelAffinitySetting()
			previousAffinity, previousDisable := *affinity, common.AutomaticDisableChannelEnabled
			t.Cleanup(func() {
				require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(groups))
				require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(ratios))
				require.NoError(t, setting.UpdateMaxTokenAutoGroups(fmt.Sprint(previousMaxGroups)))
				*affinity, common.AutomaticDisableChannelEnabled = previousAffinity, previousDisable
			})
			require.NoError(t, setting.UpdateUserUsableGroupsByJSONString(`{"default":"Default","vip":"VIP"}`))
			require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1,"vip":1}`))
			require.NoError(t, setting.UpdateMaxTokenAutoGroups("2"))
			affinity.Enabled = false
			common.AutomaticDisableChannelEnabled = true
			for _, cached := range []bool{false, true} {
				t.Run(fmt.Sprintf("cache=%t", cached), func(t *testing.T) {
					common.MemoryCacheEnabled = cached
					name := fmt.Sprintf("probe-routing-%t", cached)
					otherModel := name + "-other"
					channels := []model.Channel{
						{Name: "private-high-channel", Key: "private-high-key", Type: constant.ChannelTypeOpenAI, Status: common.ChannelStatusEnabled, Group: "default", Models: name + "," + otherModel, Priority: common.GetPointer(int64(20)), AutoBan: common.GetPointer(1)},
						{Name: "private-multi-channel", Key: "private-failed-key\nprivate-healthy-key", Type: constant.ChannelTypeOpenAI, Status: common.ChannelStatusEnabled, Group: "default", Models: name + "," + otherModel, Priority: common.GetPointer(int64(10)), ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyMode: constant.MultiKeyModePolling}},
						{Name: "private-vip-channel", Key: "private-vip-key", Type: constant.ChannelTypeOpenAI, Status: common.ChannelStatusEnabled, Group: "vip", Models: name, Priority: common.GetPointer(int64(1))},
					}
					for index := range channels {
						require.NoError(t, db.Create(&channels[index]).Error)
						require.NoError(t, channels[index].AddAbilities(db))
						t.Cleanup(func() { model.InvalidateChannelProbeRouting(channels[index].Id) })
					}
					high, multi, vip := &channels[0], &channels[1], &channels[2]
					model.InitChannelCache()
					// An old failure must not expire just because the probe interval elapsed.
					at := time.Now().Add(-24 * time.Hour).UnixMilli()
					require.NoError(t, model.RecordChannelKeyObservation(high, name, high.Key, at+100, common.GetPointer(false), 429, "rate limited: "+high.Key, "probe"))
					require.NoError(t, model.RecordChannelKeyObservation(multi, name, "private-failed-key", at+101, common.GetPointer(false), 502, "first key unavailable", "probe"))

					t.Run("candidate_and_key_selection", func(t *testing.T) {
						selected, err := model.GetRandomSatisfiedChannel("default", name, 0, nil)
						require.NoError(t, err)
						require.NotNil(t, selected)
						assert.Equal(t, multi.Id, selected.Id, "skip the failed higher-priority channel")
						for range 2 {
							key, index, apiErr := selected.GetNextRelayKeyForModel(name, false)
							require.Nil(t, apiErr)
							assert.Equal(t, "private-healthy-key", key)
							assert.Equal(t, 1, index)
						}
						c, _ := probeRoutingContext(name, "default")
						requireProbeRoutingError(t, middleware.SetupContextForSelectedChannel(c, high, name), "rate limited: [redacted]")
						assert.False(t, service.ShouldRetryRelayError(c, high.RelayProbeError(name, nil).NewAPIError(), 2))
						require.Nil(t, middleware.SetupContextForSelectedChannel(c, high, name, true), "manual testing must be able to recover the blocked key")
						assert.Equal(t, high.Key, common.GetContextKeyString(c, constant.ContextKeyChannelKey))
						key, _, apiErr := high.GetNextRelayKeyForModel(name, true)
						require.Nil(t, apiErr, "an ordinary text probe does not describe the batch endpoint")
						assert.Equal(t, high.Key, key)
						assert.Nil(t, high.RelayProbeError(name, []dto.ChannelFilter{{Kind: dto.FilterBatchCapable}}))
						selected, err = model.GetRandomSatisfiedChannel("default", otherModel, 0, nil)
						require.NoError(t, err)
						require.NotNil(t, selected)
						assert.Equal(t, high.Id, selected.Id, "failure is scoped to the requested model")
						assert.NotNil(t, high.RelayProbeError(name+"@effort:high", nil), "modifiers must not bypass the base model's probe")
						exactModel := *high
						exactModel.Models += "," + name + "@effort:high"
						assert.Nil(t, exactModel.RelayProbeError(name+"@effort:high", nil), "an explicitly configured variant has its own probe identity")
						require.NoError(t, model.RecordChannelKeyObservation(multi, otherModel, "private-healthy-key", at+105, common.GetPointer(false), 500, "ordinary failure", "request"))
						assert.Nil(t, multi.RelayCredentialProbeError(otherModel, "private-healthy-key"), "request failures alone do not establish a probe gate")
						blockedCopy := *multi
						blockedCopy.ChannelInfo.MultiKeyStatusList = map[int]int{1: common.ChannelStatusManuallyDisabled}
						_, _, apiErr = blockedCopy.GetNextRelayKeyForModel(name, false)
						requireProbeRoutingError(t, apiErr, "first key unavailable")
					})

					t.Run("pins_and_affinity", func(t *testing.T) {
						for _, pin := range []dto.ChannelPin{
							{ChannelId: high.Id, Source: dto.PinSourceToken, Rank: dto.PinRankToken, RetryMode: dto.PinRetrySingleAttempt},
							{ChannelId: high.Id, Source: dto.PinSourceOriginTask, Rank: dto.PinRankOriginTask, RetryMode: dto.PinRetrySameChannel},
						} {
							c, _ := probeRoutingContext(name, "default")
							service.GetChannelConstraints(c).AddPin(pin)
							selected, _, err := service.SelectChannelForRequest(c, name, &service.RetryParam{Ctx: c, ModelName: name, TokenGroup: "default", Retry: common.GetPointer(0)})
							assert.Nil(t, selected)
							require.NotNil(t, err)
							assert.Equal(t, http.StatusServiceUnavailable, err.StatusCode)
							assert.Equal(t, model.ErrorCodeChannelProbeUnavailable, err.Code)
						}
						for _, mode := range []string{"prefer", "strict"} {
							snapshot, err := model.BuildRequestPolicy(map[string]string{
								"channel_affinity_setting.enabled": "true", "channel_affinity_setting.session_mode": mode,
								"channel_affinity_setting.keep_on_channel_disabled": "false",
								"channel_affinity_setting.rules":                    `[{"name":"session","model_regex":[".*"],"key_sources":[{"type":"request_header","key":"X-Session"}],"session_mode":"inherit"}]`,
							})
							require.NoError(t, err)
							*affinity = snapshot.Affinity
							seed, _ := probeRoutingContext(name, "default")
							seed.Request.Header.Set("X-Session", t.Name()+mode)
							_, found := service.GetPreferredChannelByAffinity(seed, name, "default")
							require.False(t, found)
							seed.Set("channel_id", high.Id)
							service.RecordChannelAffinity(seed, high.Id)
							c, recorder := probeRoutingContext(name, "default")
							c.Request.Header.Set("X-Session", t.Name()+mode)
							middleware.Distribute()(c)
							if mode == "strict" {
								assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)
								assert.Contains(t, recorder.Body.String(), string(model.ErrorCodeChannelProbeUnavailable))
								assert.Contains(t, recorder.Body.String(), "rate limited: [redacted]")
							} else {
								assert.False(t, c.IsAborted())
								assert.Equal(t, multi.Id, common.GetContextKeyInt(c, constant.ContextKeyChannelId))
							}
							service.ClearCurrentChannelAffinityCache(seed)
						}
						*affinity = previousAffinity
						affinity.Enabled = false
					})

					t.Run("all_blocked_boundaries_and_auto_groups", func(t *testing.T) {
						require.NoError(t, model.RecordChannelKeyObservation(multi, name, "private-healthy-key", at+102, common.GetPointer(false), 503, "latest probe unavailable", "probe"))
						var relays atomic.Int32
						engine := gin.New()
						engine.POST("/v1/chat/completions", func(c *gin.Context) {
							common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
							common.SetContextKey(c, constant.ContextKeyUserGroup, "default")
						}, middleware.Distribute(), func(c *gin.Context) {
							relays.Add(1)
							finish := perfmetrics.BeginChannelRequest(c.Request.Context(), &relaycommon.RelayInfo{OriginModelName: name}, c.GetInt("channel_id"))
							finish(common.GetPointer(true))
							c.Status(http.StatusOK)
						})
						c, recorder := probeRoutingContext(name, "default")
						engine.ServeHTTP(recorder, c.Request)
						assert.Equal(t, http.StatusServiceUnavailable, recorder.Code)
						var response struct {
							Error types.OpenAIError `json:"error"`
						}
						require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
						assert.Equal(t, string(model.ErrorCodeChannelProbeUnavailable), response.Error.Code)
						assert.Contains(t, response.Error.Message, "latest probe unavailable")
						assert.Zero(t, relays.Load(), "a local rejection must not enter the relay or record activity")
						for _, retry := range []bool{false, true} {
							c, _ := probeRoutingContext(name, "default")
							info := &relaycommon.RelayInfo{OriginModelName: name, UsingGroup: "default"}
							message := "rate limited: [redacted]"
							if retry {
								info.ChannelMeta = &relaycommon.ChannelMeta{}
								message = "latest probe unavailable"
							} else {
								common.SetContextKey(c, constant.ContextKeyChannelId, high.Id)
								common.SetContextKey(c, constant.ContextKeyChannelKey, high.Key)
							}
							selected, apiErr := getChannel(c, info, &service.RetryParam{Ctx: c, ModelName: name, TokenGroup: "default", Retry: common.GetPointer(0)})
							assert.Nil(t, selected)
							requireProbeRoutingError(t, apiErr, message)
						}
						activities, err := model.GetChannelModelActivities([]int{high.Id, multi.Id})
						require.NoError(t, err)
						assert.Empty(t, activities)
						c, _ = probeRoutingContext(name, "auto")
						selected, group, selectErr := service.SelectChannelForRequest(c, name, &service.RetryParam{Ctx: c, ModelName: name, TokenGroup: "auto", Retry: common.GetPointer(0)})
						require.Nil(t, selectErr)
						require.NotNil(t, selected)
						assert.Equal(t, vip.Id, selected.Id)
						assert.Equal(t, "vip", group)
						require.NoError(t, model.RecordChannelKeyObservation(vip, name, vip.Key, at+103, common.GetPointer(false), 401, "vip unavailable", "probe"))
						c, _ = probeRoutingContext(name, "auto")
						selected, _, selectErr = service.SelectChannelForRequest(c, name, &service.RetryParam{Ctx: c, ModelName: name, TokenGroup: "auto", Retry: common.GetPointer(0)})
						assert.Nil(t, selected)
						require.NotNil(t, selectErr)
						assert.Equal(t, http.StatusServiceUnavailable, selectErr.StatusCode)
						assert.Equal(t, model.ErrorCodeChannelProbeUnavailable, selectErr.Code)
						assert.Contains(t, selectErr.Message, "vip unavailable")
					})

					t.Run("recovery_ordering_and_identity", func(t *testing.T) {
						for _, event := range []struct {
							at      int64
							source  string
							success *bool
							blocked bool
						}{
							{120, "request", common.GetPointer(false), true},
							{110, "request", common.GetPointer(true), false},
							{130, "probe", common.GetPointer(false), true},
							{125, "request", common.GetPointer(true), true},
							{135, "request", nil, true},
							{140, "probe", common.GetPointer(true), false},
							{150, "request", common.GetPointer(false), false},
							{135, "probe", common.GetPointer(false), false},
							{160, "probe", common.GetPointer(false), true},
							{160, "request", common.GetPointer(true), true},
							{161, "request", common.GetPointer(true), false},
							{162, "probe", common.GetPointer(false), true},
						} {
							require.NoError(t, model.RecordChannelKeyObservation(high, name, high.Key, at+event.at, event.success, 503, "recovery sequence failure", event.source))
							assert.Equal(t, event.blocked, high.RelayProbeError(name, nil) != nil, "event %s at %d", event.source, event.at)
						}
						observations, err := model.GetChannelKeyObservations([]int{high.Id}, name)
						require.NoError(t, err)
						require.Len(t, observations, 1, "private gate rows must not appear as extra monitor keys")
						assert.Equal(t, at+162, observations[0].ObservedAt)
						assert.Equal(t, "probe", observations[0].Source)
						replacement := *high
						replacement.Key, replacement.Keys = "replacement-key", nil
						assert.Nil(t, replacement.RelayProbeError(name, nil), "new credentials must not inherit an old failure")
						remapped := *high
						remapped.ModelMapping = common.GetPointer(fmt.Sprintf(`{%q:"different-upstream"}`, name))
						assert.Nil(t, remapped.RelayProbeError(name, nil))
						remapped.ModelMapping = common.GetPointer(fmt.Sprintf(`{%q:"different-upstream"}`, otherModel))
						assert.NotNil(t, remapped.RelayProbeError(name, nil), "editing an unrelated mapping must not recover this model")
						reordered := *multi
						reordered.Key, reordered.Keys = "private-healthy-key\nprivate-failed-key", nil
						require.NotNil(t, reordered.RelayCredentialProbeError(name, reordered.GetKeys()[1]))
						assert.Contains(t, reordered.RelayCredentialProbeError(name, reordered.GetKeys()[1]).Message, "first key unavailable")
						// Upgrade an existing monitor row that predates independent probe state.
						legacyID, err := model.ChannelKeyObservationID(high, otherModel, high.Key)
						require.NoError(t, err)
						require.NoError(t, db.Create(&model.ChannelKeyObservation{ID: legacyID, ChannelID: high.Id, ModelName: otherModel, ObservedAt: at + 100, Success: false, StatusCode: 429, ErrorText: "pre-upgrade probe failure", Source: "probe"}).Error)
						model.InvalidateChannelProbeRouting(high.Id)
						require.NotNil(t, high.RelayProbeError(otherModel, nil))
						require.NoError(t, model.RecordChannelKeyObservation(high, otherModel, high.Key, at+120, common.GetPointer(false), 502, "later request failure", "request"))
						model.InvalidateChannelProbeRouting(high.Id)
						require.NotNil(t, high.RelayProbeError(otherModel, nil))
						assert.Equal(t, "pre-upgrade probe failure", high.RelayProbeError(otherModel, nil).Message)
						var persisted model.Channel
						require.NoError(t, db.First(&persisted, high.Id).Error)
						assert.Equal(t, common.ChannelStatusEnabled, persisted.Status, "probe gating must not disable the channel")
					})
				})
			}
		})
	}
}

func TestResponsesWebSocketProbeGateUsesLockedCredential(t *testing.T) {
	var requests atomic.Int32
	fixture := newResponsesWSBillingTest(t, `c * 2`, func(ws *websocket.Conn, _ *http.Request) {
		for {
			if _, _, err := ws.ReadMessage(); err != nil {
				return
			}
			requests.Add(1)
			if !assert.NoError(t, ws.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.completed","response":{"id":"before-probe","usage":{"input_tokens":1,"output_tokens":1}}}`))) {
				return
			}
		}
	})
	require.NoError(t, model.RecordChannelKeyObservation(fixture.channel, "ws-other", "upstream-first", time.Now().UnixMilli(), common.GetPointer(false), 429, "other model unavailable", "probe"))
	first := []byte(`{"type":"response.create","model":"ws-billing","input":"hi","max_output_tokens":1}`)
	require.NoError(t, fixture.client.WriteMessage(websocket.TextMessage, first))
	require.Equal(t, "response.completed", readResponsesWSTestEvent(t, fixture.client)["type"])
	before, err := model.GetChannelModelActivity(fixture.channel.Id, "ws-billing")
	require.NoError(t, err)
	require.NoError(t, model.RecordChannelKeyObservation(fixture.channel, "ws-billing", "upstream-first", time.Now().UnixMilli(), common.GetPointer(false), 429, "model temporarily unavailable", "probe"))
	assert.Nil(t, fixture.channel.RelayProbeError("ws-billing", nil), "another key remains eligible for a new connection")
	require.NotNil(t, fixture.channel.RelayCredentialProbeError("ws-billing", "upstream-first"))
	require.NoError(t, fixture.client.WriteMessage(websocket.TextMessage, first))
	rejection := readResponsesWSTestEvent(t, fixture.client)
	assert.Equal(t, "error", rejection["type"])
	assert.Equal(t, float64(http.StatusServiceUnavailable), rejection["status"])
	encoded, err := common.Marshal(rejection)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), string(model.ErrorCodeChannelProbeUnavailable))
	assert.Contains(t, string(encoded), "model temporarily unavailable")
	fixture.closeAndWait(t)
	assert.EqualValues(t, 1, requests.Load(), "a locked connection must not send the blocked model to its credential")
	assertResponsesWSAccounting(t, fixture, []int{1})
	activity, err := model.GetChannelModelActivity(fixture.channel.Id, "ws-billing")
	require.NoError(t, err)
	assert.Equal(t, before, activity, "local rejection must not postpone automatic probing")
	observations, err := model.GetChannelKeyObservations([]int{fixture.channel.Id}, "ws-billing")
	require.NoError(t, err)
	require.Len(t, observations, 1)
	assert.Equal(t, "probe", observations[0].Source, "local rejection must not create a request failure sample")
}
