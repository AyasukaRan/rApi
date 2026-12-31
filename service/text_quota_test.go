package service

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/billing_setting"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	hosttypes "github.com/QuantumNous/new-api/types"

	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/go-redis/redis/v8"
	"github.com/shopspring/decimal"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

func TestDeepSeekOfficialLogCost(t *testing.T) {
	peak := time.Date(2026, time.December, 3, 10, 0, 0, 0, time.FixedZone("CST", 8*60*60))
	for _, tc := range []struct {
		name      string
		patch     map[string]any
		prompt    int
		plain     bool
		kind      int
		model     string
		wantError bool
	}{
		{name: "actual streaming usage"},
		{name: "document image input is already included in prompt", patch: map[string]any{"request_path": "/v1/chat/completions", "image": true, "image_output": 600}},
		{name: "typed actual HTTP usage", plain: true, patch: map[string]any{"admin_info": map[string]any{"usage_billing_path": usageBillingPathOpenAI}}},
		{name: "customer quota and fixed price do not change official cost", patch: map[string]any{"billing_unit": "request", "model_price": 999, "group_ratio": 999, "billing_tokens": map[string]any{"p": 999999}}},
		{name: "verified HTTP usage", plain: true, patch: map[string]any{"admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream, "upstream_usage_verified": true, "cost": map[string]any{"base_quota": 0, "cost_quota": 0}}}},
		{name: "channel tests spend upstream funds", kind: model.LogTypeTestConsume},
		{name: "mapped model", model: "custom-flash", patch: map[string]any{"is_model_mapped": true, "upstream_model_name": "deepseek-flash"}},
		{name: "response observation records routed model", model: "deepseek-flash-max", patch: map[string]any{"response_model": map[string]any{"upstream_model": "deepseek-flash"}}},
		{name: "Anthropic independent cache counts", prompt: 1000, patch: map[string]any{"usage_semantic": "anthropic", "admin_info": map[string]any{"usage_billing_path": usageBillingPathAnthropic}}},
		{name: "native search and fetch are free", patch: map[string]any{"tool_surcharges": []ToolSurchargeItem{{Name: "deepseek_search", Count: 5, Price: 20}, {Name: "deepseek_fetch", Count: 2, Price: 10}}}},
		{name: "historical HTTP provenance missing", plain: true, wantError: true},
		{name: "local estimate", patch: map[string]any{"admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream, "local_count_tokens": true}}, wantError: true},
		{name: "typed estimate", patch: map[string]any{"admin_info": map[string]any{"usage_billing_path": usageBillingPathOpenAIEstimated}}, wantError: true},
		{name: "cache count missing", patch: map[string]any{"cache_tokens": nil}, wantError: true},
		{name: "cache exceeds input", patch: map[string]any{"cache_tokens": 3001}, wantError: true},
		{name: "fractional count", patch: map[string]any{"cache_tokens": 1.5}, wantError: true},
		{name: "negative count", prompt: -1, wantError: true},
		{name: "input total conflicts", patch: map[string]any{"input_tokens_total": 999}, wantError: true},
		{name: "stream incomplete", patch: map[string]any{"stream_status": map[string]any{"status": "error"}}, wantError: true},
		{name: "unknown model mapping", patch: map[string]any{"is_model_mapped": true}, wantError: true},
		{name: "conflicting model observations", patch: map[string]any{"upstream_model_name": "deepseek-flash", "response_model": map[string]any{"upstream_model": "deepseek-v4-pro"}}, wantError: true},
		{name: "cache write unsupported", patch: map[string]any{"cache_creation_tokens": 4}, wantError: true},
		{name: "separate file metering unsupported", patch: map[string]any{"metered_usage": map[string]any{"unit": "page", "count": 3}}, wantError: true},
		{name: "unknown tool fee", patch: map[string]any{"tool_surcharges": []ToolSurchargeItem{{Name: "unknown_billable_tool", Count: 1, Price: 1}}}, wantError: true},
		{name: "error log zero columns do not prove free", kind: model.LogTypeError, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := map[string]any{"cache_tokens": 2000, "stream_status": map[string]any{"status": "ok"}, "admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream}}
			for key, value := range tc.patch {
				other[key] = value
			}
			encoded, err := common.Marshal(other)
			require.NoError(t, err)
			log := &model.Log{Type: model.LogTypeConsume, CreatedAt: peak.Unix(), ModelName: "deepseek-flash", PromptTokens: 3000, CompletionTokens: 500, IsStream: !tc.plain, Other: string(encoded), Quota: 12345}
			if tc.prompt != 0 {
				log.PromptTokens = tc.prompt
			}
			if tc.kind != 0 {
				log.Type = tc.kind
				if tc.kind == model.LogTypeError {
					log.PromptTokens, log.CompletionTokens = 0, 0
				}
			}
			if tc.model != "" {
				log.ModelName = tc.model
			}
			before := *log
			cost, quote, err := DeepSeekOfficialLogCost(log, "CNY")
			if log.Type == model.LogTypeConsume {
				info := &relaycommon.RelayInfo{
					KeyUsageReservation: &keyusage.Reservation{OfficialSpend: true},
					KeyUsageObservation: &keyusage.Observation{CostUSD: common.GetPointer(0.0)},
				}
				ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
				observeDeepSeekSpend(ctx, info, log)
				assert.Equal(t, cost.InexactFloat64(), info.KeyUsageObservation.OfficialCNY)
				assert.Zero(t, *info.KeyUsageObservation.CostUSD)
			}
			assert.Equal(t, before, *log, "reference pricing must not mutate persisted accounting")
			if tc.wantError {
				require.Error(t, err)
				assert.True(t, cost.IsZero())
				if tc.name == "historical HTTP provenance missing" {
					cost, _, err = DeepSeekHistoricalOfficialLogCost(log, "CNY")
					require.NoError(t, err)
					assert.True(t, decimal.RequireFromString("0.00608").Equal(cost))
					assert.Equal(t, before, *log, "historical estimation cannot rewrite the stored charge or proof")
				}
				if tc.name == "error log zero columns do not prove free" {
					_, _, err = DeepSeekHistoricalOfficialLogCost(log, "CNY")
					require.Error(t, err, "provisional mode must still report an unconfirmed zero-token failure")
				}
				return
			}
			require.NoError(t, err)
			assert.True(t, decimal.RequireFromString("0.00608").Equal(cost), cost.String())
			assert.Equal(t, "peak", quote.Tier)
			assert.Equal(t, "CNY", quote.Currency)
			log.CreatedAt = peak.Add(3 * time.Hour).Unix()
			cost, quote, err = DeepSeekOfficialLogCost(log, "CNY")
			require.NoError(t, err)
			assert.True(t, decimal.RequireFromString("0.00304").Equal(cost), cost.String())
			assert.Equal(t, "off_peak", quote.Tier)
			log.CreatedAt = time.Date(2026, time.November, 18, 10, 0, 0, 0, peak.Location()).Unix()
			_, _, err = DeepSeekOfficialLogCost(log, "CNY")
			assert.Error(t, err, "a price before the verified catalog window stays unknown")
		})
	}
	for _, status := range []int{422, 429, 503, 200, 0} {
		t.Run(fmt.Sprintf("original upstream status %d", status), func(t *testing.T) {
			metadata, err := common.Marshal(map[string]any{
				"request_path": "/v1/chat/completions", "status_code": 422,
				"admin_info": map[string]any{"deepseek_upstream_http_status": status},
			})
			require.NoError(t, err)
			log := &model.Log{Type: model.LogTypeError, CreatedAt: peak.Unix(), ModelName: "deepseek-flash", Other: string(metadata)}
			cost, quote, err := DeepSeekOfficialLogCost(log, "CNY")
			if status == 422 || status == 429 {
				require.NoError(t, err)
				assert.True(t, cost.IsZero())
				assert.Equal(t, "rejected", quote.Tier)
			} else {
				require.Error(t, err, "a mapped client status or failed 200 stream cannot prove a free rejection")
			}
		})
	}
}

func TestDeepSeekOfficialDirectToolLogCost(t *testing.T) {
	for _, tc := range []struct {
		name      string
		path      string
		model     string
		kind      int
		stream    bool
		prompt    int
		patch     map[string]any
		wantError bool
		free      bool
	}{
		{name: "direct search", path: "/v1/tools/search", model: constant.DeepSeekSearchModel},
		{name: "direct fetch", path: "/v1/tools/fetch", model: constant.DeepSeekFetchModel},
		{name: "test search also spends upstream funds", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, kind: model.LogTypeTestConsume},
		{name: "name alone is not success evidence", model: constant.DeepSeekSearchModel, wantError: true},
		{name: "chat model alias is not a direct call", path: "/v1/chat/completions", model: constant.DeepSeekSearchModel, wantError: true},
		{name: "alpha search has different success semantics", path: "/v1/alpha/search", model: constant.DeepSeekSearchModel, wantError: true},
		{name: "endpoint and model disagree", path: "/v1/tools/search", model: constant.DeepSeekFetchModel, wantError: true},
		{name: "unknown model", path: "/v1/tools/search", model: "unknown-search", wantError: true},
		{name: "failed call", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, kind: model.LogTypeError, wantError: true},
		{name: "provider fetch not found", path: "/v1/tools/fetch", model: constant.DeepSeekFetchModel, kind: model.LogTypeError, patch: map[string]any{"cache_tokens": nil, "admin_info": map[string]int{"deepseek_upstream_http_status": 404}}, free: true},
		{name: "provider search failure", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, kind: model.LogTypeError, patch: map[string]any{"admin_info": map[string]int{"deepseek_upstream_http_status": 500}}, free: true},
		{name: "provider fetch timeout", path: "/v1/tools/fetch", model: constant.DeepSeekFetchModel, kind: model.LogTypeError, patch: map[string]any{"admin_info": map[string]int{"deepseek_upstream_http_status": 504}}, free: true},
		{name: "client status alone proves nothing", path: "/v1/tools/fetch", model: constant.DeepSeekFetchModel, kind: model.LogTypeError, patch: map[string]any{"status_code": 404}, wantError: true},
		{name: "failed after upstream success", path: "/v1/tools/fetch", model: constant.DeepSeekFetchModel, kind: model.LogTypeError, patch: map[string]any{"status_code": 500, "admin_info": map[string]int{"deepseek_upstream_http_status": 200}}, wantError: true},
		{name: "error model conflict", path: "/v1/tools/search", model: constant.DeepSeekFetchModel, kind: model.LogTypeError, patch: map[string]any{"admin_info": map[string]int{"deepseek_upstream_http_status": 404}}, wantError: true},
		{name: "error with paid input", path: "/v1/tools/fetch", model: constant.DeepSeekFetchModel, kind: model.LogTypeError, prompt: 12, patch: map[string]any{"admin_info": map[string]int{"deepseek_upstream_http_status": 404}}, wantError: true},
		{name: "stream is not a direct call", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, stream: true, patch: map[string]any{"stream_status": map[string]any{"status": "ok"}}, wantError: true},
		{name: "token metering conflicts", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, prompt: 1, wantError: true},
		{name: "cache quantity missing", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"cache_tokens": nil}, wantError: true},
		{name: "upstream provenance missing", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"admin_info": map[string]any{}}, wantError: true},
		{name: "unconfirmed historical call", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream, "cost_unconfirmed": true}}, wantError: true},
		{name: "nonbillable HTTP status", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream, "deepseek_upstream_http_status": 202}}, wantError: true},
		{name: "failed completion", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"stream_status": map[string]any{"status": "ok", "response_status": "failed"}}, wantError: true},
		{name: "model mapping is not direct tool evidence", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"is_model_mapped": true, "upstream_model_name": "deepseek-flash"}, wantError: true},
		{name: "other metering stays unknown", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"metered_usage": map[string]any{"unit": "page", "count": 1}}, wantError: true},
		{name: "nested tool charge is not a direct call", path: "/v1/tools/search", model: constant.DeepSeekSearchModel, patch: map[string]any{"tool_surcharges": []ToolSurchargeItem{{Name: "deepseek_search", Count: 1}}}, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			other := map[string]any{
				"request_path": tc.path, "cache_tokens": 0, "billing_unit": "request", "group_ratio": 0.3,
				"admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream, "cost": map[string]int{"cost_quota": 0}},
			}
			for key, value := range tc.patch {
				other[key] = value
			}
			metadata, err := common.Marshal(other)
			require.NoError(t, err)
			log := &model.Log{Type: model.LogTypeConsume, CreatedAt: time.Date(2026, time.December, 2, 3, 0, 0, 0, time.UTC).Unix(), ModelName: tc.model, IsStream: tc.stream, PromptTokens: tc.prompt, Other: string(metadata)}
			if tc.kind != 0 {
				log.Type = tc.kind
			}
			before := *log
			for _, historical := range []bool{false, true} {
				costLog := DeepSeekOfficialLogCost
				if historical {
					costLog = DeepSeekHistoricalOfficialLogCost
				}
				for _, price := range []struct{ currency, amount string }{{"CNY", "0.005"}, {"USD", "0.00075"}} {
					cost, quote, err := costLog(log, price.currency)
					assert.Equal(t, before, *log, "reference pricing cannot rewrite the user charge or stored zero cost")
					if tc.wantError {
						require.Error(t, err)
						assert.True(t, cost.IsZero())
						continue
					}
					require.NoError(t, err)
					if tc.free {
						assert.True(t, cost.IsZero())
						assert.Equal(t, "rejected", quote.Tier)
						assert.Equal(t, price.currency, quote.Currency)
						continue
					}
					assert.True(t, decimal.RequireFromString(price.amount).Equal(cost), cost.String())
					assert.Equal(t, price.currency, quote.Currency)
					assert.Equal(t, "request", quote.Tier)
				}
			}
		})
	}
}

func TestDeepSeekUpstreamUsageEvidence(t *testing.T) {
	for _, tc := range []struct {
		usage    string
		verified bool
	}{
		{`{"prompt_tokens":100,"completion_tokens":20,"total_tokens":120,"prompt_cache_hit_tokens":80,"prompt_cache_miss_tokens":20}`, true},
		{`{"prompt_tokens":100,"completion_tokens":20,"prompt_tokens_details":{"cached_tokens":80}}`, true},
		{`{"prompt_tokens":0,"completion_tokens":0,"prompt_cache_hit_tokens":0}`, true},
		{`{"prompt_tokens":100,"completion_tokens":20}`, false},
		{`{"prompt_tokens":100,"completion_tokens":20,"prompt_cache_hit_tokens":101}`, false},
		{`{"prompt_tokens":100,"completion_tokens":20,"prompt_cache_hit_tokens":80,"prompt_cache_miss_tokens":30}`, false},
		{`{"prompt_tokens":100,"completion_tokens":20,"prompt_cache_hit_tokens":80,"prompt_tokens_details":{"cached_tokens":0}}`, false},
		{`{"prompt_tokens":100,"completion_tokens":20,"prompt_cache_hit_tokens":80,"total_tokens":100}`, false},
		{`{"prompt_tokens":-1,"completion_tokens":20,"prompt_cache_hit_tokens":0}`, false},
		{`{"prompt_tokens":100.5,"completion_tokens":20,"prompt_cache_hit_tokens":0}`, false},
		{`{"prompt_tokens":2147483647,"completion_tokens":1,"prompt_cache_hit_tokens":0}`, false},
		{`null`, false},
	} {
		assert.Equal(t, tc.verified, DeepSeekUpstreamTokenUsageVerified([]byte(`{"usage":`+tc.usage+`}`)), tc.usage)
	}
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	ctx.Set("upstream_usage_verified", true)
	ctx.Set("deepseek_upstream_http_status", 429)
	info := &relaycommon.RelayInfo{IsChannelTest: true, ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelId: 2, ApiKey: "fixture-upstream-key"}}
	other := model.NewLogOther()
	AppendRelayLogAdminInfo(ctx, info, other)
	admin, ok := other.Snapshot()["admin_info"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, (&model.Channel{Id: 2}).KeyIdentity("fixture-upstream-key"), admin["official_usage_key_identity"])
	assert.Equal(t, true, admin["upstream_usage_verified"])
	assert.Equal(t, 429, admin["deepseek_upstream_http_status"])
	assert.NotContains(t, other.JSONString(), "fixture-upstream-key")
	info.ChannelType = constant.ChannelTypeOpenAI
	other = model.NewLogOther()
	AppendRelayLogAdminInfo(ctx, info, other)
	admin, ok = other.Snapshot()["admin_info"].(map[string]any)
	require.True(t, ok)
	assert.NotContains(t, admin, "official_usage_key_identity")
	assert.NotContains(t, admin, "upstream_usage_verified")
}

func TestDeepSeekSpendPeriodAndForecast(t *testing.T) {
	at := time.Date(2026, time.December, 18, 7, 0, 0, 0, time.UTC)
	ds := &model.Channel{Type: constant.ChannelTypeDeepSeek, ChannelInfo: model.ChannelInfo{
		IsMultiKey: true, MultiKeyMode: constant.MultiKeyModeWeightedUsage,
		DailyBalanceWeighting: &model.ChannelDailyBalanceWeighting{Enabled: true},
		DailyBalanceWeights:   &model.ChannelDailyWeightResult{AppliedDay: "2026-12-17"},
	}}
	period := deepSeekSpendPeriod(ds, at)
	require.NotEmpty(t, period)
	ds.ChannelInfo.DailyBalanceWeights.CheckedAt = at.Add(time.Hour).Unix()
	assert.Equal(t, period, deepSeekSpendPeriod(ds, at.Add(time.Hour)))
	assert.NotEqual(t, period, deepSeekSpendPeriod(ds, at.Add(9*time.Hour)), "Beijing midnight bounds the allocation even if new weights are delayed")
	ds.ChannelInfo.DailyBalanceWeights.AppliedDay = "2026-12-16"
	assert.NotEqual(t, period, deepSeekSpendPeriod(ds, at))
	ds.ChannelInfo.DailyBalanceWeights.AppliedSource = model.RollingBalanceSource
	assert.Equal(t, period, deepSeekSpendPeriod(ds, at), "a delayed snapshot cannot start another spending period")
	midnight := at.Add(9 * time.Hour)
	beforeRefresh := deepSeekSpendPeriod(ds, midnight)
	ds.ChannelInfo.DailyBalanceWeights.AppliedDay = "2026-12-18"
	assert.NotEqual(t, period, beforeRefresh)
	assert.Equal(t, beforeRefresh, deepSeekSpendPeriod(ds, midnight.Add(5*time.Minute)))
	ds.ChannelInfo.DailyBalanceWeighting.Enabled = false
	assert.Empty(t, deepSeekSpendPeriod(ds, at))
	ds.ChannelInfo.DailyBalanceWeighting.Enabled = true
	ds.Type = constant.ChannelTypeOpenAI
	assert.Empty(t, deepSeekSpendPeriod(ds, at))

	info := &relaycommon.RelayInfo{OriginModelName: "alias", ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "deepseek-flash"}}
	estimate := KeyRoutingEstimate{InputTokens: 3000, OutputTokens: 500, BaseCostUSD: common.GetPointer(999.0)}
	assert.InDelta(t, 0.010, deepSeekRoutingForecast(info, estimate, nil, at), 1e-12)
	assert.InDelta(t, 0.005, deepSeekRoutingForecast(info, estimate, nil, at.Add(4*time.Hour)), 1e-12)
	info.UpstreamModelName = "deepseek-ocr"
	meter := &billingexpr.MeteredUsage{Unit: billingexpr.BillingUnitPage, Count: 3}
	assert.InDelta(t, 0.0045, deepSeekRoutingForecast(info, estimate, meter, at), 1e-12)
	meter.Count = -1
	assert.Zero(t, deepSeekRoutingForecast(info, estimate, meter, at))
}

func TestKeyRoutingEstimateDoesNotChangeBilling(t *testing.T) {
	oldCount := constant.CountToken
	constant.CountToken = false
	t.Cleanup(func() { constant.CountToken = oldCount })
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	common.SetContextKey(ctx, constant.ContextKeyOriginalModel, "gpt-4o")
	common.SetContextKey(ctx, constant.ContextKeyPromptTokens, 777)
	var request dto.GeneralOpenAIRequest
	require.NoError(t, common.UnmarshalJsonStr(`{"model":"gpt-4o","messages":[{"role":"system","content":"Keep the answer concise."},{"role":"user","content":"Explain the moon."}],"max_completion_tokens":64}`, &request))
	expression := `tier("base", p * 2 + c * 4)`
	snapshot := &billingexpr.BillingSnapshot{ExprString: expression, ExprHash: billingexpr.ExprHashString(expression), GroupRatio: 9, EstimatedQuotaAfterGroup: 456}
	info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, TieredBillingSnapshot: snapshot, FinalPreConsumedQuota: 123}
	info.SetEstimatePromptTokens(333)
	estimate, err := EstimateKeyRoutingUsage(ctx, info, &request)
	require.NoError(t, err)
	assert.Positive(t, estimate.InputTokens)
	assert.EqualValues(t, 64, estimate.OutputTokens)
	require.NotNil(t, estimate.BaseCostUSD)
	assert.InDelta(t, (float64(estimate.InputTokens)*2+64*4)/1_000_000, *estimate.BaseCostUSD, 1e-12)
	assert.Equal(t, 777, common.GetContextKeyInt(ctx, constant.ContextKeyPromptTokens))
	assert.Equal(t, 333, info.GetEstimatePromptTokens())
	assert.Equal(t, 123, info.FinalPreConsumedQuota)
	assert.Equal(t, 456, snapshot.EstimatedQuotaAfterGroup)
	assert.Nil(t, estimate.CostUSD(nil))
	assert.Nil(t, (KeyRoutingEstimate{BaseCostUSD: common.GetPointer(float64(keyusage.MaxCostUSD + 1))}).CostUSD(common.GetPointer(1.0)), "over-limit costs must remain unknown without dropping token estimates")
	zeroCost := estimate.CostUSD(common.GetPointer(0.0))
	require.NotNil(t, zeroCost)
	assert.Zero(t, *zeroCost)
	assert.InDelta(t, *estimate.BaseCostUSD*0.5, *estimate.CostUSD(common.GetPointer(0.5)), 1e-12)

	// Retrying reuses the token estimate while recomputing the new channel's
	// price. This request mutation stands in for an already consumed media body.
	request.Messages = nil
	info.TieredBillingSnapshot = &billingexpr.BillingSnapshot{ExprString: `tier("request", fixed(0.25))`, ExprHash: billingexpr.ExprHashString(`tier("request", fixed(0.25))`)}
	retry, err := EstimateKeyRoutingUsage(ctx, info, &request)
	require.NoError(t, err)
	assert.Equal(t, estimate.InputTokens, retry.InputTokens)
	require.NotNil(t, retry.BaseCostUSD)
	assert.Equal(t, 0.25, *retry.BaseCostUSD)

	info.TieredBillingSnapshot = nil
	unknown, err := EstimateKeyRoutingUsage(ctx, info, &request)
	require.NoError(t, err)
	assert.Nil(t, unknown.BaseCostUSD, "an uninitialized price is unknown, not free")
	zeroLimit := request
	zeroLimit.MaxCompletionTokens = common.GetPointer(uint(0))
	zeroOutput, err := EstimateKeyRoutingUsage(ctx, info, &zeroLimit)
	require.NoError(t, err)
	assert.Zero(t, zeroOutput.OutputTokens)
}

func TestKeyRoutingUsagePreservesPhysicalTokens(t *testing.T) {
	for _, tc := range []struct {
		name          string
		usage         *dto.Usage
		input, output int64
	}{
		{"OpenAI cache and image subsets", &dto.Usage{PromptTokens: 1000, CompletionTokens: 20, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 800, ImageTokens: 300, CachedCreationTokens: 100}}, 1000, 20},
		{"Anthropic independent cache counts", &dto.Usage{PromptTokens: 9999, BillingUsage: dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 100, OutputTokens: 20, CacheReadInputTokens: 300, CacheCreationInputTokens: 50, CacheCreation: &dto.ClaudeCacheCreationUsage{Ephemeral5mInputTokens: 10, Ephemeral1hInputTokens: 20}})}, 450, 20},
		{"Anthropic split-only writes", &dto.Usage{UsageSemantic: dto.BillingUsageSemanticAnthropic, PromptTokens: 100, CompletionTokens: 20, ClaudeCacheCreation5mTokens: 10, ClaudeCacheCreation1hTokens: 20}, 130, 20},
		{"Responses input output aliases", &dto.Usage{InputTokens: 40, OutputTokens: 5}, 40, 5},
		{"Explicit zero usage", &dto.Usage{}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{KeyUsageReservation: &keyusage.Reservation{ID: "fixture"}, UpstreamCostRatio: common.GetPointer(0.5), FinalPreConsumedQuota: 777}
			base := 100.0
			observeKeyRoutingUsage(ctx, info, tc.usage, &base)
			require.NotNil(t, info.KeyUsageObservation)
			assert.Equal(t, tc.input, info.KeyUsageObservation.InputTokens)
			assert.Equal(t, tc.output, info.KeyUsageObservation.OutputTokens)
			require.NotNil(t, info.KeyUsageObservation.CostUSD)
			assert.InDelta(t, 50/common.QuotaPerUnit, *info.KeyUsageObservation.CostUSD, 1e-12)
			assert.False(t, info.KeyUsageObservation.CostActual)
			assert.False(t, info.KeyUsageObservation.TokensEstimated)
			assert.Equal(t, 777, info.FinalPreConsumedQuota)
			MarkKeyRoutingTokensEstimated(ctx)
			observeKeyRoutingUsage(ctx, info, tc.usage, nil)
			assert.Equal(t, tc.input*2, info.KeyUsageObservation.InputTokens)
			assert.Equal(t, tc.output*2, info.KeyUsageObservation.OutputTokens)
			assert.True(t, info.KeyUsageObservation.TokensEstimated)
			assert.Nil(t, info.KeyUsageObservation.CostUSD, "one unpriced event makes the attempt total unknown")
		})
	}
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	info := &relaycommon.RelayInfo{KeyUsageReservation: &keyusage.Reservation{ID: "fixture"}, UpstreamCostRatio: common.GetPointer(0.0)}
	observeKeyRoutingUsage(ctx, info, nil, common.GetPointer(100.0))
	assert.Nil(t, info.KeyUsageObservation, "missing upstream usage must not become measured zero usage")
	observeKeyRoutingUsage(ctx, info, &dto.Usage{PromptTokens: 10}, common.GetPointer(100.0))
	require.NotNil(t, info.KeyUsageObservation.CostUSD)
	assert.Zero(t, *info.KeyUsageObservation.CostUSD)

	info.KeyUsageObservation = nil
	info.UpstreamCostRatio = common.GetPointer(1.0)
	previousQuotaPerUnit := common.QuotaPerUnit
	common.QuotaPerUnit = 1
	t.Cleanup(func() { common.QuotaPerUnit = previousQuotaPerUnit })
	base := float64(keyusage.MaxCostUSD) * common.QuotaPerUnit * 0.75
	observeKeyRoutingUsage(ctx, info, &dto.Usage{PromptTokens: 10}, &base)
	require.NotNil(t, info.KeyUsageObservation.CostUSD)
	observeKeyRoutingUsage(ctx, info, &dto.Usage{PromptTokens: 20}, &base)
	assert.EqualValues(t, 30, info.KeyUsageObservation.InputTokens)
	assert.Nil(t, info.KeyUsageObservation.CostUSD, "an accumulated out-of-range cost cannot discard measured tokens")

	common.SetContextKey(ctx, constant.ContextKeyLocalCountTokens, true)
	MarkKeyRoutingTokensEstimated(ctx)
	_, apiErr := PrepareChannelKeyUsage(ctx, info, nil, false)
	require.Nil(t, apiErr)
	info.KeyUsageReservation = &keyusage.Reservation{ID: "next-attempt"}
	observeKeyRoutingUsage(ctx, info, &dto.Usage{PromptTokens: 40}, nil)
	assert.False(t, info.KeyUsageObservation.TokensEstimated, "a previous attempt's billing flag must not relabel new upstream usage")
	assert.True(t, common.GetContextKeyBool(ctx, constant.ContextKeyLocalCountTokens), "routing must not alter the billing flag")
	MarkKeyRoutingTokensEstimated(ctx)
	observeKeyRoutingUsage(ctx, info, &dto.Usage{PromptTokens: 5}, nil)
	assert.True(t, info.KeyUsageObservation.TokensEstimated)
}

// The configured DSNs must point at isolated test databases. Each dialect runs
// the real reservation, settlement and log paths with the same billing cases.
func TestFixedPriceBillingDatabaseMatrix(t *testing.T) {
	for _, dialect := range []struct {
		name   common.DatabaseType
		env    string
		logEnv string
	}{
		{common.DatabaseTypeSQLite, "", ""},
		{common.DatabaseTypeMySQL, "TEST_FIXED_MYSQL_DSN", "TEST_FIXED_MYSQL_LOG_DSN"},
		{common.DatabaseTypePostgreSQL, "TEST_FIXED_POSTGRES_DSN", "TEST_FIXED_POSTGRES_LOG_DSN"},
	} {
		t.Run(string(dialect.name), func(t *testing.T) {
			var driver gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "billing.sqlite"))
			if dialect.env != "" {
				dsn := os.Getenv(dialect.env)
				if dsn == "" {
					t.Skip(dialect.env + " is not configured")
				}
				if dialect.name == common.DatabaseTypeMySQL {
					driver = mysql.Open(dsn)
				} else {
					driver = postgres.New(postgres.Config{DSN: dsn, PreferSimpleProtocol: true})
				}
			}
			db, err := gorm.Open(driver, &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			logDB := db
			if logDSN := os.Getenv(dialect.logEnv); logDSN != "" || dialect.name == common.DatabaseTypeSQLite {
				var logDriver gorm.Dialector = sqlite.Open(":memory:")
				if dialect.name == common.DatabaseTypeMySQL {
					logDriver = mysql.Open(logDSN)
				} else if dialect.name == common.DatabaseTypePostgreSQL {
					logDriver = postgres.New(postgres.Config{DSN: logDSN, PreferSimpleProtocol: true})
				}
				logDB, err = gorm.Open(logDriver, &gorm.Config{})
				require.NoError(t, err)
				logSQL, err := logDB.DB()
				require.NoError(t, err)
				logSQL.SetMaxOpenConns(1)
				t.Cleanup(func() { require.NoError(t, logSQL.Close()) })
			}
			oldDB, oldLogDB := model.DB, model.LOG_DB
			oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
			model.DB, model.LOG_DB = db, logDB
			common.SetDatabaseTypes(dialect.name, dialect.name)
			// Initialize model SQL identifiers through the normal non-migrating
			// log setup before exercising token queries from the service layer.
			previousComponent := common.AppComponent
			common.AppComponent = common.ComponentGateway
			t.Setenv("LOG_SQL_DSN", "")
			initErr := model.InitLogDB()
			common.AppComponent = previousComponent
			model.LOG_DB = logDB
			require.NoError(t, initErr)
			t.Cleanup(func() { model.DB, model.LOG_DB = oldDB, oldLogDB; common.SetDatabaseTypes(oldMainType, oldLogType) })
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.UserSubscription{}, &model.SystemTask{}))
			require.NoError(t, logDB.AutoMigrate(&model.Log{}))
			versionQuery := "select version()"
			if dialect.name == common.DatabaseTypeSQLite {
				versionQuery = "select sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("database: %s", version)
			runFixedPriceAccountingCases(t, db, logDB)
			t.Run("atomic_admission", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "test-admission")
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
				t.Setenv("SATELLITE_DIRECT_PG_LEDGER_CACHE", "false")
				previousDaily, previousBatch, previousRedis := dailyQuotaAccounting.Swap(true), common.BatchUpdateEnabled, common.RedisEnabled
				common.BatchUpdateEnabled, common.RedisEnabled = false, false
				t.Cleanup(func() {
					dailyQuotaAccounting.Store(previousDaily)
					common.BatchUpdateEnabled, common.RedisEnabled = previousBatch, previousRedis
					model.DB = db
				})
				require.NoError(t, model.InitRequestSettlementStore())
				require.NoError(t, db.AutoMigrate(&model.SatelliteAccountingState{}, &model.UserDailyQuota{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}, &model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.DailyQuotaHistoryState{}))
				id := common.GetUUID()
				u := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 100, Status: common.UserStatusEnabled}
				require.NoError(t, db.Create(&u).Error)
				token := model.Token{UserId: u.Id, Key: id, RemainQuota: 15, Status: common.TokenStatusEnabled, ExpiredTime: -1}
				require.NoError(t, db.Create(&token).Error)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				now := time.Now()
				call := func(name string, amount int) (*relaycommon.RelayInfo, *types.NewAPIError) {
					info := &relaycommon.RelayInfo{RequestId: name, UserId: u.Id, TokenId: token.Id, TokenKey: token.Key, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: 2}, OriginModelName: "admission-model", RelayFormat: types.RelayFormatOpenAI, StartTime: now, UserSetting: dto.UserSetting{BillingPreference: "wallet_only"}}
					return info, PreConsumeBilling(c, amount, info)
				}
				work := &requestAdmissionWork{ConnPool: db.ConnPool, Interface: db.Logger}
				observed := db.Session(&gorm.Session{Logger: work, NewDB: true})
				observed.ConnPool, observed.Statement.ConnPool = work, work
				model.DB = observed
				info, apiErr := call(id, 10)
				model.DB = db
				require.Nil(t, apiErr)
				assert.True(t, info.DailyQuotaTracked)
				t.Logf("admission SQL statements=%d BEGIN=%d COMMIT=%d", work.queries.Load(), work.begins.Load(), work.commits.Load())
				assert.EqualValues(t, 1, work.commits.Load(), "the wallet, token and daily reservation must commit together")
				// This fixture has one physical connection in simple mode.
				// Transaction-pool users must never acquire a named statement.
				var preparedBefore int64
				if dialect.name == common.DatabaseTypePostgreSQL {
					require.NoError(t, db.Raw("SELECT count(*) FROM pg_prepared_statements").Scan(&preparedBefore).Error)
					require.Zero(t, preparedBefore)
				}
				t.Setenv("SATELLITE_DIRECT_PG_LEDGER_CACHE", "true")
				_, apiErr = call(id, 10)
				require.Nil(t, apiErr, "replaying the same identity must not reserve again")
				_, apiErr = call(id+"-token", 6)
				require.NotNil(t, apiErr)
				require.Equal(t, types.ErrorCodePreConsumeTokenQuotaFailed, apiErr.GetErrorCode())
				var pending int64
				require.NoError(t, db.Model(&model.DailyQuotaOutbox{}).Where("user_id = ?", u.Id).Count(&pending).Error)
				assert.EqualValues(t, 1, pending, "a failed token must leave no daily operation")
				usage, err := model.GetUserDailyQuotaUsage(t.Context(), u.Id, now.Unix())
				require.NoError(t, err)
				assert.EqualValues(t, 10, usage.Reserved)
				require.NoError(t, db.First(&u, u.Id).Error)
				assert.Equal(t, 90, u.Quota)
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, 5, token.RemainQuota)
				// Activate a channel cap after the first admission. It includes
				// that in-flight amount even without an overall daily cap.
				require.NoError(t, db.AutoMigrate(&model.Option{}))
				option := model.Option{Key: "UserChannelDailyLimits"}
				require.NoError(t, db.Where(&model.Option{Key: option.Key}).Delete(&model.Option{}).Error)
				option.Value = fmt.Sprintf(`{"%d":{"2":10}}`, u.Id)
				require.NoError(t, db.Create(&option).Error)
				t.Cleanup(func() {
					require.NoError(t, db.Model(&option).Update("value", "{}").Error)
					require.NoError(t, model.PublishChannelDailyLimits())
				})
				require.NoError(t, model.PublishChannelDailyLimits())
				require.NoError(t, model.MarkDailyQuotaProjectionReady(t.Context()))
				_, apiErr = call(id+"-blocked", 1)
				require.NotNil(t, apiErr)
				assert.Equal(t, "channel_daily_billing_limit", string(apiErr.GetErrorCode()))
				require.NoError(t, db.Model(&model.RequestSettlement{}).Where("user_id = ?", u.Id).Count(&pending).Error)
				assert.EqualValues(t, 1, pending)
				require.NoError(t, model.StageRequestSettlement(t.Context(), id, model.RequestSettlementPayload{Version: 1, Actual: 7, ChannelID: 2, DailyQuota: true}))
				_, err = model.ApplyUserRequestSettlement(t.Context(), id, u.Id)
				require.NoError(t, err)
				_, err = model.ApplyUserRequestSettlement(t.Context(), id, u.Id)
				require.NoError(t, err)
				_, apiErr = call(id+"-allowed", 3)
				require.Nil(t, apiErr)
				_, apiErr = call(id+"-again", 1)
				require.NotNil(t, apiErr)
				require.Equal(t, "channel_daily_billing_limit", string(apiErr.GetErrorCode()))
				require.NoError(t, db.First(&u, u.Id).Error)
				assert.Equal(t, 90, u.Quota)
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, 5, token.RemainQuota)
				if dialect.name == common.DatabaseTypePostgreSQL {
					var preparedAfter int64
					require.NoError(t, db.Raw("SELECT count(*) FROM pg_prepared_statements").Scan(&preparedAfter).Error)
					require.Greater(t, preparedAfter, preparedBefore)
					// Even after caching ledger transactions, ordinary queries
					// on the very same connection still use simple protocol.
					var ordinary, afterRead int64
					require.NoError(t, db.Raw("SELECT ?::bigint", 37).Scan(&ordinary).Error)
					assert.EqualValues(t, 37, ordinary)
					require.NoError(t, db.Raw("SELECT count(*) FROM pg_prepared_statements").Scan(&afterRead).Error)
					assert.Equal(t, preparedAfter, afterRead)
				}
			})
			t.Run("durable_requests", func(t *testing.T) { runDurableRequestAccountingCases(t, db, logDB) })
			t.Run("recovery_cursor", func(t *testing.T) { runRequestSettlementRecoveryCases(t, db) })
			t.Run("admission_cache_fallback", func(t *testing.T) { runAdmissionCacheFallbackCases(t, db, logDB) })
			t.Run("observed_terminal", func(t *testing.T) { runObservedTerminalAccountingCases(t, db, logDB) })
			t.Run("realtime_cumulative", func(t *testing.T) { runRealtimeCumulativeCases(t, db, logDB) })
			runUpstreamCostAccountingCases(t, db, logDB)
			runMeteredAccountingCases(t, db, logDB)
			runDailyBalanceReferenceCases(t, db, logDB)
			t.Run("rolling balance", func(t *testing.T) { runRollingBalanceCases(t, db, logDB) })
		})
	}
}

func TestRollingTargetHistoryDuringReconciliation(t *testing.T) {
	// The balance job can finish while the other job is still adding up spend.
	// The earlier release stamped a change at job start, before it was visible.
	sample := func(checked, applied int64, a, b int) model.ChannelBalanceSample {
		return model.ChannelBalanceSample{CheckedAt: checked, KeyBalances: []model.ChannelKeyBalance{
			{HistoryIdentity: "one", TargetWeight: &a, TargetAppliedAt: applied},
			{HistoryIdentity: "two", TargetWeight: &b, TargetAppliedAt: applied},
		}}
	}
	data := &channelKeyDashboardHour{
		channelType: constant.ChannelTypeDeepSeek,
		balanceIDs:  map[string]string{"a": "one", "b": "two"},
		balances: []model.ChannelBalanceSample{
			sample(1000, 0, 7, 93),
			sample(1301, 0, 7, 93),
			sample(1601, 1300, 10, 90),
		},
		appliedAt: 1600, targetWeights: map[string]int{"a": 12, "b": 88},
	}
	hours := map[int64]*channelKeyDashboardHour{0: data}
	targets := routingTargetHistory(hours, []int64{0}, 900, 1800)
	assert.Equal(t, [][2]float64{{1000000, 7}, {1301000, 10}, {1601000, 12}}, targets["a"])
	assert.Equal(t, [][2]float64{{1000000, 93}, {1301000, 90}, {1601000, 88}}, targets["b"])
	// A later observation must preserve the same steps. A true manual
	// change has no activation timestamp and must still appear.
	data.balances = append(data.balances, sample(1901, 1600, 12, 88), sample(1920, 0, 25, 75))
	data.appliedAt = 0
	history := routingTargetHistory(hours, []int64{0}, 900, 2000)
	assert.Equal(t, [][2]float64{{1000000, 7}, {1301000, 10}, {1601000, 12}, {1901000, 12}, {1920000, 25}}, history["a"])
}

func TestRoutingActualShareUsesConfirmedCostInEachWindow(t *testing.T) {
	const hour = int64(3600)
	data := &channelKeyDashboardHour{
		channelType:   constant.ChannelTypeDeepSeek,
		labels:        map[string]string{"a": "Key #1", "b": "Key #2"},
		targetWeights: map[string]int{"a": 400, "b": 600}, appliedAt: hour + 15,
		amounts: map[string]channelKeyDashboardAmount{
			"a": {Cost: 5, KnownCost: 2, UnknownCost: 1},
			"b": {Cost: 7, KnownCost: 2},
		},
		spend: balanceSpendHour{Currency: "CNY", Cuts: []int64{3900, 3901, 4200, 4500}, ByKey: map[string][]balanceSpend{
			"a": {{Requests: 1, Amount: decimal.NewFromInt(3)}, {Requests: 1, Unknown: 1}, {Requests: 1, Amount: decimal.NewFromInt(2)}, {}, {}},
			"b": {{Requests: 1, Amount: decimal.NewFromInt(1)}, {}, {Requests: 1, Amount: decimal.NewFromInt(6)}, {}, {}},
		}},
	}
	target := model.DashboardTarget{Metric: "channel_key_official_cost", Instant: true}
	hours := map[int64]*channelKeyDashboardHour{hour: data}
	get := func(from, to int64) []model.DashboardSeries {
		return channelKeyDashboardSeries(model.DashboardQuery{From: from, To: to}, target, hours, &model.DashboardCoverage{EffectiveIntervalMS: to - from})
	}
	series := get(3600000, 7200000)
	require.Len(t, series, 2)
	assert.Equal(t, [][3]float64{{3600000, 3900000, 75}, {3900000, 4200000, 25}}, series[0].ActualHistory)
	assert.Equal(t, [][3]float64{{3600000, 3900000, 25}, {3900000, 4200000, 75}}, series[1].ActualHistory)
	assert.Equal(t, [][2]float64{{3600000, 4}, {3900000, 8}}, series[0].WindowCosts)
	assert.Empty(t, series[1].WindowCosts, "one copy of the shared denominator per channel")
	assert.Equal(t, [][2]float64{{3615000, 40}}, series[0].TargetHistory)
	assert.EqualValues(t, 1, series[0].Points[0].UnconfirmedCount)
	require.NotNil(t, series[0].Points[0].PartialValue)
	assert.Equal(t, 5.0, *series[0].Points[0].PartialValue)
	// USD, test calls or legacy hours use their confirmed CNY subtotal only.
	data.spend.Currency = "USD"
	for _, variant := range []string{"currency", "probe", "legacy"} {
		switch variant {
		case "probe":
			data.spend.Currency = "CNY"
			data.probes = 1
		case "legacy":
			data.probes = 0
			data.spend.ByKey = nil
		}
		actual := get(3600000, 7200000)[0].ActualHistory
		require.Len(t, actual, 1, variant)
		assert.Equal(t, []float64{3600000, 7200000}, actual[0][:2])
		assert.InDelta(t, 100.0*5/12, actual[0][2], 0.000001, variant)
	}
	// Only the in-range, non-probe seconds are eligible on a partial hour.
	data.detailed = true
	data.seconds = map[channelKeyDashboardSecond]channelKeyDashboardAmount{
		{at: 4000, key: "a"}:              {Cost: 10, KnownCost: 1},
		{at: 4001, key: "a"}:              {Cost: 1, KnownCost: 1},
		{at: 4001, key: "b"}:              {Cost: 4, KnownCost: 1},
		{at: 4002, key: "a", probe: true}: {Cost: 100, KnownCost: 1},
		{at: 4061, key: "a"}:              {UnknownCost: 1, Estimated: 1},
		{at: 4061, key: "b"}:              {Cost: 2, KnownCost: 1},
		{at: 4121, key: "a"}:              {Cost: 9, KnownCost: 1},
		{at: 4181, key: "b"}:              {Cost: 9, KnownCost: 1},
	}
	series = get(4000500, 4181000)
	assert.Equal(t, [][3]float64{{4001000, 4061000, 20}, {4121000, 4181000, 100}}, series[0].ActualHistory)
	assert.Equal(t, [][3]float64{{4001000, 4061000, 80}, {4061000, 4121000, 100}, {4121000, 4181000, 0}}, series[1].ActualHistory)
	target.Instant = false
	assert.Empty(t, get(4000500, 4181000)[0].ActualHistory)
	target.Instant = true
	target.Metric = "channel_key_tokens"
	assert.Empty(t, get(4000500, 4181000)[0].ActualHistory)

	// A long range combines monetary amounts, never the two percentages.
	coarse, costs := routingActualHistory([]routingCostWindow{
		{hour, hour + 3600, map[string]channelKeyDashboardAmount{"a": {Cost: 1}, "b": {Cost: 1}}},
		{hour + 3600, hour + 7200, map[string]channelKeyDashboardAmount{"b": {Cost: 8}}},
	}, []string{"a", "b"}, 1, 10799999)
	assert.Equal(t, [][3]float64{{3600000, 10799999, 10}}, coarse["a"])
	assert.Equal(t, [][2]float64{{3600000, 10}}, costs)
	assert.Equal(t, [][3]float64{{3600000, 10799999, 90}}, coarse["b"])
}

func TestSharedBalanceSameSecondDelivery(t *testing.T) {
	// In a shared wallet the second key responds first. Identical response
	// seconds must not turn a small debit into an apparent top-up.
	keys := []model.ChannelKeyBalance{
		{Index: 0, HistoryIdentity: "a", RawBalance: "999.50", RawCurrency: "CNY", ObservedAt: 1000, ObservedNanos: 210000000},
		{Index: 1, HistoryIdentity: "b", RawBalance: "1000.00", RawCurrency: "CNY", ObservedAt: 1000, ObservedNanos: 70000000},
	}
	known := map[string]string{"a": "shared", "b": "shared"}
	samples := []model.ChannelBalanceSample{{KeyBalances: keys}}
	alignSharedBalances(samples, known)
	for _, key := range samples[0].KeyBalances {
		assert.Empty(t, key.Error)
		assert.Equal(t, "999.50", key.RawBalance)
	}
	assert.Equal(t, "1000.00", keys[1].RawBalance, "stored evidence is unchanged")
	// Legacy observations have no subsecond component and retain index
	// order. A possible recharge still breaks continuity.
	keys[0].ObservedNanos, keys[1].ObservedNanos = 0, 0
	samples[0].KeyBalances = keys
	alignSharedBalances(samples, known)
	for _, key := range samples[0].KeyBalances {
		assert.Equal(t, "shared_balance_uncertain", key.Error)
	}
}

func TestRollingAccountShareLimits(t *testing.T) {
	accounts := []model.ChannelDailyAccountUsage{
		{KeyIdentities: []string{"disabled", "a", "b"}},
		{KeyIdentities: []string{"c"}},
	}
	weights := smoothedRoutingWeights(accounts, map[string]int{"a": 250, "b": 250, "c": 500}, []float64{0.54, 0.46})
	assert.NotContains(t, weights, "disabled")
	assert.Equal(t, weights["a"], weights["b"])
	assert.InDelta(t, 52, *accounts[0].TargetShare, 0.05, "move half the distance for a small change")
	weights = smoothedRoutingWeights(accounts, map[string]int{"a": 250, "b": 250, "c": 500}, []float64{0, 1})
	assert.Positive(t, weights["a"])
	assert.GreaterOrEqual(t, *accounts[0].TargetShare, 47.0)
	assert.Less(t, *accounts[0].TargetShare, 48.0)
	assert.InDelta(t, 100, *accounts[0].TargetShare+*accounts[1].TargetShare, 1e-9)
}

func runRollingBalanceCases(t *testing.T, db, logs *gorm.DB) {
	t.Helper()
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("SATELLITE_SYNC_NODES", "")
	old := common.LogConsumeEnabled
	common.LogConsumeEnabled = true
	t.Cleanup(func() { common.LogConsumeEnabled = old })
	require.NoError(t, db.AutoMigrate(&model.ChannelBalanceSample{}, &model.SystemInstance{}, &model.SystemTask{}))
	channel := &model.Channel{Name: "rolling test", Type: constant.ChannelTypeDeepSeek, Status: common.ChannelStatusEnabled,
		Key: "rolling-a\nrolling-b\nrolling-c", Group: "default", ChannelInfo: model.ChannelInfo{
			IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModeWeightedUsage,
			DailyBalanceWeighting: &model.ChannelDailyBalanceWeighting{Enabled: true},
		}}
	require.NoError(t, db.Create(channel).Error)
	t.Cleanup(func() {
		require.NoError(t, logs.Where("channel_id = ?", channel.Id).Delete(&model.Log{}).Error)
		require.NoError(t, db.Where("channel_id = ?", channel.Id).Delete(&model.ChannelBalanceSample{}).Error)
		require.NoError(t, db.Delete(channel).Error)
	})
	a, b, c := channel.KeyIdentity("rolling-a"), channel.KeyIdentity("rolling-b"), channel.KeyIdentity("rolling-c")
	base := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC).Unix()
	end := base + 86400
	record := func(at int64, balances ...float64) {
		t.Helper()
		row := &model.ChannelBalanceSample{CheckedAt: at + 125, StartedAt: at * 1e9, Success: true}
		for i, n := range balances {
			row.KeyBalances = append(row.KeyBalances, model.ChannelKeyBalance{Index: i, Balance: &n, RawBalance: decimal.NewFromFloat(n).String(), RawCurrency: "CNY", ObservedAt: at + int64(121+i)})
		}
		require.NoError(t, model.RecordChannelBalanceSample(channel, row))
	}
	// A and B share one balance. In the final round a debit lands between
	// their two reads, while C's external usage surges in the last hour.
	for h := range 24 {
		shared := float64(100 - h - min(h, 18))
		record(base+int64(h*3600), shared, shared, float64(200-h))
	}
	record(end, 58.44, 58, 168)
	tool := func(at int64, kind int) model.Log {
		return model.Log{ChannelId: channel.Id, CreatedAt: at, Type: kind, ModelName: constant.DeepSeekFetchModel, Other: fmt.Sprintf(`{"cache_tokens":0,"request_path":"/v1/tools/fetch","admin_info":{"usage_billing_path":"upstream","official_usage_key_identity":%q}}`, a)}
	}
	rows := []model.Log{
		tool(end-3600+121, model.LogTypeConsume), tool(end-3600+122, model.LogTypeTestConsume),
		tool(end+121, model.LogTypeConsume), tool(end+122, model.LogTypeConsume),
		{ChannelId: channel.Id, CreatedAt: end + 100, Type: model.LogTypeError, ModelName: constant.DeepSeekFetchModel, Other: fmt.Sprintf(`{"request_path":"/v1/tools/fetch","admin_info":{"official_usage_key_identity":%q,"deepseek_upstream_http_status":404}}`, b)},
		{ChannelId: channel.Id, CreatedAt: end + 105, Type: model.LogTypeConsume, ModelName: "deepseek-flash", CompletionTokens: 19, Other: fmt.Sprintf(`{"admin_info":{"official_usage_key_identity":%q,"local_count_tokens":true}}`, a)},
	}
	require.NoError(t, logs.Create(&rows).Error)
	for at := base; at <= end; at += 3600 {
		done, err := RefreshChannelKeyDashboardHour(t.Context(), channel.Id, at, at == end)
		require.NoError(t, err)
		require.True(t, done)
	}
	now := end + 420
	result, handled, err := rollingBalanceWeights(t.Context(), channel, now)
	require.NoError(t, err)
	require.True(t, handled)
	require.NotNil(t, result)
	require.Equal(t, "ready", result.Status)
	require.Len(t, result.Windows, 3)
	require.Len(t, result.Accounts, 2)
	for _, acc := range result.Accounts {
		require.NotNil(t, acc.TargetShare)
		if !slices.Contains(acc.KeyIdentities, a) {
			assert.Greater(t, *acc.TargetShare, 100.0/3)
			assert.LessOrEqual(t, *acc.TargetShare, 100.0/3+3)
			continue
		}
		assert.ElementsMatch(t, []string{a, b}, acc.KeyIdentities)
		assert.Equal(t, "0.015", acc.GatewayUsage, "includes test calls, excludes the right boundary")
		assert.Equal(t, "41.985", acc.ExternalUsage)
		assert.EqualValues(t, 1, acc.ConfirmedFreeRequests)
		assert.EqualValues(t, 1, acc.EstimatedRequests)
		assert.EqualValues(t, 1, acc.UnconfirmedRequests)
		assert.True(t, acc.ExternalUsageUpperBound)
		require.Len(t, acc.WindowShares, 3)
		assert.InDelta(t, 100*0.99/9.99, acc.WindowShares[0], 1e-8)
		assert.InDelta(t, 100*5.985/19.985, acc.WindowShares[1], 1e-8)
		assert.InDelta(t, 100*41.985/73.985, acc.WindowShares[2], 1e-8)
	}
	assert.Equal(t, result.Weights[a], result.Weights[b])
	assert.Greater(t, result.Weights[c], result.Weights[a])
	query := model.DashboardQuery{From: base * 1000, To: (end + 3600) * 1000, Queries: []model.DashboardTarget{
		{Metric: "channel_account_balance_decrease", RefID: "balance", Instant: true, Filters: model.DashboardFilters{Channels: []int{channel.Id}}},
		{Metric: "channel_key_official_cost", RefID: "cost", Instant: true, Filters: model.DashboardFilters{Channels: []int{channel.Id}}},
	}}
	report := QueryChannelKeyDashboard(t.Context(), query)
	require.Len(t, report.Series, 5)
	for _, series := range report.Series {
		point := series.Points[0]
		switch {
		case series.Labels["account"] == "Key #1,2":
			require.NotNil(t, point.Value)
			assert.InDelta(t, 42, *point.Value, 1e-8)
			require.NotNil(t, point.ExternalUsage)
			assert.InDelta(t, 41.985, *point.ExternalUsage, 1e-8)
			assert.True(t, point.ExternalUpperBound)
		case series.Labels["key_identity"] == a:
			require.NotNil(t, point.PartialValue)
			assert.InDelta(t, 0.015, *point.PartialValue, 1e-8, "user total excludes probes")
			assert.EqualValues(t, 1, point.EstimatedCount)
			require.Len(t, series.TargetHistory, 25)
			assert.InDelta(t, 100.0/3, series.TargetHistory[0][1], 1e-9)
			require.NotEmpty(t, series.ActualHistory)
			for _, row := range series.ActualHistory {
				assert.Equal(t, 100.0, row[2], "only this Key has confirmed paid site calls")
			}
		case series.Labels["key_identity"] == b:
			assert.EqualValues(t, 1, point.ConfirmedFreeCount)
			assert.Zero(t, point.UnconfirmedCount)
		}
	}
	late := tool(end+110, model.LogTypeConsume)
	require.NoError(t, logs.Create(&late).Error)
	waiting, _, err := rollingBalanceWeights(t.Context(), channel, now)
	require.NoError(t, err)
	require.Equal(t, "waiting_logs", waiting.Status, "a late import must be projected before applying weights")
	done, err := RefreshChannelKeyDashboardHour(t.Context(), channel.Id, end, true)
	require.NoError(t, err)
	require.True(t, done)
	n, err := ReconcileChannelDailyWeights(t.Context(), time.Unix(now, 0))
	require.NoError(t, err)
	require.Positive(t, n)
	var saved model.Channel
	require.NoError(t, db.First(&saved, channel.Id).Error)
	got := saved.ChannelInfo.DailyBalanceWeights
	require.NotNil(t, got)
	require.Equal(t, model.RollingBalanceSource, got.AppliedSource)
	assert.Equal(t, now, got.AppliedAt)
	for _, acc := range got.Accounts {
		if slices.Contains(acc.KeyIdentities, a) {
			assert.Equal(t, "0.02", acc.GatewayUsage)
		}
	}
	repeated, handled, err := rollingBalanceWeights(t.Context(), &saved, now+60)
	require.NoError(t, err)
	assert.True(t, handled)
	assert.Nil(t, repeated, "one observation cannot cause two moves")
	record(end+300, 100, 100, 167)
	done, err = RefreshChannelKeyDashboardHour(t.Context(), channel.Id, end, true)
	require.NoError(t, err)
	require.True(t, done)
	history := QueryChannelKeyDashboard(t.Context(), query)
	var targets [][2]float64
	for _, series := range history.Series {
		if series.Labels["key_identity"] == a {
			targets = series.TargetHistory
		}
	}
	require.Len(t, targets, 27, "observations include the exact activation between balance reads")
	assert.Equal(t, float64(now*1000), targets[25][0])
	assert.Equal(t, targets[25][1], targets[26][1])
	assert.Less(t, targets[25][1], targets[24][1])
	held, _, err := rollingBalanceWeights(t.Context(), &saved, now+300)
	require.NoError(t, err)
	require.Equal(t, "balance_increased", held.Status)
	require.NoError(t, model.SaveChannelDailyWeights(t.Context(), &saved, held))
	assert.Equal(t, got.Weights, held.Weights)
	assert.Equal(t, got.AppliedAt, held.AppliedAt)
	assert.Equal(t, got.Accounts, held.Accounts)
	require.Error(t, model.SaveChannelDailyWeights(t.Context(), channel, got), "stale worker cannot rewind the target")
}

func runDailyBalanceReferenceCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	t.Setenv("SATELLITE_SYNC_NODES", "")
	require.NoError(t, db.AutoMigrate(&model.ChannelBalanceSample{}, &model.SystemInstance{}))
	channel := &model.Channel{Name: "daily reference", Type: constant.ChannelTypeDeepSeek, Key: "daily-reference-a\ndaily-reference-b\ndaily-reference-c", Group: "default", ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 3, MultiKeyMode: constant.MultiKeyModeWeightedUsage}}
	channel.ChannelInfo.DailyBalanceWeighting = &model.ChannelDailyBalanceWeighting{Enabled: true}
	require.NoError(t, db.Create(channel).Error)
	t.Cleanup(func() {
		require.NoError(t, logDB.Where("channel_id = ?", channel.Id).Delete(&model.Log{}).Error)
		require.NoError(t, db.Where("channel_id = ?", channel.Id).Delete(&model.ChannelBalanceSample{}).Error)
		require.NoError(t, db.Delete(channel).Error)
	})
	a, b := channel.KeyIdentity("daily-reference-a"), channel.KeyIdentity("daily-reference-b")
	c := channel.KeyIdentity("daily-reference-c")
	identities, err := channel.BalanceHistoryIdentityByKey()
	require.NoError(t, err)
	start := time.Date(2026, time.December, 4, 0, 0, 0, 0, time.FixedZone("CST", 8*3600)).Unix()
	end := start + 86400
	samples := make([]model.ChannelBalanceSample, 0, 2)
	for index, boundary := range []int64{start, end} {
		balance := "100.00"
		if index == 1 {
			balance = "90.00"
		}
		keys := []model.ChannelKeyBalance{
			{Index: 0, HistoryIdentity: identities[a], RawBalance: balance, RawCurrency: "CNY", BoundaryAt: boundary, ObservedAt: boundary + 2},
			{Index: 1, HistoryIdentity: identities[b], RawBalance: balance, RawCurrency: "CNY", BoundaryAt: boundary, ObservedAt: boundary + 3},
		}
		independentBalance := "200"
		if index == 1 {
			independentBalance = "190"
		}
		keys = append(keys, model.ChannelKeyBalance{Index: 2, HistoryIdentity: identities[c], RawBalance: independentBalance, RawCurrency: "CNY", BoundaryAt: boundary, ObservedAt: boundary + 4})
		encoded, err := common.Marshal(keys)
		require.NoError(t, err)
		// A slow final key can finish after the boundary tolerance without
		// invalidating earlier keys' correctly timestamped observations.
		samples = append(samples, model.ChannelBalanceSample{ChannelID: channel.Id, CheckedAt: boundary + 150, KeyBalancesJSON: string(encoded), Success: true})
	}
	require.NoError(t, db.Create(&samples).Error)
	logs := make([]model.Log, 0, 2)
	for index, identity := range []string{a, b} {
		other, err := common.Marshal(map[string]any{"cache_tokens": 0, "stream_status": map[string]string{"status": "ok"}, "admin_info": map[string]any{"official_usage_key_identity": identity, "usage_billing_path": "billing-usage-openai", "cost": map[string]int{"cost_quota": 0}}})
		require.NoError(t, err)
		kind := model.LogTypeConsume
		if index == 1 {
			kind = model.LogTypeTestConsume
		}
		logs = append(logs, model.Log{ChannelId: channel.Id, CreatedAt: start + 3600, Type: kind, ModelName: "deepseek-flash", PromptTokens: (index + 1) * 1_000_000, IsStream: true, Other: string(other)})
	}
	require.NoError(t, logDB.Create(&logs).Error)
	outside := []model.Log{
		{ChannelId: channel.Id, CreatedAt: start, Type: model.LogTypeError, Other: `{}`},
		{ChannelId: channel.Id, CreatedAt: end + 120, Type: model.LogTypeError, Other: `{}`},
	}
	require.NoError(t, logDB.Create(&outside).Error)
	result, err := reconcileDailyWeightChannel(t.Context(), channel, start, end, end+3600)
	require.NoError(t, err)
	require.Len(t, result.Accounts, 2, "matching start/end balances merge; a different balance remains independent")
	assert.Equal(t, "ready", result.Status)
	assert.Equal(t, map[string]int{a: 350, b: 350, c: 1000}, result.Weights, "external account usage 7:10 is split across two shared Keys without doubling its weight")
	for _, account := range result.Accounts {
		assert.Equal(t, "ready", account.Status)
		if slices.Contains(account.KeyIdentities, a) {
			assert.ElementsMatch(t, []string{a, b}, account.KeyIdentities)
			assert.Equal(t, "3", account.GatewayUsage, "ordinary and test calls use official prices despite configured zero cost")
			assert.Equal(t, "7", account.ExternalUsage)
			assert.EqualValues(t, 2, account.Requests)
		} else {
			assert.Equal(t, "10", account.ExternalUsage)
		}
	}
	channel.ChannelInfo.MultiKeyStatusList = map[int]int{1: common.ChannelStatusManuallyDisabled}
	result, err = reconcileDailyWeightChannel(t.Context(), channel, start, end, end+3600)
	require.NoError(t, err)
	assert.Equal(t, map[string]int{a: 700, b: 1, c: 1000}, result.Weights, "disabled credentials still count in account consumption but do not dilute its available routing share")
	channel.ChannelInfo.MultiKeyStatusList = nil
	for _, tc := range []struct {
		name, sharedEnd, otherEnd, status string
		weights                           map[string]int
	}{
		{"zero external usage retains the prior rule", "97", "200", "no_external_usage", nil},
		{"official usage cannot exceed balance decline", "98", "200", "balance_mismatch", nil},
		{"idle accounts retain a nonzero routing floor", "90", "200", "ready", map[string]int{a: 1000, b: 1000, c: 1}},
		{"recharge does not become negative external usage", "101", "190", "balance_increased", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var keys []model.ChannelKeyBalance
			require.NoError(t, common.UnmarshalJsonStr(samples[1].KeyBalancesJSON, &keys))
			keys[0].RawBalance, keys[1].RawBalance, keys[2].RawBalance = tc.sharedEnd, tc.sharedEnd, tc.otherEnd
			encoded, err := common.Marshal(keys)
			require.NoError(t, err)
			require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[1].ID).Update("key_balances_json", string(encoded)).Error)
			got, err := reconcileDailyWeightChannel(t.Context(), channel, start, end, end+3600)
			require.NoError(t, err)
			assert.Equal(t, tc.status, got.Status)
			assert.Equal(t, tc.weights, got.Weights)
		})
	}
	require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[1].ID).Update("key_balances_json", samples[1].KeyBalancesJSON).Error)
	t.Run("existing 24 hour balances seed provisional weights", func(t *testing.T) {
		// The historical monitoring representation predates per-Key native
		// currency and observation timestamps. Its existing CNY amounts remain
		// usable, but must not be presented as exact midnight observations.
		require.NoError(t, logDB.Delete(&outside).Error)
		for index, sample := range samples {
			var keys []model.ChannelKeyBalance
			require.NoError(t, common.UnmarshalJsonStr(sample.KeyBalancesJSON, &keys))
			for keyIndex := range keys {
				amount, err := decimal.NewFromString(keys[keyIndex].RawBalance)
				require.NoError(t, err)
				balance := amount.InexactFloat64()
				keys[keyIndex].Balance = &balance
				keys[keyIndex].RawBalance, keys[keyIndex].RawCurrency = "", ""
				keys[keyIndex].ObservedAt, keys[keyIndex].BoundaryAt = 0, 0
			}
			encoded, err := common.Marshal(keys)
			require.NoError(t, err)
			require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", sample.ID).Update("key_balances_json", string(encoded)).Error)
			defer func() {
				require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[index].ID).Updates(map[string]any{"key_balances_json": samples[index].KeyBalancesJSON, "checked_at": samples[index].CheckedAt}).Error)
			}()
		}
		got, err := reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
		require.NoError(t, err)
		require.Equal(t, "ready", got.Status)
		assert.Equal(t, "history_24h", got.Source)
		assert.Equal(t, start+150, got.StartedAt)
		assert.Equal(t, end+150, got.EndedAt)
		assert.Equal(t, map[string]int{a: 350, b: 350, c: 1000}, got.Weights)
		for _, account := range got.Accounts {
			assert.Equal(t, "normalized_cny_history", account.Evidence)
		}
		t.Run("direct search and fetch do not block all account weights", func(t *testing.T) {
			tools := make([]model.Log, 0, 2)
			for _, call := range []struct{ identity, path, model string }{
				{a, "/v1/tools/search", constant.DeepSeekSearchModel},
				{c, "/v1/tools/fetch", constant.DeepSeekFetchModel},
			} {
				metadata, err := common.Marshal(map[string]any{
					"request_path": call.path, "cache_tokens": 0,
					"admin_info": map[string]any{"usage_billing_path": usageBillingPathUpstream, "key_routing": map[string]string{"key_identity": call.identity}, "cost": map[string]int{"cost_quota": 0}},
				})
				require.NoError(t, err)
				tools = append(tools, model.Log{ChannelId: channel.Id, CreatedAt: start + 7200, Type: model.LogTypeConsume, ModelName: call.model, Other: string(metadata)})
			}
			require.NoError(t, logDB.Create(&tools).Error)
			t.Cleanup(func() { require.NoError(t, logDB.Delete(&tools).Error) })
			priced, err := reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
			require.NoError(t, err)
			require.Equal(t, "ready", priced.Status)
			assert.Equal(t, map[string]int{a: 350, b: 350, c: 1000}, priced.Weights)
			require.Len(t, priced.Accounts, 2)
			for _, account := range priced.Accounts {
				assert.Equal(t, "ready", account.Status)
				if slices.Contains(account.KeyIdentities, a) {
					assert.Equal(t, "3.005", account.GatewayUsage)
					assert.Equal(t, "6.995", account.ExternalUsage)
					assert.EqualValues(t, 3, account.Requests)
				} else {
					assert.Equal(t, "0.005", account.GatewayUsage)
					assert.Equal(t, "9.995", account.ExternalUsage)
					assert.EqualValues(t, 1, account.Requests)
				}
			}
		})
		var historicalFirst string
		require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Select("key_balances_json").Where("id = ?", samples[0].ID).Scan(&historicalFirst).Error)
		var historicalKeys []model.ChannelKeyBalance
		require.NoError(t, common.UnmarshalJsonStr(historicalFirst, &historicalKeys))
		historicalKeys = slices.DeleteFunc(historicalKeys, func(key model.ChannelKeyBalance) bool { return key.Index == 1 })
		encoded, err := common.Marshal(historicalKeys)
		require.NoError(t, err)
		require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[0].ID).Update("key_balances_json", string(encoded)).Error)
		partial, err := reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
		require.NoError(t, err)
		require.Equal(t, "ready", partial.Status)
		assert.Equal(t, map[string]int{a: 900, b: 950, c: 1000}, partial.Weights)
		assert.InDelta(t, 1.0/3, float64(partial.Weights[b])/float64(partial.Weights[a]+partial.Weights[b]+partial.Weights[c]), 0.001,
			"missing opening history preserves the prior target share instead of starving the new Key")
		for _, account := range partial.Accounts {
			if slices.Contains(account.KeyIdentities, b) {
				assert.Equal(t, "incomplete_history", account.Status)
				assert.Equal(t, "retained_target_share", account.Evidence)
				assert.Empty(t, account.StartBalance)
				assert.EqualValues(t, 1, account.UnconfirmedRequests)
			} else {
				assert.True(t, account.ExternalUsageUpperBound)
			}
		}
		require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[0].ID).Update("key_balances_json", historicalFirst).Error)
		legacyMetadata, err := common.Marshal(map[string]any{"cache_tokens": 0, "admin_info": map[string]any{"usage_billing_path": "upstream", "key_routing": map[string]string{"key_identity": a}}})
		require.NoError(t, err)
		require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", logs[0].Id).Updates(map[string]any{"is_stream": false, "other": string(legacyMetadata)}).Error)
		unknownMetadata, err := common.Marshal(map[string]any{"status_code": 422, "admin_info": map[string]any{"key_routing": map[string]string{"key_identity": a}}})
		require.NoError(t, err)
		unknown := model.Log{ChannelId: channel.Id, CreatedAt: start + 7200, Type: model.LogTypeError, ModelName: "deepseek-flash", Other: string(unknownMetadata)}
		require.NoError(t, logDB.Create(&unknown).Error)
		estimated, err := reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
		require.NoError(t, err)
		require.Equal(t, "ready", estimated.Status)
		for _, account := range estimated.Accounts {
			if slices.Contains(account.KeyIdentities, a) {
				assert.Equal(t, "3", account.GatewayUsage)
				assert.Equal(t, "7", account.ExternalUsage)
				assert.EqualValues(t, 1, account.EstimatedRequests)
				assert.EqualValues(t, 1, account.UnconfirmedRequests)
				assert.True(t, account.ExternalUsageUpperBound)
			}
		}
		require.NoError(t, logDB.Delete(&unknown).Error)
		require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", logs[0].Id).Updates(map[string]any{"is_stream": logs[0].IsStream, "other": logs[0].Other}).Error)
		require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", logs[0].Id).Update("model_name", "unknown-native-price").Error)
		unpriced, err := reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
		require.NoError(t, err)
		assert.Equal(t, "usage_incomplete", unpriced.Status, "unknown successful pricing cannot be silently counted as external consumption")
		assert.Empty(t, unpriced.Weights)
		require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", logs[0].Id).Update("model_name", logs[0].ModelName).Error)
		// Persisted routing provenance survives a later waiting state. A
		// completed calendar day can then replace the provisional allocation.
		require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
		got.Day, got.AppliedDay, got.AppliedSource = "2026-12-04", "2026-12-04", got.Source
		got.AppliedStartedAt, got.AppliedEndedAt = got.StartedAt, got.EndedAt
		require.NoError(t, model.SaveChannelDailyWeights(t.Context(), channel, got))
		waiting := &model.ChannelDailyWeightResult{Day: "2026-12-05", Source: "calendar_day", CheckedAt: end + 7200, Status: "waiting_boundaries"}
		require.NoError(t, model.SaveChannelDailyWeights(t.Context(), channel, waiting))
		assert.Equal(t, "history_24h", waiting.AppliedSource)
		assert.Equal(t, got.AppliedStartedAt, waiting.AppliedStartedAt)
		assert.Equal(t, got.AppliedEndedAt, waiting.AppliedEndedAt)
		assert.Equal(t, got.Weights, waiting.Weights)
		calendar := *got
		calendar.Day, calendar.AppliedDay = "2026-12-05", "2026-12-05"
		calendar.Source, calendar.AppliedSource = "calendar_day", "calendar_day"
		calendar.CheckedAt = end + 10800
		require.NoError(t, model.SaveChannelDailyWeights(t.Context(), channel, &calendar))
		var stored model.Channel
		require.NoError(t, db.First(&stored, channel.Id).Error)
		require.NotNil(t, stored.ChannelInfo.DailyBalanceWeights)
		assert.Equal(t, "calendar_day", stored.ChannelInfo.DailyBalanceWeights.AppliedSource)
		require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
		// Neither a shorter history nor an entirely absent usage history
		// establishes a full-day allocation.
		require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[1].ID).Update("checked_at", end+149).Error)
		got, err = reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
		require.NoError(t, err)
		assert.Equal(t, "incomplete_history", got.Status)
		require.NoError(t, db.Model(&model.ChannelBalanceSample{}).Where("id = ?", samples[1].ID).Update("checked_at", end+150).Error)
		require.NoError(t, logDB.Model(&model.Log{}).Where("channel_id = ?", channel.Id).Update("created_at", start).Error)
		got, err = reconcileHistoricalDailyWeights(t.Context(), channel, end+3600)
		require.NoError(t, err)
		assert.Equal(t, "usage_incomplete", got.Status)
		for _, log := range logs {
			require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", log.Id).Update("created_at", log.CreatedAt).Error)
		}
	})
	t.Run("late synchronized logs sharing a second span multiple pages", func(t *testing.T) {
		// Later IDs can have earlier timestamps than both existing requests.
		late := make([]model.Log, 257)
		for i := range late {
			late[i] = model.Log{ChannelId: channel.Id, CreatedAt: start + 20, Type: model.LogTypeConsume,
				ModelName: "deepseek-flash", PromptTokens: 1000, IsStream: true, Other: logs[0].Other}
		}
		require.NoError(t, logDB.CreateInBatches(&late, 20).Error)
		t.Cleanup(func() { require.NoError(t, logDB.Delete(&late).Error) })
		got, err := reconcileDailyWeightChannel(t.Context(), channel, start, end, end+3600)
		require.NoError(t, err)
		require.Equal(t, "ready", got.Status)
		assert.Equal(t, map[string]int{a: 337, b: 337, c: 1000}, got.Weights)
		for _, account := range got.Accounts {
			if slices.Contains(account.KeyIdentities, a) {
				assert.EqualValues(t, 259, account.Requests)
				assert.Equal(t, "3.257", account.GatewayUsage)
			}
		}
	})
	t.Run("partial day uses confirmed official costs and revisits missing evidence", func(t *testing.T) {
		oldLogging := common.LogConsumeEnabled
		common.LogConsumeEnabled = true
		t.Cleanup(func() { common.LogConsumeEnabled = oldLogging })
		require.NoError(t, db.AutoMigrate(&model.SystemTask{}))
		require.NoError(t, model.SaveChannelDailyWeights(t.Context(), channel, &model.ChannelDailyWeightResult{
			Day: "2026-12-03", CheckedAt: end - 3600, Status: "ready", Source: "history_24h",
			AppliedDay: "2026-12-03", AppliedSource: "history_24h", Weights: map[string]int{a: 1000, b: 1000, c: 1000},
		}))
		require.NoError(t, model.SaveChannelDailyWeights(t.Context(), channel, &model.ChannelDailyWeightResult{
			Day: "2026-12-04", CheckedAt: end + 360, Status: "usage_incomplete", Source: "calendar_day",
		}))
		partial := []model.Log{
			{ChannelId: channel.Id, CreatedAt: start + 20, Type: model.LogTypeConsume, ModelName: "deepseek-flash", CompletionTokens: 500,
				Other: fmt.Sprintf(`{"cache_tokens":0,"admin_info":{"official_usage_key_identity":"%s","local_count_tokens":true},"stream_status":{"status":"error","end_reason":"client_gone"}}`, a)},
			{ChannelId: channel.Id, CreatedAt: start + 21, Type: model.LogTypeConsume, ModelName: "deepseek-flash", PromptTokens: 1_000_000,
				Other: fmt.Sprintf(`{"cache_tokens":0,"admin_info":{"key_routing":{"key_identity":"%s"},"usage_billing_path":"upstream"}}`, b)},
			{ChannelId: channel.Id, CreatedAt: start + 22, Type: model.LogTypeError, ModelName: "deepseek-flash", Other: logs[0].Other},
		}
		require.NoError(t, logDB.Create(&partial).Error)
		t.Cleanup(func() {
			require.NoError(t, logDB.Delete(&partial).Error)
			require.NoError(t, db.Model(channel).Update("channel_info", channel.ChannelInfo).Error)
		})
		run := func(now int64, processed int) *model.ChannelDailyWeightResult {
			t.Helper()
			n, err := ReconcileChannelDailyWeights(t.Context(), time.Unix(now, 0))
			require.NoError(t, err)
			require.Equal(t, processed, n)
			var current model.Channel
			require.NoError(t, db.First(&current, channel.Id).Error)
			require.NotNil(t, current.ChannelInfo.DailyBalanceWeights)
			return current.ChannelInfo.DailyBalanceWeights
		}
		firstCheck := end + 7*3600
		got := run(firstCheck, 1)
		require.Equal(t, "ready", got.Status)
		assert.Equal(t, "2026-12-04", got.AppliedDay)
		assert.Equal(t, "calendar_day", got.AppliedSource)
		assert.Equal(t, map[string]int{a: 350, b: 350, c: 1000}, got.Weights)
		require.Len(t, got.Accounts, 2)
		for _, account := range got.Accounts {
			if slices.Contains(account.KeyIdentities, a) {
				assert.Equal(t, "3", account.GatewayUsage)
				assert.Equal(t, "7", account.ExternalUsage)
				assert.EqualValues(t, 5, account.Requests)
				assert.EqualValues(t, 3, account.UnconfirmedRequests)
				assert.True(t, account.ExternalUsageUpperBound)
			} else {
				assert.False(t, account.ExternalUsageUpperBound)
			}
		}
		run(firstCheck+300, 0)
		assert.Equal(t, got.Weights, run(firstCheck+6*3600, 1).Weights)
		run(firstCheck+6*3600+300, 0)
		for _, log := range partial {
			require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", log.Id).Updates(map[string]any{
				"type": model.LogTypeConsume, "other": logs[0].Other, "prompt_tokens": 1_000_000, "completion_tokens": 0,
			}).Error)
		}
		recovered := run(firstCheck+12*3600, 1)
		assert.Equal(t, map[string]int{a: 200, b: 200, c: 1000}, recovered.Weights)
		for _, account := range recovered.Accounts {
			assert.Zero(t, account.UnconfirmedRequests)
			assert.False(t, account.ExternalUsageUpperBound)
		}
		run(end+20*3600, 0)
	})
	t.Run("missing evidence alone cannot justify routing more traffic", func(t *testing.T) {
		unknown := model.Log{ChannelId: channel.Id, CreatedAt: start + 20, Type: model.LogTypeError, ModelName: "deepseek-flash",
			Other: fmt.Sprintf(`{"admin_info":{"official_usage_key_identity":"%s"}}`, c)}
		require.NoError(t, logDB.Create(&unknown).Error)
		t.Cleanup(func() { require.NoError(t, logDB.Delete(&unknown).Error) })
		original := *channel
		original.ChannelInfo.DailyBalanceWeights = &model.ChannelDailyWeightResult{Weights: map[string]int{a: 250, b: 250, c: 1000}}
		got, err := reconcileDailyWeightChannel(t.Context(), &original, start, end, end+3600)
		require.NoError(t, err)
		assert.Equal(t, "ready", got.Status)
		assert.Equal(t, original.ChannelInfo.DailyBalanceWeights.Weights, got.Weights)
		require.NoError(t, logDB.Model(&model.Log{}).Where("id = ?", unknown.Id).Update("other", "{}").Error)
		got, err = reconcileDailyWeightChannel(t.Context(), channel, start, end, end+3600)
		require.NoError(t, err)
		assert.Equal(t, "usage_incomplete", got.Status)
		assert.Empty(t, got.Weights, "unattributed records cannot be assigned to an account")
	})
	require.NoError(t, db.Delete(&samples[0]).Error)
	result, err = reconcileDailyWeightChannel(t.Context(), channel, start, end, end+3600)
	require.NoError(t, err)
	assert.Equal(t, "waiting_boundaries", result.Status, "hourly history cannot invent a missing midnight reading")
	t.Setenv("SATELLITE_SYNC_NODES", `{"daily-reference-peer":"synthetic-only"}`)
	info := SystemInstanceInfo{ConsumeLogging: &model.SatelliteConsumeLogging{Enabled: true, Since: start - 1}, SatelliteSync: &SatelliteSyncProgress{
		Logs:   SatelliteSyncLaneProgress{UpdatedAt: end + 3600, PendingCount: common.GetPointer(int64(0)), OldestPendingAt: common.GetPointer(int64(0)), LastSuccessAt: end - 3600},
		Traces: SatelliteSyncLaneProgress{PendingCount: common.GetPointer(int64(100000)), ErrorCode: "sync_failed"},
	}}
	require.NoError(t, model.UpsertSystemInstance("daily-reference-peer", info, end-86400, end+3600))
	t.Cleanup(func() {
		require.NoError(t, db.Where("node_name = ?", "daily-reference-peer").Delete(&model.SystemInstance{}).Error)
	})
	complete, err := dailyWeightLogsComplete(end+3600, start, end+120)
	require.NoError(t, err)
	assert.True(t, complete, "a fresh empty model-log queue is complete even without new requests after midnight; trace backlog is independent")
	info.ConsumeLogging.Since = start + 1
	require.NoError(t, model.UpsertSystemInstance("daily-reference-peer", info, end-86400, end+3600))
	complete, err = dailyWeightLogsComplete(end+3600, start, end+120)
	require.NoError(t, err)
	assert.False(t, complete, "an empty queue cannot prove usage while the satellite was still waiting to enable consumption logs")
	complete, err = dailyWeightLogEvidenceComplete(end+3600, start, end+120, true)
	require.NoError(t, err)
	assert.True(t, complete, "provisional historical observations do not require a newly introduced logging-since proof to predate the history")
	info.ConsumeLogging.Since = start - 1
	info.SatelliteSync.Logs.PendingCount = common.GetPointer(int64(1))
	info.SatelliteSync.Logs.OldestPendingAt = common.GetPointer(end - 1)
	require.NoError(t, model.UpsertSystemInstance("daily-reference-peer", info, end-86400, end+3600))
	complete, err = dailyWeightLogsComplete(end+3600, start, end+120)
	require.NoError(t, err)
	assert.False(t, complete, "prior-day model logs must arrive before adjusting weights")
	complete, err = dailyWeightLogEvidenceComplete(end+3600, start, end+120, true)
	require.NoError(t, err)
	assert.False(t, complete, "historical seeding still waits for relevant model logs to arrive")
}

func runFixedPriceAccountingCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	const mixed = `len <= 32000 ? tier("short", fixed(0.01)) : tier("long", p * 2)`
	const flat = `tier("request", fixed(0.01))`
	const startingQuota = 2_000_000
	const imageExpression = `tier("standard", p * 5 + cr * 1.25 + img * 8 + img_cr * 2 + c * 30)`
	imageUsage := &dto.Usage{PromptTokens: 1000, CompletionTokens: 100, TotalTokens: 1100,
		PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 300, ImageTokens: 600, CachedTokensDetails: &dto.CachedTokenDetails{ImageTokens: common.GetPointer(200)}}}
	operation_setting.SetToolPriceForTest("fixed_billing_tool", 4)
	t.Cleanup(func() { operation_setting.DeleteToolPriceForTest("fixed_billing_tool") })
	for index, tc := range []struct {
		name, expression                          string
		estimate                                  int
		usage                                     *dto.Usage
		audio, stream, refund, insufficient, tool bool
		realtime, reserveInsufficient             bool
		wallet, outboundImages, retryReservation  int
		groupRatio                                float64
		want                                      int
		unit                                      billingexpr.BillingUnit
		requestedImages, actualImages             int
	}{
		{name: "missing usage charges once", expression: flat, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "zero usage charges once", expression: flat, usage: &dto.Usage{}, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "stream charges once", expression: flat, stream: true, usage: &dto.Usage{PromptTokens: 100, CompletionTokens: 20, TotalTokens: 120}, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "audio zero usage charges once", expression: flat, audio: true, usage: &dto.Usage{}, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "audio missing usage charges once", expression: flat, audio: true, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "token reservation refunds to fixed price", expression: mixed, estimate: 50000, usage: &dto.Usage{PromptTokens: 100, TotalTokens: 100}, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "fixed reservation settles token fallback", expression: mixed, estimate: 100, usage: &dto.Usage{PromptTokens: 50000, TotalTokens: 50000}, want: 50000, unit: billingexpr.BillingUnitToken},
		{name: "missing usage uses estimated token fallback", expression: mixed, estimate: 50000, want: 50000, unit: billingexpr.BillingUnitToken},
		{name: "evaluation error retains fixed reservation metadata", expression: `p == 50 ? tier("error", param("missing") * p + img_cr * 2) : tier("request", fixed(0.01))`, estimate: 100, usage: &dto.Usage{PromptTokens: 50, TotalTokens: 50}, want: 5000, unit: billingexpr.BillingUnitRequest},
		{name: "explicit zero remains free", expression: `tier("free", fixed(0))`, usage: &dto.Usage{PromptTokens: 100, TotalTokens: 100}, unit: billingexpr.BillingUnitRequest},
		{name: "multipliers and separate tool surcharge", expression: flat + ` * (param("fast") == true ? 2 : 1)`, groupRatio: 1.5, tool: true, want: 18000, unit: billingexpr.BillingUnitRequest},
		{name: "failed request refunds exactly once", expression: flat, refund: true},
		{name: "insufficient wallet never reserves tokens", expression: flat, insufficient: true},
		{name: "image cache stream settles usage and refunds unused reservation", expression: imageExpression, estimate: 10000, usage: imageUsage, stream: true, want: 4113, unit: billingexpr.BillingUnitToken},
		{name: "audio settlement records image cache billing inputs", expression: imageExpression, estimate: 10000, usage: imageUsage, audio: true, want: 4113, unit: billingexpr.BillingUnitToken},
		{name: "realtime records actual expression inputs", expression: imageExpression, estimate: 10000, usage: imageUsage, realtime: true, want: 4000, unit: billingexpr.BillingUnitToken},
		{name: "image cache insufficient wallet never reserves tokens", expression: imageExpression, estimate: 10000, insufficient: true},
		{name: "image quantity refunds missing images", expression: `tier("image", fixed(0.04)) * image_count`, requestedImages: 3, actualImages: 2, want: 40000, unit: billingexpr.BillingUnitRequest},
		{name: "image quantity keeps request when actual missing", expression: `tier("image", fixed(0.04)) * image_count`, requestedImages: 3, want: 60000, unit: billingexpr.BillingUnitRequest},
		{name: "image quantity zero price stays free", expression: `tier("image", fixed(0)) * image_count`, requestedImages: 3, actualImages: 2, unit: billingexpr.BillingUnitRequest},
		{name: "image quantity failure refunds reservation", expression: `tier("image", fixed(0.04)) * image_count`, requestedImages: 3, refund: true},
		{name: "image quantity exceeds one-image wallet before submission", expression: `tier("image", fixed(0.04)) * image_count`, requestedImages: 4, wallet: 20000, insufficient: true},
		{name: "image override reserves extra quantity", expression: `tier("image", fixed(0.04)) * image_count`, requestedImages: 1, outboundImages: 4, want: 80000, unit: billingexpr.BillingUnitRequest},
		{name: "image override cannot exceed remaining wallet", expression: `tier("image", fixed(0.04)) * image_count`, requestedImages: 1, outboundImages: 4, wallet: 40000, reserveInsufficient: true, refund: true},
		{name: "task retry holds a pricier channel and refunds all of it", expression: flat, retryReservation: 40000, refund: true},
		{name: "task retry cannot exceed remaining wallet", expression: flat, retryReservation: 40000, wallet: 20000, reserveInsufficient: true, refund: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			quota := startingQuota
			if tc.insufficient {
				quota = 1
			}
			if tc.wallet > 0 {
				quota = tc.wallet
			}
			user := model.User{Username: fmt.Sprintf("fixed_billing_%d", index), Quota: quota, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: fmt.Sprintf("fixed-billing-test-%d", index), Name: "fixed-billing", RemainQuota: startingQuota, Status: common.TokenStatusEnabled}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: "fixed-billing", Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			t.Cleanup(func() {
				require.NoError(t, logDB.Where("user_id = ?", user.Id).Delete(&model.Log{}).Error)
				require.NoError(t, db.Unscoped().Delete(&token).Error)
				require.NoError(t, db.Unscoped().Delete(&user).Error)
				require.NoError(t, db.Unscoped().Delete(&channel).Error)
			})
			group := tc.groupRatio
			if group == 0 {
				group = 1
			}
			request := &billingexpr.RequestInput{Body: []byte(`{"fast":true}`)}
			if tc.requestedImages > 0 {
				request.ImageCount = &tc.requestedImages
			}
			cost, trace, err := billingexpr.RunExprWithRequest(tc.expression, billingexpr.TokenParams{P: float64(tc.estimate), Len: float64(tc.estimate)}, *request)
			require.NoError(t, err)
			reservation, err := billingexpr.QuotaRoundStrict(cost / 1_000_000 * common.QuotaPerUnit * group)
			require.NoError(t, err)
			snapshot := &billingexpr.BillingSnapshot{BillingMode: "tiered_expr", ExprString: tc.expression, ExprHash: billingexpr.ExprHashString(tc.expression), QuotaPerUnit: common.QuotaPerUnit, GroupRatio: group, EstimatedTier: trace.MatchedTier, EstimatedBillingUnit: trace.BillingUnit, EstimatedFixedPrice: trace.FixedPrice, EstimatedQuotaAfterGroup: reservation}
			snapshot.EstimatedImageCount = trace.ImageCount
			info := &relaycommon.RelayInfo{UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id}, OriginModelName: "fixed-test", UsingGroup: "default", UserGroup: "default", UserSetting: dto.UserSetting{BillingPreference: "wallet_only"}, ForcePreConsume: true, StartTime: time.Now(), IsStream: tc.stream, RelayFormat: types.RelayFormatOpenAI, PriceData: hosttypes.PriceData{GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: group}}, TieredBillingSnapshot: snapshot, BillingRequestInput: request}
			info.SetEstimatePromptTokens(tc.estimate)
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			if tc.expression == imageExpression {
				ctx.Request.URL.Path = "/v1/images/generations"
				info.RelayMode = relayconstant.RelayModeImagesGenerations
			}
			apiErr := PreConsumeBilling(ctx, reservation, info)
			if tc.insufficient {
				require.NotNil(t, apiErr)
				assert.Equal(t, types.ErrorCodeInsufficientUserQuota, apiErr.GetErrorCode())
			} else {
				require.Nil(t, apiErr)
				held, err := model.GetUserQuota(user.Id, true)
				require.NoError(t, err)
				assert.Equal(t, quota-reservation, held)
				if tc.outboundImages > 0 {
					reserveErr := PrepareImageBillingForRequest(ctx, info, tc.outboundImages)
					if tc.reserveInsufficient {
						require.NotNil(t, reserveErr)
						assert.Equal(t, types.ErrorCodeInsufficientUserQuota, reserveErr.GetErrorCode())
						assert.Equal(t, reservation, info.Billing.GetPreConsumedQuota())
					} else {
						require.Nil(t, reserveErr)
						assert.Equal(t, tc.want, info.Billing.GetPreConsumedQuota())
					}
				}
				if tc.retryReservation > 0 {
					retryErr := PreConsumeBilling(ctx, tc.retryReservation, info)
					if tc.reserveInsufficient {
						require.NotNil(t, retryErr)
						assert.Equal(t, types.ErrorCodeInsufficientUserQuota, retryErr.GetErrorCode())
						assert.Equal(t, reservation, info.Billing.GetPreConsumedQuota())
					} else {
						require.Nil(t, retryErr)
						assert.Equal(t, tc.retryReservation, info.Billing.GetPreConsumedQuota())
					}
				}
				if tc.refund {
					refunded := make(chan struct{}, 1)
					const callback = "fixed_billing_refund_observed"
					require.NoError(t, db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table == "tokens" && tx.Error == nil {
							select {
							case refunded <- struct{}{}:
							default:
							}
						}
					}))
					t.Cleanup(func() { require.NoError(t, db.Callback().Update().Remove(callback)) })
					info.Billing.Refund(ctx)
					info.Billing.Refund(ctx)
					select {
					case <-refunded:
					case <-time.After(5 * time.Second):
						t.Fatal("refund did not finish")
					}
				} else {
					info.UpdateImageCount(int64(tc.actualImages))
					if tc.tool {
						info.ResponsesUsageInfo = &relaycommon.ResponsesUsageInfo{BuiltInTools: map[string]*relaycommon.BuildInToolInfo{"fixed_billing_tool": {CallCount: 1}}}
					}
					if tc.realtime {
						PostWssConsumeQuota(ctx, info, info.OriginModelName, &dto.RealtimeUsage{
							InputTokens: tc.usage.PromptTokens, OutputTokens: tc.usage.CompletionTokens, TotalTokens: tc.usage.TotalTokens,
						}, nil)
					} else if tc.audio {
						PostAudioConsumeQuota(ctx, info, tc.usage, nil)
					} else {
						PostTextConsumeQuota(ctx, info, tc.usage, nil)
					}
					require.NoError(t, info.Billing.Settle(tc.want), "a repeated settlement must not charge again")
					var log model.Log
					require.NoError(t, logDB.Where("user_id = ?", user.Id).Take(&log).Error)
					assert.Equal(t, tc.want, log.Quota)
					assert.Equal(t, tc.stream, log.IsStream)
					assert.NotContains(t, log.Content, "nothing was charged")
					var other map[string]any
					require.NoError(t, common.UnmarshalJsonStr(log.Other, &other))
					assert.Equal(t, string(tc.unit), other["billing_unit"])
					if tc.requestedImages > 0 {
						count := tc.actualImages
						if count == 0 {
							count = tc.requestedImages
							if tc.outboundImages > 0 {
								count = tc.outboundImages
							}
						}
						assert.Equal(t, float64(count), other["image_count"])
						assert.Equal(t, tc.requestedImages, *request.ImageCount, "actual count must not mutate the frozen request")
					}
					if tc.expression == imageExpression {
						billable, ok := other["billing_tokens"].(map[string]any)
						require.True(t, ok)
						if tc.realtime {
							assert.Equal(t, float64(0), other["image_cache_tokens"])
							assert.Equal(t, float64(1000), billable["p"])
							assert.Equal(t, float64(0), billable["cr"])
							assert.Equal(t, float64(0), billable["img"])
						} else {
							if !tc.audio {
								assert.Equal(t, float64(300), other["cache_tokens"])
							}
							assert.Equal(t, float64(200), other["image_cache_tokens"])
							assert.Equal(t, float64(300), billable["p"])
							assert.Equal(t, float64(100), billable["cr"])
							assert.Equal(t, float64(400), billable["img"])
						}
					} else if tc.unit == billingexpr.BillingUnitToken {
						billable, ok := other["billing_tokens"].(map[string]any)
						require.True(t, ok)
						assert.Equal(t, float64(50000), billable["p"])
						assert.Equal(t, common.QuotaPerUnit, other["billing_quota_per_unit"])
						assert.NotContains(t, other, "image_cache_tokens")
					} else {
						assert.NotContains(t, other, "billing_tokens")
						assert.NotContains(t, other, "image_cache_tokens")
					}
					if tc.unit == billingexpr.BillingUnitRequest {
						assert.Contains(t, other, "fixed_price")
					} else {
						assert.NotContains(t, other, "fixed_price")
					}
				}
			}
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			assert.Equal(t, quota-tc.want, user.Quota)
			assert.Equal(t, startingQuota-tc.want, token.RemainQuota)
			assert.Equal(t, tc.want, user.UsedQuota)
			assert.Equal(t, tc.want, token.UsedQuota)
			if !tc.refund && !tc.insufficient {
				assert.Equal(t, 1, user.RequestCount)
			}
		})
	}
}

func runMeteredAccountingCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	const startingQuota = 2_000_000
	for index, tc := range []struct {
		name, expression                   string
		unit                               billingexpr.BillingUnit
		estimate, actual, want             int
		group, costRatio, wantBase         float64
		refund, insufficient, missingUsage bool
		fallback                           bool
	}{
		{name: "OCR pages refund maximum reservation with RMB group discount", expression: `tier("page", fixed(0.0015)) * document_pages`, unit: billingexpr.BillingUnitPage, estimate: 1000, actual: 3, group: 0.2, costRatio: 1, wantBase: 2250, want: 450},
		{name: "ASR seconds settle without tokens", expression: `tier("second", fixed(0.0001)) * audio_seconds`, unit: billingexpr.BillingUnitSecond, estimate: 120, actual: 3, group: 2, costRatio: 1.1, wantBase: 150, want: 300},
		{name: "TTS characters preserve explicit zero upstream cost", expression: `tier("character", fixed(0.00015)) * speech_characters`, unit: billingexpr.BillingUnitCharacter, estimate: 10000, actual: 7, group: 0.2, costRatio: 0, wantBase: 525, want: 105},
		{name: "measured usage needs no token usage object", expression: `tier("page", fixed(0.0015)) * document_pages`, unit: billingexpr.BillingUnitPage, estimate: 1000, actual: 3, group: 0.2, costRatio: 1, wantBase: 2250, want: 450, missingUsage: true},
		{name: "free group still records real upstream cost", expression: `tier("page", fixed(0.0015)) * document_pages`, unit: billingexpr.BillingUnitPage, estimate: 1000, actual: 3, group: 0, costRatio: 1, wantBase: 2250},
		{name: "zero unit price stays free", expression: `tier("page", fixed(0)) * document_pages`, unit: billingexpr.BillingUnitPage, estimate: 1000, actual: 3, group: 0.2, costRatio: 1},
		{name: "zero actual quantity releases entire reservation", expression: `tier("character", fixed(0.00015)) * speech_characters`, unit: billingexpr.BillingUnitCharacter, estimate: 10000, actual: 0, group: 0.2, costRatio: 1},
		{name: "evaluation failure keeps reservation and used accounting", expression: `document_pages == 3 ? tier("error", param("missing") * p) : tier("page", fixed(0.0015)) * document_pages`, unit: billingexpr.BillingUnitPage, estimate: 1000, actual: 3, group: 0.2, costRatio: 1, want: 150000, fallback: true},
		{name: "failed upload refunds once", expression: `tier("page", fixed(0.0015)) * document_pages`, unit: billingexpr.BillingUnitPage, estimate: 1000, group: 0.2, refund: true},
		{name: "insufficient quota rejects before submission", expression: `tier("second", fixed(0.0001)) * audio_seconds`, unit: billingexpr.BillingUnitSecond, estimate: 120, group: 2, insufficient: true},
	} {
		t.Run("metered "+tc.name, func(t *testing.T) {
			wallet := startingQuota
			if tc.insufficient {
				wallet = 1
			}
			user := model.User{Username: fmt.Sprintf("metered_billing_%d", index), Quota: wallet, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: fmt.Sprintf("metered-billing-test-%d", index), Name: "metered-billing", RemainQuota: startingQuota, Status: common.TokenStatusEnabled}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: "metered-billing", Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			t.Cleanup(func() {
				require.NoError(t, logDB.Where("user_id = ?", user.Id).Delete(&model.Log{}).Error)
				require.NoError(t, db.Unscoped().Delete(&token).Error)
				require.NoError(t, db.Unscoped().Delete(&user).Error)
				require.NoError(t, db.Unscoped().Delete(&channel).Error)
			})
			request := &billingexpr.RequestInput{MeteredUsage: &billingexpr.MeteredUsage{Unit: tc.unit, Count: tc.estimate}}
			cost, trace, err := billingexpr.RunExprWithRequest(tc.expression, billingexpr.TokenParams{}, *request)
			require.NoError(t, err)
			reservation, err := billingexpr.QuotaRoundStrict(cost / 1_000_000 * common.QuotaPerUnit * tc.group)
			require.NoError(t, err)
			snapshot := &billingexpr.BillingSnapshot{BillingMode: "tiered_expr", ExprString: tc.expression, ExprHash: billingexpr.ExprHashString(tc.expression), QuotaPerUnit: common.QuotaPerUnit, GroupRatio: tc.group, EstimatedTier: trace.MatchedTier, EstimatedBillingUnit: trace.BillingUnit, EstimatedFixedPrice: trace.FixedPrice, EstimatedMeteredUsage: trace.MeteredUsage, EstimatedQuotaAfterGroup: reservation}
			info := &relaycommon.RelayInfo{UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id}, OriginModelName: "metered-test", UsingGroup: "default", UserGroup: "default", UserSetting: dto.UserSetting{BillingPreference: "wallet_only"}, ForcePreConsume: true, StartTime: time.Now(), RelayFormat: types.RelayFormatOpenAI, PriceData: hosttypes.PriceData{GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: tc.group}}, TieredBillingSnapshot: snapshot, BillingRequestInput: request, UpstreamCostRatio: &tc.costRatio}
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("POST", "/v1/tools/ocr", nil)
			apiErr := PreConsumeBilling(ctx, reservation, info)
			if tc.insufficient {
				require.NotNil(t, apiErr)
				assert.Equal(t, types.ErrorCodeInsufficientUserQuota, apiErr.GetErrorCode())
			} else {
				require.Nil(t, apiErr)
				require.NoError(t, db.First(&user, user.Id).Error)
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, wallet-reservation, user.Quota)
				assert.Equal(t, startingQuota-reservation, token.RemainQuota)
				if tc.refund {
					refunded := make(chan struct{}, 1)
					const callback = "metered_billing_refund_observed"
					require.NoError(t, db.Callback().Update().After("gorm:commit_or_rollback_transaction").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table == "tokens" && tx.Error == nil {
							select {
							case refunded <- struct{}{}:
							default:
							}
						}
					}))
					t.Cleanup(func() { require.NoError(t, db.Callback().Update().Remove(callback)) })
					info.Billing.Refund(ctx)
					info.Billing.Refund(ctx)
					select {
					case <-refunded:
					case <-time.After(5 * time.Second):
						t.Fatal("metered refund did not finish")
					}
				} else {
					info.BillingMeteredUsage = &billingexpr.MeteredUsage{Unit: tc.unit, Count: tc.actual}
					usage := &dto.Usage{}
					if tc.missingUsage {
						usage = nil
					}
					PostTextConsumeQuota(ctx, info, usage, nil)
					require.NoError(t, info.Billing.Settle(tc.want), "repeat settlement must not charge again")
					assert.Equal(t, tc.estimate, request.MeteredUsage.Count, "settlement must not change the frozen request quantity")
					assert.Equal(t, tc.estimate, snapshot.EstimatedMeteredUsage.Count)
					var log model.Log
					require.NoError(t, logDB.Where("user_id = ?", user.Id).Take(&log).Error)
					assert.Equal(t, tc.want, log.Quota)
					assert.Zero(t, log.PromptTokens)
					assert.Zero(t, log.CompletionTokens)
					assert.NotContains(t, log.Content, "nothing was charged")
					var other map[string]any
					require.NoError(t, common.UnmarshalJsonStr(log.Other, &other))
					assert.Equal(t, string(tc.unit), other["billing_unit"])
					measured, ok := other["metered_usage"].(map[string]any)
					require.True(t, ok)
					assert.Equal(t, string(tc.unit), measured["unit"])
					admin, _ := other["admin_info"].(map[string]any)
					if tc.fallback {
						assert.Equal(t, float64(tc.estimate), measured["count"])
						assert.Equal(t, true, other["metered_usage_estimated"])
						assert.NotContains(t, admin, "cost", "failed evaluation has no confirmed cost basis")
					} else {
						assert.Equal(t, float64(tc.actual), measured["count"])
						upstreamCost, ok := admin["cost"].(map[string]any)
						require.True(t, ok)
						assert.InDelta(t, tc.wantBase, upstreamCost["base_quota"], 1e-8)
						assert.InDelta(t, tc.wantBase*tc.costRatio, upstreamCost["cost_quota"], 1e-8)
						assert.InDelta(t, float64(tc.want)-tc.wantBase*tc.costRatio, upstreamCost["profit_quota"], 1e-8)
					}
				}
			}
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			require.NoError(t, db.First(&channel, channel.Id).Error)
			assert.Equal(t, wallet-tc.want, user.Quota)
			assert.Equal(t, startingQuota-tc.want, token.RemainQuota)
			assert.Equal(t, tc.want, user.UsedQuota)
			assert.Equal(t, tc.want, token.UsedQuota)
			assert.Equal(t, int64(tc.want), channel.UsedQuota)
			if !tc.refund && !tc.insufficient {
				assert.Equal(t, 1, user.RequestCount)
			} else {
				assert.Zero(t, user.RequestCount)
			}
		})
	}
}

func TestUpstreamCostEstimateBounds(t *testing.T) {
	for _, value := range []float64{-1, 10001, math.Inf(1), math.Inf(-1), math.NaN()} {
		settings := dto.ChannelSettings{UpstreamCostRatio: &value}
		assert.Error(t, settings.ValidateUpstreamCostRatio())
	}
	for _, value := range []float64{0, 1.3, 10000} {
		settings := dto.ChannelSettings{UpstreamCostRatio: &value}
		require.NoError(t, settings.ValidateUpstreamCostRatio())
		channel := model.Channel{}
		channel.SetSetting(settings)
		require.NoError(t, channel.ValidateSettings())
		assert.Equal(t, value, *channel.GetSetting().UpstreamCostRatio)
	}
	for _, value := range []string{`{"upstream_cost_ratio":-1}`, `{"upstream_cost_ratio":10001}`} {
		channel := model.Channel{Setting: &value}
		assert.Error(t, channel.ValidateSettings())
	}
	for _, tc := range []struct {
		base, ratio float64
		revenue     int
		free        int64
	}{
		{base: -1, ratio: 1.3}, {base: math.NaN(), ratio: 1.3}, {base: math.Inf(1), ratio: 1.3},
		{base: common.MaxQuota + 1, ratio: 0}, {base: common.MaxQuota, ratio: 2},
		{base: 1, ratio: math.NaN()}, {base: 1, ratio: -1}, {base: 1, ratio: 10001}, {base: 1, ratio: 1.3, revenue: -1},
		{base: 100, ratio: 0, revenue: 100, free: -1}, {base: 100, ratio: 0, revenue: 100, free: 101},
	} {
		other := model.NewLogOther()
		appendUpstreamCostInfo(&relaycommon.RelayInfo{UpstreamCostRatio: &tc.ratio, FreeQuotaConsumed: tc.free}, other, tc.base, tc.revenue)
		assert.NotContains(t, other.JSONString(), "cost_quota", "invalid cost must remain unknown")
	}
	for _, tc := range []struct {
		name, source  string
		free, wallet  int64
		ratio, profit float64
	}{
		{"free DeepSeek", "free_allowance", 100, 0, 0, 0},
		{"partial allowance", "free_allowance", 60, 40, 0.1, 30},
		{"paid subscription", "subscription", 0, 0, 0.1, 90},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{BillingSource: tc.source, UpstreamCostRatio: &tc.ratio, FreeQuotaConsumed: tc.free, WalletQuotaDeducted: tc.wallet}
			other := model.NewLogOther()
			appendBillingInfo(info, other)
			appendUpstreamCostInfo(info, other, 100, 100)
			var stored struct {
				FreeQuota   int64 `json:"free_quota"`
				WalletQuota int64 `json:"wallet_quota_deducted"`
				Admin       struct {
					Cost struct {
						FreeQuota int64   `json:"free_quota"`
						Cost      float64 `json:"cost_quota"`
						Revenue   int64   `json:"revenue_quota"`
						Profit    float64 `json:"profit_quota"`
					} `json:"cost"`
				} `json:"admin_info"`
			}
			require.NoError(t, common.UnmarshalJsonStr(other.JSONString(), &stored))
			assert.Equal(t, tc.free, stored.FreeQuota)
			assert.Equal(t, tc.wallet, stored.WalletQuota)
			assert.Equal(t, tc.free, stored.Admin.Cost.FreeQuota)
			assert.Equal(t, tc.ratio*100, stored.Admin.Cost.Cost)
			assert.Equal(t, 100-tc.free, stored.Admin.Cost.Revenue)
			assert.Equal(t, tc.profit, stored.Admin.Cost.Profit)
		})
	}
}

type failedCostSettlement struct{ relaycommon.BillingSettler }

func (failedCostSettlement) Settle(int) error { return fmt.Errorf("test settlement failure") }

func runUpstreamCostAccountingCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	const startingQuota = 2_000_000
	const expression = `tier("base", p * 3 + c * 15 + cr * 0.3)`
	operation_setting.SetToolPriceForTest("cost_test_tool", 4)
	t.Cleanup(func() { operation_setting.DeleteToolPriceForTest("cost_test_tool") })
	for index, tc := range []struct {
		name, expression                                  string
		group, ratio, base                                float64
		quota                                             int
		claude, audio, realtime, stream, tool, small      bool
		unset, missing, local, probe, unknown, zeroUsage  bool
		estimated, settlementFailed, interrupted, keyCost bool
		imagePlaceholder, openRouterLegacy                bool
	}{
		{name: "legacy cache base", group: 2, ratio: 1.3, base: 2865, quota: 5730},
		{name: "expression cache stream", expression: expression, stream: true, group: 2, ratio: 1.3, base: 2865, quota: 5730},
		{name: "Claude cache input", expression: expression, claude: true, group: 2, ratio: 1.3, base: 2865, quota: 5730},
		{name: "legacy OpenRouter keeps inclusive input for monitoring", openRouterLegacy: true, group: 2, ratio: 1.3, base: 2865, quota: 5730},
		{name: "free group retains upstream cost", expression: expression, group: 0, ratio: 1.3, base: 2865},
		{name: "legacy free group retains upstream cost", group: 0, ratio: 1.3, base: 2865},
		{name: "explicit free upstream", expression: expression, group: 2, ratio: 0, base: 2865, quota: 5730},
		{name: "unconfigured cost stays unknown", group: 2, quota: 5730, unset: true, unknown: true},
		{name: "tiny request preserves fractional cost", group: 2, ratio: 1.3, small: true, base: 0.1, quota: 1},
		{name: "image placeholder never becomes measured tokens", group: 2, ratio: 1.3, small: true, base: 0.1, quota: 1, imagePlaceholder: true},
		{name: "request price and tool surcharge", expression: `tier("request", fixed(0.01))`, group: 2, ratio: 1.3, tool: true, base: 7000, quota: 14000},
		{name: "free group tool-only request retains cost", group: 0, ratio: 1.3, tool: true, zeroUsage: true, base: 2000},
		{name: "audio actual usage", group: 2, ratio: 1.3, audio: true, base: 3000, quota: 6000},
		{name: "audio missing usage is not a zero token sample", group: 2, ratio: 1.3, audio: true, missing: true, unknown: true},
		{name: "audio local estimate is not provider usage", group: 2, ratio: 1.3, audio: true, local: true, unknown: true, quota: 6000},
		{name: "audio typed estimate is not provider usage", group: 2, ratio: 1.3, audio: true, estimated: true, unknown: true, quota: 6000},
		{name: "realtime actual usage", group: 2, ratio: 1.3, realtime: true, base: 3000, quota: 6000},
		{name: "audio expression", expression: expression, group: 2, ratio: 1.3, audio: true, base: 2865, quota: 5730},
		{name: "realtime expression", expression: expression, group: 2, ratio: 1.3, realtime: true, base: 2865, quota: 5730},
		{name: "key override text", group: 2, ratio: 0.25, base: 2865, quota: 5730, keyCost: true},
		{name: "free key expression", expression: expression, group: 2, ratio: 0, base: 2865, quota: 5730, keyCost: true},
		{name: "key override audio", group: 2, ratio: 0.25, audio: true, base: 3000, quota: 6000, keyCost: true},
		{name: "key override realtime", group: 2, ratio: 0.25, realtime: true, base: 3000, quota: 6000, keyCost: true},
		{name: "missing upstream usage", group: 2, ratio: 1.3, missing: true, unknown: true},
		{name: "local estimate records estimated cost", group: 2, ratio: 1.3, local: true, base: 2865, quota: 5730},
		{name: "billing usage estimate records estimated cost", group: 2, ratio: 1.3, estimated: true, base: 2865, quota: 5730},
		{name: "disconnected Claude stream records estimated cost", expression: `tier("standard", p * 4 + c * 20 + cr * 0.2 + cc * 5 + cc1h * 8)`, group: 2, ratio: 1.3, local: true, claude: true, stream: true, interrupted: true, base: 254066, quota: 508132},
		{name: "failed settlement has no known revenue", group: 2, ratio: 1.3, settlementFailed: true, unknown: true, quota: 5730},
		{name: "probe has no sale or profit", group: 2, ratio: 1.3, probe: true, unknown: true, quota: 5730},
		{name: "expression failure is unknown", expression: `p == 1000 ? tier("invalid", param("missing") * p) : tier("request", fixed(0.01))`, group: 2, ratio: 1.3, unknown: true, quota: 10000},
	} {
		t.Run("cost "+tc.name, func(t *testing.T) {
			user := model.User{Username: fmt.Sprintf("upstream_cost_%d", index), Quota: startingQuota, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: fmt.Sprintf("upstream-cost-%d", index), RemainQuota: startingQuota, Status: common.TokenStatusEnabled}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: "upstream-cost", Key: "unused", Status: common.ChannelStatusEnabled}
			channelRatio := tc.ratio
			if tc.keyCost {
				channelRatio = 9
			}
			channel.SetSetting(dto.ChannelSettings{UpstreamCostRatio: &channelRatio})
			require.NoError(t, channel.ValidateSettings())
			require.NoError(t, db.Create(&channel).Error)
			if tc.keyCost {
				channel.ChannelInfo.KeyCostRatios = map[string]float64{channel.KeyIdentity(channel.Key): tc.ratio}
				require.NoError(t, db.Model(&channel).Update("channel_info", channel.ChannelInfo).Error)
			}
			t.Cleanup(func() {
				require.NoError(t, logDB.Where("user_id = ?", user.Id).Delete(&model.Log{}).Error)
				require.NoError(t, db.Unscoped().Delete(&token).Error)
				require.NoError(t, db.Unscoped().Delete(&user).Error)
				require.NoError(t, db.Unscoped().Delete(&channel).Error)
			})
			var persisted model.Channel
			require.NoError(t, db.First(&persisted, channel.Id).Error)
			frozenRatio := persisted.UpstreamCostRatioForKey(persisted.Key)
			info := &relaycommon.RelayInfo{
				UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id},
				OriginModelName: "upstream-cost-test", UsingGroup: "default", UserGroup: "default", UserSetting: dto.UserSetting{BillingPreference: "wallet_only"},
				ForcePreConsume: true, StartTime: time.Now(), IsStream: tc.stream, IsChannelTest: tc.probe, RelayFormat: types.RelayFormatOpenAI,
				PriceData:         hosttypes.PriceData{ModelRatio: 1.5, CompletionRatio: 5, CacheRatio: 0.1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: tc.group}},
				UpstreamCostRatio: frozenRatio,
			}
			if tc.unset {
				info.UpstreamCostRatio = nil
			}
			if tc.openRouterLegacy {
				info.ChannelType = constant.ChannelTypeOpenRouter
				info.FinalRequestRelayFormat = types.RelayFormatClaude
			}
			usage := &dto.Usage{PromptTokens: 1000, CompletionTokens: 200, TotalTokens: 1200, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 100, TextTokens: 1000}, CompletionTokenDetails: dto.OutputTokenDetails{TextTokens: 200}}
			if tc.claude {
				usage.PromptTokens, usage.TotalTokens, usage.UsageSemantic = 900, 1100, "anthropic"
			}
			if tc.interrupted {
				usage = &dto.Usage{PromptTokens: 127033, TotalTokens: 127033, UsageSemantic: "anthropic"}
			}
			if tc.small {
				usage = &dto.Usage{PromptTokens: 1, TotalTokens: 1}
				info.PriceData.ModelRatio = 0.1
			}
			if tc.zeroUsage {
				usage = &dto.Usage{}
			}
			if tc.estimated {
				usage.BillingUsage = dto.NewOpenAIChatBillingUsage(usage)
				usage.BillingUsage.Estimated = true
			}
			reservation := 0
			if tc.expression != "" {
				snap := makeSnapshot(tc.expression, tc.group, 0, 0)
				cost, trace, err := billingexpr.RunExpr(tc.expression, billingexpr.TokenParams{})
				require.NoError(t, err)
				reservation = billingexpr.QuotaRound(cost / 1_000_000 * common.QuotaPerUnit * tc.group)
				snap.EstimatedQuotaAfterGroup, snap.EstimatedTier, snap.EstimatedBillingUnit = reservation, trace.MatchedTier, trace.BillingUnit
				info.TieredBillingSnapshot = snap
			}
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			ctx.Set("username", user.Username)
			require.Nil(t, PreConsumeBilling(ctx, reservation, info))
			if tc.settlementFailed {
				info.Billing = failedCostSettlement{info.Billing}
			}
			// Editing the channel after reservation must not rewrite this request's cost.
			persisted.SetSetting(dto.ChannelSettings{UpstreamCostRatio: common.GetPointer(9.0)})
			require.NoError(t, db.Model(&model.Channel{}).Where("id = ?", channel.Id).Update("setting", persisted.Setting).Error)
			if tc.tool {
				info.ResponsesUsageInfo = &relaycommon.ResponsesUsageInfo{BuiltInTools: map[string]*relaycommon.BuildInToolInfo{"cost_test_tool": {CallCount: 1}}}
			}
			if tc.local {
				common.SetContextKey(ctx, constant.ContextKeyLocalCountTokens, true)
			}
			if tc.missing {
				usage = nil
			}
			switch {
			case tc.realtime:
				PostWssConsumeQuota(ctx, info, info.OriginModelName, &dto.RealtimeUsage{InputTokens: usage.PromptTokens, OutputTokens: usage.CompletionTokens, TotalTokens: usage.TotalTokens, InputTokenDetails: usage.PromptTokensDetails, OutputTokenDetails: usage.CompletionTokenDetails}, nil)
			case tc.audio:
				PostAudioConsumeQuota(ctx, info, usage, nil)
			default:
				if tc.imagePlaceholder {
					info.KeyUsageReservation = &keyusage.Reservation{ID: "image-routing-fixture", ChannelID: channel.Id, KeyIdentity: channel.KeyIdentity(channel.Key)}
					PostTextConsumeQuota(ctx, info, usage, nil, &dto.Usage{})
					require.NotNil(t, info.KeyUsageObservation)
					assert.Zero(t, info.KeyUsageObservation.InputTokens)
					assert.Zero(t, info.KeyUsageObservation.OutputTokens)
					require.NotNil(t, info.KeyUsageObservation.CostUSD)
					assert.InDelta(t, tc.base*tc.ratio/common.QuotaPerUnit, *info.KeyUsageObservation.CostUSD, 1e-12)
				} else {
					PostTextConsumeQuota(ctx, info, usage, nil)
				}
			}
			if tc.realtime || tc.probe || tc.missing || tc.local || tc.estimated || tc.imagePlaceholder || tc.zeroUsage {
				assert.False(t, info.PerformanceTokenUsage.Recorded, "absent, estimated, synthetic, and excluded usage must not lower request-token distributions")
			} else {
				want := relaycommon.PerformanceTokenUsage{Input: 1000, Output: 200, CacheRead: 100, Recorded: true}
				if tc.small {
					want = relaycommon.PerformanceTokenUsage{Input: 1, Recorded: true}
				}
				assert.Equal(t, want, info.PerformanceTokenUsage, "metrics retain physical tokens including cache, independent of billing prices and settlement success")
			}
			var log model.Log
			require.NoError(t, logDB.Where("user_id = ?", user.Id).Take(&log).Error)
			assert.Equal(t, tc.quota, log.Quota)
			require.NoError(t, db.First(&user, user.Id).Error)
			charged := tc.quota
			if tc.settlementFailed {
				charged = reservation
			}
			assert.Equal(t, startingQuota-charged, user.Quota, "cost must never alter the user charge")
			var other map[string]any
			require.NoError(t, common.UnmarshalJsonStr(log.Other, &other))
			admin, _ := other["admin_info"].(map[string]any)
			if tc.unknown {
				assert.NotContains(t, admin, "cost")
			} else {
				cost, ok := admin["cost"].(map[string]any)
				require.True(t, ok)
				assert.InDelta(t, tc.base, cost["base_quota"], 1e-9)
				assert.InDelta(t, tc.base*tc.ratio, cost["cost_quota"], 1e-9)
				assert.InDelta(t, float64(tc.quota)-tc.base*tc.ratio, cost["profit_quota"], 1e-9)
				assert.Equal(t, float64(tc.quota), cost["revenue_quota"])
				assert.Equal(t, tc.ratio, cost["cost_ratio"])
				assert.Equal(t, true, cost["estimated"])
			}
			userLogs, _, err := model.GetUserLogs(user.Id, model.LogFilter{}, 0, 10)
			require.NoError(t, err)
			require.Len(t, userLogs, 1)
			assert.NotContains(t, userLogs[0].Other, "cost_quota")
			assert.NotContains(t, userLogs[0].Other, "profit_quota")
			tokenLogs, err := model.GetLogByTokenId(token.Id)
			require.NoError(t, err)
			require.Len(t, tokenLogs, 1)
			assert.NotContains(t, tokenLogs[0].Other, "cost_quota")
		})
	}
}

func TestCalculateTextQuotaSummaryUnifiedForClaudeSemantic(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	usage := &dto.Usage{
		PromptTokens:     1000,
		CompletionTokens: 200,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens:         100,
			CachedCreationTokens: 50,
		},
		ClaudeCacheCreation5mTokens: 10,
		ClaudeCacheCreation1hTokens: 20,
	}

	priceData := hosttypes.PriceData{
		ModelRatio:           1,
		CompletionRatio:      2,
		CacheRatio:           0.1,
		CacheCreationRatio:   1.25,
		CacheCreation5mRatio: 1.25,
		CacheCreation1hRatio: 2,
		GroupRatioInfo: hosttypes.GroupRatioInfo{
			GroupRatio: 1,
		},
	}

	chatRelayInfo := &relaycommon.RelayInfo{
		RelayFormat:             types.RelayFormatOpenAI,
		FinalRequestRelayFormat: types.RelayFormatClaude,
		OriginModelName:         "claude-3-7-sonnet",
		PriceData:               priceData,
		StartTime:               time.Now(),
	}
	messageRelayInfo := &relaycommon.RelayInfo{
		RelayFormat:             types.RelayFormatClaude,
		FinalRequestRelayFormat: types.RelayFormatClaude,
		OriginModelName:         "claude-3-7-sonnet",
		PriceData:               priceData,
		StartTime:               time.Now(),
	}

	chatSummary := calculateTextQuotaSummary(ctx, chatRelayInfo, usage)
	messageSummary := calculateTextQuotaSummary(ctx, messageRelayInfo, usage)

	require.Equal(t, messageSummary.Quota, chatSummary.Quota)
	require.Equal(t, messageSummary.CacheCreationTokens5m, chatSummary.CacheCreationTokens5m)
	require.Equal(t, messageSummary.CacheCreationTokens1h, chatSummary.CacheCreationTokens1h)
	require.True(t, chatSummary.IsClaudeUsageSemantic)
	require.Equal(t, 1488, chatSummary.Quota)
}

func TestCalculateTextQuotaSummaryUsesSplitClaudeCacheCreationRatios(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:             types.RelayFormatOpenAI,
		FinalRequestRelayFormat: types.RelayFormatClaude,
		OriginModelName:         "claude-3-7-sonnet",
		PriceData: hosttypes.PriceData{
			ModelRatio:           1,
			CompletionRatio:      1,
			CacheRatio:           0,
			CacheCreationRatio:   1,
			CacheCreation5mRatio: 2,
			CacheCreation1hRatio: 3,
			GroupRatioInfo: hosttypes.GroupRatioInfo{
				GroupRatio: 1,
			},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     100,
		CompletionTokens: 0,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedCreationTokens: 10,
		},
		ClaudeCacheCreation5mTokens: 2,
		ClaudeCacheCreation1hTokens: 3,
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	// 100 + remaining(5)*1 + 2*2 + 3*3 = 118
	require.Equal(t, 118, summary.Quota)
}

func TestCalculateTextQuotaSummaryUsesAnthropicUsageSemanticFromUpstreamUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "claude-3-7-sonnet",
		PriceData: hosttypes.PriceData{
			ModelRatio:           1,
			CompletionRatio:      2,
			CacheRatio:           0.1,
			CacheCreationRatio:   1.25,
			CacheCreation5mRatio: 1.25,
			CacheCreation1hRatio: 2,
			GroupRatioInfo: hosttypes.GroupRatioInfo{
				GroupRatio: 1,
			},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     1000,
		CompletionTokens: 200,
		UsageSemantic:    "anthropic",
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens:         100,
			CachedCreationTokens: 50,
		},
		ClaudeCacheCreation5mTokens: 10,
		ClaudeCacheCreation1hTokens: 20,
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	require.True(t, summary.IsClaudeUsageSemantic)
	require.Equal(t, "anthropic", summary.UsageSemantic)
	require.Equal(t, 1488, summary.Quota)
}

func TestCalculateTextQuotaSummaryUsesClaudeBillingUsageBeforeTopLevelUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "claude-3-7-sonnet",
		PriceData: hosttypes.PriceData{
			ModelRatio:           1,
			CompletionRatio:      2,
			CacheRatio:           0.1,
			CacheCreationRatio:   1.25,
			CacheCreation5mRatio: 1.25,
			CacheCreation1hRatio: 2,
			GroupRatioInfo:       hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     999,
		CompletionTokens: 999,
		TotalTokens:      1998,
		BillingUsage: dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{
			InputTokens:              70,
			CacheReadInputTokens:     30,
			CacheCreationInputTokens: 20,
			OutputTokens:             7,
			CacheCreation: &dto.ClaudeCacheCreationUsage{
				Ephemeral5mInputTokens: 12,
				Ephemeral1hInputTokens: 8,
			},
		}),
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, effectiveBillingUsage(usage))

	require.True(t, summary.IsClaudeUsageSemantic)
	require.Equal(t, dto.BillingUsageSemanticAnthropic, summary.UsageSemantic)
	require.Equal(t, 70, summary.PromptTokens)
	require.Equal(t, 7, summary.CompletionTokens)
	require.Equal(t, 30, summary.CacheTokens)
	require.Equal(t, 20, summary.CacheCreationTokens)
	require.Equal(t, 12, summary.CacheCreationTokens5m)
	require.Equal(t, 8, summary.CacheCreationTokens1h)
	require.Equal(t, 118, summary.Quota)
}

func TestCalculateTextQuotaSummaryUsesGeminiBillingUsageBeforeTopLevelUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "gemini-2.5-flash",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 2,
			CacheRatio:      0.1,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     999,
		CompletionTokens: 999,
		TotalTokens:      1998,
		BillingUsage: dto.NewGeminiChatBillingUsage(&dto.GeminiUsageMetadata{
			PromptTokenCount:        100,
			ToolUsePromptTokenCount: 5,
			CandidatesTokenCount:    20,
			ThoughtsTokenCount:      3,
			TotalTokenCount:         128,
			CachedContentTokenCount: 7,
		}),
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, effectiveBillingUsage(usage))

	require.False(t, summary.IsClaudeUsageSemantic)
	require.Equal(t, dto.BillingUsageSemanticGemini, summary.UsageSemantic)
	require.Equal(t, 105, summary.PromptTokens)
	require.Equal(t, 23, summary.CompletionTokens)
	require.Equal(t, 7, summary.CacheTokens)
	require.Equal(t, 128, summary.TotalTokens)
	require.Equal(t, 145, summary.Quota)
}

func TestCalculateTextQuotaSummaryUsesOpenAIBillingUsageBeforeTopLevelUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatClaude,
		OriginModelName: "gpt-4o",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 2,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     999,
		CompletionTokens: 999,
		TotalTokens:      1998,
		BillingUsage: dto.NewOpenAIChatBillingUsage(&dto.Usage{
			PromptTokens:     80,
			CompletionTokens: 9,
			TotalTokens:      89,
		}),
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, effectiveBillingUsage(usage))

	require.False(t, summary.IsClaudeUsageSemantic)
	require.Equal(t, dto.BillingUsageSemanticOpenAI, summary.UsageSemantic)
	require.Equal(t, 80, summary.PromptTokens)
	require.Equal(t, 9, summary.CompletionTokens)
	require.Equal(t, 89, summary.TotalTokens)
	require.Equal(t, 98, summary.Quota)
}

func TestCalculateTextQuotaSummaryUsesOpenAIResponsesInputTokenDetails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "gpt-4o",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 2,
			CacheRatio:      0.25,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	responsesUsage := &dto.Usage{
		InputTokens:  100,
		OutputTokens: 10,
		TotalTokens:  110,
		InputTokensDetails: &dto.InputTokenDetails{
			CachedTokens: 40,
		},
	}
	convertedUsage := &dto.Usage{
		PromptTokens:     100,
		CompletionTokens: 10,
		TotalTokens:      110,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens: 40,
		},
		BillingUsage: dto.NewOpenAIResponsesBillingUsage(responsesUsage),
	}

	effectiveUsage := effectiveBillingUsage(convertedUsage)
	require.Equal(t, 40, effectiveUsage.PromptTokensDetails.CachedTokens)
	require.Zero(t, convertedUsage.BillingUsage.OpenAIUsage.PromptTokensDetails.CachedTokens)

	summary := calculateTextQuotaSummary(ctx, relayInfo, effectiveUsage)
	require.Equal(t, 40, summary.CacheTokens)
	// 60 uncached input + 40*0.25 cached input + 10*2 output = 90.
	require.Equal(t, 90, summary.Quota)
}

func TestUsageFromOpenAIBillingUsageNormalizesCacheDetailsWithoutOverwritingCanonicalValues(t *testing.T) {
	responsesUsage := &dto.Usage{
		InputTokens:          100,
		OutputTokens:         10,
		PromptCacheHitTokens: 55,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens: 8,
			TextTokens:   12,
		},
		InputTokensDetails: &dto.InputTokenDetails{
			CachedTokens:         40,
			CachedCreationTokens: 5,
			CacheWriteTokens:     6,
			TextTokens:           60,
			ImageTokens:          7,
			AudioTokens:          9,
		},
	}

	billingUsage := dto.NewOpenAIResponsesBillingUsage(responsesUsage)
	usage := effectiveBillingUsage(&dto.Usage{BillingUsage: billingUsage})

	require.Equal(t, 8, usage.PromptTokensDetails.CachedTokens)
	require.Equal(t, 5, usage.PromptTokensDetails.CachedCreationTokens)
	require.Equal(t, 6, usage.PromptTokensDetails.CacheWriteTokens)
	require.Equal(t, 12, usage.PromptTokensDetails.TextTokens)
	require.Equal(t, 7, usage.PromptTokensDetails.ImageTokens)
	require.Equal(t, 9, usage.PromptTokensDetails.AudioTokens)
	require.Zero(t, billingUsage.OpenAIUsage.PromptTokensDetails.CachedCreationTokens)
}

func TestUsageFromOpenAIBillingUsageFallsBackToPromptCacheHitTokens(t *testing.T) {
	usage := effectiveBillingUsage(&dto.Usage{
		BillingUsage: dto.NewOpenAIChatBillingUsage(&dto.Usage{
			PromptTokens:         100,
			CompletionTokens:     10,
			PromptCacheHitTokens: 35,
		}),
	})

	require.Equal(t, 35, usage.PromptTokensDetails.CachedTokens)
}

func TestCalculateTextQuotaSummaryNormalizesOpenAIResponsesBillingUsageDetails(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatClaude,
		OriginModelName: "gpt-5.6-sol",
		PriceData: hosttypes.PriceData{
			ModelRatio:         1,
			CompletionRatio:    2,
			CacheRatio:         0.5,
			CacheCreationRatio: 2,
			GroupRatioInfo:     hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	responsesDetails := dto.InputTokenDetails{
		CachedTokens:     80,
		CacheWriteTokens: 10,
		TextTokens:       100,
	}
	usage := &dto.Usage{
		PromptTokens:     999,
		CompletionTokens: 999,
		BillingUsage: dto.NewOpenAIResponsesBillingUsage(&dto.Usage{
			InputTokens:        100,
			OutputTokens:       10,
			TotalTokens:        110,
			InputTokensDetails: &responsesDetails,
		}),
	}

	effectiveUsage := effectiveBillingUsage(usage)
	summary := calculateTextQuotaSummary(ctx, relayInfo, effectiveUsage)

	require.Equal(t, dto.BillingUsageSourceOAIResponses, effectiveUsage.UsageSource)
	require.Equal(t, responsesDetails, effectiveUsage.PromptTokensDetails)
	require.Equal(t, 100, summary.PromptTokens)
	require.Equal(t, 10, summary.CompletionTokens)
	require.Equal(t, 80, summary.CacheTokens)
	require.Equal(t, 10, summary.CacheCreationTokens)
	// (100-80-10) + 80*0.5 + 10*2 + 10*2 = 90
	require.Equal(t, 90, summary.Quota)
}

func TestReportedReasoningTokensForConsumeLog(t *testing.T) {
	for _, tc := range []struct {
		name  string
		usage *dto.Usage
		want  int
	}{
		{"chat", &dto.Usage{CompletionTokens: 20, CompletionTokenDetails: dto.OutputTokenDetails{ReasoningTokens: 5}}, 5},
		{"responses", &dto.Usage{BillingUsage: dto.NewOpenAIResponsesBillingUsage(&dto.Usage{OutputTokens: 17, OutputTokensDetails: &dto.OutputTokenDetails{ReasoningTokens: 7}})}, 7},
		{"gemini", &dto.Usage{BillingUsage: dto.NewGeminiChatBillingUsage(&dto.GeminiUsageMetadata{CandidatesTokenCount: 12, ThoughtsTokenCount: 4})}, 4},
		{"anthropic no breakdown", &dto.Usage{BillingUsage: dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{OutputTokens: 5})}, 0},
		{"reasoning absent", &dto.Usage{CompletionTokens: 9}, 0},
		{"exceeds output", &dto.Usage{CompletionTokens: 5, CompletionTokenDetails: dto.OutputTokenDetails{ReasoningTokens: 9}}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			usage := effectiveBillingUsage(tc.usage)
			require.NotNil(t, usage)
			other := model.NewLogOther()
			appendTextReasoningTokens(other, usage, usage.CompletionTokens)
			if tc.want == 0 {
				assert.NotContains(t, other.Snapshot(), "reasoning_tokens")
			} else {
				other.SetAdmin("private", true)
				for _, role := range []int{common.RoleCommonUser, common.RoleAdminUser} {
					record := &model.Log{Other: other.JSONString()}
					model.FormatLogList([]*model.Log{record}, role, true)
					var fields map[string]any
					require.NoError(t, common.UnmarshalJsonStr(record.Other, &fields))
					assert.Equal(t, float64(tc.want), fields["reasoning_tokens"])
					assert.Equal(t, role == common.RoleAdminUser, fields["admin_info"] != nil)
				}
			}
		})
	}
}

func TestUsageBillingPathForLog(t *testing.T) {
	require.Equal(t, usageBillingPathAnthropic, usageBillingPathForLog(true, &dto.Usage{
		BillingUsage: dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 1}),
	}))
	invalidBillingUsage := &dto.Usage{
		PromptTokens: 1,
		BillingUsage: &dto.BillingUsage{
			Source:   dto.BillingUsageSourceClaudeMessages,
			Semantic: dto.BillingUsageSemanticAnthropic,
		},
	}
	require.Equal(t, usageBillingPathLocal, usageBillingPathForLog(true, invalidBillingUsage))
	require.Equal(t, usageBillingPathUpstream, usageBillingPathForLog(false, invalidBillingUsage))
	require.Equal(t, usageBillingPathUpstream, usageBillingPathForLog(false, &dto.Usage{}))
	require.Equal(t, usageBillingPathOpenAI, usageBillingPathForLog(false, &dto.Usage{
		BillingUsage: dto.NewOpenAIChatBillingUsage(&dto.Usage{PromptTokens: 1}),
	}))
	require.Equal(t, usageBillingPathAnthropic, usageBillingPathForLog(false, &dto.Usage{
		BillingUsage: dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 1}),
	}))
	require.Equal(t, usageBillingPathGemini, usageBillingPathForLog(false, &dto.Usage{
		BillingUsage: dto.NewGeminiChatBillingUsage(&dto.GeminiUsageMetadata{PromptTokenCount: 1}),
	}))
	require.Equal(t, usageBillingPathGeminiEstimated, usageBillingPathForLog(true, &dto.Usage{
		BillingUsage: dto.NewEstimatedGeminiChatBillingUsage(&dto.Usage{PromptTokens: 1}),
	}))
}

func TestAppendUsageBillingPathForLogWritesAdminInfo(t *testing.T) {
	other := model.NewLogOther()
	appendUsageBillingPathForLog(other, true, &dto.Usage{
		BillingUsage: dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 1}),
	})

	adminInfo, ok := other.Snapshot()["admin_info"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, usageBillingPathAnthropic, adminInfo["usage_billing_path"])

	other = model.NewLogOther()
	appendUsageBillingPathForLog(other, true, nil)
	adminInfo, ok = other.Snapshot()["admin_info"].(map[string]any)
	require.True(t, ok)
	require.Equal(t, usageBillingPathLocal, adminInfo["usage_billing_path"])
}

func TestCacheWriteTokensTotal(t *testing.T) {
	t.Run("split cache creation", func(t *testing.T) {
		summary := textQuotaSummary{
			CacheCreationTokens:   50,
			CacheCreationTokens5m: 10,
			CacheCreationTokens1h: 20,
		}
		require.Equal(t, 50, cacheWriteTokensTotal(summary))
	})

	t.Run("legacy cache creation", func(t *testing.T) {
		summary := textQuotaSummary{CacheCreationTokens: 50}
		require.Equal(t, 50, cacheWriteTokensTotal(summary))
	})

	t.Run("split cache creation without aggregate remainder", func(t *testing.T) {
		summary := textQuotaSummary{
			CacheCreationTokens5m: 10,
			CacheCreationTokens1h: 20,
		}
		require.Equal(t, 30, cacheWriteTokensTotal(summary))
	})
}

func TestCalculateTextQuotaSummaryHandlesLegacyClaudeDerivedOpenAIUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "claude-3-7-sonnet",
		PriceData: hosttypes.PriceData{
			ModelRatio:           1,
			CompletionRatio:      5,
			CacheRatio:           0.1,
			CacheCreationRatio:   1.25,
			CacheCreation5mRatio: 1.25,
			CacheCreation1hRatio: 2,
			GroupRatioInfo:       hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     62,
		CompletionTokens: 95,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens: 3544,
		},
		ClaudeCacheCreation5mTokens: 586,
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	// 62 + 3544*0.1 + 586*1.25 + 95*5 = 1624.9 => 1624
	require.Equal(t, 1624, summary.Quota)
}

func TestCalculateTextQuotaSummaryBillsOpenAICacheWriteTokens(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "gpt-5.1",
		PriceData: hosttypes.PriceData{
			ModelRatio:         1,
			CompletionRatio:    2,
			CacheRatio:         0.1,
			CacheCreationRatio: 1.25,
			GroupRatioInfo:     hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	t.Run("uncached remainder stays positive", func(t *testing.T) {
		usage := &dto.Usage{
			PromptTokens:     1473,
			CompletionTokens: 19,
			PromptTokensDetails: dto.InputTokenDetails{
				CacheWriteTokens: 1470,
			},
		}

		summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

		require.Equal(t, 1470, summary.CacheCreationTokens)
		// (1473-0-1470) + 1470*1.25 + 19*2 = 3 + 1837.5 + 38 = 1878.5 => 1879
		require.Equal(t, 1879, summary.Quota)
	})

	t.Run("uncached remainder clamps to zero", func(t *testing.T) {
		// Real OpenAI payload shape: cached_tokens + cache_write_tokens exceeds
		// prompt_tokens because both are unadjusted prefix counts. The negative
		// remainder must clamp to zero, never turn into a negative base charge.
		usage := &dto.Usage{
			PromptTokens:     3619,
			CompletionTokens: 36,
			PromptTokensDetails: dto.InputTokenDetails{
				CachedTokens:     2921,
				CacheWriteTokens: 3616,
			},
		}

		summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

		require.Equal(t, 3619, summary.PromptTokens)
		require.Equal(t, 3616, summary.CacheCreationTokens)
		// max(3619-2921-3616, 0) + 2921*0.1 + 3616*1.25 + 36*2 = 4884.1 => 4884
		require.Equal(t, 4884, summary.Quota)
	})
}

func TestCalculateTextQuotaSummaryBillsCacheCreationInputTokens(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		RelayFormat:     types.RelayFormatOpenAI,
		OriginModelName: "cache-creation-input",
		PriceData: hosttypes.PriceData{
			ModelRatio:         1,
			CompletionRatio:    1,
			CacheRatio:         0.1,
			CacheCreationRatio: 1.25,
			GroupRatioInfo:     hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	t.Run("creation tokens billed at creation ratio", func(t *testing.T) {
		var usage dto.Usage
		require.NoError(t, common.Unmarshal([]byte(`{"prompt_tokens":1510,"completion_tokens":20,"total_tokens":1530,"prompt_tokens_details":{"cached_tokens":1200,"cache_creation_input_tokens":300,"cache_creation":{"ephemeral_5m_input_tokens":300}}}`), &usage))
		summary := calculateTextQuotaSummary(ctx, relayInfo, &usage)

		assert.Equal(t, 1510, summary.PromptTokens)
		assert.Equal(t, 1200, summary.CacheTokens)
		assert.Equal(t, 300, summary.CacheCreationTokens)
		assert.Zero(t, summary.CacheCreationTokens5m)
		assert.Zero(t, summary.CacheCreationTokens1h)
		// (1510-1200-300) + 1200*0.1 + 300*1.25 + 20 = 525
		assert.Equal(t, 525, summary.Quota)
	})

	t.Run("missing creation field stays in prompt price", func(t *testing.T) {
		var usage dto.Usage
		require.NoError(t, common.Unmarshal([]byte(`{"prompt_tokens":1510,"completion_tokens":20,"total_tokens":1530,"prompt_tokens_details":{"cached_tokens":1200}}`), &usage))
		summary := calculateTextQuotaSummary(ctx, relayInfo, &usage)

		assert.Zero(t, summary.CacheCreationTokens)
		// (1510-1200) + 1200*0.1 + 20 = 450
		assert.Equal(t, 450, summary.Quota)
	})

	t.Run("cache write and creation scalar take the larger count", func(t *testing.T) {
		var usage dto.Usage
		require.NoError(t, common.Unmarshal([]byte(`{"prompt_tokens":1510,"completion_tokens":20,"total_tokens":1530,"prompt_tokens_details":{"cached_tokens":1200,"cache_write_tokens":100,"cache_creation_input_tokens":300}}`), &usage))
		summary := calculateTextQuotaSummary(ctx, relayInfo, &usage)

		assert.Equal(t, 300, summary.CacheCreationTokens)
		assert.Zero(t, summary.CacheCreationTokens5m)
		assert.Zero(t, summary.CacheCreationTokens1h)
		assert.Equal(t, 525, summary.Quota)
	})
}

// OpenAI 12h cache writes bill at twice the write price and keep their own
// count in the consume log, with ratio and expression pricing alike.
func TestPostTextConsumeQuotaBillsOpenAI12hCacheWrites(t *testing.T) {
	truncate(t)
	const userID, channelID = 63, 63
	seedUser(t, userID, 1_000_000)
	seedChannel(t, channelID)
	gin.SetMode(gin.TestMode)
	// The OpenAI prompt caching guide example at gpt-6-astra prices: $10 input,
	// $1 cached, $12.50 30m write and $25 12h write per 1M tokens.
	usage := &dto.Usage{PromptTokens: 12000, TotalTokens: 12000, PromptTokensDetails: dto.InputTokenDetails{
		CachedTokens: 4000, CacheWriteTokens: 7000,
		CacheWriteTokensDetails: &dto.CacheWriteTokenDetails{TTL30mTokens: 3000, TTL12hTokens: 4000},
	}}
	for _, tc := range []struct {
		name     string
		price    hosttypes.PriceData
		expr     string
		ratio12h float64
	}{
		{"ratio", hosttypes.PriceData{ModelRatio: 5, CompletionRatio: 5, CacheRatio: 0.1, CacheCreationRatio: 1.25, CacheCreation12hRatio: 2.5}, "", 2.5},
		{"expression without cc12h", hosttypes.PriceData{}, `tier("standard", p * 10 + c * 50 + cr * 1 + cc * 12.5)`, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("POST", "/v1/responses", nil)
			tc.price.GroupRatioInfo = hosttypes.GroupRatioInfo{GroupRatio: 1}
			info := &relaycommon.RelayInfo{
				UserId:          userID,
				OriginModelName: "gpt-6-astra",
				UsingGroup:      "default",
				StartTime:       time.Now(),
				RelayFormat:     types.RelayFormatOpenAIResponses,
				ChannelMeta:     &relaycommon.ChannelMeta{ChannelId: channelID},
				PriceData:       tc.price,
			}
			if tc.expr != "" {
				info.TieredBillingSnapshot = makeSnapshot(tc.expr, 1, 0, 0)
			}

			PostTextConsumeQuota(ctx, info, usage, nil)

			log := getLastLog(t)
			require.NotNil(t, log)
			// 1000 input + 4000 cached + 3000 30m + 4000 12h writes = $0.1515.
			assert.Equal(t, 75750, log.Quota)
			var other map[string]any
			require.NoError(t, common.UnmarshalJsonStr(log.Other, &other))
			assert.Equal(t, float64(7000), other["cache_creation_tokens"])
			assert.Equal(t, float64(7000), other["cache_write_tokens"])
			assert.Equal(t, float64(4000), other["cache_creation_tokens_12h"])
			assert.Equal(t, tc.ratio12h, other["cache_creation_ratio_12h"])
		})
	}
}

func TestCalculateTextQuotaSummarySeparatesOpenRouterCacheReadFromPromptBilling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "openai/gpt-4.1",
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelType: constant.ChannelTypeOpenRouter,
		},
		PriceData: hosttypes.PriceData{
			ModelRatio:         1,
			CompletionRatio:    1,
			CacheRatio:         0.1,
			CacheCreationRatio: 1.25,
			GroupRatioInfo:     hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     2604,
		CompletionTokens: 383,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens: 2432,
		},
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	// OpenRouter OpenAI-format display keeps prompt_tokens as total input,
	// but billing still separates normal input from cache read tokens.
	// quota = (2604 - 2432) + 2432*0.1 + 383 = 798.2 => 798
	require.Equal(t, 2604, summary.PromptTokens)
	require.Equal(t, 798, summary.Quota)
}

func TestCalculateTextQuotaSummarySeparatesOpenRouterCacheCreationFromPromptBilling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "openai/gpt-4.1",
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelType: constant.ChannelTypeOpenRouter,
		},
		PriceData: hosttypes.PriceData{
			ModelRatio:         1,
			CompletionRatio:    1,
			CacheCreationRatio: 1.25,
			GroupRatioInfo:     hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     2604,
		CompletionTokens: 383,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedCreationTokens: 100,
		},
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	// prompt_tokens is still logged as total input, but cache creation is billed separately.
	// quota = (2604 - 100) + 100*1.25 + 383 = 3012
	require.Equal(t, 2604, summary.PromptTokens)
	require.Equal(t, 3012, summary.Quota)
}

func TestCalculateTextQuotaSummaryKeepsPrePRClaudeOpenRouterBilling(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		FinalRequestRelayFormat: types.RelayFormatClaude,
		OriginModelName:         "anthropic/claude-3.7-sonnet",
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelType: constant.ChannelTypeOpenRouter,
		},
		PriceData: hosttypes.PriceData{
			ModelRatio:         1,
			CompletionRatio:    1,
			CacheRatio:         0.1,
			CacheCreationRatio: 1.25,
			GroupRatioInfo:     hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     2604,
		CompletionTokens: 383,
		PromptTokensDetails: dto.InputTokenDetails{
			CachedTokens: 2432,
		},
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	// Pre-PR PostClaudeConsumeQuota behavior for OpenRouter:
	// prompt = 2604 - 2432 = 172
	// quota = 172 + 2432*0.1 + 383 = 798.2 => 798
	require.True(t, summary.IsClaudeUsageSemantic)
	require.Equal(t, 172, summary.PromptTokens)
	require.Equal(t, 798, summary.Quota)
}

func TestComposeTieredTextQuotaKeepsToolCallSurcharges(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	// 11 $/1K => 0.011 per completed image output, matching the prior fixed low-tier charge.
	operation_setting.SetToolPriceForTest(dto.BuildInToolImageGeneration, 11.0)
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest(dto.BuildInToolImageGeneration)
	})

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "o1",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 1,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearchPreview: {
					CallCount: 1,
				},
				dto.BuildInToolFileSearch: {
					CallCount: 2,
				},
				dto.BuildInToolImageGeneration: {
					CallCount: 1,
				},
			},
		},
		TieredBillingSnapshot: &billingexpr.BillingSnapshot{
			BillingMode:               "tiered_expr",
			GroupRatio:                1,
			EstimatedQuotaBeforeGroup: 1000,
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     100,
		CompletionTokens: 50,
		TotalTokens:      150,
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)
	quota := composeTieredTextQuota(relayInfo, summary, 1000, &billingexpr.TieredResult{
		ActualQuotaBeforeGroup: 1000,
		ActualQuotaAfterGroup:  1000,
	})

	require.Equal(t, int64(13000), summary.ToolCallSurchargeQuota.Round(0).IntPart())
	require.Equal(t, 14000, quota)
}

func TestComposeTieredTextQuotaFallbackKeepsToolCallSurcharges(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "claude-3-7-sonnet",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 1,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1.25},
		},
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearch: {ToolName: dto.BuildInToolWebSearch, CallCount: 2},
			},
		},
		TieredBillingSnapshot: &billingexpr.BillingSnapshot{
			BillingMode:               "tiered_expr",
			GroupRatio:                1.25,
			EstimatedQuotaBeforeGroup: 1000,
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     100,
		CompletionTokens: 50,
		TotalTokens:      150,
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)
	quota := composeTieredTextQuota(relayInfo, summary, 1250, nil)

	require.Equal(t, int64(12500), summary.ToolCallSurchargeQuota.Round(0).IntPart())
	require.Equal(t, 13750, quota)
}

func TestComposeTieredTextQuotaErrorFallbackUsesPreConsumedQuota(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(w)

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "claude-3-7-sonnet",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 1,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1.25},
		},
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearch: {ToolName: dto.BuildInToolWebSearch, CallCount: 2},
			},
		},
		TieredBillingSnapshot: &billingexpr.BillingSnapshot{
			BillingMode:               "tiered_expr",
			GroupRatio:                1.25,
			EstimatedQuotaBeforeGroup: 1000,
		},
		StartTime: time.Now(),
	}

	usage := &dto.Usage{
		PromptTokens:     100,
		CompletionTokens: 50,
		TotalTokens:      150,
	}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	// tieredResult=nil simulates a settlement error where TryTieredSettle
	// falls back to FinalPreConsumedQuota (2000), which differs from
	// EstimatedQuotaBeforeGroup * GroupRatio (1250).
	preConsumedFallback := 2000
	quota := composeTieredTextQuota(relayInfo, summary, preConsumedFallback, nil)

	require.Equal(t, int64(12500), summary.ToolCallSurchargeQuota.Round(0).IntPart())
	require.Equal(t, 14500, quota)
}

// TestTryTieredSettleRecordsClampOnOverflow guards that an oversized tiered
// settlement both saturates the quota and records the clamp on RelayInfo, so
// every consume path (text, audio, WSS) can surface it under admin_info.
func TestTryTieredSettleRecordsClampOnOverflow(t *testing.T) {
	// exprOutput = p * 1e12; quotaBeforeGroup = p*1e12 / 1e6 * 5e5 far exceeds
	// the supported single-request range and must saturate.
	exprStr := `tier("base", p * 1000000000000)`
	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "overflow-model",
		TieredBillingSnapshot: &billingexpr.BillingSnapshot{
			BillingMode:  "tiered_expr",
			ExprString:   exprStr,
			ExprHash:     billingexpr.ExprHashString(exprStr),
			GroupRatio:   1,
			QuotaPerUnit: 500_000,
		},
	}

	ok, quota, result := TryTieredSettle(relayInfo, billingexpr.TokenParams{P: 1_000_000_000})

	require.True(t, ok)
	require.NotNil(t, result)
	require.Equal(t, common.MaxQuota, quota, "oversized settlement must clamp, never wrap negative")
	require.NotNil(t, relayInfo.QuotaClamp, "clamp must be recorded on RelayInfo for admin auditing")
	require.Equal(t, common.QuotaClampOverflow, relayInfo.QuotaClamp.Kind)
}

// TestTryTieredSettleNoClampInRange confirms an in-range settlement leaves
// RelayInfo.QuotaClamp nil.
func TestTryTieredSettleNoClampInRange(t *testing.T) {
	exprStr := `tier("base", p * 2 + c * 10)`
	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "in-range-model",
		TieredBillingSnapshot: &billingexpr.BillingSnapshot{
			BillingMode:  "tiered_expr",
			ExprString:   exprStr,
			ExprHash:     billingexpr.ExprHashString(exprStr),
			GroupRatio:   1,
			QuotaPerUnit: 500_000,
		},
	}

	ok, _, result := TryTieredSettle(relayInfo, billingexpr.TokenParams{P: 1000, C: 500})

	require.True(t, ok)
	require.NotNil(t, result)
	require.Nil(t, relayInfo.QuotaClamp, "in-range settlement must not record a clamp")
}

func TestCalculateTextQuotaSummaryFixedPriceAppliesImageCountOnceAndAllowsOverride(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	priceData := hosttypes.PriceData{
		ModelPrice: 0.12,
		UsePrice:   true,
		GroupRatioInfo: hosttypes.GroupRatioInfo{
			GroupRatio: 1,
		},
	}
	priceData.AddOtherRatio("n", 3)
	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "dall-e-3",
		PriceData:       priceData,
		StartTime:       time.Now(),
	}
	usage := &dto.Usage{PromptTokens: 1, TotalTokens: 1}

	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)
	require.Equal(t, 180000, summary.Quota)

	// An adaptor-reported actual count replaces the requested count rather
	// than multiplying it a second time.
	relayInfo.PriceData.AddOtherRatio("n", 2)
	summary = calculateTextQuotaSummary(ctx, relayInfo, usage)
	require.Equal(t, 120000, summary.Quota)
}

func TestCalculateTextToolCallSurchargeGeneralizedBuiltInTools(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	operation_setting.SetToolPriceForTest("my_fn", 5.0)
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest("my_fn")
	})

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "o1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearchPreview: {CallCount: 2},
				"my_fn":                         {CallCount: 3},
				"unpriced":                      {CallCount: 5},
			},
		},
	}
	summary := &textQuotaSummary{
		ModelName:  "o1",
		GroupRatio: 1,
	}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)
	expected := decimal.NewFromFloat((10.0*2 + 5.0*3) / 1000).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expected.Equal(surcharge), "got %s want %s", surcharge, expected)
	require.Len(t, summary.ToolSurchargeItems, 2)
	assert.Equal(t, "my_fn", summary.ToolSurchargeItems[0].Name)
	assert.Equal(t, 3, summary.ToolSurchargeItems[0].Count)
	assert.Equal(t, 5.0, summary.ToolSurchargeItems[0].Price)
	assert.Equal(t, dto.BuildInToolWebSearchPreview, summary.ToolSurchargeItems[1].Name)
	assert.Equal(t, 2, summary.ToolSurchargeItems[1].Count)
	assert.Equal(t, 10.0, summary.ToolSurchargeItems[1].Price)
}

func TestCalculateTextToolCallSurchargeKeepsSearchPreviewFallbackWithCustomFunctions(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	operation_setting.SetToolPriceForTest("my_fn", 5)
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest("my_fn")
	})

	relayInfo := &relaycommon.RelayInfo{
		RelayMode:       relayconstant.RelayModeChatCompletions,
		OriginModelName: "gpt-4o-search-preview",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				"my_fn": {CallCount: 1},
			},
		},
	}
	summary := &textQuotaSummary{
		ModelName:  relayInfo.OriginModelName,
		GroupRatio: 1,
	}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)

	require.Len(t, summary.ToolSurchargeItems, 2)
	assert.Equal(t, "my_fn", summary.ToolSurchargeItems[0].Name)
	assert.Equal(t, dto.BuildInToolWebSearchPreview, summary.ToolSurchargeItems[1].Name)
	expected := decimal.NewFromFloat((5.0 + 25.0) / 1000).
		Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expected.Equal(surcharge), "got %s want %s", surcharge, expected)
}

func TestCalculateTextToolCallSurchargeDoesNotInferSearchForResponses(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	relayInfo := &relaycommon.RelayInfo{
		RelayMode:       relayconstant.RelayModeResponses,
		OriginModelName: "gpt-4o-search-preview",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{},
		},
	}
	summary := &textQuotaSummary{
		ModelName:  relayInfo.OriginModelName,
		GroupRatio: 1,
	}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)

	assert.True(t, surcharge.IsZero())
	assert.Empty(t, summary.ToolSurchargeItems)
}

// Every BuiltInTools count is bounded by MaxBillableToolCallCount at
// settlement, whatever recorded it (upstream-reported counts and per-item
// counts alike).
func TestCalculateTextToolCallSurchargeClampsCallCount(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	for recorded, billed := range map[int]int{5: 5, 10_000: 10_000, 10_005: 10_000} {
		relayInfo := &relaycommon.RelayInfo{
			OriginModelName: "claude-3-7-sonnet",
			ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
				BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
					dto.BuildInToolWebSearch: {CallCount: recorded},
				},
			},
		}
		summary := &textQuotaSummary{ModelName: relayInfo.OriginModelName, GroupRatio: 1}

		surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)

		assert.Equal(t, []ToolSurchargeItem{{Name: dto.BuildInToolWebSearch, Count: billed, Price: 10}}, summary.ToolSurchargeItems, recorded)
		expected := decimal.NewFromFloat(10.0 * float64(billed) / 1000).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
		assert.True(t, expected.Equal(surcharge), "recorded %d: got %s want %s", recorded, surcharge, expected)
	}
}

func TestMergeToolSurchargeItemsSaturatesCountOverflow(t *testing.T) {
	items := []ToolSurchargeItem{
		{Name: "custom_fn", Count: math.MaxInt, Price: 5},
		{Name: "custom_fn", Count: 1, Price: 5},
	}

	merged := mergeToolSurchargeItems(items)

	require.Len(t, merged, 1)
	assert.Equal(t, math.MaxInt, merged[0].Count)
}

// A zero-token request (e.g. /v1/alpha/search returns no usage) must still
// bill a tool-call surcharge. Regression for the TotalTokens==0 gate zeroing
// out the surcharge quota.
func TestCalculateTextQuotaSummaryZeroTokensStillBillsToolSurcharge(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "o1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearchPreview: {CallCount: 1},
			},
		},
	}
	relayInfo.PriceData.GroupRatioInfo.GroupRatio = 1

	usage := &dto.Usage{} // zero tokens, mirrors alpha search
	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	require.Equal(t, 0, summary.TotalTokens)
	assert.False(t, summary.ToolCallSurchargeQuota.IsZero(), "surcharge should be computed")
	assert.Greater(t, summary.Quota, 0, "quota must not be zeroed out for a zero-token web search request")
	expected := common.QuotaFromDecimal(summary.ToolCallSurchargeQuota)
	assert.Equal(t, expected, summary.Quota)
}

func TestClaudeCacheOnlyUsageRemainsBillable(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name      string
		usage     dto.ClaudeUsage
		wantQuota int
	}{
		{name: "one-hour cache write", usage: dto.ClaudeUsage{CacheCreationInputTokens: 20000, CacheCreation: &dto.ClaudeCacheCreationUsage{Ephemeral1hInputTokens: 20000}}, wantQuota: 100000},
		{name: "five-minute cache write", usage: dto.ClaudeUsage{CacheCreationInputTokens: 100, CacheCreation: &dto.ClaudeCacheCreationUsage{Ephemeral5mInputTokens: 100}}, wantQuota: 313},
		{name: "cache read", usage: dto.ClaudeUsage{CacheReadInputTokens: 100}, wantQuota: 25},
		{name: "no usage", usage: dto.ClaudeUsage{}, wantQuota: 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{
				RelayFormat:     types.RelayFormatClaude,
				OriginModelName: "claude-opus-4-8",
				PriceData: hosttypes.PriceData{
					ModelRatio: 2.5, CompletionRatio: 5, CacheRatio: 0.1,
					CacheCreationRatio: 1.25, CacheCreation5mRatio: 1.25, CacheCreation1hRatio: 2,
					GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1},
				},
			}
			usage := &dto.Usage{UsageSemantic: dto.BillingUsageSemanticAnthropic, BillingUsage: dto.NewClaudeMessagesBillingUsage(&tc.usage)}
			summary := calculateTextQuotaSummary(ctx, info, effectiveBillingUsage(usage))
			assert.Zero(t, summary.PromptTokens)
			assert.Zero(t, summary.CompletionTokens)
			assert.Equal(t, tc.wantQuota, summary.Quota)
			assert.Equal(t, tc.wantQuota > 0, summary.hasBillableUsage())
			t.Logf("input=%d output=%d quota=%d", summary.PromptTokens, summary.CompletionTokens, summary.Quota)
		})
	}
}

func TestCalculateTextQuotaSummaryDoesNotApplyRequestMultipliersToToolSurcharge(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "o1",
		PriceData: hosttypes.PriceData{
			ModelRatio:      1,
			CompletionRatio: 1,
			GroupRatioInfo:  hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearchPreview: {CallCount: 1},
			},
		},
	}
	relayInfo.PriceData.AddOtherRatio("n", 3)

	summary := calculateTextQuotaSummary(ctx, relayInfo, &dto.Usage{})

	expected := decimal.NewFromFloat(10.0 / 1000).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expected.Equal(summary.ToolCallSurchargeQuota))
	assert.Equal(t, common.QuotaFromDecimal(expected), summary.Quota)
}

func TestCalculateTextToolCallSurchargeGeminiGoogleSearch(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "gemini-3.7-flash",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolGoogleSearch: {ToolName: dto.BuildInToolGoogleSearch, CallCount: 1},
			},
		},
	}
	summary := &textQuotaSummary{ModelName: "gemini-3.7-flash", GroupRatio: 1}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)
	expected := decimal.NewFromFloat(14.0 / 1000).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expected.Equal(surcharge), "got %s want %s", surcharge, expected)
	require.Len(t, summary.ToolSurchargeItems, 1)
	assert.Equal(t, dto.BuildInToolGoogleSearch, summary.ToolSurchargeItems[0].Name)
	assert.Equal(t, 1, summary.ToolSurchargeItems[0].Count)
	assert.Equal(t, 14.0, summary.ToolSurchargeItems[0].Price)
}

func TestCalculateTextToolCallSurchargeGeminiFunctionCall(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())

	operation_setting.SetToolPriceForTest("gemini_surcharge_fn", 5.0)
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest("gemini_surcharge_fn")
	})

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "gemini-2.5-flash",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				"gemini_surcharge_fn": {CallCount: 2},
			},
		},
	}
	summary := &textQuotaSummary{ModelName: "gemini-2.5-flash", GroupRatio: 1}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)
	expected := decimal.NewFromFloat(5.0 * 2 / 1000).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expected.Equal(surcharge), "got %s want %s", surcharge, expected)
	require.Len(t, summary.ToolSurchargeItems, 1)
	assert.Equal(t, "gemini_surcharge_fn", summary.ToolSurchargeItems[0].Name)
	assert.Equal(t, 2, summary.ToolSurchargeItems[0].Count)
	assert.Equal(t, 5.0, summary.ToolSurchargeItems[0].Price)

	other := model.NewLogOther()
	appendToolSurchargeLogInfo(other, summary.ToolSurchargeItems)
	assert.Equal(t, summary.ToolSurchargeItems, other.Snapshot()["tool_surcharges"])
}

func TestCalculateTextToolCallSurchargeImageGenerationDefaultPrice(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest(dto.BuildInToolImageGeneration)
	})

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolImageGeneration: {CallCount: 2},
			},
		},
	}
	summary := &textQuotaSummary{ModelName: "gpt-5.1", GroupRatio: 1.5}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)
	expected := decimal.NewFromFloat(150.0).
		Mul(decimal.NewFromInt(2)).
		Div(decimal.NewFromInt(1000)).
		Mul(decimal.NewFromFloat(1.5)).
		Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expected.Equal(surcharge), "got %s want %s", surcharge, expected)
	require.Len(t, summary.ToolSurchargeItems, 1)
	assert.Equal(t, dto.BuildInToolImageGeneration, summary.ToolSurchargeItems[0].Name)
	assert.Equal(t, 2, summary.ToolSurchargeItems[0].Count)
	assert.Equal(t, 150.0, summary.ToolSurchargeItems[0].Price)
}

func TestCalculateTextToolCallSurchargeImageGenerationExplicitZeroDisables(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	operation_setting.SetToolPriceForTest(dto.BuildInToolImageGeneration, 0)
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest(dto.BuildInToolImageGeneration)
	})

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolImageGeneration: {CallCount: 3},
			},
		},
	}
	summary := &textQuotaSummary{ModelName: "gpt-5.1", GroupRatio: 1}

	surcharge := calculateTextToolCallSurcharge(ctx, relayInfo, summary)
	assert.True(t, surcharge.IsZero())
	assert.Empty(t, summary.ToolSurchargeItems)
}

func TestCalculateTextQuotaSummaryImageGenerationUsesStructuredSurcharge(t *testing.T) {
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest(dto.BuildInToolImageGeneration)
	})

	relayInfo := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolImageGeneration: {CallCount: 1},
			},
		},
	}
	relayInfo.PriceData.GroupRatioInfo.GroupRatio = 1
	relayInfo.PriceData.ModelRatio = 1
	relayInfo.PriceData.CompletionRatio = 1

	usage := &dto.Usage{PromptTokens: 10, CompletionTokens: 5, TotalTokens: 15}
	summary := calculateTextQuotaSummary(ctx, relayInfo, usage)

	require.Len(t, summary.ToolSurchargeItems, 1)
	assert.Equal(t, dto.BuildInToolImageGeneration, summary.ToolSurchargeItems[0].Name)
	assert.Equal(t, 1, summary.ToolSurchargeItems[0].Count)
	assert.Equal(t, 150.0, summary.ToolSurchargeItems[0].Price)

	expectedSurcharge := decimal.NewFromFloat(150.0 / 1000).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
	assert.True(t, expectedSurcharge.Equal(summary.ToolCallSurchargeQuota),
		"got %s want %s", summary.ToolCallSurchargeQuota, expectedSurcharge)
	assert.Greater(t, summary.Quota, 0)
}

func TestAppendToolSurchargeLogInfoWritesOnlyStructuredFields(t *testing.T) {
	items := []ToolSurchargeItem{
		{Name: dto.BuildInToolWebSearch, Count: 2, Price: 10},
		{Name: dto.BuildInToolImageGeneration, Count: 1, Price: 150},
	}
	other := model.NewLogOther()

	appendToolSurchargeLogInfo(other, items)

	fields := other.Snapshot()
	assert.Equal(t, items, fields["tool_surcharges"])
	assert.NotContains(t, fields, "web_search")
	assert.NotContains(t, fields, "web_search_call_count")
	assert.NotContains(t, fields, "web_search_price")
	assert.NotContains(t, fields, "file_search")
	assert.NotContains(t, fields, "image_generation_call")
	assert.NotContains(t, fields, "image_generation_call_price")
}

func TestChannelPricingSettlesAllTokenLanesTogether(t *testing.T) {
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	info := &relaycommon.RelayInfo{
		OriginModelName: "channel-multimodal",
		StartTime:       time.Now(),
		PriceData: hosttypes.PriceData{
			ChannelPricing: true, AudioPricingEnabled: true,
			ModelRatio: 2, CompletionRatio: 4, CacheRatio: 0.1,
			CacheCreationRatio: 1.25, CacheCreation5mRatio: 1.25, CacheCreation1hRatio: 2,
			ImageRatio: 2, AudioRatio: 3, AudioCompletionRatio: 5,
			GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1},
		},
	}
	usage := &dto.Usage{
		PromptTokens: 1000, CompletionTokens: 200,
		PromptTokensDetails:    dto.InputTokenDetails{CachedTokens: 100, CachedCreationTokens: 50, ImageTokens: 60, AudioTokens: 40},
		CompletionTokenDetails: dto.OutputTokenDetails{AudioTokens: 30},
	}
	// (750 text + 100*.1 cache + 50*1.25 write + 60*2 image +
	// 40*3 audio + 170*4 completion + 30*3*5 audio output) * 2.
	assert.Equal(t, 4385, calculateTextQuotaSummary(ctx, info, usage).Quota)
	assert.Nil(t, info.QuotaClamp)

	usage.UsageSemantic = "anthropic"
	usage.PromptTokens = 850 // Claude input already excludes read/write cache.
	usage.ClaudeCacheCreation5mTokens = 10
	usage.ClaudeCacheCreation1hTokens = 20
	// Cache write becomes 20*1.25 + 10*1.25 + 20*2 = 77.5.
	assert.Equal(t, 4415, calculateTextQuotaSummary(ctx, info, usage).Quota)
	assert.Nil(t, info.QuotaClamp)
}

func TestChannelPricingZeroLanesStayFree(t *testing.T) {
	for _, test := range []struct {
		name  string
		usage dto.Usage
	}{
		{"cache", dto.Usage{PromptTokens: 1000, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 1000}}},
		{"cache write", dto.Usage{PromptTokens: 1000, PromptTokensDetails: dto.InputTokenDetails{CachedCreationTokens: 1000}}},
		{"image", dto.Usage{PromptTokens: 1000, PromptTokensDetails: dto.InputTokenDetails{ImageTokens: 1000}}},
		{"audio", dto.Usage{PromptTokens: 1000, CompletionTokens: 200, PromptTokensDetails: dto.InputTokenDetails{AudioTokens: 1000}, CompletionTokenDetails: dto.OutputTokenDetails{AudioTokens: 200}}},
		{"output", dto.Usage{CompletionTokens: 200}},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{
				OriginModelName: "gemini-2.5-flash", StartTime: time.Now(),
				PriceData: hosttypes.PriceData{ChannelPricing: true, AudioPricingEnabled: true, ModelRatio: 2, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}},
			}
			assert.Zero(t, calculateTextQuotaSummary(ctx, info, &test.usage).Quota, "explicit zero must not become a one-quota minimum or a global Gemini audio price")
		})
	}
	quota, clamp, _ := calculateAudioQuota(QuotaInfo{ChannelPricing: true, ModelRatio: 2, GroupRatio: 1, InputDetails: TokenDetails{AudioTokens: 1000}})
	assert.Zero(t, quota)
	assert.Nil(t, clamp)
}

func TestPrepareChannelBillingCreatesAndRefundsReservationAfterFreeAttempt(t *testing.T) {
	truncate(t)
	const userID = 741
	seedUser(t, userID, 500000)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	info := &relaycommon.RelayInfo{
		UserId: userID, OriginModelName: "channel-fixed-price", IsPlayground: true, ForcePreConsume: true,
		UserSetting: dto.UserSetting{BillingPreference: "wallet_only"},
		PriceData:   hosttypes.PriceData{FreeModel: true, UsePrice: true},
	}
	require.Nil(t, PrepareBillingForSelectedChannel(ctx, info))
	require.Nil(t, info.Billing)

	// The effective pricing resolver selects a paid retry after a free one.
	info.PriceData.FreeModel = false
	info.PriceData.QuotaToPreConsume = 100000
	require.Nil(t, PrepareBillingForSelectedChannel(ctx, info))
	require.NotNil(t, info.Billing)
	assert.Equal(t, 100000, info.FinalPreConsumedQuota)
	quota, err := model.GetUserQuota(userID, false)
	require.NoError(t, err)
	assert.Equal(t, 400000, quota)

	info.PriceData.FreeModel = true
	info.PriceData.QuotaToPreConsume = 0
	require.Nil(t, PrepareBillingForSelectedChannel(ctx, info))
	assert.Equal(t, 100000, info.FinalPreConsumedQuota, "a cheaper retry releases funds only at settlement")
	assert.False(t, info.PriceData.FreeModel, "an existing session must still settle/refund")
	require.NoError(t, SettleBilling(ctx, info, 0))
	quota, err = model.GetUserQuota(userID, false)
	require.NoError(t, err)
	assert.Equal(t, 500000, quota)
}

func TestChannelRealtimeExpressionUsesAudioAndCacheTokens(t *testing.T) {
	truncate(t)
	const userID = 742
	seedUser(t, userID, 500000)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest("POST", "/v1/realtime", nil)
	const expr = `tier("audio", p * 2 + c * 4 + ai * 6 + ao * 10 + cr)`
	info := &relaycommon.RelayInfo{
		UserId: userID, OriginModelName: "channel-realtime", IsPlayground: true, ForcePreConsume: true,
		UserSetting: dto.UserSetting{BillingPreference: "wallet_only"},
		ChannelMeta: &relaycommon.ChannelMeta{}, StartTime: time.Now(),
		PriceData:             hosttypes.PriceData{ChannelPricing: true, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}},
		TieredBillingSnapshot: &billingexpr.BillingSnapshot{BillingMode: "tiered_expr", ExprString: expr, GroupRatio: 1, QuotaPerUnit: common.QuotaPerUnit},
	}
	require.Nil(t, PreConsumeBilling(ctx, 5000, info))
	PostWssConsumeQuota(ctx, info, info.OriginModelName, &dto.RealtimeUsage{
		InputTokens: 1000, OutputTokens: 500, TotalTokens: 1500,
		InputTokenDetails:  dto.InputTokenDetails{AudioTokens: 100, CachedTokens: 200, TextTokens: 900},
		OutputTokenDetails: dto.OutputTokenDetails{AudioTokens: 50, TextTokens: 450},
	}, nil)
	quota, err := model.GetUserQuota(userID, false)
	require.NoError(t, err)
	// (700*2 + 450*4 + 100*6 + 50*10 + 200) * .5 = 2250.
	assert.Equal(t, 497750, quota)
}

func TestChannelFixedPriceAudioAndRealtimeSettlement(t *testing.T) {
	for _, realtime := range []bool{false, true} {
		name := "audio"
		if realtime {
			name = "realtime"
		}
		t.Run(name, func(t *testing.T) {
			truncate(t)
			const userID = 743
			seedUser(t, userID, 500000)
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("POST", "/v1/audio/speech", nil)
			info := &relaycommon.RelayInfo{
				UserId: userID, OriginModelName: "channel-audio", IsPlayground: true, ForcePreConsume: true, UsePrice: true,
				UserSetting: dto.UserSetting{BillingPreference: "wallet_only"},
				ChannelMeta: &relaycommon.ChannelMeta{}, StartTime: time.Now(),
				PriceData: hosttypes.PriceData{ChannelPricing: true, UsePrice: true, ModelPrice: 0.1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}},
			}
			require.Nil(t, PreConsumeBilling(ctx, 50000, info))
			input := dto.InputTokenDetails{AudioTokens: 1000}
			output := dto.OutputTokenDetails{AudioTokens: 500}
			if realtime {
				PostWssConsumeQuota(ctx, info, info.OriginModelName, &dto.RealtimeUsage{InputTokens: 1000, OutputTokens: 500, TotalTokens: 1500, InputTokenDetails: input, OutputTokenDetails: output}, nil)
			} else {
				PostAudioConsumeQuota(ctx, info, &dto.Usage{PromptTokens: 1000, CompletionTokens: 500, TotalTokens: 1500, PromptTokensDetails: input, CompletionTokenDetails: output}, nil)
			}
			quota, err := model.GetUserQuota(userID, false)
			require.NoError(t, err)
			assert.Equal(t, 450000, quota, "nonempty audio usage settles the configured $0.1 fixed price")
		})
	}
}

func TestChannelCachedAudioAndImagesArePricedOnce(t *testing.T) {
	for _, test := range []struct {
		name                         string
		prompt, cached, audio, image int
		details                      *dto.CachedTokenDetails
		want                         int
	}{
		{"fully cached audio without breakdown", 2000, 2000, 2000, 0, nil, 200},
		{"fully cached audio with breakdown", 2000, 2000, 2000, 0, &dto.CachedTokenDetails{AudioTokens: common.GetPointer(2000)}, 200},
		{"partial known audio", 2000, 1000, 1000, 0, &dto.CachedTokenDetails{AudioTokens: common.GetPointer(600), TextTokens: common.GetPointer(400)}, 3900},
		{"partial known audio and image", 2000, 1000, 1000, 40, &dto.CachedTokenDetails{AudioTokens: common.GetPointer(600), ImageTokens: common.GetPointer(20), TextTokens: common.GetPointer(380)}, 3980},
		{"unknown overlap stays within uncached budget", 2000, 1000, 1500, 0, nil, 8100},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{OriginModelName: "cache-audio", StartTime: time.Now(), PriceData: hosttypes.PriceData{
				ChannelPricing: true, AudioPricingEnabled: true, ModelRatio: 1, CacheRatio: .1, AudioRatio: 8, ImageRatio: 5, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1},
			}}
			usage := &dto.Usage{PromptTokens: test.prompt, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: test.cached, AudioTokens: test.audio, ImageTokens: test.image, CachedTokensDetails: test.details}}
			assert.Equal(t, test.want, calculateTextQuotaSummary(ctx, info, usage).Quota)
			params := BuildTieredTokenParams(usage, false, map[string]bool{"cr": true, "ai": true, "img": true})
			assert.InDelta(t, float64(test.want), params.P+params.CR*.1+params.AI*8+params.Img*5, .00001)
			assert.LessOrEqual(t, params.P+params.CR+params.AI+params.Img, float64(test.prompt))
			withoutCacheLane := BuildTieredTokenParams(usage, false, map[string]bool{"ai": true})
			assert.Equal(t, float64(test.audio), withoutCacheLane.AI, "an expression that does not price cache retains the full audio input")
		})
	}
}

// A request whose upstream returns no usage is logged without a charge. The
// reason is stored as content_parts, which the web console renders in the
// viewer's language; content keeps the English text.
func TestPostTextConsumeQuotaLogsMissingUsageAsStructuredContent(t *testing.T) {
	truncate(t)
	const userID, channelID = 62, 62
	seedUser(t, userID, 10_000)
	seedChannel(t, channelID)
	gin.SetMode(gin.TestMode)
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
	info := &relaycommon.RelayInfo{
		UserId:          userID,
		OriginModelName: "missing-usage-model",
		UsingGroup:      "default",
		StartTime:       time.Now(),
		ChannelMeta:     &relaycommon.ChannelMeta{ChannelId: channelID},
		PriceData:       hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}},
	}

	PostTextConsumeQuota(ctx, info, &dto.Usage{}, nil)

	log := getLastLog(t)
	require.NotNil(t, log)
	assert.Zero(t, log.Quota)
	assert.Equal(t, "Upstream returned no usage, so nothing was charged (possibly an upstream timeout)", log.Content)
	var other map[string]any
	require.NoError(t, common.UnmarshalJsonStr(log.Other, &other))
	assert.Equal(t, []any{
		map[string]any{"key": "Upstream returned no usage, so nothing was charged (possibly an upstream timeout)"},
	}, other["content_parts"])
}

type requestAdmissionWork struct {
	gorm.ConnPool
	logger.Interface
	queries atomic.Int64
	begins  atomic.Int64
	commits atomic.Int64
}

func (work *requestAdmissionWork) Trace(ctx context.Context, begin time.Time, query func() (string, int64), err error) {
	work.queries.Add(1)
	work.Interface.Trace(ctx, begin, query, err)
}

func (work *requestAdmissionWork) BeginTx(ctx context.Context, options *sql.TxOptions) (gorm.ConnPool, error) {
	work.begins.Add(1)
	tx, err := work.ConnPool.(gorm.TxBeginner).BeginTx(ctx, options)
	if err != nil {
		return nil, err
	}
	return &requestAdmissionTx{Tx: tx, work: work}, nil
}

type requestAdmissionTx struct {
	*sql.Tx
	work *requestAdmissionWork
}

func (tx *requestAdmissionTx) Commit() error {
	err := tx.Tx.Commit()
	if err == nil {
		tx.work.commits.Add(1)
	}
	return err
}

type blockedRefundFunding struct {
	FundingSource
	entered chan struct{}
	release chan struct{}
	failure error
	calls   atomic.Int64
}

func (funding *blockedRefundFunding) Refund() error {
	funding.calls.Add(1)
	close(funding.entered)
	<-funding.release
	if funding.failure != nil {
		return funding.failure
	}
	return funding.FundingSource.Refund()
}

func runLegacyRefundShutdownCases(t *testing.T, db *gorm.DB) {
	t.Helper()
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
	t.Setenv("SATELLITE_ROLE", "primary")
	oldBatch, oldInterval := common.BatchUpdateEnabled, common.BatchUpdateInterval
	common.BatchUpdateEnabled, common.BatchUpdateInterval = true, 3600
	t.Cleanup(func() { common.BatchUpdateEnabled, common.BatchUpdateInterval = oldBatch, oldInterval })
	require.NoError(t, db.AutoMigrate(&model.QuotaBatch{}))
	for _, fails := range []bool{false, true} {
		name := "committed"
		if fails {
			name = "failed_funding"
		}
		t.Run(name, func(t *testing.T) {
			id := "refund-shutdown-" + common.GetUUID()
			user := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 90, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: id, RemainQuota: 90, UsedQuota: 10, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			funding := &blockedRefundFunding{FundingSource: &WalletFunding{userId: user.Id, consumed: 10}, entered: make(chan struct{}), release: make(chan struct{})}
			if fails {
				funding.failure = errors.New("refund database unavailable")
			}
			session := &BillingSession{relayInfo: &relaycommon.RelayInfo{RequestId: id, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key}, funding: funding, preConsumedQuota: 10, tokenConsumed: 10}
			stopBatch := model.InitBatchUpdater()
			released := false
			t.Cleanup(func() {
				if !released {
					close(funding.release)
				}
				require.NoError(t, WaitBillingRefunds(context.Background()))
				require.NoError(t, stopBatch(context.Background()))
			})
			handler := TrackSystemComponentRequests(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
				ctx, _ := gin.CreateTestContext(writer)
				ctx.Request = request
				session.Refund(ctx)
				session.Refund(ctx)
				writer.WriteHeader(http.StatusNoContent)
			}))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil))
			assert.Equal(t, http.StatusNoContent, recorder.Code)
			<-funding.entered
			require.NoError(t, WaitSystemComponentRequests(t.Context()), "the HTTP handler has already finished")
			canceled, cancel := context.WithCancel(context.Background())
			cancel()
			require.ErrorIs(t, WaitBillingRefunds(canceled), context.Canceled, "financial shutdown remains pending after HTTP reaches zero")
			require.NoError(t, db.First(&user, user.Id).Error)
			assert.Equal(t, 90, user.Quota, "blocked refund cannot have reached the final batch")
			close(funding.release)
			released = true
			require.NoError(t, WaitBillingRefunds(t.Context()))
			require.NoError(t, stopBatch(t.Context()), "the final batch must include completed refund work")
			require.NoError(t, stopBatch(t.Context()))
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			wantWallet := 100
			if fails {
				wantWallet = 90
			}
			assert.Equal(t, wantWallet, user.Quota)
			assert.Equal(t, 100, token.RemainQuota)
			assert.Zero(t, token.UsedQuota)
			assert.EqualValues(t, 1, funding.calls.Load(), "duplicate cancellation must not refund twice")
			assert.False(t, session.settled, "finishing an asynchronous refund is not a successful settlement")
			assert.False(t, session.fundingSettled)
		})
	}
}

func runObservedTerminalAccountingCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	t.Setenv("SATELLITE_ROLE", "primary")
	oldRedis, oldBatch, oldExport, oldLogging := common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled
	oldDaily := dailyQuotaAccounting.Load()
	common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = false, false, false, true
	dailyQuotaAccounting.Store(false)
	t.Cleanup(func() {
		common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = oldRedis, oldBatch, oldExport, oldLogging
		dailyQuotaAccounting.Store(oldDaily)
	})
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.UserSubscription{}, &model.SubscriptionPlan{}, &model.SubscriptionPreConsumeRecord{}, &model.SatelliteAccountingState{}))
	require.NoError(t, logDB.AutoMigrate(&model.Log{}, &model.SatelliteLogOutbox{}))
	require.NoError(t, model.InitRequestSettlementStore())
	operation_setting.SetToolPriceForTest("observed_terminal_tool", 1000/common.QuotaPerUnit)
	t.Cleanup(func() { operation_setting.DeleteToolPriceForTest("observed_terminal_tool") })

	// Keep the committed financial payload available until its marker has
	// been read from SQL; normal delivery otherwise clears that payload.
	var holdCleanup, failStage, restoreJournal atomic.Bool
	const callback = "test:observed-terminal-owner"
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
		if tx.Statement.Table != "request_settlements" {
			return
		}
		if failStage.Load() {
			// The first publication failed before acquiring a file. Restore
			// the test journal while SQL still refuses the terminal intent.
			if restoreJournal.Swap(false) {
				tx.AddError(model.InitRequestSettlementJournal())
			}
			tx.AddError(errors.New("observed terminal SQL unavailable"))
			return
		}
		if values, ok := tx.Statement.Dest.(map[string]any); ok && holdCleanup.Load() && values["log_delivered"] == true {
			tx.AddError(errors.New("retain observed terminal payload for verification"))
		}
	}))
	t.Cleanup(func() {
		holdCleanup.Store(false)
		failStage.Store(false)
		require.NoError(t, db.Callback().Update().Remove(callback))
	})
	for _, tc := range []struct {
		name, source    string
		audio, observed bool
		quota           int
	}{
		{name: "text_openai_chat", source: dto.BillingUsageSourceOAIChat, observed: true, quota: 20},
		{name: "deepseek_spend", source: dto.BillingUsageSourceOAIChat, observed: true, quota: 20},
		{name: "text_openai_responses", source: dto.BillingUsageSourceOAIResponses, observed: true, quota: 20},
		{name: "text_claude", source: dto.BillingUsageSourceClaudeMessages, observed: true, quota: 20},
		{name: "claude_exclusive_cache", source: dto.BillingUsageSourceClaudeMessages, observed: true, quota: 120},
		{name: "openrouter_claude_adjustment", source: dto.BillingUsageSourceClaudeMessages, quota: 20},
		{name: "text_gemini", source: dto.BillingUsageSourceGeminiChat, observed: true, quota: 20},
		{name: "audio_openai_chat", source: dto.BillingUsageSourceOAIChat, audio: true, observed: true, quota: 20},
		{name: "audio_openai_responses", source: dto.BillingUsageSourceOAIResponses, audio: true, observed: true, quota: 20},
		{name: "audio_missing_details", source: dto.BillingUsageSourceOAIResponses, audio: true, quota: 1},
		{name: "audio_partial_details", source: dto.BillingUsageSourceOAIResponses, audio: true, quota: 10},
		{name: "tiered_audio_missing_details", source: dto.BillingUsageSourceOAIResponses, audio: true, observed: true, quota: 20},
		{name: "tiered_tokens", observed: true, quota: 20},
		{name: "unknown_source_known_semantic", quota: 20},
		{name: "raw_json_forged_snapshot", quota: 20},
		{name: "inclusive_cache_exceeds_prompt", quota: 10},
		{name: "reasoning_exceeds_completion", quota: 20},
		{name: "reported_total_mismatch", quota: 20},
		{name: "estimated", quota: 20},
		{name: "source_string_without_snapshot", quota: 20},
		{name: "snapshot_without_raw", quota: 20},
		{name: "nil_usage", quota: 10},
		{name: "local_count", quota: 20},
		{name: "routing_estimate", quota: 20},
		{name: "raw_negative_detail", quota: 20},
		{name: "canonical_negative_detail", quota: 20},
		{name: "canonical_unbounded_detail", quota: 20},
		{name: "multiple_raw_families", quota: 20},
		{name: "tiered_evaluation_fallback", quota: 10},
		{name: "lazy_free_parent", quota: 0},
		{name: "tool_surcharge", quota: 21},
		{name: "request_fixed_price", quota: 20},
		{name: "image_quantity", quota: 20},
		{name: "measured_usage_argument", quota: 20},
		{name: "metered_usage", quota: 20},
		{name: "audio_outer_mismatch", audio: true, quota: 25},
		{name: "logging_disabled", observed: true, quota: 20},
		{name: "journal_recovery_without_diagnostics", observed: true, quota: 20},
		{name: "journal_recovers_during_sql_outage", observed: true, quota: 20},
	} {
		t.Run(tc.name, func(t *testing.T) {
			holdCleanup.Store(true)
			failStage.Store(false)
			common.LogConsumeEnabled = tc.name != "logging_disabled"
			t.Cleanup(func() {
				holdCleanup.Store(false)
				failStage.Store(false)
				restoreJournal.Store(false)
				common.LogConsumeEnabled = true
			})
			intentDir := t.TempDir()
			t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", intentDir)
			require.NoError(t, model.InitRequestSettlementJournal())
			id := "observed-" + common.GetUUID()
			user := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 100, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: id, RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: id, Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			ctx.Set(common.RequestIdKey, id)
			ctx.Set("username", user.Username)
			ctx.Set("id", user.Id)
			ctx.Set("token_id", token.Id)
			info := &relaycommon.RelayInfo{RequestId: id, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, OriginModelName: "observed-token-model", RelayFormat: types.RelayFormatOpenAI, StartTime: time.Now(), ForcePreConsume: true, UsingGroup: "default", UserSetting: dto.UserSetting{BillingPreference: "wallet_only"}, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id}, PriceData: hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, AudioRatio: 1, AudioCompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}}
			info.SetEstimatePromptTokens(10)
			if tc.name == "deepseek_spend" {
				info.ChannelType = constant.ChannelTypeDeepSeek
				info.OriginModelName = "deepseek-flash"
				info.UpstreamCostRatio = common.GetPointer(0.0)
				info.KeyUsageReservation = &keyusage.Reservation{ID: id, ChannelID: channel.Id, KeyIdentity: channel.KeyIdentity(channel.Key), OfficialSpend: true}
			}
			if tc.name != "lazy_free_parent" {
				require.Nil(t, PreConsumeBilling(ctx, 10, info))
				require.True(t, info.Billing.(*BillingSession).durable)
			}
			usage := &dto.Usage{PromptTokens: 10, CompletionTokens: 10, TotalTokens: 20, PromptTokensDetails: dto.InputTokenDetails{TextTokens: 10}, CompletionTokenDetails: dto.OutputTokenDetails{TextTokens: 10}}
			switch tc.source {
			case dto.BillingUsageSourceOAIResponses:
				usage.BillingUsage = dto.NewOpenAIResponsesBillingUsage(usage)
			case dto.BillingUsageSourceClaudeMessages:
				usage.BillingUsage = dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 10, OutputTokens: 10})
			case dto.BillingUsageSourceGeminiChat:
				usage.BillingUsage = dto.NewGeminiChatBillingUsage(&dto.GeminiUsageMetadata{PromptTokenCount: 10, CandidatesTokenCount: 10, TotalTokenCount: 20})
			default:
				usage.BillingUsage = dto.NewOpenAIChatBillingUsage(usage)
			}
			if tc.name == "audio_missing_details" || tc.name == "audio_partial_details" || tc.name == "tiered_audio_missing_details" {
				textTokens := 0
				if tc.name == "audio_partial_details" {
					textTokens = 5
				}
				usage.PromptTokensDetails = dto.InputTokenDetails{TextTokens: textTokens}
				usage.CompletionTokenDetails = dto.OutputTokenDetails{TextTokens: textTokens}
				usage.BillingUsage.OpenAIUsage.PromptTokensDetails = usage.PromptTokensDetails
				usage.BillingUsage.OpenAIUsage.CompletionTokenDetails = usage.CompletionTokenDetails
			}
			switch tc.name {
			case "claude_exclusive_cache":
				usage.BillingUsage = dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 10, OutputTokens: 10, CacheReadInputTokens: 100})
				info.PriceData.CacheRatio = 1
			case "openrouter_claude_adjustment":
				bill := dto.NewClaudeMessagesBillingUsage(&dto.ClaudeUsage{InputTokens: 110, OutputTokens: 10, CacheReadInputTokens: 100})
				var ok bool
				usage, ok = bill.CanonicalUsage()
				require.True(t, ok)
				info.ChannelMeta.ChannelType = constant.ChannelTypeOpenRouter
				info.PriceData.ChannelPricing = true
			case "unknown_source_known_semantic":
				usage.BillingUsage.Source = "unrecognized_provider"
			case "raw_json_forged_snapshot":
				raw, err := common.Marshal(usage)
				require.NoError(t, err)
				var decoded dto.Usage
				require.NoError(t, common.Unmarshal(raw, &decoded))
				require.NotNil(t, decoded.BillingUsage)
				assert.Equal(t, dto.BillingUsageSourceOAIChat, decoded.BillingUsage.Source)
				assert.Equal(t, dto.BillingUsageSemanticOpenAI, decoded.BillingUsage.Semantic)
				usage = &decoded
			case "inclusive_cache_exceeds_prompt":
				usage.BillingUsage.OpenAIUsage.PromptTokensDetails.CachedTokens = 100
			case "reasoning_exceeds_completion":
				usage.BillingUsage.OpenAIUsage.CompletionTokenDetails.ReasoningTokens = 11
			case "reported_total_mismatch":
				usage.BillingUsage.OpenAIUsage.TotalTokens = 21
			case "estimated":
				usage.BillingUsage.Estimated = true
			case "source_string_without_snapshot":
				usage.BillingUsage = nil
				usage.UsageSource, usage.UsageSemantic = dto.BillingUsageSourceOAIChat, dto.BillingUsageSemanticOpenAI
			case "snapshot_without_raw":
				usage.BillingUsage.OpenAIUsage = nil
			case "nil_usage":
				usage = nil
			case "local_count":
				common.SetContextKey(ctx, constant.ContextKeyLocalCountTokens, true)
			case "routing_estimate":
				ctx.Set(keyRoutingEstimatedTokensContext, true)
			case "raw_negative_detail":
				usage.BillingUsage.OpenAIUsage.InputTokensDetails = &dto.InputTokenDetails{TextTokens: -1}
			case "canonical_negative_detail":
				usage.BillingUsage.OpenAIUsage.PromptTokensDetails.TextTokens = -1
			case "canonical_unbounded_detail":
				usage.BillingUsage.OpenAIUsage.PromptTokensDetails.TextTokens = common.MaxQuota + 1
			case "multiple_raw_families":
				usage.BillingUsage.ClaudeUsage = &dto.ClaudeUsage{InputTokens: 10, OutputTokens: 10}
			case "tiered_tokens", "tiered_evaluation_fallback", "tiered_audio_missing_details":
				expression := "tier(\"token\", p * 2 + c * 2)"
				if tc.name == "tiered_evaluation_fallback" {
					expression = "tier(\"invalid\", param(\"missing\") * p)"
				}
				info.TieredBillingSnapshot = &billingexpr.BillingSnapshot{BillingMode: "tiered_expr", ExprString: expression, ExprHash: billingexpr.ExprHashString(expression), GroupRatio: 1, QuotaPerUnit: common.QuotaPerUnit, EstimatedQuotaAfterGroup: 10, EstimatedBillingUnit: billingexpr.BillingUnitToken}
			case "lazy_free_parent":
				info.PriceData.FreeModel, info.PriceData.ModelRatio = true, 0
			case "tool_surcharge":
				info.ResponsesUsageInfo = &relaycommon.ResponsesUsageInfo{BuiltInTools: map[string]*relaycommon.BuildInToolInfo{"observed_terminal_tool": {CallCount: 1}}}
			case "request_fixed_price":
				info.PriceData.UsePrice, info.PriceData.ModelPrice = true, 20/common.QuotaPerUnit
			case "image_quantity":
				info.BillingImageCount = common.GetPointer(1)
			case "metered_usage":
				info.BillingMeteredUsage = &billingexpr.MeteredUsage{Unit: billingexpr.BillingUnitPage, Count: 1}
			case "audio_outer_mismatch":
				usage.PromptTokens, usage.TotalTokens, usage.PromptTokensDetails.TextTokens = 15, 25, 15
			case "journal_recovery_without_diagnostics":
				failStage.Store(true)
			case "journal_recovers_during_sql_outage":
				require.NoError(t, os.Rename(intentDir, filepath.Join(t.TempDir(), "offline")))
				restoreJournal.Store(true)
				failStage.Store(true)
			}
			ctx.Writer.WriteHeader(http.StatusOK)
			_, err := ctx.Writer.WriteString("completed upstream response")
			require.NoError(t, err)
			if tc.audio {
				PostAudioConsumeQuota(ctx, info, usage, nil)
			} else if tc.name == "measured_usage_argument" {
				PostTextConsumeQuota(ctx, info, usage, nil, nil)
			} else {
				PostTextConsumeQuota(ctx, info, usage, nil)
			}
			assert.Equal(t, http.StatusOK, recorder.Code)
			assert.Equal(t, "completed upstream response", recorder.Body.String())
			var journalHash string
			if failStage.Load() {
				var reserved model.RequestSettlement
				require.NoError(t, db.First(&reserved, "request_id = ?", id).Error)
				assert.Equal(t, "reserved", reserved.State)
				paths, err := filepath.Glob(filepath.Join(intentDir, "*", "*.json"))
				require.NoError(t, err)
				require.Len(t, paths, 1)
				raw, err := os.ReadFile(paths[0])
				require.NoError(t, err)
				var record struct {
					Intent model.RequestSettlementIntent
					Hash   string
				}
				require.NoError(t, common.Unmarshal(raw, &record))
				require.Len(t, record.Hash, 64)
				journalHash = record.Hash
				assert.Equal(t, id, record.Intent.RequestID)
				assert.Equal(t, 2, record.Intent.Version)
				assert.True(t, record.Intent.ActualObserved)
				// Recovery has only the immutable disk owner; discard the live
				// session and input whose diagnostic fields could later change.
				info.Billing, usage = nil, nil
				ctx = nil
				failStage.Store(false)
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
				require.NoError(t, model.InitRequestSettlementJournal())
				cursor := model.RequestIntentCursor{}
				for range 16 {
					cursor = model.RecoverRequestSettlementIntents(t.Context(), cursor)
				}
				_ = recoverRequestSettlements(t.Context(), model.RequestSettlementCursor{})
			}
			var settled model.RequestSettlement
			require.NoError(t, db.First(&settled, "request_id = ?", id).Error)
			require.Equal(t, "settled", settled.State)
			require.NotEmpty(t, settled.Payload)
			if journalHash != "" {
				assert.Equal(t, journalHash, settled.PayloadHash, "recovery must retain the exact financial intent")
			}
			var payload model.RequestSettlementPayload
			require.NoError(t, common.UnmarshalJsonStr(settled.Payload, &payload))
			version := 1
			if tc.observed {
				version = 2
			}
			assert.Equal(t, version, payload.Version)
			assert.Equal(t, tc.observed, payload.ActualObserved)
			assert.Equal(t, tc.quota, payload.Actual)
			if tc.name == "logging_disabled" {
				assert.Nil(t, payload.Log)
			}
			if tc.name == "text_openai_chat" {
				session, ok := info.Billing.(*BillingSession)
				require.True(t, ok)
				changed := model.RecordConsumeLogParams{ChannelId: channel.Id, PromptTokens: 11, CompletionTokens: 9, ModelName: info.OriginModelName, Quota: tc.quota, TokenId: token.Id, Group: info.UsingGroup}
				require.ErrorIs(t, session.settleConsumption(ctx, changed, true, true), model.ErrRequestSettlementConflict, "equal money does not authorize different observed token facts")
				missing := payload
				missing.ObservedUsage = nil
				require.ErrorIs(t, session.finishDurableRequest(missing), model.ErrRequestSettlementConflict, "observed usage cannot disappear on a terminal replay")
				var unchanged model.RequestSettlement
				require.NoError(t, db.First(&unchanged, "request_id = ?", id).Error)
				assert.Equal(t, settled.PayloadHash, unchanged.PayloadHash)
				assert.Equal(t, settled.Payload, unchanged.Payload)
			}
			// Exercise durable replay rather than re-derive a charge from
			// mutable presentation metadata after the fact.
			for range 2 {
				_, err := model.ApplyRequestSettlement(t.Context(), id)
				require.NoError(t, err)
			}
			holdCleanup.Store(false)
			for range 2 {
				require.NoError(t, model.DeliverRequestSettlementLog(t.Context(), id))
			}
			require.Eventually(t, func() bool {
				var row model.RequestSettlement
				return db.First(&row, "request_id = ?", id).Error == nil && row.LogDelivered
			}, 2*time.Second, 5*time.Millisecond)
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			require.NoError(t, db.First(&channel, channel.Id).Error)
			assert.Equal(t, 100-tc.quota, user.Quota)
			assert.Equal(t, tc.quota, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
			assert.Equal(t, 100-tc.quota, token.RemainQuota)
			assert.Equal(t, tc.quota, token.UsedQuota)
			assert.EqualValues(t, tc.quota, channel.UsedQuota)
			var logs []model.Log
			require.NoError(t, logDB.Where("request_id = ?", id).Find(&logs).Error)
			wantLogs := 1
			if tc.name == "logging_disabled" {
				wantLogs = 0
			}
			require.Len(t, logs, wantLogs)
			if wantLogs == 1 {
				assert.Equal(t, tc.quota, logs[0].Quota)
			}
			if tc.name == "deepseek_spend" {
				require.NotNil(t, info.KeyUsageObservation)
				require.NotNil(t, info.KeyUsageObservation.CostUSD)
				assert.Zero(t, *info.KeyUsageObservation.CostUSD)
				if _, priced := billing_setting.GetDeepSeekOfficialQuote("deepseek-flash", "CNY", time.Unix(logs[0].CreatedAt, 0)); priced {
					official, _, priceErr := DeepSeekOfficialLogCost(&logs[0], "CNY")
					require.NoError(t, priceErr)
					assert.Positive(t, info.KeyUsageObservation.OfficialCNY)
					assert.Equal(t, official.InexactFloat64(), info.KeyUsageObservation.OfficialCNY)
				} else {
					assert.Zero(t, info.KeyUsageObservation.OfficialCNY)
				}
			}
			var receipts int64
			require.NoError(t, logDB.Model(&model.SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "request-settlement", "request_settle", id).Count(&receipts).Error)
			assert.EqualValues(t, wantLogs, receipts)
		})
	}
}

func runDurableRequestAccountingCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	t.Setenv("SATELLITE_ROLE", "primary")
	oldRedis, oldBatch, oldLog, oldExport := common.RedisEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled, common.DataExportEnabled
	oldDaily := dailyQuotaAccounting.Load()
	oldErrorLog := constant.ErrorLogEnabled
	common.RedisEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled, common.DataExportEnabled = false, false, true, false
	constant.ErrorLogEnabled = true
	dailyQuotaAccounting.Store(false)
	t.Cleanup(func() {
		common.RedisEnabled, common.BatchUpdateEnabled, common.LogConsumeEnabled, common.DataExportEnabled = oldRedis, oldBatch, oldLog, oldExport
		dailyQuotaAccounting.Store(oldDaily)
		constant.ErrorLogEnabled = oldErrorLog
	})
	require.NoError(t, db.AutoMigrate(&model.SubscriptionPlan{}, &model.SubscriptionPreConsumeRecord{}))
	require.NoError(t, model.InitRequestSettlementStore())
	t.Run("refund_shutdown", func(t *testing.T) { runLegacyRefundShutdownCases(t, db) })
	for _, scenario := range []string{"wallet", "subscription", "free_allowance", "audio", "cancelled", "refund", "token_failure", "log_failure", "legacy_session", "legacy_subscription", "legacy_free_allowance", "intent_sql_failure", "intent_double_failure", "logging_disabled"} {
		t.Run(scenario, func(t *testing.T) {
			intentDir := t.TempDir()
			t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", intentDir)
			require.NoError(t, model.InitRequestSettlementJournal())
			if scenario == "logging_disabled" {
				common.LogConsumeEnabled = false
				t.Cleanup(func() { common.LogConsumeEnabled = true })
			}
			id := "durable-" + common.GetUUID()
			user := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 100, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: id, RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: "durable-fixture", Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			preference := "wallet_only"
			var subscription model.UserSubscription
			fundingKind := strings.TrimPrefix(scenario, "legacy_")
			if fundingKind == "subscription" || fundingKind == "free_allowance" {
				free := fundingKind == "free_allowance"
				plan := model.SubscriptionPlan{Title: "durable", TotalAmount: 100, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "durable-*"}
				if free {
					plan.TotalAmount = 12
				} else {
					preference = "subscription_only"
				}
				require.NoError(t, db.Create(&plan).Error)
				subscription = model.UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: plan.TotalAmount, StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, Status: "active", FreeAllowance: free, ApplicableModels: "durable-*", AllowWalletOverflow: true}
				require.NoError(t, db.Create(&subscription).Error)
			}
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
			ctx.Set(common.RequestIdKey, id)
			ctx.Set("username", user.Username)
			ctx.Set("id", user.Id)
			ctx.Set("token_id", token.Id)
			cost := 0.5
			info := &relaycommon.RelayInfo{RequestId: id, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id}, OriginModelName: "durable-model", RelayFormat: types.RelayFormatOpenAI, StartTime: time.Now(), ForcePreConsume: true, UsingGroup: "default", UserSetting: dto.UserSetting{BillingPreference: preference}, UpstreamCostRatio: &cost, PriceData: hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, AudioRatio: 1, AudioCompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}}
			legacy := strings.HasPrefix(scenario, "legacy_")
			if legacy {
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
			}
			arrived := make(chan time.Time, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				arrived <- time.Now()
				writer.WriteHeader(http.StatusNoContent)
			}))
			t.Cleanup(upstream.Close)
			work := &requestAdmissionWork{ConnPool: db.ConnPool, Interface: db.Logger}
			observed := db.Session(&gorm.Session{Logger: work, NewDB: true})
			observed.ConnPool, observed.Statement.ConnPool = work, work
			model.DB = observed
			t.Cleanup(func() { model.DB = db })
			started := time.Now()
			require.Nil(t, PreConsumeBilling(ctx, 10, info))
			reservationElapsed := time.Since(started)
			model.DB = db
			response, err := upstream.Client().Get(upstream.URL)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			require.Equal(t, http.StatusNoContent, response.StatusCode)
			t.Logf("request admission: reserve=%s upstream_received=%s SQL_statements=%d BEGIN=%d COMMIT=%d", reservationElapsed, (<-arrived).Sub(started), work.queries.Load(), work.begins.Load(), work.commits.Load())
			session := info.Billing.(*BillingSession)
			if legacy {
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
				require.False(t, session.durable, "an old reservation must never become a second durable reservation")
			} else {
				require.True(t, session.durable)
			}
			if scenario == "wallet" || scenario == "subscription" || scenario == "free_allowance" {
				// A retry may select a channel with a different pricing alias.
				// Replaying its cumulative reserve cannot change the funding owner
				// or charge the additional reservation twice.
				info.BillingModelName = "repriced-model"
				require.NoError(t, session.ReserveBeforeSubmit(15))
				require.NoError(t, session.ReserveBeforeSubmit(15))
				var reserved model.RequestSettlement
				require.NoError(t, db.First(&reserved, "request_id = ?", id).Error)
				assert.Equal(t, "durable-model", reserved.ModelName)
				assert.Equal(t, 15, reserved.ReservedQuota)
			}
			if scenario == "refund" {
				session.Refund(ctx)
				session.Refund(ctx)
				failure := types.NewErrorWithStatusCode(context.Canceled, types.ErrorCodeDoRequestFailed, 499)
				RecordRelayErrorLog(ctx, channel.Id, failure, info)
				RecordFinalRelayErrorLog(ctx, failure, info)
			} else {
				if scenario == "cancelled" {
					cancelled, cancel := context.WithCancel(ctx.Request.Context())
					cancel()
					ctx.Request = ctx.Request.WithContext(cancelled)
				}
				const fault = "test:durable-settlement"
				var logFailure atomic.Bool
				if scenario == "token_failure" {
					require.NoError(t, db.Callback().Update().Before("gorm:update").Register(fault, func(tx *gorm.DB) {
						if tx.Statement.Table == "tokens" {
							tx.AddError(errors.New("terminal token write failed"))
						}
					}))
					t.Cleanup(func() { require.NoError(t, db.Callback().Update().Remove(fault)) })
				}
				if scenario == "log_failure" {
					logFailure.Store(true)
					require.NoError(t, logDB.Callback().Create().Before("gorm:create").Register(fault, func(tx *gorm.DB) {
						if tx.Statement.Table == "logs" && logFailure.Load() {
							tx.AddError(errors.New("log database write failed"))
						}
					}))
					t.Cleanup(func() { require.NoError(t, logDB.Callback().Create().Remove(fault)) })
				}
				intentFailure := scenario == "intent_sql_failure" || scenario == "intent_double_failure"
				if intentFailure {
					require.NoError(t, db.Callback().Update().Before("gorm:update").Register(fault, func(tx *gorm.DB) {
						if tx.Statement.Table == "request_settlements" {
							tx.AddError(errors.New("terminal SQL unavailable"))
						}
					}))
					if scenario == "intent_double_failure" {
						require.NoError(t, os.Rename(intentDir, intentDir+"-unavailable"))
						t.Cleanup(func() { _ = os.RemoveAll(intentDir + "-unavailable") })
					}
				}
				ctx.Writer.WriteHeader(http.StatusOK)
				_, writeErr := ctx.Writer.WriteString("completed upstream response")
				require.NoError(t, writeErr)
				usage := &dto.Usage{PromptTokens: 10, CompletionTokens: 10, TotalTokens: 20, PromptTokensDetails: dto.InputTokenDetails{TextTokens: 10}, CompletionTokenDetails: dto.OutputTokenDetails{TextTokens: 10}}
				started = time.Now()
				if scenario == "audio" {
					PostAudioConsumeQuota(ctx, info, usage, nil)
				} else {
					PostTextConsumeQuota(ctx, info, usage, nil)
				}
				t.Logf("terminal settlement: %s", time.Since(started))
				assert.Equal(t, http.StatusOK, recorder.Code)
				assert.Equal(t, "completed upstream response", recorder.Body.String(), "financial observation failure must not alter the completed response")
				if intentFailure {
					require.NoError(t, db.Callback().Update().Remove(fault))
					var pending model.RequestSettlement
					require.NoError(t, db.First(&pending, "request_id = ?", id).Error)
					assert.Equal(t, "reserved", pending.State)
					require.NoError(t, db.First(&user, user.Id).Error)
					assert.Equal(t, 90, user.Quota)
					assert.Zero(t, user.UsedQuota)
					assert.False(t, info.BillingFundingCommitted)
					t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
					if scenario == "intent_double_failure" {
						require.NoError(t, os.MkdirAll(intentDir, 0700))
						require.NoError(t, model.InitRequestSettlementJournal())
						cursor := model.RequestIntentCursor{}
						for range 16 {
							cursor = model.RecoverRequestSettlementIntents(t.Context(), cursor)
						}
						_ = recoverRequestSettlements(t.Context(), model.RequestSettlementCursor{})
						require.NoError(t, db.First(&pending, "request_id = ?", id).Error)
						assert.Equal(t, "reserved", pending.State, "recovery cannot invent an unpersisted actual charge")
						return
					}
					require.NoError(t, model.InitRequestSettlementJournal())
					cursor := model.RequestIntentCursor{}
					for range 16 {
						cursor = model.RecoverRequestSettlementIntents(t.Context(), cursor)
					}
					_ = recoverRequestSettlements(t.Context(), model.RequestSettlementCursor{})
				}
				if scenario == "cancelled" || scenario == "token_failure" || scenario == "log_failure" {
					failure := types.NewErrorWithStatusCode(context.Canceled, types.ErrorCodeDoRequestFailed, 499)
					RecordRelayErrorLog(ctx, channel.Id, failure, info)
					RecordFinalRelayErrorLog(ctx, failure, info)
				}
				if scenario == "token_failure" {
					var current model.User
					require.NoError(t, db.First(&current, user.Id).Error)
					require.Equal(t, 90, current.Quota, "wallet must roll back with token failure")
					require.Zero(t, current.UsedQuota)
					require.NoError(t, db.Callback().Update().Remove(fault))
				}
				if scenario == "log_failure" {
					require.ErrorContains(t, model.DeliverRequestSettlementLog(t.Context(), id), "log database write failed")
					// The outbox may be executing the callback concurrently. Switch
					// the injected fault off without mutating GORM's callback registry.
					logFailure.Store(false)
				}
				if scenario == "token_failure" || scenario == "log_failure" {
					t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
					_ = recoverRequestSettlements(t.Context(), model.RequestSettlementCursor{})
				}
			}
			if session.durable {
				require.Eventually(t, func() bool {
					var row model.RequestSettlement
					return db.First(&row, "request_id = ?", id).Error == nil && row.State == "settled" && row.LogDelivered
				}, 2*time.Second, 5*time.Millisecond)
				require.NoError(t, model.DeliverRequestSettlementLog(t.Context(), id))
			}
			wantQuota, wantUsed, wantCount, wantLogs := 80, 20, 1, int64(1)
			if scenario == "logging_disabled" {
				wantLogs = 0
				require.NotNil(t, session.terminalIntent.ObservedUsage)
				assert.Equal(t, 10, session.terminalIntent.ObservedUsage.PromptTokens)
				assert.Equal(t, 10, session.terminalIntent.ObservedUsage.CompletionTokens)
			}
			if fundingKind == "subscription" {
				wantQuota = 100
			}
			if fundingKind == "free_allowance" {
				wantQuota = 92
			}
			if scenario == "refund" {
				wantQuota, wantUsed, wantCount, wantLogs = 100, 0, 0, 1
			}
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			assert.Equal(t, wantQuota, user.Quota)
			assert.Equal(t, wantUsed, user.UsedQuota)
			assert.Equal(t, wantCount, user.RequestCount)
			assert.Equal(t, 100-wantUsed, token.RemainQuota)
			assert.Equal(t, wantUsed, token.UsedQuota)
			var logs []model.Log
			require.NoError(t, logDB.Where("request_id = ?", id).Find(&logs).Error)
			assert.Len(t, logs, int(wantLogs))
			if scenario == "refund" && len(logs) == 1 {
				assert.Equal(t, model.LogTypeError, logs[0].Type, "an unbilled failure must retain its error log")
			}
			if fundingKind == "free_allowance" && len(logs) == 1 {
				var metadata map[string]any
				require.NoError(t, common.UnmarshalJsonStr(logs[0].Other, &metadata))
				assert.Equal(t, float64(12), metadata["free_quota"])
				assert.Equal(t, float64(8), metadata["wallet_quota_deducted"])
				admin := metadata["admin_info"].(map[string]any)["cost"].(map[string]any)
				assert.Equal(t, float64(8), admin["revenue_quota"])
			}
		})
	}
}

func runRequestSettlementRecoveryCases(t *testing.T, db *gorm.DB) {
	t.Helper()
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
	t.Setenv("SATELLITE_ROLE", "primary")
	oldRedis, oldExport := common.RedisEnabled, common.DataExportEnabled
	common.RedisEnabled, common.DataExportEnabled = false, false
	t.Cleanup(func() { common.RedisEnabled, common.DataExportEnabled = oldRedis, oldExport })
	require.NoError(t, model.InitRequestSettlementStore())
	for _, scenario := range []string{"continuous_arrivals", "cancellation_keeps_remaining_page"} {
		t.Run(scenario, func(t *testing.T) {
			user := model.User{Username: "cursor-" + scenario, AffCode: scenario[:8], Quota: 1000, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: "cursor-" + scenario, RemainQuota: 1000, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			var ids []string
			seed := func() string {
				t.Helper()
				id := fmt.Sprintf("zz-cursor-%s-%03d", scenario, len(ids)+1)
				_, err := model.ReserveRequestSettlement(t.Context(), model.RequestReservation{RequestID: id, UserID: user.Id, TokenID: token.Id, Funding: "wallet", StartedAt: common.GetTimestamp(), Target: 10, RequireQuota: true})
				require.NoError(t, err)
				require.NoError(t, model.StageRequestSettlement(t.Context(), id, model.RequestSettlementPayload{Version: 1, Actual: 20, CountUsage: true}))
				ids = append(ids, id)
				return id
			}
			first := seed()
			cursor := model.RequestSettlementCursor{}
			if scenario == "continuous_arrivals" {
				const callback = "test:request-cursor-failure"
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
					if tx.Statement.Table == "users" {
						tx.AddError(errors.New("temporary settlement failure"))
					}
				}))
				cursor = recoverRequestSettlements(t.Context(), cursor)
				require.NoError(t, db.Callback().Update().Remove(callback))
				var failed model.RequestSettlement
				require.NoError(t, db.First(&failed, "request_id = ?", first).Error)
				require.Equal(t, "pending", failed.State)
				for range 2 {
					seed()
					cursor = recoverRequestSettlements(t.Context(), cursor)
				}
				require.NoError(t, db.First(&failed, "request_id = ?", first).Error)
				require.Equal(t, "settled", failed.State, "new arrivals must not indefinitely postpone the failed older request")
			} else {
				seed()
				seed()
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				const callback = "test:request-cursor-cancel"
				var canceled atomic.Bool
				require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
					row, ok := tx.Statement.Dest.(*model.RequestSettlement)
					if ok && row.RequestID == first && row.State == "settled" && canceled.CompareAndSwap(false, true) {
						cancel()
					}
				}))
				cursor = recoverRequestSettlements(ctx, cursor)
				require.NoError(t, db.Callback().Query().Remove(callback))
				require.True(t, canceled.Load())
				cursor = recoverRequestSettlements(t.Context(), cursor)
				for _, id := range ids[1:] {
					var row model.RequestSettlement
					require.NoError(t, db.First(&row, "request_id = ?", id).Error)
					require.Equal(t, "settled", row.State, "cancellation must not skip the rest of the selected page")
				}
				cursor = recoverRequestSettlements(t.Context(), cursor)
				cursor = recoverRequestSettlements(t.Context(), cursor)
			}
			for _, id := range ids {
				var row model.RequestSettlement
				require.NoError(t, db.First(&row, "request_id = ?", id).Error)
				require.Equal(t, "settled", row.State)
				require.True(t, row.LogDelivered)
				_, err := model.ApplyRequestSettlement(t.Context(), id)
				require.NoError(t, err)
			}
			_ = recoverRequestSettlements(t.Context(), cursor)
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			assert.Equal(t, 1000-len(ids)*20, user.Quota)
			assert.Equal(t, len(ids)*20, user.UsedQuota)
			assert.Equal(t, len(ids), user.RequestCount)
			assert.Equal(t, user.Quota, token.RemainQuota)
			assert.Equal(t, user.UsedQuota, token.UsedQuota)
		})
	}
}

func runAdmissionCacheFallbackCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	address := os.Getenv("TEST_REQUEST_REDIS_ADDR")
	require.NotEmpty(t, address, "dedicated real Redis is required")
	client := redis.NewClient(&redis.Options{Addr: address, MaxRetries: -1})
	require.NoError(t, client.Ping(t.Context()).Err())
	require.NoError(t, client.FlushDB(t.Context()).Err())
	oldRedis, oldClient, oldBatch := common.RedisEnabled, common.RDB, common.BatchUpdateEnabled
	common.RedisEnabled, common.RDB, common.BatchUpdateEnabled = true, client, false
	oldDaily := dailyQuotaAccounting.Load()
	dailyQuotaAccounting.Store(false)
	oldTrustQuota := operation_setting.GetQuotaSetting().TrustQuotaUSD
	operation_setting.GetQuotaSetting().TrustQuotaUSD = 1 / common.QuotaPerUnit
	t.Cleanup(func() {
		common.RedisEnabled, common.RDB, common.BatchUpdateEnabled = oldRedis, oldClient, oldBatch
		dailyQuotaAccounting.Store(oldDaily)
		operation_setting.GetQuotaSetting().TrustQuotaUSD = oldTrustQuota
		require.NoError(t, client.Close())
	})
	require.NoError(t, db.AutoMigrate(&model.SubscriptionPlan{}, &model.SubscriptionPreConsumeRecord{}, &model.SatelliteAccountingState{}))
	require.NoError(t, logDB.AutoMigrate(&model.SatelliteLogOutbox{}))
	require.NoError(t, model.InitRequestSettlementStore())
	t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", t.TempDir())
	require.NoError(t, model.InitRequestSettlementJournal())
	for _, mode := range []string{"satellite_disabled", "satellite_enabled", "primary_enabled", "primary_compatible"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "admission-fixture")
			t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
			t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "false")
			if mode == "satellite_disabled" {
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
			}
			if mode == "primary_enabled" || mode == "primary_compatible" {
				t.Setenv("SATELLITE_ROLE", "primary")
			}
			if mode == "primary_compatible" {
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
				t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "true")
			}
			for _, kind := range []string{"ordinary", "image", "task"} {
				t.Run(kind, func(t *testing.T) {
					id := "admission-" + common.GetUUID()
					user := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 100, Status: common.UserStatusEnabled, Group: "default"}
					require.NoError(t, db.Create(&user).Error)
					token := model.Token{UserId: user.Id, Key: id, RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
					require.NoError(t, db.Create(&token).Error)
					_, err := model.GetUserCache(user.Id)
					require.NoError(t, err)
					_, err = model.GetTokenByKey(token.Key, true)
					require.NoError(t, err)
					require.NoError(t, client.HSet(t.Context(), fmt.Sprintf("user:%d", user.Id), "Quota", -10).Err())
					require.NoError(t, client.HSet(t.Context(), "token:"+common.GenerateHMAC(token.Key), "RemainQuota", -10).Err())
					checked, err := model.ValidateUserToken(token.Key)
					require.NoError(t, err)
					require.Equal(t, 100, checked.RemainQuota)
					ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
					ctx.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
					ctx.Set("token_quota", checked.RemainQuota)
					info := &relaycommon.RelayInfo{RequestId: id, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, OriginModelName: "fallback-model", RelayFormat: types.RelayFormatOpenAI, StartTime: time.Now(), UserSetting: dto.UserSetting{BillingPreference: "wallet_only"}}
					if kind == "image" {
						info.ImageRequestCount = 1
					}
					if kind == "task" {
						info.TaskRelayInfo = &relaycommon.TaskRelayInfo{}
					}
					session, apiErr := NewBillingSession(ctx, info, 10)
					require.Nil(t, apiErr)
					require.NotNil(t, session)
					require.Equal(t, (mode == "satellite_enabled" || mode == "primary_enabled") && kind == "ordinary", session.durable)
					assert.Equal(t, 10, info.FinalPreConsumedQuota, "SQL authority must not trust cached balances to bypass reservation")
					var stored model.User
					require.NoError(t, db.First(&stored, user.Id).Error)
					assert.Equal(t, 90, stored.Quota)
					session.Refund(ctx)
					session.Refund(ctx)
					require.NoError(t, WaitBillingRefunds(t.Context()))
					if session.durable {
						require.Eventually(t, func() bool {
							var row model.RequestSettlement
							return db.First(&row, "request_id = ?", id).Error == nil && row.LogDelivered
						}, 2*time.Second, 5*time.Millisecond)
					}
					require.NoError(t, db.First(&stored, user.Id).Error)
					assert.Equal(t, 100, stored.Quota)
					var saved model.Token
					require.NoError(t, db.First(&saved, token.Id).Error)
					assert.Equal(t, 100, saved.RemainQuota)
				})
			}
		})
	}
	t.Run("auth_and_cache_boundaries", func(t *testing.T) {
		t.Setenv("SATELLITE_ROLE", "primary")
		t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
		t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "true")
		id := "auth-fallback-" + common.GetUUID()
		user := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 100, Status: common.UserStatusEnabled, Group: "default"}
		require.NoError(t, db.Create(&user).Error)
		token := model.Token{UserId: user.Id, Key: id, RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
		require.NoError(t, db.Create(&token).Error)
		_, err := model.GetUserCache(user.Id)
		require.NoError(t, err)
		_, err = model.GetTokenByKey(token.Key, true)
		require.NoError(t, err)
		var reads atomic.Int64
		const callback = "test:admission-cache-query"
		require.NoError(t, db.Callback().Query().Before("gorm:query").Register(callback, func(tx *gorm.DB) { reads.Add(1) }))
		defer db.Callback().Query().Remove(callback)
		quota, err := model.GetUserQuotaForAdmission(user.Id, 10)
		require.NoError(t, err)
		assert.Equal(t, 100, quota)
		_, err = model.ValidateUserToken(token.Key)
		require.NoError(t, err)
		assert.Zero(t, reads.Load(), "funded caches must keep the SQL-free admission precheck")
		key := "token:" + common.GenerateHMAC(token.Key)
		require.NoError(t, client.HSet(t.Context(), key, "RemainQuota", 0).Err())
		for _, test := range []struct {
			name   string
			values map[string]any
		}{
			{"revoked", map[string]any{"status": common.TokenStatusDisabled}},
			{"expired", map[string]any{"status": common.TokenStatusEnabled, "expired_time": 1}},
			{"owner changed", map[string]any{"expired_time": -1, "user_id": user.Id + 1}},
			{"truly exhausted", map[string]any{"user_id": user.Id, "remain_quota": 0}},
			{"key rotated", map[string]any{"remain_quota": 100, "key": id + "-rotated"}},
		} {
			t.Run(test.name, func(t *testing.T) {
				require.NoError(t, db.Model(&model.Token{}).Where("id = ?", token.Id).Updates(test.values).Error)
				_, err := model.ValidateUserToken(token.Key)
				assert.ErrorIs(t, err, model.ErrTokenInvalid)
			})
		}
		require.NoError(t, client.HSet(t.Context(), fmt.Sprintf("user:%d", user.Id), "Quota", 0).Err())
		require.NoError(t, model.SetUserAuthVersionFence(user.Id, user.AuthVersion+1))
		_, err = model.GetUserQuotaForAdmission(user.Id, 10)
		assert.ErrorIs(t, err, model.ErrUserAuthCachePending, "quota refresh must not bypass a restrictive auth mutation")
		// Use a separate account for the primary cache-first boundary.
		oldUser := model.User{Username: id + "-batch", AffCode: "batch-" + id[len(id)-8:], Quota: 100, Status: common.UserStatusEnabled, Group: "default"}
		require.NoError(t, db.Create(&oldUser).Error)
		_, err = model.GetUserCache(oldUser.Id)
		require.NoError(t, err)
		require.NoError(t, client.HSet(t.Context(), fmt.Sprintf("user:%d", oldUser.Id), "Quota", 0).Err())
		t.Setenv("SATELLITE_ROLE", "primary")
		t.Setenv("REQUEST_QUOTA_SQL_AUTHORITY", "false")
		common.BatchUpdateEnabled = true
		before := reads.Load()
		quota, err = model.GetUserQuotaForAdmission(oldUser.Id, 10)
		require.NoError(t, err)
		assert.Zero(t, quota)
		assert.Equal(t, before, reads.Load(), "primary legacy batch writers retain their unflushed Redis debit")
	})
}

func runRealtimeCumulativeCases(t *testing.T, db, logDB *gorm.DB) {
	t.Helper()
	oldRedis, oldBatch, oldExport, oldLogging := common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled
	oldDaily := dailyQuotaAccounting.Load()
	common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = false, false, false, true
	dailyQuotaAccounting.Store(true)
	t.Cleanup(func() {
		common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = oldRedis, oldBatch, oldExport, oldLogging
		dailyQuotaAccounting.Store(oldDaily)
	})
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
	require.NoError(t, db.AutoMigrate(&model.SubscriptionPlan{}, &model.SubscriptionPreConsumeRecord{}, &model.SatelliteAccountingState{}, &model.UserDailyQuota{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}, &model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.DailyQuotaHistoryState{}))
	require.NoError(t, logDB.AutoMigrate(&model.SatelliteLogOutbox{}))
	require.NoError(t, model.InitRequestSettlementStore())
	// Callback registries belong to the isolated database fixture. Never mutate
	// them while asynchronous log delivery can still be using a processor.
	type financialWriteFault struct {
		active *atomic.Bool
		table  string
	}
	var updateFault, createFault atomic.Pointer[financialWriteFault]
	require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:realtime-cumulative", func(tx *gorm.DB) {
		fault := updateFault.Load()
		if fault != nil && fault.active.Load() && tx.Statement.Table == fault.table {
			tx.AddError(errors.New("injected realtime financial write failure"))
		}
	}))
	require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:realtime-journal-republish", func(tx *gorm.DB) {
		fault := createFault.Load()
		if fault != nil && fault.active.Load() && tx.Statement.Table == fault.table {
			tx.AddError(errors.New("realtime receipt SQL unavailable"))
		}
	}))
	for _, scenario := range []string{"wallet", "subscription", "free_allowance", "token_failure", "funding_failure", "reprice_down", "initial_reserve_excess", "no_initial_session", "fixed_session", "zero_quota", "journal_then_sql_recovery", "admission_guards", "exact_initial_wallet", "exact_initial_subscription", "exact_initial_free", "exact_initial_fixed", "free_model_zero_balance"} {
		t.Run(scenario, func(t *testing.T) {
			intentDir := t.TempDir()
			t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", intentDir)
			require.NoError(t, model.InitRequestSettlementJournal())
			id := "realtime-" + common.GetUUID()
			t.Setenv("SATELLITE_NODE_ID", id)
			user := model.User{Username: id, AffCode: id[len(id)-12:], Quota: 100, Status: common.UserStatusEnabled, DailyQuotaLimit: 100}
			if scenario == "free_model_zero_balance" {
				user.Quota = 0
			}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: id, RemainQuota: 100, ExpiredTime: -1, Status: common.TokenStatusEnabled}
			if scenario == "free_model_zero_balance" {
				token.RemainQuota = 0
				token.UnlimitedQuota = true
			}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: id, Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			pref := "wallet_only"
			var subscription model.UserSubscription
			if scenario == "subscription" || scenario == "free_allowance" || scenario == "exact_initial_subscription" || scenario == "exact_initial_free" {
				free := scenario == "free_allowance" || scenario == "exact_initial_free"
				amount := int64(100)
				if free {
					amount = 15
					if scenario == "exact_initial_free" {
						amount = 100
					}
				} else {
					pref = "subscription_only"
				}
				plan := model.SubscriptionPlan{Title: id, TotalAmount: amount, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "realtime-*"}
				require.NoError(t, db.Create(&plan).Error)
				subscription = model.UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: amount, Status: "active", StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, FreeAllowance: free, ApplicableModels: "realtime-*", AllowWalletOverflow: true}
				require.NoError(t, db.Create(&subscription).Error)
			}
			started := time.Now()
			require.NoError(t, db.Create(&model.DailyQuotaHistoryState{NodeID: model.DailyQuotaNodeID(), ReadyDay: model.DailyQuotaDay(started.Unix()), ProjectionReady: true}).Error)
			ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx.Request = httptest.NewRequest("GET", "/v1/realtime", nil)
			ctx.Set(common.RequestIdKey, id)
			ctx.Set("username", user.Username)
			info := &relaycommon.RelayInfo{RequestId: id, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, OriginModelName: "realtime-fixture", RelayFormat: types.RelayFormatOpenAIRealtime, StartTime: started, ForcePreConsume: true, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id}, UserSetting: dto.UserSetting{BillingPreference: pref}, PriceData: hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}}
			t.Cleanup(func() { ReleaseRealtimeOwner(info) })
			if scenario == "fixed_session" {
				info.PriceData.UsePrice = true
				info.PriceData.ModelPrice = 20 / common.QuotaPerUnit
			}
			if scenario == "exact_initial_fixed" {
				info.PriceData.UsePrice = true
				info.PriceData.ModelPrice = 100 / common.QuotaPerUnit
			}
			if scenario == "zero_quota" {
				info.PriceData.ModelRatio = 0
			}
			if scenario == "free_model_zero_balance" {
				info.PriceData.FreeModel = true
				info.PriceData.ModelRatio = 0
			}
			initial := 10
			if strings.HasPrefix(scenario, "exact_initial_") {
				initial = 100
			}
			if scenario == "initial_reserve_excess" {
				initial = 50
			}
			if scenario != "no_initial_session" && scenario != "free_model_zero_balance" {
				require.Nil(t, PreConsumeBilling(ctx, initial, info))
			}
			if scenario == "free_model_zero_balance" {
				require.Nil(t, PrepareRealtimeBillingSession(ctx, info))
				require.NotNil(t, info.Billing)
				require.NoError(t, CheckRealtimeAdmission(t.Context(), info))
			}
			if subscription.Id > 0 {
				require.NoError(t, db.First(&subscription, subscription.Id).Error)
			}
			if strings.HasPrefix(scenario, "exact_initial_") {
				require.NoError(t, CheckRealtimeAdmission(t.Context(), info), "the first turn may use this session's confirmed reservation")
				full := &dto.RealtimeUsage{TotalTokens: 100, InputTokens: 50, OutputTokens: 50, InputTokenDetails: dto.InputTokenDetails{TextTokens: 50}, OutputTokenDetails: dto.OutputTokenDetails{TextTokens: 50}}
				_, err := PreWssConsumeQuota(ctx, info, full)
				require.NoError(t, err)
				if scenario == "exact_initial_fixed" {
					require.NoError(t, CheckRealtimeAdmission(t.Context(), info), "a paid fixed session has no extra charge for its next turn")
					_, err = PreWssConsumeQuota(ctx, info, full)
					require.NoError(t, err)
				} else {
					require.Error(t, CheckRealtimeAdmission(t.Context(), info), "consumed reservations cannot authorize another turn")
				}
				PostWssConsumeQuota(ctx, info, info.OriginModelName, full, nil)
				PostWssConsumeQuota(ctx, info, info.OriginModelName, full, nil)
				require.NoError(t, db.First(&user, user.Id).Error)
				require.NoError(t, db.First(&token, token.Id).Error)
				wallet := 0
				if subscription.Id > 0 {
					wallet = 100
					require.NoError(t, db.First(&subscription, subscription.Id).Error)
					assert.EqualValues(t, 100, subscription.AmountUsed)
				}
				assert.Equal(t, wallet, user.Quota)
				assert.Equal(t, 100, user.UsedQuota)
				assert.Equal(t, 1, user.RequestCount)
				assert.Zero(t, token.RemainQuota)
				assert.Equal(t, 100, token.UsedQuota)
				var budget model.UserDailyQuota
				require.NoError(t, db.First(&budget, "user_id = ? AND day = ?", user.Id, model.DailyQuotaDay(started.Unix())).Error)
				assert.EqualValues(t, 100, budget.Used)
				assert.Zero(t, budget.Reserved)
				require.Eventually(t, func() bool {
					var delivery model.RequestSettlement
					return db.First(&delivery, "request_id = ?", id).Error == nil && delivery.LogDelivered
				}, 2*time.Second, 5*time.Millisecond)
				var count int64
				require.NoError(t, logDB.Model(&model.Log{}).Where("request_id = ? AND quota = ?", id, 100).Count(&count).Error)
				assert.EqualValues(t, 1, count)
				return
			}
			if scenario == "admission_guards" {
				require.NoError(t, CheckRealtimeAdmission(t.Context(), info))
				require.NoError(t, db.Model(&model.User{}).Where("id = ?", user.Id).Update("status", common.UserStatusDisabled).Error)
				require.Error(t, CheckRealtimeAdmission(t.Context(), info))
				require.NoError(t, db.Model(&model.User{}).Where("id = ?", user.Id).Update("status", common.UserStatusEnabled).Error)
				for _, guard := range []struct {
					column           string
					denied, restored any
				}{
					{"status", common.TokenStatusDisabled, common.TokenStatusEnabled},
					{"expired_time", int64(1), int64(-1)},
					{"user_id", user.Id + 10000, user.Id},
					{"key", id + "-rotated", id},
					{"remain_quota", -10, 90},
				} {
					require.NoError(t, db.Model(&model.Token{}).Where("id = ?", token.Id).Update(guard.column, guard.denied).Error)
					require.Error(t, CheckRealtimeAdmission(t.Context(), info), guard.column)
					require.NoError(t, db.Model(&model.Token{}).Where("id = ?", token.Id).Update(guard.column, guard.restored).Error)
					require.NoError(t, CheckRealtimeAdmission(t.Context(), info), guard.column)
				}
				require.NoError(t, db.First(&user, user.Id).Error)
				assert.Equal(t, 90, user.Quota, "admission checks must not charge")
				assert.Zero(t, user.UsedQuota)
			}
			if scenario == "subscription" || scenario == "free_allowance" {
				require.NoError(t, CheckRealtimeAdmission(t.Context(), info))
				for _, guard := range []struct {
					column           string
					denied, restored int64
				}{
					{"reset_generation", subscription.ResetGeneration + 1, subscription.ResetGeneration},
					{"last_reset_time", subscription.LastResetTime + 1, subscription.LastResetTime},
				} {
					require.NoError(t, db.Model(&model.UserSubscription{}).Where("id = ?", subscription.Id).Update(guard.column, guard.denied).Error)
					require.Error(t, CheckRealtimeAdmission(t.Context(), info), "new turns must not borrow a different subscription period")
					require.NoError(t, db.Model(&model.UserSubscription{}).Where("id = ?", subscription.Id).Update(guard.column, guard.restored).Error)
				}
			}
			var fail atomic.Bool
			fail.Store(scenario == "token_failure" || scenario == "funding_failure")
			table := "tokens"
			if scenario == "funding_failure" {
				table = "users"
			}
			updateFault.Store(&financialWriteFault{active: &fail, table: table})
			defer updateFault.Store(nil)
			usage := &dto.RealtimeUsage{TotalTokens: 20, InputTokens: 10, OutputTokens: 10, InputTokenDetails: dto.InputTokenDetails{TextTokens: 10}, OutputTokenDetails: dto.OutputTokenDetails{TextTokens: 10}}
			if scenario == "journal_then_sql_recovery" {
				var sqlUnavailable atomic.Bool
				sqlUnavailable.Store(true)
				createFault.Store(&financialWriteFault{active: &sqlUnavailable, table: "request_realtime_receipts"})
				defer createFault.Store(nil)
				require.NoError(t, os.Rename(intentDir, intentDir+"-unavailable"))
				t.Cleanup(func() { _ = os.Rename(intentDir+"-unavailable", intentDir) })
				_, err := PreWssConsumeQuota(ctx, info, usage)
				require.Error(t, err)
				require.NoError(t, db.First(&user, user.Id).Error)
				assert.Equal(t, 90, user.Quota, "failed FS and SQL keep only the initial reservation")
				require.NoError(t, os.Rename(intentDir+"-unavailable", intentDir))
				// SQL still cannot own the observation. Finalization must retry
				// publishing that same turn before the expected-sequence terminal.
				PostWssConsumeQuota(ctx, info, info.OriginModelName, usage, nil)
				require.NoError(t, db.First(&user, user.Id).Error)
				assert.Equal(t, 90, user.Quota)
				ReleaseRealtimeOwner(info)
				info.Billing = nil
				sqlUnavailable.Store(false)
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
				require.NoError(t, model.InitRequestSettlementJournal())
				cursor := model.RequestIntentCursor{}
				for range 32 {
					cursor = model.RecoverRequestSettlementIntents(t.Context(), cursor)
					_ = recoverRequestSettlements(t.Context(), model.RequestSettlementCursor{})
				}
				var parent model.RequestSettlement
				require.NoError(t, db.First(&parent, "request_id = ?", id).Error)
				assert.Equal(t, "settled", parent.State)
				assert.True(t, parent.LogDelivered)
				require.NoError(t, db.First(&user, user.Id).Error)
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, 80, user.Quota)
				assert.Equal(t, 20, user.UsedQuota)
				assert.Equal(t, 1, user.RequestCount)
				assert.Equal(t, 80, token.RemainQuota)
				assert.Equal(t, 20, token.UsedQuota)
				var daily model.UserDailyQuota
				require.NoError(t, db.First(&daily, "user_id = ? AND day = ?", user.Id, model.DailyQuotaDay(started.Unix())).Error)
				assert.EqualValues(t, 20, daily.Used)
				assert.Zero(t, daily.Reserved)
				var receipts, logs, outbox int64
				require.NoError(t, db.Model(&model.RequestRealtimeReceipt{}).Where("request_id = ?", id).Count(&receipts).Error)
				require.NoError(t, logDB.Model(&model.Log{}).Where("request_id = ? AND quota = ?", id, 20).Count(&logs).Error)
				var recoveredLog model.Log
				require.NoError(t, logDB.First(&recoveredLog, "request_id = ?", id).Error)
				require.NoError(t, logDB.Model(&model.SatelliteLogOutbox{}).Where("kind = ? AND source_id = ?", "log", fmt.Sprint(recoveredLog.Id)).Count(&outbox).Error)
				assert.EqualValues(t, 1, receipts)
				assert.EqualValues(t, 1, logs)
				assert.EqualValues(t, 1, outbox)
				return
			}
			_, err := PreWssConsumeQuota(ctx, info, usage)
			total := 40
			if fail.Load() {
				require.Error(t, err)
				info.Billing.Refund(ctx)
				require.NoError(t, WaitBillingRefunds(t.Context()))
				require.NoError(t, db.First(&user, user.Id).Error)
				expected := 90
				assert.Equal(t, expected, user.Quota, "known usage cannot be refunded as failed admission")
				fail.Store(false)
				total = 20
			} else {
				require.NoError(t, err)
				_, err = PreWssConsumeQuota(ctx, info, usage)
				require.NoError(t, err)
			}
			if scenario == "reprice_down" {
				info.PriceData.ModelRatio = 0.75
			}
			final := &dto.RealtimeUsage{TotalTokens: total, InputTokens: total / 2, OutputTokens: total / 2, InputTokenDetails: dto.InputTokenDetails{TextTokens: total / 2}, OutputTokenDetails: dto.OutputTokenDetails{TextTokens: total / 2}}
			PostWssConsumeQuota(ctx, info, info.OriginModelName, final, nil)
			PostWssConsumeQuota(ctx, info, info.OriginModelName, final, nil)
			info.Billing.Refund(ctx)
			require.NoError(t, WaitBillingRefunds(t.Context()))
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			charge := total
			if scenario == "reprice_down" {
				charge = 30
			}
			if scenario == "fixed_session" {
				charge = 20
			}
			if scenario == "zero_quota" || scenario == "free_model_zero_balance" {
				charge = 0
			}
			expectedWallet := 100 - charge
			if scenario == "free_model_zero_balance" {
				expectedWallet = 0
			}
			if scenario == "subscription" {
				expectedWallet = 100
			}
			if scenario == "free_allowance" {
				expectedWallet = 100 - (total - 15)
			}
			assert.Equal(t, expectedWallet, user.Quota)
			assert.Equal(t, charge, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
			expectedToken := 100 - charge
			if scenario == "free_model_zero_balance" {
				expectedToken = 0
			}
			assert.Equal(t, expectedToken, token.RemainQuota)
			assert.Equal(t, charge, token.UsedQuota)
			assert.Equal(t, charge, info.MetricsBilledQuota)
			var daily model.UserDailyQuota
			if scenario == "free_model_zero_balance" {
				require.NoError(t, db.Where("user_id = ? AND day = ?", user.Id, model.DailyQuotaDay(started.Unix())).Find(&daily).Error)
			} else {
				require.NoError(t, db.First(&daily, "user_id = ? AND day = ?", user.Id, model.DailyQuotaDay(started.Unix())).Error)
			}
			assert.EqualValues(t, charge, daily.Used)
			assert.Zero(t, daily.Reserved)
			if subscription.Id > 0 {
				require.NoError(t, db.First(&subscription, subscription.Id).Error)
				want := int64(total)
				if scenario == "free_allowance" {
					want = 15
				}
				assert.Equal(t, want, subscription.AmountUsed)
			}
			require.Eventually(t, func() bool {
				var count int64
				var delivery model.RequestSettlement
				if db.First(&delivery, "request_id = ?", id).Error != nil || !delivery.LogDelivered {
					return false
				}
				return logDB.Model(&model.Log{}).Where("request_id = ? AND quota = ?", id, charge).Count(&count).Error == nil && count == 1
			}, 2*time.Second, 5*time.Millisecond)
		})
	}
}
