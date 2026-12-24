package service

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/setting/billing_setting"
	"github.com/shopspring/decimal"
)

// DeepSeekUpstreamTokenUsageVerified checks the original provider payload before
// fallback estimation or protocol conversion can replace its usage fields.
func DeepSeekUpstreamTokenUsageVerified(body []byte) bool {
	raw := ojson.GetBytes(body, "usage")
	if !raw.IsObject() {
		return false
	}
	var u struct {
		Prompt     *int `json:"prompt_tokens"`
		Completion *int `json:"completion_tokens"`
		Total      *int `json:"total_tokens"`
		CacheHit   *int `json:"prompt_cache_hit_tokens"`
		CacheMiss  *int `json:"prompt_cache_miss_tokens"`
		Details    struct {
			Cached *int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	}
	if common.UnmarshalJsonStr(raw.Raw, &u) != nil {
		return false
	}
	cache := u.CacheHit
	if cache == nil {
		cache = u.Details.Cached
	}
	if u.Prompt == nil || u.Completion == nil || cache == nil {
		return false
	}
	for _, value := range []*int{u.Prompt, u.Completion, u.Total, u.CacheHit, u.CacheMiss, u.Details.Cached} {
		if value != nil && (*value < 0 || *value > common.MaxQuota) {
			return false
		}
	}
	if *u.Prompt > common.MaxQuota-*u.Completion || *cache > *u.Prompt {
		return false
	}
	if u.CacheHit != nil && u.Details.Cached != nil && *u.CacheHit != *u.Details.Cached {
		return false
	}
	if u.CacheMiss != nil && *u.CacheMiss != *u.Prompt-*cache {
		return false
	}
	return u.Total == nil || *u.Total == *u.Prompt+*u.Completion
}

// A path lookup can read the first occurrence while a struct decoder keeps
// the last. Reject ambiguous evidence without decoding the output payload.
func deepSeekResponseFields(object ojson.Result, names ...string) map[string]ojson.Result {
	if !object.IsObject() {
		return nil
	}
	fields := make(map[string]ojson.Result, len(names))
	object.ForEach(func(key, value ojson.Result) bool {
		name := strings.ToLower(key.Str)
		if !slices.Contains(names, name) {
			return true
		}
		if name != key.Str || fields[name].Exists() {
			fields = nil
			return false
		}
		fields[name] = value
		return true
	})
	return fields
}

// DeepSeekResponsesUsageVerified compares the original JSON of an already
// decoded HTTP Responses envelope with the result of ApplyResponsesUsage.
// Callers check transport and routing separately. Normalization can fill in
// a missing total or discard negative counts, so check the wire values too.
func DeepSeekResponsesUsageVerified(body []byte, normalized *dto.Usage) bool {
	if normalized == nil || normalized.BillingUsage != nil ||
		(normalized.UsageSemantic != "" && normalized.UsageSemantic != dto.BillingUsageSemanticOpenAI) ||
		(normalized.UsageSource != "" && normalized.UsageSource != "upstream") {
		return false
	}
	fields := deepSeekResponseFields(ojson.GetBytesNoCopy(body, "@this"), "status", "error", "incomplete_details", "usage")
	raw, incomplete := fields["usage"], fields["incomplete_details"]
	if fields["error"].Type != ojson.Null || !raw.IsObject() {
		return false
	}
	switch fields["status"].Str {
	case "completed":
		if incomplete.Type != ojson.Null {
			return false
		}
	case "incomplete":
		if deepSeekResponseFields(incomplete, "reason")["reason"].Str != "max_output_tokens" {
			return false
		}
	default:
		return false
	}

	counts := deepSeekResponseFields(raw, "input_tokens", "output_tokens", "total_tokens", "input_tokens_details",
		"output_tokens_details", "prompt_tokens", "completion_tokens", "prompt_cache_hit_tokens", "prompt_cache_miss_tokens", "prompt_tokens_details")
	cacheDetail := deepSeekResponseFields(counts["input_tokens_details"], "cached_tokens")
	if counts["input_tokens"].Type != ojson.Number || counts["output_tokens"].Type != ojson.Number ||
		counts["total_tokens"].Type != ojson.Number || cacheDetail["cached_tokens"].Type != ojson.Number {
		return false
	}
	var reported dto.Usage
	if common.UnmarshalJsonStr(raw.Raw, &reported) != nil || !observedTokenCountsValid(&reported, dto.BillingUsageSemanticOpenAI) ||
		reported.InputTokensDetails == nil || reported.BillingUsage != nil || reported.UsageSemantic != normalized.UsageSemantic ||
		reported.UsageSource != normalized.UsageSource || reported.ClaudeCacheCreation5mTokens != 0 || reported.ClaudeCacheCreation1hTokens != 0 ||
		reported.InputTokensDetails.CacheCreationTokensTotal() != 0 || reported.PromptTokensDetails.CacheCreationTokensTotal() != 0 {
		return false
	}
	input, output, cache := reported.InputTokens, reported.OutputTokens, reported.InputTokensDetails.CachedTokens
	if reported.TotalTokens != input+output || normalized.TotalTokens != reported.TotalTokens ||
		normalized.PromptTokens != input || normalized.InputTokens != input ||
		normalized.CompletionTokens != output || normalized.OutputTokens != output ||
		normalized.PromptTokensDetails.CachedTokens != cache || normalized.PromptCacheHitTokens != reported.PromptCacheHitTokens ||
		(normalized.InputTokensDetails != nil && normalized.InputTokensDetails.CachedTokens != cache) {
		return false
	}
	if details := reported.OutputTokensDetails; details != nil && details.ReasoningTokens != normalized.CompletionTokenDetails.ReasoningTokens {
		return false
	}
	// Chat aliases cannot substitute for the four Responses counters, and
	// must agree even when one of them is explicitly zero.
	for _, alias := range []struct {
		value ojson.Result
		want  int
	}{
		{counts["prompt_tokens"], input}, {counts["completion_tokens"], output},
		{counts["prompt_cache_hit_tokens"], cache}, {counts["prompt_cache_miss_tokens"], input - cache},
		{counts["prompt_tokens_details"].Get("cached_tokens"), cache},
	} {
		if !alias.value.Exists() {
			continue
		}
		count, err := strconv.Atoi(alias.value.Raw)
		if err != nil || count != alias.want {
			return false
		}
	}
	return true
}

// DeepSeekOfficialLogCost is a background reference calculation for a native
// DeepSeek channel's persisted log. It neither reads current prices/credentials
// nor changes customer charges. Missing evidence is unknown, never zero cost.
func DeepSeekOfficialLogCost(log *model.Log, currency string) (decimal.Decimal, billing_setting.DeepSeekOfficialQuote, error) {
	return deepSeekOfficialLogCost(log, currency, false)
}

// Historical reconciliation is a one-off provisional estimate from quantities
// recorded before upstream verification was introduced. Never use it to settle
// customer charges or to certify a calendar-day reconciliation as complete.
func DeepSeekHistoricalOfficialLogCost(log *model.Log, currency string) (decimal.Decimal, billing_setting.DeepSeekOfficialQuote, error) {
	return deepSeekOfficialLogCost(log, currency, true)
}

func deepSeekOfficialLogCost(log *model.Log, currency string, historical bool) (decimal.Decimal, billing_setting.DeepSeekOfficialQuote, error) {
	var quote billing_setting.DeepSeekOfficialQuote
	if log == nil || (log.Type != model.LogTypeConsume && log.Type != model.LogTypeTestConsume && log.Type != model.LogTypeError) {
		return decimal.Zero, quote, errors.New("DeepSeek official usage requires a consumption record")
	}
	var other struct {
		Cache         *int   `json:"cache_tokens"`
		InputTotal    *int   `json:"input_tokens_total"`
		Semantic      string `json:"usage_semantic"`
		Mapped        bool   `json:"is_model_mapped"`
		UpstreamModel string `json:"upstream_model_name"`
		ResponseModel struct {
			Upstream string `json:"upstream_model"`
		} `json:"response_model"`
		Stream struct {
			Status         string `json:"status"`
			ResponseStatus string `json:"response_status"`
		} `json:"stream_status"`
		Metered          json.RawMessage     `json:"metered_usage"`
		MeteredEstimated bool                `json:"metered_usage_estimated"`
		Audio            bool                `json:"audio"`
		CacheCreation    int                 `json:"cache_creation_tokens"`
		CacheCreation5m  int                 `json:"cache_creation_tokens_5m"`
		CacheCreation1h  int                 `json:"cache_creation_tokens_1h"`
		CacheCreation12h int                 `json:"cache_creation_tokens_12h"`
		CacheWrite       int                 `json:"cache_write_tokens"`
		Tools            []ToolSurchargeItem `json:"tool_surcharges"`
		Path             string              `json:"request_path"`
		Admin            struct {
			Path           string          `json:"usage_billing_path"`
			Verified       bool            `json:"upstream_usage_verified"`
			Local          bool            `json:"local_count_tokens"`
			Unconfirmed    bool            `json:"cost_unconfirmed"`
			Saturation     json.RawMessage `json:"quota_saturation"`
			UpstreamStatus int             `json:"deepseek_upstream_http_status"`
		} `json:"admin_info"`
	}
	if err := common.UnmarshalJsonStr(log.Other, &other); err != nil {
		return decimal.Zero, quote, fmt.Errorf("invalid DeepSeek usage metadata: %w", err)
	}
	if other.Admin.Local || (other.Admin.Unconfirmed && !historical) || len(other.Admin.Saturation) > 0 ||
		other.MeteredEstimated || len(other.Metered) > 0 || other.Audio {
		return decimal.Zero, quote, errors.New("DeepSeek official usage is estimated or has unsupported metering")
	}
	directEndpoint := other.Path == "/v1/tools/search" || other.Path == "/v1/tools/fetch"
	directTool := !log.IsStream && log.PromptTokens == 0 && log.CompletionTokens == 0 &&
		(other.InputTotal == nil || *other.InputTotal == 0) && other.Semantic == "" &&
		!other.Mapped && (other.UpstreamModel == "" || other.UpstreamModel == log.ModelName) &&
		(other.ResponseModel.Upstream == "" || other.ResponseModel.Upstream == log.ModelName) &&
		len(other.Tools) == 0 &&
		((other.Path == "/v1/tools/search" && log.ModelName == constant.DeepSeekSearchModel) ||
			(other.Path == "/v1/tools/fetch" && log.ModelName == constant.DeepSeekFetchModel))
	if log.Type == model.LogTypeError {
		// https://api-docs.deepseek.com/guides/search/ bills direct tools
		// only on a 200 with results/content. Never infer this from a client
		// status, a local timeout or a response interrupted after HTTP 200.
		if directTool && (currency == "CNY" || currency == "USD") &&
			other.Admin.UpstreamStatus >= 400 && other.Admin.UpstreamStatus < 600 &&
			!other.Admin.Unconfirmed && !other.Admin.Verified && (other.Admin.Path == "" || other.Admin.Path == usageBillingPathUpstream) &&
			(other.Cache == nil || *other.Cache == 0) && other.CacheCreation == 0 && other.CacheCreation5m == 0 &&
			other.CacheCreation1h == 0 && other.CacheCreation12h == 0 && other.CacheWrite == 0 &&
			other.Stream.Status == "" && other.Stream.ResponseStatus == "" {
			return decimal.Zero, billing_setting.DeepSeekOfficialQuote{Currency: currency, Version: "deepseek-tool-rejection-v1", Tier: "rejected"}, nil
		}
		// Original HTTP rejection, before status remapping and generation:
		// https://api-docs.deepseek.com/quick_start/error_codes/
		if (currency == "CNY" || currency == "USD") && log.PromptTokens == 0 && log.CompletionTokens == 0 &&
			slices.Contains([]string{"/v1/chat/completions", "/chat/completions", "/beta/chat/completions", "/v1/messages", "/anthropic/v1/messages", "/v1/responses", "/responses"}, other.Path) &&
			slices.Contains([]int{400, 401, 402, 413, 422, 429}, other.Admin.UpstreamStatus) {
			return decimal.Zero, billing_setting.DeepSeekOfficialQuote{Currency: currency, Version: "deepseek-rejection-v1", Tier: "rejected"}, nil
		}
		// Zero error-log counters alone cannot rule out a paid partial response.
		if !historical || (log.PromptTokens == 0 && log.CompletionTokens == 0) {
			return decimal.Zero, quote, errors.New("DeepSeek failed request usage is unconfirmed")
		}
	}
	if !(historical && log.Type == model.LogTypeError) && ((log.IsStream && other.Stream.Status != "ok") || (other.Stream.Status != "" && other.Stream.Status != "ok")) {
		return decimal.Zero, quote, errors.New("DeepSeek upstream completion is unconfirmed")
	}
	// The direct Tools handler writes consumption only for HTTP 200 with
	// non-empty Search results or Fetch content; model-response tools are free.
	directRequest := directTool && log.Type != model.LogTypeError && other.Cache != nil && *other.Cache == 0 &&
		other.Admin.Path == usageBillingPathUpstream && !other.Admin.Unconfirmed &&
		(other.Admin.UpstreamStatus == 0 || other.Admin.UpstreamStatus == 200) &&
		(other.Stream.ResponseStatus == "" || other.Stream.ResponseStatus == "completed")
	if directEndpoint && !directRequest {
		return decimal.Zero, quote, errors.New("DeepSeek direct tool usage is incomplete or inconsistent")
	}
	switch other.Admin.Path {
	case usageBillingPathUpstream:
		if !log.IsStream && !other.Admin.Verified && !historical && !directRequest {
			return decimal.Zero, quote, errors.New("DeepSeek non-stream upstream usage provenance is missing")
		}
	case usageBillingPathOpenAI:
		if other.Semantic == "anthropic" {
			return decimal.Zero, quote, errors.New("DeepSeek usage semantics conflict")
		}
	case usageBillingPathAnthropic:
		if other.Semantic != "anthropic" {
			return decimal.Zero, quote, errors.New("DeepSeek usage semantics conflict")
		}
	default:
		return decimal.Zero, quote, errors.New("DeepSeek upstream usage provenance is missing or estimated")
	}
	if other.Semantic != "" && other.Semantic != "openai" && other.Semantic != "anthropic" {
		return decimal.Zero, quote, errors.New("unsupported DeepSeek usage semantics")
	}
	for _, value := range []int{other.CacheCreation, other.CacheCreation5m, other.CacheCreation1h, other.CacheCreation12h, other.CacheWrite} {
		if value != 0 {
			return decimal.Zero, quote, errors.New("DeepSeek usage contains unsupported cache writes")
		}
	}
	for _, tool := range other.Tools {
		if tool.Count < 0 || (tool.Count > 0 && tool.Name != "deepseek_search" && tool.Name != "deepseek_fetch") {
			return decimal.Zero, quote, errors.New("DeepSeek usage contains an unverified tool charge")
		}
	}
	if other.Cache == nil || *other.Cache < 0 || *other.Cache > common.MaxQuota ||
		log.PromptTokens < 0 || log.PromptTokens > common.MaxQuota ||
		log.CompletionTokens < 0 || log.CompletionTokens > common.MaxQuota {
		return decimal.Zero, quote, errors.New("DeepSeek token or cache quantities are incomplete or invalid")
	}
	input := log.PromptTokens
	anthropic := other.Semantic == "anthropic"
	if anthropic {
		if input > common.MaxQuota-*other.Cache {
			return decimal.Zero, quote, errors.New("DeepSeek input token total exceeds the supported range")
		}
		input += *other.Cache
	} else if *other.Cache > input {
		return decimal.Zero, quote, errors.New("DeepSeek cache tokens exceed input tokens")
	}
	if input > common.MaxQuota-log.CompletionTokens || (other.InputTotal != nil && *other.InputTotal != input) {
		return decimal.Zero, quote, errors.New("DeepSeek input token totals are inconsistent")
	}
	upstream := other.UpstreamModel
	if other.ResponseModel.Upstream != "" {
		if upstream != "" && upstream != other.ResponseModel.Upstream {
			return decimal.Zero, quote, errors.New("DeepSeek upstream model observations conflict")
		}
		upstream = other.ResponseModel.Upstream
	}
	if upstream == "" {
		if other.Mapped {
			return decimal.Zero, quote, errors.New("DeepSeek mapped upstream model is missing")
		}
		upstream = log.ModelName
	}
	var known bool
	quote, known = billing_setting.GetDeepSeekOfficialQuote(upstream, currency, time.Unix(log.CreatedAt, 0))
	if !known || (quote.Tier != "peak" && quote.Tier != "off_peak" && !(directRequest && quote.Tier == "request")) {
		return decimal.Zero, quote, errors.New("DeepSeek official token price is unknown for this model, currency or date")
	}
	usage := &dto.Usage{
		PromptTokens: log.PromptTokens, CompletionTokens: log.CompletionTokens,
		PromptTokensDetails: dto.InputTokenDetails{CachedTokens: *other.Cache},
	}
	params := BuildTieredTokenParams(usage, anthropic, billingexpr.UsedVars(quote.Expression))
	amount, _, err := billingexpr.RunExpr(quote.Expression, params)
	if err != nil || math.IsNaN(amount) || math.IsInf(amount, 0) || amount < 0 {
		return decimal.Zero, quote, errors.New("DeepSeek official price evaluation failed")
	}
	return decimal.NewFromFloat(amount).Div(decimal.NewFromInt(1_000_000)), quote, nil
}
