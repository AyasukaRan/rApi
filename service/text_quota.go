package service

import (
	"math"
	"sort"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
)

// ToolSurchargeItem is one billable tool-call line for consume logs.
type ToolSurchargeItem struct {
	Name  string  `json:"name"`
	Count int     `json:"count"`
	Price float64 `json:"price"`
}

func appendToolSurchargeLogInfo(other *model.LogOther, items []ToolSurchargeItem) {
	if len(items) == 0 {
		return
	}
	other.SetPublic("tool_surcharges", items)
}

type textQuotaSummary struct {
	PromptTokens           int
	CompletionTokens       int
	TotalTokens            int
	CacheTokens            int
	CacheCreationTokens    int
	CacheCreationTokens5m  int
	CacheCreationTokens1h  int
	CacheCreationTokens12h int
	ImageTokens            int
	AudioTokens            int
	AudioCompletionTokens  int
	ModelName              string
	TokenName              string
	UseTimeSeconds         int64
	CompletionRatio        float64
	CacheRatio             float64
	ImageRatio             float64
	ModelRatio             float64
	GroupRatio             float64
	ModelPrice             float64
	CacheCreationRatio     float64
	CacheCreationRatio5m   float64
	CacheCreationRatio1h   float64
	CacheCreationRatio12h  float64
	Quota                  int
	BaseQuota              decimal.Decimal
	IsClaudeUsageSemantic  bool
	UsageSemantic          string
	AudioInputPrice        float64
	ToolSurchargeItems     []ToolSurchargeItem
	ToolCallSurchargeQuota decimal.Decimal
	ToolCallBaseQuota      decimal.Decimal
	FixedPriceBilling      bool
}

// hasBillableUsage reports whether this request should incur any charge.
// Claude reports cache tokens separately from ordinary input and output.
// A request can carry zero ordinary tokens yet still be billable via cache or a tool-call
// surcharge (e.g. /v1/alpha/search returns no usage but bills one web_search
// call), so token count alone is not sufficient to decide.
func (s *textQuotaSummary) hasBillableUsage() bool {
	return s.FixedPriceBilling || s.TotalTokens > 0 ||
		(s.IsClaudeUsageSemantic && (s.CacheTokens > 0 || s.CacheCreationTokens > 0 ||
			s.CacheCreationTokens5m > 0 || s.CacheCreationTokens1h > 0)) ||
		!s.ToolCallSurchargeQuota.IsZero()
}

func cacheWriteTokensTotal(summary textQuotaSummary) int {
	if summary.CacheCreationTokens5m > 0 || summary.CacheCreationTokens1h > 0 {
		splitCacheWriteTokens := summary.CacheCreationTokens5m + summary.CacheCreationTokens1h
		if summary.CacheCreationTokens > splitCacheWriteTokens {
			return summary.CacheCreationTokens
		}
		return splitCacheWriteTokens
	}
	return summary.CacheCreationTokens
}

func isLegacyClaudeDerivedOpenAIUsage(relayInfo *relaycommon.RelayInfo, usage *dto.Usage) bool {
	if relayInfo == nil || usage == nil {
		return false
	}
	if relayInfo.GetFinalRequestRelayFormat() == types.RelayFormatClaude {
		return false
	}
	if usage.UsageSource != "" || usage.UsageSemantic != "" {
		return false
	}
	return usage.ClaudeCacheCreation5mTokens > 0 || usage.ClaudeCacheCreation1hTokens > 0
}

func collectToolSurchargeItem(items []ToolSurchargeItem, name string, count int, modelName string) []ToolSurchargeItem {
	if count <= 0 {
		return items
	}
	price := operation_setting.GetToolPriceForModel(name, modelName)
	if price <= 0 || math.IsNaN(price) || math.IsInf(price, 0) {
		return items
	}
	return append(items, ToolSurchargeItem{
		Name:  name,
		Count: count,
		Price: price,
	})
}

func mergeToolSurchargeItems(items []ToolSurchargeItem) []ToolSurchargeItem {
	if len(items) == 0 {
		return nil
	}
	sort.Slice(items, func(i, j int) bool {
		if items[i].Name == items[j].Name {
			return items[i].Price < items[j].Price
		}
		return items[i].Name < items[j].Name
	})

	merged := items[:0]
	for _, item := range items {
		lastIndex := len(merged) - 1
		if lastIndex >= 0 &&
			merged[lastIndex].Name == item.Name &&
			merged[lastIndex].Price == item.Price {
			if item.Count > math.MaxInt-merged[lastIndex].Count {
				common.SysError(common.LogText("tool surcharge call count overflow for %s", item.Name))
				merged[lastIndex].Count = math.MaxInt
			} else {
				merged[lastIndex].Count += item.Count
			}
			continue
		}
		merged = append(merged, item)
	}
	return merged
}

func calculateTextToolCallSurcharge(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, summary *textQuotaSummary) decimal.Decimal {
	dGroupRatio := decimal.NewFromFloat(summary.GroupRatio)
	dQuotaPerUnit := decimal.NewFromFloat(common.QuotaPerUnit)

	var items []ToolSurchargeItem

	if relayInfo.ResponsesUsageInfo != nil {
		for name, tool := range relayInfo.ResponsesUsageInfo.BuiltInTools {
			if tool == nil {
				continue
			}
			count := tool.CallCount
			if count > relaycommon.MaxBillableToolCallCount {
				logger.LogWarn(ctx, common.LogText("tool surcharge call count clamped: tool=%s count=%d", name, count))
				count = relaycommon.MaxBillableToolCallCount
			}
			items = collectToolSurchargeItem(items, name, count, summary.ModelName)
		}
	}
	if relayInfo.RelayMode != relayconstant.RelayModeResponses &&
		strings.HasSuffix(summary.ModelName, "search-preview") {
		items = collectToolSurchargeItem(items, dto.BuildInToolWebSearchPreview, 1, summary.ModelName)
	}

	summary.ToolSurchargeItems = mergeToolSurchargeItems(items)
	var surcharge decimal.Decimal
	for _, item := range summary.ToolSurchargeItems {
		base := decimal.NewFromFloat(item.Price).
			Mul(decimal.NewFromInt(int64(item.Count))).
			Div(decimal.NewFromInt(1000)).
			Mul(dQuotaPerUnit)
		summary.ToolCallBaseQuota = summary.ToolCallBaseQuota.Add(base)
		surcharge = surcharge.Add(base.Mul(dGroupRatio))
	}

	return surcharge
}

// noteQuotaClamp records the first quota saturation event onto relayInfo so it
// can later be attached to the consume/task log for admin auditing. First
// non-nil clamp wins (a single request may hit multiple conversions).
func noteQuotaClamp(relayInfo *relaycommon.RelayInfo, clamp *common.QuotaClamp) {
	if clamp == nil || relayInfo == nil {
		return
	}
	if relayInfo.QuotaClamp == nil {
		relayInfo.QuotaClamp = clamp
	}
}

func composeTieredTextQuota(relayInfo *relaycommon.RelayInfo, summary textQuotaSummary, tieredQuota int, tieredResult *billingexpr.TieredResult) int {
	if summary.ToolCallSurchargeQuota.IsZero() {
		return tieredQuota
	}

	if tieredResult != nil {
		if snap := relayInfo.TieredBillingSnapshot; snap != nil {
			quota, clamp := common.QuotaFromDecimalChecked(decimal.NewFromFloat(tieredResult.ActualQuotaBeforeGroup).
				Mul(decimal.NewFromFloat(snap.GroupRatio)).
				Add(summary.ToolCallSurchargeQuota))
			noteQuotaClamp(relayInfo, clamp)
			return quota
		}
	}

	// Saturate the final sum, not just the surcharge: tieredQuota can be near
	// MaxQuota and adding the surcharge could push the total past the
	// single-request quota policy bound.
	total, clamp := common.QuotaFromDecimalChecked(
		decimal.NewFromInt(int64(tieredQuota)).Add(summary.ToolCallSurchargeQuota),
	)
	noteQuotaClamp(relayInfo, clamp)
	return total
}

// calculateTextQuotaSummary expects a usage already remapped by
// effectiveBillingUsage; PostTextConsumeQuota performs that remap once and shares
// the result with tiered billing, affinity observation and logging.
func calculateTextQuotaSummary(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, usage *dto.Usage) textQuotaSummary {
	summary := textQuotaSummary{
		ModelName:             relayInfo.GetBillingModelName(),
		TokenName:             ctx.GetString("token_name"),
		UseTimeSeconds:        time.Now().Unix() - relayInfo.StartTime.Unix(),
		CompletionRatio:       relayInfo.PriceData.CompletionRatio,
		CacheRatio:            relayInfo.PriceData.CacheRatio,
		ImageRatio:            relayInfo.PriceData.ImageRatio,
		ModelRatio:            relayInfo.PriceData.ModelRatio,
		GroupRatio:            relayInfo.PriceData.GroupRatioInfo.GroupRatio,
		ModelPrice:            relayInfo.PriceData.ModelPrice,
		CacheCreationRatio:    relayInfo.PriceData.CacheCreationRatio,
		CacheCreationRatio5m:  relayInfo.PriceData.CacheCreation5mRatio,
		CacheCreationRatio1h:  relayInfo.PriceData.CacheCreation1hRatio,
		CacheCreationRatio12h: relayInfo.PriceData.CacheCreation12hRatio,
		UsageSemantic:         usageSemanticFromUsage(relayInfo, usage),
	}
	summary.IsClaudeUsageSemantic = summary.UsageSemantic == "anthropic"

	if usage == nil {
		usage = &dto.Usage{
			PromptTokens:     relayInfo.GetEstimatePromptTokens(),
			CompletionTokens: 0,
			TotalTokens:      relayInfo.GetEstimatePromptTokens(),
		}
	}

	summary.PromptTokens = usage.PromptTokens
	summary.CompletionTokens = usage.CompletionTokens
	summary.TotalTokens = usage.PromptTokens + usage.CompletionTokens
	summary.CacheTokens = usage.PromptTokensDetails.CachedTokens
	summary.CacheCreationTokens = usage.PromptTokensDetails.CacheCreationTokensTotal()
	summary.CacheCreationTokens5m = usage.ClaudeCacheCreation5mTokens
	summary.CacheCreationTokens1h = usage.ClaudeCacheCreation1hTokens
	summary.ImageTokens = usage.PromptTokensDetails.ImageTokens
	summary.AudioTokens = usage.PromptTokensDetails.AudioTokens
	summary.AudioCompletionTokens = usage.CompletionTokenDetails.AudioTokens
	legacyClaudeDerived := isLegacyClaudeDerivedOpenAIUsage(relayInfo, usage)
	if !summary.IsClaudeUsageSemantic && !legacyClaudeDerived {
		summary.CacheCreationTokens12h = usage.PromptTokensDetails.CacheWrite12hTokens()
	}
	isOpenRouterClaudeBilling := relayInfo.ChannelMeta != nil &&
		relayInfo.ChannelType == constant.ChannelTypeOpenRouter &&
		summary.IsClaudeUsageSemantic

	if isOpenRouterClaudeBilling {
		summary.PromptTokens -= summary.CacheTokens
		isUsingCustomSettings := relayInfo.PriceData.UsePrice || relayInfo.PriceData.ChannelPricing || hasCustomModelRatio(summary.ModelName, relayInfo.PriceData.ModelRatio)
		if summary.CacheCreationTokens == 0 && relayInfo.PriceData.CacheCreationRatio != 1 && usage.Cost != 0 && !isUsingCustomSettings {
			maybeCacheCreationTokens := CalcOpenRouterCacheCreateTokens(*usage, relayInfo.PriceData)
			if maybeCacheCreationTokens >= 0 && summary.PromptTokens >= maybeCacheCreationTokens {
				summary.CacheCreationTokens = maybeCacheCreationTokens
			}
		}
		summary.PromptTokens -= summary.CacheCreationTokens
	}

	dPromptTokens := decimal.NewFromInt(int64(summary.PromptTokens))
	dCacheTokens := decimal.NewFromInt(int64(summary.CacheTokens))
	dImageTokens := decimal.NewFromInt(int64(summary.ImageTokens))
	dAudioTokens := decimal.NewFromInt(int64(summary.AudioTokens))
	if relayInfo.PriceData.ChannelPricing && !summary.IsClaudeUsageSemantic {
		audioPriced := relayInfo.PriceData.AudioPricingEnabled || operation_setting.GetGeminiInputAudioPricePerMillionTokens(summary.ModelName) > 0
		imageTokens, audioTokens := separatelyPricedInputModalities(usage, map[string]bool{"cr": true, "cc": true, "img": true, "ai": audioPriced}, 0)
		dImageTokens = decimal.NewFromFloat(imageTokens)
		dAudioTokens = decimal.NewFromFloat(audioTokens)
	}
	dCompletionTokens := decimal.NewFromInt(int64(summary.CompletionTokens))
	dCachedCreationTokens := decimal.NewFromInt(int64(summary.CacheCreationTokens))
	dCompletionRatio := decimal.NewFromFloat(summary.CompletionRatio)
	dCacheRatio := decimal.NewFromFloat(summary.CacheRatio)
	dImageRatio := decimal.NewFromFloat(summary.ImageRatio)
	dModelRatio := decimal.NewFromFloat(summary.ModelRatio)
	dGroupRatio := decimal.NewFromFloat(summary.GroupRatio)
	dModelPrice := decimal.NewFromFloat(summary.ModelPrice)
	dCacheCreationRatio := decimal.NewFromFloat(summary.CacheCreationRatio)
	dCacheCreationRatio5m := decimal.NewFromFloat(summary.CacheCreationRatio5m)
	dCacheCreationRatio1h := decimal.NewFromFloat(summary.CacheCreationRatio1h)
	dCacheCreationRatio12h := decimal.NewFromFloat(summary.CacheCreationRatio12h)
	dQuotaPerUnit := decimal.NewFromFloat(common.QuotaPerUnit)

	ratio := dModelRatio.Mul(dGroupRatio)
	summary.ToolCallSurchargeQuota = calculateTextToolCallSurcharge(ctx, relayInfo, &summary)

	var audioInputQuota decimal.Decimal
	var audioInputBaseQuota decimal.Decimal
	var freeChannelUsage bool
	if !relayInfo.PriceData.UsePrice {
		baseTokens := dPromptTokens

		var cachedTokensWithRatio decimal.Decimal
		if !dCacheTokens.IsZero() {
			if !summary.IsClaudeUsageSemantic && !legacyClaudeDerived {
				baseTokens = baseTokens.Sub(dCacheTokens)
			}
			cachedTokensWithRatio = dCacheTokens.Mul(dCacheRatio)
		}

		var cachedCreationTokensWithRatio decimal.Decimal
		hasSplitCacheCreationTokens := summary.CacheCreationTokens5m > 0 || summary.CacheCreationTokens1h > 0
		if !dCachedCreationTokens.IsZero() || hasSplitCacheCreationTokens {
			if !summary.IsClaudeUsageSemantic && !legacyClaudeDerived {
				baseTokens = baseTokens.Sub(dCachedCreationTokens)
				// The total includes the 12h writes, which have their own ratio.
				dCachedCreationTokens12h := decimal.NewFromInt(int64(summary.CacheCreationTokens12h))
				cachedCreationTokensWithRatio = dCachedCreationTokens.Sub(dCachedCreationTokens12h).Mul(dCacheCreationRatio)
				cachedCreationTokensWithRatio = cachedCreationTokensWithRatio.Add(dCachedCreationTokens12h.Mul(dCacheCreationRatio12h))
			} else {
				remaining := max(summary.CacheCreationTokens-summary.CacheCreationTokens5m-summary.CacheCreationTokens1h, 0)
				cachedCreationTokensWithRatio = decimal.NewFromInt(int64(remaining)).Mul(dCacheCreationRatio)
				cachedCreationTokensWithRatio = cachedCreationTokensWithRatio.Add(decimal.NewFromInt(int64(summary.CacheCreationTokens5m)).Mul(dCacheCreationRatio5m))
				cachedCreationTokensWithRatio = cachedCreationTokensWithRatio.Add(decimal.NewFromInt(int64(summary.CacheCreationTokens1h)).Mul(dCacheCreationRatio1h))
			}
		}

		var imageTokensWithRatio decimal.Decimal
		if !dImageTokens.IsZero() {
			baseTokens = baseTokens.Sub(dImageTokens)
			imageTokensWithRatio = dImageTokens.Mul(dImageRatio)
		}

		var audioTokensWithRatio decimal.Decimal
		if relayInfo.PriceData.AudioPricingEnabled {
			// Channel audio overrides also apply to text/Responses requests.
			// Keep cache and image accounting in this same calculation instead
			// of switching to the audio-only calculator and losing those lanes.
			baseTokens = baseTokens.Sub(dAudioTokens)
			audioRatio := decimal.NewFromFloat(relayInfo.PriceData.AudioRatio)
			audioTokensWithRatio = dAudioTokens.Mul(audioRatio)
			audioOutput := decimal.NewFromInt(int64(summary.AudioCompletionTokens))
			dCompletionTokens = decimal.Max(decimal.Zero, dCompletionTokens.Sub(audioOutput))
			audioTokensWithRatio = audioTokensWithRatio.Add(audioOutput.Mul(audioRatio).Mul(decimal.NewFromFloat(relayInfo.PriceData.AudioCompletionRatio)))
		} else if !dAudioTokens.IsZero() {
			summary.AudioInputPrice = operation_setting.GetGeminiInputAudioPricePerMillionTokens(summary.ModelName)
			if summary.AudioInputPrice > 0 {
				baseTokens = baseTokens.Sub(dAudioTokens)
				audioInputBaseQuota = decimal.NewFromFloat(summary.AudioInputPrice).
					Div(decimal.NewFromInt(1000000)).Mul(dAudioTokens).Mul(dQuotaPerUnit)
				audioInputQuota = audioInputBaseQuota.Mul(dGroupRatio)
			}
		}

		// OpenAI cache-write usage reports unadjusted prefix counts, so
		// cached_tokens + cache_write_tokens can exceed prompt_tokens and the
		// remainder can go negative. Clamp at zero so overlap never turns into
		// a negative base charge.
		if baseTokens.IsNegative() {
			baseTokens = decimal.Zero
		}

		promptQuota := baseTokens.Add(cachedTokensWithRatio).Add(imageTokensWithRatio).Add(cachedCreationTokensWithRatio).Add(audioTokensWithRatio)
		completionQuota := dCompletionTokens.Mul(dCompletionRatio)
		summary.BaseQuota = relayInfo.PriceData.ApplyOtherRatiosToDecimal(promptQuota.Add(completionQuota).Mul(dModelRatio).Add(audioInputBaseQuota)).Add(summary.ToolCallBaseQuota)
		quotaCalculateDecimal := promptQuota.Add(completionQuota).Mul(ratio)
		quotaCalculateDecimal = quotaCalculateDecimal.Add(audioInputQuota)
		quotaCalculateDecimal = relayInfo.PriceData.ApplyOtherRatiosToDecimal(quotaCalculateDecimal)
		quotaCalculateDecimal = quotaCalculateDecimal.Add(summary.ToolCallSurchargeQuota)
		freeChannelUsage = relayInfo.PriceData.ChannelPricing && quotaCalculateDecimal.IsZero()

		if !ratio.IsZero() && quotaCalculateDecimal.LessThanOrEqual(decimal.Zero) && !freeChannelUsage {
			quotaCalculateDecimal = decimal.NewFromInt(1)
		}
		quota, clamp := common.QuotaFromDecimalChecked(quotaCalculateDecimal)
		summary.Quota = quota
		noteQuotaClamp(relayInfo, clamp)
	} else {
		summary.BaseQuota = relayInfo.PriceData.ApplyOtherRatiosToDecimal(dModelPrice.Mul(dQuotaPerUnit).Add(audioInputBaseQuota)).Add(summary.ToolCallBaseQuota)
		quotaCalculateDecimal := dModelPrice.Mul(dQuotaPerUnit).Mul(dGroupRatio)
		quotaCalculateDecimal = quotaCalculateDecimal.Add(audioInputQuota)
		quotaCalculateDecimal = relayInfo.PriceData.ApplyOtherRatiosToDecimal(quotaCalculateDecimal)
		quotaCalculateDecimal = quotaCalculateDecimal.Add(summary.ToolCallSurchargeQuota)
		quota, clamp := common.QuotaFromDecimalChecked(quotaCalculateDecimal)
		summary.Quota = quota
		noteQuotaClamp(relayInfo, clamp)
	}

	if !summary.hasBillableUsage() {
		summary.Quota = 0
		if summary.ToolCallBaseQuota.IsZero() {
			summary.BaseQuota = decimal.Zero
		}
	} else if !ratio.IsZero() && summary.Quota == 0 && !freeChannelUsage {
		summary.Quota = 1
	}

	return summary
}

func usageSemanticFromUsage(relayInfo *relaycommon.RelayInfo, usage *dto.Usage) string {
	if usage != nil && usage.UsageSemantic != "" {
		return usage.UsageSemantic
	}
	if relayInfo != nil && relayInfo.GetFinalRequestRelayFormat() == types.RelayFormatClaude {
		return "anthropic"
	}
	return "openai"
}

// verifiedObservedTokenUsage identifies explicit provider-owned token facts
// for the immutable V2 marker. Locally estimated charges retain V1 provenance;
// both versions settle through their existing ordinary durable parent.
func verifiedObservedTokenUsage(ctx *gin.Context, info *relaycommon.RelayInfo, usage *dto.Usage) bool {
	if info == nil || usage == nil || usage.BillingUsage == nil || !usage.BillingUsage.IsLocallyConstructed() || usage.BillingUsage.Estimated || info.IsChannelTest || info.IsPlayground || info.TaskRelayInfo != nil || info.ImageRequestCount > 0 || info.ClientWs != nil || info.RelayFormat == types.RelayFormatOpenAIRealtime {
		return false
	}
	session, ok := info.Billing.(*BillingSession)
	if !ok || !session.durable || session.realtimeDurable || common.GetContextKeyBool(ctx, constant.ContextKeyLocalCountTokens) || ctx.GetBool(keyRoutingEstimatedTokensContext) {
		return false
	}
	if info.UsePrice || info.PriceData.UsePrice || info.BillingImageCount != nil || info.BillingMeteredUsage != nil {
		return false
	}
	if input := info.BillingRequestInput; input != nil && (input.ImageCount != nil || input.MeteredUsage != nil || len(input.Usage) > 0) {
		return false
	}
	if snap := info.TieredBillingSnapshot; snap != nil && (snap.EstimatedImageCount != nil || snap.EstimatedMeteredUsage != nil) {
		return false
	}
	bill := usage.BillingUsage
	if info.ChannelMeta != nil && info.ChannelType == constant.ChannelTypeOpenRouter && bill.Semantic == dto.BillingUsageSemanticAnthropic {
		return false
	}
	var counts []int
	switch bill.Source {
	case dto.BillingUsageSourceOAIChat, dto.BillingUsageSourceOAIResponses:
		if bill.Semantic != dto.BillingUsageSemanticOpenAI || bill.OpenAIUsage == nil || bill.ClaudeUsage != nil || bill.GeminiUsageMetadata != nil || !observedTokenCountsValid(bill.OpenAIUsage, dto.BillingUsageSemanticOpenAI) {
			return false
		}
	case dto.BillingUsageSourceClaudeMessages:
		if bill.Semantic != dto.BillingUsageSemanticAnthropic || bill.ClaudeUsage == nil || bill.OpenAIUsage != nil || bill.GeminiUsageMetadata != nil {
			return false
		}
		raw := bill.ClaudeUsage
		counts = []int{raw.InputTokens, raw.OutputTokens, raw.CacheCreationInputTokens, raw.CacheReadInputTokens, raw.ClaudeCacheCreation5mTokens, raw.ClaudeCacheCreation1hTokens}
		cache5m, cache1h := raw.ClaudeCacheCreation5mTokens, raw.ClaudeCacheCreation1hTokens
		if raw.CacheCreation != nil {
			counts = append(counts, raw.CacheCreation.Ephemeral5mInputTokens, raw.CacheCreation.Ephemeral1hInputTokens)
			cache5m, cache1h = raw.CacheCreation.Ephemeral5mInputTokens, raw.CacheCreation.Ephemeral1hInputTokens
		}
		if cache5m >= 0 && cache1h >= 0 && (cache5m > raw.CacheCreationInputTokens || cache1h > raw.CacheCreationInputTokens-cache5m) {
			return false
		}
		if raw.OutputTokensDetails != nil {
			counts = append(counts, raw.OutputTokensDetails.ThinkingTokens)
			if raw.OutputTokensDetails.ThinkingTokens > raw.OutputTokens {
				return false
			}
		}
	case dto.BillingUsageSourceGeminiChat:
		if bill.Semantic != dto.BillingUsageSemanticGemini || bill.GeminiUsageMetadata == nil || bill.OpenAIUsage != nil || bill.ClaudeUsage != nil {
			return false
		}
		raw := bill.GeminiUsageMetadata
		counts = []int{raw.PromptTokenCount, raw.ToolUsePromptTokenCount, raw.CandidatesTokenCount, raw.TotalTokenCount, raw.ThoughtsTokenCount, raw.CachedContentTokenCount}
		for _, details := range [][]dto.GeminiPromptTokensDetails{raw.PromptTokensDetails, raw.ToolUsePromptTokensDetails, raw.CandidatesTokensDetails} {
			for _, detail := range details {
				if detail.TokenCount < 0 || detail.TokenCount > common.MaxQuota {
					return false
				}
			}
		}
	default:
		return false
	}
	for _, count := range counts {
		if count < 0 || count > common.MaxQuota {
			return false
		}
	}
	canonical, ok := bill.CanonicalUsage()
	return ok && observedTokenCountsValid(canonical, bill.Semantic)
}

// Both raw OpenAI counts and the canonical result must be bounded before
// observed settlement can bypass a second allowance admission check.
func observedTokenCountsValid(usage *dto.Usage, semantic string) bool {
	if usage == nil {
		return false
	}
	counts := []int{usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens, usage.PromptCacheHitTokens, usage.InputTokens, usage.OutputTokens, usage.ClaudeCacheCreation5mTokens, usage.ClaudeCacheCreation1hTokens}
	for _, details := range []*dto.InputTokenDetails{&usage.PromptTokensDetails, usage.InputTokensDetails} {
		if details == nil {
			continue
		}
		counts = append(counts, details.CachedTokens, details.CachedCreationTokens, details.CacheWriteTokens, details.TextTokens, details.AudioTokens, details.ImageTokens, details.CacheCreationInputTokens)
		if split := details.CacheWriteTokensDetails; split != nil {
			counts = append(counts, split.TTL30mTokens, split.TTL12hTokens)
		}
		if cached := details.CachedTokensDetails; cached != nil {
			for _, count := range []*int{cached.TextTokens, cached.ImageTokens, cached.AudioTokens} {
				if count != nil {
					counts = append(counts, *count)
				}
			}
		}
	}
	for _, details := range []*dto.OutputTokenDetails{&usage.CompletionTokenDetails, usage.OutputTokensDetails} {
		if details == nil {
			continue
		}
		counts = append(counts, details.TextTokens, details.AudioTokens, details.ImageTokens, details.ReasoningTokens)
		if details.SafetyTokens != nil {
			counts = append(counts, *details.SafetyTokens)
		}
	}
	for _, count := range counts {
		if count < 0 || count > common.MaxQuota {
			return false
		}
	}
	prompt, completion := usage.PromptTokens, usage.CompletionTokens
	inclusive := semantic != dto.BillingUsageSemanticAnthropic
	if inclusive {
		if prompt != 0 && usage.InputTokens != 0 && prompt != usage.InputTokens {
			return false
		}
		if prompt == 0 {
			prompt = usage.InputTokens
		}
	}
	if completion != 0 && usage.OutputTokens != 0 && completion != usage.OutputTokens {
		return false
	}
	if completion == 0 {
		completion = usage.OutputTokens
	}
	if prompt > common.MaxQuota-completion || usage.TotalTokens != 0 && usage.TotalTokens != prompt+completion {
		return false
	}
	if inclusive && usage.PromptCacheHitTokens > prompt {
		return false
	}
	for _, details := range []*dto.InputTokenDetails{&usage.PromptTokensDetails, usage.InputTokensDetails} {
		if details == nil {
			continue
		}
		cache := max(details.CachedTokens, usage.PromptCacheHitTokens)
		write := details.CacheCreationTokensTotal()
		if inclusive && (cache > prompt || write > prompt || int64(details.TextTokens)+int64(details.AudioTokens)+int64(details.ImageTokens) > int64(prompt)) {
			return false
		}
		if split := details.CacheWriteTokensDetails; split != nil && int64(split.TTL30mTokens)+int64(split.TTL12hTokens) > int64(write) {
			return false
		}
		if cached := details.CachedTokensDetails; cached != nil {
			var known int64
			for _, count := range []*int{cached.TextTokens, cached.ImageTokens, cached.AudioTokens} {
				if count != nil {
					known += int64(*count)
				}
			}
			if known > int64(cache) {
				return false
			}
		}
	}
	for _, details := range []*dto.OutputTokenDetails{&usage.CompletionTokenDetails, usage.OutputTokensDetails} {
		if details == nil {
			continue
		}
		if details.ReasoningTokens > completion || int64(details.TextTokens)+int64(details.AudioTokens)+int64(details.ImageTokens) > int64(completion) || details.SafetyTokens != nil && *details.SafetyTokens > completion {
			return false
		}
	}
	return true
}

func PostTextConsumeQuota(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, usage *dto.Usage, extraContent []*common.Message, measuredUsage ...*dto.Usage) {
	originUsage := usage
	actualObserved := len(measuredUsage) == 0 && verifiedObservedTokenUsage(ctx, relayInfo, originUsage)
	billingUsage := effectiveBillingUsage(usage)
	if usage == nil {
		extraContent = append(extraContent, common.NewMessage("Upstream returned no usage"))
	}
	if originUsage != nil {
		ObserveChannelAffinityUsageCacheByRelayFormat(ctx, billingUsage, relayInfo.GetFinalRequestRelayFormat())
	}

	adminRejectReason := common.GetContextKeyString(ctx, constant.ContextKeyAdminRejectReason)
	summary := calculateTextQuotaSummary(ctx, relayInfo, billingUsage)

	var tieredResult *billingexpr.TieredResult
	var tieredTokens billingexpr.TokenParams
	tieredBillingApplied := false
	snap := relayInfo.TieredBillingSnapshot
	// Providers normally estimate missing usage before settlement. Preserve the
	// same prompt estimate when a fixed-price expression reaches us without it;
	// its conditions must still run and may select a token-priced fallback.
	if billingUsage == nil && snap != nil && billingexpr.UsesFixedPricingByHash(snap.ExprString, snap.ExprHash) {
		billingUsage = &dto.Usage{PromptTokens: summary.PromptTokens, CompletionTokens: summary.CompletionTokens, TotalTokens: summary.TotalTokens}
	}
	if billingUsage != nil {
		var tieredUsedVars map[string]bool
		if snap := relayInfo.TieredBillingSnapshot; snap != nil {
			tieredUsedVars = billingexpr.UsedVarsByHash(snap.ExprString, snap.ExprHash)
		}
		tieredTokens = BuildTieredTokenParams(billingUsage, summary.IsClaudeUsageSemantic, tieredUsedVars)
		tieredOk, tieredQuota, tieredRes := TryTieredSettle(relayInfo, tieredTokens)
		if tieredOk {
			tieredBillingApplied = true
			tieredResult = tieredRes
			summary.Quota = composeTieredTextQuota(relayInfo, summary, tieredQuota, tieredRes)
			summary.FixedPriceBilling = isFixedPriceSettlement(relayInfo, tieredRes) ||
				tieredRes != nil && tieredRes.MeteredUsage != nil ||
				tieredRes == nil && snap.EstimatedMeteredUsage != nil
			if summary.FixedPriceBilling {
				summary.AudioInputPrice = 0
			}
		}
	}

	for _, item := range summary.ToolSurchargeItems {
		q := decimal.NewFromFloat(item.Price).
			Mul(decimal.NewFromInt(int64(item.Count))).
			Div(decimal.NewFromInt(1000)).
			Mul(decimal.NewFromFloat(summary.GroupRatio)).
			Mul(decimal.NewFromFloat(common.QuotaPerUnit))
		extraContent = append(extraContent, common.NewMessage("{{name}} called {{count}} times, cost {{quota}}", map[string]any{
			"name":  item.Name,
			"count": item.Count,
			"quota": logger.FormatQuota(common.QuotaFromDecimal(q)),
		}))
	}
	if summary.AudioInputPrice > 0 && summary.AudioTokens > 0 {
		q := decimal.NewFromFloat(summary.AudioInputPrice).Div(decimal.NewFromInt(1000000)).Mul(decimal.NewFromInt(int64(summary.AudioTokens))).Mul(decimal.NewFromFloat(summary.GroupRatio)).Mul(decimal.NewFromFloat(common.QuotaPerUnit))
		extraContent = append(extraContent, common.NewMessage("Audio input cost {{quota}}", map[string]any{"quota": logger.FormatQuota(common.QuotaFromDecimal(q))}))
	}

	session, _ := relayInfo.Billing.(*BillingSession)
	if session == nil && relayInfo.Billing == nil && ordinaryRequestSettlementEnabled(relayInfo) {
		// A free channel has no admission reservation. Its zero baseline is
		// still explicit before the terminal usage/log intent is committed.
		session = &BillingSession{relayInfo: relayInfo, funding: &WalletFunding{userId: relayInfo.UserId}, durable: true, reservationModelName: relayInfo.GetBillingModelName()}
		if err := session.reserveDurableRequest(0, false); err != nil {
			logger.LogError(ctx, "request reservation could not be persisted: "+err.Error())
		}
		relayInfo.Billing = session
	}
	durable := session != nil && session.durable
	if !summary.hasBillableUsage() {
		extraContent = append(extraContent, common.NewMessage("Upstream returned no usage, so nothing was charged (possibly an upstream timeout)"))
		logger.LogError(ctx, common.LogText("total tokens is 0, cannot consume quota, userId %d, channelId %d, tokenId %d, model %s， pre-consumed quota %d", relayInfo.UserId, relayInfo.ChannelId, relayInfo.TokenId, summary.ModelName, relayInfo.FinalPreConsumedQuota))
	} else if !durable {
		model.UpdateUserUsedQuotaAndRequestCount(relayInfo.UserId, summary.Quota)
		model.UpdateChannelUsedQuota(relayInfo.ChannelId, summary.Quota)
	}

	var settleErr error
	if !durable {
		settleErr = SettleBilling(ctx, relayInfo, summary.Quota)
		if settleErr != nil {
			logger.LogError(ctx, common.LogText("error settling billing: %s", settleErr.Error()))
		}
	}

	logModel := summary.ModelName
	if strings.HasPrefix(logModel, "gpt-4-gizmo") {
		logModel = "gpt-4-gizmo-*"
		extraContent = append(extraContent, common.NewMessage("Model {{model}}", map[string]any{"model": summary.ModelName}))
	}
	if strings.HasPrefix(logModel, "gpt-4o-gizmo") {
		logModel = "gpt-4o-gizmo-*"
		extraContent = append(extraContent, common.NewMessage("Model {{model}}", map[string]any{"model": summary.ModelName}))
	}

	var other *model.LogOther
	if summary.IsClaudeUsageSemantic {
		other = GenerateClaudeOtherInfo(ctx, relayInfo,
			summary.ModelRatio, summary.GroupRatio, summary.CompletionRatio,
			summary.CacheTokens, summary.CacheRatio,
			summary.CacheCreationTokens, summary.CacheCreationRatio,
			summary.CacheCreationTokens5m, summary.CacheCreationRatio5m,
			summary.CacheCreationTokens1h, summary.CacheCreationRatio1h,
			summary.ModelPrice, relayInfo.PriceData.GroupRatioInfo.GroupSpecialRatio)
		other.SetPublic("usage_semantic", "anthropic")
	} else {
		other = GenerateTextOtherInfo(ctx, relayInfo, summary.ModelRatio, summary.GroupRatio, summary.CompletionRatio, summary.CacheTokens, summary.CacheRatio, summary.ModelPrice, relayInfo.PriceData.GroupRatioInfo.GroupSpecialRatio)
	}
	appendTextReasoningTokens(other, billingUsage, summary.CompletionTokens)
	appendUsageBillingPathForLog(other, common.GetContextKeyBool(ctx, constant.ContextKeyLocalCountTokens), originUsage)
	if adminRejectReason != "" {
		other.SetAdmin("reject_reason", adminRejectReason)
	}
	if summary.ImageTokens != 0 {
		other.SetPublic("image", true)
		other.SetPublic("image_ratio", summary.ImageRatio)
		other.SetPublic("image_output", summary.ImageTokens)
	}
	appendToolSurchargeLogInfo(other, summary.ToolSurchargeItems)
	if relayInfo.PriceData.ChannelPricing && billingUsage != nil && billingUsage.PromptTokensDetails.CachedTokensDetails != nil {
		other.SetPublic("cached_tokens_details", billingUsage.PromptTokensDetails.CachedTokensDetails)
	}
	if summary.AudioInputPrice > 0 && summary.AudioTokens > 0 {
		other.SetPublic("audio_input_seperate_price", true)
		other.SetPublic("audio_input_token_count", summary.AudioTokens)
		other.SetPublic("audio_input_price", summary.AudioInputPrice)
	}
	if relayInfo.PriceData.AudioPricingEnabled && (summary.AudioTokens > 0 || summary.AudioCompletionTokens > 0) {
		other.SetPublic("audio", true)
		other.SetPublic("audio_ratio", relayInfo.PriceData.AudioRatio)
		other.SetPublic("audio_completion_ratio", relayInfo.PriceData.AudioCompletionRatio)
		other.SetPublic("audio_input", summary.AudioTokens)
		other.SetPublic("audio_output", summary.AudioCompletionTokens)
		other.SetPublic("text_input", common.Max(0, summary.PromptTokens-summary.AudioTokens))
		other.SetPublic("text_output", common.Max(0, summary.CompletionTokens-summary.AudioCompletionTokens))
	}
	if summary.CacheCreationTokens > 0 {
		other.SetPublic("cache_creation_tokens", summary.CacheCreationTokens)
		other.SetPublic("cache_creation_ratio", summary.CacheCreationRatio)
	}
	if summary.CacheCreationTokens5m > 0 {
		other.SetPublic("cache_creation_tokens_5m", summary.CacheCreationTokens5m)
		other.SetPublic("cache_creation_ratio_5m", summary.CacheCreationRatio5m)
	}
	if summary.CacheCreationTokens1h > 0 {
		other.SetPublic("cache_creation_tokens_1h", summary.CacheCreationTokens1h)
		other.SetPublic("cache_creation_ratio_1h", summary.CacheCreationRatio1h)
	}
	if summary.CacheCreationTokens12h > 0 {
		other.SetPublic("cache_creation_tokens_12h", summary.CacheCreationTokens12h)
		other.SetPublic("cache_creation_ratio_12h", summary.CacheCreationRatio12h)
	}
	cacheWriteTokens := cacheWriteTokensTotal(summary)
	if cacheWriteTokens > 0 {
		// cache_write_tokens: normalized cache creation total for UI display.
		// If split 5m/1h values are present, this is their sum; otherwise it falls back
		// to cache_creation_tokens.
		other.SetPublic("cache_write_tokens", cacheWriteTokens)
	}
	if relayInfo.GetFinalRequestRelayFormat() != types.RelayFormatClaude && billingUsage != nil && billingUsage.UsageSource != "" && billingUsage.InputTokens > 0 {
		// input_tokens_total: explicit normalized total input used by the usage log UI.
		// Only write this field when upstream/current conversion has already provided a
		// reliable total input value and tagged the usage source. Do not infer it from
		// prompt/cache fields here, otherwise old upstream payloads may be double-counted.
		other.SetPublic("input_tokens_total", billingUsage.InputTokens)
	}
	if tieredBillingApplied {
		InjectTieredBillingInfo(other, relayInfo, tieredResult)
	}
	if basis := ctx.GetString("deepseek_tts_usage_basis"); basis != "" {
		other.SetPublic("metered_usage_basis", basis)
	}
	if basis := ctx.GetString("deepseek_file_usage_basis"); basis != "" {
		other.SetPublic("metered_usage_basis", basis)
	}
	if engine := ctx.GetString("deepseek_file_pagination_engine"); engine != "" {
		other.SetPublic("metered_usage_engine", engine)
	}
	if ctx.GetBool("deepseek_tts_cost_unconfirmed") || ctx.GetBool("deepseek_file_cost_unconfirmed") {
		other.SetAdmin("cost_unconfirmed", true)
		relayInfo.UpstreamCostRatio = nil
	}
	// Cost is explicitly an estimate, using the same usage basis as the charge
	// even when a disconnected stream required local token estimation.
	if settleErr == nil && (originUsage != nil || relayInfo.BillingMeteredUsage != nil) {
		if snap == nil {
			appendUpstreamCostInfo(relayInfo, other, summary.BaseQuota.InexactFloat64(), summary.Quota)
		} else if tieredResult != nil {
			base := tieredResult.ActualQuotaBeforeGroup + summary.ToolCallBaseQuota.InexactFloat64()
			appendUpstreamCostInfo(relayInfo, other, base, summary.Quota)
		}
	}
	var routingBaseQuota *float64
	if snap == nil {
		base := summary.BaseQuota.InexactFloat64()
		routingBaseQuota = &base
	} else if tieredResult != nil {
		base := tieredResult.ActualQuotaBeforeGroup + summary.ToolCallBaseQuota.InexactFloat64()
		routingBaseQuota = &base
	}
	// Some image handlers preserve a synthetic token for legacy charging. Key
	// routing receives the upstream quantities before that billing adjustment.
	routingUsage := originUsage
	if len(measuredUsage) > 0 {
		routingUsage = measuredUsage[0]
	}
	observeKeyRoutingUsage(ctx, relayInfo, routingUsage, routingBaseQuota)
	if !common.GetContextKeyBool(ctx, constant.ContextKeyLocalCountTokens) && !ctx.GetBool(keyRoutingEstimatedTokensContext) {
		performanceUsage := billingUsage
		if routingUsage == nil || len(measuredUsage) > 0 {
			performanceUsage = effectiveBillingUsage(routingUsage)
		}
		exclusiveInput := usageSemanticFromUsage(relayInfo, performanceUsage) == "anthropic" || isLegacyClaudeDerivedOpenAIUsage(relayInfo, performanceUsage)
		if performanceUsage != nil && performanceUsage.UsageSemantic == "" && relayInfo.ChannelMeta != nil && relayInfo.ChannelType == constant.ChannelTypeOpenRouter {
			// Legacy OpenRouter prompt_tokens includes cache even on the Claude route.
			exclusiveInput = false
		}
		perfmetrics.RecordRequestUsage(relayInfo, performanceUsage, exclusiveInput)
	}

	attachQuotaSaturation(ctx, relayInfo, other)

	logParams := model.RecordConsumeLogParams{
		ChannelId:        relayInfo.ChannelId,
		PromptTokens:     summary.PromptTokens,
		CompletionTokens: summary.CompletionTokens,
		ModelName:        logModel,
		TokenName:        summary.TokenName,
		Quota:            summary.Quota,
		Content:          extraContent,
		TokenId:          relayInfo.TokenId,
		UseTimeSeconds:   int(summary.UseTimeSeconds),
		IsStream:         relayInfo.IsStream,
		Group:            relayInfo.UsingGroup,
		Other:            other,
	}
	if durable {
		actualObserved = actualObserved && logParams.PromptTokens >= 0 && logParams.PromptTokens <= common.MaxQuota && logParams.CompletionTokens >= 0 && logParams.CompletionTokens <= common.MaxQuota && len(summary.ToolSurchargeItems) == 0 && !summary.FixedPriceBilling &&
			(snap == nil || snap.BillingMode != "tiered_expr" || tieredBillingApplied && tieredResult != nil && tieredResult.BillingUnit == billingexpr.BillingUnitToken && tieredResult.ImageCount == nil && tieredResult.MeteredUsage == nil)
		if err := session.settleConsumption(ctx, logParams, summary.hasBillableUsage(), actualObserved); err != nil {
			logger.LogError(ctx, "request financial settlement remains pending: "+err.Error())
		}
	} else {
		if res := relayInfo.KeyUsageReservation; res != nil && res.OfficialSpend {
			// Legacy logging can attach the request body. Value the small usage
			// metadata before that happens, after customer settlement above.
			observeDeepSeekSpend(ctx, relayInfo, &model.Log{
				Type: model.LogTypeConsume, CreatedAt: common.GetTimestamp(), ModelName: logParams.ModelName,
				PromptTokens: logParams.PromptTokens, CompletionTokens: logParams.CompletionTokens,
				IsStream: logParams.IsStream, Other: logParams.Other.JSONString(),
			})
		}
		model.RecordConsumeLog(ctx, relayInfo.UserId, logParams)
	}
	perfmetrics.RecordChannelUsage(relayInfo, int64(summary.PromptTokens), int64(summary.CompletionTokens), int64(summary.Quota))
	perfmetrics.RecordCacheUsage(relayInfo, summary.CacheTokens, summary.CacheCreationTokens,
		summary.CacheCreationTokens5m, summary.CacheCreationTokens1h, summary.CacheCreationTokens12h,
		summary.IsClaudeUsageSemantic || isLegacyClaudeDerivedOpenAIUsage(relayInfo, billingUsage))
	relayInfo.PerformanceOutputTokens = int64(summary.CompletionTokens)
}
