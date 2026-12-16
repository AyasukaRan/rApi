package service

import (
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/gin-gonic/gin"
)

const (
	usageBillingPathLocal              = "local"
	usageBillingPathUpstream           = "upstream"
	usageBillingPathOpenAI             = "billing-usage-openai"
	usageBillingPathOpenAIEstimated    = "billing-usage-openai-estimated"
	usageBillingPathAnthropic          = "billing-usage-anthropic"
	usageBillingPathAnthropicEstimated = "billing-usage-anthropic-estimated"
	usageBillingPathGemini             = "billing-usage-gemini"
	usageBillingPathGeminiEstimated    = "billing-usage-gemini-estimated"
)

func effectiveBillingUsage(usage *dto.Usage) *dto.Usage {
	if billingUsage, ok := usageFromBillingUsage(usage); ok {
		return billingUsage
	}
	return usage
}

func usageBillingPathForLog(isLocalCountTokens bool, usage *dto.Usage) string {
	effectiveUsage, ok := usageFromBillingUsage(usage)
	if !ok {
		if isLocalCountTokens {
			return usageBillingPathLocal
		}
		return usageBillingPathUpstream
	}

	switch effectiveUsage.UsageSemantic {
	case dto.BillingUsageSemanticOpenAI:
		if usage.BillingUsage.Estimated {
			return usageBillingPathOpenAIEstimated
		}
		return usageBillingPathOpenAI
	case dto.BillingUsageSemanticAnthropic:
		if usage.BillingUsage.Estimated {
			return usageBillingPathAnthropicEstimated
		}
		return usageBillingPathAnthropic
	case dto.BillingUsageSemanticGemini:
		if usage.BillingUsage.Estimated {
			return usageBillingPathGeminiEstimated
		}
		return usageBillingPathGemini
	}

	return usageBillingPathUpstream
}

func appendUsageBillingPathForLog(other *model.LogOther, isLocalCountTokens bool, usage *dto.Usage) {
	if other == nil {
		return
	}
	other.SetAdmin("usage_billing_path", usageBillingPathForLog(isLocalCountTokens, usage))
}

// AppendDeepSeekTestUsageForLog preserves the probe's original token columns.
// A successful probe alone cannot prove that its usage came from the provider.
func AppendDeepSeekTestUsageForLog(ctx *gin.Context, info *relaycommon.RelayInfo, other *model.LogOther, usage *dto.Usage) {
	if common.GetContextKeyBool(ctx, constant.ContextKeyLocalCountTokens) || ctx.GetBool(keyRoutingEstimatedTokensContext) {
		appendUsageBillingPathForLog(other, true, nil)
		return
	}
	if usage == nil {
		return
	}
	if usage.BillingUsage != nil && usage.BillingUsage.Estimated {
		appendUsageBillingPathForLog(other, true, usage)
		return
	}
	stream := info.IsStream || info.UpstreamStreamBuffered
	verifiedHTTP := !stream && ctx.GetBool("upstream_usage_verified")
	outcome := info.StreamStatus.OutcomeSnapshot()
	complete := outcome.Response == relaycommon.ResponseOutcomeCompleted ||
		outcome.Response == relaycommon.ResponseOutcomeUnknown && (!stream || outcome.EndReason == relaycommon.StreamEndReasonDone) ||
		outcome.Response == relaycommon.ResponseOutcomeIncomplete && verifiedHTTP && outcome.IncompleteReason == "max_output_tokens"
	if !complete || outcome.HasErrors || !info.StreamStatus.IsNormalEnd() {
		return
	}

	// Native chat creates a host snapshot after validating the raw cache and
	// token counts. Never promote a wire sidecar or an unverified bare stream.
	facts := usage
	if usage.BillingUsage != nil {
		canonical, ok := usageFromBillingUsage(usage)
		if !ok || !usage.BillingUsage.IsLocallyConstructed() ||
			canonical.PromptTokens != usage.PromptTokens || canonical.CompletionTokens != usage.CompletionTokens {
			return
		}
		facts = canonical
	} else if !verifiedHTTP || usage.UsageSemantic != "" && usage.UsageSemantic != dto.BillingUsageSemanticOpenAI {
		return
	}
	if !observedTokenCountsValid(facts, facts.UsageSemantic) || facts.PromptTokensDetails.CacheCreationTokensTotal() != 0 ||
		facts.ClaudeCacheCreation5mTokens != 0 || facts.ClaudeCacheCreation1hTokens != 0 {
		return
	}
	cache := facts.PromptTokensDetails.CachedTokens
	if cache != 0 && facts.PromptCacheHitTokens != 0 && facts.PromptCacheHitTokens != cache {
		return
	}
	appendUsageBillingPathForLog(other, false, usage)
	other.SetPublic("cache_tokens", max(cache, facts.PromptCacheHitTokens))
	if facts.UsageSemantic == dto.BillingUsageSemanticAnthropic {
		other.SetPublic("usage_semantic", dto.BillingUsageSemanticAnthropic)
	}
	if facts.InputTokens > 0 {
		other.SetPublic("input_tokens_total", facts.InputTokens)
	}
}

func usageFromBillingUsage(usage *dto.Usage) (*dto.Usage, bool) {
	if usage == nil || usage.BillingUsage == nil {
		return nil, false
	}
	return usage.BillingUsage.CanonicalUsage()
}
