package dto

import (
	"testing"

	kitutil "github.com/QuantumNous/new-api/relaykit/relayconvert/kitutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestNewGeminiChatBillingUsageRequiresTokenContent(t *testing.T) {
	require.Nil(t, NewGeminiChatBillingUsage(nil))
	require.Nil(t, NewGeminiChatBillingUsage(&GeminiUsageMetadata{}))

	billingUsage := NewGeminiChatBillingUsage(&GeminiUsageMetadata{PromptTokenCount: 1})
	require.NotNil(t, billingUsage)
	require.NotNil(t, billingUsage.GeminiUsageMetadata)
	assert.Equal(t, BillingUsageSourceGeminiChat, billingUsage.Source)
	assert.Equal(t, BillingUsageSemanticGemini, billingUsage.Semantic)
	assert.False(t, billingUsage.Estimated)
}

func TestNewClaudeMessagesBillingUsageRequiresTokenContent(t *testing.T) {
	require.Nil(t, NewClaudeMessagesBillingUsage(nil))
	require.Nil(t, NewClaudeMessagesBillingUsage(&ClaudeUsage{}))
	require.Nil(t, NewClaudeMessagesBillingUsage(&ClaudeUsage{CacheCreation: &ClaudeCacheCreationUsage{}}))

	billingUsage := NewClaudeMessagesBillingUsage(&ClaudeUsage{InputTokens: 1})
	require.NotNil(t, billingUsage)
	require.NotNil(t, billingUsage.ClaudeUsage)
	assert.Equal(t, BillingUsageSourceClaudeMessages, billingUsage.Source)
	assert.Equal(t, BillingUsageSemanticAnthropic, billingUsage.Semantic)

	cacheOnly := NewClaudeMessagesBillingUsage(&ClaudeUsage{
		CacheCreation: &ClaudeCacheCreationUsage{Ephemeral5mInputTokens: 4},
	})
	require.NotNil(t, cacheOnly)
}

func TestNewOpenAIChatBillingUsageRequiresTokenContent(t *testing.T) {
	require.Nil(t, NewOpenAIChatBillingUsage(nil))
	require.Nil(t, NewOpenAIChatBillingUsage(&Usage{}))

	billingUsage := NewOpenAIChatBillingUsage(&Usage{PromptTokens: 1})
	require.NotNil(t, billingUsage)
	require.NotNil(t, billingUsage.OpenAIUsage)
	assert.Equal(t, BillingUsageSourceOAIChat, billingUsage.Source)
	assert.Equal(t, BillingUsageSemanticOpenAI, billingUsage.Semantic)
	assert.Equal(t, 1, billingUsage.OpenAIUsage.PromptTokens)
}

func TestImageCacheDetailsSurviveUsageSnapshots(t *testing.T) {
	var original Usage
	require.NoError(t, kitutil.Unmarshal([]byte(`{"input_tokens":1000,"input_tokens_details":{"cached_tokens":300,"image_tokens":600,"cached_tokens_details":{"image_tokens":200,"text_tokens":100}}}`), &original))
	billing := NewOpenAIResponsesBillingUsage(&original)
	require.NotNil(t, billing)
	*original.InputTokensDetails.CachedTokensDetails.ImageTokens = 99
	canonical, ok := billing.CanonicalUsage()
	require.True(t, ok)
	require.NotNil(t, canonical.PromptTokensDetails.CachedTokensDetails)
	assert.Equal(t, 200, *canonical.PromptTokensDetails.CachedTokensDetails.ImageTokens)
	*canonical.PromptTokensDetails.CachedTokensDetails.ImageTokens = 42
	assert.Equal(t, 200, *billing.OpenAIUsage.InputTokensDetails.CachedTokensDetails.ImageTokens)

	var incoming Usage
	require.NoError(t, kitutil.Unmarshal([]byte(`{"input_tokens_details":{"cached_tokens_details":{"image_tokens":0}}}`), &incoming))
	merged := MergeUsageNonZero(canonical, &incoming)
	require.NotNil(t, merged.InputTokensDetails.CachedTokensDetails.ImageTokens)
	assert.Zero(t, *merged.InputTokensDetails.CachedTokensDetails.ImageTokens)
	assert.Equal(t, 100, *merged.InputTokensDetails.CachedTokensDetails.TextTokens)
	*incoming.InputTokensDetails.CachedTokensDetails.ImageTokens = 9
	assert.Zero(t, *merged.InputTokensDetails.CachedTokensDetails.ImageTokens)
	encoded, err := kitutil.Marshal(merged)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"cached_tokens_details":{"text_tokens":100,"image_tokens":0}`)
	assert.NotContains(t, string(encoded), `"audio_tokens":null`)
}

func TestCacheWriteTTLDetailsSurviveUsageSnapshots(t *testing.T) {
	var original Usage
	require.NoError(t, kitutil.Unmarshal([]byte(`{"input_tokens":12000,"input_tokens_details":{"cached_tokens":4000,"cache_write_tokens":7000,"cache_write_tokens_details":{"ttl_30m_tokens":3000,"ttl_12h_tokens":4000}}}`), &original))
	billing := NewOpenAIResponsesBillingUsage(&original)
	require.NotNil(t, billing)
	original.InputTokensDetails.CacheWriteTokensDetails.TTL12hTokens = 99
	canonical, ok := billing.CanonicalUsage()
	require.True(t, ok)
	assert.Equal(t, 7000, canonical.PromptTokensDetails.CacheCreationTokensTotal())
	assert.Equal(t, 4000, canonical.PromptTokensDetails.CacheWrite12hTokens())
	canonical.PromptTokensDetails.CacheWriteTokensDetails.TTL12hTokens = 42
	assert.Equal(t, 4000, billing.OpenAIUsage.InputTokensDetails.CacheWriteTokensDetails.TTL12hTokens)

	// Stream snapshots merge like the scalar counts: a later zero keeps the
	// earlier value, and the merged split is detached from both inputs.
	current := &Usage{InputTokensDetails: &InputTokenDetails{CacheWriteTokensDetails: &CacheWriteTokenDetails{TTL30mTokens: 3000}}}
	var incoming Usage
	require.NoError(t, kitutil.Unmarshal([]byte(`{"input_tokens_details":{"cache_write_tokens":7000,"cache_write_tokens_details":{"ttl_30m_tokens":0,"ttl_12h_tokens":4000}}}`), &incoming))
	merged := MergeUsageNonZero(current, &incoming)
	assert.Equal(t, &CacheWriteTokenDetails{TTL30mTokens: 3000, TTL12hTokens: 4000}, merged.InputTokensDetails.CacheWriteTokensDetails)
	incoming.InputTokensDetails.CacheWriteTokensDetails.TTL12hTokens = 9
	assert.Equal(t, 4000, merged.InputTokensDetails.CacheWriteTokensDetails.TTL12hTokens)
	encoded, err := kitutil.Marshal(merged)
	require.NoError(t, err)
	assert.Contains(t, string(encoded), `"cache_write_tokens_details":{"ttl_30m_tokens":3000,"ttl_12h_tokens":4000}`)

	// Billing never takes more 12h writes than the reported write total.
	assert.Equal(t, 7000, InputTokenDetails{CacheWriteTokens: 7000, CacheWriteTokensDetails: &CacheWriteTokenDetails{TTL12hTokens: 9000}}.CacheWrite12hTokens())
	assert.Zero(t, InputTokenDetails{CacheWriteTokens: 7000, CacheWriteTokensDetails: &CacheWriteTokenDetails{TTL12hTokens: -1}}.CacheWrite12hTokens())
}

func TestNewEstimatedGeminiChatBillingUsage(t *testing.T) {
	billingUsage := NewEstimatedGeminiChatBillingUsage(&Usage{
		PromptTokens:     11,
		CompletionTokens: 7,
	})

	require.NotNil(t, billingUsage)
	require.NotNil(t, billingUsage.GeminiUsageMetadata)
	assert.True(t, billingUsage.Estimated)
	assert.Equal(t, 11, billingUsage.GeminiUsageMetadata.PromptTokenCount)
	assert.Equal(t, 7, billingUsage.GeminiUsageMetadata.CandidatesTokenCount)
	assert.Equal(t, 18, billingUsage.GeminiUsageMetadata.TotalTokenCount)
}

func TestCanonicalGeminiUsageClampsNegativeCompletionFromTotalMinusPrompt(t *testing.T) {
	usage, ok := NewGeminiChatBillingUsage(&GeminiUsageMetadata{
		PromptTokenCount: 50,
		TotalTokenCount:  30,
	}).CanonicalUsage()
	require.True(t, ok)
	assert.Equal(t, 0, usage.CompletionTokens)
}

func TestCanonicalOpenAIUsageMergesInputTokenDetailsFieldwise(t *testing.T) {
	usage, ok := NewOpenAIResponsesBillingUsage(&Usage{
		PromptTokens: 10,
		PromptTokensDetails: InputTokenDetails{
			CachedTokens: 8,
			TextTokens:   12,
			ImageTokens:  4,
			AudioTokens:  3,
		},
		InputTokensDetails: &InputTokenDetails{
			CachedTokens:         5,
			CachedCreationTokens: 7,
			TextTokens:           2,
		},
	}).CanonicalUsage()
	require.True(t, ok)
	assert.Equal(t, 8, usage.PromptTokensDetails.CachedTokens)
	assert.Equal(t, 12, usage.PromptTokensDetails.TextTokens)
	assert.Equal(t, 4, usage.PromptTokensDetails.ImageTokens)
	assert.Equal(t, 3, usage.PromptTokensDetails.AudioTokens)
	assert.Equal(t, 7, usage.PromptTokensDetails.CachedCreationTokens)
}

func TestBillingUsageJSONUsesProtocolNamedFields(t *testing.T) {
	billingUsage := &BillingUsage{
		OpenAIUsage:         &Usage{PromptTokens: 1, BillingUsage: NewClaudeMessagesBillingUsage(&ClaudeUsage{InputTokens: 9})},
		ClaudeUsage:         &ClaudeUsage{InputTokens: 2, BillingUsage: NewOpenAIChatBillingUsage(&Usage{PromptTokens: 8})},
		GeminiUsageMetadata: &GeminiUsageMetadata{PromptTokenCount: 3, BillingUsage: NewOpenAIChatBillingUsage(&Usage{PromptTokens: 7})},
	}

	data, err := kitutil.Marshal(billingUsage)
	require.NoError(t, err)

	assert.Contains(t, string(data), `"openai_usage"`)
	assert.Contains(t, string(data), `"claude_usage"`)
	assert.Contains(t, string(data), `"gemini_usage_metadata"`)
	assert.NotContains(t, string(data), `"usage":`)
	assert.NotContains(t, string(data), `"usage_metadata"`)

	clone := CloneBillingUsage(billingUsage)
	require.NotNil(t, clone.OpenAIUsage)
	require.NotNil(t, clone.ClaudeUsage)
	require.NotNil(t, clone.GeminiUsageMetadata)
	assert.Nil(t, clone.OpenAIUsage.BillingUsage)
	assert.Nil(t, clone.ClaudeUsage.BillingUsage)
	assert.Nil(t, clone.GeminiUsageMetadata.BillingUsage)
}

func TestBillingUsageLocalProvenance(t *testing.T) {
	for _, tc := range []struct {
		name     string
		newUsage func() *BillingUsage
	}{
		{"chat", func() *BillingUsage { return NewOpenAIChatBillingUsage(&Usage{PromptTokens: 10, CompletionTokens: 2}) }},
		{"responses", func() *BillingUsage { return NewOpenAIResponsesBillingUsage(&Usage{InputTokens: 10, OutputTokens: 2}) }},
		{"claude", func() *BillingUsage {
			return NewClaudeMessagesBillingUsage(&ClaudeUsage{InputTokens: 10, OutputTokens: 2})
		}},
		{"gemini", func() *BillingUsage {
			return NewGeminiChatBillingUsage(&GeminiUsageMetadata{PromptTokenCount: 10, CandidatesTokenCount: 2})
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := tc.newUsage()
			require.True(t, original.IsLocallyConstructed())
			assert.True(t, CloneBillingUsage(original).IsLocallyConstructed())
			canonical, ok := original.CanonicalUsage()
			require.True(t, ok)
			assert.True(t, canonical.BillingUsage.IsLocallyConstructed())
			encoded, err := kitutil.Marshal(original)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "locallyConstructed")
			assert.NotContains(t, string(encoded), "locally_constructed")
			var decoded BillingUsage
			require.NoError(t, kitutil.Unmarshal(encoded, &decoded))
			assert.False(t, decoded.IsLocallyConstructed(), "wire source names are not local provenance")
			assert.False(t, CloneBillingUsage(&decoded).IsLocallyConstructed())

			for _, payload := range []string{`{"locallyConstructed":true,"locally_constructed":true}`, `null`, `{"source":123}`} {
				reused := tc.newUsage()
				previous := reused.Source
				err := kitutil.Unmarshal([]byte(payload), reused)
				if payload == `{"source":123}` {
					require.Error(t, err)
				} else {
					require.NoError(t, err)
					assert.Equal(t, previous, reused.Source, "partial updates and null retain ordinary public-field decoding")
				}
				assert.False(t, reused.IsLocallyConstructed(), "decoding into a previously trusted object must revoke trust")
			}
		})
	}
	assert.False(t, (*BillingUsage)(nil).IsLocallyConstructed())

	trusted := NewOpenAIChatBillingUsage(&Usage{PromptTokens: 10})
	var wire BillingUsage
	require.NoError(t, kitutil.Unmarshal([]byte(`{"source":"oai_chat","semantic":"openai","openai_usage":{"prompt_tokens":30}}`), &wire))
	assert.False(t, MergeBillingUsageNonZero(trusted, &wire).IsLocallyConstructed())
	assert.False(t, MergeBillingUsageNonZero(&wire, trusted).IsLocallyConstructed())
	assert.True(t, MergeBillingUsageNonZero(trusted, nil).IsLocallyConstructed())
	assert.True(t, MergeBillingUsageNonZero(trusted, NewOpenAIChatBillingUsage(&Usage{CompletionTokens: 2})).IsLocallyConstructed())
	estimated := CloneBillingUsageWithEstimatedCompletion(trusted, 2)
	require.True(t, estimated.Estimated)
	assert.False(t, estimated.IsLocallyConstructed())
	assert.False(t, NewEstimatedGeminiChatBillingUsage(&Usage{PromptTokens: 10}).IsLocallyConstructed())

	// A constructor owns its native facts; a nested wire sidecar is never a
	// second trusted source and pointer details cannot mutate the saved facts.
	safety := 1
	raw := &Usage{PromptTokens: 10, CompletionTokens: 2, BillingUsage: &wire,
		OutputTokensDetails: &OutputTokenDetails{ReasoningTokens: 1, SafetyTokens: &safety}}
	snapshot := NewOpenAIChatBillingUsage(raw)
	require.True(t, snapshot.IsLocallyConstructed())
	assert.Nil(t, snapshot.OpenAIUsage.BillingUsage)
	raw.OutputTokensDetails.ReasoningTokens = 2
	safety = 2
	assert.Equal(t, 1, snapshot.OpenAIUsage.OutputTokensDetails.ReasoningTokens)
	assert.Equal(t, 1, *snapshot.OpenAIUsage.OutputTokensDetails.SafetyTokens)
}
