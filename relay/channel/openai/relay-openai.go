package openai

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/relay/channel/openrouter"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/tokenkit"

	"github.com/MoeForge/moego/ojson"
	"github.com/gin-gonic/gin"
)

func sendStreamData(c *gin.Context, info *relaycommon.RelayInfo, data string, forceFormat bool, thinkToContent bool) error {
	if data == "" {
		return nil
	}

	if !forceFormat && !thinkToContent {
		return helper.StringData(c, data)
	}

	var lastStreamResponse dto.ChatCompletionsStreamResponse
	if err := common.UnmarshalJsonStr(data, &lastStreamResponse); err != nil {
		return err
	}

	if !thinkToContent {
		return helper.ObjectData(c, lastStreamResponse)
	}

	hasThinkingContent := false
	hasContent := false
	var thinkingContent strings.Builder
	for _, choice := range lastStreamResponse.Choices {
		if len(choice.Delta.GetReasoningContent()) > 0 {
			hasThinkingContent = true
			thinkingContent.WriteString(choice.Delta.GetReasoningContent())
		}
		if len(choice.Delta.GetContentString()) > 0 {
			hasContent = true
		}
	}

	// Handle think to content conversion
	if info.ThinkingContentInfo.IsFirstThinkingContent {
		if hasThinkingContent {
			response := lastStreamResponse.Copy()
			for i := range response.Choices {
				// send `think` tag with thinking content
				response.Choices[i].Delta.SetContentString("<think>\n" + thinkingContent.String())
				response.Choices[i].Delta.ReasoningContent = nil
				response.Choices[i].Delta.Reasoning = nil
			}
			info.ThinkingContentInfo.IsFirstThinkingContent = false
			info.ThinkingContentInfo.HasSentThinkingContent = true
			return helper.ObjectData(c, response)
		}
	}

	if lastStreamResponse.Choices == nil || len(lastStreamResponse.Choices) == 0 {
		return helper.ObjectData(c, lastStreamResponse)
	}

	// Process each choice
	for i, choice := range lastStreamResponse.Choices {
		// Handle transition from thinking to content
		// only send `</think>` tag when previous thinking content has been sent
		if hasContent && !info.ThinkingContentInfo.SendLastThinkingContent && info.ThinkingContentInfo.HasSentThinkingContent {
			response := lastStreamResponse.Copy()
			for j := range response.Choices {
				response.Choices[j].Delta.SetContentString("\n</think>\n")
				response.Choices[j].Delta.ReasoningContent = nil
				response.Choices[j].Delta.Reasoning = nil
			}
			info.ThinkingContentInfo.SendLastThinkingContent = true
			helper.ObjectData(c, response)
		}

		// Convert reasoning content to regular content if any
		if len(choice.Delta.GetReasoningContent()) > 0 {
			lastStreamResponse.Choices[i].Delta.SetContentString(choice.Delta.GetReasoningContent())
			lastStreamResponse.Choices[i].Delta.ReasoningContent = nil
			lastStreamResponse.Choices[i].Delta.Reasoning = nil
		} else if !hasThinkingContent && !hasContent {
			// flush thinking content
			lastStreamResponse.Choices[i].Delta.ReasoningContent = nil
			lastStreamResponse.Choices[i].Delta.Reasoning = nil
		}
	}

	return helper.ObjectData(c, lastStreamResponse)
}

func OaiStreamHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
	if resp == nil || resp.Body == nil {
		logger.LogError(c, common.LogText("invalid response or response body"))
		return nil, types.NewOpenAIError(fmt.Errorf("invalid response"), types.ErrorCodeBadResponse, http.StatusInternalServerError)
	}

	defer service.CloseResponseBodyGracefully(resp)

	model := info.UpstreamModelName
	var responseId string
	var createAt int64 = 0
	var systemFingerprint string
	var containStreamUsage bool
	var responseTextBuilder strings.Builder
	var toolCount int
	var usage = &dto.Usage{}
	var lastStreamData string
	var lastStreamDataSent bool
	var secondLastStreamData string // 保留倒数第二个stream data；部分兼容网关把完整usage放在倒数第二个事件
	seenStreamToolCalls := make(map[string]struct{})
	var streamFunctionCallNames []string
	var upstreamFailure *types.NewAPIError
	var vendorUsage *dto.Usage
	var vendorUsageVerified, failureUsageVerified bool

	helper.StreamScannerHandler(c, resp, info, func(data string, sr *helper.StreamResult) {
		if lastStreamData != "" && !lastStreamDataSent {
			err := HandleStreamFormat(c, info, lastStreamData, info.ChannelSetting.ForceFormat, info.ChannelSetting.ThinkingToContent)
			canceledWrite := errors.Is(err, context.Canceled) && c.Request.Context().Err() == context.Canceled
			if err != nil && !canceledWrite {
				common.SysLog(common.LogText("error handling stream format: %s", err.Error()))
				sr.Error(err)
			}
		}
		if len(data) > 0 {
			if lastStreamData != "" {
				secondLastStreamData = lastStreamData
			}

			lastStreamData = data
			lastStreamDataSent = false
			decodedData := data
			if cleaned := deepSeekChatDecodeBody(info, common.StringToByteSlice(data)); len(cleaned) != len(data) {
				decodedData = string(cleaned)
			}
			info.ApplyVendorToolUsage(common.StringToByteSlice(data))
			if info.VendorToolUsage != nil {
				if measured := vendorBilledChatUsage(info, common.StringToByteSlice(data)); measured != nil {
					vendorUsage = measured
					vendorUsageVerified = info.ChannelType == constant.ChannelTypeDeepSeek && service.DeepSeekUpstreamTokenUsageVerified(common.StringToByteSlice(data))
				}
				var errorResponse struct {
					Error any `json:"error"`
				}
				if common.UnmarshalJsonStr(data, &errorResponse) == nil {
					if upstreamError := dto.GetOpenAIError(errorResponse.Error); upstreamError != nil && upstreamError.Type != "" {
						upstreamFailure = types.WithOpenAIError(*upstreamError, http.StatusInternalServerError)
						usage = vendorBilledChatUsage(info, common.StringToByteSlice(data))
						failureUsageVerified = info.ChannelType == constant.ChannelTypeDeepSeek && service.DeepSeekUpstreamTokenUsageVerified(common.StringToByteSlice(data))
						if usage != nil {
							applyUsagePostProcessing(info, usage, common.StringToByteSlice(data))
						}
						sr.Stop(upstreamFailure)
						return
					}
				}
			}
			observeStreamChoices(info, decodedData, seenStreamToolCalls, &streamFunctionCallNames)
			if err := processTokenData(info, decodedData, &responseTextBuilder, &toolCount); err != nil {
				logger.LogError(c, common.LogText("error processing stream token data: %s", err.Error()))
				sr.Error(err)
			}
			// Direct chat deltas need no lookahead. Keep usage frames pending for
			// include_usage filtering; converted protocols retain their finalizer.
			if info.RelayFormat == types.RelayFormatOpenAI && ojson.Valid(data) && !ojson.Get(data, "usage").IsObject() {
				err := HandleStreamFormat(c, info, data, info.ChannelSetting.ForceFormat, info.ChannelSetting.ThinkingToContent)
				lastStreamDataSent = true
				canceledWrite := errors.Is(err, context.Canceled) && c.Request.Context().Err() == context.Canceled
				if err != nil && !canceledWrite {
					common.SysLog(common.LogText("error handling stream format: %s", err.Error()))
					sr.Error(err)
				}
			}
		}
	})

	info.StreamStatus.RequireTerminal()
	if upstreamFailure != nil {
		// The controller emits the error once. Do not synthesize a successful
		// terminal or estimate usage for a vendor failure without a bill.
		return deepSeekChatAccountingUsage(c, info, usage, failureUsageVerified), upstreamFailure
	}

	if info.ChannelType == constant.ChannelTypeDeepSeek && info.RelayFormat == types.RelayFormatOpenAI {
		common.SetContextKey(c, constant.ContextKeyResponseStreamStatus, info.StreamStatus)
		if lastStreamData == "" {
			if interruption := deepSeekStreamInterruption(c, info, false); interruption != nil {
				return nil, interruption
			}
		}
	}

	// 处理最后的响应
	shouldSendLastResp := true
	lastDecodeData := lastStreamData
	if cleaned := deepSeekChatDecodeBody(info, common.StringToByteSlice(lastStreamData)); len(cleaned) != len(lastStreamData) {
		lastDecodeData = string(cleaned)
	}
	if err := handleLastResponse(lastDecodeData, &responseId, &createAt, &systemFingerprint, &model, &usage,
		&containStreamUsage, info, &shouldSendLastResp); err != nil {
		logger.LogError(c, common.LogText("error handling last response: %s, lastStreamData: [%s]", err.Error(), lastStreamData))
	}

	// 部分兼容网关把完整的累计usage附在倒数第二个事件上，随后发送一个空的最后事件。
	// 仅当最后一个事件没有有效usage时，回退到倒数第二个事件的完整快照。
	usageFrame := lastStreamData
	if !containStreamUsage && secondLastStreamData != "" {
		var streamResp struct {
			Usage *dto.Usage `json:"usage"`
		}
		err := common.Unmarshal(deepSeekChatDecodeBody(info, common.StringToByteSlice(secondLastStreamData)), &streamResp)
		if err == nil && streamResp.Usage != nil &&
			streamResp.Usage.PromptTokens > 0 &&
			(streamResp.Usage.CompletionTokens > 0 || streamResp.Usage.TotalTokens > 0) {
			usage = dto.MergeUsageNonZero(usage, streamResp.Usage)
			containStreamUsage = true
			usageFrame = secondLastStreamData

			if common.DebugEnabled {
				logger.LogDebug(c, "usage extracted from second last SSE: PromptTokens=%d, CompletionTokens=%d, TotalTokens=%d, InputTokens=%d, OutputTokens=%d",
					usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens,
					usage.InputTokens, usage.OutputTokens)
			}
		}
	}

	if vendorUsage != nil {
		usage, containStreamUsage = vendorUsage, true
	}
	usageVerified := vendorUsageVerified
	if vendorUsage == nil {
		usageVerified = info.ChannelType == constant.ChannelTypeDeepSeek && containStreamUsage && service.DeepSeekUpstreamTokenUsageVerified(common.StringToByteSlice(usageFrame))
	}

	var interruption *types.NewAPIError
	if info.ChannelType == constant.ChannelTypeDeepSeek && info.RelayFormat == types.RelayFormatOpenAI {
		// A usage-only probe may have a real [DONE] but no choices.
		if !containStreamUsage || info.StreamStatus.EndReason != relaycommon.StreamEndReasonDone {
			interruption = deepSeekStreamInterruption(c, info, containStreamUsage || responseTextBuilder.Len() > 0 || toolCount > 0)
		}
		if interruption != nil && !types.IsSkipRetryError(interruption) {
			return nil, interruption
		}
	}
	if info.RelayFormat == types.RelayFormatOpenAI && shouldSendLastResp && !lastStreamDataSent &&
		(interruption == nil || ojson.Valid(lastStreamData)) {
		_ = sendStreamData(c, info, lastStreamData, info.ChannelSetting.ForceFormat, info.ChannelSetting.ThinkingToContent)
	}

	stream := info.StreamStatus.OutcomeSnapshot()
	canceled := stream.Response == relaycommon.ResponseOutcomeCancelled || stream.Response == relaycommon.ResponseOutcomeUnknown && !stream.HasErrors && errors.Is(info.StreamStatus.EndError, context.Canceled)
	if info.ChannelType == constant.ChannelTypeDeepSeek && canceled {
		info.StreamStatus.MarkCancelled()
	}
	if !containStreamUsage {
		usage = service.ResponseText2Usage(c, responseTextBuilder.String(), info.UpstreamModelName, info.GetEstimatePromptTokens())
		if info.ChannelType == constant.ChannelTypeDeepSeek && canceled {
			// Without a terminal bill, charge only output already received;
			// neither cache eligibility nor input processing can be confirmed.
			usage.PromptTokens = 0
			if count, err := tokenkit.CountDeepSeek(responseTextBuilder.String()); err == nil {
				usage.CompletionTokens = count
			}
			usage.TotalTokens = usage.CompletionTokens
			c.Set("usage_estimate_scope", "received_output")
		} else {
			usage.CompletionTokens += toolCount * 7
		}
	}

	applyUsagePostProcessing(info, usage, common.StringToByteSlice(usageFrame))

	for _, name := range streamFunctionCallNames {
		info.CountBillableToolCall(dto.BuildInCallFunctionCall, name)
	}

	if interruption != nil || info.ChannelType == constant.ChannelTypeDeepSeek && canceled {
		return deepSeekChatAccountingUsage(c, info, usage, usageVerified), interruption
	}
	HandleFinalResponse(c, info, lastStreamData, responseId, createAt, model, systemFingerprint, usage, containStreamUsage)

	return deepSeekChatAccountingUsage(c, info, usage, usageVerified), nil
}

// DeepSeek Chat ends with a finish_reason and Responses has its own terminal
// event. EOF (or a bare [DONE]) cannot establish that the answer is complete.
// The controller owns the single error envelope and any pre-output retry.
func deepSeekStreamInterruption(c *gin.Context, info *relaycommon.RelayInfo, billed bool) *types.NewAPIError {
	outcome := info.StreamStatus.OutcomeSnapshot()
	if outcome.Response != relaycommon.ResponseOutcomeUnknown || c.Request.Context().Err() != nil ||
		outcome.EndReason == relaycommon.StreamEndReasonClientGone || outcome.EndReason == relaycommon.StreamEndReasonPingFail {
		return nil
	}
	detail := types.OpenAIError{
		Code: "upstream_stream_interrupted", Type: "upstream_error",
		Message: i18n.T(c, i18n.MsgDeepSeekStreamInterrupted),
	}
	info.StreamStatus.MarkFailed("upstream_stream_interrupted", detail.Type, http.StatusBadGateway)
	err := types.WithOpenAIError(detail, http.StatusBadGateway)
	if billed || !helper.RelayResponseReplayable(c) {
		types.ErrOptionWithSkipRetry()(err)
	}
	return err
}

// observeStreamChoices collects billable function call names and records the
// finish reason facts used by health sampling from one parsed chunk.
func observeStreamChoices(info *relaycommon.RelayInfo, data string, seen map[string]struct{}, names *[]string) {
	var streamResponse dto.ChatCompletionsStreamResponse
	if err := common.UnmarshalJsonStr(data, &streamResponse); err != nil {
		return
	}
	for _, choice := range streamResponse.Choices {
		if choice.FinishReason != nil && *choice.FinishReason != "" {
			if *choice.FinishReason == constant.FinishReasonContentFilter {
				info.PerformanceBusinessRejection = true
			}
			info.StreamStatus.MarkCompleted()
		}
		for i, tc := range choice.Delta.ToolCalls {
			name := strings.TrimSpace(tc.Function.Name)
			if name == "" {
				continue
			}
			toolIdx := i
			if tc.Index != nil {
				toolIdx = *tc.Index
			}
			fallbackKey := fmt.Sprintf("index\x00%d\x00%d\x00%s", choice.Index, toolIdx, name)
			activeKey := fmt.Sprintf("active\x00%d\x00%d\x00%s", choice.Index, toolIdx, name)
			callID := strings.TrimSpace(tc.ID)
			if callID != "" {
				idKey := fmt.Sprintf("id\x00%d\x00%s", choice.Index, callID)
				if _, ok := seen[idKey]; ok {
					continue
				}
				seen[idKey] = struct{}{}
				seen[activeKey] = struct{}{}
				if _, delayedID := seen[fallbackKey]; delayedID {
					delete(seen, fallbackKey)
					continue
				}
			} else {
				if _, ok := seen[fallbackKey]; ok {
					continue
				}
				if _, ok := seen[activeKey]; ok {
					continue
				}
				seen[fallbackKey] = struct{}{}
				seen[activeKey] = struct{}{}
			}
			*names = append(*names, name)
		}
	}
}

func OpenaiHandler(c *gin.Context, info *relaycommon.RelayInfo, resp *http.Response) (*dto.Usage, *types.NewAPIError) {
	defer service.CloseResponseBodyGracefully(resp)
	if info.ChannelType == constant.ChannelTypeDeepSeek {
		c.Set("upstream_usage_verified", false)
	}

	var simpleResponse dto.OpenAITextResponse
	responseBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeReadResponseBodyFailed, http.StatusInternalServerError)
	}
	logger.LogDebug(c, "upstream response body: %s", responseBody)
	// Unmarshal to simpleResponse
	if info.ChannelType == constant.ChannelTypeOpenRouter && info.ChannelOtherSettings.IsOpenRouterEnterprise() {
		// 尝试解析为 openrouter enterprise
		var enterpriseResponse openrouter.OpenRouterEnterpriseResponse
		err = common.Unmarshal(responseBody, &enterpriseResponse)
		if err != nil {
			return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
		}
		if enterpriseResponse.Success {
			responseBody = enterpriseResponse.Data
		} else {
			logger.LogError(c, common.LogText("openrouter enterprise response success=false, data: %s", enterpriseResponse.Data))
			return nil, types.NewOpenAIError(fmt.Errorf("openrouter response success=false"), types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
		}
	}

	err = common.Unmarshal(deepSeekChatDecodeBody(info, responseBody), &simpleResponse)
	if err != nil {
		return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
	}

	if oaiError := simpleResponse.GetOpenAIError(); oaiError != nil && oaiError.Type != "" {
		if info.VendorToolUsage != nil {
			upstreamFailure := types.WithOpenAIError(*oaiError, http.StatusInternalServerError)
			info.ApplyVendorToolUsage(responseBody)
			usage := vendorBilledChatUsage(info, responseBody)
			if usage != nil {
				applyUsagePostProcessing(info, usage, responseBody)
				info.StreamStatus = relaycommon.NewStreamStatus()
				info.StreamStatus.MarkFailed(string(upstreamFailure.GetErrorCode()), oaiError.Type, upstreamFailure.StatusCode)
				info.StreamStatus.SetEndReason(relaycommon.StreamEndReasonHandlerStop, upstreamFailure)
			}
			verified := info.ChannelType == constant.ChannelTypeDeepSeek && service.DeepSeekUpstreamTokenUsageVerified(responseBody)
			return deepSeekChatAccountingUsage(c, info, usage, verified), upstreamFailure
		}
		return nil, types.WithOpenAIError(*oaiError, resp.StatusCode)
	}

	info.ObserveResponseModel(simpleResponse.Model)
	for _, choice := range simpleResponse.Choices {
		if choice.FinishReason == constant.FinishReasonContentFilter {
			info.PerformanceBusinessRejection = true
			common.SetContextKey(c, constant.ContextKeyAdminRejectReason, "openai_finish_reason=content_filter")
			break
		}
	}

	for _, choice := range simpleResponse.Choices {
		for _, tc := range choice.Message.ParseToolCalls() {
			info.CountBillableToolCall(dto.BuildInCallFunctionCall, tc.Function.Name)
		}
	}
	info.ApplyVendorToolUsage(responseBody)

	forceFormat := false
	if info.ChannelSetting.ForceFormat {
		forceFormat = true
	}

	usageModified := false
	if simpleResponse.Usage.PromptTokens == 0 && (info.VendorToolUsage == nil || vendorBilledChatUsage(info, responseBody) == nil) {
		completionTokens := simpleResponse.Usage.CompletionTokens
		if completionTokens == 0 {
			for _, choice := range simpleResponse.Choices {
				ctkm := tokenkit.Count(info.UpstreamModelName, choice.Message.StringContent()+choice.Message.GetReasoningContent())
				completionTokens += ctkm
			}
		}
		fallbackUsage := &dto.Usage{
			PromptTokens:     info.GetEstimatePromptTokens(),
			CompletionTokens: completionTokens,
			TotalTokens:      info.GetEstimatePromptTokens() + completionTokens,
		}
		simpleResponse.Usage = *fallbackUsage
		usageModified = true
	}

	applyUsagePostProcessing(info, &simpleResponse.Usage, responseBody)
	usageVerified := info.ChannelType == constant.ChannelTypeDeepSeek && !usageModified && service.DeepSeekUpstreamTokenUsageVerified(responseBody)
	if info.ChannelType == constant.ChannelTypeDeepSeek && !usageModified {
		c.Set("upstream_usage_verified", usageVerified)
	}

	switch info.RelayFormat {
	case types.RelayFormatOpenAI:
		if usageModified {
			usageJSON, err := common.Marshal(simpleResponse.Usage)
			if err != nil {
				return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
			}
			responseBody, err = ojson.SetRawBytes(responseBody, "usage", usageJSON)
			if err != nil {
				return nil, types.NewOpenAIError(err, types.ErrorCodeBadResponseBody, http.StatusInternalServerError)
			}
		}
		if forceFormat {
			if info.ChannelType == constant.ChannelTypeDeepSeek {
				// The shared non-streaming DTO omits DeepSeek's backend fingerprint.
				responseBody, err = common.Marshal(struct {
					*dto.OpenAITextResponse
					SystemFingerprint common.RawMessage `json:"system_fingerprint,omitempty"`
				}{&simpleResponse, common.RawMessage(ojson.GetBytes(responseBody, "system_fingerprint").Raw)})
			} else {
				responseBody, err = common.Marshal(simpleResponse)
			}
			if err != nil {
				return nil, types.NewError(err, types.ErrorCodeBadResponseBody)
			}
		} else {
			break
		}
	case types.RelayFormatClaude:
		convertResult, err := service.ConvertResponse(c, info, types.RelayFormatClaude, &simpleResponse)
		if err != nil {
			return nil, types.NewError(err, types.ErrorCodeBadResponseBody)
		}
		claudeRespStr, err := common.Marshal(convertResult.Value)
		if err != nil {
			return nil, types.NewError(err, types.ErrorCodeBadResponseBody)
		}
		responseBody = claudeRespStr
	case types.RelayFormatGemini:
		convertResult, err := service.ConvertResponse(c, info, types.RelayFormatGemini, &simpleResponse)
		if err != nil {
			return nil, types.NewError(err, types.ErrorCodeBadResponseBody)
		}
		geminiRespStr, err := common.Marshal(convertResult.Value)
		if err != nil {
			return nil, types.NewError(err, types.ErrorCodeBadResponseBody)
		}
		responseBody = geminiRespStr
	}

	service.IOCopyBytesGracefully(c, resp, responseBody)

	return deepSeekChatAccountingUsage(c, info, &simpleResponse.Usage, usageVerified), nil
}

// Only the accounting copy receives a host-created snapshot. The bytes already
// sent to the client keep their original provider representation.
func deepSeekChatAccountingUsage(c *gin.Context, info *relaycommon.RelayInfo, usage *dto.Usage, verified bool) *dto.Usage {
	if info.ChannelType != constant.ChannelTypeDeepSeek || usage == nil {
		return usage
	}
	accounting := *usage
	accounting.BillingUsage = nil // Never trust a sidecar supplied on the wire.
	if !verified || common.GetContextKeyBool(c, constant.ContextKeyLocalCountTokens) {
		return &accounting
	}
	if accounting.UsageSemantic != "" && accounting.UsageSemantic != dto.BillingUsageSemanticOpenAI ||
		accounting.ClaudeCacheCreation5mTokens != 0 || accounting.ClaudeCacheCreation1hTokens != 0 {
		return &accounting
	}
	facts := accounting
	facts.Cost, facts.ServerToolUse = nil, nil
	facts.UsageSource, facts.UsageSemantic = "", ""
	snapshot := dto.NewOpenAIChatBillingUsage(&facts)
	canonical, ok := snapshot.CanonicalUsage()
	// Adding provenance must not reinterpret an old alias or conflicting token
	// detail and thereby change this request's existing price calculation.
	if ok && canonical.PromptTokens == accounting.PromptTokens && canonical.CompletionTokens == accounting.CompletionTokens &&
		reflect.DeepEqual(canonical.PromptTokensDetails, accounting.PromptTokensDetails) &&
		reflect.DeepEqual(canonical.CompletionTokenDetails, accounting.CompletionTokenDetails) {
		accounting.BillingUsage = snapshot
	}
	return &accounting
}

// Discard a provider-supplied sidecar only for internal decoding. In particular,
// a malformed sidecar cannot hide otherwise valid native DeepSeek counters.
func deepSeekChatDecodeBody(info *relaycommon.RelayInfo, body []byte) []byte {
	if info.ChannelType == constant.ChannelTypeDeepSeek && ojson.GetBytes(body, "usage.billing_usage").Exists() {
		if cleaned, err := ojson.DeleteBytes(body, "usage.billing_usage"); err == nil {
			return cleaned
		}
	}
	return body
}

// vendorBilledChatUsage accepts an actual vendor failure bill, including a
// tool-only bill. Missing/invalid usage must not turn an error into estimated
// token consumption.
func vendorBilledChatUsage(info *relaycommon.RelayInfo, body []byte) *dto.Usage {
	raw := ojson.GetBytes(deepSeekChatDecodeBody(info, body), "usage")
	if !raw.IsObject() {
		return nil
	}
	var usage dto.Usage
	if common.UnmarshalJsonStr(raw.Raw, &usage) != nil {
		return nil
	}
	for _, value := range []int{usage.PromptTokens, usage.CompletionTokens, usage.TotalTokens,
		usage.PromptCacheHitTokens, usage.PromptTokensDetails.CachedTokens} {
		if value < 0 || value > common.MaxQuota {
			return nil
		}
	}
	if usage.PromptTokens > common.MaxQuota-usage.CompletionTokens ||
		usage.PromptCacheHitTokens > usage.PromptTokens || usage.PromptTokensDetails.CachedTokens > usage.PromptTokens {
		return nil
	}
	if raw.Get("prompt_tokens").Type == ojson.Number && raw.Get("completion_tokens").Type == ojson.Number {
		return &usage
	}
	for _, count := range info.VendorToolUsage(body) {
		if count > 0 {
			return &usage
		}
	}
	return nil
}
