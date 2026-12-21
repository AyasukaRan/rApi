package deepseek

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/relay/channel"
	"github.com/QuantumNous/new-api/relay/channel/claude"
	"github.com/QuantumNous/new-api/relay/channel/openai"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/relayconvert"
	kitreasoning "github.com/QuantumNous/new-api/relaykit/relayconvert/reasoning"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/QuantumNous/new-api/setting/reasoning"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/sjson"
)

type Adaptor struct {
}

// CompleteJSONModePrompt runs after outbound overrides, outside raw passthrough.
// DeepSeek requires the explicit JSON output intent to appear in message text.
func CompleteJSONModePrompt(body []byte) []byte {
	return completeJSONModePrompt(body, false)
}

func completeJSONModePrompt(body []byte, responses bool) []byte {
	format, list, partType := "response_format", "messages", "text"
	if responses {
		format, list, partType = "text.format", "input", "input_text"
	}
	if ojson.GetBytesNoCopy(body, format+".type").String() != "json_object" || !ojson.ValidBytes(body) {
		return body
	}
	root := ojson.GetBytesNoCopy(body, "@this")
	if !rectificationObject(root.Raw) || !rectificationObject(root.Get(format).Raw) || responses && !rectificationObject(root.Get("text").Raw) {
		return body
	}
	path, text := "", ""
	messages := root.Get(list)
	if responses {
		if instructions := root.Get("instructions"); instructions.Type == ojson.String {
			if containsJSONKeyword(instructions.String()) {
				return body
			}
			path, text = "instructions", instructions.String()
		}
		if messages.Type == ojson.String {
			if containsJSONKeyword(messages.String()) {
				return body
			}
			path, text = list, messages.String()
		} else if !messages.IsArray() {
			return body
		}
	} else if !messages.IsArray() {
		return body
	}
	for i, message := range messages.Array() {
		role := message.Get("role").String()
		if role != "system" && role != "user" && !(responses && role == "developer") {
			continue
		}
		if !rectificationObject(message.Raw) {
			return body
		}
		if kind := message.Get("type"); responses && kind.Exists() && kind.String() != "message" {
			continue
		}
		content := message.Get("content")
		if content.Type == ojson.String {
			if containsJSONKeyword(content.String()) {
				return body
			}
			path, text = fmt.Sprintf("%s.%d.content", list, i), content.String()
			continue
		}
		if !content.IsArray() {
			continue
		}
		for j, block := range content.Array() {
			value := block.Get("text")
			if block.Get("type").String() != partType || value.Type != ojson.String {
				continue
			}
			if !rectificationObject(block.Raw) || containsJSONKeyword(value.String()) {
				return body
			}
			path, text = fmt.Sprintf("%s.%d.content.%d.text", list, i, j), value.String()
		}
	}
	if path == "" {
		return body
	}
	// Append to the latest existing text so the cached prompt prefix stays intact.
	updated, err := sjson.SetBytes(body, path, text+"\n\nRespond with a JSON object.")
	if err != nil {
		return body
	}
	return updated
}

func canonicalEffort(value string) string {
	switch normalized := strings.ToLower(value); normalized {
	case "none", "minimal", "low", "medium", "high", "xhigh", "max":
		return normalized
	default:
		return value
	}
}

func containsJSONKeyword(text string) bool {
	for len(text) >= 4 {
		i := strings.IndexAny(text, "jJ")
		if i < 0 || len(text)-i < 4 {
			return false
		}
		if strings.EqualFold(text[i:i+4], "json") {
			return true
		}
		text = text[i+1:]
	}
	return false
}

func (a *Adaptor) ConvertGeminiRequest(*gin.Context, *relaycommon.RelayInfo, *dto.GeminiChatRequest) (any, error) {
	//TODO implement me
	return nil, errors.New("not implemented")
}

func (a *Adaptor) ConvertClaudeRequest(c *gin.Context, info *relaycommon.RelayInfo, req *dto.ClaudeRequest) (any, error) {
	// A model modifier is rendered into DeepSeek's own thinking and effort
	// fields below; Anthropic's model rules (budgets, adaptive thinking,
	// max_tokens and sampling changes) must not see it.
	state := info.ReasoningConversion
	info.ReasoningConversion = nil
	// DeepSeek chooses its own default when max_tokens is omitted; read
	// native reasoning metadata without applying Anthropic's token default.
	err := relayconvert.ApplyClaudeThinkingModel(req, info)
	info.ReasoningConversion = state
	if err != nil {
		return nil, err
	}
	if info.UpstreamModelName == "" {
		info.UpstreamModelName = req.Model
	}
	if err := applyDeepSeekV4ClaudeThinkingSuffix(info, req); err != nil {
		return nil, err
	}
	if req.Tools != nil && (req.Model == "deepseek-flash" || stableToolSchemasEnabled(info)) {
		tools, err := common.Marshal(req.Tools)
		if err != nil {
			return nil, err
		}
		tools, err = normalizeWebTools(req.Model, tools, true)
		if err != nil {
			return nil, err
		}
		if stableToolSchemasEnabled(info) {
			tools = stabilizeNativeToolSchemas(tools, true)
		}
		req.Tools = common.RawMessage(tools)
	}
	return req, nil
}

func (a *Adaptor) ConvertAudioRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.AudioRequest) (io.Reader, error) {
	//TODO implement me
	return nil, errors.New("not implemented")
}

func (a *Adaptor) ConvertImageRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.ImageRequest) (any, error) {
	//TODO implement me
	return nil, errors.New("not implemented")
}

func (a *Adaptor) Init(info *relaycommon.RelayInfo) {
	// DeepSeek runs Claude Code and Codex searches and page fetches
	// server-side and bills them through its Search and Fetch APIs, whatever
	// model name the client sent.
	info.WebSearchBillingKey = SearchToolPriceKey
	info.WebFetchBillingKey = FetchToolPriceKey
	info.WebSearchBilledByUsage = true
	info.VendorToolUsage = serverToolUsage
}

func (a *Adaptor) GetRequestURL(info *relaycommon.RelayInfo) (string, error) {
	fimBaseUrl := info.ChannelBaseUrl
	switch info.RelayFormat {
	case types.RelayFormatClaude:
		return fmt.Sprintf("%s/anthropic/v1/messages", info.ChannelBaseUrl), nil
	default:
		if !strings.HasSuffix(info.ChannelBaseUrl, "/beta") {
			fimBaseUrl += "/beta"
		}
		switch info.RelayMode {
		case constant.RelayModeCompletions:
			return fmt.Sprintf("%s/completions", fimBaseUrl), nil
		case constant.RelayModeResponses:
			return fmt.Sprintf("%s/responses", info.ChannelBaseUrl), nil
		case constant.RelayModeToolsSearch:
			return fmt.Sprintf("%s/v1/tools/search", info.ChannelBaseUrl), nil
		case constant.RelayModeToolsFetch:
			return fmt.Sprintf("%s/v1/tools/fetch", info.ChannelBaseUrl), nil
		case constant.RelayModeToolsOCR:
			return fmt.Sprintf("%s/v1/tools/ocr", info.ChannelBaseUrl), nil
		case constant.RelayModeToolsASR:
			return fmt.Sprintf("%s/v1/tools/asr", info.ChannelBaseUrl), nil
		case constant.RelayModeToolsTTS:
			endpoint := fmt.Sprintf("%s/v1/tools/tts", info.ChannelBaseUrl)
			if request, ok := info.Request.(*dto.DeepSeekTTSRequest); ok && request.WebSocket {
				query := url.Values{}
				if request.VoiceID != "" {
					query.Set("voice_id", request.VoiceID)
				}
				if request.Format != "" {
					query.Set("format", request.Format)
				}
				if request.FilterMarkdown != nil {
					query.Set("filter_markdown", strconv.FormatBool(*request.FilterMarkdown))
				}
				if len(query) > 0 {
					endpoint += "?" + query.Encode()
				}
			}
			return endpoint, nil
		default:
			useBeta := strings.HasSuffix(info.ChannelBaseUrl, "/beta")
			if request, ok := info.Request.(*dto.GeneralOpenAIRequest); ok {
				for _, message := range request.Messages {
					useBeta = useBeta || message.Prefix != nil && *message.Prefix
				}
				for _, tool := range request.Tools {
					useBeta = useBeta || tool.Function.Strict != nil && *tool.Function.Strict
				}
			}
			// Prefix completion and strict function schemas use the provider's
			// Beta route without requiring a separate channel or client base URL.
			if useBeta {
				return fmt.Sprintf("%s/chat/completions", fimBaseUrl), nil
			}
			return fmt.Sprintf("%s/v1/chat/completions", info.ChannelBaseUrl), nil
		}
	}
}

func (a *Adaptor) SetupRequestHeader(c *gin.Context, req *http.Header, info *relaycommon.RelayInfo) error {
	channel.SetupApiRequestHeader(info, c, req)
	if info.RelayFormat == types.RelayFormatClaude {
		// File-backed images require this beta even though most other
		// Anthropic headers are ignored by DeepSeek.
		if beta := strings.Join(c.Request.Header.Values("anthropic-beta"), ","); beta != "" {
			req.Set("anthropic-beta", beta)
		}
	}
	req.Set("Authorization", "Bearer "+info.ApiKey)
	return nil
}

func (a *Adaptor) ConvertOpenAIRequest(c *gin.Context, info *relaycommon.RelayInfo, request *dto.GeneralOpenAIRequest) (any, error) {
	if request == nil {
		return nil, errors.New("request is nil")
	}
	// DeepSeek Chat rejects the developer role; it carries the same
	// instructions as a system message.
	for i := range request.Messages {
		if request.Messages[i].Role == "developer" {
			request.Messages[i].Role = "system"
		}
	}
	request.ReasoningEffort = canonicalEffort(request.ReasoningEffort)
	if err := applyDeepSeekV4OpenAIThinkingSuffix(info, request); err != nil {
		return nil, err
	}
	if request.Model == "deepseek-flash" && request.WebSearchOptions != nil &&
		(len(request.WebSearchOptions.UserLocation) == 0 || string(request.WebSearchOptions.UserLocation) == "null") {
		compatible, hasSearch := true, false
		for _, tool := range request.Tools {
			switch tool.Type {
			case "", "function", "deepseek_read_url":
			case "deepseek_web_search":
				hasSearch = true
			default:
				compatible = false
			}
		}
		if compatible {
			if !hasSearch {
				request.Tools = append(request.Tools, dto.ToolCallRequest{Type: "deepseek_web_search", Native: common.RawMessage(`{"type":"deepseek_web_search"}`)})
			}
			request.WebSearchOptions = nil
		}
	}
	completeDeepSeekThinkingHistory(info, request)
	if stableToolSchemasEnabled(info) {
		for i := range request.Tools {
			tool := &request.Tools[i]
			if tool.Type == "function" && len(tool.Native) == 0 {
				tool.Function.Parameters = stabilizeToolSchema(tool.Function.Parameters)
			}
		}
	}

	return request, nil
}

// DeepSeek requires reasoning_content on every assistant turn in a thinking
// conversation with tools. Other providers may not have returned that field;
// keep any existing reasoning and supply an explicit empty value only when
// none was returned. Raw body passthrough deliberately bypasses this adaptor.
func completeDeepSeekThinkingHistory(info *relaycommon.RelayInfo, request *dto.GeneralOpenAIRequest) {
	if request.ReasoningEffort == "none" {
		return
	}
	modelName := request.Model
	if info != nil && info.ChannelMeta != nil && info.UpstreamModelName != "" {
		modelName = info.UpstreamModelName
	}
	modelName = strings.ToLower(modelName)
	thinkingEnabled := strings.HasPrefix(modelName, "deepseek-v4-") || modelName == "deepseek-flash" || modelName == "deepseek-pro" || modelName == "deepseek-reasoner"
	if len(request.THINKING) > 0 {
		var thinking struct {
			Type string `json:"type"`
		}
		if err := common.Unmarshal(request.THINKING, &thinking); err != nil {
			return
		}
		switch thinking.Type {
		case "enabled":
			thinkingEnabled = true
		case "disabled":
			thinkingEnabled = false
		case "":
			// A null or empty thinking object keeps the provider's default.
		default:
			return
		}
	}
	if !thinkingEnabled {
		return
	}
	hasTools := len(request.Tools) > 0
	if !hasTools {
		for i := range request.Messages {
			message := &request.Messages[i]
			if message.Role == "assistant" && len(message.ParseToolCalls()) > 0 {
				hasTools = true
				break
			}
		}
	}
	if !hasTools {
		return
	}
	for i := range request.Messages {
		message := &request.Messages[i]
		if message.Role == "assistant" && message.ReasoningContent == nil {
			message.ReasoningContent = common.GetPointer(message.GetReasoningContent())
		}
	}
}

func applyDeepSeekV4OpenAIThinkingSuffix(info *relaycommon.RelayInfo, request *dto.GeneralOpenAIRequest) error {
	modelName := request.Model
	if info != nil && info.ChannelMeta != nil && info.UpstreamModelName != "" {
		modelName = info.UpstreamModelName
	}
	baseModel, thinkingType, effort, ok := deepSeekThinking(info, modelName)
	if !ok {
		return nil
	}
	thinking, err := common.Marshal(map[string]string{
		"type": thinkingType,
	})
	if err != nil {
		return fmt.Errorf("error marshalling thinking: %w", err)
	}
	request.Model = baseModel
	request.THINKING = thinking
	request.ReasoningEffort = effort
	if info.ReasoningState() != nil {
		// DeepSeek Chat has no reasoning object; a budget modifier adds one.
		request.Reasoning = nil
	}
	if info != nil {
		if info.ChannelMeta != nil {
			info.UpstreamModelName = baseModel
		}
		info.SetReasoningEffort(deepSeekRunEffort(thinkingType, effort))
	}
	return nil
}

func applyDeepSeekV4ClaudeThinkingSuffix(info *relaycommon.RelayInfo, request *dto.ClaudeRequest) error {
	modelName := request.Model
	if info != nil && info.ChannelMeta != nil && info.UpstreamModelName != "" {
		modelName = info.UpstreamModelName
	}
	baseModel, thinkingType, effort, ok := deepSeekThinking(info, modelName)
	if !ok {
		return nil
	}
	request.Model = baseModel
	request.Thinking = &dto.Thinking{Type: thinkingType}
	// Only effort is set or removed; other output_config members stay raw,
	// which keeps a format schema's property order.
	outputConfig := make(map[string]common.RawMessage)
	if len(request.OutputConfig) > 0 && common.GetJsonType(request.OutputConfig) == "object" {
		if err := common.Unmarshal(request.OutputConfig, &outputConfig); err != nil {
			return fmt.Errorf("invalid output_config: %w", err)
		}
	}
	delete(outputConfig, "effort")
	if effort != "" {
		encodedEffort, err := common.Marshal(effort)
		if err != nil {
			return fmt.Errorf("error marshalling output_config: %w", err)
		}
		outputConfig["effort"] = encodedEffort
	}
	request.OutputConfig = nil
	if len(outputConfig) > 0 {
		encoded, err := common.Marshal(outputConfig)
		if err != nil {
			return fmt.Errorf("error marshalling output_config: %w", err)
		}
		request.OutputConfig = encoded
	}
	if info != nil {
		if info.ChannelMeta != nil {
			info.UpstreamModelName = baseModel
		}
		info.SetReasoningEffort(deepSeekRunEffort(thinkingType, effort))
	}
	return nil
}

func (a *Adaptor) ConvertRerankRequest(c *gin.Context, relayMode int, request dto.RerankRequest) (any, error) {
	return nil, nil
}

func (a *Adaptor) ConvertEmbeddingRequest(c *gin.Context, info *relaycommon.RelayInfo, request dto.EmbeddingRequest) (any, error) {
	//TODO implement me
	return nil, errors.New("not implemented")
}

func (a *Adaptor) ConvertOpenAIResponsesRequest(_ *gin.Context, info *relaycommon.RelayInfo, request dto.OpenAIResponsesRequest) (any, error) {
	applyDeepSeekV4ResponsesThinkingSuffix(info, &request)
	tools, err := normalizeWebTools(request.Model, request.Tools, false)
	if err != nil {
		return nil, err
	}
	request.Tools = tools
	if stableToolSchemasEnabled(info) {
		request.Tools = stabilizeNativeToolSchemas(request.Tools, false)
	}
	return request, nil
}

func applyDeepSeekV4ResponsesThinkingSuffix(info *relaycommon.RelayInfo, request *dto.OpenAIResponsesRequest) {
	modelName := request.Model
	if info != nil && info.ChannelMeta != nil && info.UpstreamModelName != "" {
		modelName = info.UpstreamModelName
	}
	baseModel, thinkingType, effort, ok := deepSeekThinking(info, modelName)
	if !ok {
		if info != nil && request.Reasoning != nil {
			info.SetReasoningEffort(request.Reasoning.Effort)
		}
		return
	}
	if thinkingType == "disabled" {
		effort = "none"
	}
	request.Model = baseModel
	if request.Reasoning == nil && effort != "" {
		request.Reasoning = &dto.Reasoning{}
	}
	if request.Reasoning != nil {
		request.Reasoning.Effort = effort
	}
	if info != nil {
		if info.ChannelMeta != nil {
			info.UpstreamModelName = baseModel
		}
		info.SetReasoningEffort(deepSeekRunEffort(thinkingType, effort))
	}
}

// deepSeekThinking returns the model name to send with DeepSeek's thinking
// switch and effort. An explicit @ modifier (the reasoning state) wins over a
// -none/-low/-max tail, which is still stripped from the name. A budget maps
// to an effort as on other effort-only targets; thinking on or adaptive leaves
// the effort to DeepSeek's default.
func deepSeekThinking(info *relaycommon.RelayInfo, modelName string) (baseModel string, thinkingType string, effort string, ok bool) {
	baseModel = modelName
	if !model_setting.ShouldPreserveThinkingSuffix(modelName) && (info == nil || !model_setting.ShouldPreserveThinkingSuffix(info.OriginModelName)) {
		baseModel, thinkingType, effort, ok = reasoning.ParseDeepSeekV4ThinkingSuffix(modelName)
	}
	state := info.ReasoningState()
	if state == nil {
		return baseModel, thinkingType, effort, ok
	}
	intent := kitreasoning.IntentFromState(state)
	switch runs := kitreasoning.EffectiveEffort(intent); {
	case runs == "":
		return baseModel, thinkingType, effort, ok
	case runs == kitreasoning.EffortNone:
		return baseModel, "disabled", "", true
	case intent.Effort == "" && intent.BudgetTokens == nil:
		return baseModel, "enabled", "", true
	default:
		return baseModel, "enabled", string(runs), true
	}
}

// deepSeekRunEffort is the effort DeepSeek runs: none with thinking off, its
// default high when no effort is sent, and the levels it does not implement
// mapped as DeepSeek maps them (minimal to low, medium and xhigh to high).
func deepSeekRunEffort(thinkingType string, effort string) string {
	switch {
	case thinkingType == "disabled":
		return string(kitreasoning.EffortNone)
	case effort == "" || effort == "medium" || effort == "xhigh":
		return "high"
	case effort == "minimal":
		return "low"
	default:
		return effort
	}
}

func (a *Adaptor) DoRequest(c *gin.Context, info *relaycommon.RelayInfo, requestBody io.Reader) (any, error) {
	response, err := channel.DoApiRequest(a, c, info, requestBody)
	if err == nil && response != nil && response.StatusCode == http.StatusBadRequest &&
		info.RelayMode == constant.RelayModeChatCompletions && info.GetFinalRequestRelayFormat() == types.RelayFormatOpenAI &&
		!info.ChannelSetting.PassThroughBodyEnabled && !model_setting.GetGlobalSettings().PassThroughRequestEnabled &&
		!c.GetBool("deepseek_image_base64_retried") && !c.GetBool("deepseek_output_limit_retried") {
		if body := retryRejectedChatBody(c, response); body != nil {
			_ = response.Body.Close()
			if apiErr := requestplugin.Egress(c, info, body); apiErr != nil {
				return nil, apiErr
			}
			rule := "deepseek_reduce_output_limit"
			if !c.GetBool("deepseek_output_limit_retried") {
				c.Set("deepseek_image_base64_retried", true)
				rule = "deepseek_inline_image"
			}
			service.RequestPolicy(c).AddEvent(service.PolicyEvent{ChannelID: info.ChannelId, Rule: rule,
				Decision: service.PolicyDecision{Action: "rectify", Reason: rule, Source: "deepseek_rectifier_v1"}})
			// Stay inside this attempt: same key, both exchanges traced, one settlement.
			response, err = channel.DoApiRequest(a, c, info, bytes.NewReader(body), c.Request.Context())
		}
		if err == nil && c.Request.Context().Err() != nil {
			if response != nil && response.Body != nil {
				_ = response.Body.Close()
			}
			return nil, c.Request.Context().Err()
		}
	}
	if response != nil {
		c.Set("deepseek_upstream_http_status", response.StatusCode)
	}
	return response, err
}

func (a *Adaptor) DoResponse(c *gin.Context, resp *http.Response, info *relaycommon.RelayInfo) (usage any, err *types.NewAPIError) {
	switch info.RelayFormat {
	case types.RelayFormatClaude:
		adaptor := claude.Adaptor{}
		return adaptor.DoResponse(c, resp, info)
	default:
		adaptor := openai.Adaptor{}
		return adaptor.DoResponse(c, resp, info)
	}
}

func (a *Adaptor) GetModelList() []string {
	return ModelList
}

func (a *Adaptor) GetChannelName() string {
	return ChannelName
}
