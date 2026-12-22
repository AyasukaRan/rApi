package relay

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relay/channel/deepseek"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/QuantumNous/new-api/setting/request_plugin_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type deepSeekResponsesCaptureAdaptor struct {
	deepseek.Adaptor
	body []byte
	url  string
}

func (a *deepSeekResponsesCaptureAdaptor) DoRequest(_ *gin.Context, info *relaycommon.RelayInfo, body io.Reader) (any, error) {
	var err error
	a.url, err = a.GetRequestURL(info)
	if err != nil {
		return nil, err
	}
	a.body, err = io.ReadAll(body)
	if err != nil {
		return nil, err
	}
	return nil, errors.New("captured test request without upstream access")
}

func TestPrepareResponsesRequestDeepSeekEffectiveReasoning(t *testing.T) {
	settings := model_setting.GetGlobalSettings()
	previous := settings.PassThroughRequestEnabled
	t.Cleanup(func() { settings.PassThroughRequestEnabled = previous })
	settings.PassThroughRequestEnabled = false
	const input = `[{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"}]`
	const realReasoning = `{"type":"reasoning","id":"rs_client_history","summary":[],"content":[{"type":"reasoning_text","text":"Existing thoughts"}],"encrypted_content":"opaque","provider_metadata":{"trace_id":"trace-private","number":9007199254740993}}`
	const assistant = `{"role":"assistant","content":"Continue"}`
	const history = `[` + realReasoning + `,{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"Result"},` + assistant + `]`
	const repairedHistory = `[` + realReasoning + `,{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"Result"},{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]},` + assistant + `]`
	for _, tc := range []struct {
		name, effort, override, endpoint         string
		history, wantInput                       string
		passthrough, replaceInput, wantReasoning bool
		globalPassthrough                        bool
	}{
		{name: "override enables thinking", effort: "none", override: "high", wantReasoning: true},
		{name: "override disables thinking", effort: "high", override: "none"},
		{name: "override replaces history", effort: "high", override: "high", history: history, replaceInput: true, wantReasoning: true},
		{name: "override disables repair but keeps existing reasoning", effort: "high", override: "none", history: history, wantInput: history},
		{name: "override enables repair and preserves opaque history", effort: "none", override: "high", history: history, wantInput: repairedHistory},
		{name: "no override", effort: "high", wantReasoning: true},
		{name: "thinking disabled", effort: "none"},
		{name: "third party endpoint", effort: "none", override: "high", endpoint: "https://other.example"},
		{name: "third party endpoint with thinking already enabled", effort: "high", endpoint: "https://other.example"},
		{name: "passthrough bypasses overrides and normalization", effort: "none", override: "high", passthrough: true},
		{name: "global passthrough bypasses normalization", effort: "high", globalPassthrough: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			settings.PassThroughRequestEnabled = tc.globalPassthrough
			endpoint := tc.endpoint
			if endpoint == "" {
				endpoint = "https://API.DEEPSEEK.COM:443/v1"
			}
			requestInput := tc.history
			if requestInput == "" {
				requestInput = input
			}
			raw := `{"model":"deepseek-flash","reasoning":{"effort":"` + tc.effort + `"},"input":` + requestInput + `}`
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(raw))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-flash")
			common.SetContextKey(c, constant.ContextKeyChannelType, constant.ChannelTypeDeepSeek)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, endpoint)
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{PassThroughBodyEnabled: tc.passthrough})
			if tc.override != "" {
				ops := []any{map[string]any{"path": "reasoning.effort", "mode": "set", "value": tc.override}, map[string]any{"path": "vendor_extension", "mode": "set", "value": "preserved"}}
				if tc.replaceInput {
					var replacement any
					require.NoError(t, common.Unmarshal([]byte(input), &replacement))
					ops = append(ops, map[string]any{"path": "input", "mode": "set", "value": replacement})
				}
				common.SetContextKey(c, constant.ContextKeyChannelParamOverride, map[string]any{"operations": ops})
			}
			var req dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal([]byte(raw), &req))
			info := relaycommon.GenRelayInfoResponses(c, &req)
			_, body, closer, apiErr := PrepareResponsesRequest(c, info, &req)
			require.Nil(t, apiErr)
			t.Cleanup(func() { require.NoError(t, closer.Close()) })
			wire, err := io.ReadAll(body)
			require.NoError(t, err)
			assert.Equal(t, requestInput, string(req.Input), "retry input must remain untouched")
			if tc.passthrough || tc.globalPassthrough {
				assert.JSONEq(t, raw, string(wire))
				return
			}
			wantEffort := tc.effort
			if tc.override != "" {
				wantEffort = tc.override
				assert.Equal(t, "preserved", gjson.GetBytes(wire, "vendor_extension").String())
			}
			assert.Equal(t, wantEffort, gjson.GetBytes(wire, "reasoning.effort").String())
			if tc.wantInput != "" {
				assert.JSONEq(t, tc.wantInput, gjson.GetBytes(wire, "input").Raw)
				assert.Equal(t, realReasoning, gjson.GetBytes(wire, "input.0").Raw, "client history identifiers and opaque fields remain byte identical")
			} else if tc.wantReasoning {
				assert.Equal(t, "reasoning", gjson.GetBytes(wire, "input.0.type").String())
				assert.Equal(t, " ", gjson.GetBytes(wire, "input.0.content.0.text").String())
				assert.Equal(t, "function_call", gjson.GetBytes(wire, "input.1.type").String())
			} else {
				assert.JSONEq(t, input, gjson.GetBytes(wire, "input").Raw)
			}
		})
	}
}

func TestClaudeViaResponsesFinalizesDeepSeekAfterOverrides(t *testing.T) {
	const raw = `{"model":"deepseek-flash","messages":[{"role":"assistant","content":[{"type":"tool_use","id":"c1","name":"lookup","input":{}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"c1","content":"Result"}]}]}`
	for _, effort := range []string{"high", "none"} {
		t.Run(effort, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(raw))
			var request dto.ClaudeRequest
			require.NoError(t, common.Unmarshal([]byte(raw), &request))
			before, err := common.Marshal(request)
			require.NoError(t, err)
			info := &relaycommon.RelayInfo{
				RelayMode: relayconstant.RelayModeChatCompletions, RelayFormat: types.RelayFormatClaude,
				RequestURLPath: "/v1/messages", OriginModelName: "deepseek-flash",
				ChannelMeta: &relaycommon.ChannelMeta{
					ChannelType: constant.ChannelTypeDeepSeek, ChannelBaseUrl: "https://api.deepseek.com",
					UpstreamModelName: "deepseek-flash",
					ParamOverride: map[string]any{"operations": []any{
						map[string]any{"path": "reasoning.effort", "mode": "set", "value": effort},
					}},
				},
			}
			adaptor := &deepSeekResponsesCaptureAdaptor{}
			adaptor.Init(info)
			_, apiErr := textRequestViaResponses(c, info, adaptor, &request)
			require.NotNil(t, apiErr)
			require.Equal(t, types.ErrorCodeDoRequestFailed, apiErr.GetErrorCode())
			require.NotEmpty(t, adaptor.body)
			assert.Equal(t, "https://api.deepseek.com/responses", adaptor.url)
			assert.Equal(t, effort, gjson.GetBytes(adaptor.body, "reasoning.effort").String())
			if effort == "none" {
				assert.Equal(t, "function_call", gjson.GetBytes(adaptor.body, "input.0.type").String())
			} else {
				assert.Equal(t, "reasoning", gjson.GetBytes(adaptor.body, "input.0.type").String())
				assert.Equal(t, " ", gjson.GetBytes(adaptor.body, "input.0.content.0.text").String())
				assert.Equal(t, "function_call", gjson.GetBytes(adaptor.body, "input.1.type").String())
			}
			after, err := common.Marshal(request)
			require.NoError(t, err)
			assert.Equal(t, before, after)
			assert.Equal(t, relayconstant.RelayModeChatCompletions, info.RelayMode)
			assert.Equal(t, "/v1/messages", info.RequestURLPath)
		})
	}
}

// finalizedEgressPlugin rejects a body whose first input item is reasoning,
// which only the DeepSeek finalizer adds to the test request.
const finalizedEgressPlugin = `export const meta = {apiVersion: 1, key: "rp-finalized-egress", name: "Finalized egress", version: "1.0.0", author: {name: "Test"}};
export function egress(ctx, req) {
  const input = req.body && req.body.input;
  if (Array.isArray(input) && input.length && input[0].type === "reasoning") {
    return {action: "reject", code: "finalized.seen", message: "Egress saw the finalized body"};
  }
  return {action: "continue"};
}`

func TestPrepareResponsesRequestEgressReadsTheFinalizedBody(t *testing.T) {
	settings := model_setting.GetGlobalSettings()
	previous := settings.PassThroughRequestEnabled
	t.Cleanup(func() { settings.PassThroughRequestEnabled = previous })
	settings.PassThroughRequestEnabled = false
	require.NoError(t, i18n.Init())
	plugin, err := jsplugin.DefaultRegistry.Register(finalizedEgressPlugin, jsplugin.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = jsplugin.DefaultRegistry.Unregister(plugin.Meta.Key) })
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{request_plugin_setting.InstancesOption: `[{"id":"fe","name":"Finalized","plugin":"rp-finalized-egress","enabled":true,"global":true}]`}))
	t.Cleanup(func() {
		require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{request_plugin_setting.InstancesOption: "[]"}))
	})

	for _, converted := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "converted"}[converted], func(t *testing.T) {
			raw := `{"model":"deepseek-flash","reasoning":{"effort":"high"},"input":[{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"}]}`
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(raw))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-flash")
			common.SetContextKey(c, constant.ContextKeyChannelType, constant.ChannelTypeDeepSeek)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, "https://api.deepseek.com")
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{})
			_, _, ingressErr := requestplugin.Ingress(c, types.RelayFormatOpenAIResponses)
			require.Nil(t, ingressErr)
			var req dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal([]byte(raw), &req))
			info := relaycommon.GenRelayInfoResponses(c, &req)
			var apiErr *types.NewAPIError
			if converted {
				info.InitChannelMeta(c)
				adaptor := &deepSeekResponsesCaptureAdaptor{}
				adaptor.Init(info)
				_, apiErr = relayResponsesRequest(c, info, adaptor, &req, false)
				assert.Empty(t, adaptor.body, "egress rejection must precede DoRequest")
			} else {
				_, _, closer, prepareErr := PrepareResponsesRequest(c, info, &req)
				apiErr = prepareErr
				if closer != nil {
					t.Cleanup(func() { _ = closer.Close() })
				}
			}
			require.NotNil(t, apiErr, "egress must read the reasoning item the finalizer added")
			assert.Equal(t, types.ErrorCodeRequestRejected, apiErr.GetErrorCode())
		})
	}
}

func TestDeepSeekRectificationSafeRepresentations(t *testing.T) {
	const summary = `{"type":"reasoning","summary":[{"type":"summary_text","text":"Known summary"}]}`
	const call = `{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{\"n\":9007199254740993}"}`
	const output = `{"type":"function_call_output","call_id":"c1","output":"Result"}`
	const pair = `[` + call + `,` + output + `]`
	for _, tc := range []struct {
		name, fields, want string
		responses          bool
		rules              []string
	}{
		{name: "plain reasoning summary", fields: `"messages":[{"role":"assistant","content":[` + summary + `,{"type":"text","text":"Answer"}]}]`, want: `"messages":[{"role":"assistant","content":[{"type":"text","text":"Answer"}],"reasoning_content":"Known summary"}]`, rules: []string{"deepseek_plain_reasoning_summary"}},
		{name: "mixed content after object", fields: `"messages":[{"role":"user","content":[{"type":"text","text":"First"},"Second",{"type":"image_url","image_url":{"url":"https://example.test/image.png"}},"Third\n\"quoted\""]}]`, want: `"messages":[{"role":"user","content":[{"type":"text","text":"First"},{"type":"text","text":"Second"},{"type":"image_url","image_url":{"url":"https://example.test/image.png"}},{"type":"text","text":"Third\n\"quoted\""}]}]`, rules: []string{"deepseek_string_content"}},
		{name: "summary and string content", fields: `"messages":[{"role":"assistant","content":[` + summary + `,"Answer"],"reasoning_content":""}]`, want: `"messages":[{"role":"assistant","content":[{"type":"text","text":"Answer"}],"reasoning_content":"Known summary"}]`, rules: []string{"deepseek_plain_reasoning_summary", "deepseek_string_content"}},
		{name: "signed summary stays intact", fields: `"messages":[{"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"Known","signature":"opaque"}]}]}]`},
		{name: "opaque block stays intact", fields: `"messages":[{"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"Known"}],"encrypted_content":"opaque"}]}]`},
		{name: "existing reasoning is not replaced", fields: `"messages":[{"role":"assistant","content":[` + summary + `],"reasoning_content":"Existing"}]`},
		{name: "other reasoning field is not replaced", fields: `"messages":[{"role":"assistant","content":[` + summary + `],"reasoning":null}]`},
		{name: "duplicate content type stays ambiguous", fields: `"messages":[{"role":"assistant","content":[{"type":"text","type":"reasoning","text":"Opaque"},` + summary + `]}]`},
		{name: "three reasoning blocks remain ambiguous", fields: `"messages":[{"role":"assistant","content":[` + summary + `,` + summary + `,` + summary + `]}]`},
		{name: "multiple summary parts stay intact", fields: `"messages":[{"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"One"},{"type":"summary_text","text":"Two"}]}]}]`},
		{name: "duplicate message fields stay intact", fields: `"messages":[{"role":"assistant","role":"user","content":[` + summary + `]}]`},
		{name: "duplicate summary fields stay intact", fields: `"messages":[{"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"One","text":"Two"}]}]}]`},
		{name: "unknown summary field stays intact", fields: `"messages":[{"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"One","provider_data":7}]}]}]`},
		{name: "user reasoning stays intact", fields: `"messages":[{"role":"user","content":[` + summary + `]}]`},
		{name: "empty string separator", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":""},` + output + `]`, want: `"input":` + pair, rules: []string{"deepseek_empty_tool_separator"}},
		{name: "empty array separator", responses: true, fields: `"input":[` + call + `,{"type":"message","role":"assistant","content":[]},` + output + `]`, want: `"input":` + pair, rules: []string{"deepseek_empty_tool_separator"}},
		{name: "empty output text separator", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":[{"type":"output_text","text":""}]},` + output + `]`, want: `"input":` + pair, rules: []string{"deepseek_empty_tool_separator"}},
		{name: "whitespace assistant is meaningful", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":" "},` + output + `]`},
		{name: "identified assistant stays intact", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":"","id":"msg1"},` + output + `]`},
		{name: "null assistant stays intact", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":null},` + output + `]`},
		{name: "missing content stays intact", responses: true, fields: `"input":[` + call + `,{"role":"assistant"},` + output + `]`},
		{name: "unknown content fields stay intact", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":[{"type":"output_text","text":"","annotations":[]}]},` + output + `]`},
		{name: "duplicate call remains ambiguous", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":""},` + output + `,` + call + `]`},
		{name: "duplicate output remains ambiguous", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":""},` + output + `,` + output + `]`},
		{name: "mismatched tool remains unchanged", responses: true, fields: `"input":[` + call + `,{"role":"assistant","content":""},{"type":"function_call_output","call_id":"c2","output":"Result"}]`},
		{name: "numeric output id is not an association", responses: true, fields: `"input":[{"type":"function_call","call_id":"1","name":"lookup","arguments":"{}"},{"role":"assistant","content":[{"type":"output_text","text":""}]},{"type":"function_call_output","call_id":1,"output":"Result"}]`},
		{name: "off mode untouched", fields: `"reasoning_effort":"off","thinking":false,"messages":[{"role":"user","content":"Hello"}]`},
		{name: "empty assistant placeholder", fields: `"messages":[{"role":"assistant","content":[{"type":"text"}]}]`, want: `"messages":[{"role":"assistant","content":[{"type":"text","text":""}]}]`, rules: []string{"deepseek_empty_assistant_text"}},
		{name: "missing user text untouched", fields: `"messages":[{"role":"user","content":[{"type":"text"}]}]`},
		{name: "explicit null stays null", fields: `"messages":[{"role":"assistant","content":[{"type":"text","text":null}]}]`},
		{name: "signed text stays intact", fields: `"messages":[{"role":"assistant","content":[{"type":"text","signature":"opaque"}]}]`},
		{name: "responses off", responses: true, fields: `"reasoning":{"effort":"off"},"input":[]`, want: `"reasoning":{"effort":"none"},"input":[]`, rules: []string{"deepseek_thinking_alias"}},
		{name: "chat effort disabled", fields: `"reasoning_effort":"disabled","messages":[]`, want: `"reasoning_effort":"none","messages":[]`, rules: []string{"deepseek_thinking_alias"}},
		{name: "chat thinking none", fields: `"thinking":{"type":"none"},"messages":[]`, want: `"thinking":{"type":"disabled"},"messages":[]`, rules: []string{"deepseek_thinking_alias"}},
		{name: "conflicting effort", fields: `"reasoning_effort":"high","thinking":{"type":"off"},"messages":[]`},
		{name: "budget preserved", fields: `"thinking":{"type":"off","budget_tokens":1024},"messages":[]`},
		{name: "unknown effort", fields: `"reasoning_effort":"bogus","messages":[]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const prefix = `{"model":"deepseek-flash","max_tokens":4096,"max_completion_tokens":0,"max_output_tokens":128,"n":0,"temperature":0.0,"top_p":0,"stream":false,"parallel_tool_calls":false,"vendor":{"value":9007199254740993},"tools":[{"type":"function","function":{"name":"lookup","parameters":{"type":"object"}}}],`
			raw := []byte(prefix + tc.fields + `}`)
			original := append([]byte(nil), raw...)
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelId: 2}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			format := types.RelayFormatOpenAI
			if tc.responses {
				format = types.RelayFormatOpenAIResponses
			}
			got := deepseek.RectifyRequest(c, info, raw, format)
			assert.Equal(t, original, raw, "the replay input is never mutated")
			if tc.want == "" {
				assert.Equal(t, original, got)
			} else {
				assert.JSONEq(t, prefix+tc.want+`}`, string(got))
				for _, field := range []string{"model", "max_tokens", "max_completion_tokens", "max_output_tokens", "n", "temperature", "top_p", "stream", "parallel_tool_calls", "vendor", "tools"} {
					assert.Equal(t, gjson.GetBytes(original, field).Raw, gjson.GetBytes(got, field).Raw, field)
				}
			}
			var rules []string
			for _, event := range service.RequestPolicy(c).Events() {
				rules = append(rules, event.Rule)
			}
			assert.Equal(t, tc.rules, rules, "the audit records rule names only")
			assert.Equal(t, got, deepseek.RectifyRequest(nil, info, got, format), "rectification is idempotent")
			if tc.responses && tc.want != "" && strings.Contains(tc.want, call) {
				assert.Equal(t, call, gjson.GetBytes(got, "input.0").Raw)
				assert.Equal(t, output, gjson.GetBytes(got, "input.1").Raw)
			}
		})
	}
}

func TestDeepSeekRectificationBypass(t *testing.T) {
	const request = `{"messages":[{"role":"user","content":["Hello"]}]}`
	const interrupted = `{"input":[{"type":"function_call","call_id":"c"},{"role":"user","content":"Stop"},{"type":"function_call_output","call_id":"c","output":"Aborted"}]}`
	for _, tc := range []struct {
		name                          string
		channel                       int
		format                        types.RelayFormat
		raw                           string
		passthrough, canceled, noInfo bool
	}{
		{name: "other provider", channel: constant.ChannelTypeOpenAI},
		{name: "responses other provider", channel: constant.ChannelTypeOpenAI, format: types.RelayFormatOpenAIResponses, raw: interrupted},
		{name: "responses channel passthrough", passthrough: true, format: types.RelayFormatOpenAIResponses, raw: interrupted},
		{name: "responses canceled", canceled: true, format: types.RelayFormatOpenAIResponses, raw: interrupted},
		{name: "missing metadata", noInfo: true},
		{name: "channel passthrough", passthrough: true},
		{name: "canceled request", canceled: true},
		{name: "different format", format: types.RelayFormatGemini},
		{name: "invalid JSON", raw: `{"messages":[{"content":["Hello"]}]`},
		{name: "duplicate top level field", raw: `{"messages":[{"role":"user","content":["Hello"]}],"messages":[]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			channel := tc.channel
			if channel == 0 {
				channel = constant.ChannelTypeDeepSeek
			}
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: channel, ChannelSetting: dto.ChannelSettings{PassThroughBodyEnabled: tc.passthrough}}}
			if tc.noInfo {
				info = nil
			}
			format := tc.format
			if format == "" {
				format = types.RelayFormatOpenAI
			}
			raw := tc.raw
			if raw == "" {
				raw = request
			}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			if tc.canceled {
				ctx, cancel := context.WithCancel(c.Request.Context())
				cancel()
				c.Request = c.Request.WithContext(ctx)
			}
			assert.Equal(t, []byte(raw), deepseek.RectifyRequest(c, info, []byte(raw), format))
			assert.Empty(t, service.RequestPolicy(c).Events())
		})
	}
}

// Reproduce the structure of a long tool conversation without any user data.
// Both routes must retain the same assistant/tool associations and summaries.
func TestDeepSeekRectificationLongToolHistory(t *testing.T) {
	const summary = `{"type":"reasoning","summary":[{"type":"summary_text","signature":"","text":"review\\path\n摘要"}]}`
	messages := []string{`{"role":"system","content":"Review"}`, `{"role":"user","content":"Check"}`}
	for i := range 71 {
		content := `"done"`
		if i < 54 {
			content = "[" + summary + "]"
		} else if i < 60 {
			content = "[" + summary + `,{"type":"text","text":"ok"}]`
		}
		messages = append(messages, fmt.Sprintf(`{"role":"assistant","content":%s,"tool_calls":[{"id":"c%d","type":"function","function":{"name":"check","arguments":"{}"}}]}`, content, i),
			fmt.Sprintf(`{"role":"tool","tool_call_id":"c%d","content":"%s"}`, i, strings.Repeat(`line\n`, 1150)))
	}
	messages = append(messages, `{"role":"user","content":"One more"}`, `{"role":"assistant","content":"ok"}`)
	raw := `{"model":"deepseek-flash","messages":[` + strings.Join(messages, ",") + `],"stream":true,"temperature":0}`
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelId: 2, UpstreamModelName: "deepseek-flash"}, RelayMode: relayconstant.RelayModeChatCompletions, RelayFormat: types.RelayFormatOpenAI}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	var source dto.GeneralOpenAIRequest
	require.NoError(t, common.UnmarshalJsonStr(raw, &source))
	require.Len(t, source.Messages, 146)
	req, err := common.DeepCopy(&source)
	require.NoError(t, err)
	converted, err := (&deepseek.Adaptor{}).ConvertOpenAIRequest(c, info, req)
	require.NoError(t, err)
	before, err := common.Marshal(converted)
	require.NoError(t, err)
	policy := service.RequestPolicy(c)
	policy.AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
	require.True(t, deepseek.RectifyChatMessages(c, info, req))
	after, err := common.Marshal(converted)
	require.NoError(t, err)
	require.JSONEq(t, string(deepseek.RectifyRequest(nil, info, before, types.RelayFormatOpenAI)), string(after))
	events := policy.Events()
	require.Len(t, events, 2)
	require.NotNil(t, events[0].Rectification)
	assert.Equal(t, "messages", events[0].Rectification.Path)
	assert.Equal(t, 60, events[0].Rectification.Summaries)
	assert.Empty(t, events[0].Rectification.SkipReason)
	assert.Equal(t, "deepseek_plain_reasoning_summary", events[1].Rule)
	assert.Equal(t, "0", gjson.GetBytes(after, "temperature").Raw)
	for i := range 60 {
		msg := req.Messages[2+2*i]
		assert.Equal(t, "review\\path\n摘要", msg.GetReasoningContent())
		assert.Equal(t, source.Messages[2+2*i].ToolCalls, msg.ToolCalls)
		assert.Equal(t, source.Messages[3+2*i].Content, req.Messages[3+2*i].Content)
		if i < 54 {
			assert.Equal(t, []any{}, msg.Content)
		} else {
			assert.Len(t, msg.Content, 1)
		}
	}
	assert.Nil(t, source.Messages[2].ReasoningContent)
	assert.Len(t, source.Messages[2].Content, 1)
	require.True(t, deepseek.RectifyChatMessages(nil, info, req))
	again, err := common.Marshal(req)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(after, again))
}

func TestDeepSeekRectificationProtectedHistory(t *testing.T) {
	const raw = `{"messages":[
 {"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"signed","signature":"opaque"}]}]},
 {"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"protected"}],"encrypted_content":"opaque"}]},
 {"role":"assistant","reasoning_content":"existing","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"new"}]}]},
 {"role":"assistant","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"one"}]},{"type":"reasoning","summary":[{"type":"summary_text","text":"two"}]}]},
 {"role":"user","content":[{"type":"reasoning","summary":[{"type":"summary_text","text":"quoted"}]}]}
 ]}`
	var req dto.GeneralOpenAIRequest
	require.NoError(t, common.UnmarshalJsonStr(raw, &req))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	policy := service.RequestPolicy(c)
	policy.AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	before, err := common.Marshal(req)
	require.NoError(t, err)
	require.True(t, deepseek.RectifyChatMessages(c, info, &req))
	after, err := common.Marshal(req)
	require.NoError(t, err)
	assert.JSONEq(t, string(before), string(after))
	events := policy.Events()
	require.Len(t, events, 1)
	require.NotNil(t, events[0].Rectification)
	assert.Equal(t, 5, events[0].Rectification.Preserved)
	assert.Equal(t, "ambiguous_or_protected", events[0].Rectification.SkipReason)
}

func TestDeepSeekRectificationFinalChatWire(t *testing.T) {
	service.InitHttpClient()
	settings := model_setting.GetGlobalSettings()
	previous := *settings
	t.Cleanup(func() { *settings = previous })
	settings.ChatCompletionsToResponsesPolicy = model_setting.ChatCompletionsToResponsesPolicy{}
	const raw = `{"model":"deepseek-flash","stream":true,"max_tokens":256,"temperature":0,"messages":[{"role":"assistant","content":[{"type":"text","text":"First"},"Second",{"type":"reasoning","summary":[{"type":"summary_text","text":"Known summary"}]}]}]}`
	for _, tc := range []struct {
		name                              string
		channel                           int
		globalPass, channelPass, override bool
	}{
		{name: "DeepSeek final wire", channel: constant.ChannelTypeDeepSeek},
		{name: "DeepSeek override before rectification", channel: constant.ChannelTypeDeepSeek, override: true},
		{name: "other channel unchanged", channel: constant.ChannelTypeOpenAI},
		{name: "global passthrough unchanged", channel: constant.ChannelTypeDeepSeek, globalPass: true},
		{name: "channel passthrough unchanged", channel: constant.ChannelTypeDeepSeek, channelPass: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			received := make(chan []byte, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				received <- wire
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"message":"fixture stops before accounting","type":"invalid_request_error"}}`)
			}))
			t.Cleanup(server.Close)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(raw))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyChannelType, tc.channel)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, server.URL)
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-flash")
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{PassThroughBodyEnabled: tc.channelPass})
			request := &dto.GeneralOpenAIRequest{}
			require.NoError(t, common.UnmarshalJsonStr(raw, request))
			info := &relaycommon.RelayInfo{IsStream: true, OriginModelName: "deepseek-flash", RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions, RequestURLPath: "/v1/chat/completions", Request: request}
			if tc.override {
				common.SetContextKey(c, constant.ContextKeyChannelParamOverride, map[string]any{"operations": []any{
					map[string]any{"path": "messages.0.content.2.summary.0.text", "mode": "set", "value": "Changed by override"},
				}})
			}
			service.RequestPolicy(c).AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
			settings.PassThroughRequestEnabled = tc.globalPass
			apiErr := TextHelper(c, info)
			require.NotNil(t, apiErr)
			require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
			var wire []byte
			select {
			case wire = <-received:
			default:
				t.Fatal("isolated fixture did not receive request")
			}
			want := gjson.Get(raw, "messages").Raw
			if tc.channel == constant.ChannelTypeDeepSeek && !tc.globalPass && !tc.channelPass {
				want = `[{"role":"assistant","content":[{"type":"text","text":"First"},{"type":"text","text":"Second"}],"reasoning_content":"Known summary"}]`
			}
			stats := service.RequestPolicy(c).Events()[0].Rectification
			switch {
			case tc.override:
				require.NotNil(t, stats)
				assert.Equal(t, "messages_updated", stats.Path)
				assert.Equal(t, 1, stats.Summaries)
				want = strings.Replace(want, "Known summary", "Changed by override", 1)
			case tc.channel == constant.ChannelTypeDeepSeek && !tc.globalPass && !tc.channelPass:
				require.NotNil(t, stats)
				assert.Equal(t, "messages", stats.Path)
				assert.Equal(t, 1, stats.Summaries)
				assert.Equal(t, 1, stats.Strings)
			default:
				assert.Nil(t, stats)
			}
			assert.JSONEq(t, want, gjson.GetBytes(wire, "messages").Raw)
			assert.Equal(t, "256", gjson.GetBytes(wire, "max_tokens").Raw)
			assert.Equal(t, "0", gjson.GetBytes(wire, "temperature").Raw)
			after, err := common.Marshal(request)
			require.NoError(t, err)
			assert.JSONEq(t, gjson.Get(raw, "messages.0.content").Raw, gjson.GetBytes(after, "messages.0.content").Raw)
		})
	}
}

func TestDeepSeekRectificationInterruptedTool(t *testing.T) {
	const call = `{"type":"function_call","name":"write_stdin","call_id":"tool_1","arguments":"{\"n\":9007199254740993}","status":"completed"}`
	const first = `{"type":"message","role":"user","id":"msg_1","content":[{"type":"input_text","text":"Stop ☃"}]}`
	const second = `{"role":"user","content":"Then continue","extra":9007199254740993}`
	const result = `{"id":"item_1","type":"function_call_output","call_id":"tool_1","output":"aborted by user"}`
	const escaped = `{"type":"function_call_output","call_id":"tool_\u0031","output":"aborted"}`
	const interrupted = call + "," + first + "," + result
	const repaired = call + "," + result + "," + first
	const parallel = `{"type":"function_call","name":"other","call_id":"tool_2","arguments":"{}"}`
	const priorOutput = `{"type":"function_call_output","name":"unrelated","output":"previous"}`
	const nextResult = `{"type":"function_call_output","call_id":"tool_2","output":[]}`
	payload := strings.Repeat(`工具输出\n\"call_id\":\"tool_1\"\\`, 64)
	longCall := `{"arguments":"` + payload + `","type":"function_call","call_id":"tool_1","name":"write_stdin"}`
	wideOutput := `{"extra":"` + payload + `","type":"function_call_output","call_id":"tool_1","output":"result"}`
	longOutput := `{"call_id":"tool_1","output":"` + payload + `","type":"function_call_output"}`
	arrayOutput := `{"type":"function_call_output","output" : [{"type":"input_text","text":"` + payload + `"}],"call_id":"tool_1"}`
	const start = " \n" + `{"model":"deepseek-flash","temperature":0.0,"stream":false,"input":[ `
	const end = ` ],"opaque":{"value":9007199254740993}}`
	for _, tc := range []struct {
		name, items, want string
	}{
		{"interrupted with one user", interrupted, repaired},
		{"long arguments and metadata", longCall + "," + first + "," + wideOutput, longCall + "," + wideOutput + "," + first},
		{"escaped output before type", call + "," + first + "," + longOutput, call + "," + longOutput + "," + first},
		{"large array result", call + "," + first + "," + arrayOutput, call + "," + arrayOutput + "," + first},
		{"oversized non-result", call + "," + first + `,{"type":"function_call_output","output":{"text":"` + payload + `"},"call_id":"tool_1"}`, ""},
		{"duplicate id after long output", call + "," + first + "," + strings.TrimSuffix(longOutput, "}") + `,"call_id":"other"}`, ""},
		{"long result without output", call + "," + first + `,{"type":"function_call_output","data":"` + payload + `","call_id":"tool_1"}`, ""},
		{"preserve whitespace and multiple users", call + ",\n " + first + ", " + second + ",\t" + result, call + ",\n " + result + ",\t" + first + ", " + second},
		{"independent pairs", priorOutput + "," + interrupted + "," + parallel + "," + second + "," + nextResult, priorOutput + "," + repaired + "," + parallel + "," + nextResult + "," + second},
		{"no return", call + "," + first, ""},
		{"numeric id", strings.ReplaceAll(interrupted, `"tool_1"`, `1`), ""},
		{"blank id", strings.ReplaceAll(interrupted, `"tool_1"`, `"  "`), ""},
		{"missing result value", strings.ReplaceAll(interrupted, `"aborted by user"`, `null`), ""},
		{"no message body", call + `,{"role":"user"},` + result, ""},
		{"escaped matching id", call + "," + first + "," + escaped, call + "," + escaped + "," + first},
		{"duplicate escaped id", interrupted + `,{"type":"function_call","call_id":"other","call_\u0069d":"tool_1"}`, ""},
		{"duplicate result field", call + "," + first + `,{"type":"function_call_output","call_id":"tool_1","output":"aborted","output":"ok"}`, ""},
		{"ambiguous call type", `{"type":"function_call","type":"custom_tool_call","call_id":"tool_1"},` + first + "," + result, ""},
		{"custom call", `{"type":"custom_tool_call","call_id":"tool_1"},` + first + "," + result, ""},
		{"duplicate id in later item", interrupted + `,{"type":"function_call","call_id":"other","call_id":"tool_1"}`, ""},
		{"assistant boundary", call + `,{"role":"assistant","content":"meaningful"},` + result, ""},
		{"no output field", call + "," + first + `,{"type":"function_call_output","call_id":"tool_1"}`, ""},
		{"mismatched return", call + "," + first + "," + nextResult, ""},
		{"duplicate call after pair", interrupted + "," + call, ""},
		{"duplicate result before pair", result + "," + interrupted, ""},
		{"duplicate id field", call + "," + first + `,{"type":"function_call_output","call_id":"tool_1","call_id":"different","output":"x"}`, ""},
		{"duplicate role", call + `,{"type":"message","role":"user","role":"system","content":"x"},` + result, ""},
		{"parallel calls", parallel + "," + interrupted + "," + nextResult, ""},
		{"cannot cross reasoning", call + "," + first + `,{"type":"reasoning","summary":[]},` + result, ""},
		{"cannot cross system", call + `,{"role":"system","content":"rules"},` + result, ""},
		{"cannot cross developer", call + `,{"role":"developer","content":"rules"},` + result, ""},
		{"wrong type with user role", call + `,{"type":"item_reference","role":"user","content":"x"},` + result, ""},
		{"unrelated result between", call + "," + first + "," + nextResult + "," + result, ""},
		{"invalid JSON", interrupted + ",", ""},
		{"already paired", repaired, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelId: 2}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			raw := []byte(start + tc.items + end)
			got := deepseek.RectifyRequest(c, info, raw, types.RelayFormatOpenAIResponses)
			require.Equal(t, start+tc.items+end, string(raw))
			events := service.RequestPolicy(c).Events()
			if tc.want == "" {
				assert.Equal(t, raw, got)
				assert.Empty(t, events)
				return
			}
			require.Equal(t, start+tc.want+end, string(got))
			assert.Equal(t, got, deepseek.RectifyRequest(nil, info, got, types.RelayFormatOpenAIResponses))
			require.Len(t, events, 1)
			assert.Equal(t, "deepseek_tool_output_order", events[0].Rule)
			assert.Equal(t, "rectify", events[0].Decision.Action)
			assert.Equal(t, 2, events[0].ChannelID)
		})
	}
}

func TestDeepSeekAssistantBetweenCallsAndOutputs(t *testing.T) {
	const first = `{"type":"function_call","name":"a","arguments":"{}","call_id":"a"}`
	const second = `{"type":"function_call","name":"b","arguments":"{}","call_id":"b"}`
	const comment = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Checking both."}]}`
	const one = `{"type":"function_call_output","call_id":"a","output":"first"}`
	const two = `{"type":"function_call_output","call_id":"b","output":"second"}`
	const pair = first + "," + comment + "," + one
	const parallel = first + "," + second + "," + comment + "," + two + "," + one
	for _, tc := range []struct{ name, input, want string }{
		{"interrupted", pair, comment + "," + first + "," + one},
		{"parallel results in reverse order", parallel, comment + "," + first + "," + second + "," + two + "," + one},
		{"missing result", first + "," + second + "," + comment + "," + one, ""},
		{"duplicate call", first + "," + pair, ""},
		{"out of scope result", first + "," + comment + "," + two, ""},
		{"extra result", pair + "," + two, ""},
		{"reasoning boundary", first + `,{"type":"reasoning"},` + comment + "," + one, ""},
		{"incomplete call", strings.Replace(pair, `"name":"a",`, `"status":"in_progress",`, 1), ""},
		{"unknown call field", strings.Replace(pair, `"name":"a"`, `"name":"a","state":"opaque"`, 1), ""},
		{"unknown output field", strings.Replace(pair, `"output":"first"`, `"output":"first","encrypted_content":"opaque"`, 1), ""},
		{"protected message", strings.Replace(pair, `"text":`, `"annotations":[],"text":`, 1), ""},
		{"identified message", strings.Replace(pair, `"role":`, `"id":"persistent","role":`, 1), ""},
		{"duplicate nested key", strings.Replace(pair, `"text":`, `"text":"lost","text":`, 1), ""},
		{"invalid result", strings.Replace(pair, `"first"`, `null`, 1), ""},
		{"stateful", pair, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prefix := `{"model":"deepseek-flash","reasoning":{"effort":"none"},"opaque":9007199254740993,"input":[`
			if tc.name == "stateful" {
				prefix = `{"previous_response_id":"x",` + prefix[1:]
			}
			body := []byte(prefix + tc.input + "]}")
			before := bytes.Clone(body)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelId: 2}}
			a := &deepseek.Adaptor{}
			out, err := a.FinalizeResponsesRequest(c, info, body)
			require.NoError(t, err)
			want := tc.want
			if want == "" {
				want = tc.input
				assert.Empty(t, service.RequestPolicy(c).Events())
			} else {
				events := service.RequestPolicy(c).Events()
				require.Len(t, events, 1)
				assert.Equal(t, "deepseek_assistant_tool_order", events[0].Rule)
			}
			assert.Equal(t, prefix+want+"]}", string(out))
			assert.Equal(t, before, body)
			obj := dto.OpenAIResponsesRequest{}
			require.NoError(t, common.Unmarshal(body, &obj))
			original := bytes.Clone(obj.Input)
			fixed, err := a.FinalizeResponsesObject(nil, info, obj)
			require.NoError(t, err)
			assert.Equal(t, "["+want+"]", string(fixed.Input))
			assert.Equal(t, string(original), string(obj.Input))
			again, err := a.FinalizeResponsesRequest(nil, info, out)
			require.NoError(t, err)
			assert.Equal(t, out, again)
		})
	}
}

func TestDeepSeekChatToolResultAfterUser(t *testing.T) {
	const call = `{"role":"assistant","content":null,"tool_calls":[{"id":"lookup_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]}`
	const user = `{"role":"user","content":[{"type":"text","text":"Continue"}]}`
	const image = `{"role":"user","content":[{"type":"image_url","image_url":{"url":"https://example.invalid/synthetic.png","detail":"auto"}}]}`
	const output = `{"role":"tool","content":"original","tool_call_id":"lookup_1"}`
	const prefix = `{"messages":[`
	const interrupted = call + "," + user + "," + output
	for _, tc := range []struct{ name, turns, want string }{
		{"complete pair", interrupted, call + "," + output + "," + user},
		{"intervening image is preserved", call + "," + image + "," + output, call + "," + output + "," + image},
		{"no output", call + "," + user, ""},
		{"non-function call", strings.Replace(interrupted, `"type":"function"`, `"type":"custom"`, 1), ""},
		{"missing function", strings.Replace(interrupted, `"function":{"name":"lookup","arguments":"{}"}`, `"function":null`, 1), ""},
		{"duplicate call key", strings.Replace(interrupted, `"id":"lookup_1"`, `"id":"lookup_1","id":"lookup_1"`, 1), ""},
		{"mismatch", call + "," + user + "," + strings.Replace(output, "lookup_1", "other", 1), ""},
		{"duplicate ID", interrupted + "," + call + "," + output, ""},
		{"system", strings.Replace(interrupted, `"user"`, `"system"`, 1), ""},
		{"parallel", strings.Replace(interrupted, `"tool_calls":[`, `"tool_calls":[{"id":"other"},`, 1), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
			in := []byte(prefix + tc.turns + "]}")
			want := tc.want
			if want == "" {
				want = tc.turns
			}
			got := deepseek.RectifyRequest(nil, info, in, types.RelayFormatOpenAI)
			assert.Equal(t, prefix+want+"]}", string(got))
			var req dto.GeneralOpenAIRequest
			require.NoError(t, common.Unmarshal(in, &req))
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			require.True(t, deepseek.RectifyChatMessages(c, info, &req))
			wire, err := common.Marshal(req.Messages)
			require.NoError(t, err)
			assert.JSONEq(t, "["+want+"]", string(wire))
			if tc.want != "" {
				events := service.RequestPolicy(c).Events()
				require.Len(t, events, 1)
				assert.Equal(t, "deepseek_chat_tool_order", events[0].Rule)
			} else {
				assert.Empty(t, service.RequestPolicy(c).Events())
			}
		})
	}
}

func TestDeepSeekRectificationModes(t *testing.T) {
	const request = `{"input":[{"type":"function_call","call_id":"a","name":"lookup","arguments":"{}"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"one"}]},{"type":"function_call_output","call_id":"a","output":"answer"}]}`
	for _, tc := range []struct{ name, mode, enabled, action string }{
		{"disabled", "off", "true", ""}, {"observe", "observe", "true", "observe"}, {"enabled", "apply", "true", "rectify"}, {"all disabled", "apply", "false", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
			p, err := model.BuildRequestPolicy(map[string]string{"rectification.enabled": tc.enabled, "rectification.deepseek_assistant_tool_order": tc.mode})
			require.NoError(t, err)
			service.RequestPolicy(c).Rectification = p.Rectification
			out := deepseek.RectifyRequest(c, info, []byte(request), types.RelayFormatOpenAIResponses)
			if tc.action == "rectify" {
				assert.Equal(t, "message", gjson.GetBytes(out, "input.0.type").Str)
			} else {
				assert.Equal(t, request, string(out))
			}
			events := service.RequestPolicy(c).Events()
			if tc.action == "" {
				assert.Empty(t, events)
				return
			}
			require.Len(t, events, 1)
			assert.Equal(t, tc.action, events[0].Decision.Action)
			assert.Equal(t, "deepseek_assistant_tool_order", events[0].Rule)
		})
	}
}

func TestDeepSeekRectificationIsolatedModes(t *testing.T) {
	policy, err := model.BuildRequestPolicy(map[string]string{
		"rectification.deepseek_string_content":       "observe",
		"rectification.deepseek_empty_assistant_text": "off",
	})
	require.NoError(t, err)
	const sample = `{"messages":[{"role":"user","content":["fragment"]},{"role":"assistant","content":[{"type":"text"}]}]}`
	for _, format := range []types.RelayFormat{types.RelayFormatOpenAI, types.RelayFormatClaude} {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		service.RequestPolicy(c).Rectification = policy.Rectification
		info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
		result := deepseek.RectifyRequest(c, info, []byte(sample), format)
		assert.Equal(t, sample, string(result))
		events := service.RequestPolicy(c).Events()
		require.Len(t, events, 1)
		assert.Equal(t, "deepseek_string_content", events[0].Rule)
		assert.Equal(t, "observe", events[0].Decision.Action)
	}
	// Independent JSON instructions must not implicitly repair a fragment
	// that is in observation mode, or claim a change that never happened.
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	service.RequestPolicy(c).Rectification = policy.Rectification
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	req := dto.GeneralOpenAIRequest{Messages: []dto.Message{{Role: "user", Content: []any{"fragment"}}}, ResponseFormat: &dto.ResponseFormat{Type: "json_object"}}
	require.True(t, deepseek.RectifyChatMessages(c, info, &req))
	assert.Equal(t, []any{"fragment"}, req.Messages[0].Content)
	events := service.RequestPolicy(c).Events()
	require.Len(t, events, 1)
	assert.Equal(t, "observe", events[0].Decision.Action)
}

func TestDeepSeekRepeatedToolIDsRequireClosedGroups(t *testing.T) {
	const first = `{"type":"function_call","call_id":"tool-call-0","name":"first","arguments":"{}"},{"type":"function_call_output","call_id":"tool-call-0","output":"one"}`
	const again = `{"type":"function_call","call_id":"tool-call-0","name":"second","arguments":"{}"},{"type":"function_call_output","call_id":"tool-call-0","output":"two"}`
	const history = first + `,{"type":"message","role":"user","content":"again"},` + again
	for _, tc := range []struct{ name, history, other, mode, action string }{
		{"default repairs a closed replay", history, "", "", "rectify"},
		{"explicit observation", history, "", "observe", "observe"},
		{"opt in", history, "", "apply", "rectify"},
		{"disabled", history, "", "off", ""},
		{"server conversation", history, `"previous_response_id":"previous",`, "apply", ""},
		{"stored response", history, `"store":true,`, "apply", ""},
		{"item reference", history + `,{"type":"item_reference","id":"opaque"}`, "", "apply", ""},
		{"mixed tool group", strings.Replace(history, `"name":"second"`, `"name":"second","namespace":"protected"`, 1), "", "apply", ""},
		{"conflicting generated ID", history + `,{"type":"function_call","call_id":"tool-call-0-replay-3"}`, "", "apply", ""},
		{"pending duplicate", history + `,{"type":"function_call","call_id":"tool-call-0"}`, "", "apply", ""},
		{"parallel duplicate", strings.Split(first, `},{"type"`)[0] + `},` + first, "", "apply", ""},
		{"identified", strings.Replace(history, `"name":"second"`, `"name":"second","id":"persistent"`, 1), "", "apply", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			options := map[string]string{}
			if tc.mode != "" {
				options["rectification.deepseek_repeated_call_id"] = tc.mode
			}
			p, err := model.BuildRequestPolicy(options)
			require.NoError(t, err)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			service.RequestPolicy(c).Rectification = p.Rectification
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
			body := []byte(`{` + tc.other + `"input":[` + tc.history + `]}`)
			out := deepseek.RectifyRequest(c, info, body, types.RelayFormatOpenAIResponses)
			if tc.action == "rectify" {
				key := gjson.GetBytes(out, "input.3.call_id").Str
				require.NotEmpty(t, key)
				assert.NotEqual(t, "tool-call-0", key)
				assert.Equal(t, key, gjson.GetBytes(out, "input.4.call_id").Str)
				assert.Equal(t, "two", gjson.GetBytes(out, "input.4.output").Str)
				assert.Equal(t, "tool-call-0", gjson.GetBytes(out, "input.0.call_id").Str)
				assert.Equal(t, out, deepseek.RectifyRequest(c, info, out, types.RelayFormatOpenAIResponses))
			} else {
				assert.Equal(t, body, out)
			}
			events := service.RequestPolicy(c).Events()
			if tc.action == "" {
				assert.Empty(t, events)
				return
			}
			require.Len(t, events, 1)
			assert.Equal(t, tc.action, events[0].Decision.Action)
			assert.Equal(t, "deepseek_repeated_call_id", events[0].Rule)
		})
	}
}

func TestDeepSeekToolIdentity(t *testing.T) {
	const named = `{"type":"function","function":{"name":"fetch","arguments":"{}"}}`
	const empty = `{"type":"function","function":{"name":"","arguments":"{}"}}`
	const paired = `{"id":"known","type":"function","function":{"name":"lookup","arguments":"{}"}}`
	const reply = `{"role":"tool","content":"done"}`
	const known = `{"role":"tool","tool_call_id":"known","content":"ok"}`
	for _, tc := range []struct{ name, calls, replies, mode, action string }{
		{"parallel results reversed", paired + "," + named, reply + "," + known, "apply", "rectify"},
		{"result supplies name", empty, `{"role":"tool","name":"fetch","content":"done"}`, "apply", "rectify"},
		{"result supplies id", named, known, "apply", "rectify"},
		{"only result lacks id", paired, reply, "apply", "rectify"},
		{"missing name cannot be guessed", paired + "," + empty, reply + "," + known, "apply", "skip"},
		{"no output", named, "", "apply", ""},
		{"ambiguous parallel", named + "," + named, reply + "," + reply, "apply", ""},
		{"disagreeing names", named, `{"role":"tool","name":"unknown","content":"done"}`, "apply", ""},
		{"conflicting ids", paired, `{"role":"tool","tool_call_id":"different","content":"done"}`, "apply", ""},
		{"observe", named, reply, "observe", "observe"},
		{"off", named, reply, "off", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			p, err := model.BuildRequestPolicy(map[string]string{"rectification.deepseek_missing_call_id": tc.mode})
			require.NoError(t, err)
			service.RequestPolicy(c).Rectification = p.Rectification
			history := `{"role":"assistant","tool_calls":[` + tc.calls + `]}`
			if tc.replies != "" {
				history += "," + tc.replies
			}
			raw := []byte(`{"n":1,"messages":[` + history + `]}`)
			var req dto.GeneralOpenAIRequest
			require.NoError(t, common.Unmarshal(raw, &req))
			require.True(t, deepseek.RectifyChatMessages(c, info, &req))
			out := deepseek.RectifyRequest(c, info, raw, types.RelayFormatOpenAI)
			events := service.RequestPolicy(c).Events()
			if tc.action == "" {
				assert.Empty(t, events)
			} else {
				require.Len(t, events, 2)
				for _, event := range events {
					assert.Equal(t, "deepseek_missing_call_id", event.Rule)
					assert.Equal(t, tc.action, event.Decision.Action)
				}
			}
			if tc.action != "rectify" {
				assert.Equal(t, raw, out)
				return
			}
			calls := gjson.GetBytes(out, "messages.0.tool_calls")
			last := calls.Array()[len(calls.Array())-1]
			id := last.Get("id").Str
			require.NotEmpty(t, id)
			assert.NotEmpty(t, last.Get("function.name").Str)
			assert.Equal(t, id, gjson.GetBytes(out, "messages.1.tool_call_id").Str)
			assert.Equal(t, id, req.Messages[1].ToolCallId)
			assert.JSONEq(t, calls.Raw, string(req.Messages[0].ToolCalls))
			assert.Equal(t, out, deepseek.RectifyRequest(nil, info, out, types.RelayFormatOpenAI))
		})
	}
}

func TestDeepSeekRectificationThreeReplays(t *testing.T) {
	const pair = `{"type":"function_call","call_id":"call_A","name":"fetch","arguments":"{}"},{"type":"function_call_output","call_id":"call_A","output":"ok"}`
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	body := []byte(`{"input":[` + pair + "," + pair + "," + pair + `]}`)
	out := deepseek.RectifyRequest(nil, info, body, types.RelayFormatOpenAIResponses)
	rows := gjson.GetBytes(out, "input").Array()
	require.Len(t, rows, 6)
	for i, key := range []string{"call_A", "call_A-replay-2", "call_A-replay-4"} {
		assert.Equal(t, key, rows[2*i].Get("call_id").Str)
		assert.Equal(t, key, rows[2*i+1].Get("call_id").Str)
	}
	assert.Equal(t, out, deepseek.RectifyRequest(nil, info, out, types.RelayFormatOpenAIResponses))
	r := &dto.ClaudeRequest{Thinking: &dto.Thinking{Type: "off"}}
	old := r.Thinking
	require.True(t, deepseek.RectifyClaudeMessages(nil, info, r))
	assert.Equal(t, "disabled", r.Thinking.Type)
	assert.Equal(t, "off", old.Type)
}

func TestDeepSeekRectificationLargeChatWire(t *testing.T) {
	const prefix = `{"messages":[{"role":"tool","content":"`
	const suffix = `"},{"role":"user","content":["continue"]}],"metadata":{"request":9007199254740993}}`
	raw := []byte(prefix + strings.Repeat("x", 2<<20) + suffix)
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	got := deepseek.RectifyRequest(nil, info, raw, types.RelayFormatOpenAI)
	require.True(t, bytes.HasSuffix(got, []byte(`"},{"role":"user","content":[{"type":"text","text":"continue"}]}],"metadata":{"request":9007199254740993}}`)))
	assert.True(t, bytes.HasPrefix(got, raw[:len(raw)-len(suffix)]))
	assert.True(t, bytes.HasSuffix(raw, []byte(suffix)))
}

func TestDeepSeekRectificationLongChatHistory(t *testing.T) {
	// Many short turns and one very fragmented message must not suppress
	// independent corrections in later turns, on either Chat path.
	history := strings.Repeat(`{"role":"user","content":"next"},{"role":"assistant","content":"ok"},`, 2048)
	fragmented := `{"role":"user","content":[` + strings.Repeat(`"a",`, 4096) + `"last"]}`
	raw := []byte(`{"messages":[` + history + fragmented + `,{"role":"assistant","content":[{"type":"text"}]}]}`)
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	var req dto.GeneralOpenAIRequest
	require.NoError(t, common.Unmarshal(raw, &req))
	require.True(t, deepseek.RectifyChatMessages(nil, info, &req))
	assert.Equal(t, []any{map[string]any{"type": "text", "text": ""}}, req.Messages[len(req.Messages)-1].Content)
	assert.Len(t, req.Messages[len(req.Messages)-2].Content, 4097)
	got := deepseek.RectifyRequest(nil, info, raw, types.RelayFormatOpenAI)
	assert.True(t, bytes.HasSuffix(got, []byte(fragmented+`,{"role":"assistant","content":[{"type":"text","text":""}]}]}`)))
}

func TestDeepSeekRectificationLargeResponses(t *testing.T) {
	// A long result before an interrupted call is a normal part of a stateless replay.
	const call = `{"type":"function_call","call_id":"wait","arguments":"{}","name":"wait"}`
	const user = `{"type":"message","role":"user","id":"u","content":"stop"}`
	const output = `{"type":"function_call_output","call_id":"wait","output":"aborted by user"}`
	prefix := `{"model":"deepseek-flash","reasoning":{"effort":"high"},"input":[{"type":"function_call_output","call_id":"done","output":"` + strings.Repeat("a", 2500000) + `"},`
	raw := []byte(prefix + call + "," + user + "," + output + "]}")
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	policy := service.RequestPolicy(c)
	policy.AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
	adaptor := &deepseek.Adaptor{}
	got, err := adaptor.FinalizeResponsesRequest(c, info, raw)
	require.NoError(t, err)
	events := policy.Events()
	require.Len(t, events, 2)
	require.NotNil(t, events[0].Rectification)
	assert.Equal(t, "responses", events[0].Rectification.Path)
	assert.Empty(t, events[0].Rectification.SkipReason)
	assert.Equal(t, "deepseek_tool_output_order", events[1].Rule)
	const reasoning = `{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]}`
	require.True(t, bytes.Equal(got, []byte(prefix+reasoning+","+call+","+output+","+user+"]}")), "fix reasoning and tool order without changing the long prefix")
	assert.True(t, bytes.HasSuffix(raw, []byte(call+","+user+","+output+"]}")))
	again, err := adaptor.FinalizeResponsesRequest(nil, info, got)
	require.NoError(t, err)
	assert.True(t, bytes.Equal(got, again), "replaying a repaired history must be idempotent")
}

func TestDeepSeekRectificationResponsesWire(t *testing.T) {
	settings := model_setting.GetGlobalSettings()
	previous := settings.PassThroughRequestEnabled
	t.Cleanup(func() { settings.PassThroughRequestEnabled = previous })
	settings.PassThroughRequestEnabled = false
	const call = `{"type":"function_call","call_id":"c1","name":"lookup","arguments":"{}"}`
	const output = `{"type":"function_call_output","call_id":"c1","output":"Result"}`
	const history = `[` + call + `,{"role":"assistant","content":""},` + output + `]`
	const pair = `[` + call + `,` + output + `]`
	const user = `{"role":"user","content":"switch tasks"}`
	const interrupted = `[` + call + `,` + user + `,` + output + `]`
	const repaired = `[` + call + `,` + output + `,` + user + `]`
	for _, tc := range []struct {
		name, history, want string
		converted, override bool
	}{
		{name: "direct", history: history, want: pair},
		{name: "converted", history: history, want: pair, converted: true},
		{name: "effective override", history: history, want: pair, override: true},
		{name: "interrupted direct", history: interrupted, want: repaired},
		{name: "interrupted converted", history: interrupted, want: repaired, converted: true},
		{name: "interrupted effective override", history: interrupted, want: repaired, override: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := `{"model":"deepseek-flash","reasoning":{"effort":"none"},"max_output_tokens":256,"temperature":0,"input":` + tc.history + `}`
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(raw))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-flash")
			common.SetContextKey(c, constant.ContextKeyChannelType, constant.ChannelTypeDeepSeek)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, "https://api.deepseek.com")
			if tc.override {
				var value any
				require.NoError(t, common.Unmarshal([]byte(tc.history), &value))
				common.SetContextKey(c, constant.ContextKeyChannelParamOverride, map[string]any{"operations": []any{map[string]any{"path": "input", "mode": "set", "value": value}}})
			}
			var request dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal([]byte(raw), &request))
			if tc.override {
				request.Input = []byte(`"Hello"`)
			}
			original := string(request.Input)
			info := relaycommon.GenRelayInfoResponses(c, &request)
			var wire []byte
			if tc.converted {
				info.InitChannelMeta(c)
				adaptor := &deepSeekResponsesCaptureAdaptor{}
				adaptor.Init(info)
				_, apiErr := relayResponsesRequest(c, info, adaptor, &request, false)
				require.NotNil(t, apiErr)
				require.Equal(t, types.ErrorCodeDoRequestFailed, apiErr.GetErrorCode())
				wire = adaptor.body
			} else {
				_, body, closer, apiErr := PrepareResponsesRequest(c, info, &request)
				require.Nil(t, apiErr)
				t.Cleanup(func() { require.NoError(t, closer.Close()) })
				var err error
				wire, err = io.ReadAll(body)
				require.NoError(t, err)
			}
			assert.JSONEq(t, tc.want, gjson.GetBytes(wire, "input").Raw)
			assert.Equal(t, "256", gjson.GetBytes(wire, "max_output_tokens").Raw)
			assert.Equal(t, "0", gjson.GetBytes(wire, "temperature").Raw)
			assert.Equal(t, "none", gjson.GetBytes(wire, "reasoning.effort").String())
			assert.Equal(t, original, string(request.Input))
		})
	}
}

func TestDeepSeekNativeMessagesRectification(t *testing.T) {
	service.InitHttpClient()
	settings := model_setting.GetGlobalSettings()
	before := settings.PassThroughRequestEnabled
	t.Cleanup(func() { settings.PassThroughRequestEnabled = before })
	settings.PassThroughRequestEnabled = false
	const raw = `{"model":"deepseek-flash","system":[{"type":"text","text":"keep","cache_control":{"type":"ephemeral"}}],"messages":[{"role":"assistant","content":[{"type":"thinking","signature":"opaque","thinking":"previous"},{"type":"tool_use","id":"tu","name":"lookup","input":{"k":0}}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"tu","is_error":false,"content":"ok"},"continue",{"type":"text","text":"keep","cache_control":{"type":"ephemeral"}}]}],"stream":false,"max_tokens":128,"temperature":0,"top_p":0}`
	for _, tc := range []struct {
		name           string
		override       map[string]any
		pass           bool
		wantText, path string
	}{
		{name: "native", wantText: "continue", path: "claude_messages"},
		{name: "metadata override", override: map[string]any{"metadata": map[string]any{"user_id": "fixture"}}, wantText: "continue", path: "claude_messages"},
		{name: "patched message", override: map[string]any{"operations": []any{map[string]any{"mode": "set", "path": "messages.1.content.1", "value": "edited"}}}, wantText: "edited", path: "claude_messages_updated"},
		{name: "raw passthrough", pass: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := make(chan []byte, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				assert.Equal(t, "/anthropic/v1/messages", r.URL.Path)
				b, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				got <- b
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"message":"synthetic stop","type":"invalid_request_error"}}`)
			}))
			defer server.Close()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", strings.NewReader(raw))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-flash")
			common.SetContextKey(c, constant.ContextKeyChannelType, constant.ChannelTypeDeepSeek)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, server.URL)
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{PassThroughBodyEnabled: tc.pass})
			common.SetContextKey(c, constant.ContextKeyChannelParamOverride, tc.override)
			var req dto.ClaudeRequest
			require.NoError(t, common.UnmarshalJsonStr(raw, &req))
			info := relaycommon.GenRelayInfoClaude(c, &req)
			policy := service.RequestPolicy(c)
			policy.AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
			apiErr := ClaudeHelper(c, info)
			require.NotNil(t, apiErr)
			require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
			require.Len(t, got, 1)
			wire := <-got
			assert.Equal(t, "continue", req.Messages[1].Content.([]any)[1])
			if tc.pass {
				assert.JSONEq(t, raw, string(wire))
				assert.Nil(t, policy.Events()[0].Rectification)
				return
			}
			assert.Equal(t, "text", gjson.GetBytes(wire, "messages.1.content.1.type").Str)
			assert.Equal(t, tc.wantText, gjson.GetBytes(wire, "messages.1.content.1.text").Str)
			for _, path := range []string{"system", "messages.0", "messages.1.content.0", "messages.1.content.2", "max_tokens", "temperature", "top_p", "stream"} {
				assert.JSONEq(t, gjson.Get(raw, path).Raw, gjson.GetBytes(wire, path).Raw, path)
			}
			require.NotNil(t, policy.Events()[0].Rectification)
			assert.Equal(t, tc.path, policy.Events()[0].Rectification.Path)
			assert.Equal(t, 1, policy.Events()[0].Rectification.Strings)
		})
	}
}

func TestDeepSeekResponseObjectsPreserveAttemptAndBillingInput(t *testing.T) {
	const call = `{"name":"wait","arguments":"{\"n\":9007199254740993}","type":"function_call","call_id":"c1"}`
	const result = `{"type":"function_call_output","output":"stopped","call_id":"c1","extra":9007199254740993}`
	const user = `{"role":"user","content":[{"type":"input_text","text":"next","extra":1.200},{"type":"input_image","file_id":"sample"}]}`
	const original = `{"model":"deepseek-flash","reasoning":{"effort":"High"},"input":[` + call + `,` + user + `,` + result + `],"text":{"format":{"type":"json_object"}},"temperature":0,"max_output_tokens":128,"stream":false,"parallel_tool_calls":false}`
	var req dto.OpenAIResponsesRequest
	require.NoError(t, common.UnmarshalJsonStr(original, &req))
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(original))
	policy := service.RequestPolicy(c)
	policy.AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
	info := &relaycommon.RelayInfo{Request: &req, ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	a := &deepseek.Adaptor{}
	before := req.GetTokenCountMeta()
	attempt, err := copyResponsesAttempt(&req, true)
	require.NoError(t, err)
	fixed, err := a.FinalizeResponsesObject(c, info, *attempt)
	require.NoError(t, err)
	wire, err := common.Marshal(fixed)
	require.NoError(t, err)
	assert.Equal(t, "reasoning", gjson.GetBytes(wire, "input.0.type").Str)
	assert.Equal(t, call, gjson.GetBytes(wire, "input.1").Raw)
	assert.Equal(t, result, gjson.GetBytes(wire, "input.2").Raw)
	assert.Equal(t, "next\n\nRespond with a JSON object.", gjson.GetBytes(wire, "input.3.content.0.text").Str)
	assert.Equal(t, "1.200", gjson.GetBytes(wire, "input.3.content.0.extra").Raw)
	assert.Equal(t, "sample", gjson.GetBytes(wire, "input.3.content.1.file_id").Str)
	assert.Equal(t, "high", fixed.Reasoning.Effort)
	for _, k := range []string{"temperature", "max_output_tokens", "stream", "parallel_tool_calls"} {
		assert.Equal(t, gjson.Get(original, k).Raw, gjson.GetBytes(wire, k).Raw, k)
	}
	require.Len(t, policy.Events(), 3)
	require.NotNil(t, policy.Events()[0].Rectification)
	assert.Equal(t, "responses_messages", policy.Events()[0].Rectification.Path)
	assert.Equal(t, "deepseek_tool_output_order", policy.Events()[1].Rule)
	assert.Equal(t, "deepseek_json_prompt", policy.Events()[2].Rule)
	assert.Equal(t, gjson.Get(original, "input").Raw, string(req.Input))
	assert.Equal(t, "High", req.Reasoning.Effort)
	assert.Equal(t, before, req.GetTokenCountMeta())
	retried, err := a.FinalizeResponsesObject(nil, info, req)
	require.NoError(t, err)
	assert.Equal(t, fixed.Input, retried.Input)
	patched, err := a.FinalizeResponsesRequest(nil, info, []byte(original))
	require.NoError(t, err)
	assert.Equal(t, string(fixed.Input), gjson.GetBytes(patched, "input").Raw)
}

func TestDeepSeekObjectContentAndJSONMode(t *testing.T) {
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	content := []dto.MediaContent{{Type: "text", Text: "describe", CacheControl: common.RawMessage(`{"type":"ephemeral"}`)}, {Type: "image_url", ImageUrl: map[string]any{"url": "https://example.test/image"}}}
	req := dto.GeneralOpenAIRequest{Messages: []dto.Message{{Role: "user"}, {Role: "assistant", Content: []dto.MediaContent{{Type: "text"}}}}, ResponseFormat: &dto.ResponseFormat{Type: "json_object"}}
	req.Messages[0].SetMediaContent(content)
	require.True(t, deepseek.RectifyChatMessages(nil, info, &req))
	wire, err := common.Marshal(req)
	require.NoError(t, err)
	assert.Equal(t, "describe\n\nRespond with a JSON object.", gjson.GetBytes(wire, "messages.0.content.0.text").Str)
	assert.Equal(t, "ephemeral", gjson.GetBytes(wire, "messages.0.content.0.cache_control.type").Str)
	assert.Equal(t, "https://example.test/image", gjson.GetBytes(wire, "messages.0.content.1.image_url.url").Str)
	assert.Equal(t, `""`, gjson.GetBytes(wire, "messages.1.content.0.text").Raw)
	assert.Equal(t, "describe", content[0].Text)
	require.True(t, deepseek.RectifyChatMessages(nil, info, &req))
	second, err := common.Marshal(req)
	require.NoError(t, err)
	assert.Equal(t, wire, second)
}

func TestDeepSeekChatViaResponsesObject(t *testing.T) {
	const raw = `{"model":"deepseek-flash","messages":[{"role":"user","content":"question"}],"temperature":0,"max_completion_tokens":96,"store":true,"service_tier":"priority","safety_identifier":"private"}`
	for _, tc := range []struct {
		name, wantText, wantTemperature string
		override                        map[string]any
	}{
		{"direct", "question", "0", nil},
		{"options only", "question", "0.25", map[string]any{"temperature": 0.25}},
		{"message patch", "updated", "0", map[string]any{"operations": []any{map[string]any{"path": "messages.0.content", "mode": "set", "value": "updated"}}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(raw))
			var request dto.GeneralOpenAIRequest
			require.NoError(t, common.UnmarshalJsonStr(raw, &request))
			info := &relaycommon.RelayInfo{OriginModelName: request.Model, Request: &request, RelayFormat: types.RelayFormatOpenAI,
				RelayMode: relayconstant.RelayModeChatCompletions, RequestURLPath: "/v1/chat/completions",
				ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelBaseUrl: "https://api.deepseek.com", UpstreamModelName: request.Model}}
			info.ChannelOtherSettings.DisableStore = true
			info.ParamOverride = tc.override
			a := &deepSeekResponsesCaptureAdaptor{}
			a.Init(info)
			service.RequestPolicy(c).AddEvent(service.PolicyEvent{Decision: service.PolicyDecision{Action: "attempt"}})
			_, apiErr := textRequestViaResponses(c, info, a, &request)
			require.NotNil(t, apiErr)
			require.Equal(t, types.ErrorCodeDoRequestFailed, apiErr.GetErrorCode())
			assert.Equal(t, "https://api.deepseek.com/responses", a.url)
			assert.Equal(t, "96", gjson.GetBytes(a.body, "max_output_tokens").Raw)
			assert.Equal(t, tc.wantTemperature, gjson.GetBytes(a.body, "temperature").Raw)
			assert.Contains(t, string(a.body), tc.wantText)
			assert.Equal(t, "question", request.Messages[0].Content)
			for _, k := range []string{"store", "safety_identifier", "service_tier"} {
				assert.False(t, gjson.GetBytes(a.body, k).Exists(), k)
			}
			assert.Equal(t, "true", string(request.Store))
			assert.Equal(t, `"private"`, string(request.SafetyIdentifier))
			events := service.RequestPolicy(c).Events()
			require.NotEmpty(t, events)
			require.NotNil(t, events[0].Rectification)
			assert.Equal(t, "responses_messages", events[0].Rectification.Path)
		})
	}
}
