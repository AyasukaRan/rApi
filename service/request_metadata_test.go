package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRequestMetadataIdentifiesConfirmedArithmeticProbe(t *testing.T) {
	const prompt = "Calculate and respond with ONLY the number, nothing else.\n\nQ: 3 + 5 = ?\nA: 8\n\nQ: 12 - 7 = ?\nA: 5\n\nQ: 28 + 43 = ?\nA:"
	for _, tc := range []struct {
		name, text, userAgent, path string
		messages                    []dto.Message
		tools                       []dto.ToolCallRequest
		functions                   json.RawMessage
		want                        string
	}{
		{name: "confirmed request template", text: prompt, want: "test"},
		{name: "different probe operands", text: strings.Replace(prompt, "28 + 43", "14 + 86", 1), want: "test"},
		{name: "ordinary greeting", text: "hi"},
		{name: "ordinary arithmetic question", text: "Calculate 28 + 43 and respond with only the number."},
		{name: "changed instruction", text: strings.Replace(prompt, "ONLY the number", "a detailed explanation", 1)},
		{name: "changed example", text: strings.Replace(prompt, "A: 8", "A: 9", 1)},
		{name: "trailing user content", text: prompt + "\nExplain the result."},
		{name: "unsupported operands", text: strings.Replace(prompt, "28 + 43", "100 + 43", 1)},
		{name: "different operation", text: strings.Replace(prompt, "28 + 43", "28 - 43", 1)},
		{name: "conversation history", messages: []dto.Message{{Role: "assistant", Content: "Earlier reply"}, {Role: "user", Content: prompt}}},
		{name: "system message", messages: []dto.Message{{Role: "system", Content: prompt}}},
		{name: "structured content", messages: []dto.Message{{Role: "user", Content: []any{map[string]any{"type": "text", "text": prompt}}}}},
		{name: "tool declarations", text: prompt, tools: []dto.ToolCallRequest{{Type: "function"}}},
		{name: "legacy function declarations", text: prompt, functions: json.RawMessage(`[{"name":"lookup"}]`)},
		{name: "message tool calls", messages: []dto.Message{{Role: "user", Content: prompt, ToolCalls: json.RawMessage(`[{"id":"call_1"}]`)}}},
		{name: "different application", text: prompt, userAgent: "curl/8.0"},
		{name: "similar application name", text: prompt, userAgent: "Sub2API/DeepSeek-extra"},
		{name: "different endpoint", text: prompt, path: "/v1/responses"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path, userAgent := tc.path, tc.userAgent
			if path == "" {
				path = "/v1/chat/completions"
			}
			if userAgent == "" {
				userAgent = "Sub2API/DeepSeek"
			}
			messages := tc.messages
			if messages == nil {
				messages = []dto.Message{{Role: "user", Content: tc.text}}
			}
			request := &dto.GeneralOpenAIRequest{Model: "deepseek-flash", Messages: messages, Tools: tc.tools, Functions: tc.functions}
			before, err := common.Marshal(request)
			require.NoError(t, err)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, path, nil)
			c.Request.Header.Set("User-Agent", userAgent)
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions, Request: request}
			finish := BeginRequestMetadata(c, info)
			t.Cleanup(finish)
			c.Request.Header.Set("User-Agent", "upstream-only/1.0")
			other := model.NewLogOther()
			AppendRequestMetadata(c, info, other)
			if tc.want == "" {
				assert.NotContains(t, other.Snapshot(), "request_purpose")
			} else {
				assert.Equal(t, tc.want, other.Snapshot()["request_purpose"])
				assert.Equal(t, "Sub2-API", other.Snapshot()["client_tool"])
			}
			assert.False(t, info.IsChannelTest, "a client probe remains an ordinary billed relay request")
			after, err := common.Marshal(request)
			require.NoError(t, err)
			assert.Equal(t, before, after, "classification must not change request or billing parameters")
		})
	}

	t.Run("active and completed metadata agree", func(t *testing.T) {
		previousNode, previousNames := common.NodeName, operation_setting.NodeDisplayNamesJSONString()
		common.NodeName = "active-test-node"
		t.Cleanup(func() {
			common.NodeName = previousNode
			require.NoError(t, operation_setting.LoadNodeDisplayNamesJSON(previousNames))
		})
		require.NoError(t, operation_setting.LoadNodeDisplayNamesJSON(`{"active-test-node":"Current node"}`))
		db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
		require.NoError(t, err)
		sqlDB, err := db.DB()
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
		require.NoError(t, db.AutoMigrate(&model.User{}))
		require.NoError(t, db.Create(&model.User{Id: 731, Username: "probe-owner"}).Error)
		previousDB, previousLogging := model.DB, common.LogConsumeEnabled
		model.DB, common.LogConsumeEnabled = db, true
		t.Cleanup(func() { model.DB, common.LogConsumeEnabled = previousDB, previousLogging })
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		c.Request.Header.Set("User-Agent", "Sub2API/DeepSeek")
		c.Request.Host = "US2.Example.com:8443"
		c.Request.Header.Set("X-Forwarded-Host", "forged.example")
		info := &relaycommon.RelayInfo{UserId: 731, RequestId: "confirmed-arithmetic-probe", IsStream: true, RelayFormat: types.RelayFormatOpenAI,
			RelayMode: relayconstant.RelayModeChatCompletions, Request: &dto.GeneralOpenAIRequest{Messages: []dto.Message{{Role: "user", Content: prompt}}}}
		finish := BeginRequestMetadata(c, info)
		t.Cleanup(finish)
		rows, err := model.ActiveLogSnapshot(context.Background(), model.LogFilter{RequestId: info.RequestId}, 0, common.RoleAdminUser)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		var active map[string]any
		require.NoError(t, common.UnmarshalJsonStr(rows[0].Other, &active))
		assert.Equal(t, "test", active["request_purpose"])
		assert.Equal(t, "Sub2-API", active["client_tool"])
		assert.True(t, rows[0].InProgress)
		assert.Equal(t, "US2.Example.com:8443", active["admin_info"].(map[string]any)["ingress_host"])
		assert.Equal(t, "active-test-node", active["admin_info"].(map[string]any)["node_name"])
		assert.Equal(t, "Current node", active["admin_info"].(map[string]any)["node_display_name"])
		assert.Equal(t, model.LogTypeUnknown, rows[0].Type)
		for _, names := range []string{`{"active-test-node":"Renamed node"}`, `{}`} {
			require.NoError(t, operation_setting.LoadNodeDisplayNamesJSON(names))
			rows, err = model.ActiveLogSnapshot(context.Background(), model.LogFilter{RequestId: info.RequestId}, 0, common.RoleAdminUser)
			require.NoError(t, err)
			require.Len(t, rows, 1)
			var updated map[string]any
			require.NoError(t, common.UnmarshalJsonStr(rows[0].Other, &updated))
			admin := updated["admin_info"].(map[string]any)
			assert.Equal(t, "active-test-node", admin["node_name"])
			if names == `{}` {
				assert.NotContains(t, admin, "node_display_name")
			} else {
				assert.Equal(t, "Renamed node", admin["node_display_name"])
			}
		}
		require.NoError(t, operation_setting.LoadNodeDisplayNamesJSON(`{"active-test-node":"Admin only"}`))
		rows, err = model.ActiveLogSnapshot(context.Background(), model.LogFilter{RequestId: info.RequestId}, 731, common.RoleCommonUser)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.NotContains(t, rows[0].Other, "node_display_name")
		assert.NotContains(t, rows[0].Other, "Admin only")
		other := model.NewLogOther()
		AppendRequestMetadata(c, info, other)
		assert.Equal(t, active["request_purpose"], other.Snapshot()["request_purpose"])
		assert.Equal(t, "US2.Example.com:8443", other.Snapshot()["root_info"].(map[string]any)["ingress_host"])
		assert.False(t, info.IsChannelTest)
		personal := &model.Log{Other: other.JSONString()}
		model.FormatLogList([]*model.Log{personal}, common.RoleCommonUser, false)
		var personalOther map[string]any
		require.NoError(t, common.UnmarshalJsonStr(personal.Other, &personalOther))
		assert.NotContains(t, personalOther, "request_purpose")
		assert.NotContains(t, personalOther, "client_tool")
		assert.NotContains(t, personal.Other, "ingress_host")
		finish()
		rows, err = model.ActiveLogSnapshot(context.Background(), model.LogFilter{RequestId: info.RequestId}, 0, common.RoleAdminUser)
		require.NoError(t, err)
		assert.Empty(t, rows)
	})
}

func TestRequestMetadataActiveProgress(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&model.User{}))
	require.NoError(t, db.Create(&model.User{Id: 732, Username: "progress-owner"}).Error)
	connection, err := db.DB()
	require.NoError(t, err)
	previousDB, previousLogging, previousRedis := model.DB, common.LogConsumeEnabled, common.RedisEnabled
	model.DB, common.LogConsumeEnabled, common.RedisEnabled = db, true, false
	t.Cleanup(func() {
		model.DB, common.LogConsumeEnabled, common.RedisEnabled = previousDB, previousLogging, previousRedis
		require.NoError(t, connection.Close())
	})
	feedContext, stopFeed := context.WithCancel(t.Context())
	defer stopFeed()
	feedDone := model.StartLiveLogFeed(feedContext)
	defer func() { stopFeed(); <-feedDone }()
	type progressRow struct {
		row      *model.Log
		progress map[string]any
	}
	snapshot := func() map[string]progressRow {
		t.Helper()
		rows, err := model.ActiveLogSnapshot(t.Context(), model.LogFilter{}, 732, common.RoleCommonUser)
		require.NoError(t, err)
		result := make(map[string]progressRow)
		for _, row := range rows {
			var other map[string]any
			require.NoError(t, common.UnmarshalJsonStr(row.Other, &other))
			progress, _ := other["live_progress"].(map[string]any)
			result[row.RequestId] = progressRow{row: row, progress: progress}
		}
		return result
	}
	cases := []struct {
		name   string
		format types.RelayFormat
		mode   int
		delta  string
		zero   string
		final  string
	}{
		{name: "chat", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeChatCompletions,
			delta: `{"choices":[{"delta":{"content":"abcdefgh"}}]}`,
			zero:  `{"choices":[],"usage":{"prompt_tokens":150,"completion_tokens":0}}`,
			final: `{"choices":[{"message":{"content":"abcdefghabcdefgh"}}],"usage":{"prompt_tokens":150,"completion_tokens":11}}`},
		{name: "claude", format: types.RelayFormatClaude,
			delta: `{"type":"content_block_delta","delta":{"type":"text_delta","text":"abcdefgh"}}`,
			zero:  `{"type":"message_start","message":{"usage":{"input_tokens":125,"cache_read_input_tokens":20,"cache_creation_input_tokens":5,"output_tokens":0}}}`,
			final: `{"type":"message_delta","usage":{"output_tokens":11}}`},
		{name: "responses", format: types.RelayFormatOpenAIResponses, mode: relayconstant.RelayModeResponses,
			delta: `{"type":"response.output_text.delta","delta":"abcdefgh"}`,
			zero:  `{"type":"response.in_progress","response":{"usage":{"input_tokens":150,"output_tokens":0}}}`,
			final: `{"type":"response.completed","response":{"output":[{"type":"message","content":[{"type":"output_text","text":"abcdefghabcdefgh"}]}],"usage":{"input_tokens":150,"output_tokens":11}}}`},
		{name: "gemini", format: types.RelayFormatGemini,
			delta: `{"candidates":[{"content":{"parts":[{"text":"abcdefgh"}]}}]}`,
			zero:  `{"usageMetadata":{"promptTokenCount":150,"candidatesTokenCount":0}}`,
			final: `{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"abcdefghabcdefgh"}]}}],"usageMetadata":{"promptTokenCount":150,"candidatesTokenCount":9,"thoughtsTokenCount":2}}`},
	}
	contexts := make(map[string]*gin.Context)
	infos := make(map[string]*relaycommon.RelayInfo)
	for _, test := range cases {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/progress-test", nil)
		info := &relaycommon.RelayInfo{UserId: 732, RequestId: test.name, OriginModelName: "progress-model", IsStream: true, StartTime: time.Now().Add(-time.Second), RelayFormat: test.format, RelayMode: test.mode}
		defer BeginRequestMetadata(c, info)()
		contexts[test.name], infos[test.name] = c, info
	}
	initial := snapshot()
	require.Len(t, initial, len(cases), "requests must be visible before input estimation or a first response")
	for _, row := range initial {
		assert.Empty(t, row.progress["input_source"])
		assert.Empty(t, row.progress["output_source"])
	}
	for _, test := range cases {
		info, c := infos[test.name], contexts[test.name]
		info.SetEstimatePromptTokens(120)
		info.ResetFirstResponseTime()
		info.SetFirstResponseTime()
		c.Header("Content-Type", "text/event-stream")
		_, err := c.Writer.WriteString("data: " + test.delta + "\n\n")
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		rows := snapshot()
		for _, test := range cases {
			row := rows[test.name]
			if row.row.PromptTokens != 120 || row.row.CompletionTokens != 2 || row.progress["output_source"] != "estimated" || row.progress["input_source"] != "estimated" {
				return false
			}
		}
		return true
	}, 3*time.Second, 20*time.Millisecond)
	for _, row := range snapshot() {
		assert.Positive(t, row.progress["first_response_ms"])
		assert.Positive(t, row.progress["elapsed_ms"])
		assert.Positive(t, row.progress["output_tps"])
		assert.Zero(t, row.row.Quota, "live observations are not a settlement")
		assert.NotContains(t, row.row.Other, "abcdefgh", "the progress projection retains no response text")
	}
	for _, test := range cases {
		_, err := contexts[test.name].Writer.WriteString("data: " + test.zero + "\n\n")
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		rows := snapshot()
		for _, test := range cases {
			row := rows[test.name]
			if row.row.PromptTokens != 150 || row.row.CompletionTokens != 0 || row.progress["output_source"] != "reported" || row.progress["input_source"] != "reported" {
				return false
			}
		}
		return true
	}, 3*time.Second, 20*time.Millisecond)
	oversizedFrame := "data: " + strings.Repeat("x", requestMetadataMaxFrameBytes+1) + "\n\n"
	for _, test := range cases {
		_, err := contexts[test.name].Writer.WriteString(oversizedFrame)
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		rows := snapshot()
		for _, test := range cases {
			row := rows[test.name]
			if row.row.CompletionTokens != 0 || row.progress["output_source"] != "estimated" {
				return false
			}
		}
		return true
	}, 3*time.Second, 20*time.Millisecond)
	for _, test := range cases {
		_, err := contexts[test.name].Writer.WriteString("data: " + test.delta + "\n\n")
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		rows := snapshot()
		for _, test := range cases {
			row := rows[test.name]
			if row.row.CompletionTokens != 2 || row.progress["output_source"] != "estimated" {
				return false
			}
		}
		return true
	}, 3*time.Second, 20*time.Millisecond)
	for _, test := range cases {
		_, err := contexts[test.name].Writer.WriteString("data: " + test.final + "\n\n")
		require.NoError(t, err)
	}
	require.Eventually(t, func() bool {
		rows := snapshot()
		for _, test := range cases {
			row := rows[test.name]
			if row.row.CompletionTokens != 11 || row.progress["output_source"] != "reported" {
				return false
			}
		}
		return true
	}, 3*time.Second, 20*time.Millisecond)
	for _, info := range infos {
		assert.Equal(t, 120, info.GetEstimatePromptTokens(), "observed usage must not replace the request's billing estimate")
	}
}

func TestRequestIngressHostCaptureDoesNotTrustForwardedHeaders(t *testing.T) {
	for _, host := range []string{"US2.Example.com.:8443", "[2001:0db8::1]:8079", "", "bad.example/path"} {
		t.Run(host, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			c.Request.Host = host
			c.Request.Header = http.Header{
				"Host": {"forged-header.example"}, "host": {"forged-lowercase.example"},
				"X-Forwarded-Host": {"forged-forwarded.example"}, "Forwarded": {"host=forged-forwarded.example;proto=https"},
				"Authorization": {"Bearer sk-not-for-storage"},
			}
			before := c.Request.Header.Clone()
			other := model.NewLogOther()
			AppendRequestMetadata(c, nil, other) // Errors can happen before relay setup.
			collector := &requestTraceCollector{}
			leg := collector.clientRequestLeg(c)
			var headers http.Header
			require.NoError(t, common.UnmarshalJsonStr(leg.record.Headers, &headers))
			if common.NormalizeRequestIngressHost(host) == "" {
				assert.NotContains(t, other.JSONString(), "ingress_host")
				assert.NotContains(t, headers, "Host")
			} else {
				assert.Equal(t, host, other.Snapshot()["root_info"].(map[string]any)["ingress_host"])
				assert.Equal(t, []string{host}, headers["Host"])
			}
			assert.NotContains(t, headers, "host")
			assert.Equal(t, []string{redactedPlaceholder}, headers["Authorization"])
			assert.Equal(t, "/v1/chat/completions", leg.record.Url, "do not invent a scheme or public URL")
			assert.Equal(t, before, c.Request.Header, "capture must not change relay headers")
			assert.Equal(t, host, c.Request.Host)
		})
	}
}

func TestRequestMetadataObservesOnlyCurrentResponseTools(t *testing.T) {
	for _, test := range []struct {
		name   string
		format types.RelayFormat
		mode   int
		stream bool
		body   string
		tools  []string
		state  string
	}{
		{
			name: "chat all choices and legacy calls", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeChatCompletions,
			body:  `{"choices":[{"index":0,"message":{"tool_calls":[{"id":"a","function":{"name":"lookup","arguments":"secret arguments"}},{"id":"b","function":{"name":"lookup","arguments":"{}"}}]}},{"index":1,"message":{"function_call":{"name":"search","arguments":"{}"}}}]}`,
			tools: []string{"lookup", "search"}, state: "complete",
		},
		{
			name: "chat streamed name fragments and parallel calls", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeChatCompletions, stream: true,
			body: "data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"get_\"}},{\"index\":1,\"function\":{\"name\":\"search\"}}]}}]}\r\n\r\n" +
				"data: {\"choices\":[{\"index\":0,\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"weather\",\"arguments\":\"secret\"}}]}}]}\n\n" + "data: [DONE]\n\n",
			tools: []string{"get_weather", "search"}, state: "complete",
		},
		{
			name: "chat unfinished stream", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeChatCompletions, stream: true,
			body:  "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"lookup\"}}]}}]}\n\n",
			tools: []string{"lookup"}, state: "partial",
		},
		{
			name: "declarations and history are not invocations", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeChatCompletions,
			body:  `{"tools":[{"function":{"name":"declared"}}],"messages":[{"tool_calls":[{"function":{"name":"old_call"}}]}],"choices":[{"message":{"content":"No tool needed"}}]}`,
			tools: []string{}, state: "complete",
		},
		{
			name: "responses completed deduplicates events and builtins", format: types.RelayFormatOpenAIResponses, mode: relayconstant.RelayModeResponses, stream: true,
			body: "data: {\"type\":\"response.output_item.added\",\"item\":{\"id\":\"a\",\"type\":\"function_call\",\"name\":\"lookup\"}}\n\n" +
				"data: {\"type\":\"response.output_item.done\",\"item\":{\"id\":\"a\",\"type\":\"function_call\",\"name\":\"lookup\"}}\n\n" +
				"data: {\"type\":\"response.completed\",\"response\":{\"output\":[{\"id\":\"a\",\"type\":\"function_call\",\"name\":\"lookup\"},{\"type\":\"web_search_call\"},{\"type\":\"mcp_call\",\"name\":\"mcp_lookup\"}]}}\n\n",
			tools: []string{"lookup", "mcp_lookup", "web_search"}, state: "complete",
		},
		{
			name: "responses nonstream custom and hosted tools", format: types.RelayFormatOpenAIResponses, mode: relayconstant.RelayModeResponses,
			body:  `{"output":[{"type":"custom_tool_call","name":"write_file","input":"secret"},{"type":"code_interpreter_call"},{"type":"mcp_list_tools","tools":[{"name":"uninvoked"}]}]}`,
			tools: []string{"code_interpreter", "write_file"}, state: "complete",
		},
		{
			name: "responses incomplete snapshot", format: types.RelayFormatOpenAIResponses, mode: relayconstant.RelayModeResponses, stream: true,
			body:  "data: {\"type\":\"response.incomplete\",\"response\":{\"output\":[{\"type\":\"function_call\",\"name\":\"lookup\"}]}}\n\n",
			tools: []string{"lookup"}, state: "partial",
		},
		{
			name: "responses nonstream incomplete", format: types.RelayFormatOpenAIResponses, mode: relayconstant.RelayModeResponses,
			body:  `{"status":"incomplete","output":[{"type":"function_call","name":"lookup"}]}`,
			tools: []string{"lookup"}, state: "partial",
		},
		{
			name: "claude tool and server tool", format: types.RelayFormatClaude,
			body:  `{"type":"message","role":"assistant","content":[{"type":"tool_use","name":"Read","input":{"secret":"not retained"}},{"type":"server_tool_use","name":"web_search"},{"type":"tool_result","name":"not_current"}]}`,
			tools: []string{"Read", "web_search"}, state: "complete",
		},
		{
			name: "claude streamed tools", format: types.RelayFormatClaude, stream: true,
			body: "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":1,\"content_block\":{\"type\":\"tool_use\",\"name\":\"Bash\"}}\n\n" +
				"data: {\"type\":\"content_block_delta\",\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"secret\"}}\n\n" + "data: {\"type\":\"message_stop\"}\n\n",
			tools: []string{"Bash"}, state: "complete",
		},
		{
			name: "gemini nonstream all candidates", format: types.RelayFormatGemini, mode: relayconstant.RelayModeGemini,
			body:  `[{"candidates":[{"index":0,"content":{"parts":[{"functionCall":{"name":"lookup","args":{"secret":"not retained"}}}]}},{"index":1,"content":{"parts":[{"functionCall":{"name":"search"}}]}}]}]`,
			tools: []string{"lookup", "search"}, state: "complete",
		},
		{
			name: "gemini streamed function call", format: types.RelayFormatGemini, mode: relayconstant.RelayModeGemini, stream: true,
			body:  "data: {\"candidates\":[{\"content\":{\"parts\":[{\"functionCall\":{\"name\":\"lookup\"}}]},\"finishReason\":\"STOP\"}]}\n\n",
			tools: []string{"lookup"}, state: "complete",
		},
		{
			name: "gemini hosted execution and observed grounding", format: types.RelayFormatGemini, mode: relayconstant.RelayModeGemini,
			body:  `{"candidates":[{"content":{"parts":[{"executableCode":{"language":"PYTHON","code":"secret"}},{"codeExecutionResult":{"outcome":"OUTCOME_OK","output":"secret"}}]},"groundingMetadata":{"webSearchQueries":["secret search"]}}]}`,
			tools: []string{"code_execution", "web_search"}, state: "complete",
		},
		{
			name: "unsupported format stays unknown", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeEmbeddings,
			body: `{"data":[{"embedding":[1,2]}]}`,
		},
		{
			name: "upstream error does not mean no tools", format: types.RelayFormatOpenAI, mode: relayconstant.RelayModeChatCompletions,
			body: `{"error":{"message":"unavailable"}}`,
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"tools":[{"function":{"name":"never_called"}}]}`))
			c.Request.Header.Set("User-Agent", "codex_cli_rs/1.2.3")
			original := c.Writer
			info := &relaycommon.RelayInfo{RelayFormat: test.format, RelayMode: test.mode, IsStream: test.stream, ReasoningEffort: "high", Request: &dto.GeneralOpenAIRequest{ReasoningEffort: "high"}}
			finish := BeginRequestMetadata(c, info)
			if test.stream {
				c.Writer.Header().Set("Content-Type", "text/event-stream")
			}
			// A frame and its UTF-8/name boundaries may cross arbitrary writes.
			cut := min(17, len(test.body))
			_, err := c.Writer.WriteString(test.body[:cut])
			require.NoError(t, err)
			_, err = c.Writer.Write([]byte(test.body[cut:]))
			require.NoError(t, err)
			other := model.NewLogOther()
			AppendRequestMetadata(c, info, other)
			values := other.Snapshot()
			assert.Equal(t, "Codex CLI", values["client_tool"])
			assert.Equal(t, "high", values["reasoning_effort"])
			if test.state == "" {
				assert.NotContains(t, values, "tool_observation")
				assert.NotContains(t, values, "invoked_tools")
			} else {
				assert.Equal(t, test.state, values["tool_observation"])
				assert.Equal(t, test.tools, values["invoked_tools"])
			}
			assert.NotContains(t, other.JSONString(), "secret")
			assert.NotContains(t, other.JSONString(), "never_called")
			assert.Equal(t, test.body, recorder.Body.String(), "observation must never change the client response")
			finish()
			assert.Same(t, original, c.Writer)
		})
	}
}

func TestRequestMetadataCountsToolCalls(t *testing.T) {
	for _, tc := range []struct {
		name   string
		format types.RelayFormat
		stream bool
		events []string
		counts map[string]int
	}{
		{
			name: "chat parallel calls and fragmented names", format: types.RelayFormatOpenAI, stream: true,
			events: []string{
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"read_"}},{"index":1,"function":{"name":"read_file"}}]}}]}`,
				`{"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"name":"file"}}]}}]}`, "[DONE]",
			},
			counts: map[string]int{"read_file": 2},
		},
		{
			name: "claude repeated block starts and results", format: types.RelayFormatClaude, stream: true,
			events: []string{
				`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","name":"Read","id":"a"}}`,
				`{"type":"content_block_start","index":1,"content_block":{"type":"tool_use","name":"Read","id":"a"}}`,
				`{"type":"content_block_start","index":2,"content_block":{"type":"tool_use","name":"Read","id":"b"}}`,
				`{"type":"content_block_start","index":3,"content_block":{"type":"tool_result","tool_use_id":"b"}}`,
				`{"type":"message_stop"}`,
			},
			counts: map[string]int{"Read": 2},
		},
		{
			name: "responses final snapshot supersedes notifications", format: types.RelayFormatOpenAIResponses, stream: true,
			events: []string{
				`{"type":"response.output_item.added","output_index":0,"item":{"id":"a","type":"web_search_call"}}`,
				`{"type":"response.output_item.done","item":{"id":"a","type":"web_search_call"}}`,
				`{"type":"response.completed","response":{"output":[{"id":"a","type":"web_search_call"},{"id":"b","type":"web_search_call"},{"type":"function_call","name":"read_file"}]}}`,
			},
			counts: map[string]int{"web_search": 2, "read_file": 1},
		},
		{
			name: "responses stable id even when an index is omitted", format: types.RelayFormatOpenAIResponses, stream: true,
			events: []string{
				`{"type":"response.output_item.added","output_index":0,"item":{"id":"a","type":"web_search_call"}}`,
				`{"type":"response.output_item.done","item":{"id":"a","type":"web_search_call"}}`,
				`{"type":"response.completed","response":{}}`,
			},
			counts: map[string]int{"web_search": 1},
		},
		{
			name: "incomparable identities do not imply two calls", format: types.RelayFormatOpenAIResponses, stream: true,
			events: []string{
				`{"type":"response.output_item.added","output_index":0,"item":{"type":"web_search_call"}}`,
				`{"type":"response.output_item.done","item":{"id":"a","type":"web_search_call"}}`,
				`{"type":"response.completed","response":{}}`,
			},
		},
		{
			name: "gemini result is not another invocation", format: types.RelayFormatGemini,
			events: []string{`{"candidates":[{"content":{"parts":[{"executableCode":{"language":"PYTHON"}},{"codeExecutionResult":{"outcome":"OUTCOME_OK"}},{"functionCall":{"name":"read_file"}},{"functionCall":{"name":"read_file"}}]},"groundingMetadata":{"webSearchQueries":["query"]}}]}`},
			counts: map[string]int{"code_execution": 1, "read_file": 2},
		},
		{
			name: "gemini unknown identity affects only that type", format: types.RelayFormatGemini, stream: true,
			events: []string{`{"candidates":[{"content":{"parts":[{"functionCall":{"id":"a","name":"lookup"}},{"functionCall":{"name":"lookup"}},{"functionCall":{"id":"b","name":"read_file"}}]},"finishReason":"STOP"}]}`},
			counts: map[string]int{"read_file": 1},
		},
		{
			name: "unfinished response has no exact count", format: types.RelayFormatOpenAIResponses, stream: true,
			events: []string{`{"type":"response.output_item.added","output_index":0,"item":{"type":"web_search_call"}}`},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			c.Set(requestMetadataContextKey, &requestMetadata{format: tc.format, stream: tc.stream})
			for _, event := range tc.events {
				ObserveRequestMetadataEvent(c, []byte(event))
			}
			for range 2 {
				other := model.NewLogOther()
				AppendRequestMetadata(c, nil, other)
				values := other.Snapshot()
				require.NotEmpty(t, values["invoked_tools"])
				if tc.counts == nil {
					assert.NotContains(t, values, "invoked_tool_counts")
				} else {
					assert.Equal(t, tc.counts, values["invoked_tool_counts"])
				}
			}
			ResetRequestToolObservation(c)
			other := model.NewLogOther()
			AppendRequestMetadata(c, nil, other)
			assert.NotContains(t, other.Snapshot(), "invoked_tool_counts")
		})
	}
}

func TestRequestMetadataRecordsObservedTransportAndAdminUserAgent(t *testing.T) {
	for _, tc := range []struct {
		name, contentType, transport                      string
		written, stream, socket, prepared, upstreamStream bool
	}{
		{name: "SSE response", contentType: "text/event-stream; charset=utf-8", written: true, transport: "sse"},
		{name: "ordinary HTTP response", contentType: "application/json", written: true, transport: "http"},
		{name: "negotiated socket", contentType: "text/event-stream", stream: true, socket: true, transport: "ws"},
		{name: "unknown stream", written: true, stream: true},
		{name: "pending SSE for a streaming request", contentType: "Text/Event-Stream; charset=utf-8", stream: true, prepared: true},
		{name: "uncommitted headers with streaming disabled", contentType: "text/event-stream", upstreamStream: true},
		{name: "accept header alone", stream: true},
		{name: "stream request with pending JSON error", contentType: "application/json", stream: true},
		{name: "stream request with committed JSON error", contentType: "application/json", stream: true, written: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			c.Request.Header.Set("User-Agent", strings.Repeat("a", 511)+"测")
			c.Request.Header.Set("Accept", "text/event-stream")
			info := &relaycommon.RelayInfo{IsStream: tc.stream}
			if tc.socket {
				info.ClientWs = &websocket.Conn{}
			}
			defer BeginRequestMetadata(c, info)()
			if tc.upstreamStream {
				info.IsStream = true
			}
			c.Request.Header.Set("User-Agent", "outbound-override")
			c.Writer.Header().Set("Content-Type", tc.contentType)
			if tc.written {
				c.Writer.WriteHeaderNow()
			}
			other := model.NewLogOther()
			AppendRequestMetadata(c, info, other)
			values := other.Snapshot()
			assert.NotContains(t, values, "user_agent")
			require.Contains(t, values, "admin_info")
			assert.Equal(t, strings.Repeat("a", 511), values["admin_info"].(map[string]any)["user_agent"])
			if tc.prepared {
				assert.Equal(t, "sse", values["prepared_response_transport"])
			} else {
				assert.NotContains(t, values, "prepared_response_transport")
			}
			if tc.transport == "" {
				assert.NotContains(t, values, "response_transport")
			} else {
				assert.Equal(t, tc.transport, values["response_transport"])
			}
		})
	}
}

func TestRequestMetadataBoundsAndStreamingRecovery(t *testing.T) {
	for _, test := range []struct {
		name   string
		stream bool
		body   string
		tools  []string
	}{
		{name: "oversized JSON", body: `{"choices":[{"message":{"content":"` + strings.Repeat("x", 2<<20) + `","tool_calls":[{"function":{"name":"not_observed"}}]}}]}`, tools: []string{}},
		{name: "oversized stream event recovers next frame", stream: true, body: "data: {\"choices\":[{\"delta\":{\"content\":\"" + strings.Repeat("x", 2<<20) + "\"}}]}\n\n" + "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"function\":{\"name\":\"later_tool\"},\"index\":0}]}}]}\n\n" + "data: [DONE]\n\n", tools: []string{"later_tool"}},
		{name: "control characters are not labels", body: `{"choices":[{"message":{"tool_calls":[{"function":{"name":"bad\nname"}},{"function":{"name":"safe_tool"}}]}}]}`, tools: []string{"safe_tool"}},
		{name: "overflowed name never leaks its prefix", stream: true, body: "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"prefix_\"}}]}}]}\n\n" + "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"" + strings.Repeat("x", 512) + "\"}}]}}]}\n\n" + "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"suffix\"}}]}}]}\n\n" + "data: [DONE]\n\n", tools: []string{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions, IsStream: test.stream}
			defer BeginRequestMetadata(c, info)()
			_, err := c.Writer.WriteString(test.body)
			require.NoError(t, err)
			other := model.NewLogOther()
			AppendRequestMetadata(c, info, other)
			assert.Equal(t, "partial", other.Snapshot()["tool_observation"])
			assert.Equal(t, test.tools, other.Snapshot()["invoked_tools"])
		})
	}
}

func TestRequestMetadataIsolatesRetriedChannelAttempts(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	c.Request.Header.Set("User-Agent", "opencode/1.2.3")
	info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions, IsStream: true}
	defer BeginRequestMetadata(c, info)()
	_, err := c.Writer.WriteString("data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"failed_attempt_tool\"}}]}}]}\n\n")
	require.NoError(t, err)
	failed := model.NewLogOther()
	AppendRequestMetadata(c, info, failed)
	assert.Equal(t, []string{"failed_attempt_tool"}, failed.Snapshot()["invoked_tools"])
	assert.Equal(t, "partial", failed.Snapshot()["tool_observation"])
	ResetRequestToolObservation(c)
	_, err = c.Writer.WriteString("data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"successful_tool\"}}]}}]}\n\n" + "data: [DONE]\n\n")
	require.NoError(t, err)
	succeeded := model.NewLogOther()
	AppendRequestMetadata(c, info, succeeded)
	assert.Equal(t, []string{"successful_tool"}, succeeded.Snapshot()["invoked_tools"])
	assert.Equal(t, "complete", succeeded.Snapshot()["tool_observation"])
	assert.Equal(t, "OpenCode", succeeded.Snapshot()["client_tool"])
	assert.Equal(t, []string{"failed_attempt_tool"}, failed.Snapshot()["invoked_tools"])
}

func TestRequestMetadataClientIdentityUsesExplicitOriginalHeaders(t *testing.T) {
	const readFrogOrigin = "chrome-extension://modkelfkcfjpgbfmnbnllalkiogfofhb"
	const desktopChromium = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/128.0.0.0 Safari/537.36"
	const browserUserAgent = "Mozilla/5.0 (X11; Linux x86_64) Chrome/130.0.0.0 Safari/537.36"
	for _, test := range []struct {
		name         string
		headers      map[string]string
		headerValues http.Header
		want         string
	}{
		{name: "Codex", headers: map[string]string{"User-Agent": "codex_cli_rs/0.100 (Darwin)"}, want: "Codex CLI"},
		{name: "Codex originator", headers: map[string]string{"originator": "codex_cli_rs"}, want: "Codex CLI"},
		{name: "Claude", headers: map[string]string{"User-Agent": "claude-cli/2.1.0 (external, cli)"}, want: "Claude Code"},
		{name: "Kimi Code CLI", headers: map[string]string{"User-Agent": "kimi-code-cli/2.2.0"}, want: "Kimi Code"},
		{name: "Kimi CLI wins over SDK and custom name", headers: map[string]string{"User-Agent": "OpenAI/Python 2.0 kimi-code-cli/2.2.0", "X-Client-Name": "Custom Runner"}, want: "Kimi Code"},
		{name: "unrelated Kimi product", headers: map[string]string{"User-Agent": "not-kimi-code-cli/2.2.0"}},
		{name: "Gemini", headers: map[string]string{"User-Agent": "GeminiCLI/1.0.0/gemini-3"}, want: "Gemini CLI"},
		{name: "Gemini variant", headers: map[string]string{"User-Agent": "GeminiCLI-server/1.0.0"}, want: "Gemini CLI"},
		{name: "OpenCode", headers: map[string]string{"User-Agent": "opencode/1.2.3"}, want: "OpenCode"},
		{name: "DSH", headers: map[string]string{"User-Agent": "deepseek-harness/0.1.5-rc.1 (+https://github.com/deepseek-ai/deepseek-harness)", "x-deepseek-harness-user-id": "not retained"}, want: "DeepSeek Harness"},
		{name: "Cline", headers: map[string]string{"User-Agent": "Cline/3.0.0"}, want: "Cline"},
		{name: "Cline attribution pair", headers: map[string]string{"X-Title": "Cline", "HTTP-Referer": "https://cline.bot"}, want: "Cline"},
		{name: "Aider", headers: map[string]string{"Editor-Version": "aider/0.86.0"}, want: "Aider"},
		{name: "UA takes priority", headers: map[string]string{"User-Agent": "claude-cli/2.1.0", "originator": "codex_cli_rs"}, want: "Claude Code"},
		{name: "OpenAI SDK not guessed as CLI", headers: map[string]string{"User-Agent": "OpenAI/Python 1.1.0", "x-app": "cli"}, want: "OpenAI Python SDK"},
		{name: "async OpenAI SDK", headers: map[string]string{"User-Agent": "AsyncOpenAI/Python 1.1.0"}, want: "OpenAI Python SDK"},
		{name: "Azure OpenAI SDK", headers: map[string]string{"User-Agent": "AzureOpenAI/Python 1.1.0"}, want: "OpenAI Python SDK"},
		{name: "async Azure OpenAI SDK", headers: map[string]string{"User-Agent": "AsyncAzureOpenAI/Python 1.1.0"}, want: "OpenAI Python SDK"},
		{name: "Anthropic SDK", headers: map[string]string{"User-Agent": "Anthropic/Python 0.70.0"}, want: "Anthropic Python SDK"},
		{name: "async Anthropic SDK", headers: map[string]string{"User-Agent": "AsyncAnthropic/Python 0.70.0"}, want: "Anthropic Python SDK"},
		{name: "requests automation", headers: map[string]string{"User-Agent": "python-requests/2.32.5"}, want: "Python Requests"},
		{name: "HTTPX automation", headers: map[string]string{"User-Agent": "python-httpx/0.28.1"}, want: "Python HTTPX"},
		{name: "aiohttp automation", headers: map[string]string{"User-Agent": "Python/3.13 aiohttp/3.12.0"}, want: "Python aiohttp"},
		{name: "urllib automation", headers: map[string]string{"User-Agent": "Python-urllib/3.13"}, want: "Python urllib"},
		{name: "Python runtime only", headers: map[string]string{"User-Agent": "Python/3.13"}, want: "Python"},
		{name: "custom SDK only identifies language", headers: map[string]string{"User-Agent": "CustomClient/Python 1.0", "X-Stainless-Lang": " Python "}, want: "Python"},
		{name: "SDK wins over HTTP client", headers: map[string]string{"User-Agent": "python-httpx/0.28.1 OpenAI/Python 1.1.0"}, want: "OpenAI Python SDK"},
		{name: "DSH wins over SDK", headers: map[string]string{"User-Agent": "OpenAI/Python 1.1.0 deepseek-harness/0.1.5", "X-Stainless-Lang": "python"}, want: "DeepSeek Harness"},
		{name: "explicit application wins over SDK", headers: map[string]string{"User-Agent": "OpenAI/Python 1.1.0", "Editor-Version": "aider/0.86.0"}, want: "Aider"},
		{name: "language is not a substring", headers: map[string]string{"X-Stainless-Lang": "python-custom"}},
		{name: "Python product is not a substring", headers: map[string]string{"User-Agent": "not-python-requests/2.32.5"}},
		{name: "SDK product is not a substring", headers: map[string]string{"User-Agent": "NotOpenAI/Python 1.1.0"}},
		{name: "JavaScript SDK is not Python", headers: map[string]string{"User-Agent": "OpenAI/JS 1.1.0", "X-Stainless-Lang": "js"}, want: "OpenAI JavaScript SDK"},
		{name: "Anthropic JavaScript", headers: map[string]string{"User-Agent": "Anthropic/JS 0.70.0"}, want: "Anthropic JavaScript SDK"},
		{name: "OpenAI Go", headers: map[string]string{"User-Agent": "OpenAI/Go 2.0.0"}, want: "OpenAI Go SDK"},
		{name: "Anthropic Go", headers: map[string]string{"User-Agent": "Anthropic/Go 1.0.0"}, want: "Anthropic Go SDK"},
		{name: "OpenAI async Java", headers: map[string]string{"User-Agent": "OpenAIClientAsyncImpl/Java 3.0.0"}, want: "OpenAI Java SDK"},
		{name: "Anthropic Java", headers: map[string]string{"User-Agent": "AnthropicClientImpl/Java 1.0.0"}, want: "Anthropic Java SDK"},
		{name: "OpenAI Ruby", headers: map[string]string{"User-Agent": "OpenAI::Client/Ruby 0.1.0"}, want: "OpenAI Ruby SDK"},
		{name: "Anthropic Ruby", headers: map[string]string{"User-Agent": "Anthropic::Client/Ruby 0.1.0"}, want: "Anthropic Ruby SDK"},
		{name: "Anthropic PHP", headers: map[string]string{"User-Agent": "anthropic/PHP 0.1.0"}, want: "Anthropic PHP SDK"},
		{name: "OpenAI dotnet", headers: map[string]string{"User-Agent": "OpenAI/2.1.0 (.NET 8.0.0; Microsoft Windows 10.0.0)"}, want: "OpenAI .NET SDK"},
		{name: "Anthropic dotnet", headers: map[string]string{"User-Agent": "AnthropicClient/C# 1.0.0"}, want: "Anthropic .NET SDK"},
		{name: "OpenAI version does not prove language", headers: map[string]string{"User-Agent": "OpenAI/2.1.0"}},
		{name: "curl", headers: map[string]string{"User-Agent": "curl/8.12.0"}, want: "curl"},
		{name: "Wget", headers: map[string]string{"User-Agent": "Wget/1.25.0"}, want: "Wget"},
		{name: "Postman", headers: map[string]string{"User-Agent": "PostmanRuntime/7.43.0"}, want: "Postman"},
		{name: "Insomnia", headers: map[string]string{"User-Agent": "insomnia/10.0.0"}, want: "Insomnia"},
		{name: "HTTPie", headers: map[string]string{"User-Agent": "HTTPie/3.2.4"}, want: "HTTPie"},
		{name: "Axios", headers: map[string]string{"User-Agent": "axios/1.9.0"}, want: "Axios"},
		{name: "node-fetch bare UA", headers: map[string]string{"User-Agent": "node-fetch"}, want: "node-fetch"},
		{name: "Undici bare UA", headers: map[string]string{"User-Agent": "undici"}, want: "Undici"},
		{name: "Go HTTP", headers: map[string]string{"User-Agent": "Go-http-client/1.1"}, want: "Go HTTP Client"},
		{name: "Java HTTP", headers: map[string]string{"User-Agent": "Java-http-client/21.0.2"}, want: "Java HTTP Client"},
		{name: "OkHttp", headers: map[string]string{"User-Agent": "okhttp/4.12.0"}, want: "OkHttp"},
		{name: "Apache HTTP", headers: map[string]string{"User-Agent": "Apache-HttpClient/4.5.14 (Java/17.0.2)"}, want: "Apache HttpClient"},
		{name: "Guzzle", headers: map[string]string{"User-Agent": "GuzzleHttp/7"}, want: "Guzzle"},
		{name: "Ruby bare UA", headers: map[string]string{"User-Agent": "Ruby"}, want: "Ruby"},
		{name: "Node fetch runtime", headers: map[string]string{"User-Agent": "node"}, want: "Node.js"},
		{name: "PowerShell", headers: map[string]string{"User-Agent": "Mozilla/5.0 (Windows NT 10.0) WindowsPowerShell/5.1.19041.1"}, want: "PowerShell"},
		{name: "n8n bare UA", headers: map[string]string{"User-Agent": "n8n"}, want: "n8n"},
		{name: "n8n compatible UA", headers: map[string]string{"User-Agent": "Mozilla/5.0 (compatible; n8n/1.123.0; +https://n8n.io/)"}, want: "n8n"},
		{name: "CodeWhale compatible UA", headers: map[string]string{"User-Agent": "Mozilla/5.0 (compatible; codewhale/0.9.11; +https://github.com/Hmbown/CodeWhale)"}, want: "CodeWhale"},
		{name: "Oh My Pi", headers: map[string]string{"User-Agent": "omp/18.8.9"}, want: "Oh My Pi"},
		{name: "QBankStudio before runtime", headers: map[string]string{"User-Agent": "Bun/1.4.3 QBankStudio/1.0"}, want: "QBankStudio"},
		{name: "Codex exec is Codex CLI", headers: map[string]string{"User-Agent": "codex_exec/0.166.0"}, want: "Codex CLI"},
		{name: "Claude Desktop", headers: map[string]string{"User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Claude/1.0 Chrome/128.0.0.0 Electron/32.0.0 Safari/537.36"}, want: "Claude Desktop"},
		{name: "Claude alone does not identify desktop", headers: map[string]string{"User-Agent": "Claude/1.0"}},
		{name: "Electron alone does not identify Claude", headers: map[string]string{"User-Agent": "unrelated-claude/1.0 Electron/32.0.0"}},
		{name: "Bun runtime", headers: map[string]string{"User-Agent": "Bun/1.4.3"}, want: "Bun"},
		{name: "dsprobe", headers: map[string]string{"User-Agent": "dsprobe/1.0"}, want: "dsprobe"},
		{name: "unrelated dsprobe substring", headers: map[string]string{"User-Agent": "my-dsprobe/1.0"}},
		{name: "Codex desktop", headers: map[string]string{"User-Agent": "Codex Desktop/0.166 (Windows NT 10.0)"}, want: "Codex Desktop"},
		{name: "unrelated desktop", headers: map[string]string{"User-Agent": "Codex Helper Desktop/0.166"}},
		{name: "WorkBuddy", headers: map[string]string{"User-Agent": "WorkBuddy/5.9.4 workbuddy-ai/5.9.4 CLI/2.165.0"}, want: "WorkBuddy"},
		{name: "Grok pager", headers: map[string]string{"User-Agent": "grok-pager/1.0.70 grok-shell/1.0.70"}, want: "grok-pager"},
		{name: "Grok shell", headers: map[string]string{"User-Agent": "grok-shell/1.0.70"}, want: "grok-shell"},
		{name: "ZCode", headers: map[string]string{"User-Agent": "ZCode/3.17.2 ai-sdk/provider-utils/4.0.27 runtime/node.js/24"}, want: "ZCode"},
		{name: "Sub2 API", headers: map[string]string{"User-Agent": "Sub2-API/1.0 (Android)"}, want: "Sub2-API"},
		{name: "Sub2API DeepSeek", headers: map[string]string{"User-Agent": "Sub2API/DeepSeek"}, want: "Sub2-API"},
		{name: "Sub2API version", headers: map[string]string{"User-Agent": "Sub2API/0.2.7"}, want: "Sub2-API"},
		{name: "unrelated Sub2API product", headers: map[string]string{"User-Agent": "not-Sub2API/0.2.7"}},
		{name: "Sub2API missing version", headers: map[string]string{"User-Agent": "Sub2API/"}},
		{name: "Sub2API Insight run", headers: map[string]string{"User-Agent": "Sub2API-Insight-GroupAvailability-12345678-1234-4123-8123-123456789abc"}, want: "Sub2API Insight"},
		{name: "Insight UUID is required", headers: map[string]string{"User-Agent": "Sub2API-Insight-GroupAvailability-not-a-uuid"}},
		{name: "Insight UUID hex is required", headers: map[string]string{"User-Agent": "Sub2API-Insight-GroupAvailability-12345678-1234-4123-8123-123456789abz"}},
		{name: "Insight run prefix is exact", headers: map[string]string{"User-Agent": "unrelated-Sub2API-Insight-GroupAvailability-12345678-1234-4123-8123-123456789abc"}},
		{name: "Insight run suffix is not accepted", headers: map[string]string{"User-Agent": "Sub2API-Insight-GroupAvailability-12345678-1234-4123-8123-123456789abc-extra"}},
		{name: "magpie declared product", headers: map[string]string{"User-Agent": "magpie/0.1.4385"}, want: "magpie"},
		{name: "RikkaHub Android", headers: map[string]string{"User-Agent": "RikkaHub-Android/3.2.0"}, want: "RikkaHub-Android"},
		{name: "PaperRadar", headers: map[string]string{"User-Agent": "PaperRadar/0.2 (personal research literature monitor)"}, want: "PaperRadar"},
		{name: "AstrBot", headers: map[string]string{"User-Agent": "astrbot/4.30.0-alpha.1"}, want: "AstrBot"},
		{name: "Tavo", headers: map[string]string{"User-Agent": "Tavo/1.9.0 (Flutter/3.41.9; android/36) +https://tavoai.dev"}, want: "Tavo"},
		{name: "declared group verification tool", headers: map[string]string{"User-Agent": "All-Groups-Quality-Verification/20261116"}, want: "All-Groups-Quality-Verification"},
		{name: "declared audit tool", headers: map[string]string{"User-Agent": "chanshui-audit/2.0"}, want: "chanshui-audit"},
		{name: "bare audit name is insufficient", headers: map[string]string{"User-Agent": "chanshui-audit"}},
		{name: "P JS identifies only a generic JavaScript client", headers: map[string]string{"User-Agent": "P/JS 6.49.0"}, want: "JavaScript client"},
		{name: "P JS future version", headers: map[string]string{"User-Agent": "P/JS 7.0.12"}, want: "JavaScript client"},
		{name: "P JS requires a complete version", headers: map[string]string{"User-Agent": "P/JS 6.49"}},
		{name: "P JS rejects a nonnumeric version", headers: map[string]string{"User-Agent": "P/JS latest"}},
		{name: "P JS rejects a leading zero version", headers: map[string]string{"User-Agent": "P/JS 06.49.0"}},
		{name: "P JS product must be exact", headers: map[string]string{"User-Agent": "NotP/JS 6.49.0"}},
		{name: "P JS is not inferred from an embedded declaration", headers: map[string]string{"User-Agent": "note P/JS 6.49.0"}},
		{name: "P JS does not accept trailing text", headers: map[string]string{"User-Agent": "P/JS 6.49.0 extra"}},
		{name: "CLI originator wins over generic P JS", headers: map[string]string{"User-Agent": "P/JS 6.49.0", "Originator": "codex_cli_rs"}, want: "Codex CLI"},
		{name: "explicit application wins over generic P JS", headers: map[string]string{"User-Agent": "P/JS 6.49.0", "X-Client-Name": "Research Runner"}, want: "Research Runner"},
		{name: "known SDK wins over P JS product", headers: map[string]string{"User-Agent": "P/JS 6.49.0 OpenAI/JS 6.49.0"}, want: "OpenAI JavaScript SDK"},
		{name: "known runtime wins over generic P JS", headers: map[string]string{"User-Agent": "P/JS 6.49.0", "X-Stainless-Lang": "js", "X-Stainless-Runtime": "node"}, want: "Node.js"},
		{name: "AI SDK observed provider and utils", headers: map[string]string{"User-Agent": "ai-sdk/openai-compatible/2.0.26 ai-sdk/provider-utils/4.0.13 runtime/browser"}, want: "Vercel AI SDK"},
		{name: "AI SDK provider utils", headers: map[string]string{"User-Agent": "ai-sdk/provider-utils/4.0.13"}, want: "Vercel AI SDK"},
		{name: "AI SDK missing version", headers: map[string]string{"User-Agent": "ai-sdk/openai-compatible/"}},
		{name: "AI SDK unknown package", headers: map[string]string{"User-Agent": "ai-sdk/private-package/2.0.26"}},
		{name: "AI SDK package substring not accepted", headers: map[string]string{"User-Agent": "ai-sdk/not-openai-compatible/2.0.26"}},
		{name: "AI SDK unknown version not accepted", headers: map[string]string{"User-Agent": "ai-sdk/openai-compatible/private"}},
		{name: "AI SDK product substring not accepted", headers: map[string]string{"User-Agent": "not-ai-sdk/openai-compatible/2.0.26"}},
		{name: "Dart", headers: map[string]string{"User-Agent": "Dart/3.5 (dart:io)"}, want: "Dart"},
		{name: "Sub2 native search test", headers: map[string]string{"User-Agent": "Sub2-authorized-native-search-test"}, want: "Sub2-authorized-native-search-test"},
		{name: "Sub2 native search test only matches full user agent", headers: map[string]string{"User-Agent": "unrelated Sub2-authorized-native-search-test"}},
		{name: "declared Dify product", headers: map[string]string{"User-Agent": "OpenAI/Python 1.1.0 Dify/1.0.0"}, want: "Dify"},
		{name: "declared Flowise product", headers: map[string]string{"User-Agent": "axios/1.9.0 Flowise/3.0.0"}, want: "Flowise"},
		{name: "LangChain product", headers: map[string]string{"User-Agent": "langchain-js/0-ChatConnection google-api-nodejs-client/8.9.0"}, want: "LangChain"},
		{name: "declared custom automation", headers: map[string]string{"X-Client-Name": " 自动化平台 nightly-v2.1 ", "User-Agent": "python-requests/2.32.5"}, want: "自动化平台 nightly-v2.1"},
		{name: "custom app wins over platform", headers: map[string]string{"X-Client-Name": "Regression Runner", "User-Agent": "n8n"}, want: "Regression Runner"},
		{name: "CLI wins over explicit name", headers: map[string]string{"X-Client-Name": "Custom Runner", "User-Agent": "deepseek-harness/0.1.5 n8n/1.0.0"}, want: "DeepSeek Harness"},
		{name: "Read Frog browser extension", headers: map[string]string{"Origin": readFrogOrigin, "User-Agent": browserUserAgent}, want: "Read Frog"},
		{name: "Read Frog origin without user agent", headers: map[string]string{"Origin": readFrogOrigin}, want: "Read Frog"},
		{name: "Read Frog lowercase header name", headerValues: http.Header{"origin": {readFrogOrigin}}, want: "Read Frog"},
		{name: "CLI wins over extension", headers: map[string]string{"Origin": readFrogOrigin, "User-Agent": "codex_cli_rs/0.100"}, want: "Codex CLI"},
		{name: "explicit name wins over extension", headers: map[string]string{"Origin": readFrogOrigin, "User-Agent": browserUserAgent, "X-Client-Name": "Custom Runner"}, want: "Custom Runner"},
		{name: "known application wins over extension", headers: map[string]string{"Origin": readFrogOrigin, "User-Agent": "n8n/1.123.0"}, want: "n8n"},
		{name: "extension wins over SDK", headers: map[string]string{"Origin": readFrogOrigin, "User-Agent": "OpenAI/JS 1.1.0"}, want: "Read Frog"},
		{name: "extension wins over HTTP client", headers: map[string]string{"Origin": readFrogOrigin, "User-Agent": "axios/1.9.0"}, want: "Read Frog"},
		{name: "extension origin path is not accepted", headers: map[string]string{"Origin": readFrogOrigin + "/", "User-Agent": browserUserAgent}},
		{name: "extension origin whitespace is not normalized", headers: map[string]string{"Origin": " " + readFrogOrigin + " ", "User-Agent": browserUserAgent}},
		{name: "extension origin suffix is not accepted", headers: map[string]string{"Origin": readFrogOrigin + ".example.com", "User-Agent": browserUserAgent}},
		{name: "extension origin concatenation is not accepted", headers: map[string]string{"Origin": readFrogOrigin + ", https://example.com", "User-Agent": browserUserAgent}},
		{name: "extension origin space separated list is not accepted", headers: map[string]string{"Origin": readFrogOrigin + " https://example.com", "User-Agent": browserUserAgent}},
		{name: "extension origin query is not accepted", headers: map[string]string{"Origin": readFrogOrigin + "?source=read-frog", "User-Agent": browserUserAgent}},
		{name: "extension origin credentials are not accepted", headers: map[string]string{"Origin": "chrome-extension://private@modkelfkcfjpgbfmnbnllalkiogfofhb", "User-Agent": browserUserAgent}},
		{name: "extension ID over HTTPS is not accepted", headers: map[string]string{"Origin": "https://modkelfkcfjpgbfmnbnllalkiogfofhb", "User-Agent": browserUserAgent}},
		{name: "extension name is not an origin identity", headers: map[string]string{"Origin": "chrome-extension://read-frog", "User-Agent": browserUserAgent}},
		{name: "repeated extension origins are not accepted", headerValues: http.Header{"Origin": {readFrogOrigin, readFrogOrigin}, "User-Agent": {browserUserAgent}}},
		{name: "second extension origin is not accepted", headerValues: http.Header{"Origin": {"https://example.com", readFrogOrigin}, "User-Agent": {browserUserAgent}}},
		{name: "differently cased duplicate origins are not accepted", headerValues: http.Header{"Origin": {readFrogOrigin}, "origin": {"https://example.com"}, "User-Agent": {browserUserAgent}}},
		{name: "unknown origin alone preserves normal HTTP", headers: map[string]string{"Origin": "https://example.com"}, want: "Normal HTTP"},
		{name: "runtime only from compatible language", headers: map[string]string{"X-Stainless-Lang": "js", "X-Stainless-Runtime": "node"}, want: "Node.js"},
		{name: "language without runtime", headers: map[string]string{"X-Stainless-Lang": "go"}, want: "Go"},
		{name: "inconsistent runtime does not override language", headers: map[string]string{"X-Stainless-Lang": "python", "X-Stainless-Runtime": "node"}, want: "Python"},
		{name: "unknown runtime never becomes a label", headers: map[string]string{"X-Stainless-Lang": "js", "X-Stainless-Runtime": "internal-secret"}, want: "JavaScript"},
		{name: "platform substring not trusted", headers: map[string]string{"User-Agent": "not-n8n/1.0.0"}},
		{name: "CodeWhale substring not trusted", headers: map[string]string{"User-Agent": "Mozilla/5.0 (compatible; not-codewhale/0.9.11; +https://github.com/Hmbown/CodeWhale)"}},
		{name: "desktop Chromium browser", headers: map[string]string{"User-Agent": desktopChromium}, want: "Chromium browser"},
		{name: "Edge suffix is not generic Chromium", headers: map[string]string{"User-Agent": desktopChromium + " Edg/128.0.0.0"}},
		{name: "Opera suffix is not generic Chromium", headers: map[string]string{"User-Agent": desktopChromium + " OPR/128.0.0.0"}},
		{name: "extension wins over browser", headers: map[string]string{"User-Agent": desktopChromium, "Origin": readFrogOrigin}, want: "Read Frog"},
		{name: "SDK wins over browser", headers: map[string]string{"User-Agent": desktopChromium, "X-Stainless-Lang": "python"}, want: "Python"},
		{name: "browser does not imply automation", headers: map[string]string{"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) Chrome/130.0.0.0 Safari/537.36"}},
		{name: "unknown product is not copied", headers: map[string]string{"User-Agent": "private-product-secret/1.0"}},
		{name: "URL is not a client name", headers: map[string]string{"X-Client-Name": "https://private.example/path", "User-Agent": "curl/8.12.0"}, want: "curl"},
		{name: "credentials are not a client name", headers: map[string]string{"X-Client-Name": "sk-proj-not-retained"}},
		{name: "bearer credentials are not a client name", headers: map[string]string{"X-Client-Name": "Bearer not-retained"}},
		{name: "JWT is not a client name", headers: map[string]string{"X-Client-Name": "eyJhbGciOiJIUzI1NiJ9.e30.fake"}},
		{name: "email is not a client name", headers: map[string]string{"X-Client-Name": "private@example.com"}},
		{name: "control characters are not trimmed away", headers: map[string]string{"X-Client-Name": "Runner\n"}},
		{name: "name length is bounded", headers: map[string]string{"X-Client-Name": strings.Repeat("a", 65)}},
		{name: "nil headers are normal HTTP", want: "Normal HTTP"},
		{name: "empty headers are normal HTTP", headers: map[string]string{}, want: "Normal HTTP"},
		{
			name: "inbound HTTP request without source declarations",
			headers: map[string]string{
				"Accept": "*/*", "Accept-Encoding": "gzip", "Authorization": "Bearer not-retained",
				"Content-Length": "123", "Content-Type": "application/json",
				"X-Forwarded-For": "192.0.2.10", "X-Forwarded-Host": "api.example.com", "X-Forwarded-Proto": "https",
			},
			want: "Normal HTTP",
		},
		{
			name: "empty source declarations are normal HTTP",
			headers: map[string]string{
				"User-Agent": "", "Originator": "", "Editor-Version": "", "X-Title": "",
				"HTTP-Referer": "", "X-Client-Name": "", "X-Stainless-Lang": "", "X-Stainless-Runtime": "",
			},
			want: "Normal HTTP",
		},
		{
			name: "whitespace source declarations are normal HTTP",
			headers: map[string]string{
				"User-Agent": " \t ", "Originator": " \t ", "Editor-Version": " \t ", "X-Title": " \t ",
				"HTTP-Referer": " \t ", "X-Client-Name": " \t ", "X-Stainless-Lang": " \t ", "X-Stainless-Runtime": " \t ",
			},
			want: "Normal HTTP",
		},
		{name: "unknown originator stays unknown", headers: map[string]string{"Originator": "private-originator"}},
		{name: "unknown editor stays unknown", headers: map[string]string{"Editor-Version": "private-editor/1.0"}},
		{name: "referer alone insufficient", headers: map[string]string{"HTTP-Referer": "https://cline.bot"}},
		{name: "runtime alone stays unknown", headers: map[string]string{"X-Stainless-Runtime": "private-runtime"}},
		{name: "later source declaration stays unknown", headerValues: http.Header{"User-Agent": {" \t ", "private-product/1.0"}}},
		{name: "missing product version", headers: map[string]string{"User-Agent": "python-requests/"}},
		{name: "unrelated SDK", headers: map[string]string{"User-Agent": "anthropic-python/1.0.0", "x-opencode-session": "arbitrary"}},
		{name: "title alone insufficient", headers: map[string]string{"X-Title": "Cline"}},
		{name: "substring not product", headers: map[string]string{"User-Agent": "not-claude-cli/1.0"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			c.Request.Header = test.headerValues.Clone()
			if test.headers != nil {
				c.Request.Header = make(http.Header)
			}
			for key, value := range test.headers {
				c.Request.Header.Set(key, value)
			}
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions}
			originalHeaders := c.Request.Header.Clone()
			defer BeginRequestMetadata(c, info)()
			assert.Equal(t, originalHeaders, c.Request.Header, "source attribution must not alter the original request headers")
			// Later upstream header overrides must not replace the original source.
			c.Request.Header = make(http.Header)
			c.Request.Header.Set("User-Agent", "opencode/99.0.0")
			c.Request.Header.Set("Origin", readFrogOrigin)
			other := model.NewLogOther()
			AppendRequestMetadata(c, info, other)
			values := other.Snapshot()
			if test.want == "" {
				assert.NotContains(t, values, "client_tool")
			} else {
				assert.Equal(t, test.want, values["client_tool"])
			}
			assert.NotContains(t, other.JSONString(), "opencode/99.0.0")
		})
	}
}

func TestRequestSourceRulesPrecedenceAndOriginalHeaders(t *testing.T) {
	original := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(original)) })
	const rules = `[
		{"enabled":false,"name":"Disabled","conditions":[{"header":"User-Agent","match":"prefix","value":"codex"}]},
		{"enabled":true,"name":"  Custom client  ","conditions":[
			{"header":"user-agent","match":"regex","value":"^codex_cli_rs/[0-9.]+$"},
			{"header":"X-Title","match":"contains","value":"TEAM"},
			{"header":"Originator","match":"exact","value":"CLI","case_sensitive":true},
			{"header":"Editor-Version","match":"prefix","value":"EDITOR/"}]},
		{"enabled":true,"name":"Later rule","conditions":[{"header":"User-Agent","match":"prefix","value":"codex"}]}
	]`
	require.NoError(t, operation_setting.ValidateRequestSourceRulesJSON(rules))
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(rules))
	header := http.Header{"User-Agent": {"codex_cli_rs/1.2.3"}, "X-Title": {"my-team-runner"}, "Originator": {"CLI"}, "Editor-Version": {"editor/1"}}
	assert.Equal(t, "Custom client", IdentifyRequestClient(header), "the first enabled custom rule precedes built-ins")
	header.Set("Originator", "cli")
	assert.Equal(t, "Later rule", IdentifyRequestClient(header), "all conditions must match, including case sensitivity")
	header.Set("Originator", "CLI")
	var saved []operation_setting.RequestSourceRule
	require.NoError(t, common.UnmarshalJsonStr(operation_setting.RequestSourceRulesJSONString(), &saved))
	require.Len(t, saved, 3)
	assert.False(t, saved[0].Enabled)
	assert.Equal(t, "Custom client", saved[1].Name)
	assert.Equal(t, "User-Agent", saved[1].Conditions[0].Header)
	assert.True(t, saved[1].Conditions[2].CaseSensitive)
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(operation_setting.RequestSourceRulesJSONString()))

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Request.Header = header.Clone()
	info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAIResponses, RelayMode: relayconstant.RelayModeResponses}
	defer BeginRequestMetadata(c, info)()
	assert.Equal(t, header, c.Request.Header, "source identification must not alter incoming headers")
	c.Request.Header.Set("User-Agent", "upstream-only/1.0")
	other := model.NewLogOther()
	AppendRequestMetadata(c, info, other)
	assert.Equal(t, "Custom client", other.Snapshot()["client_tool"])
	assert.NotContains(t, other.JSONString(), "upstream-only/1.0")

	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON("[]"))
	assert.Equal(t, "[]", operation_setting.RequestSourceRulesJSONString())
	assert.Equal(t, "Codex CLI", IdentifyRequestClient(header), "clearing rules restores built-in recognition")
	assert.Equal(t, "Normal HTTP", IdentifyRequestClient(nil))
}

func TestRequestSourceRulesMatchModesAndHeaderBounds(t *testing.T) {
	original := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(original)) })
	for _, test := range []struct {
		name    string
		mode    string
		pattern string
		exact   bool
		header  http.Header
		want    string
	}{
		{name: "exact ignores case by default", mode: "exact", pattern: "client", header: http.Header{"X-Source": {"CLIENT"}}, want: "Configured"},
		{name: "exact does not trim values", mode: "exact", pattern: "client", header: http.Header{"X-Source": {" client"}}},
		{name: "exact sensitive", mode: "exact", pattern: "client", exact: true, header: http.Header{"X-Source": {"CLIENT"}}},
		{name: "prefix sensitive", mode: "prefix", pattern: "Client/", exact: true, header: http.Header{"X-Source": {"Client/1"}}, want: "Configured"},
		{name: "contains ignores case", mode: "contains", pattern: "CLIENT", header: http.Header{"X-Source": {"my-client/1"}}, want: "Configured"},
		{name: "regex syntax retains case", mode: "regex", pattern: `^\p{Lu}{2}/[0-9]+$`, exact: true, header: http.Header{"X-Source": {"AB/1"}}, want: "Configured"},
		{name: "regex sensitive", mode: "regex", pattern: "^Client/[0-9]+$", exact: true, header: http.Header{"X-Source": {"client/1"}}},
		{name: "regex ignores case", mode: "regex", pattern: "^Client/[0-9]+$", header: http.Header{"X-Source": {"client/1"}}, want: "Configured"},
		{name: "any whole header value", mode: "exact", pattern: "client", header: http.Header{"X-Source": {"other", "client"}}, want: "Configured"},
		{name: "case variants are one header", mode: "exact", pattern: "client", header: http.Header{"x-source": {"other"}, "X-SOURCE": {"client"}}, want: "Configured"},
		{name: "values are never joined", mode: "exact", pattern: "client,other", header: http.Header{"X-Source": {"client", "other"}}},
		{name: "missing header cannot match empty regex", mode: "regex", pattern: "^$"},
		{name: "one oversized value rejects entire header", mode: "prefix", pattern: "client", header: http.Header{"X-Source": {"client", strings.Repeat("x", 8193)}}},
		{name: "combined bytes are bounded", mode: "prefix", pattern: "client", header: http.Header{"X-Source": {"client", strings.Repeat("x", 4096), strings.Repeat("x", 4096)}}},
		{name: "case variants share byte bound", mode: "prefix", pattern: "client", header: http.Header{"X-Source": {"client"}, "x-source": {strings.Repeat("x", 8192)}}},
		{name: "exact byte boundary accepted", mode: "prefix", pattern: "client", header: http.Header{"X-Source": {"client" + strings.Repeat("x", 8186)}}, want: "Configured"},
		{name: "value count is bounded", mode: "prefix", pattern: "client", header: http.Header{"X-Source": append([]string{"client"}, make([]string, 32)...)}},
		{name: "exact value count accepted", mode: "prefix", pattern: "client", header: http.Header{"X-Source": append([]string{"client"}, make([]string, 31)...)}, want: "Configured"},
	} {
		t.Run(test.name, func(t *testing.T) {
			encoded, err := common.Marshal([]operation_setting.RequestSourceRule{{Enabled: true, Name: "Configured", Conditions: []operation_setting.RequestSourceCondition{{Header: "X-Source", Match: test.mode, Value: test.pattern, CaseSensitive: test.exact}}}})
			require.NoError(t, err)
			require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(string(encoded)))
			assert.Equal(t, test.want, operation_setting.IdentifyConfiguredRequestSource(test.header))
		})
	}
}

func TestRequestSourceRulesInvalidLoadsPreserveLastSnapshot(t *testing.T) {
	original := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(original)) })
	const validRule = `{"enabled":true,"name":"Configured","conditions":[{"header":"User-Agent","match":"prefix","value":"client"}]}`
	const good = `[` + validRule + `]`
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(good))
	saved := operation_setting.RequestSourceRulesJSONString()
	largeRule := strings.Replace(validRule, `"value":"client"`, `"value":"`+strings.Repeat("<", 512)+`"`, 1)
	oversizedCanonical := "[" + strings.Repeat(largeRule+",", 99) + largeRule + "]"
	require.Less(t, len(oversizedCanonical), 128*1024, "normalizing JSON escapes must not create a setting that cannot be loaded again")
	for _, raw := range []string{
		"", "null", "{}", "[1]", "[null]", "[{}]", "[] trailing", "[",
		strings.Repeat(" ", 128*1024) + "[]",
		oversizedCanonical,
		"[" + strings.Repeat(validRule+",", 100) + validRule + "]",
		strings.Replace(good, `"enabled":true`, `"enabled":"true"`, 1),
		strings.Replace(good, `"enabled":true`, `"enabled":null`, 1),
		strings.Replace(good, `"enabled":true`, `"enabled":true,"typo":true`, 1),
		strings.Replace(good, `"name":"Configured"`, `"name":123`, 1),
		strings.Replace(good, `"name":"Configured"`, `"name":null`, 1),
		strings.Replace(good, `"Configured"`, `"sk-never-retained"`, 1),
		strings.Replace(good, `"Configured"`, `"{{User-Agent}}"`, 1),
		strings.Replace(good, `"Configured"`, `"`+strings.Repeat("x", 65)+`"`, 1),
		strings.Replace(good, `"Configured"`, `"Runner\n"`, 1),
		strings.Replace(good, `[{"header":"User-Agent","match":"prefix","value":"client"}]`, `[]`, 1),
		strings.Replace(good, `[{"header":"User-Agent","match":"prefix","value":"client"}]`, `null`, 1),
		strings.Replace(good, `"conditions":[`, `"conditions":[null,`, 1),
		strings.Replace(good, `"conditions":[`, `"conditions":[`+strings.Repeat(`{"header":"User-Agent","match":"exact","value":"x"},`, 8), 1),
		strings.Replace(good, `"value":"client"`, `"value":"client","case_sensitive":null`, 1),
		strings.Replace(good, `"value":"client"`, `"value":"client","case_sensitive":"false"`, 1),
		strings.Replace(good, `"value":"client"`, `"value":"client","extra":true`, 1),
		strings.Replace(good, `"value":"client"`, `"value":null`, 1),
		strings.Replace(good, `"value":"client"`, `"value":""`, 1),
		strings.Replace(good, `"value":"client"`, `"value":"`+strings.Repeat("x", 513)+`"`, 1),
		strings.Replace(good, `"match":"prefix"`, `"match":"glob"`, 1),
		strings.Replace(good, `"match":"prefix","value":"client"`, `"match":"regex","value":"("`, 1),
		strings.Replace(strings.Replace(good, `"enabled":true`, `"enabled":false`, 1), `"match":"prefix","value":"client"`, `"match":"regex","value":"(?=unsupported)"`, 1),
	} {
		err := operation_setting.ValidateRequestSourceRulesJSON(raw)
		require.Error(t, err)
		var message *common.Message
		require.ErrorAs(t, err, &message)
		assert.NotContains(t, message.Error(), "sk-never-retained")
		require.Error(t, operation_setting.LoadRequestSourceRulesJSON(raw))
		assert.Equal(t, saved, operation_setting.RequestSourceRulesJSONString())
		assert.Equal(t, "Configured", IdentifyRequestClient(http.Header{"User-Agent": {"client/1"}}))
	}
	for _, name := range []string{"Authorization", "Proxy-Authorization", "Cookie", "Set-Cookie", "X-Api-Key", "api_key", "X-APIKEY", "X-Access-Key-Id", "X-Authentication", "X-Password", "Client-Secret", "X-Credential", "X-Access-Token", "X-CSRF-Token", "Bad Header", " User-Agent", "User-Agent\r\n", "来源"} {
		encoded, err := common.Marshal([]operation_setting.RequestSourceRule{{Enabled: true, Name: "Configured", Conditions: []operation_setting.RequestSourceCondition{{Header: name, Match: "exact", Value: "private-value"}}}})
		require.NoError(t, err)
		err = operation_setting.LoadRequestSourceRulesJSON(string(encoded))
		require.Error(t, err, name)
		assert.NotContains(t, err.Error(), "private-value")
		assert.Equal(t, saved, operation_setting.RequestSourceRulesJSONString())
	}
	assert.NoError(t, operation_setting.ValidateRequestSourceRulesJSON(strings.Replace(good, "User-Agent", "X-Token-Count", 1)))
	assert.NoError(t, operation_setting.ValidateRequestSourceRulesJSON(strings.Replace(good, `"enabled":true,`, "", 1)), "missing enabled defaults to disabled")
	assert.Equal(t, saved, operation_setting.RequestSourceRulesJSONString(), "validation alone never activates rules")
}

func TestBuiltinRequestSourceCatalogRemainsAvailableWithOverrides(t *testing.T) {
	original := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(original)) })
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(`[{"enabled":true,"name":"Custom CLI","conditions":[{"header":"User-Agent","match":"prefix","value":"codex-cli/"}]}]`))
	header := http.Header{"User-Agent": {"codex-cli/1.0"}}
	assert.Equal(t, "Custom CLI", IdentifyRequestClient(header))

	catalog := map[string][]map[string]string{}
	for _, rule := range BuiltinRequestSourceRules() {
		catalog[rule.Name] = rule.Examples
	}
	assert.Contains(t, catalog["Codex CLI"], map[string]string{"User-Agent": "codex-cli/1.0"})
	assert.NotContains(t, catalog, "Custom CLI")
	assert.Contains(t, catalog["Normal HTTP"], map[string]string{})
	assert.Contains(t, catalog["X-Client-Name"], map[string]string{"X-Client-Name": "Example client"})
	assert.Contains(t, catalog["Cline"], map[string]string{"X-Title": "Cline", "HTTP-Referer": "https://cline.bot"})
	assert.Contains(t, catalog["Sub2-API"], map[string]string{"User-Agent": "sub2api/1.0"})
	key := operation_setting.BuiltinRequestSourceOptionPrefix + "Codex CLI"
	setting, err := common.Marshal(operation_setting.BuiltinRequestSourceSettingFor("Codex CLI"))
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadBuiltinRequestSourceOption(key, string(setting))) })
	require.NoError(t, operation_setting.LoadBuiltinRequestSourceOption(key, `{"enabled":false}`))
	assert.Equal(t, "", IdentifyRequestClient(http.Header{"Originator": {"codex_cli_rs"}}))
	assert.Equal(t, "Custom CLI", IdentifyRequestClient(header))
	require.NoError(t, operation_setting.LoadBuiltinRequestSourceOption(key, `{"enabled":true,"display_name":"Codex terminal"}`))
	assert.Equal(t, "Codex terminal", IdentifyRequestClient(http.Header{"Originator": {"codex_cli_rs"}}))
	// A self-declared name is controlled by its own recognizer even if it
	// happens to spell another recognizer's name.
	assert.Equal(t, "Codex CLI", IdentifyRequestClient(http.Header{"X-Client-Name": {"Codex CLI"}}))
}

func TestRequestSourceRulesConcurrentSnapshots(t *testing.T) {
	original := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(original)) })
	const first = `[{"enabled":true,"name":"First","conditions":[{"header":"User-Agent","match":"exact","value":"client"}]}]`
	second := strings.Replace(first, "First", "Second", 1)
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(first))
	header := http.Header{"User-Agent": {"client"}}
	start := make(chan struct{})
	var workers sync.WaitGroup
	for _, rules := range []string{first, second} {
		workers.Go(func() {
			<-start
			for range 32 {
				assert.NoError(t, operation_setting.LoadRequestSourceRulesJSON(rules))
			}
		})
	}
	workers.Go(func() {
		<-start
		for range 64 {
			assert.Contains(t, []string{"First", "Second"}, IdentifyRequestClient(header))
			var rules []operation_setting.RequestSourceRule
			if assert.NoError(t, common.UnmarshalJsonStr(operation_setting.RequestSourceRulesJSONString(), &rules)) && assert.Len(t, rules, 1) {
				assert.Contains(t, []string{"First", "Second"}, rules[0].Name)
			}
		}
	})
	close(start)
	workers.Wait()
}

func TestRequestSourceSystemPromptProtocolAndBounds(t *testing.T) {
	previous := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(previous)) })
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON("[]"))
	const claude = "You are Claude Code, Anthropic's official CLI for Claude."
	const codex = "You are Codex, an agent based on GPT-6."
	const cline = "You are Cline, a highly skilled software engineer."
	header := http.Header{"User-Agent": {"Sub2API/DeepSeek"}}
	for _, tc := range []struct {
		name, body, want string
		request          dto.Request
	}{
		{"chat system", `{"messages":[{"role":"system","content":"` + claude + `"}]}`, "Claude Code", &dto.GeneralOpenAIRequest{}},
		{"chat developer", `{"messages":[{"role":"developer","content":[{"type":"text","text":"` + codex + `"}]}]}`, "Codex", &dto.GeneralOpenAIRequest{}},
		{"claude string", `{"system":"` + claude + `"}`, "Claude Code", &dto.ClaudeRequest{}},
		{"claude text block", `{"system":[{"type":"text","text":"` + claude + `"}]}`, "Claude Code", &dto.ClaudeRequest{}},
		{"responses instructions", `{"instructions":"` + codex + `"}`, "Codex", &dto.OpenAIResponsesRequest{}},
		{"responses developer", `{"input":[{"type":"message","role":"developer","content":[{"type":"input_text","text":"` + cline + `"}]}]}`, "Cline", &dto.OpenAIResponsesRequest{}},
		{"compaction system", `{"input":[{"role":"system","content":"` + codex + `"}]}`, "Codex", &dto.OpenAIResponsesCompactionRequest{}},
		{"gemini camel", `{"systemInstruction":{"parts":[{"text":"You are OpenCode, a coding agent."}]}}`, "OpenCode", &dto.GeminiChatRequest{}},
		{"gemini snake", `{"system_instruction":{"parts":[{"text":"` + cline + `"}]}}`, "Cline", &dto.GeminiChatRequest{}},
		{"user text cannot identify", `{"messages":[{"role":"user","content":"` + claude + `"},{"role":"assistant","content":"` + codex + `"},{"role":"tool","content":"` + cline + `"}]}`, "Sub2-API", &dto.GeneralOpenAIRequest{}},
		{"claude user ignored", `{"messages":[{"role":"user","content":"` + claude + `"}]}`, "Sub2-API", &dto.ClaudeRequest{}},
		{"responses user and tool ignored", `{"input":[{"role":"user","content":"` + claude + `"},{"type":"function_call_output","role":"system","content":"` + codex + `"}]}`, "Sub2-API", &dto.OpenAIResponsesRequest{}},
		{"gemini user ignored", `{"contents":[{"role":"user","parts":[{"text":"` + cline + `"}]}]}`, "Sub2-API", &dto.GeminiChatRequest{}},
		{"image and tool fields ignored", `{"system":[{"type":"image","text":"` + claude + `","source":{"data":"` + codex + `"}}],"tools":[{"description":"` + cline + `"}]}`, "Sub2-API", &dto.ClaudeRequest{}},
		{"generic assistant ignored", `{"system":"You are a helpful coding assistant using Claude and Codex."}`, "Sub2-API", &dto.ClaudeRequest{}},
		{"quoted introduction ignored", `{"system":"Example client introduction:\n` + claude + `"}`, "Sub2-API", &dto.ClaudeRequest{}},
		{"conflicting products", `{"system":[{"type":"text","text":"` + claude + `"},{"type":"text","text":"` + cline + `"}]}`, "Sub2-API", &dto.ClaudeRequest{}},
		{"long responses leading developer", `{"input":[{"role":"developer","content":"` + codex + `"},{"role":"user","content":"` + strings.Repeat("x", 2*requestSourcePromptMaxBytes) + `"}]}`, "Codex", &dto.OpenAIResponsesRequest{}},
		{"truncated system cannot identify", `{"input":[{"role":"system","content":"` + codex + strings.Repeat("x", 2*requestSourcePromptMaxBytes) + `"}]}`, "Sub2-API", &dto.OpenAIResponsesRequest{}},
		{"oversized decoded system", `{"system":"` + claude + strings.Repeat("x", requestSourcePromptMaxBytes) + `"}`, "Sub2-API", &dto.ClaudeRequest{}},
		{"messages past scan bound", `{"messages":[` + strings.Repeat(`{"role":"user","content":"x"},`, requestSourcePromptMaxItems) + `{"role":"system","content":"` + claude + `"}]}`, "Sub2-API", &dto.GeneralOpenAIRequest{}},
		{"responses items past scan bound", `{"input":[` + strings.Repeat(`{"role":"user","content":"x"},`, requestSourcePromptMaxItems) + `{"role":"system","content":"` + codex + `"}]}`, "Sub2-API", &dto.OpenAIResponsesRequest{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, common.UnmarshalJsonStr(tc.body, tc.request))
			before, err := common.Marshal(tc.request)
			require.NoError(t, err)
			identity := classifyRequestClient(header, tc.request)
			assert.Equal(t, tc.want, identity.name)
			assert.Equal(t, "Sub2-API", identity.header)
			if tc.want == "Sub2-API" {
				assert.Equal(t, "headers", identity.source)
			} else {
				assert.Equal(t, "system_prompt", identity.source)
			}
			after, err := common.Marshal(tc.request)
			require.NoError(t, err)
			assert.Equal(t, before, after, "classification cannot modify relay data")
		})
	}
	request := &dto.ClaudeRequest{System: claude}
	for _, ua := range []string{"Codex Desktop/1.0", "codex_vscode/1.0", "codex_cli_rs/1.0", "opencode/1.0"} {
		h := http.Header{"User-Agent": {ua}}
		assert.Equal(t, requestClientIdentity{IdentifyRequestClient(h), "headers", IdentifyRequestClient(h)}, classifyRequestClient(h, request), "explicit client variants survive conflicting builtin prompt hints")
	}
	assert.Equal(t, "Named app", classifyRequestClient(http.Header{"X-Client-Name": {"Named app"}}, request).name)
}

func TestRequestSourcePromptRulesAndBuiltinSettings(t *testing.T) {
	previous := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(previous)) })
	const rules = `[
		{"enabled":true,"name":"Prompt client","conditions":[{"source":"system_prompt","match":"prefix","value":"You are Cline,"},{"header":"User-Agent","match":"contains","value":"codex"}]},
		{"enabled":true,"name":"Header client","conditions":[{"source":"header","header":"User-Agent","match":"prefix","value":"Codex"}]}
	]`
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(rules))
	header := http.Header{"User-Agent": {"Codex Desktop/1.0"}}
	request := &dto.ClaudeRequest{System: "You are Cline, a highly skilled software engineer."}
	assert.Equal(t, requestClientIdentity{"Prompt client", "system_prompt", "Header client"}, classifyRequestClient(header, request), "explicit operator prompt rules keep first-match precedence")
	assert.Equal(t, "Header client", IdentifyRequestClient(header), "header-only history lookup never pretends to match prompts")
	assert.Equal(t, "Cline", classifyRequestClient(http.Header{"User-Agent": {"Go-http-client/1.1"}}, request).name, "all conditions are required")
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(operation_setting.RequestSourceRulesJSONString()))
	assert.NotContains(t, operation_setting.RequestSourceRulesJSONString(), `"header":""`)
	saved := operation_setting.RequestSourceRulesJSONString()
	for _, invalid := range []string{
		strings.Replace(rules, `"source":"system_prompt"`, `"source":"user_message"`, 1),
		strings.Replace(rules, `"source":"system_prompt"`, `"source":false`, 1),
		strings.Replace(rules, `"source":"system_prompt"`, `"source":"system_prompt","header":"User-Agent"`, 1),
	} {
		require.Error(t, operation_setting.LoadRequestSourceRulesJSON(invalid))
		assert.Equal(t, saved, operation_setting.RequestSourceRulesJSONString())
	}
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON("[]"))
	key := operation_setting.BuiltinRequestSourceOptionPrefix + "Cline"
	previousSetting, err := common.Marshal(operation_setting.BuiltinRequestSourceSettingFor("Cline"))
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, operation_setting.LoadBuiltinRequestSourceOption(key, string(previousSetting)))
	})
	require.NoError(t, operation_setting.LoadBuiltinRequestSourceOption(key, `{"enabled":false}`))
	assert.Equal(t, "Normal HTTP", classifyRequestClient(nil, request).name)
	require.NoError(t, operation_setting.LoadBuiltinRequestSourceOption(key, `{"enabled":true,"display_name":"Named Cline"}`))
	assert.Equal(t, "Named Cline", classifyRequestClient(nil, request).name)
	for _, rule := range BuiltinRequestSourceRules() {
		if rule.Name == "Codex" {
			assert.NotNil(t, rule.Examples, "prompt-only entries retain the existing JSON array contract")
			assert.NotEmpty(t, rule.PromptExamples)
		}
	}
}

func TestRequestSourcePromptMetadataRemainsConsistentAndPrivate(t *testing.T) {
	previous := operation_setting.RequestSourceRulesJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(previous)) })
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON("[]"))
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	require.NoError(t, db.AutoMigrate(&model.User{}))
	require.NoError(t, db.Create(&model.User{Id: 734, Username: "source-owner"}).Error)
	connection, err := db.DB()
	require.NoError(t, err)
	previousDB, previousLogging, previousRedis := model.DB, common.LogConsumeEnabled, common.RedisEnabled
	model.DB, common.LogConsumeEnabled, common.RedisEnabled = db, true, false
	t.Cleanup(func() {
		model.DB, common.LogConsumeEnabled, common.RedisEnabled = previousDB, previousLogging, previousRedis
		require.NoError(t, connection.Close())
	})
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	c.Request.Header.Set("User-Agent", "Sub2API/DeepSeek")
	request := &dto.ClaudeRequest{System: "You are Claude Code, Anthropic's official CLI for Claude.\nPrivate operator instructions."}
	info := &relaycommon.RelayInfo{UserId: 734, RequestId: "prompt-source", IsStream: true, RelayFormat: types.RelayFormatClaude, Request: request}
	finish := BeginRequestMetadata(c, info)
	t.Cleanup(finish)
	rows, err := model.ActiveLogSnapshot(t.Context(), model.LogFilter{RequestId: info.RequestId}, 0, common.RoleAdminUser)
	require.NoError(t, err)
	require.Len(t, rows, 1)
	var active map[string]any
	require.NoError(t, common.UnmarshalJsonStr(rows[0].Other, &active))
	assert.Equal(t, "Claude Code", active["client_tool"])
	assert.Equal(t, "system_prompt", active["client_tool_source"])
	assert.Equal(t, "Sub2-API", active["client_tool_header"])
	// Later adaptor rewrites and rule edits cannot change this request's source.
	request.System = "You are Cline, a highly skilled software engineer."
	c.Request.Header.Set("User-Agent", "codex_cli_rs/1.0")
	require.NoError(t, operation_setting.LoadRequestSourceRulesJSON(`[{"enabled":true,"name":"Later","conditions":[{"header":"User-Agent","match":"prefix","value":"codex"}]}]`))
	other := model.NewLogOther()
	AppendRequestMetadata(c, info, other)
	for _, key := range []string{"client_tool", "client_tool_source", "client_tool_header"} {
		assert.Equal(t, active[key], other.Snapshot()[key])
	}
	collector := &requestTraceCollector{format: string(types.RelayFormatClaude)}
	leg := collector.clientRequestLeg(c)
	require.NotNil(t, leg.record.ConversationClient)
	assert.Equal(t, "Claude Code", *leg.record.ConversationClient)
	assert.NotContains(t, other.JSONString(), "Private operator instructions")
	personal := &model.Log{Other: other.JSONString()}
	model.FormatLogList([]*model.Log{personal}, common.RoleCommonUser, false)
	for _, key := range []string{"client_tool", "client_tool_source", "client_tool_header"} {
		assert.NotContains(t, personal.Other, key)
	}
}

func TestRequestMetadataReasoningLabelsDoNotChangeRelayParameters(t *testing.T) {
	adaptiveBudget, zeroBudget, fixedBudget := -1, 0, 8192
	for _, test := range []struct {
		name    string
		request dto.Request
		effort  string
		want    string
	}{
		{name: "explicit effort", request: &dto.GeneralOpenAIRequest{ReasoningEffort: "high"}, effort: "high", want: "high"},
		{name: "channel override does not replace original", request: &dto.GeneralOpenAIRequest{ReasoningEffort: "low"}, effort: "max", want: "low"},
		{name: "explicit effort remains raw with mode", request: &dto.GeneralOpenAIRequest{ReasoningEffort: "high", THINKING: json.RawMessage(`{"type":"disabled"}`)}, effort: "high", want: "high"},
		{name: "enabled has no invented level", request: &dto.GeneralOpenAIRequest{THINKING: json.RawMessage(`{"type":"enabled"}`)}, want: "enabled"},
		{name: "boolean is not an explicit effort", request: &dto.GeneralOpenAIRequest{Reasoning: json.RawMessage(`{"enabled":false}`)}},
		{name: "budget is not an effort", request: &dto.GeneralOpenAIRequest{Reasoning: json.RawMessage(`{"max_tokens":8192}`)}, effort: "medium"},
		{name: "Claude adaptive", request: &dto.ClaudeRequest{Thinking: &dto.Thinking{Type: "adaptive"}}, effort: "high", want: "adaptive"},
		{name: "Claude disabled stays raw", request: &dto.ClaudeRequest{Thinking: &dto.Thinking{Type: "disabled"}}, effort: "none", want: "disabled"},
		{name: "Gemini adaptive budget", request: &dto.GeminiChatRequest{GenerationConfig: dto.GeminiChatGenerationConfig{ThinkingConfig: &dto.GeminiThinkingConfig{ThinkingBudget: &adaptiveBudget}}}, effort: "high"},
		{name: "Gemini zero budget", request: &dto.GeminiChatRequest{GenerationConfig: dto.GeminiChatGenerationConfig{ThinkingConfig: &dto.GeminiThinkingConfig{ThinkingBudget: &zeroBudget}}}, effort: "none"},
		{name: "Gemini fixed budget", request: &dto.GeminiChatRequest{GenerationConfig: dto.GeminiChatGenerationConfig{ThinkingConfig: &dto.GeminiThinkingConfig{ThinkingBudget: &fixedBudget}}}, effort: "medium"},
		{name: "Gemini original case", request: &dto.GeminiChatRequest{GenerationConfig: dto.GeminiChatGenerationConfig{ThinkingConfig: &dto.GeminiThinkingConfig{ThinkingLevel: "HIGH"}}}, effort: "high", want: "HIGH"},
		{name: "unspecified remains unknown", request: &dto.GeneralOpenAIRequest{}},
	} {
		t.Run(test.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{Request: test.request, ReasoningEffort: test.effort}
			assert.Equal(t, test.want, requestReasoningLabel(info))
			assert.Equal(t, test.effort, info.ReasoningEffort)
		})
	}
}

func TestRequestMetadataUsesOneClockForFirstResponseAndDuration(t *testing.T) {
	ctx, _ := gin.CreateTestContext(httptest.NewRecorder())
	started := time.Now().Add(-3 * time.Second)
	common.SetContextKey(ctx, constant.ContextKeyRequestStartTime, started.Add(-time.Minute))
	info := &relaycommon.RelayInfo{StartTime: started, FirstResponseTime: started.Add(1234 * time.Millisecond)}
	log := model.NewLogOther()
	lower := time.Since(started).Milliseconds()
	AppendRequestMetadata(ctx, info, log)
	upper := time.Since(started).Milliseconds()
	values := log.Snapshot()
	assert.Equal(t, float64(1234), values["frt"])
	require.IsType(t, int64(0), values["duration_ms"])
	assert.GreaterOrEqual(t, values["duration_ms"].(int64), lower)
	assert.LessOrEqual(t, values["duration_ms"].(int64), upper)

	// A request rejected before relay setup still has a gateway start but no token.
	log = model.NewLogOther()
	AppendRequestMetadata(ctx, nil, log)
	values = log.Snapshot()
	require.IsType(t, int64(0), values["duration_ms"])
	assert.GreaterOrEqual(t, values["duration_ms"].(int64), int64(63000))
	assert.NotContains(t, values, "frt")
}

func TestRequestMetadataModelParameters(t *testing.T) {
	for _, tc := range []struct {
		name       string
		request    dto.Request
		body, want string
	}{
		{
			name:    "chat preserves zero and false and excludes tool names, prompts, and schemas",
			request: &dto.GeneralOpenAIRequest{},
			body:    `{"messages":[{"role":"user","content":"private prompt"}],"temperature":0,"top_p":0,"n":1,"max_tokens":0,"max_completion_tokens":32,"seed":0,"frequency_penalty":-0.2,"presence_penalty":0,"parallel_tool_calls":false,"reasoning":{"effort":"high","max_tokens":256},"tool_choice":{"type":"function","function":{"name":"private_tool"}},"service_tier":"priority","response_format":{"type":"json_schema","json_schema":{"name":"private schema"}},"metadata":{"secret":"private"}}`,
			want:    `{"temperature":0,"top_p":0,"n":1,"max_tokens":0,"max_completion_tokens":32,"seed":0,"frequency_penalty":-0.2,"presence_penalty":0,"parallel_tool_calls":false,"reasoning_effort":"high","thinking_budget":256,"tool_choice":"function","service_tier":"priority","response_format":"json_schema"}`,
		},
		{
			name:    "responses preserves nested controls and discards wrong scalar types",
			request: &dto.OpenAIResponsesRequest{},
			body:    `{"temperature":0,"max_output_tokens":64,"max_tool_calls":0,"reasoning":{"effort":"medium","summary":"detailed"},"text":{"verbosity":"low","format":{"type":"text"}},"parallel_tool_calls":false,"thinking_budget":"private","presence_penalty":[5],"top_k":1e999,"service_tier":"private","tool_choice":{"type":"file_search","name":"private"}}`,
			want:    `{"temperature":0,"max_output_tokens":64,"max_tool_calls":0,"reasoning_effort":"medium","reasoning_summary":"detailed","verbosity":"low","response_format":"text","parallel_tool_calls":false,"tool_choice":"file_search"}`,
		},
		{
			name:    "claude records both thinking mode and effort",
			request: &dto.ClaudeRequest{},
			body:    `{"max_tokens":128,"top_k":0,"thinking":{"type":"enabled","budget_tokens":0},"output_config":{"effort":"max","format":{"type":"json_schema","schema":{"private":true}}},"tool_choice":{"type":"tool","name":"private","disable_parallel_tool_use":true}}`,
			want:    `{"max_tokens":128,"top_k":0,"thinking_mode":"enabled","thinking_budget":0,"reasoning_effort":"max","response_format":"json_schema","tool_choice":"tool","parallel_tool_calls":false}`,
		},
		{
			name:    "gemini preserves budget sentinel, explicit false and exact int64 seed",
			request: &dto.GeminiChatRequest{},
			body:    `{"generationConfig":{"candidate_count":1,"max_output_tokens":80,"topK":4,"seed":9223372036854775807,"responseMimeType":"application/json","thinking_config":{"thinking_budget":-1,"include_thoughts":false}},"toolConfig":{"functionCallingConfig":{"mode":"ANY","allowedFunctionNames":["private"]}}}`,
			want:    `{"candidate_count":1,"max_output_tokens":80,"top_k":4,"seed":"9223372036854775807","response_format":"application/json","thinking_budget":-1,"include_thoughts":false,"tool_choice":"any"}`,
		},
		{
			name:    "no settings provided or recognizable",
			request: &dto.GeneralOpenAIRequest{},
			body:    `{"prompt":"private","seed":9223372036854775807,"response_format":{"type":"private"},"enable_thinking":"false","tool_choice":"private","thinking_budget":{"budget":128}}`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.NoError(t, common.UnmarshalJsonStr(tc.body, tc.request))
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/", nil)
			info := &relaycommon.RelayInfo{Request: tc.request}
			defer BeginRequestMetadata(c, info)()
			// Simulate a retry or channel adaptor overriding a parameter. Logs
			// still describe the original accepted request.
			if chat, ok := tc.request.(*dto.GeneralOpenAIRequest); ok && chat.Temperature != nil {
				*chat.Temperature = 1
			}
			ResetRequestToolObservation(c)
			other := model.NewLogOther()
			AppendRequestMetadata(c, info, other)
			if tc.want == "" {
				assert.NotContains(t, other.Snapshot(), "model_parameters")
				return
			}
			got, err := common.Marshal(other.Snapshot()["model_parameters"])
			require.NoError(t, err)
			assert.JSONEq(t, tc.want, string(got))
		})
	}
}
