package openai

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	hosttypes "github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

type chatDeltaFlushWriter struct {
	gin.ResponseWriter
	flushed chan struct{}
	once    sync.Once
}

func (w *chatDeltaFlushWriter) Flush() {
	w.ResponseWriter.Flush()
	w.once.Do(func() { close(w.flushed) })
}

func TestChatStreamForwardsFirstDeltaWithoutLookahead(t *testing.T) {
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })
	for _, tc := range []struct {
		name, delta, content, reasoning, tool        string
		includeUsage, forceFormat, thinkingToContent bool
	}{
		{name: "content without usage", delta: `{"content":"hello"}`, content: "hello"},
		{name: "content with usage", delta: `{"content":"hello"}`, content: "hello", includeUsage: true},
		{name: "reasoning", delta: `{"reasoning_content":"analysis"}`, reasoning: "analysis"},
		{name: "tool call", delta: `{"tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"weather","arguments":"{}"}}]}`, tool: "weather"},
		{name: "forced format", delta: `{"content":"hello"}`, content: "hello", forceFormat: true},
		{name: "thinking conversion", delta: `{"reasoning_content":"analysis"}`, content: "<think>\nanalysis", thinkingToContent: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, recorder, resp, info := newImageTestContext(t, "", "text/event-stream", true)
			ctx, cancel := context.WithCancel(c.Request.Context())
			c.Request = c.Request.WithContext(ctx)
			writer := &chatDeltaFlushWriter{ResponseWriter: c.Writer, flushed: make(chan struct{})}
			c.Writer = writer
			upstream, producer := io.Pipe()
			resp.Body = upstream
			info.RelayFormat, info.RelayMode = types.RelayFormatOpenAI, relayconstant.RelayModeChatCompletions
			info.ChannelType, info.UpstreamModelName, info.DisablePing = constant.ChannelTypeDeepSeek, "deepseek-flash", true
			info.ShouldIncludeUsage = tc.includeUsage
			info.ChannelSetting.ForceFormat, info.ChannelSetting.ThinkingToContent = tc.forceFormat, tc.thinkingToContent
			info.ThinkingContentInfo.IsFirstThinkingContent = true
			info.SetEstimatePromptTokens(100)
			info.StartTime = time.Now()
			info.ResetFirstResponseTime()
			var workers sync.WaitGroup
			defer workers.Wait()
			defer func() { cancel(); _ = upstream.Close(); _ = producer.Close() }()
			result := make(chan struct{}, 1)
			var usage *dto.Usage
			var apiErr *types.NewAPIError
			workers.Go(func() { usage, apiErr = OaiStreamHandler(c, info, resp); result <- struct{}{} })
			written := make(chan error, 1)
			first := fmt.Sprintf("data: {\"id\":\"chat_1\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":%s}]}\n\n", tc.delta)
			workers.Go(func() { _, err := io.WriteString(producer, first); written <- err })
			select {
			case <-writer.flushed:
			case <-time.After(5 * time.Second):
				t.Fatal("first delta waited for another upstream event")
			}
			// No second event exists until the first event has reached downstream.
			require.NoError(t, <-written)
			tail := "data: {\"id\":\"chat_1\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"}}]}\n\n" +
				"data: {\"id\":\"chat_1\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n" +
				"data: {\"id\":\"chat_1\",\"model\":\"deepseek-flash\",\"choices\":[],\"usage\":{\"prompt_tokens\":100,\"completion_tokens\":7,\"total_tokens\":107}}\n\ndata: [DONE]\n\n"
			workers.Go(func() { _, err := io.WriteString(producer, tail); written <- err; _ = producer.Close() })
			select {
			case <-result:
			case <-time.After(5 * time.Second):
				t.Fatal("stream did not complete")
			}
			require.NoError(t, <-written)
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			assert.Equal(t, 100, usage.PromptTokens)
			assert.Equal(t, 7, usage.CompletionTokens)
			assert.Equal(t, 107, usage.TotalTokens)
			var firstEvents, usageEvents, terminals int
			for line := range strings.SplitSeq(recorder.Body.String(), "\n") {
				data, ok := strings.CutPrefix(line, "data: ")
				if !ok {
					continue
				}
				if data == "[DONE]" {
					terminals++
					continue
				}
				var frame dto.ChatCompletionsStreamResponse
				require.NoError(t, common.UnmarshalJsonStr(data, &frame))
				if frame.Usage != nil {
					usageEvents++
					assert.Equal(t, 100, frame.Usage.PromptTokens)
					assert.Equal(t, 7, frame.Usage.CompletionTokens)
					assert.Equal(t, 107, frame.Usage.TotalTokens)
				}
				for _, choice := range frame.Choices {
					if tc.content != "" && choice.Delta.GetContentString() == tc.content || tc.reasoning != "" && choice.Delta.GetReasoningContent() == tc.reasoning {
						firstEvents++
					}
					for _, call := range choice.Delta.ToolCalls {
						if tc.tool != "" && call.Function.Name == tc.tool {
							firstEvents++
						}
					}
				}
			}
			assert.Equal(t, 1, firstEvents, "first event must not be duplicated by finalization")
			assert.Equal(t, 1, terminals)
			if tc.includeUsage {
				assert.Equal(t, 1, usageEvents)
			} else {
				assert.Zero(t, usageEvents)
			}
			assert.True(t, info.HasSendResponse())
			assert.Equal(t, string(relaycommon.ResponseOutcomeCompleted), info.StreamStatus.ResponseOutcome())
		})
	}
}

func TestDeepSeekStreamInterruption(t *testing.T) {
	require.NoError(t, i18n.Init())
	old := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = old })
	const delta = `data: {"choices":[{"index":0,"delta":{"content":"partial"}}]}` + "\n\n"
	const usageFrame = `data: {"choices":[],"usage":{"prompt_tokens":32,"completion_tokens":7,"total_tokens":39}}` + "\n\n"
	const responses = `data: {"type":"response.output_text.delta","delta":"partial"}` + "\n\n"
	for _, tc := range []struct {
		name, body                              string
		responses, reset, retry, done, reported bool
	}{
		{name: "reset before first event", reset: true, retry: true},
		{name: "empty responses", responses: true, retry: true},
		{name: "chat reset after output", body: delta, reset: true},
		{name: "chat EOF", body: delta},
		{name: "chat incomplete with bill", body: delta + usageFrame, reported: true},
		{name: "bill without output", body: usageFrame, reported: true},
		{name: "responses reset", responses: true, body: responses, reset: true},
		{name: "responses missing terminal", responses: true, body: responses + "data: [DONE]\n\n"},
		{name: "legitimate length cutoff", body: delta + `data: {"choices":[{"index":0,"delta":{},"finish_reason":"length"}]}` + "\n\n", done: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, recorder, resp, info := newImageTestContext(t, tc.body, "text/event-stream", true)
			if tc.reset {
				resp.Body = io.NopCloser(io.MultiReader(resp.Body, iotest.ErrReader(io.ErrUnexpectedEOF)))
			}
			info.ChannelType, info.UpstreamModelName = constant.ChannelTypeDeepSeek, "deepseek-flash"
			info.SetEstimatePromptTokens(100)
			info.DisablePing = true
			var usage *dto.Usage
			var apiErr *types.NewAPIError
			if tc.responses {
				info.RelayMode, info.RelayFormat = relayconstant.RelayModeResponses, types.RelayFormatOpenAIResponses
				usage, apiErr = OaiResponsesStreamHandler(c, info, resp)
			} else {
				info.RelayMode, info.RelayFormat = relayconstant.RelayModeChatCompletions, types.RelayFormatOpenAI
				usage, apiErr = OaiStreamHandler(c, info, resp)
			}
			if tc.done {
				require.Nil(t, apiErr)
				assert.Contains(t, recorder.Body.String(), "[DONE]")
				return
			}
			require.NotNil(t, apiErr)
			assert.Equal(t, http.StatusBadGateway, apiErr.StatusCode)
			assert.Equal(t, types.ErrorCode("upstream_stream_interrupted"), apiErr.GetErrorCode())
			assert.True(t, info.StreamStatus.ResponseFailed())
			assert.NotContains(t, recorder.Body.String(), "[DONE]")
			assert.Equal(t, !tc.retry, types.IsSkipRetryError(apiErr))
			if tc.retry {
				assert.Nil(t, usage)
				assert.Empty(t, recorder.Body.String())
				return
			}
			require.NotNil(t, usage)
			if tc.reported {
				assert.Equal(t, 39, usage.TotalTokens)
			} else {
				assert.Positive(t, usage.CompletionTokens)
				assert.Equal(t, 1, strings.Count(recorder.Body.String(), "partial"))
			}
		})
	}
}

func TestDeepSeekStreamCancellationUsage(t *testing.T) {
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })
	for _, tc := range []struct {
		name, prefix, last, disconnectAfter string
		channel, prompt, output             int
		estimated                           bool
	}{
		{name: "received output only", channel: constant.ChannelTypeDeepSeek, last: `{"choices":[{"index":0,"delta":{}}]}`, output: 1, estimated: true},
		{name: "provider usage wins", channel: constant.ChannelTypeDeepSeek, last: `{"choices":[{"index":0,"delta":{}}],"usage":{"prompt_tokens":100,"completion_tokens":7,"total_tokens":107}}`, disconnectAfter: `"prompt_tokens":100`, prompt: 100, output: 7},
		{name: "other provider retains fallback", channel: constant.ChannelTypeOpenAI, last: `{"choices":[{"index":0,"delta":{}}]}`, prompt: 100},
		{name: "genuine stream error before cancellation", channel: constant.ChannelTypeDeepSeek, prefix: "data: {broken\n\n", last: `{"choices":[{"index":0,"delta":{}}]}`, prompt: 100},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := tc.prefix + "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\ndata: " + tc.last + "\n\n"
			disconnectAfter := tc.disconnectAfter
			if disconnectAfter == "" {
				disconnectAfter = `"content":"hello"`
			} else {
				// The provider bill must have arrived before the client cancels.
				body += "data: {\"choices\":[]}\n\n"
			}
			c, _, resp, info := newDisconnectingImageStream(t, body, disconnectAfter)
			info.ChannelType, info.UpstreamModelName = tc.channel, "deepseek-flash"
			info.RelayMode, info.RelayFormat, info.DisablePing = relayconstant.RelayModeChatCompletions, types.RelayFormatOpenAI, true
			info.SetEstimatePromptTokens(100)
			usage, err := OaiStreamHandler(c, info, resp)
			require.Nil(t, err)
			require.NotNil(t, usage)
			assert.Equal(t, tc.prompt, usage.PromptTokens)
			if tc.output > 0 {
				assert.Equal(t, tc.output, usage.CompletionTokens)
			}
			assert.Equal(t, tc.estimated, c.GetString("usage_estimate_scope") == "received_output")
			if tc.prefix != "" {
				assert.True(t, info.StreamStatus.HasErrors())
			}
			if tc.estimated {
				assert.Equal(t, usage.CompletionTokens, usage.TotalTokens)
				assert.Equal(t, string(relaycommon.ResponseOutcomeCancelled), info.StreamStatus.ResponseOutcome())
			}
		})
	}
}

func TestObserveStreamChoicesDedupesFunctionCallNames(t *testing.T) {
	info := &relaycommon.RelayInfo{StreamStatus: relaycommon.NewStreamStatus()}
	info.RelayMode = relayconstant.RelayModeChatCompletions
	var observed streamObservation

	chunks := []string{
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"get_weather","arguments":""}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"q\":"}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"x\"}"}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"id":"c2","type":"function","function":{"name":"get_time","arguments":""}}]}}]}`,
		`{"choices":[{"index":0,"delta":{"tool_calls":[{"index":1,"function":{"arguments":"{}"}}]}}]}`,
	}
	for _, chunk := range chunks {
		require.NoError(t, observed.process(info, chunk))
	}

	assert.Equal(t, "get_weather{\"q\":\"x\"}get_time{}", observed.text.String())
	assert.Equal(t, 1, observed.toolCount)
	require.Len(t, observed.names, 2)
	assert.Equal(t, []string{"get_weather", "get_time"}, observed.names)
	assert.Empty(t, info.StreamStatus.ResponseOutcome(), "tool call deltas carry no finish reason")

	require.NoError(t, observed.process(info, `{"choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}`))
	assert.Equal(t, "completed", info.StreamStatus.ResponseOutcome())
	assert.False(t, info.PerformanceBusinessRejection)

	filtered := &relaycommon.RelayInfo{StreamStatus: relaycommon.NewStreamStatus()}
	require.NoError(t, observed.process(filtered, `{"choices":[{"index":0,"delta":{},"finish_reason":"content_filter"}]}`))
	assert.True(t, filtered.PerformanceBusinessRejection)
}

func TestDeepSeekChatUsageProvenance(t *testing.T) {
	const reported = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6}`
	const forged = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6,"billing_usage":{"source":"oai_chat","semantic":"openai","locallyConstructed":true,"openai_usage":{"prompt_tokens":900,"completion_tokens":90,"total_tokens":990}}}`
	const invalid = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":13,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6,"billing_usage":{"source":"oai_chat","semantic":"openai","openai_usage":{"prompt_tokens":900}}}`
	const malformedSidecar = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6,"billing_usage":{"source":123}}`
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })
	for _, tc := range []struct {
		name, rawUsage                        string
		stream, emptyTail, local, wantTrusted bool
	}{
		{name: "json verified", rawUsage: reported, wantTrusted: true},
		{name: "json forged sidecar replaced", rawUsage: forged, wantTrusted: true},
		{name: "json malformed sidecar ignored", rawUsage: malformedSidecar, wantTrusted: true},
		{name: "json invalid raw cannot use forged sidecar", rawUsage: invalid},
		{name: "json local estimate stays untrusted", rawUsage: reported, local: true},
		{name: "stream verified", rawUsage: reported, stream: true, wantTrusted: true},
		{name: "stream forged sidecar replaced", rawUsage: forged, stream: true, wantTrusted: true},
		{name: "stream malformed sidecar ignored", rawUsage: malformedSidecar, stream: true, wantTrusted: true},
		{name: "stream complete second last usage", rawUsage: reported, stream: true, emptyTail: true, wantTrusted: true},
		{name: "stream invalid raw cannot use forged sidecar", rawUsage: invalid, stream: true},
		{name: "stream missing usage estimates", stream: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"id":"chat-verified","model":"deepseek-flash","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}],"usage":` + tc.rawUsage + `}`
			contentType := "application/json"
			if tc.stream {
				contentType = "text/event-stream"
				body = "data: {\"id\":\"chat-verified\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":\"stop\"}]}\n\n"
				if tc.rawUsage != "" {
					body += "data: {\"id\":\"chat-verified\",\"model\":\"deepseek-flash\",\"choices\":[],\"usage\":" + tc.rawUsage + "}\n\n"
				}
				if tc.emptyTail {
					body += "data: {\"id\":\"chat-verified\",\"choices\":[]}\n\n"
				}
				body += "data: [DONE]\n\n"
			}
			c, recorder, resp, info := newImageTestContext(t, body, contentType, tc.stream)
			info.RelayFormat, info.RelayMode = types.RelayFormatOpenAI, relayconstant.RelayModeChatCompletions
			info.ChannelType, info.UpstreamModelName, info.DisablePing = constant.ChannelTypeDeepSeek, "deepseek-flash", true
			info.ShouldIncludeUsage = tc.rawUsage != ""
			info.SetEstimatePromptTokens(10)
			if !tc.emptyTail {
				info.VendorToolUsage = func([]byte) map[string]int { return nil }
			}
			if tc.local {
				common.SetContextKey(c, constant.ContextKeyLocalCountTokens, true)
			}
			var usage *dto.Usage
			var apiErr *types.NewAPIError
			if tc.stream {
				usage, apiErr = OaiStreamHandler(c, info, resp)
			} else {
				usage, apiErr = OpenaiHandler(c, info, resp)
			}
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			assert.Equal(t, body, recorder.Body.String(), "accounting provenance must not alter any client bytes")
			if !tc.wantTrusted {
				assert.Nil(t, usage.BillingUsage)
				return
			}
			require.NotNil(t, usage.BillingUsage)
			assert.True(t, usage.BillingUsage.IsLocallyConstructed())
			assert.Equal(t, dto.BillingUsageSourceOAIChat, usage.BillingUsage.Source)
			assert.False(t, usage.BillingUsage.Estimated)
			assert.Nil(t, usage.BillingUsage.OpenAIUsage.BillingUsage)
			canonical, ok := usage.BillingUsage.CanonicalUsage()
			require.True(t, ok)
			assert.Equal(t, 10, canonical.PromptTokens)
			assert.Equal(t, 2, canonical.CompletionTokens)
			assert.Equal(t, 4, canonical.PromptTokensDetails.CachedTokens)
		})
	}
}

func TestDeepSeekDisconnectedOutputPersistsLegacyBilling(t *testing.T) {
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })
	for _, tc := range []struct {
		name, funding            string
		overflow, reset, recover bool
	}{
		{name: "committed"},
		{name: "journal_recovery", recover: true},
		{name: "paid_overage", funding: "subscription"},
		{name: "free_overflow", funding: "free_allowance", overflow: true},
		{name: "free_no_overflow", funding: "free_allowance"},
		{name: "paid_reset_journal", funding: "subscription", reset: true, recover: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "disconnected-output.db")), &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			oldDB, oldLog, oldRedis, oldBatch, oldExport, oldLogging := model.DB, model.LOG_DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled
			oldMain, oldLogType, oldComponent := common.MainDatabaseType(), common.LogDatabaseType(), common.AppComponent
			model.DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = db, false, false, false, true
			common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
			t.Setenv("SATELLITE_ROLE", "primary")
			t.Setenv("SATELLITE_NODE_ID", "disconnected-output-fixture")
			t.Setenv("SATELLITE_SYNC_NODES", "")
			t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
			t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", t.TempDir())
			t.Setenv("LOG_SQL_DSN", "")
			common.AppComponent = common.ComponentGateway
			require.NoError(t, model.InitLogDB())
			common.AppComponent = oldComponent
			t.Cleanup(func() {
				model.DB, model.LOG_DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = oldDB, oldLog, oldRedis, oldBatch, oldExport, oldLogging
				common.SetDatabaseTypes(oldMain, oldLogType)
				common.AppComponent = oldComponent
			})
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.SubscriptionPlan{}, &model.UserSubscription{}, &model.SubscriptionPreConsumeRecord{}, &model.SatelliteAccountingState{}, &model.Log{}, &model.SatelliteLogOutbox{}, &model.UserDailyQuota{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}, &model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.DailyQuotaHistoryState{}))
			require.NoError(t, model.InitRequestSettlementStore())
			require.NoError(t, model.InitRequestSettlementJournal())
			id := "disconnected-" + common.GetUUID()
			preConsumed, dailyLimit, initialWallet := 10, 100, 100
			output := "hello"
			if tc.funding != "" {
				preConsumed, dailyLimit = 3, 5
				output = strings.Repeat("hello ", 16)
			}
			if tc.overflow {
				initialWallet = 1
			}
			user := model.User{Id: 930000 + int(realtimeFixtureUserSequence.Add(1)), Username: id, AffCode: id[len(id)-12:], Quota: initialWallet, DailyQuotaLimit: dailyLimit, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			token := model.Token{UserId: user.Id, Key: id, RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: id, Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			var plan model.SubscriptionPlan
			var subscription model.UserSubscription
			if tc.funding != "" {
				free := tc.funding == "free_allowance"
				plan = model.SubscriptionPlan{Title: id, TotalAmount: 5, QuotaResetPeriod: "never", FreeAllowance: free, ApplicableModels: "deepseek-*"}
				require.NoError(t, db.Create(&plan).Error)
				subscription = model.UserSubscription{UserId: user.Id, PlanId: plan.Id, AmountTotal: 5, StartTime: common.GetTimestamp() - 1, EndTime: common.GetTimestamp() + 3600, LastResetTime: common.GetTimestamp() - 100, Status: "active", FreeAllowance: free, ApplicableModels: "deepseek-*", AllowWalletOverflow: tc.overflow}
				require.NoError(t, db.Create(&subscription).Error)
			}
			var holdCleanup, failStage atomic.Bool
			holdCleanup.Store(true)
			const fault = "test:disconnected-output-terminal"
			require.NoError(t, db.Callback().Update().Before("gorm:update").Register(fault, func(tx *gorm.DB) {
				if tx.Statement.Table != "request_settlements" {
					return
				}
				if failStage.Load() {
					tx.AddError(errors.New("terminal SQL temporarily unavailable"))
					return
				}
				if values, ok := tx.Statement.Dest.(map[string]any); ok && holdCleanup.Load() && values["log_delivered"] == true {
					tx.AddError(errors.New("retain V1 financial payload until verified"))
				}
			}))
			t.Cleanup(func() { require.NoError(t, db.Callback().Update().Remove(fault)) })
			waitForPublication := realtimeLogPublicationBarrier(t, db, user.Id, id)
			// Release faults before the publication join, and remove the stable
			// callback only after that join, including an early test failure.
			t.Cleanup(func() { holdCleanup.Store(false); failStage.Store(false) })
			contentField := fmt.Sprintf(`"content":%q`, output)
			body := "data: {\"choices\":[{\"index\":0,\"delta\":{" + contentField + "}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{}}]}\n\n"
			c, recorder, response, info := newDisconnectingImageStream(t, body, contentField)
			c.Set(common.RequestIdKey, id)
			c.Set("id", user.Id)
			c.Set("username", user.Username)
			c.Set("token_id", token.Id)
			info.RequestId, info.UserId, info.TokenId, info.TokenKey = id, user.Id, token.Id, token.Key
			info.ChannelType, info.ChannelId, info.UpstreamModelName = constant.ChannelTypeDeepSeek, channel.Id, "deepseek-flash"
			info.OriginModelName, info.RelayMode, info.RelayFormat = "deepseek-flash", relayconstant.RelayModeChatCompletions, types.RelayFormatOpenAI
			info.DisablePing, info.ForcePreConsume, info.UsingGroup, info.StartTime = true, true, "default", time.Now()
			info.UserSetting.BillingPreference = "wallet_only"
			if tc.funding == "subscription" {
				info.UserSetting.BillingPreference = "subscription_only"
			}
			info.PriceData = hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, CacheRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}
			info.SetEstimatePromptTokens(100)
			require.Nil(t, service.PreConsumeBilling(c, preConsumed, info))
			// Use the same explicit daily-ledger fixture as the Realtime tests;
			// this does not enable or claim full HTTP daily-admission coverage.
			day := model.DailyQuotaDay(info.StartTime.Unix())
			require.NoError(t, db.Create(&model.DailyQuotaHistoryState{NodeID: model.DailyQuotaNodeID(), ReadyDay: day, ProjectionReady: true}).Error)
			_, err = model.StageDailyQuotaOperation(context.Background(), id, user.Id, info.StartTime.Unix(), "reserve", int64(preConsumed))
			require.NoError(t, err)
			info.DailyQuotaTracked, info.DailyReservedQuota = true, preConsumed
			var originalReservation model.SubscriptionPreConsumeRecord
			if tc.funding != "" {
				require.NoError(t, db.First(&originalReservation, "request_id = ?", id).Error)
				assert.Equal(t, subscription.Id, originalReservation.UserSubscriptionId)
				assert.EqualValues(t, 3, originalReservation.PreConsumed)
			}
			usage, apiErr := OaiStreamHandler(c, info, response)
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			require.Equal(t, "received_output", c.GetString("usage_estimate_scope"))
			require.Zero(t, usage.PromptTokens)
			require.Positive(t, usage.CompletionTokens)
			if tc.funding == "" {
				require.Less(t, usage.CompletionTokens, 10)
			} else {
				require.Greater(t, usage.CompletionTokens, 5, "real received-output accounting must exceed both the hold and the grant")
				require.Less(t, usage.CompletionTokens, 50, "remaining token funds cannot mask the funding-admission check")
			}
			require.Nil(t, usage.BillingUsage, "local tokenizer output is chargeable by V1, never a verified provider bill")
			require.ErrorIs(t, c.Request.Context().Err(), context.Canceled)
			assert.Equal(t, string(relaycommon.ResponseOutcomeCancelled), info.StreamStatus.ResponseOutcome())
			wire := recorder.Body.String()
			assert.Contains(t, wire, output)
			assert.NotContains(t, wire, `"usage"`)
			actual := usage.CompletionTokens
			if tc.recover {
				failStage.Store(true)
			}
			service.PostTextConsumeQuota(c, info, usage, nil)
			info.Billing.Refund(c) // The controller's failure cleanup must retain observed work.
			info.Billing.Refund(c)
			if tc.recover {
				var pending model.RequestSettlement
				require.NoError(t, db.First(&pending, "request_id = ?", id).Error)
				assert.Equal(t, "reserved", pending.State)
				require.NoError(t, db.First(&user, user.Id).Error)
				reservedWallet := initialWallet
				if tc.funding == "" {
					reservedWallet -= preConsumed
				}
				assert.Equal(t, reservedWallet, user.Quota, "the failed SQL handoff retains the initial hold, not a fabricated charge or refund")
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, 100-preConsumed, token.RemainQuota)
				if tc.reset {
					result, resetErr := model.AdminResetUserSubscriptionsByPlan(user.Id, plan.Id, false)
					require.NoError(t, resetErr)
					require.Equal(t, 1, result.ResetCount)
					require.NoError(t, db.First(&subscription, subscription.Id).Error)
					assert.Equal(t, originalReservation.PeriodGeneration+1, subscription.ResetGeneration)
					assert.Zero(t, subscription.AmountUsed)
				}
				failStage.Store(false)
				info.Billing = nil // Recovery cannot consult the request's RAM session.
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "false")
				cursor := model.RequestIntentCursor{}
				for range 16 {
					cursor = model.RecoverRequestSettlementIntents(context.Background(), cursor)
				}
			}
			for range 2 {
				_, err = model.ApplyRequestSettlement(context.Background(), id)
				require.NoError(t, err)
			}
			var saved model.RequestSettlement
			require.NoError(t, db.First(&saved, "request_id = ?", id).Error)
			require.NotEmpty(t, saved.Payload)
			var payload model.RequestSettlementPayload
			require.NoError(t, common.UnmarshalJsonStr(saved.Payload, &payload))
			assert.Equal(t, 1, payload.Version)
			assert.False(t, payload.ActualObserved)
			assert.Equal(t, actual, saved.ActualQuota)
			assert.Equal(t, "settled", saved.State)
			if tc.funding != "" {
				assert.Equal(t, tc.funding, saved.Funding)
				assert.Equal(t, subscription.Id, saved.SubscriptionID)
			}
			holdCleanup.Store(false)
			require.NoError(t, model.DeliverRequestSettlementLog(context.Background(), id))
			require.NoError(t, model.DeliverRequestSettlementLog(context.Background(), id))
			require.NoError(t, db.First(&saved, "request_id = ?", id).Error)
			assert.True(t, saved.LogDelivered)
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			wantWallet, wantFree := initialWallet, 0
			if tc.funding == "" {
				wantWallet -= actual
			}
			if tc.funding == "free_allowance" {
				wantFree = actual
				if tc.overflow {
					wantFree = 5
					wantWallet -= actual - wantFree
				}
				assert.EqualValues(t, wantFree, saved.FreeQuota)
				assert.EqualValues(t, actual-wantFree, saved.WalletQuota)
			}
			assert.Equal(t, wantWallet, user.Quota)
			assert.Equal(t, actual, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
			assert.Equal(t, 100-actual, token.RemainQuota)
			assert.Equal(t, actual, token.UsedQuota)
			if tc.funding != "" {
				require.NoError(t, db.First(&subscription, subscription.Id).Error)
				wantUsed := actual
				if tc.funding == "free_allowance" {
					wantUsed = wantFree
				}
				if tc.reset {
					wantUsed = 0
				}
				assert.EqualValues(t, wantUsed, subscription.AmountUsed)
				var reservation model.SubscriptionPreConsumeRecord
				require.NoError(t, db.First(&reservation, "request_id = ?", id).Error)
				assert.Equal(t, originalReservation.PeriodGeneration, reservation.PeriodGeneration)
				assert.Equal(t, originalReservation.PeriodStart, reservation.PeriodStart)
			}
			var daily model.UserDailyQuota
			require.NoError(t, db.First(&daily, "user_id = ? AND day = ?", user.Id, day).Error)
			assert.EqualValues(t, actual, daily.Used)
			assert.Zero(t, daily.Reserved)
			var dailyRequest model.DailyQuotaRequest
			require.NoError(t, db.First(&dailyRequest, "node_id = ? AND request_id = ?", model.DailyQuotaNodeID(), id).Error)
			assert.Equal(t, "settle", dailyRequest.Action)
			assert.EqualValues(t, actual, dailyRequest.Amount)
			assert.Zero(t, dailyRequest.Reserved)
			var logs []model.Log
			require.NoError(t, db.Where("request_id = ?", id).Find(&logs).Error)
			require.Len(t, logs, 1)
			assert.Equal(t, model.LogTypeConsume, logs[0].Type)
			assert.Equal(t, actual, logs[0].Quota)
			assert.Zero(t, logs[0].PromptTokens)
			assert.Equal(t, actual, logs[0].CompletionTokens)
			var delivered int64
			require.NoError(t, db.Model(&model.SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "request-settlement", "request_settle", id).Count(&delivered).Error)
			assert.EqualValues(t, 1, delivered)
			assert.Equal(t, wire, recorder.Body.String(), "settlement, refund cleanup and recovery cannot append to a disconnected response")
			if tc.funding != "" {
				_, err = model.StageDailyQuotaOperation(context.Background(), id+"-day", user.Id, info.StartTime.Unix(), "reserve", 1)
				require.ErrorIs(t, err, model.ErrDailyQuotaExceeded, "a new daily reservation still enforces the cap")
				// Isolate the funding boundary from the already-proven daily cap.
				require.NoError(t, db.Model(&model.User{}).Where("id = ?", user.Id).Update("daily_quota_limit", 0).Error)
				t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
				nextContext, _ := gin.CreateTestContext(httptest.NewRecorder())
				nextContext.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				next := &relaycommon.RelayInfo{RequestId: id + "-next", UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, OriginModelName: "deepseek-flash", RelayFormat: types.RelayFormatOpenAI, StartTime: time.Now(), ForcePreConsume: true, UserSetting: info.UserSetting}
				requestQuota := 1
				if tc.reset {
					requestQuota = 6
				}
				admissionErr := service.PreConsumeBilling(nextContext, requestQuota, next)
				require.NotNil(t, admissionErr, "new funding admission must not inherit terminal overdraft permission")
				assert.Equal(t, types.ErrorCodeInsufficientUserQuota, admissionErr.GetErrorCode(), "the denial must come from the exhausted funding source")
				require.NoError(t, db.First(&user, user.Id).Error)
				require.NoError(t, db.First(&token, token.Id).Error)
				assert.Equal(t, wantWallet, user.Quota)
				assert.Equal(t, 100-actual, token.RemainQuota)
			}
			waitForPublication()
		})
	}
}
