package openai

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	hosttypes "github.com/QuantumNous/new-api/types"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// The next upstream read stays blocked until the scanner closes its body.
// The channels let the downstream writer force cancellation during the final
// callback without depending on sleeps or goroutine scheduling.
type responsesLifecycleBody struct {
	data      *strings.Reader
	waiting   chan struct{}
	closed    chan struct{}
	readOnce  sync.Once
	closeOnce sync.Once
	readErr   error
	closeErr  error
}

func (b *responsesLifecycleBody) Read(p []byte) (int, error) {
	if b.data.Len() > 0 {
		return b.data.Read(p)
	}
	b.readOnce.Do(func() { close(b.waiting) })
	if b.readErr != nil {
		return 0, b.readErr
	}
	<-b.closed
	return 0, b.closeErr
}

func (b *responsesLifecycleBody) Close() error {
	b.closeOnce.Do(func() { close(b.closed) })
	return nil
}

type responsesLifecycleWriter struct {
	*httptest.ResponseRecorder
	body              *responsesLifecycleBody
	cancel            context.CancelFunc
	cancelBeforeFlush bool
	waitForCleanup    bool
	failAfter         *int
	writeErr          error
	flushErr          error
	needle            string
}

func (w *responsesLifecycleWriter) Write(p []byte) (int, error) {
	// Fail at a byte boundary, even when a frame is sent in one Write.
	if w.failAfter != nil && w.Body.Len()+len(p) > *w.failAfter {
		remaining := max(0, *w.failAfter-w.Body.Len())
		if remaining == 0 {
			return 0, w.writeErr
		}
		n, _ := w.ResponseRecorder.Write(p[:remaining])
		return n, w.writeErr
	}
	n, err := w.ResponseRecorder.Write(p)
	if w.cancelBeforeFlush && strings.Contains(w.Body.String(), w.needle) {
		<-w.body.waiting
		w.cancel()
		<-w.body.closed
	}
	return n, err
}

func (w *responsesLifecycleWriter) Flush() {
	w.ResponseRecorder.Flush()
	if !strings.Contains(w.Body.String(), w.needle) || w.body == nil {
		return
	}
	<-w.body.waiting
	if w.cancel != nil {
		w.cancel()
	}
	if w.waitForCleanup {
		<-w.body.closed
	}
}

func (w *responsesLifecycleWriter) FlushError() error {
	return w.flushErr
}

func TestOaiResponsesStreamHandlerCompletionLifecycle(t *testing.T) {
	oldMode, oldTimeout := gin.Mode(), constant.StreamingTimeout
	gin.SetMode(gin.TestMode)
	constant.StreamingTimeout = 1
	t.Cleanup(func() {
		gin.SetMode(oldMode)
		constant.StreamingTimeout = oldTimeout
	})

	for _, tc := range []struct {
		name              string
		event             string
		responseStatus    string
		cancel            bool
		cancelBeforeFlush bool
		closeEOF          bool
		eof               bool
		scannerError      bool
		priorError        bool
		failAt            string
		failFlush         bool
		wantEnd           relaycommon.StreamEndReason
		wantError         bool
	}{
		{name: "completed without upstream EOF", event: "response.completed", responseStatus: "completed", wantEnd: relaycommon.StreamEndReasonDone},
		{name: "done alias without upstream EOF", event: "response.done", responseStatus: "completed", wantEnd: relaycommon.StreamEndReasonDone},
		{name: "disconnect during terminal flush", event: "response.completed", responseStatus: "completed", cancel: true, wantEnd: relaycommon.StreamEndReasonDone},
		{name: "completion then cancellation and cleanup EOF", event: "response.completed", responseStatus: "completed", cancel: true, closeEOF: true, wantEnd: relaycommon.StreamEndReasonDone},
		{name: "midstream disconnect", event: "response.output_text.delta", cancel: true, wantEnd: relaycommon.StreamEndReasonClientGone, wantError: true},
		{name: "midstream disconnect followed by cleanup EOF", event: "response.output_text.delta", cancel: true, closeEOF: true, wantEnd: relaycommon.StreamEndReasonClientGone, wantError: true},
		{name: "cancellation before flush", event: "response.completed", responseStatus: "completed", cancel: true, cancelBeforeFlush: true, wantEnd: relaycommon.StreamEndReasonClientGone, wantError: true},
		{name: "event write failure", event: "response.completed", responseStatus: "completed", failAt: "event", wantEnd: relaycommon.StreamEndReasonHandlerStop, wantError: true},
		{name: "data write failure", event: "response.completed", responseStatus: "completed", failAt: "data", wantEnd: relaycommon.StreamEndReasonHandlerStop, wantError: true},
		{name: "delimiter write failure", event: "response.completed", responseStatus: "completed", failAt: "delimiter", wantEnd: relaycommon.StreamEndReasonHandlerStop, wantError: true},
		{name: "flush failure", event: "response.completed", responseStatus: "completed", failFlush: true, wantEnd: relaycommon.StreamEndReasonHandlerStop, wantError: true},
		{name: "protocol error before completion", event: "response.completed", responseStatus: "completed", priorError: true, cancel: true, wantEnd: relaycommon.StreamEndReasonClientGone, wantError: true},
		{name: "upstream read failure before handler returns", event: "response.completed", responseStatus: "completed", scannerError: true, wantEnd: relaycommon.StreamEndReasonScannerErr, wantError: true},
		{name: "done with failed response", event: "response.done", responseStatus: "failed", eof: true, wantEnd: relaycommon.StreamEndReasonEOF, wantError: true},
		{name: "done with incomplete response", event: "response.done", responseStatus: "incomplete", eof: true, wantEnd: relaycommon.StreamEndReasonEOF},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := fmt.Sprintf(`{"type":%q,"response":{"status":%q,"usage":{"input_tokens":7,"output_tokens":5,"total_tokens":12},"output":[{"id":"img_1","type":"image_generation_call","status":"completed","result":"image-data"}]}}`, tc.event, tc.responseStatus)
			if tc.responseStatus == "" {
				payload = `{"type":"response.output_text.delta","delta":"hello"}`
			}
			sse := "data: " + payload + "\n\n"
			if tc.priorError {
				sse = "data: invalid JSON\n\n" + sse
			}
			body := &responsesLifecycleBody{data: strings.NewReader(sse), waiting: make(chan struct{}), closed: make(chan struct{}), closeErr: io.ErrClosedPipe}
			if tc.closeEOF {
				body.closeErr = io.EOF
			}
			if tc.scannerError {
				body.readErr = io.ErrUnexpectedEOF
			}
			t.Cleanup(func() { require.NoError(t, body.Close()) })
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			writer := &responsesLifecycleWriter{
				ResponseRecorder: httptest.NewRecorder(), body: body, needle: payload + "\n\n",
				cancelBeforeFlush: tc.cancelBeforeFlush, waitForCleanup: tc.cancel || tc.scannerError,
				writeErr: errors.New("downstream write failed"),
			}
			header := "event: " + tc.event + "\n"
			wire := header + "data: " + payload + "\n\n"
			if tc.failAt != "" {
				offsets := map[string]int{"event": 0, "data": len(header), "delimiter": len(wire) - 2}
				limit, ok := offsets[tc.failAt]
				require.True(t, ok)
				writer.failAfter = &limit
			}
			if tc.cancel {
				writer.cancel = cancel
			}
			if tc.failFlush {
				writer.flushErr = writer.writeErr
			}
			var upstream io.ReadCloser = body
			if tc.eof {
				upstream = io.NopCloser(strings.NewReader(sse))
				writer.body = nil
			}
			c, _ := gin.CreateTestContext(writer)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
			info := &relaycommon.RelayInfo{
				OriginModelName: "gpt-4o", IsStream: true, DisablePing: true, StartTime: time.Now(),
				RelayFormat: types.RelayFormatOpenAIResponses,
				ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "gpt-4o"},
			}
			info.SetEstimatePromptTokens(7)
			resp := &http.Response{StatusCode: http.StatusOK, Body: upstream, Header: http.Header{"Content-Type": {"text/event-stream"}}}
			usage, apiErr := OaiResponsesStreamHandler(c, info, resp)
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			require.NotNil(t, info.StreamStatus)
			assert.Equal(t, tc.wantEnd, info.StreamStatus.EndReason)
			assert.Equal(t, tc.responseStatus, info.StreamStatus.ResponseOutcome())
			log := service.GenerateTextOtherInfo(c, info, 1, 1, 1, 0, 1, 0, 1).Snapshot()["stream_status"].(map[string]any)
			assert.Equal(t, tc.wantError, log["status"] == "error")
			if tc.responseStatus != "" {
				assert.Equal(t, 7, usage.PromptTokens)
				assert.Equal(t, 5, usage.CompletionTokens)
				assert.Equal(t, 12, usage.TotalTokens)
				require.NotNil(t, info.ResponsesUsageInfo)
				require.Contains(t, info.ResponsesUsageInfo.BuiltInTools, dto.BuildInToolImageGeneration)
				assert.Equal(t, 1, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolImageGeneration].CallCount)
			}
			if tc.failAt == "" {
				assert.Contains(t, writer.Body.String(), payload+"\n\n")
			} else {
				assert.ErrorIs(t, info.StreamStatus.EndError, writer.writeErr)
				assert.Equal(t, wire[:*writer.failAfter], writer.Body.String())
			}
			if tc.failFlush {
				assert.ErrorIs(t, info.StreamStatus.EndError, writer.flushErr)
			}
			if !tc.eof {
				select {
				case <-body.closed:
				default:
					t.Fatal("upstream body was not closed")
				}
			}
		})
	}
}

func TestDeepSeekResponsesCanceledWhileReading(t *testing.T) {
	for _, tc := range []struct {
		name                     string
		readerErr, downstreamErr error
		terminal                 relaycommon.ResponseOutcome
		want                     relaycommon.ResponseOutcome
	}{
		{"canceled reader", fmt.Errorf("read: %w", context.Canceled), context.Canceled, "", "cancelled"},
		{"closed during cancel", io.ErrClosedPipe, context.Canceled, "", "cancelled"},
		{"upstream only", context.Canceled, nil, "", ""},
		{"transport reset", syscall.ECONNRESET, context.Canceled, "", ""},
		{"request deadline", context.Canceled, context.DeadlineExceeded, "", ""},
		{"failed protocol", context.Canceled, context.Canceled, "failed", "failed"},
		{"terminal wins", context.Canceled, context.Canceled, "completed", "completed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ss := relaycommon.NewStreamStatus()
			switch tc.terminal {
			case relaycommon.ResponseOutcomeCompleted:
				ss.MarkCompleted()
			case relaycommon.ResponseOutcomeFailed:
				ss.MarkFailed("upstream_error", "", 502)
			}
			ss.SetEndReason(relaycommon.StreamEndReasonScannerErr, tc.readerErr)
			reconcileDeepSeekResponsesCancel(ss, tc.downstreamErr)
			assert.Equal(t, string(tc.want), ss.ResponseOutcome())
			if tc.want == relaycommon.ResponseOutcomeCancelled {
				assert.Equal(t, relaycommon.StreamEndReasonClientGone, ss.EndReason)
				assert.ErrorIs(t, ss.EndError, context.Canceled)
			} else {
				assert.Equal(t, relaycommon.StreamEndReasonScannerErr, ss.EndReason)
				assert.ErrorIs(t, ss.EndError, tc.readerErr)
			}
		})
	}
}

func TestDeepSeekResponsesUsageProvenance(t *testing.T) {
	const completed = `"status":"completed"`
	const reported = `"usage":{"input_tokens":3000,"output_tokens":500,"total_tokens":3500,"input_tokens_details":{"cached_tokens":2000},"output_tokens_details":{"reasoning_tokens":20}}`
	const expr = `tier("fixture", p * 2 + cr * 0.1 + c * 10)`
	for _, tc := range []struct {
		name, path, outcome string
		httpStatus          int
		converted, local    bool
		otherChannel        bool
		verified            bool
	}{
		{name: "completed", outcome: completed + `,"error":null,"incomplete_details":null`, verified: true},
		{name: "bounded incomplete", path: "/responses", outcome: `"status":"incomplete","incomplete_details":{"reason":"max_output_tokens"}`, verified: true},
		{name: "failed with a bill", outcome: `"status":"failed","error":{"type":"server_error"}`},
		{name: "missing reason", outcome: `"status":"incomplete"`},
		{name: "other reason", outcome: `"status":"incomplete","incomplete_details":{"reason":"content_filter"}`},
		{name: "cancelled", outcome: `"status":"cancelled"`},
		{name: "missing status", outcome: `"error":null`},
		{name: "duplicate status", outcome: completed + `,"status":"failed"`},
		{name: "duplicate reason", outcome: `"status":"incomplete","incomplete_details":{"reason":"max_output_tokens","reason":"content_filter"}`},
		{name: "untyped error", outcome: completed + `,"error":{"message":"failed"}`},
		{name: "non-200", outcome: completed, httpStatus: http.StatusAccepted},
		{name: "local counts", outcome: completed, local: true},
		{name: "converted protocol", outcome: completed, converted: true},
		{name: "different endpoint", outcome: completed, path: "/v1/responses/compact"},
		{name: "different channel", outcome: completed, otherChannel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"object":"response","model":"deepseek-flash",` + tc.outcome + `,"output":[],` + reported + `}`
			c, writer, resp, info := newImageTestContext(t, body, "application/json", false)
			c.Request.URL.Path = "/v1/responses"
			if tc.path != "" {
				c.Request.URL.Path = tc.path
			}
			info.ChannelType, info.OriginModelName = constant.ChannelTypeDeepSeek, "deepseek-flash"
			info.RelayMode, info.RelayFormat = relayconstant.RelayModeResponses, types.RelayFormatOpenAIResponses
			if tc.otherChannel {
				info.ChannelType = constant.ChannelTypeOpenAI
			}
			if tc.converted {
				info.RelayFormat = types.RelayFormatClaude
				info.FinalRequestRelayFormat = types.RelayFormatOpenAIResponses
			}
			if tc.httpStatus != 0 {
				resp.StatusCode = tc.httpStatus
			}
			c.Set("deepseek_upstream_http_status", resp.StatusCode)
			c.Set("upstream_usage_verified", !tc.verified) // evidence from a prior attempt cannot survive
			common.SetContextKey(c, constant.ContextKeyLocalCountTokens, tc.local)
			usage, apiErr := OaiResponsesHandler(c, info, resp)
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			assert.Equal(t, body, writer.Body.String())
			assert.Equal(t, resp.StatusCode, writer.Code)
			assert.Equal(t, tc.verified, c.GetBool("upstream_usage_verified"))
			assert.Nil(t, usage.BillingUsage)
			assert.Equal(t, 3000, usage.PromptTokens)
			assert.Equal(t, 500, usage.CompletionTokens)
			assert.Equal(t, 3500, usage.TotalTokens)
			assert.Equal(t, 2000, usage.PromptTokensDetails.CachedTokens)
			assert.Equal(t, 20, usage.CompletionTokenDetails.ReasoningTokens)
			info.TieredBillingSnapshot = &billingexpr.BillingSnapshot{
				BillingMode: "tiered_expr", ExprString: expr, ExprHash: billingexpr.ExprHashString(expr), GroupRatio: 1, QuotaPerUnit: 1_000_000,
			}
			ok, quota, result := service.TryTieredSettle(info, service.BuildTieredTokenParams(usage, false, billingexpr.UsedVars(expr)))
			require.True(t, ok)
			require.NotNil(t, result)
			assert.Equal(t, 7200, quota, "verification must not change customer pricing")
			other := service.GenerateTextOtherInfo(c, info, 1, 1, 1, usage.PromptTokensDetails.CachedTokens, 1, 0, 1)
			admin, ok := other.Snapshot()["admin_info"].(map[string]any)
			require.True(t, ok)
			if tc.verified {
				assert.Equal(t, true, admin["upstream_usage_verified"])
			} else {
				assert.NotContains(t, admin, "upstream_usage_verified")
			}
		})
	}
	for _, body := range []string{
		`{"status":"completed","usage":{"input_tokens":1.5}}`,
		`{"status":"completed","error":{"type":"server_error"},` + reported + `}`,
	} {
		c, writer, resp, info := newImageTestContext(t, body, "application/json", false)
		info.ChannelType, info.RelayFormat = constant.ChannelTypeDeepSeek, types.RelayFormatOpenAIResponses
		c.Request.URL.Path = "/v1/responses"
		c.Set("upstream_usage_verified", true)
		usage, apiErr := OaiResponsesHandler(c, info, resp)
		require.NotNil(t, apiErr)
		assert.Nil(t, usage)
		assert.Empty(t, writer.Body.String())
		assert.False(t, c.GetBool("upstream_usage_verified"))
	}
}

func TestDeepSeekResponsesRawCounters(t *testing.T) {
	const counts = `"input_tokens":10,"output_tokens":2,"total_tokens":12,"input_tokens_details":{"cached_tokens":4}`
	const zero = `"input_tokens":0,"output_tokens":0,"total_tokens":0,"input_tokens_details":{"cached_tokens":0}`
	for _, tc := range []struct {
		name, fields string
		verified     bool
	}{
		{"explicit zeros", zero, true},
		{"matching cache aliases", counts + `,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6`, true},
		{"missing input", strings.TrimPrefix(zero, `"input_tokens":0,`), false},
		{"null output", strings.Replace(zero, `"output_tokens":0`, `"output_tokens":null`, 1), false},
		{"duplicate output", counts + `,"output_tokens":null`, false},
		{"synthesized total", strings.Replace(counts, `"total_tokens":12,`, "", 1), false},
		{"total repaired by normalization", strings.Replace(counts, ":12", ":11", 1), false},
		{"missing cache", strings.Replace(counts, `"cached_tokens":4`, "", 1), false},
		{"negative cache", strings.Replace(counts, ":4", ":-1", 1), false},
		{"cache exceeds input", strings.Replace(counts, ":4", ":11", 1), false},
		{"conflicting cache hit", counts + `,"prompt_cache_hit_tokens":0`, false},
		{"conflicting cache miss", counts + `,"prompt_cache_miss_tokens":7`, false},
		{"reasoning exceeds output", counts + `,"output_tokens_details":{"reasoning_tokens":3}`, false},
		{"unsupported cache write", strings.Replace(counts, ":4", `:4,"cache_write_tokens":1`, 1), false},
		{"wire billing override", counts + `,"billing_usage":{"source":"oai_chat"}`, false},
		{"negative input", `"input_tokens":-1,"output_tokens":1,"total_tokens":0,"input_tokens_details":{"cached_tokens":0}`, false},
		{"sum overflow", `"input_tokens":2147483647,"output_tokens":1,"total_tokens":2147483648,"input_tokens_details":{"cached_tokens":0}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(`{"status":"completed","usage":{` + tc.fields + `}}`)
			var response dto.OpenAIResponsesResponse
			require.NoError(t, common.Unmarshal(body, &response))
			usage := &dto.Usage{}
			service.ApplyResponsesUsage(usage, response.Usage)
			assert.Equal(t, tc.verified, service.DeepSeekResponsesUsageVerified(body, usage))
			if tc.verified {
				usage.PromptTokensDetails.CachedTokens++
				assert.False(t, service.DeepSeekResponsesUsageVerified(body, usage), "settled cache differs from the wire")
			}
		})
	}
}

func TestOaiResponsesHandlerCountsOutputCallsNotDeclarations(t *testing.T) {
	gin.SetMode(gin.TestMode)
	operation_setting.SetToolPriceForTest("priced_fn", 5.0)
	t.Cleanup(func() {
		operation_setting.DeleteToolPriceForTest("priced_fn")
	})

	body, err := common.Marshal(dto.OpenAIResponsesResponse{
		Tools: []map[string]any{
			{"type": "web_search_preview"},
			{"type": "file_search"},
		},
		Output: []dto.ResponsesOutput{
			{Type: dto.BuildInCallWebSearchCall},
			{Type: dto.BuildInCallWebSearchCall},
			{Type: dto.BuildInCallFunctionCall, Name: "priced_fn"},
			{Type: dto.BuildInCallFunctionCall, Name: "unpriced_fn"},
		},
		Usage: &dto.Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2},
	})
	require.NoError(t, err)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)

	info := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearchPreview: {ToolName: dto.BuildInToolWebSearchPreview, CallCount: 0},
				dto.BuildInToolFileSearch:       {ToolName: dto.BuildInToolFileSearch, CallCount: 0},
			},
		},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
	}

	usage, apiErr := OaiResponsesHandler(c, info, resp)
	require.Nil(t, apiErr)
	require.NotNil(t, usage)
	assert.Equal(t, 2, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolWebSearchPreview].CallCount)
	assert.Equal(t, 0, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolFileSearch].CallCount)
	require.Contains(t, info.ResponsesUsageInfo.BuiltInTools, "priced_fn")
	assert.Equal(t, 1, info.ResponsesUsageInfo.BuiltInTools["priced_fn"].CallCount)
	assert.NotContains(t, info.ResponsesUsageInfo.BuiltInTools, "unpriced_fn")
}

func TestOaiResponsesHandlerDeclaredToolsWithoutOutputCountZero(t *testing.T) {
	gin.SetMode(gin.TestMode)

	body, err := common.Marshal(dto.OpenAIResponsesResponse{
		Tools: []map[string]any{
			{"type": "web_search_preview"},
			{"type": "file_search"},
		},
		Output: []dto.ResponsesOutput{
			{Type: "message", Role: "assistant"},
		},
		Usage: &dto.Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2},
	})
	require.NoError(t, err)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)

	info := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolWebSearchPreview: {ToolName: dto.BuildInToolWebSearchPreview, CallCount: 0},
				dto.BuildInToolFileSearch:       {ToolName: dto.BuildInToolFileSearch, CallCount: 0},
			},
		},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
	}

	_, apiErr := OaiResponsesHandler(c, info, resp)
	require.Nil(t, apiErr)
	assert.Equal(t, 0, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolWebSearchPreview].CallCount)
	assert.Equal(t, 0, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolFileSearch].CallCount)
}

func TestOaiResponsesHandlerCountsCompletedImageGenerationOutputs(t *testing.T) {
	gin.SetMode(gin.TestMode)

	body, err := common.Marshal(dto.OpenAIResponsesResponse{
		Status: []byte(`"completed"`),
		Output: []dto.ResponsesOutput{
			{
				Type:   dto.ResponsesOutputTypeImageGenerationCall,
				ID:     "img_1",
				Status: "completed",
				Result: "base64-a",
			},
			{
				Type:   dto.ResponsesOutputTypeImageGenerationCall,
				ID:     "img_2",
				Status: "completed",
				Result: "base64-b",
			},
			{
				Type:   dto.ResponsesOutputTypeImageGenerationCall,
				ID:     "img_empty",
				Status: "completed",
				Result: "",
			},
		},
		Usage: &dto.Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2},
	})
	require.NoError(t, err)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	info := &relaycommon.RelayInfo{OriginModelName: "gpt-5.1"}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
	}

	_, apiErr := OaiResponsesHandler(c, info, resp)
	require.Nil(t, apiErr)
	require.Contains(t, info.ResponsesUsageInfo.BuiltInTools, dto.BuildInToolImageGeneration)
	assert.Equal(t, 2, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolImageGeneration].CallCount)
	assert.False(t, c.GetBool("image_generation_call"))
}

func TestOaiResponsesHandlerCountsImageGenerationOnIncompleteStatus(t *testing.T) {
	gin.SetMode(gin.TestMode)

	body, err := common.Marshal(dto.OpenAIResponsesResponse{
		Status: []byte(`"incomplete"`),
		Output: []dto.ResponsesOutput{
			{
				Type:   dto.ResponsesOutputTypeImageGenerationCall,
				ID:     "img_1",
				Status: "completed",
				Result: "base64-a",
			},
		},
		Usage: &dto.Usage{InputTokens: 1, OutputTokens: 1, TotalTokens: 2},
	})
	require.NoError(t, err)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	info := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		ResponsesUsageInfo: &relaycommon.ResponsesUsageInfo{
			BuiltInTools: map[string]*relaycommon.BuildInToolInfo{
				dto.BuildInToolImageGeneration: {ToolName: dto.BuildInToolImageGeneration, CallCount: 0},
			},
		},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(bytes.NewReader(body)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
	}

	_, apiErr := OaiResponsesHandler(c, info, resp)
	require.Nil(t, apiErr)
	assert.Equal(t, 1, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolImageGeneration].CallCount)
}

func runResponsesImageBillingStream(t *testing.T, events ...string) *relaycommon.RelayInfo {
	t.Helper()
	gin.SetMode(gin.TestMode)
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() {
		constant.StreamingTimeout = oldTimeout
	})

	var body strings.Builder
	for _, event := range events {
		body.WriteString("data: ")
		body.WriteString(event)
		body.WriteString("\n\n")
	}
	body.WriteString("data: [DONE]\n\n")

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Set(common.RequestIdKey, "responses-image-billing-test")
	info := &relaycommon.RelayInfo{
		OriginModelName: "gpt-5.1",
		DisablePing:     true,
		ChannelMeta: &relaycommon.ChannelMeta{
			UpstreamModelName: "gpt-5.1",
		},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(body.String())),
		Header:     http.Header{"Content-Type": []string{"text/event-stream"}},
	}

	_, apiErr := OaiResponsesStreamHandler(c, info, resp)
	require.Nil(t, apiErr)
	require.NotNil(t, info.ResponsesUsageInfo)
	require.Contains(t, info.ResponsesUsageInfo.BuiltInTools, dto.BuildInToolImageGeneration)
	return info
}

func TestOaiResponsesStreamHandlerDeduplicatesCompletedImageOutput(t *testing.T) {
	item := `{"type":"image_generation_call","id":"img_1","call_id":"call_1","status":"completed","result":"base64-a"}`
	info := runResponsesImageBillingStream(
		t,
		`{"type":"response.output_item.done","output_index":0,"item":`+item+`}`,
		`{"type":"response.completed","response":{"status":"completed","output":[`+item+`],"usage":{"input_tokens":1,"output_tokens":1,"total_tokens":2}}}`,
	)

	assert.Equal(t, 1, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolImageGeneration].CallCount)
}

func TestOaiResponsesStreamHandlerCountsImageOutputOnIncomplete(t *testing.T) {
	info := runResponsesImageBillingStream(
		t,
		`{"type":"response.output_item.done","output_index":0,"item":{"type":"image_generation_call","id":"img_1","status":"completed","result":"base64-a"}}`,
		`{"type":"response.incomplete","response":{"status":"incomplete"}}`,
	)

	assert.Equal(t, 1, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolImageGeneration].CallCount)
}

func TestOaiResponsesStreamHandlerDoesNotCountPartialImageEvent(t *testing.T) {
	info := runResponsesImageBillingStream(
		t,
		`{"type":"response.image_generation_call.partial_image","output_index":0,"partial_image_b64":"partial-bytes"}`,
		`{"type":"response.completed","response":{"status":"completed","output":[]}}`,
	)

	assert.Equal(t, 0, info.ResponsesUsageInfo.BuiltInTools[dto.BuildInToolImageGeneration].CallCount)
}

// The 12h cache-write split reaches billing from JSON, stream and compaction
// responses. The usage is the OpenAI prompt caching guide example.
func TestOaiResponsesHandlersKeepCacheWriteTTLSplit(t *testing.T) {
	gin.SetMode(gin.TestMode)
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() {
		constant.StreamingTimeout = oldTimeout
	})

	const usage = `"usage":{"input_tokens":12000,"output_tokens":0,"total_tokens":12000,"input_tokens_details":{"cached_tokens":4000,"cache_write_tokens":7000,"cache_write_tokens_details":{"ttl_30m_tokens":3000,"ttl_12h_tokens":4000}}}`
	const response = `{"id":"resp_1","object":"response","model":"gpt-6-astra","status":"completed","output":[],` + usage + `}`
	for _, tt := range []struct {
		name, contentType, body string
	}{
		{"json", "application/json", response},
		{"stream", "text/event-stream", `data: {"type":"response.completed","response":` + response + "}\n\ndata: [DONE]\n\n"},
		{"compaction", "application/json", `{"id":"cmp_1","object":"response.compaction","output":[],` + usage + `}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			info := &relaycommon.RelayInfo{
				RelayFormat:     types.RelayFormatOpenAIResponses,
				OriginModelName: "gpt-6-astra",
				IsStream:        tt.name == "stream",
				DisablePing:     true,
				ChannelMeta:     &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeOpenAI, UpstreamModelName: "gpt-6-astra"},
			}
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(tt.body)),
				Header:     http.Header{"Content-Type": []string{tt.contentType}},
			}
			var usage *dto.Usage
			var apiErr *types.NewAPIError
			switch tt.name {
			case "json":
				usage, apiErr = OaiResponsesHandler(c, info, resp)
			case "stream":
				usage, apiErr = OaiResponsesStreamHandler(c, info, resp)
			default:
				usage, apiErr = OaiResponsesCompactionHandler(c, resp)
			}
			require.Nil(t, apiErr)
			require.NotNil(t, usage)
			assert.Equal(t, 12000, usage.PromptTokens)
			assert.Equal(t, 4000, usage.PromptTokensDetails.CachedTokens)
			assert.Equal(t, 7000, usage.PromptTokensDetails.CacheCreationTokensTotal())
			assert.Equal(t, 4000, usage.PromptTokensDetails.CacheWrite12hTokens())
		})
	}
}

func TestOaiResponsesHandlerRewritesSGLangCreatedAtToInt(t *testing.T) {
	gin.SetMode(gin.TestMode)

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)

	info := &relaycommon.RelayInfo{
		ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeSGLang},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body:       io.NopCloser(strings.NewReader(`{"id":"resp_1","object":"response","created_at":1786588600.0,"status":"completed","output":[]}`)),
		Header:     http.Header{"Content-Type": []string{"application/json"}},
	}

	_, apiErr := OaiResponsesHandler(c, info, resp)
	require.Nil(t, apiErr)
	assert.Contains(t, w.Body.String(), `"created_at":1786588600`)
	assert.NotContains(t, w.Body.String(), `1786588600.0`)
}

func TestOaiResponsesStreamHandlerRewritesSGLangCreatedAtToInt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() {
		constant.StreamingTimeout = oldTimeout
	})

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Set(common.RequestIdKey, "sglang-created-at-test")

	info := &relaycommon.RelayInfo{
		DisablePing: true,
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelType:       constant.ChannelTypeSGLang,
			UpstreamModelName: "served-model",
		},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(
			"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"created_at\":1.7865886E9,\"status\":\"completed\",\"output\":[]}}\n\n" +
				"data: [DONE]\n\n",
		)),
		Header: http.Header{"Content-Type": []string{"text/event-stream"}},
	}

	_, apiErr := OaiResponsesStreamHandler(c, info, resp)
	require.Nil(t, apiErr)
	assert.Contains(t, w.Body.String(), `"created_at":1786588600`)
	assert.NotContains(t, w.Body.String(), `1.7865886E9`)
	assert.NotContains(t, w.Body.String(), `1786588600.0`)
}

func TestOaiResponsesStreamHandlerKeepsNonSGLangCreatedAt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() {
		constant.StreamingTimeout = oldTimeout
	})

	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Set(common.RequestIdKey, "openai-created-at-test")

	info := &relaycommon.RelayInfo{
		DisablePing: true,
		ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeOpenAI, UpstreamModelName: "gpt-test"},
	}
	resp := &http.Response{
		StatusCode: http.StatusOK,
		Body: io.NopCloser(strings.NewReader(
			"data: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_1\",\"created_at\":1786588600.0,\"status\":\"completed\",\"output\":[]}}\n\n" +
				"data: [DONE]\n\n",
		)),
		Header: http.Header{"Content-Type": []string{"text/event-stream"}},
	}

	_, apiErr := OaiResponsesStreamHandler(c, info, resp)
	require.Nil(t, apiErr)
	assert.Contains(t, w.Body.String(), `1786588600.0`)
}

// A converted hosted web search reaches Azure and Xinference Chat Completions
// as web_search_options, like OpenAI; the upstream decides whether it applies.
// Azure Responses bills web search by tool_usage.web_search.num_requests (Bing
// transactions) under bing_web_search, and the explicit zeros silence the
// web_search_call items, which leaves one surcharge row.
func TestAzureHostedWebSearch(t *testing.T) {
	gin.SetMode(gin.TestMode)
	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() {
		constant.StreamingTimeout = oldTimeout
	})

	t.Run("Claude to Chat", func(t *testing.T) {
		const body = `{"model":"gpt-5.1","max_tokens":64,"messages":[{"role":"user","content":"Weather?"}],"tools":[{"type":"web_search_20250305","name":"web_search"}]}`
		for _, channelType := range []int{constant.ChannelTypeAzure, constant.ChannelTypeXinference, constant.ChannelTypeOpenAI} {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{
				RelayFormat: types.RelayFormatClaude,
				ChannelMeta: &relaycommon.ChannelMeta{ChannelType: channelType, UpstreamModelName: "gpt-5.1"},
			}
			adaptor := &Adaptor{}
			adaptor.Init(info)
			var request dto.ClaudeRequest
			require.NoError(t, common.UnmarshalJsonStr(body, &request))
			converted, err := adaptor.ConvertClaudeRequest(c, info, &request)
			require.NoError(t, err)
			wire, err := common.Marshal(converted)
			require.NoError(t, err)
			assert.True(t, strings.Contains(string(wire), `"web_search_options"`), channelType)
			var codes []string
			for _, diagnostic := range info.ConversionDiagnostics() {
				codes = append(codes, diagnostic.Code)
			}
			assert.False(t, slices.Contains(codes, "hosted_web_search_omitted"), channelType)
		}
	})

	const searchCall = `{"type":"web_search_call","status":"completed","action":{"type":"search","query":"go"}}`
	const usage = `"usage":{"input_tokens":10,"output_tokens":3,"total_tokens":13},"tool_usage":{"web_search":{"num_requests":5}}`
	output := strings.Repeat(searchCall+",", 3) + `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Go 1.25"}]}`
	tests := []struct {
		name        string
		contentType string
		body        string
	}{
		{
			name:        "json",
			contentType: "application/json",
			body:        `{"id":"resp_1","object":"response","model":"gpt-5.1","status":"completed","output":[` + output + `],` + usage + `}`,
		},
		{
			name:        "stream",
			contentType: "text/event-stream",
			body: strings.Repeat(`data: {"type":"response.output_item.done","output_index":0,"item":`+searchCall+"}\n\n", 3) +
				`data: {"type":"response.completed","response":{"id":"resp_1","object":"response","model":"gpt-5.1","status":"completed","output":[` + output + `],` + usage + "}}\n\ndata: [DONE]\n\n",
		},
	}
	for _, tt := range tests {
		t.Run("Responses "+tt.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			info := &relaycommon.RelayInfo{
				RelayMode:       relayconstant.RelayModeResponses,
				RelayFormat:     types.RelayFormatOpenAIResponses,
				OriginModelName: "gpt-5.1",
				IsStream:        tt.name == "stream",
				DisablePing:     true,
				ChannelMeta:     &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeAzure, UpstreamModelName: "gpt-5.1"},
			}
			adaptor := &Adaptor{}
			adaptor.Init(info)
			resp := &http.Response{
				StatusCode: http.StatusOK,
				Body:       io.NopCloser(strings.NewReader(tt.body)),
				Header:     http.Header{"Content-Type": []string{tt.contentType}},
			}
			var apiErr *types.NewAPIError
			if info.IsStream {
				_, apiErr = OaiResponsesStreamHandler(c, info, resp)
			} else {
				_, apiErr = OaiResponsesHandler(c, info, resp)
			}
			require.Nil(t, apiErr)
			billed := map[string]int{}
			for name, tool := range info.ResponsesUsageInfo.BuiltInTools {
				if tool.CallCount > 0 {
					billed[name] = tool.CallCount
				}
			}
			assert.Equal(t, map[string]int{"bing_web_search": 5}, billed)
		})
	}
}

func TestRealtimeReasoningRequiresUsageForEveryGeneratedTurn(t *testing.T) {
	total := &dto.RealtimeUsage{}
	for _, turn := range []struct{ output, reasoning, want int }{
		{5, 3, 3}, {6, 4, 7}, {0, 0, 7}, {2, 0, 0}, {10, 4, 0},
	} {
		accumulateRealtimeUsage(total, &dto.RealtimeUsage{
			OutputTokens:       turn.output,
			OutputTokenDetails: dto.OutputTokenDetails{ReasoningTokens: turn.reasoning},
		})
		assert.Equal(t, turn.want, total.OutputTokenDetails.ReasoningTokens)
	}
	assert.Equal(t, 23, total.OutputTokens)
}

var realtimeFixtureUserSequence atomic.Int64

// Live publication follows the log tail's global database reads. Its mutex
// gives fixture cleanup a completion barrier; LogDelivered alone is earlier.
func realtimeLogPublicationBarrier(t *testing.T, db *gorm.DB, userID int, requestID string) func() {
	t.Helper()
	// Clear earlier cases' pending references and overflow through the public
	// final flush before this case can create a log or capture its cursor.
	previousCtx, flushPrevious := context.WithCancel(context.Background())
	previousDone := model.StartLiveLogFeed(previousCtx)
	flushPrevious()
	<-previousDone
	ctx, stop := context.WithCancel(context.Background())
	cursor := model.LiveLogCursor()
	done := model.StartLiveLogFeed(ctx)
	var once sync.Once
	wait := func() {
		t.Helper()
		once.Do(func() {
			defer func() { stop(); <-done }()
			var consumed model.Log
			require.Eventually(t, func() bool {
				if consumed.Id == 0 {
					if err := db.Select("id").Where("user_id = ? AND request_id = ? AND type = ?", userID, requestID, model.LogTypeConsume).Limit(1).Find(&consumed).Error; err != nil || consumed.Id == 0 {
						return false
					}
				}
				refs, next, reset := model.LiveLogChanges(cursor, userID)
				cursor = next
				if reset {
					return false
				}
				for _, ref := range refs {
					if ref.ID == consumed.Id && ref.UserID == userID {
						return true
					}
				}
				return false
			}, 5*time.Second, 10*time.Millisecond, "the committed log must finish its publication tail before shared stores are restored")
		})
	}
	t.Cleanup(func() {
		// Socket/barrier cleanup is registered later and runs before this join.
		joinCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := service.WaitSystemComponentRequests(joinCtx); err != nil {
			stop()
			<-done
			t.Errorf("Realtime handler did not join: %v", err)
			return
		}
		wait()
	})
	return wait
}

// A real upstream socket and a real SQL barrier hold response.done settlement
// while the client disconnects. The HTTP lifecycle must still own that charge.
func TestRealtimeDisconnectJoinsFinancialReader(t *testing.T) {
	for _, test := range []struct {
		name      string
		turns     int
		failToken bool
	}{{"completed", 1, false}, {"atomic_token_failure", 1, true}, {"multiple_turns", 2, false}} {
		t.Run(test.name, func(t *testing.T) {
			db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "realtime.db")), &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			oldDB, oldLog, oldRedis, oldBatch, oldExport, oldLogging := model.DB, model.LOG_DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled
			oldMain, oldLogType, oldComponent := common.MainDatabaseType(), common.LogDatabaseType(), common.AppComponent
			model.DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = db, false, false, false, true
			common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "realtime-fixture")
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
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.SubscriptionPlan{}, &model.UserSubscription{}, &model.SubscriptionPreConsumeRecord{}, &model.SatelliteAccountingState{}, &model.Log{}, &model.SatelliteLogOutbox{}))
			require.NoError(t, model.InitRequestSettlementStore())
			require.NoError(t, model.InitRequestSettlementJournal())
			user := model.User{Id: 810000 + int(realtimeFixtureUserSequence.Add(1)), Username: "realtime-fixture", AffCode: "realtime-fixture", Quota: 100, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			waitForLogPublication := realtimeLogPublicationBarrier(t, db, user.Id, "realtime-tail")
			token := model.Token{UserId: user.Id, Key: "realtime-fixture", RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: "realtime-fixture", Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			entered, release := make(chan struct{}), make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			t.Cleanup(unblock)
			finalReady, finalAllowed := make(chan struct{}), make(chan struct{})
			var finalOnce sync.Once
			allowFinal := func() { finalOnce.Do(func() { close(finalAllowed) }) }
			t.Cleanup(allowFinal)
			var turnPhase atomic.Bool
			var walletWrites, tokenWrites atomic.Int64
			require.NoError(t, db.Callback().Update().Before("gorm:update").Register("test:realtime-financial-tail", func(tx *gorm.DB) {
				if !turnPhase.Load() {
					return
				}
				if tx.Statement.Table == "users" && walletWrites.Add(1) == int64(test.turns) {
					enteredOnce.Do(func() { close(entered) })
					<-release
				}
				if tx.Statement.Table == "tokens" {
					tokenWrites.Add(1)
					if test.failToken {
						tx.AddError(errors.New("injected token settlement failure"))
					}
				}
			}))
			peerCh := make(chan *websocket.Conn, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err == nil {
					peerCh <- conn
				}
			}))
			t.Cleanup(upstream.Close)
			type outcome struct {
				usage *dto.RealtimeUsage
				err   *types.NewAPIError
			}
			result := make(chan outcome, 1)
			gateway := httptest.NewServer(service.TrackSystemComponentRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				client, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					return
				}
				defer client.Close()
				ctx, _ := gin.CreateTestContext(w)
				ctx.Request = r
				ctx.Set(common.RequestIdKey, "realtime-tail")
				ctx.Set("username", user.Username)
				noReminder := false
				info := &relaycommon.RelayInfo{ClientWs: client, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, RequestId: "realtime-tail", RelayFormat: types.RelayFormatOpenAIRealtime, OriginModelName: "fixture", StartTime: time.Now(), ForcePreConsume: true, UserSetting: dto.UserSetting{BillingPreference: "wallet_only", QuotaWarningEnabled: &noReminder}, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id, UpstreamModelName: "fixture"}, PriceData: hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}}
				defer service.ReleaseRealtimeOwner(info)
				if apiErr := service.PreConsumeBilling(ctx, 10, info); apiErr != nil {
					result <- outcome{err: apiErr}
					return
				}
				turnPhase.Store(true)
				target, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(upstream.URL, "http"), nil)
				if err != nil {
					return
				}
				defer target.Close()
				info.TargetWs = target
				apiErr, usage := OpenaiRealtimeHandler(ctx, info)
				turnPhase.Store(false)
				if test.failToken {
					close(finalReady)
					<-finalAllowed
				}
				if usage != nil {
					service.PostWssConsumeQuota(ctx, info, info.UpstreamModelName, usage, nil)
				}
				result <- outcome{usage: usage, err: apiErr}
			})))
			t.Cleanup(gateway.Close)
			t.Cleanup(allowFinal)
			t.Cleanup(unblock)
			client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(gateway.URL, "http"), nil)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })
			var peer *websocket.Conn
			select {
			case peer = <-peerCh:
			case out := <-result:
				t.Fatalf("pre-consumption failed: %v", out.err)
			case <-time.After(5 * time.Second):
				t.Fatal("gateway did not finish pre-consumption")
			}
			t.Cleanup(func() { _ = peer.Close() })
			event := []byte(`{"type":"response.done","response":{"usage":{"total_tokens":20,"input_tokens":10,"output_tokens":10,"input_token_details":{"text_tokens":10},"output_token_details":{"text_tokens":10}}}}`)
			for range test.turns - 1 {
				require.NoError(t, peer.WriteMessage(websocket.TextMessage, event))
				require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
				_, reply, err := client.ReadMessage()
				require.NoError(t, err)
				assert.Contains(t, string(reply), "response.done")
				var during model.User
				require.NoError(t, db.First(&during, user.Id).Error)
				assert.Equal(t, 80, during.Quota, "first turn includes rather than adds the initial reservation")
			}
			require.NoError(t, peer.WriteMessage(websocket.TextMessage, event))
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("response.done did not enter billing SQL")
			}
			require.NoError(t, client.Close())
			require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
			_, _, err = peer.ReadMessage()
			require.Error(t, err, "the session shutdown closes its peer socket before joining SQL")
			var timeout net.Error
			if errors.As(err, &timeout) {
				assert.False(t, timeout.Timeout(), "peer socket must close before the financial barrier is released")
			}
			canceled, cancel := context.WithCancel(context.Background())
			cancel()
			assert.ErrorIs(t, service.WaitSystemComponentRequests(canceled), context.Canceled, "HTTP must still own the blocked financial reader")
			select {
			case <-result:
				t.Error("handler returned before its SQL tail completed")
			default:
			}
			unblock()
			if test.failToken {
				select {
				case <-finalReady:
				case <-time.After(5 * time.Second):
					t.Fatal("failed turn did not reach final checkpoint replay")
				}
				var heldUser model.User
				var heldToken model.Token
				require.NoError(t, db.First(&heldUser, user.Id).Error)
				require.NoError(t, db.First(&heldToken, token.Id).Error)
				assert.Equal(t, 90, heldUser.Quota, "failed checkpoint must atomically retain only the initial reservation")
				assert.Equal(t, 90, heldToken.RemainQuota)
				allowFinal()
			}
			select {
			case out := <-result:
				require.Nil(t, out.err)
				require.NotNil(t, out.usage)
				assert.Equal(t, 20*test.turns, out.usage.TotalTokens)
			case <-time.After(5 * time.Second):
				t.Fatal("handler did not join readers and settle")
			}
			require.NoError(t, service.WaitSystemComponentRequests(t.Context()))
			waitForLogPublication()
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			assert.Equal(t, 100-20*test.turns, user.Quota)
			assert.Equal(t, 20*test.turns, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
			assert.EqualValues(t, test.turns, walletWrites.Load())
			assert.EqualValues(t, test.turns, tokenWrites.Load())
			assert.Equal(t, 100-20*test.turns, token.RemainQuota, "final settlement repairs an uncommitted token delta without charging the wallet again")
			assert.Equal(t, 20*test.turns, token.UsedQuota)
			var logs []model.Log
			require.NoError(t, db.Where("request_id = ?", "realtime-tail").Find(&logs).Error)
			require.Len(t, logs, 1)
			assert.Equal(t, 20*test.turns, logs[0].Quota)
		})
	}
}

func TestRealtimePendingKeepsControlFramesFlowing(t *testing.T) {
	for _, scenario := range []string{"recover", "denied_audio_disconnect", "cleared_audio_append", "cleared_audio_commit", "targeted_cancel", "success_exhausted_audio", "success_daily_exhausted_audio", "success_audio_fast_path"} {
		t.Run(scenario, func(t *testing.T) {
			disconnectPending := scenario == "denied_audio_disconnect"
			successAudio := strings.HasPrefix(scenario, "success_")
			initialBalance, dailyLimit := 100, 100
			if scenario == "success_exhausted_audio" {
				initialBalance = 20
			}
			if scenario == "success_daily_exhausted_audio" {
				dailyLimit = 20
			}
			db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "realtime-pending.db")), &gorm.Config{})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			oldDB, oldLog, oldRedis, oldBatch, oldExport, oldLogging := model.DB, model.LOG_DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled
			oldMain, oldLogType, oldComponent := common.MainDatabaseType(), common.LogDatabaseType(), common.AppComponent
			model.DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = db, false, false, false, true
			common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "realtime-pending-fixture")
			intentDirectory := t.TempDir()
			t.Setenv("REQUEST_SETTLEMENT_ENABLED", "true")
			t.Setenv("REQUEST_SETTLEMENT_INTENT_DIR", intentDirectory)
			t.Setenv("LOG_SQL_DSN", "")
			common.AppComponent = common.ComponentGateway
			require.NoError(t, model.InitLogDB())
			common.AppComponent = oldComponent
			t.Cleanup(func() {
				model.DB, model.LOG_DB, common.RedisEnabled, common.BatchUpdateEnabled, common.DataExportEnabled, common.LogConsumeEnabled = oldDB, oldLog, oldRedis, oldBatch, oldExport, oldLogging
				common.SetDatabaseTypes(oldMain, oldLogType)
				common.AppComponent = oldComponent
			})
			require.NoError(t, i18n.Init())
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Token{}, &model.Channel{}, &model.SubscriptionPlan{}, &model.UserSubscription{}, &model.SubscriptionPreConsumeRecord{}, &model.SatelliteAccountingState{}, &model.Log{}, &model.SatelliteLogOutbox{}, &model.UserDailyQuota{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}, &model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.DailyQuotaHistoryState{}))
			require.NoError(t, model.InitRequestSettlementStore())
			require.NoError(t, model.InitRequestSettlementJournal())
			user := model.User{Id: 820000 + int(realtimeFixtureUserSequence.Add(1)), Username: "realtime-pending", AffCode: "realtime-pending", Quota: initialBalance, DailyQuotaLimit: dailyLimit, Status: common.UserStatusEnabled}
			require.NoError(t, db.Create(&user).Error)
			waitForLogPublication := realtimeLogPublicationBarrier(t, db, user.Id, "realtime-pending-session")
			token := model.Token{UserId: user.Id, Key: "realtime-pending-key", RemainQuota: 100, Status: common.TokenStatusEnabled, ExpiredTime: -1}
			require.NoError(t, db.Create(&token).Error)
			channel := model.Channel{Name: "realtime-pending", Key: "unused", Status: common.ChannelStatusEnabled}
			require.NoError(t, db.Create(&channel).Error)
			started := time.Now()
			require.NoError(t, db.Create(&model.DailyQuotaHistoryState{NodeID: model.DailyQuotaNodeID(), ReadyDay: model.DailyQuotaDay(started.Unix()), ProjectionReady: true}).Error)
			var failReceipt, blockBudget, warmAudio atomic.Bool
			var failedReceipts, warmQueries atomic.Int64
			budgetEntered, releaseBudget := make(chan struct{}), make(chan struct{})
			var enteredOnce, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(releaseBudget) }) }
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:realtime-pending-receipt", func(tx *gorm.DB) {
				if tx.Statement.Table == "request_realtime_receipts" && failReceipt.Load() {
					failedReceipts.Add(1)
					tx.AddError(errors.New("receipt storage unavailable"))
				}
			}))
			require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:realtime-pending-budget", func(tx *gorm.DB) {
				if warmAudio.Load() {
					warmQueries.Add(1)
				}
				if blockBudget.Load() && tx.Statement.Table == "users" && slices.Contains(tx.Statement.Selects, "quota") && slices.Contains(tx.Statement.Selects, "status") {
					enteredOnce.Do(func() { close(budgetEntered) })
					<-releaseBudget
				}
			}))
			t.Cleanup(func() {
				require.NoError(t, db.Callback().Create().Remove("test:realtime-pending-receipt"))
				require.NoError(t, db.Callback().Query().Remove("test:realtime-pending-budget"))
			})
			peerCh := make(chan *websocket.Conn, 1)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err == nil {
					peerCh <- conn
				}
			}))
			t.Cleanup(upstream.Close)
			type outcome struct {
				usage *dto.RealtimeUsage
				err   error
			}
			result := make(chan outcome, 1)
			gateway := httptest.NewServer(service.TrackSystemComponentRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				client, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					result <- outcome{err: err}
					return
				}
				defer client.Close()
				ctx, _ := gin.CreateTestContext(w)
				ctx.Request = r
				ctx.Set(common.RequestIdKey, "realtime-pending-session")
				ctx.Set("username", user.Username)
				noReminder := false
				info := &relaycommon.RelayInfo{ClientWs: client, UserId: user.Id, TokenId: token.Id, TokenKey: token.Key, RequestId: "realtime-pending-session", RelayFormat: types.RelayFormatOpenAIRealtime, OriginModelName: "fixture", StartTime: started, ForcePreConsume: true, InputAudioFormat: "pcm16", UserSetting: dto.UserSetting{BillingPreference: "wallet_only", QuotaWarningEnabled: &noReminder}, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: channel.Id, UpstreamModelName: "fixture"}, PriceData: hosttypes.PriceData{ModelRatio: 1, CompletionRatio: 1, AudioRatio: 1, AudioCompletionRatio: 1, GroupRatioInfo: hosttypes.GroupRatioInfo{GroupRatio: 1}}}
				defer service.ReleaseRealtimeOwner(info)
				if apiErr := service.PreConsumeBilling(ctx, 10, info); apiErr != nil {
					result <- outcome{err: apiErr}
					return
				}
				if _, err := model.StageDailyQuotaOperation(r.Context(), info.RequestId, user.Id, started.Unix(), "reserve", 10); err != nil {
					result <- outcome{err: err}
					return
				}
				info.DailyQuotaTracked = true
				target, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(upstream.URL, "http"), nil)
				if err != nil {
					result <- outcome{err: err}
					return
				}
				defer target.Close()
				info.TargetWs = target
				apiErr, usage := OpenaiRealtimeHandler(ctx, info)
				if usage != nil {
					service.PostWssConsumeQuota(ctx, info, info.UpstreamModelName, usage, nil)
				}
				if apiErr != nil {
					result <- outcome{usage: usage, err: apiErr}
					return
				}
				result <- outcome{usage: usage}
			})))
			t.Cleanup(gateway.Close)
			client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(gateway.URL, "http"), nil)
			require.NoError(t, err)
			var peer *websocket.Conn
			type clientRead struct {
				event dto.RealtimeEvent
				err   error
			}
			clientEvents := make(chan clientRead, 16)
			peerEvents := make(chan clientRead, 16)
			var peerReadDone chan struct{}
			readCtx, cancelReads := context.WithCancel(t.Context())
			readDone := make(chan struct{})
			go func() {
				defer close(readDone)
				for {
					_, raw, err := client.ReadMessage()
					var event dto.RealtimeEvent
					if err == nil {
						err = common.Unmarshal(raw, &event)
					}
					select {
					case clientEvents <- clientRead{event, err}:
					case <-readCtx.Done():
						return
					}
					if err != nil {
						return
					}
				}
			}()
			t.Cleanup(func() {
				unblock()
				cancelReads()
				_ = client.Close()
				<-readDone
				if peer != nil {
					_ = peer.Close()
				}
				if peerReadDone != nil {
					<-peerReadDone
				}
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				require.NoError(t, service.WaitSystemComponentRequests(ctx))
			})
			select {
			case peer = <-peerCh:
			case out := <-result:
				t.Fatalf("failed to open Realtime session: %v", out.err)
			case <-time.After(5 * time.Second):
				t.Fatal("Realtime session did not open")
			}
			peerReadDone = make(chan struct{})
			go func() {
				defer close(peerReadDone)
				for {
					_, raw, err := peer.ReadMessage()
					var event dto.RealtimeEvent
					if err == nil {
						err = common.Unmarshal(raw, &event)
					}
					select {
					case peerEvents <- clientRead{event, err}:
					case <-readCtx.Done():
						return
					}
					if err != nil {
						return
					}
				}
			}()
			read := func(conn *websocket.Conn) dto.RealtimeEvent {
				t.Helper()
				events := peerEvents
				if conn == client {
					events = clientEvents
				}
				select {
				case read := <-events:
					require.NoError(t, read.err)
					return read.event
				case <-time.After(5 * time.Second):
					t.Fatal("WebSocket event did not arrive")
				}
				return dto.RealtimeEvent{}
			}
			send := func(conn *websocket.Conn, raw string) {
				t.Helper()
				require.NoError(t, conn.WriteMessage(websocket.TextMessage, []byte(raw)))
			}
			// Ordinary audio controls keep their established zero-query relay path.
			warmAudio.Store(true)
			send(client, `{"type":"input_audio_buffer.append","event_id":"warm-audio","audio":"AAA="}`)
			require.Equal(t, "warm-audio", read(peer).EventId)
			send(client, `{"type":"input_audio_buffer.commit","event_id":"warm-commit"}`)
			require.Equal(t, "warm-commit", read(peer).EventId)
			warmAudio.Store(false)
			assert.Zero(t, warmQueries.Load())
			failReceipt.Store(!successAudio)
			send(peer, `{"type":"response.done","event_id":"turn-1","response":{"usage":{"total_tokens":20,"input_tokens":10,"output_tokens":10,"input_token_details":{"text_tokens":10},"output_token_details":{"text_tokens":10}}}}`)
			first := read(client)
			require.Equal(t, "response.done", first.Type)
			require.Equal(t, "turn-1", first.EventId)
			turns := 1
			if successAudio {
				assert.Zero(t, failedReceipts.Load())
				var checkpoint model.RequestSettlement
				require.NoError(t, db.First(&checkpoint, "request_id = ?", "realtime-pending-session").Error)
				assert.EqualValues(t, 1, checkpoint.RealtimeSequence)
				if scenario == "success_audio_fast_path" {
					warmQueries.Store(0)
					warmAudio.Store(true)
					send(client, `{"type":"input_audio_buffer.append","event_id":"checked-audio","audio":"AAA="}`)
					require.Equal(t, "checked-audio", read(peer).EventId)
					assert.Positive(t, warmQueries.Load(), "the first audio frame after completed usage checks the remaining budget")
					warmQueries.Store(0)
					send(client, `{"type":"input_audio_buffer.append","event_id":"fast-audio","audio":"AAA="}`)
					require.Equal(t, "fast-audio", read(peer).EventId)
					send(client, `{"type":"input_audio_buffer.commit","event_id":"fast-commit"}`)
					require.Equal(t, "fast-commit", read(peer).EventId)
					warmAudio.Store(false)
					assert.Zero(t, warmQueries.Load(), "later audio frames reuse that successful admission until another observed turn")
				} else {
					for _, kind := range []string{"input_audio_buffer.append", "input_audio_buffer.commit"} {
						raw := fmt.Sprintf(`{"type":%q,"event_id":"exhausted-audio","audio":%q}`, kind, strings.Repeat("A", 64000))
						deadline := time.Now().Add(5 * time.Second)
						for {
							require.True(t, time.Now().Before(deadline), "exhausted audio admission did not return a budget rejection")
							send(client, raw)
							rejected := read(client)
							require.Equal(t, "error", rejected.Type)
							require.Equal(t, "exhausted-audio", rejected.EventId)
							require.NotNil(t, rejected.Error)
							if rejected.Error.Code == "billing_pending" {
								continue
							}
							require.Equal(t, "billing_unavailable", rejected.Error.Code)
							break
						}
					}
					send(client, `{"type":"response.cancel","event_id":"cancel-exhausted"}`)
					require.Equal(t, "cancel-exhausted", read(peer).EventId)
					send(client, `{"type":"input_audio_buffer.clear","event_id":"clear-exhausted"}`)
					require.Equal(t, "clear-exhausted", read(peer).EventId)
				}
			} else {
				require.Positive(t, failedReceipts.Load())
				var pending model.RequestSettlement
				require.NoError(t, db.First(&pending, "request_id = ?", "realtime-pending-session").Error)
				assert.Zero(t, pending.RealtimeSequence)
				journal, err := filepath.Glob(filepath.Join(intentDirectory, "*", "*.json"))
				require.NoError(t, err)
				require.Len(t, journal, 1, "the observed turn remains durable while its SQL receipt is unavailable")
				var before model.User
				require.NoError(t, db.First(&before, user.Id).Error)
				assert.Equal(t, 90, before.Quota)
				for _, item := range []struct{ kind, id string }{{"response.create", "blocked-create"}, {"input_audio_buffer.append", "blocked-audio"}, {"input_audio_buffer.commit", "blocked-commit"}} {
					audio := "AAA="
					if item.kind == "input_audio_buffer.append" {
						audio = strings.Repeat("A", 64000)
					}
					send(client, fmt.Sprintf(`{"type":%q,"event_id":%q,"audio":%q}`, item.kind, item.id, audio))
					rejected := read(client)
					require.Equal(t, "error", rejected.Type)
					require.Equal(t, item.id, rejected.EventId)
					require.NotNil(t, rejected.Error)
					assert.Equal(t, "billing_pending", rejected.Error.Code)
				}
				// A marker proves none of the rejected generation/audio events leaked.
				send(client, `{"type":"response.cancel","event_id":"cancel-pending"}`)
				require.Equal(t, "cancel-pending", read(peer).EventId)
				send(client, `{"type":"input_audio_buffer.clear","event_id":"clear-pending"}`)
				require.Equal(t, "clear-pending", read(peer).EventId)
				failReceipt.Store(false)
				if !disconnectPending {
					blockBudget.Store(true)
					queuedType := "response.create"
					if scenario == "cleared_audio_append" {
						queuedType = "input_audio_buffer.append"
					}
					if scenario == "cleared_audio_commit" {
						queuedType = "input_audio_buffer.commit"
					}
					queued := fmt.Sprintf(`{"type":%q,"event_id":"queued-event","audio":%q}`, queuedType, strings.Repeat("A", 64000))
					send(client, queued)
					admissionDeadline := time.After(5 * time.Second)
				waitBudget:
					for {
						select {
						case <-budgetEntered:
							break waitBudget
						case read := <-clientEvents:
							require.NoError(t, read.err)
							require.Equal(t, "queued-event", read.event.EventId)
							require.NotNil(t, read.event.Error)
							require.Equal(t, "billing_pending", read.event.Error.Code)
							// Receiving an error may precede the previous task's deferred slot
							// release. Retry only after its explicit response, never a timed sleep.
							send(client, queued)
						case out := <-result:
							t.Fatalf("session ended during admission: %v", out.err)
						case <-admissionDeadline:
							t.Fatal("admission did not reach its SQL balance check")
						}
					}
					if scenario == "targeted_cancel" {
						send(client, `{"type":"response.cancel","event_id":"cancel-during-sql","response_id":"an-older-upstream-response"}`)
					} else {
						send(client, `{"type":"response.cancel","event_id":"cancel-during-sql"}`)
					}
					require.Equal(t, "cancel-during-sql", read(peer).EventId)
					send(client, `{"type":"input_audio_buffer.clear","event_id":"clear-during-sql"}`)
					require.Equal(t, "clear-during-sql", read(peer).EventId)
					send(client, `{"type":"response.create","event_id":"bounded-extra-create"}`)
					busy := read(client)
					require.Equal(t, "error", busy.Type)
					require.Equal(t, "bounded-extra-create", busy.EventId)
					require.NotNil(t, busy.Error)
					assert.Equal(t, "billing_pending", busy.Error.Code)
					blockBudget.Store(false)
					unblock()
					if scenario == "targeted_cancel" {
						require.Equal(t, "queued-event", read(peer).EventId, "cancelling an explicit older response cannot revoke a queued new create")
					} else {
						fresh := `{"type":"response.create","event_id":"fresh-create"}`
						send(client, fresh)
						forwardDeadline := time.After(5 * time.Second)
					waitFresh:
						for {
							select {
							case forwarded := <-peerEvents:
								require.NoError(t, forwarded.err)
								require.Equal(t, "fresh-create", forwarded.event.EventId, "cancelled or cleared queued events must never be sent after their control frame")
								break waitFresh
							case reply := <-clientEvents:
								require.NoError(t, reply.err)
								require.Equal(t, "fresh-create", reply.event.EventId)
								require.NotNil(t, reply.event.Error)
								require.Equal(t, "billing_pending", reply.event.Error.Code)
								send(client, fresh)
							case <-forwardDeadline:
								t.Fatal("new create did not pass after cancelled admission released its slot")
							}
						}
					}
					if scenario == "recover" || scenario == "targeted_cancel" {
						send(peer, `{"type":"response.done","event_id":"turn-2","response":{"usage":{"total_tokens":20,"input_tokens":10,"output_tokens":10,"input_token_details":{"text_tokens":10},"output_token_details":{"text_tokens":10}}}}`)
						require.Equal(t, "turn-2", read(client).EventId)
						turns = 2
					}
					// Audio variants disconnect without another usage event masking an invalid
					// local count from the cleared, never-forwarded audio frame.
				}
			}
			expected := 20 * turns
			require.NoError(t, client.Close())
			select {
			case out := <-result:
				require.NoError(t, out.err)
				require.NotNil(t, out.usage)
				assert.Equal(t, expected, out.usage.TotalTokens)
			case <-time.After(5 * time.Second):
				t.Fatal("Realtime final settlement did not finish")
			}
			require.NoError(t, service.WaitSystemComponentRequests(t.Context()))
			waitForLogPublication()
			for range 2 {
				require.NoError(t, model.DeliverRequestSettlementLog(t.Context(), "realtime-pending-session"))
			}
			require.NoError(t, db.First(&user, user.Id).Error)
			require.NoError(t, db.First(&token, token.Id).Error)
			assert.Equal(t, initialBalance-expected, user.Quota)
			assert.Equal(t, expected, user.UsedQuota)
			assert.Equal(t, 1, user.RequestCount)
			assert.Equal(t, 100-expected, token.RemainQuota)
			assert.Equal(t, expected, token.UsedQuota)
			var daily model.UserDailyQuota
			require.NoError(t, db.First(&daily, "user_id = ? AND day = ?", user.Id, model.DailyQuotaDay(started.Unix())).Error)
			assert.EqualValues(t, expected, daily.Used)
			assert.Zero(t, daily.Reserved)
			var receipts, outbox int64
			require.NoError(t, db.Model(&model.RequestRealtimeReceipt{}).Where("request_id = ?", "realtime-pending-session").Count(&receipts).Error)
			assert.EqualValues(t, turns, receipts)
			var logs []model.Log
			require.NoError(t, db.Where("request_id = ?", "realtime-pending-session").Find(&logs).Error)
			require.Len(t, logs, 1)
			assert.Equal(t, expected, logs[0].Quota)
			assert.Equal(t, 10*turns, logs[0].PromptTokens)
			assert.Equal(t, 10*turns, logs[0].CompletionTokens)
			require.NoError(t, db.Model(&model.SatelliteLogOutbox{}).Where("kind = ? AND source_id = ?", "log", fmt.Sprint(logs[0].Id)).Count(&outbox).Error)
			assert.EqualValues(t, 1, outbox)
		})
	}
}

// This test process mirrors the actual HTTP shutdown + hijacked-handler join.
// It uses the production Realtime handler, not a mocked WebSocket lifecycle.
func TestRealtimeMaintenanceProcess(t *testing.T) {
	upstream := os.Getenv("TEST_REALTIME_UPSTREAM")
	if upstream == "" {
		return
	}
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, syscall.SIGTERM)
	defer signal.Stop(signals)
	result := make(chan *dto.RealtimeUsage, 1)
	server := httptest.NewServer(service.TrackSystemComponentRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		client, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer client.Close()
		target, _, err := websocket.DefaultDialer.Dial(upstream, nil)
		if err != nil {
			return
		}
		defer target.Close()
		ctx, _ := gin.CreateTestContext(w)
		ctx.Request = r
		info := &relaycommon.RelayInfo{ClientWs: client, TargetWs: target, UsePrice: true, OriginModelName: "fixture", ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: "fixture"}}
		_, usage := OpenaiRealtimeHandler(ctx, info)
		result <- usage
	})))
	defer server.Close()
	ready := os.NewFile(3, "ready")
	require.NotNil(t, ready)
	_, err := fmt.Fprintln(ready, server.URL)
	require.NoError(t, err)
	require.NoError(t, ready.Close())
	<-signals
	expired, cancel := context.WithCancel(context.Background())
	cancel()
	_ = server.Config.Shutdown(expired)
	draining := os.NewFile(4, "draining")
	require.NotNil(t, draining)
	_, err = fmt.Fprintln(draining, "draining")
	require.NoError(t, err)
	require.NoError(t, draining.Close())
	require.NoError(t, service.WaitSystemComponentRequests(context.Background()))
	usage := <-result
	require.NotNil(t, usage)
	require.Equal(t, 20, usage.TotalTokens)
}

func TestRealtimeMaintenanceSIGTERMDoesNotCloseSession(t *testing.T) {
	peerCh := make(chan *websocket.Conn, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
		if err == nil {
			peerCh <- conn
		}
	}))
	defer upstream.Close()
	readyR, readyW, err := os.Pipe()
	require.NoError(t, err)
	defer readyR.Close()
	drainR, drainW, err := os.Pipe()
	require.NoError(t, err)
	defer drainR.Close()
	executable, err := os.Executable()
	require.NoError(t, err)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, executable, "-test.run=^TestRealtimeMaintenanceProcess$", "-test.count=1")
	cmd.Env = append(os.Environ(), "TEST_REALTIME_UPSTREAM=ws"+strings.TrimPrefix(upstream.URL, "http"), "GORACE=atexit_sleep_ms=0")
	cmd.ExtraFiles = []*os.File{readyW, drainW}
	var output bytes.Buffer
	cmd.Stdout, cmd.Stderr = &output, &output
	require.NoError(t, cmd.Start())
	require.NoError(t, readyW.Close())
	require.NoError(t, drainW.Close())
	joined := false
	defer func() {
		if !joined {
			cancel()
			_ = cmd.Wait()
		}
	}()
	address, err := bufio.NewReader(readyR).ReadString('\n')
	require.NoError(t, err)
	client, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(strings.TrimSpace(address), "http"), nil)
	require.NoError(t, err)
	defer client.Close()
	peer := <-peerCh
	defer peer.Close()
	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	state, err := bufio.NewReader(drainR).ReadString('\n')
	require.NoError(t, err)
	require.Equal(t, "draining\n", state)
	require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.create"}`)))
	require.NoError(t, peer.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, event, err := peer.ReadMessage()
	require.NoError(t, err)
	assert.Contains(t, string(event), "response.create")
	require.NoError(t, peer.WriteMessage(websocket.TextMessage, []byte(`{"type":"response.done","response":{"usage":{"total_tokens":20,"input_tokens":10,"output_tokens":10}}}`)))
	require.NoError(t, client.SetReadDeadline(time.Now().Add(5*time.Second)))
	_, event, err = client.ReadMessage()
	require.NoError(t, err)
	assert.Contains(t, string(event), "response.done")
	require.NoError(t, client.Close())
	err = cmd.Wait()
	joined = true
	require.NoError(t, err, output.String())
}
