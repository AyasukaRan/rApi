package deepseek_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relay"
	"github.com/QuantumNous/new-api/relay/channel/deepseek"
	"github.com/QuantumNous/new-api/relay/channel/openai"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/QuantumNous/new-api/setting/request_plugin_setting"
	"github.com/QuantumNous/new-api/setting/system_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeepSeekOutputBudgetRecovery(t *testing.T) {
	service.InitHttpClient()
	const excess = "This model's maximum context length is 1048576 tokens. However, you requested 1129858 tokens (873858 in the messages, 256000 in the completion). Please reduce the length of the messages or completion."
	const limit = "Invalid max_tokens value, the valid range of max_tokens is [1, 393216]"
	const providerID = "01234567-1234-4321-9876-123456abcdef"
	for _, tc := range []struct {
		name, message, budget, expected, mode string
		billed, passthrough                   bool
	}{
		{name: "remaining context", message: excess, budget: "256000", expected: "174718"},
		{name: "provider appends a request ID", message: excess + " (request_id: " + providerID + ")", budget: "256000", expected: "174718"},
		{name: "observe without retry", message: excess, budget: "256000", mode: "observe"},
		{name: "disabled without retry", message: excess, budget: "256000", mode: "off"},
		{name: "unrecognized advice is not ignored", message: excess + " (request_id: " + providerID + ") retry later", budget: "256000"},
		{name: "invalid diagnostic suffix", message: excess + " (request_id: " + providerID + " extra)", budget: "256000"},
		{name: "suffix cannot override paid response", message: excess + " (request_id: " + providerID + ")", billed: true, budget: "256000"},
		{name: "provider upper bound", message: limit, budget: "999999", expected: "393216"},
		{name: "input alone too long", message: strings.NewReplacer("1129858", "1457610", "873858", "1201610").Replace(excess), budget: "256000"},
		{name: "inconsistent request", message: excess, budget: "250000"},
		{name: "minimum output", message: excess, budget: `256000,"min_tokens":200000`},
		{name: "zero", message: limit, budget: "0"},
		{name: "already paid", message: excess, budget: "256000", billed: true},
		{name: "pass through", message: excess, budget: "256000", passthrough: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := `{"messages":[{"role":"user","content":"keep this exact prompt"}],"temperature":0,"opaque":9007199254740993,"max_tokens":` + tc.budget + "}"
			errorBody := fmt.Sprintf(`{"error":{"message":%q}}`, tc.message)
			if tc.billed {
				errorBody = `{"usage":{"prompt_tokens":1},` + errorBody[1:]
			}
			seen := make(chan string, 3)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				data, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, "Bearer synthetic-key", r.Header.Get("Authorization"))
				seen <- string(data)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, errorBody)
			}))
			defer upstream.Close()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Set(common.RequestIdKey, "test-gateway-id")
			if tc.mode != "" {
				policy, err := model.BuildRequestPolicy(map[string]string{"rectification.deepseek_reduce_output_limit": tc.mode})
				require.NoError(t, err)
				service.RequestPolicy(c).Rectification = policy.Rectification
			}
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			c.Request.Header.Set("Content-Type", "application/json")
			info := &relaycommon.RelayInfo{RelayMode: relayconstant.RelayModeChatCompletions, RelayFormat: types.RelayFormatOpenAI,
				ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelBaseUrl: upstream.URL, ApiKey: "synthetic-key"}}
			info.ChannelSetting.PassThroughBodyEnabled = tc.passthrough
			result, err := (&deepseek.Adaptor{}).DoRequest(c, info, strings.NewReader(body))
			require.NoError(t, err)
			response := result.(*http.Response)
			defer response.Body.Close()
			data, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			expectedError := strings.Replace(errorBody, providerID, "test-gateway-id", 1)
			events := service.RequestPolicy(c).Events()
			if tc.mode == "observe" {
				require.Len(t, events, 1)
				assert.Equal(t, "observe", events[0].Decision.Action)
				assert.Equal(t, "deepseek_reduce_output_limit", events[0].Rule)
			} else if tc.expected == "" {
				assert.Empty(t, events)
			}
			assert.JSONEq(t, expectedError, string(data))
			require.NotEmpty(t, seen)
			assert.Equal(t, body, <-seen)
			if tc.expected != "" {
				require.Len(t, seen, 1)
				assert.Equal(t, strings.Replace(body, tc.budget, tc.expected, 1), <-seen)
			}
			assert.Empty(t, seen)
		})
	}
}

func TestDeepSeekUnsupportedImageFallback(t *testing.T) {
	const imageError = `{"error":{"message":".messages[0].content[0]: You have uploaded an unsupported image. Please make sure your image is valid and in a supported image format.","type":"invalid_request_error"}}`
	const retryError = `{"error":{"message":"You have uploaded an unsupported image: retry also rejected","type":"invalid_request_error"}}`
	const pngBase64 = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j7n8AAAAASUVORK5CYII="
	image, err := base64.StdEncoding.DecodeString(pngBase64)
	require.NoError(t, err)
	service.InitHttpClient()
	for _, test := range []struct {
		name                                             string
		status                                           int
		rejection                                        string
		stream, inline, denied, missing, oversized, html bool
		secondFailure                                    bool
		outerRetry, redirect, chunked, providerBodyLimit bool
		downloadLimit, bodyLimit                         int
		wantRequests, wantDownloads                      int32
		mode                                             string
	}{
		{name: "JSON same key recovery", status: 400, rejection: imageError, wantRequests: 2, wantDownloads: 1},
		{name: "observation never fetches the URL", status: 400, rejection: imageError, wantRequests: 1, mode: "observe"},
		{name: "disabled never fetches the URL", status: 400, rejection: imageError, wantRequests: 1, mode: "off"},
		{name: "provider cannot download image", status: 400, rejection: `{"error":{"message":"Failed to download image from URL."}}`, wantRequests: 2, wantDownloads: 1},
		{name: "SSE same key recovery", status: 400, rejection: imageError, stream: true, wantRequests: 2, wantDownloads: 1},
		{name: "second rejection is final", status: 400, rejection: imageError, secondFailure: true, wantRequests: 2, wantDownloads: 1},
		{name: "outer retry cannot repeat fallback", status: 400, rejection: imageError, secondFailure: true, outerRetry: true, wantRequests: 3, wantDownloads: 1},
		{name: "success never downloads", status: 200, wantRequests: 1},
		{name: "unrelated parameter error", status: 400, rejection: `{"error":{"message":"unknown variant reasoning"}}`, wantRequests: 1},
		{name: "server failure not eligible", status: 500, rejection: imageError, wantRequests: 1},
		{name: "already inline", status: 400, rejection: imageError, inline: true, wantRequests: 1},
		{name: "private image blocked", status: 400, rejection: imageError, denied: true, wantRequests: 1},
		{name: "missing image preserves rejection", status: 400, rejection: imageError, missing: true, wantRequests: 1, wantDownloads: 1},
		{name: "oversized image preserves rejection", status: 400, rejection: imageError, oversized: true, wantRequests: 1, wantDownloads: 1},
		{name: "HTML is not an image", status: 400, rejection: imageError, html: true, wantRequests: 1, wantDownloads: 1},
		{name: "redirect target blocked", status: 400, rejection: imageError, redirect: true, wantRequests: 1, wantDownloads: 1},
		{name: "chunked download exceeds configured limit", status: 400, rejection: imageError, chunked: true, downloadLimit: 1, wantRequests: 1, wantDownloads: 1},
		{name: "Base64 expansion exceeds body limit", status: 400, rejection: imageError, bodyLimit: 1, wantRequests: 1, wantDownloads: 1},
		{name: "Base64 expansion exceeds provider limit", status: 400, rejection: imageError, providerBodyLimit: true, wantRequests: 1, wantDownloads: 1},
		{name: "large error is preserved", status: 400, rejection: `{"error":{"message":"You have uploaded an unsupported image ` + strings.Repeat("x", 17<<10) + `"}}`, wantRequests: 1},
	} {
		t.Run(test.name, func(t *testing.T) {
			var downloads, requests atomic.Int32
			previousDownloadLimit, previousBodyLimit := constant.MaxFileDownloadMB, constant.MaxRequestBodyMB
			constant.MaxFileDownloadMB, constant.MaxRequestBodyMB = test.downloadLimit, test.bodyLimit
			t.Cleanup(func() {
				constant.MaxFileDownloadMB, constant.MaxRequestBodyMB = previousDownloadLimit, previousBodyLimit
			})
			imageServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				downloads.Add(1)
				assert.Empty(t, r.Header.Get("Authorization"), "never forward the provider key to the image host")
				assert.Empty(t, r.Header.Get("Cookie"))
				switch {
				case test.redirect:
					http.Redirect(w, r, "http://localhost/private", http.StatusFound)
				case test.chunked:
					w.(http.Flusher).Flush()
					_, _ = w.Write(bytes.Repeat([]byte{0}, (1<<20)+1))
				case test.bodyLimit > 0:
					_, _ = w.Write(image)
					_, _ = w.Write(bytes.Repeat([]byte{0}, 600000))
				case test.providerBodyLimit:
					_, _ = w.Write(image)
					_, _ = w.Write(bytes.Repeat([]byte{0}, 20<<20))
				case test.missing:
					w.WriteHeader(404)
				case test.oversized:
					w.Header().Set("Content-Length", "33554433")
				case test.html:
					_, _ = io.WriteString(w, "<html>Access denied</html>")
				default:
					// Trust the bytes rather than a misconfigured image-host MIME.
					w.Header().Set("Content-Type", "application/octet-stream")
					_, _ = w.Write(image)
				}
			}))
			defer imageServer.Close()
			fetch := system_setting.GetFetchSetting()
			previous := *fetch
			*fetch = system_setting.FetchSetting{EnableSSRFProtection: true, AllowPrivateIp: !test.denied, AllowedPorts: []string{"1-65535"}}
			if test.redirect {
				fetch.DomainList = []string{"localhost"}
			}
			t.Cleanup(func() { *fetch = previous })
			imageURL := imageServer.URL + "/image.png"
			inline := "data:image/png;base64," + pngBase64
			if test.inline {
				imageURL = inline
			}
			payload := fmt.Sprintf(`{"model":"deepseek-flash","stream":%t,"temperature":0,"max_tokens":32,"metadata":{"large":9007199254740993,"enabled":false},"tools":[{"type":"function","function":{"name":"example","parameters":{"type":"object"}}}],"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":%q,"detail":"original"}},{"type":"image_url","image_url":{"url":%q}},{"type":"image_url","image_url":{"url":%q}},{"type":"text","text":"OK only"}]}]}`, test.stream, imageURL, imageURL, inline)
			received := make(chan []byte, 3)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				attempt := requests.Add(1)
				assert.Equal(t, "Bearer synthetic-key", r.Header.Get("Authorization"))
				body, readErr := io.ReadAll(r.Body)
				assert.NoError(t, readErr)
				received <- body
				w.Header().Set("Content-Type", "application/json")
				if (attempt == 1 && test.status != 200) || test.secondFailure {
					w.WriteHeader(test.status)
					if attempt > 1 {
						_, _ = io.WriteString(w, retryError)
					} else {
						_, _ = io.WriteString(w, test.rejection)
					}
					return
				}
				if test.stream {
					w.Header().Set("Content-Type", "text/event-stream")
					_, _ = io.WriteString(w, "data: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"OK\"},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":1,\"total_tokens\":13}}\n\ndata: [DONE]\n\n")
				} else {
					_, _ = io.WriteString(w, `{"choices":[{"message":{"content":"OK"},"finish_reason":"stop"}],"usage":{"prompt_tokens":12,"completion_tokens":1,"total_tokens":13}}`)
				}
			}))
			defer upstream.Close()
			writer := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(writer)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			c.Request.Header.Set("Content-Type", "application/json")
			info := &relaycommon.RelayInfo{RelayMode: relayconstant.RelayModeChatCompletions, RelayFormat: types.RelayFormatOpenAI, IsStream: test.stream, DisablePing: true, ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelBaseUrl: upstream.URL, ApiKey: "synthetic-key"}}
			if test.mode != "" {
				policy, err := model.BuildRequestPolicy(map[string]string{"rectification.deepseek_inline_image": test.mode})
				require.NoError(t, err)
				service.RequestPolicy(c).Rectification = policy.Rectification
			}
			storage, err := common.CreateBodyStorage([]byte(payload))
			require.NoError(t, err)
			defer storage.Close()
			result, err := (&deepseek.Adaptor{}).DoRequest(c, info, common.NewReplayableBodyReader(storage))
			require.NoError(t, err)
			response, ok := result.(*http.Response)
			require.True(t, ok)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			if test.outerRetry {
				require.NoError(t, response.Body.Close())
				result, err = (&deepseek.Adaptor{}).DoRequest(c, info, common.NewReplayableBodyReader(storage))
				require.NoError(t, err)
				response = result.(*http.Response)
				defer response.Body.Close()
				body, err = io.ReadAll(response.Body)
				require.NoError(t, err)
			}
			assert.Equal(t, test.wantRequests, requests.Load())
			assert.Equal(t, test.wantDownloads, downloads.Load())
			if test.mode == "observe" {
				events := service.RequestPolicy(c).Events()
				require.Len(t, events, 1)
				assert.Equal(t, "observe", events[0].Decision.Action)
				assert.Equal(t, "deepseek_inline_image", events[0].Rule)
			} else if test.mode == "off" {
				assert.Empty(t, service.RequestPolicy(c).Events())
			}
			assert.Equal(t, payload, string(<-received), "first request is unchanged")
			assert.Empty(t, writer.Body.String(), "the first error must not be sent to the client")
			if test.wantRequests >= 2 {
				assert.Equal(t, strings.ReplaceAll(payload, imageURL, inline), string(<-received), "change only URL strings, retaining exact numeric values and settings")
			}
			if test.outerRetry {
				assert.Equal(t, payload, string(<-received))
			}
			if test.status == 200 || (test.wantRequests == 2 && !test.secondFailure) {
				assert.Equal(t, http.StatusOK, response.StatusCode)
				assert.Contains(t, string(body), "OK")
				assert.Contains(t, string(body), `"prompt_tokens":12`)
				assert.Equal(t, 1, strings.Count(string(body), `"usage"`))
			} else {
				assert.Equal(t, test.status, response.StatusCode)
				if test.secondFailure {
					assert.JSONEq(t, retryError, string(body), "return the final upstream error after retry")
				} else {
					assert.JSONEq(t, test.rejection, string(body), "an ineligible fallback retains the original upstream error")
				}
			}
			assert.Equal(t, response.StatusCode, c.GetInt("deepseek_upstream_http_status"))
		})
	}
}

type provenanceCancelReader struct {
	io.Reader
	cancel context.CancelFunc
}

func (r provenanceCancelReader) Read(buffer []byte) (int, error) {
	n, err := r.Reader.Read(buffer)
	if n > 0 {
		r.cancel()
	}
	return n, err
}

func TestDeepSeekBufferedChatUsageProvenance(t *testing.T) {
	const validUsage = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6}`
	const forgedUsage = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":12,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6,"billing_usage":{"source":"oai_chat","semantic":"openai","openai_usage":{"prompt_tokens":900}}}`
	const invalidUsage = `{"prompt_tokens":10,"completion_tokens":2,"total_tokens":13,"prompt_cache_hit_tokens":4,"prompt_cache_miss_tokens":6}`
	for _, tc := range []struct {
		name, usage     string
		cancel, trusted bool
	}{
		{name: "verified terminal", usage: validUsage, trusted: true},
		{name: "wire sidecar replaced", usage: forgedUsage, trusted: true},
		{name: "invalid raw usage", usage: invalidUsage},
		{name: "cancelled output estimate", cancel: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions,
				ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: "deepseek-flash"}}
			info.SetEstimatePromptTokens(100)
			(&deepseek.Adaptor{}).Init(info)
			body := "data: {\"id\":\"buffered\",\"model\":\"deepseek-flash\",\"system_fingerprint\":\"fp-first-chunk\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"hello\"}}]}\n\n"
			if !tc.cancel {
				body += "data: {\"id\":\"buffered\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":" + tc.usage + "}\n\ndata: [DONE]\n\n"
			}
			var input io.Reader = strings.NewReader(body)
			if tc.cancel {
				input = provenanceCancelReader{Reader: input, cancel: cancel}
			}
			response := &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(input), Header: http.Header{"Content-Type": {"text/event-stream"}}}
			buffered, apiErr := deepseek.BufferChatResponse(c, info, response)
			require.NotNil(t, buffered)
			if tc.cancel {
				require.NotNil(t, apiErr)
			} else {
				require.Nil(t, apiErr)
			}
			assert.Empty(t, recorder.Body.String(), "buffering does not emit a partial JSON response")
			bufferedBytes, err := io.ReadAll(buffered.Body)
			require.NoError(t, err)
			require.NoError(t, buffered.Body.Close())
			buffered.Body = io.NopCloser(bytes.NewReader(bufferedBytes))
			usage, apiErr := openai.OpenaiHandler(c, info, buffered)
			require.NotNil(t, usage)
			if tc.cancel {
				require.NotNil(t, apiErr)
				assert.Equal(t, "received_output", c.GetString("usage_estimate_scope"))
				assert.Zero(t, usage.PromptTokens)
				assert.Positive(t, usage.CompletionTokens)
				assert.Nil(t, usage.BillingUsage)
				return
			}
			require.Nil(t, apiErr)
			assert.Equal(t, bufferedBytes, recorder.Body.Bytes(), "the accounting snapshot must not change the aggregated client JSON")
			assert.Equal(t, "fp-first-chunk", ojson.GetBytes(recorder.Body.Bytes(), "system_fingerprint").String())
			if !tc.trusted {
				assert.Nil(t, usage.BillingUsage)
				return
			}
			require.NotNil(t, usage.BillingUsage)
			assert.True(t, usage.BillingUsage.IsLocallyConstructed())
			canonical, ok := usage.BillingUsage.CanonicalUsage()
			require.True(t, ok)
			assert.Equal(t, 10, canonical.PromptTokens)
			assert.Equal(t, 2, canonical.CompletionTokens)
			assert.Equal(t, 4, canonical.PromptTokensDetails.CachedTokens)
		})
	}
}

func TestDeepSeekImageFallbackStopsOnClientCancellation(t *testing.T) {
	service.InitHttpClient()
	for _, stage := range []string{"error body", "image headers", "image body", "retry"} {
		t.Run(stage, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			entered := make(chan struct{})
			var requests atomic.Int32
			imageServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if stage == "image headers" || stage == "image body" {
					if stage == "image body" {
						_, _ = io.WriteString(w, "GIF89a")
						w.(http.Flusher).Flush()
					}
					close(entered)
					<-r.Context().Done()
					return
				}
				_, _ = w.Write([]byte("GIF89a"))
			}))
			defer imageServer.Close()
			fetch := system_setting.GetFetchSetting()
			previous := *fetch
			*fetch = system_setting.FetchSetting{EnableSSRFProtection: true, AllowPrivateIp: true, AllowedPorts: []string{"1-65535"}}
			t.Cleanup(func() { *fetch = previous })
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if requests.Add(1) == 1 {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(400)
					if stage == "error body" {
						_, _ = io.WriteString(w, `{"error":`)
						w.(http.Flusher).Flush()
						close(entered)
						<-r.Context().Done()
						return
					}
					_, _ = io.WriteString(w, `{"error":{"message":"You have uploaded an unsupported image"}}`)
					return
				}
				close(entered)
				<-r.Context().Done()
			}))
			defer upstream.Close()
			payload := fmt.Sprintf(`{"model":"deepseek-flash","stream":true,"messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":%q}}]}]}`, imageServer.URL)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil).WithContext(ctx)
			c.Request.Header.Set("Content-Type", "application/json")
			info := &relaycommon.RelayInfo{RelayMode: relayconstant.RelayModeChatCompletions, RelayFormat: types.RelayFormatOpenAI, IsStream: true, DisablePing: true, ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelBaseUrl: upstream.URL, ApiKey: "synthetic-key"}}
			finished := make(chan error, 1)
			go func() {
				_, err := (&deepseek.Adaptor{}).DoRequest(c, info, bytes.NewReader([]byte(payload)))
				finished <- err
			}()
			select {
			case <-entered:
				cancel()
			case <-ctx.Done():
				t.Fatal("fallback did not reach the controlled cancellation point")
			}
			select {
			case err := <-finished:
				assert.ErrorIs(t, err, context.Canceled)
			case <-time.After(5 * time.Second):
				t.Fatal("client cancellation did not stop fallback")
			}
			if stage == "retry" {
				assert.Equal(t, int32(2), requests.Load())
			} else {
				assert.Equal(t, int32(1), requests.Load())
			}
		})
	}
}

func TestDeepSeekClaudeNativeRequestAndHeaders(t *testing.T) {
	const fields = `,"thinking":{"type":"adaptive","budget_tokens":0},"output_config":{"effort":"low"},"temperature":0,"top_p":0,"metadata":{"user_id":"synthetic-user"},"title":{"enabled":false},"safety_check":{"level":"high"},"tools":[{"name":"lookup","input_schema":{"type":"object"}},{"type":"deepseek_read_url","name":"deepseek_read_url"}],"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"prior reasoning","signature":"opaque-thinking"},{"type":"tool_use","id":"call_1","name":"lookup","input":{}},{"type":"web_fetch_tool_result","tool_use_id":"opaque-read-link","content":{"type":"web_fetch_result","url":"https://example.com","content":{"type":"document","source":{"type":"text","data":""}}},"kind":"read_link","signature":"opaque+/page=="}]},{"role":"user","content":[{"type":"tool_result","tool_use_id":"call_1","content":[{"type":"image","source":{"type":"file","file_id":"file-ds-synthetic"}}]},{"type":"text","text":"Continue"}]}]`
	for _, test := range []struct {
		name, model, maxTokens string
	}{
		{"omitted", "deepseek-flash", ""},
		{"explicit zero", "deepseek-flash", `,"max_tokens":0`},
		{"explicit value", "deepseek-flash", `,"max_tokens":64`},
		{"modifier keeps omission", "deepseek-flash-max", ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := `{"model":"` + test.model + `"` + test.maxTokens + fields + `}`
			var request dto.ClaudeRequest
			require.NoError(t, common.UnmarshalJsonStr(body, &request))
			info := &relaycommon.RelayInfo{OriginModelName: test.model, ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: test.model}}
			converted, err := (&deepseek.Adaptor{}).ConvertClaudeRequest(nil, info, &request)
			require.NoError(t, err)
			wire, err := common.Marshal(converted)
			require.NoError(t, err)
			assert.Equal(t, ojson.Get(body, "max_tokens").Raw, ojson.GetBytes(wire, "max_tokens").Raw)
			for _, path := range []string{"messages", "tools", "metadata", "title", "safety_check", "temperature", "top_p"} {
				assert.JSONEq(t, ojson.Get(body, path).Raw, ojson.GetBytes(wire, path).Raw, path)
			}
			if test.model == "deepseek-flash-max" {
				assert.Equal(t, "deepseek-flash", ojson.GetBytes(wire, "model").String())
				assert.JSONEq(t, `{"type":"enabled"}`, ojson.GetBytes(wire, "thinking").Raw)
				assert.JSONEq(t, `{"effort":"max"}`, ojson.GetBytes(wire, "output_config").Raw)
				assert.Equal(t, "max", info.ReasoningEffort)
			} else {
				assert.JSONEq(t, ojson.Get(body, "thinking").Raw, ojson.GetBytes(wire, "thinking").Raw)
				assert.JSONEq(t, ojson.Get(body, "output_config").Raw, ojson.GetBytes(wire, "output_config").Raw)
				assert.Equal(t, "low", info.ReasoningEffort)
			}
		})
	}
	for _, format := range []types.RelayFormat{types.RelayFormatClaude, types.RelayFormatOpenAI} {
		t.Run(string(format)+" headers", func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Request.Header.Add("anthropic-beta", "files-api-2025-04-14")
			c.Request.Header.Add("anthropic-beta", "synthetic-beta")
			c.Request.Header.Set("Authorization", "Bearer client-token")
			c.Request.Header.Set("x-api-key", "client-token")
			c.Request.Header.Set("Cookie", "session=client-session")
			info := &relaycommon.RelayInfo{RelayFormat: format, ChannelMeta: &relaycommon.ChannelMeta{ApiKey: "synthetic-upstream-key"}}
			header := http.Header{}
			require.NoError(t, (&deepseek.Adaptor{}).SetupRequestHeader(c, &header, info))
			if format == types.RelayFormatClaude {
				assert.Equal(t, "files-api-2025-04-14,synthetic-beta", header.Get("anthropic-beta"))
			} else {
				assert.Empty(t, header.Get("anthropic-beta"))
			}
			assert.Equal(t, "Bearer synthetic-upstream-key", header.Get("Authorization"))
			assert.Empty(t, header.Get("x-api-key"))
			assert.Empty(t, header.Get("Cookie"))
		})
	}
}

func TestDeepSeekClaudeUntypedErrors(t *testing.T) {
	previousTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = previousTimeout })
	for _, stream := range []bool{false, true} {
		for _, test := range []struct {
			name, usage string
			billable    bool
		}{
			{"without usage", "", false},
			{"empty usage", `,"usage":{}`, false},
			{"measured usage", `,"usage":{"input_tokens":12,"output_tokens":3,"server_tool_use":{"tool_search":2}}`, true},
		} {
			t.Run(fmt.Sprintf("stream=%t/%s", stream, test.name), func(t *testing.T) {
				writer := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(writer)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
				info := &relaycommon.RelayInfo{
					RelayFormat: types.RelayFormatClaude, OriginModelName: "deepseek-flash", IsStream: stream, DisablePing: true,
					ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: "deepseek-flash"},
				}
				info.SetEstimatePromptTokens(1200)
				adaptor := &deepseek.Adaptor{}
				adaptor.Init(info)
				body := `{"error":{"message":"synthetic upstream timeout"}` + test.usage + `}`
				contentType := "application/json"
				if stream {
					contentType = "text/event-stream"
					body = "data: " + body + "\n\n"
				}
				response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body))}
				result, apiErr := adaptor.DoResponse(c, response, info)
				require.NotNil(t, apiErr)
				assert.Equal(t, "api_error", apiErr.ToClaudeError().Type)
				assert.Contains(t, apiErr.Error(), "synthetic upstream timeout")
				assert.Empty(t, writer.Body.String(), "the controller must emit the sanitized error")
				usage, _ := result.(*dto.Usage)
				if !test.billable {
					assert.Nil(t, usage, "an upstream error must not fabricate a 1,200-token bill")
					return
				}
				require.NotNil(t, usage)
				assert.Equal(t, 12, usage.PromptTokens)
				assert.Equal(t, 3, usage.CompletionTokens)
				require.NotNil(t, info.ResponsesUsageInfo)
				require.Contains(t, info.ResponsesUsageInfo.BuiltInTools, deepseek.SearchToolPriceKey)
				assert.Equal(t, 2, info.ResponsesUsageInfo.BuiltInTools[deepseek.SearchToolPriceKey].CallCount)
			})
		}
	}
}

func TestDeepSeekApplicationRequestsPreserveContinuation(t *testing.T) {
	const call = `{"type":"web_search_call","id":"opaque_tool_id","status":"completed","kind":"read_link","action":{"type":"open_page","url":"https://example.com"},"page":{"title":null},"signature":"opaque+/signature=="}`
	const serverCalls = `[{"index":0,"reasoning_content":"","calls":[{"id":"opaque_tool_id","type":"deepseek_read_url","kind":"read_link","signature":"opaque+/signature=="}]}]`
	for _, protocol := range []string{"chat", "responses", "claude"} {
		t.Run(protocol, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: "deepseek-flash"}}
			adaptor := &deepseek.Adaptor{}
			var converted any
			var err error
			var replayPath, replay string
			switch protocol {
			case "chat":
				replayPath, replay = "messages.0.server_tool_calls", serverCalls
				var request dto.GeneralOpenAIRequest
				require.NoError(t, common.UnmarshalJsonStr(`{"model":"deepseek-flash","title":{"enabled":false},"safety_check":{"level":"high"},"tools":[{"type":"deepseek_read_url"}],"messages":[{"role":"assistant","content":"Read it","server_tool_calls":`+serverCalls+`},{"role":"user","content":"Summarize it"}]}`, &request))
				converted, err = adaptor.ConvertOpenAIRequest(c, info, &request)
			case "responses":
				replayPath, replay = "input.0", call
				var request dto.OpenAIResponsesRequest
				require.NoError(t, common.UnmarshalJsonStr(`{"model":"deepseek-flash","title":{"enabled":false},"safety_check":{"level":"high"},"tools":[{"type":"deepseek_read_url"}],"input":[`+call+`,{"role":"user","content":"Summarize it"}]}`, &request))
				converted, err = adaptor.ConvertOpenAIResponsesRequest(c, info, request)
			case "claude":
				replayPath = "messages.0.content.0"
				replay = `{"type":"web_fetch_tool_result","tool_use_id":"opaque_tool_id","content":{"type":"web_fetch_result","url":"https://example.com","content":{"type":"document","source":{"type":"text","data":""}}},"kind":"read_link","signature":"opaque+/signature=="}`
				var request dto.ClaudeRequest
				require.NoError(t, common.UnmarshalJsonStr(`{"model":"deepseek-flash","title":{"enabled":false},"safety_check":{"level":"high"},"tools":[{"type":"deepseek_read_url","name":"deepseek_read_url"}],"messages":[{"role":"assistant","content":[`+replay+`]},{"role":"user","content":"Summarize it"}]}`, &request))
				converted, err = adaptor.ConvertClaudeRequest(c, info, &request)
			}
			require.NoError(t, err)
			wire, err := common.Marshal(converted)
			require.NoError(t, err)
			assert.JSONEq(t, `{"enabled":false}`, ojson.GetBytes(wire, "title").Raw)
			assert.JSONEq(t, `{"level":"high"}`, ojson.GetBytes(wire, "safety_check").Raw)
			assert.JSONEq(t, replay, ojson.GetBytes(wire, replayPath).Raw)
			assert.False(t, ojson.GetBytes(wire, "tools.0.function").Exists())
		})
	}
}

func TestDeepSeekApplicationToolsCompatibility(t *testing.T) {
	const standard = `[{"type":"web_search","external_web_access":true},{"type":"function","name":"shell","parameters":{"type":"object","properties":{}}}]`
	const mapped = `[{"type":"deepseek_web_search"},{"type":"function","name":"shell","parameters":{"type":"object","properties":{}}}]`
	for _, test := range []struct{ name, model, tools, want string }{
		{"flash standard with function", "deepseek-flash", standard, mapped},
		{"pro unchanged", "deepseek-v4-pro", standard, standard},
		{"custom unchanged", "deepseek-flash", `[{"type":"web_search"},{"type":"custom","name":"apply_patch"}]`, ""},
		{"namespace unchanged", "deepseek-flash", `[{"type":"web_search"},{"type":"namespace","name":"functions","tools":[]}]`, ""},
		{"tool search unchanged", "deepseek-flash", `[{"type":"web_search"},{"type":"tool_search"}]`, ""},
		{"domain restriction retained", "deepseek-flash", `[{"type":"web_search","filters":{"allowed_domains":["example.com"]}}]`, ""},
		{"location retained", "deepseek-flash", `[{"type":"web_search","user_location":{"country":"CN"}}]`, ""},
		{"offline restriction retained", "deepseek-flash", `[{"type":"web_search","external_web_access":false}]`, ""},
		{"native declaration wins", "deepseek-flash", `[{"type":"web_search"},{"type":"deepseek_web_search"},{"type":"deepseek_read_url"}]`, `[{"type":"deepseek_web_search"},{"type":"deepseek_read_url"}]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := dto.OpenAIResponsesRequest{Model: test.model, Tools: json.RawMessage(test.tools)}
			converted, err := (&deepseek.Adaptor{}).ConvertOpenAIResponsesRequest(nil, nil, request)
			require.NoError(t, err)
			wire, err := common.Marshal(converted)
			require.NoError(t, err)
			want := test.want
			if want == "" {
				want = test.tools
			}
			assert.JSONEq(t, want, ojson.GetBytes(wire, "tools").Raw)
		})
	}

	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: "deepseek-flash"}}
	var claudeRequest dto.ClaudeRequest
	require.NoError(t, common.UnmarshalJsonStr(`{"model":"deepseek-flash","tools":[{"type":"web_search_20250305","name":"web_search"},{"type":"web_fetch_20250910","name":"web_fetch"},{"name":"shell","input_schema":{"type":"object"}}]}`, &claudeRequest))
	converted, err := (&deepseek.Adaptor{}).ConvertClaudeRequest(c, info, &claudeRequest)
	require.NoError(t, err)
	wire, err := common.Marshal(converted)
	require.NoError(t, err)
	assert.JSONEq(t, `[{"type":"deepseek_web_search","name":"deepseek_web_search"},{"type":"deepseek_read_url","name":"deepseek_read_url"},{"name":"shell","input_schema":{"type":"object"}}]`, ojson.GetBytes(wire, "tools").Raw)

	chatRequest := &dto.GeneralOpenAIRequest{Model: "deepseek-flash", WebSearchOptions: &dto.WebSearchOptions{}, Tools: []dto.ToolCallRequest{{Type: "function", Function: dto.FunctionRequest{Name: "shell"}}}}
	converted, err = (&deepseek.Adaptor{}).ConvertOpenAIRequest(c, info, chatRequest)
	require.NoError(t, err)
	wire, err = common.Marshal(converted)
	require.NoError(t, err)
	assert.False(t, ojson.GetBytes(wire, "web_search_options").Exists())
	assert.Equal(t, "shell", ojson.GetBytes(wire, "tools.0.function.name").String())
	assert.JSONEq(t, `{"type":"deepseek_web_search"}`, ojson.GetBytes(wire, "tools.1").Raw)
}

func TestDeepSeekApplicationResponseMetadataRoundTrip(t *testing.T) {
	for _, test := range []struct {
		name, body string
		response   any
		paths      []string
	}{
		{"chat", `{"choices":[{"message":{"role":"assistant","content":"answer","server_tool_calls":[{"calls":[{"id":"opaque","signature":"sig==","kind":"read_link"}]}],"title":"Example","annotations":[{"type":"url_citation","url_citation":{"url":"https://example.com"}}]}}],"usage":{"server_tool_use":{"tool_search":0,"tool_image_search":2}}}`, &dto.OpenAITextResponse{}, []string{"choices.0.message.server_tool_calls", "choices.0.message.title", "choices.0.message.annotations", "usage.server_tool_use"}},
		{"chat stream", `{"choices":[{"delta":{"server_tool_calls":[{"calls":[{"signature":"sig=="}]}],"title":"Example"},"server_tool_event":{"type":"call_completed","step":0,"call":{"id":"opaque","kind":"read_link","page":{"title":null}}}}]}`, &dto.ChatCompletionsStreamResponse{}, []string{"choices.0.delta.server_tool_calls", "choices.0.delta.title", "choices.0.server_tool_event"}},
		{"chat error", `{"choices":[],"error":{"type":"api_error","message":"interrupted"},"usage":{"server_tool_use":{"tool_fetch":2}}}`, &dto.ChatCompletionsStreamResponse{}, []string{"error", "usage.server_tool_use"}},
		{"responses", `{"title":"Example","output":[{"type":"web_search_call","id":"opaque","kind":"read_link","page":{"title":null},"signature":"sig==","error":{"code":"unavailable"}}]}`, &dto.OpenAIResponsesResponse{}, []string{"title", "output.0.id", "output.0.kind", "output.0.page", "output.0.signature", "output.0.error"}},
		{"claude", `{"type":"message","title":"Example","content":[{"type":"web_fetch_tool_result","kind":"read_link","signature":"sig==","content":{"type":"web_fetch_result","published_at":null}}]}`, &dto.ClaudeResponse{}, []string{"title", "content.0.kind", "content.0.signature", "content.0.content"}},
		{"claude stream", `{"type":"message_delta","delta":{"title":"Example","stop_reason":"end_turn"}}`, &dto.ClaudeResponse{}, []string{"delta.title", "delta.stop_reason"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, common.UnmarshalJsonStr(test.body, test.response))
			wire, err := common.Marshal(test.response)
			require.NoError(t, err)
			for _, path := range test.paths {
				assert.JSONEq(t, ojson.Get(test.body, path).Raw, ojson.GetBytes(wire, path).Raw, path)
			}
		})
	}

	usage := &dto.Usage{ServerToolUse: json.RawMessage(`{"tool_search":0,"tool_fetch":2}`)}
	merged := dto.MergeUsageNonZero(nil, usage)
	cloned := dto.CloneBillingUsage(&dto.BillingUsage{OpenAIUsage: usage})
	usage.ServerToolUse[0] = ' '
	assert.JSONEq(t, `{"tool_search":0,"tool_fetch":2}`, string(merged.ServerToolUse))
	assert.JSONEq(t, `{"tool_search":0,"tool_fetch":2}`, string(cloned.OpenAIUsage.ServerToolUse))
}

func TestConvertOpenAIRequestCompletesDeepSeekThinkingToolHistory(t *testing.T) {
	for _, test := range []struct {
		name         string
		model        string
		upstream     string
		thinking     string
		effort       string
		historyCalls string
		tools        bool
		wantFilled   bool
	}{
		{name: "reported explicit thinking with prior calls", model: "deepseek-v4-pro", thinking: `{"type":"enabled"}`, historyCalls: `[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]`, wantFilled: true},
		{name: "tool definitions also require non-tool assistant history", model: "deepseek-v4-pro", thinking: `{"type":"enabled"}`, tools: true, wantFilled: true},
		{name: "v4 defaults to thinking", model: "deepseek-v4-flash", tools: true, wantFilled: true},
		{name: "current flash defaults to thinking", model: "deepseek-flash", tools: true, wantFilled: true},
		{name: "reasoner defaults to thinking", model: "deepseek-reasoner", tools: true, wantFilled: true},
		{name: "null thinking retains provider default", model: "deepseek-v4-pro", thinking: `null`, tools: true, wantFilled: true},
		{name: "empty thinking retains provider default", model: "deepseek-v4-pro", thinking: `{}`, tools: true, wantFilled: true},
		{name: "none effort does not repair history", model: "deepseek-v4-pro", effort: "none", tools: true},
		{name: "mapped upstream selects default mode", model: "application-model", upstream: "deepseek-v4-pro", tools: true, wantFilled: true},
		{name: "explicit thinking supports provider alias", model: "provider-alias", thinking: `{"type":"enabled"}`, tools: true, wantFilled: true},
		{name: "disabled overrides v4 default", model: "deepseek-v4-pro", thinking: `{"type":"disabled"}`, tools: true},
		{name: "none model suffix disables thinking", model: "deepseek-v4-pro-none", tools: true},
		{name: "max model suffix enables thinking", model: "deepseek-v4-pro-max", tools: true, wantFilled: true},
		{name: "legacy nonthinking model", model: "deepseek-chat", tools: true},
		{name: "unknown alias does not prove thinking", model: "provider-alias", tools: true},
		{name: "plain thinking chat stays untouched", model: "deepseek-v4-pro"},
		{name: "empty history calls are not tools", model: "deepseek-v4-pro", historyCalls: `[]`},
		{name: "null history calls are not tools", model: "deepseek-v4-pro", historyCalls: `null`},
		{name: "invalid history call object is not repaired", model: "deepseek-v4-pro", historyCalls: `{}`},
		{name: "unknown thinking mode is not guessed", model: "deepseek-v4-pro", thinking: `{"type":"custom"}`, tools: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			request := &dto.GeneralOpenAIRequest{
				Model:           test.model,
				THINKING:        json.RawMessage(test.thinking),
				ReasoningEffort: test.effort,
				Messages: []dto.Message{
					{Role: "system", Content: "System instructions"},
					{Role: "user", Content: "Look this up"},
					{Role: "assistant", Content: "Previous answer without tools"},
					{Role: "assistant", Content: nil, ToolCalls: json.RawMessage(test.historyCalls)},
					{Role: "assistant", Content: "Real reasoning", ReasoningContent: common.GetPointer("keep exact reasoning\n思考")},
					{Role: "assistant", Content: "Explicit empty", ReasoningContent: common.GetPointer(""), Reasoning: common.GetPointer("canonical empty wins")},
					{Role: "assistant", Content: "Reasoning alias", Reasoning: common.GetPointer("keep original alias")},
					{Role: "tool", Content: "Tool result", ToolCallId: "call_1"},
				},
			}
			if test.tools {
				request.Tools = []dto.ToolCallRequest{{Type: "function", Function: dto.FunctionRequest{Name: "lookup"}}}
			}
			upstream := test.upstream
			if upstream == "" {
				upstream = test.model
			}
			info := &relaycommon.RelayInfo{OriginModelName: test.model, ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: upstream}}
			before, err := common.DeepCopy(request)
			require.NoError(t, err)
			converted, err := (&deepseek.Adaptor{}).ConvertOpenAIRequest(nil, info, request)
			require.NoError(t, err)
			actual, ok := converted.(*dto.GeneralOpenAIRequest)
			require.True(t, ok)
			want := before.Messages
			if test.wantFilled {
				want[2].ReasoningContent = common.GetPointer("")
				want[3].ReasoningContent = common.GetPointer("")
				want[6].ReasoningContent = common.GetPointer("keep original alias")
			}
			assert.Equal(t, want, actual.Messages, "all existing fields and non-assistant messages stay intact")
			encoded, err := common.Marshal(actual)
			require.NoError(t, err)
			var decoded struct {
				Messages []map[string]json.RawMessage `json:"messages"`
			}
			require.NoError(t, common.Unmarshal(encoded, &decoded))
			if test.wantFilled {
				assert.Equal(t, json.RawMessage(`""`), decoded.Messages[2]["reasoning_content"], "empty reasoning must be present on the wire")
			} else {
				assert.NotContains(t, decoded.Messages[2], "reasoning_content")
			}
		})
	}
}

func TestDeepSeekThinkingHistoryKeepsPassthroughAndOtherProvidersUntouched(t *testing.T) {
	service.InitHttpClient()
	settings := model_setting.GetGlobalSettings()
	original := *settings
	t.Cleanup(func() { *settings = original })
	settings.ChatCompletionsToResponsesPolicy = model_setting.ChatCompletionsToResponsesPolicy{}
	for _, test := range []struct {
		name        string
		channelType int
		globalPass  bool
		channelPass bool
		wantFilled  bool
		override    bool
	}{
		{name: "DeepSeek converted body", channelType: constant.ChannelTypeDeepSeek, wantFilled: true},
		{name: "DeepSeek explicit override wins", channelType: constant.ChannelTypeDeepSeek, wantFilled: true, override: true},
		{name: "global raw passthrough", channelType: constant.ChannelTypeDeepSeek, globalPass: true},
		{name: "channel raw passthrough", channelType: constant.ChannelTypeDeepSeek, channelPass: true},
		{name: "OpenAI provider", channelType: constant.ChannelTypeOpenAI},
		{name: "iFlytek provider", channelType: constant.ChannelTypeIFlytekMaaS},
	} {
		t.Run(test.name, func(t *testing.T) {
			const originalSchema = `{"type":"object","properties":{"z":{"type":"string"},"a":{"type":"number"}}}`
			const stableSchema = `{"properties":{"a":{"type":"number"},"z":{"type":"string"}},"type":"object"}`
			payload := `{"model":"application-model","thinking":{"type":"enabled"},"reasoning_effort":"max","tools":[{"type":"function","function":{"name":"lookup","parameters":` + originalSchema + `}}],"messages":[{"role":"assistant","content":"Previous answer"},{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"lookup","arguments":"{}"}}]},{"role":"tool","content":"Result","tool_call_id":"call_1"}]}`
			received := make(chan []byte, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				received <- body
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"message":"fixture stops before accounting","type":"invalid_request_error"}}`)
			}))
			defer server.Close()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyChannelType, test.channelType)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, server.URL)
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "application-model")
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{PassThroughBodyEnabled: test.channelPass, DeepSeekStableToolSchemaGroups: []string{"official"}})
			if test.override {
				common.SetContextKey(c, constant.ContextKeyChannelParamOverride, map[string]any{"tools": common.RawMessage(`[{"type":"function","function":{"name":"lookup","parameters":` + originalSchema + `}}]`)})
			}
			common.SetContextKey(c, constant.ContextKeyChannelModelMapping, `{"application-model":"deepseek-v4-pro"}`)
			request := &dto.GeneralOpenAIRequest{}
			require.NoError(t, common.UnmarshalJsonStr(payload, request))
			info := &relaycommon.RelayInfo{UsingGroup: "official", OriginModelName: "application-model", RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions, RequestURLPath: "/v1/chat/completions", Request: request}
			settings.PassThroughRequestEnabled = test.globalPass
			apiErr := relay.TextHelper(c, info)
			require.NotNil(t, apiErr)
			require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
			var body []byte
			select {
			case body = <-received:
			default:
				t.Fatal("the fixture upstream did not receive a request")
			}
			if test.globalPass || test.channelPass {
				want := strings.TrimSuffix(payload, "}") + `,"stream":true,"stream_options":{"include_usage":true}}`
				assert.Equal(t, want, string(body), "buffered DeepSeek changes only the upstream streaming fields")
				storage, err := common.GetBodyStorage(c)
				require.NoError(t, err)
				originalBody, err := storage.Bytes()
				require.NoError(t, err)
				assert.Equal(t, payload, string(originalBody), "the original raw body remains byte-identical for retries")
			}
			wantSchema := originalSchema
			if test.wantFilled && !test.override {
				wantSchema = stableSchema
			}
			assert.Equal(t, wantSchema, ojson.GetBytes(body, "tools.0.function.parameters").Raw)
			assert.Equal(t, originalSchema, string(request.Tools[0].Function.Parameters), "the original schema remains reusable for retry or another channel")
			var actual struct {
				Messages []map[string]json.RawMessage `json:"messages"`
			}
			require.NoError(t, common.Unmarshal(body, &actual))
			require.Len(t, actual.Messages, 3)
			for _, index := range []int{0, 1} {
				if test.wantFilled {
					assert.Equal(t, json.RawMessage(`""`), actual.Messages[index]["reasoning_content"])
				} else {
					assert.NotContains(t, actual.Messages[index], "reasoning_content")
				}
				assert.Nil(t, request.Messages[index].ReasoningContent, "the original request must remain reusable for a retry")
			}
			assert.NotContains(t, actual.Messages[2], "reasoning_content")
		})
	}
}

func TestDeepSeekResponsesJSONAndEffort(t *testing.T) {
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	a := &deepseek.Adaptor{}
	for _, tc := range []struct{ input, path string }{
		{`"input":"Reply"`, "input"},
		{`"input":[{"role":"user","content":"Reply"}]`, "input.0.content"},
		{`"input":[{"role":"developer","content":"Keep it short"},{"role":"user","content":[{"type":"input_text","text":"Reply"}]},{"type":"reasoning","content":[{"type":"reasoning_text","text":"reason"}]},{"type":"function_call","arguments":"{\"x\":2}"}]`, "input.1.content.0.text"},
		{`"instructions":"Reply","input":[{"type":"function_call_output","output":"do not touch"}]`, "instructions"},
		{`"instructions":"Send JsOn","input":"Reply"`, ""},
		{`"input":[{"type":"reasoning","content":[{"type":"reasoning_text","text":"reason"}]},{"type":"function_call","arguments":"{}"}]`, ""},
		{`"input":[{"role":"assistant","content":"Reply"}]`, ""},
		{`"input":[{"role":"user","content":"Reply","content":"Ambiguous"}]`, ""},
	} {
		body := []byte(`{"model":"deepseek-flash","reasoning":{"effort":"Low"},"text":{"format":{"type":"json_object"}},` + tc.input + `}`)
		normalized, err := a.FinalizeResponsesRequest(nil, info, body)
		require.NoError(t, err)
		assert.Equal(t, "low", ojson.GetBytes(normalized, "reasoning.effort").String())
		assert.Equal(t, "Low", ojson.GetBytes(body, "reasoning.effort").String())
		repeated, err := a.FinalizeResponsesRequest(nil, info, normalized)
		require.NoError(t, err)
		assert.Equal(t, normalized, repeated)
		if tc.path != "" {
			assert.Equal(t, "Reply\n\nRespond with a JSON object.", ojson.GetBytes(normalized, tc.path).String())
			normalized, err = ojson.SetBytes(normalized, tc.path, "Reply")
			require.NoError(t, err)
		}
		assert.Equal(t, strings.Replace(string(body), `"Low"`, `"low"`, 1), string(normalized))
	}
	for _, effort := range []string{"Low", "High", "UNKNOWN"} {
		in := &dto.GeneralOpenAIRequest{Model: "deepseek-flash", ReasoningEffort: effort}
		_, err := a.ConvertOpenAIRequest(nil, info, in)
		require.NoError(t, err)
		assert.Equal(t, map[string]string{"Low": "low", "High": "high", "UNKNOWN": "UNKNOWN"}[effort], in.ReasoningEffort)
	}
}

func TestDeepSeekJSONModePrompt(t *testing.T) {
	for _, tc := range []struct {
		name, body, path, original string
	}{
		{name: "append after latest user text", body: `{"response_format":{"type":"json_object","extension":false},"messages":[{"role":"system","content":"Keep these instructions."},{"role":"user","content":"Return an object."},{"role":"assistant","content":null,"tool_calls":[{"id":"call_1"}]},{"role":"tool","content":"ready","tool_call_id":"call_1"}],"temperature":0,"max_tokens":0,"metadata":{"large":9007199254740993,"enabled":false}}`, path: "messages.1.content", original: "Return an object."},
		{name: "text block preserves media and extensions", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"user","content":[{"type":"text","text":"Describe this."},{"type":"image_url","image_url":{"url":"https://example.test/json.png","detail":"original"}}],"extension":42}]}`, path: "messages.0.content.0.text", original: "Describe this."},
		{name: "mixed case keyword", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"user","content":"Return JsOn."}]}`},
		{name: "escaped keyword", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"system","content":"Return j\u0073on."}]}`},
		{name: "keyword in text block", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"system","content":[{"type":"text","text":"Use JSON."}]},{"role":"user","content":"Answer."}]}`},
		{name: "assistant alone does not instruct JSON", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"user","content":"Answer."},{"role":"assistant","content":"JSON"}]}`, path: "messages.0.content", original: "Answer."},
		{name: "text format", body: `{"response_format":{"type":"text"},"messages":[{"role":"user","content":"Answer."}]}`},
		{name: "schema format", body: `{"response_format":{"type":"json_schema"},"messages":[{"role":"user","content":"Answer."}]}`},
		{name: "missing format", body: `{"messages":[{"role":"user","content":"Answer."}]}`},
		{name: "unsupported content remains upstream owned", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"user","content":{"text":"Answer."}}]}`},
		{name: "missing messages", body: `{"response_format":{"type":"json_object"}}`},
		{name: "malformed input remains unchanged", body: `{"response_format":{"type":"json_object"},"messages":[{"role":"user","content":"Answer."}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := []byte(tc.body)
			actual := deepseek.CompleteJSONModePrompt(original)
			assert.Equal(t, tc.body, string(original), "retries keep the original bytes")
			assert.Equal(t, actual, deepseek.CompleteJSONModePrompt(actual), "normalization is idempotent")
			if tc.path == "" {
				assert.Equal(t, tc.body, string(actual))
				return
			}
			assert.Equal(t, tc.original+"\n\nRespond with a JSON object.", ojson.GetBytes(actual, tc.path).String())
			restored, err := ojson.SetBytes(actual, tc.path, tc.original)
			require.NoError(t, err)
			assert.Equal(t, tc.body, string(restored), "only the selected text changes, including exact numbers and opaque fields")
		})
	}
}

func TestDeepSeekJSONModeUsesFinalOutboundBody(t *testing.T) {
	service.InitHttpClient()
	settings := model_setting.GetGlobalSettings()
	original := *settings
	t.Cleanup(func() { *settings = original })
	settings.ChatCompletionsToResponsesPolicy = model_setting.ChatCompletionsToResponsesPolicy{}
	for _, tc := range []struct {
		name, format, text, wantText string
		channelType                  int
		globalPass, channelPass      bool
		override                     map[string]any
	}{
		{name: "normal JSON request", format: "json_object", text: "Answer.", wantText: "Answer.\n\nRespond with a JSON object."},
		{name: "override enables JSON", format: "text", text: "Answer.", override: map[string]any{"response_format": map[string]any{"type": "json_object"}}, wantText: "Answer.\n\nRespond with a JSON object."},
		{name: "override disables JSON", format: "json_object", text: "Answer.", override: map[string]any{"response_format": map[string]any{"type": "text"}}, wantText: "Answer."},
		{name: "override supplies instruction", format: "json_object", text: "Answer.", override: map[string]any{"messages": []any{map[string]any{"role": "user", "content": "Use JSON."}}}, wantText: "Use JSON."},
		{name: "override replaces earlier instruction", format: "json_object", text: "Use JSON.", override: map[string]any{"messages": []any{map[string]any{"role": "user", "content": "Answer."}}}, wantText: "Answer.\n\nRespond with a JSON object."},
		{name: "global passthrough", format: "json_object", text: "Answer.", globalPass: true, wantText: "Answer."},
		{name: "channel passthrough", format: "json_object", text: "Answer.", channelPass: true, wantText: "Answer."},
		{name: "other provider", format: "json_object", text: "Answer.", channelType: constant.ChannelTypeOpenAI, wantText: "Answer."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			payload := fmt.Sprintf(`{"model":"deepseek-flash","stream":true,"response_format":{"type":%q},"messages":[{"role":"user","content":%q}],"temperature":0}`, tc.format, tc.text)
			received := make(chan []byte, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				received <- body
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"message":"fixture stops before accounting","type":"invalid_request_error"}}`)
			}))
			defer server.Close()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			channelType := tc.channelType
			if channelType == 0 {
				channelType = constant.ChannelTypeDeepSeek
			}
			common.SetContextKey(c, constant.ContextKeyChannelType, channelType)
			common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, server.URL)
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-flash")
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{PassThroughBodyEnabled: tc.channelPass})
			common.SetContextKey(c, constant.ContextKeyChannelParamOverride, tc.override)
			request := &dto.GeneralOpenAIRequest{}
			require.NoError(t, common.UnmarshalJsonStr(payload, request))
			info := &relaycommon.RelayInfo{IsStream: true, OriginModelName: "deepseek-flash", RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions, RequestURLPath: "/v1/chat/completions", Request: request}
			settings.PassThroughRequestEnabled = tc.globalPass
			apiErr := relay.TextHelper(c, info)
			require.NotNil(t, apiErr)
			require.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
			var body []byte
			select {
			case body = <-received:
			default:
				t.Fatal("the fixture upstream did not receive a request")
			}
			assert.Equal(t, tc.wantText, ojson.GetBytes(body, "messages.0.content").String())
			assert.Equal(t, "0", ojson.GetBytes(body, "temperature").Raw)
			assert.Equal(t, tc.text, request.Messages[0].StringContent(), "normalization does not alter the original request")
			if tc.globalPass || tc.channelPass {
				assert.Equal(t, payload, string(body))
			}
		})
	}
}

func TestDeepSeekStableToolSchemas(t *testing.T) {
	const unordered = `{"type":"object","required":["z","a"],"properties":{"z":{"type":"number","minimum":1.00,"maximum":9007199254740993},"a":{"type":"array","items":{"type":"object","properties":{"z":{"const":{"z":2,"a":1}},"a":{"examples":[{"z":2,"a":1}],"type":"string"}}}}},"default":{"z":2,"a":1},"x-extension":{"z":1e3,"a":-0}}`
	const ordered = `{"default":{"z":2,"a":1},"properties":{"a":{"items":{"properties":{"a":{"examples":[{"z":2,"a":1}],"type":"string"},"z":{"const":{"z":2,"a":1}}},"type":"object"},"type":"array"},"z":{"maximum":9007199254740993,"minimum":1.00,"type":"number"}},"required":["z","a"],"type":"object","x-extension":{"z":1e3,"a":-0}}`
	for _, protocol := range []string{"chat", "responses", "claude"} {
		for _, test := range []struct {
			name, schema, want, group string
			groups                    []string
		}{
			{name: "nested schema only", schema: unordered, want: ordered, group: "official", groups: []string{"official"}},
			{name: "idempotent", schema: ordered, want: ordered, group: "official", groups: []string{"official"}},
			{name: "default off", schema: unordered, want: unordered, group: "official"},
			{name: "empty allowlist", schema: unordered, want: unordered, group: "official", groups: []string{}},
			{name: "different group", schema: unordered, want: unordered, group: "other", groups: []string{"official"}},
			{name: "no trusted group", schema: unordered, want: unordered, groups: []string{"official"}},
			{name: "no wildcard", schema: unordered, want: unordered, group: "official", groups: []string{"*"}},
			{name: "duplicate member", schema: `{"type":"object","properties":{"z":{"type":"string"},"z":{"type":"number"}}}`, group: "official", groups: []string{"official"}},
			{name: "escaped duplicate", schema: `{"type":"object","properties":{"a":true,"\u0061":false}}`, group: "official", groups: []string{"official"}},
			{name: "opaque duplicate", schema: `{"type":"object","default":{"z":1,"z":2}}`, group: "official", groups: []string{"official"}},
			{name: "invalid nested schema", schema: `{"type":"object","properties":{"z":{"type":"string"}},"items":42}`, group: "official", groups: []string{"official"}},
			{name: "invalid root", schema: `[]`, group: "official", groups: []string{"official"}},
			{name: "schema arrays keep order", schema: `{"type":"object","anyOf":[{"type":"number","minimum":1e3},{"type":"string","enum":["z","a"]}],"additionalProperties":false}`, want: `{"additionalProperties":false,"anyOf":[{"minimum":1e3,"type":"number"},{"enum":["z","a"],"type":"string"}],"type":"object"}`, group: "official", groups: []string{"official"}},
		} {
			t.Run(protocol+"/"+test.name, func(t *testing.T) {
				info := &relaycommon.RelayInfo{UsingGroup: test.group, ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelSetting: dto.ChannelSettings{DeepSeekStableToolSchemaGroups: test.groups}}}
				adaptor := &deepseek.Adaptor{}
				var converted any
				var err error
				var tools, schemaPath string
				switch protocol {
				case "chat":
					tools = `[{"type":"function","id":"call_lookup","function":{"name":"lookup","description":"fixture","parameters":` + test.schema + `,"arguments":"{\"z\":2,\"a\":1}","strict":false}},{"type":"deepseek_read_url","name":"untouched","x-extension":{"z":2,"a":1}}]`
					var request dto.GeneralOpenAIRequest
					require.NoError(t, common.UnmarshalJsonStr(`{"model":"deepseek-chat","tools":`+tools+`,"messages":[{"role":"tool","tool_call_id":"opaque-call-id","content":"{\"z\":2,\"a\":1}"}]}`, &request))
					converted, err = adaptor.ConvertOpenAIRequest(nil, info, &request)
					schemaPath = "tools.0.function.parameters"
				case "responses":
					tools = `[{"type":"function","name":"lookup","parameters":` + test.schema + `,"strict":false,"x-extension":{"z":1.00,"a":1e3}},{"type":"custom","name":"untouched","format":{"z":2,"a":1}}]`
					converted, err = adaptor.ConvertOpenAIResponsesRequest(nil, info, dto.OpenAIResponsesRequest{Model: "deepseek-chat", Tools: common.RawMessage(tools), Input: common.RawMessage(`[{"type":"function_call_output","call_id":"opaque-call-id","output":"result"}]`)})
					schemaPath = "tools.0.parameters"
				case "claude":
					tools = `[{"name":"lookup","input_schema":` + test.schema + `,"x-extension":{"z":1.00,"a":1e3}},{"type":"web_search_20250305","name":"untouched","input_schema":{"type":"object","properties":{"z":true,"a":false}}}]`
					var request dto.ClaudeRequest
					require.NoError(t, common.UnmarshalJsonStr(`{"model":"deepseek-chat","tools":`+tools+`,"messages":[{"role":"user","content":[{"type":"tool_result","tool_use_id":"opaque-call-id","content":"result"}]}]}`, &request))
					converted, err = adaptor.ConvertClaudeRequest(nil, info, &request)
					schemaPath = "tools.0.input_schema"
				}
				require.NoError(t, err)
				wire, err := common.Marshal(converted)
				require.NoError(t, err)
				want := test.want
				if want == "" {
					want = test.schema
				}
				assert.Equal(t, want, ojson.GetBytes(wire, schemaPath).Raw)
				assert.Equal(t, ojson.Get(tools, "1").Raw, ojson.GetBytes(wire, "tools.1").Raw, "other tool types and their array position are preserved")
				switch protocol {
				case "chat":
					assert.Equal(t, "opaque-call-id", ojson.GetBytes(wire, "messages.0.tool_call_id").String())
					assert.Equal(t, `{"z":2,"a":1}`, ojson.GetBytes(wire, "tools.0.function.arguments").String())
					assert.Equal(t, "call_lookup", ojson.GetBytes(wire, "tools.0.id").String())
					assert.Equal(t, "false", ojson.GetBytes(wire, "tools.0.function.strict").Raw)
				case "responses", "claude":
					assert.Equal(t, `{"z":1.00,"a":1e3}`, ojson.GetBytes(wire, "tools.0.x-extension").Raw)
				}
			})
		}
	}
}

func TestDeepSeekResponsesCompletesThinkingToolHistory(t *testing.T) {
	const blank = `{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]}`
	const user = `{"role":"user","content":"Find this"}`
	const assistant = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Checking"}],"unknown":9007199254740993}`
	const call = `{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{\"query\":\"你好\\nworld\"}","extra":{"keep":false}}`
	const output = `{"type":"function_call_output","call_id":"call_1","output":"Result"}`
	const call2 = `{"type":"function_call","call_id":"call_2","name":"lookup","arguments":"{}"}`
	const output2 = `{"type":"function_call_output","call_id":"call_2","output":"Second result"}`
	const real = `{"type":"reasoning","id":"rs_1","summary":[{"type":"summary_text","text":"Summary"}],"content":[{"type":"reasoning_text","text":"Original thoughts\n思考"}],"encrypted_content":"opaque"}`
	const summary = `{"type":"reasoning","id":"rs_2","summary":[{"type":"summary_text","text":"Keep summary"}],"encrypted_content":"opaque"}`
	const summaryCompleted = `{"type":"reasoning","id":"rs_2","summary":[{"type":"summary_text","text":"Keep summary"}],"encrypted_content":"opaque","content":[{"type":"reasoning_text","text":" "}]}`
	for _, test := range []struct {
		name     string
		model    string
		upstream string
		effort   string
		tools    string
		input    string
		want     string
	}{
		{name: "reported function history without tool definitions", input: `[` + user + `,` + assistant + `,` + call + `,` + output + `]`, want: `[` + user + `,` + blank + `,` + assistant + `,` + call + `,` + output + `]`},
		{name: "parallel calls share one reasoning item", input: `[` + call + `,` + call2 + `,` + output + `,` + output2 + `]`, want: `[` + blank + `,` + call + `,` + call2 + `,` + output + `,` + output2 + `]`},
		{name: "tool outputs begin another assistant turn", input: `[` + call + `,` + output + `,` + assistant + `,` + call2 + `,` + output2 + `]`, want: `[` + blank + `,` + call + `,` + output + `,` + blank + `,` + assistant + `,` + call2 + `,` + output2 + `]`},
		{name: "keep real reasoning and repair only missing round", input: `[` + real + `,` + call + `,` + output + `,` + assistant + `]`, want: `[` + real + `,` + call + `,` + output + `,` + blank + `,` + assistant + `]`},
		{name: "complete existing summary and encrypted item", input: `[` + summary + `,` + call + `]`, want: `[` + summaryCompleted + `,` + call + `]`},
		{name: "complete empty reasoning text", input: `[{"type":"reasoning","content":[{"type":"reasoning_text","text":"","extra":true}]},` + call + `]`, want: `[{"type":"reasoning","content":[{"type":"reasoning_text","text":" ","extra":true}]},` + call + `]`},
		{name: "complete missing text and retain other content", input: `[{"type":"reasoning","content":[{"type":"other","keep":true},{"type":"reasoning_text"}]},` + call + `]`, want: `[{"type":"reasoning","content":[{"type":"other","keep":true},{"type":"reasoning_text","text":" "}]},` + call + `]`},
		{name: "complete multiple empty parts without replacing real text", input: `[{"type":"reasoning","id":"rs_many","content":[{"type":"reasoning_text","text":"","id":"part_1"},{"type":"other","keep":{"number":9007199254740993}},{"type":"reasoning_text","text":"Exact thoughts\n思考"},{"type":"reasoning_text","text":null,"extra":false},{"type":"reasoning_text"}]},` + call + `]`, want: `[{"type":"reasoning","id":"rs_many","content":[{"type":"reasoning_text","text":" ","id":"part_1"},{"type":"other","keep":{"number":9007199254740993}},{"type":"reasoning_text","text":"Exact thoughts\n思考"},{"type":"reasoning_text","text":" ","extra":false},{"type":"reasoning_text","text":" "}]},` + call + `]`},
		{name: "append reasoning text to existing content array", input: `[{"type":"reasoning","content":[{"type":"other","text":"Keep"}]},` + call + `]`, want: `[{"type":"reasoning","content":[{"type":"other","text":"Keep"},{"type":"reasoning_text","text":" "}]},` + call + `]`},
		{name: "complete null content", input: `[{"type":"reasoning","content":null},` + call + `]`, want: `[{"type":"reasoning","content":[{"type":"reasoning_text","text":" "}]},` + call + `]`},
		{name: "all real reasoning remains byte identical", input: `[ ` + real + `, ` + call + ` ]`},
		{name: "tool definitions require prior assistant reasoning", tools: `[{"type":"function","name":"lookup"}]`, input: `[{"role":"assistant","content":"Earlier answer"},` + user + `]`, want: `[` + blank + `,{"role":"assistant","content":"Earlier answer"},` + user + `]`},
		{name: "tool history requires earlier assistant reasoning without definitions", input: `[` + assistant + `,` + user + `,` + call + `,` + output + `]`, want: `[` + blank + `,` + assistant + `,` + user + `,` + blank + `,` + call + `,` + output + `]`},
		{name: "custom tool turns", input: `[{"type":"custom_tool_call","call_id":"c1","name":"apply_patch","input":"*** Begin Patch\n*** End Patch"},{"type":"custom_tool_call_output","call_id":"c1","output":"Done"},` + assistant + `]`, want: `[` + blank + `,{"type":"custom_tool_call","call_id":"c1","name":"apply_patch","input":"*** Begin Patch\n*** End Patch"},{"type":"custom_tool_call_output","call_id":"c1","output":"Done"},` + blank + `,` + assistant + `]`},
		{name: "mapped model enables repair", model: "application-model", upstream: "deepseek-flash", input: `[` + call + `]`, want: `[` + blank + `,` + call + `]`},
		{name: "explicit effort enables alias", model: "provider-alias", effort: "max", input: `[` + call + `]`, want: `[` + blank + `,` + call + `]`},
		{name: "none effort stays unchanged", effort: "none", input: `[` + call + `]`},
		{name: "none suffix stays unchanged", model: "deepseek-flash-none", input: `[` + call + `]`},
		{name: "legacy nonthinking model stays unchanged", model: "deepseek-chat", input: `[` + call + `]`},
		{name: "unknown alias stays unchanged", model: "provider-alias", input: `[` + call + `]`},
		{name: "plain chat without tools stays unchanged", input: `[` + user + `,` + assistant + `]`},
		{name: "empty tool definitions are not tools", tools: `[]`, input: `[` + assistant + `]`},
		{name: "only user input stays unchanged", tools: `[{"type":"function","name":"lookup"}]`, input: `[` + user + `]`},
		{name: "string input stays unchanged", tools: `[{"type":"function","name":"lookup"}]`, input: `"Hello"`},
		{name: "invalid input item is not rewritten", tools: `[{"type":"function","name":"lookup"}]`, input: `[42,` + assistant + `]`},
	} {
		t.Run(test.name, func(t *testing.T) {
			model := test.model
			if model == "" {
				model = "deepseek-flash"
			}
			upstream := test.upstream
			if upstream == "" {
				upstream = model
			}
			request := dto.OpenAIResponsesRequest{Model: upstream, Input: json.RawMessage(test.input), Tools: json.RawMessage(test.tools)}
			if test.effort != "" {
				request.Reasoning = &dto.Reasoning{Effort: test.effort}
			}
			info := &relaycommon.RelayInfo{OriginModelName: model, ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: upstream}}
			converted, err := (&deepseek.Adaptor{}).ConvertOpenAIResponsesRequest(nil, info, request)
			require.NoError(t, err)
			actual, ok := converted.(dto.OpenAIResponsesRequest)
			require.True(t, ok)
			assert.Equal(t, request.Input, actual.Input, "conversion must defer history repair until after parameter overrides")
			wire, err := common.Marshal(actual)
			require.NoError(t, err)
			inputBeforeFinalization := ojson.GetBytes(wire, "input").Raw
			wire, err = (&deepseek.Adaptor{}).FinalizeResponsesRequest(nil, info, wire)
			require.NoError(t, err)
			var finalized dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal(wire, &finalized))
			actual = finalized
			if test.want == "" {
				assert.Equal(t, inputBeforeFinalization, string(actual.Input), "history that needs no repair keeps its wire bytes")
			} else {
				assert.JSONEq(t, test.want, string(actual.Input))
			}
			assert.Equal(t, test.input, string(request.Input), "retry input must remain untouched")
			assert.Equal(t, test.tools, string(actual.Tools))
			if strings.Contains(test.input, `9007199254740993`) {
				assert.Contains(t, string(actual.Input), `9007199254740993`, "unknown integer precision must survive repair")
			}
			again, err := (&deepseek.Adaptor{}).FinalizeResponsesRequest(nil, info, wire)
			require.NoError(t, err)
			assert.Equal(t, wire, again, "repeated finalization must not duplicate reasoning")
		})
	}
}

func TestCodexLiveWebSearchUsesNativeDeepSeekResponses(t *testing.T) {
	const call = `{"type":"web_search_call","id":"ws_1","status":"completed","action":{"type":"search","queries":["DeepSeek","ws_call_id=call_01"]}}`
	const tools = `[{"type":"web_search","external_web_access":true}]`
	const input = `[` + call + `,{"role":"user","content":"Open the result"}]`
	const payload = `{"model":"deepseek-v4-pro","stream":true,"input":` + input + `,"tools":` + tools + `}`
	writer := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(writer)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(payload))
	common.SetContextKey(c, constant.ContextKeyChannelType, constant.ChannelTypeDeepSeek)
	common.SetContextKey(c, constant.ContextKeyChannelBaseUrl, constant.ChannelBaseURLs[constant.ChannelTypeDeepSeek])
	common.SetContextKey(c, constant.ContextKeyOriginalModel, "deepseek-v4-pro")
	var request dto.OpenAIResponsesRequest
	require.NoError(t, common.UnmarshalJsonStr(payload, &request))
	info := &relaycommon.RelayInfo{OriginModelName: request.Model, RelayFormat: types.RelayFormatOpenAIResponses,
		RelayMode: relayconstant.RelayModeResponses, RequestURLPath: "/v1/responses", Request: &request, IsStream: true, DisablePing: true}
	adaptor, body, closer, apiErr := relay.PrepareResponsesRequest(c, info, &request)
	require.Nil(t, apiErr)
	defer closer.Close()
	upstreamURL, err := adaptor.GetRequestURL(info)
	require.NoError(t, err)
	assert.Equal(t, "https://api.deepseek.com/responses", upstreamURL)
	wire, err := io.ReadAll(body)
	require.NoError(t, err)
	assert.JSONEq(t, payload, string(wire))

	oldTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = oldTimeout })
	var sse strings.Builder
	for _, event := range []string{
		`{"type":"response.web_search_call.searching","output_index":0,"item_id":"ws_1","sequence_number":1}`,
		`{"type":"response.output_item.done","output_index":0,"sequence_number":2,"item":` + call + `}`,
		`{"type":"response.completed","sequence_number":3,"response":{"status":"completed","output":[` + call + `],"usage":{"input_tokens":20,"output_tokens":5,"total_tokens":25,"server_tool_use":{"tool_search":1,"tool_fetch":0}}}}`,
	} {
		fmt.Fprintf(&sse, "event: %s\ndata: %s\n\n", ojson.Get(event, "type").String(), event)
	}
	resp := &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(sse.String())), Header: http.Header{"Content-Type": {"text/event-stream"}}}
	_, apiErr = adaptor.DoResponse(c, resp, info)
	require.Nil(t, apiErr)
	assert.Equal(t, sse.String(), writer.Body.String())
}

func TestDeepSeekResponsesHistoryRespectsProviderAndPassthrough(t *testing.T) {
	settings := model_setting.GetGlobalSettings()
	original := *settings
	t.Cleanup(func() { *settings = original })
	for _, test := range []struct {
		name        string
		channelType int
		globalPass  bool
		channelPass bool
		wantFilled  bool
	}{
		{name: "DeepSeek converted body", channelType: constant.ChannelTypeDeepSeek, wantFilled: true},
		{name: "global passthrough", channelType: constant.ChannelTypeDeepSeek, globalPass: true},
		{name: "channel passthrough", channelType: constant.ChannelTypeDeepSeek, channelPass: true},
		{name: "OpenAI provider", channelType: constant.ChannelTypeOpenAI},
	} {
		t.Run(test.name, func(t *testing.T) {
			payload := `{"model":"application-model","reasoning":{"effort":"max"},"input":[{"type":"function_call","call_id":"call_1","name":"lookup","arguments":"{}"},{"type":"function_call_output","call_id":"call_1","output":"Result"}]}`
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(payload))
			c.Request.Header.Set("Content-Type", "application/json")
			t.Cleanup(func() { common.CleanupBodyStorage(c) })
			common.SetContextKey(c, constant.ContextKeyChannelType, test.channelType)
			common.SetContextKey(c, constant.ContextKeyOriginalModel, "application-model")
			common.SetContextKey(c, constant.ContextKeyChannelSetting, dto.ChannelSettings{PassThroughBodyEnabled: test.channelPass})
			common.SetContextKey(c, constant.ContextKeyChannelModelMapping, `{"application-model":"deepseek-flash"}`)
			request := &dto.OpenAIResponsesRequest{}
			require.NoError(t, common.UnmarshalJsonStr(payload, request))
			input := string(request.Input)
			info := &relaycommon.RelayInfo{OriginModelName: "application-model", RelayFormat: types.RelayFormatOpenAIResponses, RelayMode: relayconstant.RelayModeResponses, RequestURLPath: "/v1/responses", Request: request}
			settings.PassThroughRequestEnabled = test.globalPass
			_, body, closer, apiErr := relay.PrepareResponsesRequest(c, info, request)
			require.Nil(t, apiErr)
			defer closer.Close()
			wire, err := io.ReadAll(body)
			require.NoError(t, err)
			if test.globalPass || test.channelPass {
				assert.Equal(t, payload, string(wire))
			}
			if test.wantFilled {
				assert.Equal(t, "reasoning", ojson.GetBytes(wire, "input.0.type").String())
				assert.Equal(t, " ", ojson.GetBytes(wire, "input.0.content.0.text").String())
				assert.Equal(t, "deepseek-flash", ojson.GetBytes(wire, "model").String())
			} else {
				assert.JSONEq(t, input, ojson.GetBytes(wire, "input").Raw)
			}
			assert.Equal(t, input, string(request.Input))
		})
	}
}

// The -none/-low/-max tails of deepseek-flash and deepseek-v4-* reach DeepSeek
// as its own thinking switch and effort in each upstream format, with the base
// name; a bare name keeps DeepSeek's default, and a blacklisted name is sent
// verbatim.
func TestThinkingSuffixUpstreamFields(t *testing.T) {
	settings := model_setting.GetGlobalSettings()
	original := append([]string(nil), settings.ThinkingModelBlacklist...)
	t.Cleanup(func() { settings.ThinkingModelBlacklist = original })
	settings.ThinkingModelBlacklist = append(original, "deepseek-v4-pro-max")

	tests := []struct {
		model, upstream, thinking, effort string
	}{
		{model: "deepseek-flash", upstream: "deepseek-flash"},
		{model: "deepseek-flash-none", upstream: "deepseek-flash", thinking: "disabled"},
		{model: "deepseek-flash-low", upstream: "deepseek-flash", thinking: "enabled", effort: "low"},
		{model: "deepseek-flash-max", upstream: "deepseek-flash", thinking: "enabled", effort: "max"},
		{model: "deepseek-v4-pro-none", upstream: "deepseek-v4-pro", thinking: "disabled"},
		{model: "deepseek-v4-pro-low", upstream: "deepseek-v4-pro", thinking: "enabled", effort: "low"},
		{model: "deepseek-v4-pro-max", upstream: "deepseek-v4-pro-max"},
	}
	newInfo := func(model string) *relaycommon.RelayInfo {
		return &relaycommon.RelayInfo{OriginModelName: model, ChannelMeta: &relaycommon.ChannelMeta{UpstreamModelName: model}}
	}
	for _, tt := range tests {
		t.Run(tt.model, func(t *testing.T) {
			chat := &dto.GeneralOpenAIRequest{Model: tt.model}
			converted, err := (&deepseek.Adaptor{}).ConvertOpenAIRequest(nil, newInfo(tt.model), chat)
			require.NoError(t, err)
			chat = converted.(*dto.GeneralOpenAIRequest)
			assert.Equal(t, tt.upstream, chat.Model)
			assert.Equal(t, tt.effort, chat.ReasoningEffort)

			claude := &dto.ClaudeRequest{Model: tt.model}
			convertedClaude, err := (&deepseek.Adaptor{}).ConvertClaudeRequest(nil, newInfo(tt.model), claude)
			require.NoError(t, err)
			claude = convertedClaude.(*dto.ClaudeRequest)
			assert.Equal(t, tt.upstream, claude.Model)

			converted, err = (&deepseek.Adaptor{}).ConvertOpenAIResponsesRequest(nil, newInfo(tt.model), dto.OpenAIResponsesRequest{Model: tt.model})
			require.NoError(t, err)
			responses := converted.(dto.OpenAIResponsesRequest)
			assert.Equal(t, tt.upstream, responses.Model)

			if tt.thinking == "" {
				assert.Empty(t, chat.THINKING)
				assert.Nil(t, claude.Thinking)
				assert.Nil(t, claude.OutputConfig)
				assert.Nil(t, responses.Reasoning)
				return
			}
			assert.JSONEq(t, `{"type":"`+tt.thinking+`"}`, string(chat.THINKING))
			require.NotNil(t, claude.Thinking)
			assert.Equal(t, tt.thinking, claude.Thinking.Type)
			require.NotNil(t, responses.Reasoning)
			if tt.thinking == "disabled" {
				assert.Nil(t, claude.OutputConfig)
				assert.Equal(t, "none", responses.Reasoning.Effort)
				return
			}
			assert.JSONEq(t, `{"effort":"`+tt.effort+`"}`, string(claude.OutputConfig))
			assert.Equal(t, tt.effort, responses.Reasoning.Effort)
		})
	}
}

func TestServerSideSearchBillingKeys(t *testing.T) {
	for _, tc := range []struct {
		format types.RelayFormat
		mode   int
	}{
		{types.RelayFormatClaude, relayconstant.RelayModeUnknown},
		{types.RelayFormatOpenAI, relayconstant.RelayModeChatCompletions},
		{types.RelayFormatOpenAIResponses, relayconstant.RelayModeResponses},
	} {
		info := &relaycommon.RelayInfo{RelayFormat: tc.format, RelayMode: tc.mode, ChannelMeta: &relaycommon.ChannelMeta{}}
		(&deepseek.Adaptor{}).Init(info)
		assert.Equal(t, deepseek.SearchToolPriceKey, info.WebSearchBillingKey, tc.format)
		assert.Equal(t, deepseek.FetchToolPriceKey, info.WebFetchBillingKey, tc.format)
		require.NotNil(t, info.VendorToolUsage, tc.format)
		assert.True(t, info.WebSearchBilledByUsage, tc.format)
	}

	const usage = `"usage":{"server_tool_use":{"tool_search":3,"tool_fetch":2}}`
	const output = `"output":[{"type":"web_search_call","status":"completed","action":{"type":"search"}},{"type":"tool_search_call"}]`
	for _, tc := range []struct {
		name, raw string
		want      map[string]int
	}{
		{"nonstream", `{` + output + `,` + usage + `}`, map[string]int{deepseek.SearchToolPriceKey: 3, deepseek.FetchToolPriceKey: 2}},
		{"stream complete", `{"type":"response.completed","response":{` + usage + `}}`, map[string]int{deepseek.SearchToolPriceKey: 3, deepseek.FetchToolPriceKey: 2}},
		{"stream incomplete", `{"type":"response.incomplete","response":{` + usage + `}}`, map[string]int{deepseek.SearchToolPriceKey: 3, deepseek.FetchToolPriceKey: 2}},
		{"stream failed", `{"type":"response.failed","response":{` + usage + `}}`, map[string]int{deepseek.SearchToolPriceKey: 3, deepseek.FetchToolPriceKey: 2}},
		{"message start", `{"type":"message_start","message":{` + usage + `}}`, map[string]int{deepseek.SearchToolPriceKey: 3, deepseek.FetchToolPriceKey: 2}},
		{"message delta ignores display counts", `{"type":"message_delta","usage":{"server_tool_use":{"web_search_requests":9,"web_fetch_requests":8,"tool_search":3,"tool_fetch":2,"tool_image_search":4}}}`, map[string]int{deepseek.SearchToolPriceKey: 3, deepseek.FetchToolPriceKey: 2, deepseek.ImageSearchToolPriceKey: 4}},
		{"display counts are not billable", `{"usage":{"server_tool_use":{"web_search_requests":9,"web_fetch_requests":8}}}`, map[string]int{}},
		{"zero billed count suppresses display count", `{"usage":{"server_tool_use":{"web_search_requests":9,"tool_search":0,"tool_image_search":0}}}`, map[string]int{deepseek.SearchToolPriceKey: 0, deepseek.ImageSearchToolPriceKey: 0}},
		{"no successful operations", `{` + output + `,"usage":{"total_tokens":64}}`, map[string]int{}},
		{"stream ended without usage", "", map[string]int{}},
		{"zero search", `{"usage":{"server_tool_use":{"tool_search":0,"tool_fetch":2}}}`, map[string]int{deepseek.SearchToolPriceKey: 0, deepseek.FetchToolPriceKey: 2}},
		{"overflowing integer", `{"usage":{"server_tool_use":{"tool_search":99999999999999999999999}}}`, map[string]int{deepseek.SearchToolPriceKey: math.MaxInt}},
		{"large mantissa with exponent", `{"usage":{"server_tool_use":{"tool_search":100000000000000000000e-20}}}`, map[string]int{}},
		{"invalid counts", `{"usage":{"server_tool_use":{"tool_search":-1,"tool_fetch":1.5}}}`, map[string]int{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAIResponses, RelayMode: relayconstant.RelayModeResponses, ChannelMeta: &relaycommon.ChannelMeta{}}
			(&deepseek.Adaptor{}).Init(info)
			info.CountBillableToolCall(dto.BuildInCallWebSearchCall, "")
			info.CountBillableToolCall("tool_search_call", "")
			info.ApplyVendorToolUsage([]byte(tc.raw))
			assert.Equal(t, tc.want, toolCounts(info))
		})
	}
}

func toolCounts(info *relaycommon.RelayInfo) map[string]int {
	counts := map[string]int{}
	for name, tool := range info.ResponsesUsageInfo.BuiltInTools {
		counts[name] = tool.CallCount
	}
	return counts
}

// Explicit @ modifiers reach DeepSeek as its own thinking switch and effort in
// every format and override the client's reasoning fields: no budget_tokens,
// adaptive thinking, max_tokens raise or sampling change. An @ effort wins
// over a -none/-low/-max tail, a budget maps to an effort, and a request
// without a modifier passes through unchanged. The usage log records the
// effort DeepSeek runs at.
func TestModelModifiersUpstreamFields(t *testing.T) {
	type client struct{ chat, claude, responses string }
	tests := []struct {
		name, model      string
		client           client
		thinking, effort string // thinking "" = untouched
		logEffort        string
	}{
		{name: "thinking on", model: "deepseek-flash@thinking:on", thinking: "enabled", logEffort: "high"},
		{name: "thinking off", model: "deepseek-flash@thinking:off", thinking: "disabled", logEffort: "none"},
		{name: "thinking zero budget", model: "deepseek-flash@thinking:0", thinking: "disabled", logEffort: "none"},
		{name: "effort none", model: "deepseek-flash@effort:none", thinking: "disabled", logEffort: "none"},
		{name: "effort low", model: "deepseek-flash@effort:low", thinking: "enabled", effort: "low", logEffort: "low"},
		{name: "effort medium", model: "deepseek-flash@effort:medium", thinking: "enabled", effort: "medium", logEffort: "high"},
		{name: "effort xhigh", model: "deepseek-flash@effort:xhigh", thinking: "enabled", effort: "xhigh", logEffort: "high"},
		{name: "effort max on pro", model: "deepseek-v4-pro@effort:max", thinking: "enabled", effort: "max", logEffort: "max"},
		{name: "budget maps to an effort", model: "deepseek-flash@thinking:8192", thinking: "enabled", effort: "medium", logEffort: "high"},
		{name: "adaptive", model: "deepseek-flash@thinking:adaptive", thinking: "enabled", logEffort: "high"},
		{name: "temperature with effort", model: "deepseek-flash@temperature:0.3@effort:low", thinking: "enabled", effort: "low", logEffort: "low"},
		{name: "effort overrides client thinking off", model: "deepseek-flash@effort:max", thinking: "enabled", effort: "max", logEffort: "max",
			client: client{chat: `"thinking":{"type":"disabled"}`, claude: `"thinking":{"type":"disabled"}`, responses: `"reasoning":{"effort":"none"}`}},
		{name: "thinking off overrides client thinking", model: "deepseek-flash@thinking:off", thinking: "disabled", logEffort: "none",
			client: client{chat: `"thinking":{"type":"enabled"},"reasoning_effort":"high"`,
				claude:    `"thinking":{"type":"enabled","budget_tokens":2048},"output_config":{"effort":"high","format":{"type":"json_schema"}}`,
				responses: `"reasoning":{"effort":"high"}`}},
		{name: "budget overrides client effort none", model: "deepseek-flash@thinking:8192", thinking: "enabled", effort: "medium", logEffort: "high",
			client: client{responses: `"reasoning":{"effort":"none"}`}},
		{name: "@ effort wins over a tail", model: "deepseek-flash-max@effort:low", thinking: "enabled", effort: "low", logEffort: "low"},
		{name: "no modifier", model: "deepseek-flash",
			client: client{chat: `"thinking":{"type":"disabled"},"reasoning_effort":"low"`, claude: `"thinking":{"type":"adaptive"},"output_config":{"effort":"low"}`, responses: `"reasoning":{"effort":"low"}`}},
	}
	extra := func(members string) string {
		if members == "" {
			return ""
		}
		return "," + members
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			bodies := map[types.RelayFormat]string{
				types.RelayFormatOpenAI:          fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"hi"}]%s}`, tt.model, extra(tt.client.chat)),
				types.RelayFormatClaude:          fmt.Sprintf(`{"model":%q,"max_tokens":64,"temperature":0.7,"messages":[{"role":"user","content":"hi"}]%s}`, tt.model, extra(tt.client.claude)),
				types.RelayFormatOpenAIResponses: fmt.Sprintf(`{"model":%q,"input":"hi"%s}`, tt.model, extra(tt.client.responses)),
			}
			for format, body := range bodies {
				info := &relaycommon.RelayInfo{
					OriginModelName: tt.model,
					RelayFormat:     format,
					ChannelMeta:     &relaycommon.ChannelMeta{UpstreamModelName: tt.model},
				}
				var sent []byte
				switch format {
				case types.RelayFormatOpenAI:
					original, outbound := &dto.GeneralOpenAIRequest{}, &dto.GeneralOpenAIRequest{}
					require.NoError(t, common.UnmarshalJsonStr(body, original))
					require.NoError(t, common.UnmarshalJsonStr(body, outbound))
					info.Request = original
					require.NoError(t, helper.ApplyReasoningModelSuffix(nil, info, outbound))
					converted, err := (&deepseek.Adaptor{}).ConvertOpenAIRequest(nil, info, outbound)
					require.NoError(t, err)
					sent, err = common.Marshal(converted)
					require.NoError(t, err)
				case types.RelayFormatClaude:
					original, outbound := &dto.ClaudeRequest{}, &dto.ClaudeRequest{}
					require.NoError(t, common.UnmarshalJsonStr(body, original))
					require.NoError(t, common.UnmarshalJsonStr(body, outbound))
					info.Request = original
					require.NoError(t, helper.ApplyReasoningModelSuffix(nil, info, outbound))
					converted, err := (&deepseek.Adaptor{}).ConvertClaudeRequest(nil, info, outbound)
					require.NoError(t, err)
					sent, err = common.Marshal(converted)
					require.NoError(t, err)
				default:
					original, outbound := &dto.OpenAIResponsesRequest{}, &dto.OpenAIResponsesRequest{}
					require.NoError(t, common.UnmarshalJsonStr(body, original))
					require.NoError(t, common.UnmarshalJsonStr(body, outbound))
					info.Request = original
					require.NoError(t, helper.ApplyReasoningModelSuffix(nil, info, outbound))
					converted, err := (&deepseek.Adaptor{}).ConvertOpenAIResponsesRequest(nil, info, *outbound)
					require.NoError(t, err)
					sent, err = common.Marshal(converted)
					require.NoError(t, err)
				}
				wire := ojson.ParseBytes(sent)
				wantModel := "deepseek-flash"
				if strings.HasPrefix(tt.model, "deepseek-v4-pro") {
					wantModel = "deepseek-v4-pro"
				}
				assert.Equal(t, wantModel, wire.Get("model").String(), format)
				if tt.thinking == "" {
					// No modifier: the client's reasoning fields go out as sent.
					for _, member := range []string{"thinking", "reasoning_effort", "output_config", "reasoning"} {
						assert.Equal(t, ojson.Get(body, member).Raw, wire.Get(member).Raw, "%s %s", format, member)
					}
					continue
				}
				switch format {
				case types.RelayFormatOpenAI:
					assert.JSONEq(t, `{"type":"`+tt.thinking+`"}`, wire.Get("thinking").Raw, format)
					assert.Equal(t, tt.effort, wire.Get("reasoning_effort").String(), format)
					assert.False(t, wire.Get("reasoning").Exists(), format)
				case types.RelayFormatClaude:
					assert.JSONEq(t, `{"type":"`+tt.thinking+`"}`, wire.Get("thinking").Raw, format)
					assert.Equal(t, tt.effort, wire.Get("output_config.effort").String(), format)
					assert.Equal(t, ojson.Get(body, "output_config.format").Raw, wire.Get("output_config.format").Raw, format)
					assert.Equal(t, int64(64), wire.Get("max_tokens").Int(), format)
					wantTemperature := 0.7
					if strings.Contains(tt.model, "@temperature:0.3") {
						wantTemperature = 0.3
					}
					assert.Equal(t, wantTemperature, wire.Get("temperature").Float(), format)
				default:
					wantEffort := tt.effort
					if tt.thinking == "disabled" {
						wantEffort = "none"
					}
					assert.Equal(t, wantEffort, wire.Get("reasoning.effort").String(), format)
				}
				assert.Equal(t, tt.logEffort, info.ReasoningEffort, format)
			}
		})
	}
}

// Synthetic shapes reproduced against DeepSeek's native Responses endpoint on
// 2026-10-28; see also https://github.com/yetone/magpie/issues/1822.
// An empty string fails while a space before the assistant step succeeds.
func TestResponsesReasoningReplay(t *testing.T) {
	// Exercise the final wire-body hook without dropping unknown JSON fields.
	finalize := func(info *relaycommon.RelayInfo, req dto.OpenAIResponsesRequest) (any, error) {
		data, err := common.Marshal(req)
		if err != nil {
			return nil, err
		}
		data, err = (&deepseek.Adaptor{}).FinalizeResponsesRequest(nil, info, data)
		if err != nil {
			return nil, err
		}
		var out dto.OpenAIResponsesRequest
		err = common.Unmarshal(data, &out)
		return out, err
	}
	const r = `{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]}`
	const note = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"Checking."}]}`
	const call = `{"type":"function_call","call_id":"c1","name":"probe","arguments":"{}"}`
	const output = `{"type":"function_call_output","call_id":"c1","output":"7"}`
	const call2 = `{"type":"function_call","call_id":"c2","name":"probe","arguments":"{}"}`
	const output2 = `{"type":"function_call_output","call_id":"c2","output":"8"}`
	const customCall = `{"type":"custom_tool_call","call_id":"custom1","name":"apply_patch","input":"synthetic"}`
	const customOutput = `{"type":"custom_tool_call_output","call_id":"custom1","output":"ok"}`
	const actual = `{"type":"reasoning","id":"r1","summary":[],"encrypted_content":"opaque","content":[{"type":"reasoning_text","text":"Existing reasoning"}],"extra":9007199254740993}`
	tests := []struct{ name, input, want string }{
		{"missing", "[" + note + "," + call + "," + output + "]", "[" + r + "," + note + "," + call + "," + output + "]"},
		{"empty", `[{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":""}]},` + call + "]", "[" + r + "," + call + "]"},
		{"null content", `[{"type":"reasoning","summary":[],"content":null},` + call + "]", "[" + r + "," + call + "]"},
		{"missing content", `[{"type":"reasoning","summary":[]},` + call + "]", "[" + r + "," + call + "]"},
		{"empty content", `[{"type":"reasoning","summary":[],"content":[]},` + call + "]", "[" + r + "," + call + "]"},
		{"move existing", "[" + note + "," + actual + "," + call + "," + output + "]", "[" + actual + "," + note + "," + call + "," + output + "]"},
		{"preserve", "[" + actual + "," + note + "," + call + "," + output + "]", "[" + actual + "," + note + "," + call + "," + output + "]"},
		{"interleaved", "[" + call + "," + output + "," + call2 + "," + output2 + "]", "[" + r + "," + call + "," + output + "," + r + "," + call2 + "," + output2 + "]"},
		{"after tool", "[" + call + "," + output + "," + note + "]", "[" + r + "," + call + "," + output + "," + r + "," + note + "]"},
		{"new user boundary", "[" + call + "," + output + `,{"role":"user","content":"Next"},` + note + "]", "[" + r + "," + call + "," + output + `,{"role":"user","content":"Next"},` + r + "," + note + "]"},
		{"parallel", "[" + note + "," + call + "," + call2 + "," + output + "," + output2 + "]", "[" + r + "," + note + "," + call + "," + call2 + "," + output + "," + output2 + "]"},
		{"missing text", `[{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text"}]},` + call + "]", "[" + r + "," + call + "]"},
		{"null text", `[{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":null}]},` + call + "]", "[" + r + "," + call + "]"},
		{"preserve whitespace", "[" + r + "," + call + "]", "[" + r + "," + call + "]"},
		{"unknown boundary", "[" + call + "," + output + `,{"type":"future_item"},` + note + "]", "[" + r + "," + call + "," + output + `,{"type":"future_item"},` + r + "," + note + "]"},
		{"custom tool", "[" + note + "," + customCall + "," + customOutput + "," + note + "]", "[" + r + "," + note + "," + customCall + "," + customOutput + "," + r + "," + note + "]"},
		{"message only", "[" + note + "]", "[" + note + "]"},
		{"string input", `"hello"`, `"hello"`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var req dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal([]byte(`{"model":"deepseek-flash","input":`+tt.input+`}`), &req))
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelBaseUrl: "https://api.deepseek.com"}}
			converted, err := finalize(info, req)
			require.NoError(t, err)
			out := converted.(dto.OpenAIResponsesRequest)
			assert.JSONEq(t, tt.want, string(out.Input))
			if strings.Contains(tt.input, `"extra":9007199254740993`) {
				assert.Contains(t, string(out.Input), `"extra":9007199254740993`)
			}
			assert.Equal(t, tt.input, string(req.Input), "input belongs to the caller")
			again, err := finalize(info, out)
			require.NoError(t, err)
			assert.Equal(t, string(out.Input), string(again.(dto.OpenAIResponsesRequest).Input))
		})
	}
	for _, endpoint := range []string{
		"", "https://api.deepseek.com/v1", "https://api.deepseek.com:443",
		"https://API.DEEPSEEK.COM", "https://Api.DeepSeek.Com:443/v1",
	} {
		t.Run("official "+endpoint, func(t *testing.T) {
			var req dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal([]byte(`{"model":"deepseek-flash","input":[`+call+`]}`), &req))
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelBaseUrl: endpoint}}
			converted, err := finalize(info, req)
			require.NoError(t, err)
			assert.JSONEq(t, "["+r+","+call+"]", string(converted.(dto.OpenAIResponsesRequest).Input))
		})
	}
	for _, endpoint := range []string{
		"https://other.example", "https://api.deepseek.com.example", "http://api.deepseek.com",
		"https://API.DEEPSEEK.COM:8443", "https://api.deepseek.com:invalid",
	} {
		t.Run(endpoint, func(t *testing.T) {
			var req dto.OpenAIResponsesRequest
			require.NoError(t, common.Unmarshal([]byte(`{"model":"deepseek-flash","input":[`+call+`]}`), &req))
			info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelBaseUrl: endpoint}}
			converted, err := finalize(info, req)
			require.NoError(t, err)
			assert.Equal(t, req.Input, converted.(dto.OpenAIResponsesRequest).Input)
		})
	}
	t.Run("thinking disabled", func(t *testing.T) {
		var req dto.OpenAIResponsesRequest
		require.NoError(t, common.Unmarshal([]byte(`{"model":"deepseek-flash","reasoning":{"effort":"none"},"input":[`+call+`]}`), &req))
		converted, err := finalize(nil, req)
		require.NoError(t, err)
		assert.Equal(t, req.Input, converted.(dto.OpenAIResponsesRequest).Input)
	})
}

// Long tool sessions are dominated by tool-result payloads, not item count.
// Keep their bodies opaque while measuring clean and repair paths.
func BenchmarkResponsesReasoningReplay(b *testing.B) {
	for _, rounds := range []int{4, 256} {
		for _, repair := range []bool{false, true} {
			b.Run(fmt.Sprintf("rounds=%d/repair=%t", rounds, repair), func(b *testing.B) {
				var input strings.Builder
				input.WriteByte('[')
				for i := range rounds {
					if i > 0 {
						input.WriteByte(',')
					}
					fmt.Fprintf(&input, `{"role":"user","content":"Inspect result %d"},`, i)
					if !repair || i != rounds-1 {
						input.WriteString(`{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":"Check the result."}]},`)
					}
					fmt.Fprintf(&input, `{"type":"function_call","name":"probe","call_id":"c%d","arguments":"{}"},{"type":"function_call_output","call_id":"c%d","output":"%s"}`, i, i, strings.Repeat("synthetic result ", 256))
				}
				input.WriteByte(']')
				data := []byte(`{"model":"deepseek-flash","input":` + input.String() + `}`)
				adaptor := &deepseek.Adaptor{}
				b.ReportAllocs()
				b.SetBytes(int64(len(data)))
				b.ResetTimer()
				for b.Loop() {
					_, err := adaptor.FinalizeResponsesRequest(nil, nil, data)
					if err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}

func TestDeepSeekWebToolsHandlerUsageAndGenerationFailures(t *testing.T) {
	gin.SetMode(gin.TestMode)
	previousTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = previousTimeout })
	for _, protocol := range []string{"chat", "claude", "responses"} {
		for _, stream := range []bool{false, true} {
			for _, tc := range []struct {
				name, input, output, tools string
				failure, missing, empty    bool
				incomplete                 bool
				wantUsage                  bool
				wantInput, wantOutput      int
				wantSearch                 int
			}{
				{name: "actual cumulative counts", input: "20", output: "5", tools: `{"tool_search":2,"tool_fetch":1,"tool_image_search":3,"web_search_requests":99,"web_fetch_requests":99}`, wantUsage: true, wantInput: 20, wantOutput: 5, wantSearch: 2},
				{name: "zero tokens tool-only bill", input: "0", output: "0", tools: `{"tool_search":2,"tool_fetch":0,"tool_image_search":0}`, wantUsage: true, wantSearch: 2},
				{name: "explicit zero replaces earlier count", input: "0", output: "0", tools: `{"tool_search":0,"tool_fetch":0,"tool_image_search":0,"web_search_requests":99}`, wantUsage: true},
				{name: "failure preserves actual bill", input: "20", output: "5", tools: `{"tool_search":2,"tool_fetch":1,"tool_image_search":3}`, failure: true, wantUsage: true, wantInput: 20, wantOutput: 5, wantSearch: 2},
				{name: "failure preserves tool-only bill", input: "0", output: "0", tools: `{"tool_search":2}`, failure: true, wantUsage: true, wantSearch: 2},
				{name: "failure with explicit zero usage", input: "0", output: "0", tools: `{"tool_search":0}`, failure: true, wantUsage: true},
				{name: "incomplete preserves actual bill", input: "20", output: "5", tools: `{"tool_search":2}`, incomplete: true, wantUsage: true, wantInput: 20, wantOutput: 5, wantSearch: 2},
				{name: "failure without usage has no estimated bill", failure: true, missing: true},
				{name: "failure with empty usage has no estimated bill", failure: true, empty: true},
				{name: "negative usage is not a bill", input: "-1", output: "5", tools: `{}`, failure: true},
				{name: "fractional usage is not a bill", input: "1.5", output: "5", tools: `{}`, failure: true},
				{name: "overflow usage is not a bill", input: "2147483647", output: "1", tools: `{}`, failure: true},
			} {
				if tc.incomplete && protocol != "responses" {
					continue
				}
				t.Run(fmt.Sprintf("%s/stream=%t/%s", protocol, stream, tc.name), func(t *testing.T) {
					writer := httptest.NewRecorder()
					c, _ := gin.CreateTestContext(writer)
					c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
					info := &relaycommon.RelayInfo{
						OriginModelName: "deepseek-flash", RelayFormat: types.RelayFormatOpenAI,
						RelayMode: relayconstant.RelayModeChatCompletions, IsStream: stream, DisablePing: true,
						ShouldIncludeUsage: true,
						ChannelMeta:        &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: "deepseek-flash"},
					}
					info.SetEstimatePromptTokens(1200)
					inputField, outputField := "prompt_tokens", "completion_tokens"
					if protocol == "claude" {
						info.RelayFormat = types.RelayFormatClaude
						c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
						inputField, outputField = "input_tokens", "output_tokens"
					}
					if protocol == "responses" {
						info.RelayFormat = types.RelayFormatOpenAIResponses
						info.RelayMode = relayconstant.RelayModeResponses
						c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
						inputField, outputField = "input_tokens", "output_tokens"
					}
					adaptor := &deepseek.Adaptor{}
					adaptor.Init(info)
					usage := fmt.Sprintf(`,"usage":{%q:%s,%q:%s,"server_tool_use":%s}`, inputField, tc.input, outputField, tc.output, tc.tools)
					if tc.missing {
						usage = ""
					} else if tc.empty {
						usage = `,"usage":{}`
					}
					body := `{"id":"chatcmpl_test","model":"deepseek-flash","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]` + usage + `}`
					if protocol == "claude" {
						body = `{"id":"msg_test","type":"message","model":"deepseek-flash","content":[{"type":"text","text":"ok"}],"stop_reason":"end_turn"` + usage + `}`
					}
					if tc.failure {
						body = `{"type":"error","error":{"type":"api_error","code":"server_error","message":"billing_failure_marker"}` + usage + `}`
					}
					responseEvent := "response.completed"
					if protocol == "responses" {
						status, failure := "completed", ""
						if tc.failure {
							status, responseEvent = "failed", "response.failed"
							failure = `,"error":{"code":"server_error","message":"billing_failure_marker"}`
						} else if tc.incomplete {
							status, responseEvent = "incomplete", "response.incomplete"
							failure = `,"incomplete_details":{"reason":"max_output_tokens"}`
						}
						body = `{"id":"resp_test","object":"response","status":"` + status + `","model":"deepseek-flash","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}]` + failure + usage + `}`
					}
					finalBody := body
					contentType := "application/json"
					if stream {
						contentType = "text/event-stream"
						if protocol == "claude" {
							start := "event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"id\":\"msg_test\",\"model\":\"deepseek-flash\",\"usage\":{\"input_tokens\":9,\"output_tokens\":1,\"server_tool_use\":{\"tool_search\":7}}}}\n\n"
							if tc.failure {
								body = start + "event: error\ndata: " + body + "\n\n"
							} else {
								body = start + `event: message_delta` + "\ndata: " + `{"type":"message_delta","delta":{"stop_reason":"end_turn"}` + usage + "}\n\nevent: message_stop\ndata: {\"type\":\"message_stop\"}\n\n"
							}
						} else if protocol == "responses" {
							start := "event: response.output_text.delta\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\n"
							body = start + "event: " + responseEvent + "\ndata: {\"type\":\"" + responseEvent + "\",\"sequence_number\":2,\"response\":" + body + "}\n\n"
						} else {
							start := "data: {\"id\":\"chatcmpl_test\",\"model\":\"deepseek-flash\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"partial\"}}],\"usage\":{\"server_tool_use\":{\"tool_search\":7}}}\n\n"
							if !tc.failure {
								body = `{"id":"chatcmpl_test","model":"deepseek-flash","choices":[{"index":0,"delta":{},"finish_reason":"stop"}]` + usage + `}`
							}
							body = start + "data: " + body + "\n\n"
							if !tc.failure {
								body += "data: [DONE]\n\n"
							}
						}
					}
					response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body))}
					result, apiErr := adaptor.DoResponse(c, response, info)
					if protocol == "responses" {
						require.Nil(t, apiErr, "the official Responses envelope is already sent; do not append a second error")
						assert.Equal(t, http.StatusOK, writer.Code)
						if stream {
							assert.Contains(t, writer.Body.String(), `"sequence_number":2,"response":`+finalBody)
							assert.Contains(t, writer.Body.String(), "event: "+responseEvent)
							assert.NotContains(t, writer.Body.String(), "[DONE]")
						} else {
							assert.JSONEq(t, finalBody, writer.Body.String())
						}
						if tc.failure {
							require.NotNil(t, info.StreamStatus)
							assert.True(t, info.StreamStatus.ResponseFailed())
						}
						if tc.incomplete {
							require.NotNil(t, info.StreamStatus)
							assert.Equal(t, "incomplete", info.StreamStatus.ResponseOutcome())
							assert.Equal(t, "max_output_tokens", info.StreamStatus.OutcomeSnapshot().IncompleteReason)
						}
					} else if tc.failure {
						require.NotNil(t, apiErr)
						assert.NotContains(t, writer.Body.String(), "billing_failure_marker", "the controller owns error emission")
						assert.NotContains(t, writer.Body.String(), "[DONE]", "a failed stream must not become successful")
					} else {
						require.Nil(t, apiErr)
					}
					measured, _ := result.(*dto.Usage)
					if !tc.wantUsage {
						assert.Nil(t, measured, "missing or invalid final usage must not use the 1,200-token estimate or earlier usage")
						return
					}
					require.NotNil(t, measured)
					assert.Equal(t, tc.wantInput, measured.PromptTokens)
					assert.Equal(t, tc.wantOutput, measured.CompletionTokens)
					assert.False(t, common.GetContextKeyBool(c, constant.ContextKeyLocalCountTokens))
					require.NotNil(t, info.ResponsesUsageInfo)
					require.Contains(t, info.ResponsesUsageInfo.BuiltInTools, deepseek.SearchToolPriceKey)
					assert.Equal(t, tc.wantSearch, info.ResponsesUsageInfo.BuiltInTools[deepseek.SearchToolPriceKey].CallCount)
					assert.NotContains(t, info.ResponsesUsageInfo.BuiltInTools, "web_search")
					if tc.failure {
						require.NotNil(t, info.StreamStatus)
						assert.True(t, info.StreamStatus.ResponseFailed())
					}
				})
			}
		}
	}
}

func TestDeepSeekChatBetaRouting(t *testing.T) {
	for _, tc := range []struct {
		name, base, body, path string
		mode                   int
	}{
		{name: "ordinary chat", body: `{"messages":[{"role":"user","content":"hi"}]}`, path: "/v1/chat/completions"},
		{name: "assistant prefix", body: `{"messages":[{"role":"assistant","content":"prefix","prefix":true}]}`, path: "/beta/chat/completions"},
		{name: "explicit false", body: `{"messages":[{"role":"assistant","content":"prefix","prefix":false}]}`, path: "/v1/chat/completions"},
		{name: "strict function", body: `{"tools":[{"type":"function","function":{"name":"lookup","strict":true,"parameters":{"type":"object"}}}]}`, path: "/beta/chat/completions"},
		{name: "non-strict function", body: `{"tools":[{"type":"function","function":{"name":"lookup","strict":false}}]}`, path: "/v1/chat/completions"},
		{name: "configured beta", base: "/beta", body: `{}`, path: "/beta/chat/completions"},
		{name: "FIM", body: `{"prompt":"def f(","suffix":"):"}`, path: "/beta/completions", mode: relayconstant.RelayModeCompletions},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var request dto.GeneralOpenAIRequest
			require.NoError(t, common.UnmarshalJsonStr(tc.body, &request))
			mode := tc.mode
			if mode == 0 {
				mode = relayconstant.RelayModeChatCompletions
			}
			info := &relaycommon.RelayInfo{RelayMode: mode, Request: &request, ChannelMeta: &relaycommon.ChannelMeta{ChannelBaseUrl: "https://api.deepseek.com" + tc.base}}
			endpoint, err := (&deepseek.Adaptor{}).GetRequestURL(info)
			require.NoError(t, err)
			assert.Equal(t, "https://api.deepseek.com"+tc.path, endpoint)
		})
	}
}

func TestDeepSeekChatSafetyMetadataSurvivesFormatting(t *testing.T) {
	previousTimeout := constant.StreamingTimeout
	constant.StreamingTimeout = 30
	t.Cleanup(func() { constant.StreamingTimeout = previousTimeout })
	for _, stream := range []bool{false, true} {
		for _, safetyTokens := range []int{0, 2} {
			t.Run(fmt.Sprintf("stream=%t/safety=%d", stream, safetyTokens), func(t *testing.T) {
				writer := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(writer)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				info := &relaycommon.RelayInfo{
					RelayFormat: types.RelayFormatOpenAI, RelayMode: relayconstant.RelayModeChatCompletions,
					OriginModelName: "deepseek-flash", IsStream: stream, DisablePing: true, ShouldIncludeUsage: true,
					ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, UpstreamModelName: "deepseek-flash"},
				}
				info.ChannelSetting.ForceFormat = true
				adaptor := &deepseek.Adaptor{}
				adaptor.Init(info)
				messageField, contentType := "message", "application/json"
				if stream {
					messageField, contentType = "delta", "text/event-stream"
				}
				body := fmt.Sprintf(`{"id":"test","model":"deepseek-flash","system_fingerprint":"fp-upstream","choices":[{"index":0,%q:{"role":"assistant","content":"","refusal":"image blocked"},"finish_reason":"content_filter"}],"usage":{"prompt_tokens":7,"completion_tokens":5,"total_tokens":12,"completion_tokens_details":{"safety_tokens":%d}}}`, messageField, safetyTokens)
				if stream {
					body = "data: " + body + "\n\ndata: [DONE]\n\n"
				}
				response := &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {contentType}}, Body: io.NopCloser(strings.NewReader(body))}
				usage, apiErr := adaptor.DoResponse(c, response, info)
				require.Nil(t, apiErr)
				measured, ok := usage.(*dto.Usage)
				require.True(t, ok)
				require.NotNil(t, measured)
				assert.Equal(t, 5, measured.CompletionTokens, "safety tokens are included, never charged twice")
				assert.Contains(t, writer.Body.String(), `"system_fingerprint":"fp-upstream"`)
				assert.Contains(t, writer.Body.String(), `"refusal":"image blocked"`)
				assert.Contains(t, writer.Body.String(), fmt.Sprintf(`"safety_tokens":%d`, safetyTokens))
				assert.Contains(t, writer.Body.String(), `"content_filter"`)
			})
		}
	}
}

func TestDeepSeekImageFallbackHonorsEgressRejection(t *testing.T) {
	const source = `export const meta = {apiVersion: 1, key: "ds-image-egress-test", name: "Image egress check", version: "1.0.0", author: {name: "Test"}};
export function egress(ctx, req) {
  if (req.body.messages[0].content[0].image_url.url === "[media:0]" && req.media[0].mimeType === "image/png") {
    return {action: "reject", code: "blocked.inline", message: "Inline images blocked"};
  }
  return {action: "continue"};
}`
	plugin, err := jsplugin.DefaultRegistry.Register(source, jsplugin.Options{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, jsplugin.DefaultRegistry.Unregister(plugin.Meta.Key)) })
	previousInstances, err := common.Marshal(request_plugin_setting.GetInstances())
	require.NoError(t, err)
	t.Cleanup(func() {
		require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{request_plugin_setting.InstancesOption: string(previousInstances)}))
	})
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{
		request_plugin_setting.InstancesOption: `[{"id":"image-egress","name":"Image egress","plugin":"ds-image-egress-test","enabled":true,"global":true}]`,
	}))

	image, err := base64.StdEncoding.DecodeString("iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+j7n8AAAAASUVORK5CYII=")
	require.NoError(t, err)
	var requests, downloads atomic.Int32
	imageServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		_, _ = w.Write(image)
	}))
	defer imageServer.Close()
	fetch := system_setting.GetFetchSetting()
	previousFetch := *fetch
	*fetch = system_setting.FetchSetting{EnableSSRFProtection: true, AllowPrivateIp: true, AllowedPorts: []string{"1-65535"}}
	t.Cleanup(func() { *fetch = previousFetch })
	service.InitHttpClient()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(w, `{"error":{"message":"You have uploaded an unsupported image"}}`)
	}))
	defer upstream.Close()
	payload := fmt.Sprintf(`{"model":"deepseek-flash","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":%q}}]}]}`, imageServer.URL)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
	c.Request.Header.Set("Content-Type", "application/json")
	c.Set("group", "default")
	info := &relaycommon.RelayInfo{
		RelayMode: relayconstant.RelayModeChatCompletions, RelayFormat: types.RelayFormatOpenAI,
		OriginModelName: "deepseek-flash", DisablePing: true,
		ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelBaseUrl: upstream.URL, ApiKey: "synthetic-key", UpstreamModelName: "deepseek-flash"},
	}
	steps, record, ingressErr := requestplugin.Ingress(c, types.RelayFormatOpenAI)
	require.Nil(t, ingressErr)
	info.SetRequestPluginIngress(steps, record)
	require.Nil(t, requestplugin.Egress(c, info, []byte(payload)), "the original URL request passes egress")

	result, err := (&deepseek.Adaptor{}).DoRequest(c, info, strings.NewReader(payload))
	require.Error(t, err)
	assert.Nil(t, result)
	var apiErr *types.NewAPIError
	require.ErrorAs(t, err, &apiErr)
	assert.Equal(t, types.ErrorCodeRequestRejected, apiErr.GetErrorCode())
	assert.Equal(t, http.StatusBadRequest, apiErr.StatusCode)
	assert.True(t, types.IsSkipRetryError(apiErr))
	assert.EqualError(t, err, "Inline images blocked (code: blocked.inline)")
	assert.Equal(t, int32(1), requests.Load(), "egress rejection prevents the fallback HTTP request")
	assert.Equal(t, int32(1), downloads.Load(), "the plugin checks the converted image body")
	require.Len(t, info.RequestPluginSteps, 2)
	for index, action := range []string{"continue", "reject"} {
		assert.Equal(t, "image-egress", info.RequestPluginSteps[index].Instance)
		assert.Equal(t, plugin.Meta.Key, info.RequestPluginSteps[index].Plugin)
		assert.Equal(t, requestplugin.StageEgress, info.RequestPluginSteps[index].Stage)
		assert.Equal(t, action, info.RequestPluginSteps[index].Action)
	}
	require.Len(t, info.RequestPluginRecord, 1)
	assert.Equal(t, plugin.Meta.Key, info.RequestPluginRecord[0].Plugin)
	assert.Equal(t, requestplugin.StageEgress, info.RequestPluginRecord[0].Stage)
	assert.Equal(t, &relaycommon.RequestPluginRejected{Code: "blocked.inline"}, info.RequestPluginRecord[0].Rejected)
}
