package controller

import (
	"bytes"
	"context"
	"encoding/base64"
	"image"
	"image/png"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/QuantumNous/new-api/setting/system_setting"
	"github.com/QuantumNous/new-api/tokenkit"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func withMediaTokenCounting(t testing.TB) {
	t.Helper()
	oldCount, oldMedia, oldNonStream := constant.CountToken, constant.GetMediaToken, constant.GetMediaTokenNotStream
	oldMaxDownload := constant.MaxFileDownloadMB
	fetch := system_setting.GetFetchSetting()
	oldFetch := *fetch
	constant.CountToken, constant.GetMediaToken, constant.GetMediaTokenNotStream = true, true, true
	constant.MaxFileDownloadMB = 32
	fetch.EnableSSRFProtection, fetch.AllowPrivateIp, fetch.AllowedPorts = true, true, []string{"1-65535"}
	fetch.DomainFilterMode, fetch.IpFilterMode = false, false
	fetch.DomainList, fetch.IpList = nil, nil
	service.InitHttpClient()
	t.Cleanup(func() {
		constant.CountToken, constant.GetMediaToken, constant.GetMediaTokenNotStream = oldCount, oldMedia, oldNonStream
		constant.MaxFileDownloadMB = oldMaxDownload
		*fetch = oldFetch
		service.InitHttpClient()
	})
}

func TestEstimateRequestTokenMediaFallback(t *testing.T) {
	withMediaTokenCounting(t)
	var encoded bytes.Buffer
	require.NoError(t, png.Encode(&encoded, image.NewNRGBA(image.Rect(0, 0, 640, 320))))
	var downloads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		assert.Equal(t, http.MethodGet, r.Method)
		switch r.URL.Path {
		case "/ok":
			w.Header().Set("Content-Type", "image/png")
			_, _ = w.Write(encoded.Bytes())
		case "/invalid":
			w.Header().Set("Content-Type", "image/png")
			_, _ = io.WriteString(w, "not an image")
		case "/short":
			w.Header().Set("Content-Length", "100")
			_, _ = io.WriteString(w, "short")
		case "/error":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()
	defaultImage := tokenkit.ImageTokens("gpt-4o", tokenkit.Image{})
	measuredImage := tokenkit.ImageTokens("gpt-4o", tokenkit.Image{Width: 640, Height: 320})
	for _, test := range []struct {
		name, model, detail     string
		paths                   []string
		unknown, strict, cached bool
		wantMedia, wantGets     int
		wantError               bool
	}{
		{name: "remote image avoids download", model: "gpt-4o", paths: []string{"/ok"}, wantMedia: defaultImage},
		{name: "missing remote image avoids download", model: "gpt-4o", paths: []string{"/missing"}, wantMedia: defaultImage},
		{name: "unknown remote file avoids download", model: "gpt-4o", paths: []string{"/missing"}, unknown: true, wantMedia: 4096},
		{name: "fixed model avoids download", model: "deepseek-chat", paths: []string{"/missing"}, wantMedia: tokenkit.ImageTokens("deepseek-chat", tokenkit.Image{})},
		{name: "low detail avoids download", model: "gpt-4o", detail: "low", paths: []string{"/missing"}, wantMedia: tokenkit.ImageTokens("gpt-4o", tokenkit.Image{Detail: "low"})},
		{name: "cached dimensions remain accurate", model: "gpt-4o", paths: []string{"/ok"}, cached: true, wantMedia: measuredImage},
		{name: "cached invalid media falls back", model: "gpt-4o", paths: []string{"/invalid"}, cached: true, wantMedia: defaultImage},
		{name: "mixed cached media preserves successful dimensions", model: "gpt-4o", paths: []string{"/ok", "/invalid"}, cached: true, wantMedia: measuredImage + defaultImage},
		{name: "strict dimensions still download", model: "gpt-4o", paths: []string{"/ok"}, strict: true, wantMedia: measuredImage, wantGets: 1},
		{name: "strict counting still reports unavailable image", model: "gpt-4o", paths: []string{"/missing"}, strict: true, wantGets: 1, wantError: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := downloads.Load()
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
			t.Cleanup(func() { service.CleanupFileSources(c) })
			common.SetContextKey(c, constant.ContextKeyOriginalModel, test.model)
			meta := &types.TokenCountMeta{TokenType: types.TokenTypeTextNumber, CombineText: "keep text", ToolsCount: 2, MessagesCount: 3, NameCount: 1}
			for _, path := range test.paths {
				file := types.NewImageFileMeta(types.NewURLFileSource(server.URL+path), test.detail)
				if test.cached {
					body := encoded.Bytes()
					if path == "/invalid" {
						body = []byte("not an image")
					}
					file.Source.SetCache(types.NewMemoryCachedData(base64.StdEncoding.EncodeToString(body), "image/png", int64(len(body))))
				}
				if test.unknown {
					file.FileType = ""
				}
				meta.Files = append(meta.Files, file)
			}
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI}
			var got int
			var err error
			if test.strict {
				got, err = service.CountRequestToken(c, meta, info)
			} else {
				got, err = service.EstimateRequestToken(c, meta, info)
			}
			if test.wantError {
				require.ErrorContains(t, err, "status code: 404")
			} else {
				require.NoError(t, err)
				assert.Equal(t, len(meta.CombineText)+2*8+3*3+1*3+3+test.wantMedia, got, "media fallback must retain text, message and tool tokens")
				assert.Equal(t, got, common.GetContextKeyInt(c, constant.ContextKeyPromptTokens))
			}
			assert.EqualValues(t, test.wantGets, downloads.Load()-before, "failed media must not be downloaded again")
		})
	}

	t.Run("key routing reuses the completed billing estimate", func(t *testing.T) {
		before := downloads.Load()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		common.SetContextKey(c, constant.ContextKeyOriginalModel, "gpt-4o")
		var request dto.GeneralOpenAIRequest
		require.NoError(t, common.UnmarshalJsonStr(`{"model":"gpt-4o","messages":[{"role":"user","content":[{"type":"text","text":"keep text"},{"type":"image_url","image_url":{"url":"`+server.URL+`/error"}}]}]}`, &request))
		info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, Request: &request}
		meta := request.GetTokenCountMeta()
		input, err := service.EstimateRequestToken(c, meta, info)
		require.NoError(t, err)
		require.EqualValues(t, 0, downloads.Load()-before)
		info.SetEstimatePromptTokens(input)
		info.PricingTokenCountMeta = meta
		estimate, err := service.EstimateKeyRoutingUsage(c, info, &request)
		require.NoError(t, err)
		assert.EqualValues(t, input, estimate.InputTokens)
		assert.EqualValues(t, 0, downloads.Load()-before, "key selection must not repeat the failed download already estimated for billing")
	})

	t.Run("key routing estimates unavailable media with billing counting disabled", func(t *testing.T) {
		previous := constant.CountToken
		constant.CountToken = false
		defer func() { constant.CountToken = previous }()
		before := downloads.Load()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		common.SetContextKey(c, constant.ContextKeyOriginalModel, "gpt-4o")
		info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI}
		info.SetEstimatePromptTokens(77)
		var request dto.GeneralOpenAIRequest
		require.NoError(t, common.UnmarshalJsonStr(`{"model":"gpt-4o","max_tokens":32,"messages":[{"role":"user","content":[{"type":"text","text":"keep text"},{"type":"image_url","image_url":{"url":"`+server.URL+`/error"}}]}]}`, &request))
		estimate, err := service.EstimateKeyRoutingUsage(c, info, &request)
		require.NoError(t, err)
		assert.Greater(t, estimate.InputTokens, int64(defaultImage), "routing must count both text and fallback media even when billing counting is disabled")
		assert.EqualValues(t, 32, estimate.OutputTokens)
		assert.Equal(t, 77, info.GetEstimatePromptTokens(), "routing estimates must not overwrite the billing estimate")
		assert.EqualValues(t, 0, downloads.Load()-before)
		_, err = service.EstimateKeyRoutingUsage(c, info, &request)
		require.NoError(t, err)
		assert.EqualValues(t, 0, downloads.Load()-before, "reusing the routing estimate must not redownload the failed image")
	})

	t.Run("SSRF blocked downloads stay blocked", func(t *testing.T) {
		fetch := system_setting.GetFetchSetting()
		previous := fetch.AllowPrivateIp
		fetch.AllowPrivateIp = false
		defer func() { fetch.AllowPrivateIp = previous }()
		before := downloads.Load()
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		common.SetContextKey(c, constant.ContextKeyOriginalModel, "gpt-4o")
		meta := &types.TokenCountMeta{Files: []*types.FileMeta{types.NewImageFileMeta(types.NewURLFileSource(server.URL+"/ok"), "")}}
		got, err := service.EstimateRequestToken(c, meta, &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI})
		require.NoError(t, err)
		assert.Equal(t, defaultImage+3, got)
		assert.Equal(t, before, downloads.Load(), "fallback must never fetch a rejected target through an unprotected client")
	})
}

func TestEstimateRequestTokenPreservesHardFailures(t *testing.T) {
	withMediaTokenCounting(t)
	for _, name := range []string{"missing metadata", "invalid multipart", "canceled request"} {
		t.Run(name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader("invalid multipart"))
			info := &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI}
			meta := &types.TokenCountMeta{}
			switch name {
			case "missing metadata":
				meta = nil
			case "invalid multipart":
				info.RelayMode = relayconstant.RelayModeAudioTranscription
				c.Request.Header.Set("Content-Type", "multipart/form-data")
			case "canceled request":
				ctx, cancel := context.WithCancel(t.Context())
				cancel()
				c.Request = c.Request.WithContext(ctx)
			}
			_, err := service.EstimateRequestToken(c, meta, info)
			require.Error(t, err)
			if name == "canceled request" {
				assert.ErrorIs(t, err, context.Canceled)
			}
		})
	}
}

func TestRelayMediaEstimateFallbackReachesUpstreamAndSettlesUsage(t *testing.T) {
	require.NoError(t, i18n.Init())
	db := modelManagementDB(t, "sqlite", "")
	require.NoError(t, db.AutoMigrate(&model.Log{}, &model.Token{}, &model.UserSubscription{}, &model.RequestTrace{}))
	withMediaTokenCounting(t)
	oldRetries, oldTrace, oldLogs, oldErrors, oldBatch := common.RetryTimes, common.RequestTraceEnabled, common.LogConsumeEnabled, constant.ErrorLogEnabled, common.BatchUpdateEnabled
	oldGroups := ratio_setting.GroupRatio2JSONString()
	oldPerfMetrics := config.GlobalConfig.ExportAllConfigs()["perf_metrics_setting.enabled"]
	general, quota := operation_setting.GetGeneralSetting(), operation_setting.GetQuotaSetting()
	oldPing, oldQuota := general.PingIntervalEnabled, *quota
	common.RetryTimes, common.RequestTraceEnabled, common.LogConsumeEnabled, constant.ErrorLogEnabled, common.BatchUpdateEnabled = 0, false, true, false, false
	general.PingIntervalEnabled = false
	quota.PreConsumeMultiplier, quota.TrustQuotaUSD = 1, 0
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"perf_metrics_setting.enabled": "false"}))
	t.Cleanup(func() {
		common.RetryTimes, common.RequestTraceEnabled, common.LogConsumeEnabled, constant.ErrorLogEnabled, common.BatchUpdateEnabled = oldRetries, oldTrace, oldLogs, oldErrors, oldBatch
		general.PingIntervalEnabled, *quota = oldPing, oldQuota
		require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(oldGroups))
		require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{"perf_metrics_setting.enabled": oldPerfMetrics}))
	})
	require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1}`))
	require.NoError(t, ratio_setting.UpdateModelRatioByJSONString(`{"gpt-4o":1}`))
	require.NoError(t, ratio_setting.UpdateCompletionRatioByJSONString(`{"gpt-4o":1}`))
	var upstreamCalls atomic.Int32
	captured := make(chan []byte, 1)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/expired.png" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		upstreamCalls.Add(1)
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		select {
		case captured <- body:
		default:
			t.Error("unexpected duplicate upstream request")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"id":"fixture","object":"chat.completion","model":"gpt-4o","choices":[{"index":0,"message":{"role":"assistant","content":"accepted"},"finish_reason":"stop"}],"usage":{"prompt_tokens":37,"completion_tokens":5,"total_tokens":42}}`)
	}))
	defer upstream.Close()
	ch := &model.Channel{Name: "media-fallback", Type: constant.ChannelTypeOpenAI, Key: "synthetic-media-key", Models: "gpt-4o", Group: "default", Status: common.ChannelStatusEnabled, BaseURL: common.GetPointer(upstream.URL)}
	require.NoError(t, ch.Insert())
	for _, test := range []struct {
		name          string
		quota         int
		status        int
		tracePressure bool
	}{
		{"sufficient balance", 1000000, http.StatusOK, false},
		{"trace pressure", 1000000, http.StatusOK, true},
		{"insufficient reservation", 1, http.StatusForbidden, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			user := &model.User{Username: test.name, Group: "default", Status: common.UserStatusEnabled, Quota: test.quota, AffCode: test.name}
			require.NoError(t, db.Create(user).Error)
			var traceStarted, traceRelease chan struct{}
			var releaseTrace sync.Once
			var finishTrace func()
			traceLaunched := false
			if test.tracePressure {
				traceStarted, traceRelease = make(chan struct{}), make(chan struct{})
				oldMax, oldPressure := common.RequestTraceMaxBytes, common.RequestBodyDiskPressure()
				common.RequestTraceEnabled, common.RequestTraceMaxBytes = true, 1024
				common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: 1 << 30})
				t.Cleanup(func() {
					common.RequestTraceEnabled, common.RequestTraceMaxBytes = false, oldMax
					free := uint64(10 << 30)
					if oldPressure {
						free = 1 << 30
					}
					common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: free})
				})
				var started, finished sync.Once
				require.NoError(t, db.Callback().Create().Before("gorm:begin_transaction").Register("test:hold-trace-storage", func(tx *gorm.DB) {
					if tx.Statement.Table == "request_traces" {
						started.Do(func() { close(traceStarted) })
						<-traceRelease
					}
				}))
				finishTrace = func() {
					finished.Do(func() {
						defer releaseTrace.Do(func() { close(traceRelease) })
						if !traceLaunched {
							return
						}
						var log model.Log
						if !assert.NoError(t, db.Where("request_id = ? AND type = ?", "media-"+test.name, model.LogTypeConsume).First(&log).Error) {
							return
						}
						feedContext, stopFeed := context.WithCancel(context.Background())
						defer stopFeed()
						cursor := model.LiveLogCursor()
						model.StartLiveLogFeed(feedContext)
						waitForCommit := func() bool {
							return assert.Eventually(t, func() bool {
								refs, next, reset := model.LiveLogChanges(cursor, user.Id)
								cursor = next
								if reset {
									return false
								}
								for _, ref := range refs {
									if ref.ID == log.Id {
										return true
									}
								}
								return false
							}, 5*time.Second, 10*time.Millisecond, "expected the committed consumption log notification")
						}
						// Publish settlement first; the later notification proves trace
						// persistence finished its database-type reads before cleanup.
						settled := waitForCommit()
						releaseTrace.Do(func() { close(traceRelease) })
						if settled {
							waitForCommit()
						}
					})
				}
				t.Cleanup(func() {
					finishTrace()
					require.NoError(t, db.Callback().Create().Remove("test:hold-trace-storage"))
				})
			}
			beforeCalls := upstreamCalls.Load()
			token := &model.Token{UserId: user.Id, Key: "synthetic-media-" + test.name, Name: "fixture", RemainQuota: 1000000}
			require.NoError(t, db.Create(token).Error)
			c, recorder := probeRoutingContext(ch.Models, "default")
			defer service.CleanupFileSources(c)
			defer common.CleanupBodyStorage(c)
			prompt := "keep this prompt"
			if test.tracePressure {
				prompt += strings.Repeat("x", 4096)
			}
			payload := `{"model":"gpt-4o","stream":false,"messages":[{"role":"user","content":[{"type":"text","text":"` + prompt + `"},{"type":"image_url","image_url":{"url":"` + upstream.URL + `/expired.png","detail":"high"}}]}]}`
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
			c.Request.Header.Set("Content-Type", "application/json")
			common.SetContextKey(c, constant.ContextKeyUserId, user.Id)
			common.SetContextKey(c, constant.ContextKeyTokenGroup, "default")
			common.SetContextKey(c, constant.ContextKeyTokenId, token.Id)
			common.SetContextKey(c, constant.ContextKeyTokenKey, token.Key)
			common.SetContextKey(c, constant.ContextKeyUserSetting, dto.UserSetting{BillingPreference: "wallet_only"})
			c.Set("username", user.Username)
			c.Set(common.RequestIdKey, "media-"+test.name)
			var paced atomic.Int64
			common.SetContextKey(c, constant.ContextKeyPacedSpend, &paced)
			require.Nil(t, middleware.SetupContextForSelectedChannel(c, ch, ch.Models))
			traceLaunched = test.tracePressure
			Relay(c, types.RelayFormatOpenAI)
			require.Equal(t, test.status, recorder.Code, recorder.Body.String())
			var after model.User
			require.NoError(t, db.First(&after, user.Id).Error)
			assert.EqualValues(t, test.quota-after.Quota, paced.Load(), "only the amount posted to the wallet is visible to the pacer, regardless of trace availability")
			if test.status != http.StatusOK {
				assert.Equal(t, beforeCalls, upstreamCalls.Load(), "media fallback must not bypass the balance reservation")
				assert.Equal(t, test.quota, after.Quota)
				return
			}
			assert.EqualValues(t, 1, upstreamCalls.Load()-beforeCalls)
			var original, received map[string]any
			require.NoError(t, common.UnmarshalJsonStr(payload, &original))
			require.NoError(t, common.Unmarshal(<-captured, &received))
			assert.Equal(t, original["messages"], received["messages"], "fallback must forward the original text and image URL")
			var response struct {
				Usage dto.Usage `json:"usage"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			assert.Equal(t, 37, response.Usage.PromptTokens)
			assert.Equal(t, 5, response.Usage.CompletionTokens)
			assert.Equal(t, test.quota-42, after.Quota, "the provider's real usage must replace the larger image estimate at settlement")
			var log model.Log
			require.NoError(t, db.Where("request_id = ? AND type = ?", "media-"+test.name, model.LogTypeConsume).First(&log).Error)
			assert.Equal(t, 37, log.PromptTokens)
			assert.Equal(t, 5, log.CompletionTokens)
			assert.Equal(t, 42, log.Quota)
			if test.tracePressure {
				select {
				case <-traceStarted:
				case <-time.After(5 * time.Second):
					t.Fatal("trace persistence did not reach the blocked storage callback")
				}
				select {
				case <-traceRelease:
					t.Fatal("trace persistence must remain blocked while response and billing already completed")
				default:
				}
				finishTrace()
				var traces []model.RequestTrace
				require.NoError(t, db.Where("request_id = ?", "media-"+test.name).Find(&traces).Error)
				require.Len(t, traces, 4)
				for _, trace := range traces {
					assert.True(t, trace.Truncated, "diagnostic truncation must not change billing or forwarded bytes")
				}
			}
		})
	}
}

func TestCountClaudeTokensReturnsInputTokensWhenRelayCountingDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	originalCountToken := constant.CountToken
	constant.CountToken = false
	t.Cleanup(func() {
		constant.CountToken = originalCountToken
	})

	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/count_tokens?beta=true",
		strings.NewReader(`{
			"model":"gemini-3.6-flash",
			"messages":[{"role":"user","content":"count this prompt"}],
			"tools":[{"name":"lookup","description":"Look up a value","input_schema":{"type":"object","properties":{"query":{"type":"string"}}}}]
		}`),
	)
	ctx.Request.Header.Set("Content-Type", "application/json")
	common.SetContextKey(ctx, constant.ContextKeyOriginalModel, "gemini-3.6-flash")

	CountClaudeTokens(ctx)

	require.Equal(t, http.StatusOK, recorder.Code)
	var response struct {
		InputTokens int `json:"input_tokens"`
	}
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
	assert.Positive(t, response.InputTokens)
}

func TestCountClaudeTokensRejectsMissingMessages(t *testing.T) {
	gin.SetMode(gin.TestMode)
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(
		http.MethodPost,
		"/v1/messages/count_tokens",
		strings.NewReader(`{"model":"gemini-3.6-flash"}`),
	)
	ctx.Request.Header.Set("Content-Type", "application/json")

	CountClaudeTokens(ctx)

	require.Equal(t, http.StatusBadRequest, recorder.Code)
	var response struct {
		Type  string `json:"type"`
		Error struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"error"`
	}
	require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
	assert.Equal(t, "error", response.Type)
	assert.Equal(t, "invalid_request_error", response.Error.Type)
	assert.Contains(t, response.Error.Message, "messages")
}

func BenchmarkEstimateRequestTokenRemoteMedia(b *testing.B) {
	withMediaTokenCounting(b)
	gin.SetMode(gin.TestMode)
	var encoded bytes.Buffer
	require.NoError(b, png.Encode(&encoded, image.NewNRGBA(image.Rect(0, 0, 640, 320))))
	var downloads atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		downloads.Add(1)
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write(encoded.Bytes())
	}))
	defer server.Close()
	b.ReportAllocs()
	for b.Loop() {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		common.SetContextKey(c, constant.ContextKeyOriginalModel, "gpt-4o")
		meta := &types.TokenCountMeta{TokenType: types.TokenTypeTextNumber, CombineText: "image prompt", Files: []*types.FileMeta{types.NewImageFileMeta(types.NewURLFileSource(server.URL+"/image.png"), "")}}
		_, err := service.EstimateRequestToken(c, meta, &relaycommon.RelayInfo{RelayFormat: types.RelayFormatOpenAI, IsStream: true})
		if err != nil {
			b.Fatal(err)
		}
		service.CleanupFileSources(c)
	}
	b.ReportMetric(float64(downloads.Load())/float64(b.N), "image_fetch/op")
}
