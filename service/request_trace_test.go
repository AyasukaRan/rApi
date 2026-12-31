package service

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"gorm.io/gorm"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTraceHandoffDurableReplay(t *testing.T) {
	_, logDB := taskSettlementDatabase(t)
	require.NoError(t, model.MigrateRequestTraces())
	t.Setenv("SATELLITE_ROLE", "satellite")
	require.NoError(t, model.MigrateSatelliteLogSync())
	t.Cleanup(func() {
		require.NoError(t, logDB.Migrator().DropTable(&model.RequestTrace{}, &model.RequestTracePayloadChunk{}, &model.SatelliteLogOutbox{}))
	})
	previousComponent, previousNode := common.AppComponent, common.NodeName
	previousUpload := putTraceHandoffObject
	common.AppComponent, common.NodeName = common.ComponentGateway, "trace-test"
	t.Cleanup(func() {
		common.AppComponent, common.NodeName, putTraceHandoffObject = previousComponent, previousNode, previousUpload
	})
	for _, role := range []string{"primary", "satellite"} {
		t.Run(role, func(t *testing.T) {
			t.Setenv("SATELLITE_ROLE", role)
			directory := t.TempDir()
			t.Setenv("TRACE_HANDOFF_DIR", directory)
			require.NoError(t, InitTraceHandoff())
			secret := "sk-handoff-private-value"
			body := `{"model":"model-a","messages":[{"role":"user","content":"` + strings.Repeat("history ", 6000) + secret + `"}],"note":"\u0073k-handoff-private-value"}`
			source := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader(body))}
			media := []byte{'P', 'N', 'G', 0, 1, 2, 3}
			object := newTraceObjectBuffer(1024)
			object.Write(media)
			client := "fixture-client"
			traceID := "handoff-" + role
			userID := 41
			if role == "satellite" {
				userID = 42
			}
			job := traceWriteJob{userID: userID, secrets: []string{secret}, legs: []*traceLeg{
				{record: &model.RequestTrace{TraceId: traceID, Seq: 0, CreatedAt: time.Now().Unix(), Direction: model.TraceDirectionClientRequest, Format: "openai", Method: http.MethodPost, Url: "/v1/chat/completions?key=" + secret, Headers: `{"Authorization":["[REDACTED]"],"X-Note":["` + secret + `"]}`, ConversationClient: &client, ConversationModel: "original-model"}},
				{object: object, objectContentType: "image/png", record: &model.RequestTrace{TraceId: traceID, Seq: 1, CreatedAt: time.Now().Unix(), Direction: model.TraceDirectionClientResponse, Status: 200}},
			}}
			job.legs[0].retainBody("application/json", int64(len(body)), func() (io.ReadCloser, error) { return source, nil })
			assert.Zero(t, source.reads, "source remains deferred before the writer runs")
			uploads := 0
			failUpload := true
			putTraceHandoffObject = func(ctx context.Context, key, contentType string, size int64, reader io.Reader) error {
				assert.NoError(t, ctx.Err())
				assert.Equal(t, "traces/"+traceID+"/1-client_response", key)
				assert.Equal(t, "image/png", contentType)
				assert.EqualValues(t, len(media), size)
				data, err := io.ReadAll(reader)
				require.NoError(t, err)
				assert.Equal(t, media, data, "binary payload must keep its exact format")
				if failUpload {
					return errors.New("synthetic object outage")
				}
				uploads++
				return nil
			}
			q := traceWriteQueue{jobs: make(chan traceWriteJob, traceSmallJobs+traceLargeJobs), persist: (*traceWriteJob).persist}
			require.True(t, q.submit(job))
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, q.drain(ctx), "gateway drain must wait until the handoff is durable")
			assert.Positive(t, source.reads, "gateway handoff must materialize its deferred source")
			assert.Equal(t, 1, source.closes, "handoff must close its retained reader exactly once")
			files, err := filepath.Glob(filepath.Join(directory, "*.ready"))
			require.NoError(t, err)
			require.Len(t, files, 1)
			data, err := os.ReadFile(filepath.Join(files[0], "manifest.json"))
			require.NoError(t, err)
			var envelope model.TraceHandoff
			require.NoError(t, common.Unmarshal(data, &envelope))
			require.Len(t, envelope.Parts, 2)
			legs := make([]model.TraceHandoffLeg, len(envelope.Parts))
			for i, part := range envelope.Parts {
				data, err := os.ReadFile(filepath.Join(files[0], part.Name))
				require.NoError(t, err)
				assert.NotContains(t, string(data), secret)
				assert.NotContains(t, string(data), `\u0073k-handoff-private-value`)
				assert.NotContains(t, string(data), `"secrets"`)
				require.NoError(t, common.Unmarshal(data, &legs[i]))
			}
			assert.Equal(t, &client, legs[0].Trace().ConversationClient)
			assert.Equal(t, "original-model", legs[0].Trace().ConversationModel)
			var count int64
			require.NoError(t, logDB.Model(&model.RequestTrace{}).Where("trace_id = ?", traceID).Count(&count).Error)
			assert.Zero(t, count, "stopped trace worker must leave gateway capture queued without SQL writes")
			assert.Zero(t, uploads)

			// A producer crash after the complete manifest but before rename is recoverable.
			temporary := strings.TrimSuffix(files[0], ".ready") + "-recovery.tmp"
			require.NoError(t, os.Rename(files[0], temporary))
			require.NoError(t, model.ProcessTraceHandoffs(t.Context(), func(context.Context, model.TraceHandoff, string, string, func(int) (model.TraceHandoffLeg, error)) error {
				t.Error("recovery must verify and publish before persistence")
				return errors.New("unexpected early persistence")
			}))
			_, err = os.Stat(files[0])
			require.NoError(t, err)

			var chunksBefore, outboxInitial int64
			require.NoError(t, logDB.Model(&model.RequestTracePayloadChunk{}).Count(&chunksBefore).Error)
			require.NoError(t, logDB.Model(&model.SatelliteLogOutbox{}).Count(&outboxInitial).Error)
			require.Error(t, model.ProcessTraceHandoffs(t.Context(), persistTraceHandoff))
			require.NoError(t, logDB.Model(&model.RequestTrace{}).Where("trace_id = ?", traceID).Count(&count).Error)
			assert.Zero(t, count, "failure on the second leg must roll back the first leg")
			require.NoError(t, logDB.Model(&model.SatelliteLogReceipt{}).Where("kind = ? AND source_id = ?", "trace_handoff", strings.TrimSuffix(filepath.Base(files[0]), ".ready")).Count(&count).Error)
			assert.Zero(t, count, "failed persistence must not leave an acknowledgement")
			require.NoError(t, logDB.Model(&model.RequestTracePayloadChunk{}).Count(&count).Error)
			assert.Equal(t, chunksBefore, count)
			require.NoError(t, logDB.Model(&model.SatelliteLogOutbox{}).Count(&count).Error)
			assert.Equal(t, outboxInitial, count)
			failUpload = false
			ackLost := errors.New("synthetic acknowledgement loss")
			err = model.ProcessTraceHandoffs(t.Context(), func(ctx context.Context, h model.TraceHandoff, id, digest string, load func(int) (model.TraceHandoffLeg, error)) error {
				if err := persistTraceHandoff(ctx, h, id, digest, load); err != nil {
					return err
				}
				return ackLost
			})
			require.ErrorIs(t, err, ackLost)
			_, err = os.Stat(files[0])
			require.NoError(t, err, "SQL committed but lost ACK must retain the bundle")
			var outboxBefore int64
			require.NoError(t, logDB.Model(&model.SatelliteLogOutbox{}).Count(&outboxBefore).Error)
			if role == "satellite" {
				assert.Greater(t, outboxBefore, outboxInitial+2, "chunks and trace rows require durable satellite delivery")
				var events []model.SatelliteLogOutbox
				require.NoError(t, logDB.Where("kind = ?", "trace").Find(&events).Error)
				require.Len(t, events, 2)
				for _, event := range events {
					var metadata struct {
						PayloadUserID int `json:"payload_user_id"`
					}
					require.NoError(t, common.UnmarshalJsonStr(event.Payload, &metadata))
					assert.Equal(t, userID, metadata.PayloadUserID)
				}
			}
			require.NoError(t, model.ProcessTraceHandoffs(t.Context(), persistTraceHandoff), "a restarted worker must replay safely")
			_, err = os.Stat(files[0])
			assert.ErrorIs(t, err, os.ErrNotExist)
			rows, err := model.GetRequestTraces(traceID)
			require.NoError(t, err)
			require.Len(t, rows, 2)
			assert.Equal(t, legs[0].Record.Body, rows[0].Body)
			assert.False(t, rows[0].Truncated)
			assert.EqualValues(t, len(body), rows[0].BodySize)
			assert.Equal(t, &client, rows[0].ConversationClient)
			assert.Equal(t, "model-a", rows[0].ConversationModel)
			assert.NotEmpty(t, rows[0].ConversationKey)
			assert.NotContains(t, rows[0].ConversationTitle, secret)
			assert.Equal(t, "traces/"+traceID+"/1-client_response", rows[1].ObjectKey)
			assert.Equal(t, 1, uploads, "committed receipt must prevent repeated object upload")
			var outboxAfter int64
			require.NoError(t, logDB.Model(&model.SatelliteLogOutbox{}).Count(&outboxAfter).Error)
			assert.Equal(t, outboxBefore, outboxAfter, "replay must not duplicate satellite events")
			legs[0].Record.Body += " conflicting content"
			require.NoError(t, model.PublishTraceHandoff(t.Context(), envelope, len(legs), func(index int) (model.TraceHandoffLeg, error) { return legs[index], nil }))
			require.Error(t, model.ProcessTraceHandoffs(t.Context(), persistTraceHandoff), "same trace identity with different payload must not be acknowledged")
			_, err = os.Stat(files[0])
			require.NoError(t, err)
			require.NoError(t, logDB.Model(&model.RequestTrace{}).Where("trace_id = ?", traceID).Count(&count).Error)
			assert.EqualValues(t, 2, count)
		})
	}
}

func TestTraceHandoffRejectsUnsafeFilesAndKeepsFailures(t *testing.T) {
	previousComponent, previousNode := common.AppComponent, common.NodeName
	common.AppComponent, common.NodeName = common.ComponentGateway, "trace-test"
	t.Cleanup(func() { common.AppComponent, common.NodeName = previousComponent, previousNode })
	t.Setenv("TRACE_HANDOFF_DIR", "")
	require.Error(t, InitTraceHandoff())
	directory := t.TempDir()
	t.Setenv("TRACE_HANDOFF_DIR", directory)
	require.NoError(t, InitTraceHandoff())
	buffer := newTraceCaptureBuffer(1024)
	buffer.Write([]byte("safe text"))
	object := newTraceObjectBuffer(1024)
	object.Write([]byte("binary-credential-secret"))
	job := traceWriteJob{secrets: []string{"credential-secret"}, legs: []*traceLeg{
		{buffer: buffer, record: &model.RequestTrace{TraceId: "handoff-safe", Seq: 0, CreatedAt: time.Now().Unix(), Direction: model.TraceDirectionClientRequest}},
		{object: object, objectContentType: "audio/mpeg", record: &model.RequestTrace{TraceId: "handoff-safe", Seq: 1, CreatedAt: time.Now().Unix(), Direction: model.TraceDirectionClientResponse}},
	}}
	defer job.close()
	load := func(index int) (model.TraceHandoffLeg, error) { return prepareTraceHandoffLeg(&job, index) }
	leg, err := load(1)
	require.NoError(t, err)
	assert.Empty(t, leg.Object, "known credentials must not reach the persistent media file")
	assert.True(t, leg.Record.Truncated)
	envelope := model.TraceHandoff{Version: 1, Node: common.NodeName, TraceID: "handoff-safe"}
	t.Setenv("TRACE_HANDOFF_MAX_BYTES", "1")
	require.ErrorContains(t, model.PublishTraceHandoff(t.Context(), envelope, len(job.legs), load), "capacity")
	t.Setenv("TRACE_HANDOFF_MAX_BYTES", "1048576")
	require.NoError(t, model.PublishTraceHandoff(t.Context(), envelope, len(job.legs), load))
	files, err := filepath.Glob(filepath.Join(directory, "*.ready"))
	require.NoError(t, err)
	require.Len(t, files, 1)
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, model.ProcessTraceHandoffs(canceled, persistTraceHandoff), context.Canceled)
	previousLogDB := model.LOG_DB
	model.LOG_DB = nil
	err = model.ProcessTraceHandoffs(t.Context(), persistTraceHandoff)
	model.LOG_DB = previousLogDB
	require.Error(t, err)
	_, err = os.Stat(files[0])
	require.NoError(t, err, "database failure must retain the queued bundle")
	bad := filepath.Join(directory, strings.Repeat("a", 64)+".ready")
	require.NoError(t, os.Mkdir(bad, 0700))
	require.NoError(t, os.WriteFile(filepath.Join(bad, "manifest.json"), []byte("invalid JSON"), 0600))
	outside := filepath.Join(t.TempDir(), "untouched")
	require.NoError(t, os.WriteFile(outside, []byte("outside-secret"), 0600))
	link := filepath.Join(directory, strings.Repeat("b", 64)+".ready")
	require.NoError(t, os.Symlink(filepath.Dir(outside), link))
	processed := 0
	err = model.ProcessTraceHandoffs(t.Context(), func(_ context.Context, h model.TraceHandoff, _, _ string, read func(int) (model.TraceHandoffLeg, error)) error {
		assert.Equal(t, "handoff-safe", h.TraceID)
		for i := range h.Parts {
			_, err := read(i)
			require.NoError(t, err)
		}
		processed++
		return nil
	})
	require.Error(t, err, "malformed files are reported, never silently removed")
	assert.Equal(t, 1, processed, "invalid files must not block a valid queued capture")
	_, err = os.Stat(bad)
	require.NoError(t, err)
	_, err = os.Lstat(link)
	require.NoError(t, err)
	data, err := os.ReadFile(outside)
	require.NoError(t, err)
	assert.Equal(t, "outside-secret", string(data))
}

func TestTraceHandoffDrainCanWaitAfterDeadline(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	q := traceWriteQueue{jobs: make(chan traceWriteJob, traceSmallJobs+traceLargeJobs), persist: func(*traceWriteJob) {
		close(started)
		<-release
	}}
	job := traceWriteJob{legs: []*traceLeg{{record: &model.RequestTrace{TraceId: "drain-pending"}}}}
	require.True(t, q.submit(job))
	<-started
	expired, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, q.drain(expired), context.Canceled)
	select {
	case <-q.drained:
		t.Fatal("a deadline must not mark an accepted pending trace as persisted")
	default:
	}
	assert.False(t, q.submit(job), "retiring gateway must not admit new trace jobs")
	releaseOnce.Do(func() { close(release) })
	require.NoError(t, q.drain(t.Context()), "split shutdown can wait again without discarding pending work")
	require.NoError(t, q.drain(t.Context()), "completed drain remains idempotent")
}

type observedTraceReader struct {
	io.ReadCloser
	reads  int
	closes int
}

func (r *observedTraceReader) Read(p []byte) (int, error) {
	r.reads++
	return r.ReadCloser.Read(p)
}

func (r *observedTraceReader) Close() error {
	r.closes++
	return r.ReadCloser.Close()
}

func TestTraceCancellationTracksDelivery(t *testing.T) {
	for _, tc := range []struct {
		name                          string
		before, stream, failure, keep bool
	}{
		{name: "client closed after reading content length"},
		{name: "cancelled before response", before: true, keep: true},
		{name: "late cancellation after terminal event", stream: true},
		{name: "upstream failure followed by complete reply", failure: true, keep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			c.Request = httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/chat/completions", nil)
			ref := &traceReference{id: "test"}
			collector := &requestTraceCollector{traceId: ref.id, reference: ref, clientTo: newTraceCaptureBuffer(1024)}
			c.Set(requestTraceContextKey, collector)
			c.Set(requestTraceIdContextKey, ref)
			c.Writer = &traceResponseWriter{ResponseWriter: c.Writer, collector: collector}
			t.Cleanup(collector.clientTo.Close)
			if tc.before {
				cancel()
			}
			if tc.failure {
				CaptureUpstreamResponse(c, nil, &http.Response{StatusCode: 503})
			}
			var stream *relaycommon.StreamStatus
			if tc.stream {
				stream = relaycommon.NewStreamStatus()
				stream.SetEndReason(relaycommon.StreamEndReasonDone, nil)
				stream.MarkCompleted()
			} else {
				IOCopyBytesGracefully(c, nil, []byte("full response"))
			}
			cancel()
			MarkRequestPolicySuccess(c, stream)
			assert.Equal(t, tc.keep, RequestTraceId(c) != "")
			if !tc.keep {
				FinishRequestTrace(c)
				assert.Empty(t, RequestTraceId(c))
			}
		})
	}
}

func TestGlobalErrorOnlyTraces(t *testing.T) {
	previous, previousErrorsOnly := common.RequestTraceEnabled, common.RequestTraceErrorsOnlyEnabled.Load()
	common.RequestTraceEnabled = true
	common.RequestTraceErrorsOnlyEnabled.Store(true)
	t.Cleanup(func() {
		common.RequestTraceEnabled = previous
		common.RequestTraceErrorsOnlyEnabled.Store(previousErrorsOnly)
	})
	for _, role := range []string{"primary", "satellite"} {
		t.Run(role, func(t *testing.T) {
			t.Setenv("SATELLITE_ROLE", role)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/chat/completions", nil)
			require.NotEmpty(t, BeginRequestTrace(c, "openai"))
			IOCopyBytesGracefully(c, nil, []byte("ok"))
			MarkRequestPolicySuccess(c, nil)
			FinishRequestTrace(c)
			assert.Empty(t, RequestTraceId(c))
			c, _ = gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/responses", nil)
			id := BeginRequestTrace(c, "openai")
			require.NotEmpty(t, id)
			collector := traceCollectorFrom(c)
			t.Cleanup(collector.clientTo.Close)
			assert.Empty(t, RequestTraceId(c))
			recordTraceRejection(c, types.InitOpenAIError("upstream_error", 502))
			MarkRequestPolicySuccess(c, nil)
			assert.Equal(t, id, RequestTraceId(c), "an eventual successful retry cannot discard a prior failure")
		})
	}
}

func TestTraceLimitRejectionKeepsRealFailures(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		status                         int
		code                           types.ErrorCode
		upstream, previous, full, keep bool
	}{
		{name: "daily limit", status: 403, code: "daily_billing_limit"},
		{name: "channel daily limit", status: 403, code: "channel_daily_billing_limit"},
		{name: "billing queue timeout", status: 429, code: "user_billing_queue_busy", keep: true},
		{name: "minute limit", status: 429, code: "user_minute_billing_limit_exceeded"},
		{name: "full tracing", status: 403, code: "daily_billing_limit", full: true, keep: true},
		{name: "quota service unavailable", status: 503, code: "daily_billing_limit", keep: true},
		{name: "upstream with same code", status: 403, code: "daily_billing_limit", upstream: true, keep: true},
		{name: "provider error", status: 429, code: "insufficient_quota", upstream: true, keep: true},
		{name: "earlier upstream failure", status: 403, code: "daily_billing_limit", previous: true, keep: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/v1/chat/completions", nil)
			ref := &traceReference{id: "limit-test"}
			ref.keep.Store(tc.full)
			collector := &requestTraceCollector{traceId: ref.id, reference: ref, clientTo: newTraceCaptureBuffer(1024)}
			c.Set(requestTraceContextKey, collector)
			c.Set(requestTraceIdContextKey, ref)
			t.Cleanup(collector.clientTo.Close)
			if tc.previous {
				CaptureUpstreamResponse(c, nil, &http.Response{StatusCode: 502})
			}
			err := types.NewErrorWithStatusCode(errors.New("local"), tc.code, tc.status, types.ErrOptionWithNoRecordErrorLog())
			if tc.upstream {
				err = types.InitOpenAIError(tc.code, tc.status, types.ErrOptionWithNoRecordErrorLog())
			}
			RecordRequestPolicyTermination(c, err)
			RecordRelayErrorLog(c, 0, err, nil)
			c.Status(tc.status)
			require.Equal(t, tc.keep, RequestTraceId(c) != "")
			if !tc.keep {
				FinishRequestTrace(c)
				assert.Empty(t, RequestTraceId(c))
			}
		})
	}
}

func TestTraceDiscardClosesUnreadBodiesAfterSuccessfulRelay(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	src := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader("private input"))}
	req, err := http.NewRequest(http.MethodPost, "https://upstream.example", strings.NewReader("private input"))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.GetBody = func() (io.ReadCloser, error) { return src, nil }
	collector := &requestTraceCollector{reference: &traceReference{}, clientTo: newTraceCaptureBuffer(1024)}
	c.Set(requestTraceContextKey, collector)
	CaptureUpstreamRequest(c, nil, req)
	_, err = c.Writer.WriteString("ok")
	require.NoError(t, err)
	FinishRequestTrace(c)
	assert.Zero(t, src.reads)
	assert.Equal(t, 1, src.closes)
}

func TestTraceRequestCaptureDefersReadsAndPreservesBodyOwnership(t *testing.T) {
	previousConfig := common.GetDiskCacheConfig()
	previousMax := common.RequestTraceMaxBytes
	common.RequestTraceMaxBytes = 4 << 20
	t.Cleanup(func() {
		common.SetDiskCacheConfig(previousConfig)
		common.RequestTraceMaxBytes = previousMax
	})
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	driver, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.Close()) })
	require.NoError(t, db.AutoMigrate(&model.RequestTrace{}))
	previousDB := model.LOG_DB
	model.LOG_DB = db
	t.Cleanup(func() { model.LOG_DB = previousDB })
	payload := `{"model":"test-model","messages":[{"role":"user","content":"independent body"}]}`
	for _, disk := range []bool{false, true} {
		t.Run(strconv.FormatBool(disk), func(t *testing.T) {
			common.SetDiskCacheConfig(common.DiskCacheConfig{Enabled: disk, ThresholdMB: 0, MaxSizeMB: 16, Path: t.TempDir()})
			storage, err := common.CreateBodyStorage([]byte(payload))
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, storage.Close()) })
			require.Equal(t, disk, storage.IsDisk())
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(payload))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Set(common.KeyBodyStorage, storage)
			collector := &requestTraceCollector{traceId: "deferred-" + strconv.FormatBool(disk)}
			c.Set(requestTraceContextKey, collector)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, payload, string(body))
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(upstream.Close)
			req, err := http.NewRequest(http.MethodPost, upstream.URL, strings.NewReader(payload))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			var reader *observedTraceReader
			opens := 0
			req.GetBody = func() (io.ReadCloser, error) {
				opens++
				independent, err := storage.NewReader()
				if err != nil {
					return nil, err
				}
				reader = &observedTraceReader{ReadCloser: independent}
				return reader, nil
			}
			CaptureUpstreamRequest(c, nil, req)
			require.NotNil(t, reader)
			assert.Zero(t, reader.reads, "capture must not scan a body before upstream starts")
			assert.Equal(t, 1, opens)
			response, err := upstream.Client().Do(req)
			require.NoError(t, err)
			require.NoError(t, response.Body.Close())
			assert.Equal(t, http.StatusOK, response.StatusCode)
			assert.Zero(t, reader.reads, "transport uses its original body while diagnostics stay deferred")
			client := collector.clientRequestLeg(c)
			client.record.Seq = 1
			common.CleanupBodyStorage(c)
			job := traceWriteJob{legs: append(collector.legs, client)}
			job.persist()
			job.close()
			assert.Positive(t, reader.reads)
			assert.Equal(t, 1, reader.closes, "retained reader must close exactly once")
			var records []model.RequestTrace
			require.NoError(t, db.Where("trace_id = ?", collector.traceId).Order("seq").Find(&records).Error)
			require.Len(t, records, 2)
			for _, record := range records {
				assert.Equal(t, payload, record.Body)
				assert.False(t, record.Truncated)
			}
		})
	}
}

func TestTraceUnknownLengthDoesNotStarveCaptureOrChangeRequest(t *testing.T) {
	previous := common.GetDiskCacheConfig()
	config := previous
	config.Path = t.TempDir()
	common.SetDiskCacheConfig(config)
	t.Cleanup(func() { common.SetDiskCacheConfig(previous) })
	for _, test := range []struct {
		name      string
		length    int64
		payload   string
		truncated bool
	}{
		{"unknown", -1, "original request", true},
		{"zero means unknown for nonempty body", 0, "original request", true},
		{"known empty", 0, "", false},
		{"body cannot fit trace queue", traceLargeQueueBytes, "original request", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				assert.Equal(t, test.payload, string(body))
				w.WriteHeader(http.StatusOK)
			}))
			t.Cleanup(upstream.Close)
			req, err := http.NewRequest(http.MethodPost, upstream.URL, strings.NewReader(test.payload))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			req.ContentLength = test.length
			opens := 0
			req.GetBody = func() (io.ReadCloser, error) {
				opens++
				return io.NopCloser(strings.NewReader(test.payload)), nil
			}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			collector := &requestTraceCollector{}
			c.Set(requestTraceContextKey, collector)
			CaptureUpstreamRequest(c, nil, req)
			job := traceWriteJob{legs: collector.legs}
			t.Cleanup(job.close)
			assert.Zero(t, opens, "unknown capture must not retain a reader; known empty bodies need no read")
			require.Len(t, collector.legs, 1)
			body, size, truncated := collector.legs[0].buffer.Payload()
			if test.length >= traceLargeQueueBytes {
				assert.NotContains(t, body, test.payload)
				assert.Contains(t, body, strconv.FormatInt(test.length, 10)+" bytes elided")
				assert.Equal(t, test.length, size)
				forwarded, err := io.ReadAll(req.Body)
				require.NoError(t, err)
				assert.Equal(t, test.payload, string(forwarded))
				require.NoError(t, req.Body.Close())
			} else {
				assert.Empty(t, body)
				assert.Zero(t, size)
				response, err := upstream.Client().Do(req)
				require.NoError(t, err)
				require.NoError(t, response.Body.Close())
				assert.Equal(t, http.StatusOK, response.StatusCode)
			}
			assert.Equal(t, test.truncated, truncated)
			// Keep the unknown capture alive while a normal large trace is collected.
			payload := strings.Repeat("normal capture", 128<<10)
			normal := newTraceCaptureBuffer(4 << 20)
			t.Cleanup(normal.Close)
			normal.Write([]byte(payload))
			complete, ok := normal.CompletePayload()
			require.True(t, ok)
			assert.Equal(t, payload, complete)
			spool := normal.spool
			normal.Close()
			if spool != nil {
				<-spool.cleaned
			}
		})
	}
}

func TestTraceSlowSpoolDoesNotDelayResponseOrCleanup(t *testing.T) {
	buffer := newTraceCaptureBuffer(4 << 20)
	buffer.Write([]byte("HEAD"))
	require.True(t, requestTraceSpools.reserve())
	spool := &traceSpool{tracker: &requestTraceSpools, chunks: make(chan []byte, 1), done: make(chan struct{}), release: make(chan struct{}), cleaned: make(chan struct{})}
	buffer.spool = spool
	require.True(t, spool.enqueue([]byte("HEAD")))
	unblock := make(chan struct{})
	go func() { <-unblock; spool.run() }()
	t.Cleanup(func() { buffer.Close(); close(unblock); <-spool.cleaned })
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	collector := &requestTraceCollector{clientTo: buffer}
	writer := &traceResponseWriter{ResponseWriter: c.Writer, collector: collector}
	payload := strings.Repeat("x", 2<<20) + "TAIL"
	n, err := writer.Write([]byte(payload))
	require.NoError(t, err)
	assert.Equal(t, len(payload), n)
	assert.Equal(t, payload, recorder.Body.String(), "a blocked diagnostic consumer cannot hold client bytes")
	preview, size, truncated := buffer.Payload()
	assert.True(t, truncated)
	assert.EqualValues(t, len(payload)+4, size)
	assert.True(t, strings.HasPrefix(preview, "HEAD"))
	assert.True(t, strings.HasSuffix(preview, "TAIL"))
	buffer.Close()
	select {
	case <-spool.cleaned:
		t.Fatal("spool worker was meant to stay blocked until cleanup")
	default:
	}
}

func TestTraceSpoolShutdownWaitsForCleanupAndRejectsNewCaptures(t *testing.T) {
	previous := common.GetDiskCacheConfig()
	config := previous
	config.Path = t.TempDir()
	common.SetDiskCacheConfig(config)
	t.Cleanup(func() { common.SetDiskCacheConfig(previous) })
	for _, discarded := range []bool{false, true} {
		t.Run(strconv.FormatBool(discarded), func(t *testing.T) {
			tracker := &traceSpoolTracker{}
			require.True(t, tracker.reserve())
			spool := &traceSpool{tracker: tracker, chunks: make(chan []byte, 1), done: make(chan struct{}), release: make(chan struct{}), cleaned: make(chan struct{})}
			require.True(t, spool.enqueue([]byte("complete payload")))
			spool.seal()
			unblock := make(chan struct{})
			go func() { <-unblock; spool.run() }()
			var once sync.Once
			t.Cleanup(func() { spool.close(); once.Do(func() { close(unblock) }); <-spool.cleaned })
			if discarded {
				spool.close() // A rejected trace has no persistence job keeping drain open.
			} else {
				once.Do(func() { close(unblock) })
				<-spool.done
				require.NotEmpty(t, spool.filePath)
				_, err := os.Stat(spool.filePath)
				require.NoError(t, err)
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			assert.ErrorIs(t, tracker.drain(ctx), context.Canceled, "shutdown must wait for physical cleanup, including discarded traces")
			assert.False(t, tracker.reserve(), "a drain must seal registrations before waiting")
			spool.close()
			once.Do(func() { close(unblock) })
			require.NoError(t, tracker.drain(t.Context()))
			select {
			case <-spool.cleaned:
			default:
				t.Fatal("shutdown returned before spool cleanup completed")
			}
			if spool.filePath != "" {
				_, err := os.Stat(spool.filePath)
				assert.True(t, os.IsNotExist(err))
			}
		})
	}
}

type partialTraceWriter struct {
	gin.ResponseWriter
	capture     *traceCaptureBuffer
	clientFirst bool
}

func (w *partialTraceWriter) Write(p []byte) (int, error) {
	w.clientFirst = w.capture.preview.total == 0
	n, _ := w.ResponseWriter.Write(p[:2])
	return n, io.ErrClosedPipe
}

func (w *partialTraceWriter) WriteString(p string) (int, error) { return w.Write([]byte(p)) }

func TestTraceResponseObservesOnlyDeliveredBytes(t *testing.T) {
	for _, asString := range []bool{false, true} {
		t.Run(strconv.FormatBool(asString), func(t *testing.T) {
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			buffer := newTraceCaptureBuffer(1024)
			t.Cleanup(buffer.Close)
			client := &partialTraceWriter{ResponseWriter: c.Writer, capture: buffer}
			writer := &traceResponseWriter{ResponseWriter: client, collector: &requestTraceCollector{clientTo: buffer, reference: &traceReference{}}}
			var n int
			var err error
			if asString {
				n, err = writer.WriteString("partial")
			} else {
				n, err = writer.Write([]byte("partial"))
			}
			assert.Equal(t, 2, n)
			assert.ErrorIs(t, err, io.ErrClosedPipe)
			assert.True(t, client.clientFirst)
			assert.True(t, writer.collector.reference.keep.Load(), "short downstream writes must preserve the trace")
			body, size, truncated := buffer.Payload()
			assert.Equal(t, "pa", body)
			assert.EqualValues(t, 2, size)
			assert.False(t, truncated)
		})
	}
	t.Run("SSE frames and flush", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		buffer := newTraceCaptureBuffer(1024)
		t.Cleanup(buffer.Close)
		writer := &traceResponseWriter{ResponseWriter: c.Writer, collector: &requestTraceCollector{clientTo: buffer}}
		chunks := []string{": keepalive\n\n", "event: message\ndata: {\"text\":\"hello\"}\n\n", "data: [DONE]\n\n"}
		for _, chunk := range chunks {
			n, err := writer.WriteString(chunk)
			require.NoError(t, err)
			require.Equal(t, len(chunk), n)
			writer.Flush()
		}
		assert.True(t, recorder.Flushed)
		assert.Equal(t, strings.Join(chunks, ""), recorder.Body.String())
		body, _, truncated := buffer.Payload()
		assert.Equal(t, recorder.Body.String(), body)
		assert.False(t, truncated)
	})
}

func BenchmarkTraceRequestCapture(b *testing.B) {
	previousConfig := common.GetDiskCacheConfig()
	previousMax := common.RequestTraceMaxBytes
	config := previousConfig
	config.Path = b.TempDir()
	common.SetDiskCacheConfig(config)
	common.RequestTraceMaxBytes = 8 << 20
	b.Cleanup(func() { common.SetDiskCacheConfig(previousConfig); common.RequestTraceMaxBytes = previousMax })
	payload := strings.Repeat("x", 4<<20)
	req, err := http.NewRequest(http.MethodPost, "https://upstream.invalid/v1/chat/completions", strings.NewReader(payload))
	require.NoError(b, err)
	req.Header.Set("Content-Type", "application/json")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	b.ReportAllocs()
	b.SetBytes(int64(len(payload)))
	for b.Loop() {
		collector := &requestTraceCollector{}
		c.Set(requestTraceContextKey, collector)
		CaptureUpstreamRequest(c, nil, req)
		b.StopTimer()
		job := traceWriteJob{legs: collector.legs}
		job.close()
		b.StartTimer()
	}
}

func BenchmarkTraceCapture(b *testing.B) {
	previous := common.GetDiskCacheConfig()
	config := previous
	config.Path = b.TempDir()
	common.SetDiskCacheConfig(config)
	b.Cleanup(func() { common.SetDiskCacheConfig(previous) })
	for _, size := range []int{8 << 10, 2 << 20} {
		b.Run(strconv.Itoa(size), func(b *testing.B) {
			payload := bytes.Repeat([]byte("x"), size)
			b.ReportAllocs()
			b.SetBytes(int64(size))
			for b.Loop() {
				buffer := newTraceCaptureBuffer(4 << 20)
				buffer.Write(payload)
				b.StopTimer()
				_, complete := buffer.CompletePayload()
				if !complete {
					b.Fatal("complete capture unexpectedly lost")
				}
				spool := buffer.spool
				buffer.Close()
				if spool != nil {
					<-spool.cleaned
				}
				b.StartTimer()
			}
		})
	}
}

func TestTraceCaptureSpoolsCompletePayloadAndScrubsBeforeStorage(t *testing.T) {
	previous := common.GetDiskCacheConfig()
	config := previous
	config.Path = t.TempDir()
	common.SetDiskCacheConfig(config)
	t.Cleanup(func() { common.SetDiskCacheConfig(previous) })

	secret := "sk-capture-secret-boundary"
	payload := strings.Repeat("x", tracePreviewBytes-4) + secret + strings.Repeat("中文🙂", 10000)
	buffer := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(buffer.Close)
	previousStats := common.GetDiskCacheStats()
	tee := &traceBodyTee{ReadCloser: io.NopCloser(strings.NewReader(payload)), collector: &requestTraceCollector{}, sink: buffer}
	relayed, err := io.ReadAll(tee)
	require.NoError(t, err)
	assert.Equal(t, payload, string(relayed), "capture must not change forwarded bytes")
	complete, ok := buffer.CompletePayload()
	require.True(t, ok)
	spool := buffer.spool
	require.NotNil(t, spool)
	path := spool.filePath
	require.NotEmpty(t, path)
	info, err := os.Stat(path)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), info.Mode().Perm())
	assert.Equal(t, previousStats.ActiveDiskFiles+1, common.GetDiskCacheStats().ActiveDiskFiles)
	assert.Equal(t, previousStats.CurrentDiskUsageBytes+int64(len(payload)), common.GetDiskCacheStats().CurrentDiskUsageBytes)
	oldTime := time.Now().Add(-time.Hour)
	require.NoError(t, os.Chtimes(path, oldTime, oldTime))
	require.NoError(t, common.CleanupOldDiskCacheFiles(10*time.Minute))
	_, err = os.Stat(path)
	require.NoError(t, err, "cache cleanup must not remove an active long-running capture")
	preview, size, truncated := buffer.Payload()
	assert.EqualValues(t, len(payload), size)
	assert.True(t, truncated)
	assert.Less(t, len(preview), tracePreviewBytes+100)
	assert.Equal(t, payload, complete)
	collector := &requestTraceCollector{}
	collector.addSecret(secret)
	assert.Equal(t, strings.ReplaceAll(payload, secret, redactedPlaceholder), collector.scrub(complete))
	buffer.Close()
	<-spool.cleaned
	_, err = os.Stat(path)
	assert.True(t, os.IsNotExist(err), "the complete capture must not leave a temporary payload behind")
	assert.Equal(t, previousStats.ActiveDiskFiles, common.GetDiskCacheStats().ActiveDiskFiles)
	assert.Equal(t, previousStats.CurrentDiskUsageBytes, common.GetDiskCacheStats().CurrentDiskUsageBytes)
}

func TestTraceCaptureQueueOverloadCleansFilesWithoutChangingResponse(t *testing.T) {
	buffer := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(buffer.Close)
	buffer.Write([]byte(strings.Repeat("x", tracePreviewBytes+1)))
	_, complete := buffer.CompletePayload()
	require.True(t, complete)
	spool := buffer.spool
	path := spool.filePath
	require.NotEmpty(t, path)
	require.True(t, requestTraceWrites.reserve(traceLargeQueueBudget, false))
	t.Cleanup(func() { requestTraceWrites.release(traceLargeQueueBudget, false) })
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	c.Set(requestTraceContextKey, &requestTraceCollector{clientTo: buffer})
	c.String(http.StatusOK, "original response")
	FinishRequestTrace(c)
	assert.Equal(t, http.StatusOK, recorder.Code)
	assert.Equal(t, "original response", recorder.Body.String())
	<-spool.cleaned
	_, err := os.Stat(path)
	assert.True(t, os.IsNotExist(err))
}

// Hold all persistence workers to reproduce simultaneous completions during a
// slow database write. Oversized captures have a separate admission budget.
func TestTraceWriteQueueAdmitsSmallCompletionsDuringLargeBacklog(t *testing.T) {
	unblock := make(chan struct{})
	started := make(chan struct{}, 4)
	persisted := make(chan struct{}, traceSmallJobs+traceLargeJobs)
	q := traceWriteQueue{
		jobs: make(chan traceWriteJob, traceSmallJobs+traceLargeJobs),
		persist: func(*traceWriteJob) {
			select {
			case started <- struct{}{}:
			default:
			}
			<-unblock
			persisted <- struct{}{}
		},
	}
	var once sync.Once
	t.Cleanup(func() {
		once.Do(func() { close(unblock) })
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		require.NoError(t, q.drain(ctx))
	})
	const payloadSize = 6 << 20
	large := traceWriteJob{legs: []*traceLeg{{record: &model.RequestTrace{Headers: strings.Repeat("h", payloadSize)}}}}
	admitted := traceLargeQueueBudget / large.retainedBytes()
	for range admitted {
		require.True(t, q.submit(large))
	}
	for range 4 {
		<-started
	}
	require.False(t, q.submit(large), "exceeding the heavy byte budget must shed heavy captures")
	small := traceWriteJob{legs: []*traceLeg{{record: &model.RequestTrace{Headers: "small"}}}}
	outcomes := make(chan bool, 1024)
	for range cap(outcomes) {
		go func() { outcomes <- q.submit(small) }()
	}
	for range cap(outcomes) {
		require.True(t, <-outcomes)
	}
	require.False(t, q.submit(small), "the small backlog must also be bounded")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, q.drain(ctx), context.Canceled)
	require.False(t, q.submit(small), "shutdown must close admission")
	once.Do(func() { close(unblock) })
	require.NoError(t, q.drain(t.Context()))
	for range traceSmallJobs + admitted {
		<-persisted
	}
}

func TestTraceWriteQueueAdmitsSubMegabyteBurst(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		q := traceWriteQueue{
			jobs:    make(chan traceWriteJob, traceSmallJobs+traceLargeJobs),
			persist: func(*traceWriteJob) { <-release },
		}
		defer func() {
			close(release)
			require.NoError(t, q.drain(t.Context()))
		}()
		// Hold the workers while several upstream chunks finish together.
		job := traceWriteJob{legs: []*traceLeg{{record: &model.RequestTrace{Headers: strings.Repeat("h", 256<<10)}}}}
		for range traceLargeJobs {
			require.True(t, q.submit(job))
		}
		require.False(t, q.submit(job), "small bodies must still respect the large job count limit")
		require.True(t, q.submit(traceWriteJob{legs: []*traceLeg{{record: &model.RequestTrace{TraceId: "ordinary"}}}}))
	})
}

func TestTraceWriteQueueKeepsCompactedTurnsDuringSmallBacklog(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ordinary, compacted := make(chan struct{}), make(chan struct{})
		releaseOrdinary := sync.OnceFunc(func() { close(ordinary) })
		releaseCompacted := sync.OnceFunc(func() { close(compacted) })
		q := traceWriteQueue{
			jobs: make(chan traceWriteJob, traceSmallJobs+traceLargeJobs),
			persist: func(job *traceWriteJob) {
				switch job.userID {
				case 1:
					<-ordinary
				case 2:
					panic("synthetic trace storage failure")
				default:
					<-compacted
				}
			},
		}
		// Large byte budget exhausted; a long input can only fit after
		// dropping its reader and retaining its conversation metadata.
		occupied := traceLargeQueueBudget
		require.True(t, q.reserve(occupied, false))
		defer func() {
			releaseOrdinary()
			releaseCompacted()
			q.release(occupied, false)
			require.NoError(t, q.drain(t.Context()))
		}()
		small := traceWriteJob{userID: 1, legs: []*traceLeg{{record: &model.RequestTrace{TraceId: "ordinary"}}}}
		for range traceLargeJobs {
			require.True(t, q.submit(small))
		}
		body := strings.Repeat("x", 128<<10)
		submitTurn := func(user int) bool {
			t.Helper()
			leg := &traceLeg{record: &model.RequestTrace{Direction: model.TraceDirectionClientRequest, Format: "openai", Url: "/v1/chat/completions"}}
			reader := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader(body))}
			leg.retainBody("application/json", int64(len(body)), func() (io.ReadCloser, error) { return reader, nil })
			job := traceWriteJob{userID: user, legs: []*traceLeg{leg}}
			ok := q.submit(job)
			if !ok {
				job.close()
			}
			require.Zero(t, reader.reads)
			require.Equal(t, 1, reader.closes)
			return ok
		}
		require.True(t, submitTurn(2), "ordinary completions must not exhaust the compacted subset")
		for range traceCompactedJobs - 1 {
			require.True(t, submitTurn(3))
		}
		require.False(t, submitTurn(3), "the compacted subset is full")
		for pending := traceLargeJobs + traceCompactedJobs; pending < traceSmallJobs; pending++ {
			require.True(t, q.submit(small), "ordinary requests retain their own headroom")
		}
		require.False(t, q.submit(small), "both kinds together must respect the small queue limit")
		releaseOrdinary()
		synctest.Wait()
		require.True(t, submitTurn(3), "the panicking write must return its slot")
		require.False(t, submitTurn(3), "finishing ordinary jobs must not return compacted slots")
		expired, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, q.drain(expired), context.Canceled)
		require.False(t, q.submit(small))
	})
}

func TestTraceConversationAdmissionUnderWritePressure(t *testing.T) {
	previous := common.GetDiskCacheConfig()
	config := previous
	config.Path = t.TempDir()
	common.SetDiskCacheConfig(config)
	t.Cleanup(func() { common.SetDiskCacheConfig(previous) })
	for _, tc := range []struct {
		name                string
		available           int
		keepInput, keepCopy bool
	}{
		{"keep both inputs by trimming the spooled preview", 1 << 20, true, true},
		{"prefer the original over the upstream copy", 192 << 10, true, false},
		{"preserve the reply when no large slot fits", 0, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := strings.Repeat("a", 128<<10)
			answer := strings.Repeat("b", tracePreviewBytes+1)
			var readers []*observedTraceReader
			var job traceWriteJob
			for _, dir := range []string{model.TraceDirectionClientRequest, model.TraceDirectionUpstreamRequest} {
				leg := &traceLeg{record: &model.RequestTrace{Direction: dir, Format: "openai", Url: "/v1/chat/completions"}}
				reader := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader(input))}
				leg.retainBody("application/json", int64(len(input)), func() (io.ReadCloser, error) { return reader, nil })
				readers = append(readers, reader)
				job.legs = append(job.legs, leg)
			}
			reply := newTraceCaptureBuffer(4 << 20)
			job.legs = append(job.legs, &traceLeg{record: &model.RequestTrace{Direction: model.TraceDirectionClientResponse}, buffer: reply})
			reply.Write([]byte(answer))
			spool := reply.spool
			require.NotNil(t, spool)
			allowWrite := make(chan struct{})
			q := traceWriteQueue{
				jobs: make(chan traceWriteJob, traceSmallJobs+traceLargeJobs),
				persist: func(j *traceWriteJob) {
					<-allowWrite
					for i, keep := range []bool{tc.keepInput, tc.keepCopy} {
						body, complete := j.legs[i].textForStorage()
						assert.Equal(t, keep, complete)
						if keep {
							assert.Equal(t, input, body)
						} else {
							_, size, truncated := j.legs[i].buffer.Payload()
							assert.True(t, truncated)
							assert.EqualValues(t, len(input), size)
						}
					}
					body, complete := j.legs[2].textForStorage()
					assert.True(t, complete)
					assert.Equal(t, answer, body)
				},
			}
			occupied := traceLargeQueueBudget - tc.available
			require.True(t, q.reserve(occupied, false))
			submitted := q.submit(job)
			for _, r := range readers {
				assert.Zero(t, r.reads, "admission must not read bodies on the request goroutine")
			}
			close(allowWrite)
			if !submitted {
				job.close()
			}
			q.release(occupied, false)
			require.NoError(t, q.drain(t.Context()))
			<-spool.cleaned
			require.True(t, submitted)
			for _, r := range readers {
				assert.Equal(t, 1, r.closes)
			}
		})
	}
}

func TestTraceCaptureStreamingAllocationsStayWithinReservation(t *testing.T) {
	buffer := newTraceCaptureBuffer(160 << 10)
	t.Cleanup(buffer.Close)
	var original bytes.Buffer
	for _, size := range []int{200, 40, 37 << 10, 10 << 10, 22 << 10, 15 << 10, 10 << 10, 5 << 10, 20 << 10} {
		part := bytes.Repeat([]byte("x"), size)
		buffer.Write(part)
		original.Write(part)
		require.LessOrEqual(t, cap(buffer.preview.head)+cap(buffer.preview.tail), buffer.memory.size)
	}
	body, complete := buffer.CompletePayload()
	require.True(t, complete)
	assert.Equal(t, original.String(), body)
}

func TestTraceCaptureMemoryPressurePreservesPreviewAndOtherSmallBodies(t *testing.T) {
	config := common.GetDiskCacheConfig()
	t.Cleanup(func() { common.SetDiskCacheConfig(config) })
	current := config
	current.Path = t.TempDir()
	common.SetDiskCacheConfig(current)
	require.True(t, traceLargeBuffers.TryAcquire(128<<20))
	t.Cleanup(func() { traceLargeBuffers.Release(128 << 20) })
	payload := "HEAD" + strings.Repeat("a", tracePreviewBytes) + "TAIL"
	buffer := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(buffer.Close)
	buffer.Write([]byte(payload[:1024]))
	buffer.Write([]byte(payload[1024:]))
	body, size, truncated := buffer.Payload()
	assert.True(t, truncated)
	assert.EqualValues(t, len(payload), size)
	assert.True(t, strings.HasPrefix(body, "HEAD"))
	assert.True(t, strings.HasSuffix(body, "TAIL"))
	spool := buffer.spool
	require.NotNil(t, spool)
	stream, complete := buffer.CompletePayload()
	require.True(t, complete)
	assert.Equal(t, payload, stream, "early spill must include the entire prefix, once")
	buffer.Close()
	<-spool.cleaned

	// A retained request reader needs neither the stream memory nor a spool.
	leg := &traceLeg{record: &model.RequestTrace{Direction: model.TraceDirectionClientRequest}}
	job := &traceWriteJob{legs: []*traceLeg{leg}}
	t.Cleanup(job.close)
	reader := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader(payload))}
	leg.retainBody("application/json", int64(len(payload)), func() (io.ReadCloser, error) {
		return reader, nil
	})
	assert.Zero(t, reader.reads)
	captured, ok := leg.textForStorage()
	require.True(t, ok)
	assert.Equal(t, payload, captured)
	assert.Nil(t, leg.buffer.spool)
	assert.Equal(t, 1, reader.closes)
	job.close()
	require.True(t, traceCompletedInputs.TryAcquire(32<<20))
	t.Cleanup(func() { traceCompletedInputs.Release(32 << 20) })
	exhausted := &traceLeg{record: &model.RequestTrace{Direction: model.TraceDirectionClientRequest}}
	exhausted.retainBody("application/json", int64(len(payload)), func() (io.ReadCloser, error) {
		t.Fatal("an exhausted budget must not open the request")
		return nil, nil
	})
	t.Cleanup(exhausted.buffer.Close)
	_, ok = exhausted.buffer.CompletePayload()
	assert.False(t, ok)

	small := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(small.Close)
	small.Write([]byte("next short request"))
	body, complete = small.CompletePayload()
	assert.True(t, complete)
	assert.Equal(t, "next short request", body)
	object := newTraceObjectBuffer(2 << 20)
	t.Cleanup(object.Close)
	object.Write([]byte(payload))
	assert.True(t, object.overflow)
	assert.Empty(t, object.data)
}

func TestTraceRetainedInputChecksLengthAndPreservesPreview(t *testing.T) {
	const secret = "private-replay-secret"
	body := "HEAD" + secret + strings.Repeat("文", tracePreviewBytes/3) + secret + "TAIL"
	for _, tc := range []struct {
		name     string
		size     int
		complete bool
	}{
		{"known", len(body), true},
		{"shorter header", len(body) - 20, true},
		{"short body", len(body) + 20, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			leg := &traceLeg{record: &model.RequestTrace{Direction: model.TraceDirectionClientRequest}}
			job := &traceWriteJob{legs: []*traceLeg{leg}}
			t.Cleanup(job.close)
			reader := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader(body))}
			leg.retainBody("application/json", int64(tc.size), func() (io.ReadCloser, error) { return reader, nil })
			assert.Zero(t, reader.reads)
			value, ok := leg.textForStorage()
			require.Equal(t, tc.complete, ok)
			if ok {
				assert.Equal(t, body, value)
			}
			assert.Equal(t, 1, reader.closes)
			spool := leg.buffer.spool
			leg.buffer.degradeToEmergencyPreview()
			redactor := &requestTraceCollector{}
			redactor.addSecret(secret)
			preview, size, truncated := leg.buffer.payload(redactor)
			assert.True(t, truncated)
			assert.EqualValues(t, len(body), size)
			assert.NotContains(t, preview, secret)
			assert.True(t, strings.HasPrefix(preview, "HEAD") && strings.HasSuffix(preview, "TAIL"))
			if spool != nil {
				<-spool.cleaned
			}
		})
	}
}

func TestTraceRetainedUpstreamDoesNotStarveStreamedResponse(t *testing.T) {
	// Only the response fits in the remaining shared pool. The deferred reader
	// must not displace it or cause the transport to be read ahead of time.
	text := strings.Repeat("s", 128<<10)
	held := int64(128<<20 - len(text))
	require.True(t, traceLargeBuffers.TryAcquire(held))
	t.Cleanup(func() { traceLargeBuffers.Release(held) })
	request := &traceLeg{record: &model.RequestTrace{Direction: model.TraceDirectionUpstreamRequest}}
	job := &traceWriteJob{legs: []*traceLeg{request}}
	t.Cleanup(job.close)
	reader := &observedTraceReader{ReadCloser: io.NopCloser(strings.NewReader(text))}
	request.retainBody("application/json", int64(len(text)), func() (io.ReadCloser, error) {
		return reader, nil
	})
	require.NotNil(t, request.source)
	assert.Zero(t, reader.reads)
	response := newTraceCaptureBuffer(1 << 20)
	t.Cleanup(response.Close)
	response.Write([]byte(text))
	captured, ok := response.CompletePayload()
	require.True(t, ok)
	assert.Equal(t, text, captured)
	job.close()
	assert.Equal(t, 1, reader.closes)
	require.True(t, traceUpstreamInputs.TryAcquire(64<<20))
	traceUpstreamInputs.Release(64 << 20)
}

func TestTraceWriterPersistsRedactedBodiesAndZeroMemoryFallback(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	driver, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.Close()) })
	require.NoError(t, db.AutoMigrate(&model.RequestTrace{}))
	prev := model.LOG_DB
	model.LOG_DB = db
	t.Cleanup(func() { model.LOG_DB = prev })
	secret := "sensitive-client-token"
	full := newTraceCaptureBuffer(1024)
	full.Write([]byte("input " + secret))
	partial := newTraceCaptureBuffer(1024)
	prefix, suffix := secret[:len(secret)-1], secret[1:]
	partialInput := strings.Repeat("a", 512-len(prefix)) + secret + strings.Repeat("x", 1024) + secret + strings.Repeat("b", 512-len(suffix))
	partial.Write([]byte(partialInput))
	job := traceWriteJob{secrets: []string{secret}, legs: []*traceLeg{
		{buffer: full, record: &model.RequestTrace{TraceId: "scrubbed", Seq: 0}},
		{buffer: partial, record: &model.RequestTrace{TraceId: "scrubbed", Seq: 1}},
	}}
	t.Cleanup(job.close)
	job.persist()
	var saved []model.RequestTrace
	require.NoError(t, db.Order("seq").Find(&saved).Error)
	require.Len(t, saved, 2)
	assert.Equal(t, "input "+redactedPlaceholder, saved[0].Body)
	assert.False(t, saved[0].Truncated)
	assert.True(t, saved[1].Truncated)
	assert.NotContains(t, saved[1].Body, secret)
	assert.NotContains(t, saved[1].Body, prefix)
	assert.NotContains(t, saved[1].Body, suffix)
	assert.Equal(t, 2, strings.Count(saved[1].Body, redactedPlaceholder))
	assert.EqualValues(t, len(partialInput), saved[1].BodySize)
	// Both budgets are occupied before the first write. Continue to count
	// original bytes across subsequent writes without allocating a body.
	require.True(t, traceSmallBuffers.TryAcquire(96<<20))
	t.Cleanup(func() { traceSmallBuffers.Release(96 << 20) })
	require.True(t, traceLargeBuffers.TryAcquire(128<<20))
	t.Cleanup(func() { traceLargeBuffers.Release(128 << 20) })
	for range cap(traceEmergencyPreviews) {
		traceEmergencyPreviews <- struct{}{}
	}
	t.Cleanup(func() {
		for range cap(traceEmergencyPreviews) {
			<-traceEmergencyPreviews
		}
	})
	zero := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(zero.Close)
	zero.Write([]byte("one"))
	zero.Write([]byte("two"))
	body, size, truncated := zero.Payload()
	assert.True(t, truncated)
	assert.EqualValues(t, 6, size)
	assert.Contains(t, body, "6 bytes elided")
	assert.NotContains(t, body, "one")
}

func TestTraceCaptureOverLimitOrFailedSpoolRetainsHonestPreview(t *testing.T) {
	for _, mode := range []string{"limit", "disk create failure"} {
		t.Run(mode, func(t *testing.T) {
			if mode == "disk create failure" {
				previous := common.GetDiskCacheConfig()
				config := previous
				config.Path = t.TempDir() + "/not-a-directory"
				require.NoError(t, os.WriteFile(config.Path, nil, 0600))
				common.SetDiskCacheConfig(config)
				t.Cleanup(func() { common.SetDiskCacheConfig(previous) })
			}
			buffer := newTraceCaptureBuffer(2 << 20)
			t.Cleanup(buffer.Close)
			if mode == "disk create failure" {
				require.True(t, requestTraceSpools.reserve())
				buffer.spool = &traceSpool{tracker: &requestTraceSpools, chunks: make(chan []byte, 512), done: make(chan struct{}), release: make(chan struct{}), cleaned: make(chan struct{})}
			}
			buffer.Write([]byte("HEAD" + strings.Repeat("x", tracePreviewBytes)))
			spool := buffer.spool
			require.NotNil(t, spool)
			if mode == "disk create failure" {
				buffer.Write([]byte("TAIL"))
				go spool.run()
			} else {
				buffer.Write([]byte(strings.Repeat("y", tracePreviewBytes) + "TAIL"))
			}
			_, complete := buffer.CompletePayload()
			assert.False(t, complete)
			preview, _, truncated := buffer.Payload()
			assert.True(t, truncated)
			assert.True(t, strings.HasPrefix(preview, "HEAD"))
			assert.True(t, strings.HasSuffix(preview, "TAIL"))
			buffer.Close()
			<-spool.cleaned
			if spool.filePath != "" {
				_, err := os.Stat(spool.filePath)
				assert.True(t, os.IsNotExist(err))
			}
		})
	}
}

func TestTraceBufferKeepsWholePayloadUnderCap(t *testing.T) {
	buffer := newTraceBuffer(1024)
	buffer.Write([]byte("hello "))
	buffer.Write([]byte("world"))

	payload, total, truncated := buffer.Payload()
	assert.Equal(t, "hello world", payload)
	assert.Equal(t, int64(11), total)
	assert.False(t, truncated)
}

// A stream carries its usage block and finish_reason at the very end, so an
// oversized payload has to keep its tail, not only its head.
func TestTraceBufferKeepsHeadAndTailWhenOversized(t *testing.T) {
	buffer := newTraceBuffer(1024)
	buffer.Write([]byte("HEAD" + strings.Repeat("x", 4096) + "TAIL"))

	payload, total, truncated := buffer.Payload()
	require.True(t, truncated)
	assert.Equal(t, int64(4104), total)
	assert.True(t, strings.HasPrefix(payload, "HEAD"))
	assert.True(t, strings.HasSuffix(payload, "TAIL"))
	assert.Contains(t, payload, "bytes elided")
	assert.Less(t, len(payload), 2048)
}

func TestTraceBufferBoundsMemoryForLargeAndStreamedWrites(t *testing.T) {
	payload := []byte(strings.Repeat("0123456789abcdef", 2<<20))
	for _, chunkSize := range []int{len(payload), 4093} {
		buffer := newTraceBuffer(tracePreviewBytes)
		for start := 0; start < len(payload); start += chunkSize {
			buffer.Write(payload[start:min(start+chunkSize, len(payload))])
		}
		assert.LessOrEqual(t, cap(buffer.head)+cap(buffer.tail), tracePreviewBytes, "a preview must not retain the large Write backing allocation")
		preview, total, truncated := buffer.Payload()
		assert.EqualValues(t, len(payload), total)
		assert.True(t, truncated)
		assert.True(t, strings.HasPrefix(preview, string(payload[:tracePreviewBytes/2])))
		assert.True(t, strings.HasSuffix(preview, string(payload[len(payload)-tracePreviewBytes/2:])))
	}
}

func TestTraceBufferPreservesUTF8AcrossElisionAndWrites(t *testing.T) {
	for _, test := range []struct {
		name, original, expected string
		truncated                bool
	}{
		{name: "whole Chinese text split inside a character", original: strings.Repeat("中", 300), expected: strings.Repeat("中", 300)},
		{name: "Chinese elision counts incomplete boundary bytes", original: strings.Repeat("中", 1000), expected: strings.Repeat("中", 170) + "\n\n... [1980 bytes elided] ...\n\n" + strings.Repeat("中", 170), truncated: true},
		{name: "four-byte characters at both boundaries", original: "前" + strings.Repeat("🙂", 400) + "尾", expected: "前" + strings.Repeat("🙂", 127) + "\n\n... [584 bytes elided] ...\n\n" + strings.Repeat("🙂", 127) + "尾", truncated: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			for _, chunked := range []bool{false, true} {
				buffer := newTraceBuffer(1024)
				original := []byte(test.original)
				if chunked {
					// Neither transport chunk boundaries nor lazy tail compaction
					// may change what the administrator can read.
					for _, chunk := range [][]byte{original[:511], original[511:513], original[513:700], original[700:]} {
						buffer.Write(chunk)
					}
				} else {
					buffer.Write(original)
				}
				payload, size, truncated := buffer.Payload()
				assert.Equal(t, int64(len(original)), size)
				assert.Equal(t, test.truncated, truncated)
				assert.True(t, utf8.ValidString(payload))
				assert.Equal(t, test.expected, payload)
			}
		})
	}
}

func TestTraceTextNormalizationDoesNotModifyRelayBytes(t *testing.T) {
	for _, test := range []struct {
		name     string
		original []byte
		expected string
	}{
		{name: "invalid UTF8", original: []byte("before\xff\xfemiddle\xe5\x93"), expected: "before�middle�"},
		{name: "PostgreSQL NUL restriction", original: []byte("before\x00after"), expected: "before�after"},
		{name: "JSON escaped NUL is valid text", original: []byte(`{"value":"\u0000"}`), expected: `{"value":"\u0000"}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			buffer := newTraceBuffer(1024)
			tee := &traceBodyTee{ReadCloser: io.NopCloser(bytes.NewReader(test.original)), collector: &requestTraceCollector{}, sink: buffer}
			relayed, err := io.ReadAll(tee)
			require.NoError(t, err)
			assert.Equal(t, test.original, relayed, "tracing must not change upstream response bytes")
			payload, size, truncated := buffer.Payload()
			assert.Equal(t, int64(len(test.original)), size)
			assert.False(t, truncated, "normalizing invalid text is distinct from dropping the middle of an oversized payload")
			assert.True(t, utf8.ValidString(payload))
			assert.NotContains(t, payload, "\x00")
			assert.Equal(t, test.expected, payload)
		})
	}
}

// Credentials reach the trace from both directions and under operator-defined
// header names, so a name allowlist alone is not enough: the values themselves
// have to be scrubbed wherever they appear.
func TestTraceRedactsCredentialsByNameAndByValue(t *testing.T) {
	collector := &requestTraceCollector{}
	collector.addSecret("sk-super-secret-user-key")
	collector.addSecret("upstream-channel-key-value")
	collector.addSecret("short")

	header := http.Header{}
	header.Set("Authorization", "Bearer sk-super-secret-user-key")
	header.Set("X-Custom-Auth", "prefix upstream-channel-key-value suffix")
	header.Add("Accept", "application/json")

	encoded := collector.encodeHeaders(header, nil)
	assert.NotContains(t, encoded, "sk-super-secret-user-key")
	assert.NotContains(t, encoded, "upstream-channel-key-value")
	assert.Contains(t, encoded, "application/json")

	body := collector.scrub(`{"key":"upstream-channel-key-value","note":"short"}`)
	assert.NotContains(t, body, "upstream-channel-key-value")
	// Short strings are left alone; scrubbing them would corrupt ordinary text.
	assert.Contains(t, body, "short")
}

// A channel key interpolated into a URL arrives percent-encoded, so matching
// only the raw spelling would let it through in the recorded request URL.
func TestTraceRedactsPercentEncodedCredentials(t *testing.T) {
	collector := &requestTraceCollector{}
	collector.addSecret("aBc+dEf/gHi=jKl")

	scrubbed := collector.scrub(
		"https://upstream.example.com/v1/chat?subscription-key=" + url.QueryEscape("aBc+dEf/gHi=jKl"))
	assert.NotContains(t, scrubbed, "aBc%2BdEf")
	assert.NotContains(t, scrubbed, "aBc+dEf")
	assert.Contains(t, scrubbed, redactedPlaceholder)
}

// An operator can put a provider key in a channel's header override under any
// vendor-specific name, so the name list cannot cover it and the value has to go.
func TestTraceRedactsHeaderOverrideValues(t *testing.T) {
	info := &relaycommon.RelayInfo{
		UseRuntimeHeadersOverride: true,
		RuntimeHeadersOverride: map[string]any{
			"Ocp-Apim-Subscription-Key": "3f8c1a9b2d4e6f80",
			"*":                         true,
			"re:^x-trace-":              true,
		},
	}
	names := headerOverrideNames(info)
	assert.Contains(t, names, "ocp-apim-subscription-key")
	// Passthrough directives are wildcards, not header names.
	assert.NotContains(t, names, "*")
	assert.NotContains(t, names, "re:^x-trace-")

	header := http.Header{}
	header.Set("Ocp-Apim-Subscription-Key", "3f8c1a9b2d4e6f80")
	header.Set("Accept", "application/json")

	encoded := (&requestTraceCollector{}).encodeHeaders(header, names)
	assert.NotContains(t, encoded, "3f8c1a9b2d4e6f80")
	assert.Contains(t, encoded, "application/json")
}

func TestBodyCapturableRejectsBinaryPayloads(t *testing.T) {
	assert.True(t, bodyCapturable("application/json; charset=utf-8"))
	assert.True(t, bodyCapturable("text/event-stream"))
	assert.True(t, bodyCapturable(""))
	assert.False(t, bodyCapturable("audio/mpeg"))
	assert.False(t, bodyCapturable("multipart/form-data; boundary=x"))
}

func TestRenderTraceResponseAcrossFormats(t *testing.T) {
	cases := []struct {
		name         string
		format       string
		body         string
		reasoning    string
		content      string
		toolName     string
		toolArgs     string
		finishReason string
		stream       bool
	}{
		{
			name:   "openai chat stream reassembles deltas and tool call fragments",
			format: "openai",
			body: "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think \"}}]}\n\n" +
				"data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"harder\"}}]}\n\n" +
				"data: {\"choices\":[{\"delta\":{\"content\":\"Hi\"}}]}\n\n" +
				"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"call_1\",\"function\":{\"name\":\"get_weather\",\"arguments\":\"{\\\"city\\\":\"}}]}}]}\n\n" +
				"data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"function\":{\"arguments\":\"\\\"SH\\\"}\"}}]},\"finish_reason\":\"tool_calls\"}]}\n\n" +
				"data: [DONE]\n\n",
			reasoning:    "think harder",
			content:      "Hi",
			toolName:     "get_weather",
			toolArgs:     `{"city":"SH"}`,
			finishReason: "tool_calls",
			stream:       true,
		},
		{
			name:         "openai chat non-stream reads the message block",
			format:       "openai",
			body:         `{"choices":[{"message":{"content":"Done","reasoning_content":"why","tool_calls":[{"id":"c1","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"stop"}]}`,
			reasoning:    "why",
			content:      "Done",
			toolName:     "lookup",
			toolArgs:     "{}",
			finishReason: "stop",
		},
		{
			name:   "claude stream separates thinking from text and accumulates tool input",
			format: "claude",
			body: "event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"thinking\"}}\n\n" +
				"data: {\"type\":\"content_block_delta\",\"index\":0,\"delta\":{\"type\":\"thinking_delta\",\"thinking\":\"pondering\"}}\n\n" +
				"data: {\"type\":\"content_block_delta\",\"index\":1,\"delta\":{\"type\":\"text_delta\",\"text\":\"Hello\"}}\n\n" +
				"data: {\"type\":\"content_block_start\",\"index\":2,\"content_block\":{\"type\":\"tool_use\",\"id\":\"toolu_1\",\"name\":\"search\"}}\n\n" +
				"data: {\"type\":\"content_block_delta\",\"index\":2,\"delta\":{\"type\":\"input_json_delta\",\"partial_json\":\"{\\\"q\\\":1}\"}}\n\n" +
				"data: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"}}\n\n",
			reasoning:    "pondering",
			content:      "Hello",
			toolName:     "search",
			toolArgs:     `{"q":1}`,
			finishReason: "tool_use",
			stream:       true,
		},
		{
			name:         "claude non-stream reads every content block",
			format:       "claude",
			body:         `{"content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"Answer"},{"type":"tool_use","id":"t1","name":"calc","input":{"a":1}}],"stop_reason":"end_turn"}`,
			reasoning:    "hmm",
			content:      "Answer",
			toolName:     "calc",
			toolArgs:     `{"a":1}`,
			finishReason: "end_turn",
		},
		{
			name:   "gemini stream keeps thought parts out of the reply text",
			format: "gemini",
			body: "data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"reasoning\",\"thought\":true}]}}]}\n\n" +
				"data: {\"candidates\":[{\"content\":{\"parts\":[{\"text\":\"visible\"}]},\"finishReason\":\"STOP\"}]}\n\n",
			reasoning:    "reasoning",
			content:      "visible",
			finishReason: "STOP",
			stream:       true,
		},
		{
			name:         "gemini function call becomes a tool call",
			format:       "gemini",
			body:         `{"candidates":[{"content":{"parts":[{"functionCall":{"name":"get_time","args":{"tz":"UTC"}}}]},"finishReason":"STOP"}]}`,
			toolName:     "get_time",
			toolArgs:     `{"tz":"UTC"}`,
			finishReason: "STOP",
		},
		{
			name:         "openai responses prefers the completed event over the deltas",
			format:       "openai_responses",
			body:         "data: {\"type\":\"response.output_text.delta\",\"delta\":\"partial\"}\n\ndata: {\"type\":\"response.completed\",\"response\":{\"status\":\"completed\",\"output\":[{\"type\":\"reasoning\",\"summary\":[{\"text\":\"plan\"}]},{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"final\"}]},{\"type\":\"function_call\",\"call_id\":\"fc1\",\"name\":\"run\",\"arguments\":\"{}\"}]}}\n\n",
			reasoning:    "plan",
			content:      "final",
			toolName:     "run",
			toolArgs:     "{}",
			finishReason: "completed",
			stream:       true,
		},
		{
			name:      "openai responses falls back to deltas when the stream never completed",
			format:    "openai_responses",
			body:      "data: {\"type\":\"response.reasoning_summary_text.delta\",\"delta\":\"half \"}\n\ndata: {\"type\":\"response.output_text.delta\",\"delta\":\"cut\"}\n\n",
			reasoning: "half ",
			content:   "cut",
			stream:    true,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			rendered := RenderTraceResponse(testCase.format, testCase.body)
			require.NotNil(t, rendered)
			assert.Equal(t, testCase.reasoning, rendered.Reasoning)
			assert.Equal(t, testCase.content, rendered.Content)
			assert.Equal(t, testCase.finishReason, rendered.FinishReason)
			assert.Equal(t, testCase.stream, rendered.Stream)
			assert.False(t, rendered.HasAlternatives, "tool and content-block indices are not alternative replies")
			if testCase.toolName == "" {
				assert.Empty(t, rendered.ToolCalls)
				return
			}
			require.Len(t, rendered.ToolCalls, 1)
			assert.Equal(t, testCase.toolName, rendered.ToolCalls[0].Name)
			assert.Equal(t, testCase.toolArgs, rendered.ToolCalls[0].Arguments)
		})
	}
}

// Alternatives from an n>1 request must not be interleaved into the primary
// turn, and a provider that answers with array-shaped content must not cost the
// event its tool calls and finish_reason.
func TestRenderTraceResponseHandlesAlternativesAndArrayContent(t *testing.T) {
	rendered := RenderTraceResponse("openai",
		`{"choices":[`+
			`{"index":0,"message":{"content":[{"type":"text","text":"primary"}],`+
			`"tool_calls":[{"id":"c1","function":{"name":"lookup","arguments":"{}"}}]},"finish_reason":"tool_calls"},`+
			`{"index":1,"message":{"content":"alternative",`+
			`"tool_calls":[{"id":"c2","function":{"name":"other","arguments":"{}"}}]},"finish_reason":"stop"}]}`)
	require.NotNil(t, rendered)
	assert.True(t, rendered.HasAlternatives)
	assert.Equal(t, "primary", rendered.Content)
	assert.Equal(t, "tool_calls", rendered.FinishReason)
	require.Len(t, rendered.ToolCalls, 1)
	assert.Equal(t, "lookup", rendered.ToolCalls[0].Name)

	gemini := RenderTraceResponse("gemini",
		`{"candidates":[{"index":0,"content":{"parts":[{"text":"primary"}]},"finishReason":"STOP"},`+
			`{"index":1,"content":{"parts":[{"text":"alternative"}]},"finishReason":"STOP"}]}`)
	require.NotNil(t, gemini)
	assert.True(t, gemini.HasAlternatives)
	assert.Equal(t, "primary", gemini.Content)
	for _, test := range []struct{ format, body string }{
		{"openai", "data: {\"choices\":[{\"index\":1,\"delta\":{\"content\":\"alternative\"}}]}\n\ndata: {\"choices\":[{\"index\":0,\"delta\":{\"content\":\"primary\"}}]}\n\n"},
		{"gemini", "data: {\"candidates\":[{\"index\":1,\"content\":{\"parts\":[{\"text\":\"alternative\"}]}}]}\n\ndata: {\"candidates\":[{\"index\":0,\"content\":{\"parts\":[{\"text\":\"primary\"}]}}]}\n\n"},
	} {
		t.Run(test.format+" separate stream alternatives", func(t *testing.T) {
			rendered := RenderTraceResponse(test.format, test.body)
			require.NotNil(t, rendered)
			assert.True(t, rendered.HasAlternatives)
			assert.True(t, rendered.Stream)
			assert.Equal(t, "primary", rendered.Content)
		})
	}
}

func TestRenderTraceResponseEmbeddedImages(t *testing.T) {
	const png = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR4nGNgaGj4DwADhAIAV8n6LgAAAABJRU5ErkJggg=="
	want := []TraceRenderedImage{{MediaType: "image/png", Data: png}}
	const item = `{"type":"image_generation_call","output_format":"png","result":"` + png + `"}`
	const sseItem = `data: {"type":"response.output_item.done","item":` + item + `}` + "\n\n"
	const preview = `data: {"type":"response.image_generation_call.partial_image","partial_image_b64":"ignored"}` + "\n\n"
	for _, tc := range []struct{ name, format, body, text string }{
		{"chat mixed content", "openai", `{"choices":[{"message":{"content":[{"type":"text","text":"diagram"},{"type":"image_url","image_url":{"url":"data:image/png;base64,` + png + `"}}]}}]}`, "diagram"},
		{"chat extension images", "openai", `{"choices":[{"message":{"images":[{"type":"image_url","image_url":{"url":"data:image/png;base64,` + png + `"}}]}}]}`, ""},
		{"messages", "claude", `{"content":[{"type":"image","source":{"type":"base64","media_type":"image/png","data":"` + png + `"}}]}`, ""},
		{"gemini repeated stream snapshots", "gemini", strings.Repeat(`data: {"candidates":[{"content":{"parts":[{"inlineData":{"mimeType":"image/png","data":"`+png+`"}}]}}]}`+"\n\n", 2), ""},
		{"responses", "openai_responses", `{"output":[{"type":"custom_ext","result":{"x":1}},` + item + `]}`, ""},
		{"completed item before interrupted stream", "openai_responses", preview + sseItem, ""},
		{"completed response repeats item", "openai_responses", sseItem + `data: {"type":"response.completed","response":{"output":[` + item + `]}}`, ""},
		{"complete generation stream", "openai_image", `data: {"type":"image_generation.partial_image","b64_json":"ignored"}` + "\n\n" + `data: {"type":"image_generation.completed","b64_json":"` + png + `"}`, ""},
		{"image result", "openai_image", `{"data":[{"b64_json":"` + png + `"}]}`, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			image := RenderTraceResponse(tc.format, tc.body)
			require.NotNil(t, image)
			assert.Equal(t, tc.text, image.Content)
			assert.Equal(t, want, image.Images)
		})
	}
	assert.Nil(t, RenderTraceResponse("openai_responses", preview))
	assert.Nil(t, RenderTraceResponse("openai", `{"choices":[{"message":{"content":[{"type":"image_url","image_url":{"url":"https://example.invalid/private.png"}}]}}]}`))
	for _, source := range []string{"data:image/svg+xml;base64," + png, "data:image/png;base64," + png[:32] + "[REDACTED]"} {
		reply := RenderTraceResponse("openai", `{"choices":[{"message":{"content":[{"type":"text","text":"caption"},{"type":"image_url","image_url":"`+source+`"}]}}]}`)
		require.NotNil(t, reply)
		assert.Equal(t, "caption", reply.Content)
		assert.Equal(t, []TraceRenderedImage{{}}, reply.Images)
	}
}

func TestRenderTraceResponseIgnoresUnusablePayloads(t *testing.T) {
	assert.Nil(t, RenderTraceResponse("openai", ""))
	assert.Nil(t, RenderTraceResponse("openai", "not json at all"))
	// An error body is valid JSON but carries no assistant turn; the raw panel
	// is the right place to read it.
	assert.Nil(t, RenderTraceResponse("openai", `{"error":{"message":"boom"}}`))
}

// A media payload is kept whole or not at all: half an mp3 will not play, so
// exceeding the budget must drop what was collected rather than store a stub.
func TestTraceObjectBufferKeepsWholePayloadOrNothing(t *testing.T) {
	within := newTraceObjectBuffer(1024)
	t.Cleanup(within.Close)
	within.Write([]byte("ID3"))
	within.Write(bytes.Repeat([]byte("a"), 100))
	assert.False(t, within.overflow)
	assert.Equal(t, int64(103), within.total)
	assert.Len(t, within.data, 103)

	over := newTraceObjectBuffer(1024)
	over.Write(bytes.Repeat([]byte("a"), 900))
	over.Write(bytes.Repeat([]byte("b"), 900))
	// The real size is still reported so the viewer can say why nothing is there.
	assert.True(t, over.overflow)
	assert.Equal(t, int64(1800), over.total)
	assert.Empty(t, over.data)

	// Later writes on an overflowed buffer keep counting but allocate nothing.
	over.Write(bytes.Repeat([]byte("c"), 100))
	assert.Equal(t, int64(1900), over.total)
	assert.Empty(t, over.data)
}

// Binary offload only engages when object storage is actually configured;
// otherwise a binary body is dropped as before rather than buffered for nothing.
func TestObjectCapturableRequiresAConfiguredStore(t *testing.T) {
	assert.False(t, ObjectStoreEnabled(), "test process has no object store configured")
	assert.False(t, objectCapturable("audio/mpeg"))
	assert.False(t, objectCapturable("application/json"))
}

func TestTraceDiskPressureKeepsBoundedPreviewAndRelayBytes(t *testing.T) {
	previousPressure := common.RequestBodyDiskPressure()
	common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: 10 << 30})
	t.Cleanup(func() {
		free := uint64(10 << 30)
		if previousPressure {
			free = 1 << 30
		}
		common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: free})
	})
	buffer := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(buffer.Close)
	prefix := "HEAD" + strings.Repeat("x", tracePreviewBytes+1024)
	buffer.Write([]byte(prefix))
	spool := buffer.spool
	require.NotNil(t, spool)
	common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: 1 << 30})
	tail := strings.Repeat("y", 4096) + "TAIL"
	tee := &traceBodyTee{ReadCloser: io.NopCloser(strings.NewReader(tail)), collector: &requestTraceCollector{}, sink: buffer}
	relayed, err := io.ReadAll(tee)
	require.NoError(t, err)
	assert.Equal(t, tail, string(relayed))
	preview, size, truncated := buffer.Payload()
	assert.EqualValues(t, len(prefix)+len(tail), size)
	assert.True(t, truncated)
	assert.True(t, strings.HasPrefix(preview, "HEAD"))
	assert.True(t, strings.HasSuffix(preview, "TAIL"))
	assert.LessOrEqual(t, len(preview), (2<<10)+100)
	assert.Nil(t, buffer.spool)
	<-spool.cleaned
	_, err = os.Stat(spool.filePath)
	assert.True(t, os.IsNotExist(err), "pressure must release the spool and its reserved slot")
	_, complete := buffer.CompletePayload()
	assert.False(t, complete)

	fresh := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(fresh.Close)
	fresh.Write([]byte(prefix))
	assert.Nil(t, fresh.spool, "low disk capture must never create a full spool")
	object := newTraceObjectBuffer(4 << 20)
	t.Cleanup(object.Close)
	object.Write([]byte(prefix))
	assert.True(t, object.overflow)
	assert.Empty(t, object.data)
	assert.EqualValues(t, len(prefix), object.total)

	common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: 10 << 30})
	recovered := newTraceCaptureBuffer(4 << 20)
	t.Cleanup(recovered.Close)
	recovered.Write([]byte("new request after recovery"))
	body, complete := recovered.CompletePayload()
	assert.True(t, complete)
	assert.Equal(t, "new request after recovery", body)
	_, complete = buffer.CompletePayload()
	assert.False(t, complete, "recovery cannot make previously discarded bytes complete")
}

func TestTraceWriterDiskPressureAvoidsQueuedChunksAndObjects(t *testing.T) {
	previousPressure := common.RequestBodyDiskPressure()
	common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: 10 << 30})
	t.Cleanup(func() {
		free := uint64(10 << 30)
		if previousPressure {
			free = 1 << 30
		}
		common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: free})
	})
	db, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
	require.NoError(t, err)
	driver, err := db.DB()
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, driver.Close()) })
	require.NoError(t, db.AutoMigrate(&model.RequestTrace{}, &model.RequestTracePayloadChunk{}))
	previous := model.LOG_DB
	model.LOG_DB = db
	t.Cleanup(func() { model.LOG_DB = previous })

	secret := "sk-queued-private-token"
	payload := "HEAD " + secret + strings.Repeat("x", tracePreviewBytes+1024) + " TAIL"
	buffer := newTraceCaptureBuffer(4 << 20)
	buffer.Write([]byte(payload))
	spool := buffer.spool
	require.NotNil(t, spool)
	object := newTraceObjectBuffer(4 << 20)
	object.Write([]byte(payload))
	require.NotEmpty(t, object.data)
	job := traceWriteJob{secrets: []string{secret}, legs: []*traceLeg{
		{buffer: buffer, record: &model.RequestTrace{TraceId: "low-disk", Seq: 0}},
		{object: object, objectContentType: "audio/mpeg", record: &model.RequestTrace{TraceId: "low-disk", Seq: 1}},
	}}
	t.Cleanup(job.close)
	common.ObserveRequestBodyDiskSpace(common.DiskSpaceInfo{Total: 20 << 30, Free: 1 << 30})
	job.persist()
	var saved []model.RequestTrace
	require.NoError(t, db.Order("seq").Find(&saved).Error)
	require.Len(t, saved, 2)
	assert.True(t, saved[0].Truncated)
	assert.EqualValues(t, len(payload), saved[0].BodySize)
	assert.LessOrEqual(t, len(saved[0].Body), (2<<10)+100)
	assert.NotContains(t, saved[0].Body, secret)
	assert.Contains(t, saved[0].Body, redactedPlaceholder)
	assert.Empty(t, saved[0].BodyEncoding)
	assert.True(t, saved[1].Truncated)
	assert.EqualValues(t, len(payload), saved[1].BodySize)
	assert.Empty(t, saved[1].ObjectKey)
	assert.Empty(t, object.data)
	var chunks int64
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Count(&chunks).Error)
	assert.Zero(t, chunks, "queued diagnostic bodies must not add chunks after pressure starts")
	<-spool.cleaned
	_, err = os.Stat(spool.filePath)
	assert.True(t, os.IsNotExist(err))
}

func TestSatelliteTraceRetentionKeepsPendingAndPrimaryArchive(t *testing.T) {
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	db := useProviderPluginDatabase(t)
	tables := []any{&model.RequestTrace{}, &model.RequestTracePayloadChunk{}, &model.SatelliteLogOutbox{}}
	require.NoError(t, db.AutoMigrate(tables...))
	t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(tables...)) })
	previousDays := common.RequestTraceRetentionDays
	t.Cleanup(func() { common.RequestTraceRetentionDays = previousDays })
	common.RequestTraceRetentionDays = 365
	t.Setenv("SATELLITE_ROLE", "")
	base := time.Now().Add(-72 * time.Hour).Truncate(24 * time.Hour).Unix()
	const day = int64(24 * 60 * 60)
	traces := []model.RequestTrace{
		{TraceId: "old-acknowledged", CreatedAt: base - 4*day, ObjectKey: "traces/shared-old-object"},
		{TraceId: "old-pending", CreatedAt: base + 3600, ObjectKey: "traces/shared-pending-object"},
		{TraceId: "recent", CreatedAt: time.Now().Add(-2 * time.Hour).Unix()},
	}
	require.NoError(t, db.Create(&traces).Error)
	chunks := []model.RequestTracePayloadChunk{
		{Owner: "u:1", Bucket: base - 4*day, Digest: "old-acknowledged", Size: 3, Data: "old"},
		{Owner: "u:1", Bucket: base, Digest: "old-pending", Size: 7, Data: "pending"},
	}
	require.NoError(t, db.Create(&chunks).Error)
	pending := model.SatelliteLogOutbox{Kind: "trace", SourceID: strconv.Itoa(traces[1].Id), Payload: "{}", CreatedAt: base + 3600}
	require.NoError(t, db.Create(&pending).Error)
	cleanupExpiredRequestTraces()
	var count int64
	require.NoError(t, db.Model(&model.RequestTrace{}).Count(&count).Error)
	assert.EqualValues(t, 3, count, "primary keeps the configured 365-day archive")
	assert.Equal(t, 365, common.RequestTraceRetentionDays)

	// Any accidental object deletion either hits this server or fails before
	// deleting the local row. Both outcomes fail the assertions below.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("satellite cleanup must not delete an object shared by the primary")
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(server.Close)
	previousObjectClient := objectStore()
	endpoint := server.URL
	objectStoreClient = s3.New(s3.Options{BaseEndpoint: &endpoint, Region: "us-east-1", HTTPClient: server.Client()})
	t.Cleanup(func() { objectStoreClient = previousObjectClient })
	t.Setenv("SATELLITE_ROLE", "satellite")
	cleanupExpiredRequestTraces()
	var remaining []string
	require.NoError(t, db.Model(&model.RequestTrace{}).Order("trace_id").Pluck("trace_id", &remaining).Error)
	assert.Equal(t, []string{"old-pending", "recent"}, remaining)
	var remainingChunks []model.RequestTracePayloadChunk
	require.NoError(t, db.Find(&remainingChunks).Error)
	require.Len(t, remainingChunks, 1)
	assert.Equal(t, "old-pending", remainingChunks[0].Digest)
	var preserved model.SatelliteLogOutbox
	require.NoError(t, db.First(&preserved, pending.ID).Error)
	assert.Equal(t, pending.Payload, preserved.Payload, "cleanup must not rewrite unacknowledged delivery bytes")
	assert.Equal(t, 365, common.RequestTraceRetentionDays, "the local cap must not modify the shared option")

	require.NoError(t, model.AcknowledgeSatelliteLogEvents(t.Context(), []int64{pending.ID}))
	common.RequestTraceRetentionDays = 0
	cleanupExpiredRequestTraces()
	remaining = nil
	require.NoError(t, db.Model(&model.RequestTrace{}).Pluck("trace_id", &remaining).Error)
	assert.Equal(t, []string{"recent"}, remaining, "satellite expiry remains bounded even when primary expiry is disabled")
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Count(&count).Error)
	assert.Zero(t, count, "only fully acknowledged, closed chunk days expire locally")
	assert.Zero(t, common.RequestTraceRetentionDays)
}
