package controller

import (
	"bufio"
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func dashboardFixture() *dto.DashboardConfig {
	panel := dto.DashboardPanel{ID: "panel-one", Title: "Requests", Source: "usage", Metric: "requests", Chart: "line", Dimension: "model"}
	panel.Layout.W, panel.Layout.H = 6, 4
	return &dto.DashboardConfig{Version: 1, Active: "board-one", Boards: []dto.PersonalDashboard{{ID: "board-one", Name: "My board", Time: dto.DashboardTime{Range: "24h", Granularity: "minute", Refresh: 5}, Panels: []dto.DashboardPanel{panel}}}}
}

func TestDashboardStreamKeepsFixedRangeOpenUntilReportReady(t *testing.T) {
	coverage := []model.DashboardCoverage{{RefID: "A", Metric: "consumed_requests", Status: "ok"}, {RefID: "B", Metric: "consumed_revenue_cny", Status: "unavailable", Reason: "consumed_report_pending"}}
	assert.False(t, dashboardStreamComplete(true, false, coverage))
	q := model.DashboardQuery{From: 1000, To: 5000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "consumed_requests"}, {RefID: "B", Metric: "consumed_revenue_cny", GroupBy: "user"}, {RefID: "C", Metric: "requests"}}}
	pending := pendingDashboardReports(q, coverage)
	require.Len(t, pending.Queries, 1)
	assert.Equal(t, q.Queries[1], pending.Queries[0])
	assert.Equal(t, q.From, pending.From)
	assert.Equal(t, q.To, pending.To)
	assert.True(t, dashboardStreamComplete(true, true, coverage), "rolling windows continue to update after a snapshot")
	coverage[1].Reason = "consumed_report_scope_unavailable"
	assert.True(t, dashboardStreamComplete(true, false, coverage), "unsupported filters cannot be fixed by retrying")
	coverage[1].Status, coverage[1].Reason = "ok", "consumed_report_hourly"
	assert.True(t, dashboardStreamComplete(true, false, coverage))

	ledger := model.DashboardTarget{RefID: "D", Metric: "ledger_billed_cny", Instant: true}
	q.Queries = append(q.Queries, ledger)
	coverage = append(coverage, model.DashboardCoverage{RefID: "D", Metric: ledger.Metric, Status: "unavailable", Reason: "ledger_snapshot_pending"})
	assert.False(t, dashboardStreamComplete(true, false, coverage))
	assert.Equal(t, []model.DashboardTarget{ledger}, pendingDashboardReports(q, coverage).Queries)
	coverage[2].Reason = "ledger_snapshot_unavailable"
	assert.True(t, dashboardStreamComplete(true, false, coverage), "an actual ledger error must remain visible")
	assert.Empty(t, pendingDashboardReports(q, coverage).Queries)
	coverage = append(coverage, model.DashboardCoverage{RefID: "E", Metric: "monitor_success_rate", Status: "unavailable", Reason: "monitoring_history_preparing"})
	assert.False(t, dashboardStreamComplete(true, false, coverage))
	assert.Empty(t, pendingDashboardReports(q, coverage).Queries, "history must keep its original sampling group")
}

func TestDashboardDataDeltaUnconfirmedAmounts(t *testing.T) {
	zero, one, sameOne, two := 0.0, 1.0, 1.0, 2.0
	for _, test := range []struct {
		name          string
		before, after model.DashboardPoint
		changed       bool
	}{
		{"confirmed subtotal increases", model.DashboardPoint{PartialValue: &one, UnconfirmedCount: 1}, model.DashboardPoint{PartialValue: &two, UnconfirmedCount: 1}, true},
		{"unconfirmed count increases", model.DashboardPoint{PartialValue: &one, UnconfirmedCount: 1}, model.DashboardPoint{PartialValue: &one, UnconfirmedCount: 2}, true},
		{"local estimate identified", model.DashboardPoint{UnconfirmedCount: 1}, model.DashboardPoint{UnconfirmedCount: 1, EstimatedCount: 1}, true},
		{"free call confirmed", model.DashboardPoint{Value: &zero}, model.DashboardPoint{Value: &zero, ConfirmedFreeCount: 1}, true},
		{"external estimate corrected", model.DashboardPoint{ExternalUsage: &one}, model.DashboardPoint{ExternalUsage: &two}, true},
		{"external estimate unchanged", model.DashboardPoint{ExternalUsage: &one}, model.DashboardPoint{ExternalUsage: &sameOne}, false},
		{"known zero arrives", model.DashboardPoint{UnconfirmedCount: 1}, model.DashboardPoint{PartialValue: &zero, UnconfirmedCount: 1}, true},
		{"usage becomes fully confirmed", model.DashboardPoint{PartialValue: &one, UnconfirmedCount: 1}, model.DashboardPoint{Value: &two}, true},
		{"confirmed evidence removed", model.DashboardPoint{PartialValue: &one, UnconfirmedCount: 1}, model.DashboardPoint{UnconfirmedCount: 1}, true},
		{"unchanged values do not resend", model.DashboardPoint{PartialValue: &one, UnconfirmedCount: 1}, model.DashboardPoint{PartialValue: &sameOne, UnconfirmedCount: 1}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			test.before.Ts, test.after.Ts = 1000, 1000
			before := &model.DashboardQueryResult{From: 1000, To: 2000, Series: []model.DashboardSeries{{RefID: "cost", Metric: "channel_key_official_cost", Points: []model.DashboardPoint{test.before}}}}
			after := &model.DashboardQueryResult{From: 1000, To: 2000, Series: []model.DashboardSeries{{RefID: "cost", Metric: "channel_key_official_cost", Points: []model.DashboardPoint{test.after}}}}
			update := dashboardDataDelta(before, after, false)
			assert.Equal(t, update, dashboardDataDelta(before, after, true))
			assert.Empty(t, update.RemovedSeries)
			if !test.changed {
				assert.Empty(t, update.Series)
				return
			}
			require.Len(t, update.Series, 1)
			assert.Equal(t, []model.DashboardPoint{test.after}, update.Series[0].Points)
			raw, err := common.Marshal(update)
			require.NoError(t, err)
			var decoded model.DashboardQueryResult
			require.NoError(t, common.Unmarshal(raw, &decoded))
			assert.Equal(t, after.Series, decoded.Series)
		})
	}
}

func TestDashboardDataDeltaActualHistory(t *testing.T) {
	series := model.DashboardSeries{RefID: "C", Metric: "channel_key_official_cost", Points: []model.DashboardPoint{{Ts: 1000}},
		ActualHistory: [][3]float64{{1000, 2000, 20}, {2000, 3000, 80}}}
	before := &model.DashboardQueryResult{From: 1000, To: 3000, Series: []model.DashboardSeries{series}}
	assert.Empty(t, dashboardDataDelta(before, before, true).Series)
	series.ActualHistory = [][3]float64{{1000, 2000, 70}, {2000, 3000, 30}}
	after := &model.DashboardQueryResult{From: 1000, To: 3000, Series: []model.DashboardSeries{series}}
	assert.Equal(t, after.Series, dashboardDataDelta(before, after, true).Series)
	assert.Equal(t, after.Series, dashboardDataDelta(before, after, false).Series)
	withCosts := *after
	series.WindowCosts = [][2]float64{{1000, 1}, {2000, 3}}
	withCosts.Series = []model.DashboardSeries{series}
	assert.Equal(t, withCosts.Series, dashboardDataDelta(after, &withCosts, true).Series)
}

func TestDashboardDataDeltaPointRemovals(t *testing.T) {
	one, firstPeak, secondPeak, correctedPeak := 1.0, 40.0, 70.0, 75.0
	points := []model.DashboardPoint{{Ts: 1000, Value: &one}, {Ts: 2000, Value: &firstPeak}, {Ts: 3000, Value: &one}, {Ts: 4000}, {Ts: 5000, Value: &one}, {Ts: 6000, Value: &secondPeak}, {Ts: 7000, Value: &one}, {Ts: 8000, Value: &one}}
	for _, test := range []struct {
		name           string
		from, to       int64
		after, upserts []model.DashboardPoint
		removed        []int64
	}{
		{"interior reselection retains both peaks", 1000, 10000, []model.DashboardPoint{points[0], points[1], points[3], points[4], {Ts: 6000, Value: &correctedPeak}, points[6], points[7], {Ts: 9000, Value: &one}}, []model.DashboardPoint{{Ts: 6000, Value: &correctedPeak}, {Ts: 9000, Value: &one}}, []int64{3000}},
		{"deletion without upserts", 1000, 10000, []model.DashboardPoint{points[0], points[1], points[3], points[4], points[5], points[6], points[7]}, nil, []int64{3000}},
		{"window expiry needs no tombstone", 2000, 10000, points[1:], nil, nil},
		{"exclusive window end needs no tombstone", 1000, 8000, points[:7], nil, nil},
		{"removed timestamps are sorted", 1000, 10000, []model.DashboardPoint{points[0], points[1], points[3], points[5], points[7]}, nil, []int64{3000, 5000, 7000}},
		{"null remains a gap value", 1000, 10000, []model.DashboardPoint{points[0], points[1], points[2], {Ts: 4000, Value: &one}, points[4], {Ts: 6000}, points[6], points[7]}, []model.DashboardPoint{{Ts: 4000, Value: &one}, {Ts: 6000}}, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			before := &model.DashboardQueryResult{From: 1000, To: 10000, Series: []model.DashboardSeries{{RefID: "peak", Metric: "active_requests", Labels: map[string]string{"node": "ran-us2"}, Points: points}}}
			after := &model.DashboardQueryResult{From: test.from, To: test.to, Series: []model.DashboardSeries{{RefID: "peak", Metric: "active_requests", Labels: map[string]string{"node": "ran-us2"}, Points: test.after}}}
			update := dashboardDataDelta(before, after, true)
			assert.Empty(t, update.RemovedSeries)
			if len(test.upserts) == 0 {
				assert.Empty(t, update.Series)
			} else {
				require.Len(t, update.Series, 1)
				assert.Equal(t, test.upserts, update.Series[0].Points)
			}
			raw, err := common.Marshal(update)
			require.NoError(t, err)
			var decoded struct {
				RemovedPoints []struct {
					dashboardSeriesIdentity
					Timestamps []int64 `json:"timestamps"`
				} `json:"removed_points"`
			}
			require.NoError(t, common.Unmarshal(raw, &decoded))
			if len(test.removed) == 0 {
				assert.Empty(t, decoded.RemovedPoints)
			} else {
				require.Len(t, decoded.RemovedPoints, 1)
				assert.Equal(t, "peak", decoded.RemovedPoints[0].RefID)
				assert.Equal(t, "active_requests", decoded.RemovedPoints[0].Metric)
				assert.Equal(t, after.Series[0].Labels, decoded.RemovedPoints[0].Labels)
				assert.Equal(t, test.removed, decoded.RemovedPoints[0].Timestamps)
			}
			legacy := dashboardDataDelta(before, after, false)
			assert.Empty(t, legacy.RemovedPoints)
			if len(test.removed) > 0 {
				require.Len(t, legacy.RemovedSeries, 1)
				assert.Equal(t, after.Series, legacy.Series)
			} else {
				assert.Equal(t, update, legacy)
			}
		})
	}
	before := &model.DashboardQueryResult{From: 1000, To: 10000, Series: []model.DashboardSeries{{RefID: "instant", Metric: "active_requests", Labels: map[string]string{"node": "ran-us2"}, Points: []model.DashboardPoint{{Ts: 9999, Value: &one}}}}}
	after := &model.DashboardQueryResult{From: 1000, To: 15000, Series: []model.DashboardSeries{{RefID: "instant", Metric: "active_requests", Labels: map[string]string{"node": "ran-us2"}, Points: []model.DashboardPoint{{Ts: 14999, Value: &one}}}}}
	update := dashboardDataDelta(before, after, true)
	require.Len(t, update.RemovedPoints, 1)
	assert.Equal(t, []int64{9999}, update.RemovedPoints[0].Timestamps)
	assert.Equal(t, after.Series, update.Series)
	after.Series = nil
	for _, enabled := range []bool{false, true} {
		update := dashboardDataDelta(before, after, enabled)
		assert.Empty(t, update.Series)
		assert.Empty(t, update.RemovedPoints)
		require.Len(t, update.RemovedSeries, 1)
		assert.Equal(t, "instant", update.RemovedSeries[0].RefID)
	}
}

func TestDashboardPointDeltaCapability(t *testing.T) {
	for _, test := range []struct {
		field          string
		valid, enabled bool
	}{
		{"", true, false},
		{`,"point_deltas":false`, true, false},
		{`,"point_deltas":true`, true, true},
		{`,"point_deltas":"true"`, false, false},
		{`,"point_deltas":1`, false, false},
	} {
		t.Run(test.field, func(t *testing.T) {
			context, _ := gin.CreateTestContext(httptest.NewRecorder())
			context.Set("role", common.RoleRootUser)
			context.Request = httptest.NewRequest(http.MethodPost, "/api/dashboard/stream", strings.NewReader(`{"from":1000,"to":2000,"interval_ms":1000,"queries":[{"refId":"A","metric":"requests"}]`+test.field+`}`))
			context.Request.Header.Set("Content-Type", "application/json")
			query, ok := readDashboardQuery(context)
			assert.Equal(t, test.valid, ok)
			assert.Equal(t, test.enabled, query.PointDeltas)
		})
	}
}

func TestDashboardStreamLargeProgressiveUpdate(t *testing.T) {
	// The stream permits 50,000 points. Sibling points must not consume
	// the JSON nesting budget as new series arrive after the first snapshot.
	const start = 1_700_000_000_000
	points := make([]model.DashboardPoint, 2000)
	for i := range points {
		value := float64(i) / 4
		points[i] = model.DashboardPoint{Ts: start + int64(i)*5000, Value: &value}
	}
	next := &model.DashboardQueryResult{From: start, To: start + 2000*5000}
	for i := range 25 {
		next.Series = append(next.Series, model.DashboardSeries{
			RefID: "qps", Metric: "monitor_requests_rate", Labels: map[string]string{"model": strconv.Itoa(i)}, Points: points,
		})
	}
	initial := &model.DashboardQueryResult{From: next.From, To: next.To, Series: next.Series[:1]}
	update := dashboardDataDelta(initial, next, true)
	complete := true
	update.Complete = &complete
	body, err := common.Marshal(update)
	require.NoError(t, err)
	var received dashboardDataUpdate
	require.NoError(t, common.Unmarshal(body, &received))
	require.NotNil(t, received.DashboardQueryResult)
	require.Len(t, received.Series, 24)
	assert.Equal(t, &complete, received.Complete)
	assert.Equal(t, next.Series[24], received.Series[23])
}

func TestDashboardStreamGzipNegotiation(t *testing.T) {
	for _, test := range []struct {
		name    string
		values  []string
		allowed bool
	}{
		{"absent", nil, false},
		{"identity", []string{"identity"}, false},
		{"gzip", []string{"gzip"}, true},
		{"case and whitespace", []string{"br, GZip ; Q = 0.5"}, true},
		{"multiple headers", []string{"br", "gzip;q=1.000"}, true},
		{"zero", []string{"gzip;q=0"}, false},
		{"decimal zero", []string{"gzip;q=0.000"}, false},
		{"positive fraction", []string{"gzip;q=0.001"}, true},
		{"wildcard", []string{"br, *;q=0.5"}, true},
		{"explicit refusal overrides wildcard", []string{"*;q=1", "gzip;q=0"}, false},
		{"explicit acceptance overrides wildcard", []string{"*;q=0", "gzip;q=0.5"}, true},
		{"conflicting duplicate", []string{"gzip;q=1", "gzip;q=0"}, false},
		{"substring is not a coding", []string{"not-gzip, gzip2"}, false},
		{"invalid quality", []string{"gzip;q=fast, *;q=1"}, false},
		{"invalid decimal", []string{"gzip;q=.5"}, false},
		{"too much precision", []string{"gzip;q=0.0001"}, false},
		{"greater than one", []string{"gzip;q=1.001"}, false},
		{"negative quality", []string{"gzip;q=-1"}, false},
		{"quoted quality", []string{`gzip;q="0.5"`}, false},
		{"duplicate parameter", []string{"gzip;q=0;q=1"}, false},
		{"unknown parameter", []string{"gzip;level=1"}, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			header := http.Header{}
			for _, value := range test.values {
				header.Add("Accept-Encoding", value)
			}
			assert.Equal(t, test.allowed, acceptsDashboardGzip(header))
		})
	}
}

func TestDashboardStreamCredentialExpiry(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for i, test := range []struct {
		name       string
		expiresIn  time.Duration
		cancel     bool
		wantStatus int
	}{
		{"expired within authentication clock skew", -time.Second, false, http.StatusUnauthorized},
		{"expires while waiting for initial query", 2 * time.Second, false, http.StatusUnauthorized},
		{"request cancellation with a valid credential", time.Minute, true, http.StatusServiceUnavailable},
	} {
		t.Run(test.name, func(t *testing.T) {
			identity := service.AuthIdentity{UserID: 1, SessionID: "dashboard-expiry-fixture", UserAuthVersion: 1, SessionVersion: 1}
			raw, _, err := service.IssueAccessToken(identity)
			require.NoError(t, err)
			claims := jwt.MapClaims{}
			_, _, err = jwt.NewParser().ParseUnverified(raw, claims)
			require.NoError(t, err)
			expires := time.Now().Add(test.expiresIn).Unix()
			claims["exp"] = expires
			mac := hmac.New(sha256.New, []byte(common.SessionSecret))
			_, err = mac.Write([]byte("new-api/auth/access/v1"))
			require.NoError(t, err)
			raw, err = jwt.NewWithClaims(jwt.SigningMethodHS256, claims).SignedString(mac.Sum(nil))
			require.NoError(t, err)
			parsed, err := service.ParseAccessToken(raw)
			require.NoError(t, err, "the authentication clock-skew allowance accepts this credential")
			require.Equal(t, identity, parsed)
			rolling := false
			query := model.DashboardQuery{From: 1000000, To: 1060000, IntervalMS: 1000, Rolling: &rolling, Queries: []model.DashboardTarget{{RefID: fmt.Sprintf("expiry%d", i), Metric: "requests"}}}
			require.NoError(t, model.ValidateDashboardQuery(&query))
			body, err := common.Marshal(query)
			require.NoError(t, err)
			// Hold an already-running shared query until the request's own deadline or cancellation.
			key := sha256.Sum256(append([]byte(fmt.Sprintf("%p/%p/%s/%s/", model.DB, model.LOG_DB, os.Getenv("DASHBOARD_BUSINESS_SOURCE"), os.Getenv("DASHBOARD_METRIC_NODES"))), body...))
			release, started := make(chan struct{}), make(chan struct{})
			flight := dashboardQueries.flights.DoChan(fmt.Sprintf("%x", key), func() (any, error) {
				close(started)
				<-release
				return &model.DashboardQueryResult{From: query.From, To: query.To}, nil
			})
			<-started
			defer func() { close(release); <-flight }()
			recorder := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(recorder)
			c.Set("id", identity.UserID)
			c.Set("role", common.RoleRootUser)
			c.Set("session_id", identity.SessionID)
			c.Set("auth_version", identity.UserAuthVersion)
			c.Set("session_version", identity.SessionVersion)
			requestContext, cancel := context.WithCancel(t.Context())
			defer cancel()
			if test.cancel {
				cancel()
			}
			c.Request = httptest.NewRequestWithContext(requestContext, http.MethodPost, "/api/dashboard/stream", bytes.NewReader(body))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Request.Header.Set("Authorization", "Bearer "+raw)
			require.Equal(t, expires, middleware.DashboardAccessTokenExpiry(c))
			StreamDashboard(c)
			require.Equal(t, test.wantStatus, recorder.Code, recorder.Body.String())
			assert.NotContains(t, recorder.Header().Get("Content-Type"), "text/event-stream")
			var response struct {
				Success bool   `json:"success"`
				Code    string `json:"code"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			assert.False(t, response.Success)
			if test.wantStatus == http.StatusUnauthorized {
				assert.Equal(t, "AUTH_TOKEN_EXPIRED", response.Code)
			} else {
				assert.Empty(t, response.Code)
			}
		})
	}
}

func readDashboardStreamTestEvent(t *testing.T, reader *bufio.Reader) (string, dashboardDataUpdate) {
	t.Helper()
	event := ""
	var update dashboardDataUpdate
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		if value, found := strings.CutPrefix(line, "event: "); found {
			event = strings.TrimSpace(value)
		}
		if value, found := strings.CutPrefix(line, "data: "); found {
			require.NoError(t, common.UnmarshalJsonStr(strings.TrimSpace(value), &update))
		}
		if line == "\n" {
			return event, update
		}
	}
}

func TestDashboardStreamProgressiveSnapshot(t *testing.T) {
	previousDB, previousLogDB := model.DB, model.LOG_DB
	previousMain, previousLog := common.MainDatabaseType(), common.LogDatabaseType()
	previousRedis, previousMemory, previousSecret := common.RedisEnabled, common.MemoryCacheEnabled, common.SessionSecret
	common.RedisEnabled, common.MemoryCacheEnabled = false, false
	common.SessionSecret = "dashboard-progressive-isolated-secret"
	t.Cleanup(func() {
		model.DB, model.LOG_DB = previousDB, previousLogDB
		common.SetDatabaseTypes(previousMain, previousLog)
		common.RedisEnabled, common.MemoryCacheEnabled, common.SessionSecret = previousRedis, previousMemory, previousSecret
	})
	db, _ := newAuditTestDatabase(t, "sqlite", "")
	model.DB, model.LOG_DB = db, db
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	require.NoError(t, db.AutoMigrate(&model.User{}, &model.UserSession{}))
	user := model.User{Username: "progressive-root", AffCode: "progressive", Password: "unused", Role: common.RoleRootUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1}
	require.NoError(t, db.Create(&user).Error)
	bundle, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "progressive-fixture")
	require.NoError(t, err)
	t.Setenv("DASHBOARD_BUSINESS_SOURCES", "")
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", "")
	t.Setenv("DASHBOARD_METRIC_NODES", "")
	t.Run("historical Key tables stay subscribed until the cold hour is ready", func(t *testing.T) {
		require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.Log{}, &model.ChannelBalanceSample{}))
		ch := model.Channel{Id: 91, Name: "DeepSeek", Type: constant.ChannelTypeDeepSeek, Key: "synthetic-key-for-dashboard"}
		require.NoError(t, db.Create(&ch).Error)
		hour := time.Now().UTC().Truncate(time.Hour).Add(-48 * time.Hour).Unix()
		identity := ch.KeyIdentity(ch.Key)
		meta := fmt.Sprintf(`{"cache_tokens":20,"input_tokens_total":100,"request_path":"/v1/chat/completions","admin_info":{"official_usage_key_identity":%q,"usage_billing_path":"upstream","upstream_usage_verified":true}}`, identity)
		require.NoError(t, db.Create(&model.Log{Id: 310001, ChannelId: ch.Id, CreatedAt: hour + 1, Type: model.LogTypeConsume, ModelName: "deepseek-flash", PromptTokens: 100, CompletionTokens: 10, Other: meta}).Error)
		ids, err := ch.BalanceHistoryIdentityByKey()
		require.NoError(t, err)
		for i, v := range []string{"100", "92"} {
			at := hour + int64(i+1)*60
			encoded, err := common.Marshal([]model.ChannelKeyBalance{{HistoryIdentity: ids[identity], RawBalance: v, RawCurrency: "CNY", ObservedAt: at}})
			require.NoError(t, err)
			require.NoError(t, db.Create(&model.ChannelBalanceSample{ChannelID: ch.Id, CheckedAt: at, ConfigurationHash: "same", Success: true, KeyBalancesJSON: string(encoded)}).Error)
		}
		rolling := false
		q := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 60000, Rolling: &rolling, PointDeltas: true}
		for _, metric := range []string{"channel_key_tokens", "channel_key_official_cost", "channel_account_balance_decrease"} {
			q.Queries = append(q.Queries, model.DashboardTarget{RefID: metric, Metric: metric, Instant: true, Filters: model.DashboardFilters{Channels: []int{ch.Id}}})
		}
		router := gin.New()
		router.POST("/api/dashboard/stream", middleware.AdminAuth(), StreamDashboard)
		server := httptest.NewServer(router)
		defer server.Close()
		body, err := common.Marshal(q)
		require.NoError(t, err)
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+bundle.AccessToken)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Dashboard-Progressive", "1")
		resp, err := server.Client().Do(req)
		require.NoError(t, err)
		defer resp.Body.Close()
		require.Equal(t, http.StatusOK, resp.StatusCode)
		reader := bufio.NewReader(resp.Body)
		event, first := readDashboardStreamTestEvent(t, reader)
		require.Equal(t, "snapshot", event)
		require.NotNil(t, first.Complete)
		require.False(t, *first.Complete)
		require.Len(t, first.Coverage, 3)
		for _, item := range first.Coverage {
			assert.Equal(t, "channel_key_aggregation_pending", item.Reason)
		}
		event, next := readDashboardStreamTestEvent(t, reader)
		require.Equal(t, "update", event)
		require.NotNil(t, next.Complete)
		require.True(t, *next.Complete)
		values := map[string]float64{}
		for _, series := range next.Series {
			require.Len(t, series.Points, 1)
			require.NotNil(t, series.Points[0].Value)
			values[series.Metric] = *series.Points[0].Value
		}
		assert.Equal(t, 110.0, values["channel_key_tokens"])
		assert.Positive(t, values["channel_key_official_cost"])
		assert.Equal(t, 8.0, values["channel_account_balance_decrease"])

		// A warm Key projection should reach the client even when Prometheus
		// has not returned a single sample for the other panels yet.
		started, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		history := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			once.Do(func() { close(started) })
			select {
			case <-release:
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
			case <-r.Context().Done():
			}
		}))
		defer history.Close()
		defer close(release)
		t.Setenv("PROMETHEUS_QUERY_URL", history.URL)
		q.Queries = append(q.Queries, model.DashboardTarget{RefID: "slow_history", Metric: "monitor_requests_rate", GroupBy: "node"})
		body, err = common.Marshal(q)
		require.NoError(t, err)
		mixed, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(body))
		require.NoError(t, err)
		mixed.Header = req.Header.Clone()
		response, err := server.Client().Do(mixed)
		require.NoError(t, err)
		defer response.Body.Close()
		event, snapshot := readDashboardStreamTestEvent(t, bufio.NewReader(response.Body))
		require.Equal(t, "snapshot", event)
		require.NotNil(t, snapshot.Complete)
		assert.False(t, *snapshot.Complete)
		require.Len(t, snapshot.Series, len(values))
		for _, series := range snapshot.Series {
			require.Len(t, series.Points, 1)
			require.NotNil(t, series.Points[0].Value)
			assert.Equal(t, values[series.Metric], *series.Points[0].Value)
		}
		select {
		case <-started:
		case <-ctx.Done():
			t.Fatal("expected the remote history query to start")
		}
	})
	for _, test := range []struct {
		name, fast string
		onlySlow   bool
		cancel     bool
		historical bool
		legacy     bool
	}{
		{"fast value before blocked history", "value", false, false, false, false},
		{"empty fast source still follows history", "empty", false, false, false, false},
		{"failed fast source retains unavailable coverage", "failed", false, false, false, false},
		{"cancel during pending history", "value", false, true, false, false},
		{"range-only query keeps ordinary snapshot", "value", true, false, false, false},
		{"historical query receives progressive data", "value", false, false, true, false},
		{"unnegotiated client receives complete snapshot", "value", false, false, false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			release, historyStarted := make(chan struct{}), make(chan struct{})
			var startOnce, releaseOnce sync.Once
			unblock := func() { releaseOnce.Do(func() { close(release) }) }
			defer unblock()
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				require.NoError(t, r.ParseForm())
				refs := regexp.MustCompile(`"dashboard_ref","(q[0-9]+)"`).FindAllStringSubmatch(r.Form.Get("query"), -1)
				if r.URL.Path == "/api/v1/query_range" {
					startOnce.Do(func() { close(historyStarted) })
					if !test.onlySlow && !test.legacy && test.fast == "value" {
						select {
						case <-release:
						case <-r.Context().Done():
							return
						}
					}
				} else if test.fast == "failed" {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				rows := []any{}
				kind := "vector"
				for _, ref := range refs {
					row := map[string]any{"metric": map[string]string{"dashboard_ref": ref[1], "node": "fixture"}}
					if r.URL.Path == "/api/v1/query_range" {
						kind = "matrix"
						at, err := strconv.ParseInt(r.Form.Get("start"), 10, 64)
						require.NoError(t, err)
						row["values"] = [][]any{{at, "7"}, {at + 5, "9"}}
					} else {
						if test.fast == "empty" {
							continue
						}
						at, err := strconv.ParseInt(r.Form.Get("time"), 10, 64)
						require.NoError(t, err)
						row["value"] = []any{at, "3"}
					}
					rows = append(rows, row)
				}
				body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": rows}})
				require.NoError(t, err)
				_, _ = w.Write(body)
			}))
			defer upstream.Close()
			t.Setenv("PROMETHEUS_QUERY_URL", upstream.URL)
			handlerFinished := make(chan struct{})
			router := gin.New()
			router.POST("/api/dashboard/stream", middleware.AdminAuth(), func(c *gin.Context) {
				defer close(handlerFinished)
				StreamDashboard(c)
			})
			server := httptest.NewServer(router)
			defer server.Close()
			requestCtx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
			defer cancel()
			rolling := !test.historical
			at := time.Now().Unix() / 5 * 5000
			query := model.DashboardQuery{From: at - 60000, To: at, IntervalMS: 5000, Rolling: &rolling, PointDeltas: true, Queries: []model.DashboardTarget{{RefID: "fast_" + test.fast + fmt.Sprint(test.cancel), Metric: "monitor_active_requests", Instant: true}, {RefID: "qps", Metric: "monitor_requests_rate", Instant: true}, {RefID: "slow", Metric: "monitor_requests_rate", GroupBy: "node"}}}
			if test.onlySlow {
				query.Queries = query.Queries[2:]
			}
			require.NoError(t, model.ValidateDashboardQuery(&query))
			body, err := common.Marshal(query)
			require.NoError(t, err)
			request, err := http.NewRequestWithContext(requestCtx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(body))
			require.NoError(t, err)
			request.Header.Set("Authorization", "Bearer "+bundle.AccessToken)
			request.Header.Set("Content-Type", "application/json")
			if !test.legacy {
				request.Header.Set("X-Dashboard-Progressive", "1")
			}
			response, err := server.Client().Do(request)
			require.NoError(t, err)
			defer response.Body.Close()
			require.Equal(t, http.StatusOK, response.StatusCode)
			reader := bufio.NewReader(response.Body)
			event, first := readDashboardStreamTestEvent(t, reader)
			require.Equal(t, "snapshot", event)
			require.NotNil(t, first.DashboardQueryResult)
			if test.onlySlow || test.legacy || test.fast != "value" {
				if test.legacy {
					require.NotNil(t, first.Complete)
					assert.True(t, *first.Complete, "legacy clients must receive only the completed first snapshot")
				}
				for first.Complete != nil && !*first.Complete {
					_, first = readDashboardStreamTestEvent(t, reader)
				}
				require.Len(t, first.Coverage, len(query.Queries))
				for _, coverage := range first.Coverage {
					assert.NotEqual(t, "dashboard_source_preparing", coverage.Reason)
					if test.fast != "value" && strings.HasPrefix(coverage.RefID, "fast_") {
						assert.Contains(t, []string{"monitoring_no_samples", "monitoring_source_unavailable"}, coverage.Reason)
					}
				}
			} else {
				require.Len(t, first.Coverage, 3)
				require.NotNil(t, first.Complete)
				assert.False(t, *first.Complete)
				for _, coverage := range first.Coverage {
					if coverage.RefID == "slow" {
						assert.Equal(t, "dashboard_source_preparing", coverage.Reason)
					}
				}
				require.Len(t, first.Series, 2, "both concurrency and QPS arrive before the blocked range")
				if test.fast == "value" {
					require.NotNil(t, first.Series[0].Points[0].Value)
					assert.Equal(t, 3.0, *first.Series[0].Points[0].Value)
				} else {
					assert.Nil(t, first.Series[0].Points[0].Value)
					assert.Contains(t, []string{"monitoring_no_samples", "monitoring_source_unavailable"}, first.Coverage[0].Reason)
				}
				select {
				case <-historyStarted:
				case <-requestCtx.Done():
					t.Fatal("the pending history source did not start")
				}
				if !test.cancel {
					unblock()
					slowReceived := false
					for {
						event, update := readDashboardStreamTestEvent(t, reader)
						require.Equal(t, "update", event)
						for _, series := range update.Series {
							assert.Equal(t, "slow", series.RefID, "unchanged fast points must not be sent twice")
							slowReceived = slowReceived || series.RefID == "slow"
						}
						require.Len(t, update.Coverage, 3, "all source coverages remain available")
						assert.Empty(t, update.RemovedSeries)
						if update.Complete != nil && *update.Complete {
							for _, coverage := range update.Coverage {
								assert.NotEqual(t, "dashboard_source_preparing", coverage.Reason)
							}
							break
						}
					}
					assert.True(t, slowReceived)
				}
			}
			cancel()
			_, _ = io.Copy(io.Discard, response.Body)
			select {
			case <-handlerFinished:
			case <-time.After(2 * time.Second):
				t.Fatal("request cancellation did not finish the stream and pending wrapper")
			}
			unblock()
		})
	}
}

func TestDashboardQueryProgressSharedCancellation(t *testing.T) {
	fastGate, slowGate := make(chan struct{}), make(chan struct{})
	var fastOnce, slowOnce sync.Once
	openFast := func() { fastOnce.Do(func() { close(fastGate) }) }
	openSlow := func() { slowOnce.Do(func() { close(slowGate) }) }
	defer openFast()
	defer openSlow()
	var reads atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		require.NoError(t, r.ParseForm())
		kind, ref, gate := "vector", "q0", fastGate
		if r.URL.Path == "/api/v1/query_range" {
			kind, ref, gate = "matrix", "q1", slowGate
		}
		select {
		case <-gate:
		case <-r.Context().Done():
			return
		}
		row := map[string]any{"metric": map[string]string{"dashboard_ref": ref}}
		field := "time"
		if kind == "matrix" {
			field = "start"
		}
		at, err := strconv.ParseInt(r.Form.Get(field), 10, 64)
		require.NoError(t, err)
		if kind == "matrix" {
			row["values"] = [][]any{{at, "7"}}
		} else {
			row["value"] = []any{at, "3"}
		}
		body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": []any{row}}})
		require.NoError(t, err)
		_, _ = w.Write(body)
	}))
	defer upstream.Close()
	t.Setenv("PROMETHEUS_QUERY_URL", upstream.URL)
	t.Setenv("DASHBOARD_BUSINESS_SOURCES", "")
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", "")
	t.Setenv("DASHBOARD_METRIC_NODES", "")
	at := time.Now().Unix() / 5 * 5000
	query := model.DashboardQuery{From: at - 60000, To: at, IntervalMS: 5000, Queries: []model.DashboardTarget{{RefID: "sharedFast", Metric: "monitor_active_requests", Instant: true}, {RefID: "sharedSlow", Metric: "monitor_requests_rate"}}}
	require.NoError(t, model.ValidateDashboardQuery(&query))
	encoded, err := common.Marshal(query)
	require.NoError(t, err)
	key := sha256.Sum256(append([]byte(fmt.Sprintf("%p/%p/%s/%s/", model.DB, model.LOG_DB, os.Getenv("DASHBOARD_BUSINESS_SOURCE"), os.Getenv("DASHBOARD_METRIC_NODES"))), encoded...))
	ctxA, cancelA := context.WithCancel(t.Context())
	defer cancelA()
	ctxB, cancelB := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancelB()
	fastA, fastB, slowB := make(chan struct{}, 1), make(chan struct{}, 1), make(chan struct{}, 1)
	resultA, resultB := make(chan error, 1), make(chan *model.DashboardQueryResult, 1)
	go func() {
		_, err := cachedDashboardQuery(ctxA, query, func(part *model.DashboardQueryResult) {
			for _, series := range part.Series {
				if series.RefID == "sharedFast" {
					fastA <- struct{}{}
				}
			}
		})
		resultA <- err
	}()
	go func() {
		value, err := cachedDashboardQuery(ctxB, query, func(part *model.DashboardQueryResult) {
			for _, series := range part.Series {
				if series.RefID == "sharedFast" {
					fastB <- struct{}{}
				} else if series.RefID == "sharedSlow" {
					slowB <- struct{}{}
				}
			}
		})
		assert.NoError(t, err)
		resultB <- value
	}()
	require.Eventually(t, func() bool {
		dashboardQueries.Lock()
		defer dashboardQueries.Unlock()
		return len(dashboardQueries.listeners[key]) == 2
	}, time.Second, time.Millisecond, "both subscribers must join the same shared work before releasing its source")
	openFast()
	for _, arrived := range []chan struct{}{fastA, fastB} {
		select {
		case <-arrived:
		case <-ctxB.Done():
			t.Fatal("a subscriber missed the completed fast batch")
		}
	}
	cancelA()
	require.ErrorIs(t, <-resultA, context.Canceled)
	openSlow()
	select {
	case value := <-resultB:
		require.NotNil(t, value)
		require.Len(t, value.Series, 2)
	case <-ctxB.Done():
		t.Fatal("cancelling one subscriber interrupted the other")
	}
	assert.EqualValues(t, 2, reads.Load(), "one instant and one range read are shared by both subscribers")
	dashboardQueries.Lock()
	assert.Empty(t, dashboardQueries.listeners[key])
	dashboardQueries.Unlock()
}

func TestPersonalDashboardDatabaseMatrix(t *testing.T) {
	for _, dialect := range []struct{ name, env string }{{"sqlite", ""}, {"mysql", "TEST_MYSQL_DSN"}, {"postgres", "TEST_POSTGRES_DSN"}} {
		t.Run(dialect.name, func(t *testing.T) {
			if dialect.env != "" && os.Getenv(dialect.env) == "" {
				t.Skip("set " + dialect.env)
			}
			db := modelManagementDB(t, dialect.name, os.Getenv(dialect.env))
			user := model.User{Username: "board-user", AffCode: "bd01", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Quota: 13579, Setting: `{"language":"en","future_setting":{"keep":true}}`}
			other := model.User{Username: "board-other", AffCode: "bd02", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Setting: `{"language":"fr"}`}
			require.NoError(t, db.Create(&user).Error)
			require.NoError(t, db.Create(&other).Error)
			route := gin.New()
			route.Use(func(c *gin.Context) { c.Set("id", user.Id); c.Set("role", common.RoleRootUser) })
			route.GET("/self/dashboards", GetPersonalDashboard)
			route.PUT("/self/dashboards", SavePersonalDashboard)
			route.PUT("/self", UpdateSelf)
			route.PUT("/preferences", UpdateUserSetting)
			request := func(method, path string, body []byte) *httptest.ResponseRecorder {
				r := httptest.NewRequest(method, path, bytes.NewReader(body))
				r.Header.Set("Content-Type", "application/json")
				w := httptest.NewRecorder()
				route.ServeHTTP(w, r)
				return w
			}
			decode := func(w *httptest.ResponseRecorder) dto.DashboardConfigResponse {
				var result struct {
					Success bool                        `json:"success"`
					Data    dto.DashboardConfigResponse `json:"data"`
				}
				require.NoError(t, common.Unmarshal(w.Body.Bytes(), &result))
				require.True(t, result.Success, w.Body.String())
				return result.Data
			}
			initial := decode(request(http.MethodGet, "/self/dashboards?user_id="+fmt.Sprint(other.Id), nil))
			assert.Zero(t, initial.Revision)
			assert.Nil(t, initial.Config)
			config := dashboardFixture()
			payload, err := common.Marshal(dto.DashboardConfigResponse{Config: config})
			require.NoError(t, err)
			t.Run("bridge refuses writes while legacy master exists", func(t *testing.T) {
				t.Setenv("DASHBOARD_CONFIG_READ_ONLY", "true")
				assert.Equal(t, http.StatusServiceUnavailable, request(http.MethodPut, "/self/dashboards", payload).Code)
				assert.Equal(t, initial, decode(request(http.MethodGet, "/self/dashboards", nil)))
			})
			saved := decode(request(http.MethodPut, "/self/dashboards", payload))
			assert.EqualValues(t, 1, saved.Revision)
			assert.Equal(t, config, saved.Config)
			assert.Equal(t, saved, decode(request(http.MethodGet, "/self/dashboards", nil)))
			assert.Equal(t, http.StatusConflict, request(http.MethodPut, "/self/dashboards", payload).Code)
			var current model.User
			require.NoError(t, db.First(&current, user.Id).Error)
			assert.Contains(t, current.Setting, `"future_setting":{"keep":true}`)
			assert.Contains(t, current.Setting, `"language":"en"`)
			assert.Equal(t, 13579, current.Quota)
			require.NoError(t, db.First(&other, other.Id).Error)
			assert.Equal(t, `{"language":"fr"}`, other.Setting)
			// An older preference form must preserve the independent dashboard revision.
			for _, preference := range []struct{ path, body string }{{"/self", `{"language":"zh"}`}, {"/preferences", `{"notify_type":"email","notification_email":"notice@example.test","quota_warning_threshold":20}`}} {
				response := request(http.MethodPut, preference.path, []byte(preference.body))
				var result struct {
					Success bool `json:"success"`
				}
				require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
				require.True(t, result.Success, response.Body.String())
			}
			afterPreferences, err := model.GetPersonalDashboard(user.Id)
			require.NoError(t, err)
			assert.Equal(t, saved, afterPreferences)
			require.NoError(t, db.First(&current, user.Id).Error)
			assert.Equal(t, "zh", current.GetSetting().Language)
			assert.Equal(t, "notice@example.test", current.GetSetting().NotificationEmail)
			// A pre-dashboard User snapshot used for a profile update cannot own settings.
			stale := model.User{Id: user.Id, DisplayName: "Renamed", Setting: user.Setting}
			require.NoError(t, stale.Update(false))
			afterProfile, err := model.GetPersonalDashboard(user.Id)
			require.NoError(t, err)
			assert.Equal(t, saved, afterProfile)
			require.NoError(t, db.First(&current, user.Id).Error)
			assert.Equal(t, "zh", current.GetSetting().Language)
			assert.Equal(t, "notice@example.test", current.GetSetting().NotificationEmail)

			start := make(chan struct{})
			results := make(chan error, 2)
			for range 2 {
				go func() { <-start; _, e := model.SavePersonalDashboard(user.Id, 1, config); results <- e }()
			}
			close(start)
			successes, conflicts := 0, 0
			for range 2 {
				err := <-results
				if err == nil {
					successes++
				} else if errors.Is(err, model.ErrDashboardRevisionConflict) {
					conflicts++
				} else {
					require.NoError(t, err)
				}
			}
			assert.Equal(t, 1, successes)
			assert.Equal(t, 1, conflicts)
			concurrent, err := model.GetPersonalDashboard(user.Id)
			require.NoError(t, err)
			assert.EqualValues(t, 2, concurrent.Revision)

			for _, invalid := range []string{`{"revision":2}`, `{"revision":null,"config":null}`, `{"revision":2.5,"config":null}`, `{"revision":2,"config":null,"user_id":` + fmt.Sprint(other.Id) + `}`, strings.Repeat(" ", dto.MaxDashboardConfigBytes) + `{}`} {
				assert.Equal(t, http.StatusBadRequest, request(http.MethodPut, "/self/dashboards", []byte(invalid)).Code)
			}
			for _, mutate := range []func(*dto.DashboardConfig){
				func(c *dto.DashboardConfig) { c.Boards[0].Panels[0].Source = "live" },
				func(c *dto.DashboardConfig) { c.Boards[0].Panels[0].Metric = "profit" },
				func(c *dto.DashboardConfig) {
					c.Boards[0].Panels[0].Source = "sources"
					c.Boards[0].Panels[0].Dimension = "client"
				},
				func(c *dto.DashboardConfig) { c.Boards[0].Panels[0].Filters.Username = "other" },
				func(c *dto.DashboardConfig) { c.Boards[0].Panels[0].Layout.X = 11 },
				func(c *dto.DashboardConfig) { c.Boards[0].Panels[0].Layout.Y = 4097 },
				func(c *dto.DashboardConfig) { c.Boards[0].Panels = append(c.Boards[0].Panels, c.Boards[0].Panels[0]) },
				func(c *dto.DashboardConfig) {
					c.Boards[0].Panels[0].Time = &dto.DashboardTime{Range: "15m", Granularity: "minute", Refresh: 5}
				},
			} {
				invalid := dashboardFixture()
				mutate(invalid)
				b, err := common.Marshal(dto.DashboardConfigResponse{Revision: 2, Config: invalid})
				require.NoError(t, err)
				assert.Equal(t, http.StatusBadRequest, request(http.MethodPut, "/self/dashboards", b).Code)
			}
			// A stale privileged context cannot bypass the authoritative stored role.
			afterInvalid, err := model.GetPersonalDashboard(user.Id)
			require.NoError(t, err)
			assert.Equal(t, concurrent, afterInvalid)
			require.NoError(t, db.Model(&user).Update("role", common.RoleAdminUser).Error)
			admin := dashboardFixture()
			admin.Boards[0].Panels[0].Filters.Username = "selected-user"
			privileged := admin.Boards[0].Panels[0]
			privileged.ID = "admin-profit"
			privileged.Metric = "profit"
			admin.Boards[0].Panels = append(admin.Boards[0].Panels, privileged)
			adminSaved, err := model.SavePersonalDashboard(user.Id, 2, admin)
			require.NoError(t, err)
			require.Len(t, adminSaved.Config.Boards[0].Panels, 2)
			require.NoError(t, db.First(&current, user.Id).Error)
			raw := current.Setting
			require.NoError(t, db.Model(&user).Update("role", common.RoleCommonUser).Error)
			filtered := decode(request(http.MethodGet, "/self/dashboards", nil))
			require.Len(t, filtered.Config.Boards[0].Panels, 1)
			assert.Empty(t, filtered.Config.Boards[0].Panels[0].Filters.Username)
			require.NoError(t, db.First(&current, user.Id).Error)
			assert.Equal(t, raw, current.Setting, "GET must not rewrite saved admin configuration")
			reset, err := model.SavePersonalDashboard(user.Id, 3, nil)
			require.NoError(t, err)
			assert.Nil(t, reset.Config)
			assert.EqualValues(t, 4, reset.Revision)
		})
	}
}

func TestDashboardConfigCapabilities(t *testing.T) {
	for _, tc := range []struct {
		name, source, metric, dimension, chart string
		valid                                  bool
	}{
		{"usage cache", "usage", "cache_read", "model", "area", true},
		{"client requests", "sources", "requests", "client", "bar", true},
		{"client cache unsupported", "sources", "cache_read", "client", "stat", false},
		{"live concurrency total", "live", "concurrency", "total", "stat", true},
		{"live concurrency model unsupported", "live", "concurrency", "model", "line", false},
		{"live latency pie unsupported", "live", "latency", "total", "pie", false},
		{"live requests pie unsupported", "live", "requests", "model", "pie", false},
		{"profit pie unsupported", "usage", "profit", "model", "pie", false},
		{"unknown metric", "usage", "unknown", "model", "line", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := dashboardFixture()
			p := &c.Boards[0].Panels[0]
			p.Source, p.Metric, p.Dimension, p.Chart = tc.source, tc.metric, tc.dimension, tc.chart
			assert.Equal(t, tc.valid, c.Validate(true) == nil)
		})
	}
	c := dashboardFixture()
	p := &c.Boards[0].Panels[0]
	p.Source, p.Metric, p.Dimension = "live", "concurrency", "total"
	p.Filters.Model = "specific-model"
	assert.ErrorIs(t, c.Validate(true), dto.ErrDashboardConfigInvalid)
	p.Metric = "requests"
	p.Filters.Model = strings.Repeat("x", 129)
	assert.ErrorIs(t, c.Validate(true), dto.ErrDashboardConfigInvalid)
}

func TestGatewayActivityCalendarRanges(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.FixedZone("CST", 8*3600)).Unix()
	for _, tc := range []struct {
		name    string
		seconds int64
		hours   int
	}{
		{"yesterday", 86400, 24},
		{"today including a partial hour", 3600 + 651, 2},
		{"first minute of the day", 20, 1},
		{"seven calendar days", 6*86400 + 651, 145},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := start + tc.seconds - 1
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if !assert.NoError(t, r.ParseForm()) {
					return
				}
				if r.URL.Path == "/api/v1/query" {
					assert.Equal(t, strconv.FormatInt(end, 10), r.Form.Get("time"))
					assert.Contains(t, r.Form.Get("query"), fmt.Sprintf("[%ds]", tc.seconds))
					_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
					return
				}
				last, err := strconv.ParseInt(r.Form.Get("end"), 10, 64)
				if !assert.NoError(t, err) {
					return
				}
				length := int64(3600)
				if last == end && tc.seconds%3600 != 0 {
					length = tc.seconds % 3600
				}
				assert.Contains(t, r.Form.Get("query"), fmt.Sprintf("[%ds]", length))
				assert.LessOrEqual(t, last, end)
				_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"scope":"total","stat":"requests"},"values":[[%d,"7"]]}]}}`, last)
			}))
			defer server.Close()
			t.Setenv("PROMETHEUS_QUERY_URL", server.URL)
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, fmt.Sprintf("/summary?diagnostics=true&start_timestamp=%d&end_timestamp=%d", start, end), nil)
			GetDashboardPerfMetricsSummary(c)
			require.Equal(t, http.StatusOK, w.Code)
			var response struct {
				Data perfmetrics.GlobalPerformanceSummary `json:"data"`
			}
			require.NoError(t, common.Unmarshal(w.Body.Bytes(), &response))
			assert.Equal(t, start, response.Data.WindowStart)
			assert.Equal(t, end, response.Data.WindowEnd)
			hours := response.Data.Diagnostics.Hours
			require.Len(t, hours, tc.hours)
			assert.Equal(t, start, hours[0].Ts)
			assert.Equal(t, start+int64(tc.hours-1)*3600, hours[tc.hours-1].Ts)
			require.NotNil(t, hours[tc.hours-1].RequestCount)
			assert.Equal(t, 7.0, *hours[tc.hours-1].RequestCount)
		})
	}
}

func TestGatewayActivityInvalidRanges(t *testing.T) {
	for _, params := range []string{
		"start_timestamp=1700000000",
		"start_timestamp=bad&end_timestamp=1700000000",
		"start_timestamp=2&end_timestamp=1",
		"start_timestamp=1&end_timestamp=700000",
		"start_timestamp=9223372036854775807&end_timestamp=9223372036854775807",
		"hours=24&start_timestamp=1&end_timestamp=3600",
	} {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest(http.MethodGet, "/summary?diagnostics=true&"+params, nil)
		GetDashboardPerfMetricsSummary(c)
		assert.Equal(t, http.StatusBadRequest, w.Code, params)
	}
}

func TestLiveDashboardRequestAccess(t *testing.T) {
	gin.SetMode(gin.TestMode)
	previousComponent := common.AppComponent
	t.Cleanup(func() { common.AppComponent = previousComponent })
	t.Setenv("PROMETHEUS_QUERY_URL", "")
	for _, tc := range []struct {
		name, path   string
		role, status int
	}{
		{"user denied", "/live", common.RoleCommonUser, http.StatusForbidden},
		{"admin allowed", "/live", common.RoleAdminUser, http.StatusOK},
		{"management requires shared monitoring", "/live", common.RoleAdminUser, http.StatusServiceUnavailable},
		{"seconds rejected", "/live?seconds=123", common.RoleAdminUser, http.StatusBadRequest},
		{"step rejected", "/live?step=2", common.RoleAdminUser, http.StatusBadRequest},
		{"fraction rejected", "/live?seconds=900.5", common.RoleAdminUser, http.StatusBadRequest},
		{"long model rejected", "/live?model=" + strings.Repeat("x", 129), common.RoleAdminUser, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			common.AppComponent = common.ComponentAll
			if tc.name == "management requires shared monitoring" {
				common.AppComponent = common.ComponentManagement
			}
			r := gin.New()
			r.GET("/live", func(c *gin.Context) { c.Set("role", tc.role); GetLiveDashboardMetrics(c) })
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest(http.MethodGet, tc.path, nil))
			assert.Equal(t, tc.status, w.Code)
		})
	}
}
