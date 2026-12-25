package router

import (
	"bufio"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/tls"
	"crypto/x509"
	"database/sql"
	sqldriver "database/sql/driver"
	"errors"
	"fmt"
	"io"
	"math"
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
	"syscall"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/controller"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

// Existing home-node receipt schema, used read-only by dashboard queries.
type satelliteLogReceipt struct {
	SourceNode  string `gorm:"type:varchar(64);primaryKey"`
	Kind        string `gorm:"type:varchar(16);primaryKey"`
	SourceID    string `gorm:"type:varchar(64);primaryKey"`
	PayloadHash string `gorm:"type:varchar(64)"`
	TargetID    int    `gorm:"type:bigint"`
	CreatedAt   int64  `gorm:"type:bigint"`
}

func setupDashboardTestDB(t *testing.T) {
	t.Helper()
	gin.SetMode(gin.TestMode)
	oldDB, oldLogDB, oldRedis := model.DB, model.LOG_DB, common.RedisEnabled
	oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "dashboard.db")), &gorm.Config{})
	require.NoError(t, err)
	model.DB, model.LOG_DB, common.RedisEnabled = db, db, false
	common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
	// Schema exists before any authentication initialization, as on a real
	// migrated main database. A worker must not initialize against an empty DB.
	require.NoError(t, db.AutoMigrate(&model.Option{}, &model.User{}, &model.UserSession{}, &model.UserAccessToken{}, &model.AuditLog{}, &model.Dashboard{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
	t.Cleanup(func() {
		sqlDB, err := db.DB()
		require.NoError(t, err)
		assert.NoError(t, sqlDB.Close())
		model.DB, model.LOG_DB, common.RedisEnabled = oldDB, oldLogDB, oldRedis
		common.SetDatabaseTypes(oldMainType, oldLogType)
	})
}

// Reports consume facts published by the production worker; fixtures must not
// depend on a dashboard read scanning or rewriting their consumption logs.
func publishDashboardTestLedger(t *testing.T, from, until int64, quota int64) {
	t.Helper()
	require.NoError(t, model.DB.AutoMigrate(&model.User{}))
	require.NoError(t, model.MigrateDashboardFinance())
	ctx, cancel := context.WithCancel(t.Context())
	var worker sync.WaitGroup
	worker.Go(func() { model.WarmDashboardFinanceHours(ctx) })
	defer func() { cancel(); worker.Wait() }()
	query := model.DashboardQuery{From: from * 1000, To: until * 1000, IntervalMS: 3600000, Queries: []model.DashboardTarget{{RefID: "fixture", Metric: "ledger_billed_cny", Instant: true}}}
	want := float64(quota) / common.QuotaPerUnit * operation_setting.USDExchangeRate
	require.Eventually(t, func() bool {
		result, err := model.QueryDashboardData(t.Context(), query)
		return err == nil && len(result.Coverage) == 1 && result.Coverage[0].Status == "ok" && len(result.Series) == 1 && len(result.Series[0].Points) == 1 && result.Series[0].Points[0].Value != nil && math.Abs(*result.Series[0].Points[0].Value-want) < 1e-10
	}, 45*time.Second, 50*time.Millisecond, "background projection must publish the exact fixture ledger")
}

func dashboardTestDocument(t *testing.T) *model.DashboardDocument {
	t.Helper()
	var document model.DashboardDocument
	require.NoError(t, common.Unmarshal([]byte(`{
		"schemaVersion":1,"title":"Shared dashboard","time":{"from":"now-24h","to":"now"},"refresh":"5s",
		"panels":[{"id":1,"type":"timeseries","title":"Requests","pluginVersion":"12.0.0","transparent":true,
		"gridPos":{"x":0,"y":0,"w":12,"h":8},"datasource":{"type":"new-api","uid":"new-api"},
		"targets":[{"refId":"A","metric":"requests","filters":{"models":["model-a"],"channels":[2]},"groupBy":"model"}],
		"options":{"legend":{"displayMode":"list","placement":"bottom"}},
		"fieldConfig":{"defaults":{"unit":"currency:financial:¥","color":{"mode":"palette-classic"},"custom":{"lineWidth":2},"thresholds":{"mode":"absolute","steps":[{"color":"green","value":null}]}},"overrides":[]}}],
		"templating":{"list":[{"name":"model","type":"query","query":"models","multi":true,"current":{"text":["model-a"],"value":["model-a"]},"options":[{"text":"model-a","value":"model-a","selected":true}]}]}
	}`), &document))
	return &document
}

func dashboardTestRequest(t *testing.T, engine *gin.Engine, token, method string, payload any) *httptest.ResponseRecorder {
	t.Helper()
	var body []byte
	if payload != nil {
		var err error
		body, err = common.Marshal(payload)
		require.NoError(t, err)
	}
	request := httptest.NewRequest(method, "/api/dashboard", bytes.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	return recorder
}

func TestDashboardRouteAccessAndValidation(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.Dashboard{}, &model.UserSession{}, &model.UserAccessToken{}, &model.AuditLog{}, &model.Option{}))
	engine := gin.New()
	SetApiRouter(engine)
	admin := model.User{Username: "dash-admin", AffCode: "dash-ad", Role: common.RoleAdminUser, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	member := model.User{Username: "dash-member", AffCode: "dash-me", Role: common.RoleCommonUser, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	require.NoError(t, model.DB.Create(&admin).Error)
	require.NoError(t, model.DB.Create(&member).Error)
	adminSession, err := service.CreateLoginSession(admin.Id, "password", "127.0.0.1", "dashboard-test")
	require.NoError(t, err)
	memberSession, err := service.CreateLoginSession(member.Id, "password", "127.0.0.1", "dashboard-test")
	require.NoError(t, err)
	for _, method := range []string{http.MethodGet, http.MethodPut} {
		assert.Equal(t, http.StatusUnauthorized, dashboardTestRequest(t, engine, "", method, nil).Code)
		assert.Equal(t, http.StatusForbidden, dashboardTestRequest(t, engine, memberSession.AccessToken, method, nil).Code)
	}
	initial := dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodGet, nil)
	require.Equal(t, http.StatusOK, initial.Code, initial.Body.String())
	assert.Contains(t, initial.Header().Get("Cache-Control"), "no-store")
	assert.Contains(t, initial.Body.String(), `"revision":0`)
	assert.Contains(t, initial.Body.String(), `"dashboard":null`)
	for _, scope := range []string{"log:read", "profile:read"} {
		suffix, err := common.GenerateRandomCharsKey(43)
		require.NoError(t, err)
		raw := model.AccessTokenPrefix + suffix
		token := model.UserAccessToken{Name: scope, TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
		require.NoError(t, token.SetScopes([]string{scope}))
		require.NoError(t, model.CreateUserAccessToken(admin.Id, &token, service.AccessTokenMaxPerUser))
		want := http.StatusForbidden
		if scope == "log:read" {
			want = http.StatusOK
		}
		assert.Equal(t, want, dashboardTestRequest(t, engine, raw, http.MethodGet, nil).Code)
		assert.Equal(t, http.StatusForbidden, dashboardTestRequest(t, engine, raw, http.MethodPut, nil).Code)
	}
	valid := &model.DashboardState{Revision: 0, Dashboard: dashboardTestDocument(t)}
	saved := dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodPut, valid)
	require.Equal(t, http.StatusOK, saved.Code, saved.Body.String())
	assert.Contains(t, saved.Body.String(), `"revision":1`)
	t.Run("maintenance read-only preserves saved layout", func(t *testing.T) {
		t.Setenv("DASHBOARD_CONFIG_READ_ONLY", "true")
		document := dashboardTestDocument(t)
		document.Title = "Must not be saved"
		response := dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodPut, &model.DashboardState{Revision: 1, Dashboard: document})
		assert.Equal(t, http.StatusServiceUnavailable, response.Code)
		state, err := model.GetDashboard()
		require.NoError(t, err)
		assert.Equal(t, int64(1), state.Revision)
		assert.Equal(t, valid.Dashboard, state.Dashboard)
	})
	conflict := dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodPut, valid)
	assert.Equal(t, http.StatusConflict, conflict.Code)
	assert.Contains(t, conflict.Body.String(), "dashboard_revision_conflict")
	for _, test := range []struct {
		name string
		edit func(*model.DashboardDocument)
	}{
		{"null panels", func(d *model.DashboardDocument) { d.Panels = nil }},
		{"unsafe table cell", func(d *model.DashboardDocument) {
			d.Panels[0].FieldConfig["defaults"] = map[string]any{"custom": map[string]any{"cellOptions": map[string]any{"type": "markdown"}}}
		}},
		{"unsafe cell override", func(d *model.DashboardDocument) {
			d.Panels[0].FieldConfig["overrides"] = []any{map[string]any{"properties": []any{map[string]any{"id": "custom.cellOptions", "value": map[string]any{"type": "image"}}}}}
		}},
		{"mapping icon", func(d *model.DashboardDocument) {
			d.Panels[0].FieldConfig["defaults"] = map[string]any{"mappings": []any{map[string]any{"icon": "external"}}}
		}},
		{"unknown panel", func(d *model.DashboardDocument) { d.Panels[0].Type = "text" }},
		{"sankey cost is not a recorded Key measure", func(d *model.DashboardDocument) {
			d.Panels[0].Type = "sankey"
			d.Panels[0].Options = map[string]any{"metric": "cost"}
		}},
		{"sankey invalid dimension", func(d *model.DashboardDocument) {
			d.Panels[0].Type = "sankey"
			d.Panels[0].Options = map[string]any{"dimensions": []any{"user", "secret"}}
		}},
		{"sankey repeated dimension", func(d *model.DashboardDocument) {
			d.Panels[0].Type = "sankey"
			d.Panels[0].Options = map[string]any{"dimensions": []any{"user", "user"}}
		}},
		{"sankey unbounded nodes", func(d *model.DashboardDocument) {
			d.Panels[0].Type = "sankey"
			d.Panels[0].Options = map[string]any{"topNodeLimit": float64(51)}
		}},
		{"sankey fractional nodes", func(d *model.DashboardDocument) {
			d.Panels[0].Type = "sankey"
			d.Panels[0].Options = map[string]any{"topNodeLimit": 1.5}
		}},
		{"sankey invalid overflow", func(d *model.DashboardDocument) {
			d.Panels[0].Type = "sankey"
			d.Panels[0].Options = map[string]any{"overflowMode": "truncate"}
		}},
		{"duplicate panels", func(d *model.DashboardDocument) { d.Panels = append(d.Panels, d.Panels[0]) }},
		{"outside grid", func(d *model.DashboardDocument) { d.Panels[0].GridPos.X = 20 }},
		{"external datasource", func(d *model.DashboardDocument) { d.Panels[0].Datasource.UID = "prometheus" }},
		{"target datasource", func(d *model.DashboardDocument) {
			d.Panels[0].Targets[0].Datasource = &model.DashboardDataSource{Type: "http", UID: "http"}
		}},
		{"expression metric", func(d *model.DashboardDocument) { d.Panels[0].Targets[0].Metric = "SELECT * FROM users" }},
		{"links", func(d *model.DashboardDocument) { d.Panels[0].FieldConfig["links"] = []any{} }},
		{"script", func(d *model.DashboardDocument) { d.Panels[0].Options["script"] = "fetch('/api/user')" }},
		{"external URL", func(d *model.DashboardDocument) { d.Panels[0].Options["text"] = "https://example.com" }},
		{"variable SQL", func(d *model.DashboardDocument) { d.Templating.List[0].Query = "SELECT id FROM users" }},
		{"invalid time", func(d *model.DashboardDocument) { d.Time.From = "tomorrow" }},
		{"unbounded refresh", func(d *model.DashboardDocument) { d.Refresh = "1ms" }},
		{"nested config", func(d *model.DashboardDocument) {
			for range 14 {
				d.Panels[0].Options = map[string]any{"nested": d.Panels[0].Options}
			}
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			document := dashboardTestDocument(t)
			test.edit(document)
			response := dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodPut, &model.DashboardState{Revision: 1, Dashboard: document})
			assert.Equal(t, http.StatusBadRequest, response.Code, response.Body.String())
		})
	}
	for _, test := range []struct {
		body, contentType string
		want              int
	}{
		{`{"dashboard":{}}`, "application/json", http.StatusBadRequest},
		{`{"revision":1,"dashboard":null}`, "application/json", http.StatusBadRequest},
		{`{"revision":1} {}`, "application/json", http.StatusBadRequest},
		{`{}`, "text/plain", http.StatusUnsupportedMediaType},
		{strings.Repeat(" ", model.DashboardMaxBytes+1), "application/json", http.StatusRequestEntityTooLarge},
	} {
		request := httptest.NewRequest(http.MethodPut, "/api/dashboard", strings.NewReader(test.body))
		request.Header.Set("Content-Type", test.contentType)
		request.Header.Set("Authorization", "Bearer "+adminSession.AccessToken)
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, request)
		assert.Equal(t, test.want, recorder.Code, recorder.Body.String())
	}
	state, err := model.GetDashboard()
	require.NoError(t, err)
	assert.Equal(t, int64(1), state.Revision)
	assert.Equal(t, valid.Dashboard, state.Dashboard)
	t.Run("independent HTTP editors", func(t *testing.T) {
		secondSession, err := service.CreateLoginSession(admin.Id, "password", "127.0.0.1", "second-editor")
		require.NoError(t, err)
		server := httptest.NewServer(engine)
		defer server.Close()
		tokens := []string{adminSession.AccessToken, secondSession.AccessToken}
		requests := make([]*http.Request, len(tokens))
		clients := []*http.Client{{Timeout: 5 * time.Second}, {Timeout: 5 * time.Second}}
		for i, token := range tokens {
			request, err := http.NewRequest(http.MethodGet, server.URL+"/api/dashboard", nil)
			require.NoError(t, err)
			request.Header.Set("Authorization", "Bearer "+token)
			response, err := clients[i].Do(request)
			require.NoError(t, err)
			body, err := io.ReadAll(response.Body)
			require.NoError(t, response.Body.Close())
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode)
			var loaded struct {
				Data model.DashboardState `json:"data"`
			}
			require.NoError(t, common.Unmarshal(body, &loaded))
			require.Equal(t, int64(1), loaded.Data.Revision)
			loaded.Data.Dashboard.Title = fmt.Sprintf("Editor %d", i)
			body, err = common.Marshal(loaded.Data)
			require.NoError(t, err)
			requests[i], err = http.NewRequest(http.MethodPut, server.URL+"/api/dashboard", bytes.NewReader(body))
			require.NoError(t, err)
			requests[i].Header.Set("Authorization", "Bearer "+token)
			requests[i].Header.Set("Content-Type", "application/json")
		}
		// Both authenticated clients loaded revision 1 before either is released.
		start := make(chan struct{})
		results := make([]struct {
			status int
			body   []byte
			err    error
		}, len(clients))
		var workers sync.WaitGroup
		for i := range clients {
			workers.Go(func() {
				<-start
				response, err := clients[i].Do(requests[i])
				if err != nil {
					results[i].err = err
					return
				}
				defer response.Body.Close()
				results[i].status = response.StatusCode
				results[i].body, results[i].err = io.ReadAll(response.Body)
			})
		}
		close(start)
		workers.Wait()
		winner := -1
		statuses := []int{}
		for i, result := range results {
			require.NoError(t, result.err)
			statuses = append(statuses, result.status)
			if result.status == http.StatusOK {
				winner = i
			} else {
				assert.Contains(t, string(result.body), "dashboard_revision_conflict")
			}
		}
		assert.ElementsMatch(t, []int{http.StatusOK, http.StatusConflict}, statuses)
		require.NotEqual(t, -1, winner)
		persisted, err := model.GetDashboard()
		require.NoError(t, err)
		assert.Equal(t, int64(2), persisted.Revision)
		assert.Equal(t, fmt.Sprintf("Editor %d", winner), persisted.Dashboard.Title)
	})
	require.NoError(t, model.DB.Model(&model.Dashboard{}).Where("id = ?", "main").Update("config", "{broken").Error)
	assert.Equal(t, http.StatusServiceUnavailable, dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodGet, nil).Code)
	assert.Equal(t, http.StatusServiceUnavailable, dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodPut, &model.DashboardState{Revision: 1, Dashboard: valid.Dashboard}).Code)
	var corrupt model.Dashboard
	require.NoError(t, model.DB.First(&corrupt).Error)
	assert.Equal(t, model.DashboardConfigText("{broken"), corrupt.Config)
	revoked, err := model.RevokeUserSession(admin.Id, adminSession.Session.SID, "dashboard-test")
	require.NoError(t, err)
	require.True(t, revoked)
	assert.Equal(t, http.StatusUnauthorized, dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodGet, nil).Code)
}

func TestDashboardCalendarDayWindow(t *testing.T) {
	for _, test := range []struct {
		name, zone, now, start string
		duration               time.Duration
	}{
		{"UTC daytime", "UTC", "2026-12-01T12:00:00Z", "2026-12-01T00:00:00Z", 12 * time.Hour},
		{"UTC later tick", "UTC", "2026-12-01T12:00:05Z", "2026-12-01T00:00:00Z", 12*time.Hour + 5*time.Second},
		{"Shanghai midnight", "Asia/Shanghai", "2026-12-01T16:00:00Z", "2026-12-01T16:00:00Z", time.Millisecond},
		{"Shanghai next day", "Asia/Shanghai", "2026-12-01T16:00:05Z", "2026-12-01T16:00:00Z", 5 * time.Second},
		{"spring DST", "America/New_York", "2026-03-09T03:59:59Z", "2026-03-08T05:00:00Z", 23*time.Hour - time.Second},
		{"fall DST", "America/New_York", "2026-11-02T04:59:59Z", "2026-11-01T04:00:00Z", 25*time.Hour - time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			now, err := time.Parse(time.RFC3339, test.now)
			require.NoError(t, err)
			start, err := time.Parse(time.RFC3339, test.start)
			require.NoError(t, err)
			from, to, err := model.DashboardCalendarDayWindow(now, test.zone)
			require.NoError(t, err)
			assert.Equal(t, start.UnixMilli(), from)
			assert.Equal(t, test.duration.Milliseconds(), to-from)
			query := model.DashboardQuery{
				From: from, To: to, IntervalMS: 1000, CalendarDayTimezone: test.zone,
				Queries: []model.DashboardTarget{{RefID: "day", Metric: "requests"}},
			}
			require.NoError(t, model.ValidateDashboardQuery(&query))
		})
	}
}

func TestDashboardSavedQueryLimit(t *testing.T) {
	setupDashboardTestDB(t)
	engine := gin.New()
	SetApiRouter(engine)
	admin := model.User{Username: "dash-limit-admin", AffCode: "limit-admin", Role: common.RoleAdminUser, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	require.NoError(t, model.DB.Create(&admin).Error)
	session, err := service.CreateLoginSession(admin.Id, "password", "127.0.0.1", "dashboard-limit-test")
	require.NoError(t, err)
	document := dashboardTestDocument(t)
	base := document.Panels[0]
	document.Panels = nil
	query := model.DashboardQuery{From: time.Now().Add(-time.Hour).UnixMilli(), To: time.Now().UnixMilli(), IntervalMS: 1000}
	for i := range 32 {
		panel := base
		panel.ID = i + 1
		panel.Targets = []model.DashboardTarget{{RefID: fmt.Sprintf("Q%d", i), Metric: "requests", Filters: model.DashboardFilters{Users: []string{fmt.Sprintf("user-%d", i), "shared"}}}}
		document.Panels = append(document.Panels, panel)
		query.Queries = append(query.Queries, panel.Targets...)
	}
	require.NoError(t, model.ValidateDashboardQuery(&query))
	saved := dashboardTestRequest(t, engine, session.AccessToken, http.MethodPut, &model.DashboardState{Dashboard: document})
	require.Equal(t, http.StatusOK, saved.Code, saved.Body.String())
	// Metric names and equivalent filter ordering do not create another SQL group.
	duplicate := base
	duplicate.ID = 33
	duplicate.Targets = []model.DashboardTarget{{RefID: "Q32", Metric: "tokens", Filters: model.DashboardFilters{Users: []string{"shared", "user-0", "user-0"}}}}
	document.Panels = append(document.Panels, duplicate)
	query.Queries = append(query.Queries, duplicate.Targets...)
	query.Queries[len(query.Queries)-1].Filters.Users = slices.Clone(duplicate.Targets[0].Filters.Users)
	require.NoError(t, model.ValidateDashboardQuery(&query))
	saved = dashboardTestRequest(t, engine, session.AccessToken, http.MethodPut, &model.DashboardState{Revision: 1, Dashboard: document})
	require.Equal(t, http.StatusOK, saved.Code, saved.Body.String())
	before, err := model.GetDashboard()
	require.NoError(t, err)
	duplicate.ID = 34
	duplicate.Targets = []model.DashboardTarget{{RefID: "Q33", Metric: "requests", Filters: model.DashboardFilters{Users: []string{"one-more-user"}}}}
	document.Panels = append(document.Panels, duplicate)
	query.Queries = append(query.Queries, duplicate.Targets...)
	assert.ErrorIs(t, model.ValidateDashboardQuery(&query), model.ErrDashboardQueryLimit)
	rejected := dashboardTestRequest(t, engine, session.AccessToken, http.MethodPut, &model.DashboardState{Revision: before.Revision, Dashboard: document})
	assert.Equal(t, http.StatusBadRequest, rejected.Code, rejected.Body.String())
	assert.Contains(t, rejected.Body.String(), "dashboard_query_limit")
	assert.Contains(t, rejected.Body.String(), `"max_combinations":32`)
	after, err := model.GetDashboard()
	require.NoError(t, err)
	assert.Equal(t, before, after, "An oversized layout cannot change the saved document or revision")
	// Older saved layouts remain readable so their administrator can reduce them.
	oversized, err := common.Marshal(document)
	require.NoError(t, err)
	require.NoError(t, model.DB.Model(&model.Dashboard{}).Where("id = ?", "main").Update("config", string(oversized)).Error)
	require.Equal(t, http.StatusOK, dashboardTestRequest(t, engine, session.AccessToken, http.MethodGet, nil).Code)
	repaired := dashboardTestRequest(t, engine, session.AccessToken, http.MethodPut, before)
	assert.Equal(t, http.StatusOK, repaired.Code, repaired.Body.String())
}

func TestDashboardNodeConfigurationAccess(t *testing.T) {
	setupDashboardTestDB(t)
	engine := gin.New()
	SetApiRouter(engine)
	sessions := map[int]string{}
	for _, role := range []int{common.RoleRootUser, common.RoleAdminUser} {
		name := fmt.Sprintf("dash-node-%d", role)
		user := model.User{Username: name, AffCode: name, Role: role, Status: common.UserStatusEnabled, AuthVersion: 1, Group: "default"}
		require.NoError(t, model.DB.Create(&user).Error)
		session, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "dashboard-node-config")
		require.NoError(t, err)
		sessions[role] = session.AccessToken
	}
	all := model.DashboardVariable{Name: "nodes", Type: "query", Query: "nodes", Multi: true, IncludeAll: true, Current: model.DashboardVariableValue{Value: []any{"$__all"}, Text: []any{"All"}}, Options: []model.DashboardVariableValue{{Value: "$__all", Text: "All"}}}
	document := dashboardTestDocument(t)
	document.Templating.List = append(document.Templating.List, all)
	response := dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodPut, &model.DashboardState{Revision: 0, Dashboard: document})
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	require.Equal(t, http.StatusOK, dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodGet, nil).Code)
	response = dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodPut, &model.DashboardState{Revision: 2, Dashboard: document})
	assert.Equal(t, http.StatusConflict, response.Code, response.Body.String())
	for _, test := range []struct {
		name string
		edit func(*model.DashboardDocument)
	}{
		{"target filter", func(d *model.DashboardDocument) { d.Panels[0].Targets[0].Filters.Nodes = []string{"private-us2"} }},
		{"hidden node grouping", func(d *model.DashboardDocument) {
			d.Panels[0].Targets[0].GroupBy = "node"
			d.Panels[0].Targets[0].Hide = true
		}},
		{"container grouping", func(d *model.DashboardDocument) {
			d.Panels[0].Targets[0].Metric = "monitor_container_cpu_cores"
			d.Panels[0].Targets[0].GroupBy = "container"
		}},
		{"selected nodes", func(d *model.DashboardDocument) {
			variable := all
			variable.Current = model.DashboardVariableValue{Value: []any{"private-us2"}, Text: []any{"Private US2"}}
			d.Templating.List = append(d.Templating.List, variable)
		}},
		{"cached node options", func(d *model.DashboardDocument) {
			variable := all
			variable.Options = []model.DashboardVariableValue{{Value: "private-us2", Text: "Private US2"}}
			d.Templating.List = append(d.Templating.List, variable)
		}},
		{"constant nodes", func(d *model.DashboardDocument) {
			d.Templating.List = append(d.Templating.List, model.DashboardVariable{Name: "nodes", Type: "constant", Query: "private-us2"})
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			require.NoError(t, model.DB.Where("id = ?", "main").Delete(&model.Dashboard{}).Error)
			document := dashboardTestDocument(t)
			test.edit(document)
			payload := &model.DashboardState{Revision: 0, Dashboard: document}
			response := dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodPut, payload)
			assert.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
			require.NoError(t, model.DB.Where("id = ?", "main").Delete(&model.Dashboard{}).Error)
			response = dashboardTestRequest(t, engine, sessions[common.RoleRootUser], http.MethodPut, payload)
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			response = dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodGet, nil)
			assert.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
			assert.NotContains(t, response.Body.String(), "private-us2")
			assert.Equal(t, http.StatusOK, dashboardTestRequest(t, engine, sessions[common.RoleRootUser], http.MethodGet, nil).Code)
			clean := &model.DashboardState{Revision: 1, Dashboard: dashboardTestDocument(t)}
			response = dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodPut, clean)
			assert.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
			state, err := model.GetDashboard()
			require.NoError(t, err)
			assert.Equal(t, int64(1), state.Revision)
			response = dashboardTestRequest(t, engine, sessions[common.RoleRootUser], http.MethodPut, clean)
			require.Equal(t, http.StatusOK, response.Code, response.Body.String())
			assert.Equal(t, http.StatusOK, dashboardTestRequest(t, engine, sessions[common.RoleAdminUser], http.MethodGet, nil).Code)
		})
	}
}

func TestDashboardPersistenceDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		for _, upgrade := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/upgrade=%t", dialect, upgrade), func(t *testing.T) {
				var driver gorm.Dialector
				switch dialect {
				case "sqlite":
					driver = sqlite.Open(filepath.Join(t.TempDir(), "dashboard.db"))
				case "mysql":
					if os.Getenv("TEST_MYSQL_DSN") == "" {
						t.Skip("TEST_MYSQL_DSN is not configured")
					}
					driver = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
				case "postgres":
					if os.Getenv("TEST_POSTGRES_DSN") == "" {
						t.Skip("TEST_POSTGRES_DSN is not configured")
					}
					driver = postgres.Open(os.Getenv("TEST_POSTGRES_DSN"))
				}
				config := &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: fmt.Sprintf("dashboard_test_%t_", upgrade)}}
				db, err := gorm.Open(driver, config)
				require.NoError(t, err)
				if dialect == "sqlite" {
					sqlDB, err := db.DB()
					require.NoError(t, err)
					sqlDB.SetMaxOpenConns(1)
				}
				previousDB := model.DB
				model.DB = db
				t.Cleanup(func() {
					assert.NoError(t, db.Migrator().DropTable(&model.Dashboard{}, &model.Option{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
					sqlDB, err := db.DB()
					require.NoError(t, err)
					assert.NoError(t, sqlDB.Close())
					model.DB = previousDB
				})
				var version string
				versionQuery := "SELECT version()"
				if dialect == "sqlite" {
					versionQuery = "SELECT sqlite_version()"
				}
				require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
				t.Logf("database version: %s", version)
				if upgrade {
					require.NoError(t, db.AutoMigrate(&model.Option{}))
					require.NoError(t, db.Create(&model.Option{Key: "existing", Value: "preserved"}).Error)
				}
				require.NoError(t, db.AutoMigrate(&model.Dashboard{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
				require.NoError(t, db.AutoMigrate(&model.Dashboard{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
				initial, err := model.GetDashboard()
				require.NoError(t, err)
				assert.Equal(t, &model.DashboardState{}, initial)
				document := dashboardTestDocument(t)
				// Exceed MySQL TEXT's 64 KiB while remaining a valid native panel document.
				for id := 2; id <= 24; id++ {
					panel := document.Panels[0]
					panel.ID = id
					panel.GridPos.Y = id * 8
					panel.Description = strings.Repeat("d", 3500)
					document.Panels = append(document.Panels, panel)
				}
				flowPanel := document.Panels[0]
				flowPanel.ID, flowPanel.Type, flowPanel.Title = 25, "sankey", "Flow"
				flowPanel.GridPos.Y = 200
				flowPanel.Options = map[string]any{"metric": "quota", "dimensions": []any{"user", "node", "token", "group", "model", "channel", "channel_key"}, "topNodeLimit": float64(50), "overflowMode": "aggregate"}
				document.Panels = append(document.Panels, flowPanel)
				reportPanel := document.Panels[0]
				reportPanel.ID, reportPanel.Type, reportPanel.Title = 26, "table", "Consumed revenue by user"
				reportPanel.GridPos.Y = 208
				reportPanel.Targets = []model.DashboardTarget{{RefID: "revenue", Metric: "consumed_revenue_cny", GroupBy: "user", TopN: 10, Instant: true}, {RefID: "source", Metric: "consumed_requests", GroupBy: "source", Instant: true}}
				document.Panels = append(document.Panels, reportPanel)
				encoded, err := common.Marshal(document)
				require.NoError(t, err)
				require.Greater(t, len(encoded), 65_535)
				state, err := model.SaveDashboard(0, document, 12)
				require.NoError(t, err)
				assert.Equal(t, int64(1), state.Revision)
				_, err = model.SaveDashboard(0, document, 13)
				assert.ErrorIs(t, err, model.ErrDashboardConflict)
				start := make(chan struct{})
				results := make(chan error, 2)
				var workers sync.WaitGroup
				for range 2 {
					workers.Go(func() { <-start; _, err := model.SaveDashboard(1, document, 14); results <- err })
				}
				close(start)
				workers.Wait()
				close(results)
				successes, conflicts := 0, 0
				for err := range results {
					if err == nil {
						successes++
					} else if errors.Is(err, model.ErrDashboardConflict) {
						conflicts++
					} else {
						require.NoError(t, err)
					}
				}
				assert.Equal(t, 1, successes)
				assert.Equal(t, 1, conflicts)
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register("dashboard_test:failure", func(tx *gorm.DB) { tx.AddError(errors.New("injected storage failure")) }))
				_, err = model.SaveDashboard(2, document, 15)
				require.Error(t, err)
				require.NoError(t, db.Callback().Update().Remove("dashboard_test:failure"))
				sqlDB, err := db.DB()
				require.NoError(t, err)
				require.NoError(t, sqlDB.Close())
				db, err = gorm.Open(driver, config)
				require.NoError(t, err)
				model.DB = db
				require.NoError(t, db.AutoMigrate(&model.Dashboard{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
				require.NoError(t, db.AutoMigrate(&model.Dashboard{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
				restored, err := model.GetDashboard()
				require.NoError(t, err)
				assert.Equal(t, int64(2), restored.Revision)
				assert.Equal(t, document, restored.Dashboard)
				if upgrade {
					var original model.Option
					require.NoError(t, db.First(&original).Error)
					assert.Equal(t, "preserved", original.Value)
				}
			})
		}
	}
}

func TestDashboardQueryDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			var driver gorm.Dialector
			switch dialect {
			case "sqlite":
				driver = sqlite.Open(filepath.Join(t.TempDir(), "metrics.db"))
			case "mysql":
				if os.Getenv("TEST_MYSQL_DSN") == "" {
					t.Skip("TEST_MYSQL_DSN is not configured")
				}
				driver = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
			case "postgres":
				if os.Getenv("TEST_POSTGRES_DSN") == "" {
					t.Skip("TEST_POSTGRES_DSN is not configured")
				}
				driver = postgres.Open(os.Getenv("TEST_POSTGRES_DSN"))
			}
			db, err := gorm.Open(driver, &gorm.Config{})
			require.NoError(t, err)
			oldDB, oldLogDB := model.DB, model.LOG_DB
			oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
			oldQuotaUnit, oldRate := common.QuotaPerUnit, operation_setting.USDExchangeRate
			oldNode := common.NodeName
			common.NodeName = ""
			model.DB, model.LOG_DB = db, db
			common.SetDatabaseTypes(common.DatabaseType(dialect), common.DatabaseType(dialect))
			common.QuotaPerUnit, operation_setting.USDExchangeRate = 500000, 7.3
			require.NoError(t, db.AutoMigrate(&model.Log{}, &model.QuotaData{}, &model.PerfMetric{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&model.User{}, &model.Log{}, &model.QuotaData{}, &model.PerfMetric{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}, &model.DashboardFinanceHour{}, &model.DashboardFinanceEntry{}, &model.Sub2APIBill{}, &model.Sub2APIKeyBinding{}, &model.Sub2APIAccount{}))
				sqlDB, err := db.DB()
				require.NoError(t, err)
				assert.NoError(t, sqlDB.Close())
				model.DB, model.LOG_DB = oldDB, oldLogDB
				common.SetDatabaseTypes(oldMainType, oldLogType)
				common.QuotaPerUnit, operation_setting.USDExchangeRate = oldQuotaUnit, oldRate
				common.NodeName = oldNode
			})
			t.Run("variable choices merge recorded and observed labels", func(t *testing.T) {
				require.NoError(t, db.Create(&model.QuotaData{Username: "choices", ModelName: "model-b", UseGroup: "group-a", NodeName: "node-a"}).Error)
				require.NoError(t, db.Create(&[]model.DashboardObservation{
					{OriginKey: "choice-1", Instance: "choices", ModelName: "model-a", UseGroup: "group-b", NodeName: "node-b"},
					{OriginKey: "choice-2", Instance: "choices", ModelName: "model-b", UseGroup: "group-a", NodeName: "node-b"},
					{OriginKey: "choice-3", Instance: "choices", ModelName: "model-a", NodeName: "node-a"},
					{OriginKey: "choice-4", Instance: "choices"},
				}).Error)
				t.Cleanup(func() {
					assert.NoError(t, db.Where("username = ?", "choices").Delete(&model.QuotaData{}).Error)
					assert.NoError(t, db.Where("instance = ?", "choices").Delete(&model.DashboardObservation{}).Error)
				})
				for _, kind := range []string{"model", "group", "node"} {
					expected := []model.DashboardVariableOption{
						{Text: kind + "-a", Value: kind + "-a"},
						{Text: kind + "-b", Value: kind + "-b"},
					}
					options, err := model.GetDashboardVariableOptions(t.Context(), kind+"s")
					require.NoError(t, err)
					assert.Equal(t, expected, options)
					if dialect == "postgres" && kind != "node" {
						column := map[string]string{"model": "model_name", "group": "use_group"}[kind]
						require.NoError(t, db.Exec("CREATE INDEX idx_dashboard_observation_"+kind+"s ON dashboard_observations ("+column+") WHERE "+column+" <> ''").Error)
						options, err = model.GetDashboardVariableOptions(t.Context(), kind+"s")
						require.NoError(t, err)
						assert.Equal(t, expected, options)
					}
				}
			})
			t.Run("consumption reports preserve accounting and ranking", func(t *testing.T) {
				require.NoError(t, model.MigrateDashboardFinance())
				require.NoError(t, model.MigrateSub2APIStorage(db))
				hour := time.Date(2026, 11, 20, 0, 0, 0, 0, time.UTC).Unix()
				metadata := func(cost, revenue, free int, estimated bool) string {
					return fmt.Sprintf(`{"client_tool":"cli","free_quota":%d,"admin_info":{"cost":{"source":"upstream_bill","estimated":%t,"cost_ratio":1,"base_quota":100,"cost_quota":%d,"revenue_quota":%d,"profit_quota":%d,"free_quota":%d}}}`, free, estimated, cost, revenue, revenue-cost, free)
				}
				usage := []model.QuotaData{
					{CreatedAt: hour, Username: "alice-report", ModelName: "report-m", ClientTool: "cli", Count: 1, TokenUsed: 10, Quota: 100, CacheReadTokens: 8, CacheCreationTokens: 1},
					{CreatedAt: hour + 3600, Username: "alice-report", ModelName: "report-m", ClientTool: "cli", Count: 3, TokenUsed: 90, Quota: 300, CacheReadTokens: 60, CacheCreationTokens: 3},
					{CreatedAt: hour, Username: "bob-report", ModelName: "report-m", ClientTool: "curl", Count: 1, TokenUsed: 100, Quota: 100, CacheReadTokens: 80},
					{CreatedAt: hour, Username: "free-report", ModelName: "report-free", ClientTool: "cli", Count: 1, TokenUsed: 1, Quota: 50},
				}
				require.NoError(t, db.Create(&usage).Error)
				logs := []model.Log{
					{CreatedAt: hour + 10, Type: model.LogTypeConsume, Username: "alice-report", ModelName: "report-m", Quota: 100, Other: metadata(30, 80, 20, false)},
					{CreatedAt: hour + 3610, Type: model.LogTypeConsume, Username: "alice-report", ModelName: "report-m", Quota: 100, Other: metadata(40, 100, 0, true)},
					{CreatedAt: hour + 3620, Type: model.LogTypeConsume, Username: "alice-report", ModelName: "report-m", Quota: 100, Other: `{"client_tool":"cli"}`},
					{CreatedAt: hour + 3630, Type: model.LogTypeConsume, Username: "alice-report", ModelName: "report-m", Quota: 100, Other: metadata(0, 100, 0, false)},
					{CreatedAt: hour + 20, Type: model.LogTypeConsume, Username: "bob-report", ModelName: "report-m", Quota: 100, Other: `{"client_tool":"curl"}`},
					{CreatedAt: hour + 30, Type: model.LogTypeConsume, Username: "free-report", ModelName: "report-free", Quota: 50, Other: metadata(0, 0, 50, false)},
					{CreatedAt: hour + 40, Type: model.LogTypeError, Username: "alice-report", ModelName: "report-failed-only", ChannelId: 7791, RequestId: "report-failed", Other: fmt.Sprintf(`{"client_tool":"cli","admin_info":{"sub2api_billing":{"account_id":1,"api_key_id":1,"key_identity":%q,"request_id":"upstream-failed"}}}`, strings.Repeat("a", 64))},
				}
				require.NoError(t, db.Create(&logs).Error)
				require.NoError(t, model.QueueSub2APIBill(t.Context(), &logs[6]))
				require.NoError(t, db.Model(&model.Sub2APIBill{}).Where("log_id = ?", logs[6].Id).Update("cost_quota", 25).Error)
				// Publish the existing projector, rather than letting a report rebuild it.
				publishDashboardTestLedger(t, hour, hour+7200, 550)
				t.Cleanup(func() {
					assert.NoError(t, db.Where("created_at >= ? AND created_at < ?", hour, hour+86400).Delete(&model.Log{}).Error)
					assert.NoError(t, db.Where("created_at >= ? AND created_at < ?", hour, hour+86400).Delete(&model.QuotaData{}).Error)
					assert.NoError(t, db.Where("created_at >= ? AND created_at < ?", hour, hour+86400).Delete(&model.Sub2APIBill{}).Error)
				})
				factor := operation_setting.USDExchangeRate / common.QuotaPerUnit
				expected := map[string]float64{
					"consumed_requests": 6, "consumed_tokens": 201, "consumed_billed_cny": 550 * factor, "consumed_revenue_cny": 480 * factor,
					"consumed_upstream_cost_cny": 95 * factor, "consumed_gross_profit_cny": 185 * factor, "consumed_covered_revenue_cny": 280 * factor,
					"consumed_cost_actual_requests": 3, "consumed_cost_estimated_requests": 1, "consumed_cost_unrecorded_requests": 2,
					"consumed_cost_coverage_percent": 100.0 * 4 / 6, "consumed_gross_margin_percent": 100.0 * 185 / 280,
					"consumed_mean_billed_cny": 550.0 / 6 * factor, "consumed_mean_tokens": 33.5, "consumed_cache_read_tokens": 148, "consumed_cache_write_tokens": 4,
				}
				query := model.DashboardQuery{From: hour * 1000, To: (hour + 7200) * 1000, IntervalMS: 1000}
				for metric := range expected {
					query.Queries = append(query.Queries, model.DashboardTarget{RefID: metric, Metric: metric, Instant: true})
				}
				result, err := model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				require.Len(t, result.Series, len(expected))
				for _, series := range result.Series {
					require.Len(t, series.Points, 1)
					assert.Equal(t, query.From, series.Points[0].Ts)
					require.NotNil(t, series.Points[0].Value, series.Metric)
					assert.InDelta(t, expected[series.Metric], *series.Points[0].Value, 1e-10, series.Metric)
				}
				query.Queries = []model.DashboardTarget{{RefID: "cost", Metric: "consumed_upstream_cost_cny", GroupBy: "model", Instant: true}, {RefID: "profit", Metric: "consumed_gross_profit_cny", GroupBy: "model", Instant: true}, {RefID: "trend", Metric: "consumed_upstream_cost_cny", GroupBy: "model"}}
				result, err = model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				for _, series := range result.Series {
					if series.Labels["model"] == "report-free" {
						for _, point := range series.Points {
							require.NotNil(t, point.Value)
							assert.Zero(t, *point.Value)
						}
					} else if series.Labels["model"] == "report-m" && series.RefID == "trend" {
						assert.Nil(t, series.Points[0].Value)
						assert.Nil(t, series.Points[1].Value)
					} else if series.Labels["model"] == "report-failed-only" && series.RefID == "profit" {
						require.NotNil(t, series.Points[0].Value)
						assert.InDelta(t, -25*factor, *series.Points[0].Value, 1e-10)
					}
				}
				// Cached raw quotas are converted at output using the current display rate.
				operation_setting.USDExchangeRate *= 2
				query.Queries = []model.DashboardTarget{{RefID: "billed", Metric: "consumed_billed_cny", Instant: true}}
				result, err = model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				require.NotNil(t, result.Series[0].Points[0].Value)
				assert.InDelta(t, 1100*factor, *result.Series[0].Points[0].Value, 1e-10)
				operation_setting.USDExchangeRate /= 2
				// A historical missing cost stays unknown; unsupported global filters
				// cannot silently turn the same report into an unfiltered total.
				query.Queries = []model.DashboardTarget{{RefID: "unknown", Metric: "consumed_upstream_cost_cny", Instant: true, Filters: model.DashboardFilters{Users: []string{"bob-report"}}}, {RefID: "scope", Metric: "consumed_requests", Filters: model.DashboardFilters{Channels: []int{2}}}}
				result, err = model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				assert.Equal(t, "consumed_report_cost_unrecorded", result.Coverage[0].Reason)
				assert.Equal(t, "consumed_report_scope_unavailable", result.Coverage[1].Reason)
				assert.Nil(t, result.Series[0].Points[0].Value)
				assert.Nil(t, result.Series[1].Points[0].Value)
				// Whole-range ranking and Other keep the denominator, including a real
				// username Other. Ratios are derived after summing their raw inputs.
				rankHour := hour + 10800
				for i, name := range []string{"Other", "rank-b", "rank-c", "rank-d", "rank-e", "rank-f", "rank-g"} {
					require.NoError(t, db.Create(&model.QuotaData{CreatedAt: rankHour, Username: name, ModelName: "rank-model", Count: 1, TokenUsed: 70 - i*10}).Error)
				}
				query = model.DashboardQuery{From: rankHour * 1000, To: (rankHour + 3600) * 1000, IntervalMS: 3600000, Queries: []model.DashboardTarget{{RefID: "ranking", Metric: "consumed_tokens", GroupBy: "user", TopN: 5, Instant: true}}}
				result, err = model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				require.Len(t, result.Series, 6)
				assert.Equal(t, "Other", result.Series[0].Labels["user"])
				assert.Empty(t, result.Series[0].Labels["is_other"])
				assert.Equal(t, "true", result.Series[5].Labels["is_other"])
				var total float64
				for _, series := range result.Series {
					require.NotNil(t, series.Points[0].Value)
					total += *series.Points[0].Value
				}
				assert.Equal(t, float64(280), total)
				assert.Equal(t, float64(30), *result.Series[5].Points[0].Value)
				for _, invalid := range []model.DashboardTarget{{RefID: "invalid", Metric: "requests", GroupBy: "user", TopN: 5}, {RefID: "invalid", Metric: "consumed_tokens", GroupBy: "model", TopN: 5}, {RefID: "invalid", Metric: "consumed_tokens", GroupBy: "user", TopN: 3}, {RefID: "invalid", Metric: "consumed_tokens", GroupBy: "node"}, {RefID: "invalid", Metric: "requests", GroupBy: "source"}} {
					query.Queries = []model.DashboardTarget{invalid}
					assert.ErrorIs(t, model.ValidateDashboardQuery(&query), model.ErrDashboardInvalid)
				}
				lateHour := hour + 14400
				require.NoError(t, db.Create(&model.Log{Id: 5000001, CreatedAt: lateHour + 1, Type: model.LogTypeConsume, Username: "late-report", ModelName: "late-model", Quota: 100, Other: metadata(10, 100, 0, false)}).Error)
				publishDashboardTestLedger(t, lateHour, lateHour+3600, 100)
				// The second transaction commits a lower ID after the stored prefix.
				require.NoError(t, db.Create(&model.Log{Id: 5000000, CreatedAt: lateHour + 2, Type: model.LogTypeConsume, Username: "late-report", ModelName: "late-model", Quota: 100, Other: metadata(20, 100, 0, false)}).Error)
				require.NoError(t, db.Create(&model.QuotaData{CreatedAt: lateHour, Username: "late-report", ModelName: "late-model", Count: 2, Quota: 200}).Error)
				publishDashboardTestLedger(t, lateHour, lateHour+3600, 200)
				query = model.DashboardQuery{From: lateHour * 1000, To: (lateHour + 3600) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "cost", Metric: "consumed_upstream_cost_cny", Instant: true}}}
				result, err = model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				require.NotNil(t, result.Series[0].Points[0].Value)
				assert.InDelta(t, 30*factor, *result.Series[0].Points[0].Value, 1e-10)
				// An unprojected old hour above the global tail budget remains pending;
				// report reads neither rebuild it nor hide the independent usage total.
				pendingHour := hour + 18000
				pending := make([]model.Log, 257)
				for i := range pending {
					pending[i] = model.Log{CreatedAt: pendingHour + 1, Type: model.LogTypeConsume, Username: "pending-report", Quota: 1, Other: metadata(0, 1, 0, false)}
				}
				require.NoError(t, db.Create(&pending).Error)
				require.NoError(t, db.Create(&model.QuotaData{CreatedAt: pendingHour, Username: "pending-report", Count: 257, Quota: 257}).Error)
				query = model.DashboardQuery{From: pendingHour * 1000, To: (pendingHour + 3600) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "usage", Metric: "consumed_requests", Instant: true}, {RefID: "finance", Metric: "consumed_revenue_cny", Instant: true}}}
				result, err = model.QueryDashboardConsumedReports(t.Context(), query)
				require.NoError(t, err)
				require.NotNil(t, result.Series[0].Points[0].Value)
				assert.Equal(t, float64(257), *result.Series[0].Points[0].Value)
				assert.Nil(t, result.Series[1].Points[0].Value)
				assert.Equal(t, "consumed_report_pending", result.Coverage[1].Reason)
				var published int64
				require.NoError(t, db.Model(&model.DashboardFinanceHour{}).Where("hour = ?", pendingHour).Count(&published).Error)
				assert.Zero(t, published)
				t.Run("separate finance database", func(t *testing.T) {
					var driver gorm.Dialector
					switch dialect {
					case "sqlite":
						driver = sqlite.Open(filepath.Join(t.TempDir(), "report-logs.db"))
					case "mysql":
						if os.Getenv("TEST_MYSQL_LOG_DSN") == "" {
							t.Skip("TEST_MYSQL_LOG_DSN is not configured")
						}
						driver = mysql.Open(os.Getenv("TEST_MYSQL_LOG_DSN"))
					case "postgres":
						if os.Getenv("TEST_POSTGRES_LOG_DSN") == "" {
							t.Skip("TEST_POSTGRES_LOG_DSN is not configured")
						}
						driver = postgres.Open(os.Getenv("TEST_POSTGRES_LOG_DSN"))
					}
					logDB, err := gorm.Open(driver, &gorm.Config{})
					require.NoError(t, err)
					require.False(t, logDB.Migrator().HasTable(&model.Log{}), "separate log DSN must be an empty isolated database")
					require.NoError(t, logDB.AutoMigrate(&model.Log{}))
					model.LOG_DB = logDB
					t.Cleanup(func() {
						model.LOG_DB = db
						assert.NoError(t, logDB.Migrator().DropTable(&model.Log{}, &model.DashboardFinanceHour{}, &model.DashboardFinanceEntry{}))
						connection, err := logDB.DB()
						require.NoError(t, err)
						assert.NoError(t, connection.Close())
					})
					require.NoError(t, model.MigrateDashboardFinance())
					splitHour := hour + 21600
					require.NoError(t, db.Create(&model.QuotaData{CreatedAt: splitHour, Username: "split-report", ModelName: "split-model", Count: 1, Quota: 100}).Error)
					require.NoError(t, db.Create(&model.Log{CreatedAt: splitHour + 1, Type: model.LogTypeConsume, Username: "split-report", ModelName: "split-model", Quota: 100, Other: metadata(99, 100, 0, false)}).Error)
					require.NoError(t, logDB.Create(&model.Log{CreatedAt: splitHour + 1, Type: model.LogTypeConsume, Username: "split-report", ModelName: "split-model", Quota: 100, Other: metadata(10, 80, 20, false)}).Error)
					publishDashboardTestLedger(t, splitHour, splitHour+3600, 100)
					query := model.DashboardQuery{From: splitHour * 1000, To: (splitHour + 3600) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "cost", Metric: "consumed_upstream_cost_cny", Instant: true}, {RefID: "revenue", Metric: "consumed_revenue_cny", Instant: true}}}
					result, err := model.QueryDashboardConsumedReports(t.Context(), query)
					require.NoError(t, err)
					require.Len(t, result.Series, 2)
					require.NotNil(t, result.Series[0].Points[0].Value)
					require.NotNil(t, result.Series[1].Points[0].Value)
					assert.InDelta(t, 10*factor, *result.Series[0].Points[0].Value, 1e-10)
					assert.InDelta(t, 80*factor, *result.Series[1].Points[0].Value, 1e-10)
				})
			})
			t.Run("channel key snapshot recovery", func(t *testing.T) {
				oldMaster, oldComponent := common.IsMasterNode, common.AppComponent
				common.IsMasterNode, common.AppComponent = true, common.ComponentAll
				t.Cleanup(func() {
					common.IsMasterNode, common.AppComponent = oldMaster, oldComponent
					assert.NoError(t, db.Migrator().DropTable(&model.Channel{}, &model.ChannelBalanceSample{}))
				})
				require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
				channel := model.Channel{Id: 7008, Type: constant.ChannelTypeDeepSeek, Name: "DeepSeek", Status: common.ChannelStatusEnabled, Key: "sk-do-not-store-dashboard-secret"}
				require.NoError(t, db.Create(&channel).Error)
				for _, separate := range []bool{false, true} {
					t.Run(map[bool]string{true: "separate log database", false: "shared database"}[separate], func(t *testing.T) {
						logs := db
						if separate {
							var driver gorm.Dialector
							switch dialect {
							case "sqlite":
								driver = sqlite.Open(filepath.Join(t.TempDir(), "separate.db"))
							case "mysql":
								if os.Getenv("TEST_MYSQL_LOG_DSN") == "" {
									t.Skip("TEST_MYSQL_LOG_DSN is not configured")
								}
								driver = mysql.Open(os.Getenv("TEST_MYSQL_LOG_DSN"))
							case "postgres":
								if os.Getenv("TEST_POSTGRES_LOG_DSN") == "" {
									t.Skip("TEST_POSTGRES_LOG_DSN is not configured")
								}
								driver = postgres.Open(os.Getenv("TEST_POSTGRES_LOG_DSN"))
							}
							var openErr error
							logs, openErr = gorm.Open(driver, &gorm.Config{})
							require.NoError(t, openErr)
							require.False(t, logs.Migrator().HasTable(&model.Log{}), "use an isolated empty log database")
							t.Cleanup(func() {
								assert.NoError(t, logs.Migrator().DropTable(&model.Log{}, &model.DashboardFinanceHour{}, &model.DashboardFinanceEntry{}))
								c, err := logs.DB()
								require.NoError(t, err)
								assert.NoError(t, c.Close())
							})
							require.NoError(t, logs.AutoMigrate(&model.Log{}))
						}
						model.LOG_DB = logs
						t.Cleanup(func() {
							assert.NoError(t, logs.Where("channel_id = ?", channel.Id).Delete(&model.Log{}).Error)
							assert.NoError(t, logs.Migrator().DropTable(&model.ChannelKeyDashboardSnapshot{}))
							model.DB, model.LOG_DB = db, db
							assert.NoError(t, model.InitChannelKeyDashboardSnapshots(false))
						})
						ctx := t.Context()
						hour := time.Now().Truncate(time.Hour).Add(-3 * time.Hour).Unix()
						identity := channel.KeyIdentity(channel.Key)
						metadata := fmt.Sprintf(`{"root_info":{"node_name":"fixture"},"input_tokens_total":100,"cache_tokens":20,"admin_info":{"official_usage_key_identity":%q,"usage_billing_path":"upstream","upstream_usage_verified":true,"request_body":"private sample body"}}`, identity)
						log := model.Log{Id: 800021, CreatedAt: hour + 70, Type: model.LogTypeConsume, ChannelId: channel.Id, UserId: 81, Username: "test-member", ModelName: "deepseek-flash", Group: "default", PromptTokens: 100, CompletionTokens: 10, Quota: 14, Other: metadata}
						require.NoError(t, model.MigrateDashboardFinance())
						require.False(t, logs.Migrator().HasTable(&model.ChannelKeyDashboardSnapshot{}))
						if separate {
							require.NoError(t, model.InitChannelKeyDashboardSnapshots(true))
						}
						require.NoError(t, logs.Create(&log).Error)
						// Upgrade a populated log DB and a clean DB, then run the same
						// migration again with an existing checkpoint.
						require.NoError(t, model.InitChannelKeyDashboardSnapshots(true))
						if separate {
							assert.False(t, db.Migrator().HasTable(&model.ChannelKeyDashboardSnapshot{}))
						}
						query := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 60000,
							Queries: []model.DashboardTarget{{Metric: "channel_key_tokens", RefID: "tokens", Instant: true, Filters: model.DashboardFilters{Channels: []int{channel.Id}}}, {Metric: "channel_key_official_cost", RefID: "cost", Instant: true, Filters: model.DashboardFilters{Channels: []int{channel.Id}}}}}
						// A new main handle means an empty process cache, with the same
						// physical channels and the same durable log store.
						refresh := func(want float64) *model.DashboardQueryResult {
							t.Helper()
							model.DB = db.Session(&gorm.Session{NewDB: true})
							done, err := service.RefreshChannelKeyDashboardHour(ctx, channel.Id, hour)
							require.NoError(t, err)
							require.True(t, done)
							got := service.QueryChannelKeyDashboard(ctx, query)
							require.Len(t, got.Series, 2)
							require.Len(t, got.Series[0].Points, 1)
							require.NotNil(t, got.Series[0].Points[0].Value)
							assert.Equal(t, want, *got.Series[0].Points[0].Value)
							return got
						}
						original := refresh(110)
						payload := model.LoadChannelKeySnapshot(ctx, logs, channel.Id, hour)
						require.NotEmpty(t, payload)
						assert.NotContains(t, string(payload), "private sample body")
						assert.NotContains(t, string(payload), channel.Key)
						assert.NotContains(t, string(payload), "request_body")
						require.NoError(t, model.InitChannelKeyDashboardSnapshots(true))
						assert.Equal(t, payload, model.LoadChannelKeySnapshot(ctx, logs, channel.Id, hour))
						var fetched []int
						const track = "test:count_cold_log_reads"
						require.NoError(t, logs.Callback().Query().After("gorm:query").Register(track, func(tx *gorm.DB) {
							if rows, ok := tx.Statement.Dest.(*[]model.Log); ok {
								for _, v := range *rows {
									fetched = append(fetched, v.Id)
								}
							}
						}))
						t.Cleanup(func() { assert.NoError(t, logs.Callback().Query().Remove(track)) })
						assert.Equal(t, original, refresh(110))
						assert.Empty(t, fetched, "restoring a closed hour must not fetch log bodies")
						late := log
						late.Id, late.CreatedAt = 800022, hour+5
						require.NoError(t, logs.Create(&late).Error)
						refresh(220)
						assert.Equal(t, []int{late.Id}, fetched, "high-ID late arrival must not replay the prefix")
						require.NoError(t, logs.Model(&model.Log{}).Where("id = ?", log.Id).Update("other", strings.Replace(metadata, `"input_tokens_total":100`, `"input_tokens_total":50`, 1)).Error)
						refresh(170)
						require.NoError(t, logs.Delete(&late).Error)
						refresh(60)
						require.NoError(t, logs.Model(&model.ChannelKeyDashboardSnapshot{}).Where("hour = ?", hour).Update("payload", []byte("broken")).Error)
						assert.Empty(t, model.LoadChannelKeySnapshot(ctx, logs, channel.Id, hour))
						refresh(60)
						require.NotEmpty(t, model.LoadChannelKeySnapshot(ctx, logs, channel.Id, hour))
						var hours int64
						require.NoError(t, logs.Model(&model.ChannelKeyDashboardSnapshot{}).Where("channel_id = ? AND hour = ?", channel.Id, hour).Count(&hours).Error)
						assert.Equal(t, int64(1), hours)
						require.NoError(t, model.PruneChannelKeySnapshots(ctx, logs, hour+3600))
						assert.Empty(t, model.LoadChannelKeySnapshot(ctx, logs, channel.Id, hour))
						var kept model.Log
						require.NoError(t, logs.First(&kept, "id = ?", log.Id).Error)
						assert.Equal(t, log.Quota, kept.Quota)
					})
				}
			})
			t.Run("channel key management projection", func(t *testing.T) {
				require.NoError(t, db.AutoMigrate(&model.Channel{}, &model.ChannelBalanceSample{}))
				require.NoError(t, model.MigrateDashboardFinance())
				t.Cleanup(func() {
					assert.NoError(t, db.Where("channel_id = ?", 7001).Delete(&model.Log{}).Error)
					assert.NoError(t, db.Migrator().DropTable(&model.Channel{}, &model.ChannelBalanceSample{}))
				})
				channel := model.Channel{Id: 7001, Type: constant.ChannelTypeDeepSeek, Key: "sk-fixture-never-expose-key-one\nsk-fixture-never-expose-key-two", ChannelInfo: model.ChannelInfo{IsMultiKey: true}}
				require.NoError(t, db.Create(&channel).Error)
				views, _, err := channel.KeyConfiguration()
				require.NoError(t, err)
				require.Len(t, views, 2)
				hour := time.Date(2026, 12, 2, 4, 0, 0, 0, time.UTC).Unix()
				t.Run("short ranges retain account membership without using yesterday's amounts", func(t *testing.T) {
					ctx := t.Context()
					current := model.Channel{Id: 7015, Type: constant.ChannelTypeDeepSeek, Key: "first-test-key\nsecond-test-key", ChannelInfo: model.ChannelInfo{
						IsMultiKey: true, MultiKeyMode: constant.MultiKeyModeWeightedUsage,
						DailyBalanceWeighting: &model.ChannelDailyBalanceWeighting{Enabled: true},
					}}
					if !db.Migrator().HasTable(&model.SystemTask{}) {
						require.NoError(t, db.AutoMigrate(&model.SystemTask{}))
						t.Cleanup(func() { assert.NoError(t, db.Migrator().DropTable(&model.SystemTask{})) })
					}
					require.NoError(t, db.Create(&current).Error)
					t.Cleanup(func() {
						assert.NoError(t, db.Where("channel_id = ?", current.Id).Delete(&model.Log{}).Error)
						assert.NoError(t, db.Delete(&current).Error)
					})
					keys, _, err := current.KeyConfiguration()
					require.NoError(t, err)
					require.Len(t, keys, 2)
					test := model.Log{Id: 701555, ChannelId: current.Id, CreatedAt: hour + 10, Type: model.LogTypeConsume, ModelName: "deepseek-flash", PromptTokens: 100, CompletionTokens: 10, Other: fmt.Sprintf(`{"cache_tokens":20,"input_tokens_total":100,"request_path":"/v1/chat/completions","admin_info":{"official_usage_key_identity":%q,"usage_billing_path":"upstream","upstream_usage_verified":true}}`, keys[0].KeyIdentity)}
					require.NoError(t, db.Create(&test).Error)
					daily := &model.ChannelDailyWeightResult{
						Source: "calendar_day", Status: "ready", StartedAt: hour - 86400, EndedAt: hour, CheckedAt: hour + 30,
						Weights: map[string]int{keys[0].KeyIdentity: 900, keys[1].KeyIdentity: 100},
						Accounts: []model.ChannelDailyAccountUsage{{
							Account: "1", Status: "ready", KeyIdentities: []string{keys[1].KeyIdentity, keys[0].KeyIdentity},
							StartBalance: "800", EndBalance: "700", GatewayUsage: "50",
						}},
					}
					require.NoError(t, model.SaveChannelDailyWeights(ctx, &current, daily))
					check := func(at int64, grouped bool) {
						t.Helper()
						done, err := service.RefreshChannelKeyDashboardHour(ctx, current.Id, at, true)
						require.NoError(t, err)
						require.True(t, done)
						q := model.DashboardQuery{From: at * 1000, To: (at + 45) * 1000, IntervalMS: 1000}
						for _, name := range []string{"channel_key_tokens", "channel_key_official_cost", "channel_account_balance_decrease"} {
							q.Queries = append(q.Queries, model.DashboardTarget{RefID: name, Metric: name, Instant: true, Filters: model.DashboardFilters{Channels: []int{current.Id}}})
						}
						result := service.QueryChannelKeyDashboard(ctx, q)
						require.Len(t, result.Coverage, 3)
						assert.Equal(t, "channel_balance_observations_missing", result.Coverage[2].Reason)
						require.Len(t, result.Series, 4)
						for _, item := range result.Series {
							assert.NotEqual(t, "channel_account_balance_decrease", item.Metric)
							require.Len(t, item.Points, 1)
							require.NotNil(t, item.Points[0].Value)
							if item.Metric == "channel_key_official_cost" {
								want := map[string]string{keys[0].KeyIdentity: "900", keys[1].KeyIdentity: "100"}
								assert.Equal(t, want[item.Labels["key_identity"]], item.Labels["target_weight"])
							} else {
								assert.NotContains(t, item.Labels, "target_weight")
							}
							if grouped {
								assert.NotEmpty(t, item.Labels["shared_account"])
								assert.Equal(t, result.Series[0].Labels["shared_account"], item.Labels["shared_account"])
							} else {
								assert.NotContains(t, item.Labels, "shared_account")
							}
							if item.Metric == "channel_key_tokens" && item.Labels["key_identity"] == keys[0].KeyIdentity && at == hour {
								assert.Equal(t, 110.0, *item.Points[0].Value)
							} else {
								assert.Less(t, *item.Points[0].Value, 1.0)
							}
						}
					}
					check(hour, true)
					check(hour+86400, false)
					require.NoError(t, db.Model(&model.Channel{}).Where("id = ?", current.Id).Update("base_url", "https://example.invalid").Error)
					check(hour, false)
				})
				t.Run("joint Key flow preserves routes and unknown history", func(t *testing.T) {
					require.NoError(t, db.AutoMigrate(&model.Token{}))
					usersExisted := db.Migrator().HasTable(&model.User{})
					require.NoError(t, db.AutoMigrate(&model.User{}))
					require.NoError(t, db.Create(&[]model.User{{Id: 81, Username: "alice", AffCode: "flow-alice"}, {Id: 82, Username: "bob", AffCode: "flow-bob"}}).Error)
					t.Cleanup(func() {
						assert.NoError(t, db.Unscoped().Where("id IN ?", []int{81, 82, 83}).Delete(&model.User{}).Error)
						if !usersExisted {
							assert.NoError(t, db.Migrator().DropTable(&model.User{}))
						}
					})
					first := model.Channel{Id: 7011, Name: "First flow channel", Type: constant.ChannelTypeDeepSeek, Key: "sk-flow-one\nsk-flow-two", ChannelInfo: model.ChannelInfo{IsMultiKey: true}}
					second := model.Channel{Id: 7012, Name: "Second flow channel", Type: constant.ChannelTypeDeepSeek, Key: "sk-flow-one"}
					pending := model.Channel{Id: 7013, Name: "Pending flow channel", Type: constant.ChannelTypeDeepSeek, Key: "sk-flow-pending"}
					require.NoError(t, db.Create(&[]model.Channel{first, second, pending}).Error)
					require.NoError(t, db.Create(&[]model.Token{{Id: 8801, Key: "sk-client-private-a", Name: "Client A", UserId: 81}, {Id: 8802, Key: "sk-client-private-b", Name: "Client B", UserId: 82}}).Error)
					t.Cleanup(func() {
						assert.NoError(t, db.Where("channel_id IN ?", []int{7011, 7012, 7013}).Delete(&model.Log{}).Error)
						assert.NoError(t, db.Where("id IN ?", []int{7011, 7012, 7013}).Delete(&model.Channel{}).Error)
						assert.NoError(t, db.Unscoped().Where("id IN ?", []int{8801, 8802}).Delete(&model.Token{}).Error)
					})
					one, two, other := first.KeyIdentity("sk-flow-one"), first.KeyIdentity("sk-flow-two"), second.KeyIdentity(second.Key)
					firstMeta := fmt.Sprintf(`{"root_info":{"node_name":"node-a"},"admin_info":{"official_usage_key_identity":%q}}`, one)
					secondMeta := fmt.Sprintf(`{"root_info":{"node_name":"node-b"},"admin_info":{"key_routing":{"key_identity":%q}}}`, two)
					fixtures := []model.Log{
						{ChannelId: 7011, CreatedAt: hour + 10, Type: model.LogTypeConsume, UserId: 81, Username: "ALICE", TokenId: 8801, Group: "default", ModelName: "model-a", PromptTokens: 10, CompletionTokens: 1, Quota: 100, Other: firstMeta},
						{ChannelId: 7011, CreatedAt: hour + 20, Type: model.LogTypeConsume, UserId: 82, Username: "bob", TokenId: 8802, Group: "premium", ModelName: "model-b", PromptTokens: 20, CompletionTokens: 2, Quota: 200, Other: secondMeta},
						{ChannelId: 7011, CreatedAt: hour + 30, Type: model.LogTypeConsume, UserId: 81, Username: "alice", TokenId: 8801, Group: "default", ModelName: "model-a", PromptTokens: 30, CompletionTokens: 3, Other: `{"root_info":{"node_name":"node-a"}}`},
						{ChannelId: 7012, CreatedAt: hour + 10, Type: model.LogTypeConsume, UserId: 81, Username: "alice", TokenId: 8801, Group: "default", ModelName: "model-a", PromptTokens: 40, CompletionTokens: 4, Quota: 50, Other: fmt.Sprintf(`{"root_info":{"node_name":"node-a"},"admin_info":{"official_usage_key_identity":%q}}`, other)},
						{ChannelId: 7011, CreatedAt: hour + 11, Type: model.LogTypeError, UserId: 81, Username: "alice", TokenId: 8801, Group: "default", ModelName: "model-a", PromptTokens: 999, Other: firstMeta},
						{ChannelId: 7011, CreatedAt: hour + 12, Type: model.LogTypeTestConsume, UserId: 81, Username: "alice", TokenId: 8801, Group: "default", ModelName: "model-a", PromptTokens: 999, Other: firstMeta},
					}
					require.NoError(t, db.Create(&fixtures).Error)
					for _, id := range []int{7011, 7012} {
						done, err := service.RefreshChannelKeyDashboardHour(context.Background(), id, hour, true)
						require.NoError(t, err)
						require.True(t, done)
					}
					query := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "flow", Metric: "requests", Filters: model.DashboardFilters{Channels: []int{7011, 7012}}}}}
					result, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleRootUser)
					require.NoError(t, err)
					require.Len(t, result.Data, 4)
					counts, tokens, quota := 0, 0, 0
					for _, row := range result.Data {
						counts += row.Count
						tokens += row.TokenUsed
						quota += row.Quota
						assert.Nil(t, row.Finance)
						if row.Username == "bob" {
							assert.Equal(t, two, row.ChannelKeyIdentity)
							assert.Equal(t, "node-b", row.NodeName)
							assert.Equal(t, "Client B", row.TokenName)
						} else {
							assert.NotEqual(t, two, row.ChannelKeyIdentity)
							assert.Equal(t, "Client A", row.TokenName)
						}
					}
					assert.Equal(t, 4, counts)
					assert.Equal(t, 110, tokens)
					assert.Equal(t, 350, quota)
					assert.Equal(t, "channel_key_identity_unknown", result.Coverage[0].Reason)
					encoded, err := common.Marshal(result)
					require.NoError(t, err)
					assert.NotContains(t, string(encoded), "sk-flow-one")
					assert.NotContains(t, string(encoded), "sk-client-private")
					admin, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleAdminUser)
					require.NoError(t, err)
					require.Len(t, admin.Data, 4)
					for _, row := range admin.Data {
						assert.Empty(t, row.NodeName)
						assert.Zero(t, row.TokenID)
						assert.Empty(t, row.TokenName)
					}
					query.Queries[0].Filters = model.DashboardFilters{Channels: []int{7011}, Users: []string{"alice"}, Models: []string{"model-a"}, Groups: []string{"default"}, Nodes: []string{"node-a"}}
					filtered, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleRootUser)
					require.NoError(t, err)
					require.Len(t, filtered.Data, 2)
					_, err = service.QueryChannelKeyFlow(context.Background(), query, common.RoleAdminUser)
					assert.ErrorIs(t, err, model.ErrDashboardInvalid)
					query.Queries[0].Filters = model.DashboardFilters{Channels: []int{7011}}
					query.From, query.To = (hour+15)*1000, (hour+25)*1000
					edge, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleRootUser)
					require.NoError(t, err)
					require.Len(t, edge.Data, 1)
					assert.Equal(t, "bob", edge.Data[0].Username)
					query.From, query.To = hour*1000, (hour+3600)*1000
					query.Queries[0].Filters.Channels = []int{7011, 7013}
					partial, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleRootUser)
					require.NoError(t, err)
					assert.Len(t, partial.Data, 3)
					require.Len(t, partial.Coverage, 2)
					assert.Equal(t, "channel_key_aggregation_pending", partial.Coverage[1].Reason)
					query.From = query.To - 31*24*3600*1000
					limited, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleRootUser)
					require.NoError(t, err)
					assert.Empty(t, limited.Data)
					require.Len(t, limited.Coverage, 1)
					assert.Equal(t, "channel_key_scope_limit", limited.Coverage[0].Reason)
					query.From, query.To = hour*1000, (hour+3600)*1000
					query.Queries[0].Filters.Channels = []int{7011, 7012}
					require.NoError(t, db.Create(&model.Log{ChannelId: 7012, CreatedAt: hour + 50, Type: model.LogTypeConsume, Group: "default", PromptTokens: -1, Other: `{}`}).Error)
					done, err := service.RefreshChannelKeyDashboardHour(context.Background(), 7012, hour, true)
					require.NoError(t, err)
					require.True(t, done)
					unknown, err := service.QueryChannelKeyFlow(context.Background(), query, common.RoleRootUser)
					require.NoError(t, err)
					require.Len(t, unknown.Data, 3)
					for _, row := range unknown.Data {
						assert.Equal(t, 7011, row.ChannelID)
					}
					assert.Equal(t, "channel_key_usage_unknown", unknown.Coverage[1].Reason)
					// Current identity owns its entire history even after a rename;
					// a different account reusing the previous name owns only its IDs.
					require.NoError(t, db.Model(&model.User{}).Where("id = ?", 81).Update("username", "alice-renamed").Error)
					require.NoError(t, db.Create(&model.User{Id: 83, Username: "alice", AffCode: "flow-reused"}).Error)
					require.NoError(t, db.Create(&model.Log{ChannelId: 7011, CreatedAt: hour + 40, Type: model.LogTypeConsume, UserId: 83, Username: "alice", Group: "default", ModelName: "model-a", Quota: 400, Other: firstMeta}).Error)
					done, err = service.RefreshChannelKeyDashboardHour(t.Context(), 7011, hour, true)
					require.NoError(t, err)
					require.True(t, done)
					aliasID, aliasQuota := 81, 100
					if dialect == "mysql" {
						aliasID, aliasQuota = 83, 400 // The fixture's utf8mb4 default is case-insensitive.
					}
					for _, test := range []struct {
						name  string
						users []string
						ids   []int
						quota int
					}{
						{"renamed owner", []string{"alice-renamed"}, []int{81}, 100},
						{"reused old name", []string{"alice"}, []int{83}, 400},
						{"both owners", []string{"alice-renamed", "alice"}, []int{81, 83}, 500},
						{"database collation determines current owner", []string{"ALICE"}, []int{aliasID}, aliasQuota},
					} {
						t.Run(test.name, func(t *testing.T) {
							query.Queries[0].Filters = model.DashboardFilters{Channels: []int{7011}, Users: test.users}
							result, err := service.QueryChannelKeyFlow(t.Context(), query, common.RoleRootUser)
							require.NoError(t, err)
							require.NotEmpty(t, result.Data)
							quota := 0
							for _, row := range result.Data {
								assert.Contains(t, test.ids, row.UserID)
								quota += row.Quota
							}
							assert.Equal(t, test.quota, quota)
						})
					}
					require.NoError(t, db.Delete(&model.User{}, 82).Error)
					query.Queries[0].Filters = model.DashboardFilters{Channels: []int{7011}, Users: []string{"bob"}}
					historical, err := service.QueryChannelKeyFlow(t.Context(), query, common.RoleRootUser)
					require.NoError(t, err)
					require.Len(t, historical.Data, 1)
					assert.Equal(t, 82, historical.Data[0].UserID)
					assert.Equal(t, 200, historical.Data[0].Quota)
				})
				metadata := fmt.Sprintf(`{"cache_tokens":20,"input_tokens_total":100,"request_path":"/v1/chat/completions","admin_info":{"official_usage_key_identity":%q,"usage_billing_path":"upstream","upstream_usage_verified":true}}`, views[0].KeyIdentity)
				logs := []model.Log{
					{Id: 700101, ChannelId: 7001, CreatedAt: hour + 10, Type: model.LogTypeConsume, ModelName: "deepseek-flash", PromptTokens: 100, CompletionTokens: 10, Other: metadata},
					{Id: 700103, ChannelId: 7001, CreatedAt: hour + 30, Type: model.LogTypeConsume, ModelName: "deepseek-flash", PromptTokens: 100, CompletionTokens: 10, Other: metadata},
					{Id: 700104, ChannelId: 7001, CreatedAt: hour + 30, Type: model.LogTypeTestConsume, ModelName: "deepseek-flash", PromptTokens: 9000, Other: metadata},
				}
				require.NoError(t, db.Create(&logs).Error)
				identities, err := channel.BalanceHistoryIdentityByKey()
				require.NoError(t, err)
				for index, raw := range []string{"100", "90", "120", "115"} {
					readings := []model.ChannelKeyBalance{{Index: 0, HistoryIdentity: identities[views[0].KeyIdentity], RawBalance: raw, RawCurrency: "CNY", ObservedAt: hour + int64(index+1)*60}, {Index: 1, HistoryIdentity: identities[views[1].KeyIdentity], RawBalance: raw, RawCurrency: "CNY", ObservedAt: hour + int64(index+1)*60 + int64(index%2+1)}}
					encoded, err := common.Marshal(readings)
					require.NoError(t, err)
					require.NoError(t, db.Create(&model.ChannelBalanceSample{ChannelID: 7001, CheckedAt: hour + int64(index+1)*60, ConfigurationHash: "same-account", Success: true, KeyBalancesJSON: string(encoded)}).Error)
				}
				ctx := context.Background()
				done, err := service.RefreshChannelKeyDashboardHour(ctx, 7001, hour)
				require.NoError(t, err)
				require.True(t, done)
				query := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 60000, Queries: []model.DashboardTarget{{RefID: "key_tokens", Metric: "channel_key_tokens", Filters: model.DashboardFilters{Channels: []int{7001}}}, {RefID: "official", Metric: "channel_key_official_cost", Filters: model.DashboardFilters{Channels: []int{7001}}}, {RefID: "balances", Metric: "channel_account_balance_decrease", Filters: model.DashboardFilters{Channels: []int{7001}}}}}
				result := service.QueryChannelKeyDashboard(ctx, query)
				require.Len(t, result.Series, 5)
				var official float64
				for _, series := range result.Series {
					require.Len(t, series.Points, 1)
					require.NotNil(t, series.Points[0].Value)
					switch series.RefID {
					case "key_tokens":
						if series.Labels["key_identity"] == views[0].KeyIdentity {
							assert.Equal(t, float64(220), *series.Points[0].Value)
						}
					case "official":
						if series.Labels["key_identity"] == views[0].KeyIdentity {
							official = *series.Points[0].Value
						}
					case "balances":
						assert.Equal(t, float64(15), *series.Points[0].Value, "sequential lookups in shared collection rounds count once; recharge is not consumption")
					}
				}
				for _, coverage := range result.Coverage {
					if coverage.RefID == "balances" {
						assert.Equal(t, (hour+60)*1000, coverage.ObservedFrom)
						assert.Equal(t, (hour+242)*1000, coverage.ObservedUntil)
					}
				}
				cost, _, err := service.DeepSeekOfficialLogCost(&logs[0], "CNY")
				require.NoError(t, err)
				assert.InDelta(t, 2*cost.InexactFloat64(), official, 1e-12)
				encoded, err := common.Marshal(result)
				require.NoError(t, err)
				assert.NotContains(t, string(encoded), "never-expose-key")
				t.Run("official cost keeps confirmed subtotal separate from incomplete total", func(t *testing.T) {
					for _, tc := range []struct {
						name           string
						known, unknown int
						zero           bool
					}{
						{name: "complete", known: 2},
						{name: "mixed", known: 2, unknown: 2},
						{name: "all unknown", unknown: 2},
						{name: "confirmed zero", known: 1, zero: true},
						{name: "confirmed zero with unknown", known: 1, unknown: 1, zero: true},
					} {
						t.Run(tc.name, func(t *testing.T) {
							current := model.Channel{Id: 7020, Type: constant.ChannelTypeDeepSeek, Key: "sk-subtotal-test-only"}
							require.NoError(t, db.Create(&current).Error)
							t.Cleanup(func() {
								assert.NoError(t, db.Where("channel_id = ?", current.Id).Delete(&model.Log{}).Error)
								assert.NoError(t, db.Delete(&current).Error)
							})
							identity := current.KeyIdentity(current.Key)
							confirmed := logs[0]
							confirmed.Id, confirmed.ChannelId, confirmed.CreatedAt = 0, current.Id, hour+20
							confirmed.Other = strings.ReplaceAll(metadata, views[0].KeyIdentity, identity)
							if tc.zero {
								confirmed.Type, confirmed.PromptTokens, confirmed.CompletionTokens = model.LogTypeError, 0, 0
								confirmed.Other = fmt.Sprintf(`{"request_path":"/v1/chat/completions","admin_info":{"official_usage_key_identity":%q,"deepseek_upstream_http_status":400}}`, identity)
							}
							rows := make([]model.Log, 0, tc.known+tc.unknown)
							for range tc.known {
								rows = append(rows, confirmed)
							}
							for i := range tc.unknown {
								unconfirmed := confirmed
								unconfirmed.Type, unconfirmed.PromptTokens, unconfirmed.CompletionTokens = model.LogTypeConsume, 100, 10
								unconfirmed.IsStream = true
								unconfirmed.Other = fmt.Sprintf(`{"cache_tokens":0,"stream_status":{"status":"cancelled"},"admin_info":{"official_usage_key_identity":%q,"usage_billing_path":"upstream","local_count_tokens":true,"deepseek_upstream_http_status":200}}`, identity)
								if i > 0 {
									unconfirmed.Type, unconfirmed.PromptTokens, unconfirmed.CompletionTokens = model.LogTypeError, 0, 0
								}
								rows = append(rows, unconfirmed)
							}
							require.NoError(t, db.Create(&rows).Error)
							complete, err := service.RefreshChannelKeyDashboardHour(ctx, current.Id, hour, true)
							require.NoError(t, err)
							require.True(t, complete)
							want := float64(tc.known) * cost.InexactFloat64()
							if tc.zero {
								want = 0
							}
							for _, clipped := range []bool{false, true} {
								summary := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 60000, Queries: []model.DashboardTarget{
									{RefID: "official", Metric: "channel_key_official_cost", Instant: true, Filters: model.DashboardFilters{Channels: []int{current.Id}}},
									{RefID: "tokens", Metric: "channel_key_tokens", Instant: true, Filters: model.DashboardFilters{Channels: []int{current.Id}}},
								}}
								if clipped {
									summary.From, summary.To = (hour+15)*1000, (hour+30)*1000
								}
								projection := service.QueryChannelKeyDashboard(ctx, summary)
								require.Len(t, projection.Series, 2)
								for _, item := range projection.Series {
									require.Len(t, item.Points, 1)
									point := item.Points[0]
									if item.Metric == "channel_key_official_cost" && tc.unknown > 0 {
										assert.Nil(t, point.Value, "incomplete totals remain unknown")
										assert.Equal(t, int64(tc.unknown), point.UnconfirmedCount)
										if tc.known > 0 {
											require.NotNil(t, point.PartialValue)
											assert.InDelta(t, want, *point.PartialValue, 1e-12)
										} else {
											assert.Nil(t, point.PartialValue, "no confirmed records must not become a zero subtotal")
										}
									} else {
										require.NotNil(t, point.Value)
										assert.Nil(t, point.PartialValue)
										assert.Zero(t, point.UnconfirmedCount)
										if item.Metric == "channel_key_official_cost" {
											assert.InDelta(t, want, *point.Value, 1e-12)
										}
									}
									encoded, err := common.Marshal(point)
									require.NoError(t, err)
									var fields map[string]any
									require.NoError(t, common.Unmarshal(encoded, &fields))
									_, hasPartial := fields["partial_value"]
									_, hasUnconfirmed := fields["unconfirmed_count"]
									assert.Equal(t, point.PartialValue != nil, hasPartial)
									assert.Equal(t, point.UnconfirmedCount > 0, hasUnconfirmed)
								}
							}
						})
					}
				})
				t.Run("multi-channel interval summaries preserve unknown values", func(t *testing.T) {
					other := model.Channel{Id: 7003, Name: "Disabled historical channel", Status: 2, Type: constant.ChannelTypeOpenAI, Key: "sk-summary-never-expose"}
					require.NoError(t, db.Create(&other).Error)
					otherMetadata := fmt.Sprintf(`{"input_tokens_total":30,"admin_info":{"official_usage_key_identity":%q}}`, other.KeyIdentity(other.Key))
					additional := []model.Log{
						{Id: 701001, ChannelId: 7001, CreatedAt: hour + 3610, Type: model.LogTypeConsume, ModelName: "deepseek-flash", PromptTokens: 100, CompletionTokens: 10, Other: metadata},
						{Id: 701002, ChannelId: 7003, CreatedAt: hour + 10, Type: model.LogTypeConsume, ModelName: "other-model", PromptTokens: 30, CompletionTokens: 10, Other: otherMetadata},
					}
					require.NoError(t, db.Create(&additional).Error)
					t.Cleanup(func() {
						assert.NoError(t, db.Where("id IN ?", []int{701001, 701002, 701003}).Delete(&model.Log{}).Error)
						assert.NoError(t, db.Delete(&other).Error)
					})
					for _, id := range []int{7001, 7003} {
						for _, stamp := range []int64{hour, hour + 3600} {
							complete, err := service.RefreshChannelKeyDashboardHour(ctx, id, stamp)
							require.NoError(t, err)
							require.True(t, complete)
						}
					}
					summary := query
					summary.To = (hour + 7200) * 1000
					summary.Queries = slices.Clone(query.Queries)
					for i := range summary.Queries {
						summary.Queries[i].Instant = true
						summary.Queries[i].GroupBy = "channel"
						summary.Queries[i].Filters.Channels = []int{7003, 7001, 7003}
					}
					multi := service.QueryChannelKeyDashboard(ctx, summary)
					require.Len(t, multi.Coverage, 6)
					for _, item := range multi.Series {
						require.Len(t, item.Points, 1)
						assert.Equal(t, summary.From, item.Points[0].Ts)
						if item.Labels["channel_id"] == "7003" {
							assert.Equal(t, other.Name, item.Labels["channel"])
							if item.Metric == "channel_key_official_cost" {
								assert.Nil(t, item.Points[0].Value, "an unsupported official price is not zero")
							} else {
								require.NotNil(t, item.Points[0].Value)
								assert.Equal(t, float64(40), *item.Points[0].Value)
							}
						} else if item.Metric == "channel_key_tokens" {
							require.NotNil(t, item.Points[0].Value)
							want := float64(0)
							if item.Labels["key_identity"] == views[0].KeyIdentity {
								want = 330
							}
							assert.Equal(t, want, *item.Points[0].Value, "sum the interval and retain a real unused Key zero")
						} else if item.Metric == "channel_account_balance_decrease" {
							require.NotNil(t, item.Points[0].Value)
							assert.Equal(t, float64(15), *item.Points[0].Value, "shared balances are counted once across the interval")
							assert.Equal(t, "Key #1,2", item.Labels["account"])
							assert.ElementsMatch(t, []string{views[0].KeyIdentity, views[1].KeyIdentity}, strings.Split(item.Labels["account_keys"], ","))
							for _, history := range identities {
								assert.NotContains(t, item.Labels["account_keys"], history)
							}
						}
					}
					for _, coverage := range multi.Coverage {
						assert.Contains(t, []int{7001, 7003}, coverage.ChannelID)
						assert.NotEmpty(t, coverage.Channel)
					}
					all := summary
					all.Queries = slices.Clone(summary.Queries)
					for i := range all.Queries {
						all.Queries[i].Filters.Channels = nil
					}
					assert.Equal(t, multi, service.QueryChannelKeyDashboard(ctx, all), "All includes disabled channels without credentials")
					encoded, err := common.Marshal(multi)
					require.NoError(t, err)
					assert.NotContains(t, string(encoded), "never-expose")
					// One malformed measurement makes that Key's interval unknown,
					// rather than presenting the known subset as its full total.
					unknown := model.Log{Id: 701003, ChannelId: 7003, CreatedAt: hour + 20, Type: model.LogTypeConsume, Other: strings.Replace(otherMetadata, `"input_tokens_total":30`, `"input_tokens_total":-1`, 1)}
					require.NoError(t, db.Create(&unknown).Error)
					complete, err := service.RefreshChannelKeyDashboardHour(ctx, 7003, hour)
					require.NoError(t, err)
					require.True(t, complete)
					for _, item := range service.QueryChannelKeyDashboard(ctx, summary).Series {
						if item.Labels["channel_id"] == "7003" {
							assert.Nil(t, item.Points[0].Value)
						}
					}
					missing := summary
					missing.Queries = slices.Clone(summary.Queries[:1])
					pending := model.Channel{Id: 7005, Name: "Preparing", Type: constant.ChannelTypeDeepSeek, Key: "sk-pending-private"}
					require.NoError(t, db.Create(&pending).Error)
					t.Cleanup(func() { assert.NoError(t, db.Delete(&pending).Error) })
					missing.Queries[0].Filters.Channels = []int{7001, 7005, 7999}
					isolated := service.QueryChannelKeyDashboard(ctx, missing)
					require.Len(t, isolated.Series, 2)
					require.Len(t, isolated.Coverage, 3)
					assert.Equal(t, "channel_key_aggregation_pending", isolated.Coverage[1].Reason)
					assert.Equal(t, 7999, isolated.Coverage[2].ChannelID)
					assert.Equal(t, "#7999", isolated.Coverage[2].Channel)
					assert.Equal(t, "unavailable", isolated.Coverage[2].Status)
					oversized := summary
					oversized.To = oversized.From + 31*24*3600*1000
					limited := service.QueryChannelKeyDashboard(ctx, oversized)
					assert.Empty(t, limited.Series)
					for _, coverage := range limited.Coverage {
						assert.Equal(t, "channel_key_scope_limit", coverage.Reason)
					}
				})
				// A low-ID commit arrives after the previous watermark, as can occur
				// with concurrent inserts or imported US records. It must be included.
				late := logs[0]
				late.Id = 700102
				late.CreatedAt = hour + 20
				require.NoError(t, db.Create(&late).Error)
				done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour)
				require.NoError(t, err)
				require.True(t, done)
				result = service.QueryChannelKeyDashboard(ctx, query)
				for _, series := range result.Series {
					if series.RefID == "key_tokens" && series.Labels["key_identity"] == views[0].KeyIdentity {
						assert.Equal(t, float64(330), *series.Points[0].Value)
					}
				}
				// In-place corrections preserve count/MAX(id); the existing revision
				// invalidation must still discard the old numeric projection.
				require.NoError(t, db.Model(&model.Log{}).Where("id = ?", 700101).Update("other", strings.Replace(metadata, `"input_tokens_total":100`, `"input_tokens_total":50`, 1)).Error)
				require.NoError(t, db.Where("id = ?", 700103).Delete(&model.Log{}).Error)
				done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour)
				require.NoError(t, err)
				require.True(t, done)
				result = service.QueryChannelKeyDashboard(ctx, query)
				for _, series := range result.Series {
					if series.RefID == "key_tokens" && series.Labels["key_identity"] == views[0].KeyIdentity {
						assert.Equal(t, float64(170), *series.Points[0].Value)
					}
				}
				// The finance projector advances the same revision during append.
				// A completed fixed watermark must still publish instead of retrying
				// forever while another channel or log importer remains busy.
				const hook = "test:key_dashboard_finance_append"
				appended := false
				require.NoError(t, db.Callback().Query().After("gorm:query").Register(hook, func(tx *gorm.DB) {
					if tx.Statement.Table != "logs" {
						return
					}
					require.NoError(t, db.Model(&model.DashboardFinanceHour{}).Where("hour = ?", hour).Update("revision", gorm.Expr("revision + 1")).Error)
					if !appended {
						appended = true
						next := logs[0]
						next.Id = 700105
						next.CreatedAt = hour + 40
						require.NoError(t, db.Create(&next).Error)
					}
				}))
				// Request edge detail to force a real page read even when the
				// previously published full-hour totals already match.
				done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour, true)
				require.NoError(t, err)
				require.True(t, done)
				require.NoError(t, db.Callback().Query().Remove(hook))
				require.True(t, appended)
				result = service.QueryChannelKeyDashboard(ctx, query)
				for _, series := range result.Series {
					if series.RefID == "key_tokens" && series.Labels["key_identity"] == views[0].KeyIdentity {
						assert.Equal(t, float64(170), *series.Points[0].Value, "snapshot ends at the fixed source watermark")
					}
				}
				done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour)
				require.NoError(t, err)
				require.True(t, done)
				result = service.QueryChannelKeyDashboard(ctx, query)
				for _, series := range result.Series {
					if series.RefID == "key_tokens" && series.Labels["key_identity"] == views[0].KeyIdentity {
						assert.Equal(t, float64(280), *series.Points[0].Value, "next pass adds the late high-ID record once")
					}
				}
				done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour, true)
				require.NoError(t, err)
				require.True(t, done)
				edge := query
				edge.From = (hour + 20) * 1000
				edge.To = (hour + 35) * 1000
				edge.Queries = query.Queries[:1]
				result = service.QueryChannelKeyDashboard(ctx, edge)
				for _, series := range result.Series {
					if series.Labels["key_identity"] == views[0].KeyIdentity {
						assert.Equal(t, float64(110), *series.Points[0].Value, "partial hours are clipped using request seconds")
					}
				}
				edge.From += 17
				edge.To += 29
				result = service.QueryChannelKeyDashboard(ctx, edge)
				for _, coverage := range result.Coverage {
					assert.GreaterOrEqual(t, coverage.ObservedFrom, edge.From)
					assert.LessOrEqual(t, coverage.ObservedUntil, edge.To)
				}
				for _, series := range result.Series {
					for _, point := range series.Points {
						assert.GreaterOrEqual(t, point.Ts, edge.From)
						assert.Less(t, point.Ts, edge.To)
					}
				}
				// A busy hour spans multiple bounded worker slices. Only completed
				// pages advance the cursor; totals are not capped at one slice.
				busy := make([]model.Log, 4100)
				for i := range busy {
					// The largest surviving ID sorts into the first second.
					// Each second also crosses multiple page boundaries.
					at := hour + 3601 + int64((len(busy)+1-i)%3)
					busy[i] = model.Log{ChannelId: 7001, CreatedAt: at, Type: model.LogTypeConsume, PromptTokens: 1, Other: fmt.Sprintf(`{"input_tokens_total":1,"admin_info":{"official_usage_key_identity":%q}}`, views[0].KeyIdentity)}
				}
				require.NoError(t, db.CreateInBatches(&busy, 256).Error)
				const deleteHook = "test:key_dashboard_deleted_watermark"
				removed := false
				require.NoError(t, db.Callback().Query().After("gorm:query").Register(deleteHook, func(tx *gorm.DB) {
					if tx.Statement.Table != "logs" || removed {
						return
					}
					removed = true
					require.NoError(t, db.Delete(&busy[len(busy)-1]).Error)
				}))
				for range 6 {
					done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour+3600)
					require.NoError(t, err)
					if done {
						break
					}
				}
				require.NoError(t, db.Callback().Query().Remove(deleteHook))
				require.True(t, removed)
				require.True(t, done, "deleting the source watermark must rebuild instead of retrying empty pages forever")
				busyQuery := query
				busyQuery.From = (hour + 3600) * 1000
				busyQuery.To = (hour + 7200) * 1000
				busyQuery.Queries = query.Queries[:1]
				for _, want := range []float64{4099, 4100} {
					result = service.QueryChannelKeyDashboard(ctx, busyQuery)
					var total *float64
					for _, series := range result.Series {
						if series.Labels["key_identity"] == views[0].KeyIdentity {
							require.Len(t, series.Points, 1)
							total = series.Points[0].Value
						}
					}
					require.NotNil(t, total)
					assert.Equal(t, want, *total)
					if want == 4099 {
						// A high-ID late arrival precedes the last time cursor.
						arrival := busy[0]
						arrival.Id, arrival.CreatedAt = 0, hour+3600
						require.NoError(t, db.Create(&arrival).Error)
						done, err = service.RefreshChannelKeyDashboardHour(ctx, 7001, hour+3600)
						require.NoError(t, err)
						require.True(t, done)
					}
				}
				// Single-channel and dimension rules produce isolated coverage,
				// rather than an unfiltered total under a filtered panel title.
				query.Queries[0].Filters.Users = []string{"not-supported"}
				result = service.QueryChannelKeyDashboard(ctx, query)
				assert.Equal(t, "channel_key_scope_unsupported", result.Coverage[0].Reason)
			})
			const start int64 = 1_760_000_400 // Whole hour, independent of the test clock.
			require.Equal(t, int64(0), start%3600)
			t.Run("request token distributions merge before reduction", func(t *testing.T) {
				ctx := context.Background()
				t.Cleanup(func() {
					assert.NoError(t, db.Where("node_name IN ?", []string{"tokens-main", "tokens-peer"}).Delete(&model.DashboardObservation{}).Error)
					assert.NoError(t, db.Where("node_name IN ?", []string{"tokens-peer", "@local"}).Delete(&model.DashboardObservationCheckpoint{}).Error)
				})
				stamp := time.Unix(start, 0)
				main := perfmetrics.NewDashboardObserver("tokens-main")
				peer := perfmetrics.NewDashboardObserver("tokens-peer")
				sample := perfmetrics.Sample{Model: "tokens-model", Group: "tokens-group", ChannelID: 1, Success: true, LatencyMs: 100}
				for range 3 {
					main.Record("tokens-user", sample, stamp, relaycommon.PerformanceTokenUsage{Input: 8, Output: 1, Recorded: true})
				}
				for _, usage := range []*dto.Usage{nil, {PromptTokens: 99999, BillingUsage: &dto.BillingUsage{Estimated: true}}} {
					info := &relaycommon.RelayInfo{PerformanceTokenUsage: relaycommon.PerformanceTokenUsage{Input: 99999, Recorded: true}}
					perfmetrics.RecordRequestUsage(info, usage, false)
					require.False(t, info.PerformanceTokenUsage.Recorded)
					main.Record("missing-user", sample, stamp, info.PerformanceTokenUsage)
				}
				require.NoError(t, main.Collect(ctx, stamp))
				require.NoError(t, peer.Collect(ctx, stamp))
				peer.Record("tokens-user", sample, stamp.Add(time.Second), relaycommon.PerformanceTokenUsage{Input: 512, Output: 32, CacheRead: 8, CacheWrite: 1, Recorded: true})
				for _, seconds := range []int{1, 2, 4} {
					require.NoError(t, main.Collect(ctx, stamp.Add(time.Duration(seconds)*time.Second)))
					require.NoError(t, peer.Collect(ctx, stamp.Add(time.Duration(seconds)*time.Second)))
				}
				legacy := model.DashboardObservation{NodeName: "tokens-main", Instance: "legacy-array", Ts: start, Username: "tokens-user", ModelName: "tokens-model", UseGroup: "tokens-group", ChannelID: 1, Requests: 1, LatencySumMS: 100, Histogram: []byte(`[[100,1]]`)}
				legacy.OriginKey = model.DashboardObservationKey(legacy)
				require.NoError(t, model.SaveDashboardObservations(ctx, legacy.NodeName, []model.DashboardObservation{legacy}))

				batch, err := model.ExportDashboardObservations(ctx, "tokens-peer", "", 0)
				require.NoError(t, err)
				require.NotEmpty(t, batch.Rows)
				require.NoError(t, db.Where("node_name = ?", "tokens-peer").Delete(&model.DashboardObservation{}).Error)
				for range 2 {
					require.NoError(t, model.ImportDashboardObservations(ctx, "tokens-peer", *batch))
				}
				var imported int64
				require.NoError(t, db.Model(&model.DashboardObservation{}).Where("node_name = ?", "tokens-peer").Count(&imported).Error)
				assert.EqualValues(t, len(batch.Rows), imported, "repeated delivery must not duplicate histogram samples")

				query := model.DashboardQuery{From: stamp.UnixMilli(), To: stamp.Add(2 * time.Second).UnixMilli(), IntervalMS: 2000}
				want := map[string][3]float64{"input": {134, 435.2, 496.64}, "output": {8.75, 27.2, 31.04}, "cache_read": {2, 6.6, 7.72}, "cache_write": {.25, .8, .96}}
				for _, kind := range []string{"input", "output", "cache_read", "cache_write"} {
					for _, statistic := range []string{"mean", "p95", "p99"} {
						metric := kind + "_tokens_" + statistic
						query.Queries = append(query.Queries, model.DashboardTarget{RefID: metric, Metric: metric, Filters: model.DashboardFilters{Users: []string{"tokens-user"}, Nodes: []string{"tokens-main", "tokens-peer"}}})
					}
				}
				result, err := model.QueryDashboardData(ctx, query)
				require.NoError(t, err)
				require.Len(t, result.Series, 12)
				for index, series := range result.Series {
					require.Len(t, series.Points, 1)
					require.NotNil(t, series.Points[0].Value, series.Metric)
					kind, statistic, _ := strings.Cut(series.Metric, "_tokens_")
					assert.InDelta(t, want[kind][slices.Index([]string{"mean", "p95", "p99"}, statistic)], *series.Points[0].Value, 0.000001, series.Metric)
					assert.Equal(t, "count:tokens/request", result.Coverage[index].Unit)
					assert.Equal(t, "request_observations", result.Coverage[index].Source)
				}
				query.Queries = []model.DashboardTarget{{RefID: "zero", Metric: "cache_write_tokens_p99", Filters: model.DashboardFilters{Users: []string{"tokens-user"}, Nodes: []string{"tokens-main"}}}, {RefID: "missing", Metric: "input_tokens_mean", Filters: model.DashboardFilters{Users: []string{"missing-user"}, Nodes: []string{"tokens-main"}}}}
				result, err = model.QueryDashboardData(ctx, query)
				require.NoError(t, err)
				require.Len(t, result.Series, 2)
				require.NotNil(t, result.Series[0].Points[0].Value)
				assert.Zero(t, *result.Series[0].Points[0].Value, "reported zero must remain zero")
				assert.Nil(t, result.Series[1].Points[0].Value, "missing usage is not a zero sample")

				// Exercise the largest permitted latency envelope together with all
				// token buckets; no payload size limit may discard valid observations.
				envelope := model.DashboardObservationHistogram{Version: 1, Tokens: &model.DashboardTokenDistribution{Count: 1_000_000}}
				remaining := int64(1_000_000)
				latencySum := int64(0)
				for index := range 256 {
					count := min(int64(3907), remaining)
					duration := int64(604799745 + index)
					envelope.Latency = append(envelope.Latency, [2]int64{duration, count})
					latencySum += duration * count
					remaining -= count
				}
				for kind := range envelope.Tokens.Sum {
					remaining = envelope.Tokens.Count
					for index, bound := range model.DashboardTokenBounds {
						count := min(int64(37038), remaining)
						envelope.Tokens.Buckets[kind][index] = count
						envelope.Tokens.Sum[kind] += count * bound
						remaining -= count
					}
				}
				encoded, err := common.Marshal(envelope)
				require.NoError(t, err)
				assert.LessOrEqual(t, len(encoded), 8192)
				large := model.DashboardObservation{NodeName: "tokens-main", Instance: "size-bound", Ts: start, Username: "size-user", Requests: 1_000_000, LatencySumMS: latencySum, Histogram: encoded}
				large.OriginKey = model.DashboardObservationKey(large)
				require.NoError(t, model.SaveDashboardObservations(ctx, large.NodeName, []model.DashboardObservation{large}))
				envelope.Tokens.Buckets[0][0]++
				large.Histogram, err = common.Marshal(envelope)
				require.NoError(t, err)
				assert.ErrorIs(t, model.SaveDashboardObservations(ctx, large.NodeName, []model.DashboardObservation{large}), model.ErrDashboardInvalid)
			})
			logs := []model.Log{
				{CreatedAt: start + 5, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 100, CompletionTokens: 20, Quota: 500000, UseTime: 2, Other: `{"admin_info":{"request_body":"SECRET_REQUEST_BODY"}}`},
				{CreatedAt: start + 30, Type: model.LogTypeError, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, UseTime: 4},
				{CreatedAt: start + 90, Type: model.LogTypeConsume, Username: "bob", ModelName: "m2", Group: "g2", ChannelId: 2, PromptTokens: 10, CompletionTokens: 5, Quota: 250000, UseTime: 1},
				{CreatedAt: start + 10, Type: model.LogTypeRefund, Username: "alice", Quota: 999999},
				{CreatedAt: start + 10, Type: model.LogTypeTestConsume, Username: "alice", PromptTokens: 999999},
			}
			require.NoError(t, db.Create(&logs).Error)
			require.NoError(t, db.Create(&model.QuotaData{CreatedAt: start, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, NodeName: "us2", Count: 1, TokenUsed: 120, Quota: 500000, CacheReadTokens: 64, CacheCreationTokens: 8}).Error)
			require.NoError(t, db.Create(&model.PerfMetric{BucketTs: start, ModelName: "m1", Group: "g1", RequestCount: 1, TtftSumMs: 100, TtftCount: 1, OutputTokens: 20, GenerationMs: 1000}).Error)
			publishDashboardTestLedger(t, start, start+7200, 750000)
			alice := model.DashboardFilters{Users: []string{"alice"}, Groups: []string{"g1"}, Channels: []int{1}}
			query := model.DashboardQuery{From: start * 1000, To: (start + 7200) * 1000, IntervalMS: 60000, Queries: []model.DashboardTarget{
				{RefID: "requests", Metric: "requests", Filters: alice, GroupBy: "model"},
				{RefID: "errors", Metric: "errors", Filters: alice},
				{RefID: "p95", Metric: "p95_latency_ms", Filters: alice},
				{RefID: "quota", Metric: "quota", Instant: true, Filters: alice},
				{RefID: "qps", Metric: "qps", Filters: alice},
				{RefID: "rpm", Metric: "rpm", Filters: alice},
				{RefID: "tpm", Metric: "tpm", Filters: alice},
				{RefID: "tps", Metric: "avg_tps", Filters: model.DashboardFilters{Models: []string{"m1"}}},
				{RefID: "tokens", Metric: "tokens", Filters: model.DashboardFilters{Nodes: []string{"us2"}}, GroupBy: "node"},
				{RefID: "cache", Metric: "cache_read_tokens", Filters: alice},
				{RefID: "ttft", Metric: "avg_ttft_ms", Filters: model.DashboardFilters{Models: []string{"m1"}}, GroupBy: "model"},
				{RefID: "missing", Metric: "avg_ttft_ms", Filters: alice},
				{RefID: "active", Metric: "active_requests"},
			}}
			result, err := model.QueryDashboardData(context.Background(), query)
			require.NoError(t, err)
			values := map[string]*float64{}
			for _, series := range result.Series {
				require.NotEmpty(t, series.Points)
				values[series.RefID] = series.Points[0].Value
			}
			for ref, want := range map[string]float64{"requests": 2, "errors": 1, "p95": 4000, "quota": 7.3, "tokens": 120, "cache": 64, "ttft": 100, "qps": 2.0 / 60, "rpm": 2, "tpm": 120, "tps": 20} {
				require.NotNil(t, values[ref], ref)
				assert.InDelta(t, want, *values[ref], 0.000001, ref)
			}
			assert.Nil(t, values["missing"])
			assert.Nil(t, values["active"])
			for _, coverage := range result.Coverage {
				if unit, found := map[string]string{"quota": "currency:financial:¥", "qps": "count:req/s", "rpm": "count:req/min", "tpm": "count:tok/min", "tps": "count:tok/s"}[coverage.RefID]; found {
					assert.Equal(t, unit, coverage.Unit)
				}
				if coverage.RefID == "cache" || coverage.RefID == "ttft" {
					assert.Equal(t, int64(3600000), coverage.EffectiveIntervalMS)
				}
				if coverage.RefID == "missing" || coverage.RefID == "active" {
					assert.Equal(t, "unavailable", coverage.Status)
				}
			}
			encoded, err := common.Marshal(result)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "SECRET_REQUEST_BODY")
			businessQuery := model.DashboardQuery{From: start * 1000, To: (start + 7200) * 1000, IntervalMS: 60000}
			for _, metric := range []string{"requests", "errors", "tokens", "input_tokens", "output_tokens", "quota", "qps", "rpm", "tpm", "success_rate", "cache_read_tokens", "cache_creation_tokens", "avg_latency_ms", "p95_latency_ms"} {
				businessQuery.Queries = append(businessQuery.Queries, model.DashboardTarget{RefID: metric, Metric: metric, Instant: metric == "quota", Filters: alice})
			}
			businessSource := model.DashboardBusinessSource{ID: "shared-store", Nodes: []string{"main", "us2"}}
			businessBatch, err := model.QueryDashboardBusiness(context.Background(), businessQuery, businessSource)
			require.NoError(t, err)
			require.NoError(t, model.ValidateDashboardBusinessBatch(businessBatch, businessQuery, businessSource))
			businessResult, err := model.QueryDashboardDataWithBusiness(context.Background(), businessQuery, model.MergeDashboardBusinessRows(businessQuery, []*model.DashboardBusinessBatch{businessBatch}, nil))
			require.NoError(t, err)
			for _, series := range businessResult.Series {
				require.Len(t, series.Points, 1)
				require.NotNil(t, series.Points[0].Value)
				assert.InDelta(t, map[string]float64{"requests": 2, "errors": 1, "tokens": 120, "input_tokens": 100, "output_tokens": 20, "quota": 7.3, "qps": 2.0 / 60, "rpm": 2, "tpm": 120, "success_rate": 50, "cache_read_tokens": 64, "cache_creation_tokens": 8, "avg_latency_ms": 3000, "p95_latency_ms": 4000}[series.Metric], *series.Points[0].Value, 0.000001, series.Metric)
			}
			// Counts and money transfer one row per bucket, regardless of how many
			// durations occurred. Latency keeps its distribution in either query order.
			for _, latencyFirst := range []bool{false, true} {
				ordered := businessQuery
				ordered.Queries = []model.DashboardTarget{
					{RefID: "requests", Metric: "requests", Filters: alice},
					{RefID: "quota", Metric: "quota", Instant: true, Filters: alice},
					{RefID: "p95", Metric: "p95_latency_ms", Filters: alice},
				}
				if latencyFirst {
					slices.Reverse(ordered.Queries)
				}
				batch, err := model.QueryDashboardBusiness(t.Context(), ordered, businessSource)
				require.NoError(t, err)
				require.NoError(t, model.ValidateDashboardBusinessBatch(batch, ordered, businessSource))
				for _, part := range batch.Parts {
					if slices.Contains(part.Refs, "requests") {
						require.Len(t, part.Rows, 1, "Ordinary business buckets must not expand by request duration")
						assert.Equal(t, int64(2), part.Rows[0].Records)
					}
				}
				for _, federated := range []bool{false, true} {
					var rows map[string]model.DashboardBusinessRows
					if federated {
						rows = model.MergeDashboardBusinessRows(ordered, []*model.DashboardBusinessBatch{batch}, nil)
					}
					result, err := model.QueryDashboardDataWithBusiness(t.Context(), ordered, rows)
					require.NoError(t, err)
					for _, series := range result.Series {
						require.Len(t, series.Points, 1)
						require.NotNil(t, series.Points[0].Value)
						assert.InDelta(t, map[string]float64{"requests": 2, "quota": 7.3, "p95": 4000}[series.RefID], *series.Points[0].Value, 0.000001)
					}
				}
				partial := *batch
				partial.Parts = slices.Clone(batch.Parts)
				for i := range partial.Parts {
					if slices.Contains(partial.Parts[i].Refs, "p95") {
						partial.Parts[i].Rows = nil
						partial.Parts[i].Unavailable = "business_query_limit"
					}
				}
				require.NoError(t, model.ValidateDashboardBusinessBatch(&partial, ordered, businessSource))
				limited, err := model.QueryDashboardDataWithBusiness(t.Context(), ordered, model.MergeDashboardBusinessRows(ordered, []*model.DashboardBusinessBatch{&partial}, nil))
				require.NoError(t, err)
				for _, series := range limited.Series {
					if series.RefID == "p95" {
						assert.Nil(t, series.Points[0].Value, "An unavailable latency distribution must not become zero")
						continue
					}
					require.NotNil(t, series.Points[0].Value)
					assert.InDelta(t, map[string]float64{"requests": 2, "quota": 7.3}[series.RefID], *series.Points[0].Value, 0.000001)
				}
			}
			legacyPerformance := businessQuery
			legacyPerformance.Queries = []model.DashboardTarget{
				{RefID: "ttft", Metric: "avg_ttft_ms", Filters: model.DashboardFilters{Models: []string{"m1"}}},
				{RefID: "tps", Metric: "avg_tps", Filters: model.DashboardFilters{Models: []string{"m1"}}},
			}
			legacyResult, err := model.QueryDashboardDataWithBusiness(context.Background(), legacyPerformance, model.MergeDashboardBusinessRows(legacyPerformance, nil, nil))
			require.NoError(t, err)
			for i, series := range legacyResult.Series {
				assert.Nil(t, series.Points[0].Value, "Legacy main-node performance cannot stand in for all nodes")
				assert.Equal(t, "performance_dimensions_not_recorded", legacyResult.Coverage[i].Reason)
			}
			businessBatch.CollectedAt = time.Now().Add(-time.Minute).UnixMilli()
			assert.ErrorIs(t, model.ValidateDashboardBusinessBatch(businessBatch, businessQuery, businessSource), model.ErrDashboardInvalid)
			businessBatch.CollectedAt = time.Now().UnixMilli()
			businessBatch.Source.ID = "wrong-source"
			assert.ErrorIs(t, model.ValidateDashboardBusinessBatch(businessBatch, businessQuery, businessSource), model.ErrDashboardInvalid)
			// Both nodes report aligned samples: sum active before taking a peak,
			// and fold latency counts before choosing the percentile.
			histogram, err := common.Marshal([][2]int64{{120, 1}})
			require.NoError(t, err)
			observations := []model.DashboardObservation{
				{NodeName: "main", Instance: "main-instance", Ts: start + 5, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, Requests: 1, LatencySumMS: 120, TtftCount: 1, TtftSumMS: 20, OutputTokens: 10, GenerationMS: 100, Active: 2, Histogram: histogram},
				{NodeName: "us2", Instance: "us-instance", Ts: start + 5, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, Requests: 1, LatencySumMS: 120, TtftCount: 1, TtftSumMS: 40, OutputTokens: 20, GenerationMS: 100, Active: 3, Histogram: histogram},
				{NodeName: "main", Instance: "main-instance", Ts: start + 5},
				{NodeName: "us2", Instance: "us-instance", Ts: start + 5},
			}
			for i := range observations {
				observations[i].OriginKey = model.DashboardObservationKey(observations[i])
				require.NoError(t, model.SaveDashboardObservations(context.Background(), observations[i].NodeName, []model.DashboardObservation{observations[i]}))
			}
			queries := []model.DashboardTarget{}
			for _, metric := range []string{"avg_latency_ms", "p95_latency_ms", "avg_ttft_ms", "avg_tps", "peak_concurrency", "active_requests"} {
				queries = append(queries, model.DashboardTarget{RefID: metric, Metric: metric, Filters: alice})
			}
			observedQuery := model.DashboardQuery{From: (start + 5) * 1000, To: (start + 6) * 1000, IntervalMS: 1000, Queries: queries}
			observed, err := model.QueryDashboardDataWithBusiness(context.Background(), observedQuery, model.MergeDashboardBusinessRows(observedQuery, nil, nil))
			require.NoError(t, err)
			for _, item := range observed.Series {
				require.Len(t, item.Points, 1)
				require.NotNil(t, item.Points[0].Value)
				assert.InDelta(t, map[string]float64{"requests": 2, "avg_latency_ms": 120, "p95_latency_ms": 120, "avg_ttft_ms": 30, "avg_tps": 150, "peak_concurrency": 5, "active_requests": 5}[item.Metric], *item.Points[0].Value, 0.00001)
			}
			for _, coverage := range observed.Coverage {
				assert.Equal(t, "request_observations", coverage.Source)
				assert.Equal(t, int64(1000), coverage.EffectiveIntervalMS)
				assert.Equal(t, observedQuery.From, coverage.ObservedFrom)
				assert.Equal(t, observedQuery.To, coverage.ObservedUntil)
				if coverage.Metric == "avg_tps" {
					assert.Equal(t, "count:tok/s", coverage.Unit)
				}
			}
			// Business rejections remain counted even when health observations have
			// complete time coverage. They must not inflate the displayed success rate.
			require.NoError(t, db.Create(&model.Log{CreatedAt: start + 5, Type: model.LogTypeError, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, UseTime: 0}).Error)
			observedQuery.Queries = []model.DashboardTarget{{RefID: "requests", Metric: "requests", Filters: alice}, {RefID: "errors", Metric: "errors", Filters: alice}, {RefID: "success", Metric: "success_rate", Filters: alice}}
			counted, err := model.QueryDashboardData(context.Background(), observedQuery)
			require.NoError(t, err)
			for _, coverage := range counted.Coverage {
				assert.Equal(t, "logs", coverage.Source)
			}
			for _, item := range counted.Series {
				require.Len(t, item.Points, 1)
				require.NotNil(t, item.Points[0].Value)
				assert.Equal(t, map[string]float64{"requests": 2, "errors": 1, "success_rate": 50}[item.Metric], *item.Points[0].Value)
			}
			// A partially observed historical range retains that same counting basis.
			observedQuery.From = start * 1000
			observedQuery.To = (start + 30) * 1000
			observedQuery.Queries = observedQuery.Queries[:1]
			historical, err := model.QueryDashboardData(context.Background(), observedQuery)
			require.NoError(t, err)
			assert.Equal(t, "logs", historical.Coverage[0].Source)
			require.Len(t, historical.Series, 1)
			require.Len(t, historical.Series[0].Points, 1)
			assert.Equal(t, float64(2), *historical.Series[0].Points[0].Value)
			t.Run("node-observation-gaps", func(t *testing.T) {
				oldNode := common.NodeName
				common.NodeName = "main"
				t.Cleanup(func() {
					common.NodeName = oldNode
					assert.NoError(t, db.Where("instance = ?", "gap-fixture").Delete(&model.DashboardObservation{}).Error)
				})
				stamp := start + 60
				for _, node := range []string{"main", "us2"} {
					var rows []model.DashboardObservation
					for offset := range 3 {
						if node == "us2" && offset == 1 {
							continue
						}
						latency, ttft, output, active := int64(100), int64(20), int64(10), int64(2)
						if node == "us2" {
							latency, ttft, output, active = 200, 80, 30, 3
						}
						histogram, err := common.Marshal([][2]int64{{latency, 1}})
						require.NoError(t, err)
						rows = append(rows, model.DashboardObservation{NodeName: node, Instance: "gap-fixture", Ts: stamp + int64(offset)},
							model.DashboardObservation{NodeName: node, Instance: "gap-fixture", Ts: stamp + int64(offset), Username: "gap-user", ModelName: "gap-model", Requests: 1, LatencySumMS: latency, TtftCount: 1, TtftSumMS: ttft, OutputTokens: output, GenerationMS: 100, Active: active, Histogram: histogram})
					}
					for i := range rows {
						rows[i].OriginKey = model.DashboardObservationKey(rows[i])
					}
					require.NoError(t, model.SaveDashboardObservations(context.Background(), node, rows))
				}
				query := model.DashboardQuery{From: stamp * 1000, To: (stamp + 3) * 1000, IntervalMS: 1000}
				for _, metric := range []string{"avg_latency_ms", "p95_latency_ms", "avg_ttft_ms", "avg_tps", "peak_concurrency", "active_requests"} {
					query.Queries = append(query.Queries, model.DashboardTarget{RefID: metric, Metric: metric, Filters: model.DashboardFilters{Users: []string{"gap-user"}}})
				}
				result, err := model.QueryDashboardData(context.Background(), query)
				require.NoError(t, err)
				require.Len(t, result.Series, 6)
				for _, series := range result.Series {
					require.Len(t, series.Points, 3)
					for _, offset := range []int{0, 2} {
						require.NotNil(t, series.Points[offset].Value)
						assert.Equal(t, map[string]float64{"avg_latency_ms": 150, "p95_latency_ms": 200, "avg_ttft_ms": 50, "avg_tps": 200, "peak_concurrency": 5, "active_requests": 5}[series.Metric], *series.Points[offset].Value)
					}
					assert.Nil(t, series.Points[1].Value, "A missing US heartbeat must not expose a main-only aggregate")
				}
				query.Queries = []model.DashboardTarget{{RefID: "nodes", Metric: "active_requests", GroupBy: "node", Filters: model.DashboardFilters{Users: []string{"gap-user"}}}}
				result, err = model.QueryDashboardData(context.Background(), query)
				require.NoError(t, err)
				require.Len(t, result.Series, 2)
				for _, series := range result.Series {
					require.Len(t, series.Points, 3)
					if series.Labels["node"] == "us2" {
						assert.Nil(t, series.Points[1].Value)
						continue
					}
					for _, point := range series.Points {
						require.NotNil(t, point.Value)
						assert.Equal(t, float64(2), *point.Value)
					}
				}
				query.Queries[0].GroupBy = ""
				query.IntervalMS = 3000
				result, err = model.QueryDashboardData(context.Background(), query)
				require.NoError(t, err)
				require.Len(t, result.Series[0].Points, 1)
				assert.Nil(t, result.Series[0].Points[0].Value, "A partially covered larger bucket is unknown too")
				query.IntervalMS = 1000
				require.NoError(t, db.Model(&model.DashboardObservation{}).Where("node_name = ? AND ts = ? AND username = ?", "us2", stamp+2, "").Update("dropped", 1).Error)
				result, err = model.QueryDashboardData(context.Background(), query)
				require.NoError(t, err)
				assert.Equal(t, "observation_queue_dropped", result.Coverage[0].Reason)
				assert.Nil(t, result.Series[0].Points[2].Value)
				query.Queries[0].Filters.Nodes = []string{"main"}
				result, err = model.QueryDashboardData(context.Background(), query)
				require.NoError(t, err)
				for _, point := range result.Series[0].Points {
					require.NotNil(t, point.Value)
					assert.Equal(t, float64(2), *point.Value)
				}
			})
			batch, err := model.ExportDashboardObservations(context.Background(), "us2", "", 0)
			require.NoError(t, err)
			require.Len(t, batch.Rows, 2)
			require.NoError(t, model.ImportDashboardObservations(context.Background(), "us2", *batch))
			require.NoError(t, model.ImportDashboardObservations(context.Background(), "us2", *batch))
			var count int64
			require.NoError(t, db.Model(&model.DashboardObservation{}).Count(&count).Error)
			assert.Equal(t, int64(4), count)
			assert.ErrorIs(t, model.ImportDashboardObservations(context.Background(), "spoofed-node", *batch), model.ErrDashboardInvalid)
			checkpoint, err := model.GetDashboardObservationCheckpoint(context.Background(), "us2")
			require.NoError(t, err)
			assert.Equal(t, batch.Cursor, checkpoint.Cursor)
			// An unavailable store must not advance the durable peer cursor.
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("observation:failure", func(tx *gorm.DB) { tx.AddError(errors.New("storage unavailable")) }))
			batch.Cursor++
			batch.Rows[len(batch.Rows)-1].ID = batch.Cursor
			require.Error(t, model.ImportDashboardObservations(context.Background(), "us2", *batch))
			require.NoError(t, db.Callback().Create().Remove("observation:failure"))
			checkpoint, err = model.GetDashboardObservationCheckpoint(context.Background(), "us2")
			require.NoError(t, err)
			assert.Equal(t, batch.Cursor-1, checkpoint.Cursor)
			partitionSource := model.DashboardBusinessSource{ID: "partitioned-store", Nodes: []string{"main", "us2"}, LogLocalNode: "main"}
			partitionQuery := businessQuery
			partitionQuery.Queries = []model.DashboardTarget{{RefID: "nodes", Metric: "requests", Filters: alice, GroupBy: "node"}}
			missingIndex, err := model.QueryDashboardBusiness(context.Background(), partitionQuery, partitionSource)
			require.NoError(t, err)
			require.Len(t, missingIndex.Parts, 1)
			assert.Equal(t, "business_source_index_preparing", missingIndex.Parts[0].Unavailable, "Missing receipts must not make every row look local")
			require.NoError(t, db.AutoMigrate(&satelliteLogReceipt{}))
			t.Cleanup(func() { assert.NoError(t, db.Migrator().DropTable(&satelliteLogReceipt{})) })
			missingIndex, err = model.QueryDashboardBusiness(t.Context(), partitionQuery, partitionSource)
			require.NoError(t, err)
			assert.Equal(t, "business_source_index_preparing", missingIndex.Parts[0].Unavailable)
			for range 2 {
				require.NoError(t, model.PrepareDashboardBusinessIndex(t.Context()))
			}
			index := db.NamingStrategy.IndexName(db.NamingStrategy.TableName("satellite_log_receipts"), "kind_target_node")
			if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
				index = db.NamingStrategy.IndexName(db.NamingStrategy.TableName("satellite_log_receipts"), "log_target_node")
			}
			require.NoError(t, db.Migrator().DropIndex(&satelliteLogReceipt{}, index))
			foreign := model.Log{CreatedAt: start + 20, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 999, UseTime: 3}
			require.NoError(t, db.Create(&foreign).Error)
			require.NoError(t, db.Create(&[]satelliteLogReceipt{
				{SourceNode: "us2", Kind: "log", SourceID: "original", TargetID: logs[1].Id},
				{SourceNode: "us2", Kind: "log", SourceID: "duplicate-target", TargetID: logs[1].Id},
				{SourceNode: "us2", Kind: "trace", SourceID: "same-integer-id", TargetID: logs[0].Id},
				{SourceNode: "us2", Kind: "log", SourceID: "pending", TargetID: 0},
				{SourceNode: "foreign-node", Kind: "log", SourceID: "outside-source", TargetID: foreign.Id},
				{SourceNode: "foreign-node", Kind: "log", SourceID: "also-selected", TargetID: logs[1].Id},
			}).Error)
			if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
				// A valid old partial index has the wrong leading column for the
				// correlated lookup; it must not make the replacement appear ready.
				table := db.NamingStrategy.TableName("satellite_log_receipts")
				oldIndex := db.NamingStrategy.IndexName(table, "kind_target_node")
				var quotedTable, quotedIndex strings.Builder
				db.Dialector.QuoteTo(&quotedTable, table)
				db.Dialector.QuoteTo(&quotedIndex, oldIndex)
				require.NoError(t, db.Exec("CREATE INDEX "+quotedIndex.String()+" ON "+quotedTable.String()+" (kind, target_id, source_node) WHERE kind = 'log' AND target_id > 0").Error)
				ready, err := model.DashboardBusinessIndexReady(t.Context())
				require.NoError(t, err)
				assert.False(t, ready, "the old valid index does not replace the target-first lookup index")
			}
			// Upgrade existing receipts without modifying rows or keys, then prove
			// repeated startup retains the index and PostgreSQL's former index.
			for range 2 {
				require.NoError(t, model.PrepareDashboardBusinessIndex(t.Context()))
				require.NoError(t, db.AutoMigrate(&satelliteLogReceipt{}))
				ready, err := model.DashboardBusinessIndexReady(t.Context())
				require.NoError(t, err)
				assert.True(t, ready)
				if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
					var leadingColumn string
					require.NoError(t, db.Raw("SELECT a.attname FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid AND a.attnum = i.indkey[0] WHERE i.indexrelid = to_regclass(?)", index).Scan(&leadingColumn).Error)
					assert.Equal(t, "target_id", leadingColumn, "each log must probe the leading index column")
					assert.True(t, db.Migrator().HasIndex(&satelliteLogReceipt{}, db.NamingStrategy.IndexName(db.NamingStrategy.TableName("satellite_log_receipts"), "kind_target_node")))
				}
			}
			var receiptCount int64
			require.NoError(t, db.Model(&satelliteLogReceipt{}).Count(&receiptCount).Error)
			assert.Equal(t, int64(6), receiptCount)
			if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
				t.Run("postgres-dashboard-local-jit", func(t *testing.T) {
					discarded := false
					var baseline string
					require.NoError(t, db.Connection(func(conn *gorm.DB) error {
						var previous sql.NullString
						require.NoError(t, conn.Raw("SELECT current_setting('jit', true)").Scan(&previous).Error)
						if !previous.Valid {
							return nil // PostgreSQL 9.6 exercises the unchanged scan elsewhere in this matrix.
						}
						baseline = previous.String
						require.NoError(t, conn.Exec("SET jit = on").Error)
						defer func() {
							if !discarded {
								require.NoError(t, conn.Exec("SELECT set_config('jit', ?, false)", previous.String).Error)
							}
						}()
						previousLogs := model.LOG_DB
						model.LOG_DB = conn
						defer func() { model.LOG_DB = previousLogs }()
						batch, err := model.QueryDashboardBusiness(t.Context(), partitionQuery, partitionSource)
						require.NoError(t, err)
						require.Len(t, batch.Parts, 1)
						assert.Empty(t, batch.Parts[0].Unavailable)
						var after string
						require.NoError(t, conn.Raw("SELECT current_setting('jit')").Scan(&after).Error)
						assert.Equal(t, "on", after, "successful reads must restore the pooled connection setting")
						ctx, cancel := context.WithCancel(t.Context())
						defer cancel()
						localApplied := false
						require.NoError(t, conn.Callback().Raw().After("gorm:raw").Register("dashboard:cancel_local_jit", func(tx *gorm.DB) {
							if tx.Statement.SQL.String() == "SET LOCAL jit = off" && tx.Error == nil {
								localApplied = true
								cancel()
							}
						}))
						defer func() { require.NoError(t, conn.Callback().Raw().Remove("dashboard:cancel_local_jit")) }()
						batch, err = model.QueryDashboardBusiness(ctx, partitionQuery, partitionSource)
						require.NoError(t, err)
						assert.True(t, localApplied, "cancellation follows the actual transaction-local setting")
						require.Len(t, batch.Parts, 1)
						assert.Equal(t, "business_nodes_unavailable", batch.Parts[0].Unavailable)
						err = conn.Raw("SELECT current_setting('jit')").Scan(&after).Error
						if errors.Is(err, sqldriver.ErrBadConn) || errors.Is(err, sql.ErrConnDone) {
							discarded = true
							return nil // pgx may discard the canceled connection instead of reusing it.
						}
						require.NoError(t, err)
						assert.Equal(t, "on", after, "a canceled read must not leak JIT changes")
						return nil
					}))
					if discarded {
						var pooled string
						require.NoError(t, db.Raw("SELECT current_setting('jit')").Scan(&pooled).Error)
						assert.Equal(t, baseline, pooled, "replacement connections retain their original JIT setting")
					}
				})
			}
			partitionBatch, err := model.QueryDashboardBusiness(context.Background(), partitionQuery, partitionSource)
			require.NoError(t, err)
			require.NoError(t, model.ValidateDashboardBusinessBatch(partitionBatch, partitionQuery, partitionSource))
			partitionResult, err := model.QueryDashboardDataWithBusiness(context.Background(), partitionQuery, model.MergeDashboardBusinessRows(partitionQuery, []*model.DashboardBusinessBatch{partitionBatch}, nil))
			require.NoError(t, err)
			require.Len(t, partitionResult.Series, 2)
			for _, series := range partitionResult.Series {
				require.Len(t, series.Points, 1)
				require.NotNil(t, series.Points[0].Value)
				assert.Equal(t, map[string]float64{"main": 2, "us2": 1}[series.Labels["node"]], *series.Points[0].Value)
			}
			// Node-scoped and global queries must not reuse each other's rows.
			for _, localFirst := range []bool{false, true} {
				partitionQuery.Queries = []model.DashboardTarget{{RefID: "all", Metric: "requests", Filters: alice}, {RefID: "local", Metric: "requests", Filters: model.DashboardFilters{Users: []string{"alice"}, Nodes: []string{"main"}}}}
				if localFirst {
					slices.Reverse(partitionQuery.Queries)
				}
				partitionBatch, err = model.QueryDashboardBusiness(context.Background(), partitionQuery, partitionSource)
				require.NoError(t, err)
				partitionResult, err = model.QueryDashboardDataWithBusiness(context.Background(), partitionQuery, model.MergeDashboardBusinessRows(partitionQuery, []*model.DashboardBusinessBatch{partitionBatch}, nil))
				require.NoError(t, err)
				for _, series := range partitionResult.Series {
					require.NotNil(t, series.Points[0].Value)
					assert.Equal(t, map[string]float64{"all": 3, "local": 2}[series.RefID], *series.Points[0].Value)
				}
			}
			invalidPartition := partitionSource
			invalidPartition.LogLocalNode = "unowned-node"
			assert.ErrorIs(t, invalidPartition.Validate(), model.ErrDashboardInvalid)
			partitionBatch.Source.LogLocalNode = "us2"
			assert.ErrorIs(t, model.ValidateDashboardBusinessBatch(partitionBatch, partitionQuery, partitionSource), model.ErrDashboardInvalid)
			t.Run("separate-log-database", func(t *testing.T) {
				var logDriver gorm.Dialector
				switch dialect {
				case "sqlite":
					logDriver = sqlite.Open(filepath.Join(t.TempDir(), "separate-logs.db"))
				case "mysql":
					if os.Getenv("TEST_MYSQL_LOG_DSN") == "" {
						t.Skip("TEST_MYSQL_LOG_DSN is not configured")
					}
					logDriver = mysql.Open(os.Getenv("TEST_MYSQL_LOG_DSN"))
				case "postgres":
					if os.Getenv("TEST_POSTGRES_LOG_DSN") == "" {
						t.Skip("TEST_POSTGRES_LOG_DSN is not configured")
					}
					logDriver = postgres.Open(os.Getenv("TEST_POSTGRES_LOG_DSN"))
				}
				// A separate log handle and prefixed tables must be read instead of
				// identically named records in the primary database.
				separateLogs, err := gorm.Open(logDriver, &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: "dashboard_split_log_"}})
				require.NoError(t, err)
				require.NoError(t, separateLogs.AutoMigrate(&model.Log{}, &satelliteLogReceipt{}))
				logRows := []model.Log{
					{CreatedAt: start + 10, Type: model.LogTypeConsume, Username: "split-user", PromptTokens: 10},
					{CreatedAt: start + 10, Type: model.LogTypeError, Username: "split-user"},
				}
				require.NoError(t, separateLogs.Create(&logRows).Error)
				require.NoError(t, separateLogs.Create(&satelliteLogReceipt{SourceNode: "us2", Kind: "log", SourceID: "separate", TargetID: logRows[1].Id}).Error)
				model.LOG_DB = separateLogs
				require.NoError(t, db.AutoMigrate(&model.Channel{}))
				directoryChannel := model.Channel{Id: 7010, Name: "Primary database directory", Key: "sk-directory-private"}
				require.NoError(t, db.Create(&directoryChannel).Error)
				directory, err := model.ListChannelKeyDashboardChannels(t.Context(), []int{7010})
				require.NoError(t, err)
				assert.Equal(t, []model.ChannelKeyDashboardChannel{{ID: 7010, Name: directoryChannel.Name}}, directory)
				require.NoError(t, db.AutoMigrate(&model.ChannelBalanceSample{}))
				flowMetadata := fmt.Sprintf(`{"admin_info":{"official_usage_key_identity":%q}}`, directoryChannel.KeyIdentity(directoryChannel.Key))
				require.NoError(t, separateLogs.Model(&model.Log{}).Where("id = ?", logRows[0].Id).Updates(map[string]any{"channel_id": 7010, "group": "default", "quota": 7, "other": flowMetadata}).Error)
				require.NoError(t, db.Create(&model.Log{ChannelId: 7010, CreatedAt: start + 10, Type: model.LogTypeConsume, Username: "primary-only", Group: "default", PromptTokens: 900, Other: flowMetadata}).Error)
				done, err := service.RefreshChannelKeyDashboardHour(t.Context(), 7010, start/3600*3600, true)
				require.NoError(t, err)
				require.True(t, done)
				flow, err := service.QueryChannelKeyFlow(t.Context(), model.DashboardQuery{From: start * 1000, To: (start + 60) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "flow", Metric: "requests", Filters: model.DashboardFilters{Channels: []int{7010}}}}}, common.RoleAdminUser)
				require.NoError(t, err)
				require.Len(t, flow.Data, 1)
				assert.Equal(t, "split-user", flow.Data[0].Username)
				assert.Equal(t, 10, flow.Data[0].TokenUsed)
				assert.Equal(t, 7, flow.Data[0].Quota)
				t.Cleanup(func() { assert.NoError(t, db.Where("channel_id = ?", 7010).Delete(&model.Log{}).Error) })
				t.Cleanup(func() { assert.NoError(t, db.Migrator().DropTable(&model.Channel{})) })
				require.NoError(t, model.PrepareDashboardBusinessIndex(t.Context()))
				t.Cleanup(func() {
					model.LOG_DB = db
					assert.NoError(t, separateLogs.Migrator().DropTable(&model.Log{}, &satelliteLogReceipt{}))
					sqlDB, closeErr := separateLogs.DB()
					require.NoError(t, closeErr)
					assert.NoError(t, sqlDB.Close())
				})
				partitionQuery.Queries = []model.DashboardTarget{{RefID: "split", Metric: "requests", GroupBy: "node", Filters: model.DashboardFilters{Users: []string{"split-user"}}}}
				partitionBatch, err = model.QueryDashboardBusiness(context.Background(), partitionQuery, partitionSource)
				require.NoError(t, err)
				partitionResult, err = model.QueryDashboardDataWithBusiness(context.Background(), partitionQuery, model.MergeDashboardBusinessRows(partitionQuery, []*model.DashboardBusinessBatch{partitionBatch}, nil))
				require.NoError(t, err)
				require.Len(t, partitionResult.Series, 2)
				for _, series := range partitionResult.Series {
					require.NotNil(t, series.Points[0].Value)
					assert.Equal(t, float64(1), *series.Points[0].Value)
				}
			})
			query.Queries[0].Metric = "SELECT secret FROM users"
			_, err = model.QueryDashboardData(context.Background(), query)
			assert.ErrorIs(t, err, model.ErrDashboardInvalid)
		})
	}
}

func TestDashboardQueryRouteAndStream(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.Log{}, &model.QuotaData{}, &model.Channel{}, &model.PerfMetric{}))
	engine := gin.New()
	SetApiRouter(engine)
	users := []model.User{
		{Username: "dash-data-root", AffCode: "data-root", Role: common.RoleRootUser, Status: common.UserStatusEnabled, AuthVersion: 1, Group: "default"},
		{Username: "dash-data-admin", AffCode: "data-admin", Role: common.RoleAdminUser, Status: common.UserStatusEnabled, AuthVersion: 1, Group: "default"},
		{Username: "dash-data-member", AffCode: "data-member", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, AuthVersion: 1, Group: "default"},
	}
	sessions := map[int]string{}
	for i := range users {
		require.NoError(t, model.DB.Create(&users[i]).Error)
		session, err := service.CreateLoginSession(users[i].Id, "password", "127.0.0.1", "dashboard-data-test")
		require.NoError(t, err)
		sessions[users[i].Role] = session.AccessToken
	}
	start := time.Now().Add(-time.Hour).Unix()
	require.NoError(t, model.DB.Create(&model.Log{CreatedAt: start + 5, Type: model.LogTypeConsume, Username: "dash-data-root", ModelName: "m1", PromptTokens: 10, CompletionTokens: 2, UseTime: 1}).Error)
	require.NoError(t, model.DB.Create(&model.Log{CreatedAt: start + 8, Type: model.LogTypeConsume, Username: "dash-data-root", ModelName: "m1", PromptTokens: 20, CompletionTokens: 4, UseTime: 2}).Error)
	query := model.DashboardQuery{From: start * 1000, To: (start + 30) * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "requests"}}}
	body, err := common.Marshal(query)
	require.NoError(t, err)
	for _, test := range []struct{ role, want int }{{0, http.StatusUnauthorized}, {common.RoleCommonUser, http.StatusForbidden}, {common.RoleAdminUser, http.StatusOK}} {
		request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		if test.role > 0 {
			request.Header.Set("Authorization", "Bearer "+sessions[test.role])
		}
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, request)
		assert.Equal(t, test.want, recorder.Code, recorder.Body.String())
	}
	t.Run("consumption reports retain dashboard authorization and isolate storage failure", func(t *testing.T) {
		hour := start - start%3600
		require.NoError(t, model.DB.Create(&model.QuotaData{CreatedAt: hour, Username: "route-report", ClientTool: "cli", Count: 3, TokenUsed: 30}).Error)
		query := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 3600000, Queries: []model.DashboardTarget{{RefID: "requests", Metric: "requests"}, {RefID: "report", Metric: "consumed_requests", GroupBy: "source", Instant: true}}}
		for _, test := range []struct{ role, want int }{{0, http.StatusUnauthorized}, {common.RoleCommonUser, http.StatusForbidden}, {common.RoleAdminUser, http.StatusOK}, {common.RoleRootUser, http.StatusOK}} {
			body, err := common.Marshal(query)
			require.NoError(t, err)
			request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(body))
			request.Header.Set("Content-Type", "application/json")
			if test.role > 0 {
				request.Header.Set("Authorization", "Bearer "+sessions[test.role])
			}
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			require.Equal(t, test.want, recorder.Code, recorder.Body.String())
			if test.want == http.StatusOK {
				var response struct {
					Data model.DashboardQueryResult `json:"data"`
				}
				require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
				found := false
				for _, series := range response.Data.Series {
					if series.RefID == "report" {
						found = true
						assert.Equal(t, "cli", series.Labels["source"])
						require.NotNil(t, series.Points[0].Value)
						assert.Equal(t, float64(3), *series.Points[0].Value)
					}
				}
				assert.True(t, found)
			}
		}
		require.NoError(t, model.DB.Callback().Row().Before("gorm:row").Register("dashboard_report:failure", func(tx *gorm.DB) {
			if tx.Statement.Table == "quota_data" {
				tx.AddError(errors.New("injected consumption report failure"))
			}
		}))
		t.Cleanup(func() { assert.NoError(t, model.DB.Callback().Row().Remove("dashboard_report:failure")) })
		query.Queries[1].Filters.Users = []string{"broken-report"}
		body, err := common.Marshal(query)
		require.NoError(t, err)
		request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(body))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+sessions[common.RoleAdminUser])
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var response struct {
			Data model.DashboardQueryResult `json:"data"`
		}
		require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
		assert.True(t, slices.ContainsFunc(response.Data.Series, func(series model.DashboardSeries) bool {
			return series.RefID == "requests" && len(series.Points) > 0 && series.Points[0].Value != nil
		}))
		assert.True(t, slices.ContainsFunc(response.Data.Coverage, func(coverage model.DashboardCoverage) bool {
			return coverage.RefID == "report" && coverage.Reason == "consumed_report_unavailable"
		}))
	})
	t.Run("channel permission applies before warmed cache", func(t *testing.T) {
		require.NoError(t, model.DB.AutoMigrate(&model.CasbinRule{}, &model.AuthzRole{}, &model.ChannelBalanceSample{}))
		oldMaster := common.IsMasterNode
		common.IsMasterNode = true
		t.Cleanup(func() { common.IsMasterNode = oldMaster })
		require.NoError(t, authz.Init(model.DB))
		require.NoError(t, authz.SetUserPermissions(users[1].Id, authz.PermissionsMap{authz.ResourceChannel: {authz.ActionRead: false}}))
		channel := model.Channel{Id: 7002, Name: "First channel", Type: constant.ChannelTypeDeepSeek, Key: "sk-private-dashboard-fixture-key"}
		otherChannel := model.Channel{Id: 7004, Name: "Second channel", Type: constant.ChannelTypeDeepSeek, Key: "sk-second-private-dashboard-fixture-key"}
		t.Cleanup(func() {
			assert.NoError(t, model.DB.Where("channel_id IN ?", []int{7002, 7004}).Delete(&model.Log{}).Error)
			assert.NoError(t, model.DB.Delete(&[]model.Channel{channel, otherChannel}).Error)
		})
		require.NoError(t, model.DB.Create(&[]model.Channel{channel, otherChannel}).Error)
		hour := start - start%3600
		for _, current := range []model.Channel{channel, otherChannel} {
			metadata := fmt.Sprintf(`{"input_tokens_total":100,"admin_info":{"official_usage_key_identity":%q}}`, current.KeyIdentity(current.Key))
			require.NoError(t, model.DB.Create(&model.Log{ChannelId: current.Id, CreatedAt: hour + 1, Type: model.LogTypeConsume, UserId: users[0].Id, Username: users[0].Username, Group: "default", PromptTokens: 100, CompletionTokens: 10, Other: metadata}).Error)
			done, err := service.RefreshChannelKeyDashboardHour(context.Background(), current.Id, hour)
			require.NoError(t, err)
			require.True(t, done)
		}
		combined := model.DashboardQuery{From: hour * 1000, To: (hour + 3600) * 1000, IntervalMS: 3600000, Queries: []model.DashboardTarget{{RefID: "ordinary", Metric: "requests"}, {RefID: "keys", Metric: "channel_key_tokens", GroupBy: "channel", Instant: true}}}
		payload, err := common.Marshal(combined)
		require.NoError(t, err)
		for _, role := range []int{common.RoleRootUser, common.RoleAdminUser, common.RoleRootUser} {
			request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(payload))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+sessions[role])
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
			var response struct {
				Data model.DashboardQueryResult `json:"data"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			hasOrdinary, hasKeys := false, false
			keyChannels := map[string]bool{}
			for _, series := range response.Data.Series {
				hasOrdinary = hasOrdinary || series.RefID == "ordinary"
				hasKeys = hasKeys || series.RefID == "keys"
				if series.RefID == "keys" {
					keyChannels[series.Labels["channel_id"]] = true
					require.Len(t, series.Points, 1)
					assert.Equal(t, combined.From, series.Points[0].Ts)
					require.NotNil(t, series.Points[0].Value)
					assert.Equal(t, float64(110), *series.Points[0].Value)
				}
			}
			assert.True(t, hasOrdinary)
			assert.Equal(t, role == common.RoleRootUser, hasKeys)
			assert.NotContains(t, recorder.Body.String(), channel.Key)
			assert.NotContains(t, recorder.Body.String(), otherChannel.Key)
			if role == common.RoleRootUser {
				assert.True(t, keyChannels["7002"])
				assert.True(t, keyChannels["7004"])
			}
			if role == common.RoleAdminUser {
				assert.Contains(t, recorder.Body.String(), "channel_read_required")
				assert.NotContains(t, recorder.Body.String(), channel.KeyIdentity(channel.Key))
				assert.NotContains(t, recorder.Body.String(), otherChannel.KeyIdentity(otherChannel.Key))
			}
		}
		flowURL := fmt.Sprintf("/api/data/flow?include_channel_keys=1&start_timestamp=%d&end_timestamp=%d&channels=7002&channels=7004&users=%s", hour, hour+3599, users[0].Username)
		for _, test := range []struct {
			role int
			path string
			want int
		}{
			{common.RoleRootUser, flowURL, http.StatusOK},
			{common.RoleAdminUser, flowURL, http.StatusForbidden},
			{common.RoleCommonUser, flowURL, http.StatusForbidden},
			{common.RoleCommonUser, strings.Replace(flowURL, "/flow?", "/flow/self?", 1), http.StatusForbidden},
			{common.RoleRootUser, flowURL, http.StatusOK},
		} {
			request := httptest.NewRequest(http.MethodGet, test.path, nil)
			request.Header.Set("Authorization", "Bearer "+sessions[test.role])
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			require.Equal(t, test.want, recorder.Code, recorder.Body.String())
			assert.NotContains(t, recorder.Body.String(), channel.Key)
			if test.want == http.StatusOK {
				var response service.ChannelKeyFlowResult
				require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
				require.Len(t, response.Data, 2)
				for _, row := range response.Data {
					assert.Equal(t, 1, row.Count)
					assert.Equal(t, 110, row.TokenUsed)
					assert.Nil(t, row.Finance)
				}
			} else {
				assert.NotContains(t, recorder.Body.String(), channel.KeyIdentity(channel.Key))
			}
		}
		require.NoError(t, authz.SetUserPermissions(users[1].Id, authz.PermissionsMap{authz.ResourceChannel: {authz.ActionRead: true}}))
		allowed := httptest.NewRequest(http.MethodGet, flowURL, nil)
		allowed.Header.Set("Authorization", "Bearer "+sessions[common.RoleAdminUser])
		allowedRecorder := httptest.NewRecorder()
		engine.ServeHTTP(allowedRecorder, allowed)
		require.Equal(t, http.StatusOK, allowedRecorder.Code, allowedRecorder.Body.String())
		var safeFlow service.ChannelKeyFlowResult
		require.NoError(t, common.Unmarshal(allowedRecorder.Body.Bytes(), &safeFlow))
		require.Len(t, safeFlow.Data, 2)
		for _, row := range safeFlow.Data {
			assert.Empty(t, row.NodeName)
			assert.Zero(t, row.TokenID)
			assert.Empty(t, row.TokenName)
		}
		request := httptest.NewRequest(http.MethodGet, flowURL+"&nodes=private-node", nil)
		request.Header.Set("Authorization", "Bearer "+sessions[common.RoleAdminUser])
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, request)
		assert.Equal(t, http.StatusForbidden, recorder.Code)
	})
	for _, target := range []model.DashboardTarget{{RefID: "nodes", Metric: "requests", GroupBy: "node"}, {RefID: "containers", Metric: "monitor_container_cpu_cores", GroupBy: "container"}} {
		query.Queries = []model.DashboardTarget{target}
		for _, path := range []string{"/api/dashboard/query", "/api/dashboard/stream"} {
			payload, err := common.Marshal(query)
			require.NoError(t, err)
			request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+sessions[common.RoleAdminUser])
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			assert.Equal(t, http.StatusForbidden, recorder.Code)
		}
	}
	request := httptest.NewRequest(http.MethodGet, "/api/dashboard/variables?dimension=users", nil)
	request.Header.Set("Authorization", "Bearer "+sessions[common.RoleAdminUser])
	recorder := httptest.NewRecorder()
	engine.ServeHTTP(recorder, request)
	assert.Equal(t, http.StatusOK, recorder.Code)
	assert.Contains(t, recorder.Body.String(), "dash-data-root")
	assert.NotContains(t, recorder.Body.String(), "password")
	t.Run("calendar day query bounds", func(t *testing.T) {
		now := time.Now().UTC()
		midnight := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC).UnixMilli()
		for _, zone := range []string{"Local", "GMT+08:00", "Not/A_Timezone", strings.Repeat("x", 129)} {
			payload, err := common.Marshal(map[string]any{"from": midnight, "to": now.UnixMilli(), "interval_ms": 1000, "queries": []model.DashboardTarget{{RefID: "today", Metric: "requests"}}, "calendar_day_timezone": zone})
			require.NoError(t, err)
			request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(payload))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			assert.Equal(t, http.StatusBadRequest, recorder.Code, zone)
		}
		oldFrom, oldTo, err := model.DashboardCalendarDayWindow(now.Add(-2*time.Minute), "UTC")
		require.NoError(t, err)
		for _, bounds := range []struct {
			name     string
			from, to int64
		}{
			{"shifted start", midnight + 1, now.UnixMilli()},
			{"old reconnect", oldFrom, oldTo},
			{"future day end", midnight, midnight + 24*3600*1000},
		} {
			payload, err := common.Marshal(model.DashboardQuery{
				From: bounds.from, To: bounds.to, IntervalMS: 1000, CalendarDayTimezone: "UTC",
				Queries: []model.DashboardTarget{{RefID: "today", Metric: "requests"}},
			})
			require.NoError(t, err)
			request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(payload))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, request)
			assert.Equal(t, http.StatusBadRequest, recorder.Code, bounds.name)
		}
		payload, err := common.Marshal(model.DashboardQuery{
			From: midnight, To: now.UnixMilli(), IntervalMS: 60000, CalendarDayTimezone: "UTC",
			Queries: []model.DashboardTarget{{RefID: "today", Metric: "requests"}},
		})
		require.NoError(t, err)
		request := httptest.NewRequest(http.MethodPost, "/api/dashboard/query", bytes.NewReader(payload))
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, request)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		var response struct {
			Data model.DashboardQueryResult `json:"data"`
		}
		require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
		responseFrom, _, err := model.DashboardCalendarDayWindow(time.UnixMilli(response.Data.To), "UTC")
		require.NoError(t, err)
		assert.Equal(t, responseFrom, response.Data.From)
		assert.GreaterOrEqual(t, response.Data.To, now.UnixMilli())
		server := httptest.NewServer(engine)
		defer server.Close()
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
		defer cancel()
		stream, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(payload))
		require.NoError(t, err)
		stream.Header.Set("Content-Type", "application/json")
		stream.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
		opened, err := server.Client().Do(stream)
		require.NoError(t, err)
		defer opened.Body.Close()
		require.Equal(t, http.StatusOK, opened.StatusCode)
		reader := bufio.NewReader(opened.Body)
		var first, last model.DashboardQueryResult
		event, data := readDashboardSSEFrame(t, reader)
		require.Equal(t, "snapshot", event)
		require.NoError(t, common.Unmarshal([]byte(data), &first))
		event, data = readDashboardSSEFrame(t, reader)
		require.Equal(t, "update", event)
		require.NoError(t, common.Unmarshal([]byte(data), &last))
		expected, _, err := model.DashboardCalendarDayWindow(time.UnixMilli(last.To), "UTC")
		require.NoError(t, err)
		assert.Equal(t, expected, last.From)
		assert.Greater(t, last.To, first.To)
	})
	t.Run("explicit fixed and rolling stream bounds", func(t *testing.T) {
		server := httptest.NewServer(engine)
		defer server.Close()
		fixed, rolling := false, true
		for _, test := range []struct {
			name        string
			rolling     *bool
			wantRolling bool
			encoding    string
		}{
			{"fixed near now", &fixed, false, "identity"},
			{"explicit rolling", &rolling, true, "gzip;q=0"},
			{"legacy stream", nil, true, "br"},
		} {
			t.Run(test.name, func(t *testing.T) {
				end := time.Now().Add(-20 * time.Second).UnixMilli()
				query := model.DashboardQuery{From: end - 900000, To: end, IntervalMS: 60000, Rolling: test.rolling, Queries: []model.DashboardTarget{{RefID: "bounds", Metric: "requests"}}}
				payload, err := common.Marshal(query)
				require.NoError(t, err)
				ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
				defer cancel()
				request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(payload))
				require.NoError(t, err)
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
				request.Header.Set("Accept-Encoding", test.encoding)
				response, err := server.Client().Do(request)
				require.NoError(t, err)
				defer response.Body.Close()
				require.Equal(t, http.StatusOK, response.StatusCode)
				assert.Empty(t, response.Header.Get("Content-Encoding"))
				reader := bufio.NewReader(response.Body)
				var first, next model.DashboardQueryResult
				event, data := readDashboardSSEFrame(t, reader)
				require.Equal(t, "snapshot", event)
				require.NoError(t, common.Unmarshal([]byte(data), &first))
				assert.Equal(t, query.From, first.From)
				assert.Equal(t, query.To, first.To)
				event, data = readDashboardSSEFrame(t, reader)
				require.Equal(t, "update", event)
				require.NoError(t, common.Unmarshal([]byte(data), &next))
				if test.wantRolling {
					assert.Greater(t, next.To, first.To)
					assert.Equal(t, first.To-first.From, next.To-next.From)
				} else {
					assert.Equal(t, first.From, next.From)
					assert.Equal(t, first.To, next.To)
				}
			})
		}
	})
	t.Run("point delta capability removes an interior point", func(t *testing.T) {
		const modelName = "dashboard-point-deltas"
		for _, offset := range []int64{3, 6, 9} {
			require.NoError(t, model.DB.Create(&model.Log{CreatedAt: start + offset, Type: model.LogTypeConsume, Username: users[0].Username, ModelName: modelName, PromptTokens: 1, CompletionTokens: 1}).Error)
		}
		t.Cleanup(func() { assert.NoError(t, model.DB.Where("model_name = ?", modelName).Delete(&model.Log{}).Error) })
		query := model.DashboardQuery{From: start * 1000, To: (start + 30) * 1000, IntervalMS: 1000, PointDeltas: true, Queries: []model.DashboardTarget{{RefID: "point_deltas", Metric: "requests", Filters: model.DashboardFilters{Models: []string{modelName}}}}}
		require.NoError(t, model.ValidateDashboardQuery(&query))
		body, err := common.Marshal(query)
		require.NoError(t, err)
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			writer.Header().Set("Vary", "Origin")
			writer.Header().Set("Content-Length", "1")
			engine.ServeHTTP(writer, request)
		}))
		defer server.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
		defer cancel()
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(body))
		require.NoError(t, err)
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
		request.Header.Set("Accept-Encoding", "gzip")
		response, err := server.Client().Do(request)
		require.NoError(t, err)
		defer response.Body.Close()
		require.Equal(t, http.StatusOK, response.StatusCode)
		assert.Equal(t, "gzip", response.Header.Get("Content-Encoding"))
		assert.Empty(t, response.Header.Get("Content-Length"))
		assert.Equal(t, "no-store, no-transform", response.Header.Get("Cache-Control"))
		assert.Equal(t, "no", response.Header.Get("X-Accel-Buffering"))
		assert.Contains(t, response.Header.Values("Vary"), "Origin")
		assert.Contains(t, response.Header.Values("Vary"), "Accept-Encoding")
		decoded, err := gzip.NewReader(response.Body)
		require.NoError(t, err)
		defer decoded.Close()
		reader := bufio.NewReader(decoded)
		event, payload := readDashboardSSEFrame(t, reader)
		require.Equal(t, "snapshot", event)
		var first model.DashboardQueryResult
		require.NoError(t, common.Unmarshal([]byte(payload), &first))
		require.Len(t, first.Series, 1)
		require.Len(t, first.Series[0].Points, 3)
		require.NoError(t, model.DB.Where("model_name = ? AND created_at = ?", modelName, start+6).Delete(&model.Log{}).Error)
		event, payload = readDashboardSSEFrame(t, reader)
		require.Equal(t, "update", event)
		var update struct {
			model.DashboardQueryResult
			RemovedSeries []any `json:"removed_series"`
			RemovedPoints []struct {
				RefID      string            `json:"refId"`
				Metric     string            `json:"metric"`
				Labels     map[string]string `json:"labels"`
				Timestamps []int64           `json:"timestamps"`
			} `json:"removed_points"`
		}
		require.NoError(t, common.Unmarshal([]byte(payload), &update))
		assert.Empty(t, update.Series)
		assert.Empty(t, update.RemovedSeries)
		require.Len(t, update.RemovedPoints, 1)
		assert.Equal(t, first.Series[0].RefID, update.RemovedPoints[0].RefID)
		assert.Equal(t, first.Series[0].Metric, update.RemovedPoints[0].Metric)
		assert.Equal(t, first.Series[0].Labels, update.RemovedPoints[0].Labels)
		assert.Equal(t, []int64{(start + 6) * 1000}, update.RemovedPoints[0].Timestamps)
		cancel()
	})
	// Exercise the actual shared stream, changed-point upserts and revocation.
	// The test waits for protocol events; it does not sleep or assert wall time.
	server := httptest.NewServer(engine)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	streamRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(body))
	require.NoError(t, err)
	streamRequest.Header.Set("Content-Type", "application/json")
	streamRequest.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
	streamRequest.Header.Set("Accept-Encoding", "gzip")
	response, err := server.Client().Do(streamRequest)
	require.NoError(t, err)
	defer response.Body.Close()
	assert.Equal(t, "text/event-stream", response.Header.Get("Content-Type"))
	assert.Equal(t, "gzip", response.Header.Get("Content-Encoding"))
	decoded, err := gzip.NewReader(response.Body)
	require.NoError(t, err)
	defer decoded.Close()
	reader := bufio.NewReader(decoded)
	event, payload := readDashboardSSEFrame(t, reader)
	assert.Equal(t, "snapshot", event)
	var snapshot model.DashboardQueryResult
	require.NoError(t, common.Unmarshal([]byte(payload), &snapshot))
	require.Len(t, snapshot.Series, 1)
	require.Len(t, snapshot.Series[0].Points, 2)
	require.NoError(t, model.DB.Create(&model.Log{CreatedAt: start + 5, Type: model.LogTypeConsume, Username: "dash-data-root", ModelName: "m1", PromptTokens: 1, CompletionTokens: 1, UseTime: 1}).Error)
	event, payload = readDashboardSSEFrame(t, reader)
	assert.Equal(t, "update", event)
	var delta model.DashboardQueryResult
	require.NoError(t, common.Unmarshal([]byte(payload), &delta))
	require.Len(t, delta.Series, 1)
	require.Len(t, delta.Series[0].Points, 1)
	require.NotNil(t, delta.Series[0].Points[0].Value)
	assert.Equal(t, float64(2), *delta.Series[0].Points[0].Value)
	require.NoError(t, model.DB.Where("created_at = ?", start+8).Delete(&model.Log{}).Error)
	event, payload = readDashboardSSEFrame(t, reader)
	assert.Equal(t, "update", event)
	var replaced struct {
		model.DashboardQueryResult
		Removed []struct {
			RefID  string            `json:"refId"`
			Metric string            `json:"metric"`
			Labels map[string]string `json:"labels"`
		} `json:"removed_series"`
	}
	require.NoError(t, common.Unmarshal([]byte(payload), &replaced))
	require.Len(t, replaced.Removed, 1)
	assert.Equal(t, "A", replaced.Removed[0].RefID)
	assert.Equal(t, "requests", replaced.Removed[0].Metric)
	require.Len(t, replaced.Series, 1)
	require.Len(t, replaced.Series[0].Points, 1)
	assert.Equal(t, (start+5)*1000, replaced.Series[0].Points[0].Ts)
	// A rolling ingress switch retires dashboard subscriptions without stopping
	// model requests. The same gateway must accept subscriptions after rollback.
	controller.DrainLiveLogStreams()
	_, err = reader.ReadString('\n')
	require.ErrorIs(t, err, io.EOF)
	require.NoError(t, response.Body.Close())
	streamRequest, err = http.NewRequestWithContext(ctx, http.MethodPost, server.URL+"/api/dashboard/stream", bytes.NewReader(body))
	require.NoError(t, err)
	streamRequest.Header.Set("Content-Type", "application/json")
	streamRequest.Header.Set("Authorization", "Bearer "+sessions[common.RoleRootUser])
	streamRequest.Header.Set("Accept-Encoding", "gzip")
	response, err = server.Client().Do(streamRequest)
	require.NoError(t, err)
	defer response.Body.Close()
	require.Equal(t, http.StatusOK, response.StatusCode)
	assert.Equal(t, "gzip", response.Header.Get("Content-Encoding"))
	decoded, err = gzip.NewReader(response.Body)
	require.NoError(t, err)
	defer decoded.Close()
	reader = bufio.NewReader(decoded)
	event, _ = readDashboardSSEFrame(t, reader)
	assert.Equal(t, "snapshot", event)
	_, err = model.RevokeAllUserSessions(users[0].Id, "dashboard-stream-test")
	require.NoError(t, err)
	_, err = reader.ReadString('\n')
	assert.ErrorIs(t, err, io.EOF)
	cancel()
}

func readDashboardSSEFrame(t *testing.T, reader *bufio.Reader) (string, string) {
	t.Helper()
	event, payload := "", ""
	for {
		line, err := reader.ReadString('\n')
		require.NoError(t, err)
		if line == "\n" {
			return event, payload
		}
		if strings.HasPrefix(line, "event: ") {
			event = strings.TrimSpace(strings.TrimPrefix(line, "event: "))
		}
		if strings.HasPrefix(line, "data: ") {
			payload = strings.TrimSpace(strings.TrimPrefix(line, "data: "))
		}
	}
}

func TestDashboardObservationLifecycleAndTransport(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.Log{}, &model.QuotaData{}))
	t.Setenv("DASHBOARD_OBSERVATIONS_ENABLED", "true")
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"isolated-store","nodes":["isolated-node"]}`)
	oldNode := common.NodeName
	common.NodeName = "isolated-node"
	t.Cleanup(func() { common.NodeName = oldNode })
	observer := perfmetrics.NewDashboardObserver("isolated-node")
	stamp := time.Now().Add(-time.Minute).Truncate(time.Second)
	first := observer.Begin("alice", "m1", "g1", 1)
	second := observer.Begin("alice", "m1", "g1", 1)
	require.NoError(t, observer.Collect(context.Background(), stamp))
	observer.Record("alice", perfmetrics.Sample{Model: "m1", Group: "g1", ChannelID: 1, Success: true, LatencyMs: 250, HasTtft: true, TtftMs: 50, OutputTokens: 20, GenerationMs: 200}, stamp)
	first()
	first()
	require.NoError(t, observer.Collect(context.Background(), stamp.Add(time.Second)))
	second()
	require.NoError(t, observer.Collect(context.Background(), stamp.Add(2*time.Second)))
	require.NoError(t, observer.Collect(context.Background(), stamp.Add(4*time.Second)))
	query := model.DashboardQuery{From: stamp.UnixMilli(), To: stamp.Add(3 * time.Second).UnixMilli(), IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "peak", Metric: "peak_concurrency", Filters: model.DashboardFilters{Users: []string{"alice"}}}}}
	result, err := model.QueryDashboardData(context.Background(), query)
	require.NoError(t, err)
	for _, series := range result.Series {
		require.GreaterOrEqual(t, len(series.Points), 3)
		require.NotNil(t, series.Points[0].Value)
		assert.Equal(t, float64(2), *series.Points[0].Value)
		assert.Equal(t, float64(0), *series.Points[2].Value)
	}
	// The preceding unobserved interval must not become a fabricated idle zero.
	missing := query
	missing.From, missing.To = stamp.Add(-2*time.Second).UnixMilli(), stamp.Add(-time.Second).UnixMilli()
	unobserved, err := model.QueryDashboardData(context.Background(), missing)
	require.NoError(t, err)
	require.Len(t, unobserved.Series, 1)
	require.Len(t, unobserved.Series[0].Points, 1)
	assert.Nil(t, unobserved.Series[0].Points[0].Value)
	assert.Equal(t, "unavailable", unobserved.Coverage[0].Status)
	assert.Zero(t, unobserved.Coverage[0].ObservedFrom)
	assert.Zero(t, unobserved.Coverage[0].ObservedUntil)
	// A queue-capacity boundary is deliberate: the extra event must never block
	// the caller, and the lost measurement must remain visible to filtered views.
	for range 4097 {
		observer.Record("alice", perfmetrics.Sample{Model: "m1", Group: "g1", LatencyMs: 1, Success: true}, stamp.Add(5*time.Second))
	}
	require.NoError(t, observer.Collect(context.Background(), stamp.Add(5*time.Second)))
	require.NoError(t, observer.Collect(context.Background(), stamp.Add(7*time.Second)))
	query.To = stamp.Add(8 * time.Second).UnixMilli()
	query.Queries = query.Queries[:1]
	result, err = model.QueryDashboardData(context.Background(), query)
	require.NoError(t, err)
	assert.Equal(t, "observation_queue_dropped", result.Coverage[0].Reason)

	secret, err := common.GenerateRandomCharsKey(40)
	require.NoError(t, err)
	t.Setenv("METRICS_TOKEN", secret)
	engine := gin.New()
	SetApiRouter(engine)
	for _, test := range []struct {
		remote, authorization string
		want                  int
	}{
		{"127.0.0.1:40000", "", http.StatusUnauthorized},
		{"127.0.0.1:40000", "Bearer wrong", http.StatusUnauthorized},
		{"203.0.113.1:40000", "Bearer " + secret, http.StatusForbidden},
		{"127.0.0.1:40000", "Bearer " + secret, http.StatusOK},
	} {
		request := httptest.NewRequest(http.MethodGet, perfmetrics.DashboardObservationPath, nil)
		request.RemoteAddr = test.remote
		request.Header.Set("Authorization", test.authorization)
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		assert.Equal(t, test.want, response.Code)
		assert.NotContains(t, response.Body.String(), secret)
		payload, err := common.Marshal(model.DashboardQuery{From: stamp.UnixMilli(), To: stamp.Add(time.Minute).UnixMilli(), IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "requests", Metric: "requests"}}})
		require.NoError(t, err)
		request = httptest.NewRequest(http.MethodPost, perfmetrics.DashboardBusinessPath, bytes.NewReader(payload))
		request.RemoteAddr = test.remote
		request.Header.Set("Authorization", test.authorization)
		request.Header.Set("Content-Type", "application/json")
		response = httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		assert.Equal(t, test.want, response.Code)
		assert.NotContains(t, response.Body.String(), secret)
	}
	server := httptest.NewServer(engine)
	defer server.Close()
	peer := perfmetrics.DashboardObservationPeer{Node: "isolated-node", URL: server.URL, Token: secret}
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.NoError(t, err)
	state, err := model.GetDashboardObservationCheckpoint(context.Background(), peer.Node)
	require.NoError(t, err)
	assert.Greater(t, state.Cursor, int64(0))
	var before, after int64
	require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Count(&before).Error)
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.NoError(t, err)
	require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Count(&after).Error)
	assert.Equal(t, before, after)
	peer.Token = "incorrect-but-long-enough-test-secret"
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.Error(t, err)
	peer.URL = "http://203.0.113.10"
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.Error(t, err)

	t.Run("private TLS address preserves certificate and virtual host verification", func(t *testing.T) {
		businessSource := model.DashboardBusinessSource{ID: "tls-business-store", Nodes: []string{"tls-business"}}
		businessQuery := model.DashboardQuery{From: stamp.UnixMilli(), To: stamp.Add(time.Minute).UnixMilli(), IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "requests", Metric: "requests", Filters: model.DashboardFilters{Nodes: businessSource.Nodes}}}}
		businessBatch, err := model.QueryDashboardBusiness(context.Background(), businessQuery, businessSource)
		require.NoError(t, err)
		businessBody, err := common.Marshal(businessBatch)
		require.NoError(t, err)
		var serverName string
		tlsServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Host != serverName || r.TLS == nil || r.TLS.ServerName != serverName || r.Header.Get("Authorization") != "Bearer "+secret {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			if r.URL.Path == perfmetrics.DashboardBusinessPath {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write(businessBody)
				return
			}
			engine.ServeHTTP(w, r)
		}))
		defer tlsServer.Close()
		require.NotEmpty(t, tlsServer.Certificate().DNSNames)
		serverName = tlsServer.Certificate().DNSNames[0]
		oldTransport := http.DefaultTransport
		base, ok := oldTransport.(*http.Transport)
		require.True(t, ok)
		trusted := base.Clone()
		roots := x509.NewCertPool()
		roots.AddCert(tlsServer.Certificate())
		trusted.TLSClientConfig = &tls.Config{RootCAs: roots}
		http.DefaultTransport = trusted
		defer func() { http.DefaultTransport = oldTransport; trusted.CloseIdleConnections() }()
		tlsPeer := perfmetrics.DashboardObservationPeer{Node: "isolated-node", URL: tlsServer.URL, Token: secret, TLSServerName: serverName}
		_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), tlsPeer)
		require.NoError(t, err)
		assert.Empty(t, trusted.TLSClientConfig.ServerName, "peer configuration must not mutate the shared transport")
		assert.False(t, trusted.TLSClientConfig.InsecureSkipVerify)
		businessPeer := tlsPeer
		businessPeer.Node, businessPeer.Business = "tls-business", &businessSource
		encoded, err := common.Marshal([]perfmetrics.DashboardObservationPeer{businessPeer})
		require.NoError(t, err)
		t.Setenv("DASHBOARD_METRIC_NODES", string(encoded))
		businessResult, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
		require.NoError(t, err)
		require.NotEmpty(t, businessResult.Coverage)
		for _, coverage := range businessResult.Coverage {
			assert.NotEqual(t, "business_nodes_unavailable", coverage.Reason)
		}
		for _, invalid := range []string{"wrong.example", "https://example.com", "*.example.com", "example.com:443", "example.com/path", "example.com.", "127.0.0.1", "-example.com", strings.Repeat("a", 64) + ".com"} {
			tlsPeer.TLSServerName = invalid
			_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), tlsPeer)
			require.Error(t, err, invalid)
		}
		tlsPeer.TLSServerName = serverName
		tlsPeer.URL = server.URL
		_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), tlsPeer)
		require.Error(t, err, "TLS name cannot be used on plaintext transport")
		tlsPeer.URL = tlsServer.URL
		http.DefaultTransport = oldTransport
		_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), tlsPeer)
		require.Error(t, err, "overridden server name must not trust an unknown certificate authority")
	})
}

func TestDashboardObservationIndependentNodes(t *testing.T) {
	t.Setenv("DASHBOARD_OBSERVATIONS_ENABLED", "true")
	if stateDir := os.Getenv("DASHBOARD_OBSERVATION_CHILD_STATE"); stateDir != "" {
		var fixture struct {
			Marker, Token string
			Ts            int64
		}
		encoded, err := os.ReadFile(filepath.Join(stateDir, "fixture.json"))
		require.NoError(t, err)
		require.NoError(t, common.Unmarshal(encoded, &fixture))
		require.Equal(t, "isolated-observation-peer", fixture.Marker)
		require.True(t, filepath.IsAbs(stateDir))
		t.Setenv("METRICS_TOKEN", fixture.Token)
		common.NodeName = "isolated-us2"
		t.Setenv("SATELLITE_ROLE", "satellite")
		common.QuotaPerUnit = 500000
		t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"us2-store","nodes":["isolated-us2"]}`)
		common.SetDatabaseTypes(common.DatabaseTypeSQLite, common.DatabaseTypeSQLite)
		db, err := gorm.Open(sqlite.Open(filepath.Join(stateDir, "peer.db")), &gorm.Config{})
		require.NoError(t, err)
		model.DB, model.LOG_DB = db, db
		require.NoError(t, db.AutoMigrate(&model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}, &model.Log{}, &model.QuotaData{}))
		var runs int64
		require.NoError(t, db.Model(&model.DashboardObservation{}).Where("username = ?", "alice").Count(&runs).Error)
		if runs == 0 {
			require.NoError(t, db.Create(&[]model.Log{
				{CreatedAt: fixture.Ts + 10, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 200, CompletionTokens: 30, Quota: 750000, UseTime: 1},
				{CreatedAt: fixture.Ts + 20, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 300, CompletionTokens: 40, Quota: 750000, UseTime: 2},
				{CreatedAt: fixture.Ts + 30, Type: model.LogTypeError, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, UseTime: 0},
			}).Error)
			require.NoError(t, db.Create(&model.QuotaData{CreatedAt: fixture.Ts, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, NodeName: common.NodeName, Count: 2, TokenUsed: 570, Quota: 1500000, CacheReadTokens: 384, CacheCreationTokens: 16}).Error)
			for i := range 5 {
				require.NoError(t, db.Create(&model.Log{CreatedAt: fixture.Ts + 40 + int64(i), Type: model.LogTypeConsume, Username: "mirror-user", ModelName: "m3", Group: "g3", ChannelId: 3, PromptTokens: 10, CompletionTokens: 2, Quota: 50000, UseTime: i + 1}).Error)
			}
		}
		histogram, err := common.Marshal([][2]int64{{200, 1}})
		require.NoError(t, err)
		rows := []model.DashboardObservation{
			{NodeName: common.NodeName, Instance: "fixture-us2", Ts: fixture.Ts + runs, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, Requests: 1, LatencySumMS: 200, TtftCount: 1, TtftSumMS: 80, OutputTokens: 30, GenerationMS: 120, Active: 3, Histogram: histogram},
			{NodeName: common.NodeName, Instance: "fixture-us2", Ts: fixture.Ts + runs},
		}
		for i := range rows {
			rows[i].OriginKey = model.DashboardObservationKey(rows[i])
		}
		require.NoError(t, model.SaveDashboardObservations(context.Background(), common.NodeName, rows))
		gin.SetMode(gin.TestMode)
		engine := gin.New()
		SetApiRouter(engine)
		console := httptest.NewRecorder()
		engine.ServeHTTP(console, httptest.NewRequest(http.MethodGet, "/api/dashboard", nil))
		require.Equal(t, http.StatusNotFound, console.Code, "satellite metrics must not enable the management console")
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		defer listener.Close()
		ready := os.NewFile(3, "dashboard-peer-ready")
		require.NotNil(t, ready)
		_, err = fmt.Fprintln(ready, "http://"+listener.Addr().String())
		require.NoError(t, err)
		require.NoError(t, ready.Close())
		server := &http.Server{Handler: engine, ReadHeaderTimeout: 5 * time.Second}
		require.ErrorIs(t, server.Serve(listener), http.ErrServerClosed)
		return
	}

	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.Log{}, &model.QuotaData{}))
	oldNode := common.NodeName
	common.NodeName = "isolated-main"
	t.Cleanup(func() { common.NodeName = oldNode })
	oldUnit, oldRate := common.QuotaPerUnit, operation_setting.USDExchangeRate
	common.QuotaPerUnit, operation_setting.USDExchangeRate = 500000, 7.3
	t.Cleanup(func() { common.QuotaPerUnit, operation_setting.USDExchangeRate = oldUnit, oldRate })
	stamp := time.Now().Add(-2 * time.Hour).Truncate(time.Hour).Unix()
	require.NoError(t, model.DB.Create(&model.Log{CreatedAt: stamp + 5, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 100, CompletionTokens: 20, Quota: 500000, UseTime: 1}).Error)
	require.NoError(t, model.DB.Create(&model.QuotaData{CreatedAt: stamp, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, NodeName: common.NodeName, Count: 1, TokenUsed: 120, Quota: 500000, CacheReadTokens: 64, CacheCreationTokens: 8}).Error)
	histogram, err := common.Marshal([][2]int64{{100, 1}})
	require.NoError(t, err)
	rows := []model.DashboardObservation{
		{NodeName: common.NodeName, Instance: "fixture-main", Ts: stamp, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, Requests: 1, LatencySumMS: 100, TtftCount: 1, TtftSumMS: 20, OutputTokens: 10, GenerationMS: 80, Active: 2, Histogram: histogram},
		{NodeName: common.NodeName, Instance: "fixture-main", Ts: stamp},
	}
	for i := range rows {
		rows[i].OriginKey = model.DashboardObservationKey(rows[i])
	}
	require.NoError(t, model.SaveDashboardObservations(context.Background(), common.NodeName, rows))
	stateDir := t.TempDir()
	require.NoError(t, os.Chmod(stateDir, 0700))
	secret, err := common.GenerateRandomCharsKey(40)
	require.NoError(t, err)
	encoded, err := common.Marshal(struct {
		Marker, Token string
		Ts            int64
	}{"isolated-observation-peer", secret, stamp})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(stateDir, "fixture.json"), encoded, 0600))
	endpoint, stopPeer := startDashboardObservationPeerFixture(t, stateDir)
	peer := perfmetrics.DashboardObservationPeer{Node: "isolated-us2", URL: endpoint, Token: secret, Business: &model.DashboardBusinessSource{ID: "us2-store", Nodes: []string{"isolated-us2"}}}
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"main-store","nodes":["isolated-main"]}`)
	peerConfig, err := common.Marshal([]perfmetrics.DashboardObservationPeer{peer})
	require.NoError(t, err)
	t.Setenv("DASHBOARD_METRIC_NODES", string(peerConfig))
	businessQuery := model.DashboardQuery{From: stamp * 1000, To: (stamp + 3600) * 1000, IntervalMS: 60000}
	for _, metric := range []string{"requests", "errors", "tokens", "input_tokens", "output_tokens", "quota", "qps", "rpm", "tpm", "success_rate", "cache_read_tokens", "cache_creation_tokens"} {
		businessQuery.Queries = append(businessQuery.Queries, model.DashboardTarget{RefID: metric, Metric: metric, Instant: metric == "quota", Filters: model.DashboardFilters{Users: []string{"alice"}, Models: []string{"m1"}, Groups: []string{"g1"}, Channels: []int{1}}})
	}
	publishDashboardTestLedger(t, stamp, stamp+3600, 500000)
	business, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for _, series := range business.Series {
		require.Len(t, series.Points, 1, series.Metric)
		require.NotNil(t, series.Points[0].Value, series.Metric)
		assert.InDelta(t, map[string]float64{"requests": 4, "errors": 1, "tokens": 690, "input_tokens": 600, "output_tokens": 90, "quota": 7.3, "qps": 4.0 / 60, "rpm": 4, "tpm": 690, "success_rate": 75, "cache_read_tokens": 448, "cache_creation_tokens": 24}[series.Metric], *series.Points[0].Value, 0.000001, series.Metric)
	}
	for _, coverage := range business.Coverage {
		if coverage.Metric == "quota" {
			assert.Equal(t, "ledger_snapshot", coverage.Reason)
			assert.Equal(t, "logs", coverage.Source)
		} else if strings.HasPrefix(coverage.Metric, "cache_") {
			assert.Equal(t, int64(3600000), coverage.EffectiveIntervalMS)
		} else {
			assert.Equal(t, int64(60000), coverage.EffectiveIntervalMS)
		}
	}
	// Money comes only from committed local logs; other metrics still federate.
	businessQuery.Queries = slices.DeleteFunc(businessQuery.Queries, func(target model.DashboardTarget) bool { return target.Metric == "quota" })
	business.Series = slices.DeleteFunc(business.Series, func(series model.DashboardSeries) bool { return series.Metric == "quota" })
	// Home contains a partial mirror, while US remains authoritative. Late
	// deliveries, duplicate target receipts and unrelated kinds cannot inflate it.
	require.NoError(t, model.LOG_DB.AutoMigrate(&satelliteLogReceipt{}))
	require.NoError(t, model.PrepareDashboardBusinessIndex(t.Context()))
	require.NoError(t, model.LOG_DB.Create(&model.Log{CreatedAt: stamp + 40, Type: model.LogTypeConsume, Username: "mirror-user", ModelName: "m3", Group: "g3", ChannelId: 3, PromptTokens: 100, CompletionTokens: 20, Quota: 500000, UseTime: 10}).Error)
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"main-store","nodes":["isolated-main"],"log_local_node":"isolated-main"}`)
	mirrorQuery := businessQuery
	// This historical slice has no fine-grained observations; duration buckets
	// must use the same authoritative ownership as money and request counts.
	mirrorQuery.From, mirrorQuery.To = (stamp+30)*1000, (stamp+60)*1000
	mirrorQuery.Queries = []model.DashboardTarget{
		{RefID: "requests", Metric: "requests", Filters: model.DashboardFilters{Users: []string{"mirror-user"}}},
		{RefID: "tokens", Metric: "tokens", Filters: model.DashboardFilters{Users: []string{"mirror-user"}}},
		{RefID: "quota", Metric: "quota", Instant: true, Filters: model.DashboardFilters{Users: []string{"mirror-user"}}},
		{RefID: "latency", Metric: "avg_latency_ms", Filters: model.DashboardFilters{Users: []string{"mirror-user"}}},
		{RefID: "p95", Metric: "p95_latency_ms", Filters: model.DashboardFilters{Users: []string{"mirror-user"}}},
	}
	for mirroredCount := range 6 {
		if mirroredCount > 0 {
			i := mirroredCount - 1
			row := model.Log{CreatedAt: stamp + 40 + int64(i), Type: model.LogTypeConsume, Username: "mirror-user", ModelName: "m3", Group: "g3", ChannelId: 3, PromptTokens: 10, CompletionTokens: 2, Quota: 50000, UseTime: i + 1}
			require.NoError(t, model.LOG_DB.Transaction(func(tx *gorm.DB) error {
				if err := tx.Create(&row).Error; err != nil {
					return err
				}
				return tx.Create(&satelliteLogReceipt{SourceNode: "isolated-us2", Kind: "log", SourceID: fmt.Sprintf("mirror-%d", i), TargetID: row.Id}).Error
			}))
			if mirroredCount == 3 || mirroredCount == 5 {
				require.NoError(t, model.LOG_DB.Create(&satelliteLogReceipt{SourceNode: "isolated-us2", Kind: "log", SourceID: fmt.Sprintf("duplicate-target-%d", i), TargetID: row.Id}).Error)
			}
		}
		if mirroredCount == 0 || mirroredCount == 3 || mirroredCount == 5 {
			publishDashboardTestLedger(t, stamp+30, stamp+60, 500000+int64(mirroredCount)*50000)
			mirrored, err := perfmetrics.QueryDashboardFederatedData(context.Background(), mirrorQuery)
			require.NoError(t, err)
			for _, series := range mirrored.Series {
				require.Len(t, series.Points, 1)
				require.NotNil(t, series.Points[0].Value)
				assert.InDelta(t, map[string]float64{"requests": 6, "tokens": 180, "quota": 7.3 + float64(mirroredCount)*0.73, "avg_latency_ms": 25000.0 / 6, "p95_latency_ms": 10000}[series.Metric], *series.Points[0].Value, 0.000001)
			}
			for _, coverage := range mirrored.Coverage {
				if coverage.Metric == "avg_latency_ms" || coverage.Metric == "p95_latency_ms" {
					assert.Equal(t, "logged_duration_rounded_to_seconds", coverage.Reason)
				}
			}
		}
	}
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"main-store","nodes":["isolated-main"]}`)
	nodeQuery := businessQuery
	nodeQuery.Queries = []model.DashboardTarget{{RefID: "byNode", Metric: "requests", GroupBy: "node", Filters: model.DashboardFilters{Users: []string{"alice"}}}}
	byNode, err := perfmetrics.QueryDashboardFederatedData(context.Background(), nodeQuery)
	require.NoError(t, err)
	require.Len(t, byNode.Series, 2)
	for _, series := range byNode.Series {
		require.NotNil(t, series.Points[0].Value)
		assert.Equal(t, map[string]float64{"isolated-main": 1, "isolated-us2": 3}[series.Labels["node"]], *series.Points[0].Value)
	}
	common.QuotaPerUnit = 1000000
	incompatible, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for i, series := range incompatible.Series {
		assert.Nil(t, series.Points[0].Value)
		assert.Equal(t, "business_currency_units_mismatch", incompatible.Coverage[i].Reason)
	}
	common.QuotaPerUnit = 500000
	t.Setenv("DASHBOARD_METRIC_NODES", strings.Replace(string(peerConfig), "us2-store", "wrong-store", 1))
	wrongSource, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for _, series := range wrongSource.Series {
		assert.Nil(t, series.Points[0].Value)
	}
	t.Setenv("DASHBOARD_METRIC_NODES", string(peerConfig))
	peerWithoutBusiness := peer
	peerWithoutBusiness.Business = nil
	missingOwnership, err := common.Marshal([]perfmetrics.DashboardObservationPeer{peerWithoutBusiness})
	require.NoError(t, err)
	t.Setenv("DASHBOARD_METRIC_NODES", string(missingOwnership))
	unknownOwnership, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for i, series := range unknownOwnership.Series {
		assert.Nil(t, series.Points[0].Value)
		assert.Equal(t, "business_sources_invalid", unknownOwnership.Coverage[i].Reason)
	}
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", "")
	unknownOwnership, err = perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for _, series := range unknownOwnership.Series {
		assert.Nil(t, series.Points[0].Value)
	}
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"main-store","nodes":["isolated-main"]}`)
	t.Setenv("DASHBOARD_METRIC_NODES", string(peerConfig))
	more, err := perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.NoError(t, err)
	assert.False(t, more)
	checkpoint, err := model.GetDashboardObservationCheckpoint(context.Background(), peer.Node)
	require.NoError(t, err)
	assert.Positive(t, checkpoint.Cursor)
	var imported int64
	require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Where("node_name = ?", peer.Node).Count(&imported).Error)
	assert.Equal(t, int64(2), imported)
	queries := []model.DashboardTarget{}
	for _, metric := range []string{"avg_latency_ms", "p95_latency_ms", "avg_ttft_ms", "avg_tps", "peak_concurrency"} {
		queries = append(queries, model.DashboardTarget{RefID: metric, Metric: metric, Filters: model.DashboardFilters{Users: []string{"alice"}}})
	}
	result, err := model.QueryDashboardData(context.Background(), model.DashboardQuery{From: stamp * 1000, To: (stamp + 1) * 1000, IntervalMS: 1000, Queries: queries})
	require.NoError(t, err)
	for _, series := range result.Series {
		require.Len(t, series.Points, 1)
		require.NotNil(t, series.Points[0].Value)
		assert.InDelta(t, map[string]float64{"avg_latency_ms": 150, "p95_latency_ms": 200, "avg_ttft_ms": 50, "avg_tps": 200, "peak_concurrency": 5}[series.Metric], *series.Points[0].Value, 0.00001)
	}
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.NoError(t, err)
	stopPeer()
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"main-store","nodes":["isolated-main"],"log_local_node":"isolated-main"}`)
	mirrorOffline, err := perfmetrics.QueryDashboardFederatedData(context.Background(), mirrorQuery)
	require.NoError(t, err)
	for i, series := range mirrorOffline.Series {
		if series.Metric == "quota" {
			require.NotNil(t, series.Points[0].Value)
			assert.InDelta(t, 10.95, *series.Points[0].Value, 1e-10, "committed ledger remains available with the peer offline")
			assert.Equal(t, "ledger_snapshot", mirrorOffline.Coverage[i].Reason)
			continue
		}
		assert.Nil(t, series.Points[0].Value)
		assert.Equal(t, "business_nodes_unavailable", mirrorOffline.Coverage[i].Reason)
	}
	localMirrorQuery := mirrorQuery
	localMirrorQuery.Queries = []model.DashboardTarget{{RefID: "local", Metric: "requests", Filters: model.DashboardFilters{Users: []string{"mirror-user"}, Nodes: []string{"isolated-main"}}},
		{RefID: "local_latency", Metric: "avg_latency_ms", Filters: model.DashboardFilters{Users: []string{"mirror-user"}, Nodes: []string{"isolated-main"}}},
		{RefID: "local_p95", Metric: "p95_latency_ms", Filters: model.DashboardFilters{Users: []string{"mirror-user"}, Nodes: []string{"isolated-main"}}}}
	mirrorLocalOnly, err := perfmetrics.QueryDashboardFederatedData(context.Background(), localMirrorQuery)
	require.NoError(t, err)
	for _, series := range mirrorLocalOnly.Series {
		require.NotNil(t, series.Points[0].Value)
		assert.Equal(t, map[string]float64{"requests": 1, "avg_latency_ms": 10000, "p95_latency_ms": 10000}[series.Metric], *series.Points[0].Value)
	}
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"main-store","nodes":["isolated-main"]}`)
	offline, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for i, series := range offline.Series {
		assert.Nil(t, series.Points[0].Value)
		assert.Equal(t, "partial", offline.Coverage[i].Status)
		assert.Equal(t, "business_nodes_unavailable", offline.Coverage[i].Reason)
	}
	nodeQuery.Queries[0].GroupBy = ""
	nodeQuery.Queries[0].Filters.Nodes = []string{"isolated-main"}
	localOnly, err := perfmetrics.QueryDashboardFederatedData(context.Background(), nodeQuery)
	require.NoError(t, err)
	require.NotNil(t, localOnly.Series[0].Points[0].Value)
	assert.Equal(t, float64(1), *localOnly.Series[0].Points[0].Value)
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.Error(t, err)
	afterDisconnect, err := model.GetDashboardObservationCheckpoint(context.Background(), peer.Node)
	require.NoError(t, err)
	assert.Equal(t, checkpoint.Cursor, afterDisconnect.Cursor)
	assert.Equal(t, checkpoint.Generation, afterDisconnect.Generation)
	peer.URL, stopPeer = startDashboardObservationPeerFixture(t, stateDir)
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.NoError(t, err)
	afterRestart, err := model.GetDashboardObservationCheckpoint(context.Background(), peer.Node)
	require.NoError(t, err)
	assert.Equal(t, checkpoint.Generation, afterRestart.Generation)
	assert.Greater(t, afterRestart.Cursor, checkpoint.Cursor)
	_, err = perfmetrics.SyncDashboardObservationPeer(context.Background(), peer)
	require.NoError(t, err)
	require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Where("node_name = ?", peer.Node).Count(&imported).Error)
	assert.Equal(t, int64(4), imported)
	stopPeer()
	// A fully forwarded store is authoritative for both nodes. Its equivalent
	// offline remote replica must not be queried or counted a second time.
	require.NoError(t, model.DB.Create(&[]model.Log{
		{CreatedAt: stamp + 10, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 200, CompletionTokens: 30, Quota: 750000, UseTime: 1},
		{CreatedAt: stamp + 20, Type: model.LogTypeConsume, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1, PromptTokens: 300, CompletionTokens: 40, Quota: 750000, UseTime: 2},
		{CreatedAt: stamp + 30, Type: model.LogTypeError, Username: "alice", ModelName: "m1", Group: "g1", ChannelId: 1},
	}).Error)
	require.NoError(t, model.DB.Create(&model.QuotaData{CreatedAt: stamp, Username: "alice", ModelName: "m1", UseGroup: "g1", ChannelID: 1, NodeName: "isolated-us2", Count: 2, TokenUsed: 570, Quota: 1500000, CacheReadTokens: 384, CacheCreationTokens: 16}).Error)
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"forwarded-store","nodes":["isolated-main","isolated-us2"]}`)
	peer.Business = &model.DashboardBusinessSource{ID: "forwarded-store", Nodes: []string{"isolated-main", "isolated-us2"}}
	peerConfig, err = common.Marshal([]perfmetrics.DashboardObservationPeer{peer})
	require.NoError(t, err)
	t.Setenv("DASHBOARD_METRIC_NODES", string(peerConfig))
	forwarded, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for i, series := range forwarded.Series {
		require.NotNil(t, series.Points[0].Value)
		assert.Equal(t, *business.Series[i].Points[0].Value, *series.Points[0].Value, series.Metric)
	}
	// A shared local authoritative store already owns the peer's rows, so that
	// peer does not need its own business declaration or an online HTTP service.
	t.Setenv("DASHBOARD_METRIC_NODES", string(missingOwnership))
	coveredOwnership, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for i, series := range coveredOwnership.Series {
		require.NotNil(t, series.Points[0].Value)
		assert.Equal(t, *business.Series[i].Points[0].Value, *series.Points[0].Value, series.Metric)
	}
	t.Setenv("DASHBOARD_METRIC_NODES", string(peerConfig))
	unpartitioned, err := perfmetrics.QueryDashboardFederatedData(context.Background(), nodeQuery)
	require.NoError(t, err)
	assert.Nil(t, unpartitioned.Series[0].Points[0].Value)
	assert.Equal(t, "business_source_unpartitioned", unpartitioned.Coverage[0].Reason)
	// A shared dataset cannot partition old log rows by node. Both orders in
	// one batch must keep the all-node result separate from the unknown subset.
	for _, subsetFirst := range []bool{false, true} {
		mixed := businessQuery
		mixed.Queries = []model.DashboardTarget{
			{RefID: "all", Metric: "requests", Filters: model.DashboardFilters{Users: []string{"alice"}}},
			{RefID: "subset", Metric: "requests", Filters: model.DashboardFilters{Users: []string{"alice"}, Nodes: []string{"isolated-main"}}},
		}
		if subsetFirst {
			mixed.Queries[0], mixed.Queries[1] = mixed.Queries[1], mixed.Queries[0]
		}
		mixedResult, err := perfmetrics.QueryDashboardFederatedData(context.Background(), mixed)
		require.NoError(t, err)
		for i, series := range mixedResult.Series {
			if series.RefID == "all" {
				require.NotNil(t, series.Points[0].Value)
				assert.Equal(t, float64(4), *series.Points[0].Value)
			} else {
				assert.Nil(t, series.Points[0].Value)
				assert.Equal(t, "business_source_unpartitioned", mixedResult.Coverage[i].Reason)
			}
		}
	}
	// A different id claiming an already-owned node is a configuration error,
	// rather than a hint to add two overlapping copies together.
	peer.Business.ID = "overlapping-store"
	peerConfig, err = common.Marshal([]perfmetrics.DashboardObservationPeer{peer})
	require.NoError(t, err)
	t.Setenv("DASHBOARD_METRIC_NODES", string(peerConfig))
	overlapping, err := perfmetrics.QueryDashboardFederatedData(context.Background(), businessQuery)
	require.NoError(t, err)
	for i, series := range overlapping.Series {
		assert.Nil(t, series.Points[0].Value)
		assert.Equal(t, "business_sources_invalid", overlapping.Coverage[i].Reason)
	}
}

func TestDashboardObservationOptIn(t *testing.T) {
	setupDashboardTestDB(t)
	oldNode := common.NodeName
	common.NodeName = "opt-in-main"
	t.Cleanup(func() { common.NodeName = oldNode })
	peerReached := make(chan struct{}, 1)
	peerServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case peerReached <- struct{}{}:
		default:
		}
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer peerServer.Close()
	peers, err := common.Marshal([]perfmetrics.DashboardObservationPeer{{Node: "opt-in-peer", URL: peerServer.URL, Token: "isolated-observation-opt-in-secret"}})
	require.NoError(t, err)
	t.Setenv("DASHBOARD_METRIC_NODES", string(peers))
	// Unset and explicitly false both leave the new database and peer workers off.
	for _, value := range []string{"", "false"} {
		t.Setenv("DASHBOARD_OBSERVATIONS_ENABLED", value)
		stop := perfmetrics.StartDashboardObservations(context.Background())
		stop()
		var count int64
		require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Count(&count).Error)
		assert.Zero(t, count)
		require.NoError(t, model.DB.Model(&model.DashboardObservationCheckpoint{}).Count(&count).Error)
		assert.Zero(t, count)
		select {
		case <-peerReached:
			t.Fatal("disabled observer contacted a peer")
		default:
		}
	}
	committed := make(chan struct{}, 1)
	writeEntered := make(chan struct{})
	releaseWrite := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseWrite) })
	defer release()
	var firstWrite sync.Once
	require.NoError(t, model.DB.Callback().Create().Before("gorm:create").Register("dashboard:blocked-write", func(tx *gorm.DB) {
		if tx.Statement.Table == "dashboard_observations" {
			firstWrite.Do(func() { close(writeEntered); <-releaseWrite })
		}
	}))
	t.Cleanup(func() { assert.NoError(t, model.DB.Callback().Create().Remove("dashboard:blocked-write")) })
	require.NoError(t, model.DB.Callback().Create().After("gorm:commit_or_rollback_transaction").Register("dashboard:observed-commit", func(tx *gorm.DB) {
		if tx.Error == nil && tx.Statement.Table == "dashboard_observations" {
			select {
			case committed <- struct{}{}:
			default:
			}
		}
	}))
	t.Cleanup(func() { assert.NoError(t, model.DB.Callback().Create().Remove("dashboard:observed-commit")) })
	t.Setenv("DASHBOARD_OBSERVATIONS_ENABLED", "true")
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stop := perfmetrics.StartDashboardObservations(ctx)
	defer func() { release(); stop() }()
	select {
	case <-peerReached:
	case <-ctx.Done():
		t.Fatal("enabled observer did not contact its isolated peer")
	}
	select {
	case <-writeEntered:
	case <-ctx.Done():
		t.Fatal("enabled observer did not reach its background write")
	}
	// Hold the real background database write open. Admission and completion
	// must return before releasing it; the assertion is ordering, not timing.
	hookReturned := make(chan struct{})
	go func() {
		info := &relaycommon.RelayInfo{OriginModelName: "hook-model", UsingGroup: "default", StartTime: time.Now().Add(-time.Second)}
		finish := perfmetrics.BeginDashboardObservation(info, "hook-user")
		finish(context.Background(), info, nil)
		finish(context.Background(), info, nil)
		close(hookReturned)
	}()
	select {
	case <-hookReturned:
	case <-ctx.Done():
		t.Fatal("request observation waited for the blocked database write")
	}
	release()
	var observed int64
	for observed == 0 {
		select {
		case <-committed:
			require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Where("username = ?", "hook-user").Select("COALESCE(SUM(requests), 0)").Scan(&observed).Error)
		case <-ctx.Done():
			t.Fatal("completed request was not persisted after the database resumed")
		}
	}
	assert.Equal(t, int64(1), observed)
	stop()
	var count int64
	require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Count(&count).Error)
	assert.Positive(t, count)
	// Joined workers cannot perform a later write against a closed test store.
}

// A separate test process owns a separate database and no inherited production
// configuration. The pipe reports only its loopback address, never credentials.
func startDashboardObservationPeerFixture(t *testing.T, stateDir string) (string, func()) {
	t.Helper()
	executable, err := os.Executable()
	require.NoError(t, err)
	ready, writer, err := os.Pipe()
	require.NoError(t, err)
	defer ready.Close()
	defer writer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	command := exec.CommandContext(ctx, executable, "-test.run=^TestDashboardObservationIndependentNodes$", "-test.count=1")
	command.Env = []string{"DASHBOARD_OBSERVATION_CHILD_STATE=" + stateDir}
	command.ExtraFiles = []*os.File{writer}
	var output bytes.Buffer
	command.Stdout = &output
	command.Stderr = &output
	require.NoError(t, command.Start())
	require.NoError(t, writer.Close())
	stop := sync.OnceFunc(func() { cancel(); _ = command.Wait() })
	t.Cleanup(stop)
	endpoint, err := bufio.NewReader(ready).ReadString('\n')
	if err != nil {
		stop()
		t.Fatalf("isolated observation peer did not start: %v; %s", err, output.String())
	}
	endpoint = strings.TrimSpace(endpoint)
	require.True(t, strings.HasPrefix(endpoint, "http://127.0.0.1:"))
	return endpoint, stop
}

func TestDashboardReleasedUpgrade(t *testing.T) {
	stateDir := os.Getenv("DASHBOARD_RELEASE_FIXTURE")
	if stateDir == "" {
		t.Skip("isolated release fixture not configured")
	}
	require.True(t, strings.HasPrefix(filepath.Clean(stateDir), "/data/codex-validation/"))
	require.NoError(t, os.MkdirAll(stateDir, 0700))
	type indexState struct {
		Name    string
		Columns []string
		Unique  bool
	}
	var baseline struct {
		Tag, Commit, Dialect              string
		UserSetting                       string
		UserID, TokenID, ChannelID, LogID int
		Indexes                           map[string][]indexState
	}
	fresh := os.Getenv("DASHBOARD_RELEASE_FRESH") == "true"
	if fresh {
		baseline.Dialect = os.Getenv("DASHBOARD_RELEASE_DIALECT")
	} else {
		encoded, err := os.ReadFile(filepath.Join(stateDir, "released-baseline.json"))
		require.NoError(t, err)
		require.NoError(t, common.Unmarshal(encoded, &baseline))
		expectedTag := os.Getenv("DASHBOARD_RELEASE_EXPECTED_TAG")
		expectedCommit := os.Getenv("DASHBOARD_RELEASE_EXPECTED_COMMIT")
		if expectedTag == "" && expectedCommit == "" {
			expectedTag = "v1.0.0-rc.52"
			expectedCommit = "04dfcbb7128982d78b63a2ecb15f6d20c7305f44"
		}
		require.NotEmpty(t, expectedTag)
		require.NotEmpty(t, expectedCommit)
		require.Equal(t, expectedTag, baseline.Tag)
		require.Equal(t, expectedCommit, baseline.Commit)
	}
	require.Contains(t, []string{"sqlite", "mysql", "postgres"}, baseline.Dialect)
	oldDB, oldLogDB := model.DB, model.LOG_DB
	oldMaster, oldRedis, oldSQLite := common.IsMasterNode, common.RedisEnabled, common.SQLitePath
	oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
	oldUnit, oldRate := common.QuotaPerUnit, operation_setting.USDExchangeRate
	common.IsMasterNode, common.RedisEnabled = true, false
	common.QuotaPerUnit, operation_setting.USDExchangeRate = 500000, 7.3
	t.Cleanup(func() {
		if model.LOG_DB != nil && model.LOG_DB != oldLogDB && model.LOG_DB != model.DB {
			if db, err := model.LOG_DB.DB(); err == nil {
				assert.NoError(t, db.Close())
			}
		}
		if model.DB != nil && model.DB != oldDB {
			if db, err := model.DB.DB(); err == nil {
				assert.NoError(t, db.Close())
			}
		}
		model.DB, model.LOG_DB = oldDB, oldLogDB
		common.IsMasterNode, common.RedisEnabled, common.SQLitePath = oldMaster, oldRedis, oldSQLite
		common.SetDatabaseTypes(oldMainType, oldLogType)
		common.QuotaPerUnit, operation_setting.USDExchangeRate = oldUnit, oldRate
	})
	if baseline.Dialect == "sqlite" {
		t.Setenv("SQL_DSN", "local")
		t.Setenv("LOG_SQL_DSN", "local")
	} else {
		require.Contains(t, os.Getenv("SQL_DSN"), "dashboard_upgrade_")
		require.Contains(t, os.Getenv("LOG_SQL_DSN"), "dashboard_upgrade_")
		require.NotEqual(t, os.Getenv("SQL_DSN"), os.Getenv("LOG_SQL_DSN"))
	}
	// The hot-deployment bridge starts as a shared-DB worker before the master.
	// It must prepare its own storage without migrating existing business tables.
	t.Setenv("SATELLITE_ROLE", "")
	common.IsMasterNode = false
	for range 2 {
		if baseline.Dialect == "sqlite" {
			common.SQLitePath = filepath.Join(stateDir, "main.db")
		}
		require.NoError(t, model.InitDB())
		for _, table := range []any{&model.Dashboard{}, &model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}} {
			require.True(t, model.DB.Migrator().HasTable(table))
		}
		if fresh {
			require.False(t, model.DB.Migrator().HasTable(&model.User{}))
			require.False(t, model.DB.Migrator().HasTable(&model.Log{}))
		} else {
			var user model.User
			require.NoError(t, model.DB.First(&user, baseline.UserID).Error)
			assert.Equal(t, 987654, user.Quota)
			assert.Equal(t, 111, user.UsedQuota)
			if baseline.UserSetting != "" {
				assert.JSONEq(t, baseline.UserSetting, user.Setting)
			}
		}
		db, err := model.DB.DB()
		require.NoError(t, err)
		require.NoError(t, db.Close())
		model.DB = nil
	}
	common.IsMasterNode = true
	firstIndexes := map[string][]indexState{}
	for pass := range 2 {
		model.DB, model.LOG_DB = nil, nil
		if baseline.Dialect == "sqlite" {
			common.SQLitePath = filepath.Join(stateDir, "main.db")
		}
		require.NoError(t, model.InitDB())
		if baseline.Dialect == "sqlite" {
			common.SQLitePath = filepath.Join(stateDir, "logs.db")
		}
		require.NoError(t, model.InitLogDB())
		require.NotSame(t, model.DB, model.LOG_DB)
		if !fresh {
			var user model.User
			require.NoError(t, model.DB.First(&user, baseline.UserID).Error)
			assert.Equal(t, "dashboard-upgrade", user.Username)
			assert.Equal(t, "升级验证", user.DisplayName)
			assert.Equal(t, 987654, user.Quota)
			assert.Equal(t, 111, user.UsedQuota)
			if baseline.UserSetting != "" {
				assert.JSONEq(t, baseline.UserSetting, user.Setting, "existing personal dashboards and user preferences must survive migration")
			}
			var channel model.Channel
			require.NoError(t, model.DB.First(&channel, baseline.ChannelID).Error)
			assert.Equal(t, "升级渠道", channel.Name)
			assert.Equal(t, int64(111), channel.UsedQuota)
			var token model.Token
			require.NoError(t, model.DB.First(&token, baseline.TokenID).Error)
			assert.Equal(t, 54321, token.RemainQuota)
			assert.Equal(t, "fixture-model", token.ModelLimits)
			var option model.Option
			require.NoError(t, model.DB.Where(&model.Option{Key: "__dashboard_release_fixture"}).Take(&option).Error)
			assert.Equal(t, baseline.Commit, option.Value)
			var log model.Log
			require.NoError(t, model.LOG_DB.First(&log, baseline.LogID).Error)
			assert.Equal(t, "released-fixture-request", log.RequestId)
			assert.Equal(t, `{"fixture":"preserved"}`, log.Other)
			assert.Equal(t, 500000, log.Quota)
			var audit model.AuditLog
			require.NoError(t, model.LOG_DB.Where("event_id = ?", "released-fixture-audit").Take(&audit).Error)
			assert.Equal(t, "preserved audit", audit.Content)
			publishDashboardTestLedger(t, 1760000400, 1760004000, 500000)
			result, err := model.QueryDashboardData(context.Background(), model.DashboardQuery{From: 1760000400000, To: 1760004000000, IntervalMS: 3600000, Queries: []model.DashboardTarget{{RefID: "quota", Metric: "quota", Instant: true, Filters: model.DashboardFilters{Users: []string{user.Username}}}, {RefID: "cache", Metric: "cache_read_tokens"}, {RefID: "ttft", Metric: "avg_ttft_ms"}}})
			require.NoError(t, err)
			for _, series := range result.Series {
				require.Len(t, series.Points, 1)
				require.NotNil(t, series.Points[0].Value)
				assert.InDelta(t, map[string]float64{"quota": 7.3, "cache": 64, "ttft": 100}[series.RefID], *series.Points[0].Value, 0.000001)
			}
			// The old unique constraints remain effective after each full startup.
			token.Id = 0
			require.Error(t, model.DB.Create(&token).Error)
			require.Error(t, model.DB.Create(&model.User{Username: user.Username, Password: "duplicate-fixture", AffCode: "different-fixture"}).Error)
			require.Error(t, model.DB.Create(&model.PerfMetric{ModelName: "fixture-model", Group: "fixture", BucketTs: 1760000400}).Error)
		}
		state, err := model.GetDashboard()
		require.NoError(t, err)
		if pass == 0 {
			require.Zero(t, state.Revision)
			document := dashboardTestDocument(t)
			panel := document.Panels[0]
			document.Panels = nil
			for i := range 24 {
				copy := panel
				copy.ID = i + 1
				copy.GridPos.Y = i * 8
				copy.Description = strings.Repeat("layout", 600)
				document.Panels = append(document.Panels, copy)
			}
			encoded, err := common.Marshal(document)
			require.NoError(t, err)
			require.Greater(t, len(encoded), 65535)
			state, err = model.SaveDashboard(0, document, max(1, baseline.UserID))
			require.NoError(t, err)
		} else {
			require.Equal(t, int64(1), state.Revision)
			require.Len(t, state.Dashboard.Panels, 24)
			assert.Len(t, state.Dashboard.Panels[0].Description, 3600)
		}
		_, err = model.SaveDashboard(0, state.Dashboard, max(1, baseline.UserID))
		require.ErrorIs(t, err, model.ErrDashboardConflict)
		// Verify the new table's idempotency outside the released historical window;
		// otherwise this synthetic observation intentionally supersedes legacy TTFT.
		observation := model.DashboardObservation{NodeName: "upgrade-node", Instance: "fixture-instance", Ts: 1760086805}
		observation.OriginKey = model.DashboardObservationKey(observation)
		for range 2 {
			require.NoError(t, model.SaveDashboardObservations(context.Background(), observation.NodeName, []model.DashboardObservation{observation}))
		}
		var count int64
		require.NoError(t, model.DB.Model(&model.DashboardObservation{}).Count(&count).Error)
		assert.Equal(t, int64(1), count)
		for _, location := range []struct {
			key, table string
			db         *gorm.DB
		}{
			{"main/users", "users", model.DB}, {"main/tokens", "tokens", model.DB}, {"main/channels", "channels", model.DB}, {"main/quota_data", "quota_data", model.DB}, {"main/perf_metrics", "perf_metrics", model.DB}, {"log/logs", "logs", model.LOG_DB}, {"log/audit_logs", "audit_logs", model.LOG_DB},
			{"main/dashboards", "dashboards", model.DB}, {"main/dashboard_observations", "dashboard_observations", model.DB}, {"main/dashboard_observation_checkpoints", "dashboard_observation_checkpoints", model.DB},
		} {
			indexes, err := location.db.Migrator().GetIndexes(location.table)
			require.NoError(t, err)
			current := []indexState{}
			for _, index := range indexes {
				columns := slices.Clone(index.Columns())
				slices.Sort(columns)
				unique, _ := index.Unique()
				current = append(current, indexState{Name: index.Name(), Columns: columns, Unique: unique})
			}
			slices.SortFunc(current, func(a, b indexState) int { return strings.Compare(a.Name, b.Name) })
			for _, expected := range baseline.Indexes[location.key] {
				assert.Contains(t, current, expected, location.key)
			}
			if pass == 0 {
				firstIndexes[location.key] = current
			} else {
				assert.Equal(t, firstIndexes[location.key], current, location.key)
			}
		}
		require.NoError(t, model.CloseDB())
	}
}

// TestDashboardPreviewFixture is an opt-in, loopback-only integration server.
// Its synthetic database is never selected through the application's DSN env.
// Build/run only in the isolated validation environment, not a production process.
func TestDashboardPreviewFixture(t *testing.T) {
	stateDir := os.Getenv("DASHBOARD_PREVIEW_STATE")
	if stateDir == "" {
		t.Skip("DASHBOARD_PREVIEW_STATE is not configured")
	}
	require.True(t, filepath.IsAbs(stateDir))
	require.True(t, strings.HasPrefix(filepath.Clean(stateDir), "/data/codex-validation/"), "preview state must remain in isolated validation storage")
	address := os.Getenv("DASHBOARD_PREVIEW_ADDR")
	if address == "" {
		address = "127.0.0.1:19138"
	}
	host, _, err := net.SplitHostPort(address)
	require.NoError(t, err)
	require.True(t, net.ParseIP(host).IsLoopback(), "preview backend only binds loopback")
	require.NoError(t, os.MkdirAll(stateDir, 0700))
	require.NoError(t, os.Chmod(stateDir, 0700))
	credentialsFile := filepath.Join(stateDir, "credentials.json")
	databaseFile := filepath.Join(stateDir, "preview.db")
	var credentials struct {
		Marker        string `json:"marker"`
		SessionSecret string `json:"session_secret"`
		Accounts      []struct {
			Username string `json:"username"`
			Password string `json:"password"`
			Role     int    `json:"role"`
		} `json:"accounts"`
	}
	encoded, err := os.ReadFile(credentialsFile)
	if errors.Is(err, os.ErrNotExist) {
		_, databaseErr := os.Stat(databaseFile)
		require.True(t, errors.Is(databaseErr, os.ErrNotExist), "refusing an unmarked database")
		credentials.Marker = "isolated-dashboard-preview-v1"
		credentials.SessionSecret, err = common.GenerateRandomCharsKey(64)
		require.NoError(t, err)
		for _, role := range []int{common.RoleRootUser, common.RoleAdminUser, common.RoleCommonUser} {
			password, err := common.GenerateRandomCharsKey(32)
			require.NoError(t, err)
			credentials.Accounts = append(credentials.Accounts, struct {
				Username string `json:"username"`
				Password string `json:"password"`
				Role     int    `json:"role"`
			}{Username: fmt.Sprintf("preview-%d", role), Password: password, Role: role})
		}
		encoded, err = common.Marshal(credentials)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(credentialsFile, encoded, 0600))
	} else {
		require.NoError(t, err)
		require.NoError(t, common.Unmarshal(encoded, &credentials))
	}
	require.Equal(t, "isolated-dashboard-preview-v1", credentials.Marker)
	require.Len(t, credentials.Accounts, 3)
	require.GreaterOrEqual(t, len(credentials.SessionSecret), 32)
	require.NoError(t, os.Chmod(credentialsFile, 0600))
	common.SessionSecret = credentials.SessionSecret
	common.RedisEnabled = false
	// Existing dashboard tabs also need the real SQL dialect initialization and
	// shared schemas. Both databases are pinned to this marked synthetic store.
	t.Setenv("SQL_DSN", "local")
	t.Setenv("LOG_SQL_DSN", "")
	common.SQLitePath, common.IsMasterNode = databaseFile, true
	require.NoError(t, model.InitDB())
	require.NoError(t, model.InitLogDB())
	db := model.DB
	sqlDB, err := db.DB()
	require.NoError(t, err)
	sqlDB.SetMaxOpenConns(1)
	t.Cleanup(func() { assert.NoError(t, sqlDB.Close()) })
	require.NoError(t, os.Chmod(databaseFile, 0600))
	for _, account := range credentials.Accounts {
		var user model.User
		err := db.Where("username = ?", account.Username).Take(&user).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			password, err := common.HashAccountPassword(account.Password)
			require.NoError(t, err)
			user = model.User{Username: account.Username, Password: password, Role: account.Role, Status: common.UserStatusEnabled, Group: "preview", AuthVersion: 1, AffCode: account.Username, Quota: 50000000}
			require.NoError(t, db.Create(&user).Error)
		} else {
			require.NoError(t, err)
			require.Equal(t, account.Role, user.Role)
		}
	}
	// The fixture has completed installation and created its real root account.
	// Keep the public setup/status responses consistent with that database state.
	previousSetup := constant.Setup
	constant.Setup = true
	t.Cleanup(func() { constant.Setup = previousSetup })
	var rows int64
	require.NoError(t, db.Model(&model.Log{}).Count(&rows).Error)
	if rows == 0 {
		start := time.Now().Add(-6*time.Hour).Unix() / 3600 * 3600
		for i := range 360 {
			name := []string{"preview-model-a", "preview-model-b", "preview-model-c"}[i%3]
			require.NoError(t, db.Create(&model.Log{CreatedAt: start + int64(i)*60, Type: model.LogTypeConsume, Username: credentials.Accounts[i%3].Username, ModelName: name, Group: "preview", ChannelId: 1 + i%2, PromptTokens: 100 + i%100, CompletionTokens: 20 + i%20, Quota: 100 + i%50, UseTime: 1 + i%6}).Error)
		}
		for i := range 6 {
			for n, node := range []string{"preview-main", "preview-us2"} {
				require.NoError(t, db.Create(&model.QuotaData{CreatedAt: start + int64(i)*3600, Username: credentials.Accounts[n].Username, ModelName: "preview-model-a", UseGroup: "preview", ChannelID: n + 1, NodeName: node, Count: 30, TokenUsed: 5000, Quota: 3000, CacheReadTokens: 3500}).Error)
			}
			require.NoError(t, db.Create(&model.PerfMetric{BucketTs: start + int64(i)*3600, ModelName: "preview-model-a", Group: "preview", RequestCount: 60, SuccessCount: 60, TotalLatencyMs: 120000, TtftSumMs: 30000, TtftCount: 60, OutputTokens: 1200, GenerationMs: 90000}).Error)
		}
		require.NoError(t, db.Create(&[]model.Channel{{Id: 1, Name: "Preview channel A"}, {Id: 2, Name: "Preview channel B"}}).Error)
	}
	gin.SetMode(gin.ReleaseMode)
	engine := gin.New()
	engine.Use(gin.Recovery())
	SetApiRouter(engine)
	listener, err := net.Listen("tcp", address)
	require.NoError(t, err)
	server := &http.Server{Handler: engine, ReadHeaderTimeout: 5 * time.Second}
	defer server.Close()
	served := make(chan error, 1)
	go func() { served <- server.Serve(listener) }()
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	t.Logf("isolated dashboard preview listening on %s; credentials remain in mode-0600 state file", address)
	for {
		select {
		case <-ctx.Done():
			return
		case err := <-served:
			require.ErrorIs(t, err, http.ErrServerClosed)
			return
		case tick := <-ticker.C:
			require.NoError(t, db.Create(&model.Log{CreatedAt: tick.Unix(), Type: model.LogTypeConsume, Username: credentials.Accounts[0].Username, ModelName: "preview-model-a", Group: "preview", ChannelId: 1, PromptTokens: 120, CompletionTokens: 24, Quota: 120, UseTime: 2}).Error)
		}
	}
}
