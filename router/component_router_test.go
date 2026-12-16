package router

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func componentTestRouter(t *testing.T, component string) *gin.Engine {
	t.Helper()
	previousComponent, previousMaster := common.AppComponent, common.IsMasterNode
	previousRegistry, previousDispatcher := jsplugin.DefaultRegistry, defaultPluginDispatcher
	common.AppComponent, common.IsMasterNode = component, false
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("FRONTEND_BASE_URL", "https://console.example.invalid")
	registry := jsplugin.NewRegistry()
	jsplugin.DefaultRegistry = registry
	defaultPluginDispatcher = &pluginRouteDispatcher{registry: registry}
	t.Cleanup(func() {
		common.AppComponent, common.IsMasterNode = previousComponent, previousMaster
		jsplugin.DefaultRegistry, defaultPluginDispatcher = previousRegistry, previousDispatcher
	})
	require.NoError(t, registry.ReplaceOverrides([]*jsplugin.LoadedPlugin{
		compileRouterPlugin(t, "component-probe", "1.0.0", `[{method:"POST",path:"/vendor/component",type:"submit"}]`),
	}))
	engine := gin.New()
	SetRouter(engine, WebAssets{})
	return engine
}

func TestAppComponentSelection(t *testing.T) {
	previous, previousMaster, previousReceiver := common.AppComponent, common.IsMasterNode, common.SatelliteReceiverOnly
	t.Cleanup(func() {
		common.AppComponent, common.IsMasterNode, common.SatelliteReceiverOnly = previous, previousMaster, previousReceiver
	})
	t.Setenv("SATELLITE_RECEIVER_ONLY", "")
	t.Setenv("SATELLITE_ROLE", "satellite")
	common.IsMasterNode = false
	for _, value := range []string{"", "all", "gateway", "management", "sync", "trace", "jobs", "migrate"} {
		t.Run("component="+value, func(t *testing.T) {
			t.Setenv("APP_COMPONENT", value)
			require.NoError(t, common.InitAppComponent())
			if value == "" {
				value = common.ComponentAll
			}
			assert.Equal(t, value, common.AppComponent)
			assert.False(t, common.IsMasterNode)
			assert.True(t, common.IsSatellite())
		})
	}
	t.Setenv("APP_COMPONENT", "gateawy")
	require.ErrorContains(t, common.InitAppComponent(), "unsupported APP_COMPONENT")
	assert.Equal(t, common.ComponentMigrate, common.AppComponent)
}

func TestSatelliteReceiverOnlyComponents(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SatelliteSyncNonce{}, &model.SystemInstance{}, &model.SatelliteLogReceipt{}, &model.Log{}, &model.QuotaData{}))
	previousComponent, previousReceiver, previousMaster := common.AppComponent, common.SatelliteReceiverOnly, common.IsMasterNode
	previousNode, previousExport := common.NodeName, common.DataExportEnabled
	t.Cleanup(func() {
		common.AppComponent, common.SatelliteReceiverOnly, common.IsMasterNode = previousComponent, previousReceiver, previousMaster
		common.NodeName, common.DataExportEnabled = previousNode, previousExport
	})
	common.NodeName, common.DataExportEnabled, common.IsMasterNode = "receiver-primary", true, false
	t.Setenv("SYNC_LANE", "")
	t.Setenv("TRACE_HANDOFF_DIR", "")
	for _, tc := range []struct {
		component, topology, flag string
		valid                     bool
	}{
		{common.ComponentSync, "primary", "true", true},
		{common.ComponentTrace, "primary", "true", true},
		{common.ComponentSync, "satellite", "true", false},
		{common.ComponentTrace, "satellite", "true", false},
		{common.ComponentAll, "primary", "true", false},
		{common.ComponentGateway, "primary", "true", false},
		{common.ComponentManagement, "primary", "true", false},
		{common.ComponentJobs, "primary", "true", false},
		{common.ComponentMigrate, "primary", "true", false},
		{common.ComponentSync, "primary", "tru", false},
		{common.ComponentAll, "primary", "false", true},
	} {
		t.Run(tc.component+"/"+tc.topology+"/"+tc.flag, func(t *testing.T) {
			t.Setenv("APP_COMPONENT", tc.component)
			t.Setenv("SATELLITE_ROLE", tc.topology)
			t.Setenv("SATELLITE_RECEIVER_ONLY", tc.flag)
			if tc.valid {
				require.NoError(t, common.InitAppComponent())
				assert.Equal(t, tc.flag == "true", common.SatelliteReceiverOnly)
			} else {
				require.Error(t, common.InitAppComponent())
			}
		})
	}
	secret := strings.Repeat("receiver-test-secret-", 3)
	peers, err := common.Marshal(map[string]string{"receiver-source": secret})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("SATELLITE_RECEIVER_ONLY", "true")
	for index, component := range []string{common.ComponentSync, common.ComponentTrace} {
		t.Run(component+"/ingress-without-workers", func(t *testing.T) {
			t.Setenv("APP_COMPONENT", component)
			require.NoError(t, common.InitAppComponent())
			require.NoError(t, service.ValidateComponentWorkers())
			require.NoError(t, service.InitTraceHandoff(), "a receiver does not require or open a handoff volume")
			workerCtx, stopWorkers := context.WithCancel(context.Background())
			defer func() { stopWorkers(); assert.NoError(t, service.WaitComponentWorkers(context.Background())) }()
			service.StartDailyQuotaAccounting(workerCtx)
			service.StartKeyUsageArchive(workerCtx)
			service.StartTraceHandoff(workerCtx)
			service.StartRequestTraceCleanupContext(workerCtx)
			service.StartSatelliteSync(workerCtx)
			waitCtx, cancelWait := context.WithTimeout(context.Background(), time.Second)
			defer cancelWait()
			require.NoError(t, service.WaitComponentWorkers(waitCtx), "receiver ingress must not start delivery, history or cleanup loops")
			require.NoError(t, service.ReportCurrentSystemInstance())
			engine := componentTestRouter(t, component)
			payload := service.SatelliteSyncRequest{Version: 1, Mode: "traces"}
			if component == common.ComponentSync {
				payload.Mode = "logs"
				logBody, err := common.Marshal(model.Log{Id: 1, UserId: 1, Type: model.LogTypeConsume, CreatedAt: time.Now().Unix(), RequestId: "receiver-consume", ModelName: "receiver-model", Quota: 7, PromptTokens: 3, CompletionTokens: 4, Other: `{}`})
				require.NoError(t, err)
				payload.Events = []model.SatelliteLogEvent{{ID: 1, Kind: "log", SourceID: "1", Payload: logBody}}
			}
			body, err := common.Marshal(payload)
			require.NoError(t, err)
			for attempt := range 2 {
				stamp, nonce := fmt.Sprint(time.Now().Unix()), fmt.Sprintf("%048x", 5000+index*10+attempt)
				request := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, strings.NewReader(string(body)))
				request.Header.Set("X-Satellite-Node", "receiver-source")
				request.Header.Set("X-Satellite-Time", stamp)
				request.Header.Set("X-Satellite-Nonce", nonce)
				request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", "receiver-source", stamp, nonce, nil))
				request.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", "receiver-source", stamp, nonce, body))
				response := httptest.NewRecorder()
				engine.ServeHTTP(response, request)
				require.Equal(t, http.StatusOK, response.Code, response.Body.String())
				assert.Equal(t, service.SatelliteSyncSignature(secret, "response", "receiver-source", stamp, nonce, response.Body.Bytes()), response.Header().Get("X-Satellite-Signature"))
			}
		})
	}
	var totals []model.QuotaData
	require.NoError(t, model.DB.Find(&totals).Error)
	require.Len(t, totals, 1, "receiver imports persist quota_data without a periodic cache flush")
	assert.Equal(t, 1, totals[0].Count)
	assert.Equal(t, 7, totals[0].Quota)
	assert.Equal(t, 7, totals[0].TokenUsed)
	var count int64
	require.NoError(t, model.DB.Model(&model.Log{}).Count(&count).Error)
	assert.EqualValues(t, 1, count, "replayed delivery retains one source log")
}

func TestComponentRoutesPreserveAuthentication(t *testing.T) {
	setupDashboardTestDB(t)
	previousNode := common.NodeName
	common.NodeName = "component-test"
	t.Cleanup(func() { common.NodeName = previousNode })
	t.Setenv("METRICS_TOKEN", strings.Repeat("metrics-test-", 4))
	admin := model.User{Username: "component-admin", AffCode: "cadmin", Role: common.RoleAdminUser, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	member := model.User{Username: "component-member", AffCode: "cmember", Role: common.RoleCommonUser, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	require.NoError(t, model.DB.Create(&admin).Error)
	require.NoError(t, model.DB.Create(&member).Error)
	adminSession, err := service.CreateLoginSession(admin.Id, "password", "127.0.0.1", "component-test")
	require.NoError(t, err)
	memberSession, err := service.CreateLoginSession(member.Id, "password", "127.0.0.1", "component-test")
	require.NoError(t, err)
	for _, component := range []string{"all", "gateway", "management", "sync", "trace", "jobs", "migrate"} {
		t.Run(component, func(t *testing.T) {
			engine := componentTestRouter(t, component)
			routes := make(map[string]bool)
			for _, route := range engine.Routes() {
				routes[route.Method+" "+route.Path] = true
			}
			management, gateway := component == "all" || component == "management", component == "all" || component == "gateway"
			assert.Equal(t, management, routes["GET /api/dashboard"])
			assert.Equal(t, management, routes["GET /api/operations/targets"])
			assert.Equal(t, management, routes["POST /api/operations/runs/:id/actions"])
			assert.Equal(t, management, routes["POST /api/dashboard/query"])
			assert.Equal(t, management, routes["POST /api/dashboard/stream"])
			assert.Equal(t, gateway, routes["POST /v1/chat/completions"])
			assert.Equal(t, gateway, routes["GET /v1/dashboard/billing/usage"])
			assert.Equal(t, gateway, routes["GET /internal/dashboard/observations"])
			assert.Equal(t, component == "all" || component == "sync" || component == "trace", routes["POST /internal/satellite/sync"])
			assert.Equal(t, component == "all" || component == "sync", routes["POST /internal/satellite/daily-quota"])
			assert.Equal(t, component != "migrate", routes["GET /internal/metrics"])
			if management {
				assert.Equal(t, http.StatusUnauthorized, dashboardTestRequest(t, engine, "", http.MethodGet, nil).Code)
				assert.Equal(t, http.StatusForbidden, dashboardTestRequest(t, engine, memberSession.AccessToken, http.MethodGet, nil).Code)
				response := dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodGet, nil)
				assert.Equal(t, http.StatusOK, response.Code, response.Body.String())
			} else {
				assert.Equal(t, http.StatusNotFound, dashboardTestRequest(t, engine, adminSession.AccessToken, http.MethodGet, nil).Code)
			}
			pluginResponse := performPluginRequest(engine, http.MethodPost, "/vendor/component")
			if gateway {
				assert.Equal(t, http.StatusUnauthorized, performPluginRequest(engine, http.MethodGet, "/v1/models").Code)
				assert.Equal(t, http.StatusUnauthorized, pluginResponse.Code, pluginResponse.Body.String())
				request := httptest.NewRequest(http.MethodGet, "/internal/dashboard/observations", nil)
				request.RemoteAddr = "127.0.0.1:1234"
				response := httptest.NewRecorder()
				engine.ServeHTTP(response, request)
				assert.Equal(t, http.StatusUnauthorized, response.Code)
			} else {
				assert.Equal(t, http.StatusNotFound, pluginResponse.Code)
			}
			for _, peer := range []string{"127.0.0.1:1234", "203.0.113.7:1234"} {
				request := httptest.NewRequest(http.MethodGet, "/internal/health", nil)
				request.RemoteAddr = peer
				request.Header.Set("X-Forwarded-For", "127.0.0.1")
				response := httptest.NewRecorder()
				engine.ServeHTTP(response, request)
				expected := http.StatusForbidden
				if strings.HasPrefix(peer, "127.") {
					expected = http.StatusOK
				}
				if component == "migrate" {
					expected = http.StatusNotFound
				}
				assert.Equal(t, expected, response.Code)
				if expected == http.StatusOK && runtime.GOOS == "linux" && component != common.ComponentAll {
					assert.Equal(t, "1", response.Header().Get("X-New-Api-Component-Control"))
				} else {
					assert.Empty(t, response.Header().Get("X-New-Api-Component-Control"))
				}
			}
		})
	}
}

func TestComponentNodeOptionsUseLogicalIdentity(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemInstance{}))
	previousNode := common.NodeName
	common.NodeName = "home"
	t.Cleanup(func() { common.NodeName = previousNode })
	t.Setenv("SATELLITE_SYNC_NODES", `{"remote":"synthetic-node-secret"}`)
	now := common.GetTimestamp()
	for _, instance := range []struct{ key, info string }{
		{"home/gateway//first", `{"node":{"name":"home"}}`},
		{"home/management//second", `{"node":{"name":"home"}}`},
		{"other/sync/logs/third", `{"node":{"name":"other"}}`},
		{"legacy", `{}`},
	} {
		require.NoError(t, model.DB.Create(&model.SystemInstance{NodeName: instance.key, Info: instance.info, StartedAt: now, LastSeenAt: now}).Error)
	}
	root := model.User{Username: "component-root", AffCode: "croot", Role: common.RoleRootUser, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	require.NoError(t, model.DB.Create(&root).Error)
	session, err := service.CreateLoginSession(root.Id, "password", "127.0.0.1", "component-test")
	require.NoError(t, err)
	engine := componentTestRouter(t, common.ComponentManagement)
	request := httptest.NewRequest(http.MethodGet, "/api/system-info/node-options", nil)
	response := httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	assert.Equal(t, http.StatusUnauthorized, response.Code)
	request = httptest.NewRequest(http.MethodGet, "/api/system-info/node-options", nil)
	request.Header.Set("Authorization", "Bearer "+session.AccessToken)
	response = httptest.NewRecorder()
	engine.ServeHTTP(response, request)
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	var body struct {
		Success bool     `json:"success"`
		Data    []string `json:"data"`
	}
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &body))
	assert.True(t, body.Success)
	assert.Equal(t, []string{"home", "legacy", "other", "remote"}, body.Data)
	assert.NotContains(t, response.Body.String(), "synthetic-node-secret")
}

func TestComponentSatelliteReceiverModeFence(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SatelliteSyncNonce{}, &model.SystemInstance{}))
	secret := strings.Repeat("component-secret-", 3)
	peers, err := common.Marshal(map[string]string{"component-us": secret})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	for index, test := range []struct {
		component, mode, lane string
		expected              int
	}{
		{"sync", "logs", "", http.StatusOK},
		{"sync", "logs", "logs", http.StatusOK},
		{"sync", "logs", "config", http.StatusBadRequest},
		{"sync", "config", "logs", http.StatusBadRequest},
		{"sync", "traces", "", http.StatusBadRequest},
		{"sync", "", "", http.StatusBadRequest},
		{"trace", "traces", "", http.StatusOK},
		{"trace", "logs", "", http.StatusBadRequest},
		{"trace", "config", "", http.StatusBadRequest},
		{"all", "logs", "", http.StatusOK},
		{"all", "traces", "", http.StatusOK},
		{"sync", "heartbeat", "heartbeat", http.StatusOK},
	} {
		t.Run(test.component+"/"+test.mode+"/"+test.lane, func(t *testing.T) {
			t.Setenv("SYNC_LANE", test.lane)
			engine := componentTestRouter(t, test.component)
			payload := service.SatelliteSyncRequest{Version: 1, Mode: test.mode}
			if test.mode == "heartbeat" {
				now := common.GetTimestamp()
				payload.Instance = &service.SystemInstanceInfo{SchemaVersion: 1, Node: common.NodeIdentity{Name: "component-us"}, Role: service.SystemInstanceRoleInfo{IsSatellite: true}, Runtime: service.SystemInstanceRuntimeInfo{Version: "synthetic", StartedAt: now - 60}}
				for index := range 64 {
					payload.Instance.Components = append(payload.Instance.Components, service.SystemComponentSnapshot{
						Component: service.SystemComponentIdentity{Name: common.ComponentGateway, Instance: fmt.Sprintf("synthetic-%03d", index), State: service.SystemComponentReady, StateChangedAt: now - 10, ActiveRequests: common.GetPointer(int64(0))},
						Runtime:   service.SystemInstanceRuntimeInfo{Version: strings.Repeat("v", 128), GOOS: "linux", GOARCH: "amd64", StartedAt: now - 60},
						Host:      service.SystemInstanceHostInfo{Hostname: "synthetic-private-component-host"}, LastSeenAt: now - 3,
					})
				}
			}
			body, err := common.Marshal(payload)
			require.NoError(t, err)
			if test.mode == "heartbeat" {
				require.Greater(t, len(body), 20<<10)
			}
			stamp, nonce := fmt.Sprint(time.Now().Unix()), fmt.Sprintf("%048x", index+1)
			request := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, strings.NewReader(string(body)))
			request.Header.Set("X-Satellite-Node", "component-us")
			request.Header.Set("X-Satellite-Time", stamp)
			request.Header.Set("X-Satellite-Nonce", nonce)
			request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", "component-us", stamp, nonce, nil))
			// The component fence must not replace either signature check.
			request.Header.Set("X-Satellite-Signature", strings.Repeat("0", 64))
			response := httptest.NewRecorder()
			engine.ServeHTTP(response, request)
			assert.Equal(t, http.StatusUnauthorized, response.Code)
			request = httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, strings.NewReader(string(body)))
			request.Header.Set("X-Satellite-Node", "component-us")
			request.Header.Set("X-Satellite-Time", stamp)
			request.Header.Set("X-Satellite-Nonce", nonce)
			request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", "component-us", stamp, nonce, nil))
			request.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", "component-us", stamp, nonce, body))
			response = httptest.NewRecorder()
			engine.ServeHTTP(response, request)
			assert.Equal(t, test.expected, response.Code, response.Body.String())
			assert.NotContains(t, response.Body.String(), secret)
			if test.mode == "heartbeat" {
				var stored model.SystemInstance
				require.NoError(t, model.DB.First(&stored, "node_name = ?", "component-us").Error)
				var received service.SystemInstanceInfo
				require.NoError(t, common.UnmarshalJsonStr(stored.Info, &received))
				assert.Equal(t, payload.Instance.Components, received.Components)
				before := stored.Info
				payload.Instance.Extra = map[string]any{"synthetic-padding": strings.Repeat("x", 80<<10)}
				oversized, err := common.Marshal(payload)
				require.NoError(t, err)
				require.Greater(t, len(oversized), 80<<10)
				nonce = fmt.Sprintf("%048x", 1000+index)
				request = httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, strings.NewReader(string(oversized)))
				request.Header.Set("X-Satellite-Node", "component-us")
				request.Header.Set("X-Satellite-Time", stamp)
				request.Header.Set("X-Satellite-Nonce", nonce)
				request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", "component-us", stamp, nonce, nil))
				request.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", "component-us", stamp, nonce, oversized))
				response = httptest.NewRecorder()
				engine.ServeHTTP(response, request)
				assert.Equal(t, http.StatusBadRequest, response.Code)
				require.NoError(t, model.DB.First(&stored, "node_name = ?", "component-us").Error)
				assert.Equal(t, before, stored.Info, "oversized heartbeat does not replace the valid stored summary")
			}
		})
	}
}

func TestComponentWebFallbackKeepsPluginOwnership(t *testing.T) {
	setupDashboardTestDB(t)
	for _, test := range []struct {
		component, enabled string
		want               bool
	}{
		{"gateway", "", false}, {"gateway", "false", false}, {"gateway", "true", true},
		{"all", "true", true},
		{"management", "true", false}, {"jobs", "true", false}, {"trace", "true", false},
	} {
		t.Run(test.component+"/"+test.enabled, func(t *testing.T) {
			t.Setenv("WEB_ACCEL_REDIRECT", test.enabled)
			engine := componentTestRouter(t, test.component)
			for _, method := range []string{http.MethodGet, http.MethodHead} {
				for _, target := range []string{"/", "/console", "/console/operations", "/login?next=%2Fconsole%3Fa%3D1", "/assets/main.js?v=1", "/static/js/new-release.js", "/__web/version.json"} {
					response := performPluginRequest(engine, method, target)
					if test.want {
						assert.Equal(t, http.StatusOK, response.Code)
						assert.Equal(t, "/__component_web"+target, response.Header().Get("X-Accel-Redirect"))
						assert.Empty(t, response.Body.String())
					} else {
						assert.Equal(t, http.StatusNotFound, response.Code)
						assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
					}
				}
			}
			for _, target := range []string{"/api/does-not-exist", "/v1/does-not-exist", "/internal/does-not-exist", "/%61pi/does-not-exist", "/%69nternal/does-not-exist", "/assets/../api/does-not-exist", "/static/%2e%2e/internal/does-not-exist"} {
				response := performPluginRequest(engine, http.MethodGet, target)
				assert.Equal(t, http.StatusNotFound, response.Code)
				assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
				assert.Contains(t, response.Body.String(), "invalid_request_error")
				assert.Contains(t, response.Header().Get("Cache-Control"), "no-store")
			}
			response := performPluginRequest(engine, http.MethodPost, "/console")
			assert.Equal(t, http.StatusNotFound, response.Code)
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
			response = performPluginRequest(engine, http.MethodPost, "/v1/chat/completions")
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
			if test.want {
				assert.Equal(t, http.StatusUnauthorized, response.Code, "relay routes retain their authentication")
			}
			if !test.want {
				return
			}
			response = performPluginRequest(engine, http.MethodPost, "/vendor/component")
			assert.Equal(t, http.StatusUnauthorized, response.Code, "owned routes retain their real authentication")
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
			response = performPluginRequest(engine, http.MethodGet, "/vendor/component")
			assert.Equal(t, http.StatusMethodNotAllowed, response.Code)
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
			plugin := compileRouterPlugin(t, "component-web-owner", "1.0.0", `[
				{method:"GET", path:"/vendor/plugin.js", type:"dynamic"},
				{method:"GET", path:"/vendor/plugin-missing", type:"dynamic"}
			]`)
			handlers := testPluginRouteHandlers(func(c *gin.Context, _ *jsplugin.RoutingGeneration, _ jsplugin.RouteBinding) {
				c.Header("X-Plugin", "owned")
				if strings.Contains(c.Request.URL.Path, "missing") {
					c.Status(http.StatusNotFound)
					return
				}
				c.String(http.StatusOK, "plugin")
			})
			builder := newPluginGenerationBuilder(engine.Routes(), nil, handlers)
			require.NoError(t, jsplugin.DefaultRegistry.SetGenerationPreparer(builder.prepare))
			require.NoError(t, jsplugin.DefaultRegistry.ReplaceOverrides([]*jsplugin.LoadedPlugin{plugin}))
			for _, target := range []string{"/vendor/plugin.js", "/vendor/plugin-missing"} {
				response := performPluginRequest(engine, http.MethodGet, target)
				assert.Equal(t, "owned", response.Header().Get("X-Plugin"))
				assert.Empty(t, response.Header().Get("X-Accel-Redirect"), "a plugin response never falls through to the web service")
				if strings.Contains(target, "missing") {
					assert.Equal(t, http.StatusNotFound, response.Code)
					assert.Empty(t, response.Body.String())
				} else {
					assert.Equal(t, http.StatusOK, response.Code)
					assert.Equal(t, "plugin", response.Body.String())
				}
			}
		})
	}
}

func TestMonolithWebFallbackWithoutAcceleration(t *testing.T) {
	setupDashboardTestDB(t)
	for _, enabled := range []string{"", "false"} {
		t.Run("enabled="+enabled, func(t *testing.T) {
			t.Setenv("WEB_ACCEL_REDIRECT", enabled)
			engine := componentTestRouter(t, common.ComponentAll)
			response := performPluginRequest(engine, http.MethodGet, "/console?tab=operations")
			assert.Equal(t, http.StatusMovedPermanently, response.Code)
			assert.Equal(t, "https://console.example.invalid/console?tab=operations", response.Header().Get("Location"))
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))

			t.Setenv("FRONTEND_BASE_URL", "")
			engine = gin.New()
			SetRouter(engine, WebAssets{IndexPage: []byte("embedded dashboard")})
			response = performPluginRequest(engine, http.MethodGet, "/console/operations")
			assert.Equal(t, http.StatusOK, response.Code)
			assert.Equal(t, "embedded dashboard", response.Body.String())
			assert.Equal(t, "no-cache", response.Header().Get("Cache-Control"))
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
			response = performPluginRequest(engine, http.MethodGet, "/assets/missing.js")
			assert.Equal(t, http.StatusNotFound, response.Code)
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
		})
	}
}

func TestMonolithWebAccelerationPreservesAuditAndRateLimits(t *testing.T) {
	setupDashboardTestDB(t)
	t.Setenv("WEB_ACCEL_REDIRECT", "true")
	previousWebEnable, previousWebNum, previousWebDuration := common.GlobalWebRateLimitEnable, common.GlobalWebRateLimitNum, common.GlobalWebRateLimitDuration
	previousStaticEnable, previousStaticNum, previousStaticDuration := common.GlobalStaticRateLimitEnable, common.GlobalStaticRateLimitNum, common.GlobalStaticRateLimitDuration
	t.Cleanup(func() {
		common.GlobalWebRateLimitEnable, common.GlobalWebRateLimitNum, common.GlobalWebRateLimitDuration = previousWebEnable, previousWebNum, previousWebDuration
		common.GlobalStaticRateLimitEnable, common.GlobalStaticRateLimitNum, common.GlobalStaticRateLimitDuration = previousStaticEnable, previousStaticNum, previousStaticDuration
	})
	common.GlobalWebRateLimitEnable, common.GlobalWebRateLimitNum, common.GlobalWebRateLimitDuration = true, 2, 67
	common.GlobalStaticRateLimitEnable, common.GlobalStaticRateLimitNum, common.GlobalStaticRateLimitDuration = true, 2, 71
	user := model.User{Username: "web-accel-audit", AffCode: "webaccel", Role: common.RoleCommonUser, Status: common.UserStatusEnabled}
	require.NoError(t, model.DB.Create(&user).Error)
	raw := model.AccessTokenPrefix + strings.Repeat("m", 43)
	token := model.UserAccessToken{Name: "web-accel-audit", TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
	require.NoError(t, token.SetScopes([]string{"profile:read"}))
	require.NoError(t, model.CreateUserAccessToken(user.Id, &token, service.AccessTokenMaxPerUser))
	engine := componentTestRouter(t, common.ComponentAll)
	require.NoError(t, engine.SetTrustedProxies(nil))
	for _, test := range []struct {
		method, target, retryAfter string
		status                     int
	}{
		{http.MethodGet, "/assets/new-release.js", "", http.StatusOK},
		{http.MethodHead, "/static/js/new-release.js", "", http.StatusOK},
		{http.MethodGet, "/assets/another-release.js", "71", http.StatusTooManyRequests},
		{http.MethodGet, "/assets/not-an-asset", "", http.StatusOK},
		{http.MethodGet, "/assets/../console", "", http.StatusOK},
		{http.MethodGet, "/console/operations", "67", http.StatusTooManyRequests},
	} {
		request := httptest.NewRequest(test.method, test.target, nil)
		request.RemoteAddr = "192.0.2.194:12345"
		request.Header.Set("Authorization", "Bearer "+raw)
		request.Header.Set("Accept-Encoding", "gzip")
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		assert.Equal(t, test.status, response.Code, test.target)
		assert.Equal(t, test.retryAfter, response.Header().Get("Retry-After"), test.target)
		assert.Empty(t, response.Header().Get("Content-Encoding"), "the static server owns compression")
		if test.status == http.StatusOK {
			assert.Equal(t, "/__component_web"+test.target, response.Header().Get("X-Accel-Redirect"))
			assert.Empty(t, response.Body.String())
		} else {
			assert.Empty(t, response.Header().Get("X-Accel-Redirect"))
		}
	}
	var audits []model.AuditLog
	require.NoError(t, model.LOG_DB.Where("user_id = ? AND category = ?", user.Id, model.AuditCategoryAccessToken).Order("id").Find(&audits).Error)
	require.Len(t, audits, 6, "successful handoffs and rate-limit rejections retain access-token audit records")
	for i, audit := range audits {
		assert.Equal(t, []int{200, 200, 429, 200, 200, 429}[i], audit.Status)
		assert.Equal(t, model.AccessTokenFingerprint(raw), audit.TokenRef)
		encoded, err := common.Marshal(audit)
		require.NoError(t, err)
		assert.NotContains(t, string(encoded), raw)
	}
}

func TestComponentStartupLoadsWithoutSeeding(t *testing.T) {
	setupDashboardTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.LoginEncryptionKey{}, &model.Setup{}, &model.AuthzRole{}, &model.CasbinRule{}))
	previous, previousMaster, previousSetup := common.AppComponent, common.IsMasterNode, constant.Setup
	t.Cleanup(func() {
		common.AppComponent, common.IsMasterNode, constant.Setup = previous, previousMaster, previousSetup
	})
	common.AppComponent, common.IsMasterNode = common.ComponentManagement, true
	require.Error(t, model.EnsureLegacyAccessTokenRetireAt(time.Now().Unix()))
	require.ErrorContains(t, model.InitPasswordEncryption(), "APP_COMPONENT=migrate")
	root := model.User{Username: "component-root", AffCode: "croot", Role: common.RoleRootUser, Status: common.UserStatusEnabled}
	require.NoError(t, model.DB.Create(&root).Error)
	model.CheckSetup()
	assert.True(t, constant.Setup)
	require.NoError(t, authz.Init(model.DB))
	for _, table := range []any{&model.Option{}, &model.LoginEncryptionKey{}, &model.Setup{}, &model.AuthzRole{}, &model.CasbinRule{}} {
		var count int64
		require.NoError(t, model.DB.Model(table).Count(&count).Error)
		assert.Zero(t, count, "%T must not be seeded by management", table)
	}
	common.AppComponent = common.ComponentMigrate
	require.NoError(t, model.EnsureLegacyAccessTokenRetireAt(time.Now().Unix()))
	require.NoError(t, model.InitPasswordEncryption())
	model.CheckSetup()
	require.NoError(t, authz.Init(model.DB))
	var beforeOptions []model.Option
	var beforeKeys []model.LoginEncryptionKey
	var beforeRoles []model.AuthzRole
	var beforeRules []model.CasbinRule
	require.NoError(t, model.DB.Order("key").Find(&beforeOptions).Error)
	require.NoError(t, model.DB.Find(&beforeKeys).Error)
	require.NoError(t, model.DB.Find(&beforeRoles).Error)
	require.NoError(t, model.DB.Order("id").Find(&beforeRules).Error)
	common.AppComponent = common.ComponentManagement
	require.NoError(t, model.EnsureLegacyAccessTokenRetireAt(time.Now().Add(24*time.Hour).Unix()))
	require.NoError(t, model.InitPasswordEncryption())
	require.NoError(t, authz.Init(model.DB))
	var afterOptions []model.Option
	var afterKeys []model.LoginEncryptionKey
	var afterRoles []model.AuthzRole
	var afterRules []model.CasbinRule
	require.NoError(t, model.DB.Order("key").Find(&afterOptions).Error)
	require.NoError(t, model.DB.Find(&afterKeys).Error)
	require.NoError(t, model.DB.Find(&afterRoles).Error)
	require.NoError(t, model.DB.Order("id").Find(&afterRules).Error)
	assert.Equal(t, beforeOptions, afterOptions)
	assert.Equal(t, beforeKeys, afterKeys)
	assert.Equal(t, beforeRoles, afterRoles)
	assert.Equal(t, beforeRules, afterRules)
}
