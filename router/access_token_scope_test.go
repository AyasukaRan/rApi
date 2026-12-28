package router

import (
	"go/ast"
	"go/parser"
	"go/token"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relay/channel/deepseek"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// accessTokenExemptRoutes are /api routes that never reach dashboard
// authentication, so a personal access token has no rule to satisfy there.
var accessTokenExemptRoutes = []string{
	// Anonymous pages and setup.
	"GET /api/setup",
	"POST /api/setup",
	"GET /api/status",
	"GET /api/uptime/status",
	"GET /api/notice",
	"GET /api/user-agreement",
	"GET /api/privacy-policy",
	"GET /api/about",
	"GET /api/home_page_content",
	"GET /api/ratio_config",
	"GET /api/user/groups",

	// Anonymous account entry points.
	"GET /api/verification",
	"GET /api/reset_password",
	"POST /api/user/reset",
	"POST /api/user/register",
	"GET /api/user/login/encryption-key",
	"POST /api/user/login",
	"POST /api/user/login/2fa",
	"POST /api/user/login/verify",
	"POST /api/user/login/passkey/begin",
	"POST /api/user/login/passkey/finish",
	"POST /api/user/passkey/login/begin",
	"POST /api/user/passkey/login/finish",
	"GET /api/oauth/wechat",
	"GET /api/oauth/telegram/login",
	"GET /api/oauth/telegram/bind/:flow_token",

	// Browser session cookie endpoints.
	"POST /api/user/auth/refresh",
	"POST /api/user/auth/logout",

	// API key authentication (TokenAuthReadOnly).
	"GET /api/usage/token/",
	"GET /api/log/token",
}

// accessTokenHelperRoutes are declared through handlePermissionRoute outside
// channelPermissionRoutes.
var accessTokenHelperRoutes = map[string]authz.Permission{
	"GET /api/task_plugin_options": authz.TaskPluginBind,
	"GET /api/audit":               authz.AuditRead,
}

func newAccessTokenScopeTestEngine(t *testing.T) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	engine := gin.New()
	// A permission route that is also in the static table panics here.
	require.NotPanics(t, func() {
		SetApiRouter(engine)
		SetDashboardRouter(engine)
		SetRelayRouter(engine)
		SetTaskPluginProtocolRouter(engine)
		SetVideoRouter(engine)
		SetTaskRouter(engine)
	})
	return engine
}

func TestAccessTokenRouteRulesCoverEveryDashboardRoute(t *testing.T) {
	engine := newAccessTokenScopeTestEngine(t)
	exempt := map[string]bool{}
	for _, key := range accessTokenExemptRoutes {
		exempt[key] = true
	}
	registered := map[string]bool{}
	panel := map[string]bool{}
	for _, route := range engine.Routes() {
		if !strings.HasPrefix(route.Path, "/api/") && !strings.HasPrefix(route.Path, "/pg/") {
			continue
		}
		key := route.Method + " " + route.Path
		registered[key] = true
		if !exempt[key] {
			panel[key] = true
		}
	}
	for _, key := range accessTokenExemptRoutes {
		assert.True(t, registered[key], "exempt route %s is no longer registered", key)
	}

	declared := map[string]int{}
	for _, key := range middleware.AccessTokenRouteRuleKeys() {
		declared[key]++
	}
	for key := range panel {
		assert.Equal(t, 1, declared[key], "panel route %s must be declared exactly once", key)
	}
	for key := range declared {
		assert.True(t, panel[key], "declared route %s is not a registered panel route", key)
	}

	permissionRoutes := map[string]authz.Permission{}
	for _, route := range channelPermissionRoutes {
		permissionRoutes[route.method+" "+joinPaths("/api/channel", route.path)] = route.permission
	}
	for key, permission := range accessTokenHelperRoutes {
		permissionRoutes[key] = permission
	}
	for key, permission := range permissionRoutes {
		rule, ok := middleware.AccessTokenRouteRule(key)
		require.True(t, ok, key)
		assert.Equal(t, "scope", rule.Kind(), key)
		assert.Equal(t, service.AccessTokenScopeOf(permission), rule.Scope(), key)
	}
}

func authorizeDashboardRequest(t *testing.T, req *http.Request, name string, role int, scope string) {
	t.Helper()
	user := model.User{Username: name, AffCode: name, Role: role, Group: "default", Status: common.UserStatusEnabled, AuthVersion: 1}
	require.NoError(t, model.DB.Create(&user).Error)
	if scope == "" {
		session, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "dashboard-test")
		require.NoError(t, err)
		req.Header.Set("Authorization", "Bearer "+session.AccessToken)
		return
	}
	suffix, err := common.GenerateRandomCharsKey(43)
	require.NoError(t, err)
	raw := model.AccessTokenPrefix + suffix
	token := model.UserAccessToken{Name: name, TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
	require.NoError(t, token.SetScopes([]string{scope}))
	require.NoError(t, model.CreateUserAccessToken(user.Id, &token, service.AccessTokenMaxPerUser))
	req.Header.Set("Authorization", "Bearer "+raw)
}

func TestDashboardPerfMetricsRequiresAdminReadAccess(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserAccessToken{}, &model.AuditLog{}, &model.Option{}, &model.Channel{}, &model.PerfMetric{}, &model.ChannelPerfMetric{}))
	engine := gin.New()
	SetApiRouter(engine)
	for _, tc := range []struct {
		name, scope string
		role, want  int
	}{
		{"guest", "", 0, http.StatusUnauthorized},
		{"member", "log:read", common.RoleCommonUser, http.StatusForbidden},
		{"admin-profile", "profile:read", common.RoleAdminUser, http.StatusForbidden},
		{"admin-log", "log:read", common.RoleAdminUser, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/data/perf-metrics/summary", nil)
			if tc.role != 0 {
				authorizeDashboardRequest(t, req, tc.name, tc.role, tc.scope)
			}
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, req)
			assert.Equal(t, tc.want, recorder.Code)
			assert.Contains(t, recorder.Header().Get("Cache-Control"), "no-store")
		})
	}
}

func TestRectificationActivityIsRootOnlyAndAggregated(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserAccessToken{}, &model.AuditLog{}, &model.Log{}, &model.RectificationSnapshot{}))
	t.Setenv("SATELLITE_ROLE", "primary")
	const hit = `{"rule":"deepseek_assistant_tool_order","decision":{"source":"deepseek_rectifier_v1","action":"rectify"}}`
	const observed = `{"rule":"deepseek_repeated_call_id","decision":{"source":"deepseek_rectifier_v1","action":"observe"}}`
	const unknown = `{"rule":"sensitive-untrusted","decision":{"source":"deepseek_rectifier_v1","action":"rectify"}}`
	now := common.GetTimestamp()
	require.NoError(t, model.LOG_DB.Create(&[]model.Log{
		{CreatedAt: now, Type: model.LogTypeConsume, Other: `{"admin_info":{"request_body":"sensitive-body","request_policy":[` + hit + "," + hit + `]}}`},
		{CreatedAt: now - 1, Type: model.LogTypeError, Other: `{"admin_info":{"request_policy":[` + observed + "," + unknown + `]}}`},
		{CreatedAt: now - 2, Type: model.LogTypeConsume, Other: `{}`},
		{CreatedAt: now - 90000, Type: model.LogTypeConsume, Other: `{"admin_info":{"request_policy":[` + hit + `]}}`},
	}).Error)
	var projector model.RectificationRollup
	require.NoError(t, projector.Refresh(t.Context(), now+60))
	engine := gin.New()
	SetApiRouter(engine)
	for _, tc := range []struct {
		name, scope string
		role, want  int
	}{
		{"guest", "", 0, http.StatusUnauthorized},
		{"member", "option:read", common.RoleCommonUser, http.StatusForbidden},
		{"admin", "option:read", common.RoleAdminUser, http.StatusForbidden},
		{"wrong-scope", "profile:read", common.RoleRootUser, http.StatusForbidden},
		{"root", "option:read", common.RoleRootUser, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/option/request_policy/rectification_activity", nil)
			if tc.role != 0 {
				authorizeDashboardRequest(t, req, tc.name, tc.role, tc.scope)
			}
			res := httptest.NewRecorder()
			engine.ServeHTTP(res, req)
			require.Equal(t, tc.want, res.Code)
			assert.NotContains(t, res.Body.String(), "sensitive-")
			if tc.want != http.StatusOK {
				assert.NotContains(t, res.Body.String(), "deepseek_assistant_tool_order")
				return
			}
			assert.Contains(t, res.Header().Get("Cache-Control"), "no-store")
			var response struct {
				Success bool
				Data    struct {
					Scanned int
					Rules   map[string]struct {
						Applied  int
						Observed int
					}
				}
			}
			require.NoError(t, common.Unmarshal(res.Body.Bytes(), &response))
			require.True(t, response.Success)
			assert.Equal(t, 3, response.Data.Scanned)
			assert.Equal(t, 1, response.Data.Rules["deepseek_assistant_tool_order"].Applied)
			assert.Equal(t, 1, response.Data.Rules["deepseek_repeated_call_id"].Observed)
		})
	}
	for _, tc := range []struct {
		name, scope string
		role, want  int
	}{
		{"admin-write", "option:write", common.RoleAdminUser, http.StatusForbidden},
		{"read-only", "option:read", common.RoleRootUser, http.StatusForbidden},
		{"invalid-mode", "option:write", common.RoleRootUser, http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := strings.NewReader(`{"options":{"rectification.deepseek_chat_tool_order":"unknown"}}`)
			req := httptest.NewRequest(http.MethodPatch, "/api/option/request_policy", body)
			req.Header.Set("Content-Type", "application/json")
			authorizeDashboardRequest(t, req, tc.name, tc.role, tc.scope)
			res := httptest.NewRecorder()
			engine.ServeHTTP(res, req)
			assert.Equal(t, tc.want, res.Code)
		})
	}
}

func TestRectificationChangeOnlyAffectsNewRequests(t *testing.T) {
	setupRelayRouterTestDB(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, model.DB.AutoMigrate(&model.Option{}, &model.UserAccessToken{}, &model.AuditLog{}, &model.SystemTask{}))
	initial := model.CurrentRequestPolicy().Options
	common.OptionMapRWMutex.Lock()
	saved := common.OptionMap
	common.OptionMap = maps.Clone(initial)
	common.OptionMapRWMutex.Unlock()
	const key = "rectification.deepseek_chat_tool_order"
	t.Cleanup(func() {
		err := model.UpdateRequestPolicyOptions(map[string]string{key: initial[key], "rectification.enabled": initial["rectification.enabled"]})
		common.OptionMapRWMutex.Lock()
		common.OptionMap = saved
		common.OptionMapRWMutex.Unlock()
		require.NoError(t, err)
	})
	require.NoError(t, model.UpdateRequestPolicyOptions(map[string]string{key: "apply", "rectification.enabled": "true"}))
	current, _ := gin.CreateTestContext(httptest.NewRecorder())
	service.RequestPolicy(current).BeginAttempt(&model.Channel{Id: 2}, "default")
	engine := gin.New()
	SetApiRouter(engine)
	req := httptest.NewRequest(http.MethodPatch, "/api/option/request_policy", strings.NewReader(`{"options":{"rectification.deepseek_chat_tool_order":"observe"}}`))
	req.Header.Set("Content-Type", "application/json")
	authorizeDashboardRequest(t, req, "operator", common.RoleRootUser, "option:write")
	result := httptest.NewRecorder()
	engine.ServeHTTP(result, req)
	require.Equal(t, http.StatusOK, result.Code)
	var response struct {
		Success bool
		Data    struct{ Options map[string]string }
	}
	require.NoError(t, common.Unmarshal(result.Body.Bytes(), &response))
	require.True(t, response.Success)
	assert.Equal(t, "observe", response.Data.Options[key])
	assert.Equal(t, initial["RetryTimes"], response.Data.Options["RetryTimes"])
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek, ChannelId: 2}}
	const call = `{"role":"assistant","tool_calls":[{"type":"function","id":"a","function":{"name":"find","arguments":"{}"}}]}`
	const user = `{"role":"user","content":"continue"}`
	const output = `{"role":"tool","tool_call_id":"a","content":"answer"}`
	const body = `{"messages":[` + call + "," + user + "," + output + "]}"
	service.RequestPolicy(current).BeginAttempt(&model.Channel{Id: 2}, "default")
	fixed := deepseek.RectifyRequest(current, info, []byte(body), types.RelayFormatOpenAI)
	assert.JSONEq(t, `{"messages":[`+call+","+output+","+user+"]}", string(fixed))
	next, _ := gin.CreateTestContext(httptest.NewRecorder())
	assert.Equal(t, body, string(deepseek.RectifyRequest(next, info, []byte(body), types.RelayFormatOpenAI)))
	events := service.RequestPolicy(next).Events()
	require.Len(t, events, 1)
	assert.Equal(t, "observe", events[0].Decision.Action)
}

func TestSystemNodeOptionsRequiresRootAndReturnsOnlyIDs(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserAccessToken{}, &model.AuditLog{}, &model.SystemInstance{}))
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("SATELLITE_SYNC_NODES", `{"ran-us2":"private-satellite-credential","ran-110":"private-overlapping-credential"}`)
	previousNode := common.NodeName
	common.NodeName = " ran-110 "
	t.Cleanup(func() { common.NodeName = previousNode })
	require.NoError(t, model.DB.Create(&[]model.SystemInstance{
		{NodeName: "ran-110", Info: `{"private":"instance-details"}`},
		{NodeName: "ran-110-bridge", LastSeenAt: 1},
		{NodeName: "nec8-ran", LastSeenAt: 1},
	}).Error)
	engine := gin.New()
	SetApiRouter(engine)
	for _, tc := range []struct {
		name, scope string
		role, want  int
	}{
		{"guest", "", 0, http.StatusUnauthorized},
		{"member", "ops:read", common.RoleCommonUser, http.StatusForbidden},
		{"admin", "ops:read", common.RoleAdminUser, http.StatusForbidden},
		{"root-profile", "profile:read", common.RoleRootUser, http.StatusForbidden},
		{"root-ops", "ops:read", common.RoleRootUser, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/api/system-info/node-options", nil)
			if tc.role != 0 {
				authorizeDashboardRequest(t, req, tc.name, tc.role, tc.scope)
			}
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, req)
			require.Equal(t, tc.want, recorder.Code)
			assert.NotContains(t, recorder.Body.String(), "private-")
			assert.NotContains(t, recorder.Body.String(), "instance-details")
			if tc.want != http.StatusOK {
				assert.NotContains(t, recorder.Body.String(), "ran-us2")
				return
			}
			var response struct {
				Success bool     `json:"success"`
				Data    []string `json:"data"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &response))
			assert.True(t, response.Success)
			assert.Equal(t, []string{"nec8-ran", "ran-110", "ran-110-bridge", "ran-us2"}, response.Data)
			assert.Contains(t, recorder.Header().Get("Cache-Control"), "no-store")
		})
	}
}

func TestDeleteStaleSystemInstanceByFullName(t *testing.T) {
	const (
		stopped = "home/management//stopped"
		live    = "home/management//live"
		sibling = "home/management//other"
	)
	for _, tc := range []struct {
		name, target, scope string
		role, status        int
		wantDeleted         bool
	}{
		{"guest", stopped, "", 0, http.StatusUnauthorized, false},
		{"admin", stopped, "ops:write", common.RoleAdminUser, http.StatusForbidden, false},
		{"read-only", stopped, "ops:read", common.RoleRootUser, http.StatusForbidden, false},
		{"root-session", stopped, "", common.RoleRootUser, http.StatusOK, true},
		{"root-token", stopped, "ops:write", common.RoleRootUser, http.StatusOK, true},
		{"missing", "home/management//missing", "ops:write", common.RoleRootUser, http.StatusOK, false},
		{"live", live, "ops:write", common.RoleRootUser, http.StatusOK, false},
		{"legacy", "home", "ops:write", common.RoleRootUser, http.StatusOK, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			setupDashboardTestDB(t)
			require.NoError(t, model.DB.AutoMigrate(&model.SystemInstance{}))
			records := []model.SystemInstance{
				{NodeName: "home", LastSeenAt: 1},
				{NodeName: stopped, LastSeenAt: 1},
				{NodeName: sibling, LastSeenAt: 1},
				{NodeName: live, LastSeenAt: common.GetTimestamp()},
			}
			require.NoError(t, model.DB.Create(&records).Error)
			engine := gin.New()
			SetApiRouter(engine)
			req := httptest.NewRequest(http.MethodDelete, "/api/system-info/instances/"+url.PathEscape(tc.target), nil)
			if tc.role != 0 {
				authorizeDashboardRequest(t, req, tc.name, tc.role, tc.scope)
			}
			recorder := httptest.NewRecorder()
			engine.ServeHTTP(recorder, req)
			require.Equal(t, tc.status, recorder.Code)
			var body struct {
				Success bool `json:"success"`
				Data    struct {
					Deleted int `json:"deleted_count"`
				} `json:"data"`
			}
			require.NoError(t, common.Unmarshal(recorder.Body.Bytes(), &body))
			assert.Equal(t, tc.wantDeleted, body.Success)
			expected := []string{"home", stopped, sibling, live}
			if tc.wantDeleted {
				assert.Equal(t, 1, body.Data.Deleted)
				expected = slices.DeleteFunc(expected, func(name string) bool { return name == tc.target })
			}
			var remaining []string
			require.NoError(t, model.DB.Model(&model.SystemInstance{}).Pluck("node_name", &remaining).Error)
			assert.ElementsMatch(t, expected, remaining)
		})
	}
}

func TestAccessTokenCatalogCoversEveryPermission(t *testing.T) {
	catalog := service.AccessTokenCatalog(1, common.RoleRootUser)
	scopes := map[string]bool{}
	resources := map[string]int{}
	for _, group := range catalog {
		for _, resource := range group.Resources {
			resources[resource.Resource]++
			for _, action := range resource.Actions {
				scopes[resource.Resource+":"+action.Action] = true
			}
		}
	}
	for _, permission := range authz.AllPermissions() {
		assert.True(t, scopes[service.AccessTokenScopeOf(permission)], "root catalog lacks %s", service.AccessTokenScopeOf(permission))
	}
	for resource, count := range resources {
		assert.Equal(t, 1, count, "resource %s appears in more than one catalog entry", resource)
	}
}

func TestAccessTokenVerificationScopesAreAllListed(t *testing.T) {
	files, err := filepath.Glob("../service/*.go")
	require.NoError(t, err)
	fileSet := token.NewFileSet()
	var scopes []string
	for _, file := range files {
		if strings.HasSuffix(file, "_test.go") {
			continue
		}
		parsed, err := parser.ParseFile(fileSet, file, nil, 0)
		require.NoError(t, err)
		for _, declaration := range parsed.Decls {
			general, ok := declaration.(*ast.GenDecl)
			if !ok || general.Tok != token.CONST {
				continue
			}
			for _, spec := range general.Specs {
				value := spec.(*ast.ValueSpec)
				for i, name := range value.Names {
					if !strings.HasPrefix(name.Name, "VerificationScope") || i >= len(value.Values) {
						continue
					}
					literal, ok := value.Values[i].(*ast.BasicLit)
					require.True(t, ok, name.Name)
					scope, err := strconv.Unquote(literal.Value)
					require.NoError(t, err)
					scopes = append(scopes, scope)
				}
			}
		}
	}
	require.NotEmpty(t, scopes)
	for _, scope := range scopes {
		_, listed := service.AccessTokenVerificationScope(scope)
		assert.True(t, listed, "verification scope %s has no access token rule", scope)
	}
}

// Stale clients and payment callbacks cannot grant funds. Administrator grants
// remain available without payment setup and without legacy purchase limits.
func TestAdministratorManagedBillingRoutes(t *testing.T) {
	setupRelayRouterTestDB(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserAccessToken{}, &model.AuditLog{}, &model.Log{}, &model.Option{}, &model.TopUp{}, &model.SubscriptionOrder{}, &model.SubscriptionPlan{}, &model.UserSubscription{}))
	payment := operation_setting.GetPaymentSetting()
	previousPayment := *payment
	payment.ComplianceConfirmed = false
	t.Cleanup(func() { *payment = previousPayment })
	engine := gin.New()
	SetApiRouter(engine)
	member := model.User{Username: "billing-member", AffCode: "billing-member", Role: common.RoleCommonUser, Group: "default", Status: common.UserStatusEnabled, Quota: 1000}
	admin := model.User{Username: "billing-root", AffCode: "billing-root", Role: common.RoleRootUser, Group: "default", Status: common.UserStatusEnabled}
	require.NoError(t, model.DB.Create(&member).Error)
	require.NoError(t, model.DB.Create(&admin).Error)
	credentials := make(map[int]string)
	for _, user := range []model.User{member, admin} {
		suffix, err := common.GenerateRandomCharsKey(43)
		require.NoError(t, err)
		raw := model.AccessTokenPrefix + suffix
		token := model.UserAccessToken{Name: user.Username, TokenHash: model.AccessTokenFingerprint(raw), TokenHint: model.AccessTokenHint(raw)}
		require.NoError(t, token.SetScopes([]string{"wallet:read", "wallet:write", "billing:write", "user:write"}))
		require.NoError(t, model.CreateUserAccessToken(user.Id, &token, service.AccessTokenMaxPerUser))
		credentials[user.Id] = raw
	}
	request := func(method, path, body, credential string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if credential != "" {
			req.Header.Set("Authorization", "Bearer "+credential)
		}
		recorder := httptest.NewRecorder()
		engine.ServeHTTP(recorder, req)
		return recorder
	}
	for _, credential := range []string{"", credentials[member.Id], credentials[admin.Id]} {
		res := request(http.MethodPut, "/api/user/self/minute-billing", `{"minute_billing_dynamic":true}`, credential)
		if credential == "" {
			assert.Equal(t, http.StatusUnauthorized, res.Code)
		} else {
			assert.Equal(t, http.StatusForbidden, res.Code)
			assert.Contains(t, res.Body.String(), "AUTH_SESSION_REQUIRED")
		}
	}
	retired := []string{
		"POST /api/user/topup", "POST /api/user/pay", "POST /api/user/amount",
		"POST /api/user/stripe/pay", "POST /api/user/stripe/amount", "POST /api/user/creem/pay",
		"POST /api/user/waffo/pay", "POST /api/user/waffo/amount", "POST /api/user/waffo-pancake/pay", "POST /api/user/waffo-pancake/amount",
		"POST /api/user/checkin", "POST /api/user/topup/complete", "POST /api/redemption/",
		"POST /api/subscription/balance/pay", "POST /api/subscription/epay/pay", "POST /api/subscription/stripe/pay",
		"POST /api/subscription/creem/pay", "POST /api/subscription/waffo-pancake/pay",
		"POST /api/stripe/webhook", "POST /api/creem/webhook", "POST /api/waffo/webhook", "POST /api/waffo-pancake/webhook/prod",
		"GET /api/user/epay/notify", "POST /api/user/epay/notify", "GET /api/subscription/epay/notify", "POST /api/subscription/epay/notify",
		"GET /api/subscription/epay/return", "POST /api/subscription/epay/return",
	}
	for _, route := range retired {
		method, path, _ := strings.Cut(route, " ")
		for _, credential := range []string{"", credentials[member.Id], credentials[admin.Id]} {
			result := request(method, path, `{"amount":100,"plan_id":1,"trade_no":"old-order"}`, credential)
			assert.Equal(t, http.StatusNotFound, result.Code, route)
		}
	}
	var unchanged model.User
	require.NoError(t, model.DB.First(&unchanged, member.Id).Error)
	assert.Equal(t, 1000, unchanged.Quota)
	var grants int64
	require.NoError(t, model.DB.Model(&model.UserSubscription{}).Where("user_id = ?", member.Id).Count(&grants).Error)
	assert.Zero(t, grants)

	plan := model.SubscriptionPlan{Title: "Manual entitlement", Enabled: true, DurationUnit: model.SubscriptionDurationMonth, DurationValue: 1, TotalAmount: 2000, QuotaResetPeriod: model.SubscriptionResetWeekly, MaxPurchasePerUser: 1}
	require.NoError(t, model.DB.Create(&plan).Error)
	adminRequests := []struct{ path, body string }{
		{"/api/user/manage", `{"id":` + strconv.Itoa(member.Id) + `,"action":"add_quota","mode":"add","value":500}`},
		{"/api/subscription/admin/bind", `{"user_id":` + strconv.Itoa(member.Id) + `,"plan_id":` + strconv.Itoa(plan.Id) + `}`},
		{"/api/subscription/admin/users/" + strconv.Itoa(member.Id) + "/subscriptions", `{"plan_id":` + strconv.Itoa(plan.Id) + `}`},
	}
	for _, change := range adminRequests {
		for _, credential := range []string{"", credentials[member.Id]} {
			result := request(http.MethodPost, change.path, change.body, credential)
			assert.Contains(t, []int{http.StatusUnauthorized, http.StatusForbidden}, result.Code)
		}
		result := request(http.MethodPost, change.path, change.body, credentials[admin.Id])
		require.Equal(t, http.StatusOK, result.Code, result.Body.String())
		var response struct {
			Success bool `json:"success"`
		}
		require.NoError(t, common.Unmarshal(result.Body.Bytes(), &response))
		require.True(t, response.Success, result.Body.String())
	}
	require.NoError(t, model.DB.First(&unchanged, member.Id).Error)
	assert.Equal(t, 1500, unchanged.Quota)
	var subscriptions []model.UserSubscription
	require.NoError(t, model.DB.Where("user_id = ?", member.Id).Find(&subscriptions).Error)
	require.Len(t, subscriptions, 2)
	for _, subscription := range subscriptions {
		assert.Equal(t, "admin", subscription.Source)
		assert.Equal(t, "active", subscription.Status)
		assert.Greater(t, subscription.NextResetTime, int64(0))
		assert.Zero(t, subscription.AmountUsed)
	}

	info := request(http.MethodGet, "/api/user/topup/info", "", credentials[member.Id])
	require.Equal(t, http.StatusOK, info.Code)
	var capabilities struct {
		Data map[string]any `json:"data"`
	}
	require.NoError(t, common.Unmarshal(info.Body.Bytes(), &capabilities))
	for _, name := range []string{"enable_online_topup", "enable_stripe_topup", "enable_creem_topup", "enable_waffo_topup", "enable_waffo_pancake_topup", "enable_redemption"} {
		assert.Equal(t, false, capabilities.Data[name], name)
	}
	result := request(http.MethodGet, "/api/subscription/plans", "", credentials[member.Id])
	require.Equal(t, http.StatusOK, result.Code, result.Body.String())
	assert.Contains(t, result.Body.String(), "Manual entitlement")
}
