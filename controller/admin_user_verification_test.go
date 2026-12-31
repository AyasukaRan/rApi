package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/QuantumNous/new-api/setting/ratio_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// setupAdminUserTest promotes the enrolled operator to root and creates a
// managed common user for the administrative endpoints to act on.
func setupAdminUserTest(t *testing.T) (*model.User, service.AuthIdentity, *model.User) {
	t.Helper()
	operator, identity := setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.Model(operator).Update("role", common.RoleRootUser).Error)
	require.NoError(t, model.PublishUserAuthCache(operator.Id))
	password, err := common.Password2Hash("managed-password")
	require.NoError(t, err)
	target := &model.User{Username: "managed-user", Password: password, Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1, AffCode: "managed-aff", GitHubId: "managed-github"}
	require.NoError(t, model.DB.Create(target).Error)
	return operator, identity, target
}

// adminUserRequest drives an admin user-management handler with the operator
// context that AdminAuth would have populated for a dashboard session.
func adminUserRequest(method, path, body, proof string, identity service.AuthIdentity, role int, params gin.Params, handler gin.HandlerFunc) *httptest.ResponseRecorder {
	response := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(response)
	c.Request = httptest.NewRequest(method, path, strings.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")
	if proof != "" {
		c.Request.Header.Set("X-Security-Proof", proof)
	}
	c.Params = params
	c.Set("id", identity.UserID)
	c.Set("username", "enrollment-user")
	c.Set("role", role)
	c.Set("session_id", identity.SessionID)
	c.Set("auth_version", identity.UserAuthVersion)
	c.Set("session_version", identity.SessionVersion)
	handler(c)
	return response
}

func TestAdminUserRiskOperationsRequireProofBeforeMutation(t *testing.T) {
	for _, test := range []struct {
		name, method, path string
		body               func(target *model.User) string
		params             func(target *model.User) gin.Params
		handler            gin.HandlerFunc
		unchanged          func(t *testing.T, target *model.User)
	}{
		{
			name: "hard delete", method: http.MethodDelete, path: "/api/user/:id", handler: DeleteUser,
			params: func(target *model.User) gin.Params { return gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}} },
			unchanged: func(t *testing.T, target *model.User) {
				_, err := model.GetUserById(target.Id, false)
				assert.NoError(t, err)
			},
		},
		{
			name: "manage disable", method: http.MethodPost, path: "/api/user/manage", handler: ManageUser,
			body: func(target *model.User) string { return fmt.Sprintf(`{"id":%d,"action":"disable"}`, target.Id) },
			unchanged: func(t *testing.T, target *model.User) {
				stored, err := model.GetUserById(target.Id, false)
				require.NoError(t, err)
				assert.Equal(t, common.UserStatusEnabled, stored.Status)
			},
		},
		{
			name: "manage promote", method: http.MethodPost, path: "/api/user/manage", handler: ManageUser,
			body: func(target *model.User) string { return fmt.Sprintf(`{"id":%d,"action":"promote"}`, target.Id) },
			unchanged: func(t *testing.T, target *model.User) {
				stored, err := model.GetUserById(target.Id, false)
				require.NoError(t, err)
				assert.Equal(t, common.RoleCommonUser, stored.Role)
			},
		},
		{
			name: "manage delete", method: http.MethodPost, path: "/api/user/manage", handler: ManageUser,
			body: func(target *model.User) string { return fmt.Sprintf(`{"id":%d,"action":"delete"}`, target.Id) },
			unchanged: func(t *testing.T, target *model.User) {
				_, err := model.GetUserById(target.Id, false)
				assert.NoError(t, err)
			},
		},
		{
			name: "password reset", method: http.MethodPut, path: "/api/user/", handler: UpdateUser,
			body: func(target *model.User) string {
				return fmt.Sprintf(`{"id":%d,"username":"managed-user","display_name":"Managed","password":"replacement-pass"}`, target.Id)
			},
			unchanged: func(t *testing.T, target *model.User) {
				stored, err := model.GetUserById(target.Id, true)
				require.NoError(t, err)
				assert.True(t, common.ValidatePasswordAndHash("managed-password", stored.Password))
			},
		},
		{
			name: "admin permission matrix", method: http.MethodPut, path: "/api/user/", handler: UpdateUser,
			body: func(target *model.User) string {
				return fmt.Sprintf(`{"id":%d,"username":"managed-user","display_name":"Managed","admin_permissions":{}}`, target.Id)
			},
			unchanged: func(t *testing.T, target *model.User) {
				stored, err := model.GetUserById(target.Id, false)
				require.NoError(t, err)
				assert.Equal(t, "", stored.DisplayName)
			},
		},
		{
			name: "create administrator", method: http.MethodPost, path: "/api/user/", handler: CreateUser,
			body: func(*model.User) string { return `{"username":"new-admin","password":"admin-password-1","role":10}` },
			unchanged: func(t *testing.T, _ *model.User) {
				var count int64
				require.NoError(t, model.DB.Model(&model.User{}).Where("username = ?", "new-admin").Count(&count).Error)
				assert.Zero(t, count)
			},
		},
		{
			name: "passkey reset", method: http.MethodDelete, path: "/api/user/:id/reset_passkey", handler: AdminResetPasskey,
			params: func(target *model.User) gin.Params { return gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}} },
			unchanged: func(t *testing.T, target *model.User) {
				_, err := model.GetPasskeyByUserID(target.Id)
				assert.NoError(t, err)
			},
		},
		{
			name: "two-factor disable", method: http.MethodDelete, path: "/api/user/:id/2fa", handler: AdminDisable2FA,
			params: func(target *model.User) gin.Params { return gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}} },
			unchanged: func(t *testing.T, target *model.User) {
				twoFA, err := model.GetTwoFAByUserId(target.Id)
				require.NoError(t, err)
				assert.True(t, twoFA.IsEnabled)
			},
		},
		{
			name: "built-in binding clear", method: http.MethodDelete, path: "/api/user/:id/bindings/:binding_type", handler: AdminClearUserBinding,
			params: func(target *model.User) gin.Params {
				return gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}, {Key: "binding_type", Value: "github"}}
			},
			unchanged: func(t *testing.T, target *model.User) {
				stored, err := model.GetUserById(target.Id, false)
				require.NoError(t, err)
				assert.Equal(t, "managed-github", stored.GitHubId)
			},
		},
		{
			name: "custom oauth unbind", method: http.MethodDelete, path: "/api/user/:id/oauth/bindings/:provider_id", handler: UnbindCustomOAuthByAdmin,
			params: func(target *model.User) gin.Params {
				return gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}, {Key: "provider_id", Value: "7"}}
			},
			unchanged: func(t *testing.T, target *model.User) {
				bindings, err := model.GetUserOAuthBindingsByUserId(target.Id)
				require.NoError(t, err)
				assert.Len(t, bindings, 1)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, identity, target := setupAdminUserTest(t)
			require.NoError(t, model.DB.Create(&model.PasskeyCredential{UserID: target.Id, CredentialID: "managed-passkey", PublicKey: "public-key"}).Error)
			require.NoError(t, model.DB.Create(&model.TwoFA{UserId: target.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
			require.NoError(t, model.DB.Create(&model.UserOAuthBinding{UserId: target.Id, ProviderId: 7, ProviderUserId: "provider-user"}).Error)
			var body string
			if test.body != nil {
				body = test.body(target)
			}
			var params gin.Params
			if test.params != nil {
				params = test.params(target)
			}
			response := adminUserRequest(test.method, test.path, body, "", identity, common.RoleRootUser, params, test.handler)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, http.StatusForbidden, response.Code)
			assert.Equal(t, "SECURITY_PROOF_REQUIRED", result.Code)
			test.unchanged(t, target)
			var flows int64
			require.NoError(t, model.DB.Model(&model.AuthFlow{}).Count(&flows).Error)
			assert.Zero(t, flows)
		})
	}
}

// An administrator (not root) exercises the routine paths without touching the
// Casbin policy store, which the security fixture does not provision.
func TestAdminUserRoutineEditsDoNotRequireProof(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	response := adminUserRequest(http.MethodPut, "/api/user/", fmt.Sprintf(`{"id":%d,"username":"managed-user","display_name":"Renamed","group":"default"}`, target.Id), "", identity, common.RoleAdminUser, nil, UpdateUser)
	var result securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	stored, err := model.GetUserById(target.Id, true)
	require.NoError(t, err)
	assert.Equal(t, "Renamed", stored.DisplayName)
	assert.True(t, common.ValidatePasswordAndHash("managed-password", stored.Password))

	response = adminUserRequest(http.MethodPost, "/api/user/", `{"username":"new-member","password":"member-password-1","role":1}`, "", identity, common.RoleAdminUser, nil, CreateUser)
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	var count int64
	require.NoError(t, model.DB.Model(&model.User{}).Where("username = ?", "new-member").Count(&count).Error)
	assert.EqualValues(t, 1, count)
}

func TestAdminUserTraceRetention(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "primary")
	operator, identity, target := setupAdminUserTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.CasbinRule{}, &model.AuthzRole{}, &model.UserDailyQuota{}, &model.DailyQuotaHistoryState{}))
	require.NoError(t, authz.Init(model.DB))
	require.NoError(t, model.LOG_DB.AutoMigrate(&model.Log{}))
	require.NoError(t, model.MigrateRequestTraces())
	enabled := common.RequestTraceEnabled
	common.RequestTraceEnabled = true
	t.Cleanup(func() {
		common.RequestTraceEnabled = enabled
		require.NoError(t, model.DB.Model(&model.Option{}).Where(&model.Option{Key: "UserRequestTraceErrorsOnly"}).Update("value", "{}").Error)
		require.NoError(t, model.PublishUserTracePolicy())
	})
	proof := func() string {
		op := service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, target.Id))}
		return issueSecurityEnrollmentProof(t, identity, op, service.VerificationMethodPassword)
	}
	submit := func(role int, value bool, token string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","request_trace_errors_only":%t}`, target.Id, value)
		return adminUserRequest(http.MethodPut, "/api/user/", body, token, identity, role, nil, UpdateUser)
	}
	detail := func(role int) *bool {
		params := gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}
		resp := adminUserRequest(http.MethodGet, "/api/user/2", "", "", identity, role, params, GetUser)
		var reply struct {
			Success bool `json:"success"`
			Data    struct {
				ErrorsOnly *bool `json:"request_trace_errors_only"`
			} `json:"data"`
		}
		require.NoError(t, common.Unmarshal(resp.Body.Bytes(), &reply))
		require.True(t, reply.Success)
		return reply.Data.ErrorsOnly
	}
	require.False(t, model.UserTraceErrorsOnly(target.Id))
	require.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, true, "").Code)
	require.Error(t, model.UpdateOption("UserRequestTraceErrorsOnly", "{}"))
	require.Error(t, model.UpdateOptionsBulk(map[string]string{"userrequesttraceerrorsonly": "{}"}))
	var result struct {
		Success bool `json:"success"`
	}
	token := proof()
	require.NoError(t, common.Unmarshal(submit(common.RoleAdminUser, true, token).Body.Bytes(), &result))
	require.False(t, result.Success)
	t.Setenv("SATELLITE_ROLE", "satellite")
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, true, token).Body.Bytes(), &result))
	require.False(t, result.Success)
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, true, token).Body.Bytes(), &result))
	require.True(t, result.Success)
	require.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, false, token).Code)
	assert.Nil(t, detail(common.RoleAdminUser))
	assert.Equal(t, new(true), detail(common.RoleRootUser))
	assert.False(t, model.UserTraceErrorsOnly(operator.Id))
	require.True(t, model.UserTraceErrorsOnly(target.Id))

	start := func(id int) (*gin.Context, string) {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
		c.Set("id", id)
		c.Set(common.RequestIdKey, common.NewRequestId())
		traceID := service.BeginRequestTrace(c, "openai")
		require.NotEmpty(t, traceID)
		return c, traceID
	}
	clean, cleanID := start(target.Id)
	completed := relaycommon.NewStreamStatus()
	completed.RequireTerminal()
	completed.MarkCompleted()
	completed.SetEndReason(relaycommon.StreamEndReasonDone, nil)
	_, err := clean.Writer.WriteString("data: [DONE]\n\n")
	require.NoError(t, err)
	service.MarkRequestPolicySuccess(clean, completed)
	assert.Empty(t, service.RequestTraceId(clean))
	service.FinishRequestTrace(clean)
	assert.Empty(t, service.RequestTraceId(clean))

	interrupted := relaycommon.NewStreamStatus()
	interrupted.SetEndReason(relaycommon.StreamEndReasonScannerErr, errors.New("upstream reset"))
	unterminated := relaycommon.NewStreamStatus()
	unterminated.RequireTerminal()
	unterminated.SetEndReason(relaycommon.StreamEndReasonEOF, nil)
	for _, test := range []struct {
		name                 string
		id, status, upstream int
		stream               *relaycommon.StreamStatus
	}{
		{"HTTP error", target.Id, 400, 0, nil},
		{"scanner failure after headers", target.Id, 200, 0, interrupted},
		{"client disconnected", target.Id, 499, 0, nil},
		{"missing required terminal", target.Id, 200, 0, unterminated},
		{"recovered upstream error", target.Id, 200, 503, nil},
		{"other user", operator.Id, 200, 0, nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			c, id := start(test.id)
			copyContext := c.Copy()
			if test.upstream != 0 {
				service.CaptureUpstreamResponse(c, nil, &http.Response{StatusCode: test.upstream})
			}
			c.Status(test.status)
			_, err := c.Writer.WriteString("partial response")
			require.NoError(t, err)
			if test.status == 200 {
				service.MarkRequestPolicySuccess(c, test.stream)
				assert.Equal(t, id, service.RequestTraceId(c))
			}
			service.FinishRequestTrace(c)
			assert.Equal(t, id, service.RequestTraceId(copyContext))
			var stored model.RequestTrace
			require.Eventually(t, func() bool {
				return model.LOG_DB.Where(&model.RequestTrace{TraceId: id, Direction: model.TraceDirectionClientResponse}).First(&stored).Error == nil
			}, 5*time.Second, 10*time.Millisecond)
			assert.Equal(t, test.status, stored.Status)
			assert.Equal(t, "partial response", stored.Body)
		})
	}
	// Both the partial response and the original panic belong to the outer
	// recovery middleware when the relay fails after committing HTTP 200.
	crashed, crashedID := start(target.Id)
	assert.PanicsWithValue(t, "relay failed", func() {
		defer service.FinishRequestTrace(crashed)
		panic("relay failed")
	})
	assert.Equal(t, crashedID, service.RequestTraceId(crashed))
	pending, pendingID := start(target.Id)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, false, proof()).Body.Bytes(), &result))
	require.True(t, result.Success)
	assert.Equal(t, new(false), detail(common.RoleRootUser))
	service.MarkRequestPolicySuccess(pending, nil)
	service.FinishRequestTrace(pending)
	assert.Empty(t, service.RequestTraceId(pending))
	var count int64
	require.NoError(t, model.LOG_DB.Model(&model.RequestTrace{}).Where("trace_id IN ?", []string{cleanID, pendingID}).Count(&count).Error)
	assert.Zero(t, count)
	require.Eventually(t, func() bool {
		return model.LOG_DB.Model(&model.RequestTrace{}).Where("trace_id = ?", crashedID).Count(&count).Error == nil && count == 2
	}, 5*time.Second, 10*time.Millisecond)
	assert.False(t, model.UserTraceErrorsOnly(target.Id))
	reloaded, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, target.Quota, reloaded.Quota)
	assert.Equal(t, target.AuthVersion, reloaded.AuthVersion)
}

func TestAdminUserConcurrencyLimits(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.CasbinRule{}, &model.AuthzRole{}))
	require.NoError(t, authz.Init(model.DB))
	before := common.NodeName
	common.NodeName = "home"
	t.Setenv("SATELLITE_SYNC_NODES", `{"edge-a":"internal-only","edge-b":"internal-only"}`)
	t.Cleanup(func() {
		common.NodeName = before
		require.NoError(t, model.DB.Model(&model.Option{}).Where(&model.Option{Key: "UserNodeConcurrencyLimits"}).Update("value", "{}").Error)
		require.NoError(t, model.PublishUserConcurrencyLimits())
	})
	operation := service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, target.Id))}
	update := func(role int, limits, proof string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","node_concurrency_limits":%s}`, target.Id, limits)
		return adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, role, nil, UpdateUser)
	}
	limits := `{"home":1,"edge-a":2}`
	require.Equal(t, http.StatusForbidden, update(common.RoleRootUser, limits, "").Code)
	proof := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	var result struct {
		Success bool `json:"success"`
	}
	for _, bad := range []string{`{"home":-1}`, `{"home":1.5}`, `{"home":null}`, `{"home":2147483648}`, `{"edge-c":5}`} {
		r := update(common.RoleRootUser, bad, proof)
		require.NoError(t, common.Unmarshal(r.Body.Bytes(), &result))
		assert.False(t, result.Success, bad)
	}
	require.NoError(t, common.Unmarshal(update(common.RoleAdminUser, limits, proof).Body.Bytes(), &result))
	assert.False(t, result.Success)
	require.Empty(t, model.UserConcurrencyLimits(target.Id))
	saved := update(common.RoleRootUser, limits, proof)
	require.NoError(t, common.Unmarshal(saved.Body.Bytes(), &result))
	require.True(t, result.Success, saved.Body.String())
	require.Equal(t, http.StatusForbidden, update(common.RoleRootUser, `{"home":0}`, proof).Code)
	assert.Error(t, model.UpdateOption("UserNodeConcurrencyLimits", "{}"))
	assert.Error(t, model.UpdateOptionsBulk(map[string]string{"UserNodeConcurrencyLimits": "{}"}))
	// The root can edit caps on known gateways. A delegated operator cannot read them.
	params := gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}
	for _, role := range []int{common.RoleAdminUser, common.RoleRootUser} {
		resp := adminUserRequest(http.MethodGet, "/api/user/2", "", "", identity, role, params, GetUser)
		var detail struct {
			Data struct {
				Limits map[string]int `json:"node_concurrency_limits"`
			} `json:"data"`
		}
		require.NoError(t, common.Unmarshal(resp.Body.Bytes(), &detail))
		assert.NotContains(t, resp.Body.String(), "internal-only")
		if role == common.RoleRootUser {
			assert.Equal(t, map[string]int{"home": 1, "edge-a": 2, "edge-b": 0}, detail.Data.Limits)
		} else {
			assert.Nil(t, detail.Data.Limits)
		}
	}
	// A second token must not reach billing while the first response is open.
	require.NoError(t, i18n.Init())
	calls := 0
	serve := func(userID, tokenID int, path string, next gin.HandlerFunc) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", path, strings.NewReader("{}"))
		c.Set("id", userID)
		c.Set("token_id", tokenID)
		middleware.WithUserQoS(func(c *gin.Context) { calls++; next(c) })(c)
		return w
	}
	ok := func(c *gin.Context) { c.Status(http.StatusOK) }
	served := serve(target.Id, 8, "/v1/chat/completions", func(c *gin.Context) {
		c.SSEvent("message", "hello")
		c.Writer.Flush()
		denied := httptest.NewRecorder()
		duplicate, _ := gin.CreateTestContext(denied)
		duplicate.Request = httptest.NewRequest("POST", "/v1/messages", strings.NewReader(`{"model":"demo"}`))
		duplicate.Set("id", target.Id)
		duplicate.Set("token_id", 9)
		middleware.Distribute()(duplicate)
		assert.True(t, duplicate.IsAborted())
		assert.Equal(t, http.StatusTooManyRequests, denied.Code)
		assert.Equal(t, "1", denied.Header().Get("Retry-After"))
		assert.Contains(t, denied.Body.String(), "user_concurrency_limit_exceeded")
		assert.Equal(t, 1, calls)
		assert.Equal(t, http.StatusOK, serve(target.Id+1, 9, "/v1/responses", ok).Code)
	})
	assert.Equal(t, http.StatusOK, served.Code)
	assert.Equal(t, http.StatusOK, serve(target.Id, 9, "/v1/responses", ok).Code)
	assert.Equal(t, 3, calls)
	proof = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	cleared := update(common.RoleRootUser, `{"home":0}`, proof)
	require.NoError(t, common.Unmarshal(cleared.Body.Bytes(), &result))
	require.True(t, result.Success)
	assert.Equal(t, map[string]int{"edge-a": 2}, model.UserConcurrencyLimits(target.Id))
	assert.Zero(t, model.UserConcurrencyLimit(target.Id, "home"))
	reloaded, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, target.AuthVersion, reloaded.AuthVersion)
	assert.Equal(t, target.Quota, reloaded.Quota)
}

func TestAdminUserChannelDailyLimits(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.CasbinRule{}, &model.AuthzRole{}, &model.Channel{}, &model.UserDailyQuota{}, &model.DailyQuotaChannelUsage{}, &model.DailyQuotaHistoryState{}))
	require.NoError(t, authz.Init(model.DB))
	t.Setenv("SATELLITE_ROLE", "primary")
	a, b := model.Channel{Name: "first", Key: "confidential-key-a"}, model.Channel{Name: "second", Key: "confidential-key-b"}
	require.NoError(t, model.DB.Create(&a).Error)
	require.NoError(t, model.DB.Create(&b).Error)
	t.Cleanup(func() {
		require.NoError(t, model.DB.Model(&model.Option{}).Where(&model.Option{Key: "UserChannelDailyLimits"}).Update("value", "{}").Error)
		require.NoError(t, model.PublishChannelDailyLimits())
	})
	issue := func(uid int) string {
		op := service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, uid))}
		return issueSecurityEnrollmentProof(t, identity, op, service.VerificationMethodPassword)
	}
	update := func(role int, limits, proof string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","channel_daily_limits":%s}`, target.Id, limits)
		return adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, role, nil, UpdateUser)
	}
	first := fmt.Sprintf(`{"%d":300}`, a.Id)
	require.Equal(t, http.StatusForbidden, update(common.RoleRootUser, first, "").Code)
	require.Equal(t, http.StatusForbidden, update(common.RoleRootUser, first, issue(target.Id+1)).Code)
	var response struct {
		Success bool `json:"success"`
	}
	proof := issue(target.Id)
	for _, bad := range []string{`{}`, `{"0":1}`, `{"02":3}`, `{"1":null}`, `{"1":-1}`, `{"1":1.25}`, `{"1":9007199254740992}`} {
		require.NoError(t, common.Unmarshal(update(common.RoleRootUser, bad, proof).Body.Bytes(), &response))
		assert.False(t, response.Success, bad)
	}
	require.NoError(t, common.Unmarshal(update(common.RoleAdminUser, first, proof).Body.Bytes(), &response))
	assert.False(t, response.Success)
	assert.Zero(t, model.UserChannelDailyLimit(target.Id, a.Id))
	require.NoError(t, common.Unmarshal(update(common.RoleRootUser, first, proof).Body.Bytes(), &response))
	require.True(t, response.Success)
	assert.Equal(t, http.StatusForbidden, update(common.RoleRootUser, first, proof).Code)
	require.NoError(t, common.Unmarshal(update(common.RoleRootUser, fmt.Sprintf(`{"%d":400}`, b.Id), issue(target.Id)).Body.Bytes(), &response))
	require.True(t, response.Success)
	require.NoError(t, common.Unmarshal(update(common.RoleRootUser, fmt.Sprintf(`{"%d":0,"99999999":10}`, a.Id), issue(target.Id)).Body.Bytes(), &response))
	assert.False(t, response.Success)
	assert.EqualValues(t, 300, model.UserChannelDailyLimit(target.Id, a.Id))
	assert.EqualValues(t, 400, model.UserChannelDailyLimit(target.Id, b.Id))
	assert.Error(t, model.UpdateOption("UserChannelDailyLimits", "{}"))
	assert.Error(t, model.UpdateOptionsBulk(map[string]string{"userchanneldailylimits": "{}"}))
	params := gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}
	for _, role := range []int{common.RoleAdminUser, common.RoleRootUser} {
		detail := adminUserRequest(http.MethodGet, "/api/user/2", "", "", identity, role, params, GetUser)
		assert.NotContains(t, detail.Body.String(), "confidential-key")
		if role == common.RoleAdminUser {
			assert.NotContains(t, detail.Body.String(), "channel_daily_quotas")
			continue
		}
		var user struct {
			Data struct {
				Channels []model.UserChannelDailyQuota `json:"channel_daily_quotas"`
			} `json:"data"`
		}
		require.NoError(t, common.Unmarshal(detail.Body.Bytes(), &user))
		assert.Contains(t, user.Data.Channels, model.UserChannelDailyQuota{ChannelID: a.Id, Name: a.Name, Limit: 300})
	}
	require.NoError(t, common.Unmarshal(update(common.RoleRootUser, fmt.Sprintf(`{"%d":0}`, a.Id), issue(target.Id)).Body.Bytes(), &response))
	require.True(t, response.Success)
	assert.Zero(t, model.UserChannelDailyLimit(target.Id, a.Id))
	assert.EqualValues(t, 400, model.UserChannelDailyLimit(target.Id, b.Id))
	assert.Zero(t, model.UserChannelDailyLimit(identity.UserID, b.Id))
}

func TestAdminMinuteBillingLimit(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.CasbinRule{}, &model.AuthzRole{}, &model.UserDailyQuota{}, &model.DailyQuotaHistoryState{}))
	require.NoError(t, authz.Init(model.DB))
	submit := func(role int, value, proof string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","minute_billing_limit":%s}`, target.Id, value)
		return adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, role, nil, UpdateUser)
	}
	operation := service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, target.Id))}
	require.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, "12500", "").Code)
	proof := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	var result struct {
		Success bool `json:"success"`
	}
	for _, bad := range []string{"-1", "2.5", "9007199254740992", `"100"`} {
		require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, bad, proof).Body.Bytes(), &result))
		assert.False(t, result.Success)
	}
	require.NoError(t, common.Unmarshal(submit(common.RoleAdminUser, "12500", proof).Body.Bytes(), &result))
	assert.False(t, result.Success)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, "12500", proof).Body.Bytes(), &result))
	require.True(t, result.Success)
	require.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, "0", proof).Code)
	assert.Error(t, model.UpdateOption("UserMinuteBillingLimits", "{}"))
	assert.Error(t, model.UpdateOptionsBulk(map[string]string{"UserMinuteBillingLimits": "{}"}))
	for _, role := range []int{common.RoleAdminUser, common.RoleRootUser} {
		var detail struct {
			Data struct {
				Limit *int64 `json:"minute_billing_limit"`
			} `json:"data"`
		}
		resp := adminUserRequest(http.MethodGet, "/api/user/2", "", "", identity, role, gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}, GetUser)
		require.NoError(t, common.Unmarshal(resp.Body.Bytes(), &detail))
		if role == common.RoleRootUser {
			require.NotNil(t, detail.Data.Limit)
			assert.Equal(t, int64(12500), *detail.Data.Limit)
		} else {
			assert.Nil(t, detail.Data.Limit)
		}
	}
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, model.MarkDailyQuotaProjectionReady(t.Context()))
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		budget := model.UserDailyQuota{UserID: target.Id, Day: model.DailyQuotaDay(time.Now().Unix()), Used: 200000, Reserved: 90000}
		require.NoError(t, model.DB.Create(&budget).Error)
		service.StartMinuteBillingLimits(ctx)
		synctest.Wait()
		calls := 0
		request := func(id, token int, method string) *httptest.ResponseRecorder {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(method, "/v1/responses", nil)
			c.Set("id", id)
			c.Set("token_id", token)
			middleware.WithUserQoS(func(c *gin.Context) { calls++; c.Status(http.StatusOK) })(c)
			return w
		}
		assert.Equal(t, http.StatusOK, request(target.Id, 5, "POST").Code)
		require.NoError(t, model.DB.Model(&budget).Update("used", 210000).Error)
		time.Sleep(50 * time.Second) // First charge at t=1, second at t=51.
		synctest.Wait()
		assert.Equal(t, http.StatusOK, request(target.Id, 5, "POST").Code)
		require.NoError(t, model.DB.Model(&budget).Update("used", 212500).Error)
		time.Sleep(time.Second)
		synctest.Wait()
		for _, token := range []int{5, 6} {
			w := request(target.Id, token, "POST")
			require.Equal(t, http.StatusTooManyRequests, w.Code)
			assert.Contains(t, w.Body.String(), "user_minute_billing_limit_exceeded")
			assert.Equal(t, "1", w.Header().Get("Retry-After"))
		}
		assert.Equal(t, 2, calls)
		assert.Equal(t, http.StatusOK, request(target.Id+1, 6, "POST").Code)
		assert.Equal(t, http.StatusOK, request(target.Id, 5, "GET").Code)
		time.Sleep(9 * time.Second)
		synctest.Wait()
		assert.Equal(t, http.StatusTooManyRequests, request(target.Id, 5, "POST").Code, "a calendar minute boundary cannot reset spend")
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Equal(t, http.StatusOK, request(target.Id, 6, "POST").Code, "the first charge aged out ten seconds after the rejection")
	})
	clear := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, "0", clear).Body.Bytes(), &result))
	require.True(t, result.Success)
	assert.Zero(t, model.UserMinuteBillingLimit(target.Id))
	unchanged, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, target.Quota, unchanged.Quota)
	assert.Equal(t, target.DailyQuotaLimit, unchanged.DailyQuotaLimit)
	assert.Equal(t, target.AuthVersion, unchanged.AuthVersion)
}

func TestAdminDailyPacing(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.CasbinRule{}, &model.AuthzRole{}, &model.UserDailyQuota{}, &model.DailyQuotaHistoryState{}, &model.QuotaData{}))
	require.NoError(t, authz.Init(model.DB))
	operation := service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, target.Id))}
	submit := func(role int, fields, proof string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default",%s}`, target.Id, fields)
		return adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, role, nil, UpdateUser)
	}
	const enable = `"minute_billing_dynamic":true,"minute_billing_limit":5,"daily_quota_limit":1440000`
	assert.Error(t, model.UpdateOption("UserMinuteBillingPacing", "{}"))
	assert.Error(t, model.UpdateOptionsBulk(map[string]string{"UserMinuteBillingPacing": "{}"}))
	assert.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, enable, "").Code)
	proof := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	var result struct {
		Success bool `json:"success"`
	}
	require.NoError(t, common.Unmarshal(submit(common.RoleAdminUser, enable, proof).Body.Bytes(), &result))
	require.False(t, result.Success)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, `"minute_billing_dynamic":true`, proof).Body.Bytes(), &result))
	require.False(t, result.Success, "a daily budget is required")
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, enable, proof).Body.Bytes(), &result))
	require.True(t, result.Success)
	require.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, `"minute_billing_dynamic":false`, proof).Code)
	require.NoError(t, common.Unmarshal(submit(common.RoleAdminUser, `"daily_quota_limit":0`, "").Body.Bytes(), &result))
	assert.False(t, result.Success, "the daily limit cannot be used to bypass a protected pacing setting")
	assert.Equal(t, http.StatusForbidden, submit(common.RoleRootUser, `"daily_quota_limit":12345`, "").Code)
	budgetProof := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, `"daily_quota_limit":2880000`, budgetProof).Body.Bytes(), &result))
	require.True(t, result.Success)
	assert.EqualValues(t, 2880000, model.UserMinuteBillingPace(target.Id).Daily)
	require.NoError(t, model.MarkDailyQuotaProjectionReady(t.Context()))
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		day := model.DailyQuotaDay(time.Now().Unix())
		cost := model.UserDailyQuota{UserID: target.Id, Day: day}
		require.NoError(t, model.DB.Create(&cost).Error)
		service.StartMinuteBillingLimits(ctx)
		synctest.Wait()
		usage := service.CurrentMinuteBillingUsage(target.Id)
		require.NotNil(t, usage)
		require.Greater(t, usage.Target, int64(5))
		for _, role := range []int{common.RoleAdminUser, common.RoleRootUser} {
			var detail struct {
				Success bool `json:"success"`
				Data    struct {
					Enabled *bool                       `json:"minute_billing_dynamic"`
					Usage   *service.MinuteBillingUsage `json:"minute_billing_usage"`
				} `json:"data"`
			}
			resp := adminUserRequest(http.MethodGet, "/api/user/2", "", "", identity, role, gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}, GetUser)
			require.NoError(t, common.Unmarshal(resp.Body.Bytes(), &detail))
			require.True(t, detail.Success)
			if role == common.RoleRootUser {
				require.NotNil(t, detail.Data.Enabled)
				assert.True(t, *detail.Data.Enabled)
				assert.Equal(t, usage, detail.Data.Usage)
			} else {
				assert.Nil(t, detail.Data.Enabled)
				assert.Nil(t, detail.Data.Usage)
			}
		}
		request := func(charge int64) *httptest.ResponseRecorder {
			out := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(out)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			c.Set("id", target.Id)
			middleware.WithUserQoS(func(c *gin.Context) {
				info := relaycommon.GenRelayInfoClaude(c, nil)
				require.NotNil(t, info.PacedSpend)
				info.PacedSpend.Store(charge)
				c.Status(http.StatusOK)
			})(c)
			return out
		}
		require.NoError(t, model.DB.Model(&cost).Update("used", 6).Error)
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Equal(t, http.StatusOK, request(0).Code, "the fixed cap is inactive")
		require.NoError(t, model.DB.Model(&cost).Update("used", usage.Target*2).Error)
		time.Sleep(time.Second)
		synctest.Wait()
		assert.Equal(t, http.StatusOK, request(50).Code, "the rolling total is reported but never freezes dynamic admission")
		assert.Equal(t, http.StatusOK, request(50).Code)
		assert.Equal(t, http.StatusOK, request(50).Code)
		w := request(50)
		assert.Equal(t, http.StatusTooManyRequests, w.Code)
		assert.Equal(t, "1", w.Header().Get("Retry-After"))
		assert.Contains(t, w.Body.String(), "user_minute_billing_limit_exceeded")
		time.Sleep(2 * time.Second)
		synctest.Wait()
		assert.Equal(t, http.StatusOK, request(50).Code, "the next credits arrive without waiting for the minute to expire")
	})
	clear := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, `"minute_billing_dynamic":false,"daily_quota_limit":0`, clear).Body.Bytes(), &result))
	require.True(t, result.Success)
	assert.Zero(t, model.UserMinuteBillingPace(target.Id).Daily)
	assert.EqualValues(t, 5, model.UserMinuteBillingLimit(target.Id))
	clear = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	require.NoError(t, common.Unmarshal(submit(common.RoleRootUser, `"minute_billing_limit":0`, clear).Body.Bytes(), &result))
	require.True(t, result.Success)
}

func TestSelfMinutePacing(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	t.Setenv("SATELLITE_SYNC_NODES", `{"east":"fixture","west":"fixture"}`)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.UserDailyQuota{}, &model.DailyQuotaHistoryState{}, &model.CasbinRule{}, &model.AuthzRole{}))
	require.NoError(t, authz.Init(model.DB))
	require.NoError(t, model.MarkDailyQuotaProjectionReady(t.Context()))
	require.NoError(t, model.PublishMinuteBillingLimits())
	const path = "/api/user/self/minute-billing"
	const on = `{"minute_billing_dynamic":true}`
	const off = `{"minute_billing_dynamic":false}`
	read := func() *bool {
		t.Helper()
		res := securityEnrollmentRequest(http.MethodGet, "/api/user/self", "", "", identity, GetSelf)
		var result struct {
			Success bool `json:"success"`
			Data    struct {
				Enabled *bool `json:"minute_billing_dynamic"`
			} `json:"data"`
		}
		require.NoError(t, common.Unmarshal(res.Body.Bytes(), &result))
		require.True(t, result.Success)
		return result.Data.Enabled
	}
	write := func(body string, want int) {
		t.Helper()
		res := securityEnrollmentRequest(http.MethodPut, path, body, "", identity, UpdateSelfMinuteBilling)
		require.Equal(t, want, res.Code, res.Body.String())
		var result struct {
			Success bool `json:"success"`
		}
		require.NoError(t, common.Unmarshal(res.Body.Bytes(), &result))
		assert.Equal(t, want == http.StatusOK, result.Success)
	}
	require.Nil(t, read(), "unlimited accounts do not receive the option")
	write(on, http.StatusForbidden)
	require.NoError(t, model.DB.Model(user).Update("daily_quota_limit", 20000).Error)
	require.NoError(t, model.DB.Transaction(func(tx *gorm.DB) error {
		return model.UpdateMinuteBillingLimitWithTx(tx, user.Id, 500)
	}))
	t.Cleanup(func() {
		require.NoError(t, model.DB.Transaction(func(tx *gorm.DB) error {
			return model.UpdateMinuteBillingLimitWithTx(tx, user.Id, 0)
		}))
		require.NoError(t, model.PublishMinuteBillingLimits())
	})
	require.NoError(t, model.PublishMinuteBillingLimits())
	require.Equal(t, new(false), read())
	for _, bad := range []string{`{}`, `{"minute_billing_dynamic":null}`, `{"minute_billing_dynamic":"true"}`,
		`{"minute_billing_dynamic":true,"user_id":2}`, `{"minute_billing_dynamic":true,"daily_quota_limit":1}`,
		`{"minute_billing_dynamic":true,"minute_billing_limit":0}`, on + off} {
		write(bad, http.StatusBadRequest)
	}
	noSession := identity
	noSession.SessionID = ""
	assert.Equal(t, http.StatusForbidden, securityEnrollmentRequest(http.MethodPut, path, on, "", noSession, UpdateSelfMinuteBilling).Code)
	crossSite := securityEnrollmentRequest(http.MethodPut, path, on, "", identity, func(c *gin.Context) {
		c.Request.Header.Set("Sec-Fetch-Site", "cross-site")
		UpdateSelfMinuteBilling(c)
	})
	assert.Equal(t, http.StatusForbidden, crossSite.Code)
	assert.Zero(t, model.UserMinuteBillingPace(user.Id).Daily)
	write(on, http.StatusOK)
	write(on, http.StatusOK)
	require.Equal(t, new(true), read())
	assert.EqualValues(t, 500, model.UserMinuteBillingLimit(user.Id), "pacing suspends the cap without deleting it")
	plan := model.UserMinuteBillingPace(user.Id)
	assert.EqualValues(t, 20000, plan.Daily)
	assert.Equal(t, 3, plan.Nodes)
	t.Setenv("SATELLITE_ROLE", "satellite")
	assert.Nil(t, read())
	write(off, http.StatusForbidden)
	t.Setenv("SATELLITE_ROLE", "primary")
	require.Equal(t, new(true), read())
	write(off, http.StatusOK)
	require.Equal(t, new(false), read())
	assert.EqualValues(t, 500, model.UserMinuteBillingLimit(user.Id))
	var after model.User
	require.NoError(t, model.DB.First(&after, user.Id).Error)
	assert.Equal(t, 20000, after.DailyQuotaLimit)
	assert.Equal(t, user.Quota, after.Quota)
	assert.Equal(t, user.AuthVersion, after.AuthVersion)
	require.NoError(t, model.DB.Model(user).Update("daily_quota_limit", 0).Error)
	write(on, http.StatusForbidden)
	write(off, http.StatusForbidden)
	assert.Nil(t, read(), "a stale tab cannot re-enable a removed budget")
}

func TestAdminUserGroupAccess(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	policy := ratio_setting.GetGroupRatioSetting().UserAllowedGroups
	previousPolicy, previousRatios := policy.MarshalJSONString(), ratio_setting.GroupRatio2JSONString()
	previousOptions := common.OptionMap
	common.OptionMap = make(map[string]string)
	t.Cleanup(func() {
		common.OptionMap = previousOptions
		require.NoError(t, policy.UnmarshalJSON([]byte(previousPolicy)))
		require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(previousRatios))
	})
	require.NoError(t, ratio_setting.UpdateGroupRatioByJSONString(`{"default":1,"vip":1,"svip":1}`))
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}, &model.CasbinRule{}, &model.AuthzRole{}))
	require.NoError(t, authz.Init(model.DB))
	require.NoError(t, model.UpdateOption(ratio_setting.UserAllowedGroupsOption, fmt.Sprintf(`{"%d":["vip"],"9999":["svip"]}`, target.Id)))
	require.NoError(t, model.DB.Model(target).Update("daily_quota_limit", 123).Error)
	bundle, err := service.CreateLoginSession(target.Id, "password", "127.0.0.1", "managed-session")
	require.NoError(t, err)
	targetIdentity, err := service.ParseAccessToken(bundle.AccessToken)
	require.NoError(t, err)
	params := gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}
	for _, role := range []int{common.RoleRootUser, common.RoleAdminUser} {
		response := adminUserRequest(http.MethodGet, "/api/user/2", "", "", identity, role, params, GetUser)
		var detail struct {
			Success bool `json:"success"`
			Data    struct {
				GroupAccess *model.UserGroupAccess `json:"group_access"`
			} `json:"data"`
		}
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &detail))
		require.True(t, detail.Success, response.Body.String())
		if role == common.RoleRootUser {
			require.NotNil(t, detail.Data.GroupAccess)
			assert.Equal(t, model.UserGroupAccess{Mode: "restricted", Groups: []string{"vip"}}, *detail.Data.GroupAccess)
		} else {
			assert.Nil(t, detail.Data.GroupAccess, "only root receives the editable account policy")
		}
	}
	body := fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","group_access":{"mode":"restricted","groups":[" svip ","default","default"]}}`, target.Id)
	var result securityEnrollmentResponse
	for _, role := range []int{common.RoleRootUser, common.RoleAdminUser, common.RoleCommonUser} {
		response := adminUserRequest(http.MethodPut, "/api/user/", body, "", identity, role, nil, UpdateUser)
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
		assert.False(t, result.Success)
		if role == common.RoleRootUser {
			assert.Equal(t, http.StatusForbidden, response.Code)
		}
		assert.True(t, service.AccountGroupAllowed(target.Id, "vip"))
	}
	for _, invalid := range []string{`{}`, `{"mode":"restricted"}`, `{"mode":"restricted","groups":null}`, `{"mode":"inherit","groups":["default"]}`, `{"mode":"restricted","groups":["auto"]}`, `{"mode":"restricted","groups":["unknown-group"]}`, `{"mode":"restricted","groups":[" "]}`} {
		response := adminUserRequest(http.MethodPut, "/api/user/", fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","group_access":%s}`, target.Id, invalid), "", identity, common.RoleRootUser, nil, UpdateUser)
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
		assert.False(t, result.Success, invalid)
		assert.True(t, service.AccountGroupAllowed(target.Id, "vip"))
	}
	operation := service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, target.Id))}
	expired := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	require.NoError(t, model.DB.Model(&model.AuthFlow{}).Where("purpose = ?", model.AuthFlowPurposeSecurityProof).Update("expires_at", time.Now().Add(-time.Minute)).Error)
	response := adminUserRequest(http.MethodPut, "/api/user/", body, expired, identity, common.RoleRootUser, nil, UpdateUser)
	assert.Equal(t, http.StatusForbidden, response.Code)
	wrongTarget := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopeAdminUserUpdate, Context: []byte(`{"user_id":9999}`)}, service.VerificationMethodPassword)
	response = adminUserRequest(http.MethodPut, "/api/user/", body, wrongTarget, identity, common.RoleRootUser, nil, UpdateUser)
	assert.Equal(t, http.StatusForbidden, response.Code)
	assert.True(t, service.AccountGroupAllowed(target.Id, "vip"))

	proof := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	response = adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, common.RoleRootUser, nil, UpdateUser)
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	assert.True(t, service.AccountGroupAllowed(target.Id, "default"))
	assert.False(t, service.AccountGroupAllowed(target.Id, "vip"))
	assert.True(t, service.AccountGroupAllowed(9999, "svip"))
	assert.False(t, service.AccountGroupAllowed(9999, "default"))
	var persisted model.Option
	require.NoError(t, model.DB.Where(&model.Option{Key: ratio_setting.UserAllowedGroupsOption}).First(&persisted).Error)
	assert.JSONEq(t, fmt.Sprintf(`{"%d":["default","svip"],"9999":["svip"]}`, target.Id), persisted.Value)
	stored, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Greater(t, stored.AuthVersion, target.AuthVersion)
	assert.Equal(t, 123, stored.DailyQuotaLimit, "permission edits preserve the separately managed daily limit")
	_, _, err = service.ValidateLoginSession(targetIdentity)
	assert.ErrorIs(t, err, service.ErrLoginSessionRevoked)
	response = adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, common.RoleRootUser, nil, UpdateUser)
	assert.Equal(t, http.StatusForbidden, response.Code, "the proof cannot be replayed")

	// No-op and ordinary profile edits must not erase restrictions or revoke again.
	proof = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	response = adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, common.RoleRootUser, nil, UpdateUser)
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	for _, omitted := range []string{"", `,"group_access":null`} {
		response = adminUserRequest(http.MethodPut, "/api/user/", fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","display_name":"Renamed"%s}`, target.Id, omitted), "", identity, common.RoleRootUser, nil, UpdateUser)
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
		require.True(t, result.Success, response.Body.String())
	}
	unchanged, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, stored.AuthVersion, unchanged.AuthVersion)
	assert.Equal(t, 123, unchanged.DailyQuotaLimit)
	assert.False(t, service.AccountGroupAllowed(target.Id, "vip"))

	rollback := errors.New("rollback group access")
	err = model.DB.Transaction(func(tx *gorm.DB) error {
		if err := tx.Model(&model.User{}).Where("id = ?", target.Id).Update("display_name", "rolled-back").Error; err != nil {
			return err
		}
		changed, err := model.UpdateUserGroupAccessWithTx(tx, target.Id, model.UserGroupAccess{Mode: "restricted", Groups: []string{}})
		if err != nil {
			return err
		}
		assert.True(t, changed)
		return rollback
	})
	require.ErrorIs(t, err, rollback)
	var afterRollback model.Option
	require.NoError(t, model.DB.Where(&model.Option{Key: persisted.Key}).First(&afterRollback).Error)
	assert.Equal(t, persisted.Value, afterRollback.Value)
	unchanged, err = model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, "Renamed", unchanged.DisplayName)
	assert.True(t, service.AccountGroupAllowed(target.Id, "default"))

	for _, mode := range []string{"restricted", "inherit"} {
		proof = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
		body = fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","group_access":{"mode":%q,"groups":[]}}`, target.Id, mode)
		response = adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, common.RoleRootUser, nil, UpdateUser)
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
		require.True(t, result.Success, response.Body.String())
		assert.Equal(t, mode == "inherit", service.AccountGroupAllowed(target.Id, "default"))
		assert.Equal(t, mode == "restricted", service.HasAccountGroupRestriction(target.Id))
		assert.True(t, service.AccountGroupAllowed(9999, "svip"))
	}

	// A failed postcommit publication must not skip session invalidation, and
	// retrying the already committed policy must repair its local publication.
	bundle, err = service.CreateLoginSession(target.Id, "password", "127.0.0.1", "before-publication-failure")
	require.NoError(t, err)
	targetIdentity, err = service.ParseAccessToken(bundle.AccessToken)
	require.NoError(t, err)
	require.NoError(t, model.DB.Callback().Query().Before("gorm:query").Register("test:group-publication-failure", func(tx *gorm.DB) {
		if tx.Statement.Table == "options" && tx.Statement.ConnPool == model.DB.ConnPool {
			tx.AddError(errors.New("group publication unavailable"))
		}
	}))
	t.Cleanup(func() { _ = model.DB.Callback().Query().Remove("test:group-publication-failure") })
	proof = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	body = fmt.Sprintf(`{"id":%d,"username":"managed-user","group":"default","group_access":{"mode":"restricted","groups":["default"]}}`, target.Id)
	response = adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, common.RoleRootUser, nil, UpdateUser)
	require.NoError(t, model.DB.Callback().Query().Remove("test:group-publication-failure"))
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	assert.False(t, result.Success)
	_, _, err = service.ValidateLoginSession(targetIdentity)
	assert.ErrorIs(t, err, service.ErrLoginSessionRevoked)
	assert.False(t, service.HasAccountGroupRestriction(target.Id), "the injected publication failure left the previous local snapshot")
	proof = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
	response = adminUserRequest(http.MethodPut, "/api/user/", body, proof, identity, common.RoleRootUser, nil, UpdateUser)
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	assert.True(t, service.HasAccountGroupRestriction(target.Id))
	assert.False(t, service.AccountGroupAllowed(target.Id, "vip"))
}

func TestAdminUserGroupAccessConcurrentOptionMerge(t *testing.T) {
	setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}))
	start := make(chan struct{})
	results := make(chan error, 2)
	for _, userID := range []int{101, 102} {
		go func() {
			<-start
			results <- model.DB.Transaction(func(tx *gorm.DB) error {
				_, err := model.UpdateUserGroupAccessWithTx(tx, userID, model.UserGroupAccess{Mode: "restricted", Groups: []string{"default"}})
				return err
			})
		}()
	}
	close(start)
	for range 2 {
		assert.NoError(t, <-results)
	}
	var persisted model.Option
	require.NoError(t, model.DB.Where(&model.Option{Key: ratio_setting.UserAllowedGroupsOption}).First(&persisted).Error)
	assert.JSONEq(t, `{"101":["default"],"102":["default"]}`, persisted.Value, "concurrent first writes preserve both account policies")
}

func TestCreateUserRejectsNonStandardRole(t *testing.T) {
	_, identity, _ := setupAdminUserTest(t)
	for i, test := range []struct {
		name         string
		role         int
		operatorRole int
	}{
		{"between common and admin", 5, common.RoleAdminUser},
		{"negative", -1, common.RoleAdminUser},
		{"between admin and root", 99, common.RoleRootUser},
	} {
		t.Run(test.name, func(t *testing.T) {
			username := fmt.Sprintf("odd-role-%d", i)
			body := fmt.Sprintf(`{"username":%q,"password":"member-password-1","role":%d}`, username, test.role)
			response := adminUserRequest(http.MethodPost, "/api/user/", body, "", identity, test.operatorRole, nil, CreateUser)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, http.StatusOK, response.Code)
			assert.False(t, result.Success)
			assert.Empty(t, result.Code)
			var count int64
			require.NoError(t, model.DB.Model(&model.User{}).Where("username = ?", username).Count(&count).Error)
			assert.Zero(t, count)
		})
	}
}

func TestAdminUserProofIsBoundToTargetAndActionAndConsumedOnce(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	other := &model.User{Username: "other-user", Password: target.Password, Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1, AffCode: "other-aff"}
	require.NoError(t, model.DB.Create(other).Error)
	disableTarget := service.VerificationOperation{Scope: service.VerificationScopeAdminUserManage, Context: []byte(fmt.Sprintf(`{"user_id":%d,"action":"disable"}`, target.Id))}
	proof := issueSecurityEnrollmentProof(t, identity, disableTarget, service.VerificationMethodPassword)

	for _, test := range []struct {
		name, body, code string
		params           gin.Params
		handler          gin.HandlerFunc
	}{
		{"different action", fmt.Sprintf(`{"id":%d,"action":"enable"}`, target.Id), "SECURITY_PROOF_CONTEXT_MISMATCH", nil, ManageUser},
		{"different user", fmt.Sprintf(`{"id":%d,"action":"disable"}`, other.Id), "SECURITY_PROOF_CONTEXT_MISMATCH", nil, ManageUser},
		{"different scope", "", "SECURITY_PROOF_SCOPE_MISMATCH", gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}}, DeleteUser},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := adminUserRequest(http.MethodPost, "/api/user/manage", test.body, proof, identity, common.RoleRootUser, test.params, test.handler)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, http.StatusForbidden, response.Code)
			assert.Equal(t, test.code, result.Code)
		})
	}
	for _, id := range []int{target.Id, other.Id} {
		stored, err := model.GetUserById(id, false)
		require.NoError(t, err)
		assert.Equal(t, common.UserStatusEnabled, stored.Status)
	}

	response := adminUserRequest(http.MethodPost, "/api/user/manage", fmt.Sprintf(`{"id":%d,"action":"disable"}`, target.Id), proof, identity, common.RoleRootUser, nil, ManageUser)
	var result securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	stored, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, common.UserStatusDisabled, stored.Status)
	var audit model.AuditLog
	require.NoError(t, model.LOG_DB.Where("action = ?", "user.manage").Last(&audit).Error)
	require.NotNil(t, audit.Other.Op)
	verificationMethod, err := common.Marshal(audit.Other.Op.Params["verification_method"])
	require.NoError(t, err)
	assert.JSONEq(t, `"password"`, string(verificationMethod))
	targetUserID, err := common.Marshal(audit.Other.Op.Params["target_user_id"])
	require.NoError(t, err)
	assert.JSONEq(t, fmt.Sprint(target.Id), string(targetUserID))
	auditJSON, err := common.Marshal(audit)
	require.NoError(t, err)
	assert.NotContains(t, string(auditJSON), proof)

	response = adminUserRequest(http.MethodPost, "/api/user/manage", fmt.Sprintf(`{"id":%d,"action":"disable"}`, target.Id), proof, identity, common.RoleRootUser, nil, ManageUser)
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	assert.Equal(t, http.StatusForbidden, response.Code)
	assert.Equal(t, "SECURITY_PROOF_CONSUMED", result.Code)
}

func TestAdminUserBindingProofDistinguishesBuiltInAndCustomBindings(t *testing.T) {
	_, identity, target := setupAdminUserTest(t)
	require.NoError(t, model.DB.Create(&model.UserOAuthBinding{UserId: target.Id, ProviderId: 7, ProviderUserId: "provider-user"}).Error)
	custom := service.VerificationOperation{Scope: service.VerificationScopeAdminUserBindingClear, Context: []byte(fmt.Sprintf(`{"user_id":%d,"provider_id":7}`, target.Id))}
	proof := issueSecurityEnrollmentProof(t, identity, custom, service.VerificationMethodPassword)
	params := gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}, {Key: "binding_type", Value: "github"}}
	response := adminUserRequest(http.MethodDelete, "/api/user/:id/bindings/:binding_type", "", proof, identity, common.RoleRootUser, params, AdminClearUserBinding)
	var result securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	assert.Equal(t, "SECURITY_PROOF_CONTEXT_MISMATCH", result.Code)
	stored, err := model.GetUserById(target.Id, false)
	require.NoError(t, err)
	assert.Equal(t, "managed-github", stored.GitHubId)

	params = gin.Params{{Key: "id", Value: fmt.Sprint(target.Id)}, {Key: "provider_id", Value: "7"}}
	response = adminUserRequest(http.MethodDelete, "/api/user/:id/oauth/bindings/:provider_id", "", proof, identity, common.RoleRootUser, params, UnbindCustomOAuthByAdmin)
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	bindings, err := model.GetUserOAuthBindingsByUserId(target.Id)
	require.NoError(t, err)
	assert.Empty(t, bindings)
	var audit model.AuditLog
	require.NoError(t, model.LOG_DB.Where("action = ?", "user.binding_clear").Last(&audit).Error)
	require.NotNil(t, audit.Other.Op)
	providerID, err := common.Marshal(audit.Other.Op.Params["provider_id"])
	require.NoError(t, err)
	assert.JSONEq(t, "7", string(providerID))
}

func TestAdminUserVerificationPolicy(t *testing.T) {
	t.Run("requires an administrator", func(t *testing.T) {
		_, identity := setupSecurityEnrollmentTest(t)
		_, err := service.GetVerificationRequirements(identity, service.VerificationScopeAdminUserDelete)
		assert.ErrorIs(t, err, service.ErrVerificationForbidden)
	})
	t.Run("falls back to the password without a second factor", func(t *testing.T) {
		_, identity, _ := setupAdminUserTest(t)
		requirements, err := service.GetVerificationRequirements(identity, service.VerificationScopeAdminUserDelete)
		require.NoError(t, err)
		assert.Equal(t, []service.VerificationMethodOption{{Method: service.VerificationMethodPassword, Available: true}}, requirements.Methods)
	})
	t.Run("prefers an enrolled second factor", func(t *testing.T) {
		operator, identity, _ := setupAdminUserTest(t)
		require.NoError(t, model.DB.Create(&model.TwoFA{UserId: operator.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
		requirements, err := service.GetVerificationRequirements(identity, service.VerificationScopeAdminUserManage)
		require.NoError(t, err)
		assert.Equal(t, []service.VerificationMethodOption{{Method: service.VerificationMethodTwoFA, Available: true}}, requirements.Methods)
	})
	t.Run("a legacy token cannot present a proof", func(t *testing.T) {
		operator, identity, target := setupAdminUserTest(t)
		require.NoError(t, model.DB.Model(operator).Update("access_token", "legacy-admin-token").Error)
		proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopeAdminUserDelete, Context: []byte(fmt.Sprintf(`{"user_id":%d}`, target.Id))}, service.VerificationMethodPassword)
		response := accessTokenRequest(newAccessTokenTestRouter(), http.MethodDelete, fmt.Sprintf("/api/user/%d", target.Id), "legacy-admin-token", proof, "")
		assert.Equal(t, http.StatusForbidden, response.Code)
		assert.Equal(t, "SECURITY_PROOF_INVALID", decodeSecurityEnrollmentResponse(t, response).Code)
		_, err := model.GetUserById(target.Id, false)
		assert.NoError(t, err)
	})
	t.Run("a user:write token completes the deletion on its own proof", func(t *testing.T) {
		operator, _, target := setupAdminUserTest(t)
		require.NoError(t, model.DB.AutoMigrate(&model.ExternalIdentityClaim{}, &model.Token{}))
		raw, _ := createScopedAccessToken(t, operator.Id, 0, "user:write")
		router := newAccessTokenTestRouter()
		response := accessTokenRequest(router, http.MethodPost, "/api/verify", raw, "", fmt.Sprintf(`{"scope":"admin.user.delete","method":"password","password":"enrollment-password","context":{"user_id":%d}}`, target.Id))
		body := decodeSecurityEnrollmentResponse(t, response)
		require.True(t, body.Success, body.Message)
		var proof service.SecurityProof
		require.NoError(t, common.Unmarshal(body.Data, &proof))

		response = accessTokenRequest(router, http.MethodDelete, fmt.Sprintf("/api/user/%d", target.Id), raw, proof.ProofToken, "")
		body = decodeSecurityEnrollmentResponse(t, response)
		require.True(t, body.Success, body.Message)
		_, err := model.GetUserById(target.Id, true)
		assert.Error(t, err)
		var audit model.AuditLog
		require.NoError(t, model.LOG_DB.Where("action = ?", "user.delete").Last(&audit).Error)
		assert.Equal(t, "access_token", audit.AuthMethod)
		auditJSON, err := common.Marshal(audit)
		require.NoError(t, err)
		for _, secret := range []string{raw, proof.ProofToken, "enrollment-password"} {
			assert.NotContains(t, string(auditJSON), secret)
		}
	})
	t.Run("a user:read token cannot obtain a proof", func(t *testing.T) {
		operator, _, target := setupAdminUserTest(t)
		raw, _ := createScopedAccessToken(t, operator.Id, 0, "user:read")
		response := accessTokenRequest(newAccessTokenTestRouter(), http.MethodPost, "/api/verify", raw, "", fmt.Sprintf(`{"scope":"admin.user.delete","method":"password","password":"enrollment-password","context":{"user_id":%d}}`, target.Id))
		assert.Equal(t, http.StatusForbidden, response.Code)
		assert.Equal(t, "SECURITY_ACTION_FORBIDDEN", decodeSecurityEnrollmentResponse(t, response).Code)
		var flows int64
		require.NoError(t, model.DB.Model(&model.AuthFlow{}).Count(&flows).Error)
		assert.Zero(t, flows)
	})
}
