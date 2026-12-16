package controller

import (
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type operationsForwardedRequest struct {
	Method, URI, Authorization, Proof string
	Body                              map[string]any
}

type operationsTestFixture struct {
	user     *model.User
	identity service.AuthIdentity
	token    string
	router   *gin.Engine
	requests chan operationsForwardedRequest
	replies  chan string
}

func setupOperationsTest(t *testing.T) *operationsTestFixture {
	t.Helper()
	user, _ := setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.Model(user).Update("role", common.RoleRootUser).Error)
	require.NoError(t, model.PublishUserAuthCache(user.Id))
	previousPasswordLogin := common.PasswordLoginEnabled
	common.PasswordLoginEnabled = true
	t.Cleanup(func() { common.PasswordLoginEnabled = previousPasswordLogin })
	bundle, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "operations-test")
	require.NoError(t, err)
	identity, err := service.ParseAccessToken(bundle.AccessToken)
	require.NoError(t, err)
	fixture := &operationsTestFixture{
		user: user, identity: identity, token: bundle.AccessToken,
		router: gin.New(), requests: make(chan operationsForwardedRequest, 32), replies: make(chan string, 1),
	}
	group := fixture.router.Group("/api/operations", middleware.RootAuth(), middleware.DisableCache())
	group.GET("/targets", Operations)
	group.GET("/releases", Operations)
	group.GET("/runs", Operations)
	group.GET("/runs/:id", Operations)
	group.POST("/runs", Operations)
	group.POST("/runs/:id/actions", Operations)
	// A short private path also fits the Unix-domain socket limit on Linux.
	directory, err := os.MkdirTemp("", "ops-api-")
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, os.RemoveAll(directory)) })
	socketPath := filepath.Join(directory, "runner.sock")
	listener, err := net.Listen("unix", socketPath)
	require.NoError(t, err)
	runner := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request := operationsForwardedRequest{Method: r.Method, URI: r.URL.RequestURI(), Authorization: r.Header.Get("Authorization"), Proof: r.Header.Get("X-Security-Proof")}
		if r.Method == http.MethodPost {
			if err := common.DecodeJson(r.Body, &request.Body); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		fixture.requests <- request
		w.Header().Set("Content-Type", "application/json")
		reply := `{"success":true,"data":{"accepted":true}}`
		select {
		case reply = <-fixture.replies:
		default:
		}
		_, _ = w.Write([]byte(reply))
	})}
	go func() { _ = runner.Serve(listener) }()
	operationsHTTPClient.CloseIdleConnections()
	t.Setenv("OPERATIONS_SOCKET", socketPath)
	t.Cleanup(func() {
		operationsHTTPClient.CloseIdleConnections()
		require.NoError(t, runner.Close())
	})
	return fixture
}

func (fixture *operationsTestFixture) request(method, path, token, body, proof, contentType, marker string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(method, path, strings.NewReader(body))
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", contentType)
	request.Header.Set("X-Operations-Request", marker)
	request.Header.Set("X-Security-Proof", proof)
	request.RemoteAddr = "192.0.2.20:5000"
	response := httptest.NewRecorder()
	fixture.router.ServeHTTP(response, request)
	return response
}

func TestOperationsSessionAndInputBoundary(t *testing.T) {
	fixture := setupOperationsTest(t)
	commonUser := &model.User{Username: "operations-observer", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1, AffCode: "operations-observer"}
	require.NoError(t, model.DB.Create(commonUser).Error)
	require.NoError(t, model.PublishUserAuthCache(commonUser.Id))
	commonSession, err := service.CreateLoginSession(commonUser.Id, "password", "127.0.0.1", "operations-common")
	require.NoError(t, err)
	pat, _ := createScopedAccessToken(t, fixture.user.Id, 0, "profile:read")
	legacy := "operations-legacy-token"
	require.NoError(t, model.DB.Model(fixture.user).Update("access_token", legacy).Error)
	require.False(t, model.LegacyAccessTokensRetired(time.Now().Unix()))
	for _, test := range []struct {
		name, token string
		status      int
	}{
		{"anonymous", "", http.StatusUnauthorized},
		{"common user", commonSession.AccessToken, http.StatusForbidden},
		{"scoped PAT", pat, http.StatusForbidden},
		{"legacy PAT", legacy, http.StatusForbidden},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := fixture.request(http.MethodGet, "/api/operations/targets", test.token, "", "", "application/json", "1")
			assert.Equal(t, test.status, response.Code)
			assert.Empty(t, fixture.requests)
		})
	}
	const create = `{"target_id":"lab-web","release_id":"candidate","expected_instance":"old:digest","request_id":"create-1"}`
	for _, test := range []struct {
		name, body, contentType, marker string
		status                          int
	}{
		{"missing marker", create, "application/json", "", http.StatusForbidden},
		{"simple content type", create, "text/plain", "1", http.StatusUnsupportedMediaType},
		{"actor injection", strings.TrimSuffix(create, "}") + `,"actor_id":999}`, "application/json", "1", http.StatusBadRequest},
		{"path injection", strings.TrimSuffix(create, "}") + `,"path":"/private"}`, "application/json", "1", http.StatusBadRequest},
		{"command injection", strings.TrimSuffix(create, "}") + `,"command":"stop"}`, "application/json", "1", http.StatusBadRequest},
		{"target traversal", strings.Replace(create, "lab-web", "../private", 1), "application/json", "1", http.StatusBadRequest},
		{"oversized request", strings.Repeat(" ", 4097) + create, "application/json", "1", http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := fixture.request(http.MethodPost, "/api/operations/runs", fixture.token, test.body, "", test.contentType, test.marker)
			assert.Equal(t, test.status, response.Code)
			assert.Empty(t, fixture.requests)
		})
	}
	response := fixture.request(http.MethodPost, "/api/operations/runs", fixture.token, create, "", "application/json", "1")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	require.Len(t, fixture.requests, 1)
	forwarded := <-fixture.requests
	assert.Equal(t, "/runs", forwarded.URI)
	assert.EqualValues(t, fixture.user.Id, forwarded.Body["actor_id"])
	assert.Equal(t, "lab-web", forwarded.Body["target_id"])
	assert.Len(t, forwarded.Body, 5)
	assert.Empty(t, forwarded.Authorization)
	assert.Empty(t, forwarded.Proof)
	response = fixture.request(http.MethodGet, "/api/operations/releases?target_id=lab-web&path=%2Fprivate", fixture.token, "", "", "", "")
	require.Equal(t, http.StatusOK, response.Code)
	assert.Equal(t, "/releases?target_id=lab-web", (<-fixture.requests).URI)
}

func TestOperationsProofBindingAndSingleUse(t *testing.T) {
	fixture := setupOperationsTest(t)
	const runID = "0123456789abcdef0123456789abcdef"
	const path = "/api/operations/runs/" + runID + "/actions"
	const body = `{"action":"apply","expected_revision":1,"request_id":"apply-1"}`
	context, err := common.Marshal(service.OperationsReleaseContext{RunID: runID, Action: "apply", ExpectedRevision: 1, RequestID: "apply-1"})
	require.NoError(t, err)
	operation := service.VerificationOperation{Scope: service.VerificationScopeOperationsRelease, Context: context}
	proof := issueSecurityEnrollmentProof(t, fixture.identity, operation, "password")
	otherSession, err := service.CreateLoginSession(fixture.user.Id, "password", "127.0.0.1", "operations-other")
	require.NoError(t, err)
	otherScope := issueSecurityEnrollmentProof(t, fixture.identity, service.VerificationOperation{Scope: service.VerificationScopeChannelKeyRead, Context: []byte(`{"channel_id":1}`)}, "password")
	for _, test := range []struct {
		name, path, body, proof, token, code string
	}{
		{"missing proof", path, body, "", fixture.token, "SECURITY_PROOF_REQUIRED"},
		{"different action", path, strings.Replace(body, "apply", "rollback", 1), proof, fixture.token, "SECURITY_PROOF_CONTEXT_MISMATCH"},
		{"different revision", path, strings.Replace(body, `"expected_revision":1`, `"expected_revision":2`, 1), proof, fixture.token, "SECURITY_PROOF_CONTEXT_MISMATCH"},
		{"different request", path, strings.Replace(body, "apply-1", "apply-2", 1), proof, fixture.token, "SECURITY_PROOF_CONTEXT_MISMATCH"},
		{"different run", strings.Replace(path, runID, strings.Repeat("a", 32), 1), body, proof, fixture.token, "SECURITY_PROOF_CONTEXT_MISMATCH"},
		{"different scope", path, body, otherScope, fixture.token, "SECURITY_PROOF_SCOPE_MISMATCH"},
		{"different session", path, body, proof, otherSession.AccessToken, "SECURITY_PROOF_INVALID"},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := fixture.request(http.MethodPost, test.path, test.token, test.body, test.proof, "application/json", "1")
			assert.Equal(t, http.StatusForbidden, response.Code)
			assert.Contains(t, response.Body.String(), test.code)
			assert.Empty(t, fixture.requests)
		})
	}
	response := fixture.request(http.MethodPost, path, fixture.token, body, proof, "application/json", "1")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	require.Len(t, fixture.requests, 1)
	forwarded := <-fixture.requests
	assert.EqualValues(t, fixture.user.Id, forwarded.Body["actor_id"])
	assert.Equal(t, "apply", forwarded.Body["action"])
	assert.Empty(t, forwarded.Proof, "the runner must not receive a usable security proof")
	response = fixture.request(http.MethodPost, path, fixture.token, body, proof, "application/json", "1")
	assert.Equal(t, http.StatusForbidden, response.Code)
	assert.Contains(t, response.Body.String(), "SECURITY_PROOF_CONSUMED")
	assert.Empty(t, fixture.requests)
	expired := issueSecurityEnrollmentProof(t, fixture.identity, operation, "password")
	require.NoError(t, model.DB.Model(&model.AuthFlow{}).Where("purpose = ? AND consumed_at IS NULL", model.AuthFlowPurposeSecurityProof).Update("expires_at", time.Now().Add(-time.Minute)).Error)
	response = fixture.request(http.MethodPost, path, fixture.token, body, expired, "application/json", "1")
	assert.Equal(t, http.StatusForbidden, response.Code)
	assert.Contains(t, response.Body.String(), "SECURITY_PROOF_EXPIRED")
	assert.Empty(t, fixture.requests)
	beforeDemotion := issueSecurityEnrollmentProof(t, fixture.identity, operation, "password")
	require.NoError(t, model.DB.Model(fixture.user).Update("role", common.RoleAdminUser).Error)
	require.NoError(t, model.PublishUserAuthCache(fixture.user.Id))
	response = fixture.request(http.MethodPost, path, fixture.token, body, beforeDemotion, "application/json", "1")
	assert.Equal(t, http.StatusForbidden, response.Code)
	assert.Empty(t, fixture.requests)
	var audit []model.AuditLog
	require.NoError(t, model.LOG_DB.Find(&audit).Error)
	var successfulActions int64
	require.NoError(t, model.LOG_DB.Model(&model.AuditLog{}).Where("action = ? AND success = ?", "operations.action", true).Count(&successfulActions).Error)
	assert.EqualValues(t, 1, successfulActions, "the accepted operation must have a durable audit event")
	auditJSON, err := common.Marshal(audit)
	require.NoError(t, err)
	assert.NotContains(t, string(auditJSON), proof)
	assert.NotContains(t, string(auditJSON), fixture.token)
}

func TestOperationsUnavailableAndInvalidRunnerResponses(t *testing.T) {
	fixture := setupOperationsTest(t)
	fixture.replies <- "private-runner-response-is-not-json"
	response := fixture.request(http.MethodGet, "/api/operations/targets", fixture.token, "", "", "", "")
	assert.Equal(t, http.StatusBadGateway, response.Code)
	assert.NotContains(t, response.Body.String(), "private-runner-response")
	<-fixture.requests
	operationsHTTPClient.CloseIdleConnections()
	t.Setenv("OPERATIONS_SOCKET", filepath.Join(filepath.Dir(os.Getenv("OPERATIONS_SOCKET")), "private-missing-runner.sock"))
	response = fixture.request(http.MethodGet, "/api/operations/targets", fixture.token, "", "", "", "")
	assert.Equal(t, http.StatusServiceUnavailable, response.Code)
	assert.NotContains(t, response.Body.String(), "private-missing")
	assert.NotContains(t, response.Body.String(), "dial unix")
	assert.Empty(t, fixture.requests)
	t.Setenv("OPERATIONS_SOCKET", "")
	response = fixture.request(http.MethodGet, "/api/operations/targets", fixture.token, "", "", "", "")
	assert.Equal(t, http.StatusOK, response.Code)
	assert.JSONEq(t, `{"success":true,"enabled":false,"data":[]}`, response.Body.String())
	response = fixture.request(http.MethodPost, "/api/operations/runs", fixture.token, `{}`, "", "application/json", "1")
	assert.Equal(t, http.StatusServiceUnavailable, response.Code)
	assert.Empty(t, fixture.requests)
}
