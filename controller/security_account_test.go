package controller

import (
	"bytes"
	"compress/gzip"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/MoeForge/moego/regexp"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/oauth"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/service/authz"
	"github.com/QuantumNous/new-api/setting/system_setting"
	"github.com/gin-gonic/gin"
	"github.com/pquerna/otp/totp"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestSecurityAccountDeletionRequiresScopedProof(t *testing.T) {
	for _, scenario := range []string{"missing", "wrong scope", "expired", "consumed", "other session", "other account", "password disabled", "factor added"} {
		t.Run(scenario, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			originalIdentity := identity
			operation := service.VerificationOperation{Scope: service.VerificationScopeAccountDelete}
			proof := ""
			if scenario != "missing" {
				proof = issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
			}
			if scenario == "wrong scope" {
				proof = issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopePasswordChange}, service.VerificationMethodPassword)
			}
			switch scenario {
			case "expired":
				require.NoError(t, model.DB.Model(&model.AuthFlow{}).Where("purpose = ?", model.AuthFlowPurposeSecurityProof).Update("expires_at", time.Now().Add(-time.Minute)).Error)
			case "consumed":
				_, err := service.ConsumeOperationProof(proof, identity, operation)
				require.NoError(t, err)
			case "other session", "other account":
				userID := user.Id
				if scenario == "other account" {
					other := &model.User{Username: "other", AffCode: "other", Group: "default", Password: user.Password, Status: common.UserStatusEnabled, Role: common.RoleCommonUser, AuthVersion: 1}
					require.NoError(t, model.DB.Create(other).Error)
					userID = other.Id
				}
				bundle, err := service.CreateLoginSession(userID, "password", "127.0.0.1", scenario)
				require.NoError(t, err)
				identity, err = service.ParseAccessToken(bundle.AccessToken)
				require.NoError(t, err)
			case "password disabled":
				previous := common.PasswordLoginEnabled
				common.PasswordLoginEnabled = false
				t.Cleanup(func() { common.PasswordLoginEnabled = previous })
			case "factor added":
				require.NoError(t, model.DB.Create(&model.TwoFA{UserId: user.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
			}
			response := securityEnrollmentRequest("DELETE", "/api/user/self", "", proof, identity, DeleteSelf)
			assert.Equal(t, http.StatusForbidden, response.Code, response.Body.String())
			stored, err := model.GetUserById(user.Id, false)
			require.NoError(t, err)
			assert.Equal(t, identity.UserAuthVersion, stored.AuthVersion)
			_, _, err = service.ValidateLoginSession(originalIdentity)
			assert.NoError(t, err)
			var audit model.AuditLog
			require.NoError(t, model.LOG_DB.Where("action = ?", "user.account_delete").Last(&audit).Error)
			assert.False(t, audit.Success)
			auditJSON, err := common.Marshal(audit)
			require.NoError(t, err)
			if proof != "" {
				assert.NotContains(t, string(auditJSON), proof)
			}
		})
	}
}

func TestSecurityAccountDeletionAcceptsEitherFactorAndRevokesSessions(t *testing.T) {
	for _, method := range []string{"password", "oauth", "2fa", "passkey"} {
		t.Run(method, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			if method == "oauth" {
				require.NoError(t, model.DB.Model(user).Updates(map[string]any{"password": "", "github_id": "linked-user"}).Error)
				oauth.Register("account-delete-oauth", &enrollmentOAuthProvider{externalID: "linked-user"})
				t.Cleanup(func() { oauth.Unregister("account-delete-oauth") })
			}
			if method == "2fa" || method == "passkey" {
				newSecurityLoginPasskey(t, user.Id)
				factor := &model.TwoFA{UserId: user.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}
				if method == "passkey" {
					locked := time.Now().Add(time.Minute)
					factor.LockedUntil = &locked
				} else {
					system_setting.GetPasskeySettings().Enabled = false
				}
				require.NoError(t, model.DB.Create(factor).Error)
			}
			requirements, err := service.GetVerificationRequirements(identity, service.VerificationScopeAccountDelete)
			require.NoError(t, err)
			_, err = service.RequireVerificationMethod(identity, service.VerificationScopeAccountDelete, method)
			require.NoError(t, err)
			if method == "2fa" || method == "passkey" {
				assert.Len(t, requirements.Methods, 2)
				_, err = service.RequireVerificationMethod(identity, service.VerificationScopeAccountDelete, "password")
				assert.ErrorIs(t, err, service.ErrProofMethod)
			}
			proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopeAccountDelete}, method)
			if method == "password" || method == "2fa" {
				input := service.VerificationInput{Scope: service.VerificationScopeAccountDelete, Method: method, Password: "enrollment-password"}
				if method == "2fa" {
					input.Code, err = totp.GenerateCode("JBSWY3DPEHPK3PXP", time.Now())
					require.NoError(t, err)
				}
				verified, err := service.VerifySecurityInput(identity, input)
				require.NoError(t, err)
				proof = verified.ProofToken
			}
			otherSession, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "second-session")
			require.NoError(t, err)
			require.NoError(t, model.DB.Model(&model.User{}).Where("id = ?", user.Id).Update("access_token", "account-delete-access-token").Error)
			response := securityEnrollmentRequest("DELETE", "/api/user/self", "", proof, identity, DeleteSelf)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			require.True(t, result.Success, response.Body.String())
			assert.Contains(t, response.Header().Get("Set-Cookie"), "Max-Age=0")
			assert.Contains(t, response.Header().Get("Cache-Control"), "no-store")
			var deleted model.User
			require.NoError(t, model.DB.Unscoped().First(&deleted, user.Id).Error)
			assert.True(t, deleted.DeletedAt.Valid)
			assert.Equal(t, user.AuthVersion+1, deleted.AuthVersion)
			_, _, err = service.ValidateLoginSession(identity)
			assert.Error(t, err)
			otherIdentity, err := service.ParseAccessToken(otherSession.AccessToken)
			require.NoError(t, err)
			_, _, err = service.ValidateLoginSession(otherIdentity)
			assert.Error(t, err)
			_, _, err = service.RefreshLoginSession(otherSession.RefreshToken, otherIdentity.SessionID, "127.0.0.1", "second-session")
			assert.Error(t, err)
			count, err := model.CountActiveUserSessions(user.Id, time.Now().Unix())
			require.NoError(t, err)
			assert.Zero(t, count)
			tokenUser, err := model.ValidateAccessToken("account-delete-access-token")
			require.NoError(t, err)
			assert.Nil(t, tokenUser)
			var audit model.AuditLog
			require.NoError(t, model.LOG_DB.Where("action = ?", "user.account_delete").Last(&audit).Error)
			assert.True(t, audit.Success)
		})
	}
}

func TestSecurityAccountDeletionRechecksTransactionAndConsumesFailedProof(t *testing.T) {
	for _, scenario := range []string{"revoked session", "auth version", "root", "write failure"} {
		t.Run(scenario, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			operation := service.VerificationOperation{Scope: service.VerificationScopeAccountDelete}
			proof := issueSecurityEnrollmentProof(t, identity, operation, "password")
			if scenario != "write failure" {
				_, err := service.ConsumeOperationProof(proof, identity, operation)
				require.NoError(t, err)
			}
			switch scenario {
			case "revoked session":
				_, err := model.RevokeAllUserSessions(user.Id, "test")
				require.NoError(t, err)
			case "auth version":
				require.NoError(t, model.DB.Model(user).Update("auth_version", user.AuthVersion+1).Error)
			case "root":
				require.NoError(t, model.DB.Model(user).Update("role", common.RoleRootUser).Error)
				_, err := service.GetVerificationRequirements(identity, service.VerificationScopeAccountDelete)
				assert.ErrorIs(t, err, service.ErrVerificationForbidden)
			case "write failure":
				require.NoError(t, model.DB.Callback().Delete().Before("gorm:delete").Register("account-delete-failure", func(tx *gorm.DB) {
					if tx.Statement.Table == "users" {
						_ = tx.AddError(errors.New("injected deletion failure"))
					}
				}))
				response := securityEnrollmentRequest("DELETE", "/api/user/self", "", proof, identity, DeleteSelf)
				assert.Contains(t, response.Body.String(), `"success":false`)
				require.NoError(t, model.DB.Callback().Delete().Remove("account-delete-failure"))
				response = securityEnrollmentRequest("DELETE", "/api/user/self", "", proof, identity, DeleteSelf)
				assert.Contains(t, response.Body.String(), "SECURITY_PROOF_CONSUMED")
			}
			if scenario != "write failure" {
				_, err := model.DeleteUserForSession(identity)
				assert.Error(t, err)
			}
			_, err := model.GetUserById(user.Id, false)
			require.NoError(t, err)
			if scenario == "write failure" {
				_, _, err = service.ValidateLoginSession(identity)
				assert.NoError(t, err, "failed deletion must roll back the account version and preserve sessions")
			}
		})
	}
}

func TestSecurityAccountDeletionConcurrentRequestsHaveOneWinner(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopeAccountDelete}, "password")
	start := make(chan struct{})
	responses := make(chan string, 2)
	for range 2 {
		go func() {
			<-start
			response := securityEnrollmentRequest("DELETE", "/api/user/self", "", proof, identity, DeleteSelf)
			responses <- response.Body.String()
		}()
	}
	close(start)
	succeeded := 0
	for range 2 {
		var response securityEnrollmentResponse
		require.NoError(t, common.UnmarshalJsonStr(<-responses, &response))
		if response.Success {
			succeeded++
		}
	}
	assert.Equal(t, 1, succeeded)
	var deleted model.User
	require.NoError(t, model.DB.Unscoped().First(&deleted, user.Id).Error)
	assert.True(t, deleted.DeletedAt.Valid)
	assert.Equal(t, identity.UserAuthVersion+1, deleted.AuthVersion)
	_, _, err := service.ValidateLoginSession(identity)
	assert.Error(t, err)
	count, err := model.CountActiveUserSessions(user.Id, time.Now().Unix())
	require.NoError(t, err)
	assert.Zero(t, count)
}

type securityMailbox struct {
	mutex sync.Mutex
	mail  map[string][]string
}

// Use a real local SMTP boundary so delivery, failure and code handling are
// exercised without exporting test-only mail hooks from production packages.
func newSecurityMailbox(t *testing.T) *securityMailbox {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	mailbox := &securityMailbox{mail: map[string][]string{}}
	previousServer, previousPort := common.SMTPServer, common.SMTPPort
	previousAccount, previousFrom, previousToken := common.SMTPAccount, common.SMTPFrom, common.SMTPToken
	previousSSL, previousTLS := common.SMTPSSLEnabled, common.SMTPStartTLSEnabled
	common.SMTPServer, common.SMTPPort = "127.0.0.1", listener.Addr().(*net.TCPAddr).Port
	common.SMTPAccount, common.SMTPFrom, common.SMTPToken = "", "sender@example.com", ""
	common.SMTPSSLEnabled, common.SMTPStartTLSEnabled = false, false
	done := make(chan struct{})
	go func() {
		defer close(done)
		for {
			connection, err := listener.Accept()
			if err != nil {
				return
			}
			mailbox.receive(connection)
		}
	}()
	t.Cleanup(func() {
		_ = listener.Close()
		<-done
		common.SMTPServer, common.SMTPPort = previousServer, previousPort
		common.SMTPAccount, common.SMTPFrom, common.SMTPToken = previousAccount, previousFrom, previousToken
		common.SMTPSSLEnabled, common.SMTPStartTLSEnabled = previousSSL, previousTLS
	})
	return mailbox
}

func (mailbox *securityMailbox) receive(connection net.Conn) {
	defer connection.Close()
	_ = connection.SetDeadline(time.Now().Add(10 * time.Second))
	client := textproto.NewConn(connection)
	if client.PrintfLine("220 localhost ESMTP") != nil {
		return
	}
	receiver := ""
	for {
		line, err := client.ReadLine()
		if err != nil {
			return
		}
		switch {
		case strings.HasPrefix(line, "RCPT TO:"):
			receiver = strings.TrimSuffix(strings.TrimPrefix(line, "RCPT TO:<"), ">")
		case line == "DATA":
			if client.PrintfLine("354 Send message") != nil {
				return
			}
			message, err := io.ReadAll(client.DotReader())
			if err != nil {
				return
			}
			mailbox.mutex.Lock()
			mailbox.mail[receiver] = append(mailbox.mail[receiver], string(message))
			mailbox.mutex.Unlock()
		case line == "QUIT":
			_ = client.PrintfLine("221 Goodbye")
			return
		}
		if client.PrintfLine("250 OK") != nil {
			return
		}
	}
}

func (mailbox *securityMailbox) code(t *testing.T, receiver string) string {
	t.Helper()
	mailbox.mutex.Lock()
	defer mailbox.mutex.Unlock()
	for index := len(mailbox.mail[receiver]) - 1; index >= 0; index-- {
		match := regexp.MustCompile(`<strong>([0-9]{6})</strong>`).FindStringSubmatch(mailbox.mail[receiver][index])
		if len(match) == 2 {
			return match[1]
		}
	}
	t.Fatalf("no verification email delivered to %s", receiver)
	return ""
}

func startSecurityEmailBinding(t *testing.T, identity service.AuthIdentity, email, method string) service.EmailBindingData {
	t.Helper()
	context, err := common.Marshal(service.AccountBindingContext{Provider: "email", Email: email})
	require.NoError(t, err)
	proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopeAccountBind, Context: context}, method)
	request, err := common.Marshal(map[string]string{"email": email})
	require.NoError(t, err)
	response := securityEnrollmentRequest("POST", "/api/oauth/email/bind/start", string(request), proof, identity, EmailBindStart)
	var body securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &body))
	require.True(t, body.Success, response.Body.String())
	var flow service.EmailBindingData
	require.NoError(t, common.Unmarshal(body.Data, &flow))
	require.NotEmpty(t, flow.FlowToken)
	return flow
}

func TestSecurityAccountRequiresProofBeforeMutation(t *testing.T) {
	for _, test := range []struct {
		name, path, body string
		handler          gin.HandlerFunc
	}{
		{"password", "/api/user/self", `{"password":"account-password!42","original_password":"enrollment-password"}`, UpdateSelf},
		{"oauth binding", "/api/oauth/state", `{"provider":"security-account-test","intent":"bind"}`, GenerateOAuthCode},
	} {
		t.Run(test.name, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			oauth.Register("security-account-test", &authFlowTestOAuthProvider{})
			t.Cleanup(func() { oauth.Unregister("security-account-test") })
			response := securityEnrollmentRequest(http.MethodPost, test.path, test.body, "", identity, test.handler)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, http.StatusForbidden, response.Code)
			assert.Equal(t, "SECURITY_PROOF_REQUIRED", result.Code)
			stored, err := model.GetUserById(user.Id, true)
			require.NoError(t, err)
			assert.True(t, common.ValidatePasswordAndHash("enrollment-password", stored.Password))
			var flows int64
			require.NoError(t, model.DB.Model(&model.AuthFlow{}).Count(&flows).Error)
			assert.Zero(t, flows)
		})
	}
}

func TestSecurityAccountPasswordRequiresCurrentPassword(t *testing.T) {
	for _, test := range []struct {
		name, original string
		success        bool
	}{
		{"missing", "", false},
		{"wrong", "wrong-password", false},
		{"correct", "enrollment-password", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopePasswordChange}, service.VerificationMethodPassword)
			request, err := common.Marshal(map[string]string{"password": "password123", "original_password": test.original})
			require.NoError(t, err)
			response := securityEnrollmentRequest(http.MethodPut, "/api/user/self", string(request), proof, identity, UpdateSelf)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, test.success, result.Success, response.Body.String())
			stored, err := model.GetUserById(user.Id, true)
			require.NoError(t, err)
			if test.success {
				assert.True(t, common.ValidatePasswordAndHash("password123", stored.Password))
				assert.True(t, strings.HasPrefix(stored.Password, "$argon2id$"))
			} else {
				assert.Equal(t, "CURRENT_PASSWORD_INVALID", result.Code)
				assert.Equal(t, user.Password, stored.Password)
				repeated := securityEnrollmentRequest(http.MethodPut, "/api/user/self", string(request), proof, identity, UpdateSelf)
				require.NoError(t, common.Unmarshal(repeated.Body.Bytes(), &result))
				assert.Equal(t, "SECURITY_PROOF_CONSUMED", result.Code)
			}
		})
	}
}

func TestSecurityAccountProfileReadsPasswordStatusInOneQuery(t *testing.T) {
	for _, hasPassword := range []bool{true, false} {
		name := "password set"
		if !hasPassword {
			name = "password unset"
		}
		t.Run(name, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			updates := map[string]any{"access_token": "private-profile-token", "remark": "private-profile-remark"}
			if !hasPassword {
				updates["password"] = ""
			}
			require.NoError(t, model.DB.Model(&model.User{}).Where("id = ?", user.Id).Updates(updates).Error)
			queries := 0
			require.NoError(t, model.DB.Callback().Query().Before("gorm:query").Register("profile_query_count", func(tx *gorm.DB) {
				queries++
			}))
			profile, err := model.GetSelfUserById(user.Id)
			require.NoError(t, err)
			assert.Equal(t, 1, queries)
			assert.Equal(t, hasPassword, profile.HasPassword)
			assert.Empty(t, profile.Password)
			assert.Nil(t, profile.AccessToken)
			assert.Empty(t, profile.Remark)
			assert.Equal(t, user.AuthVersion, profile.AuthVersion)
			assert.Equal(t, user.Group, profile.Group)
			require.NoError(t, model.DB.Callback().Query().Remove("profile_query_count"))

			response := securityEnrollmentRequest(http.MethodGet, "/api/user/self", "", "", identity, GetSelf)
			var result struct {
				Success bool           `json:"success"`
				Data    map[string]any `json:"data"`
			}
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			require.True(t, result.Success, response.Body.String())
			assert.Equal(t, hasPassword, result.Data["has_password"])
			assert.NotContains(t, result.Data, "password")
			assert.NotContains(t, result.Data, "access_token")
			assert.NotContains(t, result.Data, "remark")

			bundle, err := service.CreateLoginSession(user.Id, "profile-test", "127.0.0.1", "profile-test")
			require.NoError(t, err)
			_, refreshed, err := service.RefreshLoginSession(bundle.RefreshToken, "", "127.0.0.1", "profile-test")
			require.NoError(t, err)
			assert.Equal(t, hasPassword, refreshed.HasPassword)
			assert.Empty(t, refreshed.Password)
			assert.Nil(t, refreshed.AccessToken)
		})
	}
}

func TestSecurityAccountProfileUpdateDoesNotRequireProof(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	response := securityEnrollmentRequest(http.MethodPut, "/api/user/self", `{"display_name":"Updated"}`, "", identity, UpdateSelf)
	var result securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	stored, err := model.GetUserById(user.Id, true)
	require.NoError(t, err)
	assert.Equal(t, "Updated", stored.DisplayName)
	assert.Equal(t, user.Password, stored.Password)
}

func TestSecurityAccountLongUnicodePasswordAndSessionRotation(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	other, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "other-device")
	require.NoError(t, err)
	otherIdentity, err := service.ParseAccessToken(other.AccessToken)
	require.NoError(t, err)
	password := strings.Repeat("安全🔒 ", 24)
	proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopePasswordChange}, service.VerificationMethodPassword)
	body, err := common.Marshal(map[string]string{"password": password, "original_password": "enrollment-password"})
	require.NoError(t, err)
	response := securityEnrollmentRequest(http.MethodPut, "/api/user/self", string(body), proof, identity, UpdateSelf)
	var result struct {
		Success bool `json:"success"`
		Data    struct {
			AccessToken string `json:"access_token"`
			HasPassword bool   `json:"has_password"`
		} `json:"data"`
	}
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	assert.True(t, result.Data.HasPassword)
	currentIdentity, err := service.ParseAccessToken(result.Data.AccessToken)
	require.NoError(t, err)
	_, _, err = service.ValidateLoginSession(currentIdentity)
	require.NoError(t, err)
	_, _, err = service.ValidateLoginSession(otherIdentity)
	require.Error(t, err)
	login := model.User{Username: user.Username, Password: password}
	require.NoError(t, login.ValidateAndFill())
	assert.False(t, common.ValidatePasswordAndHash(strings.TrimSpace(password), login.Password))
	assert.False(t, common.ValidatePasswordAndHash("enrollment-password", login.Password))
}

func TestSecurityAccountPasswordPolicyAndHashCompatibility(t *testing.T) {
	t.Setenv("ACCOUNT_PASSWORD_HASH_ALGORITHM", "argon2id")
	for _, test := range []struct {
		name, password string
		valid          bool
	}{
		{"common password accepted", "password123", true},
		{"short", "seven77", false},
		{"too long", strings.Repeat("界", 129), false},
		{"long Unicode", strings.Repeat("界🔒 ", 40), true},
		{"whitespace preserved", "    phrase with whitespace    ", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			hash, err := common.HashAccountPassword(test.password)
			if !test.valid {
				require.Error(t, err)
				assert.Empty(t, hash)
				return
			}
			require.NoError(t, err)
			assert.True(t, common.ValidatePasswordAndHash(test.password, hash))
			assert.False(t, common.ValidatePasswordAndHash(test.password+"x", hash))
		})
	}
	legacy, err := common.Password2Hash("123456")
	require.NoError(t, err)
	assert.True(t, common.ValidatePasswordAndHash("123456", legacy), "login preserves historical passwords without applying new policy")
	for _, invalid := range []string{"$argon2id$", "$argon2id$v=19$m=4294967295,t=2,p=1$bad$bad", "$argon2id$v=19$m=19456,t=2,p=1$bad$bad"} {
		assert.False(t, common.ValidatePasswordAndHash("example-password", invalid))
	}
}

func TestSecurityAccountEncryptedLongPasswordLogin(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	password := strings.Repeat("🔒", 128)
	hash, err := common.HashAccountPassword(password)
	require.NoError(t, err)
	require.NoError(t, model.DB.Model(user).Update("password", hash).Error)
	keyID, publicPEM := common.PasswordEncryptionPublicKey()
	if keyID == "" {
		privatePEM, err := common.GeneratePasswordEncryptionPrivateKey()
		require.NoError(t, err)
		require.NoError(t, common.LoadPasswordEncryptionPrivateKey(privatePEM))
		keyID, publicPEM = common.PasswordEncryptionPublicKey()
	}
	block, _ := pem.Decode([]byte(publicPEM))
	require.NotNil(t, block)
	parsed, err := x509.ParsePKIXPublicKey(block.Bytes)
	require.NoError(t, err)
	publicKey, ok := parsed.(*rsa.PublicKey)
	require.True(t, ok)
	key, nonce := make([]byte, 32), make([]byte, 12)
	_, err = rand.Read(key)
	require.NoError(t, err)
	_, err = rand.Read(nonce)
	require.NoError(t, err)
	wrappedKey, err := rsa.EncryptOAEP(sha256.New(), rand.Reader, publicKey, key, []byte("password-v2"))
	require.NoError(t, err)
	aesBlock, err := aes.NewCipher(key)
	require.NoError(t, err)
	gcm, err := cipher.NewGCM(aesBlock)
	require.NoError(t, err)
	ciphertext := gcm.Seal(nil, nonce, []byte(password), []byte("password-v2:"+keyID))
	parts := []string{"v2", base64.StdEncoding.EncodeToString(wrappedKey), base64.StdEncoding.EncodeToString(nonce), base64.StdEncoding.EncodeToString(ciphertext)}
	encrypted := strings.Join(parts, ".")
	common.PasswordLoginEncryptionEnabled = true
	request, err := common.Marshal(LoginRequest{Username: user.Username, PasswordEncrypted: encrypted, EncryptionKeyID: keyID})
	require.NoError(t, err)
	response := securityEnrollmentRequest("POST", "/api/user/login", string(request), "", identity, Login)
	var result securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	assert.Contains(t, string(result.Data), `"has_password":true`)
	proof, err := service.VerifySecurityInput(identity, service.VerificationInput{Method: "password", Scope: service.VerificationScopePasswordChange, PasswordEncrypted: encrypted, EncryptionKeyID: keyID})
	require.NoError(t, err)
	assert.NotEmpty(t, proof.ProofToken)
	ciphertext[len(ciphertext)-1] ^= 1
	parts[3] = base64.StdEncoding.EncodeToString(ciphertext)
	for _, invalid := range []string{strings.Join(parts, "."), "v2.bad.bad.bad", "v2." + strings.Repeat("a", 4096)} {
		_, err := common.DecryptPassword(invalid, keyID)
		assert.ErrorIs(t, err, common.ErrPasswordEncryptionInvalid)
	}
	_, err = common.DecryptPassword(encrypted, "wrong-key-id")
	assert.ErrorIs(t, err, common.ErrPasswordEncryptionInvalid)
}

func TestSecurityAccountEmailConfirmationAndAudit(t *testing.T) {
	for _, scenario := range []string{"first email", "replace without mfa", "replace with mfa"} {
		t.Run(scenario, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			mailbox := newSecurityMailbox(t)
			method, previous := service.VerificationMethodPassword, ""
			if scenario != "first email" {
				previous = "previous@example.com"
				require.NoError(t, model.DB.Model(user).Update("email", previous).Error)
			}
			if scenario == "replace with mfa" {
				require.NoError(t, model.DB.Create(&model.TwoFA{UserId: user.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
				method = service.VerificationMethodTwoFA
			}
			flow := startSecurityEmailBinding(t, identity, "New@Example.com", method)
			assert.Equal(t, "new@example.com", flow.Email)
			assert.Equal(t, scenario == "replace without mfa", flow.OldEmailRequired)
			newCode, oldCode := mailbox.code(t, flow.Email), ""
			_, state, err := model.GetEmailBinding(identity, flow.FlowToken)
			require.NoError(t, err)
			assert.NotEqual(t, newCode, state.NewCodeHash)
			assert.True(t, common.ValidatePasswordAndHash(newCode, state.NewCodeHash))
			if flow.OldEmailRequired {
				oldCode = mailbox.code(t, previous)
				_, err := service.FinishEmailBinding(identity, flow.FlowToken, newCode, "")
				assert.ErrorIs(t, err, model.ErrEmailBindingCodeInvalid)
				stored, err := model.GetUserById(user.Id, false)
				require.NoError(t, err)
				assert.Equal(t, previous, stored.Email)
			}
			request, err := common.Marshal(map[string]string{"flow_token": flow.FlowToken, "new_code": newCode, "old_code": oldCode})
			require.NoError(t, err)
			response := securityEnrollmentRequest("POST", "/api/oauth/email/bind", string(request), "", identity, EmailBind)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			require.True(t, result.Success, response.Body.String())
			stored, err := model.GetUserById(user.Id, false)
			require.NoError(t, err)
			assert.Equal(t, flow.Email, stored.Email)
			_, err = service.FinishEmailBinding(identity, flow.FlowToken, newCode, oldCode)
			assert.ErrorIs(t, err, model.ErrAuthFlowConsumed)
			legacy := securityEnrollmentRequest("POST", "/api/oauth/email/bind", `{"email":"other@example.com","code":"123456"}`, "", identity, EmailBind)
			assert.Contains(t, legacy.Body.String(), `"success":false`)
			var audits []model.AuditLog
			require.NoError(t, model.LOG_DB.Find(&audits).Error)
			require.NotEmpty(t, audits)
			assert.False(t, audits[len(audits)-1].Success, "a rejected legacy request must be recorded as failed")
			encoded, err := common.Marshal(audits)
			require.NoError(t, err)
			assert.Contains(t, string(encoded), "user.binding_bind")
			assert.NotContains(t, string(encoded), flow.FlowToken)
			// Audit event and request IDs are long runs of time digits that can
			// contain the six-digit code by chance; only the whole code is a leak.
			assert.NotRegexp(t, `(^|\D)`+newCode+`(\D|$)`, string(encoded))
		})
	}
}

func TestSecurityAccountEmailResendAndAttemptLimit(t *testing.T) {
	_, identity := setupSecurityEnrollmentTest(t)
	mailbox := newSecurityMailbox(t)
	flow := startSecurityEmailBinding(t, identity, "new@example.com", service.VerificationMethodPassword)
	_, err := service.ResendAccountEmailBinding(identity, flow.FlowToken, "")
	assert.ErrorIs(t, err, model.ErrEmailBindingResendWait)
	_, err = service.FinishEmailBinding(identity, flow.FlowToken, "invalid", "")
	assert.ErrorIs(t, err, model.ErrEmailBindingCodeInvalid)
	stored, state, err := model.GetEmailBinding(identity, flow.FlowToken)
	require.NoError(t, err)
	oldHash := state.NewCodeHash
	state.ResendAt = time.Now().Add(-time.Second).Unix()
	payload, err := common.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, model.DB.Model(stored).Update("payload", string(payload)).Error)
	replacement, err := service.ResendAccountEmailBinding(identity, flow.FlowToken, "")
	require.NoError(t, err)
	assert.Equal(t, flow.ExpiresAt, replacement.ExpiresAt)
	_, state, err = model.GetEmailBinding(identity, flow.FlowToken)
	require.NoError(t, err)
	assert.Equal(t, 1, state.FailedAttempts)
	assert.NotEqual(t, oldHash, state.NewCodeHash)
	assert.True(t, common.ValidatePasswordAndHash(mailbox.code(t, flow.Email), state.NewCodeHash))
	for attempt := 2; attempt <= model.EmailBindingMaxAttempts; attempt++ {
		_, err = service.FinishEmailBinding(identity, flow.FlowToken, "invalid", "")
		if attempt < model.EmailBindingMaxAttempts {
			assert.ErrorIs(t, err, model.ErrEmailBindingCodeInvalid)
		} else {
			assert.ErrorIs(t, err, model.ErrEmailBindingLocked)
		}
	}
	_, err = service.FinishEmailBinding(identity, flow.FlowToken, mailbox.code(t, flow.Email), "")
	assert.ErrorIs(t, err, model.ErrEmailBindingLocked)
}

// Email binding codes and account security notices are written in the account
// owner's saved language, else in the language the request states, and quote
// provider names HTML-escaped.
func TestSecurityAccountMailsFollowTheOwnersLanguage(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	mailbox := newSecurityMailbox(t)
	mails := func(receiver string) string {
		mailbox.mutex.Lock()
		defer mailbox.mutex.Unlock()
		return strings.Join(mailbox.mail[receiver], "\n")
	}
	saveLanguage := func(language string) {
		setting, err := common.Marshal(dto.UserSetting{Language: language})
		require.NoError(t, err)
		require.NoError(t, model.DB.Model(user).Update("setting", string(setting)).Error)
	}

	saveLanguage("zhCN")
	require.NoError(t, model.DB.Model(user).Update("email", "previous@example.com").Error)
	flow := startSecurityEmailBinding(t, identity, "new@example.com", service.VerificationMethodPassword)
	request, err := common.Marshal(map[string]string{"flow_token": flow.FlowToken, "new_code": mailbox.code(t, flow.Email), "old_code": mailbox.code(t, "previous@example.com")})
	require.NoError(t, err)
	response := securityEnrollmentRequest("POST", "/api/oauth/email/bind", string(request), "", identity, EmailBind)
	require.Contains(t, response.Body.String(), `"success":true`)
	assert.Contains(t, mails("new@example.com"), "请确认将此邮箱地址绑定到您的账户。")
	assert.Contains(t, mails("new@example.com"), "您的账户安全设置有变动：邮箱地址已确认。")
	assert.Contains(t, mails("previous@example.com"), "您的账户正在申请更换邮箱地址，请确认替换当前邮箱。")
	assert.Contains(t, mails("previous@example.com"), "您的账户安全设置有变动：邮箱地址已更换。")

	for _, tc := range []struct {
		name, saved, acceptLanguage, receiver, want string
	}{
		{"request language when none is saved", "", "zh-TW", "tw@example.com", "您的帳戶安全設定有變動：已綁定登入帳號 &lt;b&gt;Corp&lt;/b&gt;。"},
		{"saved language over the request", "en", "zh-CN", "en@example.com", "Your account security settings have changed: Login account linked: &lt;b&gt;Corp&lt;/b&gt;."},
		{"default language when neither states one", "", "", "default@example.com", "Your account security settings have changed: Login account linked: &lt;b&gt;Corp&lt;/b&gt;."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			saveLanguage(tc.saved)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodGet, "/api/oauth/github", nil)
			if tc.acceptLanguage != "" {
				c.Request.Header.Set("Accept-Language", tc.acceptLanguage)
			}
			lang := service.AccountMailLanguage(c, user.Id)
			require.NoError(t, service.NotifyAccountSecurityChange(lang, tc.receiver, i18n.MsgSecurityEventLoginLinked, map[string]any{"Provider": "<b>Corp</b>"}))
			assert.Contains(t, mails(tc.receiver), tc.want)
		})
	}
}

func TestSecurityAccountEmailConcurrentClaimsHaveOneOwner(t *testing.T) {
	user, firstIdentity := setupSecurityEnrollmentTest(t)
	mailbox := newSecurityMailbox(t)
	other := &model.User{Username: "other-user", AffCode: "other-account", Group: "default", Password: user.Password, Status: common.UserStatusEnabled, Role: common.RoleCommonUser, AuthVersion: 1}
	require.NoError(t, model.DB.Create(other).Error)
	require.NoError(t, model.PublishUserAuthCache(other.Id))
	bundle, err := service.CreateLoginSession(other.Id, "password", "127.0.0.1", "other-user")
	require.NoError(t, err)
	secondIdentity, err := service.ParseAccessToken(bundle.AccessToken)
	require.NoError(t, err)
	start, results := make(chan struct{}), make(chan error, 2)
	for _, identity := range []service.AuthIdentity{firstIdentity, secondIdentity} {
		flow := startSecurityEmailBinding(t, identity, "shared@example.com", service.VerificationMethodPassword)
		code := mailbox.code(t, flow.Email)
		go func(identity service.AuthIdentity, token, code string) {
			<-start
			_, err := service.FinishEmailBinding(identity, token, code, "")
			results <- err
		}(identity, flow.FlowToken, code)
	}
	close(start)
	first, second := <-results, <-results
	assert.NotEqual(t, first == nil, second == nil, "only one account may claim the address: %v / %v", first, second)
	var owners int64
	require.NoError(t, model.DB.Model(&model.User{}).Where("email = ?", "shared@example.com").Count(&owners).Error)
	assert.EqualValues(t, 1, owners)
}

func TestSecurityAccountEmailRejectsChangedAuthorization(t *testing.T) {
	for _, scenario := range []string{"other session", "expired", "email changed", "mfa enabled", "notification failure"} {
		t.Run(scenario, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			mailbox := newSecurityMailbox(t)
			flow := startSecurityEmailBinding(t, identity, "new@example.com", service.VerificationMethodPassword)
			code := mailbox.code(t, flow.Email)
			stored, _, err := model.GetEmailBinding(identity, flow.FlowToken)
			require.NoError(t, err)
			switch scenario {
			case "other session":
				identity.SessionID = "different-session"
			case "expired":
				require.NoError(t, model.DB.Model(stored).Update("expires_at", time.Now().Add(-time.Second)).Error)
			case "email changed":
				require.NoError(t, model.DB.Model(user).Update("email", "changed@example.com").Error)
			case "mfa enabled":
				require.NoError(t, model.DB.Create(&model.TwoFA{UserId: user.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
			case "notification failure":
				common.SMTPServer = ""
			}
			request, err := common.Marshal(map[string]string{"flow_token": flow.FlowToken, "new_code": code})
			require.NoError(t, err)
			response := securityEnrollmentRequest("POST", "/api/oauth/email/bind", string(request), "", identity, EmailBind)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, scenario == "notification failure", result.Success, response.Body.String())
			if scenario == "notification failure" {
				assert.Contains(t, string(result.Data), `"notification_warning":true`)
			}
			current, err := model.GetUserById(user.Id, false)
			require.NoError(t, err)
			assert.Equal(t, scenario == "notification failure", current.Email == flow.Email)
		})
	}
}

func TestSecurityAccountOAuthBindingRejectsInvalidFlow(t *testing.T) {
	for _, scenario := range []string{"success and replay", "other session", "wrong provider", "expired", "old flow", "mfa enabled"} {
		t.Run(scenario, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			oauth.Register("account-oauth", &enrollmentOAuthProvider{externalID: "new-binding"})
			oauth.Register("other-oauth", &enrollmentOAuthProvider{externalID: "wrong-binding"})
			t.Cleanup(func() { oauth.Unregister("account-oauth"); oauth.Unregister("other-oauth") })
			operation := service.VerificationOperation{Scope: service.VerificationScopeAccountBind, Context: []byte(`{"provider":"account-oauth"}`)}
			proof := issueSecurityEnrollmentProof(t, identity, operation, service.VerificationMethodPassword)
			response := securityEnrollmentRequest("POST", "/api/oauth/state", `{"provider":"account-oauth","intent":"bind"}`, proof, identity, GenerateOAuthCode)
			var result securityEnrollmentResponse
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			require.True(t, result.Success, response.Body.String())
			var started struct {
				FlowToken string `json:"flow_token"`
			}
			require.NoError(t, common.Unmarshal(result.Data, &started))
			flow, err := model.GetAuthFlow(started.FlowToken, model.AuthFlowMatch{Purpose: model.AuthFlowPurposeOAuth})
			require.NoError(t, err)
			provider := "account-oauth"
			switch scenario {
			case "other session":
				identity.SessionID = "different-session"
			case "wrong provider":
				provider = "other-oauth"
			case "expired":
				require.NoError(t, model.DB.Model(flow).Update("expires_at", time.Now().Add(-time.Second)).Error)
			case "old flow":
				require.NoError(t, model.DB.Model(flow).Update("payload", "{}").Error)
			case "mfa enabled":
				require.NoError(t, model.DB.Create(&model.TwoFA{UserId: user.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
			}
			handler := func(c *gin.Context) { c.Params = gin.Params{{Key: "provider", Value: provider}}; HandleOAuth(c) }
			path := "/api/oauth/" + provider + "?state=" + started.FlowToken + "&code=provider-code"
			response = securityEnrollmentRequest("GET", path, "", "", identity, handler)
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			assert.Equal(t, scenario == "success and replay", result.Success, response.Body.String())
			current, err := model.GetUserById(user.Id, false)
			require.NoError(t, err)
			assert.Equal(t, scenario == "success and replay", current.GitHubId == "new-binding")
			if result.Success {
				replay := securityEnrollmentRequest("GET", path, "", "", identity, handler)
				assert.Contains(t, replay.Body.String(), `"success":false`)
			}
		})
	}
}

func TestSecurityAccountFirstPasswordRace(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.Model(user).Update("password", "").Error)
	require.NoError(t, model.DB.Create(&model.PasskeyCredential{UserID: user.Id, CredentialID: "existing-key", PublicKey: "public-key"}).Error)
	proof := issueSecurityEnrollmentProof(t, identity, service.VerificationOperation{Scope: service.VerificationScopePasswordSet}, service.VerificationMethodPasskey)
	request := `{"password":"initial-account-password!42"}`
	response := securityEnrollmentRequest("PUT", "/api/user/self", request, proof, identity, UpdateSelf)
	var result securityEnrollmentResponse
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.True(t, result.Success, response.Body.String())
	user, identity = setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.Model(user).Update("password", "").Error)
	start, results := make(chan struct{}), make(chan error, 2)
	for _, password := range []string{"first-password!42", "second-password!42"} {
		go func(password string) {
			<-start
			results <- model.ChangeUserPassword(identity, &model.User{Id: user.Id, Password: password}, true)
		}(password)
	}
	close(start)
	first, second := <-results, <-results
	assert.NotEqual(t, first == nil, second == nil, "only one concurrent first password may succeed: %v / %v", first, second)
	stored, err := model.GetUserById(user.Id, true)
	require.NoError(t, err)
	assert.True(t, common.ValidatePasswordAndHash("first-password!42", stored.Password) || common.ValidatePasswordAndHash("second-password!42", stored.Password))
}

func TestSecurityAccountUnbindPreservesUsableLoginMethod(t *testing.T) {
	for _, scenario := range []string{"password", "passkey", "email only", "twofa only", "disabled password", "disabled passkey"} {
		t.Run(scenario, func(t *testing.T) {
			user, identity := setupSecurityEnrollmentTest(t)
			previousPasswordEnabled := common.PasswordLoginEnabled
			t.Cleanup(func() { common.PasswordLoginEnabled = previousPasswordEnabled })
			common.PasswordLoginEnabled = scenario != "disabled password"
			require.NoError(t, model.DB.Create(&model.UserOAuthBinding{UserId: user.Id, ProviderId: 31, ProviderUserId: "linked-subject"}).Error)
			if scenario != "password" && scenario != "disabled password" {
				require.NoError(t, model.DB.Model(user).Updates(map[string]any{"password": "", "email": "verified@example.com"}).Error)
			}
			if scenario == "passkey" || scenario == "disabled passkey" {
				require.NoError(t, model.DB.Create(&model.PasskeyCredential{UserID: user.Id, CredentialID: "existing-key", PublicKey: "public-key"}).Error)
				system_setting.GetPasskeySettings().Enabled = scenario == "passkey"
			}
			if scenario == "twofa only" {
				require.NoError(t, model.DB.Create(&model.TwoFA{UserId: user.Id, Secret: "JBSWY3DPEHPK3PXP", IsEnabled: true}).Error)
			}
			err := service.UnbindAccountOAuth(identity, 31)
			if scenario == "password" || scenario == "passkey" {
				require.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, model.ErrLastLoginMethod)
				var binding model.UserOAuthBinding
				require.NoError(t, model.DB.Where("user_id = ? AND provider_id = ?", user.Id, 31).First(&binding).Error)
			}
		})
	}
}

func TestSatelliteSyncRequiresScopedFreshSignedRequests(t *testing.T) {
	setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SatelliteSyncNonce{}))
	t.Setenv("SATELLITE_ROLE", "primary")
	secret := strings.Repeat("test-secret-", 4)
	peers, err := common.Marshal(map[string]string{"test-us2": secret})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	// An unsupported protocol is enough to prove authentication succeeded without
	// exporting any real configuration or mutating accounting in this auth test.
	body := `{"version":0}`
	for _, scenario := range []string{"missing credential", "wrong node", "expired", "future", "tampered body", "wrong key", "valid then replay", "receiver disabled"} {
		t.Run(scenario, func(t *testing.T) {
			node, stamp := "test-us2", time.Now().Unix()
			payload, signingKey := body, secret
			nonce := strings.Repeat("ab", 24)
			if scenario == "wrong node" {
				node = "other-node"
			}
			if scenario == "expired" {
				stamp -= 1000
			}
			if scenario == "future" {
				stamp += 1000
			}
			if scenario == "wrong key" {
				signingKey = strings.Repeat("wrong", 9)
			}
			timestamp := fmt.Sprint(stamp)
			signature := service.SatelliteSyncSignature(signingKey, "request", node, timestamp, nonce, []byte(body))
			if scenario == "tampered body" {
				payload = `{"version":1}`
			}
			if scenario == "receiver disabled" {
				t.Setenv("SATELLITE_ROLE", "satellite")
			}
			engine := gin.New()
			engine.POST(service.SatelliteSyncPath, SatelliteSync)
			request := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, strings.NewReader(payload))
			request.Header.Set("X-Satellite-Node", node)
			request.Header.Set("X-Satellite-Time", timestamp)
			request.Header.Set("X-Satellite-Nonce", nonce)
			request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(signingKey, "admission", node, timestamp, nonce, nil))
			if scenario != "missing credential" {
				request.Header.Set("X-Satellite-Signature", signature)
			}
			result := httptest.NewRecorder()
			engine.ServeHTTP(result, request)
			expected := http.StatusUnauthorized
			if scenario == "receiver disabled" {
				expected = http.StatusNotFound
			}
			if scenario == "valid then replay" {
				expected = http.StatusBadRequest
			}
			assert.Equal(t, expected, result.Code)
			assert.NotContains(t, result.Body.String(), secret)
			if scenario == "valid then replay" {
				replay := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, strings.NewReader(payload))
				replay.Header = request.Header.Clone()
				result = httptest.NewRecorder()
				engine.ServeHTTP(result, replay)
				assert.Equal(t, http.StatusConflict, result.Code)
			}
		})
	}
}

// One peer may rotate without splitting its nonce domain or weakening other
// peers. A reply must always use the exact key that authenticated the body.
func TestSatelliteSyncRotationWindow(t *testing.T) {
	setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SatelliteSyncNonce{}))
	t.Setenv("SATELLITE_ROLE", "primary")
	const node = "test-us2b"
	previous, current := strings.Repeat("old-test-", 5), strings.Repeat("new-test-", 5)
	peers, err := common.Marshal(map[string]string{node: current, "another": current})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	path := filepath.Join(t.TempDir(), "prior")
	t.Setenv("SATELLITE_SYNC_PREVIOUS_FILE", path)
	now := time.Now().Unix()
	writeKey := func(from, until int64, id string) {
		t.Helper()
		raw, err := common.Marshal(map[string]any{"node": id, "secret": previous, "from": from, "until": until})
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, raw, 0600))
	}
	router := gin.New()
	router.POST(service.SatelliteSyncPath, SatelliteSync)
	send := func(id, admission, bodyKey string, n int, want int) {
		t.Helper()
		stamp, nonce := fmt.Sprint(now), fmt.Sprintf("%048x", n)
		body := []byte(`{"version":1,"mode":"logs"}`)
		request := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, bytes.NewReader(body))
		request.Header.Set("X-Satellite-Node", id)
		request.Header.Set("X-Satellite-Time", stamp)
		request.Header.Set("X-Satellite-Nonce", nonce)
		request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(admission, "admission", id, stamp, nonce, nil))
		request.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(bodyKey, "request", id, stamp, nonce, body))
		rr := httptest.NewRecorder()
		router.ServeHTTP(rr, request)
		require.Equal(t, want, rr.Code)
		assert.NotContains(t, rr.Body.String(), previous)
		assert.NotContains(t, rr.Body.String(), current)
		if want == http.StatusOK {
			assert.Equal(t, service.SatelliteSyncSignature(bodyKey, "response", id, stamp, nonce, rr.Body.Bytes()), rr.Header().Get("X-Satellite-Signature"))
		}
	}
	send(node, previous, previous, 1, http.StatusUnauthorized)
	writeKey(now-1, now+600, node)
	send("another", previous, previous, 1, http.StatusUnauthorized)
	send(node, current, previous, 1, http.StatusUnauthorized)
	send(node, previous, current, 1, http.StatusUnauthorized)
	send(node, previous, previous, 1, http.StatusOK)
	send(node, current, current, 1, http.StatusConflict)
	send(node, current, current, 2, http.StatusOK)
	writeKey(now-10, now-1, node)
	send(node, previous, previous, 3, http.StatusUnauthorized)
	writeKey(now+60, now+600, node)
	send(node, previous, previous, 3, http.StatusUnauthorized)
	writeKey(now-1, now+3600, node)
	send(node, previous, previous, 3, http.StatusUnauthorized)
	writeKey(now-1, now+600, "unregistered")
	send("unregistered", previous, previous, 3, http.StatusUnauthorized)
	writeKey(now-1, now+600, node)
	require.NoError(t, os.Chmod(path, 0644))
	send(node, previous, previous, 3, http.StatusUnauthorized)
	require.NoError(t, os.Chmod(path, 0600))
	require.NoError(t, os.Rename(path, path+".disabled"))
	require.NoError(t, os.Symlink(path+".disabled", path))
	send(node, previous, previous, 3, http.StatusUnauthorized)
	require.NoError(t, os.Remove(path))
	send(node, previous, previous, 3, http.StatusUnauthorized)
	send(node, current, current, 3, http.StatusOK)
}

func TestSatelliteSyncCompressedQueues(t *testing.T) {
	setupSecurityEnrollmentTest(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, model.DB.AutoMigrate(&model.SatelliteSyncNonce{}, &model.SystemInstance{}))
	require.NoError(t, model.LOG_DB.AutoMigrate(&model.RequestTrace{}))
	require.NoError(t, model.MigrateSatelliteLogSync())
	secret := strings.Repeat("test-secret-", 4)
	peers, err := common.Marshal(map[string]string{"test-us2": secret})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	engine := gin.New()
	engine.POST(service.SatelliteSyncPath, SatelliteSync)
	type syncCase struct {
		name, payload, encoding string
		status, acknowledged    int
	}
	cases := []syncCase{
		{"heartbeat does not export configuration", `{"version":1,"mode":"heartbeat","instance":{"schema_version":1,"node":{"name":"test-us2"},"role":{"is_satellite":true},"runtime":{"started_at":1},"satellite_sync":{"updated_at":100,"logs":{"updated_at":90,"last_transfer_at_ms":85001},"traces":{"updated_at":99,"active":true,"last_started_at_ms":99002}}}}`, "gzip", http.StatusOK, 0},
		{"heartbeat requires identity", `{"version":1,"mode":"heartbeat"}`, "gzip", http.StatusBadRequest, 0},
		{"heartbeat cannot mutate accounting", `{"version":1,"mode":"heartbeat","instance":{},"accounting":[{}]}`, "gzip", http.StatusBadRequest, 0},
		{"heartbeat cannot deliver events", `{"version":1,"mode":"heartbeat","instance":{},"events":[{"kind":"log"}]}`, "gzip", http.StatusBadRequest, 0},
		{"heartbeat cannot change identity", `{"version":1,"mode":"heartbeat","instance":{"schema_version":1,"node":{"name":"other-node"},"role":{"is_satellite":true},"runtime":{"started_at":1}}}`, "gzip", http.StatusBadRequest, 0},
		{"logs do not export configuration", `{"version":1,"mode":"logs"}`, "gzip", http.StatusOK, 0},
		{"traces do not export configuration", `{"version":1,"mode":"traces"}`, "gzip", http.StatusOK, 0},
		{"uncompressed peer", `{"version":1,"mode":"logs"}`, "", http.StatusOK, 0},
		{"logs cannot mutate accounting", `{"version":1,"mode":"logs","accounting":[{}]}`, "gzip", http.StatusBadRequest, 0},
		{"configuration cannot import logs", `{"version":1,"mode":"config","events":[{"kind":"log"}]}`, "gzip", http.StatusBadRequest, 0},
		{"traces cannot import logs", `{"version":1,"mode":"traces","events":[{"kind":"log"}]}`, "gzip", http.StatusBadRequest, 0},
		{"logs cannot import traces", `{"version":1,"mode":"logs","events":[{"kind":"trace"}]}`, "gzip", http.StatusBadRequest, 0},
		{"unknown mode", `{"version":1,"mode":"unknown"}`, "gzip", http.StatusBadRequest, 0},
		{"unsupported encoding", `{"version":1,"mode":"logs"}`, "br", http.StatusBadRequest, 0},
		{"tampered compressed body", `{"version":1,"mode":"logs"}`, "gzip", http.StatusUnauthorized, 0},
		{"malformed gzip", `{"version":1,"mode":"logs"}`, "gzip", http.StatusBadRequest, 0},
	}
	for _, batch := range []struct {
		name, mode    string
		count, status int
	}{
		{"trace batch accepts 128", "traces", 128, http.StatusOK},
		{"trace batch rejects 129", "traces", 129, http.StatusBadRequest},
		{"legacy batch retains 64 limit", "", 65, http.StatusBadRequest},
		{"log batch retains 64 limit", "logs", 65, http.StatusBadRequest},
	} {
		request := service.SatelliteSyncRequest{Version: 1, Mode: batch.mode}
		for index := range batch.count {
			id := index + 1
			payload, err := common.Marshal(model.RequestTrace{Id: id, TraceId: fmt.Sprintf("bounded-trace-%d", id), CreatedAt: 1, Body: "{}", BodySize: 2})
			require.NoError(t, err)
			kind := "trace"
			if batch.mode == "logs" {
				kind = "log"
			}
			request.Events = append(request.Events, model.SatelliteLogEvent{ID: int64(id), Kind: kind, SourceID: fmt.Sprint(id), Payload: payload})
		}
		payload, err := common.Marshal(request)
		require.NoError(t, err)
		acknowledged := 0
		if batch.status == http.StatusOK {
			acknowledged = batch.count
		}
		cases = append(cases, syncCase{batch.name, string(payload), "gzip", batch.status, acknowledged})
	}
	for index, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body := []byte(tc.payload)
			wire := body
			if tc.encoding == "gzip" {
				wire, err = service.EncodeSatelliteSyncBody(body)
				require.NoError(t, err)
			}
			if tc.name == "malformed gzip" {
				wire = []byte("invalid gzip")
			}
			if tc.name == "tampered compressed body" {
				wire, err = service.EncodeSatelliteSyncBody([]byte(`{"version":1,"mode":"traces"}`))
				require.NoError(t, err)
			}
			node, timestamp, nonce := "test-us2", fmt.Sprint(time.Now().Unix()), fmt.Sprintf("%048x", index+1)
			request := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, bytes.NewReader(wire))
			request.Header.Set("Content-Encoding", tc.encoding)
			request.Header.Set("Accept-Encoding", "gzip")
			request.Header.Set("X-Satellite-Node", node)
			request.Header.Set("X-Satellite-Time", timestamp)
			request.Header.Set("X-Satellite-Nonce", nonce)
			request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", node, timestamp, nonce, nil))
			request.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", node, timestamp, nonce, body))
			response := httptest.NewRecorder()
			engine.ServeHTTP(response, request)
			require.Equal(t, tc.status, response.Code)
			if tc.status != http.StatusOK {
				assert.NotContains(t, response.Body.String(), secret)
				return
			}
			assert.Equal(t, "gzip", response.Header().Get("Content-Encoding"))
			decoded, err := service.DecodeSatelliteSyncBody(response.Body.Bytes(), response.Header().Get("Content-Encoding"))
			require.NoError(t, err)
			expected := service.SatelliteSyncSignature(secret, "response", node, timestamp, nonce, decoded)
			assert.True(t, hmac.Equal([]byte(expected), []byte(response.Header().Get("X-Satellite-Signature"))))
			var result service.SatelliteSyncResponse
			require.NoError(t, common.Unmarshal(decoded, &result))
			assert.Nil(t, result.Config, "queue-only delivery does not depend on configuration tables")
			require.Len(t, result.Acknowledged, tc.acknowledged)
			if tc.name == "heartbeat does not export configuration" {
				var instance model.SystemInstance
				require.NoError(t, model.DB.Where("node_name = ?", "test-us2").Take(&instance).Error)
				var info service.SystemInstanceInfo
				require.NoError(t, common.UnmarshalJsonStr(instance.Info, &info))
				require.NotNil(t, info.SatelliteSync)
				assert.EqualValues(t, 90, info.SatelliteSync.Logs.UpdatedAt)
				assert.EqualValues(t, 85001, info.SatelliteSync.Logs.LastTransferAtMS)
				assert.EqualValues(t, 99, info.SatelliteSync.Traces.UpdatedAt)
				assert.True(t, info.SatelliteSync.Traces.Active)
			}
			for index, id := range result.Acknowledged {
				assert.EqualValues(t, index+1, id)
			}
			if tc.acknowledged > 0 {
				var count int64
				require.NoError(t, model.LOG_DB.Model(&model.RequestTrace{}).Where("trace_id LIKE ?", "bounded-trace-%").Count(&count).Error)
				assert.EqualValues(t, tc.acknowledged, count, "ACKs follow the committed trace batch")
			}
			replay := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, bytes.NewReader(wire))
			replay.Header = request.Header.Clone()
			response = httptest.NewRecorder()
			engine.ServeHTTP(response, replay)
			assert.Equal(t, http.StatusConflict, response.Code, "compressed requests retain durable replay protection")
		})
	}
	// A tiny wire payload must not bypass the expanded request limit.
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, err = io.CopyN(writer, strings.NewReader(strings.Repeat("x", int(service.SatelliteSyncBodyLimit)+1)), service.SatelliteSyncBodyLimit+1)
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	_, err = service.DecodeSatelliteSyncBody(compressed.Bytes(), "gzip")
	assert.ErrorIs(t, err, service.ErrSatelliteSyncBodyTooLarge)
}

func TestSatelliteKeyUsageRequiresScopedSignaturesAndDurableAcknowledgements(t *testing.T) {
	setupSecurityEnrollmentTest(t)
	t.Setenv("SATELLITE_ROLE", "primary")
	require.NoError(t, model.DB.AutoMigrate(&model.SatelliteSyncNonce{}))
	require.NoError(t, model.MigrateKeyUsageArchive(model.DB))
	secret := strings.Repeat("archive-test-secret-", 3)
	peers, err := common.Marshal(map[string]string{"archive-us2": secret, "primary": secret, "PRIMARY": secret, "Primary": secret})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	engine := gin.New()
	engine.POST(service.SatelliteSyncPath, SatelliteSync)
	startedAt := time.Now().Add(-25 * time.Hour).UnixMilli()
	event := keyusage.Event{ID: "signed-archive-attempt", KeyIdentity: strings.Repeat("a", 64), StartedAt: startedAt, Status: "finished", InputTokens: 11, OutputTokens: 7, Revision: 2}
	raw, err := common.Marshal(event)
	require.NoError(t, err)
	archive := model.KeyUsageArchivePayload{Operation: "archive", ChannelID: 2, Snapshots: []keyusage.ArchiveSnapshot{{Event: event, Raw: string(raw)}}}
	missingFinish := model.KeyUsageArchivePayload{Operation: "finish", ChannelID: 2,
		Reservation: &keyusage.Reservation{ChannelID: 2, ID: "not-yet-archived", KeyIdentity: event.KeyIdentity, StartedAt: startedAt / 1000},
		Observation: &keyusage.Observation{InputTokens: 17, OutputTokens: 3}}
	encodeDelivery := func(id int64, payload model.KeyUsageArchivePayload) model.SatelliteLogEvent {
		encoded, encodeErr := common.Marshal(payload)
		require.NoError(t, encodeErr)
		digest := sha256.Sum256(encoded)
		return model.SatelliteLogEvent{ID: id, Kind: "key_usage", SourceID: fmt.Sprintf("%x", digest), Payload: encoded}
	}
	// The missing settlement comes first: it must not prevent the independent
	// archive from committing, and must never appear in the acknowledgement.
	base := service.SatelliteSyncRequest{Version: 1, Mode: service.SatelliteSyncModeKeyUsage,
		Events: []model.SatelliteLogEvent{encodeDelivery(20, missingFinish), encodeDelivery(10, archive)}}
	send := func(payload service.SatelliteSyncRequest, node, nonce string, mutate func(*http.Request)) *httptest.ResponseRecorder {
		body, marshalErr := common.Marshal(payload)
		require.NoError(t, marshalErr)
		stamp := fmt.Sprint(time.Now().Unix())
		request := httptest.NewRequest(http.MethodPost, service.SatelliteSyncPath, bytes.NewReader(body))
		request.Header.Set("X-Satellite-Node", node)
		request.Header.Set("X-Satellite-Time", stamp)
		request.Header.Set("X-Satellite-Nonce", nonce)
		request.Header.Set("X-Satellite-Authorization", service.SatelliteSyncSignature(secret, "admission", node, stamp, nonce, nil))
		request.Header.Set("X-Satellite-Signature", service.SatelliteSyncSignature(secret, "request", node, stamp, nonce, body))
		if mutate != nil {
			mutate(request)
		}
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		assert.NotContains(t, response.Body.String(), secret)
		assert.Equal(t, "no-store", response.Header().Get("Cache-Control"))
		if response.Code == http.StatusOK {
			expected := service.SatelliteSyncSignature(secret, "response", node, stamp, nonce, response.Body.Bytes())
			assert.True(t, hmac.Equal([]byte(expected), []byte(response.Header().Get("X-Satellite-Signature"))), "the exact partial ACK is authenticated")
		}
		return response
	}
	for index, tc := range []struct {
		name, node, mode, digest string
		mutate                   func(*http.Request)
		status                   int
	}{
		{name: "missing admission", node: "archive-us2", mode: "key_usage", mutate: func(r *http.Request) { r.Header.Del("X-Satellite-Authorization") }, status: http.StatusUnauthorized},
		{name: "wrong body signature", node: "archive-us2", mode: "key_usage", mutate: func(r *http.Request) { r.Header.Set("X-Satellite-Signature", strings.Repeat("0", 64)) }, status: http.StatusUnauthorized},
		{name: "unregistered sender", node: "other-us2", mode: "key_usage", status: http.StatusUnauthorized},
		{name: "reserved primary identity", node: "primary", mode: "key_usage", status: http.StatusBadRequest},
		{name: "reserved uppercase primary identity", node: "PRIMARY", mode: "key_usage", status: http.StatusBadRequest},
		{name: "reserved mixed-case primary identity", node: "Primary", mode: "key_usage", status: http.StatusBadRequest},
		{name: "configuration cannot import key history", node: "archive-us2", mode: "config", status: http.StatusBadRequest},
		{name: "legacy exchange cannot import key history", node: "archive-us2", mode: "", status: http.StatusBadRequest},
		{name: "logs cannot import key history", node: "archive-us2", mode: "logs", status: http.StatusBadRequest},
		{name: "key history cannot export configuration", node: "archive-us2", mode: "key_usage", digest: "configuration-digest", status: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := base
			request.Mode, request.ConfigDigest = tc.mode, tc.digest
			response := send(request, tc.node, fmt.Sprintf("%048x", index+1), tc.mutate)
			assert.Equal(t, tc.status, response.Code)
			var count int64
			require.NoError(t, model.DB.Model(&model.KeyUsageArchive{}).Count(&count).Error)
			assert.Zero(t, count, "rejected requests cannot persist or acknowledge history")
			assert.Empty(t, response.Header().Get("X-Satellite-Signature"))
		})
	}
	nonce := fmt.Sprintf("%048x", 100)
	accepted := send(base, "archive-us2", nonce, nil)
	require.Equal(t, http.StatusOK, accepted.Code)
	var result service.SatelliteSyncResponse
	require.NoError(t, common.Unmarshal(accepted.Body.Bytes(), &result))
	assert.Equal(t, []int64{10}, result.Acknowledged)
	assert.Nil(t, result.Config)
	assert.Empty(t, result.DailyQuota)
	var rows []model.KeyUsageArchive
	require.NoError(t, model.DB.Order("id").Find(&rows).Error)
	require.Len(t, rows, 1)
	assert.Equal(t, "archive-us2", rows[0].SourceNode)
	assert.Equal(t, event.ID, rows[0].ReservationID)
	assert.Equal(t, event.InputTokens, rows[0].InputTokens)
	assert.Equal(t, event.OutputTokens, rows[0].OutputTokens)
	assert.Equal(t, event.Revision, rows[0].Revision)
	assert.Nil(t, rows[0].CostUSD)
	assert.Equal(t, http.StatusConflict, send(base, "archive-us2", nonce, nil).Code, "the signed request nonce cannot be replayed")

	// A new authenticated retry ACKs the already-durable event once; the absent
	// baseline remains pending rather than manufacturing a successful settlement.
	retried := send(base, "archive-us2", fmt.Sprintf("%048x", 101), nil)
	require.Equal(t, http.StatusOK, retried.Code)
	require.NoError(t, common.Unmarshal(retried.Body.Bytes(), &result))
	assert.Equal(t, []int64{10}, result.Acknowledged)
	missingOnly := base
	missingOnly.Events = base.Events[:1]
	deferred := send(missingOnly, "archive-us2", fmt.Sprintf("%048x", 102), nil)
	require.Equal(t, http.StatusOK, deferred.Code)
	require.NoError(t, common.Unmarshal(deferred.Body.Bytes(), &result))
	assert.Empty(t, result.Acknowledged)
	var count int64
	require.NoError(t, model.DB.Model(&model.KeyUsageArchive{}).Count(&count).Error)
	assert.EqualValues(t, 1, count)
}

func TestDailyQuotaManagementAndSignedAdmission(t *testing.T) {
	user, identity := setupSecurityEnrollmentTest(t)
	require.NoError(t, model.DB.AutoMigrate(&model.UserDailyQuota{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}, &model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.DailyQuotaHistoryState{}, &model.SatelliteSyncNonce{}, &model.CasbinRule{}, &model.AuthzRole{}, &model.SystemTask{}, &model.UserSubscription{}, &model.SubscriptionPlan{}))
	require.NoError(t, authz.Init(model.DB))
	t.Setenv("SATELLITE_ROLE", "primary")
	secret := strings.Repeat("daily-security-", 4)
	peers, err := common.Marshal(map[string]string{"daily-us2": secret})
	require.NoError(t, err)
	t.Setenv("SATELLITE_SYNC_NODES", string(peers))
	admin := func(c *gin.Context) { c.Set("role", common.RoleRootUser); UpdateUser(c) }
	update := func(handler gin.HandlerFunc, limit string) bool {
		payload := fmt.Sprintf(`{"id":%d,"username":%q,"display_name":%q,"group":%q%s}`, user.Id, user.Username, user.DisplayName, user.Group, limit)
		response := securityEnrollmentRequest(http.MethodPut, "/api/user/", payload, "", identity, handler)
		var result struct {
			Success bool `json:"success"`
		}
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
		return result.Success
	}
	assert.False(t, update(UpdateUser, `,"daily_quota_limit":100`), "ordinary users cannot configure their cap through the admin handler")
	assert.False(t, update(admin, `,"daily_quota_limit":-1`))
	assert.True(t, update(admin, `,"daily_quota_limit":100`))
	var stored model.User
	require.NoError(t, model.DB.First(&stored, user.Id).Error)
	assert.Equal(t, 100, stored.DailyQuotaLimit)
	require.Positive(t, stored.DailyQuotaRevision)
	assert.True(t, update(admin, ""))
	require.NoError(t, model.DB.First(&stored, user.Id).Error)
	assert.Equal(t, 100, stored.DailyQuotaLimit, "omitted field preserves configured cap")
	self := securityEnrollmentRequest(http.MethodPut, "/api/user/self", `{"display_name":"renamed","daily_quota_limit":0}`, "", identity, UpdateSelf)
	assert.NotEqual(t, http.StatusInternalServerError, self.Code)
	require.NoError(t, model.DB.First(&stored, user.Id).Error)
	assert.Equal(t, 100, stored.DailyQuotaLimit, "self profile cannot remove the cap")
	day := model.DailyQuotaDay(time.Now().Unix())
	require.NoError(t, model.MarkDailyQuotaHistoryReady(t.Context(), "primary", day, stored.DailyQuotaRevision))
	require.NoError(t, model.MarkDailyQuotaHistoryReady(t.Context(), "daily-us2", day, stored.DailyQuotaRevision))
	engine := gin.New()
	engine.POST(service.SatelliteDailyQuotaPath, SatelliteSync)
	engine.POST(service.SatelliteSyncPath, SatelliteSync)
	operation := model.DailyQuotaOperation{RequestID: "signed-budget", UserID: user.Id, ChannelID: 23, StartedAt: time.Now().Unix(), Revision: 1, Action: "reserve", Amount: 60}
	requestBody := service.SatelliteSyncRequest{Version: 1, Mode: "daily_quota", DailyQuota: []model.DailyQuotaOperation{operation}}
	serial := 0
	send := func(path, signPath string, payload []byte, nonce string) *httptest.ResponseRecorder {
		serial++
		if nonce == "" {
			nonce = fmt.Sprintf("%048x", 1000+serial)
		}
		stamp := fmt.Sprint(time.Now().Unix())
		request := httptest.NewRequest(http.MethodPost, path, bytes.NewReader(payload))
		request.Header.Set("X-Satellite-Node", "daily-us2")
		request.Header.Set("X-Satellite-Time", stamp)
		request.Header.Set("X-Satellite-Nonce", nonce)
		request.Header.Set("X-Satellite-Authorization", service.SatelliteEndpointSignature(secret, "admission", signPath, "daily-us2", stamp, nonce, nil))
		request.Header.Set("X-Satellite-Signature", service.SatelliteEndpointSignature(secret, "request", signPath, "daily-us2", stamp, nonce, payload))
		response := httptest.NewRecorder()
		engine.ServeHTTP(response, request)
		if response.Code == http.StatusOK {
			assert.Equal(t, service.SatelliteEndpointSignature(secret, "response", path, "daily-us2", stamp, nonce, response.Body.Bytes()), response.Header().Get("X-Satellite-Signature"))
		}
		return response
	}
	body, err := common.Marshal(requestBody)
	require.NoError(t, err)
	assert.Equal(t, http.StatusUnauthorized, send(service.SatelliteDailyQuotaPath, service.SatelliteSyncPath, body, "").Code, "signatures are bound to their endpoint")
	assert.Equal(t, http.StatusBadRequest, send(service.SatelliteSyncPath, service.SatelliteSyncPath, body, "").Code, "old replication path cannot bypass admission budget")
	nonce := strings.Repeat("b", 48)
	accepted := send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, body, nonce)
	require.Equal(t, http.StatusOK, accepted.Code, accepted.Body.String())
	var result service.SatelliteSyncResponse
	require.NoError(t, common.Unmarshal(accepted.Body.Bytes(), &result))
	require.Len(t, result.DailyQuota, 1)
	assert.Empty(t, result.DailyQuota[0].Code)
	assert.Equal(t, operation.ChannelID, result.DailyQuota[0].ChannelID)
	assert.Nil(t, result.Config)
	assert.Empty(t, result.Acknowledged)
	assert.Equal(t, http.StatusConflict, send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, body, nonce).Code)
	repeat := send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, body, "")
	require.Equal(t, http.StatusOK, repeat.Code)
	var budget model.UserDailyQuota
	require.NoError(t, model.DB.Where("user_id = ? AND day = ?", user.Id, day).First(&budget).Error)
	assert.EqualValues(t, 60, budget.Reserved)
	for _, action := range []string{"settle", "reserve"} {
		missing := service.SatelliteSyncRequest{Version: 1, Mode: "daily_quota", DailyQuota: []model.DailyQuotaOperation{{RequestID: "deleted-peer-" + action, UserID: user.Id + 999999, StartedAt: time.Now().Unix(), Revision: 1, Action: action, Amount: 5}}}
		payload, err := common.Marshal(missing)
		require.NoError(t, err)
		response := send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, payload, "")
		require.Equal(t, http.StatusOK, response.Code)
		var reply service.SatelliteSyncResponse
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &reply))
		require.Len(t, reply.DailyQuota, 1)
		if action == "settle" {
			assert.Equal(t, "user_deleted", reply.DailyQuota[0].Code)
		} else {
			assert.Equal(t, "unavailable", reply.DailyQuota[0].Code)
		}
	}
	for _, bad := range []string{`{"version":1,"mode":"logs"}`, `{"version":1,"mode":"daily_quota","accounting":[{}]}`, `{"version":1,"mode":"daily_quota","events":[{}]}`, `{"version":1,"mode":"daily_quota","instance":{}}`, `{"version":1,"mode":"daily_quota","daily_quota_version":-1}`} {
		assert.Equal(t, http.StatusBadRequest, send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, []byte(bad), "").Code)
	}
	requestBody.DailyQuota = make([]model.DailyQuotaOperation, 65)
	tooMany, err := common.Marshal(requestBody)
	require.NoError(t, err)
	assert.Equal(t, http.StatusBadRequest, send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, tooMany, "").Code)
	assert.Equal(t, http.StatusRequestEntityTooLarge, send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, []byte(strings.Repeat("x", (64<<10)+1)), "").Code)
	require.NoError(t, model.ApplyDailyQuotaOperation(t.Context(), "primary", model.DailyQuotaOperation{
		RequestID: "self-daily-charge", UserID: user.Id, StartedAt: time.Now().Unix(), Revision: 1, Action: "settle", Amount: 40,
	}))
	for _, unlimited := range []bool{false, true} {
		if unlimited {
			require.True(t, update(admin, `,"daily_quota_limit":0`))
		}
		response := securityEnrollmentRequest(http.MethodGet, "/api/user/self?id=999999&user_id=999999", "", "", identity, GetSelf)
		var profile struct {
			Success bool `json:"success"`
			Data    struct {
				ID         int `json:"id"`
				DailyQuota *struct {
					Day       int64  `json:"day"`
					ResetAt   int64  `json:"reset_at"`
					Limit     int64  `json:"limit"`
					Used      int64  `json:"used"`
					Reserved  int64  `json:"reserved"`
					Remaining *int64 `json:"remaining"`
				} `json:"daily_quota"`
			} `json:"data"`
		}
		require.NoError(t, common.Unmarshal(response.Body.Bytes(), &profile))
		require.True(t, profile.Success, response.Body.String())
		assert.Equal(t, user.Id, profile.Data.ID)
		require.NotNil(t, profile.Data.DailyQuota)
		usage := profile.Data.DailyQuota
		assert.Equal(t, day, usage.Day)
		assert.Equal(t, day+24*60*60, usage.ResetAt)
		assert.EqualValues(t, 40, usage.Used)
		assert.EqualValues(t, 60, usage.Reserved)
		if unlimited {
			assert.Zero(t, usage.Limit)
			assert.Nil(t, usage.Remaining)
		} else {
			assert.EqualValues(t, 100, usage.Limit)
			require.NotNil(t, usage.Remaining)
			assert.Zero(t, *usage.Remaining, "available daily allowance excludes in-flight reservations")
		}
	}
	t.Run("administrator reads daily usage without exposing other accounts to self", func(t *testing.T) {
		operator := model.User{Username: "daily-quota-admin", AffCode: "daily-quota-admin", Role: common.RoleRootUser, Status: common.UserStatusEnabled, AuthVersion: 1, Group: "default"}
		require.NoError(t, model.DB.Create(&operator).Error)
		require.NoError(t, model.PublishUserAuthCache(operator.Id))
		adminSession, err := service.CreateLoginSession(operator.Id, "password", "127.0.0.1", "daily-admin-test")
		require.NoError(t, err)
		userSession, err := service.CreateLoginSession(user.Id, "password", "127.0.0.1", "daily-user-test")
		require.NoError(t, err)
		routes := gin.New()
		routes.GET("/api/user/", middleware.AdminAuth(), GetAllUsers)
		routes.GET("/api/user/search", middleware.AdminAuth(), SearchUsers)
		routes.GET("/api/user/:id", middleware.AdminAuth(), GetUser)
		type item struct {
			ID         int                        `json:"id"`
			DailyQuota *model.UserDailyQuotaUsage `json:"daily_quota"`
		}
		paths := []string{"/api/user/?page_size=1&sort_by=id&sort_order=asc", "/api/user/search?keyword=" + user.Username, fmt.Sprintf("/api/user/%d", user.Id)}
		for _, path := range paths {
			for _, auth := range []struct {
				token  string
				status int
			}{{"", http.StatusUnauthorized}, {userSession.AccessToken, http.StatusForbidden}, {adminSession.AccessToken, http.StatusOK}} {
				request := httptest.NewRequest(http.MethodGet, path, nil)
				if auth.token != "" {
					request.Header.Set("Authorization", "Bearer "+auth.token)
				}
				response := httptest.NewRecorder()
				routes.ServeHTTP(response, request)
				require.Equal(t, auth.status, response.Code, response.Body.String())
				if auth.status != http.StatusOK {
					assert.NotContains(t, response.Body.String(), `"daily_quota"`)
					continue
				}
				var result struct {
					Success bool `json:"success"`
					Data    struct {
						ID         int                        `json:"id"`
						DailyQuota *model.UserDailyQuotaUsage `json:"daily_quota"`
						Items      []item                     `json:"items"`
					} `json:"data"`
				}
				require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
				require.True(t, result.Success, response.Body.String())
				value := item{ID: result.Data.ID, DailyQuota: result.Data.DailyQuota}
				if result.Data.Items != nil {
					require.Len(t, result.Data.Items, 1, "the usage response retains pagination and search scope")
					value = result.Data.Items[0]
				}
				assert.Equal(t, user.Id, value.ID)
				require.NotNil(t, value.DailyQuota)
				assert.EqualValues(t, 40, value.DailyQuota.Used)
				assert.EqualValues(t, 60, value.DailyQuota.Reserved)
				assert.Zero(t, value.DailyQuota.Limit)
				assert.Nil(t, value.DailyQuota.Remaining)
			}
		}
		require.NoError(t, model.DB.Callback().Query().Before("gorm:query").Register("test:admin_daily_usage_unavailable", func(tx *gorm.DB) {
			if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "UserDailyQuota" {
				tx.AddError(errors.New("daily usage unavailable"))
			}
		}))
		t.Cleanup(func() { require.NoError(t, model.DB.Callback().Query().Remove("test:admin_daily_usage_unavailable")) })
		for _, path := range paths {
			request := httptest.NewRequest(http.MethodGet, path, nil)
			request.Header.Set("Authorization", "Bearer "+adminSession.AccessToken)
			response := httptest.NewRecorder()
			routes.ServeHTTP(response, request)
			assert.Equal(t, http.StatusOK, response.Code)
			assert.Contains(t, response.Body.String(), `"success":true`)
			assert.Contains(t, response.Body.String(), `"daily_quota":null`, "unavailable usage never becomes a zero-filled progress bar")
		}
	})
	require.True(t, update(admin, `,"daily_quota_limit":100`))
	require.NoError(t, model.DB.First(&stored, user.Id).Error)
	require.NoError(t, model.MarkDailyQuotaHistoryReady(t.Context(), "primary", day, stored.DailyQuotaRevision))
	require.NoError(t, model.MarkDailyQuotaHistoryReady(t.Context(), "daily-us2", day, stored.DailyQuotaRevision))
	operation.RequestID = "offline-admitted-budget"
	operation.Amount = 1
	requestBody.DailyQuota = []model.DailyQuotaOperation{operation}
	body, err = common.Marshal(requestBody)
	require.NoError(t, err)
	legacyAdmission := send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, body, "")
	require.Equal(t, http.StatusOK, legacyAdmission.Code)
	require.NoError(t, common.Unmarshal(legacyAdmission.Body.Bytes(), &result))
	require.Len(t, result.DailyQuota, 1)
	assert.Equal(t, "limit_exceeded", result.DailyQuota[0].Code, "old clients still receive an admission decision")
	requestBody.DailyQuotaLocalAdmission = true
	body, err = common.Marshal(requestBody)
	require.NoError(t, err)
	for range 2 {
		accepted := send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, body, "")
		require.Equal(t, http.StatusOK, accepted.Code, accepted.Body.String())
		var result service.SatelliteSyncResponse
		require.NoError(t, common.Unmarshal(accepted.Body.Bytes(), &result))
		require.Len(t, result.DailyQuota, 1)
		assert.Empty(t, result.DailyQuota[0].Code, "already admitted work must not be lost when global use passes the cap")
		assert.True(t, result.DailyQuotaLocalAdmission)
		assert.Nil(t, result.DailyQuotaSnapshot, "operation ACKs do not perform a global snapshot query")
	}
	require.NoError(t, model.DB.Where("user_id = ? AND day = ?", user.Id, day).First(&budget).Error)
	assert.EqualValues(t, 61, budget.Reserved, "replayed async reservations count once")
	poll := service.SatelliteSyncRequest{Version: 1, Mode: "daily_quota", DailyQuotaLocalAdmission: true, DailyQuotaSnapshotRequested: true}
	body, err = common.Marshal(poll)
	require.NoError(t, err)
	response := send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, body, "")
	require.Equal(t, http.StatusOK, response.Code, response.Body.String())
	require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
	require.NotNil(t, result.DailyQuotaSnapshot)
	assert.True(t, result.DailyQuotaSnapshot.Ready)
	require.Len(t, result.DailyQuotaSnapshot.Users, 1)
	assert.EqualValues(t, 40, result.DailyQuotaSnapshot.Users[0].Used)
	assert.EqualValues(t, 61, result.DailyQuotaSnapshot.Users[0].OwnReserved)
	assert.Equal(t, http.StatusBadRequest, send(service.SatelliteSyncPath, service.SatelliteSyncPath, []byte(`{"version":1,"mode":"config","daily_quota_local_admission":true}`), "").Code)
	assert.Equal(t, http.StatusBadRequest, send(service.SatelliteDailyQuotaPath, service.SatelliteDailyQuotaPath, []byte(`{"version":1,"mode":"daily_quota","daily_quota_snapshot_requested":true}`), "").Code)
	assert.True(t, update(admin, `,"daily_quota_limit":0`))
	require.NoError(t, model.DB.First(&stored, user.Id).Error)
	assert.Zero(t, stored.DailyQuotaLimit)
}
