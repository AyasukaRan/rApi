package controller

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

// The web process can only contact a locally provisioned operations socket.
// The executor owns the artifact registry and never accepts shell commands.
var operationsHTTPClient = &http.Client{
	Timeout:       8 * time.Second,
	CheckRedirect: func(_ *http.Request, _ []*http.Request) error { return http.ErrUseLastResponse },
	Transport: &http.Transport{
		MaxConnsPerHost: 4,
		IdleConnTimeout: 30 * time.Second,
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			path := os.Getenv("OPERATIONS_SOCKET")
			if !filepath.IsAbs(path) {
				return nil, os.ErrNotExist
			}
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "unix", path)
		},
	},
}

func Operations(c *gin.Context) {
	if os.Getenv("OPERATIONS_SOCKET") == "" {
		if c.Request.Method == http.MethodGet && c.Param("id") == "" {
			c.JSON(http.StatusOK, gin.H{"success": true, "enabled": false, "data": []any{}})
		} else {
			c.JSON(http.StatusServiceUnavailable, gin.H{"success": false, "message": "Operations service is not configured."})
		}
		return
	}
	path := strings.TrimPrefix(c.FullPath(), "/api/operations")
	if id := c.Param("id"); id != "" {
		if !service.ValidOperationsID(id) {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
			return
		}
		path = strings.Replace(path, ":id", id, 1)
	}
	if path == "/releases" {
		target := c.Query("target_id")
		if !service.ValidOperationsID(target) {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
			return
		}
		path += "?target_id=" + url.QueryEscape(target)
	}
	var payload []byte
	if c.Request.Method == http.MethodPost {
		if c.GetHeader("X-Operations-Request") != "1" {
			c.AbortWithStatus(http.StatusForbidden)
			return
		}
		if c.ContentType() != "application/json" {
			c.AbortWithStatus(http.StatusUnsupportedMediaType)
			return
		}
		raw, err := io.ReadAll(io.LimitReader(c.Request.Body, 4097))
		var fields map[string]any
		if err != nil || len(raw) > 4096 || common.Unmarshal(raw, &fields) != nil || fields == nil {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
			return
		}
		if path == "/runs" {
			var input struct {
				TargetID         string `json:"target_id"`
				ReleaseID        string `json:"release_id"`
				ExpectedInstance string `json:"expected_instance"`
				RequestID        string `json:"request_id"`
			}
			if len(fields) != 4 || common.Unmarshal(raw, &input) != nil || !service.ValidOperationsID(input.TargetID) || !service.ValidOperationsID(input.ReleaseID) || !service.ValidOperationsID(input.RequestID) || input.ExpectedInstance == "" || len(input.ExpectedInstance) > 256 {
				common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
				return
			}
			fields = map[string]any{"target_id": input.TargetID, "release_id": input.ReleaseID, "expected_instance": input.ExpectedInstance, "request_id": input.RequestID}
		} else {
			var input struct {
				Action           string `json:"action"`
				ExpectedRevision int64  `json:"expected_revision"`
				RequestID        string `json:"request_id"`
			}
			if len(fields) != 3 || common.Unmarshal(raw, &input) != nil {
				common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
				return
			}
			binding, err := common.Marshal(service.OperationsReleaseContext{RunID: c.Param("id"), Action: input.Action, ExpectedRevision: input.ExpectedRevision, RequestID: input.RequestID})
			if err != nil {
				common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
				return
			}
			if middleware.RequireSecurityProof(c, service.VerificationOperation{Scope: service.VerificationScopeOperationsRelease, Context: binding}) == nil {
				return
			}
			fields = map[string]any{"action": input.Action, "expected_revision": input.ExpectedRevision, "request_id": input.RequestID}
		}
		fields["actor_id"] = c.GetInt("id")
		payload, err = common.Marshal(fields)
		if err != nil {
			common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
			return
		}
	}
	request, err := http.NewRequestWithContext(c.Request.Context(), c.Request.Method, "http://operations"+path, bytes.NewReader(payload))
	if err != nil {
		common.ApiErrorStatus(c, http.StatusBadRequest, common.NewMessage("Invalid request parameters"))
		return
	}
	request.Header.Set("Content-Type", "application/json")
	response, err := operationsHTTPClient.Do(request)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"success": false, "message": "Operations service is unavailable."})
		return
	}
	defer response.Body.Close()
	body, err := io.ReadAll(io.LimitReader(response.Body, 2*1024*1024+1))
	var envelope struct {
		Success *bool `json:"success"`
	}
	if err != nil || len(body) > 2*1024*1024 || common.Unmarshal(body, &envelope) != nil || envelope.Success == nil || response.StatusCode < 200 || response.StatusCode >= 600 {
		c.JSON(http.StatusBadGateway, gin.H{"success": false, "message": "Operations service returned an invalid response."})
		return
	}
	c.Data(response.StatusCode, "application/json", body)
}
