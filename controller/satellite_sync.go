package controller

import (
	"crypto/hmac"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

// SatelliteSync is intentionally outside the browser authentication API.
// Its dedicated per-node credential grants replication, never console login.
func SatelliteSync(c *gin.Context) {
	c.Header("Cache-Control", "no-store")
	endpoint := c.Request.URL.Path
	if endpoint != service.SatelliteSyncPath && endpoint != service.SatelliteDailyQuotaPath {
		c.Status(http.StatusNotFound)
		return
	}
	dailyEndpoint := endpoint == service.SatelliteDailyQuotaPath
	if common.IsSatellite() {
		c.Status(http.StatusNotFound)
		return
	}
	var peers map[string]string
	if err := common.UnmarshalJsonStr(os.Getenv("SATELLITE_SYNC_NODES"), &peers); err != nil {
		c.Status(http.StatusNotFound)
		return
	}
	nodeID := c.GetHeader("X-Satellite-Node")
	secret := peers[nodeID]
	if !service.ValidSatelliteNodeID(nodeID) || len(secret) < 32 {
		c.Status(http.StatusUnauthorized)
		return
	}
	timestamp, nonce := c.GetHeader("X-Satellite-Time"), c.GetHeader("X-Satellite-Nonce")
	stamp, err := strconv.ParseInt(timestamp, 10, 64)
	now := time.Now().Unix()
	if err != nil || stamp < now-90 || stamp > now+90 {
		c.Status(http.StatusUnauthorized)
		return
	}
	decodedNonce, err := hex.DecodeString(nonce)
	if err != nil || len(decodedNonce) != 24 {
		c.Status(http.StatusUnauthorized)
		return
	}
	secret, authorized := service.SatelliteAdmissionKey(secret, "admission", endpoint, nodeID, timestamp, nonce, c.GetHeader("X-Satellite-Authorization"))
	if !authorized {
		c.Status(http.StatusUnauthorized)
		return
	}
	bodyLimit := int64(service.SatelliteSyncBodyLimit)
	if dailyEndpoint {
		bodyLimit = 64 << 10
		if c.GetHeader("Content-Encoding") != "" {
			c.Status(http.StatusBadRequest)
			return
		}
	}
	c.Request.Body = http.MaxBytesReader(c.Writer, c.Request.Body, bodyLimit)
	body, err := io.ReadAll(c.Request.Body)
	if err != nil {
		c.Status(http.StatusRequestEntityTooLarge)
		return
	}
	body, err = service.DecodeSatelliteSyncBody(body, c.GetHeader("Content-Encoding"))
	if err != nil {
		if errors.Is(err, service.ErrSatelliteSyncBodyTooLarge) {
			c.Status(http.StatusRequestEntityTooLarge)
		} else {
			c.Status(http.StatusBadRequest)
		}
		return
	}
	expected := service.SatelliteEndpointSignature(secret, "request", endpoint, nodeID, timestamp, nonce, body)
	if !hmac.Equal([]byte(expected), []byte(c.GetHeader("X-Satellite-Signature"))) {
		c.Status(http.StatusUnauthorized)
		return
	}
	// Durable nonce consumption applies across primary processes and restarts.
	if err := model.ClaimSatelliteNonce(c.Request.Context(), nodeID, nonce, now); err != nil {
		c.Status(http.StatusConflict)
		return
	}
	var request service.SatelliteSyncRequest
	if err := common.Unmarshal(body, &request); err != nil || request.Version != 1 || len(request.Events) > 128 || (request.Mode != "traces" && len(request.Events) > 64) || len(request.Accounting) > 100000 || len(request.DailyQuota) > 64 {
		c.Status(http.StatusBadRequest)
		return
	}
	if dailyEndpoint != (request.Mode == "daily_quota") {
		c.Status(http.StatusBadRequest)
		return
	}
	if request.PacingDemand != nil && !request.DailyQuotaSnapshotRequested {
		c.Status(http.StatusBadRequest)
		return
	}
	if len(request.OfficialSpend) > 0 && !request.KeyRoutingRequested ||
		request.KeyRoutingRequested && (request.Mode != service.SatelliteSyncModeKeyUsage || len(request.Events) != 0) {
		c.Status(http.StatusBadRequest)
		return
	}
	if common.AppComponent == common.ComponentTrace && request.Mode != "traces" ||
		common.AppComponent == common.ComponentSync && (request.Mode == "traces" || request.Mode == "" ||
			(os.Getenv("SYNC_LANE") != "" && os.Getenv("SYNC_LANE") != request.Mode)) {
		c.Status(http.StatusBadRequest)
		return
	}
	if request.Mode != "daily_quota" && (len(request.DailyQuota) > 0 || request.DailyQuotaReadyDay != 0 || request.DailyQuotaVersion != 0 || request.DailyQuotaLocalAdmission || request.DailyQuotaSnapshotRequested) {
		c.Status(http.StatusBadRequest)
		return
	}
	switch request.Mode {
	case "": // Existing nodes retain the original combined exchange.
		for _, event := range request.Events {
			if event.Kind == "key_usage" {
				c.Status(http.StatusBadRequest)
				return
			}
		}
	case "config":
		if len(request.Events) != 0 {
			c.Status(http.StatusBadRequest)
			return
		}
	case service.SatelliteSyncModeHeartbeat:
		if request.Instance == nil || len(body) > 80<<10 || len(request.Events) != 0 || len(request.Accounting) != 0 || request.ConfigDigest != "" {
			c.Status(http.StatusBadRequest)
			return
		}
	case "key_usage":
		if strings.EqualFold(nodeID, "primary") || len(request.Accounting) != 0 || request.ConfigDigest != "" || request.Instance != nil || len(request.DailyQuota) != 0 {
			c.Status(http.StatusBadRequest)
			return
		}
		for _, event := range request.Events {
			if event.Kind != "key_usage" {
				c.Status(http.StatusBadRequest)
				return
			}
		}
	case "logs", "traces":
		if len(request.Accounting) != 0 || request.ConfigDigest != "" {
			c.Status(http.StatusBadRequest)
			return
		}
		for _, event := range request.Events {
			if (request.Mode == "logs" && event.Kind != "log") ||
				(request.Mode == "traces" && event.Kind != "trace" && event.Kind != "trace_chunk") {
				c.Status(http.StatusBadRequest)
				return
			}
		}
	case "daily_quota":
		if request.DailyQuotaSnapshotRequested && (!request.DailyQuotaLocalAdmission || len(request.DailyQuota) != 0 || request.DailyQuotaReadyDay != 0) {
			c.Status(http.StatusBadRequest)
			return
		}
		if request.DailyQuotaVersion < 0 || (request.DailyQuotaVersion != 0 && request.DailyQuotaReadyDay == 0) || (request.DailyQuotaReadyDay != 0 && (len(request.DailyQuota) != 0 || request.DailyQuotaReadyDay != model.DailyQuotaDay(time.Now().Unix()))) {
			c.Status(http.StatusBadRequest)
			return
		}
		if len(request.Accounting) != 0 || len(request.Events) != 0 || request.ConfigDigest != "" || request.Instance != nil {
			c.Status(http.StatusBadRequest)
			return
		}
		for _, operation := range request.DailyQuota {
			if model.ValidateDailyQuotaOperation(operation) != nil {
				c.Status(http.StatusBadRequest)
				return
			}
		}
	default:
		c.Status(http.StatusBadRequest)
		return
	}
	if err := service.RecordSatelliteSystemInstance(c.Request.Context(), nodeID, request.Instance, common.GetTimestamp()); err != nil {
		if errors.Is(err, service.ErrInvalidSatelliteInstance) {
			c.Status(http.StatusBadRequest)
			return
		}
		// Telemetry must not block durable log and accounting delivery.
		common.SysError(common.LogText("satellite instance report failed for node %s", nodeID))
		if request.Mode == service.SatelliteSyncModeHeartbeat {
			c.Status(http.StatusServiceUnavailable)
			return
		}
	}
	if request.Mode == "" || request.Mode == "config" {
		if err := model.ApplySatelliteAccountingDeltas(c.Request.Context(), nodeID, request.Accounting); err != nil {
			common.SysError("satellite accounting import failed for node " + nodeID)
			c.Status(http.StatusConflict)
			return
		}
	}
	response := service.SatelliteSyncResponse{Version: 1, TraceEncoding: model.SatelliteTraceWireEncoding}
	if request.Mode == "daily_quota" {
		response.DailyQuota = make([]model.DailyQuotaResult, 0, len(request.DailyQuota))
		for _, operation := range request.DailyQuota {
			result := model.DailyQuotaResult{RequestID: operation.RequestID, Revision: operation.Revision, ChannelID: operation.ChannelID}
			if err := model.ApplyDailyQuotaOperation(c.Request.Context(), nodeID, operation, request.DailyQuotaLocalAdmission); err != nil {
				switch {
				case errors.Is(err, model.ErrDailyQuotaExceeded), errors.Is(err, model.ErrChannelDailyQuotaExceeded):
					result.Code = "limit_exceeded"
				case errors.Is(err, model.ErrDailyQuotaInitializing):
					result.Code = "initializing"
				case errors.Is(err, model.ErrDailyQuotaUserDeleted):
					result.Code = "user_deleted"
				default:
					result.Code = "unavailable"
				}
			}
			response.DailyQuota = append(response.DailyQuota, result)
		}
		if request.DailyQuotaReadyDay != 0 {
			if len(request.DailyQuota) != 0 || model.MarkDailyQuotaHistoryReady(c.Request.Context(), nodeID, request.DailyQuotaReadyDay, request.DailyQuotaVersion) != nil {
				c.Status(http.StatusBadRequest)
				return
			}
		}
		if request.DailyQuotaLocalAdmission {
			response.DailyQuotaLocalAdmission = true
		}
		if request.DailyQuotaSnapshotRequested {
			var err error
			response.DailyQuotaSnapshot, err = model.ExportDailyQuotaSnapshot(c.Request.Context(), nodeID)
			if err != nil {
				c.Status(http.StatusServiceUnavailable)
				return
			}
			if len(request.PacingDemand) > 0 {
				response.Pacing = service.ExchangePacingDemand(c.Request.Context(), nodeID, request.PacingDemand)
			}
		}
	}
	if request.Mode == "traces" {
		if err := model.ImportSatelliteTraceEvents(c.Request.Context(), nodeID, request.Events); err != nil {
			common.SysError("satellite trace import failed for node " + nodeID)
			c.Status(http.StatusConflict)
			return
		}
		for _, event := range request.Events {
			response.Acknowledged = append(response.Acknowledged, event.ID)
		}
	} else if request.Mode == "key_usage" {
		if request.KeyRoutingRequested {
			response.KeyRouting, err = service.ExportKeyRoutingSnapshot(c.Request.Context())
			if err != nil {
				c.Status(http.StatusServiceUnavailable)
				return
			}
			response.OfficialSpend = service.ExchangeKeySpend(c.Request.Context(), nodeID, request.OfficialSpend)
		}
		for _, event := range request.Events {
			if err := model.ImportSatelliteLogEvent(c.Request.Context(), nodeID, event); err != nil {
				if errors.Is(err, keyusage.ErrUnavailable) {
					continue
				}
				c.Status(http.StatusConflict)
				return
			}
			response.Acknowledged = append(response.Acknowledged, event.ID)
		}
	} else {
		for _, event := range request.Events {
			if err := model.ImportSatelliteLogEvent(c.Request.Context(), nodeID, event); err != nil {
				common.SysError("satellite log import failed for node " + nodeID)
				c.Status(http.StatusConflict)
				return
			}
			response.Acknowledged = append(response.Acknowledged, event.ID)
		}
	}
	if request.Mode == "" || request.Mode == "config" {
		knownDigest := ""
		if request.Mode == "config" {
			knownDigest = request.ConfigDigest
		}
		response.Config, err = model.ExportSatelliteConfig(c.Request.Context(), nodeID, knownDigest)
		if err != nil {
			common.SysError("satellite configuration export failed for node " + nodeID)
			c.Status(http.StatusInternalServerError)
			return
		}
	}
	responseBody, err := common.Marshal(response)
	if err != nil || int64(len(responseBody)) > service.SatelliteSyncBodyLimit {
		c.Status(http.StatusInternalServerError)
		return
	}
	c.Header("X-Satellite-Signature", service.SatelliteEndpointSignature(secret, "response", endpoint, nodeID, timestamp, nonce, responseBody))
	if c.GetHeader("Accept-Encoding") == "gzip" {
		responseBody, err = service.EncodeSatelliteSyncBody(responseBody)
		if err != nil {
			c.Status(http.StatusInternalServerError)
			return
		}
		c.Header("Content-Encoding", "gzip")
		c.Header("Vary", "Accept-Encoding")
	}
	c.Data(http.StatusOK, "application/json", responseBody)
}
