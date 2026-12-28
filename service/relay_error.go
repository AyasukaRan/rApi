package service

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
)

const recordedRelayErrorContextKey = "recorded_relay_error"

type recordedRelayError struct {
	requestID string
	attempt   int
	status    int
	code      types.ErrorCode
	message   string
}

// NormalizeClientCanceledRelayError keeps client disconnects out of server-500
// logs without hiding an upstream failure merely followed by a cancellation.
func NormalizeClientCanceledRelayError(ctx context.Context, err *types.NewAPIError) bool {
	if ctx == nil || ctx.Err() != context.Canceled || err == nil || !errors.Is(err, context.Canceled) {
		return false
	}
	if err.StatusCode != 499 {
		err.SetMessage("client connection closed: " + err.Error())
		err.StatusCode = 499
	}
	types.ErrOptionWithSkipRetry()(err)
	return true
}

// RecordFinalRelayErrorLog covers failures before an upstream attempt can
// record its own error. It never adds an error beside a settled consume log or
// repeats the same failed attempt; a later local failure keeps its own cause.
func RecordFinalRelayErrorLog(c *gin.Context, err *types.NewAPIError, info *relaycommon.RelayInfo) {
	if c == nil || err == nil || c.GetInt("id") <= 0 || info != nil && info.IsChannelTest {
		return
	}
	requestID := c.GetString(common.RequestIdKey)
	if value, exists := c.Get(string(constant.ContextKeyConsumeLogRequestID)); exists && value == requestID {
		return
	}
	attempt := 0
	channelID := 0
	if info != nil {
		attempt = info.RetryIndex
		channelID = info.GetChannelID()
	}
	if value, exists := c.Get(recordedRelayErrorContextKey); exists {
		if recorded, ok := value.(recordedRelayError); ok && recorded.requestID == requestID && recorded.attempt == attempt && recorded.status == err.StatusCode && recorded.code == err.GetErrorCode() && recorded.message == err.Error() {
			return
		}
	}
	RecordRelayErrorLog(c, channelID, err, info)
}

// Relay diagnostics are visible to the request owner. Keep useful upstream
// messages, but never repeat the selected secret or the provider's request ID.
func relayLogErrorText(c *gin.Context, info *relaycommon.RelayInfo, text string) string {
	if info != nil && info.ChannelMeta != nil && info.ApiKey != "" {
		text = strings.ReplaceAll(text, info.ApiKey, "[redacted]")
	}
	if upstreamID := c.GetString(common.UpstreamRequestIdKey); upstreamID != "" {
		text = strings.ReplaceAll(text, upstreamID, c.GetString(common.RequestIdKey))
	}
	return common.MaskSensitiveInfo(text, common.UpstreamAddresses(c)...)
}

// DecideRelayRetry is the single retry decision for relay attempts. The reason
// is recorded in the request policy decision events of the log details.
func DecideRelayRetry(c *gin.Context, err *types.NewAPIError, retryTimes int) PolicyDecision {
	if err == nil {
		return PolicyDecision{Action: "stop", Reason: "request_completed", Source: "system"}
	}
	if IsRequestParameterError(err) {
		return PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}
	}
	if ShouldSkipRetryAfterChannelAffinityFailure(c) {
		source := RequestPolicy(c).SessionModeSource
		if source == "" {
			source = "session_rule"
		}
		return PolicyDecision{Action: "stop", Reason: "strict_session", Source: source}
	}
	if GetChannelConstraints(c).SuppressesRetry() {
		return PolicyDecision{Action: "stop", Reason: "pinned_channel", Source: "channel_constraint"}
	}
	if types.IsChannelError(err) {
		return PolicyDecision{Action: "retry", Reason: "channel_error", Source: "system"}
	}
	if types.IsSkipRetryError(err) {
		return PolicyDecision{Action: "stop", Reason: "non_retryable_error", Source: "system"}
	}
	if retryTimes <= 0 {
		return PolicyDecision{Action: "stop", Reason: "attempt_budget_exhausted", Source: "global"}
	}
	code := err.StatusCode
	if code >= 200 && code < 300 {
		return PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}
	}
	if code < 100 || code > 599 {
		return PolicyDecision{Action: "retry", Reason: "unrecognized_status", Source: "system"}
	}
	if operation_setting.IsAlwaysSkipRetryCode(err.GetErrorCode()) || operation_setting.IsAlwaysSkipRetryStatusCode(code) {
		return PolicyDecision{Action: "stop", Reason: "system_retry_exclusion", Source: "system"}
	}
	if operation_setting.ShouldRetryByStatusCode(code) {
		return PolicyDecision{Action: "retry", Reason: "retry_status_matched", Source: "global"}
	}
	return PolicyDecision{Action: "stop", Reason: "status_not_retryable", Source: "global"}
}

func ShouldRetryRelayError(c *gin.Context, openaiErr *types.NewAPIError, retryTimes int) bool {
	return DecideRelayRetry(c, openaiErr, retryTimes).Action == "retry"
}

// Channel configuration failures can be repaired by another channel; a client
// payload rejection cannot, even when an upstream wraps it in a 5xx response.
func IsRequestParameterError(err *types.NewAPIError) bool {
	return operation_setting.ClassifyRelayError(err) == operation_setting.ErrorCategoryParameter
}

// DeepSeek shares a connection pool across credentials. A failed connection or
// service outage can affect many keys at once. Keep the failed attempt visible,
// but never require a credential recovery probe for this class of failure.
func IsDeepSeekSharedFailure(channelType int, err *types.NewAPIError) bool {
	if channelType != constant.ChannelTypeDeepSeek || err == nil || types.IsChannelError(err) {
		return false
	}
	switch err.StatusCode {
	case 401, 402, 403, 429:
		return false
	}
	switch err.GetErrorCode() {
	case types.ErrorCodeDoRequestFailed, types.ErrorCodeReadResponseBodyFailed, "upstream_stream_interrupted":
		return true
	}
	if err.StatusCode != 408 && (err.StatusCode < 500 || err.StatusCode > 599) {
		return false
	}
	switch err.ToOpenAIError().Type {
	case "authentication_error", "permission_error", "invalid_api_key", "insufficient_quota":
		return false
	}
	return RelayErrorSource(err) != "local"
}

func ProcessChannelError(c *gin.Context, channelError types.ChannelError, err *types.NewAPIError, relayInfo *relaycommon.RelayInfo) {
	if err == nil {
		return
	}
	upstreamURLs := common.UpstreamAddresses(c)
	message := relayLogErrorText(c, relayInfo, err.MaskSensitiveErrorWithStatusCode(upstreamURLs...))
	logger.LogError(c, common.LogText("channel error (channel #%d, status code: %d): %s", channelError.ChannelId, err.StatusCode, common.LocalLogPreview(message)))
	if channelError.AutoBan && !IsDeepSeekSharedFailure(channelError.ChannelType, err) && ShouldDisableChannel(err) {
		reason := message
		gopool.Go(func() {
			DisableChannel(channelError, reason)
		})
	}

	RecordRelayErrorLog(c, channelError.ChannelId, err, relayInfo)
}

// RecordRelayErrorLog writes the error log of a failed relay request when
// error logs are on. channelId is 0 for a request that reached no channel.
func RecordRelayErrorLog(c *gin.Context, channelId int, err *types.NewAPIError, relayInfo *relaycommon.RelayInfo) {
	if err != nil {
		recordTraceRejection(c, err)
	}
	if !constant.ErrorLogEnabled || !types.IsRecordErrorLog(err) {
		return
	}
	if relayInfo != nil {
		if session, ok := relayInfo.Billing.(*BillingSession); ok && session.durable {
			session.mu.Lock()
			hasConsumeLog := session.terminalStaged && session.terminalPayload != nil && session.terminalPayload.Log != nil
			session.mu.Unlock()
			if hasConsumeLog {
				// The recovery outbox owns this consumption log. Do not add a
				// second error row while its separate log database is unavailable.
				return
			}
		}
	}
	userId := c.GetInt("id")
	tokenName := c.GetString("token_name")
	modelName := c.GetString("original_model")
	tokenId := c.GetInt("token_id")
	userGroup := c.GetString("group")
	other := model.NewLogOther()
	if c.GetBool("deepseek_tts_cost_unconfirmed") || c.GetBool("deepseek_file_cost_unconfirmed") {
		other.SetAdmin("cost_unconfirmed", true)
	}
	if c.Request != nil && c.Request.URL != nil {
		other.SetPublic("request_path", c.Request.URL.Path)
	}
	other.SetPublic("error_type", err.GetErrorType())
	other.SetPublic("error_code", err.GetErrorCode())
	other.SetPublic("status_code", err.StatusCode)
	appendStreamStatus(c, relayInfo, other)
	for _, event := range RequestPolicy(c).Events() {
		if event.Decision.Action != "retry" && event.Decision.Action != "stop" {
			continue
		}
		action := event.Decision.Action
		if action == "retry" {
			action = "retry_other_key"
			if event.Decision.Reason == "same_key_transient_retry" {
				action = "retry_same_key"
			}
		}
		other.SetPublic("retry_decision", map[string]string{"action": action, "reason": event.Decision.Reason})
	}
	AppendRequestMetadata(c, relayInfo, other)
	AppendRelayLogAdminInfo(c, relayInfo, other)
	appendRequestPluginRecord(relayInfo, other)
	AppendResponseModelLogInfo(relayInfo, other)
	AppendTaskPluginContextAuditInfo(c, other)
	startTime := common.GetContextKeyTime(c, constant.ContextKeyRequestStartTime)
	if startTime.IsZero() {
		startTime = time.Now()
	}
	useTimeSeconds := int(time.Since(startTime).Seconds())
	if model.RecordErrorLog(c, userId, channelId, modelName, tokenName, relayLogErrorText(c, relayInfo, err.MaskSensitiveErrorWithStatusCode(common.UpstreamAddresses(c)...)), tokenId, useTimeSeconds, common.GetContextKeyBool(c, constant.ContextKeyIsStream), userGroup, other) {
		attempt := 0
		if relayInfo != nil {
			attempt = relayInfo.RetryIndex
		}
		c.Set(recordedRelayErrorContextKey, recordedRelayError{requestID: c.GetString(common.RequestIdKey), attempt: attempt, status: err.StatusCode, code: err.GetErrorCode(), message: err.Error()})
	}
}
