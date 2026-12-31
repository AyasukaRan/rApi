package perfmetrics

import (
	"context"
	"errors"
	"net/http"
	"strings"

	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/operation_setting"
)

type Outcome string

const (
	OutcomeSuccess  Outcome = "success"
	OutcomeFailure  Outcome = "failure"
	OutcomeIgnored  Outcome = "ignored"
	OutcomeFetch404 Outcome = "fetch_404"
	OutcomeLimited  Outcome = "limited"
)

func (outcome Outcome) countsForHealth() bool {
	return outcome == OutcomeSuccess || outcome == OutcomeFailure
}

// IsLocalLimitRejection identifies a normal policy decision, not an unavailable
// budget service (503) or a provider's quota error. Never match translated text.
func IsLocalLimitRejection(err *types.NewAPIError) bool {
	if err == nil || err.GetErrorType() != types.ErrorTypeNewAPIError {
		return false
	}
	switch err.StatusCode {
	case http.StatusForbidden:
		return (err.GetErrorCode() == "daily_billing_limit" || err.GetErrorCode() == "channel_daily_billing_limit") && rootAPIError(err) == err
	case http.StatusTooManyRequests:
		switch err.GetErrorCode() {
		case "user_minute_billing_limit_exceeded", "user_concurrency_limit_exceeded", "model_request_rate_limit_exceeded", types.ErrorCodeInvalidRequest:
			return rootAPIError(err) == err
		}
	}
	return false
}

func IsBillingQueueFailure(err *types.NewAPIError) bool {
	return err != nil && err.StatusCode == http.StatusTooManyRequests && err.GetErrorType() == types.ErrorTypeNewAPIError &&
		err.GetErrorCode() == "user_billing_queue_busy" && rootAPIError(err) == err
}

// ClassifyRelayOutcome decides whether one finished relay counts as a health
// sample. Business rejections and cancellations during generation are not
// samples; a stream already completed normally without errors remains eligible
// after its context is canceled, and so does an error-free non-stream response,
// since a proxy may close the connection right after it is written.
// Classification is independent of retries, channel disabling and billing.
func ClassifyRelayOutcome(ctx context.Context, info *relaycommon.RelayInfo, apiErr *types.NewAPIError) Outcome {
	if info != nil && IsBillingQueueFailure(apiErr) {
		return OutcomeFailure
	}
	if info == nil || info.PerformanceBusinessRejection {
		return OutcomeIgnored
	}
	if apiErr != nil && errors.Is(apiErr, context.Canceled) {
		return OutcomeIgnored
	}
	stream := info.StreamStatus.OutcomeSnapshot()
	// Closing a client after a terminal response must not erase an observed
	// success or an upstream rejection that arrived before the disconnect.
	if ctx != nil && ctx.Err() == context.Canceled && (apiErr != nil || info.IsStream || info.StreamStatus != nil) && stream.Response == relaycommon.ResponseOutcomeUnknown && stream.EndReason != relaycommon.StreamEndReasonDone &&
		(apiErr == nil || apiErr.GetErrorCode() == types.ErrorCodeDoRequestFailed) {
		return OutcomeIgnored
	}
	if apiErr != nil && IsContentModerationError(apiErr) {
		if !stream.HasErrors || isContentModerationStreamStop(info.StreamStatus) {
			return OutcomeIgnored
		}
		return OutcomeFailure
	}
	if info.PerformanceFetchTarget404 && apiErr != nil && !stream.HasErrors && apiErr.GetErrorType() == types.ErrorTypeOpenAIError {
		return OutcomeFetch404
	}
	if isContentModerationStreamStop(info.StreamStatus) {
		return OutcomeIgnored
	}
	if stream.Response == relaycommon.ResponseOutcomeFailed {
		if stream.HasErrors && info.StreamStatus.TotalErrorCount() > 1 {
			return OutcomeFailure
		}
		message := ""
		if info.StreamStatus.EndError != nil {
			message = info.StreamStatus.EndError.Error()
		}
		return classifyFailure(false, stream.ErrorCode, stream.ErrorType, stream.ErrorStatus, message)
	}
	if apiErr != nil {
		if stream.HasErrors {
			return OutcomeFailure
		}
		if IsLocalLimitRejection(apiErr) {
			return OutcomeLimited
		}
		root := rootAPIError(apiErr)
		local := root.GetErrorType() == types.ErrorTypeNewAPIError
		return classifyFailure(local, string(root.GetErrorCode()), root.ToOpenAIError().Type, root.StatusCode, root.Error())
	}
	if info.StreamStatus != nil && errors.Is(info.StreamStatus.EndError, context.Canceled) {
		return OutcomeIgnored
	}
	deadlineExceeded := info.StreamStatus != nil && errors.Is(info.StreamStatus.EndError, context.DeadlineExceeded)
	if stream.Response == relaycommon.ResponseOutcomeCancelled || stream.EndReason == relaycommon.StreamEndReasonPingFail {
		return OutcomeIgnored
	}
	if stream.EndReason == relaycommon.StreamEndReasonClientGone && !deadlineExceeded {
		return OutcomeIgnored
	}
	if stream.Response == relaycommon.ResponseOutcomeIncomplete {
		switch stream.IncompleteReason {
		case "max_output_tokens", "max_tokens":
			return OutcomeSuccess
		case "content_filter", "safety", "content_policy_violation":
			return OutcomeIgnored
		default:
			return OutcomeFailure
		}
	}
	if stream.HasErrors || deadlineExceeded {
		return OutcomeFailure
	}
	switch stream.EndReason {
	case relaycommon.StreamEndReasonTimeout, relaycommon.StreamEndReasonScannerErr, relaycommon.StreamEndReasonPanic, relaycommon.StreamEndReasonHandlerStop:
		return OutcomeFailure
	}
	if stream.ExpectsTerminal && stream.Response == relaycommon.ResponseOutcomeUnknown && stream.EndReason != relaycommon.StreamEndReasonDone {
		return OutcomeFailure
	}
	return OutcomeSuccess
}

// rootAPIError follows host wrappers back to the error that describes what
// actually happened, e.g. an upstream credential error re-wrapped as a local
// invalid request.
func rootAPIError(apiErr *types.NewAPIError) *types.NewAPIError {
	for {
		var inner *types.NewAPIError
		if !errors.As(apiErr.Unwrap(), &inner) || inner == apiErr {
			return apiErr
		}
		apiErr = inner
	}
}

func classifyFailure(local bool, code, errorType string, status int, message string) Outcome {
	// Some providers wrap a 429 in a generic validation error. Its rate
	// limit still affects availability, including on a failed stream.
	if !local && status == http.StatusTooManyRequests {
		return OutcomeFailure
	}
	code, errorType = strings.ToLower(code), strings.ToLower(errorType)
	category := operation_setting.RequestErrorCategory(status, code, errorType, message)
	if category == operation_setting.ErrorCategoryCanceled || category == operation_setting.ErrorCategoryParameter {
		return OutcomeIgnored
	}
	if local {
		if strings.HasPrefix(code, "violation_fee.") {
			return OutcomeIgnored
		}
		switch types.ErrorCode(code) {
		case model.ErrorCodeChannelProbeUnavailable:
			// This request reused a recorded probe failure without contacting
			// the provider, so it is not another availability observation.
			return OutcomeIgnored
		case types.ErrorCodeInvalidRequest, types.ErrorCodeSensitiveWordsDetected, types.ErrorCodeReadRequestBodyFailed,
			types.ErrorCodeAccessDenied, types.ErrorCodeBadRequestBody,
			types.ErrorCodeInsufficientUserQuota, types.ErrorCodePreConsumeTokenQuotaFailed, types.ErrorCodePromptBlocked:
			return OutcomeIgnored
		}
		return OutcomeFailure
	}
	if category == operation_setting.ErrorCategoryService {
		return OutcomeFailure
	}
	// Specific codes take precedence over broad protocol types, because
	// providers also report invalid credentials as invalid_request_error.
	for _, value := range []string{code, errorType} {
		switch value {
		case "invalid_api_key", "api_key_invalid", "api_key_expired", "api_key_service_blocked", "invalid_authentication",
			"authentication_error", "unauthenticated", "permission_denied", "permission_error", "access_denied",
			"insufficient_quota", "quota_exceeded", "resource_exhausted", "rate_limit_exceeded", "rate_limit_error",
			"overloaded_error", "server_error", "internal_error", "service_unavailable", "model_not_found",
			"insufficient_user_quota", "pre_consume_token_quota_failed":
			return OutcomeFailure
		case "sensitive_words_detected", "prompt_blocked", "content_filter", "content_filter_error", "content_policy_violation", "responsibleaipolicyviolation", "safety":
			if status == 401 || status == 402 || status == 429 || status >= 500 {
				return OutcomeFailure
			}
			return OutcomeIgnored
		case "context_length_exceeded", "invalid_request", "invalid_request_error", "invalid_argument":
			return OutcomeIgnored
		}
		if strings.HasPrefix(value, "violation_fee.") {
			return OutcomeIgnored
		}
	}
	switch status {
	case 400, 405, 409, 413, 415, 422:
		return OutcomeIgnored
	}
	return OutcomeFailure
}
