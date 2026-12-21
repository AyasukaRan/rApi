package relay

import (
	"fmt"
	"io"
	"net/http"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	relaychannel "github.com/QuantumNous/new-api/relay/channel"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/gin-gonic/gin"
)

// PrepareResponsesRequest applies the same model, conversion and channel rules
// for HTTP and WebSocket requests. The caller closes closer after the attempt;
// passthrough bodies remain owned by the incoming request's BodyStorage.
// The returned adaptor retains route/conversion state for DoRequest/DoResponse.
func PrepareResponsesRequest(c *gin.Context, info *relaycommon.RelayInfo, req *dto.OpenAIResponsesRequest) (relaychannel.Adaptor, common.ReplayableBody, io.Closer, *types.NewAPIError) {
	info.InitChannelMeta(c)
	if info.RelayMode == relayconstant.RelayModeResponsesCompact &&
		!common.SupportsResponsesCompact(info.ChannelType, info.ApiType) {
		return nil, nil, nil, types.NewErrorWithStatusCode(
			fmt.Errorf("unsupported endpoint %q for api type %d", "/v1/responses/compact", info.ApiType),
			types.ErrorCodeInvalidRequest,
			http.StatusBadRequest,
			types.ErrOptionWithSkipRetry(),
		)
	}

	request, err := copyResponsesAttempt(req, info.ChannelType == constant.ChannelTypeDeepSeek && info.ApiType == constant.APITypeDeepSeek)
	if err != nil {
		return nil, nil, nil, types.NewError(fmt.Errorf("failed to copy responses request: %w", err), types.ErrorCodeInvalidRequest, types.ErrOptionWithSkipRetry())
	}
	if err := helper.ModelMappedHelper(c, info, request); err != nil {
		return nil, nil, nil, types.NewError(err, types.ErrorCodeChannelModelMappedError, types.ErrOptionWithSkipRetry())
	}
	if err := helper.ApplyReasoningModelSuffix(c, info, request); err != nil {
		return nil, nil, nil, newConvertRequestFailedError(c, info, err)
	}

	adaptor := GetAdaptor(info.ApiType)
	if adaptor == nil {
		return nil, nil, nil, types.NewError(fmt.Errorf("invalid api type: %d", info.ApiType), types.ErrorCodeInvalidApiType, types.ErrOptionWithSkipRetry())
	}
	adaptor.Init(info)
	if model_setting.GetGlobalSettings().PassThroughRequestEnabled || info.ChannelSetting.PassThroughBodyEnabled {
		storage, err := common.GetBodyStorage(c)
		if err != nil {
			return nil, nil, nil, types.NewError(err, types.ErrorCodeReadRequestBodyFailed, types.ErrOptionWithSkipRetry())
		}
		if apiErr := requestplugin.PassThrough(c, info, storage); apiErr != nil {
			return nil, nil, nil, apiErr
		}
		body := common.NewReplayableBodyReader(storage)
		return adaptor, body, io.NopCloser(body), nil
	}

	jsonData, apiErr := prepareResponsesJSON(c, info, adaptor, request, false)
	if apiErr != nil {
		return nil, nil, nil, apiErr
	}
	logger.LogDebug(c, "requestBody: %s", jsonData)
	body, closer, err := relaycommon.NewOutboundJSONBody(jsonData)
	if err != nil {
		return nil, nil, nil, types.NewError(err, types.ErrorCodeConvertRequestFailed, types.ErrOptionWithSkipRetry())
	}
	return adaptor, body, closer, nil
}

// DeepSeek only reads the original input. A repaired history replaces the
// entire slice, so copying its multi-megabyte backing array on every attempt
// is unnecessary. All mutable fields still get independent storage.
func copyResponsesAttempt(req *dto.OpenAIResponsesRequest, borrowInput bool) (*dto.OpenAIResponsesRequest, error) {
	if req == nil || !borrowInput {
		return common.DeepCopy(req)
	}
	fields := *req
	fields.Input = nil
	attempt, err := common.DeepCopy(&fields)
	if err != nil {
		return nil, err
	}
	attempt.Input = req.Input
	return attempt, nil
}

// Direct HTTP, WebSocket and converted Chat/Messages all share this boundary.
// A conversion that already ran the Chat hooks must not run them a second time.
func prepareResponsesJSON(c *gin.Context, info *relaycommon.RelayInfo, adaptor relaychannel.Adaptor, responsesReq *dto.OpenAIResponsesRequest, outboundApplied bool) ([]byte, *types.NewAPIError) {
	convertedRequest, err := adaptor.ConvertOpenAIResponsesRequest(c, info, *responsesReq)
	if err != nil {
		return nil, newConvertRequestFailedError(c, info, err)
	}
	relaycommon.AppendRequestConversionFromRequest(info, convertedRequest)

	finalized := false
	if f, ok := adaptor.(relaychannel.ResponsesObjectFinalizer); ok && (outboundApplied || len(info.ParamOverride) == 0 && !requestplugin.HasPlan(c)) {
		if req, ok := convertedRequest.(dto.OpenAIResponsesRequest); ok {
			convertedRequest, err = f.FinalizeResponsesObject(c, info, req)
			if err != nil {
				return nil, newConvertRequestFailedError(c, info, err)
			}
			finalized = true
		}
	}
	jsonData, err := common.Marshal(convertedRequest)
	if err != nil {
		return nil, types.NewError(err, types.ErrorCodeConvertRequestFailed, types.ErrOptionWithSkipRetry())
	}

	jsonData, err = relaycommon.RemoveDisabledFields(jsonData, info.ChannelOtherSettings, info.ChannelSetting.PassThroughBodyEnabled)
	if err != nil {
		return nil, types.NewError(err, types.ErrorCodeConvertRequestFailed, types.ErrOptionWithSkipRetry())
	}
	if !outboundApplied {
		var apiErr *types.NewAPIError
		if jsonData, apiErr = requestplugin.Outbound(c, info, jsonData); apiErr != nil {
			return nil, apiErr
		}
		if len(info.ParamOverride) > 0 {
			jsonData, err = relaycommon.ApplyParamOverrideWithRelayInfo(jsonData, info)
			if err != nil {
				return nil, newAPIErrorFromParamOverride(err)
			}
		}
	}
	if finalizer, ok := adaptor.(relaychannel.ResponsesRequestFinalizer); ok && !finalized {
		jsonData, err = finalizer.FinalizeResponsesRequest(c, info, jsonData)
		if err != nil {
			return nil, newConvertRequestFailedError(c, info, err)
		}
	}

	// Egress checks the exact body after channel normalization.
	if apiErr := requestplugin.Egress(c, info, jsonData); apiErr != nil {
		return nil, apiErr
	}

	return jsonData, nil
}
