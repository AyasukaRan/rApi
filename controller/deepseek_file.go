package controller

import (
	"context"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/url"
	"path/filepath"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/billingexpr"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

func relayDeepSeekFileUpload(c *gin.Context, upload *service.DeepSeekFileUploadInfo) {
	record, payload, status, apiErr := storeDeepSeekFile(c, upload, "file-ds-"+common.GetUUID())
	if apiErr != nil {
		relayFileError(c, apiErr.StatusCode, string(apiErr.GetErrorCode()), apiErr.Error())
		return
	}
	payload, err := deepSeekFilePublicJSON(c, payload, record.FileId)
	if err != nil {
		relayFileError(c, 500, "internal_error", "failed to encode file response")
		return
	}
	c.Data(status, "application/json", payload)
}

// Explicit uploads and inline documents share the same page meter, reservation,
// provider exchange and settlement. Only the explicit endpoint writes a reply.
func storeDeepSeekFile(c *gin.Context, upload *service.DeepSeekFileUploadInfo, alias string) (record *model.RelayFile, payload []byte, status int, apiErr *types.NewAPIError) {
	if common.GetContextKeyInt(c, constant.ContextKeyChannelType) != constant.ChannelTypeDeepSeek {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("file parsing requires a DeepSeek channel"), "unsupported_channel", http.StatusBadRequest, types.ErrOptionWithSkipRetry())
	}
	info := relaycommon.GenRelayInfoOpenAI(c, &dto.GeneralOpenAIRequest{Model: "deepseek-files"})
	info.OriginModelName = "deepseek-files"
	info.InitChannelMeta(c)
	pricingBody, err := common.Marshal(map[string]any{"purpose": upload.Purpose})
	if err != nil {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("failed to prepare file pricing"), "internal_error", 500, types.ErrOptionWithSkipRetry())
	}
	info.BillingRequestInput = &billingexpr.RequestInput{Body: pricingBody}
	// Parse once at upload; later conversations pay tokens but no parsing fee.
	if upload.Purpose != "user_data" {
		basis, err := service.MeterDeepSeekFileUpload(c, upload)
		if err != nil {
			status := 400
			var apiErr *types.NewAPIError
			if errors.As(err, &apiErr) {
				status = apiErr.StatusCode
			}
			return nil, nil, 0, types.NewErrorWithStatusCode(errors.New(err.Error()), "page_count_failed", status, types.ErrOptionWithSkipRetry())
		}
		c.Set("deepseek_file_usage_basis", basis)
		usage := &billingexpr.MeteredUsage{Unit: billingexpr.BillingUnitPage, Count: upload.Pages}
		info.BillingRequestInput.MeteredUsage = usage
		info.BillingMeteredUsage = usage
		price, err := helper.ModelPriceHelper(c, info, 0, &types.TokenCountMeta{})
		if err != nil {
			return nil, nil, 0, types.NewErrorWithStatusCode(errors.New(err.Error()), "model_price_error", 400, types.ErrOptionWithSkipRetry())
		}
		if apiErr := service.PreConsumeBilling(c, price.QuotaToPreConsume, info); apiErr != nil {
			return nil, nil, 0, types.NewErrorWithStatusCode(errors.New(apiErr.Error()), "billing_failed", apiErr.StatusCode, types.ErrOptionWithSkipRetry())
		}
	}
	settled := false
	submitted := false
	defer func() {
		if !settled && info.Billing != nil {
			info.Billing.Refund(c)
		}
		if submitted && !settled {
			status := 0
			if apiErr != nil {
				status = apiErr.StatusCode
			}
			if status < 400 {
				status = 502
			}
			c.Set("deepseek_file_cost_unconfirmed", upload.Purpose != "user_data")
			c.Set("original_model", "deepseek-files")
			failure := types.NewErrorWithStatusCode(errors.New("file upload did not complete"), types.ErrorCodeBadResponse, status, types.ErrOptionWithSkipRetry())
			service.ProcessChannelError(c, types.ChannelError{ChannelId: info.ChannelId}, failure, info)
		}
	}()
	storage, err := common.GetBodyStorage(c)
	if err != nil {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("invalid upload"), "invalid_request_error", 400, types.ErrOptionWithSkipRetry())
	}
	reader, err := storage.NewReader()
	if err != nil {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("failed to read upload"), "internal_error", 500, types.ErrOptionWithSkipRetry())
	}
	defer reader.Close()
	_, params, _ := mime.ParseMediaType(c.GetHeader("Content-Type"))
	source := multipart.NewReader(reader, params["boundary"])
	pipeReader, pipeWriter := io.Pipe()
	defer pipeReader.Close()
	writer := multipart.NewWriter(pipeWriter)
	contentType := writer.FormDataContentType()
	go func() {
		var writeErr error
		defer func() { _ = pipeWriter.CloseWithError(writeErr) }()
		if writeErr = writer.WriteField("purpose", upload.Purpose); writeErr != nil {
			return
		}
		for {
			part, err := source.NextPart()
			if errors.Is(err, io.EOF) {
				break
			}
			if err != nil {
				writeErr = err
				return
			}
			if part.FormName() == "purpose" || part.FormName() == "model" {
				continue
			}
			target, err := writer.CreatePart(part.Header)
			if err != nil {
				writeErr = err
				return
			}
			if _, writeErr = io.Copy(target, part); writeErr != nil {
				return
			}
		}
		writeErr = writer.Close()
	}()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(c.Request.Context()), 260*time.Second)
	defer cancel()
	original := c.Request
	c.Request = original.WithContext(ctx)
	defer func() { c.Request = original }()
	submitted = true
	resp, err := relayFileUpstream(c, http.MethodPost, "/files", pipeReader, contentType, -1)
	if err != nil {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("file upload could not complete"), "upstream_request_failed", 502, types.ErrOptionWithSkipRetry())
	}
	defer resp.Body.Close()
	payload, err = io.ReadAll(io.LimitReader(resp.Body, relayFileMaxResponseBytes+1))
	if err != nil || len(payload) > relayFileMaxResponseBytes || !ojson.ValidBytes(payload) {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("invalid file response"), "upstream_read_failed", 502, types.ErrOptionWithSkipRetry())
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || ojson.GetBytes(payload, "error").Exists() {
		status := resp.StatusCode
		if status < 400 {
			status = http.StatusBadGateway
		}
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("provider file upload failed"), "upstream_error", status, types.ErrOptionWithSkipRetry())
	}
	id := ojson.GetBytes(payload, "id").String()
	if id == "" || len(id) > 191 {
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("provider returned no valid file id"), "upstream_error", 502, types.ErrOptionWithSkipRetry())
	}
	channel := &model.Channel{Id: info.ChannelId}
	record = &model.RelayFile{FileId: alias, UpstreamFileId: id, Provider: "deepseek", UserId: info.UserId, ChannelId: info.ChannelId,
		KeyIdentity: channel.KeyIdentity(common.GetContextKeyString(c, constant.ContextKeyChannelKey)), Model: upload.Model, Purpose: upload.Purpose, Filename: upload.Filename, Bytes: upload.Bytes, ExpiresAt: ojson.GetBytes(payload, "expires_at").Int()}
	if c.GetBool("deepseek_inline_document") && upload.ExpiresAfter > 0 {
		// A missing or unusually late provider expiry must not make a
		// temporary reference permanent.
		limit := info.StartTime.Unix() + upload.ExpiresAfter
		if record.ExpiresAt <= 0 || record.ExpiresAt > limit {
			record.ExpiresAt = limit
		}
	}
	if err = record.Insert(); err != nil {
		if deleted, deleteErr := relayFileUpstream(c, http.MethodDelete, "/files/"+url.PathEscape(id), nil, "", 0); deleteErr == nil {
			deleted.Body.Close()
		}
		return nil, nil, 0, types.NewErrorWithStatusCode(errors.New("failed to record file ownership"), "internal_error", 500, types.ErrOptionWithSkipRetry())
	}
	if upload.Purpose != "user_data" {
		service.PostTextConsumeQuota(c, info, &dto.Usage{}, nil)
	}
	settled = true
	return record, payload, resp.StatusCode, nil
}

// File IDs are resource identifiers. Only their owner-scoped aliases and the
// documented metadata leave the gateway; provider diagnostic IDs never do.
func deepSeekFilePublicJSON(c *gin.Context, payload []byte, alias string) ([]byte, error) {
	var upstream map[string]common.RawMessage
	if err := common.Unmarshal(payload, &upstream); err != nil {
		return nil, err
	}
	result := map[string]any{"id": alias}
	for _, field := range []string{"object", "bytes", "created_at", "filename", "purpose", "expires_at", "deleted"} {
		if value, ok := upstream[field]; ok {
			result[field] = value
		}
	}
	if strings.Contains(c.GetHeader("anthropic-beta"), "files-api-2025-04-14") {
		if ojson.GetBytes(payload, "deleted").Bool() {
			return common.Marshal(map[string]any{"id": alias, "type": "file_deleted"})
		}
		delete(result, "object")
		result["type"] = "file"
		result["size_bytes"] = result["bytes"]
		delete(result, "bytes")
		result["created_at"] = time.Unix(ojson.GetBytes(payload, "created_at").Int(), 0).UTC().Format(time.RFC3339)
		result["mime_type"] = mime.TypeByExtension(filepath.Ext(ojson.GetBytes(payload, "filename").String()))
	}
	return common.Marshal(result)
}

func relayDeepSeekFileMetadata(c *gin.Context, file *model.RelayFile, method string) {
	if file.UpstreamFileId == "" || file.KeyIdentity == "" {
		relayFileError(c, 404, "not_found", "file not found")
		return
	}
	resp, err := relayFileUpstream(c, method, "/files/"+url.PathEscape(file.UpstreamFileId), nil, "", 0)
	if err != nil {
		relayFileError(c, 502, "upstream_request_failed", "file request could not complete")
		return
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, relayFileMaxResponseBytes+1))
	if err != nil || len(payload) > relayFileMaxResponseBytes || !ojson.ValidBytes(payload) {
		relayFileError(c, 502, "upstream_read_failed", "invalid file response")
		return
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || ojson.GetBytes(payload, "error").Exists() {
		status := resp.StatusCode
		if status < 400 {
			status = 502
		}
		relayFileError(c, status, "upstream_error", "provider file request failed")
		return
	}
	if method == http.MethodDelete {
		if !ojson.GetBytes(payload, "deleted").Bool() {
			relayFileError(c, 502, "upstream_error", "provider did not confirm file deletion")
			return
		}
		if err = model.DeleteRelayFile(file.UserId, file.FileId); err != nil {
			relayFileError(c, 500, "internal_error", "failed to remove file record")
			return
		}
	}
	payload, err = deepSeekFilePublicJSON(c, payload, file.FileId)
	if err != nil {
		relayFileError(c, 502, "upstream_read_failed", "invalid file response")
		return
	}
	c.Data(resp.StatusCode, "application/json", payload)
}
