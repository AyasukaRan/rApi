package controller

import (
	"archive/zip"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	taskdto "github.com/QuantumNous/new-api/dto"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/model_setting"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const (
	documentLifetime       = 24 * 60 * 60
	maxInlineDocumentBytes = 100 << 20
)

// Cache fills are deliberately bounded. Ordinary model traffic and cache hits
// never wait for a page worker or a document lock.
var documentUploadSlots = make(chan struct{}, 2)

type inlineDocument struct {
	alias, filename string
	data            []byte
	paths           []string
	file            *model.RelayFile
}

// Look at the existing DTO only. Do not re-read, copy or re-serialize the
// normal text, image or tool-call request on the hot path.
func hasInlineDocument(request dto.Request) bool {
	switch req := request.(type) {
	case *dto.GeneralOpenAIRequest:
		for i := range req.Messages {
			if req.Messages[i].Role != "user" {
				continue
			}
			parts, _ := req.Messages[i].Content.([]any)
			for _, value := range parts {
				if part, ok := value.(map[string]any); ok && part["type"] == "file" && (part["file"] != nil || part["file_data"] != nil) {
					return true
				}
			}
		}
	case *dto.OpenAIResponsesRequest:
		return bytes.Contains(req.Input, []byte(`"file_data"`))
	}
	return false
}

func validateInlineDOCX(data []byte) bool {
	if !bytes.HasPrefix(data, []byte("PK\x03\x04")) {
		return false
	}
	archive, err := zip.NewReader(bytes.NewReader(data), int64(len(data)))
	if err != nil || len(archive.File) > 20_000 {
		return false
	}
	remaining := uint64(512 << 20)
	seen := make(map[string]bool, len(archive.File))
	for _, f := range archive.File {
		name := strings.TrimSuffix(f.Name, "/")
		if name == "" || name == ".." || strings.HasPrefix(name, "../") || path.IsAbs(name) || path.Clean(name) != name ||
			strings.ContainsAny(name, "\\:\x00") || seen[name] || f.Flags&1 != 0 || !f.Mode().IsRegular() && !f.Mode().IsDir() || f.UncompressedSize64 > remaining {
			return false
		}
		remaining -= f.UncompressedSize64
		seen[name] = true
	}
	return seen["[Content_Types].xml"] && seen["word/document.xml"]
}

// Parse only user document blocks, never strings containing sample requests,
// tool inputs or signed metadata. Validate the entire batch before uploading.
func inlineDocuments(raw []byte, responses bool, scope string) ([]*inlineDocument, error) {
	var docs []*inlineDocument
	index := make(map[string]*inlineDocument)
	var total, references int
	for i, message := range gjson.ParseBytes(raw).Array() {
		if message.Get("role").String() != "user" || !message.Get("content").IsArray() {
			continue
		}
		if kind := message.Get("type").String(); responses && kind != "" && kind != "message" {
			continue
		}
		for j, block := range message.Get("content").Array() {
			kind := block.Get("type").String()
			if responses && kind != "input_file" || !responses && kind != "file" {
				continue
			}
			references++
			source := block
			nested := block.Get("file")
			if nested.IsObject() {
				source = nested
			}
			rawData := source.Get("file_data")
			if rawData.Type != gjson.String {
				continue
			}
			prefix, encoded, ok := strings.Cut(rawData.String(), ",")
			if !ok {
				continue
			}
			var ext string
			switch strings.ToLower(prefix) {
			case "data:application/pdf;base64":
				ext = ".pdf"
			case "data:application/vnd.openxmlformats-officedocument.wordprocessingml.document;base64":
				ext = ".docx"
			default:
				continue
			}
			if references > 20 || source.Get("file_id").Exists() || block.Get("file_id").Exists() ||
				source.Get("filename").Type != gjson.String || !strings.EqualFold(path.Ext(source.Get("filename").String()), ext) ||
				nested.IsObject() && (len(block.Map()) != 2 || len(source.Map()) != 2) || !nested.IsObject() && len(block.Map()) != 3 {
				return nil, errors.New("invalid or ambiguous document attachment")
			}
			if len(encoded) > base64.StdEncoding.EncodedLen(maxInlineDocumentBytes-total) {
				return nil, errors.New("document attachments exceed 100 MiB")
			}
			data, err := base64.StdEncoding.Strict().DecodeString(encoded)
			total += len(data)
			if err != nil || total > maxInlineDocumentBytes || ext == ".pdf" && !bytes.HasPrefix(data, []byte("%PDF-")) ||
				ext == ".docx" && !validateInlineDOCX(data) {
				return nil, errors.New("invalid PDF or DOCX attachment")
			}
			alias := "file-ds-" + common.HmacSha256(fmt.Sprintf("%s:%x", scope, sha256.Sum256(data)), common.CryptoSecret)
			doc := index[alias]
			if doc == nil {
				doc = &inlineDocument{alias: alias, filename: "document" + ext, data: data}
				index[alias] = doc
				docs = append(docs, doc)
			}
			doc.paths = append(doc.paths, fmt.Sprintf("%d.content.%d", i, j))
		}
	}
	if len(docs) > 0 && references > 20 {
		return nil, errors.New("too many document attachments")
	}
	return docs, nil
}

func documentError(c *gin.Context, status int, key string) *types.NewAPIError {
	code := types.ErrorCodeInvalidRequest
	if status >= 500 {
		code = types.ErrorCodeBadResponse
	}
	return types.NewErrorWithStatusCode(errors.New(i18n.T(c, key)), code, status, types.ErrOptionWithSkipRetry())
}

func prepareDeepSeekDocuments(c *gin.Context, info *relaycommon.RelayInfo, channel *model.Channel, pinned bool) (*model.Channel, *types.NewAPIError) {
	settings := channel.GetSetting()
	base := strings.TrimSuffix(common.GetContextKeyString(c, constant.ContextKeyChannelBaseUrl), "/")
	target, mapped, mappingErr := helper.ResolveMappedModel(c.GetString("model_mapping"), info.OriginModelName)
	if !mapped {
		target = info.OriginModelName
	}
	if channel.Type != constant.ChannelTypeDeepSeek || info.IsChannelTest || info.UserId <= 0 || mappingErr != nil ||
		info.RelayFormat != types.RelayFormatOpenAI && info.RelayFormat != types.RelayFormatOpenAIResponses ||
		target != "deepseek-flash" || settings.PassThroughBodyEnabled || model_setting.GetGlobalSettings().PassThroughRequestEnabled ||
		base != "" && base != "https://api.deepseek.com" && base != "https://api.deepseek.com/v1" ||
		common.TLSInsecureSkipVerify || settings.TLSInsecureSkipVerify || len(channel.GetHeaderOverride()) != 0 {
		return service.PrepareChannelKeyUsage(c, info, channel, pinned)
	}
	var raw []byte
	var err error
	responses := false
	switch req := info.Request.(type) {
	case *dto.GeneralOpenAIRequest:
		raw, err = common.Marshal(req.Messages)
	case *dto.OpenAIResponsesRequest:
		raw, responses = req.Input, true
	}
	if err != nil {
		return channel, documentError(c, 400, i18n.MsgDocumentInvalid)
	}
	scope := fmt.Sprintf("ds-file-v1:%d:%d:%d:%s:%s", info.UserId, info.TokenId, channel.Id, base, service.GetSelectedRequestGroup(c))
	docs, err := inlineDocuments(raw, responses, scope)
	if err != nil {
		return channel, documentError(c, 400, i18n.MsgDocumentInvalid)
	}
	if len(docs) == 0 {
		return service.PrepareChannelKeyUsage(c, info, channel, pinned)
	}
	if c.GetInt("id") != info.UserId || c.GetInt("token_id") != info.TokenId || c.GetInt("channel_id") != channel.Id ||
		common.GetContextKeyInt(c, constant.ContextKeyChannelType) != constant.ChannelTypeDeepSeek {
		return channel, documentError(c, http.StatusForbidden, i18n.MsgDocumentCredential)
	}
	// Re-read ownership under the cross-process lock on a miss. This prevents
	// two requests with the same document choosing different accounts.
	missing, err := loadInlineDocuments(docs, info.UserId, channel.Id)
	if err != nil {
		return channel, documentError(c, 503, i18n.MsgDocumentUnavailable)
	}
	var apiErr *types.NewAPIError
	if missing {
		ctx, cancel := context.WithTimeout(c.Request.Context(), 6*time.Minute)
		defer cancel()
		select {
		case documentUploadSlots <- struct{}{}:
			defer func() { <-documentUploadSlots }()
		case <-ctx.Done():
			return channel, types.NewErrorWithStatusCode(ctx.Err(), types.ErrorCodeBadResponse, 503, types.ErrOptionWithSkipRetry())
		}
		err = model.WithDeepSeekDocumentLock(ctx, scope, func() error {
			if _, err := loadInlineDocuments(docs, info.UserId, channel.Id); err != nil {
				return err
			}
			channel, apiErr = bindInlineDocuments(c, info, channel, pinned, docs)
			return nil
		})
		if err != nil {
			return channel, documentError(c, 503, i18n.MsgDocumentUnavailable)
		}
	} else {
		channel, apiErr = bindInlineDocuments(c, info, channel, pinned, docs)
	}
	if apiErr != nil {
		return channel, apiErr
	}
	kind := "file"
	if responses {
		kind = "input_file"
	}
	for _, doc := range docs {
		reference, encodeErr := common.Marshal(map[string]string{"type": kind, "file_id": doc.file.UpstreamFileId})
		if encodeErr != nil {
			return channel, documentError(c, 500, i18n.MsgDocumentUnavailable)
		}
		for _, at := range doc.paths {
			raw, err = sjson.SetRawBytes(raw, at, reference)
			if err != nil {
				return channel, documentError(c, 500, i18n.MsgDocumentUnavailable)
			}
		}
	}
	// The incoming body and the original DTO stay unchanged for audit. Only
	// this credential-bound attempt can use the provider's private references.
	switch req := info.Request.(type) {
	case *dto.GeneralOpenAIRequest:
		copied := *req
		copied.Messages = nil
		if common.Unmarshal(raw, &copied.Messages) != nil {
			return channel, documentError(c, 500, i18n.MsgDocumentUnavailable)
		}
		info.Request = &copied
	case *dto.OpenAIResponsesRequest:
		copied := *req
		copied.Input = raw
		info.Request = &copied
	}
	return channel, nil
}

func loadInlineDocuments(docs []*inlineDocument, userID, channelID int) (bool, error) {
	missing := false
	for _, doc := range docs {
		file, err := model.GetRelayFile(userID, doc.alias)
		if errors.Is(err, model.ErrRelayFileNotFound) {
			doc.file, missing = nil, true
			continue
		}
		if err != nil || file.ChannelId != channelID || file.Provider != "deepseek" || file.KeyIdentity == "" ||
			file.UpstreamFileId == "" || file.Purpose != "text_recognition" || file.Bytes != int64(len(doc.data)) {
			return false, errors.New("document binding unavailable")
		}
		if file.ExpiresAt < time.Now().Unix()+60 {
			doc.file, missing = nil, true
			continue
		}
		doc.file = file
	}
	return missing, nil
}

func bindInlineDocuments(c *gin.Context, info *relaycommon.RelayInfo, channel *model.Channel, pinned bool, docs []*inlineDocument) (*model.Channel, *types.NewAPIError) {
	identity := c.GetString("relay_file_key_identity")
	if pinned {
		identity = channel.KeyIdentity(common.GetContextKeyString(c, constant.ContextKeyChannelKey))
	}
	for _, doc := range docs {
		if doc.file == nil {
			continue
		}
		if identity != "" && identity != doc.file.KeyIdentity {
			return channel, documentError(c, 400, i18n.MsgDocumentAccount)
		}
		identity = doc.file.KeyIdentity
	}
	if identity != "" {
		c.Set("relay_file_channel_id", channel.Id)
		c.Set("relay_file_key_identity", identity)
		selected, apiErr := service.SelectChannelKeyForRequest(c, channel, info.OriginModelName, false)
		if apiErr != nil {
			return channel, apiErr
		}
		channel = selected.Channel
		common.SetContextKey(c, constant.ContextKeyChannelKey, selected.Key)
		common.SetContextKey(c, constant.ContextKeyChannelMultiKeyIndex, selected.Index)
		common.SetContextKey(c, constant.ContextKeyChannelUpstreamCostRatio, selected.UpstreamCostRatio)
		c.Set(service.ChannelKeySelectionContext, channel)
	}
	channel, apiErr := service.PrepareChannelKeyUsage(c, info, channel, pinned || identity != "")
	if apiErr != nil {
		return channel, apiErr
	}
	key := common.GetContextKeyString(c, constant.ContextKeyChannelKey)
	if key == "" || identity != "" && channel.KeyIdentity(key) != identity {
		return channel, documentError(c, 403, i18n.MsgDocumentCredential)
	}
	service.GetChannelConstraints(c).AddPin(taskdto.ChannelPin{ChannelId: channel.Id, Source: taskdto.PinSourceRelayFile, Rank: taskdto.PinRankRelayFile, RetryMode: taskdto.PinRetrySingleAttempt})
	c.Set("relay_file_channel_id", channel.Id)
	c.Set("relay_file_key_identity", channel.KeyIdentity(key))
	for _, doc := range docs {
		if doc.file == nil {
			doc.file, apiErr = uploadInlineDocument(c, doc)
			if apiErr != nil {
				return channel, apiErr
			}
		}
	}
	return channel, nil
}

func uploadInlineDocument(c *gin.Context, doc *inlineDocument) (*model.RelayFile, *types.NewAPIError) {
	if err := c.Request.Context().Err(); err != nil {
		return nil, types.NewErrorWithStatusCode(err, types.ErrorCodeDoRequestFailed, 502, types.ErrOptionWithSkipRetry())
	}
	var buffer bytes.Buffer
	form := multipart.NewWriter(&buffer)
	const purpose = "text_recognition"
	if form.WriteField("purpose", purpose) != nil || form.WriteField("expires_after[anchor]", "created_at") != nil ||
		form.WriteField("expires_after[seconds]", strconv.Itoa(documentLifetime)) != nil {
		return nil, documentError(c, 500, i18n.MsgDocumentUnavailable)
	}
	file, err := form.CreateFormFile("file", doc.filename)
	if err != nil {
		return nil, documentError(c, 500, i18n.MsgDocumentUnavailable)
	}
	if _, err := file.Write(doc.data); err != nil || form.Close() != nil {
		return nil, documentError(c, 500, i18n.MsgDocumentUnavailable)
	}
	storage, err := common.CreateBodyStorage(buffer.Bytes())
	if err != nil {
		return nil, documentError(c, 503, i18n.MsgDocumentUnavailable)
	}
	defer storage.Close()
	// Retain the authenticated account and its funding settings. Never inherit
	// the conversation's reservation, request ID, headers, hooks or body.
	child := c.Copy()
	child.Writer = nil
	child.Keys = make(map[string]any)
	for _, key := range []constant.ContextKey{
		constant.ContextKeyUserId, constant.ContextKeyUserName, constant.ContextKeyUserGroup, constant.ContextKeyUserSetting,
		constant.ContextKeyUserQuota, constant.ContextKeyUserEmail, constant.ContextKeyUsingGroup, constant.ContextKeyAutoGroup,
		constant.ContextKeyTokenId, "token_name", constant.ContextKeyTokenKey, constant.ContextKeyTokenGroup, constant.ContextKeyTokenUnlimited,
		constant.ContextKeyChannelId, constant.ContextKeyChannelName, constant.ContextKeyChannelType, constant.ContextKeyChannelSetting,
		constant.ContextKeyChannelOtherSetting, constant.ContextKeyChannelKey, constant.ContextKeyChannelUpstreamCostRatio,
		constant.ContextKeyChannelBaseUrl, constant.ContextKeyChannelIsMultiKey, constant.ContextKeyChannelMultiKeyIndex, constant.ContextKeyLanguage,
	} {
		if value, ok := c.Get(string(key)); ok {
			child.Set(string(key), value)
		}
	}
	child.Request, err = http.NewRequestWithContext(c.Request.Context(), http.MethodPost, "/v1/files", io.NopCloser(storage))
	if err != nil {
		return nil, documentError(c, 500, i18n.MsgDocumentUnavailable)
	}
	child.Request.RemoteAddr = c.Request.RemoteAddr
	child.Request.Header.Set("Content-Type", form.FormDataContentType())
	child.Request.ContentLength = storage.Size()
	child.Set(common.KeyBodyStorage, storage)
	child.Set(common.RequestIdKey, common.NewRequestId())
	child.Set("original_model", "deepseek-files")
	child.Set("deepseek_inline_document", true)
	upload := &service.DeepSeekFileUploadInfo{Model: "deepseek-flash", Purpose: purpose, Filename: doc.filename, Bytes: int64(len(doc.data)), ExpiresAfter: documentLifetime}
	record, _, _, apiErr := storeDeepSeekFile(child, upload, doc.alias)
	if apiErr != nil {
		return nil, documentError(c, apiErr.StatusCode, i18n.MsgDocumentUploadFailed)
	}
	return record, nil
}
