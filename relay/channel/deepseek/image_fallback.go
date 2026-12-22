package deepseek

import (
	"bytes"
	"context"
	"encoding/base64"
	"io"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/requestpatch"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

var (
	contextLimit = regexp.MustCompile(`^this model's maximum context length is ([0-9]{1,9}) tokens\. however, you requested ([0-9]{1,10}) tokens \(([0-9]{1,9}) in the messages, ([0-9]{1,9}) in the completion\)\.(?: please reduce the length of the messages or completion\.)?$`)
	outputLimit  = regexp.MustCompile(`^invalid max_tokens value, the valid range of max_tokens is \[([0-9]{1,9}), ([0-9]{1,9})\]\.?$`)
)

// Retry only an explicit, unbilled validation rejection. Keep the exact
// response available to the caller if no lossless correction is possible.
func retryRejectedChatBody(c *gin.Context, response *http.Response, pass *rectificationPass) []byte {
	if pass.policy[model.RectifyOutputBudget] == model.RectificationOff && pass.policy[model.RectifyInlineImage] == model.RectificationOff {
		return nil
	}
	if response == nil || response.StatusCode != http.StatusBadRequest || response.Body == nil ||
		response.Request == nil || response.Request.GetBody == nil || c.Request.Context().Err() != nil {
		return nil
	}
	const maxErrorBytes = 16 << 10
	source := response.Body
	stopClose := context.AfterFunc(c.Request.Context(), func() { _ = source.Close() })
	errorBody, err := io.ReadAll(io.LimitReader(source, maxErrorBytes+1))
	stopClose()
	response.Body = struct {
		io.Reader
		io.Closer
	}{io.MultiReader(bytes.NewReader(errorBody), source), source}
	if err != nil || len(errorBody) > maxErrorBytes {
		return nil
	}
	_ = source.Close()
	response.Body = io.NopCloser(bytes.NewReader(errorBody))
	var rejection struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if common.Unmarshal(errorBody, &rejection) != nil || gjson.GetBytes(errorBody, "usage").Exists() {
		return nil
	}
	message := strings.TrimSpace(rejection.Error.Message)
	// Response privacy has already replaced the provider's request ID.
	// Accept that single diagnostic suffix without relaxing the error grammar.
	if id := c.GetString(common.RequestIdKey); id != "" {
		message = strings.TrimSuffix(message, " (request_id: "+id+")")
	}
	message = strings.ToLower(message)
	contextMatch, limitMatch := contextLimit.FindStringSubmatch(message), outputLimit.FindStringSubmatch(message)
	budgetError := contextMatch != nil || limitMatch != nil
	if budgetError {
		if pass.policy[model.RectifyOutputBudget] == model.RectificationOff {
			return nil
		}
	} else if pass.policy[model.RectifyInlineImage] == model.RectificationOff ||
		(!strings.Contains(message, "you have uploaded an unsupported image") && !strings.Contains(message, "failed to download image from ")) {
		return nil
	}

	reader, err := response.Request.GetBody()
	if err != nil {
		return nil
	}
	defer reader.Close()
	// DeepSeek's inline-image HTTP body limit also includes Base64 expansion.
	maxBodyBytes := min(int64(48<<20), requestpatch.MaxBodyBytes())
	body, err := io.ReadAll(io.LimitReader(reader, maxBodyBytes+1))
	if err != nil || int64(len(body)) > maxBodyBytes || !gjson.ValidBytes(body) {
		return nil
	}
	if budgetError {
		root := gjson.ParseBytes(body)
		if !rectificationObject(root.Raw) || root.Get("max_completion_tokens").Exists() || root.Get("max_output_tokens").Exists() {
			return nil
		}
		field := root.Get("max_tokens")
		requested, err := strconv.ParseUint(field.Raw, 10, 30)
		if field.Type != gjson.Number || err != nil || requested == 0 {
			return nil
		}
		// Never truncate input or infer a budget from a local token estimate.
		// The provider's accounting must match this exact outbound request.
		var available uint64
		if contextMatch != nil {
			window, _ := strconv.ParseUint(contextMatch[1], 10, 64)
			total, _ := strconv.ParseUint(contextMatch[2], 10, 64)
			prompt, _ := strconv.ParseUint(contextMatch[3], 10, 64)
			completion, _ := strconv.ParseUint(contextMatch[4], 10, 64)
			if prompt >= window || total != prompt+completion || completion != requested {
				return nil
			}
			available = window - prompt
		} else {
			minimum, _ := strconv.ParseUint(limitMatch[1], 10, 64)
			available, _ = strconv.ParseUint(limitMatch[2], 10, 64)
			if minimum > available {
				return nil
			}
		}
		if available == 0 || available >= requested {
			return nil
		}
		if minimum := root.Get("min_tokens"); minimum.Exists() {
			m, err := strconv.ParseUint(minimum.Raw, 10, 30)
			if err != nil || m > available {
				return nil
			}
		}
		if !pass.match(model.RectifyOutputBudget) {
			return nil
		}
		corrected, err := sjson.SetBytes(body, "max_tokens", available)
		if err != nil || c.Request.Context().Err() != nil {
			return nil
		}
		c.Set("deepseek_output_limit_retried", true)
		return corrected
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 30*time.Second)
	defer cancel()
	maxImageBytes := 32 << 20
	if constant.MaxFileDownloadMB > 0 && constant.MaxFileDownloadMB < 32 {
		maxImageBytes = constant.MaxFileDownloadMB << 20
	}
	const maxTotalImageBytes = 64 << 20
	type inlineImage struct {
		data []byte
		size int
	}
	converted := make(map[string]inlineImage)
	total := 0
	// Use the exact rejected request. Hooks may have changed its images.
	// Decode references only on this rejection, never on the success path.
	var changes []messageChange
	sizeAfter := int64(len(body))
	for _, image := range rejectedChatImages(body) {
		imageURL := image.Str
		if strings.HasPrefix(imageURL, "data:") {
			if _, encoded, ok := strings.Cut(imageURL, ";base64,"); ok {
				size := base64.RawStdEncoding.DecodedLen(len(strings.TrimRight(encoded, "=")))
				total += size
				if size > maxImageBytes || total > maxTotalImageBytes {
					return nil
				}
			}
			continue
		}
		parsed, err := url.Parse(imageURL)
		if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") {
			continue
		}
		if !pass.match(model.RectifyInlineImage) {
			return nil
		}
		replacement, exists := converted[imageURL]
		if !exists {
			if service.ValidateSSRFProtectedFetchURLWithContext(ctx, imageURL) != nil || ctx.Err() != nil {
				return nil
			}
			request, err := http.NewRequestWithContext(ctx, http.MethodGet, imageURL, nil)
			if err != nil {
				return nil
			}
			imageResponse, err := service.GetSSRFProtectedHTTPClient().Do(request)
			if err != nil {
				return nil
			}
			if imageResponse.StatusCode != http.StatusOK || imageResponse.ContentLength > int64(maxImageBytes) {
				_ = imageResponse.Body.Close()
				return nil
			}
			image, err := io.ReadAll(io.LimitReader(imageResponse.Body, int64(min(maxImageBytes, maxTotalImageBytes-total))+1))
			_ = imageResponse.Body.Close()
			if err != nil || len(image) > maxImageBytes || len(image) > maxTotalImageBytes-total {
				return nil
			}
			mime := http.DetectContentType(image)
			switch mime {
			case "image/jpeg", "image/png", "image/gif", "image/webp":
			default:
				return nil
			}
			dataURL := "data:" + mime + ";base64," + base64.StdEncoding.EncodeToString(image)
			replacement.size = len(image)
			replacement.data, err = common.Marshal(dataURL)
			if err != nil {
				return nil
			}
			converted[imageURL] = replacement
		}
		// Count each occurrence even when a repeated URL shares the same
		// download and encoded value.
		total += replacement.size
		if total > maxTotalImageBytes || ctx.Err() != nil {
			return nil
		}
		sizeAfter += int64(len(replacement.data)) - int64(len(image.Raw))
		if sizeAfter > maxBodyBytes {
			return nil
		}
		changes = append(changes, messageChange{image, replacement.data})
	}
	if len(converted) == 0 || ctx.Err() != nil {
		return nil
	}
	return applyMessageChanges(body, changes)
}

func rejectedChatImages(body []byte) []ojson.Result {
	var images []ojson.Result
	messages := ojson.GetBytesNoCopy(body, "messages")
	if !messages.IsArray() {
		return nil
	}
	for message := range messages.Values() {
		if !message.Get("content.0").Exists() {
			continue
		}
		content := message.Get("content")
		if !content.IsArray() {
			continue
		}
		for part := range content.Values() {
			if part.Get("type").Str != "image_url" {
				continue
			}
			if image := part.Get("image_url.url"); image.Type == ojson.String {
				images = append(images, image)
			}
		}
	}
	return images
}
