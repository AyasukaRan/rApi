package deepseek

import (
	"encoding/json"
	"fmt"
	"net/url"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/tidwall/sjson"
)

// FinalizeResponsesRequest normalizes the effective history and thinking mode
// after channel parameter overrides, preserving unrelated raw JSON fields.
func (a *Adaptor) FinalizeResponsesRequest(info *relaycommon.RelayInfo, body []byte) ([]byte, error) {
	effort := ojson.GetBytesNoCopy(body, "reasoning.effort")
	effortName := effort.String()
	if info.GetChannelType() == constant.ChannelTypeDeepSeek && !info.ChannelSetting.PassThroughBodyEnabled {
		if effort.Type == ojson.String {
			if normalized := canonicalEffort(effortName); normalized != effortName {
				if updated, err := sjson.SetBytes(body, "reasoning.effort", normalized); err == nil {
					body = updated
					effortName = normalized
					info.SetReasoningEffort(normalized)
				}
			}
		}
		body = completeJSONModePrompt(body, true)
	}
	baseURL := "https://api.deepseek.com"
	if info != nil && info.ChannelMeta != nil && info.ChannelBaseUrl != "" {
		baseURL = info.ChannelBaseUrl
	}
	upstream, parseErr := url.Parse(baseURL)
	official := parseErr == nil && upstream.Scheme == "https" &&
		strings.EqualFold(upstream.Hostname(), "api.deepseek.com") &&
		(upstream.Port() == "" || upstream.Port() == "443")
	// Channel overrides may replace both model and effort, so inspect only the
	// final wire body rather than the earlier request or routing metadata.
	modelName := strings.ToLower(ojson.GetBytesNoCopy(body, "model").String())
	thinkingEnabled := strings.HasPrefix(modelName, "deepseek-v4-") || modelName == "deepseek-flash" || modelName == "deepseek-pro" || modelName == "deepseek-reasoner"
	if effortName != "" {
		thinkingEnabled = effortName != "none"
	}
	if !official || !thinkingEnabled {
		return body, nil
	}
	field := ojson.GetBytesNoCopy(body, "input")
	if !field.IsArray() {
		return body, nil
	}
	tools := ojson.GetBytesNoCopy(body, "tools")
	return normalizeResponsesReasoningReplay(body, field, tools.IsArray() && tools.Get("0").Exists())
}

// DeepSeek's stateless Responses API requires plaintext reasoning before an
// assistant tool step, including a step resumed after a tool result.
// Reproduced against the official endpoint on 2026-10-28:
// https://github.com/yetone/magpie/commit/f4cc7459ea0d5e39409e481d5d31db6d2bace64b
// A space is a protocol placeholder, never reconstructed model reasoning.
func normalizeResponsesReasoningReplay(body []byte, input ojson.Result, hasTools bool) ([]byte, error) {
	// Keep raw slices into the immutable wire body. Validate before splicing.
	if !ojson.Valid(input.Raw) {
		var invalid []json.RawMessage
		return nil, common.Unmarshal(body[input.Index:input.Index+len(input.Raw)], &invalid)
	}
	values := input.Array()
	items := make([]string, len(values))
	kinds := make([]string, len(values))
	for i, value := range values {
		if !value.IsObject() {
			return body, nil
		}
		// The type may follow a multi-megabyte output. Find it only once.
		kind := value.Get("type").String()
		if kind == "function_call" || kind == "custom_tool_call" {
			hasTools = true
		}
		items[i], kinds[i] = value.Raw, kind
	}
	placeholder := `{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]}`
	out := make([]string, 0, len(items))
	changed, afterTool := false, false
	for i := 0; i < len(items); {
		start, firstReasoning := i, -1
		hasCall, hasMessage := false, false
		for i < len(items) {
			item, kind := values[i], kinds[i]
			if kind == "function_call" || kind == "custom_tool_call" {
				hasCall = true
			} else if (kind == "message" || kind == "") && item.Get("role").String() == "assistant" {
				hasMessage = true
			} else if kind == "reasoning" {
				if firstReasoning < 0 {
					firstReasoning = i
				}
				content := item.Get("content")
				// Leave invalid non-array content to normal upstream validation.
				if content.IsArray() || content.Type == ojson.Null {
					parts := content.Array()
					hasText := false
					for j, part := range parts {
						if part.Get("type").String() != "reasoning_text" {
							continue
						}
						hasText = true
						text := part.Get("text")
						if text.Type != ojson.Null && (text.Type != ojson.String || text.String() != "") {
							continue
						}
						updated, err := sjson.Set(items[i], fmt.Sprintf("content.%d.text", j), " ")
						if err != nil {
							return nil, err
						}
						items[i], changed = updated, true
					}
					if !hasText {
						rawParts := make([]json.RawMessage, 0, len(parts)+1)
						for _, part := range parts {
							rawParts = append(rawParts, json.RawMessage(part.Raw))
						}
						rawParts = append(rawParts, json.RawMessage(`{"type":"reasoning_text","text":" "}`))
						encoded, err := common.Marshal(rawParts)
						if err != nil {
							return nil, err
						}
						updated, err := sjson.SetRaw(items[i], "content", string(encoded))
						if err != nil {
							return nil, err
						}
						items[i], changed = updated, true
					}
				}
			} else {
				break
			}
			i++
		}
		if start == i {
			kind := kinds[i]
			afterTool = kind == "function_call_output" || kind == "custom_tool_call_output"
			out = append(out, items[i])
			i++
			continue
		}
		if hasCall || ((hasTools || afterTool) && hasMessage) {
			if firstReasoning < 0 {
				out = append(out, placeholder)
				changed = true
			} else {
				out = append(out, items[firstReasoning])
				changed = changed || firstReasoning != start
			}
			for j := start; j < i; j++ {
				if j != firstReasoning {
					out = append(out, items[j])
				}
			}
		} else {
			out = append(out, items[start:i]...)
		}
		afterTool = false
	}
	if !changed {
		return body, nil
	}
	// All elements are validated raw JSON or generated by SJSON/common.Marshal.
	// Splice them without decoding large tool outputs or changing number precision.
	size := len(body) - len(input.Raw) + 2
	for _, item := range out {
		size += len(item) + 1
	}
	result := make([]byte, 0, size)
	result = append(result, body[:input.Index]...)
	result = append(result, '[')
	for i, item := range out {
		if i > 0 {
			result = append(result, ',')
		}
		result = append(result, item...)
	}
	result = append(result, ']')
	result = append(result, body[input.Index+len(input.Raw):]...)
	return result, nil
}
