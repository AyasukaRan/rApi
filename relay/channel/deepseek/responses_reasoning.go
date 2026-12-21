package deepseek

import (
	"encoding/json"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/sjson"
)

// FinalizeResponsesRequest normalizes the effective history and thinking mode
// after channel parameter overrides, preserving unrelated raw JSON fields.
func (a *Adaptor) FinalizeResponsesRequest(c *gin.Context, info *relaycommon.RelayInfo, body []byte) ([]byte, error) {
	if info != nil && info.ChannelMeta != nil && info.ChannelSetting.PassThroughBodyEnabled {
		return body, nil
	}
	// The input often precedes effort and text. Read the envelope together
	// so looking up trailing options does not rescan the entire history.
	var fields [4]ojson.Result
	ojson.GetManyBytesNoCopy(fields[:], body, "model", "input", "reasoning.effort", "text.format.type")
	model, input, effort, format := fields[0], fields[1], fields[2], fields[3]
	effortName := effort.String()
	if info.GetChannelType() == constant.ChannelTypeDeepSeek {
		if effort.Type == ojson.String {
			if normalized := canonicalEffort(effortName); normalized != effortName {
				if updated, err := sjson.SetBytes(body, "reasoning.effort", normalized); err == nil {
					body = updated
					input = ojson.GetBytesNoCopy(body, "input")
					effortName = normalized
					info.SetReasoningEffort(normalized)
				}
			}
		}
		if format.Str == "json_object" {
			body = completeJSONModePrompt(body, true)
			input = ojson.GetBytesNoCopy(body, "input")
		}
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
	modelName := strings.ToLower(model.String())
	thinkingEnabled := strings.HasPrefix(modelName, "deepseek-v4-") || modelName == "deepseek-flash" || modelName == "deepseek-pro" || modelName == "deepseek-reasoner"
	if effortName != "" {
		thinkingEnabled = effortName != "none"
	}
	return finalizeResponsesReplay(c, info, body, input, official && thinkingEnabled)
}

// Each item borrows its JSON and preceding separator from the same immutable
// input. Both repairs operate on this private index. Neither touches the body
// used for retries or copies opaque tool payloads while deciding what to do.
type replayItem struct {
	raw, fields, kind, prefix string
}

// Read the metadata around long tool payloads without decoding their
// strings. The size only selects the cheaper representation. Unusual
// layouts fall back to the full item, with the same validation and rules.
// This view is never forwarded. The replay always writes the original raw.
func replayFields(raw string) string {
	const headerSize = 512
	if len(raw) <= headerSize {
		return raw
	}
	field := "output"
	header := raw[:headerSize]
	if !strings.Contains(header, `"output"`) {
		if !strings.Contains(header, `"arguments"`) {
			return raw
		}
		field = "arguments"
	}
	doc := ojson.NewDocString(raw)
	if err := doc.SetRaw(field, `""`); err != nil || doc.Len() > headerSize {
		return raw
	}
	fields := doc.String()
	// The edit shrank a real field. Only elide strings and arrays, never
	// turn an invalid result (such as an object) into a usable tool output.
	index := ojson.Get(fields, field).Index
	if raw[index] != '"' && raw[index] != '[' {
		return raw
	}
	return fields
}

func moveReplayItem(items []replayItem, from, to int) {
	item := items[from]
	item.prefix, items[to].prefix = items[to].prefix, item.prefix
	copy(items[to+1:from+1], items[to:from])
	items[to] = item
}

func finalizeResponsesReplay(c *gin.Context, info *relaycommon.RelayInfo, body []byte, input ojson.Result, thinking bool) (result []byte, err error) {
	repair := info.GetChannelType() == constant.ChannelTypeDeepSeek && !info.ChannelSetting.PassThroughBodyEnabled
	if !repair && !thinking {
		return body, nil
	}
	started := time.Now()
	stats := service.RectificationStats{Path: "responses"}
	defer func() {
		if recover() != nil {
			stats.SkipReason = "internal_error"
			result, err = body, nil
		}
		if repair {
			recordRectification(c, info.ChannelId, started, stats)
		}
	}()
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return body, nil
	}
	if !input.IsArray() {
		return body, nil
	}
	// Only the final wire object is authoritative after plugins and overrides.
	// Validate once before operating on the borrowed fields.
	if !ojson.ValidBytes(body) {
		stats.SkipReason = "invalid_json"
		if thinking && !ojson.Valid(input.Raw) {
			var invalid []json.RawMessage
			return nil, common.Unmarshal(body[input.Index:input.Index+len(input.Raw)], &invalid)
		}
		return body, nil
	}
	var items []replayItem
	prev := input.Index + 1
	hasTools := false
	for value := range input.Values() {
		if !value.IsObject() {
			return body, nil
		}
		fields := replayFields(value.Raw)
		kind := ojson.Get(fields, "type").String()
		if kind == "function_call" || kind == "custom_tool_call" {
			hasTools = true
		}
		items = append(items, replayItem{
			raw: value.Raw, fields: fields, kind: kind,
			prefix: input.Raw[prev-input.Index : value.Index-input.Index],
		})
		prev = value.Index + len(value.Raw)
	}
	var moved, removed, normalized bool
	if repair && hasTools {
		moved, removed = rectifyInterruptedTools(items)
		if (moved || removed) && !rectificationObject(ojson.GetBytesNoCopy(body, "@this").Raw) {
			stats.SkipReason = "ambiguous_object"
			return body, nil
		}
		if removed {
			items = slices.DeleteFunc(items, func(item replayItem) bool { return item.raw == "" })
		}
	}
	if thinking {
		if !hasTools {
			tools := ojson.GetBytesNoCopy(body, "tools")
			hasTools = tools.IsArray() && tools.Get("0").Exists()
		}
		normalized, err = normalizeResponsesReasoningReplay(items, hasTools)
		if err != nil {
			return nil, err
		}
	}
	if !moved && !removed && !normalized {
		return body, nil
	}

	// Write the final wire body once, including any reasoning placeholders.
	size := input.Index + 1 + len(body) - prev
	for _, item := range items {
		size += len(item.prefix) + len(item.raw)
	}
	result = make([]byte, 0, size)
	result = append(result, body[:input.Index+1]...)
	for _, item := range items {
		result = append(result, item.prefix...)
		result = append(result, item.raw...)
	}
	result = append(result, body[prev:]...)
	if c != nil && (moved || removed) {
		for _, rule := range []struct {
			name    string
			applied bool
		}{
			{"deepseek_empty_tool_separator", removed},
			{"deepseek_tool_output_order", moved},
		} {
			if rule.applied {
				service.RequestPolicy(c).AddEvent(service.PolicyEvent{ChannelID: info.ChannelId, Rule: rule.name,
					Decision: service.PolicyDecision{Action: "rectify", Reason: rule.name, Source: "deepseek_rectifier_v1"}})
			}
		}
	}
	return result, nil
}

// DeepSeek's stateless Responses API requires plaintext reasoning before an
// assistant tool step, including a step resumed after a tool result.
// Reproduced against the official endpoint on 2026-10-28:
// https://github.com/yetone/magpie/commit/f4cc7459ea0d5e39409e481d5d31db6d2bace64b
// A space is a protocol placeholder, never reconstructed model reasoning.
func normalizeResponsesReasoningReplay(items []replayItem, hasTools bool) (bool, error) {
	placeholder := `{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]}`
	changed, afterTool := false, false
	for i := 0; i < len(items); {
		start, firstReasoning := i, -1
		hasCall, hasMessage := false, false
		for i < len(items) {
			item, kind := ojson.Parse(items[i].raw), items[i].kind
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
					hasText := false
					for index, part := range content.All() {
						if part.Get("type").String() != "reasoning_text" {
							continue
						}
						hasText = true
						text := part.Get("text")
						if text.Type != ojson.Null && (text.Type != ojson.String || text.String() != "") {
							continue
						}
						updated, err := sjson.Set(items[i].raw, fmt.Sprintf("content.%d.text", index.Int()), " ")
						if err != nil {
							return false, err
						}
						items[i].raw, changed = updated, true
					}
					if !hasText {
						const emptyText = `{"type":"reasoning_text","text":" "}`
						path, value := "content", "["+emptyText+"]"
						if content.IsArray() {
							path, value = "content.-1", emptyText
						}
						updated, err := sjson.SetRaw(items[i].raw, path, value)
						if err != nil {
							return false, err
						}
						items[i].raw, changed = updated, true
					}
				}
			} else {
				break
			}
			i++
		}
		if start == i {
			kind := items[i].kind
			afterTool = kind == "function_call_output" || kind == "custom_tool_call_output"
			i++
			continue
		}
		if hasCall || ((hasTools || afterTool) && hasMessage) {
			if firstReasoning < 0 {
				items[start].prefix += placeholder + ","
				changed = true
			} else if firstReasoning != start {
				moveReplayItem(items, firstReasoning, start)
				changed = true
			}
		}
		afterTool = false
	}
	return changed, nil
}
