package deepseek

import (
	"bytes"
	"slices"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// RectifyChatMessages operates only on the private attempt copy, before its
// normal marshal. It never decodes tool arguments, response text or media.
// A false return selects the final-wire implementation for other DTO shapes.
func RectifyChatMessages(c *gin.Context, info *relaycommon.RelayInfo, req *dto.GeneralOpenAIRequest) bool {
	if req == nil || info == nil || info.ChannelMeta == nil || info.ChannelType != constant.ChannelTypeDeepSeek || info.ChannelSetting.PassThroughBodyEnabled {
		return false
	}
	started := time.Now()
	stats := service.RectificationStats{Path: "messages"}
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		recordChatRectification(c, info.ChannelId, started, stats)
		return true
	}
	if len(req.Messages) > 4096 {
		stats.SkipReason = "message_limit"
		recordChatRectification(c, info.ChannelId, started, stats)
		return true
	}
	// Check the shape before changing anything. A typed media slice or raw
	// message from another converter still needs the final-wire rules.
	for i := range req.Messages {
		switch parts := req.Messages[i].Content.(type) {
		case nil, string:
		case []any:
			if len(parts) > 4096 {
				return false
			}
			for _, part := range parts {
				switch part.(type) {
				case map[string]any, string, nil:
				default:
					return false
				}
			}
		default:
			return false
		}
	}
	for i := range req.Messages {
		m := &req.Messages[i]
		parts, ok := m.Content.([]any)
		if !ok {
			continue
		}
		if m.Role == "assistant" && len(parts) == 1 {
			if part, ok := parts[0].(map[string]any); ok && len(part) == 1 && part["type"] == "text" {
				m.Content = []any{map[string]any{"type": "text", "text": ""}}
				stats.EmptyText++
				continue
			}
		}
		index := -1
		var text string
		stringsFound := 0
		for j, part := range parts {
			switch v := part.(type) {
			case string:
				stringsFound++
			case map[string]any:
				if v["type"] != "reasoning" {
					continue
				}
				summary, valid := chatReasoningSummary(v)
				if !valid || index != -1 || m.Role != "assistant" || m.Reasoning != nil || (m.ReasoningContent != nil && *m.ReasoningContent != "") {
					index = -2
					continue
				}
				index, text = j, summary
			}
		}
		if index == -2 {
			stats.Preserved++
		}
		if stringsFound == 0 && index < 0 {
			continue
		}
		// Always allocate a new slice: retries may share the original array.
		content := make([]any, 0, len(parts))
		for j, part := range parts {
			if j == index {
				continue
			}
			if v, ok := part.(string); ok {
				part = map[string]any{"type": "text", "text": v}
			}
			content = append(content, part)
		}
		m.Content = content
		if index >= 0 {
			m.ReasoningContent = &text
			stats.Summaries++
		}
		stats.Strings += stringsFound
	}
	recordChatRectification(c, info.ChannelId, started, stats)
	return true
}

func chatReasoningSummary(block map[string]any) (string, bool) {
	parts, ok := block["summary"].([]any)
	if len(block) != 2 || !ok || len(parts) != 1 {
		return "", false
	}
	part, ok := parts[0].(map[string]any)
	if !ok || part["type"] != "summary_text" {
		return "", false
	}
	text, ok := part["text"].(string)
	if !ok {
		return "", false
	}
	signature, signed := part["signature"]
	if signed {
		return text, len(part) == 3 && signature == ""
	}
	return text, len(part) == 2
}

func recordChatRectification(c *gin.Context, channelID int, started time.Time, stats service.RectificationStats) {
	if c == nil {
		return
	}
	if stats.Preserved > 0 && stats.SkipReason == "" {
		stats.SkipReason = "ambiguous_or_protected"
	}
	stats.DurationUS = time.Since(started).Microseconds()
	state := service.RequestPolicy(c)
	state.RecordRectification(stats)
	for _, rule := range []struct {
		name  string
		count int
	}{
		{"deepseek_plain_reasoning_summary", stats.Summaries},
		{"deepseek_string_content", stats.Strings},
		{"deepseek_empty_assistant_text", stats.EmptyText},
	} {
		if rule.count == 0 {
			continue
		}
		state.AddEvent(service.PolicyEvent{ChannelID: channelID, Rule: rule.name,
			Decision: service.PolicyDecision{Action: "rectify", Reason: rule.name, Source: "deepseek_rectifier_v1"}})
	}
}

// RectifyRequest repairs only unambiguous DeepSeek wire representations. It
// never reads storage, performs I/O, changes limits or rejects a request.
func RectifyRequest(c *gin.Context, info *relaycommon.RelayInfo, body []byte, format types.RelayFormat) (result []byte) {
	result = body
	if info == nil || info.ChannelMeta == nil || info.ChannelType != constant.ChannelTypeDeepSeek ||
		info.ChannelSetting.PassThroughBodyEnabled ||
		(format != types.RelayFormatOpenAI && format != types.RelayFormatOpenAIResponses) {
		return body
	}
	// Hooks or overrides can replace messages, so examine the actual wire
	// representation here. For Chat use structural bounds only: elapsed time
	// must never decide whether an otherwise identical request is valid.
	started := time.Now()
	chat := format == types.RelayFormatOpenAI
	stats := service.RectificationStats{Path: "wire"}
	defer func() {
		if recover() != nil {
			stats.SkipReason = "internal_error"
			result = body
		}
		if chat {
			if stats.SkipReason != "" {
				stats.Summaries, stats.Strings, stats.EmptyText = 0, 0, 0
			}
			recordChatRectification(c, info.ChannelId, started, stats)
		}
	}()
	if len(body) > 2<<20 {
		stats.SkipReason = "body_limit"
		return body
	}
	deadline := started.Add(5 * time.Millisecond)
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return body
	}
	var possible bool
	if chat {
		possible = bytes.Contains(body, []byte(`"reasoning"`)) || bytes.Contains(body, []byte(`"assistant"`)) || hasStringContentArray(body)
	} else {
		possible = bytes.Contains(body, []byte(`"assistant"`))
	}
	if !possible {
		return body
	}
	if !gjson.ValidBytes(body) {
		stats.SkipReason = "invalid_json"
		return body
	}
	root := gjson.ParseBytes(body)
	if !rectificationObject(root) {
		stats.SkipReason = "ambiguous_object"
		return body
	}
	type replacement struct {
		start, end int
		text       string
	}
	var edits []replacement
	if chat {
		messages := root.Get("messages")
		if messages.IsArray() {
			values := messages.Array()
			if len(values) > 4096 {
				stats.SkipReason = "message_limit"
				return body
			}
			for _, message := range values {
				if !rectificationObject(message) || !message.Get("content").IsArray() {
					continue
				}
				parts := message.Get("content").Array()
				if len(parts) > 4096 {
					stats.SkipReason = "part_limit"
					return body
				}
				if message.Get("role").String() == "assistant" && len(parts) == 1 &&
					parts[0].Get("type").String() == "text" && rectificationObject(parts[0], "type") {
					updated, err := sjson.Set(message.Raw, "content.0.text", "")
					if err != nil {
						stats.SkipReason = "edit_failed"
						return body
					}
					edits = append(edits, replacement{message.Index, message.Index + len(message.Raw), updated})
					stats.EmptyText++
					continue
				}
				texts := make([]string, 0, len(parts))
				wrapped, reasoningIndex, summary := 0, -1, ""
				validParts := true
				for i, part := range parts {
					if part.Type == gjson.String {
						texts = append(texts, `{"type":"text","text":`+part.Raw+`}`)
						wrapped++
					} else {
						texts = append(texts, part.Raw)
					}
					if part.IsObject() && !rectificationObject(part) {
						validParts = false
					}
					if part.Get("type").String() == "reasoning" {
						text, ok := plainReasoningSummary(part)
						if !ok || reasoningIndex != -1 {
							reasoningIndex = -2
						} else {
							reasoningIndex, summary = i, text
						}
					}
				}
				if !validParts {
					continue
				}
				reasoning := message.Get("reasoning_content")
				moveSummary := reasoningIndex >= 0 && message.Get("role").String() == "assistant" &&
					(!reasoning.Exists() || reasoning.Type == gjson.String && reasoning.String() == "") &&
					!message.Get("reasoning").Exists()
				if !moveSummary && reasoningIndex != -1 {
					stats.Preserved++
				}
				if wrapped == 0 && !moveSummary {
					continue
				}
				stats.Strings += wrapped
				if moveSummary {
					stats.Summaries++
					texts = slices.Delete(texts, reasoningIndex, reasoningIndex+1)
				}
				updated, err := sjson.SetRaw(message.Raw, "content", "["+strings.Join(texts, ",")+"]")
				if err != nil {
					stats.SkipReason = "edit_failed"
					return body
				}
				if moveSummary {
					updated, err = sjson.Set(updated, "reasoning_content", summary)
					if err != nil {
						stats.SkipReason = "edit_failed"
						return body
					}
				}
				edits = append(edits, replacement{message.Index, message.Index + len(message.Raw), updated})
			}
		}
	} else if input := root.Get("input"); input.IsArray() {
		items := input.Array()
		if len(items) > 4096 {
			return body
		}
		calls, outputs := make(map[string]int), make(map[string]int)
		for _, item := range items {
			switch item.Get("type").String() {
			case "function_call":
				calls[item.Get("call_id").String()]++
			case "function_call_output":
				outputs[item.Get("call_id").String()]++
			}
		}
		kept := make([]string, 0, len(items))
		for i, item := range items {
			if time.Now().After(deadline) {
				return body
			}
			if i > 0 && i+1 < len(items) && emptyAssistantSeparator(item) {
				before, after := items[i-1], items[i+1]
				id, outputID := before.Get("call_id"), after.Get("call_id")
				if rectificationObject(before) && rectificationObject(after) &&
					before.Get("type").String() == "function_call" && after.Get("type").String() == "function_call_output" &&
					id.Type == gjson.String && id.String() != "" && outputID.Type == gjson.String && outputID.String() == id.String() &&
					calls[id.String()] == 1 && outputs[id.String()] == 1 {
					continue
				}
			}
			kept = append(kept, item.Raw)
		}
		if len(kept) != len(items) {
			edits = append(edits, replacement{input.Index, input.Index + len(input.Raw), "[" + strings.Join(kept, ",") + "]"})
		}
	}
	if len(edits) == 0 || (!chat && time.Now().After(deadline)) {
		return body
	}
	// Edits are already in message order.
	var output bytes.Buffer
	output.Grow(len(body))
	previous := 0
	for _, edit := range edits {
		if edit.start < previous || edit.end > len(body) || edit.end < edit.start {
			stats.SkipReason = "invalid_offset"
			return body
		}
		output.Write(body[previous:edit.start])
		output.WriteString(edit.text)
		previous = edit.end
	}
	output.Write(body[previous:])
	if !chat {
		if time.Now().After(deadline) {
			return body
		}
		if c != nil {
			const rule = "deepseek_empty_tool_separator"
			service.RequestPolicy(c).AddEvent(service.PolicyEvent{ChannelID: info.ChannelId, Rule: rule, Decision: service.PolicyDecision{Action: "rectify", Reason: rule, Source: "deepseek_rectifier_v1"}})
		}
	}
	return output.Bytes()
}

func hasStringContentArray(body []byte) bool {
	found := false
	gjson.GetBytes(body, "messages").ForEach(func(_, message gjson.Result) bool {
		content := message.Get("content")
		if content.IsArray() {
			content.ForEach(func(_, part gjson.Result) bool {
				found = part.Type == gjson.String
				return !found
			})
		}
		return !found
	})
	return found
}

// Reject duplicate keys and unknown fields before discarding an empty wrapper.
func rectificationObject(value gjson.Result, allowed ...string) bool {
	if !value.IsObject() {
		return false
	}
	seen := make(map[string]bool)
	valid := true
	value.ForEach(func(key, _ gjson.Result) bool {
		name := key.String()
		if seen[name] || len(allowed) > 0 && !slices.Contains(allowed, name) {
			valid = false
			return false
		}
		seen[name] = true
		return true
	})
	return valid
}

func plainReasoningSummary(block gjson.Result) (string, bool) {
	if !rectificationObject(block, "type", "summary") || !block.Get("summary").IsArray() {
		return "", false
	}
	parts := block.Get("summary").Array()
	if len(parts) != 1 || !rectificationObject(parts[0], "type", "text", "signature") {
		return "", false
	}
	part := parts[0]
	signature, text := part.Get("signature"), part.Get("text")
	if part.Get("type").String() != "summary_text" || text.Type != gjson.String ||
		signature.Exists() && (signature.Type != gjson.String || signature.String() != "") {
		return "", false
	}
	return text.String(), true
}

func emptyAssistantSeparator(item gjson.Result) bool {
	if !rectificationObject(item, "type", "role", "content") || item.Get("role").String() != "assistant" ||
		item.Get("type").Exists() && item.Get("type").String() != "message" {
		return false
	}
	content := item.Get("content")
	if content.Type == gjson.String {
		return content.String() == ""
	}
	if !content.IsArray() {
		return false
	}
	for _, part := range content.Array() {
		if !rectificationObject(part, "type", "text") || part.Get("type").String() != "output_text" ||
			part.Get("text").Type != gjson.String || part.Get("text").String() != "" {
			return false
		}
	}
	return true
}
