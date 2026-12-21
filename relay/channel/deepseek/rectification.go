package deepseek

import (
	"bytes"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/sjson"
)

// Wrapping each string expands a content part into an object. Bound that
// expansion per message, independently of the length of the conversation.
const maxChatContentParts = 4096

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
		recordRectification(c, info.ChannelId, started, stats)
		return true
	}
	// Check the shape before changing anything. A typed media slice or raw
	// message from another converter still needs the final-wire rules.
	for i := range req.Messages {
		switch parts := req.Messages[i].Content.(type) {
		case nil, string:
		case []any:
			if len(parts) > maxChatContentParts {
				continue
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
		if len(parts) > maxChatContentParts {
			stats.Preserved++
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
	recordRectification(c, info.ChannelId, started, stats)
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

func recordRectification(c *gin.Context, channelID int, started time.Time, stats service.RectificationStats) {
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
	if format == types.RelayFormatOpenAIResponses {
		// This path only needs tool repair, without thinking placeholders.
		result, _ = finalizeResponsesReplay(c, info, body, ojson.GetBytesNoCopy(body, "input"), false)
		return result
	}
	// Hooks or overrides can replace messages, so examine the actual wire
	// representation here. The same history must produce the same edits
	// independent of the worker load and the size of earlier tool outputs.
	started := time.Now()
	stats := service.RectificationStats{Path: "wire"}
	defer func() {
		if recover() != nil {
			stats.SkipReason = "internal_error"
			result = body
		}
		if stats.SkipReason != "" {
			stats.Summaries, stats.Strings, stats.EmptyText = 0, 0, 0
		}
		recordRectification(c, info.ChannelId, started, stats)
	}()
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return body
	}
	type replacement struct {
		start, end int
		text       string
	}
	var edits []replacement
	messages := ojson.GetBytesNoCopy(body, "messages")
	if !messages.IsArray() {
		return body
	}
	for message := range messages.Values() {
		// A tool response can be a large escaped string. Looking up the
		// first element avoids unescaping non-array content altogether.
		if !message.Get("content.0").Exists() {
			continue
		}
		content := message.Get("content")
		if !content.IsArray() || !rectificationObject(message.Raw) {
			continue
		}
		var texts []string
		wrapped, reasoningIndex, summary := 0, -1, ""
		validParts := true
		for part := range content.Values() {
			if len(texts) == maxChatContentParts {
				stats.Preserved++
				validParts = false
				break
			}
			if part.IsObject() && !rectificationObject(part.Raw) {
				validParts = false
				break
			}
			if part.Type == ojson.String {
				texts = append(texts, `{"type":"text","text":`+part.Raw+`}`)
				wrapped++
				continue
			}
			if part.Get("type").String() == "reasoning" {
				text, ok := plainReasoningSummary(part)
				if !ok || reasoningIndex != -1 {
					reasoningIndex = -2
				} else {
					reasoningIndex, summary = len(texts), text
				}
			}
			texts = append(texts, part.Raw)
		}
		if !validParts {
			continue
		}
		if len(texts) == 1 && wrapped == 0 && message.Get("role").String() == "assistant" &&
			ojson.Get(texts[0], "type").String() == "text" && rectificationObject(texts[0], "type") {
			updated, err := sjson.Set(message.Raw, "content.0.text", "")
			if err != nil {
				stats.SkipReason = "edit_failed"
				return body
			}
			edits = append(edits, replacement{message.Index, message.Index + len(message.Raw), updated})
			stats.EmptyText++
			continue
		}
		reasoning := message.Get("reasoning_content")
		moveSummary := reasoningIndex >= 0 && message.Get("role").String() == "assistant" &&
			(!reasoning.Exists() || reasoning.Type == ojson.String && reasoning.String() == "") &&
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
	if len(edits) == 0 {
		return body
	}
	if !ojson.ValidBytes(body) {
		stats.SkipReason = "invalid_json"
		return body
	}
	if !rectificationObject(ojson.GetBytesNoCopy(body, "@this").Raw) {
		stats.SkipReason = "ambiguous_object"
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
	return output.Bytes()
}

// Reject duplicate keys and unknown fields before discarding an empty wrapper.
func rectificationObject(raw string, allowed ...string) bool {
	value := ojson.Parse(raw)
	if !value.IsObject() {
		return false
	}
	seen := make(map[string]bool)
	for key := range value.Keys() {
		name := key.String()
		if seen[name] || len(allowed) > 0 && !slices.Contains(allowed, name) {
			return false
		}
		seen[name] = true
	}
	return true
}

func plainReasoningSummary(block ojson.Result) (string, bool) {
	summary := block.Get("summary")
	if !summary.IsArray() || !rectificationObject(block.Raw, "type", "summary") {
		return "", false
	}
	part := summary.Get("0")
	if summary.Get("1").Exists() || !rectificationObject(part.Raw, "type", "text", "signature") {
		return "", false
	}
	signature, text := part.Get("signature"), part.Get("text")
	if part.Get("type").String() != "summary_text" || text.Type != ojson.String ||
		signature.Exists() && (signature.Type != ojson.String || signature.String() != "") {
		return "", false
	}
	return text.String(), true
}

// The only fixable gap is one empty assistant separator, or a run of
// user messages between a function call and its own cancellation result.
// Check references throughout the replay before moving any output.
func rectifyInterruptedTools(items []replayItem) (moved, removed bool) {
	type pair struct {
		id            string
		start, output int
		empty         bool
	}
	var pairs []pair
	for i := 0; i+2 < len(items); i++ {
		if items[i].kind != "function_call" {
			continue
		}
		first := i + 1
		if items[first].kind != "" && items[first].kind != "message" {
			continue
		}
		last := first + 1
		gap := ojson.Parse(items[first].raw)
		empty := emptyAssistantSeparator(gap)
		if !empty {
			if i > 0 && (items[i-1].kind == "function_call" || items[i-1].kind == "custom_tool_call") {
				continue
			}
			if !isResponsesUserMessage(gap) {
				continue
			}
			for last < len(items) && (items[last].kind == "" || items[last].kind == "message") && isResponsesUserMessage(ojson.Parse(items[last].raw)) {
				last++
			}
		}
		if last == len(items) || items[last].kind != "function_call_output" {
			continue
		}
		call, output := items[i].fields, items[last].fields
		id := ojson.Get(call, "call_id").Str
		if strings.TrimSpace(id) == "" || ojson.Get(output, "call_id").Str != id {
			continue
		}
		value := ojson.Get(output, "output")
		if (value.Type != ojson.String && !value.IsArray()) || !rectificationObject(call) || !rectificationObject(output) {
			continue
		}
		pairs = append(pairs, pair{id, first, last, empty})
	}
	if len(pairs) == 0 {
		return false, false
	}
	uses := make(map[string]int, len(pairs))
	for _, p := range pairs {
		uses[p.id] = 0
	}
	for _, item := range items {
		id := ojson.Get(item.fields, "call_id")
		if !id.Exists() {
			continue
		}
		// Get returns the first match. Only inspect the remaining keys when
		// a second ID is possible, including a Unicode-escaped field name.
		// Iterating every value would also unescape every large tool output.
		tail := item.fields[id.Index+len(id.Raw):]
		if (strings.Contains(tail, `call_id"`) || strings.Contains(tail, `\u00`)) && !rectificationObject(item.fields) {
			return false, false
		}
		if _, ok := uses[id.Str]; ok {
			uses[id.Str]++
		}
	}
	for _, p := range pairs {
		if uses[p.id] != 2 {
			continue
		}
		if p.empty {
			items[p.output].prefix = items[p.start].prefix
			items[p.start] = replayItem{}
			removed = true
		} else {
			moveReplayItem(items, p.output, p.start)
			moved = true
		}
	}
	return moved, removed
}

func isResponsesUserMessage(v ojson.Result) bool {
	if v.Get("role").Str != "user" {
		return false
	}
	if kind := v.Get("type"); kind.Exists() && kind.Str != "message" {
		return false
	}
	content := v.Get("content")
	return (content.Type == ojson.String || content.IsArray()) && rectificationObject(v.Raw)
}

func emptyAssistantSeparator(item ojson.Result) bool {
	if item.Get("role").String() != "assistant" || !rectificationObject(item.Raw, "type", "role", "content") ||
		item.Get("type").Exists() && item.Get("type").String() != "message" {
		return false
	}
	content := item.Get("content")
	if content.Type == ojson.String {
		return content.String() == ""
	}
	if !content.IsArray() {
		return false
	}
	for part := range content.Values() {
		if !rectificationObject(part.Raw, "type", "text") || part.Get("type").String() != "output_text" ||
			part.Get("text").Type != ojson.String || part.Get("text").String() != "" {
			return false
		}
	}
	return true
}
