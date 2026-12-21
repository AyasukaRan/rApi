package deepseek

import (
	"bytes"
	"maps"
	"slices"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

// Bound expansion of fragmented content within one turn, never the length
// of the conversation or the size of an earlier tool result.
const maxChatContentParts = 4096
const jsonInstruction = "\n\nRespond with a JSON object."

// A conversation references the private DTO for this attempt. An outbound
// hook may supply different turns, which have a separate lossless adapter.
type conversation struct {
	chat       []dto.Message
	claude     []dto.ClaudeMessage
	jsonMode   bool
	promptOnly bool
	patched    bool
}

func (v conversation) turn(i int) (role string, content any, allowSummary bool) {
	if v.claude != nil {
		m := &v.claude[i]
		return m.Role, m.Content, false
	}
	m := &v.chat[i]
	return m.Role, m.Content, m.Reasoning == nil && (m.ReasoningContent == nil || *m.ReasoningContent == "")
}

type turnEdit struct {
	index   int
	content any
	summary *string
}

// A block may belong to a typed converted message, a client map, or an
// updated message from a plugin. Only plain, unprotected forms are repairable.
type messageBlock struct {
	kind            string
	text            string
	hasText         bool
	bare, emptyText bool
	summary         *string
}

func describeBlock(v any) messageBlock {
	switch p := v.(type) {
	case string:
		return messageBlock{kind: "text", text: p, hasText: true, bare: true}
	case map[string]any:
		kind, _ := p["type"].(string)
		text, ok := p["text"].(string)
		b := messageBlock{kind: kind, text: text, hasText: ok, emptyText: kind == "text" && len(p) == 1}
		if kind == "reasoning" {
			if summary, ok := chatReasoningSummary(p); ok {
				b.summary = &summary
			}
		}
		return b
	case dto.MediaContent:
		return messageBlock{kind: p.Type, text: p.Text, hasText: p.Text != "",
			emptyText: p.Type == "text" && p.Text == "" && p.ImageUrl == nil && p.InputAudio == nil && p.File == nil && p.VideoUrl == nil && len(p.CacheControl) == 0}
	case patchedBlock:
		return p.messageBlock
	}
	return messageBlock{}
}

func partValues[T any](parts []T) []any {
	if len(parts) > maxChatContentParts {
		return nil
	}
	result := make([]any, len(parts))
	for i := range parts {
		result[i] = parts[i]
	}
	return result
}

func messageParts(content any) []any {
	switch parts := content.(type) {
	case []any:
		return parts
	case []dto.MediaContent:
		return partValues(parts)
	case []string:
		return partValues(parts)
	case []map[string]any:
		return partValues(parts)
	}
	return nil
}

type textBlock struct {
	Type string `json:"type"`
	Text string `json:"text"`
}

func (v conversation) edits(stats *service.RectificationStats) []turnEdit {
	var edits []turnEdit
	jsonMode := v.jsonMode
	target, partIndex := -1, -1
	var prompt string
	var promptContent any
	for i := range len(v.chat) + len(v.claude) {
		role, content, allowSummary := v.turn(i)
		if v.claude != nil && role != "assistant" && role != "user" {
			continue
		}
		instruction := role == "user" || role == "system"
		if raw, ok := content.(common.RawMessage); ok {
			decoded, valid := readPatchedContent(ojson.GetBytesNoCopy(raw, "@this"))
			if !valid {
				stats.Preserved++
				if instruction {
					jsonMode = false
				}
				continue
			}
			content = decoded
		}
		if text, ok := content.(string); ok {
			if jsonMode && instruction {
				jsonMode = !containsJSONKeyword(text)
				target, partIndex, prompt = i, -1, text
			}
			continue
		}
		parts := messageParts(content)
		if len(parts) > maxChatContentParts {
			stats.Preserved++
			if instruction {
				jsonMode = false
			}
			continue
		}
		if len(parts) == 0 {
			continue
		}
		var updated []any
		var summary *string
		summaryIndex := -1
		for j, part := range parts {
			b := describeBlock(part)
			if !v.promptOnly && (b.bare || v.claude == nil && role == "assistant" && len(parts) == 1 && b.emptyText) {
				if updated == nil {
					updated = slices.Clone(parts)
				}
				if v.patched {
					updated[j] = textBlock{Type: "text", Text: b.text}
				} else {
					updated[j] = map[string]any{"type": "text", "text": b.text}
				}
				if b.bare {
					stats.Strings++
				} else {
					stats.EmptyText++
				}
			}
			if jsonMode && instruction && b.kind == "text" && b.hasText && !(v.promptOnly && b.bare) {
				jsonMode = !containsJSONKeyword(b.text)
				target, partIndex, prompt = i, j, b.text
				promptContent = parts
			}
			if !v.promptOnly && v.claude == nil && b.kind == "reasoning" {
				if b.summary == nil || summaryIndex != -1 || role != "assistant" || !allowSummary {
					summaryIndex = -2
					summary = nil
				} else {
					summaryIndex, summary = j, b.summary
				}
			}
		}
		if summaryIndex == -2 {
			stats.Preserved++
		}
		if summaryIndex >= 0 {
			if updated == nil {
				updated = slices.Clone(parts)
			}
			updated = slices.Delete(updated, summaryIndex, summaryIndex+1)
			stats.Summaries++
		}
		if updated != nil {
			edits = append(edits, turnEdit{index: i, content: updated, summary: summary})
		}
	}
	if !jsonMode || target < 0 {
		return edits
	}
	// Append to the last user or system text, retaining any earlier repairs
	// to this same turn. Never write through a borrowed map or slice.
	at, found := slices.BinarySearchFunc(edits, target, func(e turnEdit, i int) int { return e.index - i })
	if !found {
		edits = slices.Insert(edits, at, turnEdit{index: target, content: promptContent})
	}
	text := prompt + jsonInstruction
	if partIndex < 0 {
		edits[at].content = text
		return edits
	}
	parts := messageParts(edits[at].content)
	if !found {
		parts = slices.Clone(parts)
	}
	switch p := parts[partIndex].(type) {
	case map[string]any:
		block := maps.Clone(p)
		block["text"] = text
		parts[partIndex] = block
	case textBlock:
		p.Text = text
		parts[partIndex] = p
	case dto.MediaContent:
		p.Text = text
		parts[partIndex] = p
	case patchedBlock:
		p.raw = replaceJSONString(p.raw, p.textOffset, p.textLength, text)
		parts[partIndex] = p
	}
	edits[at].content = parts
	return edits
}

func (v conversation) apply(edits []turnEdit) {
	for _, e := range edits {
		if v.claude != nil {
			v.claude[e.index].SetContent(e.content)
			continue
		}
		m := &v.chat[e.index]
		m.SetNullContent() // Invalidate any typed media cache on this attempt.
		m.Content = e.content
		if e.summary != nil {
			m.ReasoningContent = e.summary
		}
	}
}

// RectifyChatMessages acts on the converted private request before marshaling.
func RectifyChatMessages(c *gin.Context, info *relaycommon.RelayInfo, req *dto.GeneralOpenAIRequest) bool {
	if req == nil {
		return false
	}
	return rectifyConversation(c, info, conversation{chat: req.Messages, jsonMode: req.ResponseFormat != nil && req.ResponseFormat.Type == "json_object"})
}

func RectifyClaudeMessages(c *gin.Context, info *relaycommon.RelayInfo, req *dto.ClaudeRequest) bool {
	if req == nil {
		return false
	}
	return rectifyConversation(c, info, conversation{claude: req.Messages})
}

func rectifyConversation(c *gin.Context, info *relaycommon.RelayInfo, v conversation) bool {
	if info.GetChannelType() != constant.ChannelTypeDeepSeek || info.ChannelSetting.PassThroughBodyEnabled {
		return false
	}
	started := time.Now()
	stats := service.RectificationStats{Path: "messages"}
	if v.claude != nil {
		stats.Path = "claude_messages"
	}
	defer func() {
		if recover() != nil {
			stats = service.RectificationStats{Path: stats.Path, SkipReason: "internal_error"}
		}
		recordRectification(c, info.ChannelId, started, stats)
	}()
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return true
	}
	v.apply(v.edits(&stats))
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

// patchedBlock retains unknown members, exact numbers and provider signatures.
// Only the fields used by the same object rules as native Chat are decoded.
type patchedBlock struct {
	messageBlock
	raw                    string
	textOffset, textLength int
}

func (b patchedBlock) MarshalJSON() ([]byte, error) { return []byte(b.raw), nil }

func replaceJSONString(raw string, index, length int, text string) string {
	encoded, err := common.Marshal(text)
	if err != nil {
		return raw
	}
	return raw[:index] + string(encoded) + raw[index+length:]
}

func readPatchedContent(content ojson.Result) (any, bool) {
	if content.Type == ojson.String {
		return content.Str, true
	}
	if !content.IsArray() {
		return nil, true
	}
	var parts []any
	for part := range content.Values() {
		if len(parts) == maxChatContentParts {
			return nil, false
		}
		if part.Type == ojson.String {
			parts = append(parts, part.Str)
			continue
		}
		b := patchedBlock{raw: part.Raw}
		if part.IsObject() {
			seen := make(map[string]bool)
			var summary ojson.Result
			for key, value := range part.All() {
				if seen[key.Str] {
					return nil, false
				}
				seen[key.Str] = true
				switch key.Str {
				case "type":
					b.kind = value.Str
				case "text":
					b.text, b.hasText = value.Str, value.Type == ojson.String
					b.textOffset, b.textLength = value.Index-part.Index, len(value.Raw)
				case "summary":
					summary = value
				}
			}
			b.emptyText = b.kind == "text" && len(seen) == 1
			if b.kind == "reasoning" && len(seen) == 2 && summary.IsArray() {
				items := summary.Values()
				for item := range items {
					if b.summary != nil || !rectificationObject(item.Raw, "type", "text", "signature") {
						b.summary = nil
						break
					}
					name, text, signature := item.Get("type"), item.Get("text"), item.Get("signature")
					if name.Str != "summary_text" || text.Type != ojson.String || signature.Exists() && (signature.Type != ojson.String || signature.Str != "") {
						break
					}
					b.summary = &text.Str
				}
			}
		}
		parts = append(parts, b)
	}
	return parts, true
}

// RectifyRequest is the raw input boundary for compatibility callers. The
// normal relay has a DTO, even when a plugin edits the outbound representation.
func RectifyRequest(c *gin.Context, info *relaycommon.RelayInfo, body []byte, format types.RelayFormat) []byte {
	if info.GetChannelType() != constant.ChannelTypeDeepSeek || info.ChannelSetting.PassThroughBodyEnabled {
		return body
	}
	switch format {
	case types.RelayFormatOpenAIResponses:
		result, _ := rectifyResponsesBody(c, info, body, false)
		return result
	case types.RelayFormatOpenAI, types.RelayFormatClaude:
		return RectifyPatchedMessages(c, info, nil, nil, body, format)
	}
	return body
}

// RectifyPatchedMessages runs after plugins and channel overrides. Reuse the
// attempt's messages if only metadata changed. For replaced turns, project
// only content, role and reasoning presence and retain the rest verbatim.
func RectifyPatchedMessages(c *gin.Context, info *relaycommon.RelayInfo, converted any, before, body []byte, format types.RelayFormat) (result []byte) {
	if info.GetChannelType() != constant.ChannelTypeDeepSeek || info.ChannelSetting.PassThroughBodyEnabled ||
		(format != types.RelayFormatOpenAI && format != types.RelayFormatClaude) {
		return body
	}
	result = body
	started := time.Now()
	stats := service.RectificationStats{Path: "messages"}
	claude := format == types.RelayFormatClaude
	if claude {
		stats.Path = "claude_messages"
	}
	defer func() {
		if recover() != nil {
			result = body
			stats.SkipReason = "internal_error"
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
	return patchConversation(converted, before, body, claude, false, &stats)
}

// CompleteJSONModePrompt is also used by callers with a standalone Chat
// payload. Limit these edits to the JSON instruction.
func CompleteJSONModePrompt(body []byte) []byte {
	return patchConversation(nil, nil, body, false, true, &service.RectificationStats{})
}

func patchConversation(converted any, before, body []byte, claude, promptOnly bool, stats *service.RectificationStats) []byte {
	var fields [2]ojson.Result
	ojson.GetManyBytesNoCopy(fields[:], body, "messages", "response_format")
	messages, output := fields[0], fields[1]
	if !messages.IsArray() {
		return body
	}
	v := conversation{patched: true, promptOnly: promptOnly, jsonMode: !claude && output.IsObject() && output.Get("type").Str == "json_object" && rectificationObject(output.Raw)}
	if promptOnly && !v.jsonMode {
		return body
	}
	switch r := converted.(type) {
	case *dto.GeneralOpenAIRequest:
		v.chat = r.Messages
	case *dto.ClaudeRequest:
		v.claude = r.Messages
	}
	var original ojson.Result
	if len(before) > 0 && converted != nil {
		original = messages
		if !bytes.Equal(before, body) {
			original = ojson.GetBytesNoCopy(before, "messages")
		}
	}
	var turns []ojson.Result
	unchanged := original.Raw == messages.Raw
	if !unchanged {
		stats.Path += "_updated"
		turns = messages.Array()
		previous := original.Array()
		typed := v
		if claude {
			v.claude = make([]dto.ClaudeMessage, len(turns))
		} else {
			v.chat = make([]dto.Message, len(turns))
		}
		for i, turn := range turns {
			// A patch of a single turn should not deserialize long earlier
			// messages again. Only reuse objects whose bytes still match.
			if i < len(previous) && previous[i].Raw == turn.Raw {
				if claude && i < len(typed.claude) {
					v.claude[i] = typed.claude[i]
					continue
				}
				if !claude && i < len(typed.chat) {
					v.chat[i] = typed.chat[i]
					continue
				}
			}
			if !turn.IsObject() {
				continue
			}
			var role string
			var content ojson.Result
			var protected, duplicate bool
			seen := make(map[string]bool)
			for key, value := range turn.All() {
				if seen[key.Str] {
					duplicate = true
					break
				}
				seen[key.Str] = true
				switch key.Str {
				case "role":
					role = value.Str
				case "content":
					content = value
				case "reasoning":
					protected = true
				case "reasoning_content":
					protected = protected || value.Type != ojson.String || value.Str != ""
				}
			}
			if duplicate {
				v.jsonMode = false
				continue
			}
			parts, ok := readPatchedContent(content)
			if !ok {
				v.jsonMode = false
				stats.Preserved++
				continue
			}
			if claude {
				v.claude[i] = dto.ClaudeMessage{Role: role, Content: parts}
			} else {
				v.chat[i] = dto.Message{Role: role, Content: parts}
				if protected {
					v.chat[i].Reasoning = common.GetPointer("")
				}
			}
		}
	}
	edits := v.edits(stats)
	if len(edits) == 0 {
		return body
	}
	if !ojson.ValidBytes(body) || !rectificationObject(ojson.GetBytesNoCopy(body, "@this").Raw) {
		stats.SkipReason = "ambiguous_object"
		return body
	}
	if unchanged {
		turns = messages.Array()
	}
	var out bytes.Buffer
	out.Grow(len(body))
	last := 0
	for _, e := range edits {
		turn := turns[e.index]
		content, err := common.Marshal(e.content)
		if err != nil {
			stats.SkipReason = "edit_failed"
			return body
		}
		doc := ojson.NewDocString(turn.Raw)
		err = doc.SetRawBytes("content", content)
		if err == nil && e.summary != nil {
			err = doc.Set("reasoning_content", *e.summary)
		}
		if err != nil {
			stats.SkipReason = "edit_failed"
			return body
		}
		out.Write(body[last:turn.Index])
		if _, err := doc.WriteTo(&out); err != nil {
			stats.SkipReason = "edit_failed"
			return body
		}
		last = turn.Index + len(turn.Raw)
	}
	out.Write(body[last:])
	return out.Bytes()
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
