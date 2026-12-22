package deepseek

import (
	"bytes"
	"cmp"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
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

// One audit decision per matching rule, even for a long replay. Matching in
// observe mode must not change a payload, fetch an image or retry a request.
type rectificationPass struct {
	service.RectificationStats
	policy      model.RectificationPolicy
	hits        [model.RectificationRuleCount]bool
	missingName bool
}

func newRectificationPass(c *gin.Context, path string) rectificationPass {
	pass := rectificationPass{RectificationStats: service.RectificationStats{Path: path}}
	if c == nil {
		pass.policy = model.CurrentRectificationPolicy()
	} else {
		pass.policy = service.RequestPolicy(c).Rectification
	}
	return pass
}

func (p *rectificationPass) match(rule model.RectificationRule) bool {
	p.hits[rule] = p.policy[rule] != model.RectificationOff
	return p.policy[rule] == model.RectificationApply
}

func (p *rectificationPass) recordRules(c *gin.Context, channelID int, applied bool) {
	if c == nil {
		return
	}
	for i, hit := range p.hits {
		blocked := i == int(model.RectifyMissingCallID) && p.missingName && !hit
		if !hit && !blocked {
			continue
		}
		name := model.RectificationRule(i).Name()
		reason := name
		action := "observe"
		if blocked {
			action, reason = "skip", "missing_tool_name"
		} else if p.SkipReason == "edit_failed" || p.SkipReason == "internal_error" {
			action, reason = "rectify_failed", p.SkipReason
		} else if p.policy[i] == model.RectificationApply {
			if !applied {
				continue
			}
			action = "rectify"
		}
		service.RequestPolicy(c).AddEvent(service.PolicyEvent{ChannelID: channelID, Rule: name,
			Decision: service.PolicyDecision{Action: action, Reason: reason, Source: "deepseek_rectifier_v1"}})
	}
}

// A conversation references the private DTO for this attempt. An outbound
// hook may supply different turns, which have a separate lossless adapter.
type conversation struct {
	chat          []dto.Message
	claude        []dto.ClaudeMessage
	chatRequest   *dto.GeneralOpenAIRequest
	claudeRequest *dto.ClaudeRequest
	jsonMode      bool
	promptOnly    bool
	patched       bool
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

func (v conversation) edits(stats *rectificationPass) []turnEdit {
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
			if !v.promptOnly && (b.bare && stats.match(model.RectifyStringContent) ||
				v.claude == nil && role == "assistant" && len(parts) == 1 && b.emptyText && stats.match(model.RectifyEmptyText)) {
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
			if jsonMode && instruction && b.kind == "text" && b.hasText && (!b.bare || !v.promptOnly && stats.policy[model.RectifyStringContent] == model.RectificationApply) {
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
		if summaryIndex >= 0 && stats.match(model.RectifySummary) {
			if updated == nil {
				updated = slices.Clone(parts)
			}
			updated = slices.Delete(updated, summaryIndex, summaryIndex+1)
			stats.Summaries++
		} else {
			summary = nil
		}
		if updated != nil {
			edits = append(edits, turnEdit{index: i, content: updated, summary: summary})
		}
	}
	if !jsonMode || target < 0 || !stats.match(model.RectifyJSONPrompt) {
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

// Accept a single delayed result separated by exactly one user message.
// Never move a result across a different tool, a system instruction or an
// ambiguous ID. The common, already ordered case never parses tool payloads.
func (v conversation) delayedChatResults(stats *rectificationPass) []int {
	if v.promptOnly || len(v.chat) < 3 || stats.policy[model.RectifyChatOrder] == model.RectificationOff {
		return nil
	}
	var candidates []int
	for i := 1; i+1 < len(v.chat); i++ {
		user, call, result := &v.chat[i], &v.chat[i-1], &v.chat[i+1]
		if user.Role != "user" || call.Role != "assistant" || result.Role != "tool" ||
			len(call.ToolCalls) == 0 || call.ToolCallId != "" || len(call.ServerToolCalls) != 0 || len(user.ToolCalls) != 0 ||
			user.ToolCallId != "" || len(user.ServerToolCalls) != 0 || len(result.ToolCalls) != 0 ||
			len(result.ServerToolCalls) != 0 || strings.TrimSpace(result.ToolCallId) == "" || result.Content == nil ||
			(i+2 < len(v.chat) && v.chat[i+2].Role == "tool") {
			continue
		}
		if _, ok := user.Content.(string); !ok && len(messageParts(user.Content)) == 0 {
			continue
		}
		candidates = append(candidates, i)
	}
	if len(candidates) == 0 {
		return nil
	}
	uses := make(map[string]int, len(candidates))
	for _, i := range candidates {
		uses[v.chat[i+1].ToolCallId] = 0
	}
	paired := candidates[:0]
	next := 0
	for i := range v.chat {
		m := &v.chat[i]
		if _, target := uses[m.ToolCallId]; target {
			uses[m.ToolCallId]++
		}
		if len(m.ToolCalls) == 0 {
			continue
		}
		tools := ojson.GetBytesNoCopy(m.ToolCalls, "@this")
		if !tools.IsArray() {
			return nil
		}
		candidate := next < len(candidates) && candidates[next] == i+1
		count, valid := 0, false
		for item := range tools.Values() {
			if !rectificationObject(item.Raw) {
				return nil
			}
			id := item.Get("id")
			if id.Type != ojson.String || id.Str == "" {
				return nil
			}
			count++
			if _, target := uses[id.Str]; target {
				uses[id.Str]++
			}
			if candidate && count == 1 && id.Str == v.chat[i+2].ToolCallId && item.Get("type").Str == "function" {
				fn := item.Get("function")
				valid = rectificationObject(item.Raw, "id", "type", "function") &&
					rectificationObject(fn.Raw, "name", "arguments") &&
					strings.TrimSpace(fn.Get("name").Str) != "" && fn.Get("arguments").Type == ojson.String
			}
		}
		if candidate {
			if count == 1 && valid {
				paired = append(paired, i+1)
			}
			next++
		}
	}
	swaps := paired[:0]
	for _, i := range paired {
		if uses[v.chat[i+1].ToolCallId] == 2 && stats.match(model.RectifyChatOrder) {
			swaps = append(swaps, i)
		}
	}
	return swaps
}

// RectifyChatMessages acts on the converted private request before marshaling.
func RectifyChatMessages(c *gin.Context, info *relaycommon.RelayInfo, req *dto.GeneralOpenAIRequest) bool {
	if req == nil {
		return false
	}
	return rectifyConversation(c, info, conversation{chat: req.Messages, chatRequest: req, jsonMode: req.ResponseFormat != nil && req.ResponseFormat.Type == "json_object"})
}

func RectifyClaudeMessages(c *gin.Context, info *relaycommon.RelayInfo, req *dto.ClaudeRequest) bool {
	if req == nil {
		return false
	}
	return rectifyConversation(c, info, conversation{claude: req.Messages, claudeRequest: req})
}

func rectifyConversation(c *gin.Context, info *relaycommon.RelayInfo, v conversation) bool {
	if info.GetChannelType() != constant.ChannelTypeDeepSeek || info.ChannelSetting.PassThroughBodyEnabled {
		return false
	}
	started := time.Now()
	stats := newRectificationPass(c, "messages")
	if v.claudeRequest != nil {
		stats.Path = "claude_messages"
	}
	defer func() {
		if recover() != nil {
			stats.SkipReason = "internal_error"
		}
		recordRectification(c, info.ChannelId, started, stats)
	}()
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return true
	}
	if r := v.chatRequest; r != nil {
		if len(r.Store) > 0 && string(r.Store) != "false" {
			stats.policy[model.RectifyMissingCallID] = model.RectificationOff
		}
		if len(r.Reasoning) == 0 && len(r.EnableThinking) == 0 {
			r.THINKING, r.ReasoningEffort = rectifyThinkingFields(info, &stats, r.THINKING, r.ReasoningEffort)
		}
	} else if r := v.claudeRequest; r != nil && r.Thinking != nil && len(r.OutputConfig) == 0 {
		t := *r.Thinking
		if t.BudgetTokens == nil && len(t.Extra) == 0 && len(t.BlockBinding) == 0 && t.Display == "" {
			if mode, _ := thinkingAliases(t.Type, "", &stats); mode != t.Type {
				t.Type = mode
				r.Thinking = &t
				if mode == "disabled" {
					info.SetReasoningEffort("none")
				}
			}
		}
	}
	edits := v.edits(&stats)
	identities := v.missingCallIDs(&stats)
	swaps := v.delayedChatResults(&stats)
	v.apply(edits)
	for _, edit := range identities {
		v.chat[edit.assistant].ToolCalls = edit.calls
		v.chat[edit.result].ToolCallId = edit.id
	}
	for _, i := range swaps {
		v.chat[i], v.chat[i+1] = v.chat[i+1], v.chat[i]
	}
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

func recordRectification(c *gin.Context, channelID int, started time.Time, stats rectificationPass) {
	if c == nil {
		return
	}
	if stats.Preserved > 0 && stats.SkipReason == "" {
		stats.SkipReason = "ambiguous_or_protected"
	}
	stats.DurationUS = time.Since(started).Microseconds()
	service.RequestPolicy(c).RecordRectification(stats.RectificationStats)
	if stats.SkipReason == "" || stats.SkipReason == "ambiguous_or_protected" || stats.SkipReason == "edit_failed" || stats.SkipReason == "internal_error" {
		stats.recordRules(c, channelID, stats.SkipReason == "" || stats.SkipReason == "ambiguous_or_protected")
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
	stats := newRectificationPass(c, "messages")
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
	return patchConversation(info, converted, before, body, claude, false, &stats)
}

// CompleteJSONModePrompt is also used by callers with a standalone Chat
// payload. Limit these edits to the JSON instruction.
func CompleteJSONModePrompt(body []byte) []byte {
	stats := newRectificationPass(nil, "messages")
	return patchConversation(nil, nil, nil, body, false, true, &stats)
}

func patchConversation(info *relaycommon.RelayInfo, converted any, before, body []byte, claude, promptOnly bool, stats *rectificationPass) []byte {
	var fields [9]ojson.Result
	ojson.GetManyBytesNoCopy(fields[:], body, "messages", "response_format", "thinking", "reasoning_effort", "reasoning", "enable_thinking", "output_config", "store", "previous_response_id")
	messages, output := fields[0], fields[1]
	if !messages.IsArray() {
		return body
	}
	v := conversation{patched: true, promptOnly: promptOnly, jsonMode: !claude && output.IsObject() && output.Get("type").Str == "json_object" && rectificationObject(output.Raw)}
	if promptOnly && !v.jsonMode {
		return body
	}
	var changes []messageChange
	if !promptOnly && !fields[4].Exists() && !fields[5].Exists() && !fields[6].Exists() &&
		(!fields[3].Exists() || !claude && fields[3].Type == ojson.String) {
		thinking, effort := fields[2], fields[3]
		normalized, level := rectifyThinkingFields(info, stats, common.RawMessage(thinking.Raw), effort.Str)
		if string(normalized) != thinking.Raw {
			changes = append(changes, messageChange{thinking, normalized})
		}
		if level != effort.Str {
			changes = append(changes, messageChange{effort, []byte(`"none"`)})
		}
	}
	if fields[7].Exists() && fields[7].Type != ojson.False || fields[8].Exists() {
		stats.policy[model.RectifyMissingCallID] = model.RectificationOff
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
				stats.policy[model.RectifyChatOrder] = model.RectificationOff
				stats.policy[model.RectifyMissingCallID] = model.RectificationOff
				continue
			}
			var role string
			var toolName *string
			var content, toolCalls ojson.Result
			var toolID string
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
				case "tool_calls":
					toolCalls = value
				case "tool_call_id":
					toolID = value.Str
					if value.Type != ojson.String {
						stats.policy[model.RectifyMissingCallID] = model.RectificationOff
					}
				case "name":
					if value.Type == ojson.String {
						toolName = common.GetPointer(value.Str)
					}
				case "reasoning":
					protected = true
				case "reasoning_content":
					protected = protected || value.Type != ojson.String || value.Str != ""
				}
			}
			if duplicate {
				v.jsonMode = false
				stats.policy[model.RectifyChatOrder] = model.RectificationOff
				stats.policy[model.RectifyMissingCallID] = model.RectificationOff
				continue
			}
			parts, ok := readPatchedContent(content)
			if !ok {
				v.jsonMode = false
				stats.policy[model.RectifyChatOrder] = model.RectificationOff
				stats.policy[model.RectifyMissingCallID] = model.RectificationOff
				stats.Preserved++
				continue
			}
			if claude {
				v.claude[i] = dto.ClaudeMessage{Role: role, Content: parts}
			} else {
				v.chat[i] = dto.Message{Role: role, Content: parts, ToolCallId: toolID, Name: toolName}
				if toolCalls.Exists() {
					v.chat[i].ToolCalls = body[toolCalls.Index : toolCalls.Index+len(toolCalls.Raw)]
				}
				if seen["server_tool_calls"] || seen["signature"] {
					stats.policy[model.RectifyChatOrder] = model.RectificationOff
					stats.policy[model.RectifyMissingCallID] = model.RectificationOff
				}
				if protected {
					v.chat[i].Reasoning = common.GetPointer("")
				}
			}
		}
	}
	edits := v.edits(stats)
	identities := v.missingCallIDs(stats)
	swaps := v.delayedChatResults(stats)
	if len(edits) == 0 && len(swaps) == 0 && len(identities) == 0 && len(changes) == 0 {
		return body
	}
	if !ojson.ValidBytes(body) || !rectificationObject(ojson.GetBytesNoCopy(body, "@this").Raw) {
		stats.SkipReason = "ambiguous_object"
		return body
	}
	if unchanged {
		turns = messages.Array()
	}
	rewrites := make(map[int]string, len(edits)+2*len(swaps))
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
		rewrites[e.index] = doc.String()
	}
	for _, edit := range identities {
		call := ojson.NewDocString(cmp.Or(rewrites[edit.assistant], turns[edit.assistant].Raw))
		reply := ojson.NewDocString(cmp.Or(rewrites[edit.result], turns[edit.result].Raw))
		if call.SetRawBytes("tool_calls", edit.calls) != nil || reply.Set("tool_call_id", edit.id) != nil {
			stats.SkipReason = "edit_failed"
			return body
		}
		rewrites[edit.assistant], rewrites[edit.result] = call.String(), reply.String()
	}
	for _, i := range swaps {
		user, result := rewrites[i], rewrites[i+1]
		if user == "" {
			user = turns[i].Raw
		}
		if result == "" {
			result = turns[i+1].Raw
		}
		rewrites[i], rewrites[i+1] = result, user
	}
	for i, replaced := range rewrites {
		changes = append(changes, messageChange{turns[i], common.StringToByteSlice(replaced)})
	}
	return applyMessageChanges(body, changes)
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
