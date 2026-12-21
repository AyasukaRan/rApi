package deepseek

import (
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
)

// The native DTO deliberately retains input as raw JSON. Decode only that
// field into lossless messages, before serializing the request. The original
// request, token estimate and any other attempts keep their own history.
func (a *Adaptor) FinalizeResponsesObject(c *gin.Context, info *relaycommon.RelayInfo, req dto.OpenAIResponsesRequest) (dto.OpenAIResponsesRequest, error) {
	if info.GetChannelType() != constant.ChannelTypeDeepSeek || info.ChannelSetting.PassThroughBodyEnabled {
		return req, nil
	}
	var effort string
	if req.Reasoning != nil {
		effort = req.Reasoning.Effort
	}
	r := responseRequest{
		model: req.Model, effort: effort,
		input:    ojson.GetBytesNoCopy(req.Input, "@this"),
		tools:    ojson.GetBytesNoCopy(req.Tools, "@this"),
		jsonMode: requestsJSONObject(ojson.GetBytesNoCopy(req.Text, "@this")),
	}
	if r.jsonMode {
		r.instructions = ojson.GetBytesNoCopy(req.Instructions, "@this")
	}
	edits, err := r.rectify(c, info, "responses_messages", true)
	if err != nil {
		return req, err
	}
	if edits.effort != "" {
		reasoning := *req.Reasoning
		reasoning.Effort = edits.effort
		req.Reasoning = &reasoning
	}
	if edits.input != nil {
		req.Input = edits.input
	}
	if edits.instructions != nil {
		req.Instructions = edits.instructions
	}
	return req, nil
}

// FinalizeResponsesRequest handles a plugin/override result. The upstream
// envelope may contain extra fields, numeric spellings and ordered schemas.
// Only the fields actually changed by the object rules are written back.
func (a *Adaptor) FinalizeResponsesRequest(c *gin.Context, info *relaycommon.RelayInfo, body []byte) ([]byte, error) {
	return rectifyResponsesBody(c, info, body, true)
}

type responseRequest struct {
	model, effort              string
	input, tools, instructions ojson.Result
	jsonMode                   bool
}

type responseEdits struct {
	input, instructions []byte
	effort              string
}

func rectifyResponsesBody(c *gin.Context, info *relaycommon.RelayInfo, body []byte, full bool) ([]byte, error) {
	if info != nil && info.ChannelMeta != nil && info.ChannelSetting.PassThroughBodyEnabled {
		return body, nil
	}
	if !ojson.ValidBytes(body) {
		return body, nil
	}
	root := ojson.GetBytesNoCopy(body, "@this")
	if !root.IsObject() {
		return body, nil
	}
	var r responseRequest
	var effort ojson.Result
	seen := make(map[string]bool)
	for key, field := range root.All() {
		if seen[key.Str] {
			return body, nil
		}
		seen[key.Str] = true
		switch key.Str {
		case "model":
			r.model = field.Str
		case "input":
			r.input = field
		case "reasoning":
			if field.IsObject() {
				effort = field.Get("effort")
				r.effort = effort.Str
			}
		case "text":
			r.jsonMode = requestsJSONObject(field)
		case "tools":
			r.tools = field
		case "instructions":
			r.instructions = field
		}
	}
	edits, err := r.rectify(c, info, "responses", full)
	if err != nil {
		return body, err
	}
	var changes []messageChange
	if edits.input != nil {
		changes = append(changes, messageChange{r.input, edits.input})
	}
	if edits.instructions != nil {
		changes = append(changes, messageChange{r.instructions, edits.instructions})
	}
	if edits.effort != "" {
		value, err := common.Marshal(edits.effort)
		if err != nil {
			return body, err
		}
		changes = append(changes, messageChange{effort, value})
	}
	return applyMessageChanges(body, changes), nil
}

// Offsets refer to the immutable final request, so all replacements can be
// emitted together without parsing or copying the envelope for every edit.
type messageChange struct {
	field ojson.Result
	data  []byte
}

func applyMessageChanges(body []byte, changes []messageChange) []byte {
	if len(changes) == 0 {
		return body
	}
	slices.SortFunc(changes, func(a, b messageChange) int { return a.field.Index - b.field.Index })
	size := len(body)
	for _, change := range changes {
		size += len(change.data) - len(change.field.Raw)
	}
	out := make([]byte, 0, size)
	prev := 0
	for _, change := range changes {
		out = append(out, body[prev:change.field.Index]...)
		out = append(out, change.data...)
		prev = change.field.Index + len(change.field.Raw)
	}
	return append(out, body[prev:]...)
}

func requestsJSONObject(text ojson.Result) bool {
	if !text.IsObject() {
		return false
	}
	format := text.Get("format")
	return format.Get("type").Str == "json_object" && rectificationObject(text.Raw) && rectificationObject(format.Raw)
}

func (r responseRequest) thinking(info *relaycommon.RelayInfo) bool {
	if info != nil && info.ChannelMeta != nil && info.ChannelBaseUrl != "" {
		u, err := url.Parse(info.ChannelBaseUrl)
		if err != nil || u.Scheme != "https" || !strings.EqualFold(u.Hostname(), "api.deepseek.com") || (u.Port() != "" && u.Port() != "443") {
			return false
		}
	}
	if r.effort != "" {
		return r.effort != "none"
	}
	model := strings.ToLower(r.model)
	return strings.HasPrefix(model, "deepseek-v4-") || model == "deepseek-flash" || model == "deepseek-pro" || model == "deepseek-reasoner"
}

// All replay rules share these decoded fields. raw and prefix are borrowed
// only for the final encoding and keep unknown fields, precision and order.
type responseMessage struct {
	raw, prefix                     string
	kind, role, callID              string
	duplicate, duplicateID          bool
	user, emptyAssistant, hasOutput bool
}

type jsonPromptTarget struct {
	enabled bool
	item    int
	text    ojson.Result
}

func (t *jsonPromptTarget) consider(item int, text ojson.Result) {
	if !t.enabled || text.Type != ojson.String {
		return
	}
	if containsJSONKeyword(text.Str) {
		t.enabled = false
		return
	}
	t.item, t.text = item, text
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

func moveReplayItem(items []responseMessage, from, to int) {
	item := items[from]
	item.prefix, items[to].prefix = items[to].prefix, item.prefix
	copy(items[to+1:from+1], items[to:from])
	items[to] = item
}

func (r responseRequest) rectify(c *gin.Context, info *relaycommon.RelayInfo, path string, full bool) (edits responseEdits, err error) {
	repair := info.GetChannelType() == constant.ChannelTypeDeepSeek && !info.ChannelSetting.PassThroughBodyEnabled
	started := time.Now()
	stats := service.RectificationStats{Path: path}
	defer func() {
		if recover() != nil {
			stats.SkipReason = "internal_error"
			edits, err = responseEdits{}, nil
		}
		if repair {
			recordRectification(c, info.ChannelId, started, stats)
		}
	}()
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return edits, nil
	}
	if full && repair {
		if normalized := canonicalEffort(r.effort); normalized != r.effort {
			edits.effort = normalized
			r.effort = normalized
			info.SetReasoningEffort(normalized)
		}
	}
	thinking := full && r.thinking(info)
	if !repair && !thinking {
		return edits, nil
	}
	target := jsonPromptTarget{enabled: full && repair && r.jsonMode}
	target.consider(-1, r.instructions)
	if r.input.Type == ojson.String {
		target.consider(0, r.input)
		if target.enabled {
			edits.input, err = common.Marshal(target.text.Str + jsonInstruction)
		}
		return edits, err
	}
	if !r.input.IsArray() {
		return edits, nil
	}
	var items []responseMessage
	prev := 1
	changed, hasTools := false, false
	for value := range r.input.Values() {
		if !value.IsObject() {
			return edits, nil
		}
		start := value.Index - r.input.Index
		item := responseMessage{raw: value.Raw, prefix: r.input.Raw[prev:start]}
		prev = start + len(value.Raw)
		if item.decode(len(items), &target, thinking) {
			changed = true
		}
		if item.kind == "function_call" || item.kind == "custom_tool_call" {
			hasTools = true
		}
		items = append(items, item)
	}
	if target.enabled && target.text.Exists() {
		text := target.text.Str + jsonInstruction
		if target.item == -1 {
			edits.instructions, err = common.Marshal(text)
			if err != nil {
				return responseEdits{}, err
			}
		} else {
			item := &items[target.item]
			item.raw = replaceJSONString(item.raw, target.text.Index, len(target.text.Raw), text)
			changed = true
		}
	}
	var moved, removed bool
	if repair && hasTools {
		moved, removed = rectifyInterruptedTools(items)
		if removed {
			items = slices.DeleteFunc(items, func(m responseMessage) bool { return m.raw == "" })
		}
	}
	if thinking {
		if !hasTools {
			hasTools = r.tools.IsArray() && r.tools.Get("0").Exists()
		}
		if normalizeResponsesReasoningReplay(items, hasTools) {
			changed = true
		}
	}
	if !changed && !moved && !removed {
		return edits, nil
	}
	if c != nil && c.Request != nil && c.Request.Context().Err() != nil {
		stats.SkipReason = "canceled"
		return responseEdits{}, nil
	}

	size := 1 + len(r.input.Raw) - prev
	for _, item := range items {
		size += len(item.prefix) + len(item.raw)
	}
	data := make([]byte, 0, size)
	data = append(data, '[')
	for _, item := range items {
		data = append(data, item.prefix...)
		data = append(data, item.raw...)
	}
	edits.input = append(data, r.input.Raw[prev:]...)
	if c != nil && (moved || removed) {
		for _, rule := range []struct {
			name    string
			applied bool
		}{
			{"deepseek_empty_tool_separator", removed}, {"deepseek_tool_output_order", moved},
		} {
			if rule.applied {
				service.RequestPolicy(c).AddEvent(service.PolicyEvent{ChannelID: info.ChannelId, Rule: rule.name, Decision: service.PolicyDecision{Action: "rectify", Reason: rule.name, Source: "deepseek_rectifier_v1"}})
			}
		}
	}
	return edits, nil
}

// Decode one item. A tool's arguments and output remain opaque. For other
// items read each relevant content block once, including exact text offsets.
func (m *responseMessage) decode(index int, target *jsonPromptTarget, thinking bool) bool {
	fields := replayFields(m.raw)
	var content ojson.Result
	seen := make(map[string]bool)
	onlyMessageFields := true
	for key, v := range ojson.Parse(fields).All() {
		if seen[key.Str] {
			m.duplicate = true
			if key.Str == "call_id" {
				m.duplicateID = true
			}
			continue
		}
		seen[key.Str] = true
		switch key.Str {
		case "type":
			m.kind = v.Str
		case "role":
			m.role = v.Str
		case "content":
			content = v
		default:
			onlyMessageFields = false
			switch key.Str {
			case "call_id":
				m.callID = v.Str
			case "output":
				m.hasOutput = v.Type == ojson.String || v.IsArray()
			}
		}
	}
	if m.duplicate {
		target.enabled = false
		return false
	}
	if m.kind == "reasoning" && thinking {
		if len(fields) != len(m.raw) {
			content = ojson.Get(m.raw, "content")
		}
		return m.fillReasoning(content)
	}
	if seen["type"] && m.kind != "message" {
		return false
	}
	m.user = m.role == "user" && (content.Type == ojson.String || content.IsArray())
	if m.role == "assistant" && onlyMessageFields {
		m.emptyAssistant = content.Type == ojson.String && content.Str == ""
		if content.IsArray() {
			m.emptyAssistant = true
			for part := range content.Values() {
				if !rectificationObject(part.Raw, "type", "text") || part.Get("type").Str != "output_text" {
					m.emptyAssistant = false
					break
				}
				if text := part.Get("text"); text.Type != ojson.String || text.Str != "" {
					m.emptyAssistant = false
					break
				}
			}
		}
	}
	if !target.enabled || m.role != "system" && m.role != "user" && m.role != "developer" {
		return false
	}
	if len(fields) != len(m.raw) {
		content = ojson.Get(m.raw, "content")
	}
	target.consider(index, content)
	if content.IsArray() {
		for block := range content.Values() {
			if block.Get("type").Str != "input_text" {
				continue
			}
			if !rectificationObject(block.Raw) {
				target.enabled = false
				break
			}
			target.consider(index, block.Get("text"))
		}
	}
	return false
}

// Add missing reasoning text inside this one reasoning object. Retain any
// encrypted content, metadata and unknown blocks byte-for-byte.
func (m *responseMessage) fillReasoning(content ojson.Result) bool {
	const block = `{"type":"reasoning_text","text":" "}`
	if !content.Exists() {
		m.raw = m.raw[:len(m.raw)-1] + `,"content":[` + block + "]}"
		return true
	}
	if content.Type == ojson.Null {
		m.raw = m.raw[:content.Index] + "[" + block + "]" + m.raw[content.Index+len(content.Raw):]
		return true
	}
	if !content.IsArray() {
		return false
	}
	var out strings.Builder
	prev := 0
	hasText, anyPart := false, false
	for part := range content.Values() {
		anyPart = true
		if !part.IsObject() {
			continue
		}
		var kind string
		var text ojson.Result
		for key, v := range part.All() {
			switch key.Str {
			case "type":
				kind = v.Str
			case "text":
				text = v
			}
		}
		if kind != "reasoning_text" {
			continue
		}
		hasText = true
		if text.Type != ojson.Null && (text.Type != ojson.String || text.Str != "") {
			continue
		}
		if !text.Exists() {
			end := part.Index + len(part.Raw) - 1
			out.WriteString(m.raw[prev:end])
			out.WriteString(`,"text":" "`)
			prev = end
		} else {
			out.WriteString(m.raw[prev:text.Index])
			out.WriteString(`" "`)
			prev = text.Index + len(text.Raw)
		}
	}
	if !hasText {
		end := content.Index + len(content.Raw) - 1
		out.WriteString(m.raw[:end])
		if anyPart {
			out.WriteByte(',')
		}
		out.WriteString(block)
		prev = end
	}
	if prev == 0 {
		return false
	}
	out.WriteString(m.raw[prev:])
	m.raw = out.String()
	return true
}

// A user interruption can precede the result of the canceled tool. Never
// infer an absent result or cross another role, reasoning or parallel calls.
func rectifyInterruptedTools(items []responseMessage) (moved, removed bool) {
	type pair struct {
		id            string
		start, output int
		empty         bool
	}
	var pairs []pair
	for i := 0; i+2 < len(items); i++ {
		call := &items[i]
		if call.kind != "function_call" || call.duplicate {
			continue
		}
		first := i + 1
		empty := items[first].emptyAssistant
		last := first + 1
		if !empty {
			if !items[first].user || (i > 0 && (items[i-1].kind == "function_call" || items[i-1].kind == "custom_tool_call")) {
				continue
			}
			for last < len(items) && items[last].user {
				last++
			}
		}
		if last == len(items) {
			continue
		}
		result := &items[last]
		if result.kind != "function_call_output" || result.duplicate || !result.hasOutput || strings.TrimSpace(call.callID) == "" || call.callID != result.callID {
			continue
		}
		pairs = append(pairs, pair{call.callID, first, last, empty})
	}
	if len(pairs) == 0 {
		return false, false
	}
	uses := make(map[string]int, len(pairs))
	for _, p := range pairs {
		uses[p.id] = 0
	}
	for i := range items {
		if items[i].duplicateID {
			return false, false
		}
		if id := items[i].callID; id != "" {
			if _, found := uses[id]; found {
				uses[id]++
			}
		}
	}
	for _, p := range pairs {
		if uses[p.id] != 2 {
			continue
		}
		if p.empty {
			items[p.output].prefix = items[p.start].prefix
			items[p.start] = responseMessage{}
			removed = true
		} else {
			moveReplayItem(items, p.output, p.start)
			moved = true
		}
	}
	return moved, removed
}

// DeepSeek's stateless Responses API requires plaintext reasoning before an
// assistant tool step, including a step resumed after a tool result.
// Reproduced against the official endpoint on 2026-10-28:
// https://github.com/yetone/magpie/commit/f4cc7459ea0d5e39409e481d5d31db6d2bace64b
// A space is a protocol placeholder, never reconstructed model reasoning.
func normalizeResponsesReasoningReplay(items []responseMessage, hasTools bool) bool {
	placeholder := `{"type":"reasoning","summary":[],"content":[{"type":"reasoning_text","text":" "}]}`
	changed, afterTool := false, false
	for i := 0; i < len(items); {
		start, firstReasoning := i, -1
		hasCall, hasMessage := false, false
	group:
		for i < len(items) {
			item := &items[i]
			switch {
			case item.kind == "function_call" || item.kind == "custom_tool_call":
				hasCall = true
			case (item.kind == "message" || item.kind == "") && item.role == "assistant":
				hasMessage = true
			case item.kind == "reasoning":
				if firstReasoning < 0 {
					firstReasoning = i
				}
			default:
				break group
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
	return changed
}
