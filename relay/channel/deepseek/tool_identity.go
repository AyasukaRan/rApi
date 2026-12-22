package deepseek

import (
	"bytes"
	"strconv"
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/relaykit/dto"
)

func toolIdentifier(s string) bool {
	if s == "" || len(s) > 64 {
		return false
	}
	for _, c := range s {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

type chatIdentityEdit struct {
	assistant, result int
	calls             common.RawMessage
	id                string
}

// The result order of parallel tools is arbitrary. Remove the pairs that
// already match by ID. Only one unmatched call and one unmatched result can
// be linked without guessing. Never copy a name from an adjacent call.
func repairChatIdentity(messages []dto.Message, start, end int, occupied map[string]int, stats *rectificationPass) (chatIdentityEdit, bool) {
	reject := chatIdentityEdit{}
	turn := &messages[start]
	calls := ojson.GetBytesNoCopy(turn.ToolCalls, "@this")
	if !calls.IsArray() || len(turn.ServerToolCalls) > 0 || turn.ToolCallId != "" {
		return reject, false
	}
	results := make(map[string]int, end-start-1)
	unnamed := -1
	for pos := start + 1; pos < end; pos++ {
		res := &messages[pos]
		if res.Content == nil || len(res.ServerToolCalls) > 0 || len(res.ToolCalls) > 0 {
			return reject, false
		}
		if res.ToolCallId == "" {
			if unnamed >= 0 {
				return reject, false
			}
			unnamed = pos
		} else {
			if results[res.ToolCallId] != 0 {
				return reject, false
			}
			results[res.ToolCallId] = pos
		}
	}
	count, unmatched := 0, -1
	var target ojson.Result
	for call := range calls.Values() {
		if !rectificationObject(call.Raw, "id", "type", "function") || call.Get("type").Str != "function" {
			return reject, false
		}
		id, fn := call.Get("id"), call.Get("function")
		if id.Exists() && id.Type != ojson.String || !rectificationObject(fn.Raw, "name", "arguments") || fn.Get("arguments").Type != ojson.String {
			return reject, false
		}
		if id.Str != "" && results[id.Str] != 0 {
			if occupied[id.Str] != 2 || strings.TrimSpace(fn.Get("name").Str) == "" {
				return reject, false
			}
			delete(results, id.Str)
		} else {
			if unmatched >= 0 {
				return reject, false
			}
			unmatched, target = count, call
		}
		count++
	}
	if unmatched < 0 || count != end-start-1 || len(results) > 1 {
		return reject, false
	}
	id := target.Get("id").Str
	pos := unnamed
	if pos < 0 {
		if id != "" || len(results) != 1 {
			return reject, false
		}
		for key, index := range results {
			id, pos = key, index
		}
	} else if len(results) != 0 {
		return reject, false
	}
	if id == "" {
		id = "call_rapi_" + strconv.Itoa(start) + "_" + strconv.Itoa(unmatched)
		if occupied[id] != 0 {
			return reject, false
		}
	} else if occupied[id] != 1 || !toolIdentifier(id) {
		return reject, false
	}
	name := target.Get("function.name")
	if name.Exists() && name.Type != ojson.String {
		return reject, false
	}
	known := messages[pos].Name
	if known != nil && *known != "" && name.Str != "" && name.Str != *known {
		return reject, false
	}
	if name.Str == "" && (known == nil || !toolIdentifier(*known)) {
		stats.missingName = true
		return reject, false
	}
	if !stats.match(model.RectifyMissingCallID) {
		return reject, false
	}
	edit := chatIdentityEdit{start, pos, turn.ToolCalls, id}
	if target.Get("id").Str == "" || name.Str == "" {
		doc := ojson.NewDocString(calls.Raw)
		path := strconv.Itoa(unmatched)
		if err := doc.Set(path+".id", id); err != nil {
			stats.SkipReason = "edit_failed"
			return reject, false
		}
		if name.Str == "" {
			if err := doc.Set(path+".function.name", *known); err != nil {
				stats.SkipReason = "edit_failed"
				return reject, false
			}
		}
		edit.calls = common.RawMessage(doc.String())
	}
	return edit, true
}

func (v conversation) missingCallIDs(stats *rectificationPass) []chatIdentityEdit {
	if v.promptOnly || len(v.chat) < 2 || stats.policy[model.RectifyMissingCallID] == model.RectificationOff {
		return nil
	}
	var candidates [][2]int
	for i := 0; i+1 < len(v.chat); i++ {
		m := &v.chat[i]
		if m.Role != "assistant" || len(m.ToolCalls) == 0 || v.chat[i+1].Role != "tool" {
			continue
		}
		end := i + 1
		missing := false
		for end < len(v.chat) && v.chat[end].Role == "tool" {
			missing = missing || v.chat[end].ToolCallId == ""
			end++
		}
		// Common case: no new decoding of the tool arguments or history.
		if missing || bytes.Count(m.ToolCalls, []byte(`"id"`)) < end-i-1 || bytes.Contains(m.ToolCalls, []byte(`"id":""`)) {
			candidates = append(candidates, [2]int{i, end})
		}
		i = end - 1
	}
	if len(candidates) == 0 {
		return nil
	}
	occupied := make(map[string]int)
	for i := range v.chat {
		m := &v.chat[i]
		if m.ToolCallId != "" {
			occupied[m.ToolCallId]++
		}
		if len(m.ServerToolCalls) > 0 {
			return nil
		}
		if len(m.ToolCalls) == 0 {
			continue
		}
		calls := ojson.GetBytesNoCopy(m.ToolCalls, "@this")
		if !calls.IsArray() {
			return nil
		}
		for call := range calls.Values() {
			if !rectificationObject(call.Raw) {
				return nil
			}
			occupied[call.Get("id").Str]++
		}
	}
	var edits []chatIdentityEdit
	for _, p := range candidates {
		if edit, ok := repairChatIdentity(v.chat, p[0], p[1], occupied, stats); ok {
			edits = append(edits, edit)
		}
	}
	return edits
}
