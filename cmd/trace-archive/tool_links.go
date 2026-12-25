package main

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/tidwall/gjson"
)

// A derived tool thread is a browsing index. It is never an explicit session
// ("c_"), so it cannot affect retry matching, log projections or accounting.
const toolThreadPrefix = "ct_"

type toolScope struct {
	User, Token   int
	Client, Model string
}

type toolInvocation struct {
	ID, Name, Arguments string
}

// Match JSON objects independent of key order and whitespace without converting
// integers to float64. Reject duplicate keys instead of silently discarding one.
func toolArgument(value gjson.Result, depth int) (string, bool) {
	if depth > 48 {
		return "", false
	}
	switch {
	case value.IsObject():
		parts := make([]string, 0)
		seen := make(map[string]bool)
		ok := true
		value.ForEach(func(k, v gjson.Result) bool {
			if seen[k.Str] {
				ok = false
				return false
			}
			seen[k.Str] = true
			var part string
			part, ok = toolArgument(v, depth+1)
			if ok {
				parts = append(parts, strconv.Quote(k.Str)+":"+part)
			}
			return ok
		})
		if !ok {
			return "", false
		}
		slices.Sort(parts)
		return "{" + strings.Join(parts, ",") + "}", true
	case value.IsArray():
		parts := make([]string, 0)
		ok := true
		value.ForEach(func(_, v gjson.Result) bool {
			var part string
			part, ok = toolArgument(v, depth+1)
			if ok {
				parts = append(parts, part)
			}
			return ok
		})
		return "[" + strings.Join(parts, ",") + "]", ok
	case value.Type == gjson.String:
		return strconv.Quote(value.Str), true
	default:
		return value.Raw, value.Raw != ""
	}
}

func toolLinkDigest(prefix []byte, calls []toolInvocation) string {
	if len(calls) == 0 || len(calls) > 128 {
		return ""
	}
	seen := make(map[string]bool, len(calls))
	for i := range calls {
		c := &calls[i]
		if len(c.ID) < 16 || len(c.ID) > 192 || len(c.Name) == 0 || len(c.Name) > 256 || seen[c.ID] || len(c.Arguments) > 1<<20 {
			return ""
		}
		seen[c.ID] = true
		var alphabet [128]bool
		distinct := 0
		for _, b := range c.ID {
			if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_' || b == '-' || b == ':' || b == '.') {
				return ""
			}
			if !alphabet[b] {
				distinct++
				alphabet[b] = true
			}
		}
		if distinct < 6 || !gjson.Valid(c.Arguments) {
			return ""
		}
		args := gjson.Parse(c.Arguments)
		if !args.IsObject() {
			return ""
		}
		normalized, ok := toolArgument(args, 0)
		if !ok {
			return ""
		}
		c.Arguments = normalized
	}
	b, err := common.Marshal(calls)
	if err != nil {
		return ""
	}
	h := sha256.New()
	h.Write(prefix)
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil))
}

// Only the terminal assistant + complete set of tool results can prove
// continuation. The entire preceding message sequence must be identical.
func toolInput(scope toolScope, body string) (previous string, history []byte) {
	if scope.User <= 0 || scope.Token <= 0 || scope.Model == "" || scope.Client == "" || !gjson.Valid(body) {
		return "", nil
	}
	var msgs gjson.Result
	valid := true
	gjson.Parse(body).ForEach(func(k, v gjson.Result) bool {
		switch k.Str {
		case "conversation_id", "conversation", "session_id", "previous_response_id":
			valid = false
		case "messages":
			valid = !msgs.Exists()
			msgs = v
		}
		return valid
	})
	if !valid || !msgs.IsArray() {
		return "", nil
	}
	header, err := common.Marshal(scope)
	if err != nil {
		return "", nil
	}
	h := sha256.New()
	h.Write(header)
	var prefix []byte
	var assistant gjson.Result
	var results []string
	sawUser := false
	msgs.ForEach(func(_, m gjson.Result) bool {
		role := m.Get("role").Str
		if !m.IsObject() || role == "" {
			valid = false
			return false
		}
		if role != "tool" {
			assistant = gjson.Result{}
			results = results[:0]
		}
		switch role {
		case "user":
			sawUser = true
		case "assistant":
			if sawUser {
				assistant = m
				prefix = h.Sum(prefix[:0])
			}
		case "tool":
			if assistant.Exists() {
				id := m.Get("tool_call_id").Str
				if id == "" || len(results) == 128 || !m.Get("content").Exists() || slices.Contains(results, id) {
					assistant = gjson.Result{}
				} else {
					results = append(results, id)
				}
			}
		}
		h.Write([]byte{0})
		h.Write([]byte(m.Raw))
		return true
	})
	if !valid || !sawUser {
		return "", nil
	}
	history = h.Sum(nil)
	if !assistant.Exists() || len(results) == 0 {
		return "", history
	}
	// Only the final action needs argument normalization. Earlier actions
	// already contribute to the exact history hash.
	raw := assistant.Get("tool_calls")
	if !raw.IsArray() {
		return "", history
	}
	calls := make([]toolInvocation, 0, len(results))
	raw.ForEach(func(_, v gjson.Result) bool {
		id := v.Get("id").Str
		if v.Get("type").Str != "function" || len(calls) == len(results) || !slices.Contains(results, id) {
			valid = false
			return false
		}
		calls = append(calls, toolInvocation{id, v.Get("function.name").Str, v.Get("function.arguments").Str})
		return true
	})
	if !valid || len(calls) != len(results) {
		return "", history
	}
	return toolLinkDigest(prefix, calls), history
}

// Parse both a complete Chat Completion and streamed deltas. A partial stream,
// mixed choices, or a missing tool fragment can never establish a parent.
func toolOutput(history []byte, body string) string {
	if len(history) == 0 || !strings.Contains(body, "tool_calls") {
		return ""
	}
	type fragment struct {
		id, name string
		args     strings.Builder
	}
	var parts [128]fragment
	count := 0
	finished := false
	consume := func(line string, stream bool) bool {
		if !gjson.Valid(line) {
			return false
		}
		chunk := gjson.Parse(line)
		if chunk.Get("error").Exists() {
			return false
		}
		choices := chunk.Get("choices")
		if !choices.IsArray() || choices.Get("1").Exists() {
			return false
		}
		choice := choices.Get("0")
		if !choice.Exists() {
			return stream
		}
		if finished || choice.Get("index").Int() != 0 {
			return false
		}
		msg := choice.Get("message")
		if stream {
			msg = choice.Get("delta")
		}
		if role := msg.Get("role").Str; role != "" && role != "assistant" {
			return false
		}
		ok := true
		calls := msg.Get("tool_calls")
		if calls.Exists() && calls.Type != gjson.Null {
			if !calls.IsArray() {
				return false
			}
			calls.ForEach(func(n, v gjson.Result) bool {
				index := n.Int()
				if stream {
					i := v.Get("index")
					if i.Type != gjson.Number || i.Raw != strconv.FormatInt(i.Int(), 10) {
						ok = false
						return false
					}
					index = i.Int()
				}
				if index < 0 || index >= int64(len(parts)) {
					ok = false
					return false
				}
				i := int(index)
				if kind := v.Get("type").Str; kind != "" && kind != "function" {
					ok = false
					return false
				}
				p := &parts[i]
				if id := v.Get("id").Str; id != "" {
					if p.id != "" && p.id != id {
						ok = false
						return false
					}
					p.id = id
				}
				if name := v.Get("function.name").Str; name != "" {
					if p.name != "" && p.name != name {
						ok = false
						return false
					}
					p.name = name
				}
				args := v.Get("function.arguments")
				if (args.Exists() && args.Type != gjson.String && args.Type != gjson.Null) || len(args.Str) > 1<<20-p.args.Len() {
					ok = false
					return false
				}
				p.args.WriteString(args.Str)
				count = max(count, i+1)
				return true
			})
		}
		if r := choice.Get("finish_reason"); r.Exists() && r.Type != gjson.Null && r.Str != "" {
			if r.Str != "tool_calls" {
				return false
			}
			finished = true
		}
		return ok
	}
	body = strings.TrimSpace(body)
	if strings.HasPrefix(body, "{") {
		if !consume(body, false) {
			return ""
		}
	} else {
		done := false
		for line := range strings.SplitSeq(body, "\n") {
			payload, yes := strings.CutPrefix(strings.TrimSpace(line), "data:")
			if !yes {
				continue
			}
			if done {
				return ""
			}
			payload = strings.TrimSpace(payload)
			if payload == "[DONE]" {
				done = true
				continue
			}
			if !consume(payload, true) {
				return ""
			}
		}
		if !done {
			return ""
		}
	}
	if !finished || count == 0 {
		return ""
	}
	calls := make([]toolInvocation, count)
	for i := range calls {
		p := &parts[i]
		calls[i] = toolInvocation{p.id, p.name, p.args.String()}
	}
	return toolLinkDigest(history, calls)
}

// The graph keeps only opaque links and trace identifiers, never messages,
// tool arguments, request headers or response bodies.
type toolProof struct {
	ID      int `gorm:"primaryKey;autoIncrement:false"`
	Trace   string
	Owner   int
	At      int64 `gorm:"index"`
	Started int64
	In      string `gorm:"column:input_sig;index"`
	Out     string `gorm:"column:output_sig;index"`
	Current string
	Pending bool `gorm:"index"`
}

func toolThreadGroups(proofs []toolProof) map[int]string {
	// Independent arrival order: same-second completions are ordered by the
	// actual request start, and a duplicate output is never a unique witness.
	witnesses := make(map[string]int)
	for i, p := range proofs {
		if p.Out == "" {
			continue
		}
		if _, ok := witnesses[p.Out]; ok {
			witnesses[p.Out] = -1
		} else {
			witnesses[p.Out] = i
		}
	}
	parent := make(map[int]int)
	for i, p := range proofs {
		j, ok := witnesses[p.In]
		if p.In == "" || !ok || j < 0 || i == j {
			continue
		}
		prior := proofs[j]
		if prior.Owner != p.Owner || prior.Owner <= 0 || prior.At > p.Started/1000 || prior.Started >= p.Started || p.At < prior.At || p.At-prior.At > 86400 {
			continue
		}
		parent[i] = j
	}
	roots := make(map[int]int)
	result := make(map[int]string)
	for i := range parent {
		var path []int
		at := i
		for {
			if root, ok := roots[at]; ok {
				at = root
				break
			}
			prev, ok := parent[at]
			if !ok {
				break
			}
			path = append(path, at)
			at = prev
		}
		root := proofs[at]
		h := sha256.Sum256([]byte(strconv.Itoa(root.Owner) + "\x00" + root.Trace))
		key := toolThreadPrefix + hex.EncodeToString(h[:24])
		// After retention removes a very old ancestor, a later continuation
		// still belongs to the original thread. A collision is not expiry.
		if _, present := witnesses[root.In]; !present && root.In != "" && strings.HasPrefix(root.Current, toolThreadPrefix) {
			key = root.Current
		}
		result[root.ID] = key
		for _, j := range path {
			roots[j] = at
			result[proofs[j].ID] = key
		}
	}
	return result
}
