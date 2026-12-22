package model

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/MoeForge/moego/ojson"
)

// One request may be accepted by the provider and still fail in transit.
// Keep execution, parameter acceptance and the final response independent.
type RectificationCounts struct {
	Applied         int      `json:"applied"`
	ExecutionFailed int      `json:"execution_failed"`
	Skipped         int      `json:"skipped"`
	Accepted        int      `json:"accepted"`
	Rejected        int      `json:"rejected"`
	Unconfirmed     int      `json:"unconfirmed"`
	AcceptanceRate  *float64 `json:"acceptance_rate"`
	Limited         int      `json:"limited"`
	Observed        int      `json:"observed"`
	Succeeded       int      `json:"succeeded"`
	Failed          int      `json:"failed"`
	Canceled        int      `json:"canceled"`
	SuccessRate     *float64 `json:"success_rate"`
	LastAt          int64    `json:"last_at"`
}

type RectificationTotals struct {
	Scanned         int                            `json:"scanned"`
	ExecutionErrors int                            `json:"execution_errors"`
	Matched         int                            `json:"matched"`
	LastLogAt       int64                          `json:"last_log_at"`
	P95US           *int64                         `json:"p95_us"`
	Rules           map[string]RectificationCounts `json:"rules"`
}

type RectificationNode struct {
	Node string `json:"node"`
	RectificationTotals
}

type RectificationActivity struct {
	RectificationTotals
	Ready bool                `json:"ready"`
	Stale bool                `json:"stale"`
	AsOf  int64               `json:"as_of"`
	Nodes []RectificationNode `json:"nodes"`
}

// The bit positions are the RectificationRule ordinals. Bump
// rectificationVersion before changing their meaning or order.
type ruleMask uint64

const _ ruleMask = 1 << (RectificationRuleCount - 1)

// A request may have several error logs followed by a consume log, even
// across minute boundaries. Store only a digest for the matching requests,
// never raw request IDs, tool arguments, diagnostic text or captured bodies.
type rectificationHit struct {
	Key             string   `json:"k,omitempty"`
	At              int64    `json:"t"`
	Applied         ruleMask `json:"a,omitempty"`
	Observed        ruleMask `json:"o,omitempty"`
	Skipped         ruleMask `json:"s,omitempty"`
	ExecutionFailed ruleMask `json:"e,omitempty"`
	Accepted        ruleMask `json:"p,omitempty"`
	Rejected        ruleMask `json:"v,omitempty"`
	Outcome         string   `json:"r"`
}

type rectificationMinuteNode struct {
	Scanned         int
	ExecutionErrors int
	LastLogAt       int64
	Durations       []int64
	Hits            []rectificationHit
}

func rectificationOutcome(kind int, other string, decision string, output int64) string {
	stream := ojson.Get(other, "stream_status")
	response := stream.Get("response_status").Str
	status := ojson.Get(other, "status_code").Int()
	reason := stream.Get("end_reason").Str
	switch {
	case status == 499:
		return "canceled"
	case status == 408 || status >= 500 || response == "failed":
		return "failed"
	case response == "cancelled" || response != "completed" && reason == "client_gone":
		return "canceled"
	case kind == LogTypeConsume && status < 400 && response == "incomplete" && outputLimitReached(
		stream.Get("incomplete_reason").Str, stream.Get("status").Str, reason,
		ojson.Get(other, "model_parameters.max_output_tokens").Int(), output):
		return "limited"
	case kind == LogTypeError || status >= 400 || response == "incomplete":
		return "failed"
	case response == "completed":
		return "succeeded"
	case decision == "stop" || stream.Get("status").Str == "error" || stream.Get("end_error").Str != "":
		return "failed"
	case slices.Contains([]string{"timeout", "scanner_error", "panic", "ping_fail"}, reason):
		return "failed"
	default:
		return "succeeded"
	}
}

func (m *rectificationMinute) addLog(at int64, kind int, requestID, other string, output int64) {
	node := strings.TrimSpace(ojson.Get(other, "root_info.node_name").Str)
	if node == "" {
		node = strings.TrimSpace(ojson.Get(other, "admin_info.node_name").Str)
	}
	if len(node) > 128 {
		node = ""
	}
	part := m.Nodes[node]
	if part == nil {
		part = &rectificationMinuteNode{}
		m.Nodes[strings.Clone(node)] = part
	}
	part.Scanned++
	part.LastLogAt = max(part.LastLogAt, at)

	policy := ojson.Get(other, "admin_info.request_policy")
	if !policy.IsArray() {
		return
	}
	// The terminal log carries the accumulated policy of every attempt.
	// A retry log on its own contains no final result.
	before := len(part.Durations)
	var action string
	var current ruleMask
	passFailed := false
	hit := rectificationHit{At: at}
	for event := range policy.Values() {
		decision := event.Get("decision")
		action = decision.Get("action").Str
		if action == "attempt" {
			current = 0
		}
		if action == "failure" && event.Get("error_source").Str == "upstream" {
			switch event.Get("status").Int() {
			case 400, 422:
				hit.Rejected |= current
			}
		}
		if d := event.Get("rectification.duration_us"); d.Type == ojson.Number {
			if us := d.Int(); us >= 0 {
				part.Durations = append(part.Durations, us)
			}
			switch event.Get("rectification.skip_reason").Str {
			case "internal_error", "edit_failed":
				passFailed = true
			}
		}
		if decision.Get("source").Str != "deepseek_rectifier_v1" {
			continue
		}
		i := slices.Index(rectificationNames[:], event.Get("rule").Str)
		if i < 0 {
			continue
		}
		bit := ruleMask(1) << i
		switch action {
		case "rectify":
			hit.Applied |= bit
			// Only the last attempt that applied this rule can establish
			// its acceptance. A successful fallback may use another provider.
			hit.Rejected &^= bit
			current |= bit
		case "observe":
			hit.Observed |= bit
		case "skip":
			hit.Skipped |= bit
		case "rectify_failed":
			hit.ExecutionFailed |= bit
			passFailed = true
		}
	}
	if kind == LogTypeError && (action == "retry" || action != "stop" && strings.HasPrefix(ojson.Get(other, "retry_decision.action").Str, "retry")) {
		part.Durations = part.Durations[:before]
		return
	}
	if passFailed {
		part.ExecutionErrors++
	}
	if hit.Applied|hit.Observed|hit.ExecutionFailed|hit.Skipped == 0 {
		return
	}
	if status := ojson.Get(other, "admin_info.deepseek_upstream_http_status").Int(); status >= 200 && status < 300 {
		hit.Accepted = current &^ hit.Rejected
	}
	hit.Outcome = rectificationOutcome(kind, other, action, output)
	if requestID != "" {
		sum := sha256.Sum256([]byte(requestID))
		hit.Key = hex.EncodeToString(sum[:16])
	}
	part.Hits = append(part.Hits, hit)
}

type rectificationAccumulator struct {
	RectificationTotals
	times    map[int64]int
	requests map[string]rectificationHit
}

func newRectificationAccumulator() *rectificationAccumulator {
	return &rectificationAccumulator{
		RectificationTotals: RectificationTotals{Rules: make(map[string]RectificationCounts)},
		times:               make(map[int64]int),
		requests:            make(map[string]rectificationHit),
	}
}

func (a *rectificationAccumulator) addHit(hit rectificationHit) {
	a.Matched++
	for i, name := range rectificationNames {
		bit := ruleMask(1) << i
		if (hit.Applied|hit.Observed|hit.ExecutionFailed|hit.Skipped)&bit == 0 {
			continue
		}
		counts := a.Rules[name]
		counts.LastAt = max(counts.LastAt, hit.At)
		if hit.Applied&bit != 0 {
			counts.Applied++
			switch {
			case hit.Accepted&bit != 0:
				counts.Accepted++
			case hit.Rejected&bit != 0:
				counts.Rejected++
			default:
				counts.Unconfirmed++
			}
			switch hit.Outcome {
			case "succeeded":
				counts.Succeeded++
			case "failed":
				counts.Failed++
			case "canceled":
				counts.Canceled++
			case "limited":
				counts.Limited++
			}
		} else if hit.ExecutionFailed&bit != 0 {
			counts.ExecutionFailed++
		} else if hit.Skipped&bit != 0 {
			counts.Skipped++
		} else {
			counts.Observed++
		}
		a.Rules[name] = counts
	}
}

// Merge the raw counts and the exact microsecond distributions. Averaging
// either percentages or minute percentiles would overweight quiet periods.
func (a *rectificationAccumulator) totals() RectificationTotals {
	for name, counts := range a.Rules {
		if known := counts.Accepted + counts.Rejected; known > 0 {
			rate := 100 * float64(counts.Accepted) / float64(known)
			counts.AcceptanceRate = &rate
		}
		if eligible := counts.Succeeded + counts.Failed; eligible > 0 {
			rate := 100 * float64(counts.Succeeded) / float64(eligible)
			counts.SuccessRate = &rate
		}
		a.Rules[name] = counts
	}
	if len(a.times) > 0 {
		keys := make([]int64, 0, len(a.times))
		total := 0
		for us, n := range a.times {
			keys = append(keys, us)
			total += n
		}
		slices.Sort(keys)
		rank := (total*95 + 99) / 100
		for _, us := range keys {
			rank -= a.times[us]
			if rank <= 0 {
				a.P95US = &us
				break
			}
		}
	}
	return a.RectificationTotals
}

func (p *RectificationRollup) report(end int64) RectificationActivity {
	nodes := make(map[string]*rectificationAccumulator)
	all := newRectificationAccumulator()
	for start := end - rectificationDay; start < end; start += 60 {
		m := p.minutes[start]
		if m == nil {
			continue
		}
		for name, part := range m.Nodes {
			a := nodes[name]
			if a == nil {
				a = newRectificationAccumulator()
				nodes[name] = a
			}
			a.Scanned += part.Scanned
			a.ExecutionErrors += part.ExecutionErrors
			a.LastLogAt = max(a.LastLogAt, part.LastLogAt)
			for _, us := range part.Durations {
				a.times[us]++
			}
			for _, hit := range part.Hits {
				if hit.Key == "" {
					a.addHit(hit)
					all.addHit(hit)
					continue
				}
				previous := a.requests[hit.Key]
				// Replayed and cumulative policy events must not count twice.
				if previous.At > hit.At || previous.At == hit.At && previous.Outcome == "succeeded" {
					previous, hit = hit, previous
				}
				hit.Accepted |= previous.Accepted &^ hit.Applied
				hit.Rejected |= previous.Rejected &^ hit.Applied
				hit.Skipped |= previous.Skipped
				hit.ExecutionFailed |= previous.ExecutionFailed
				hit.Applied |= previous.Applied
				hit.Observed |= previous.Observed
				a.requests[hit.Key] = hit
			}
		}
	}
	report := RectificationActivity{Ready: true, AsOf: end, Nodes: make([]RectificationNode, 0, len(nodes))}
	for name, a := range nodes {
		for _, hit := range a.requests {
			a.addHit(hit)
			all.addHit(hit)
		}
		for us, n := range a.times {
			all.times[us] += n
		}
		all.LastLogAt = max(all.LastLogAt, a.LastLogAt)
		all.Scanned += a.Scanned
		all.ExecutionErrors += a.ExecutionErrors
		report.Nodes = append(report.Nodes, RectificationNode{Node: name, RectificationTotals: a.totals()})
	}
	slices.SortFunc(report.Nodes, func(a, b RectificationNode) int { return strings.Compare(a.Node, b.Node) })
	report.RectificationTotals = all.totals()
	return report
}
