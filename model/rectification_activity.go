package model

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"

	"github.com/MoeForge/moego/ojson"
)

// Applied includes client cancellations. Only terminal successes and failures
// are eligible for the rate. Observation never changes that denominator.
type RectificationCounts struct {
	Applied     int      `json:"applied"`
	Observed    int      `json:"observed"`
	Succeeded   int      `json:"succeeded"`
	Failed      int      `json:"failed"`
	Canceled    int      `json:"canceled"`
	SuccessRate *float64 `json:"success_rate"`
	LastAt      int64    `json:"last_at"`
}

type RectificationTotals struct {
	Scanned   int                            `json:"scanned"`
	Matched   int                            `json:"matched"`
	LastLogAt int64                          `json:"last_log_at"`
	P95US     *int64                         `json:"p95_us"`
	Rules     map[string]RectificationCounts `json:"rules"`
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
	Key      string   `json:"k,omitempty"`
	At       int64    `json:"t"`
	Applied  ruleMask `json:"a,omitempty"`
	Observed ruleMask `json:"o,omitempty"`
	Outcome  string   `json:"r"`
}

type rectificationMinuteNode struct {
	Scanned   int
	LastLogAt int64
	Durations []int64
	Hits      []rectificationHit
}

func rectificationOutcome(kind int, other string, decision string) string {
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

func (m *rectificationMinute) addLog(at int64, kind int, requestID, other string) {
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
	hit := rectificationHit{At: at}
	for event := range policy.Values() {
		decision := event.Get("decision")
		action = decision.Get("action").Str
		if d := event.Get("rectification.duration_us"); d.Type == ojson.Number {
			if us := d.Int(); us >= 0 {
				part.Durations = append(part.Durations, us)
			}
		}
		if decision.Get("source").Str != "deepseek_rectifier_v1" {
			continue
		}
		i := slices.Index(rectificationNames[:], event.Get("rule").Str)
		if i < 0 {
			continue
		}
		switch action {
		case "rectify":
			hit.Applied |= 1 << i
		case "observe":
			hit.Observed |= 1 << i
		}
	}
	if kind == LogTypeError && (action == "retry" || action != "stop" && strings.HasPrefix(ojson.Get(other, "retry_decision.action").Str, "retry")) {
		part.Durations = part.Durations[:before]
		return
	}
	if hit.Applied|hit.Observed == 0 {
		return
	}
	hit.Outcome = rectificationOutcome(kind, other, action)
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
		if (hit.Applied|hit.Observed)&bit == 0 {
			continue
		}
		counts := a.Rules[name]
		counts.LastAt = max(counts.LastAt, hit.At)
		if hit.Applied&bit != 0 {
			counts.Applied++
			switch hit.Outcome {
			case "succeeded":
				counts.Succeeded++
			case "failed":
				counts.Failed++
			case "canceled":
				counts.Canceled++
			}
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
		if eligible := counts.Succeeded + counts.Failed; eligible > 0 {
			rate := 100 * float64(counts.Succeeded) / float64(eligible)
			counts.SuccessRate = &rate
			a.Rules[name] = counts
		}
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
		report.Nodes = append(report.Nodes, RectificationNode{Node: name, RectificationTotals: a.totals()})
	}
	slices.SortFunc(report.Nodes, func(a, b RectificationNode) int { return strings.Compare(a.Node, b.Node) })
	report.RectificationTotals = all.totals()
	return report
}
