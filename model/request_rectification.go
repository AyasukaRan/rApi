package model

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
)

// Bound the policy to built-in operations. No arbitrary JSON paths, code or
// regular expressions from an option are evaluated on the relay path.
type RectificationRule uint8

const (
	RectifySummary RectificationRule = iota
	RectifyStringContent
	RectifyEmptyText
	RectifyEmptySeparator
	RectifyOutputOrder
	RectifyAssistantOrder
	RectifyChatOrder
	RectifyRepeatedCallID
	RectifyJSONPrompt
	RectifyOutputBudget
	RectifyInlineImage
	RectificationRuleCount
)

var rectificationNames = [RectificationRuleCount]string{
	RectifySummary:        "deepseek_plain_reasoning_summary",
	RectifyStringContent:  "deepseek_string_content",
	RectifyEmptyText:      "deepseek_empty_assistant_text",
	RectifyEmptySeparator: "deepseek_empty_tool_separator",
	RectifyOutputOrder:    "deepseek_tool_output_order",
	RectifyAssistantOrder: "deepseek_assistant_tool_order",
	RectifyChatOrder:      "deepseek_chat_tool_order",
	RectifyRepeatedCallID: "deepseek_repeated_call_id",
	RectifyJSONPrompt:     "deepseek_json_prompt",
	RectifyOutputBudget:   "deepseek_reduce_output_limit",
	RectifyInlineImage:    "deepseek_inline_image",
}

func (r RectificationRule) Name() string { return rectificationNames[r] }

type RectificationMode uint8

const (
	RectificationOff RectificationMode = iota
	RectificationObserve
	RectificationApply
)

type RectificationPolicy [RectificationRuleCount]RectificationMode

const rectificationPrefix = "rectification."

func defaultRectificationOptions(options map[string]string) {
	options[rectificationPrefix+"enabled"] = "true"
	for _, name := range rectificationNames {
		options[rectificationPrefix+name] = "apply"
	}
	// Rewriting identifiers can affect clients that persist references.
	options[rectificationPrefix+RectifyRepeatedCallID.Name()] = "observe"
}

func buildRectificationPolicy(raw map[string]string) (RectificationPolicy, error) {
	var policy RectificationPolicy
	enabled := raw[rectificationPrefix+"enabled"]
	if enabled != "true" && enabled != "false" {
		return policy, common.NewMessage("Invalid parameters")
	}
	for key := range raw {
		if strings.HasPrefix(key, rectificationPrefix) {
			if _, exists := requestPolicyDefaults[key]; !exists {
				return policy, common.NewMessage("Invalid parameters")
			}
		}
	}
	for i, name := range rectificationNames {
		switch raw[rectificationPrefix+name] {
		case "apply":
			policy[i] = RectificationApply
		case "observe":
			policy[i] = RectificationObserve
		case "off":
			policy[i] = RectificationOff
		default:
			return policy, common.NewMessage("Invalid parameters")
		}
	}
	if enabled == "false" {
		return RectificationPolicy{}, nil
	}
	return policy, nil
}

var initialRectificationPolicy = func() RectificationPolicy {
	policy, err := buildRectificationPolicy(requestPolicyDefaults)
	if err != nil {
		panic(fmt.Errorf("invalid built-in rectification policy: %w", err))
	}
	return policy
}()

// Capture a single published version per request, including retries. The
// value is small and contains no mutable maps or database handles.
func CurrentRectificationPolicy() RectificationPolicy {
	if snapshot := requestPolicySnapshot.Load(); snapshot != nil {
		return snapshot.Rectification
	}
	return initialRectificationPolicy
}

type RectificationCounts struct {
	Applied  int   `json:"applied"`
	Observed int   `json:"observed"`
	LastAt   int64 `json:"last_at"`
}

type RectificationActivity struct {
	Scanned int                            `json:"scanned"`
	Matched int                            `json:"matched"`
	P95US   *int64                         `json:"p95_us"`
	Rules   map[string]RectificationCounts `json:"rules"`
}

// Read the bounded tail on demand. No per-request DB writes or dependency
// on the trace archive. Only allow-listed rule names and totals leave here.
func RecentRectificationActivity(ctx context.Context) (*RectificationActivity, error) {
	ctx, cancel := context.WithTimeout(ctx, 4*time.Second)
	defer cancel()
	order := "created_at desc, id desc"
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		order = clickHouseLogOrder("")
	}
	rows, err := LOG_DB.WithContext(ctx).Model(&Log{}).Select("created_at", "other").
		Where("created_at >= ? AND type IN ?", common.GetTimestamp()-86400, []int{LogTypeConsume, LogTypeError}).
		Order(order).Limit(1000).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	report := &RectificationActivity{Rules: make(map[string]RectificationCounts)}
	var times []int64
	for rows.Next() {
		var timestamp int64
		var other sql.NullString
		if err := rows.Scan(&timestamp, &other); err != nil {
			return nil, err
		}
		report.Scanned++
		policy := ojson.Get(other.String, "admin_info.request_policy")
		if !policy.IsArray() {
			continue
		}
		var seen [RectificationRuleCount]bool
		matched := false
		for event := range policy.Values() {
			if duration := event.Get("rectification.duration_us"); duration.Type == ojson.Number && duration.Int() >= 0 {
				times = append(times, duration.Int())
			}
			if event.Get("decision.source").Str != "deepseek_rectifier_v1" {
				continue
			}
			name := event.Get("rule").Str
			i := slices.Index(rectificationNames[:], name)
			if i < 0 || seen[i] {
				continue
			}
			counts := report.Rules[name]
			switch event.Get("decision.action").Str {
			case "rectify":
				counts.Applied++
			case "observe":
				counts.Observed++
			default:
				continue
			}
			seen[i], matched = true, true
			counts.LastAt = max(counts.LastAt, timestamp)
			report.Rules[name] = counts
		}
		if matched {
			report.Matched++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if len(times) > 0 {
		slices.Sort(times)
		p95 := times[(len(times)*95-1)/100]
		report.P95US = &p95
	}
	return report, nil
}
