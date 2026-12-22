package model

import (
	"fmt"
	"strings"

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
	RectifyMissingCallID
	RectifyThinkingAlias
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
	RectifyMissingCallID:  "deepseek_missing_call_id",
	RectifyThinkingAlias:  "deepseek_thinking_alias",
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
