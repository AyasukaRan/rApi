package deepseek

import (
	"strings"

	"github.com/MoeForge/moego/ojson"
	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
)

func disabledEffortAlias(value string) bool {
	return strings.EqualFold(value, "off") || strings.EqualFold(value, "disabled")
}

// A budget or conflicting effort makes an apparent toggle ambiguous. Leave
// those combinations to the provider, as well as unknown effort strings.
func thinkingAliases(toggle, effort string, stats *rectificationPass) (string, string) {
	mode, level := toggle, effort
	switch strings.ToLower(toggle) {
	case "off", "none":
		mode = "disabled"
	case "on":
		mode = "enabled"
	}
	if disabledEffortAlias(effort) {
		level = "none"
	}
	if mode == toggle && level == effort {
		return toggle, effort
	}
	if mode != "" && level != "" && !(mode == "disabled" && level == "none") {
		return toggle, effort
	}
	if !stats.match(model.RectifyThinkingAlias) {
		return toggle, effort
	}
	return mode, level
}

func rectifyThinkingFields(info *relaycommon.RelayInfo, stats *rectificationPass, thinking common.RawMessage, effort string) (common.RawMessage, string) {
	mode := ""
	if len(thinking) > 0 {
		raw := string(thinking)
		if !rectificationObject(raw, "type") {
			return thinking, effort
		}
		t := ojson.Get(raw, "type")
		if t.Type != ojson.String || t.Str == "" {
			return thinking, effort
		}
		mode = t.Str
	}
	normalized, level := thinkingAliases(mode, effort, stats)
	if normalized == mode && level == effort {
		return thinking, effort
	}
	if normalized == "disabled" || level == "none" {
		info.SetReasoningEffort("none")
	}
	switch normalized {
	case "disabled":
		thinking = common.RawMessage(`{"type":"disabled"}`)
	case "enabled":
		thinking = common.RawMessage(`{"type":"enabled"}`)
	}
	return thinking, level
}
