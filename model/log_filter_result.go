package model

import (
	"slices"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
)

func (f LogFilter) Validate() error {
	totalBytes := 0
	for _, values := range [][]string{
		logFilterValues(f.ModelName, f.ModelNames),
		logFilterValues(f.Username, f.Usernames),
		logFilterValues(f.TokenName, f.TokenNames),
		logFilterValues(f.Group, f.Groups),
		logFilterValues(f.IP, f.IPs),
		logFilterValues(f.ReasoningEffort, f.ReasoningEfforts),
		logFilterValues(f.ClientTool, f.ClientTools),
		logFilterValues(f.RequestPath, f.RequestPaths),
		logFilterValues(f.ResponseTransport, f.ResponseTransports),
	} {
		if len(values) > 50 {
			return common.NewMessage("Invalid parameters")
		}
		for _, value := range values {
			if len(value) > 1024 || strings.ContainsRune(value, '\x00') {
				return common.NewMessage("Invalid parameters")
			}
			totalBytes += len(value)
		}
	}
	if totalBytes > 32768 {
		return common.NewMessage("Invalid parameters")
	}
	channels := logFilterChannels(f.Channel, f.Channels)
	if len(channels) > 50 {
		return common.NewMessage("Invalid parameters")
	}
	for _, channel := range channels {
		if channel <= 0 {
			return common.NewMessage("Invalid parameters")
		}
	}
	for _, value := range logFilterValues(f.ResponseTransport, f.ResponseTransports) {
		if !slices.Contains([]string{"sse", "ws", "http", "sync", "async", "unknown", "non_streamed"}, value) {
			return common.NewMessage("Invalid parameters")
		}
	}
	if f.Category != "" && f.Category != "model" {
		return common.NewMessage("Invalid parameters")
	}
	if f.Result != "" && f.Result != "success" && f.Result != "failure" && f.Result != "limited" {
		return common.NewMessage("Invalid parameters")
	}
	if f.Source == LogSourceTest && (f.Category == "model" || f.Result != "") {
		return common.NewMessage("Invalid parameters")
	}
	return nil
}

func logResultFilterSQL() string {
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		return "new_api_log_result_v1(logs.other, logs.type)"
	}
	return logResultCaseSQL("logs.type")
}

// Cancellation is a separate management-list outcome. Keep the existing
// result predicate unchanged for trace retention, ACK and cleanup decisions.
func logCanceledFilterSQL() string {
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		return "COALESCE(new_api_log_canceled_v1(logs.other), 0)"
	}
	return logCanceledCaseSQL()
}

func logCanceledCaseSQL() string {
	status := logTransportFact("number", "status_code")
	statusText := logTransportFact("string", "status_code")
	response := logTransportFact("string", "stream_status", "response_status")
	return "CASE WHEN " + status + " = 499 OR " + statusText + " = '499' THEN 1" +
		" WHEN " + status + " = 408 OR " + statusText + " = '408' OR " + status + " >= 500 OR " + statusText + " BETWEEN '500' AND '599' OR " + response + " IN ('failed', 'completed') THEN 0" +
		" WHEN " + response + " = 'cancelled' THEN 1 ELSE 0 END"
}

// Match isFailedStreamResponse: a completed response can contain recoverable
// diagnostics. Error counters or a generic stream status alone do not fail it.
func logResultCaseSQL(logType string) string {
	fact := logTransportFact
	status := fact("string", "stream_status", "status")
	response := fact("string", "stream_status", "response_status")
	return "CASE WHEN " + logType + " = 5 THEN 'failure'" +
		" WHEN " + response + " = 'completed' THEN 'success'" +
		" WHEN " + response + " IN ('failed', 'incomplete', 'cancelled') THEN 'failure'" +
		" WHEN " + status + " = 'ok' THEN 'success'" +
		" WHEN " + fact("string", "stream_status", "end_error") + " <> ''" +
		" OR " + fact("string", "stream_status", "end_reason") + " IN ('timeout', 'client_gone', 'scanner_error', 'panic', 'ping_fail') THEN 'failure'" +
		" ELSE 'success' END"
}

// Only an explicit terminal or an exact, positive match in older Responses
// logs is a cap. Failed/canceled reads and moderation must remain separate.
func logOutputLimitSQL() string {
	response := logTransportFact("string", "stream_status", "response_status")
	reason := logTransportFact("string", "stream_status", "incomplete_reason")
	status := logTransportFact("string", "stream_status", "status")
	end := logTransportFact("string", "stream_status", "end_reason")
	limit := logTransportFact("number", "model_parameters", "max_output_tokens")
	predicate := "CASE WHEN logs.type=2 AND " + response + "='incomplete' AND " + status + " <> 'error' AND " +
		end + " IN ('','done','eof','handler_stop') AND (" + reason + "='max_output_tokens' OR (" + reason +
		"='' AND logs.completion_tokens > 0 AND " + limit + "=logs.completion_tokens)) THEN 1 ELSE 0 END"
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		// The v1 result function safely handles malformed JSON. Guard the
		// cast even if PostgreSQL reorders the predicates of the outer query.
		return "CASE WHEN logs.type=2 AND " + logResultFilterSQL() + "='failure' THEN (SELECT " + predicate +
			" FROM (SELECT logs.other::jsonb AS facts OFFSET 0) AS metadata) ELSE 0 END"
	}
	return predicate
}

func outputLimitReached(reason, status, end string, maxOutput, output int64) bool {
	if status == "error" || !slices.Contains([]string{"", "done", "eof", "handler_stop"}, end) {
		return false
	}
	return reason == "max_output_tokens" || reason == "" && output > 0 && maxOutput == output
}

func appendLogErrorSummary(log *Log) {
	if log.Type != LogTypeConsume && log.Type != LogTypeError {
		return
	}
	limited := false
	if log.Type == LogTypeConsume {
		// Successful rows can contain large captured bodies. Inspect only
		// the outcome before allocating a map of the entire metadata payload.
		var outcome struct {
			Status struct {
				Status           string `json:"status"`
				ResponseStatus   string `json:"response_status"`
				IncompleteReason string `json:"incomplete_reason"`
				EndError         string `json:"end_error"`
				EndReason        string `json:"end_reason"`
			} `json:"stream_status"`
		}
		if common.UnmarshalJsonStr(log.Other, &outcome) != nil || outcome.Status.ResponseStatus == "completed" {
			return
		}
		status := outcome.Status
		if status.ResponseStatus == "incomplete" {
			var params struct {
				Parameters struct {
					MaxOutput int64 `json:"max_output_tokens"`
				} `json:"model_parameters"`
			}
			_ = common.UnmarshalJsonStr(log.Other, &params)
			limited = outputLimitReached(status.IncompleteReason, status.Status, status.EndReason, params.Parameters.MaxOutput, int64(log.CompletionTokens))
		}
		if !slices.Contains([]string{"failed", "incomplete", "cancelled"}, status.ResponseStatus) {
			if status.Status == "ok" || status.EndError == "" && !slices.Contains([]string{"timeout", "client_gone", "scanner_error", "panic", "ping_fail"}, status.EndReason) {
				return
			}
		}
	}
	var metadata map[string]common.RawMessage
	summaryMetadata := log.Other
	if log.Other != "" && common.UnmarshalJsonStr(log.Other, &metadata) != nil {
		// Type-5 errors still need the current rule result. Discard only the
		// malformed response projection, including any partially decoded keys;
		// the stored record and its original error content remain untouched.
		metadata = nil
		summaryMetadata = ""
	}
	if metadata == nil {
		metadata = make(map[string]common.RawMessage)
	}
	if limited {
		delete(metadata, "error_summary")
		metadata["output_limited"] = common.RawMessage("true")
	} else {
		encoded, err := common.Marshal(operation_setting.ClassifyRequestError(log.Content, summaryMetadata))
		if err != nil {
			return
		}
		metadata["error_summary"] = encoded
	}
	if encoded, err := common.Marshal(metadata); err == nil {
		log.Other = string(encoded)
	}
}

func logFilterValues(scalar string, values []string) []string {
	result := make([]string, 0, len(values)+1)
	seen := make(map[string]bool, len(values)+1)
	for _, value := range append([]string{scalar}, values...) {
		value = strings.TrimSpace(value)
		if value != "" && !seen[value] {
			result = append(result, value)
			seen[value] = true
		}
	}
	return result
}

func logFilterChannels(scalar int, values []int) []int {
	result := make([]int, 0, len(values)+1)
	seen := make(map[int]bool, len(values)+1)
	if scalar != 0 {
		result = append(result, scalar)
		seen[scalar] = true
	}
	for _, value := range values {
		if !seen[value] {
			result = append(result, value)
			seen[value] = true
		}
	}
	return result
}
