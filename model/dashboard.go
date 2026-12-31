package model

import (
	"errors"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

const DashboardMaxBytes = 256 * 1024
const dashboardMaxRevision int64 = 9_007_199_254_740_990

var ErrDashboardConflict = errors.New("dashboard revision conflict")
var ErrDashboardInvalid = errors.New("invalid dashboard configuration")

// DashboardConfigText supports the same bounded document on all primary databases.
// MySQL TEXT alone cannot hold a 256 KiB dashboard.
type DashboardConfigText string

func (DashboardConfigText) GormDataType() string { return "string" }
func (DashboardConfigText) GormDBDataType(db *gorm.DB, _ *schema.Field) string {
	if db.Dialector.Name() == "mysql" {
		return "LONGTEXT"
	}
	return "TEXT"
}

// Dashboard stores the shared administrator dashboard, independently of user settings.
type Dashboard struct {
	ID        string              `gorm:"primaryKey;size:32"`
	Revision  int64               `gorm:"not null"`
	Config    DashboardConfigText `gorm:"not null"`
	UpdatedAt int64               `gorm:"not null"`
	UpdatedBy int                 `gorm:"not null"`
}

type DashboardState struct {
	Revision  int64              `json:"revision"`
	Dashboard *DashboardDocument `json:"dashboard"`
}

type DashboardDocument struct {
	SchemaVersion int                 `json:"schemaVersion"`
	Title         string              `json:"title"`
	Panels        []DashboardPanel    `json:"panels"`
	Time          DashboardTime       `json:"time"`
	Refresh       string              `json:"refresh"`
	Templating    DashboardTemplating `json:"templating"`
}

type DashboardTime struct {
	From string `json:"from"`
	To   string `json:"to"`
}

type DashboardDataSource struct {
	Type string `json:"type"`
	UID  string `json:"uid"`
}

type DashboardGridPosition struct {
	X int `json:"x"`
	Y int `json:"y"`
	W int `json:"w"`
	H int `json:"h"`
}

type DashboardPanel struct {
	ID            int                   `json:"id"`
	Type          string                `json:"type"`
	Title         string                `json:"title"`
	Subtitle      string                `json:"subtitle,omitempty"`
	Description   string                `json:"description,omitempty"`
	PluginVersion string                `json:"pluginVersion,omitempty"`
	Transparent   bool                  `json:"transparent,omitempty"`
	GridPos       DashboardGridPosition `json:"gridPos"`
	Datasource    DashboardDataSource   `json:"datasource"`
	Targets       []DashboardTarget     `json:"targets"`
	Options       map[string]any        `json:"options"`
	FieldConfig   map[string]any        `json:"fieldConfig"`
}

type DashboardTarget struct {
	RefID      string               `json:"refId"`
	Metric     string               `json:"metric"`
	Filters    DashboardFilters     `json:"filters"`
	GroupBy    string               `json:"groupBy,omitempty"`
	Datasource *DashboardDataSource `json:"datasource,omitempty"`
	Hide       bool                 `json:"hide,omitempty"`
	Instant    bool                 `json:"instant,omitempty"`
	TopN       int                  `json:"topN,omitempty"`
}

type DashboardFilters struct {
	Users    []string `json:"users,omitempty"`
	Models   []string `json:"models,omitempty"`
	Groups   []string `json:"groups,omitempty"`
	Channels []int    `json:"channels,omitempty"`
	Nodes    []string `json:"nodes,omitempty"`
}

type DashboardTemplating struct {
	List []DashboardVariable `json:"list"`
}

type DashboardVariable struct {
	Name       string                   `json:"name"`
	Label      string                   `json:"label,omitempty"`
	Type       string                   `json:"type"`
	Query      string                   `json:"query"`
	Multi      bool                     `json:"multi,omitempty"`
	IncludeAll bool                     `json:"includeAll,omitempty"`
	Hide       int                      `json:"hide,omitempty"`
	Refresh    int                      `json:"refresh,omitempty"`
	Current    DashboardVariableValue   `json:"current"`
	Options    []DashboardVariableValue `json:"options"`
}

type DashboardVariableValue struct {
	Text     any  `json:"text"`
	Value    any  `json:"value"`
	Selected bool `json:"selected,omitempty"`
}

var dashboardIdentifier = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]{0,63}$`)
var dashboardRelativeTime = regexp.MustCompile(`^now(?:-[0-9]{1,5}[smhdwMy])?(?:/[smhdwMy])?$`)

var dashboardMetrics = []string{
	"requests", "errors", "tokens", "input_tokens", "output_tokens", "quota",
	"cache_read_tokens", "cache_creation_tokens", "avg_latency_ms", "p95_latency_ms",
	"avg_ttft_ms", "avg_tps", "success_rate", "peak_concurrency", "active_requests",
	"rpm", "tpm", "qps",
	"input_tokens_mean", "input_tokens_p95", "input_tokens_p99",
	"output_tokens_mean", "output_tokens_p95", "output_tokens_p99",
	"cache_read_tokens_mean", "cache_read_tokens_p95", "cache_read_tokens_p99",
	"cache_write_tokens_mean", "cache_write_tokens_p95", "cache_write_tokens_p99",
	"channel_key_tokens", "channel_key_official_cost", "channel_account_balance_decrease",
	"monitor_active_requests", "monitor_requests_rate", "monitor_success_rate",
	"monitor_latency_mean_ms", "monitor_latency_p95_ms", "monitor_ttft_mean_ms", "monitor_ttft_p95_ms",
	"monitor_output_tps", "monitor_input_tps", "monitor_input_tokens", "monitor_output_tokens",
	"monitor_net_input_tps", "monitor_net_output_tps",
	"ledger_billed_cny", "monitor_billed_cny", "monitor_billing_cny_per_minute", "monitor_upstream_attempts_rate",
	"monitor_collector_up", "monitor_process_resident_memory_bytes", "monitor_process_heap_bytes", "monitor_process_cpu_cores",
	"monitor_container_cpu_cores", "monitor_container_memory_working_set_bytes",
	"monitor_ledger_queue_p95_ms", "monitor_ledger_transaction_p95_ms", "monitor_ledger_account_lock_p95_ms", "monitor_cpu_steal_percent",
	"monitor_cache_read_tps", "monitor_cache_write_tps", "monitor_cache_hit_percent", "monitor_tasks_rate",
	"monitor_cache_hit_p95_percent", "monitor_cache_hit_p99_percent",
	"monitor_network_receive_bytes_per_second", "monitor_network_transmit_bytes_per_second",
	"monitor_network_receive_bytes", "monitor_network_transmit_bytes",
	"consumed_requests", "consumed_tokens", "consumed_billed_cny", "consumed_revenue_cny",
	"consumed_upstream_cost_cny", "consumed_gross_profit_cny", "consumed_covered_revenue_cny",
	"consumed_cost_actual_requests", "consumed_cost_estimated_requests", "consumed_cost_unrecorded_requests",
	"consumed_cost_coverage_percent", "consumed_gross_margin_percent", "consumed_mean_billed_cny",
	"consumed_mean_tokens", "consumed_cache_read_tokens", "consumed_cache_write_tokens",
}

func validDashboardTargetGrouping(target DashboardTarget) bool {
	if strings.HasPrefix(target.Metric, "monitor_ledger_") || target.Metric == "monitor_cpu_steal_percent" {
		return target.TopN == 0 && (target.GroupBy == "" || target.GroupBy == "node")
	}
	if target.Metric == "monitor_container_cpu_cores" || target.Metric == "monitor_container_memory_working_set_bytes" {
		return target.TopN == 0 && slices.Contains([]string{"", "node", "container"}, target.GroupBy)
	}
	if IsDashboardConsumedMetric(target.Metric) && !slices.Contains([]string{"", "user", "model", "source"}, target.GroupBy) {
		return false
	}
	if !slices.Contains([]string{"", "user", "model", "group", "channel", "node"}, target.GroupBy) && !(target.GroupBy == "source" && IsDashboardConsumedMetric(target.Metric)) {
		return false
	}
	return target.TopN == 0 || (IsDashboardConsumedMetric(target.Metric) && target.GroupBy == "user" && slices.Contains([]int{5, 10, 20, 50}, target.TopN))
}

// Shared layouts with concrete node settings have the same Root boundary as
// node metric queries. An empty All selector contains no node information.
func DashboardRequiresRoot(document *DashboardDocument) bool {
	if document == nil {
		return false
	}
	for _, panel := range document.Panels {
		for _, target := range panel.Targets {
			if target.GroupBy == "node" || target.GroupBy == "container" || len(target.Filters.Nodes) > 0 {
				return true
			}
		}
	}
	for _, variable := range document.Templating.List {
		if variable.Name != "nodes" && variable.Query != "nodes" {
			continue
		}
		if variable.Type != "query" && !dashboardNodeSelectionIsEmpty(variable.Query) {
			return true
		}
		if !dashboardNodeSelectionIsEmpty(variable.Current.Value) {
			return true
		}
		for _, option := range variable.Options {
			if !dashboardNodeSelectionIsEmpty(option.Value) {
				return true
			}
		}
	}
	return false
}

func dashboardNodeSelectionIsEmpty(value any) bool {
	switch typed := value.(type) {
	case nil:
		return true
	case string:
		return typed == "" || typed == "$__all"
	case []any:
		for _, entry := range typed {
			if !dashboardNodeSelectionIsEmpty(entry) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// ValidateDashboard permits declarative native panel configuration only. The
// host data adapter resolves metrics; saved JSON cannot select another backend.
func ValidateDashboard(document *DashboardDocument) error {
	if document == nil || document.SchemaVersion != 1 || strings.TrimSpace(document.Title) == "" || utf8.RuneCountInString(document.Title) > 160 || document.Panels == nil || len(document.Panels) > 48 {
		return ErrDashboardInvalid
	}
	for _, value := range []string{document.Time.From, document.Time.To} {
		if !dashboardRelativeTime.MatchString(value) {
			if _, err := time.Parse(time.RFC3339Nano, value); err != nil {
				return ErrDashboardInvalid
			}
		}
	}
	if !slices.Contains([]string{"", "5s", "10s", "30s", "1m", "5m", "15m", "30m", "1h"}, document.Refresh) {
		return ErrDashboardInvalid
	}
	panelIDs := make(map[int]bool, len(document.Panels))
	for _, panel := range document.Panels {
		if panel.ID < 1 || panel.ID > 1_000_000 || panelIDs[panel.ID] || !slices.Contains([]string{"timeseries", "stat", "table", "sankey"}, panel.Type) || utf8.RuneCountInString(panel.Title) > 160 || utf8.RuneCountInString(panel.Subtitle) > 160 || utf8.RuneCountInString(panel.Description) > 4096 || len(panel.PluginVersion) > 64 {
			return ErrDashboardInvalid
		}
		panelIDs[panel.ID] = true
		grid := panel.GridPos
		if grid.X < 0 || grid.Y < 0 || grid.Y > 100_000 || grid.W < 1 || grid.W > 24 || grid.X > 24-grid.W || grid.H < 1 || grid.H > 100 {
			return ErrDashboardInvalid
		}
		if panel.Datasource.Type != "new-api" || panel.Datasource.UID != "new-api" || len(panel.Targets) == 0 || len(panel.Targets) > 16 {
			return ErrDashboardInvalid
		}
		refIDs := make(map[string]bool, len(panel.Targets))
		for _, target := range panel.Targets {
			if !dashboardIdentifier.MatchString(target.RefID) || refIDs[target.RefID] || !slices.Contains(dashboardMetrics, target.Metric) || !validDashboardTargetGrouping(target) {
				return ErrDashboardInvalid
			}
			refIDs[target.RefID] = true
			if target.Datasource != nil && (target.Datasource.Type != "new-api" || target.Datasource.UID != "new-api") {
				return ErrDashboardInvalid
			}
			for _, values := range [][]string{target.Filters.Users, target.Filters.Models, target.Filters.Groups, target.Filters.Nodes} {
				if !validDashboardFilterValues(values) {
					return ErrDashboardInvalid
				}
			}
			if len(target.Filters.Channels) > 100 {
				return ErrDashboardInvalid
			}
			for _, id := range target.Filters.Channels {
				if id < 1 || id > math.MaxInt32 {
					return ErrDashboardInvalid
				}
			}
		}
		for _, config := range []map[string]any{panel.Options, panel.FieldConfig} {
			budget := 4096
			if !validDashboardPanelJSON(config, 0, &budget) {
				return ErrDashboardInvalid
			}
		}
		if panel.Type == "sankey" {
			if value, present := panel.Options["metric"]; present {
				metric, ok := value.(string)
				if !ok || !slices.Contains([]string{"quota", "tokens", "requests"}, metric) {
					return ErrDashboardInvalid
				}
			}
			if value, present := panel.Options["overflowMode"]; present {
				mode, ok := value.(string)
				if !ok || !slices.Contains([]string{"aggregate", "hide"}, mode) {
					return ErrDashboardInvalid
				}
			}
			if value, present := panel.Options["topNodeLimit"]; present {
				limit, ok := value.(float64)
				if !ok || math.IsNaN(limit) || math.IsInf(limit, 0) || limit < 1 || limit > 50 || math.Trunc(limit) != limit {
					return ErrDashboardInvalid
				}
			}
			if value, present := panel.Options["dimensions"]; present {
				dimensions, ok := value.([]any)
				if !ok || len(dimensions) > 7 {
					return ErrDashboardInvalid
				}
				seen := map[string]bool{}
				for _, value := range dimensions {
					dimension, ok := value.(string)
					if !ok || seen[dimension] || !slices.Contains([]string{"user", "node", "token", "group", "model", "channel", "channel_key"}, dimension) {
						return ErrDashboardInvalid
					}
					seen[dimension] = true
				}
			}
		}
	}
	if len(document.Templating.List) > 16 {
		return ErrDashboardInvalid
	}
	names := make(map[string]bool, len(document.Templating.List))
	for _, variable := range document.Templating.List {
		if !dashboardIdentifier.MatchString(variable.Name) || names[variable.Name] || len(variable.Label) > 160 || !slices.Contains([]string{"query", "custom", "constant", "interval"}, variable.Type) || variable.Hide < 0 || variable.Hide > 2 || variable.Refresh < 0 || variable.Refresh > 2 || len(variable.Query) > 2048 || len(variable.Options) > 100 {
			return ErrDashboardInvalid
		}
		names[variable.Name] = true
		if variable.Type == "query" && !slices.Contains([]string{"users", "models", "groups", "channels", "nodes", "interval"}, variable.Query) {
			return ErrDashboardInvalid
		}
		values := append([]DashboardVariableValue{variable.Current}, variable.Options...)
		for _, value := range values {
			for _, entry := range []any{value.Text, value.Value} {
				switch typed := entry.(type) {
				case nil:
				case string:
					if len(typed) > 256 {
						return ErrDashboardInvalid
					}
				case []any:
					if len(typed) > 100 {
						return ErrDashboardInvalid
					}
					for _, part := range typed {
						text, ok := part.(string)
						if !ok || len(text) > 256 {
							return ErrDashboardInvalid
						}
					}
				default:
					return ErrDashboardInvalid
				}
			}
		}
	}
	encoded, err := common.Marshal(document)
	if err != nil || len(encoded) > DashboardMaxBytes {
		return ErrDashboardInvalid
	}
	return nil
}

func validDashboardFilterValues(values []string) bool {
	if len(values) > 100 {
		return false
	}
	for _, value := range values {
		if strings.TrimSpace(value) == "" || len(value) > 256 {
			return false
		}
	}
	return true
}

func validDashboardPanelJSON(value any, depth int, budget *int) bool {
	*budget--
	if depth > 12 || *budget < 0 {
		return false
	}
	switch typed := value.(type) {
	case nil, bool:
		return true
	case float64:
		return !math.IsInf(typed, 0) && !math.IsNaN(typed)
	case string:
		lower := strings.ToLower(strings.TrimSpace(typed))
		return len(typed) <= 4096 && !strings.Contains(lower, "://") && !strings.HasPrefix(lower, "javascript:") && !strings.HasPrefix(lower, "data:")
	case []any:
		if len(typed) > 256 {
			return false
		}
		for _, child := range typed {
			if !validDashboardPanelJSON(child, depth+1, budget) {
				return false
			}
		}
		return true
	case map[string]any:
		if len(typed) > 128 {
			return false
		}
		for key, child := range typed {
			if key == "cellOptions" || (key == "value" && typed["id"] == "custom.cellOptions") {
				options, ok := child.(map[string]any)
				cellType, typedType := options["type"].(string)
				if !ok || !typedType || !slices.Contains([]string{"auto", "color-text", "color-background", "gauge", "sparkline", "json-view", "pill"}, cellType) {
					return false
				}
			}
			id, _ := child.(string)
			if key == "id" && slices.Contains([]string{"links", "actions", "custom.links", "custom.actions"}, id) {
				return false
			}
			if len(key) > 128 || slices.Contains([]string{"url", "href", "links", "datalinks", "actions", "icon", "script", "code", "sql", "rawsql", "expression", "plugin", "pluginid", "pluginurl", "datasource", "query", "targets", "transformations", "__proto__", "constructor", "prototype"}, strings.ToLower(key)) || !validDashboardPanelJSON(child, depth+1, budget) {
				return false
			}
		}
		return true
	default:
		return false
	}
}

func GetDashboard() (*DashboardState, error) {
	var row Dashboard
	err := DB.Where("id = ?", "main").First(&row).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		return &DashboardState{}, nil
	}
	if err != nil {
		return nil, err
	}
	var document DashboardDocument
	if row.Revision < 1 || row.Revision > dashboardMaxRevision || len(row.Config) > DashboardMaxBytes || common.UnmarshalJsonStr(string(row.Config), &document) != nil || ValidateDashboard(&document) != nil {
		return nil, errors.New("stored dashboard is invalid")
	}
	return &DashboardState{Revision: row.Revision, Dashboard: &document}, nil
}

// SaveDashboard is a single compare-and-swap write. No in-memory copy is changed,
// so stale editors and failed writes cannot replace a committed dashboard.
func SaveDashboard(revision int64, document *DashboardDocument, userID int) (*DashboardState, error) {
	if revision < 0 || revision >= dashboardMaxRevision {
		return nil, ErrDashboardInvalid
	}
	if err := ValidateDashboard(document); err != nil {
		return nil, err
	}
	// Enforce the same work limit as queries before persisting. Reads remain
	// structurally compatible so an older oversized layout can still be repaired.
	var targets []DashboardTarget
	for _, panel := range document.Panels {
		targets = append(targets, panel.Targets...)
	}
	if err := validateDashboardQueryCombinations(targets); err != nil {
		return nil, err
	}
	current, err := GetDashboard()
	if err != nil {
		return nil, err
	}
	if current.Revision != revision {
		return nil, ErrDashboardConflict
	}
	encoded, err := common.Marshal(document)
	if err != nil {
		return nil, err
	}
	if revision == 0 {
		row := Dashboard{ID: "main", Revision: 1, Config: DashboardConfigText(encoded), UpdatedAt: time.Now().Unix(), UpdatedBy: userID}
		if err := DB.Create(&row).Error; err != nil {
			var existing Dashboard
			if DB.Select("id").Where("id = ?", "main").First(&existing).Error == nil {
				return nil, ErrDashboardConflict
			}
			return nil, err
		}
	} else {
		result := DB.Model(&Dashboard{}).Where("id = ? AND revision = ?", "main", revision).Updates(map[string]any{
			"revision": revision + 1, "config": string(encoded), "updated_at": time.Now().Unix(), "updated_by": userID,
		})
		if result.Error != nil {
			return nil, result.Error
		}
		if result.RowsAffected == 0 {
			return nil, ErrDashboardConflict
		}
	}
	return &DashboardState{Revision: revision + 1, Dashboard: document}, nil
}
