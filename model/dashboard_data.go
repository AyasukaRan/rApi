package model

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"gorm.io/gorm"
)

var ErrDashboardQueryLimit = errors.New("dashboard query limit exceeded")

const DashboardMaxQueryCombinations = 32

var dashboardNodeIdentifier = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$`)

type DashboardQuery struct {
	From                int64             `json:"from"`
	To                  int64             `json:"to"`
	IntervalMS          int64             `json:"interval_ms"`
	Queries             []DashboardTarget `json:"queries"`
	CalendarDayTimezone string            `json:"calendar_day_timezone,omitempty"`
	Rolling             *bool             `json:"rolling,omitempty"`
	PointDeltas         bool              `json:"point_deltas,omitempty"`
}

type DashboardPoint struct {
	Ts                 int64    `json:"ts"`
	Value              *float64 `json:"value"`
	PartialValue       *float64 `json:"partial_value,omitempty"`
	UnconfirmedCount   int64    `json:"unconfirmed_count,omitempty"`
	EstimatedCount     int64    `json:"estimated_count,omitempty"`
	ConfirmedFreeCount int64    `json:"confirmed_free_count,omitempty"`
	ExternalUsage      *float64 `json:"external_usage,omitempty"`
	ExternalUpperBound bool     `json:"external_upper_bound,omitempty"`
}

type DashboardSeries struct {
	RefID  string            `json:"refId"`
	Metric string            `json:"metric"`
	Labels map[string]string `json:"labels"`
	Points []DashboardPoint  `json:"points"`
	// Recorded shares at balance checks, never today's target projected backwards.
	TargetHistory [][2]float64 `json:"target_history,omitempty"`
	// [inclusive start in ms, exclusive end in ms, confirmed site cost share in percent].
	ActualHistory [][3]float64 `json:"actual_history,omitempty"`
	// [window start in ms, confirmed CNY total]. Shared by all Keys in this channel.
	WindowCosts [][2]float64 `json:"window_costs,omitempty"`
}

type DashboardCoverage struct {
	RefID               string `json:"refId"`
	Metric              string `json:"metric"`
	ChannelID           int    `json:"channel_id,omitempty"`
	Channel             string `json:"channel,omitempty"`
	Source              string `json:"source"`
	Status              string `json:"status"`
	Reason              string `json:"reason,omitempty"`
	EffectiveIntervalMS int64  `json:"effective_interval_ms"`
	Unit                string `json:"unit"`
	ObservedFrom        int64  `json:"observed_from,omitempty"`
	ObservedUntil       int64  `json:"observed_until,omitempty"`
	SnapshotFrom        int64  `json:"snapshot_from,omitempty"`
	SnapshotTo          int64  `json:"snapshot_to,omitempty"`
	SnapshotComputedAt  int64  `json:"snapshot_computed_at,omitempty"`
}

type DashboardQueryResult struct {
	From     int64               `json:"from"`
	To       int64               `json:"to"`
	Series   []DashboardSeries   `json:"series"`
	Coverage []DashboardCoverage `json:"coverage"`
}

type DashboardVariableOption struct {
	Text  string `json:"text"`
	Value string `json:"value"`
}

// Calendar days follow the named zone, including 23/25-hour DST days. The
// millisecond-wide interval at exactly midnight avoids an empty query without
// carrying any of yesterday's samples into the new day.
func DashboardCalendarDayWindow(now time.Time, timezone string) (int64, int64, error) {
	if timezone == "" || timezone == "Local" || len(timezone) > 128 {
		return 0, 0, ErrDashboardInvalid
	}
	location, err := time.LoadLocation(timezone)
	if err != nil {
		return 0, 0, ErrDashboardInvalid
	}
	local := now.In(location)
	from := time.Date(local.Year(), local.Month(), local.Day(), 0, 0, 0, 0, location).UnixMilli()
	return from, max(from+1, now.UnixMilli()), nil
}

// ValidateDashboardQuery accepts only fixed metric identifiers and bound values.
// Raw SQL, arbitrary endpoints and client supplied expressions never enter a query.
func ValidateDashboardQuery(query *DashboardQuery) error {
	if query == nil || query.From <= 0 || query.To <= query.From || query.To > time.Now().Add(time.Minute).UnixMilli() || query.To-query.From > 31*24*3600*1000 || query.IntervalMS < 1000 || query.IntervalMS > 24*3600*1000 || len(query.Queries) == 0 || len(query.Queries) > 768 {
		return ErrDashboardInvalid
	}
	if query.CalendarDayTimezone != "" {
		from, _, err := DashboardCalendarDayWindow(time.UnixMilli(query.To), query.CalendarDayTimezone)
		if err != nil || query.From != from {
			return ErrDashboardInvalid
		}
	}
	refIDs := map[string]bool{}
	for i := range query.Queries {
		target := &query.Queries[i]
		if !dashboardIdentifier.MatchString(target.RefID) || refIDs[target.RefID] || !slices.Contains(dashboardMetrics, target.Metric) || !validDashboardTargetGrouping(*target) || (target.Datasource != nil && (target.Datasource.Type != "new-api" || target.Datasource.UID != "new-api")) {
			return ErrDashboardInvalid
		}
		refIDs[target.RefID] = true
		for _, values := range []*[]string{&target.Filters.Users, &target.Filters.Models, &target.Filters.Groups, &target.Filters.Nodes} {
			if !validDashboardFilterValues(*values) {
				return ErrDashboardInvalid
			}
			slices.Sort(*values)
			*values = slices.Compact(*values)
		}
		for _, node := range target.Filters.Nodes {
			if !dashboardNodeIdentifier.MatchString(node) {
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
		slices.Sort(target.Filters.Channels)
		target.Filters.Channels = slices.Compact(target.Filters.Channels)
	}
	return validateDashboardQueryCombinations(query.Queries)
}

// Layout saves and execution share this bound. Different metric names with the
// same filters/grouping reuse one aggregate and do not consume another slot.
func validateDashboardQueryCombinations(targets []DashboardTarget) error {
	combinations := map[string]bool{}
	for _, target := range targets {
		filters := target.Filters
		for _, values := range []*[]string{&filters.Users, &filters.Models, &filters.Groups, &filters.Nodes} {
			*values = slices.Clone(*values)
			slices.Sort(*values)
			*values = slices.Compact(*values)
		}
		filters.Channels = slices.Clone(filters.Channels)
		slices.Sort(filters.Channels)
		filters.Channels = slices.Compact(filters.Channels)
		encoded, err := common.Marshal(filters)
		if err != nil {
			return ErrDashboardInvalid
		}
		combinations[string(encoded)+"|"+target.GroupBy] = true
		if len(combinations) > DashboardMaxQueryCombinations {
			return ErrDashboardQueryLimit
		}
	}
	return nil
}

type dashboardAggregateRow struct {
	BucketTs      int64
	Dimension     string
	Duration      int64
	Records       int64
	Errors        int64
	InputTokens   float64
	OutputTokens  float64
	Tokens        float64
	Quota         float64
	CacheRead     float64
	CacheCreation float64
	TtftSum       float64
	TtftCount     int64
	GenerationMS  float64
}

type dashboardAggregate struct {
	dashboardAggregateRow
	LatencyCounts map[int64]int64
}

// QueryDashboardData reads existing aggregate columns only. In particular it
// never selects logs.other, request bodies, prompts or API credentials.
// It intentionally reports unsupported dimensions instead of substituting an
// unfiltered global value for a user/node-specific query.
func QueryDashboardData(ctx context.Context, query DashboardQuery) (*DashboardQueryResult, error) {
	return QueryDashboardDataWithBusiness(ctx, query, nil)
}

// QueryDashboardDataWithBusiness merges trusted numeric business buckets while
// keeping the independently collected performance measurements on their own basis.
func QueryDashboardDataWithBusiness(ctx context.Context, query DashboardQuery, business map[string]DashboardBusinessRows) (*DashboardQueryResult, error) {
	if err := ValidateDashboardQuery(&query); err != nil {
		return nil, err
	}
	result := &DashboardQueryResult{From: query.From, To: query.To, Series: []DashboardSeries{}, Coverage: []DashboardCoverage{}}
	baseStep := max((query.IntervalMS+999)/1000, (query.To-query.From+1_999_999)/2_000_000)
	rowsByQuery := map[string][]dashboardAggregateRow{}
	observationsByQuery := map[string]*dashboardObservationData{}
	rowCount, pointCount := 0, 0
	for _, target := range query.Queries {
		if target.Metric == "ledger_billed_cny" || target.Metric == "quota" {
			series, coverage := queryDashboardLedger(ctx, query, target)
			for _, item := range series {
				pointCount += len(item.Points)
			}
			if pointCount > 50000 || len(result.Series)+len(series) > 2048 {
				return nil, ErrDashboardQueryLimit
			}
			result.Series = append(result.Series, series...)
			result.Coverage = append(result.Coverage, coverage)
			continue
		}
		provided, hasBusiness := business[target.RefID]
		_, _, tokenMetric := DashboardRequestTokenMetric(target.Metric)
		// Final relay health observations intentionally exclude business rejections.
		// Request totals and success rate therefore retain their existing log basis.
		if !target.Hide && (tokenMetric || slices.Contains([]string{"avg_latency_ms", "p95_latency_ms", "avg_ttft_ms", "avg_tps", "active_requests", "peak_concurrency"}, target.Metric)) {
			filters, err := common.Marshal(target.Filters)
			if err != nil {
				return nil, err
			}
			key := target.GroupBy + "|" + string(filters)
			data, found := observationsByQuery[key]
			if !found {
				data, err = queryDashboardObservationData(ctx, query, target, baseStep)
				if err != nil {
					return nil, err
				}
				observationsByQuery[key] = data
			}
			if len(data.groups) > 0 || tokenMetric {
				series, coverage := dashboardObservationSeries(query, target, baseStep, data)
				for _, item := range series {
					pointCount += len(item.Points)
				}
				result.Series = append(result.Series, series...)
				result.Coverage = append(result.Coverage, coverage)
				if pointCount > 50000 || len(result.Series) > 2048 {
					return nil, ErrDashboardQueryLimit
				}
				continue
			}
		}
		coverage := DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "logs", Status: "partial", Reason: "completed_log_records_include_retry_attempts", EffectiveIntervalMS: baseStep * 1000, Unit: "short"}
		step := baseStep
		switch target.Metric {
		case "cache_read_tokens", "cache_creation_tokens":
			coverage.Source = "quota_data"
		case "avg_ttft_ms", "avg_tps":
			coverage.Source = "perf_metrics"
		case "active_requests", "peak_concurrency":
			coverage.Source, coverage.Status, coverage.Reason = "unavailable", "unavailable", "request_observation_dimensions_not_recorded"
		}
		if target.GroupBy == "node" || len(target.Filters.Nodes) > 0 {
			if slices.Contains([]string{"tokens", "quota", "cache_read_tokens", "cache_creation_tokens"}, target.Metric) {
				coverage.Source = "quota_data"
			} else {
				coverage.Source, coverage.Status, coverage.Reason = "unavailable", "unavailable", "node_dimension_not_recorded"
			}
		}
		if coverage.Source == "perf_metrics" && (len(target.Filters.Users) > 0 || len(target.Filters.Channels) > 0 || len(target.Filters.Nodes) > 0 || slices.Contains([]string{"user", "channel", "node"}, target.GroupBy)) {
			coverage.Source, coverage.Status, coverage.Reason = "unavailable", "unavailable", "performance_dimensions_not_recorded"
		}
		// Legacy performance rows have no authoritative node identity. In a
		// federated deployment they cannot represent all nodes; precise collected
		// observations above remain usable when their coverage is complete.
		if business != nil && coverage.Source == "perf_metrics" {
			coverage.Source, coverage.Status, coverage.Reason = "unavailable", "unavailable", "performance_dimensions_not_recorded"
		}
		if target.Hide {
			coverage.Source, coverage.Status, coverage.Reason = "unavailable", "unavailable", "hidden_query"
		}
		if hasBusiness {
			coverage.Source = provided.Source
			coverage.Status, coverage.Reason = "partial", "completed_log_records_include_retry_attempts"
			if provided.Unavailable {
				coverage.Status = "unavailable"
			}
		}
		if coverage.Source == "quota_data" || coverage.Source == "perf_metrics" {
			step = max(int64(3600), ((step+3599)/3600)*3600)
			coverage.EffectiveIntervalMS = step * 1000
			coverage.Reason = "hourly_complete_buckets_only"
		}
		if hasBusiness {
			step = max(int64(1), provided.IntervalMS/1000)
			coverage.EffectiveIntervalMS = provided.IntervalMS
			if provided.Reason != "" {
				coverage.Reason = provided.Reason
			}
		}
		switch target.Metric {
		case "quota":
			coverage.Unit = "currency:financial:¥"
		case "avg_latency_ms", "avg_ttft_ms", "p95_latency_ms":
			coverage.Unit = "ms"
		case "success_rate":
			coverage.Unit = "percent"
		case "qps":
			coverage.Unit = "count:req/s"
		case "avg_tps":
			coverage.Unit = "count:tok/s"
		case "rpm":
			coverage.Unit = "count:req/min"
		case "tpm":
			coverage.Unit = "count:tok/min"
		}
		if coverage.Source == "unavailable" || (hasBusiness && provided.Missing) {
			result.Series = append(result.Series, DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []DashboardPoint{{Ts: query.From, Value: nil}}})
			result.Coverage = append(result.Coverage, coverage)
			continue
		}
		filters, err := common.Marshal(target.Filters)
		if err != nil {
			return nil, err
		}
		key := coverage.Source + "|" + target.GroupBy + "|" + string(filters)
		if target.Metric == "avg_latency_ms" || target.Metric == "p95_latency_ms" {
			key += "|duration"
		}
		if hasBusiness {
			key = "business|" + key
		}
		rows, exists := rowsByQuery[key]
		if !exists {
			if hasBusiness {
				rows = provided.Rows
			} else {
				rows, err = queryDashboardAggregateRows(ctx, query, target, coverage.Source, step, nil)
			}
			if err != nil {
				return nil, err
			}
			rowsByQuery[key] = rows
			rowCount += len(rows)
			if rowCount > 50_000 {
				return nil, ErrDashboardQueryLimit
			}
		}
		grouped := map[string]map[int64]*dashboardAggregate{}
		for _, row := range rows {
			if grouped[row.Dimension] == nil {
				grouped[row.Dimension] = map[int64]*dashboardAggregate{}
			}
			bucket := grouped[row.Dimension][row.BucketTs]
			if bucket == nil {
				bucket = &dashboardAggregate{LatencyCounts: map[int64]int64{}}
				grouped[row.Dimension][row.BucketTs] = bucket
			}
			bucket.Records += row.Records
			bucket.Errors += row.Errors
			bucket.InputTokens += row.InputTokens
			bucket.OutputTokens += row.OutputTokens
			bucket.Tokens += row.Tokens
			bucket.Quota += row.Quota
			bucket.CacheRead += row.CacheRead
			bucket.CacheCreation += row.CacheCreation
			if hasBusiness {
				for _, value := range []float64{bucket.InputTokens, bucket.OutputTokens, bucket.Tokens, bucket.Quota, bucket.CacheRead, bucket.CacheCreation} {
					if math.IsNaN(value) || math.IsInf(value, 0) || value > 9_007_199_254_740_991 {
						return nil, ErrDashboardQueryLimit
					}
				}
			}
			bucket.TtftSum += row.TtftSum
			bucket.TtftCount += row.TtftCount
			bucket.GenerationMS += row.GenerationMS
			bucket.LatencyCounts[row.Duration] += row.Records
		}
		if len(grouped) == 0 {
			grouped[""] = map[int64]*dashboardAggregate{}
			coverage.Reason = "no_records"
		}
		var dimensions []string
		for dimension := range grouped {
			dimensions = append(dimensions, dimension)
		}
		slices.Sort(dimensions)
		for _, dimension := range dimensions {
			series := DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []DashboardPoint{}}
			if target.GroupBy != "" {
				series.Labels[target.GroupBy] = dimension
			}
			var times []int64
			for ts := range grouped[dimension] {
				times = append(times, ts)
			}
			slices.Sort(times)
			for _, ts := range times {
				bucket := grouped[dimension][ts]
				observedSeconds := float64(max(int64(1), min(query.To, (ts+step)*1000)-max(query.From, ts*1000))) / 1000
				var value *float64
				number := float64(0)
				known := true
				switch target.Metric {
				case "requests":
					number = float64(bucket.Records)
				case "errors":
					number = float64(bucket.Errors)
				case "tokens":
					number = bucket.Tokens
				case "input_tokens":
					number = bucket.InputTokens
				case "output_tokens":
					number = bucket.OutputTokens
				case "quota":
					number = bucket.Quota / common.QuotaPerUnit * operation_setting.USDExchangeRate
				case "cache_read_tokens":
					number = bucket.CacheRead
				case "cache_creation_tokens":
					number = bucket.CacheCreation
				case "rpm":
					number = float64(bucket.Records) * 60 / observedSeconds
				case "qps":
					number = float64(bucket.Records) / observedSeconds
				case "tpm":
					number = bucket.Tokens * 60 / observedSeconds
				case "success_rate":
					number = 100 * float64(bucket.Records-bucket.Errors) / float64(bucket.Records)
				case "avg_ttft_ms":
					known = bucket.TtftCount > 0
					if known {
						number = bucket.TtftSum / float64(bucket.TtftCount)
					}
				case "avg_tps":
					known = bucket.GenerationMS > 0
					if known {
						number = bucket.OutputTokens * 1000 / bucket.GenerationMS
					}
				case "avg_latency_ms", "p95_latency_ms":
					var durations []int64
					var total float64
					for duration, count := range bucket.LatencyCounts {
						durations = append(durations, duration)
						total += float64(duration) * float64(count) * 1000
					}
					if target.Metric == "avg_latency_ms" {
						number = total / float64(bucket.Records)
					} else {
						slices.Sort(durations)
						rank := bucket.Records - bucket.Records/20
						for _, duration := range durations {
							rank -= bucket.LatencyCounts[duration]
							if rank <= 0 {
								number = float64(duration) * 1000
								break
							}
						}
					}
					coverage.Reason = "logged_duration_rounded_to_seconds"
				default:
					known = false
				}
				if known && !math.IsNaN(number) && !math.IsInf(number, 0) {
					value = &number
				}
				series.Points = append(series.Points, DashboardPoint{Ts: max(query.From, ts*1000), Value: value})
			}
			if len(series.Points) == 0 {
				series.Points = []DashboardPoint{{Ts: query.From, Value: nil}}
			}
			result.Series = append(result.Series, series)
			pointCount += len(series.Points)
			if pointCount > 50_000 || len(result.Series) > 2048 {
				return nil, ErrDashboardQueryLimit
			}
		}
		result.Coverage = append(result.Coverage, coverage)
	}
	return result, nil
}

func queryDashboardAggregateRows(ctx context.Context, query DashboardQuery, target DashboardTarget, source string, step int64, businessSource *DashboardBusinessSource) ([]dashboardAggregateRow, error) {
	db, timestamp, columns := LOG_DB, "created_at", map[string]string{"user": "username", "model": "model_name", "group": "group", "channel": "channel_id"}
	var tx *gorm.DB
	var selectFields string
	switch source {
	case "quota_data":
		db = DB
		columns["group"], columns["node"] = "use_group", "node_name"
		tx = db.WithContext(ctx).Model(&QuotaData{})
		selectFields = "SUM(count) AS records, SUM(token_used) AS tokens, SUM(quota) AS quota, SUM(cache_read_tokens) AS cache_read, SUM(cache_creation_tokens) AS cache_creation"
	case "perf_metrics":
		db, timestamp = DB, "bucket_ts"
		tx = db.WithContext(ctx).Model(&PerfMetric{})
		selectFields = "SUM(request_count) AS records, SUM(ttft_sum_ms) AS ttft_sum, SUM(ttft_count) AS ttft_count, SUM(output_tokens) AS output_tokens, SUM(generation_ms) AS generation_ms"
	default:
		tx = applyLogSourceFilter(db.WithContext(ctx).Model(&Log{}).Table(db.NamingStrategy.TableName("logs")+" AS logs").Where("type IN ?", []int{LogTypeConsume, LogTypeError}))
		if businessSource != nil && businessSource.LogLocalNode != "" {
			ready, err := DashboardBusinessIndexReady(ctx)
			if err != nil {
				return nil, err
			}
			if !ready {
				return nil, ErrDashboardBusinessIndexPreparing
			}
			receipts := db.WithContext(ctx).Table(db.NamingStrategy.TableName("satellite_log_receipts")).
				Select("1").Where("kind = 'log' AND target_id > 0 AND target_id = logs.id")
			selected := db.WithContext(ctx).Table(db.NamingStrategy.TableName("satellite_log_receipts")).
				Select("1").Where("kind = 'log' AND target_id > 0 AND target_id = logs.id AND source_node IN ?", target.Filters.Nodes)
			// Probe the covering index for the selected log, instead of repeatedly
			// materializing every receipt. EXISTS also prevents duplicate counting.
			if slices.Contains(target.Filters.Nodes, businessSource.LogLocalNode) {
				tx = tx.Where("(NOT EXISTS (?) OR EXISTS (?))", receipts, selected)
			} else {
				tx = tx.Where("EXISTS (?)", selected)
			}
		}
		selectFields = "COUNT(*) AS records, SUM(CASE WHEN type=5 THEN 1 ELSE 0 END) AS errors, SUM(CASE WHEN type=2 THEN prompt_tokens ELSE 0 END) AS input_tokens, SUM(CASE WHEN type=2 THEN completion_tokens ELSE 0 END) AS output_tokens, SUM(CASE WHEN type=2 THEN prompt_tokens + completion_tokens ELSE 0 END) AS tokens, SUM(CASE WHEN type=2 THEN quota ELSE 0 END) AS quota"
		if target.Metric == "avg_latency_ms" || target.Metric == "p95_latency_ms" {
			selectFields = "use_time AS duration, " + selectFields
			tx = tx.Group("use_time")
		}
	}
	for dimension, values := range map[string][]string{"user": target.Filters.Users, "model": target.Filters.Models, "group": target.Filters.Groups, "node": target.Filters.Nodes} {
		if len(values) == 0 || (dimension == "node" && source == "logs" && businessSource != nil && businessSource.LogLocalNode != "") {
			continue
		}
		var quoted strings.Builder
		db.Dialector.QuoteTo(&quoted, columns[dimension])
		tx = tx.Where(quoted.String()+" IN ?", values)
	}
	if len(target.Filters.Channels) > 0 {
		tx = tx.Where("channel_id IN ?", target.Filters.Channels)
	}
	bucket := timestamp + " - (" + timestamp + " % " + strconv.FormatInt(step, 10) + ")"
	selectFields += ", " + bucket + " AS bucket_ts"
	tx = tx.Group(bucket)
	if target.GroupBy != "" {
		var quoted strings.Builder
		db.Dialector.QuoteTo(&quoted, columns[target.GroupBy])
		selectFields += ", " + quoted.String() + " AS dimension"
		tx = tx.Group(quoted.String())
	}
	start, end := (query.From+999)/1000, (query.To+999)/1000
	if source != "logs" {
		start = ((start + 3599) / 3600) * 3600
		end = (query.To / 1000 / 3600) * 3600
	}
	var rows []dashboardAggregateRow
	tx = tx.Where(timestamp+" >= ? AND "+timestamp+" < ?", start, end).Select(selectFields).Limit(20_001)
	var err error
	if source == "logs" && businessSource != nil && common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		// These short dashboard reads can cost more to JIT-compile than to run.
		// Keep the setting transaction-local so pooled relay connections and
		// PostgreSQL versions without JIT retain their original configuration.
		err = tx.Transaction(func(read *gorm.DB) error {
			control := read.Session(&gorm.Session{NewDB: true})
			var jit sql.NullString
			if err := control.Raw("SELECT current_setting('jit', true)").Scan(&jit).Error; err != nil {
				return err
			}
			if jit.Valid && jit.String == "on" {
				if err := control.Exec("SET LOCAL jit = off").Error; err != nil {
					return err
				}
			}
			return read.Scan(&rows).Error
		}, &sql.TxOptions{ReadOnly: true})
	} else {
		err = tx.Scan(&rows).Error
	}
	if err != nil {
		return nil, err
	}
	if len(rows) > 20_000 {
		return nil, ErrDashboardQueryLimit
	}
	return rows, nil
}

// The observation and trace tables repeat a small number of labels millions
// of times. Seek to the next label on PostgreSQL, keeping the same predicates,
// collation and limit as DISTINCT. Never run a recursive scan without its
// index (including during a concurrent build or after a failed migration).
// All identifiers are fixed by the model, never supplied by the caller's URL.
func distinctIndexedLabels(query *gorm.DB, table, column, index string, limit int) ([]string, error) {
	values := []string{}
	db := query.Session(&gorm.Session{NewDB: true})
	var ready bool
	if db.Dialector.Name() == "postgres" {
		err := db.Raw("SELECT EXISTS(SELECT 1 FROM pg_index WHERE indrelid = to_regclass(?) AND indexrelid = to_regclass(?) AND indisvalid AND indisready)",
			db.NamingStrategy.TableName(table), index).Scan(&ready).Error
		if err != nil {
			return nil, err
		}
	}
	if !ready {
		err := query.Distinct(column).Order(column).Limit(limit).Pluck(column, &values).Error
		return values, err
	}
	seek := query.Select(column + " AS label").Order(column).Limit(1).Session(&gorm.Session{})
	next := seek.Where(column + " > labels.label")
	err := db.Raw(`WITH RECURSIVE labels(label, n) AS (
		SELECT first_label.label, 1 FROM (?) AS first_label
		UNION ALL
		SELECT next_label.label, labels.n + 1 FROM labels
		CROSS JOIN LATERAL (?) AS next_label WHERE labels.n < ?
	) SELECT label FROM labels ORDER BY label`, seek, next, limit).Scan(&values).Error
	return values, err
}

func GetDashboardVariableOptions(ctx context.Context, dimension string) ([]DashboardVariableOption, error) {
	options := []DashboardVariableOption{}
	var err error
	switch dimension {
	case "users":
		var rows []struct{ Username, DisplayName string }
		err = DB.WithContext(ctx).Model(&User{}).Select("username, display_name").Order("username").Limit(1000).Scan(&rows).Error
		for _, row := range rows {
			options = append(options, DashboardVariableOption{Text: row.Username, Value: row.Username})
		}
	case "channels":
		var rows []struct {
			Id   int
			Name string
		}
		err = DB.WithContext(ctx).Model(&Channel{}).Select("id, name").Order("id").Limit(1000).Scan(&rows).Error
		for _, row := range rows {
			options = append(options, DashboardVariableOption{Text: fmt.Sprintf("#%d %s", row.Id, row.Name), Value: strconv.Itoa(row.Id)})
		}
	case "models", "groups", "nodes":
		column, index := "node_name", "idx_dashboard_observation_node_ts"
		switch dimension {
		case "models":
			column, index = "model_name", "idx_dashboard_observation_models"
		case "groups":
			column, index = "use_group", "idx_dashboard_observation_groups"
		}
		var values []string
		err = DB.WithContext(ctx).Model(&QuotaData{}).Distinct(column).Where(column+" <> ?", "").Order(column).Limit(1000).Pluck(column, &values).Error
		if err != nil {
			return nil, err
		}
		query := DB.WithContext(ctx).Model(&DashboardObservation{}).Where(column+" <> ?", "")
		observed, err := distinctIndexedLabels(query, "dashboard_observations", column, index, 1000)
		if err != nil {
			return nil, err
		}
		values = append(values, observed...)
		slices.Sort(values)
		values = slices.Compact(values)
		for _, value := range values[:min(1000, len(values))] {
			options = append(options, DashboardVariableOption{Text: value, Value: value})
		}
	default:
		return nil, ErrDashboardInvalid
	}
	return options, err
}
