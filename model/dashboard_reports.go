package model

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"golang.org/x/sync/singleflight"
)

var dashboardConsumedMetrics = []string{
	"consumed_requests", "consumed_tokens", "consumed_billed_cny", "consumed_revenue_cny",
	"consumed_upstream_cost_cny", "consumed_gross_profit_cny", "consumed_covered_revenue_cny",
	"consumed_cost_actual_requests", "consumed_cost_estimated_requests", "consumed_cost_unrecorded_requests",
	"consumed_cost_coverage_percent", "consumed_gross_margin_percent", "consumed_mean_billed_cny",
	"consumed_mean_tokens", "consumed_cache_read_tokens", "consumed_cache_write_tokens",
}

func IsDashboardConsumedMetric(metric string) bool {
	return slices.Contains(dashboardConsumedMetrics, metric)
}

type dashboardConsumedValues struct {
	Count, LedgerCount, Tokens, Quota, CacheRead, CacheWrite    float64
	Free, Revenue, Cost, Covered, Actual, Estimated, Unrecorded float64
}

func (values *dashboardConsumedValues) add(other dashboardConsumedValues) {
	values.Count += other.Count
	values.LedgerCount += other.LedgerCount
	values.Tokens += other.Tokens
	values.Quota += other.Quota
	values.CacheRead += other.CacheRead
	values.CacheWrite += other.CacheWrite
	values.Free += other.Free
	values.Revenue += other.Revenue
	values.Cost += other.Cost
	values.Covered += other.Covered
	values.Actual += other.Actual
	values.Estimated += other.Estimated
	values.Unrecorded += other.Unrecorded
}

func (values dashboardConsumedValues) valid() bool {
	for _, value := range [...]float64{values.Count, values.LedgerCount, values.Tokens, values.Quota, values.CacheRead, values.CacheWrite, values.Free, values.Revenue, values.Cost, values.Covered, values.Actual, values.Estimated, values.Unrecorded} {
		if value < 0 || value > 1<<53-1 || math.IsNaN(value) || math.IsInf(value, 0) {
			return false
		}
	}
	return true
}

func (values dashboardConsumedValues) value(metric string, instant bool) *float64 {
	var value float64
	recorded := values.Actual + values.Estimated
	missing := values.Unrecorded
	covered := recorded > 0 || values.Cost > 0
	switch metric {
	case "consumed_requests":
		value = values.Count
	case "consumed_tokens":
		value = values.Tokens
	case "consumed_billed_cny":
		value = values.Quota
	case "consumed_revenue_cny":
		value = values.Revenue
	case "consumed_upstream_cost_cny", "consumed_gross_profit_cny":
		if (values.LedgerCount > 0 && !covered) || (!instant && missing > 0) {
			return nil
		}
		value = values.Cost
		if metric == "consumed_gross_profit_cny" {
			value = values.Covered - values.Cost
		}
	case "consumed_covered_revenue_cny":
		value = values.Covered
	case "consumed_cost_actual_requests":
		value = values.Actual
	case "consumed_cost_estimated_requests":
		value = values.Estimated
	case "consumed_cost_unrecorded_requests":
		value = missing
	case "consumed_cost_coverage_percent":
		denominator := max(values.LedgerCount, recorded+missing)
		if denominator == 0 {
			return nil
		}
		value = 100 * recorded / denominator
	case "consumed_gross_margin_percent":
		if values.Covered <= 0 || !covered || (!instant && missing > 0) {
			return nil
		}
		value = 100 * (values.Covered - values.Cost) / values.Covered
	case "consumed_mean_billed_cny", "consumed_mean_tokens":
		if metric == "consumed_mean_tokens" {
			if values.Count == 0 {
				return nil
			}
			value = values.Tokens / values.Count
		} else {
			if values.LedgerCount == 0 {
				return nil
			}
			value = values.Quota / values.LedgerCount
		}
	case "consumed_cache_read_tokens":
		value = values.CacheRead
	case "consumed_cache_write_tokens":
		value = values.CacheWrite
	}
	if strings.HasSuffix(metric, "_cny") {
		if common.QuotaPerUnit <= 0 || operation_setting.USDExchangeRate <= 0 {
			return nil
		}
		value = value / common.QuotaPerUnit * operation_setting.USDExchangeRate
	}
	if math.IsNaN(value) || math.IsInf(value, 0) {
		return nil
	}
	return &value
}

type dashboardConsumedKey struct {
	Bucket    int64
	Dimension string
}

type dashboardConsumedReport struct {
	Values       map[dashboardConsumedKey]dashboardConsumedValues
	Ledger       map[dashboardConsumedKey]dashboardConsumedValues
	FinanceReady bool
	LedgerReady  bool
}

var dashboardConsumedLoads singleflight.Group
var dashboardConsumedSlots = make(chan struct{}, 2)

// ErrDashboardConsumedPending means the ledger snapshot is still being built.
var ErrDashboardConsumedPending = common.NewMessage("Billing reports are being prepared.")

type consumedReportPlan struct {
	family   string
	username string
}

func consumedReportScope(target DashboardTarget) (consumedReportPlan, bool) {
	family := target.GroupBy
	if family == "" {
		family = "model"
	}
	f := target.Filters
	if !slices.Contains([]string{"model", "user", "source"}, family) || len(f.Users) > 1 || len(f.Groups) > 0 || len(f.Channels) > 0 || len(f.Nodes) > 0 || len(f.Models) > 0 && family != "model" {
		return consumedReportPlan{}, false
	}
	scope := consumedReportPlan{family: family}
	if len(f.Users) == 1 {
		scope.username = f.Users[0]
	}
	return scope, true
}

func dashboardReportNeedsLedger(metric string) bool {
	return !slices.Contains([]string{"consumed_requests", "consumed_tokens", "consumed_mean_tokens", "consumed_cache_read_tokens", "consumed_cache_write_tokens"}, metric)
}

// Reports keep the legacy consumption basis, separately from request attempts
// and sampled performance. Every database operation runs outside the relay.
func loadDashboardConsumedCounters(ctx context.Context, start, end int64, username, family string) (*dashboardConsumedReport, error) {
	column := map[string]string{"model": "model_name", "user": "username", "source": "client_tool"}[family]
	var rows []struct {
		CreatedAt                            int64
		Dimension                            string
		Count, Tokens, CacheRead, CacheWrite float64
	}
	dimension := "COALESCE(" + column + ", '')"
	query := DB.WithContext(ctx).Model(&QuotaData{}).
		Select("created_at, "+dimension+" AS dimension, SUM(count) AS count, SUM(token_used) AS tokens, SUM(cache_read_tokens) AS cache_read, SUM(cache_creation_tokens) AS cache_write").
		Where("created_at >= ? AND created_at <= ?", ((start+3599)/3600)*3600, end/3600*3600).
		Group("created_at, " + dimension).Order("created_at").Limit(20_001)
	if username != "" {
		query = query.Where("username = ?", username)
	}
	if err := query.Scan(&rows).Error; err != nil {
		return nil, err
	}
	if len(rows) > 20_000 {
		return nil, ErrDashboardQueryLimit
	}
	report := &dashboardConsumedReport{Values: map[dashboardConsumedKey]dashboardConsumedValues{}}
	for _, row := range rows {
		values := dashboardConsumedValues{Count: row.Count, Tokens: row.Tokens, CacheRead: row.CacheRead, CacheWrite: row.CacheWrite}
		if !values.valid() {
			return nil, ErrDashboardInvalid
		}
		report.Values[dashboardConsumedKey{row.CreatedAt, row.Dimension}] = values
	}
	return report, nil
}

func (report *dashboardConsumedReport) attachLedger(ctx context.Context, family string, facts map[dashboardLedgerKey]dashboardLedgerUsage, finance map[dashboardFinanceKey]DashboardFinance) error {
	// Monetary means use their own ledger denominator; cached token means stay hourly.
	var userLabels map[int]string
	if family == "user" {
		var err error
		userLabels, err = dashboardLedgerUserLabels(ctx, facts)
		if err != nil {
			return nil
		}
	}
	report.Ledger = make(map[dashboardConsumedKey]dashboardConsumedValues)
	for key, usage := range facts {
		dimension := key.Model
		if family == "user" {
			dimension = dashboardLedgerUserLabel(userLabels, key.UserID, key.User)
		} else if family == "source" {
			dimension = key.ClientTool
		}
		// Keep exact bucket totals separate from the hourly token cache and
		// supplier adjustments. No raw log scan or per-panel read is needed.
		index := dashboardConsumedKey{key.Minute, dimension}
		point := report.Ledger[index]
		point.Count += float64(usage.Count)
		point.LedgerCount += float64(usage.Count)
		point.Quota += float64(usage.Quota)
		point.Free += float64(usage.Finance.FreeQuota)
		point.Revenue = max(0, point.Quota-point.Free)
		if !point.valid() {
			return ErrDashboardInvalid
		}
		report.Ledger[index] = point
		index.Bucket -= index.Bucket % 3600
		values := report.Values[index]
		values.LedgerCount += float64(usage.Count)
		values.Quota += float64(usage.Quota)
		report.Values[index] = values
	}
	report.LedgerReady = true
	if finance == nil {
		return nil
	}

	if family == "user" {
		missing := map[dashboardLedgerKey]dashboardLedgerUsage{}
		for key := range finance {
			if _, ok := userLabels[key.UserID]; !ok {
				missing[dashboardLedgerKey{UserID: key.UserID, User: key.Username}] = dashboardLedgerUsage{}
			}
		}
		if len(missing) > 0 {
			labels, err := dashboardLedgerUserLabels(ctx, missing)
			if err != nil {
				return nil
			}
			for id, name := range labels {
				userLabels[id] = name
			}
		}
	}

	for key, costs := range finance {
		dimension := key.ModelName
		if family == "user" {
			dimension = dashboardLedgerUserLabel(userLabels, key.UserID, key.Username)
		} else if family == "source" {
			dimension = key.ClientTool
		}
		index := dashboardConsumedKey{key.CreatedAt, dimension}
		values := report.Values[index]
		values.add(dashboardConsumedValues{Free: float64(costs.FreeQuota), Cost: costs.CostQuota, Covered: costs.CoveredRevenueQuota, Actual: float64(costs.ActualCount), Estimated: float64(costs.EstimatedCount), Unrecorded: float64(costs.UnrecordedCount)})
		if !values.valid() {
			return ErrDashboardInvalid
		}
		report.Values[index] = values
		if len(report.Values) > 20_000 {
			return ErrDashboardQueryLimit
		}
	}
	for key, values := range report.Values {
		// Clamp at the same hourly dimension cell as the legacy reports before
		// combining users/models or ranking the tail into Other.
		values.Revenue = max(0, values.Quota-values.Free)
		values.Unrecorded = max(values.Unrecorded, values.LedgerCount-values.Actual-values.Estimated)
		report.Values[key] = values
	}
	report.FinanceReady = true
	return nil
}

type dashboardReportResult struct {
	report    *dashboardConsumedReport
	err       error
	ledgerErr error
}

// Every family in a scope uses the same exact ledger snapshot, including the
// current partial hour. Only the summaries of completed hours are cached.
// A pending report must not mask a subsequent publication for a fixed range.
func loadDashboardConsumedReports(ctx context.Context, start, end int64, username string, families map[string]bool, step int64) map[string]dashboardReportResult {
	results := make(map[string]dashboardReportResult, len(families))
	needsLedger := false
	for family, monetary := range families {
		report, err := loadDashboardConsumedCounters(ctx, start, end, username, family)
		results[family] = dashboardReportResult{report: report, err: err}
		needsLedger = needsLedger || monetary && err == nil
	}
	if !needsLedger {
		return results
	}
	var facts map[dashboardLedgerKey]dashboardLedgerUsage
	var err error
	if step < 3600 {
		facts, err = readDashboardLedgerUsage(ctx, start, end+1, username, nil, step)
	} else {
		facts, err = loadDashboardLedgerUsage(ctx, start, end+1, username, nil)
	}
	if err != nil {
		for family, monetary := range families {
			if monetary {
				item := results[family]
				item.ledgerErr = err
				results[family] = item
			}
		}
		return results
	}

	finance := map[dashboardFinanceKey]DashboardFinance{}
	for key, usage := range facts {
		k := key.financeKey()
		k.CreatedAt -= k.CreatedAt % 3600
		cost := finance[k]
		cost.add(usage.Finance)
		finance[k] = cost
	}
	now := time.Now().Unix()
	if end >= start && start <= now {
		if err := applySub2APIDashboardBills(ctx, finance, start, min(end, now), username); err != nil {
			finance = nil
		}
	}
	for family, monetary := range families {
		item := results[family]
		if monetary && item.err == nil {
			item.err = item.report.attachLedger(ctx, family, facts, finance)
			results[family] = item
		}
	}
	return results
}

func getDashboardConsumedReports(ctx context.Context, start, end int64, username string, families map[string]bool, step int64) (map[string]dashboardReportResult, error) {
	var names []string
	if username != "" {
		names = []string{username}
	}
	ownerIDs, _, err := ResolveDashboardUserFilters(ctx, names)
	if err != nil {
		return nil, err
	}
	ownerID := 0
	for id := range ownerIDs {
		ownerID = id
	}
	if ctx.Err() != nil {
		return nil, ErrDashboardConsumedPending
	}
	key := fmt.Sprintf("%p/%p/%d/%d/%d/%v/%q/%d", DB, LOG_DB, start, end, step, families, username, ownerID)
	loaded := dashboardConsumedLoads.DoChan(key, func() (any, error) {
		// Queue behind an existing report within the caller's budget. There
		// are still at most two active readers across dashboard streams.
		select {
		case dashboardConsumedSlots <- struct{}{}:
			defer func() { <-dashboardConsumedSlots }()
		case <-ctx.Done():
			return nil, ErrDashboardConsumedPending
		}
		work, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		return loadDashboardConsumedReports(work, start, end, username, families, step), nil
	})
	select {
	case <-ctx.Done():
		return nil, ErrDashboardConsumedPending
	case result := <-loaded:
		if result.Err != nil {
			return nil, result.Err
		}
		return result.Val.(map[string]dashboardReportResult), nil
	}
}

// Choose divisors of an hour so the original cost and token reports and
// coarser projections still have exact boundaries. Long history can use the
// cached hourly summaries. Short ranges keep both partial hours.
func dashboardReportResolution(query DashboardQuery) int64 {
	span := query.To - query.From
	if span > (24*time.Hour).Milliseconds() || !DashboardFinanceRollupEnabled() || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return 3600
	}
	minimum := max(query.IntervalMS, (span+359)/360)
	if span > (15 * time.Minute).Milliseconds() {
		minimum = max(minimum, int64(60_000))
	}
	for _, seconds := range [...]int64{5, 10, 15, 30, 60, 120, 300, 600, 900, 1800} {
		if seconds*1000 >= minimum {
			return seconds
		}
	}
	return 3600
}

const DashboardMaxPoints = 50_000

func QueryDashboardConsumedReports(ctx context.Context, query DashboardQuery) (*DashboardQueryResult, error) {
	return QueryDashboardConsumedReportsWithBudget(ctx, query, DashboardMaxPoints)
}

// QueryDashboardConsumedReportsWithBudget keeps instant totals and fits the
// trends into the space left by other panels in the same dashboard response.
func QueryDashboardConsumedReportsWithBudget(ctx context.Context, query DashboardQuery, pointBudget int) (*DashboardQueryResult, error) {
	if err := ValidateDashboardQuery(&query); err != nil {
		return nil, err
	}
	if pointBudget <= 0 {
		return nil, ErrDashboardQueryLimit
	}
	pointBudget = min(pointBudget, DashboardMaxPoints)
	requestCtx := ctx
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	result := &DashboardQueryResult{From: query.From, To: query.To, Series: []DashboardSeries{}, Coverage: []DashboardCoverage{}}
	start, end := (query.From+999)/1000, min((query.To+999)/1000-1, time.Now().Unix())
	hourStep := max(int64(3600), ((query.IntervalMS+3_599_999)/3_600_000)*3600)
	ledgerStep := dashboardReportResolution(query)
	plans := map[string]map[string]bool{}
	for _, target := range query.Queries {
		if target.Hide || !IsDashboardConsumedMetric(target.Metric) {
			continue
		}
		if scope, ok := consumedReportScope(target); ok {
			if plans[scope.username] == nil {
				plans[scope.username] = map[string]bool{}
			}
			plan := plans[scope.username]
			plan[scope.family] = plan[scope.family] || dashboardReportNeedsLedger(target.Metric) || (target.Metric == "consumed_requests" && ledgerStep < 3600)
		}
	}
	loaded := map[consumedReportPlan]dashboardReportResult{}
	type reportView struct {
		target       DashboardTarget
		report       *dashboardConsumedReport
		coverage     DashboardCoverage
		needsFinance bool
		fine         bool
	}
	views := make([]reportView, 0, len(query.Queries))
	instantPoints, trendSeries, fineSeries := 0, 0, 0
	for _, target := range query.Queries {
		if target.Hide || !IsDashboardConsumedMetric(target.Metric) {
			continue
		}
		coverage := DashboardCoverage{RefID: target.RefID, Metric: target.Metric, Source: "quota_data", Status: "ok", Reason: "consumed_report_hourly", EffectiveIntervalMS: hourStep * 1000, Unit: "short"}
		if strings.HasSuffix(target.Metric, "_cny") {
			coverage.Unit = "currency:financial:¥"
			coverage.Source = "logs"
		} else if strings.HasSuffix(target.Metric, "_percent") {
			coverage.Unit = "percent"
		} else if strings.HasSuffix(target.Metric, "_tokens") {
			coverage.Unit = "sishort"
		}
		needsLedger := dashboardReportNeedsLedger(target.Metric)
		needsFinance := needsLedger && target.Metric != "consumed_billed_cny" && target.Metric != "consumed_mean_billed_cny"
		scope, supported := consumedReportScope(target)
		var report *dashboardConsumedReport
		if !supported {
			coverage.Status, coverage.Reason = "unavailable", "consumed_report_scope_unavailable"
		} else if start > end {
			report = &dashboardConsumedReport{Values: map[dashboardConsumedKey]dashboardConsumedValues{}, FinanceReady: true, LedgerReady: true}
		} else {
			if _, ok := loaded[scope]; !ok {
				plan := plans[scope.username]
				families, err := getDashboardConsumedReports(ctx, start, end, scope.username, plan, ledgerStep)
				for family := range plan {
					item := families[family]
					if err != nil {
						item.err = err
					}
					loaded[consumedReportPlan{family, scope.username}] = item
				}
			}
			item := loaded[scope]
			report = item.report
			err := item.err
			// An hourly count can stand in for an unpublished whole hour.
			// For partial windows it would silently omit the opening minutes.
			partialCount := target.Metric == "consumed_requests" && ledgerStep < 3600 && (start%3600 != 0 || (end+1)%3600 != 0)
			if (needsLedger || partialCount) && err == nil {
				err = item.ledgerErr
			}
			if err != nil {
				coverage.Status, coverage.Reason = "unavailable", "consumed_report_unavailable"
				if errors.Is(err, ErrDashboardConsumedPending) || errors.Is(err, context.DeadlineExceeded) {
					coverage.Reason = "consumed_report_pending"
				} else if errors.Is(err, ErrDashboardQueryLimit) || errors.Is(err, errDashboardLedgerLimit) {
					coverage.Reason = "consumed_report_limit"
				}
			} else if needsLedger && !report.LedgerReady {
				coverage.Status, coverage.Reason = "unavailable", "consumed_report_pending"
			} else if needsFinance && !report.FinanceReady {
				coverage.Status, coverage.Reason = "unavailable", "consumed_report_finance_unavailable"
			}
		}
		if common.UsingLogDatabase(common.DatabaseTypeClickHouse) && needsLedger {
			coverage.Status, coverage.Reason = "unavailable", "ledger_scope_unavailable"
		}
		fine := false
		switch target.Metric {
		case "consumed_requests", "consumed_mean_billed_cny", "consumed_revenue_cny", "consumed_billed_cny":
			if coverage.Status == "ok" && report != nil && report.LedgerReady && report.Ledger != nil {
				report = &dashboardConsumedReport{Values: report.Ledger, FinanceReady: true, LedgerReady: true}
				coverage.Source, coverage.Reason = "logs", "ledger_snapshot"
				fine = ledgerStep < 3600
				if fine {
					coverage.EffectiveIntervalMS = ledgerStep * 1000
				}
			}
		}
		views = append(views, reportView{target, report, coverage, needsFinance, fine})
		if coverage.Status == "unavailable" {
			instantPoints++
			continue
		}
		count := 1
		if target.GroupBy != "" {
			dimensions := make(map[string]struct{})
			for key := range report.Values {
				if len(target.Filters.Models) > 0 && !slices.Contains(target.Filters.Models, key.Dimension) {
					continue
				}
				dimensions[key.Dimension] = struct{}{}
				if target.TopN > 0 && len(dimensions) > target.TopN {
					break // The remaining dimensions form one Other series.
				}
			}
			count = max(1, len(dimensions))
		}
		if target.Instant {
			instantPoints += count
		} else {
			trendSeries += count
			if fine {
				fineSeries += count
			}
		}
	}
	if instantPoints > pointBudget || instantPoints+trendSeries > 2048 {
		return nil, ErrDashboardQueryLimit
	}
	// Both partial hours count. Coarsen before computing means, ratios,
	// and Top N so each bucket uses its own exact sums and denominators.
	for start <= end {
		needed := int64(instantPoints) + int64(trendSeries-fineSeries)*(end/hourStep-start/hourStep+1) + int64(fineSeries)*(end/ledgerStep-start/ledgerStep+1)
		if needed <= int64(pointBudget) {
			break
		}
		if fineSeries > 0 && ledgerStep < 3600 {
			// Each larger interval must consist of whole input buckets.
			next := ledgerStep * 2
			for next < 3600 && 3600%next != 0 {
				next += ledgerStep
			}
			ledgerStep = min(next, int64(3600))
			continue
		}
		if hourStep >= 86400 {
			return nil, ErrDashboardQueryLimit
		}
		hourStep += 3600
		ledgerStep = hourStep
	}
	pointCount := 0
	for _, view := range views {
		target, report, coverage := view.target, view.report, view.coverage
		step := hourStep
		if view.fine {
			step = ledgerStep
		}
		if !target.Instant {
			coverage.EffectiveIntervalMS = step * 1000
		}
		if coverage.Status == "unavailable" {
			result.Coverage = append(result.Coverage, coverage)
			result.Series = append(result.Series, DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []DashboardPoint{{Ts: query.From}}})
			pointCount++
			continue
		}
		groups := map[string]map[int64]dashboardConsumedValues{}
		totals := map[string]dashboardConsumedValues{}
		for key, values := range report.Values {
			if len(target.Filters.Models) > 0 && !slices.Contains(target.Filters.Models, key.Dimension) {
				continue
			}
			dimension := key.Dimension
			if target.GroupBy == "" {
				dimension = ""
			}
			if groups[dimension] == nil {
				groups[dimension] = map[int64]dashboardConsumedValues{}
			}
			bucket := key.Bucket - key.Bucket%step
			sum := groups[dimension][bucket]
			sum.add(values)
			groups[dimension][bucket] = sum
			total := totals[dimension]
			total.add(values)
			totals[dimension] = total
		}
		if len(groups) == 0 {
			groups[""] = map[int64]dashboardConsumedValues{}
			totals[""] = dashboardConsumedValues{}
			coverage.Reason = "no_records"
		}
		var dimensions []string
		var total dashboardConsumedValues
		for dimension, values := range totals {
			dimensions = append(dimensions, dimension)
			total.add(values)
		}
		if !total.valid() {
			return nil, ErrDashboardInvalid
		}
		if view.needsFinance && target.Metric != "consumed_revenue_cny" && total.Unrecorded > 0 {
			coverage.Status, coverage.Reason = "partial", "consumed_report_cost_partial"
			if total.Actual+total.Estimated == 0 && total.Cost == 0 {
				coverage.Reason = "consumed_report_cost_unrecorded"
			}
		}
		slices.SortFunc(dimensions, func(left, right string) int {
			a, b := totals[left].value(target.Metric, true), totals[right].value(target.Metric, true)
			if a != nil && b == nil {
				return -1
			}
			if a == nil && b != nil {
				return 1
			}
			if a != nil && b != nil && *a != *b {
				if *a > *b {
					return -1
				}
				return 1
			}
			return strings.Compare(left, right)
		})
		other := map[int64]dashboardConsumedValues{}
		var otherTotal dashboardConsumedValues
		if target.TopN > 0 && len(dimensions) > target.TopN {
			for _, dimension := range dimensions[target.TopN:] {
				otherTotal.add(totals[dimension])
				for bucket, values := range groups[dimension] {
					sum := other[bucket]
					sum.add(values)
					other[bucket] = sum
				}
			}
			dimensions = dimensions[:target.TopN]
		}
		var targetSeries []DashboardSeries
		for index := range len(dimensions) + 1 {
			isOther := index == len(dimensions)
			if isOther && len(other) == 0 {
				continue
			}
			dimension, buckets, values := "Other", other, otherTotal
			if !isOther {
				dimension = dimensions[index]
				buckets, values = groups[dimension], totals[dimension]
			}
			series := DashboardSeries{RefID: target.RefID, Metric: target.Metric, Labels: map[string]string{}, Points: []DashboardPoint{}}
			if target.GroupBy != "" {
				series.Labels[target.GroupBy] = dimension
			}
			if isOther {
				series.Labels["is_other"] = "true"
			}
			if target.Instant {
				series.Points = append(series.Points, DashboardPoint{Ts: query.From, Value: values.value(target.Metric, true)})
			} else {
				for bucket := start - start%step; start <= end && bucket <= end; bucket += step {
					values := buckets[bucket]
					series.Points = append(series.Points, DashboardPoint{Ts: max(query.From, bucket*1000), Value: values.value(target.Metric, false)})
				}
			}
			pointCount += len(series.Points)
			if pointCount > pointBudget || len(result.Series)+len(targetSeries) >= 2048 {
				return nil, ErrDashboardQueryLimit
			}
			targetSeries = append(targetSeries, series)
		}
		result.Series = append(result.Series, targetSeries...)
		result.Coverage = append(result.Coverage, coverage)
	}
	if errors.Is(requestCtx.Err(), context.Canceled) {
		return nil, requestCtx.Err()
	}
	return result, nil
}
