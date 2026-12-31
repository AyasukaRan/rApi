package perfmetrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/iotest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/glebarez/sqlite"
	"github.com/prometheus/client_golang/prometheus"
	promdto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestComponentObserversPersistBeforeStopping(t *testing.T) {
	// InitContext starts live collectors as well as the observer under test.
	// Keep their quiet-hour samples out of other tests' diagnostic windows.
	gatewayLoad.mu.Lock()
	oldRunning, oldObserving, oldEpoch := gatewayLoad.running, gatewayLoad.observing, gatewayLoad.epoch
	oldActive, oldHour, oldBuckets := gatewayLoad.active, gatewayLoad.hour, gatewayLoad.buckets
	gatewayLoad.running, gatewayLoad.observing, gatewayLoad.epoch = false, false, 0
	gatewayLoad.active, gatewayLoad.hour, gatewayLoad.buckets = 0, 0, nil
	gatewayLoad.mu.Unlock()
	oldLiveMetrics := liveMetrics
	liveMetrics = &liveCollector{now: time.Now, instance: gatewayLoad.instance}
	t.Cleanup(func() {
		gatewayLoad.mu.Lock()
		gatewayLoad.running, gatewayLoad.observing, gatewayLoad.epoch = oldRunning, oldObserving, oldEpoch
		gatewayLoad.active, gatewayLoad.hour, gatewayLoad.buckets = oldActive, oldHour, oldBuckets
		gatewayLoad.mu.Unlock()
		liveMetrics = oldLiveMetrics
	})
	var dialect gorm.Dialector = sqlite.Open(filepath.Join(t.TempDir(), "component.db"))
	switch os.Getenv("TEST_TASK_DB_DIALECT") {
	case "mysql":
		require.NotEmpty(t, os.Getenv("TEST_MYSQL_DSN"))
		dialect = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
	case "postgres":
		require.NotEmpty(t, os.Getenv("TEST_POSTGRES_DSN"))
		dialect = postgres.Open(os.Getenv("TEST_POSTGRES_DSN"))
	}
	db, err := gorm.Open(dialect, &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	oldDB, oldNode, oldComponent := model.DB, common.NodeName, common.AppComponent
	model.DB, common.NodeName = db, "component-fixture"
	t.Cleanup(func() {
		model.DB, common.NodeName, common.AppComponent = oldDB, oldNode, oldComponent
		require.NoError(t, sqlDB.Close())
	})
	t.Setenv("DASHBOARD_OBSERVATIONS_ENABLED", "true")
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", "")
	t.Setenv("DASHBOARD_METRIC_NODES", "")
	t.Setenv("METRICS_TOKEN", "")
	require.NoError(t, db.AutoMigrate(&model.DashboardObservation{}))
	t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(&model.DashboardObservation{})) })
	for _, component := range []string{common.ComponentManagement, common.ComponentSync, common.ComponentJobs, common.ComponentTrace, common.ComponentGateway} {
		t.Run(component, func(t *testing.T) {
			common.AppComponent = component
			require.Nil(t, dashboardObserver.Load())
			stop := InitContext(t.Context())
			t.Cleanup(stop)
			observer := dashboardObserver.Load()
			if component == common.ComponentGateway {
				require.NotNil(t, observer)
				observer.Record("fixture-user", Sample{Model: "fixture-model", Success: true, LatencyMs: 42}, time.Now())
			} else {
				assert.Nil(t, observer, "workers must not publish fabricated zero-request samples")
			}
			stop()
			require.Nil(t, dashboardObserver.Load(), "stop joins the writer before database close")
			if observer != nil {
				var rows []model.DashboardObservation
				require.NoError(t, db.Where("username = ?", "fixture-user").Find(&rows).Error)
				require.Len(t, rows, 1)
				assert.EqualValues(t, 1, rows[0].Requests)
				assert.EqualValues(t, 42, rows[0].LatencySumMS)
			}
		})
	}
}

func usePrometheusQueryFixture(t *testing.T, handler http.HandlerFunc) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	t.Setenv("PROMETHEUS_QUERY_URL", server.URL)
	prometheusDashboardQueries.Lock()
	oldCache, oldClock := prometheusDashboardQueries.cache, prometheusDashboardQueries.now
	prometheusDashboardQueries.cache = make(map[string]*GlobalLiveDashboard)
	prometheusDashboardQueries.now = func() time.Time { return time.Unix(1800000000, 0) }
	prometheusDashboardQueries.Unlock()
	t.Cleanup(func() {
		prometheusDashboardQueries.Lock()
		prometheusDashboardQueries.cache = oldCache
		prometheusDashboardQueries.now = oldClock
		prometheusDashboardQueries.Unlock()
	})
	return server
}

func TestNativeDashboardMonitoringHistoryAndIntervalStats(t *testing.T) {
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	start := end - 900
	var calls atomic.Int32
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !assert.NoError(t, r.ParseForm()) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		expression := r.Form.Get("query")
		assert.Contains(t, expression, `node=~"ran-us2"`)
		kind := "vector"
		rows := []map[string]any{}
		if r.URL.Path == "/api/v1/query" {
			assert.Contains(t, expression, `histogram_quantile(0.95,sum by (le)(increase(`)
			assert.Contains(t, expression, `[900s]`)
			assert.Contains(t, expression, `sum(rate(new_api_tokens_total{`)
			assert.Contains(t, expression, `direction="output"`)
			assert.NotContains(t, expression, "generation_seconds", "throughput adds concurrent outputs per wall-clock second")
			assert.Contains(t, expression, `on(job,instance,node,slot) group_left() (`)
			assert.Contains(t, expression, `last_over_time(new_api_quota_per_usd{`)
			assert.Contains(t, expression, `new_api_usd_to_cny{job="new_api_home"`)
			for i, value := range []string{"0", "20240", "7448.5", "-0.25"} {
				rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": fmt.Sprintf("q%d", i)}, "value": []any{end - 1, value}})
			}
			rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q5"}, "value": []any{end - 1, "4"}})
		} else {
			kind = "matrix"
			assert.Equal(t, strconv.FormatInt(start, 10), r.Form.Get("start"))
			assert.Equal(t, "5", r.Form.Get("step"))
			assert.Contains(t, expression, `sum by (node)(rate(new_api_requests_total{`)
			assert.Contains(t, expression, `[20s]`)
			rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q4", "node": "ran-us2", "instance": "private-address"}, "values": [][]any{{start, "7.87"}, {start + 5, "NaN"}, {start + 10, "0"}, {end - 5, "8"}}})
		}
		body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": rows}})
		if assert.NoError(t, err) {
			_, _ = w.Write(body)
		}
	})
	query := model.DashboardQuery{From: start * 1000, To: end * 1000, IntervalMS: 5000}
	for i, name := range []string{"monitor_active_requests", "monitor_latency_p95_ms", "monitor_output_tps", "monitor_billed_cny", "monitor_requests_rate", "monitor_billing_cny_per_minute"} {
		target := model.DashboardTarget{RefID: fmt.Sprintf("p%d", i), Metric: name, Instant: i != 4, Filters: model.DashboardFilters{Nodes: []string{"ran-us2"}}}
		if i == 4 {
			target.GroupBy = "node"
		}
		query.Queries = append(query.Queries, target)
	}
	result, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	assert.EqualValues(t, 2, calls.Load(), "one range and one instant read serve the entire dashboard")
	require.Len(t, result.Series, 6)
	byRef := map[string]model.DashboardSeries{}
	for _, series := range result.Series {
		byRef[series.RefID] = series
	}
	for i, value := range []float64{0, 20240, 7448.5, -0.25} {
		points := byRef[fmt.Sprintf("p%d", i)].Points
		require.Len(t, points, 1)
		assert.Equal(t, query.To-1, points[0].Ts, "instant samples remain inside the exclusive query window")
		require.NotNil(t, points[0].Value)
		assert.Equal(t, value, *points[0].Value, "zero is real data; signed billing adjustments are not discarded")
	}
	require.Len(t, byRef["p5"].Points, 1)
	require.NotNil(t, byRef["p5"].Points[0].Value)
	assert.Equal(t, 4.0, *byRef["p5"].Points[0].Value)
	rangeSeries := byRef["p4"]
	assert.Equal(t, map[string]string{"node": "ran-us2"}, rangeSeries.Labels)
	require.Len(t, rangeSeries.Points, 180)
	assert.Equal(t, 7.87, *rangeSeries.Points[0].Value)
	assert.Nil(t, rangeSeries.Points[1].Value, "absent samples break the curve instead of bridging the gap")
	assert.Zero(t, *rangeSeries.Points[2].Value)
	for _, coverage := range result.Coverage {
		assert.Equal(t, "prometheus", coverage.Source)
		if coverage.RefID == "p5" {
			assert.Equal(t, "suffix:¥/min", coverage.Unit, "billing rate unit follows the amount on axes and tooltips")
		} else if coverage.RefID == "p3" {
			assert.Equal(t, "currency:financial:¥", coverage.Unit)
		}
		if coverage.RefID != "p4" {
			assert.Zero(t, coverage.ObservedFrom, "an evaluation timestamp cannot prove a sampling window")
			assert.Zero(t, coverage.ObservedUntil)
		} else {
			assert.Less(t, coverage.ObservedFrom, coverage.ObservedUntil)
		}
	}
}

func TestDashboardNetThroughput(t *testing.T) {
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !assert.NoError(t, r.ParseForm()) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		expression := r.Form.Get("query")
		assert.Contains(t, expression, `direction="input"`)
		assert.Contains(t, expression, `kind=~"read|write"`)
		assert.Contains(t, expression, `direction="output"`)
		assert.Contains(t, expression, `channel=~"2"`)
		assert.Contains(t, expression, `[20s]`)
		assert.NotContains(t, expression, "private-user")
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[
			{"metric":{"dashboard_ref":"q0","model":"m1"},"values":[[%d,"0"]]},
			{"metric":{"dashboard_ref":"q1","node":"ran-us2"},"values":[[%d,"5"]]}
		]}}`, end-5, end-5)
	})
	query := model.DashboardQuery{From: (end - 60) * 1000, To: end * 1000, IntervalMS: 5000, Queries: []model.DashboardTarget{
		{RefID: "in", Metric: "monitor_net_input_tps", GroupBy: "model", Filters: model.DashboardFilters{Channels: []int{2}}},
		{RefID: "out", Metric: "monitor_net_output_tps", GroupBy: "node"},
		{RefID: "user", Metric: "monitor_net_input_tps", Filters: model.DashboardFilters{Users: []string{"private-user"}}},
	}}
	result, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	require.Len(t, result.Series, 3)
	for _, series := range result.Series {
		require.NotEmpty(t, series.Points)
		last := series.Points[len(series.Points)-1]
		switch series.RefID {
		case "in":
			assert.Equal(t, "m1", series.Labels["model"])
			require.NotNil(t, last.Value)
			assert.Zero(t, *last.Value, "a fully cached window is a measured zero")
		case "out":
			assert.Equal(t, "ran-us2", series.Labels["node"])
			require.NotNil(t, last.Value)
			assert.Equal(t, 5.0, *last.Value)
		case "user":
			assert.Nil(t, last.Value, "no global fallback for a user selection")
		}
	}
	for _, c := range result.Coverage {
		if c.RefID == "user" {
			assert.Equal(t, "monitoring_dimensions_unavailable", c.Reason)
		} else {
			assert.Equal(t, "count:tok/s", c.Unit)
		}
	}
}

func TestDashboardNetThroughputPromQL(t *testing.T) {
	tool := os.Getenv("TEST_NET_TPS_PROMTOOL")
	if tool == "" {
		t.Skip("set TEST_NET_TPS_PROMTOOL to the promtool binary")
	}
	input := model.DashboardTarget{Metric: "monitor_net_input_tps"}
	total, _ := dashboardMonitoringExpression(input, 20, 20)
	input.GroupBy = "model"
	models, _ := dashboardMonitoringExpression(input, 20, 20)
	output, _ := dashboardMonitoringExpression(model.DashboardTarget{Metric: "monitor_net_output_tps"}, 20, 20)
	byNode, _ := dashboardMonitoringExpression(model.DashboardTarget{Metric: "monitor_requests_rate", GroupBy: "node"}, 20, 20)
	overall, _ := dashboardMonitoringExpression(model.DashboardTarget{Metric: "monitor_requests_rate"}, 20, 20)
	long, _ := dashboardMonitoringExpression(model.DashboardTarget{Metric: "monitor_requests_rate"}, 60, 60)
	// Model A has two write TTLs, B has overlapping cache counts, C has no
	// cache series. B must not reduce the effective input on A or C.
	rules := fmt.Sprintf(`evaluation_interval: 5s
fuzzy_compare: true
tests:
- interval: 5s
  input_series:
  - {series: 'new_api_tokens_total{node="a",slot="blue",model="A",direction="input"}', values: '0+500x4'}
  - {series: 'new_api_tokens_total{node="a",slot="blue",model="A",direction="output"}', values: '0+15x4'}
  - {series: 'new_api_cache_tokens_total{node="a",slot="blue",model="A",kind="read"}', values: '0+200x4'}
  - {series: 'new_api_cache_tokens_total{node="a",slot="blue",model="A",kind="write",ttl="5m"}', values: '0+100x4'}
  - {series: 'new_api_cache_tokens_total{node="a",slot="blue",model="A",kind="write",ttl="1h"}', values: '0+50x4'}
  - {series: 'new_api_tokens_total{node="a",slot="blue",model="B",direction="input"}', values: '0+5x4'}
  - {series: 'new_api_cache_tokens_total{node="a",slot="blue",model="B",kind="read"}', values: '0+15x4'}
  - {series: 'new_api_tokens_total{node="b",slot="green",model="C",direction="input"}', values: '0+50x4'}
  - {series: 'new_api_tokens_total{node="b",slot="green",model="C",direction="output"}', values: '0+10x4'}
  promql_expr_test:
  - expr: %q
    eval_time: 20s
    exp_samples: [{labels: '{}', value: 40}]
  - expr: %q
    eval_time: 20s
    exp_samples:
    - {labels: '{model="A"}', value: 30}
    - {labels: '{model="B"}', value: 0}
    - {labels: '{model="C"}', value: 10}
  - expr: %q
    eval_time: 20s
    exp_samples: [{labels: '{}', value: 5}]
# Test a reused exporter address and a different, genuinely busy instance.
- interval: 5s
  input_series:
  - {series: 'process_start_time_seconds{node="edge",slot="green"}', values: '100 101 101 101 100 100 100 100'}
  - {series: 'new_api_requests_total{node="edge",slot="green",model="A"}', values: '977250 8 58 108 977350 977400 977450 977500'}
  - {series: 'process_start_time_seconds{node="busy",slot="blue"}', values: '10+0x7'}
  - {series: 'new_api_requests_total{node="busy",slot="blue",model="A"}', values: '100+300000x7'}
  promql_expr_test:
  - expr: %q
    eval_time: 20s
    exp_samples:
    - {labels: '{node="busy"}', value: 60000}
    - {labels: '{node="edge"}', value: 10}
  - expr: %q
    eval_time: 25s
    exp_samples: [{labels: '{}', value: 60010}]
- interval: 5s
  input_series:
  - {series: 'process_start_time_seconds{node="edge",slot="green"}', values: '200+0x5 100+0x6'}
  - {series: 'new_api_requests_total{node="edge",slot="green",model="A"}', values: '700+50x5 900000+50x6'}
  promql_expr_test:
  - expr: %q
    eval_time: 60s
    # Eleven same-process samples contribute, one mixed sample is unknown.
    exp_samples: [{labels: '{}', value: 9.166666666666666}]
`, total, models, output, byNode, overall, long)
	path := filepath.Join(t.TempDir(), "throughput.yml")
	require.NoError(t, os.WriteFile(path, []byte(rules), 0o600))
	logs, err := exec.CommandContext(t.Context(), tool, "test", "rules", path).CombinedOutput()
	require.NoError(t, err, "%s", logs)
}

func TestNativeDashboardMonitoringBatchIsolation(t *testing.T) {
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	query := model.DashboardQuery{From: (end - 900) * 1000, To: end * 1000, IntervalMS: 5000}
	for i := range 26 {
		query.Queries = append(query.Queries, model.DashboardTarget{RefID: fmt.Sprintf("p%d", i), Metric: "monitor_requests_rate", Instant: i == 25})
	}
	type batchCase struct {
		name                  string
		seconds               int64
		slots, parallel, size int
	}
	checkBatch := func(t *testing.T, tc batchCase) {
		original := prometheusDashboardQueries.httpSlots
		prometheusDashboardQueries.httpSlots = make(chan struct{}, tc.slots)
		t.Cleanup(func() { prometheusDashboardQueries.httpSlots = original })
		window := query
		window.From = (end - tc.seconds) * 1000
		started := make(chan struct{}, len(query.Queries))
		release := make(chan struct{})
		var released sync.Once
		defer released.Do(func() { close(release) })
		var calls, active atomic.Int32
		var excessiveConcurrency atomic.Bool
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if active.Add(1) > int32(tc.parallel) {
				excessiveConcurrency.Store(true)
			}
			defer active.Add(-1)
			started <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			expression := r.Form.Get("query")
			instant := r.URL.Path == "/api/v1/query"
			if !instant {
				assert.LessOrEqual(t, strings.Count(expression, `"dashboard_ref",`), tc.size)
			}
			if strings.Contains(expression, `"dashboard_ref","q8"`) {
				w.WriteHeader(http.StatusServiceUnavailable)
				_, _ = io.WriteString(w, `{"status":"error","errorType":"timeout","error":"query timed out in expression evaluation"}`)
				return
			}
			rows := []map[string]any{}
			for i, target := range query.Queries {
				key := fmt.Sprintf("q%d", i)
				if target.Instant != instant || !strings.Contains(expression, `"dashboard_ref","`+key+`"`) {
					continue
				}
				row := map[string]any{"metric": map[string]string{"dashboard_ref": key}}
				value := strconv.Itoa(i + 1)
				if instant {
					row["value"] = []any{end - 1, value}
				} else {
					start, err := strconv.ParseInt(r.Form.Get("start"), 10, 64)
					if !assert.NoError(t, err) {
						return
					}
					step, err := strconv.ParseInt(r.Form.Get("step"), 10, 64)
					if !assert.NoError(t, err) || !assert.Positive(t, step) {
						return
					}
					first := start + (window.From/1000-start+step-1)/step*step
					last := start + (end-1-start)/step*step
					row["values"] = [][]any{{first, value}, {last, value}}
				}
				rows = append(rows, row)
			}
			resultType := "matrix"
			if instant {
				resultType = "vector"
			}
			body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": rows}})
			if assert.NoError(t, err) {
				_, _ = w.Write(body)
			}
		})
		type outcome struct {
			result *model.DashboardQueryResult
			err    error
		}
		finished := make(chan outcome, 1)
		go func() {
			result, err := QueryDashboardCompleteData(t.Context(), window)
			finished <- outcome{result, err}
		}()
		for range tc.parallel {
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("monitoring reads did not start")
			}
		}
		released.Do(func() { close(release) })
		var observed outcome
		select {
		case observed = <-finished:
		case <-time.After(5 * time.Second):
			t.Fatal("monitoring reads did not finish")
		}
		require.NoError(t, observed.err)
		assert.EqualValues(t, 1+(25+tc.size-1)/tc.size, calls.Load(), "one instant batch plus bounded range batches")
		assert.False(t, excessiveConcurrency.Load(), "panels share the monitoring read budget")
		require.Len(t, observed.result.Series, 26)
		coverage := map[string]model.DashboardCoverage{}
		for _, item := range observed.result.Coverage {
			coverage[item.RefID] = item
		}
		for _, series := range observed.result.Series {
			index, err := strconv.Atoi(strings.TrimPrefix(series.RefID, "p"))
			require.NoError(t, err)
			require.NotEmpty(t, series.Points)
			if index >= 8 && index < 8+tc.size {
				assert.Nil(t, series.Points[0].Value)
				assert.Equal(t, "monitoring_source_unavailable", coverage[series.RefID].Reason)
				continue
			}
			require.NotNil(t, series.Points[0].Value)
			assert.Equal(t, float64(index+1), *series.Points[0].Value)
			assert.Equal(t, "ok", coverage[series.RefID].Status)
		}
	}
	for _, tc := range []batchCase{
		{"short window", 900, 4, 2, 8},
		{"full day on small host", 86400, 2, 2, 2},
		{"full day on larger host", 86400, 4, 4, 2},
		{"full day keeps room for history", 86400, 8, 4, 2},
	} {
		t.Run("failed range batch preserves other ranges and instant/"+tc.name, func(t *testing.T) {
			checkBatch(t, tc)
		})
	}
	t.Run("cancellation does not start queued batches", func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		started := make(chan struct{}, len(query.Queries))
		var calls atomic.Int32
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			started <- struct{}{}
			<-r.Context().Done()
		})
		finished := make(chan error, 1)
		go func() {
			_, err := QueryDashboardCompleteData(ctx, query)
			finished <- err
		}()
		for range 2 {
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("monitoring reads did not start")
			}
		}
		cancel()
		select {
		case err := <-finished:
			require.ErrorIs(t, err, context.Canceled)
		case <-time.After(5 * time.Second):
			t.Fatal("canceled monitoring reads did not finish")
		}
		assert.EqualValues(t, 2, calls.Load(), "cancellation must not send any queued Prometheus request")
	})
}

func TestNativeDashboardMonitoringScopesAndMissingData(t *testing.T) {
	end := time.Now().Add(-time.Minute).Unix() * 1000
	for _, test := range []struct {
		name      string
		filter    model.DashboardFilters
		group     string
		status    int
		body      string
		wantCalls int
		reason    string
	}{
		{"user scope", model.DashboardFilters{Users: []string{"openlux"}}, "", 200, "", 0, "monitoring_dimensions_unavailable"},
		{"group scope", model.DashboardFilters{}, "group", 200, "", 0, "monitoring_dimensions_unavailable"},
		{"backend failure", model.DashboardFilters{}, "", 503, `private failure details`, 1, "monitoring_source_unavailable"},
		{"no measurements", model.DashboardFilters{}, "", 200, `{"status":"success","data":{"resultType":"vector","result":[]}}`, 1, "monitoring_no_samples"},
	} {
		t.Run(test.name, func(t *testing.T) {
			var calls atomic.Int32
			usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(test.status)
				_, _ = io.WriteString(w, test.body)
			})
			result, err := QueryDashboardCompleteData(t.Context(), model.DashboardQuery{From: end - 900000, To: end, IntervalMS: 5000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "monitor_success_rate", Instant: true, Filters: test.filter, GroupBy: test.group}}})
			require.NoError(t, err)
			assert.EqualValues(t, test.wantCalls, calls.Load(), "unsupported dimensions must never silently query global data")
			require.Len(t, result.Series, 1)
			require.Len(t, result.Series[0].Points, 1)
			assert.Nil(t, result.Series[0].Points[0].Value)
			require.Len(t, result.Coverage, 1)
			assert.Equal(t, test.reason, result.Coverage[0].Reason)
		})
	}
	t.Run("literal model and no implicit node labels", func(t *testing.T) {
		modelName := `a.*"} or vector(99) #`
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(400)
				return
			}
			expression := r.Form.Get("query")
			assert.Contains(t, expression, `sum by (model)(rate(`)
			assert.NotContains(t, expression, `by (node`)
			assert.Contains(t, expression, `model=~"a\\.\\*\"`)
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
		})
		_, err := QueryDashboardCompleteData(t.Context(), model.DashboardQuery{From: end - 900000, To: end, IntervalMS: 5000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "monitor_output_tps", Instant: true, GroupBy: "model", Filters: model.DashboardFilters{Models: []string{modelName}}}}})
		require.NoError(t, err)
	})
	t.Run("short selected interval is not expanded", func(t *testing.T) {
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(400)
				return
			}
			assert.Contains(t, r.Form.Get("query"), `[5s]`)
			assert.NotContains(t, r.Form.Get("query"), `[20s]`)
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
		})
		result, err := QueryDashboardCompleteData(t.Context(), model.DashboardQuery{From: end - 5000, To: end, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "monitor_input_tokens", Instant: true}}})
		require.NoError(t, err)
		assert.Nil(t, result.Series[0].Points[0].Value, "insufficient samples remain unknown instead of borrowing traffic from outside the range")
	})
}

func TestDashboardMonitoringRangeReuse(t *testing.T) {
	now := time.Now().Add(-time.Hour).Truncate(time.Minute).Add(30 * time.Second)
	dashboardRanges.Lock()
	oldEntries, oldBytes, oldClock := dashboardRanges.entries, dashboardRanges.bytes, dashboardRanges.now
	dashboardRanges.entries, dashboardRanges.bytes = make(map[dashboardRangeKey]dashboardRangeEntry), 0
	dashboardRanges.now = func() time.Time { return now }
	dashboardRanges.Unlock()
	t.Cleanup(func() {
		dashboardRanges.Lock()
		dashboardRanges.entries, dashboardRanges.bytes, dashboardRanges.now = oldEntries, oldBytes, oldClock
		dashboardRanges.Unlock()
	})
	var ranges, instant, fine atomic.Int32
	server := usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !assert.NoError(t, r.ParseForm()) {
			return
		}
		expr := r.Form.Get("query")
		if r.URL.Path == "/api/v1/query" {
			if strings.Contains(expr, ":5s]") {
				fine.Add(1)
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
			} else {
				instant.Add(1)
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[]}}`)
			}
			return
		}
		n := ranges.Add(1)
		switch expr {
		case "failure":
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		case "empty":
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
			return
		}
		last, _ := strconv.ParseInt(r.Form.Get("end"), 10, 64)
		start, _ := strconv.ParseInt(r.Form.Get("start"), 10, 64)
		step, _ := strconv.ParseInt(r.Form.Get("step"), 10, 64)
		last -= (last - start) % step
		value := strconv.Itoa(int(n))
		if expr == "missing" {
			value = "NaN"
		}
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"dashboard_ref":"q0"},"values":[[%d,"%s"]]}]}}`, last, value)
	})
	query := model.DashboardQuery{From: now.Add(-4 * time.Hour).UnixMilli(), To: now.UnixMilli(), IntervalMS: 60000, Queries: []model.DashboardTarget{
		{RefID: "rate", Metric: "monitor_requests_rate"}, {RefID: "fine", Metric: "monitor_active_requests"}, {RefID: "instant", Metric: "monitor_active_requests", Instant: true},
	}}
	first, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	require.NotEmpty(t, first.Series)
	query.From += 5000
	query.To += 5000
	query.Queries[0].RefID = "new_rate"
	reused, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	assert.EqualValues(t, 1, ranges.Load(), "one settled range grid serves two rolling windows")
	assert.EqualValues(t, 2, instant.Load(), "instant cards must be live")
	assert.EqualValues(t, 2, fine.Load(), "five-second peaks must be live")
	require.NotEmpty(t, reused.Series)
	assert.Equal(t, "new_rate", reused.Series[0].RefID)
	assert.Equal(t, first.Series[0].Points, reused.Series[0].Points)
	query.From++
	for range 2 {
		_, err = QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
	}
	assert.EqualValues(t, 3, ranges.Load(), "shorter windows bypass reuse")

	start := now.Add(-6 * time.Hour).Truncate(time.Minute).Unix()
	end := now.Truncate(time.Minute).Unix() + 5
	read := func(base, expr string, from, to, step int64) {
		t.Helper()
		_, err := queryDashboardRange(t.Context(), base, expr, from, to, step)
		if expr == "failure" {
			require.Error(t, err)
		} else {
			require.NoError(t, err)
		}
	}
	read(server.URL, "by-node", start, end, 60)
	read(server.URL, "by-node", start, end+2, 60)
	assert.EqualValues(t, 4, ranges.Load())
	read(server.URL, "by-model", start, end, 60)
	read(server.URL+"/other", "by-node", start, end, 60)
	read(server.URL, "by-node", start+60, end, 60)
	read(server.URL, "by-node", start, end-60, 60)
	read(server.URL, "by-node", start, end, 30)
	read(server.URL, "billing @ end()", start, end, 60)
	read(server.URL, "billing @ end()", start, end+2, 60)
	assert.EqualValues(t, 11, ranges.Load(), "endpoint, expression, boundaries, step and explicit end are isolated")
	for range 2 {
		read(server.URL, "failure", start, end, 60)
		read(server.URL, "empty", start, end, 60)
		read(server.URL, "missing", start, end, 60)
		read(server.URL, "fresh", start, now.Unix(), 5)
	}
	assert.EqualValues(t, 19, ranges.Load(), "errors, empty data and fresh evaluations are not memoized")
	now = now.Add(20 * time.Second)
	read(server.URL, "by-node", start, end, 60)
	assert.EqualValues(t, 20, ranges.Load(), "the grid expires even when its end is unchanged")
	// Simulate one full retained entry without allocating a large response.
	dashboardRanges.Lock()
	for key, entry := range dashboardRanges.entries {
		entry.bytes = 16 << 20
		dashboardRanges.entries[key] = entry
		dashboardRanges.bytes = entry.bytes
	}
	dashboardRanges.Unlock()
	read(server.URL, "different", start, end, 60)
	read(server.URL, "by-node", start, end, 60)
	assert.EqualValues(t, 22, ranges.Load(), "a full cache evicts its old grid before keeping a new one")
	// Fill a complete generation under distinct filters. A new window must
	// displace the oldest one while the latest window remains available.
	for i := range 32 {
		now = now.Add(time.Millisecond)
		read(server.URL, fmt.Sprintf("model-%d", i), start, end, 60)
	}
	calls := ranges.Load()
	read(server.URL, "model-31", start, end, 60)
	assert.Equal(t, calls, ranges.Load())
	read(server.URL, "by-node", start, end, 60)
	assert.Equal(t, calls+1, ranges.Load())
}

func useDashboardHistoryFixture(t *testing.T, now time.Time) func(time.Duration) {
	t.Helper()
	dashboardHistory.worker.Wait()
	dashboardHistory.Lock()
	oldEntries, oldQueue, oldBytes, oldClock := dashboardHistory.entries, dashboardHistory.queue, dashboardHistory.bytes, dashboardHistory.now
	dashboardHistory.entries, dashboardHistory.queue, dashboardHistory.bytes = make(map[[32]byte]*dashboardHistoryEntry), nil, 0
	dashboardHistory.now = func() time.Time { return now }
	dashboardHistory.Unlock()
	t.Cleanup(func() {
		dashboardHistory.worker.Wait()
		dashboardHistory.Lock()
		dashboardHistory.entries, dashboardHistory.queue, dashboardHistory.bytes, dashboardHistory.now = oldEntries, oldQueue, oldBytes, oldClock
		dashboardHistory.Unlock()
	})
	return func(delta time.Duration) {
		dashboardHistory.Lock()
		now = now.Add(delta)
		dashboardHistory.Unlock()
	}
}

func TestNativeDashboardHistorySnapshots(t *testing.T) {
	checkProgress := func(t *testing.T, slots int) {
		original := prometheusDashboardQueries.httpSlots
		prometheusDashboardQueries.httpSlots = make(chan struct{}, slots)
		t.Cleanup(func() { prometheusDashboardQueries.httpSlots = original })
		now := time.Now().Add(-2 * time.Minute).Truncate(time.Minute).Add(20 * time.Second)
		advance := useDashboardHistoryFixture(t, now)
		initial, refresh := make(chan struct{}), make(chan struct{})
		var releaseInitial, releaseRefresh sync.Once
		defer releaseInitial.Do(func() { close(initial) })
		defer releaseRefresh.Do(func() { close(refresh) })
		started := make(chan struct{}, 4)
		var historicalCalls atomic.Int32
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if !assert.NoError(t, r.ParseForm()) {
				return
			}
			expression := r.Form.Get("query")
			isHistory := r.URL.Path == "/api/v1/query_range" || strings.Contains(expression, "histogram_quantile")
			if isHistory {
				call := historicalCalls.Add(1)
				started <- struct{}{}
				gate := initial
				if call > 2 {
					gate = refresh
				}
				select {
				case <-gate:
				case <-r.Context().Done():
					return
				}
			}
			kind := "vector"
			row := map[string]any{"metric": map[string]string{"dashboard_ref": "q0"}, "value": []any{now.Unix(), "3"}}
			if strings.Contains(expression, "histogram_quantile") {
				assert.Contains(t, expression, "[604800s]", "whole-window percentile is not an average of shorter percentiles")
				assert.Equal(t, 1, strings.Count(expression, `"dashboard_ref",`))
				row = map[string]any{"metric": map[string]string{"dashboard_ref": "q1"}, "value": []any{now.Unix(), "9.5"}}
			} else if r.URL.Path == "/api/v1/query_range" {
				kind = "matrix"
				end, err := strconv.ParseInt(r.Form.Get("end"), 10, 64)
				require.NoError(t, err)
				step, err := strconv.ParseInt(r.Form.Get("step"), 10, 64)
				require.NoError(t, err)
				row = map[string]any{"metric": map[string]string{"dashboard_ref": "q2"}, "values": [][]any{{end / step * step, "12"}}}
			}
			body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": []any{row}}})
			if assert.NoError(t, err) {
				_, _ = w.Write(body)
			}
		})
		rolling := true
		query := model.DashboardQuery{From: now.Add(-7 * 24 * time.Hour).UnixMilli(), To: now.UnixMilli(), Rolling: &rolling, IntervalMS: 5000, Queries: []model.DashboardTarget{
			{RefID: "current", Metric: "monitor_active_requests", Instant: true},
			{RefID: "p95", Metric: "monitor_latency_p95_ms", Instant: true},
			{RefID: "throughput", Metric: "monitor_output_tps"},
		}}
		first, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		for _, coverage := range first.Coverage {
			if coverage.RefID != "current" {
				assert.Equal(t, "monitoring_history_preparing", coverage.Reason)
			}
		}
		for range slots / 2 {
			select {
			case <-started:
			case <-time.After(2 * time.Second):
				t.Fatal("history read did not start")
			}
		}
		again, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		assert.EqualValues(t, slots/2, historicalCalls.Load(), "independent reads share the history budget without duplicate work")
		for _, series := range again.Series {
			if series.RefID == "current" {
				require.NotNil(t, series.Points[0].Value)
				assert.Equal(t, 3.0, *series.Points[0].Value)
			}
		}
		releaseInitial.Do(func() { close(initial) })
		dashboardHistory.worker.Wait()
		ready, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		snapshotTo := now.Truncate(time.Minute).UnixMilli()
		for _, coverage := range ready.Coverage {
			if coverage.RefID == "current" {
				assert.Zero(t, coverage.SnapshotTo)
				continue
			}
			assert.Equal(t, snapshotTo, coverage.SnapshotTo)
			assert.Equal(t, snapshotTo-7*24*3600*1000, coverage.SnapshotFrom)
			assert.Equal(t, now.UnixMilli(), coverage.SnapshotComputedAt)
		}
		advance(61 * time.Second)
		query.From, query.To = query.From+61000, query.To+61000
		old, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		for _, series := range old.Series {
			if series.RefID == "p95" {
				require.NotNil(t, series.Points[0].Value)
				assert.Equal(t, snapshotTo-1, series.Points[0].Ts)
			}
		}
		advance(61 * time.Second)
		query.From, query.To = query.From+61000, query.To+61000
		stale, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		for _, series := range stale.Series {
			if series.RefID == "p95" {
				assert.Nil(t, series.Points[0].Value, "over-age snapshots are not shown as current")
			}
		}
		releaseRefresh.Do(func() { close(refresh) })
		dashboardHistory.worker.Wait()
		_, err = QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		assert.EqualValues(t, 4, historicalCalls.Load(), "completion has a cooldown instead of immediately chasing another minute")
	}
	for _, slots := range []int{2, 4} {
		t.Run(fmt.Sprintf("progressive snapshots preserve their time and leave current queries available/%d slots", slots), func(t *testing.T) {
			checkProgress(t, slots)
		})
	}
	for _, tc := range []struct {
		name           string
		rolling        bool
		refresh, limit time.Duration
	}{
		{"rolling", true, time.Minute, 2 * time.Minute},
		{"fixed", false, 10 * time.Minute, 11 * time.Minute},
	} {
		t.Run(tc.name+" failed refresh preserves qualified snapshot", func(t *testing.T) {
			now := time.Now().Add(-time.Hour).Truncate(time.Minute)
			advance := useDashboardHistoryFixture(t, now)
			var fail atomic.Bool
			usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
				if fail.Load() {
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"dashboard_ref":"q0"},"value":[1,"7.25"]}]}}`)
			})
			query := model.DashboardQuery{From: now.Add(-7 * 24 * time.Hour).UnixMilli(), To: now.UnixMilli(), IntervalMS: 5000, Rolling: &tc.rolling,
				Queries: []model.DashboardTarget{{RefID: "p95", Metric: "monitor_latency_p95_ms", Instant: true}}}
			read := func(delta time.Duration) *model.DashboardQueryResult {
				t.Helper()
				advance(delta)
				if tc.rolling {
					query.From += delta.Milliseconds()
					query.To += delta.Milliseconds()
				}
				result, err := QueryDashboardCompleteData(t.Context(), query)
				dashboardHistory.worker.Wait()
				require.NoError(t, err)
				require.Len(t, result.Coverage, 1)
				require.Len(t, result.Series, 1)
				require.Len(t, result.Series[0].Points, 1)
				return result
			}
			assert.Equal(t, "monitoring_history_preparing", read(0).Coverage[0].Reason)
			initial := read(0)
			require.Equal(t, "ok", initial.Coverage[0].Status)
			fail.Store(true)
			read(tc.refresh)
			for _, delta := range []time.Duration{0, tc.limit - tc.refresh} {
				stale := read(delta)
				assert.Equal(t, "partial", stale.Coverage[0].Status)
				assert.Equal(t, "monitoring_history_snapshot", stale.Coverage[0].Reason)
				assert.Equal(t, initial.Coverage[0].SnapshotFrom, stale.Coverage[0].SnapshotFrom)
				assert.Equal(t, initial.Coverage[0].SnapshotTo, stale.Coverage[0].SnapshotTo)
				assert.Equal(t, initial.Coverage[0].SnapshotComputedAt, stale.Coverage[0].SnapshotComputedAt)
				assert.Equal(t, initial.Series, stale.Series, "failed retries cannot move measurements to the new end")
			}
			expired := read(time.Millisecond)
			assert.Equal(t, "monitoring_source_unavailable", expired.Coverage[0].Reason)
			assert.Nil(t, expired.Series[0].Points[0].Value)
			fail.Store(false)
			read(16 * time.Second)
			recovered := read(0)
			assert.Equal(t, "ok", recovered.Coverage[0].Status)
			assert.Greater(t, recovered.Coverage[0].SnapshotComputedAt, initial.Coverage[0].SnapshotComputedAt)
		})
	}
	t.Run("fixed windows retries cancellation and byte-pressure eviction", func(t *testing.T) {
		now := time.Now().Truncate(time.Second)
		advance := useDashboardHistoryFixture(t, now)
		var calls atomic.Int32
		server := usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if !assert.NoError(t, r.ParseForm()) {
				return
			}
			if r.Form.Get("query") == "failure" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":[1,"0"]}]}}`)
		})
		query := model.DashboardQuery{From: now.Add(-7*24*time.Hour - 20*time.Second).UnixMilli(), To: now.Add(-20 * time.Second).UnixMilli()}
		_, _, _, err := queryDashboardHistory(t.Context(), server.URL, "success", query, 0, 0)
		require.ErrorIs(t, err, errDashboardHistoryPreparing)
		dashboardHistory.worker.Wait()
		series, snapshot, stale, err := queryDashboardHistory(t.Context(), server.URL, "success", query, 0, 0)
		require.NoError(t, err)
		assert.False(t, stale)
		require.Len(t, series, 1)
		assert.Equal(t, [3]int64{query.From, query.To, now.UnixMilli()}, snapshot)
		assert.EqualValues(t, 1, calls.Load())
		advance(time.Minute)
		_, laterSnapshot, _, err := queryDashboardHistory(t.Context(), server.URL, "success", query, 0, 0)
		require.NoError(t, err)
		assert.Equal(t, snapshot, laterSnapshot, "an absolute end close to now stays exact across minute boundaries")
		assert.EqualValues(t, 1, calls.Load())
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		_, _, _, err = queryDashboardHistory(canceled, server.URL, "never_started", query, 0, 0)
		require.ErrorIs(t, err, context.Canceled)
		_, _, _, err = queryDashboardHistory(t.Context(), server.URL, "failure", query, 0, 0)
		require.ErrorIs(t, err, errDashboardHistoryPreparing)
		dashboardHistory.worker.Wait()
		_, _, _, err = queryDashboardHistory(t.Context(), server.URL, "failure", query, 0, 0)
		require.ErrorIs(t, err, ErrGlobalMonitoringUnavailable)
		assert.EqualValues(t, 2, calls.Load(), "failure cooldown prevents repeated network work")
		advance(16 * time.Second)
		_, _, _, _ = queryDashboardHistory(t.Context(), server.URL, "failure", query, 0, 0)
		dashboardHistory.worker.Wait()
		assert.EqualValues(t, 3, calls.Load())
		// Model a full retained cache without allocating megabytes of fixtures.
		dashboardHistory.Lock()
		for _, entry := range dashboardHistory.entries {
			if entry.err == nil {
				entry.bytes = 16 << 20
				dashboardHistory.bytes = entry.bytes
			}
		}
		dashboardHistory.Unlock()
		_, _, _, _ = queryDashboardHistory(t.Context(), server.URL, "new_scope", query, 0, 0)
		dashboardHistory.worker.Wait()
		_, _, _, err = queryDashboardHistory(t.Context(), server.URL, "new_scope", query, 0, 0)
		require.NoError(t, err, "byte pressure evicts old ready entries before the item-count cap")
	})
}

func TestNativeDashboardContainerResources(t *testing.T) {
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"resource-source","nodes":["home","us2"],"log_local_node":"home"}`)
	t.Setenv("DASHBOARD_METRIC_NODES", "")
	oldNode := common.NodeName
	common.NodeName = "home"
	t.Cleanup(func() { common.NodeName = oldNode })
	end := time.Now().Add(-time.Minute).UnixMilli()
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !assert.NoError(t, r.ParseForm()) {
			return
		}
		expression := r.Form.Get("query")
		assert.Contains(t, expression, `job="new_api_node_network"`)
		assert.Contains(t, expression, `node=~"home|us2"`)
		assert.Contains(t, expression, "new_api_container_cpu_ready")
		assert.Contains(t, expression, "new_api_container_collection_timestamp_seconds")
		assert.Contains(t, expression, "last_over_time(new_api_local_scrape_up{", "satellites report the scrape result from their own collectors")
		assert.Contains(t, expression, "or on(node) up{", "direct-only nodes remain visible without overriding a failed local scrape")
		assert.Contains(t, expression, " == 2)", "All uses configured node count even if a collector disappears")
		assert.NotContains(t, expression, "rate(", "CPU gauge already represents real cgroup sample deltas")
		assert.NotContains(t, expression, "process_resident_memory_bytes")
		assert.NotContains(t, expression, "heap_alloc")
		rows := []any{
			map[string]any{"metric": map[string]string{"dashboard_ref": "q0"}, "value": []any{end / 1000, "0"}},
			map[string]any{"metric": map[string]string{"dashboard_ref": "q1", "node": "home", "container": "postgres", "container_id": "private-id"}, "value": []any{end / 1000, "2048"}},
			map[string]any{"metric": map[string]string{"dashboard_ref": "q1", "node": "us2", "container": "postgres", "container_id": "other-id"}, "value": []any{end / 1000, "1024"}},
		}
		body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": rows}})
		if assert.NoError(t, err) {
			_, _ = w.Write(body)
		}
	})
	query := model.DashboardQuery{From: end - 900000, To: end, IntervalMS: 5000, Queries: []model.DashboardTarget{
		{RefID: "total", Metric: "monitor_container_cpu_cores", Instant: true},
		{RefID: "containers", Metric: "monitor_container_memory_working_set_bytes", GroupBy: "container", Instant: true},
	}}
	result, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	require.Len(t, result.Series, 3)
	assert.Zero(t, *result.Series[0].Points[0].Value)
	assert.Equal(t, map[string]string{"node": "home", "container": "postgres"}, result.Series[1].Labels)
	assert.Equal(t, map[string]string{"node": "us2", "container": "postgres"}, result.Series[2].Labels)
	t.Run("historical log owners do not block live totals", func(t *testing.T) {
		t.Setenv("DASHBOARD_BUSINESS_SOURCE", `{"id":"resource-source","nodes":["home","retired","us2"],"log_local_node":"home"}`)
		t.Setenv("DASHBOARD_METRIC_NODES", fmt.Sprintf(`[{"node":"us2","url":"https://collector.invalid","token":%q}]`, strings.Repeat("x", 32)))
		total, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, total.Series, 3)
		require.NotNil(t, total.Series[0].Points[0].Value)
		assert.Zero(t, *total.Series[0].Points[0].Value)
		owners, err := DashboardBusinessNodes()
		require.NoError(t, err)
		assert.Equal(t, []string{"home", "retired", "us2"}, owners)
		selected, _ := dashboardMonitoringExpression(model.DashboardTarget{
			Metric: "monitor_container_cpu_cores", Filters: model.DashboardFilters{Nodes: []string{"retired"}},
		}, 60, 20)
		assert.Contains(t, selected, `node=~"retired"`)
	})
	for _, target := range []model.DashboardTarget{{RefID: "bad", Metric: "monitor_requests_rate", GroupBy: "container"}, {RefID: "bad", Metric: "monitor_container_cpu_cores", GroupBy: "model"}} {
		query.Queries = []model.DashboardTarget{target}
		require.ErrorIs(t, model.ValidateDashboardQuery(&query), model.ErrDashboardInvalid)
	}
	for _, filters := range []model.DashboardFilters{{Users: []string{"alice"}}, {Groups: []string{"team"}}, {Models: []string{"model"}}, {Channels: []int{2}}} {
		expression, _ := dashboardMonitoringExpression(model.DashboardTarget{Metric: "monitor_container_cpu_cores", Filters: filters}, 60, 20)
		assert.Empty(t, expression, "unsupported scope cannot silently produce a global total")
	}
}

func TestNativeDashboardMonitoringDenseModelBudget(t *testing.T) {
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	start := end - 900
	var allFragmented atomic.Bool
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		values := [][]any{}
		for ts := start; ts < end; ts += 5 {
			value := "1"
			if ts == start+5 {
				value = "999"
			} else if ts == start+10 {
				value = "NaN"
			} else if ts == start+15 {
				value = "0"
			}
			values = append(values, []any{ts, value})
		}
		rows := []map[string]any{}
		for i := range 200 {
			rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q0", "model": fmt.Sprintf("model-%d", i)}, "values": values})
		}
		// Alternating samples and gaps cannot fit this row's equal share.
		// The other models have long, flat segments that leave room for it.
		fragmented := slices.Clone(values[:4])
		for i := 5; i < len(values); i += 2 {
			fragmented = append(fragmented, values[i])
		}
		rows[0]["values"] = fragmented
		if allFragmented.Load() {
			for _, row := range rows {
				row["values"] = fragmented
			}
		}
		rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q1", "node": "home", "slot": "main"}, "values": [][]any{{start, "1"}, {start + 5, "0"}, {start + 10, "NaN"}, {start + 15, "1"}}})
		body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": rows}})
		if assert.NoError(t, err) {
			_, _ = w.Write(body)
		}
	})
	query := model.DashboardQuery{From: start * 1000, To: end * 1000, IntervalMS: 5000, Queries: []model.DashboardTarget{
		{RefID: "A", Metric: "monitor_requests_rate", GroupBy: "model"},
		{RefID: "up", Metric: "monitor_collector_up", GroupBy: "node"},
	}}
	result, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	require.Len(t, result.Series, 201, "budgeting retains every model and collector")
	points := 0
	for _, series := range result.Series {
		points += len(series.Points)
		if series.RefID == "up" {
			var offline, gap bool
			for _, point := range series.Points {
				offline = offline || (point.Ts == (start+5)*1000 && point.Value != nil && *point.Value == 0)
				gap = gap || (point.Ts == (start+10)*1000 && point.Value == nil)
			}
			assert.True(t, offline, "a brief collector outage remains visible")
			assert.True(t, gap, "collector missing samples do not become online time")
			continue
		}
		assert.True(t, strings.HasPrefix(series.Labels["model"], "model-"))
		var peak, trough, gap bool
		for _, point := range series.Points {
			peak = peak || (point.Ts == (start+5)*1000 && point.Value != nil && *point.Value == 999)
			trough = trough || (point.Ts == (start+15)*1000 && point.Value != nil && *point.Value == 0)
			gap = gap || (point.Ts == (start+10)*1000 && point.Value == nil)
		}
		assert.True(t, peak, "an off-stride peak retains its measured timestamp and value")
		assert.True(t, trough, "an off-stride zero remains a real valley")
		assert.True(t, gap, "missing measurements still break the line between extrema")
		if series.Labels["model"] == "model-0" {
			require.Len(t, series.Points, 180)
			assert.Nil(t, series.Points[4].Value)
			assert.NotNil(t, series.Points[5].Value)
		}
	}
	assert.LessOrEqual(t, points, 35000)
	assert.Greater(t, result.Coverage[0].EffectiveIntervalMS, int64(5000))

	allFragmented.Store(true)
	partial, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	require.Len(t, partial.Coverage, 2)
	assert.Equal(t, "partial", partial.Coverage[0].Status)
	assert.Equal(t, "monitoring_partial_range", partial.Coverage[0].Reason)
	assert.NotEqual(t, "unavailable", partial.Coverage[1].Status)
	points, models := 0, 0
	for _, series := range partial.Series {
		points += len(series.Points)
		if series.RefID == "A" {
			models++
			require.Len(t, series.Points, 180)
			assert.Nil(t, series.Points[4].Value)
		}
	}
	assert.Positive(t, models)
	assert.Less(t, models, 200)
	assert.LessOrEqual(t, points, 35000)
}

func TestDashboardFinalMonitoringPreservesCompletedBatches(t *testing.T) {
	// Four 9,000-point grids must be fitted on the final render, even when
	// each progressive batch on its own could be displayed in full.
	query := model.DashboardQuery{From: 1_000_000, To: 46_000_000, IntervalMS: 5_000}
	pending := map[string]dashboardMonitoringTarget{}
	for i, ref := range []string{"rate", "latency", "late", "empty"} {
		key := fmt.Sprintf("q%d", i)
		target := model.DashboardTarget{RefID: ref, GroupBy: "node", Metric: "monitor_requests_rate"}
		if ref == "latency" {
			target.Metric = "monitor_latency_mean_ms"
		}
		pending[key] = dashboardMonitoringTarget{
			target: target, batch: i + 1,
			coverage: model.DashboardCoverage{RefID: ref, Metric: target.Metric, Source: "prometheus", Status: "ok", Reason: "prometheus_sampled"},
		}
	}
	values := [][]common.RawMessage{
		{[]byte("1000"), []byte(`"1"`)},
		{[]byte("1005"), []byte(`"999"`)},
		{[]byte("1010"), []byte(`"NaN"`)},
		{[]byte("1015"), []byte(`"0"`)},
		{[]byte("45995"), []byte(`"2"`)},
	}
	reads := []dashboardMonitoringRead{
		{instant: true},
		{series: []prometheusQuerySeries{
			{Metric: map[string]string{"dashboard_ref": "q0", "node": "home"}, Values: values},
			{Metric: map[string]string{"dashboard_ref": "q0", "node": "peer"}, Values: values},
		}},
		{series: []prometheusQuerySeries{
			{Metric: map[string]string{"dashboard_ref": "q1", "node": "home"}, Values: values},
			{Metric: map[string]string{"dashboard_ref": "q1", "node": "peer"}, Values: values},
		}},
		{err: context.DeadlineExceeded},
		{series: []prometheusQuerySeries{{Metric: map[string]string{"dashboard_ref": "q3"}, Values: values[2:3]}}},
	}
	expired, cancel := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	result := renderDashboardMonitoring(expired, query, 5, pending, reads)
	require.Len(t, result.Coverage, 4)
	assert.Equal(t, "prometheus_sampled", result.Coverage[0].Reason)
	assert.Equal(t, "prometheus_sampled", result.Coverage[1].Reason)
	assert.Equal(t, "monitoring_source_unavailable", result.Coverage[2].Reason)
	assert.Equal(t, "monitoring_no_samples", result.Coverage[3].Reason)
	require.Len(t, result.Series, 6)
	for _, series := range result.Series {
		if series.RefID == "late" || series.RefID == "empty" {
			require.Len(t, series.Points, 1)
			assert.Nil(t, series.Points[0].Value)
			continue
		}
		require.GreaterOrEqual(t, len(series.Points), 5)
		require.NotNil(t, series.Points[1].Value)
		assert.Equal(t, 999.0, *series.Points[1].Value)
		assert.Nil(t, series.Points[2].Value)
		require.NotNil(t, series.Points[3].Value)
		assert.Zero(t, *series.Points[3].Value)
		assert.EqualValues(t, 45_995_000, series.Points[len(series.Points)-1].Ts)
	}
}

func TestNativeDashboardConcurrencyPeakEnvelope(t *testing.T) {
	start := time.Now().Add(-time.Hour).Unix()/60*60 + 7
	end := start + 600 + 13
	firstSample := (start + 4) / 5 * 5
	lastSample := (end - 1) / 5 * 5
	var calls atomic.Int32
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		require.NoError(t, r.ParseForm())
		expression := r.Form.Get("query")
		assert.Equal(t, "/api/v1/query", r.URL.Path)
		if !strings.Contains(expression, ":5s]") {
			assert.NotContains(t, expression, "max_over_time")
			assert.Contains(t, expression, `sum(new_api_requests_active{`)
			assert.Contains(t, expression, `histogram_quantile(0.95`)
			assert.Contains(t, expression, "[613s]")
			body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "vector", "result": []any{
				map[string]any{"metric": map[string]string{"dashboard_ref": "q1"}, "value": []any{end - 1, "2"}},
				map[string]any{"metric": map[string]string{"dashboard_ref": "q2"}, "value": []any{end - 1, "700"}},
			}}})
			require.NoError(t, err)
			_, _ = w.Write(body)
			return
		}
		assert.Contains(t, expression, `sum by (node)(new_api_requests_active{`)
		assert.NotContains(t, expression, "max_over_time")
		assert.Contains(t, expression, "[618s:5s]")
		assert.Equal(t, strconv.FormatInt(end-1, 10), r.Form.Get("time"))
		values := [][]any{{start / 5 * 5, "9999"}}
		for i, value := range []string{"1", "8", "1", "10", "1", "7", "1", "NaN", "0", "2"} {
			values = append(values, []any{firstSample + int64(i)*5, value})
		}
		values = append(values, []any{lastSample, "0"}, []any{(end + 4) / 5 * 5, "9999"})
		body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": []any{
			map[string]any{"metric": map[string]string{"dashboard_ref": "q0", "node": "home"}, "values": values},
		}}})
		require.NoError(t, err)
		_, _ = w.Write(body)
	})
	query := model.DashboardQuery{From: start * 1000, To: end * 1000, IntervalMS: 60000, Queries: []model.DashboardTarget{
		{RefID: "peak", Metric: "monitor_active_requests", GroupBy: "node"},
		{RefID: "current", Metric: "monitor_active_requests", Instant: true},
		{RefID: "p95", Metric: "monitor_latency_p95_ms", Instant: true},
	}}
	result, err := QueryDashboardCompleteData(t.Context(), query)
	require.NoError(t, err)
	assert.EqualValues(t, 2, calls.Load())
	for _, series := range result.Series {
		if series.RefID != "peak" {
			continue
		}
		require.NotEmpty(t, series.Points)
		assert.Equal(t, firstSample*1000, series.Points[0].Ts, "actual sample time is not moved to a display bucket")
		for i, value := range []float64{1, 8, 1, 10, 1, 7, 1} {
			require.NotNil(t, series.Points[i].Value)
			assert.Equal(t, value, *series.Points[i].Value, "multiple peaks and their valleys in one old display bucket survive")
			assert.Equal(t, (firstSample+int64(i)*5)*1000, series.Points[i].Ts)
		}
		assert.Nil(t, series.Points[7].Value)
		require.NotNil(t, series.Points[8].Value)
		assert.Zero(t, *series.Points[8].Value)
		require.NotNil(t, series.Points[len(series.Points)-1].Value)
		assert.Zero(t, *series.Points[len(series.Points)-1].Value, "last partial window is retained")
		assert.Equal(t, lastSample*1000, series.Points[len(series.Points)-1].Ts)
	}
	for _, coverage := range result.Coverage {
		if coverage.RefID == "peak" {
			assert.Equal(t, "monitoring_peak_envelope", coverage.Reason)
			assert.EqualValues(t, 5000, coverage.EffectiveIntervalMS)
		} else {
			assert.Equal(t, "prometheus_sampled", coverage.Reason)
		}
	}
}

func TestDashboardSuccessRatePreservesFlatSamplesDropsAndGaps(t *testing.T) {
	input := make([]model.DashboardPoint, 25)
	for i := range input {
		rate := 100.0
		input[i] = model.DashboardPoint{Ts: int64(i) * 60000, Value: &rate}
	}
	flat, err := dashboardSuccessRateShape(t.Context(), input, 7)
	require.NoError(t, err)
	assert.Equal(t, []model.DashboardPoint{input[0], input[4], input[8], input[12], input[16], input[20], input[24]}, flat)

	*input[6].Value = 96
	input[12].Value = nil
	*input[18].Value = 87
	selected, err := dashboardSuccessRateShape(t.Context(), input, 17)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(selected), 17)
	for _, i := range []int{0, 6, 11, 12, 13, 18, 24} {
		assert.Contains(t, selected, input[i])
	}
	for i, point := range selected {
		assert.Contains(t, input, point)
		if i > 0 {
			assert.Greater(t, point.Ts, selected[i-1].Ts)
		}
	}
}

func TestDashboardConcurrencyKeepsQuietIntervalsAlongsideBursts(t *testing.T) {
	// The early burst has more bends than the entire display budget.
	// Both the mid-period peak and the smaller final rises still matter.
	samples := []float64{
		2, 411, 6, 432, 1, 421, 2, 418, 9, 412, 2, 433, 3, 449, 5, 442,
		8, 460, 6, 451, 7, 432, 5, 463, 8, 442, 5, 465, 6, 440, 4, 433,
		60, 61, 63, 60, 62, 64, 61, 60, 61, 59, 60, 62, 65, 61, 63, 59,
		61, 64, 60, 62, 65, 61, 60, 63, 62, 61, 63, 60, 64, 63, 62, 64,
	}
	points := make([]model.DashboardPoint, len(samples))
	for i := range samples {
		points[i] = model.DashboardPoint{Ts: int64(i) * 5000, Value: &samples[i]}
	}
	selected, err := dashboardMonitoringShape(t.Context(), points, 24)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(selected), 24)
	assert.Contains(t, selected, points[27])
	assert.Contains(t, selected, points[44])
	assert.Contains(t, selected, points[52])
	for i, p := range selected {
		assert.Contains(t, points, p)
		if i > 0 {
			assert.Greater(t, p.Ts, selected[i-1].Ts)
			assert.LessOrEqual(t, p.Ts-selected[i-1].Ts, int64(90000), "no blank middle in a continuous trace")
		}
	}
}

func TestNativeDashboardShapeBudget(t *testing.T) {
	points := []model.DashboardPoint{}
	for i, value := range []float64{1, 8, 1, 10, 1, 7, 1, math.NaN(), 0, 0, 3, 0} {
		point := model.DashboardPoint{Ts: int64(i) * 5000}
		if !math.IsNaN(value) {
			point.Value = &value
		}
		points = append(points, point)
	}
	retained, err := dashboardMonitoringShape(t.Context(), points, len(points))
	require.NoError(t, err)
	assert.Equal(t, points, retained, "within budget, all measured values and timestamps survive")
	retained, err = dashboardMonitoringShape(t.Context(), points, 9)
	require.NoError(t, err)
	assert.LessOrEqual(t, len(retained), 9)
	assert.Equal(t, points[0], retained[0])
	assert.Equal(t, points[len(points)-1], retained[len(retained)-1])
	var peak, gap, zero bool
	for _, point := range retained {
		assert.Contains(t, points, point, "simplification never manufactures timestamps or averages")
		peak = peak || (point.Ts == 15000 && point.Value != nil && *point.Value == 10)
		gap = gap || (point.Ts == 35000 && point.Value == nil)
		zero = zero || (point.Ts == 40000 && point.Value != nil && *point.Value == 0)
	}
	assert.True(t, peak)
	assert.True(t, gap)
	assert.True(t, zero)
	for _, test := range []struct {
		name     string
		values   []float64
		budget   int
		preserve []int
	}{
		{"monotonic bends", []float64{1, 2, 8, 9, 9, 9}, 5, []int{0, 1, 2, 3, 5}},
		{"broad highest peak and lower sharp peak", []float64{0, 9, 9.9, 10, 9.9, 9, 0, 7, 0}, 5, []int{0, 3, 6, 7, 8}},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := make([]model.DashboardPoint, len(test.values))
			for i, value := range test.values {
				input[i] = model.DashboardPoint{Ts: int64(i) * 5000, Value: &value}
			}
			output, err := dashboardMonitoringShape(t.Context(), input, test.budget)
			require.NoError(t, err)
			assert.LessOrEqual(t, len(output), test.budget)
			for _, index := range test.preserve {
				assert.Contains(t, output, input[index])
			}
		})
	}
	_, err = dashboardMonitoringShape(t.Context(), points, 2)
	require.ErrorIs(t, err, model.ErrDashboardQueryLimit, "insufficient gap budget must not join disconnected observations")
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = dashboardMonitoringShape(ctx, points, 9)
	require.ErrorIs(t, err, context.Canceled)
}

func TestNativeDashboardConcurrencyMatrixLimits(t *testing.T) {
	t.Run("dense outages preserve observed extrema and never connect across gaps", func(t *testing.T) {
		values := []float64{1, 2, -1, 21, -1, 0, -1, 3, 2, 1, -1, 16, -1, 4, 5, -1, 5, 6}
		points := make([]model.DashboardPoint, len(values))
		for i, value := range values {
			points[i].Ts = int64(i) * 5000
			if value >= 0 {
				points[i].Value = &value
			}
		}
		_, err := dashboardMonitoringShape(t.Context(), points, 11)
		require.ErrorIs(t, err, model.ErrDashboardQueryLimit)
		got, err := dashboardFragmentedPeaks(t.Context(), points, 11)
		require.NoError(t, err)
		assert.Equal(t, []model.DashboardPoint{
			points[0], points[2], points[3], points[4], points[5], points[6],
			points[9], points[10], points[11], points[12], points[17],
		}, got)
	})
	t.Run("long histories keep five-second peaks across chunks and gaps across missing nodes", func(t *testing.T) {
		end := time.Now().Truncate(time.Minute)
		start := end.Add(-30 * 24 * time.Hour)
		useDashboardHistoryFixture(t, end)
		var calls atomic.Int32
		first := start.Add(3*24*time.Hour - 5*time.Second).Unix()
		last := end.Add(-5 * time.Second).Unix()
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if !assert.NoError(t, r.ParseForm()) {
				return
			}
			calls.Add(1)
			assert.Contains(t, r.Form.Get("query"), ":5s]")
			at, err := strconv.ParseInt(r.Form.Get("time"), 10, 64)
			if !assert.NoError(t, err) {
				return
			}
			var rows []map[string]any
			if at >= first && at < first+24*3600 || at >= last {
				// Include out-of-slice samples to exercise the boundary clip.
				rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q0", "node": "edge"},
					"values": [][]any{{first - 5, "2"}, {first, "27"}, {last - 5, "9"}, {last, "0"}}})
			}
			rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q0", "node": "home"},
				"values": [][]any{{at / 5 * 5, "1"}}})
			b, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": rows}})
			if assert.NoError(t, err) {
				_, _ = w.Write(b)
			}
		})
		query := model.DashboardQuery{From: start.UnixMilli(), To: end.UnixMilli(), IntervalMS: 5000,
			Queries: []model.DashboardTarget{{RefID: "active", Metric: "monitor_active_requests", GroupBy: "node"}}}
		result, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, result.Coverage, 1)
		assert.Equal(t, "monitoring_history_preparing", result.Coverage[0].Reason)
		dashboardHistory.worker.Wait()
		result, err = QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		assert.Greater(t, calls.Load(), int32(1))
		require.Len(t, result.Series, 2)
		assert.EqualValues(t, 5000, result.Coverage[0].EffectiveIntervalMS)
		var peak, gap, zero bool
		total := 0
		for _, series := range result.Series {
			total += len(series.Points)
			for i, point := range series.Points {
				if i > 0 {
					require.Greater(t, point.Ts, series.Points[i-1].Ts)
				}
				if series.Labels["node"] != "edge" {
					continue
				}
				if point.Value == nil {
					gap = gap || point.Ts > first*1000 && point.Ts < (last-5)*1000
				} else {
					peak = peak || point.Ts == first*1000 && *point.Value == 27
					zero = zero || point.Ts == last*1000 && *point.Value == 0
				}
			}
		}
		assert.True(t, peak && gap && zero)
		assert.LessOrEqual(t, total, 8000)
	})
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	t.Run("oversized fine response leaves ordinary chart available", func(t *testing.T) {
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			rows := []map[string]any{}
			if r.URL.Path == "/api/v1/query" {
				for i := range 65 {
					rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q0", "node": fmt.Sprintf("n%d", i)}, "values": [][]any{{end - 10, "1"}}})
				}
			} else {
				rows = append(rows, map[string]any{"metric": map[string]string{"dashboard_ref": "q1"}, "values": [][]any{{end - 10, "7"}, {end - 5, "0"}}})
			}
			body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": "matrix", "result": rows}})
			if assert.NoError(t, err) {
				_, _ = w.Write(body)
			}
		})
		result, err := QueryDashboardCompleteData(t.Context(), model.DashboardQuery{From: (end - 10) * 1000, To: end * 1000, IntervalMS: 5000, Queries: []model.DashboardTarget{
			{RefID: "fine", Metric: "monitor_active_requests", GroupBy: "node"},
			{RefID: "ordinary", Metric: "monitor_requests_rate"},
		}})
		require.NoError(t, err)
		for _, series := range result.Series {
			require.NotEmpty(t, series.Points)
			if series.RefID == "fine" {
				assert.Nil(t, series.Points[0].Value)
			} else {
				require.NotNil(t, series.Points[0].Value)
				assert.Equal(t, float64(7), *series.Points[0].Value)
			}
		}
		for _, coverage := range result.Coverage {
			if coverage.RefID == "fine" {
				assert.Equal(t, "monitoring_source_unavailable", coverage.Reason)
			} else {
				assert.Equal(t, "ok", coverage.Status)
			}
		}
	})
	t.Run("matrix raw points are bounded and not accepted by ordinary instant reads", func(t *testing.T) {
		server := usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{},"values":[[%d,"0"],[%d,"1"],[%d,"0"]]}]}}`, end-10, end-5, end)
		})
		_, err := queryPrometheus(t.Context(), server.URL, "fixed test expression", 0, end, 0, 2)
		require.ErrorIs(t, err, ErrGlobalMonitoringUnavailable)
		_, err = queryPrometheus(t.Context(), server.URL, "fixed test expression", 0, end, 0, 0)
		require.ErrorIs(t, err, ErrGlobalMonitoringUnavailable)
		rows, err := queryPrometheus(t.Context(), server.URL, "fixed test expression", 0, end, 0, 3)
		require.NoError(t, err)
		require.Len(t, rows, 1)
		assert.Len(t, rows[0].Values, 3)
	})
}

func TestNativeDashboardRequestTokenSources(t *testing.T) {
	db, err := gorm.Open(sqlite.Open(filepath.Join(t.TempDir(), "observations.db")), &gorm.Config{})
	require.NoError(t, err)
	sqlDB, err := db.DB()
	require.NoError(t, err)
	oldDB, oldNode := model.DB, common.NodeName
	model.DB, common.NodeName = db, "test-node"
	t.Cleanup(func() {
		model.DB, common.NodeName = oldDB, oldNode
		require.NoError(t, sqlDB.Close())
	})
	t.Setenv("DASHBOARD_BUSINESS_SOURCE", "")
	t.Setenv("DASHBOARD_METRIC_NODES", "")
	require.NoError(t, db.AutoMigrate(&model.DashboardObservation{}, &model.DashboardObservationCheckpoint{}))
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	start := end - 900
	distribution := &model.DashboardTokenDistribution{}
	distribution.Observe([4]int64{100, 20, 0, 0})
	histogram, err := common.Marshal(model.DashboardObservationHistogram{Version: 1, Tokens: distribution})
	require.NoError(t, err)
	require.NoError(t, db.Create(&[]model.DashboardObservation{
		{OriginKey: "heartbeat", NodeName: "test-node", Ts: end - 1},
		{OriginKey: "request", NodeName: "test-node", Ts: end - 1, Username: "alice", UseGroup: "default", ModelName: "test-model", ChannelID: 2, Requests: 1, Histogram: histogram},
	}).Error)

	t.Run("existing twelve metrics share two reads", func(t *testing.T) {
		query := model.DashboardQuery{From: start * 1000, To: end * 1000, IntervalMS: 5000}
		for kindIndex, kind := range []string{"input", "output", "cache_read", "cache_write"} {
			for _, statistic := range []string{"mean", "p95", "p99"} {
				query.Queries = append(query.Queries, model.DashboardTarget{RefID: fmt.Sprintf("p%d", len(query.Queries)), Metric: kind + "_tokens_" + statistic, Instant: statistic != "p95", GroupBy: []string{"", "model", "node", "channel"}[kindIndex], Filters: model.DashboardFilters{Models: []string{"test-model"}, Nodes: []string{"test-node"}, Channels: []int{2}}})
			}
		}
		var calls atomic.Int32
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			instant := r.URL.Path == "/api/v1/query"
			expression := r.Form.Get("query")
			assert.Contains(t, expression, `model=~"test-model"`)
			assert.Contains(t, expression, `node=~"test-node"`)
			assert.Contains(t, expression, `channel=~"2"`)
			assert.NotContains(t, expression, "clamp_min")
			assert.NotContains(t, expression, "vector(0)")
			assert.NotContains(t, expression, "le=")
			rows := []map[string]any{}
			for i, target := range query.Queries {
				if target.Instant != instant {
					continue
				}
				kind, statistic, _ := model.DashboardRequestTokenMetric(target.Metric)
				assert.Contains(t, expression, `kind="`+[]string{"input", "output", "cache_read", "cache_write"}[kind]+`"`)
				if statistic == "mean" {
					assert.Contains(t, expression, "new_api_request_tokens_sum")
					assert.Contains(t, expression, "new_api_request_tokens_count")
				} else {
					quantile := "0.95"
					if statistic == "p99" {
						quantile = "0.99"
					}
					assert.Contains(t, expression, "histogram_quantile("+quantile+",sum by ("+strings.Trim(target.GroupBy+",le", ",")+")(increase(new_api_request_tokens_bucket{")
				}
				labels := map[string]string{"dashboard_ref": fmt.Sprintf("q%d", i)}
				if target.GroupBy != "" {
					labels[target.GroupBy] = "dimension"
				}
				value := "0"
				if i == 0 {
					value = "100"
				} else if i == 5 {
					value = "NaN"
				}
				row := map[string]any{"metric": labels}
				if instant {
					assert.Contains(t, expression, "[900s]")
					row["value"] = []any{end - 1, value}
				} else {
					assert.Contains(t, expression, "[20s]")
					row["values"] = [][]any{{start, value}, {end - 5, value}}
				}
				rows = append(rows, row)
			}
			resultType := "matrix"
			if instant {
				resultType = "vector"
			}
			body, marshalErr := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": resultType, "result": rows}})
			if assert.NoError(t, marshalErr) {
				_, _ = w.Write(body)
			}
		})
		result, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		assert.EqualValues(t, 2, calls.Load())
		require.Len(t, result.Series, 12)
		for _, series := range result.Series {
			require.NotEmpty(t, series.Points)
			if series.RefID == "p5" {
				assert.Nil(t, series.Points[0].Value, "NaN is unknown, not zero")
				continue
			}
			require.NotNil(t, series.Points[0].Value)
			if series.RefID == "p0" {
				assert.Equal(t, float64(100), *series.Points[0].Value)
			} else {
				assert.Zero(t, *series.Points[0].Value, "zero token/cache distributions remain real zero")
			}
		}
		for _, coverage := range result.Coverage {
			assert.Equal(t, "prometheus", coverage.Source)
			assert.Equal(t, "count:tokens/request", coverage.Unit)
		}
	})

	t.Run("unavailable or unsupported source keeps scoped observations", func(t *testing.T) {
		var calls atomic.Int32
		server := usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		})
		for _, test := range []struct {
			name, source, group string
			filters             model.DashboardFilters
		}{
			{"no source", "", "", model.DashboardFilters{}},
			{"invalid source", "https://user:secret@example.test", "", model.DashboardFilters{}},
			{"user filter", server.URL, "", model.DashboardFilters{Users: []string{"alice"}}},
			{"group filter", server.URL, "", model.DashboardFilters{Groups: []string{"default"}}},
			{"user dimension", server.URL, "user", model.DashboardFilters{}},
			{"group dimension", server.URL, "group", model.DashboardFilters{}},
		} {
			t.Run(test.name, func(t *testing.T) {
				t.Setenv("PROMETHEUS_QUERY_URL", test.source)
				result, err := QueryDashboardCompleteData(t.Context(), model.DashboardQuery{From: (end - 1) * 1000, To: end * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "input_tokens_mean", GroupBy: test.group, Filters: test.filters}}})
				require.NoError(t, err)
				require.Len(t, result.Series, 1)
				require.Len(t, result.Series[0].Points, 1)
				require.NotNil(t, result.Series[0].Points[0].Value)
				assert.Equal(t, float64(100), *result.Series[0].Points[0].Value)
				assert.Equal(t, "request_observations", result.Coverage[0].Source)
			})
		}
		assert.Zero(t, calls.Load())
		result, err := QueryDashboardCompleteData(t.Context(), model.DashboardQuery{From: (end - 1) * 1000, To: end * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{{RefID: "A", Metric: "input_tokens_mean", Instant: true}}})
		require.NoError(t, err)
		assert.EqualValues(t, 1, calls.Load())
		assert.Equal(t, "monitoring_source_unavailable", result.Coverage[0].Reason)
		assert.Nil(t, result.Series[0].Points[0].Value, "a failed configured source does not fall back to scanning raw observations")
	})

	t.Run("ordinary failure preserves monitoring and control errors", func(t *testing.T) {
		var calls atomic.Int32
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"dashboard_ref":"q0"},"value":[%d,"7"]}]}}`, end-1)
		})
		query := model.DashboardQuery{From: (end - 1) * 1000, To: end * 1000, IntervalMS: 1000, Queries: []model.DashboardTarget{
			{RefID: "monitor", Metric: "monitor_requests_rate", Instant: true},
			{RefID: "scoped", Metric: "input_tokens_mean", Filters: model.DashboardFilters{Users: []string{"alice"}}},
		}}
		failure := error(context.DeadlineExceeded)
		require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:dashboard-source-failure", func(tx *gorm.DB) { tx.AddError(failure) }))
		t.Cleanup(func() { require.NoError(t, db.Callback().Query().Remove("test:dashboard-source-failure")) })
		result, err := QueryDashboardCompleteData(t.Context(), query)
		require.NoError(t, err)
		require.Len(t, result.Series, 2)
		for _, series := range result.Series {
			if series.RefID == "monitor" {
				require.NotNil(t, series.Points[0].Value)
				assert.Equal(t, float64(7), *series.Points[0].Value)
			} else {
				assert.Nil(t, series.Points[0].Value)
			}
		}
		assert.Equal(t, "dashboard_source_unavailable", result.Coverage[0].Reason)
		failure = model.ErrDashboardQueryLimit
		_, err = QueryDashboardCompleteData(t.Context(), query)
		require.ErrorIs(t, err, model.ErrDashboardQueryLimit)
		before := calls.Load()
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		_, err = QueryDashboardCompleteData(canceled, query)
		require.ErrorIs(t, err, context.Canceled)
		expired, finish := context.WithDeadline(t.Context(), time.Now().Add(-time.Second))
		defer finish()
		result, err = QueryDashboardCompleteData(expired, query)
		require.NoError(t, err, "an expired internal work budget returns unavailable sources, not a dashboard-wide failure")
		assert.Len(t, result.Coverage, 2)
		assert.Equal(t, before, calls.Load(), "canceled and exhausted requests must not start more source work")
	})
}

func TestGlobalDashboardPrometheusAggregation(t *testing.T) {
	const end int64 = 1800000000
	var calls atomic.Int32
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !assert.NoError(t, r.ParseForm()) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		assert.Equal(t, "2s", r.Form.Get("timeout"))
		query := r.Form.Get("query")
		assert.Contains(t, query, `node!="",slot=~"main|bridge|blue|green"`)
		assert.Contains(t, query, `sum(increase(new_api_requests_total{`)
		assert.Contains(t, query, `outcome=~"success|failure"`)
		assert.Contains(t, query, `outcome="fetch_404"`)
		assert.Contains(t, query, `outcome="limited"`)
		assert.Contains(t, query, `new_api_admission_rejections_total{`)
		assert.NotContains(t, query, "system_cpu_overloaded")
		assert.Contains(t, query, `histogram_quantile(0.95,sum by (le)(increase(`)
		assert.Contains(t, query, `max_over_time((sum(new_api_requests_active{`)
		assert.Contains(t, query, `new_api_request_duration_seconds_count`)
		result := []map[string]any{}
		appendSeries := func(scope, model, stat string, value string, times ...int64) {
			labels := map[string]string{"scope": scope, "stat": stat}
			if model != "" {
				labels["model"] = model
			}
			if stat == "up" {
				labels["node"] = model
				delete(labels, "model")
			}
			row := map[string]any{"metric": labels}
			if r.URL.Path == "/api/v1/query" {
				row["value"] = []any{end, value}
			} else {
				values := [][]any{}
				for _, ts := range times {
					values = append(values, []any{ts, value})
				}
				row["values"] = values
			}
			result = append(result, row)
		}
		if r.URL.Path == "/api/v1/query" {
			appendSeries("total", "", "requests", "6")
			appendSeries("total", "", "success", "4")
			appendSeries("total", "", "fetch_404", "8")
			appendSeries("total", "", "limited", "17")
			appendSeries("total", "", "latency", "2000")
			appendSeries("total", "", "p95", "5000")
			appendSeries("total", "", "samples", "6")
			appendSeries("total", "", "peak", "7")
			appendSeries("", "", "active", "3")
			appendSeries("model", "a", "requests", "4")
			appendSeries("model", "a", "success", "4")
			appendSeries("model", "a", "latency", "1000")
			appendSeries("model", "b", "requests", "2")
			appendSeries("model", "b", "fetch_404", "8")
			appendSeries("model", "b", "limited", "15")
			appendSeries("model", "b", "latency", "4000")
			appendSeries("", "ran-110", "up", "1")
			appendSeries("", "ran-us2", "up", "1")
		} else {
			assert.Equal(t, strconv.FormatInt(end-3600+60, 10), r.Form.Get("start"))
			assert.Equal(t, "60", r.Form.Get("step"))
			appendSeries("total", "", "requests", "1.25", end-120, end)
			appendSeries("total", "", "fetch_404", "8", end-180)
			appendSeries("total", "", "limited", "17", end-240)
			appendSeries("total", "", "latency", "1500", end-120, end)
			appendSeries("total", "", "p95", "NaN", end-120, end)
			appendSeries("total", "", "peak", "5", end-120, end)
			appendSeries("model", "a", "requests", "1.25", end-120, end)
			appendSeries("", "ran-110", "up", "1", end-120, end)
			appendSeries("", "ran-us2", "up", "1", end-120, end)
		}
		kind := "vector"
		if r.URL.Path == "/api/v1/query_range" {
			kind = "matrix"
		}
		body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": result}})
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		_, _ = w.Write(body)
	})
	result, err := QueryGlobalDashboard(t.Context(), 3600, 60, "")
	require.NoError(t, err)
	assert.Equal(t, "global", result.Monitoring.Scope)
	assert.Equal(t, []MonitoringNode{{Node: "ran-110", Up: true}, {Node: "ran-us2", Up: true}}, result.Monitoring.Coverage.Nodes)
	assert.Equal(t, "complete", result.Monitoring.Coverage.State)
	assert.Equal(t, end-120, *result.ObservedFrom)
	assert.InDelta(t, 2000, *result.Total.LatencyMs, .001, "the API preserves request-weighted sum/count, not averages of nodes")
	assert.Equal(t, 7.0, *result.Total.Concurrency)
	assert.Equal(t, 3.0, *result.Active)
	require.Len(t, result.Totals, 60, "null buckets preserve gaps without inventing measurements")
	assert.Equal(t, 1.25, *result.Totals[59].Requests, "counter increase remains an estimate, not a fabricated exact integer")
	assert.Nil(t, result.Totals[59].P95Ms, "NaN is an absent measurement")
	assert.Equal(t, end-120, result.Totals[58].Ts)
	assert.Nil(t, result.Totals[58].Requests, "the missing interval between two observations must break the chart line")
	assert.Nil(t, result.Totals[58].SuccessCount)
	assert.Nil(t, result.Totals[58].Concurrency)
	require.Len(t, result.Series, 120)
	assert.Nil(t, result.Series[116].Requests, "per-model series also preserve explicit gaps")
	require.Len(t, result.Summary, 2)
	assert.Zero(t, *result.Summary[1].SuccessCount, "observed failures without a success series still have zero successes")
	assert.Nil(t, result.Summary[1].Concurrency, "model concurrency is not exported")
	view := result.PerformanceSummary()
	assert.Equal(t, 4.0, *view.Diagnostics.Total.SuccessCount)
	assert.Equal(t, 6.0, *view.Diagnostics.Total.RequestCount)
	require.NotNil(t, view.Diagnostics.Total.Fetch404Count)
	assert.Equal(t, 8.0, *view.Diagnostics.Total.Fetch404Count)
	require.NotNil(t, view.Diagnostics.Total.LimitedCount)
	assert.Equal(t, 17.0, *view.Diagnostics.Total.LimitedCount)
	assert.Equal(t, view.Diagnostics.Total.LimitedCount, view.Diagnostics.Hours[55].LimitedCount)
	assert.Equal(t, common.GetPointer(15.0), view.Diagnostics.Models[1].LimitedCount)
	assert.Equal(t, common.GetPointer(0.0), view.Diagnostics.Hours[55].RequestCount)
	assert.Equal(t, common.GetPointer(0.0), view.Diagnostics.Hours[55].SuccessCount)
	assert.Equal(t, view.Diagnostics.Total.Fetch404Count, view.Diagnostics.Models[1].Fetch404Count)
	assert.Equal(t, view.Diagnostics.Total.Fetch404Count, view.Diagnostics.Hours[56].Fetch404Count)
	require.NotNil(t, view.Diagnostics.Hours[56].RequestCount)
	assert.Zero(t, *view.Diagnostics.Hours[56].RequestCount)
	assert.Nil(t, view.Diagnostics.Total.AvgTps)
	assert.Nil(t, view.Summary)
	assert.Empty(t, view.Models, "public model-summary DTOs remain separate from global diagnostics")
	assert.Len(t, view.Diagnostics.Hours, 60)
	encoded, err := common.Marshal(view)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "NaN")
	_, err = QueryGlobalDashboard(t.Context(), 3600, 60, "")
	require.NoError(t, err)
	assert.EqualValues(t, 2, calls.Load(), "identical dashboard reads share the bounded cache")
}

func TestCalendarWeekKeepsModelTotalsWithoutFetchingUnusedModelHistory(t *testing.T) {
	const last int64 = 1797387904
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		if !assert.NoError(t, r.ParseForm()) {
			return
		}
		budget, err := time.ParseDuration(r.Form.Get("timeout"))
		if !assert.NoError(t, err) {
			return
		}
		expression := r.Form.Get("query")
		if r.URL.Path == "/api/v1/query" {
			assert.Contains(t, expression, "sum by (model,le)")
			if budget < 4*time.Second {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"scope":"model","model":"demo","stat":"requests"},"value":[%d,"41"]}]}}`, last)
			return
		}
		assert.NotContains(t, expression, "sum by (model")
		if r.Form.Get("start") != r.Form.Get("end") && budget < 3*time.Second {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"scope":"total","stat":"requests"},"values":[[%s,"9"]]}]}}`, r.Form.Get("end"))
	})
	result, err := QueryGlobalDashboardRange(t.Context(), 1796832000, last)
	require.NoError(t, err)
	require.Len(t, result.Diagnostics.Models, 1)
	require.NotNil(t, result.Diagnostics.Models[0].RequestCount)
	assert.Equal(t, 41.0, *result.Diagnostics.Models[0].RequestCount)
	require.Len(t, result.Diagnostics.Hours, 155)
	for _, hour := range result.Diagnostics.Hours[153:] {
		require.NotNil(t, hour.RequestCount)
		assert.Equal(t, 9.0, *hour.RequestCount)
	}
}

func TestGlobalDashboardMissingAndFailedMonitoring(t *testing.T) {
	for _, test := range []struct {
		name      string
		status    int
		body      string
		wantError bool
	}{
		{"no samples", 200, `{"status":"success","data":{"resultType":"vector","result":[]}}`, false},
		{"partial", 200, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"stat":"up","node":"ran-110"},"value":[1800000000,"1"]},{"metric":{"stat":"up","node":"ran-us2"},"value":[1800000000,"0"]}]}}`, false},
		{"unavailable", 503, `{}`, true},
		{"query error", 200, `{"status":"error","error":"private backend details"}`, true},
		{"incomplete warning", 200, `{"status":"success","warnings":["partial data"],"data":{"resultType":"vector","result":[]}}`, true},
		{"invalid json", 200, `{`, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				if r.URL.Path == "/api/v1/query_range" {
					_, _ = io.WriteString(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
					return
				}
				_, _ = io.WriteString(w, test.body)
			})
			result, err := QueryGlobalDashboard(t.Context(), 3600, 60, "")
			if test.wantError {
				require.ErrorIs(t, err, ErrGlobalMonitoringUnavailable)
				assert.Nil(t, result)
				assert.NotContains(t, err.Error(), "private")
				return
			}
			require.NoError(t, err)
			assert.Nil(t, result.Total.Requests)
			assert.Nil(t, result.Active)
			assert.Nil(t, result.ObservedFrom)
			require.Len(t, result.Totals, 60)
			for _, point := range result.Totals {
				assert.Nil(t, point.Requests)
				assert.Nil(t, point.Concurrency)
			}
			assert.Empty(t, result.Series)
			assert.Empty(t, result.Summary)
			assert.Nil(t, result.PerformanceSummary().Summary)
			if test.name == "partial" {
				assert.Equal(t, "partial", result.Monitoring.Coverage.State)
			} else {
				assert.Equal(t, "none", result.Monitoring.Coverage.State)
			}
		})
	}
	t.Run("literal model filter", func(t *testing.T) {
		modelName := `a"} or vector(99) #`
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			assert.Contains(t, r.Form.Get("query"), ",model="+strconv.Quote(modelName))
			assert.NotContains(t, r.Form.Get("query"), "max_over_time", "no fabricated per-model active count")
			kind := "vector"
			if r.URL.Path == "/api/v1/query_range" {
				kind = "matrix"
			}
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"%s","result":[]}}`, kind)
		})
		_, err := QueryGlobalDashboard(t.Context(), 900, 60, modelName)
		require.NoError(t, err)
	})
	t.Run("step larger than window", func(t *testing.T) {
		usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
			if !assert.NoError(t, r.ParseForm()) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			kind := "vector"
			if r.URL.Path == "/api/v1/query_range" {
				kind = "matrix"
				assert.Equal(t, r.Form.Get("end"), r.Form.Get("start"), "a valid short window produces one bucket")
				assert.Equal(t, "900", r.Form.Get("step"))
			}
			_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"%s","result":[]}}`, kind)
		})
		result, err := QueryGlobalDashboard(t.Context(), 900, 3600, "")
		require.NoError(t, err)
		assert.EqualValues(t, 900, result.StepSeconds)
	})
	t.Run("unconfigured remains local", func(t *testing.T) {
		t.Setenv("PROMETHEUS_QUERY_URL", "")
		assert.False(t, GlobalMonitoringConfigured())
	})
}

func TestGlobalDashboardQueriesHaveBoundedIndependentAdmission(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	var calls atomic.Int32
	usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		kind := "matrix"
		if r.URL.Path == "/api/v1/query" {
			kind = "vector"
			entered <- struct{}{}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"%s","result":[]}}`, kind)
	})
	answers := make(chan error, 3)
	for _, name := range []string{"a", "b"} {
		go func() { _, err := QueryGlobalDashboard(t.Context(), 900, 60, name); answers <- err }()
		<-entered
	}
	_, err := QueryGlobalDashboard(t.Context(), 900, 60, "c")
	require.ErrorIs(t, err, ErrGlobalMonitoringUnavailable, "dashboard queries cannot grow an unbounded waiting queue")
	go func() { _, err := QueryGlobalDashboard(t.Context(), 900, 60, "a"); answers <- err }()
	close(release)
	for range 3 {
		require.NoError(t, <-answers)
	}
	assert.EqualValues(t, 4, calls.Load(), "two admitted scopes each use one summary and one range query; duplicates coalesce")
}

func TestDeepSeekHTTPTrace(t *testing.T) {
	old := exportedMetrics
	t.Cleanup(func() { exportedMetrics = old })
	info := &relaycommon.RelayInfo{ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeDeepSeek}}
	request := httptest.NewRequest(http.MethodGet, "https://example.test/?key=private", nil)
	exportedMetrics = nil
	unchanged, disabled := TraceUpstreamRequest(request, info, t.Context())
	assert.Same(t, request, unchanged)
	assert.Nil(t, disabled)
	disabled.Response(nil, context.Canceled)
	exportedMetrics = newPrometheusMetrics("test-only-deepseek-http-trace")
	for _, other := range []*relaycommon.RelayInfo{nil, {}, {ChannelMeta: &relaycommon.ChannelMeta{ChannelType: constant.ChannelTypeOpenAI}}, {ChannelMeta: info.ChannelMeta, IsChannelTest: true}} {
		unchanged, disabled = TraceUpstreamRequest(request, other, t.Context())
		assert.Same(t, request, unchanged)
		assert.Nil(t, disabled)
	}
	count := func(p *prometheusMetrics, stage, cause, state, protocol string) float64 {
		var sample promdto.Metric
		require.NoError(t, p.upstreamEnd.WithLabelValues(stage, cause, state, protocol).Write(&sample))
		return sample.GetCounter().GetValue()
	}
	exported := func(p *prometheusMetrics) string {
		response := httptest.NewRecorder()
		p.handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		return response.Body.String()
	}
	t.Run("real HTTP2 POST and reused connection preserve body and EOF", func(t *testing.T) {
		p := newPrometheusMetrics("test-only-http-success")
		exportedMetrics = p
		const payload = "request-body-must-remain-unchanged"
		server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if !assert.NoError(t, err) || !assert.Equal(t, payload, string(body)) {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("X-Test", "unchanged")
			_, _ = io.WriteString(w, "response-body-must-remain-unchanged")
		}))
		server.EnableHTTP2 = true
		server.StartTLS()
		defer server.Close()
		client := server.Client()
		transport := client.Transport.(*http.Transport)
		transport.ForceAttemptHTTP2 = true
		transport.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			conn, err := (&net.Dialer{}).DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			assert.Same(t, conn, ObserveDeepSeekDial(ctx, "proxy.test:443", conn))
			assert.Same(t, conn, ObserveDeepSeekDial(t.Context(), addr, conn))
			return ObserveDeepSeekDial(ctx, addr, conn), nil
		}
		var messages []string
		log := func(line string) { messages = append(messages, line) }
		var bodies []io.ReadCloser
		var cancels []context.CancelFunc
		for range 2 {
			ctx, cancel := context.WithCancel(t.Context())
			cancels = append(cancels, cancel)
			t.Cleanup(cancel)
			req, err := http.NewRequestWithContext(ctx, http.MethodPost, server.URL, strings.NewReader(payload))
			require.NoError(t, err)
			req, trace := TraceUpstreamRequest(req, info, ctx)
			response, err := client.Do(req)
			trace.Response(response, err)
			require.NoError(t, err)
			require.Equal(t, 2, response.ProtoMajor)
			assert.Equal(t, "unchanged", response.Header.Get("X-Test"))
			bodies = append(bodies, response.Body)
			// Late callbacks and repeated completion cannot create another sample.
			hooks := httptrace.ContextClientTrace(req.Context())
			hooks.DNSStart(httptrace.DNSStartInfo{Host: "private-host"})
			hooks.DNSDone(httptrace.DNSDoneInfo{})
			trace.Response(response, context.Canceled)
		}
		p.connections.collect(time.Now(), log)
		require.Len(t, messages, 1)
		assert.Contains(t, messages[0], "requests=2 active=2 peak=2")
		assert.NotContains(t, messages[0], payload)
		assert.Contains(t, exported(p), "new_api_deepseek_connection_busiest_requests 2\n")
		for i, stream := range bodies {
			body, err := io.ReadAll(stream)
			require.NoError(t, err)
			assert.Equal(t, "response-body-must-remain-unchanged", string(body))
			cancels[i]()
			require.NoError(t, stream.Close())
		}
		p.connections.collect(time.Now(), log)
		require.Len(t, messages, 1)
		assert.Equal(t, 2.0, count(p, "body", "success", "active", "http2"))
		assert.Zero(t, count(p, "body", "closed", "canceled", "http2"))
		text := exported(p)
		assert.Contains(t, text, "new_api_deepseek_connection_active_requests 0\n")
		assert.Contains(t, text, "new_api_deepseek_connection_untracked_total 0\n")
		assert.Regexp(t, `new_api_deepseek_connection_received_bytes_total [1-9]`, text)
		assert.Regexp(t, `new_api_deepseek_connection_sent_bytes_total [1-9]`, text)
		assert.NotContains(t, text, server.Listener.Addr().String())
		for _, phase := range []string{"connection_acquire", "request_write", "response_headers", "body"} {
			assert.Contains(t, text, `new_api_deepseek_http_phase_seconds_count{connection="reused",phase="`+phase+`"} 1`)
		}
		assert.Contains(t, text, `new_api_deepseek_http_phase_seconds_count{connection="new",phase="tls"} 1`)
		assert.NotContains(t, text, `connection="reused",phase="tls"`)
		assert.NotContains(t, text, `phase="dns"`, "an IP literal/reused connection has no observed DNS phase")
		assert.NotContains(t, text, payload)
		assert.NotContains(t, text, "private-host")
	})
	t.Run("a shared reset counts one socket and separates canceled and failed requests", func(t *testing.T) {
		p := newPrometheusMetrics("test-only-shared-socket")
		exportedMetrics = p
		m := p.connections
		// Simulate the same HTTP/2 socket for a canceled request, a failed
		// body and a request that has not received headers yet.
		s := &deepSeekConnection{monitor: m, id: 42, opened: time.Now()}
		m.slots[0].Store(s)
		wire := &deepSeekWireConn{stats: s}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		start := func(client context.Context) *UpstreamHTTPTrace {
			req, trace := TraceUpstreamRequest(request, &relaycommon.RelayInfo{
				ChannelMeta: info.ChannelMeta, RequestId: "private-request",
			}, client)
			httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Conn: wire})
			return trace
		}
		canceled, body, headers := start(ctx), start(t.Context()), start(t.Context())
		response := &http.Response{ProtoMajor: 2, Body: io.NopCloser(iotest.ErrReader(syscall.ECONNRESET))}
		body.Response(response, nil)
		cancel()
		canceled.Response(nil, context.Canceled)
		s.observeEnd("read", syscall.ECONNRESET)
		s.observeEnd("close", nil)
		s.closed.Store(true)
		var messages []string
		log := func(line string) { messages = append(messages, line) }
		m.collect(time.Now(), log)
		assert.Empty(t, messages)
		headers.Response(nil, errors.New("http2: server sent GOAWAY and closed the connection; debug=private-data"))
		_, err := io.ReadAll(response.Body)
		require.ErrorIs(t, err, syscall.ECONNRESET)
		require.NoError(t, response.Body.Close())
		m.collect(time.Now(), log)
		m.collect(time.Now(), log)
		require.Len(t, messages, 3)
		lines := strings.Join(messages, "\n")
		assert.Contains(t, lines, "requests=3 active=0 peak=3")
		assert.Contains(t, lines, "op=read cause=connection_reset inflight_at_end=2 request_errors=2 goaway_seen=true")
		assert.Contains(t, lines, "stage=body cause=connection_reset")
		assert.Contains(t, lines, "stage=headers cause=goaway")
		assert.NotContains(t, lines, "private")
		metrics := exported(p)
		assert.Contains(t, metrics, `new_api_deepseek_connection_closed_total{cause="connection_reset"} 1`)
		assert.Contains(t, metrics, `new_api_deepseek_connection_inflight_at_close_total{cause="connection_reset"} 2`)
		assert.NotContains(t, metrics, "private")
	})
	t.Run("transport retry and a full diagnostic queue preserve the body error", func(t *testing.T) {
		p := newPrometheusMetrics("test-only-busy-observer")
		exportedMetrics = p
		m := p.connections
		m.errors = make(chan deepSeekFailure, 1)
		m.errors <- deepSeekFailure{id: 1, stage: "headers", cause: "timeout"}
		req, trace := TraceUpstreamRequest(request, info, t.Context())
		hooks := httptrace.ContextClientTrace(req.Context())
		for i := range 2 {
			s := &deepSeekConnection{monitor: m, id: uint64(i + 1), opened: time.Now()}
			m.slots[i].Store(s)
			hooks.GotConn(httptrace.GotConnInfo{Conn: &deepSeekWireConn{stats: s}})
		}
		response := &http.Response{ProtoMajor: 2, Body: io.NopCloser(iotest.ErrReader(io.ErrUnexpectedEOF))}
		trace.Response(response, nil)
		_, err := io.ReadAll(response.Body)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
		require.NoError(t, response.Body.Close())
		m.collect(time.Now(), func(string) {})
		text := exported(p)
		assert.Contains(t, text, "new_api_deepseek_connection_active_requests 0\n")
		assert.Contains(t, text, "new_api_deepseek_connection_requests_total 2\n")
		assert.Contains(t, text, "new_api_deepseek_connection_request_errors_total 1\n")
		assert.Contains(t, text, "new_api_deepseek_connection_dropped_errors_total 1\n")
		assert.Equal(t, 1.0, count(p, "body", "unexpected_eof", "active", "http2"))
	})
	for _, stage := range []string{"headers", "body"} {
		t.Run("actual cancellation during "+stage, func(t *testing.T) {
			p := newPrometheusMetrics("test-only-http-cancel")
			exportedMetrics = p
			entered := make(chan struct{})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if stage == "body" {
					w.WriteHeader(http.StatusOK)
					w.(http.Flusher).Flush()
				}
				close(entered)
				<-r.Context().Done()
			}))
			defer server.Close()
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, server.URL, nil)
			require.NoError(t, err)
			req, trace := TraceUpstreamRequest(req, info, ctx)
			answer := make(chan error, 1)
			headersReceived := make(chan struct{})
			go func() {
				response, doErr := server.Client().Do(req)
				trace.Response(response, doErr)
				if doErr == nil {
					close(headersReceived)
					_, doErr = io.ReadAll(response.Body)
					_ = response.Body.Close()
				}
				answer <- doErr
			}()
			<-entered
			if stage == "body" {
				<-headersReceived
			}
			cancel()
			require.ErrorIs(t, <-answer, context.Canceled)
			protocol := "unknown"
			if stage == "body" {
				protocol = "http1"
			}
			assert.Equal(t, 1.0, count(p, stage, "canceled", "canceled", protocol))
		})
	}
	t.Run("read cause is independent of client cancellation and close", func(t *testing.T) {
		for _, tc := range []struct {
			err   error
			cause string
		}{{fmt.Errorf("private upstream text: %w", syscall.ECONNRESET), "connection_reset"}, {io.ErrUnexpectedEOF, "unexpected_eof"}, {nil, "closed"}} {
			p := newPrometheusMetrics("test-only-original-error")
			exportedMetrics = p
			ctx, cancel := context.WithCancel(t.Context())
			req, trace := TraceUpstreamRequest(request, info, ctx)
			response := &http.Response{ProtoMajor: 1, Body: io.NopCloser(strings.NewReader("unread"))}
			if tc.err != nil {
				response.Body = io.NopCloser(iotest.ErrReader(tc.err))
			}
			trace.Response(response, nil)
			cancel()
			if tc.err != nil {
				_, readErr := io.ReadAll(response.Body)
				assert.ErrorIs(t, readErr, tc.err)
			}
			require.NoError(t, response.Body.Close())
			require.NoError(t, response.Body.Close())
			httptrace.ContextClientTrace(req.Context()).GotConn(httptrace.GotConnInfo{Reused: true})
			assert.Equal(t, 1.0, count(p, "body", tc.cause, "canceled", "http1"))
			assert.Zero(t, count(p, "body", "canceled", "canceled", "http1"))
			assert.NotContains(t, exported(p), "private upstream text")
		}
	})
	t.Run("Close interrupts an in-flight read without duplicate completion", func(t *testing.T) {
		p := newPrometheusMetrics("test-only-concurrent-close")
		exportedMetrics = p
		reader, writer := io.Pipe()
		defer writer.Close()
		entered := make(chan struct{})
		response := &http.Response{ProtoMajor: 1, Body: &upstreamTraceTestBody{ReadCloser: reader, entered: entered}}
		_, trace := TraceUpstreamRequest(request, info, t.Context())
		trace.Response(response, nil)
		answer := make(chan error, 1)
		go func() {
			_, err := response.Body.Read(make([]byte, 1))
			answer <- err
		}()
		<-entered
		require.NoError(t, response.Body.Close())
		require.ErrorIs(t, <-answer, io.ErrClosedPipe)
		require.NoError(t, response.Body.Close())
		assert.Equal(t, 1.0, count(p, "body", "closed", "active", "http1"))
	})
	t.Run("parallel connection callbacks seal once", func(t *testing.T) {
		p := newPrometheusMetrics("test-only-parallel-callbacks")
		exportedMetrics = p
		req, trace := TraceUpstreamRequest(request, info, t.Context())
		hooks := httptrace.ContextClientTrace(req.Context())
		hooks.GetConn("private-host")
		hooks.DNSStart(httptrace.DNSStartInfo{Host: "private-host"})
		hooks.DNSDone(httptrace.DNSDoneInfo{})
		var callbacks sync.WaitGroup
		for _, network := range []string{"tcp4", "tcp6"} {
			callbacks.Go(func() {
				hooks.ConnectStart(network, "private-address")
				hooks.ConnectDone(network, "private-address", nil)
			})
		}
		callbacks.Wait()
		trace.Response(nil, context.DeadlineExceeded)
		hooks.GotConn(httptrace.GotConnInfo{Reused: true})
		trace.Response(nil, context.Canceled)
		assert.Equal(t, 1.0, count(p, "headers", "deadline", "active", "unknown"))
		text := exported(p)
		for _, phase := range []string{"dns", "connect", "connection_acquire"} {
			assert.Contains(t, text, `new_api_deepseek_http_phase_seconds_count{connection="unknown",phase="`+phase+`"} 1`)
		}
		assert.NotContains(t, text, "private-host")
		assert.NotContains(t, text, "private-address")
	})
}

func TestDeepSeekConnectionJournal(t *testing.T) {
	dir := t.TempDir()
	at := time.Date(2026, 12, 17, 0, 0, 0, 0, deepSeekJournalZone)
	f := func(day string) string { return filepath.Join(dir, "connections-"+day+".log") }
	j := deepSeekJournal{dir: dir, runID: 1}
	for _, name := range []string{f("2026-12-09"), f("2026-12-10"), f("not-a-date"), filepath.Join(dir, "gateway.log")} {
		require.NoError(t, os.WriteFile(name, []byte("keep"), 0600))
	}
	ok, err := j.append(at, "deepseek_connection event=sample id=1")
	require.NoError(t, err)
	require.True(t, ok)
	assert.NoFileExists(t, f("2026-12-09"))
	assert.FileExists(t, f("2026-12-10"))
	assert.FileExists(t, f("not-a-date"))
	assert.FileExists(t, filepath.Join(dir, "gateway.log"))
	restarted := deepSeekJournal{dir: dir, runID: 2}
	ok, err = restarted.append(at, "deepseek_connection event=close id=1")
	require.NoError(t, err)
	require.True(t, ok)
	today := f("2026-12-17")
	data, err := os.ReadFile(today)
	require.NoError(t, err)
	assert.Contains(t, string(data), "run=1 deepseek_connection event=sample id=1\n")
	assert.Contains(t, string(data), "run=2 deepseek_connection event=close id=1\n")
	st, err := os.Stat(today)
	require.NoError(t, err)
	assert.Equal(t, os.FileMode(0600), st.Mode().Perm())
	require.NoError(t, os.Truncate(today, deepSeekJournalSampleLimit))
	ok, err = j.append(at, "deepseek_connection event=sample id=2")
	require.NoError(t, err)
	assert.False(t, ok)
	ok, err = j.append(at, "deepseek_connection event=request_error id=2")
	require.NoError(t, err)
	assert.True(t, ok, "reserve space for errors")
	require.NoError(t, os.Truncate(today, deepSeekJournalDayLimit))
	ok, err = j.append(at, "deepseek_connection event=close id=2")
	require.NoError(t, err)
	assert.False(t, ok)
	ok, err = j.append(at.Add(24*time.Hour), "deepseek_connection event=sample id=3")
	require.NoError(t, err)
	assert.True(t, ok)
	assert.NoFileExists(t, f("2026-12-10"))
	assert.FileExists(t, f("2026-12-18"))
}

func TestDeepSeekPingLossWithBlockedJournal(t *testing.T) {
	p := newPrometheusMetrics("blocked-journal")
	m := p.connections
	s := &deepSeekConnection{monitor: m, id: 1, opened: time.Now()}
	m.slots[0].Store(s)
	m.acquire(&deepSeekWireConn{stats: s})
	s.observeEnd("close", nil)
	s.closed.Store(true)
	err := errors.New("http2: client connection lost")
	response := &upstreamHTTPBody{source: io.NopCloser(iotest.ErrReader(err)), socket: s, metrics: p, client: t.Context(), started: time.Now(), connection: "reused", protocol: "http2"}
	_, readErr := io.ReadAll(response)
	require.ErrorIs(t, readErr, err)
	require.NoError(t, response.Close())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	m.run(ctx, make(chan string)) // nobody is accepting diagnostic lines
	result := httptest.NewRecorder()
	p.handler.ServeHTTP(result, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	assert.Contains(t, result.Body.String(), `new_api_deepseek_connection_closed_total{cause="ping_lost"} 1`)
	assert.Contains(t, result.Body.String(), "new_api_deepseek_connection_log_dropped_total 2\n")
}

type upstreamTraceTestBody struct {
	io.ReadCloser
	entered chan struct{}
}

func (body *upstreamTraceTestBody) Read(p []byte) (int, error) {
	close(body.entered)
	return body.ReadCloser.Read(p)
}

func TestPrometheusExportUsesLiveEventsAndIsolatedCredentials(t *testing.T) {
	metricValue := func(metric prometheus.Metric) float64 {
		var sample promdto.Metric
		require.NoError(t, metric.Write(&sample))
		if sample.Gauge != nil {
			return sample.Gauge.GetValue()
		}
		return sample.GetCounter().GetValue()
	}
	const secret = "test-only-metrics-secret-at-least-32-characters"
	t.Setenv("METRICS_TOKEN", secret)
	old := exportedMetrics
	p := newPrometheusMetrics(secret)
	exportedMetrics = p
	t.Cleanup(func() { exportedMetrics = old })
	oldExchangeRate := operation_setting.USDExchangeRate
	t.Cleanup(func() { operation_setting.USDExchangeRate = oldExchangeRate })
	for _, rate := range []float64{8.125, 6.75, 0, -1, math.NaN(), math.Inf(1)} {
		operation_setting.USDExchangeRate = rate
		families, err := p.registry.Gather()
		require.NoError(t, err)
		found := false
		for _, family := range families {
			if family.GetName() != "new_api_usd_to_cny" {
				continue
			}
			found = true
			require.Len(t, family.Metric, 1)
			got := family.Metric[0].GetGauge().GetValue()
			if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
				assert.True(t, math.IsNaN(got), "invalid conversion must not be presented as CNY")
			} else {
				assert.Equal(t, rate, got, "currency display must follow the current configuration without restarting metrics")
			}
		}
		require.True(t, found)
	}
	operation_setting.USDExchangeRate = oldExchangeRate
	RecordAdmissionRejection("user_concurrency_limit_exceeded")
	RecordBillingQueueFailure("", "default", time.Now())
	RecordRelayResult(t.Context(), &relaycommon.RelayInfo{OriginModelName: "queued", StartTime: time.Now()}, types.NewErrorWithStatusCode(errors.New("busy"), "user_billing_queue_busy", http.StatusTooManyRequests))
	assert.Equal(t, 1.0, metricValue(p.requests.WithLabelValues("", "0", "failure")))
	assert.Equal(t, 1.0, metricValue(p.requests.WithLabelValues("queued", "0", "failure")))
	RecordAdmissionRejection("user_minute_billing_limit_exceeded")
	RecordAdmissionRejection("system_cpu_overloaded")
	RecordAdmissionRejection("untrusted-label")
	assert.Zero(t, metricValue(p.started), "pre-dispatch rejections must not start a model request")
	finish := BeginGatewayRequest(time.Now())
	assert.Equal(t, 1.0, metricValue(p.active))
	finish()
	finish()
	assert.Zero(t, metricValue(p.active), "finish must be idempotent")
	assert.Equal(t, 1.0, metricValue(p.started))
	p.recordResult(Sample{Model: "model-a", ChannelID: 2, LatencyMs: 3000, TtftMs: 500, HasTtft: true, OutputTokens: 250}, OutcomeSuccess)
	p.recordResult(Sample{Model: "model-a", ChannelID: 2, LatencyMs: 10}, OutcomeIgnored)
	p.recordUsage("model-a", 2, 1000, 250)
	RecordBilledQuota("model-a", 2, 50)
	RecordBilledQuota("model-a", 2, -10)
	assert.Equal(t, 250.0, metricValue(p.output.WithLabelValues("model-a", "2")))
	assert.Equal(t, 2.5, metricValue(p.generation.WithLabelValues("model-a", "2")))
	assert.Equal(t, 1000.0, metricValue(p.tokens.WithLabelValues("model-a", "2", "input")))
	assert.Equal(t, 50.0, metricValue(p.billed.WithLabelValues("model-a", "2")))
	assert.Equal(t, 10.0, metricValue(p.refunded.WithLabelValues("model-a", "2")))
	cacheInfo := &relaycommon.RelayInfo{OriginModelName: "cache-model"}
	p.recordUsage("cache-model", 0, 100, 25)
	RecordCacheUsage(cacheInfo, 800, 100, 60, 40, 0, true)
	assert.Equal(t, 1000.0, metricValue(p.tokens.WithLabelValues("cache-model", "0", "input")), "exclusive input includes cached tokens once")
	assert.Equal(t, 800.0, metricValue(p.cache.WithLabelValues("cache-model", "0", "read", "")))
	assert.Equal(t, 60.0, metricValue(p.cache.WithLabelValues("cache-model", "0", "write", "5m")))
	assert.Equal(t, 40.0, metricValue(p.cache.WithLabelValues("cache-model", "0", "write", "1h")))
	RecordCacheUsage(cacheInfo, 20, 0, 0, 0, 0, false)
	assert.Equal(t, 1000.0, metricValue(p.tokens.WithLabelValues("cache-model", "0", "input")), "inclusive input must not add cache twice")
	// Unknown TTFT contributes no invented throughput observation.
	p.recordResult(Sample{Model: "model-a", ChannelID: 2, LatencyMs: 3000, OutputTokens: 100}, OutcomeSuccess)
	assert.Equal(t, 250.0, metricValue(p.output.WithLabelValues("model-a", "2")))
	for _, tc := range []struct {
		header string
		status int
	}{{"", 401}, {"Bearer api-key", 401}, {"Bearer " + secret, 200}} {
		request := httptest.NewRequest(http.MethodGet, "/internal/metrics?token="+secret, nil)
		request.Header.Set("Authorization", tc.header)
		response := httptest.NewRecorder()
		ServePrometheus(response, request)
		assert.Equal(t, tc.status, response.Code)
		assert.NotContains(t, response.Body.String(), secret)
		if tc.status == 200 {
			assert.Contains(t, response.Body.String(), `new_api_request_duration_seconds_count{channel="2",model="model-a"} 2`)
			assert.Contains(t, response.Body.String(), `new_api_ttft_seconds_count{channel="2",model="model-a"} 1`)
		}
	}
	// The real server must release scraper connections so deployment can drain
	// without stopping monitoring or closing a live model response.
	server := httptest.NewServer(http.HandlerFunc(ServePrometheus))
	t.Cleanup(server.Close)
	client := server.Client()
	for range 2 {
		request, err := http.NewRequest(http.MethodGet, server.URL+"/internal/metrics", nil)
		require.NoError(t, err)
		request.Header.Set("Authorization", "Bearer "+secret)
		var reused atomic.Bool
		request = request.WithContext(httptrace.WithClientTrace(request.Context(), &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) },
		}))
		response, err := client.Do(request)
		require.NoError(t, err)
		_, readErr := io.Copy(io.Discard, response.Body)
		closeErr := response.Body.Close()
		require.NoError(t, readErr)
		require.NoError(t, closeErr)
		assert.Equal(t, http.StatusOK, response.StatusCode)
		assert.True(t, response.Close)
		assert.False(t, reused.Load())
	}
	// Cardinality overflow still counts traffic without retaining attacker names.
	for i := range 129 {
		p.recordUsage(fmt.Sprintf("extra-%d", i), 3, 1, 0)
		p.recordRequestTokens(&relaycommon.RelayInfo{
			OriginModelName:       fmt.Sprintf("extra-%d", i),
			ChannelMeta:           &relaycommon.ChannelMeta{ChannelId: 3},
			PerformanceTokenUsage: relaycommon.PerformanceTokenUsage{Input: 1, Recorded: true},
		})
	}
	assert.Greater(t, metricValue(p.tokens.WithLabelValues("other", "other", "input")), 0.0)
	response := httptest.NewRecorder()
	p.handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/internal/metrics", nil))
	assert.Contains(t, response.Body.String(), `new_api_admission_rejections_total{reason="user_concurrency_limit_exceeded"} 1`)
	assert.Contains(t, response.Body.String(), `new_api_admission_rejections_total{reason="user_billing_queue_busy"} 2`)
	for _, name := range []string{"queue", "account_lock", "transaction", "sync_transaction"} {
		assert.Contains(t, response.Body.String(), "new_api_ledger_"+name+"_seconds_count ")
	}
	assert.Contains(t, response.Body.String(), `new_api_admission_rejections_total{reason="user_minute_billing_limit_exceeded"} 1`)
	assert.Contains(t, response.Body.String(), `new_api_admission_rejections_total{reason="system_cpu_overloaded"} 1`)
	assert.NotContains(t, response.Body.String(), "untrusted-label")
	assert.Contains(t, response.Body.String(), `new_api_request_tokens_count{channel="other",kind="input",model="other"}`)
	t.Setenv("METRICS_TOKEN", "")
	response = httptest.NewRecorder()
	ServePrometheus(response, httptest.NewRequest(http.MethodGet, "/internal/metrics", nil))
	assert.Equal(t, http.StatusNotFound, response.Code)
}

func TestPrometheusRequestTokenDistributions(t *testing.T) {
	old := exportedMetrics
	exportedMetrics = newPrometheusMetrics("test-only-token-distribution-secret")
	t.Cleanup(func() { exportedMetrics = old; hotBuckets.Clear() })
	for _, tc := range []struct {
		name                                                      string
		input, output, read, write, write5m, write1h              int
		exclusive, missing, empty, channelTest, failed, estimated bool
		wantInput, wantWrite                                      float64
	}{
		{name: "inclusive", input: 1000, output: 50, read: 800, write: 100, write5m: 60, write1h: 40, wantInput: 1000, wantWrite: 100},
		{name: "exclusive", input: 100, output: 50, read: 800, write: 100, write5m: 60, write1h: 40, exclusive: true, wantInput: 1000, wantWrite: 100},
		{name: "write durations are parts, not extra tokens", input: 100, read: 800, write: 80, write5m: 40, write1h: 60, exclusive: true, wantInput: 1000, wantWrite: 100},
		{name: "zero output and cache", input: 80, wantInput: 80},
		{name: "zero input", output: 15},
		{name: "empty usage object", empty: true},
		{name: "negative usage is not a negative observation", input: -1, output: -2, read: -3, write: -4},
		{name: "missing usage", missing: true, failed: true},
		{name: "channel tests excluded", input: 1000, output: 50, channelTest: true},
		{name: "recorded usage survives final error", input: 1000, output: 50, read: 800, failed: true, wantInput: 1000},
		{name: "estimated usage excluded", input: 1000, output: 50, estimated: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &relaycommon.RelayInfo{OriginModelName: tc.name, StartTime: time.Now(), IsChannelTest: tc.channelTest}
			// Accounting counters and repeated snapshots are not completed requests.
			RecordChannelUsage(info, 9999, 99, 0)
			RecordCacheUsage(info, 9000, 0, 0, 0, 0, false)
			RecordRequestUsage(info, &dto.Usage{PromptTokens: 9999, CompletionTokens: 99}, false)
			var usage *dto.Usage
			if !tc.missing {
				usage = &dto.Usage{
					PromptTokens: tc.input, CompletionTokens: tc.output,
					PromptTokensDetails:         dto.InputTokenDetails{CachedTokens: tc.read, CachedCreationTokens: tc.write},
					ClaudeCacheCreation5mTokens: tc.write5m, ClaudeCacheCreation1hTokens: tc.write1h,
				}
				if tc.estimated {
					usage.BillingUsage = &dto.BillingUsage{Estimated: true}
				}
			}
			RecordRequestUsage(info, usage, tc.exclusive)
			families, err := exportedMetrics.registry.Gather()
			require.NoError(t, err)
			for _, family := range families {
				if family.GetName() == "new_api_request_tokens" {
					for _, metric := range family.Metric {
						for _, label := range metric.Label {
							assert.False(t, label.GetName() == "model" && label.GetValue() == tc.name, "settlement alone must not observe a completed request")
						}
					}
				}
			}
			var apiErr *types.NewAPIError
			if tc.failed {
				apiErr = types.InitOpenAIError("upstream failed", http.StatusBadGateway)
			}
			RecordRelayResult(t.Context(), info, apiErr)
			response := httptest.NewRecorder()
			exportedMetrics.handler.ServeHTTP(response, httptest.NewRequest(http.MethodGet, "/internal/metrics", nil))
			if tc.missing || tc.empty || tc.estimated || tc.channelTest {
				assert.NotContains(t, response.Body.String(), `new_api_request_tokens_count{channel="0",kind="input",model="`+tc.name+`"}`)
				return
			}
			for kind, want := range map[string]float64{"input": tc.wantInput, "output": float64(max(0, tc.output)), "cache_read": float64(max(0, tc.read)), "cache_write": tc.wantWrite} {
				metric, err := exportedMetrics.requestTokens.GetMetricWithLabelValues(tc.name, "0", kind)
				require.NoError(t, err)
				var sample promdto.Metric
				require.NoError(t, metric.(prometheus.Metric).Write(&sample))
				require.NotNil(t, sample.Histogram)
				assert.EqualValues(t, 1, sample.Histogram.GetSampleCount())
				assert.Equal(t, want, sample.Histogram.GetSampleSum())
				if want == 0 {
					assert.EqualValues(t, 1, sample.Histogram.Bucket[0].GetCumulativeCount(), "zero samples need a zero bucket so quantiles remain zero")
				}
			}
		})
	}
}

func TestRequestCacheHitCollector(t *testing.T) {
	old := exportedMetrics
	t.Cleanup(func() { exportedMetrics = old; hotBuckets.Clear() })
	for _, test := range []struct {
		name                             string
		usage                            *dto.Usage
		exclusive, channelTest, canceled bool
		want                             *float64
	}{
		{name: "inclusive", usage: &dto.Usage{PromptTokens: 1000, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 800}}, want: common.GetPointer(.8)},
		{name: "exclusive", usage: &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 800, CachedCreationTokens: 80}, ClaudeCacheCreation5mTokens: 60, ClaudeCacheCreation1hTokens: 40}, exclusive: true, want: common.GetPointer(.8)},
		{name: "zero cache", usage: &dto.Usage{PromptTokens: 100}, want: common.GetPointer(0.0)},
		{name: "all cache", usage: &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 100}}, want: common.GetPointer(1.0)},
		{name: "responses input", usage: &dto.Usage{InputTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 50}}, want: common.GetPointer(.5)},
		{name: "canceled with reported usage", usage: &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 50}}, canceled: true, want: common.GetPointer(.5)},
		{name: "missing usage"},
		{name: "empty usage", usage: &dto.Usage{}},
		{name: "zero input", usage: &dto.Usage{CompletionTokens: 10}},
		{name: "negative cache", usage: &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: -1}}},
		{name: "cache exceeds input", usage: &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 101}}},
		{name: "negative input", usage: &dto.Usage{PromptTokens: -1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 100}}, exclusive: true},
		{name: "saturated input", usage: &dto.Usage{PromptTokens: common.MaxQuota + 1, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 100}}},
		{name: "saturated exclusive total", usage: &dto.Usage{PromptTokens: common.MaxQuota, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 100}}, exclusive: true},
		{name: "invalid cache write", usage: &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 50, CachedCreationTokens: -1}}, exclusive: true},
		{name: "estimated usage", usage: &dto.Usage{PromptTokens: 100, BillingUsage: &dto.BillingUsage{Estimated: true}}},
		{name: "channel test", usage: &dto.Usage{PromptTokens: 100}, channelTest: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			p := newPrometheusMetrics("cache-hit-fixture")
			exportedMetrics = p
			stop := p.startCacheHitCollector(t.Context())
			t.Cleanup(stop)
			info := &relaycommon.RelayInfo{OriginModelName: "fixture-model", StartTime: time.Now(), IsChannelTest: test.channelTest}
			RecordRequestUsage(info, &dto.Usage{PromptTokens: 100, PromptTokensDetails: dto.InputTokenDetails{CachedTokens: 99}}, false)
			RecordRequestUsage(info, test.usage, test.exclusive)
			before, err := p.registry.Gather()
			require.NoError(t, err)
			for _, family := range before {
				assert.NotEqual(t, "new_api_request_cache_hit_ratio", family.GetName(), "usage snapshots alone are not completed requests")
			}
			ctx := t.Context()
			var apiErr *types.NewAPIError
			if test.canceled {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				cancel()
				apiErr = types.NewOpenAIError(context.Canceled, types.ErrorCodeDoRequestFailed, 500)
			}
			RecordRelayResult(ctx, info, apiErr)
			stop()
			families, err := p.registry.Gather()
			require.NoError(t, err)
			var histogram *promdto.Histogram
			for _, family := range families {
				if family.GetName() == "new_api_request_cache_hit_ratio" {
					require.Len(t, family.Metric, 1)
					histogram = family.Metric[0].Histogram
				}
			}
			if test.want == nil {
				assert.Nil(t, histogram, "unknown or invalid input cannot manufacture a cache ratio")
				return
			}
			require.NotNil(t, histogram)
			assert.EqualValues(t, 1, histogram.GetSampleCount())
			assert.Equal(t, *test.want, histogram.GetSampleSum())
			if *test.want == 0 {
				assert.EqualValues(t, 1, histogram.Bucket[0].GetCumulativeCount(), "zero-hit samples remain exactly zero in quantiles")
			}
		})
	}
}

func TestCacheHitCollectorNonblockingHandoffAndDrain(t *testing.T) {
	p := newPrometheusMetrics("cache-hit-fixture")
	p.cacheHitQueue = make(chan requestCacheHitSample, 1)
	p.cacheHitAccepting = true
	sample := requestCacheHitSample{model: "model", channel: "2", input: 100, read: 50}
	p.enqueueCacheHit(sample)
	p.enqueueCacheHit(sample)
	assert.Len(t, p.cacheHitQueue, 1, "a full collector queue must not block a request")
	p.cacheHitGate.Lock()
	p.enqueueCacheHit(sample)
	p.cacheHitGate.Unlock()
	var dropped promdto.Metric
	require.NoError(t, p.cacheHitDrops.Write(&dropped))
	assert.Equal(t, 2.0, dropped.GetCounter().GetValue(), "full queue and concurrent lifecycle lock are visible omissions")
	var lastDrop promdto.Metric
	require.NoError(t, p.cacheHitLastDrop.Write(&lastDrop))
	assert.Positive(t, lastDrop.GetGauge().GetValue(), "first drop is visible without a previous Prometheus counter sample")
	stop := p.startCacheHitCollector(t.Context())
	stop()
	stop()
	var observed promdto.Metric
	metric, err := p.cacheHit.GetMetricWithLabelValues("model", "2")
	require.NoError(t, err)
	require.NoError(t, metric.(prometheus.Metric).Write(&observed))
	assert.EqualValues(t, 1, observed.Histogram.GetSampleCount(), "shutdown drains each accepted observation once")
	assert.Equal(t, .5, observed.Histogram.GetSampleSum())
	p.enqueueCacheHit(sample)
	assert.Empty(t, p.cacheHitQueue, "late request completion cannot strand samples after the consumer stops")
	require.NoError(t, p.cacheHitDrops.Write(&dropped))
	assert.Equal(t, 3.0, dropped.GetCounter().GetValue())
	t.Run("bounded model cardinality", func(t *testing.T) {
		p := newPrometheusMetrics("bounded-cache-hit-fixture")
		stop := p.startCacheHitCollector(t.Context())
		t.Cleanup(stop)
		for i := range 130 {
			p.recordRequestTokens(&relaycommon.RelayInfo{
				OriginModelName: fmt.Sprintf("model-%d", i), ChannelMeta: &relaycommon.ChannelMeta{ChannelId: 2},
				PerformanceTokenUsage:    relaycommon.PerformanceTokenUsage{Input: 100, CacheRead: 50, Recorded: true},
				PerformanceCacheHitValid: true,
			})
		}
		stop()
		families, err := p.registry.Gather()
		require.NoError(t, err)
		found := false
		for _, family := range families {
			if family.GetName() != "new_api_request_cache_hit_ratio" {
				continue
			}
			found = true
			assert.Len(t, family.Metric, 129, "128 model/channel pairs plus one overflow series")
			count := uint64(0)
			for _, metric := range family.Metric {
				count += metric.Histogram.GetSampleCount()
			}
			assert.EqualValues(t, 130, count, "overflow keeps the observations without retaining new labels")
		}
		assert.True(t, found)
	})
}

func TestDashboardCacheHitPercentiles(t *testing.T) {
	end := time.Now().Add(-time.Minute).Unix() / 5 * 5
	for _, test := range []struct {
		name                     string
		partial, absent, instant bool
	}{
		{name: "complete sampled interval", instant: true},
		{name: "mixed collectors or dropped samples", partial: true, instant: true},
		{name: "unavailable old history", absent: true, instant: true},
		{name: "range coverage metadata", partial: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			usePrometheusQueryFixture(t, func(w http.ResponseWriter, r *http.Request) {
				require.NoError(t, r.ParseForm())
				expression := r.Form.Get("query")
				assert.Contains(t, expression, "histogram_quantile(")
				assert.Contains(t, expression, "sum by (le)(increase(new_api_request_cache_hit_ratio_bucket")
				assert.Contains(t, expression, `on(job,instance,node,slot)`)
				assert.Contains(t, expression, "new_api_request_cache_hit_last_drop_seconds")
				rows := []map[string]any{}
				kind := "vector"
				if !test.instant {
					kind = "matrix"
				}
				if !test.absent {
					for index, value := range []string{"90", "99"} {
						row := map[string]any{"metric": map[string]string{"dashboard_ref": fmt.Sprintf("q%d", index)}}
						if test.instant {
							row["value"] = []any{end - 1, value}
						} else {
							row["values"] = [][]any{{end - 60, value}, {end - 5, value}}
						}
						rows = append(rows, row)
					}
				}
				if test.partial {
					row := map[string]any{"metric": map[string]string{"dashboard_ref": "q0", "cache_hit_coverage": "partial"}}
					if test.instant {
						row["value"] = []any{end - 1, "1"}
					} else {
						row["values"] = [][]any{{end - 60, "1"}}
					}
					rows = append(rows, row)
				}
				body, err := common.Marshal(map[string]any{"status": "success", "data": map[string]any{"resultType": kind, "result": rows}})
				require.NoError(t, err)
				_, _ = w.Write(body)
			})
			query := model.DashboardQuery{From: (end - 60) * 1000, To: end * 1000, IntervalMS: 5000, Queries: []model.DashboardTarget{
				{RefID: "P95", Metric: "monitor_cache_hit_p95_percent", Instant: test.instant},
				{RefID: "P99", Metric: "monitor_cache_hit_p99_percent", Instant: test.instant},
			}}
			result, err := QueryDashboardCompleteData(t.Context(), query)
			require.NoError(t, err)
			require.Len(t, result.Series, 2, "coverage metadata never becomes a chart series")
			require.Len(t, result.Coverage, 2)
			for _, series := range result.Series {
				assert.NotContains(t, series.Labels, "cache_hit_coverage")
				if test.absent {
					assert.Nil(t, series.Points[0].Value)
				}
			}
			for _, coverage := range result.Coverage {
				assert.Equal(t, "percent", coverage.Unit)
				if test.absent {
					assert.Equal(t, "monitoring_no_samples", coverage.Reason)
				} else if test.partial && coverage.RefID == "P95" {
					assert.Equal(t, "partial", coverage.Status)
					assert.Equal(t, "monitoring_cache_hit_partial", coverage.Reason)
				} else {
					assert.Equal(t, "ok", coverage.Status)
					assert.Equal(t, "monitoring_cache_hit_distribution", coverage.Reason)
				}
			}
		})
	}
	queries := map[string]string{}
	for name, target := range map[string]model.DashboardTarget{
		"p95_all":      {Metric: "monitor_cache_hit_p95_percent"},
		"p99_all":      {Metric: "monitor_cache_hit_p99_percent"},
		"p95_nodes":    {Metric: "monitor_cache_hit_p95_percent", GroupBy: "node"},
		"p99_selected": {Metric: "monitor_cache_hit_p99_percent", Filters: model.DashboardFilters{Nodes: []string{"node-b"}, Models: []string{"model-a"}, Channels: []int{2}}},
	} {
		queries[name], _ = dashboardMonitoringExpression(target, 60, 20)
		queries["coverage_"+name] = dashboardCacheHitCoverageExpression(target, 60)
	}
	for _, target := range []model.DashboardTarget{
		{Metric: "monitor_cache_hit_p95_percent", Filters: model.DashboardFilters{Users: []string{"user"}}},
		{Metric: "monitor_cache_hit_p99_percent", GroupBy: "group"},
	} {
		expression, _ := dashboardMonitoringExpression(target, 60, 20)
		assert.Empty(t, expression, "unsupported scopes cannot silently query global data")
	}
	if path := os.Getenv("TEST_CACHE_HIT_PROMQL_EXPORT"); path != "" {
		encoded, err := common.Marshal(queries)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(path, encoded, 0o600))
	}
}

func TestClassifyRelayOutcome(t *testing.T) {
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		err  *types.NewAPIError
		want Outcome
	}{
		{"success", context.Background(), nil, OutcomeSuccess},
		{"upstream bad request", context.Background(), types.InitOpenAIError("unknown", 400), OutcomeIgnored},
		{"upstream credentials returned as 400", context.Background(), types.InitOpenAIError("invalid_api_key", 400), OutcomeFailure},
		{"wrapped credentials keep their cause", context.Background(), types.NewErrorWithStatusCode(types.InitOpenAIError("invalid_api_key", 400), types.ErrorCodeInvalidRequest, 400), OutcomeFailure},
		{"upstream context limit returned as 500", context.Background(), types.InitOpenAIError("context_length_exceeded", 500), OutcomeIgnored},
		{"local rate limit", context.Background(), types.NewErrorWithStatusCode(errors.New("limited"), types.ErrorCodeInvalidRequest, 429), OutcomeLimited},
		{"local spend pacing", context.Background(), types.NewErrorWithStatusCode(errors.New("limited"), "user_minute_billing_limit_exceeded", 429), OutcomeLimited},
		{"account-specific admission queue", context.Background(), types.NewErrorWithStatusCode(errors.New("busy"), "user_billing_queue_busy", 429), OutcomeFailure},
		{"local user-channel limit", context.Background(), types.NewErrorWithStatusCode(errors.New("limited"), "channel_daily_billing_limit", 403), OutcomeLimited},
		{"provider queue rejection", context.Background(), types.InitOpenAIError("user_billing_queue_busy", 429), OutcomeFailure},
		{"local daily limit", context.Background(), types.NewErrorWithStatusCode(errors.New("limited"), "daily_billing_limit", 403), OutcomeLimited},
		{"daily service unavailable", context.Background(), types.NewErrorWithStatusCode(errors.New("unavailable"), "daily_billing_limit", 503), OutcomeFailure},
		{"upstream daily quota lookalike", context.Background(), types.InitOpenAIError("daily_billing_limit", 403), OutcomeFailure},
		{"upstream rate limit", context.Background(), types.InitOpenAIError("rate_limit_exceeded", 429), OutcomeFailure},
		{"upstream 429 with a generic validation envelope", context.Background(), types.WithOpenAIError(types.OpenAIError{Type: "invalid_request_error", Message: "Too many requests"}, 429), OutcomeFailure},
		{"wrapped upstream 429 retains its origin", context.Background(), types.NewErrorWithStatusCode(types.InitOpenAIError("rate_limit_exceeded", 429), types.ErrorCodeInvalidRequest, 429), OutcomeFailure},
		{"local quota", context.Background(), types.NewError(errors.New("quota"), types.ErrorCodeInsufficientUserQuota), OutcomeIgnored},
		{"local violation fee", context.Background(), types.NewError(errors.New("csam"), types.ErrorCodeViolationFeeGrokCSAM), OutcomeIgnored},
		{"upstream quota", context.Background(), types.InitOpenAIError("insufficient_quota", 429), OutcomeFailure},
		{"upstream gateway quota", context.Background(), types.InitOpenAIError(types.ErrorCodeInsufficientUserQuota, 403), OutcomeFailure},
		{"unavailable channel", context.Background(), types.NewErrorWithStatusCode(errors.New("disabled"), types.ErrorCodeGetChannelFailed, 403), OutcomeFailure},
		{"empty upstream response", context.Background(), types.NewError(errors.New("empty"), types.ErrorCodeEmptyResponse), OutcomeFailure},
		{"network failure", context.Background(), types.NewOpenAIError(errors.New("connection refused"), types.ErrorCodeDoRequestFailed, 500), OutcomeFailure},
		{"connection closed after non-stream response", canceled, nil, OutcomeSuccess},
		{"client cancellation", canceled, types.NewOpenAIError(errors.New("context canceled"), types.ErrorCodeDoRequestFailed, 500), OutcomeIgnored},
		{"upstream deadline", context.Background(), types.NewOpenAIError(context.DeadlineExceeded, types.ErrorCodeDoRequestFailed, 504), OutcomeFailure},
	} {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ClassifyRelayOutcome(tc.ctx, &relaycommon.RelayInfo{}, tc.err))
		})
	}
	assert.Equal(t, OutcomeIgnored, ClassifyRelayOutcome(context.Background(), &relaycommon.RelayInfo{PerformanceBusinessRejection: true}, nil))
}

func TestPrometheusNeutralOutcomes(t *testing.T) {
	old := exportedMetrics
	p := newPrometheusMetrics("fetch-404-diagnostic-secret")
	exportedMetrics = p
	t.Cleanup(func() { exportedMetrics = old })
	info := &relaycommon.RelayInfo{OriginModelName: constant.DeepSeekFetchModel, PerformanceFetchTarget404: true, StartTime: time.Now()}
	apiErr := types.WithOpenAIError(types.OpenAIError{Message: "failed to fetch URL", Code: "not_found_error"}, http.StatusNotFound)
	RecordRelayResult(t.Context(), info, apiErr)
	limit := types.NewErrorWithStatusCode(errors.New("limit reached"), "daily_billing_limit", http.StatusForbidden)
	modelInfo := &relaycommon.RelayInfo{OriginModelName: "daily-limit-model", StartTime: time.Now()}
	RecordRelayResult(t.Context(), modelInfo, limit)
	require.Nil(t, RelayObservation(t.Context(), modelInfo, limit))
	families, err := p.registry.Gather()
	require.NoError(t, err)
	counts := map[string]float64{}
	for _, family := range families {
		if family.GetName() == "new_api_request_duration_seconds" {
			require.FailNow(t, "a target miss or a policy rejection must not contribute a latency sample")
		}
		if family.GetName() != "new_api_requests_total" {
			continue
		}
		for _, metric := range family.Metric {
			for _, label := range metric.Label {
				if label.GetName() == "outcome" {
					counts[label.GetValue()] += metric.GetCounter().GetValue()
				}
			}
		}
	}
	assert.Equal(t, map[string]float64{"fetch_404": 1, "limited": 1, "success": 0, "failure": 0}, counts)
	assert.Equal(t, OutcomeSuccess, ClassifyRelayOutcome(t.Context(), info, nil))
	assert.Equal(t, OutcomeFailure, ClassifyRelayOutcome(t.Context(), info, types.NewError(errors.New("relay panic"), types.ErrorCodeBadResponse)))
}

func TestStreamOutcomeClassification(t *testing.T) {
	for _, tc := range []struct {
		name string
		mark func(*relaycommon.StreamStatus)
		end  relaycommon.StreamEndReason
		want Outcome
	}{
		{"completed", (*relaycommon.StreamStatus).MarkCompleted, relaycommon.StreamEndReasonEOF, OutcomeSuccess},
		{"business rejection", func(s *relaycommon.StreamStatus) { s.MarkFailed("context_length_exceeded", "", 0) }, relaycommon.StreamEndReasonEOF, OutcomeIgnored},
		{"service error", func(s *relaycommon.StreamStatus) { s.MarkFailed("server_error", "", 0) }, relaycommon.StreamEndReasonEOF, OutcomeFailure},
		{"error after completion", func(s *relaycommon.StreamStatus) { s.MarkCompleted(); s.MarkFailed("", "server_error", 0) }, relaycommon.StreamEndReasonEOF, OutcomeFailure},
		{"output limit", func(s *relaycommon.StreamStatus) { s.MarkIncomplete("max_output_tokens") }, relaycommon.StreamEndReasonEOF, OutcomeSuccess},
		{"content filter", func(s *relaycommon.StreamStatus) { s.MarkIncomplete("content_filter") }, relaycommon.StreamEndReasonEOF, OutcomeIgnored},
		{"client cancel", (*relaycommon.StreamStatus).MarkCancelled, relaycommon.StreamEndReasonEOF, OutcomeIgnored},
		{"client gone", nil, relaycommon.StreamEndReasonClientGone, OutcomeIgnored},
		{"timeout", nil, relaycommon.StreamEndReasonTimeout, OutcomeFailure},
		{"missing terminal", nil, relaycommon.StreamEndReasonEOF, OutcomeFailure},
		{"done marker without terminal", nil, relaycommon.StreamEndReasonDone, OutcomeSuccess},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stream := relaycommon.NewStreamStatus()
			stream.RequireTerminal()
			if tc.mark != nil {
				tc.mark(stream)
			}
			stream.SetEndReason(tc.end, nil)
			assert.Equal(t, tc.want, ClassifyRelayOutcome(context.Background(), &relaycommon.RelayInfo{StreamStatus: stream}, nil))
		})
	}
}

func TestClientCancellationDuringUpstreamRead(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream := relaycommon.NewStreamStatus()
	stream.RequireTerminal()
	stream.SetEndReason(relaycommon.StreamEndReasonScannerErr, errors.New("reader closed"))
	assert.Equal(t, OutcomeIgnored, ClassifyRelayOutcome(ctx, &relaycommon.RelayInfo{StreamStatus: stream}, nil))

	// Completion and explicit upstream failures remain observed even if the
	// client closes immediately after the terminal event.
	completed := relaycommon.NewStreamStatus()
	completed.RequireTerminal()
	completed.MarkCompleted()
	completed.SetEndReason(relaycommon.StreamEndReasonEOF, nil)
	assert.Equal(t, OutcomeSuccess, ClassifyRelayOutcome(ctx, &relaycommon.RelayInfo{IsStream: true, StreamStatus: completed}, nil))
	failed := relaycommon.NewStreamStatus()
	failed.MarkFailed("invalid_api_key", "authentication_error", 401)
	failed.SetEndReason(relaycommon.StreamEndReasonEOF, nil)
	assert.Equal(t, OutcomeFailure, ClassifyRelayOutcome(ctx, &relaycommon.RelayInfo{IsStream: true, StreamStatus: failed}, nil))

	deadline := relaycommon.NewStreamStatus()
	deadline.SetEndReason(relaycommon.StreamEndReasonClientGone, context.DeadlineExceeded)
	assert.Equal(t, OutcomeFailure, ClassifyRelayOutcome(context.Background(), &relaycommon.RelayInfo{StreamStatus: deadline}, nil))
}

func TestPerformanceWindowIncludesCurrentHour(t *testing.T) {
	now := time.Date(2026, 9, 14, 12, 37, 0, 0, time.UTC)
	start, end := queryWindow(now, 24)
	assert.Equal(t, time.Date(2026, 9, 13, 13, 0, 0, 0, time.UTC).Unix(), start)
	assert.Equal(t, now.Unix(), end)
}

func TestHourlySuccessSeriesWeightsSmallerBuckets(t *testing.T) {
	points := recentSuccessSeries(map[int64]counters{
		3600: {requestCount: 100, successCount: 100},
		3900: {requestCount: 1},
		7200: {requestCount: 1, successCount: 1},
	})
	assert.Equal(t, []SuccessRatePoint{{Ts: 3600, SuccessRate: 99.01}, {Ts: 7200, SuccessRate: 100}}, points)
}

func TestRecentHistoryRejectsOversizedModelLists(t *testing.T) {
	_, err := QuerySummaryAll(24, nil, make([]string, 51)...)
	require.EqualError(t, err, "Invalid parameters")
}

// Terminal task sampling: success/failure counts, end-to-end latency, and
// token throughput only for successful tasks that report tokens.
func TestRecordTaskResultSamplesTerminalTasks(t *testing.T) {
	hotBuckets.Clear()
	t.Cleanup(func() { hotBuckets.Clear() })
	now := time.Now().Unix()
	RecordTaskResult(&model.Task{
		Status:     model.TaskStatusSuccess,
		Group:      "a",
		SubmitTime: now - 120,
		StartTime:  now - 100,
		FinishTime: now,
		Properties: model.Properties{OriginModelName: "video-model"},
	}, &relaycommon.TaskInfo{TotalTokens: 5000})
	RecordTaskResult(&model.Task{
		Status:     model.TaskStatusFailure,
		Group:      "a",
		SubmitTime: now - 60,
		FinishTime: now,
		Properties: model.Properties{OriginModelName: "video-model"},
	}, relaycommon.FailTaskInfo("boom"))
	RecordTaskResult(&model.Task{Status: model.TaskStatusSuccess, FinishTime: now}, nil)

	assert.Equal(t, map[bucketKey]counters{
		{model: "video-model", group: "a"}: {
			requestCount:   2,
			successCount:   1,
			totalLatencyMs: 180000,
			outputTokens:   5000,
			generationMs:   100000,
		},
	}, mergedHotBuckets())
}

// Immediate submit results: only successes are sampled, timed from relay start.
func TestRecordImmediateTaskResultSamplesSuccessOnly(t *testing.T) {
	hotBuckets.Clear()
	t.Cleanup(func() { hotBuckets.Clear() })
	info := &relaycommon.RelayInfo{OriginModelName: "image-model", UsingGroup: "a", StartTime: time.Now().Add(-2 * time.Second)}
	RecordImmediateTaskResult(info, &relaycommon.TaskInfo{Status: model.TaskStatusSuccess, TotalTokens: 4096})
	RecordImmediateTaskResult(info, relaycommon.FailTaskInfo("boom"))
	RecordImmediateTaskResult(info, &relaycommon.TaskInfo{Status: model.TaskStatusInProgress})
	RecordImmediateTaskResult(info, nil)

	merged := mergedHotBuckets()
	require.Len(t, merged, 1)
	got := merged[bucketKey{model: "image-model", group: "a"}]
	assert.GreaterOrEqual(t, got.totalLatencyMs, int64(2000))
	assert.Equal(t, counters{
		requestCount:   1,
		successCount:   1,
		totalLatencyMs: got.totalLatencyMs,
		outputTokens:   4096,
		generationMs:   got.totalLatencyMs,
	}, got)
}

func mergedHotBuckets() map[bucketKey]counters {
	merged := map[bucketKey]counters{}
	hotBuckets.Range(func(key, value any) bool {
		k := key.(bucketKey)
		k.bucketTs = 0
		mergeCounters(merged, k, value.(*atomicBucket).snapshot())
		return true
	})
	return merged
}

// Changes to the monitoring setting must not invent idle hours or carry an
// interrupted stream into a new monitoring period.
func TestGatewayLoadMonitoringGap(t *testing.T) {
	const key = "perf_metrics_setting.enabled"
	original := config.GlobalConfig.ExportAllConfigs()[key]
	t.Cleanup(func() { require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{key: original})) })
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{key: "true"}))
	now := time.Unix(3601, 0)
	worker := gatewayLoadCollector{now: func() time.Time { return now }}
	worker.start()
	interrupted := worker.begin(now)
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{key: "false"}))
	now = now.Add(time.Hour)
	worker.begin(now)()
	now = now.Add(time.Hour)
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{key: "true"}))
	worker.begin(now)()
	interrupted()
	_, buckets := worker.snapshot(0, 0)
	require.Len(t, buckets, 2)
	assert.NotContains(t, buckets, int64(7200))
	assert.Equal(t, int64(1), buckets[10800].peak)
	assert.Equal(t, latencyHistogram{0: 1}, buckets[10800].counts)
}

// TEST_PERF_MYSQL_DSN / TEST_PERF_POSTGRES_DSN optionally run the aggregation
// against isolated real MySQL/PostgreSQL databases.
func TestPerformanceAggregationAndFlush(t *testing.T) {
	const settingKey = "perf_metrics_setting.enabled"
	original := config.GlobalConfig.ExportAllConfigs()[settingKey]
	require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{settingKey: "true"}))
	t.Cleanup(func() { require.NoError(t, config.GlobalConfig.LoadFromDB(map[string]string{settingKey: original})) })
	for _, dialect := range []struct{ name, env string }{
		{"sqlite", ""}, {"mysql", "TEST_PERF_MYSQL_DSN"}, {"postgres", "TEST_PERF_POSTGRES_DSN"},
	} {
		t.Run(dialect.name, func(t *testing.T) {
			dsn := ""
			if dialect.env != "" {
				dsn = os.Getenv(dialect.env)
				if dsn == "" {
					t.Skip("isolated test database DSN is not configured")
				}
			}
			t.Setenv("SQL_DSN", dsn)
			oldDB, oldPath, oldMaster, oldRedis := model.DB, common.SQLitePath, common.IsMasterNode, common.RedisEnabled
			oldType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
			common.SQLitePath, common.IsMasterNode, common.RedisEnabled = filepath.Join(t.TempDir(), "perf.db"), false, false
			hotBuckets.Clear()
			channelBuckets.Clear()
			t.Cleanup(func() {
				model.DB, common.SQLitePath, common.IsMasterNode, common.RedisEnabled = oldDB, oldPath, oldMaster, oldRedis
				common.SetDatabaseTypes(oldType, oldLogType)
				hotBuckets.Clear()
				channelBuckets.Clear()
			})
			require.NoError(t, model.InitDB())
			db := model.DB
			sqlDB, err := db.DB()
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, sqlDB.Close()) })
			require.NoError(t, db.Migrator().DropTable(&model.PerfMetric{}, &model.GatewayLoadHour{}, &model.ChannelPerfMetric{}, &model.Channel{}))
			require.NoError(t, db.AutoMigrate(&model.PerfMetric{}, &model.GatewayLoadHour{}, &model.ChannelPerfMetric{}, &model.Channel{}))
			versionQuery := "SELECT version()"
			if dialect.name == "sqlite" {
				versionQuery = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(versionQuery).Scan(&version).Error)
			t.Logf("database version: %s", version)

			for _, channel := range []bool{false, true} {
				t.Run(fmt.Sprintf("recording during SQL channel=%t", channel), func(t *testing.T) {
					name := fmt.Sprintf("handoff-%t", channel)
					sample := Sample{Model: name, Group: "handoff", ChannelID: 1, Success: true, LatencyMs: 30, OutputTokens: 4, GenerationMs: 20}
					record := func() {
						if channel {
							recordChannelSample(sample, SourceRequest, time.Now().Unix(), sourceTaskAttempt)
						} else {
							Record(sample)
						}
					}
					flush := flushAggregateMetrics
					table := "perf_metrics"
					if channel {
						flush, table = FlushChannelMetrics, "channel_perf_metrics"
					}
					query := func() (int64, error) {
						if channel {
							rows, err := queryChannelBuckets(name, 1, nil, 24, SourceRequest)
							var count int64
							for _, row := range rows {
								count += row.requestCount
							}
							return count, err
						}
						result, err := QueryAdminSummary(24, []string{"handoff"}, false)
						for _, item := range result.Models {
							if item.ModelName == name {
								return item.RequestCount, err
							}
						}
						return 0, err
					}
					failure := errors.New("test metric flush unavailable")
					for _, writing := range []bool{true, false} {
						t.Run(fmt.Sprintf("writing=%t", writing), func(t *testing.T) {
							entered, release := make(chan struct{}), make(chan struct{})
							var once sync.Once
							var workers sync.WaitGroup
							defer workers.Wait()
							defer close(release)
							callback := func(tx *gorm.DB) {
								if tx.Statement.Table != table {
									return
								}
								once.Do(func() { close(entered) })
								<-release
								if writing {
									tx.AddError(failure)
								}
							}
							if writing {
								record()
								require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:metric-handoff", callback))
								t.Cleanup(func() { require.NoError(t, db.Callback().Create().Remove("test:metric-handoff")) })
							} else {
								require.NoError(t, db.Callback().Query().Before("gorm:query").Register("test:metric-handoff", callback))
								t.Cleanup(func() { require.NoError(t, db.Callback().Query().Remove("test:metric-handoff")) })
							}
							result := make(chan error, 1)
							workers.Go(func() {
								if writing {
									result <- flush()
								} else {
									_, err := query()
									result <- err
								}
							})
							select {
							case <-entered:
							case <-time.After(5 * time.Second):
								t.Fatal("SQL callback was not reached")
							}
							recorded := make(chan struct{})
							workers.Go(func() { record(); close(recorded) })
							select {
							case <-recorded:
							case <-time.After(5 * time.Second):
								t.Fatal("request recording waited for the blocked SQL operation")
							}
							// The deferred release runs only after recording finishes.
							t.Cleanup(func() {
								if writing {
									assert.ErrorIs(t, <-result, failure)
								} else {
									assert.NoError(t, <-result)
								}
							})
						})
						count, err := query()
						require.NoError(t, err)
						want := int64(2)
						if !writing {
							want = 3
						}
						assert.Equal(t, want, count, "failed writes and concurrent arrivals remain visible exactly once")
						require.NoError(t, flush())
						require.NoError(t, flush())
						count, err = query()
						require.NoError(t, err)
						assert.Equal(t, want, count, "successful retry and repeated flush do not duplicate samples")
					}
				})
			}
			hotBuckets.Clear()
			channelBuckets.Clear()
			require.NoError(t, db.Where("model_name LIKE ?", "handoff-%").Delete(&model.PerfMetric{}).Error)
			require.NoError(t, db.Where("model_name LIKE ?", "handoff-%").Delete(&model.ChannelPerfMetric{}).Error)

			now := time.Now()
			start, _ := queryWindow(now, 24)
			hour := now.Unix() - now.Unix()%3600 - 3600
			// Historical counters remain usable without reclassification or migration.
			for _, row := range []model.PerfMetric{
				{ModelName: "test-model", Group: "a", BucketTs: hour, RequestCount: 100, SuccessCount: 100, TotalLatencyMs: 100000, TtftCount: 100, TtftSumMs: 10000, OutputTokens: 200, GenerationMs: 40000},
				{ModelName: "test-model", Group: "inactive", BucketTs: hour, RequestCount: 100},
				{ModelName: "test-model", Group: "a", BucketTs: start - 3600, RequestCount: 100},
			} {
				require.NoError(t, model.UpsertPerfMetric(&row))
			}
			groups := []string{"a", "b"}

			RecordRelayResult(context.Background(), &relaycommon.RelayInfo{OriginModelName: "test-model", UsingGroup: "b", StartTime: now}, types.InitOpenAIError("unknown", 400))
			businessRejected, err := QuerySummaryAll(24, groups)
			require.NoError(t, err)
			require.NotNil(t, businessRejected.Summary)
			assert.Equal(t, 100.0, businessRejected.Summary.SuccessRate)

			failure := &atomicBucket{}
			failure.add(Sample{LatencyMs: 2000})
			hotBuckets.Store(bucketKey{model: "test-model", group: "b", bucketTs: hour}, failure)
			before, err := Query(QueryParams{Model: "test-model", Hours: 24, AllowedGroups: groups})
			require.NoError(t, err)
			require.NotNil(t, before.Summary)
			assert.Equal(t, Summary{SuccessRate: 99.01, AvgLatencyMs: 1009, AvgTps: 5}, *before.Summary)
			assert.Equal(t, start, before.WindowStart)
			require.Len(t, before.Series, 1)
			assert.Equal(t, hour, before.Series[0].Ts)
			assert.InDelta(t, 99.01, before.Series[0].SuccessRate, 0.01)
			require.Len(t, before.Groups, 2)

			summary, err := QuerySummaryAll(24, groups)
			require.NoError(t, err)
			assert.Equal(t, before.Summary, summary.Summary)
			require.Len(t, summary.Models, 1)
			assert.Equal(t, 99.01, summary.Models[0].SuccessRate)
			assert.Equal(t, 99.01, summary.Models[0].RecentSuccessSeries[0].SuccessRate)
			encoded, err := common.Marshal(summary)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "request_count")
			assert.NotContains(t, string(encoded), "success_count")

			require.NoError(t, Flush())
			require.NoError(t, Flush())
			after, err := Query(QueryParams{Model: "test-model", Hours: 24, AllowedGroups: groups})
			require.NoError(t, err)
			assert.Equal(t, before.Summary, after.Summary)
			assert.Equal(t, before.Series, after.Series)

			RecordRelayResult(context.Background(), &relaycommon.RelayInfo{OriginModelName: "test-model", UsingGroup: "a", StartTime: now}, types.InitOpenAIError("context_length_exceeded", 400))
			after, err = Query(QueryParams{Model: "test-model", Hours: 24, AllowedGroups: groups})
			require.NoError(t, err)
			assert.Equal(t, before.Summary, after.Summary)
			onlyA, err := Query(QueryParams{Model: "test-model", Group: "a", Hours: 24, AllowedGroups: groups})
			require.NoError(t, err)
			assert.Equal(t, 100.0, onlyA.Summary.SuccessRate)
			empty, err := Query(QueryParams{Model: "missing", Hours: 24, AllowedGroups: groups})
			require.NoError(t, err)
			assert.Nil(t, empty.Summary)
			assert.Empty(t, empty.Series)

			require.NoError(t, model.UpsertPerfMetric(&model.PerfMetric{ModelName: "second-model", Group: "a", BucketTs: hour, RequestCount: 1, TtftCount: 1}))
			combined, err := QuerySummaryAll(24, groups)
			require.NoError(t, err)
			assert.Nil(t, combined.Diagnostics)
			report, err := QueryAdminSummary(24, groups, true)
			require.NoError(t, err)
			require.NotNil(t, report.Diagnostics)
			require.Len(t, report.Diagnostics.Hours, 24)
			assert.Equal(t, []ModelDiagnostics{
				{"test-model", RequestDiagnostics{RequestCount: 101, SuccessCount: 100, AvgLatencyMs: 1009, AvgTps: 5, AvgTtftMs: common.GetPointer(int64(100))}},
				{"second-model", RequestDiagnostics{RequestCount: 1, AvgTtftMs: common.GetPointer(int64(0))}},
			}, report.Diagnostics.Models)
			assert.Equal(t, RequestDiagnostics{RequestCount: 102, SuccessCount: 100, AvgLatencyMs: 1000, AvgTps: 5, AvgTtftMs: common.GetPointer(int64(99))}, report.Diagnostics.Total.RequestDiagnostics)
			assert.Equal(t, HourDiagnostics{hour, report.Diagnostics.Total}, report.Diagnostics.Hours[(hour-report.WindowStart)/3600])
			assert.Equal(t, HourDiagnostics{Ts: report.WindowStart}, report.Diagnostics.Hours[0])
			assert.Equal(t, 98.04, combined.Summary.SuccessRate)
			assert.Equal(t, 99.01, combined.Models[0].SuccessRate)

			t.Run("exact load samples survive flush and restart", func(t *testing.T) {
				base := time.Unix(hour-6*3600, 0)
				clock := base.Add(59*time.Minute + 58*time.Second)
				worker := gatewayLoadCollector{instance: "worker-1", now: func() time.Time { return clock }}
				worker.start()
				report := func(worker *gatewayLoadCollector) *GatewayDiagnostics {
					start, end := base.Add(-time.Hour).Unix(), clock.Unix()
					d := gatewayDiagnostics(nil, nil, counters{}, start, end)
					require.NoError(t, worker.fillDiagnostics(d, start, end))
					return d
				}

				before := report(&worker)
				assert.Nil(t, before.Hours[0].PeakConcurrency) // pre-upgrade
				assert.Equal(t, common.GetPointer(int64(0)), before.Total.PeakConcurrency)
				assert.Nil(t, before.Total.P95LatencyMs)
				assert.Equal(t, common.GetPointer(clock.Unix()), before.ObservedFrom)

				long := worker.begin(clock.Add(-100 * time.Millisecond))
				clock = clock.Add(500 * time.Millisecond)
				short := worker.begin(clock)
				clock = clock.Add(2 * time.Second)
				short()
				require.NoError(t, worker.flush()) // long request remains active across flush and two hour boundaries
				clock = base.Add(2*time.Hour + 2*time.Second)
				long()
				clock = base.Add(3*time.Hour + time.Second)

				initial := report(&worker)
				assert.Equal(t, common.GetPointer(int64(2)), initial.Hours[1].PeakConcurrency)
				assert.Nil(t, initial.Hours[1].P95LatencyMs)
				assert.Equal(t, common.GetPointer(int64(2)), initial.Hours[2].PeakConcurrency)
				assert.Equal(t, common.GetPointer(int64(2000)), initial.Hours[2].P95LatencyMs)
				assert.Equal(t, common.GetPointer(int64(1)), initial.Hours[3].PeakConcurrency)
				assert.Equal(t, common.GetPointer(int64(3604100)), initial.Hours[3].P95LatencyMs)
				assert.Equal(t, common.GetPointer(int64(0)), initial.Hours[4].PeakConcurrency)

				// Independent workers contribute samples to the same percentile; their peaks need not coincide.
				require.NoError(t, model.SaveGatewayLoadHour(&model.GatewayLoadHour{
					BucketTs: base.Unix() + 3600, InstanceID: "worker-2", ObservedFrom: base.Unix() + 3600,
					PeakConcurrency: 3, LatencyCounts: latencyHistogram{20: 38}.encode(),
				}))
				result := report(&worker)
				assert.Equal(t, LoadDiagnostics{
					PeakConcurrency: common.GetPointer(int64(3)), P95LatencyMs: common.GetPointer(int64(20)), LatencySampleCount: 40,
				}, result.Total.LoadDiagnostics)
				require.NoError(t, worker.flush())
				require.NoError(t, worker.flush())
				assert.Equal(t, result, report(&worker))
				assert.Equal(t, result, report(&gatewayLoadCollector{instance: "restarted"}))

				// A zero-millisecond completion is a measurement, and new samples can follow a flushed current hour.
				worker.begin(clock)()
				assert.Equal(t, common.GetPointer(int64(0)), report(&worker).Hours[4].P95LatencyMs)
				require.NoError(t, worker.flush())
				assert.Equal(t, int64(41), report(&gatewayLoadCollector{}).Total.LatencySampleCount)
			})

			t.Run("recent history does not change window summaries", func(t *testing.T) {
				for i := range 26 {
					require.NoError(t, model.UpsertPerfMetric(&model.PerfMetric{
						ModelName: "history-model", Group: "a", BucketTs: hour - int64(i+1)*6*3600,
						RequestCount: 1, SuccessCount: 1,
					}))
				}
				for _, row := range []model.PerfMetric{
					{ModelName: "history-model", Group: "a", BucketTs: hour + 60, RequestCount: 100, SuccessCount: 100},
					{ModelName: "history-model", Group: "inactive", BucketTs: hour + 120, RequestCount: 100},
					{ModelName: "history-model", Group: "a", BucketTs: hour + 2*3600, RequestCount: 1},
					{ModelName: "history-idle", Group: "a", BucketTs: hour - 3*24*3600, RequestCount: 1},
					{ModelName: "history-hidden", Group: "inactive", BucketTs: hour - 3*24*3600, RequestCount: 1},
				} {
					require.NoError(t, model.UpsertPerfMetric(&row))
				}
				require.NoError(t, db.Create(&model.PerfMetric{ModelName: "history-model", Group: "a", BucketTs: hour - 3600}).Error)
				hotFailure := &atomicBucket{}
				hotFailure.add(Sample{})
				hotBuckets.Store(bucketKey{model: "history-model", group: "b", bucketTs: hour + 120}, hotFailure)
				hotSuccess := &atomicBucket{}
				hotSuccess.add(Sample{Success: true})
				hotBuckets.Store(bucketKey{model: "history-hot", group: "a", bucketTs: hour}, hotSuccess)
				hiddenFailure := &atomicBucket{}
				hiddenFailure.add(Sample{})
				hotBuckets.Store(bucketKey{model: "history-hidden", group: "inactive", bucketTs: hour}, hiddenFailure)

				window, err := QuerySummaryAll(24, groups)
				require.NoError(t, err)
				history, err := QuerySummaryAll(24, groups, "history-model", "history-idle", "history-hidden", "history-hot", "missing")
				require.NoError(t, err)
				assert.Equal(t, window.Summary, history.Summary)
				assert.ElementsMatch(t, window.Models, history.Models)
				assert.Equal(t, window.WindowStart, history.WindowStart)
				points := history.RecentSuccessSeries["history-model"]
				require.Len(t, points, 24)
				expected := make([]SuccessRatePoint, 0, 24)
				for i := 23; i > 0; i-- {
					expected = append(expected, SuccessRatePoint{Ts: hour - int64(i)*6*3600, SuccessRate: 100})
				}
				expected = append(expected, SuccessRatePoint{Ts: hour, SuccessRate: 99.01})
				assert.Equal(t, expected, points)
				assert.Equal(t, []SuccessRatePoint{{Ts: hour - 3*24*3600, SuccessRate: 0}}, history.RecentSuccessSeries["history-idle"])
				assert.Equal(t, []SuccessRatePoint{{Ts: hour, SuccessRate: 100}}, history.RecentSuccessSeries["history-hot"])
				assert.Empty(t, history.RecentSuccessSeries["history-hidden"])
				assert.Empty(t, history.RecentSuccessSeries["missing"])

				denied, err := QuerySummaryAll(24, []string{}, "history-model", "history-hidden")
				require.NoError(t, err)
				assert.Empty(t, denied.RecentSuccessSeries)
				require.NoError(t, Flush())
				persisted, err := QuerySummaryAll(24, groups, "history-model", "history-hot")
				require.NoError(t, err)
				assert.Equal(t, points, persisted.RecentSuccessSeries["history-model"])
				assert.Equal(t, history.RecentSuccessSeries["history-hot"], persisted.RecentSuccessSeries["history-hot"])
			})

			t.Run("recent history stops at the 7 day boundary even with fewer than 24 samples", func(t *testing.T) {
				historyStart, _ := queryWindow(now, 7*24)
				for _, row := range []model.PerfMetric{
					{ModelName: "history-boundary", Group: "a", BucketTs: historyStart, RequestCount: 1, SuccessCount: 1},
					{ModelName: "history-boundary", Group: "a", BucketTs: historyStart - 3600, RequestCount: 1},
					{ModelName: "history-expired", Group: "a", BucketTs: historyStart - 3600, RequestCount: 1},
				} {
					require.NoError(t, model.UpsertPerfMetric(&row))
				}
				hotExpired := &atomicBucket{}
				hotExpired.add(Sample{Success: true})
				hotBuckets.Store(bucketKey{model: "history-hot-expired", group: "a", bucketTs: historyStart - 3600}, hotExpired)
				hotBoundary := &atomicBucket{}
				hotBoundary.add(Sample{Success: true})
				hotBuckets.Store(bucketKey{model: "history-hot-boundary", group: "a", bucketTs: historyStart}, hotBoundary)

				history, err := QuerySummaryAll(24, groups, "history-boundary", "history-expired", "history-hot-expired", "history-hot-boundary")
				require.NoError(t, err)
				assert.Equal(t, []SuccessRatePoint{{Ts: historyStart, SuccessRate: 100}}, history.RecentSuccessSeries["history-boundary"])
				assert.Equal(t, []SuccessRatePoint{{Ts: historyStart, SuccessRate: 100}}, history.RecentSuccessSeries["history-hot-boundary"])
				assert.Empty(t, history.RecentSuccessSeries["history-expired"])
				assert.Empty(t, history.RecentSuccessSeries["history-hot-expired"])
			})
			t.Run("visible routes isolate probe rounds and requests", func(t *testing.T) {
				require.NoError(t, db.AutoMigrate(&model.ChannelModelActivity{}, &model.ChannelKeyObservation{}))
				const shared = "scope-shared"
				const hidden = "scope-hidden"
				const archived = "scope-archived"
				settings := `{"group_models":{"ds":["scope-shared","scope-archived"],"other":["scope-hidden"]}}`
				channels := []model.Channel{
					{Name: "mixed", Key: "test", Group: "ds,other,also-ds", Models: shared + "," + hidden + "," + archived, Setting: &settings, Status: common.ChannelStatusEnabled},
					{Name: "second", Key: "test", Group: "ds", Models: shared, Status: common.ChannelStatusEnabled},
					{Name: "hidden", Key: "test", Group: "other", Models: shared, Status: common.ChannelStatusEnabled},
					{Name: "disabled", Key: "test", Group: "ds", Models: shared, Status: common.ChannelStatusManuallyDisabled},
				}
				require.NoError(t, db.Create(&channels).Error)
				first, second, private := channels[0].Id, channels[1].Id, channels[2].Id
				access := QueryParams{Model: shared, Hours: 24, AllowedGroups: []string{"ds", "also-ds"}, VisibleModels: map[string]bool{shared: true}}
				row := func(id int, name, g, source string, window int64, n, ok, latency int64) {
					t.Helper()
					require.NoError(t, model.UpsertChannelPerfMetric(&model.ChannelPerfMetric{ChannelID: id, ModelName: name, Group: g, Source: source, BucketTs: window, RequestCount: n, SuccessCount: ok, TotalLatencyMs: latency}))
				}
				// Neither a final outcome from a currently invisible route nor an
				// unscoped legacy/global history row can affect this account.
				row(private, shared, "ds", SourceRelayResult, hour, 900, 900, 900000)
				row(channels[3].Id, shared, "ds", SourceRequest, hour, 900, 900, 900000)
				row(0, shared, "", SourceAvailabilityAll, hour, 900, 900, 900000)
				row(0, shared, "ds", SourceAvailability, hour, 900, 900, 900000)
				row(0, shared, "ds", SourceRelayResult, hour, 900, 900, 900000)
				row(first, hidden, "", SourceProbe, hour, 4, 4, 40000)
				row(first, archived, "", SourceProbe, hour, 4, 4, 40000)
				row(first, shared, "other", SourceRequest, hour, 19, 19, 190000)
				require.NoError(t, model.UpsertPerfMetric(&model.PerfMetric{ModelName: shared, Group: "ds", BucketTs: hour, RequestCount: 90, SuccessCount: 90}))
				row(first, shared, "ds", SourceRequest, hour, 1, 0, 10)
				row(first, shared, "ds", SourceRelayResult, hour, 1, 0, 10)
				// Two uncorrelated old probes both failed. This is one exact OR.
				row(first, shared, "", SourceProbe, hour, 1, 0, 10)
				row(second, shared, "", SourceProbe, hour, 1, 0, 10)
				// Three rounds in the same bucket. Channel A succeeded in two,
				// channel B in the other one, and the unrelated channel always
				// succeeded. The first two visible round signatures also repeat.
				for _, one := range []bool{true, true, false} {
					RecordVisibleRound(shared, []RoundRoute{{first, one, now.UnixMilli(), one}, {second, !one, now.UnixMilli(), !one}, {private, true, now.UnixMilli(), true}})
					RecordChannelSample(Sample{ChannelID: first, Model: shared, Success: one, LatencyMs: 10}, SourceProbe)
					RecordChannelSample(Sample{ChannelID: second, Model: shared, Success: !one, LatencyMs: 10}, SourceProbe)
				}
				// A pre-upgrade pair of failures in this same bucket survives.
				RecordChannelSample(Sample{ChannelID: first, Model: shared, LatencyMs: 10}, SourceProbe)
				RecordChannelSample(Sample{ChannelID: second, Model: shared, LatencyMs: 10}, SourceProbe)
				// Only old, attributable requests belong in the seven-day series.
				row(first, shared, "ds", SourceRelayResult, hour-4*86400, 1, 1, 30)
				row(private, shared, "other", SourceRelayResult, hour-4*86400, 9, 0, 90)
				success := true
				require.NoError(t, model.RecordChannelModelProbe(private, shared, now.UnixMilli(), &success))
				failure := false
				require.NoError(t, model.RecordChannelModelProbe(first, shared, now.UnixMilli(), &failure))
				require.NoError(t, model.RecordChannelModelProbe(second, shared, now.UnixMilli(), &failure))
				for _, persisted := range []bool{false, true} {
					if persisted {
						require.NoError(t, FlushChannelMetrics())
					}
					detail, err := QueryVisible(access)
					require.NoError(t, err)
					require.NotNil(t, detail.AvailabilityRate)
					assert.Equal(t, 50.0, *detail.AvailabilityRate, "three available rounds, two failed rounds, one failed real request")
					require.NotNil(t, detail.CurrentAvailable)
					assert.False(t, *detail.CurrentAvailable)
					require.Len(t, detail.Channels, 2)
					assert.Equal(t, 1, detail.Channels[0].ChannelIndex)
					require.Len(t, detail.Groups, 2)
					assert.Equal(t, "ds", detail.Groups[1].Group)
					assert.Equal(t, 50.0, detail.Groups[1].SuccessRate)
					require.NotNil(t, detail.Summary)
					assert.Equal(t, int64(10), detail.AvgLatencyMs)
					summaryAccess := access
					summaryAccess.Model = ""
					summary, err := QueryVisibleSummary(summaryAccess, shared, hidden, archived)
					require.NoError(t, err)
					require.Len(t, summary.Models, 1)
					assert.Equal(t, shared, summary.Models[0].ModelName)
					assert.Equal(t, int64(11), summary.Models[0].RequestCount, "multi-group probes are counted once")
					assert.Equal(t, detail.AvailabilityRate, summary.Models[0].AvailabilityRate)
					assert.Equal(t, detail.AvailabilitySeries, summary.Models[0].RecentSuccessSeries)
					assert.Len(t, summary.RecentSuccessSeries[shared], 3)
					assert.NotContains(t, summary.RecentSuccessSeries, hidden)
					assert.NotContains(t, summary.RecentSuccessSeries, archived)
				}
				// A long probe is timed in the earlier bucket but its correlated
				// OR outcome is counted only once at the end of the round.
				crossStart := (hour - 3600) * 1000
				RecordPhysicalProbe(Sample{ChannelID: first, Model: shared, Success: false, LatencyMs: 10}, crossStart)
				RecordVisibleRound(shared, []RoundRoute{{ChannelID: first, ProbeCompletedAt: crossStart}})
				onlyFirst := access
				onlyFirst.Group = "also-ds"
				crossed, err := QueryVisible(onlyFirst)
				require.NoError(t, err)
				require.NotNil(t, crossed.AvailabilityRate)
				assert.InDelta(t, 100.0/3, *crossed.AvailabilityRate, .01, "two successes out of six physical rounds")
				for _, pt := range crossed.AvailabilitySeries {
					assert.NotEqual(t, hour-3600, pt.Ts, "timing of an earlier probe must not duplicate its outcome")
				}
				// Both terminal task paths publish a real, attributed result.
				// Submitting an accepted job does not count it twice, including
				// when asynchronous completion falls in a different time bucket.
				taskAccess := QueryParams{Model: archived, Hours: 24, AllowedGroups: []string{"ds"}, VisibleModels: map[string]bool{archived: true}}
				taskInfo := &relaycommon.RelayInfo{OriginModelName: archived, UsingGroup: "ds", StartTime: now.Add(-time.Second), ChannelMeta: &relaycommon.ChannelMeta{ChannelId: first}}
				RecordTaskSubmission(taskInfo, first, true, false)
				RecordTaskSubmission(taskInfo, first, true, true)
				RecordImmediateTaskResult(taskInfo, &relaycommon.TaskInfo{Status: model.TaskStatusSuccess, TotalTokens: 50})
				row(first, archived, "ds", SourceRequest, hour-2*3600, 1, 1, 60)
				row(first, archived, "ds", sourceTaskAttempt, hour-2*3600, 1, 1, 60)
				row(first, archived, "ds", SourceRelayResult, hour-2*3600, 1, 1, 60)
				row(first, archived, "ds", sourceTaskAccepted, hour-2*3600, 1, 1, 60)
				task := &model.Task{ChannelId: first, Group: "ds", Properties: model.Properties{OriginModelName: archived}, Status: model.TaskStatusFailure, SubmitTime: hour - 2*3600, FinishTime: now.Unix()}
				RecordTaskResult(task, nil) // a pre-upgrade task keeps its original recorded submission
				task.PrivateData.TrackTerminalMetric = true
				RecordTaskResult(task, nil)
				taskSummary, err := QueryVisibleSummary(taskAccess)
				require.NoError(t, err)
				require.Len(t, taskSummary.Models, 1)
				assert.Equal(t, int64(6), taskSummary.Models[0].RequestCount, "4 pre-existing probes and 2 terminal task results")
				require.NotNil(t, taskSummary.Models[0].AvailabilityRate)
				assert.InDelta(t, 100*5.0/6, *taskSummary.Models[0].AvailabilityRate, .01)

				for _, params := range []QueryParams{
					{Model: hidden, AllowedGroups: []string{"ds"}, VisibleModels: map[string]bool{hidden: true}},
					{Model: shared, Group: "other", AllowedGroups: []string{"ds"}, VisibleModels: access.VisibleModels},
					{Model: archived, AllowedGroups: access.AllowedGroups, VisibleModels: access.VisibleModels},
					{Model: shared, AllowedGroups: access.AllowedGroups},
					{Model: shared, VisibleModels: access.VisibleModels},
				} {
					result, err := QueryVisible(params)
					require.NoError(t, err)
					assert.Nil(t, result.Summary)
					assert.Empty(t, result.Groups)
					assert.Empty(t, result.Channels)
					assert.Nil(t, result.CurrentAvailable)
				}
			})
		})
	}
}

func TestLiveDashboardWindowAggregation(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 10, 0, time.UTC)
	collector := liveCollector{now: func() time.Time { return now }, instance: "fixture-instance"}
	collector.start()
	finish := collector.begin()
	collector.record(Sample{Model: "a", Success: true, LatencyMs: 100, HasTtft: true, TtftMs: 0, OutputTokens: 10, GenerationMs: 100})
	collector.record(Sample{Model: "a", Success: true, LatencyMs: 300, HasTtft: true, TtftMs: 200, OutputTokens: 20, GenerationMs: 900})
	now = now.Add(time.Minute)
	otherFinish := collector.begin()
	collector.record(Sample{Model: "b", Success: false, LatencyMs: 900})
	otherFinish()
	now = now.Add(2 * time.Minute)
	collector.record(Sample{Model: "a", Success: true, LatencyMs: 500, OutputTokens: 100, GenerationMs: 1000})
	result := collector.query(900, 60, "")
	assert.Equal(t, "fixture-instance", result.Instance)
	assert.Equal(t, time.Date(2026, 11, 26, 12, 0, 10, 0, time.UTC).Unix(), result.ObservedFrom)
	assert.Equal(t, int64(1), result.Active)
	require.Len(t, result.Totals, 4)
	for i, expected := range []int64{1, 2, 1, 1} {
		require.NotNil(t, result.Totals[i].Concurrency)
		assert.Equal(t, expected, *result.Totals[i].Concurrency)
	}
	assert.Nil(t, result.Totals[2].LatencyMs)
	assert.Nil(t, result.Totals[2].TtftMs)
	assert.Nil(t, result.Totals[2].Tps)
	assert.Nil(t, result.Totals[2].P95Ms)
	assert.Equal(t, int64(4), result.Total.Requests)
	assert.Equal(t, int64(3), result.Total.SuccessCount)
	require.NotNil(t, result.Total.LatencyMs)
	assert.Equal(t, 450.0, *result.Total.LatencyMs)
	require.NotNil(t, result.Total.TtftMs)
	assert.Equal(t, 100.0, *result.Total.TtftMs)
	require.NotNil(t, result.Total.Tps)
	assert.Equal(t, 65.0, *result.Total.Tps)
	require.NotNil(t, result.Total.P95Ms)
	assert.Equal(t, int64(900), *result.Total.P95Ms)
	require.Len(t, result.Summary, 2)
	assert.Equal(t, "a", result.Summary[0].Model)
	assert.Equal(t, int64(3), result.Summary[0].Requests)
	for _, point := range result.Series {
		assert.Nil(t, point.Concurrency)
	}

	filtered := collector.query(900, 300, "a")
	assert.Equal(t, int64(1), filtered.Active)
	assert.Equal(t, int64(3), filtered.Total.Requests)
	assert.Equal(t, 300.0, *filtered.Total.LatencyMs)
	assert.Equal(t, 100.0, *filtered.Total.TtftMs)
	assert.Equal(t, 65.0, *filtered.Total.Tps)
	assert.Equal(t, int64(500), *filtered.Total.P95Ms)
	assert.Nil(t, filtered.Total.Concurrency)
	for _, point := range filtered.Totals {
		assert.Nil(t, point.Concurrency)
	}
	finish()
	finish() // An accidental repeated completion cannot make active negative.
	assert.Zero(t, collector.query(900, 60, "").Active)
}

func TestLiveDashboardQuantilesUseRequestCounts(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	collector := liveCollector{now: func() time.Time { return now }, instance: "quantiles"}
	collector.start()
	for range 19 {
		collector.record(Sample{Model: "small", Success: true, LatencyMs: 10})
	}
	now = now.Add(time.Minute)
	collector.record(Sample{Model: "large", LatencyMs: 1000})
	result := collector.query(3600, 300, "")
	require.NotNil(t, result.Total.P95Ms)
	assert.Equal(t, int64(10), *result.Total.P95Ms)
	assert.Equal(t, 59.5, *result.Total.LatencyMs)
	assert.Equal(t, int64(20), result.Total.Requests)
	assert.Equal(t, int64(19), result.Total.SuccessCount)
	assert.False(t, result.P95Limited)
	// A zero-millisecond observed request differs from a missing measurement.
	collector.record(Sample{Model: "zero", Success: true, LatencyMs: 0, HasTtft: true})
	zero := collector.query(900, 60, "zero").Total
	require.NotNil(t, zero.LatencyMs)
	assert.Zero(t, *zero.LatencyMs)
	require.NotNil(t, zero.TtftMs)
	assert.Zero(t, *zero.TtftMs)
	assert.Nil(t, zero.Tps)
}

func TestLiveDashboardBoundsAndQuietCleanup(t *testing.T) {
	now := time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC)
	collector := liveCollector{now: func() time.Time { return now }, instance: "bounded"}
	collector.start()
	finish := collector.begin()
	// Each name contributes a distinct real measurement. The overflow model
	// stays in global totals without being mislabeled as another model.
	for i := range 33 {
		collector.record(Sample{Model: fmt.Sprintf("model-%02d", i), Success: true, LatencyMs: int64(i)})
	}
	result := collector.query(900, 60, "")
	assert.True(t, result.ModelsTruncated)
	assert.Equal(t, int64(33), result.Total.Requests)
	assert.Len(t, result.Summary, 32)
	// Histograms discard only quantiles on overflow; counts and weighted
	// averages remain available instead of silently sampling durations.
	for i := range 1025 {
		collector.record(Sample{Model: "model-00", LatencyMs: int64(i)})
	}
	result = collector.query(900, 60, "")
	assert.True(t, result.P95Limited)
	assert.Nil(t, result.Total.P95Ms)
	assert.NotNil(t, result.Total.LatencyMs)
	assert.Equal(t, int64(1058), result.Total.Requests)
	assert.Nil(t, collector.query(900, 60, "model-00").Total.P95Ms)

	// A single open stream crossing multiple days must neither leak buckets
	// nor forget its current concurrency. Reads clean up an otherwise quiet node.
	now = now.Add(72 * time.Hour)
	result = collector.query(86400, 3600, "")
	assert.False(t, result.ModelsTruncated)
	assert.False(t, result.P95Limited)
	assert.Zero(t, result.Total.Requests)
	assert.Equal(t, int64(1), result.Active)
	require.NotNil(t, result.Total.Concurrency)
	assert.Equal(t, int64(1), *result.Total.Concurrency)
	assert.Len(t, collector.buckets, 1440)
	assert.Empty(t, collector.models)
	collector.record(Sample{Model: "new-model", Success: true, LatencyMs: 1})
	assert.Equal(t, int64(1), collector.query(900, 60, "new-model").Total.Requests)
	finish()
	assert.Zero(t, collector.query(900, 60, "").Active)
}

func TestLiveDashboardFinalRelayBoundary(t *testing.T) {
	previous := liveMetrics
	liveMetrics = &liveCollector{now: time.Now, instance: "relay-boundary"}
	liveMetrics.start()
	t.Cleanup(func() { liveMetrics = previous; hotBuckets.Clear() })
	info := &relaycommon.RelayInfo{OriginModelName: "model", StartTime: time.Now().Add(-time.Second), PerformanceOutputTokens: 25}
	RecordRelaySample(info, true, 25) // Old settlement sample is not a live result.
	assert.Zero(t, liveMetrics.query(900, 60, "").Total.Requests)
	RecordRelayResult(context.Background(), info, nil)
	assert.Equal(t, int64(1), liveMetrics.query(900, 60, "").Total.Requests)
	info.IsChannelTest = true
	RecordRelayResult(context.Background(), info, nil)
	assert.Equal(t, int64(1), liveMetrics.query(900, 60, "").Total.Requests)
	info.IsChannelTest = false
	info.PerformanceBusinessRejection = true
	RecordRelayResult(context.Background(), info, nil)
	assert.Equal(t, int64(1), liveMetrics.query(900, 60, "").Total.Requests)
}

func TestLiveDashboardSnapshotSurvivesCompletionsAndEviction(t *testing.T) {
	var clock atomic.Int64
	clock.Store(time.Date(2026, 11, 26, 12, 0, 0, 0, time.UTC).Unix())
	collector := liveCollector{now: func() time.Time { return time.Unix(clock.Load(), 0) }, instance: "snapshot"}
	collector.start()
	collector.record(Sample{Model: "a", Success: true, LatencyMs: 10})
	clock.Add(60)
	collector.record(Sample{Model: "b", Success: true, LatencyMs: 20})
	snapshot := collector.snapshot(900, 60, "")
	filtered := collector.snapshot(900, 60, "a")
	// Start both workers from a barrier; the reader owns one sealed minute and
	// a copy of the still-open minute. A completion must not alter either view.
	start := make(chan struct{})
	var readers sync.WaitGroup
	var observed LiveDashboardResponse
	readers.Go(func() { <-start; observed = snapshot.summarize("") })
	readers.Go(func() { <-start; collector.record(Sample{Model: "b", LatencyMs: 900}) })
	close(start)
	readers.Wait()
	assert.Equal(t, int64(2), observed.Total.Requests)
	assert.Equal(t, int64(20), *observed.Total.P95Ms)
	assert.Equal(t, int64(3), collector.query(900, 60, "").Total.Requests)
	assert.Equal(t, int64(1), filtered.summarize("a").Total.Requests)
	// Removing a sealed bucket from the retention ring cannot invalidate a
	// reader which has already acquired that immutable snapshot.
	clock.Add(25 * 3600)
	assert.Zero(t, collector.query(900, 60, "").Total.Requests)
	assert.Equal(t, int64(2), snapshot.summarize("").Total.Requests)
	assert.Equal(t, int64(20), *snapshot.summarize("").Total.P95Ms)
}

func TestLiveDashboardQueryAdmissionReleasesCapacity(t *testing.T) {
	previous := liveMetrics
	liveMetrics = &liveCollector{now: time.Now, instance: "admission"}
	liveMetrics.start()
	t.Cleanup(func() { liveMetrics = previous })
	// Occupied reader slots are the deterministic transport boundary here;
	// a third request is rejected without allocating another 24-hour snapshot.
	liveQuerySlots <- struct{}{}
	liveQuerySlots <- struct{}{}
	_, accepted := TryQueryLive(86400, 60, "")
	assert.False(t, accepted)
	<-liveQuerySlots
	result, accepted := TryQueryLive(86400, 60, "")
	assert.True(t, accepted)
	assert.Equal(t, "admission", result.Instance)
	<-liveQuerySlots
	// The successful query released its own slot, allowing the next two readers.
	liveQuerySlots <- struct{}{}
	result, accepted = TryQueryLive(900, 60, "")
	assert.True(t, accepted)
	assert.Equal(t, "admission", result.Instance)
	<-liveQuerySlots
}

func BenchmarkPerformanceRecording(b *testing.B) {
	const settingKey = "perf_metrics_setting.enabled"
	original := config.GlobalConfig.ExportAllConfigs()[settingKey]
	oldRedis := common.RedisEnabled
	common.RedisEnabled = false
	require.NoError(b, config.GlobalConfig.LoadFromDB(map[string]string{settingKey: "true"}))
	b.Cleanup(func() {
		common.RedisEnabled = oldRedis
		require.NoError(b, config.GlobalConfig.LoadFromDB(map[string]string{settingKey: original}))
		hotBuckets.Clear()
		channelBuckets.Clear()
	})
	sample := Sample{Model: "benchmark-model", Group: "default", ChannelID: 1, Success: true, LatencyMs: 80, HasTtft: true, TtftMs: 20, OutputTokens: 16, GenerationMs: 60}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			Record(sample)
			RecordChannelSample(sample, SourceRequest)
		}
	})
}
