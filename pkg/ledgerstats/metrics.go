// Package ledgerstats exposes fixed-cardinality timings. Recording never
// inspects the database, the filesystem, a user ID or the metrics registry.
package ledgerstats

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

func latency(name, help string) prometheus.Histogram {
	return prometheus.NewHistogram(prometheus.HistogramOpts{
		Namespace: "new_api", Subsystem: "ledger", Name: name + "_seconds", Help: help,
		Buckets: []float64{.0005, .001, .002, .005, .01, .02, .05, .1, .2, .3, .5, .75, 1, 1.5, 2, 2.3, 2.5, 3, 5, 10},
	})
}

var (
	queue       = latency("queue", "New billing admission queue wait, including pre-decode waits and busy rejections.")
	transaction = latency("transaction", "Foreground ledger transaction time including pool checkout and commit or rollback.")
	accountLock = latency("account_lock", "Foreground user row acquisition latency including the locking SQL round trip.")
	syncTx      = latency("sync_transaction", "Individual background accounting or daily quota transaction time.")
	deferred    = prometheus.NewCounter(prometheus.CounterOpts{Name: "new_api_ledger_sync_deferrals_total", Help: "Background accounts yielded for retry. No charge was discarded."})
	steal       = prometheus.NewDesc("new_api_host_cpu_ticks_total", "Cumulative Linux CPU ticks across all cores. Total excludes duplicate guest fields.", []string{"kind"}, nil)
)

func ObserveQueue(wait time.Duration)    { queue.Observe(wait.Seconds()) }
func ObserveTransaction(start time.Time) { transaction.Observe(time.Since(start).Seconds()) }
func ObserveLock(start time.Time)        { accountLock.Observe(time.Since(start).Seconds()) }
func ObserveSync(start time.Time)        { syncTx.Observe(time.Since(start).Seconds()) }
func DeferSync()                         { deferred.Inc() }

func Register(r *prometheus.Registry) {
	r.MustRegister(queue, transaction, accountLock, syncTx, deferred, cpuCollector{})
}

type cpuCollector struct{}

func (cpuCollector) Describe(ch chan<- *prometheus.Desc) { ch <- steal }

// Only the private scrape reads /proc. Missing data is not zero steal.
func (cpuCollector) Collect(ch chan<- prometheus.Metric) {
	f, err := os.Open("/proc/stat")
	if err != nil {
		return
	}
	defer f.Close()
	s := bufio.NewScanner(f)
	if !s.Scan() {
		return
	}
	fields := strings.Fields(s.Text())
	if len(fields) < 9 || fields[0] != "cpu" {
		return
	}
	var total, stolen uint64
	for _, field := range fields[1:9] {
		n, err := strconv.ParseUint(field, 10, 64)
		if err != nil {
			return
		}
		total += n
		stolen = n
	}
	if total > 0 {
		ch <- prometheus.MustNewConstMetric(steal, prometheus.CounterValue, float64(total), "total")
		ch <- prometheus.MustNewConstMetric(steal, prometheus.CounterValue, float64(stolen), "steal")
	}
}
