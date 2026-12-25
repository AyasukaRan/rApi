package service

import (
	"context"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"gorm.io/gorm"
)

// Only numeric monitoring data is shared. Credentials, permissions, account
// groups, effective weights and balances are read afresh by the caller.
type ChannelMonitoringSnapshot struct {
	Usage               perfmetrics.ChannelUsageResult
	Report              keyusage.Report
	StartedAt           int64
	UsageErr, ReportErr error
}

type monitoringWindow struct {
	db, logs       *gorm.DB
	channel, hours int
}

type monitoringEntry struct {
	published *ChannelMonitoringSnapshot
	ready     chan struct{}
	checked   time.Time
	viewed    time.Time
}

type channelMonitoringReports struct {
	sync.Mutex
	parent  context.Context
	entries map[monitoringWindow]*monitoringEntry
	queue   chan monitoringWindow
}

var monitoringReports channelMonitoringReports

func (r *channelMonitoringReports) start(ctx context.Context) {
	r.Lock()
	defer r.Unlock()
	r.parent = ctx
	r.queue = make(chan monitoringWindow, 24)
	r.entries = make(map[monitoringWindow]*monitoringEntry)
	go r.run(ctx)
}

// The dashboard warmer already selects up to eight active DeepSeek channels.
// A single reader services the three fixed console windows for all of them.
func (r *channelMonitoringReports) request(id, hours int, warm bool) (*ChannelMonitoringSnapshot, <-chan struct{}, bool) {
	r.Lock()
	defer r.Unlock()
	if r.parent == nil || r.parent.Err() != nil || hours != 24 && hours != 168 && hours != 720 {
		return nil, nil, false
	}
	key := monitoringWindow{model.DB, model.LOG_DB, id, hours}
	entry := r.entries[key]
	if entry == nil {
		for k, old := range r.entries {
			if old.ready == nil && time.Since(old.checked) > 15*time.Minute {
				delete(r.entries, k)
			}
		}
		if len(r.entries) >= cap(r.queue) {
			return nil, nil, false
		}
		entry = &monitoringEntry{}
		r.entries[key] = entry
	}
	if !warm {
		entry.viewed = time.Now()
	}
	interval := 45 * time.Second
	if entry.published != nil && (entry.published.UsageErr != nil || entry.published.ReportErr != nil) {
		interval = 30 * time.Second
	}
	// A visit always rechecks freshness. Keep a first snapshot for the
	// console, but avoid repeatedly scanning weeks of logs for idle windows.
	if warm && time.Since(entry.viewed) > 2*time.Minute {
		interval = 5 * time.Minute
		if hours > 24 {
			interval = 10 * time.Minute
		}
	}
	if entry.ready == nil && time.Since(entry.checked) >= interval {
		entry.ready = make(chan struct{})
		// Each entry has at most one job, including the one being processed.
		r.queue <- key
	}
	return entry.published, entry.ready, true
}

func (r *channelMonitoringReports) run(parent context.Context) {
	for {
		select {
		case <-parent.Done():
			return
		case key := <-r.queue:
			if parent.Err() != nil {
				return
			}
			result := &ChannelMonitoringSnapshot{StartedAt: time.Now().Unix()}
			ctx, cancel := context.WithTimeout(parent, 45*time.Second)
			result.Usage, result.UsageErr = perfmetrics.QueryChannelUsageContext(ctx, key.channel, key.hours)
			cancel()
			if result.UsageErr == nil {
				result.Report, result.ReportErr = keyusage.QueryCluster(parent, key.channel, key.hours, model.KeyUsageHistoryStore{})
			}
			r.Lock()
			entry := r.entries[key]
			entry.checked = time.Now()
			// Keep a recent complete snapshot during transient failures.
			if result.UsageErr == nil && result.ReportErr == nil || entry.published == nil || time.Since(time.Unix(entry.published.StartedAt, 0)) >= 10*time.Minute {
				entry.published = result
			}
			close(entry.ready)
			entry.ready = nil
			r.Unlock()
		}
	}
}

// Predating clients wait for a full first response. An opt-in console can
// already show the balance history while the same job completes.
func ChannelMonitoringWindow(ctx context.Context, id, hours int, progressive bool) (*ChannelMonitoringSnapshot, bool) {
	report, waiting, managed := monitoringReports.request(id, hours, false)
	if !managed {
		return nil, false
	}
	if report != nil || progressive {
		return report, waiting != nil
	}
	select {
	case <-ctx.Done():
		return &ChannelMonitoringSnapshot{UsageErr: ctx.Err()}, false
	case <-monitoringReports.parent.Done():
		return &ChannelMonitoringSnapshot{UsageErr: context.Canceled}, false
	case <-waiting:
		report, _, _ = monitoringReports.request(id, hours, false)
		return report, false
	}
}
