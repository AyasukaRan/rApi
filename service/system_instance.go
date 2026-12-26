package service

import (
	"cmp"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	"github.com/bytedance/gopkg/util/gopool"
)

const systemInstanceReportInterval = 30 * time.Second

var systemInstanceReporterOnce sync.Once
var systemInstanceReporterDone = make(chan struct{})
var systemInstanceReporterWake = make(chan struct{}, 1)

const (
	SystemComponentStarting = "starting"
	SystemComponentReady    = "ready"
	SystemComponentDraining = "draining"
	SystemComponentStopped  = "stopped"
)

var systemComponentLifecycle = struct {
	sync.Mutex
	state     string
	changedAt int64
}{state: SystemComponentStarting, changedAt: common.GetTimestamp()}
var systemComponentRequests atomic.Int64
var systemComponentRequestsIdle = make(chan struct{}, 1)

// TrackSystemComponentRequests preserves the original writer, including its
// Flusher/Hijacker. A held WebSocket handler counts once until it returns.
func TrackSystemComponentRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/internal/health" || r.URL.Path == "/internal/metrics" {
			next.ServeHTTP(w, r)
			return
		}
		systemComponentRequests.Add(1)
		defer func() {
			if systemComponentRequests.Add(-1) == 0 {
				select {
				case systemComponentRequestsIdle <- struct{}{}:
				default:
				}
			}
		}()
		next.ServeHTTP(w, r)
	})
}

// WaitSystemComponentRequests includes hijacked handlers that http.Server.Shutdown
// does not join. It must be called only after new admission has stopped.
func WaitSystemComponentRequests(ctx context.Context) error {
	for systemComponentRequests.Load() != 0 {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-systemComponentRequestsIdle:
		}
	}
	return nil
}

func SetSystemComponentState(state string) {
	systemComponentLifecycle.Lock()
	if systemComponentLifecycle.state != state {
		systemComponentLifecycle.state = state
		systemComponentLifecycle.changedAt = common.GetTimestamp()
	}
	systemComponentLifecycle.Unlock()
	select {
	case systemInstanceReporterWake <- struct{}{}:
	default:
	}
}

// systemInstanceReportMu orders the heartbeat and the writes after a sync, so
// an older snapshot never lands after a newer one.
var systemInstanceReportMu sync.Mutex

type SystemInstanceInfo struct {
	SchemaVersion int                       `json:"schema_version"`
	Node          common.NodeIdentity       `json:"node"`
	Component     *SystemComponentIdentity  `json:"component,omitempty"`
	Components    []SystemComponentSnapshot `json:"components,omitempty"`
	Role          SystemInstanceRoleInfo    `json:"role"`
	Runtime       SystemInstanceRuntimeInfo `json:"runtime"`
	Host          SystemInstanceHostInfo    `json:"host"`
	Resources     SystemInstanceResources   `json:"resources"`
	// Sync is what this node has applied of each sync topic.
	Sync           map[string]NodeSyncTopicState  `json:"sync,omitempty"`
	SatelliteSync  *SatelliteSyncProgress         `json:"satellite_sync,omitempty"`
	ConsumeLogging *model.SatelliteConsumeLogging `json:"consume_logging,omitempty"`
	Extra          map[string]any                 `json:"extra,omitempty"`
}

type SystemComponentIdentity struct {
	Name           string `json:"name"`
	Lane           string `json:"lane,omitempty"`
	Instance       string `json:"instance"`
	State          string `json:"state,omitempty"`
	StateChangedAt int64  `json:"state_changed_at,omitempty"`
	ActiveRequests *int64 `json:"active_requests,omitempty"`
}

type SystemComponentSnapshot struct {
	Component  SystemComponentIdentity   `json:"component"`
	Runtime    SystemInstanceRuntimeInfo `json:"runtime"`
	Host       SystemInstanceHostInfo    `json:"host"`
	LastSeenAt int64                     `json:"last_seen_at"`
}

var componentInstanceID = common.GetUUID()

type SystemInstanceRoleInfo struct {
	IsMaster    bool `json:"is_master"`
	IsSatellite bool `json:"is_satellite,omitempty"`
}

type SystemInstanceRuntimeInfo struct {
	Version   string `json:"version"`
	GOOS      string `json:"goos"`
	GOARCH    string `json:"goarch"`
	StartedAt int64  `json:"started_at"`
}

type SystemInstanceHostInfo struct {
	Hostname string `json:"hostname"`
}

type SystemInstanceResources struct {
	CPU     SystemInstanceResourceUsage  `json:"cpu"`
	Memory  SystemInstanceResourceUsage  `json:"memory"`
	Storage SystemInstanceStorageMetrics `json:"storage"`
}

type SystemInstanceResourceUsage struct {
	UsagePercent float64 `json:"usage_percent"`
}

type SystemInstanceStorageMetrics struct {
	TotalBytes  uint64  `json:"total_bytes"`
	UsedBytes   uint64  `json:"used_bytes"`
	FreeBytes   uint64  `json:"free_bytes"`
	UsedPercent float64 `json:"used_percent"`
}

func StartSystemInstanceReporter() {
	StartSystemInstanceReporterContext(context.Background())
}

func StartSystemInstanceReporterContext(ctx context.Context) <-chan struct{} {
	systemInstanceReporterOnce.Do(func() {
		gopool.Go(func() {
			defer close(systemInstanceReporterDone)
			reportSystemInstanceWithLog()

			interval := systemInstanceReportInterval
			if common.AppComponent != common.ComponentAll {
				interval = 5 * time.Second
			}
			ticker := time.NewTicker(interval)
			defer ticker.Stop()
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					reportSystemInstanceWithLog()
				case <-systemInstanceReporterWake:
					if ctx.Err() == nil {
						reportSystemInstanceWithLog()
					}
				}
			}
		})
	})
	return systemInstanceReporterDone
}

func ReportCurrentSystemInstance() error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	return ReportCurrentSystemInstanceContext(ctx)
}

func ReportCurrentSystemInstanceContext(ctx context.Context) error {
	systemInstanceReportMu.Lock()
	defer systemInstanceReportMu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	info, err := currentSystemInstanceInfo()
	if err != nil {
		return err
	}
	key := info.Node.Name
	if info.Component != nil {
		// Process identity is separate from the stable node used by billing and synchronization.
		key = fmt.Sprintf("%s/%s/%s/%s", string([]rune(info.Node.Name)[:min(32, len([]rune(info.Node.Name)))]), info.Component.Name, info.Component.Lane, info.Component.Instance)
	}
	return model.UpsertSystemInstanceContext(ctx, key, info, info.Runtime.StartedAt, common.GetTimestamp())
}

func currentSystemInstanceInfo() (*SystemInstanceInfo, error) {
	identity := common.GetNodeIdentity()
	hostname, hostnameErr := os.Hostname()
	if strings.TrimSpace(identity.Name) == "" {
		if hostnameErr != nil || strings.TrimSpace(hostname) == "" {
			return nil, fmt.Errorf("system instance node name is empty")
		}
		identity.Name = hostname
		identity.Source = common.NodeNameSourceHostname
		identity.ManuallyConfigured = false
		identity.ShouldConfigureManually = true
	}
	systemStatus := common.GetSystemStatus()
	diskInfo := common.GetDiskSpaceInfo()
	info := SystemInstanceInfo{
		SchemaVersion: 1,
		Node:          identity,
		Role: SystemInstanceRoleInfo{
			IsMaster:    common.IsMasterNode,
			IsSatellite: common.IsSatellite(),
		},
		Runtime: SystemInstanceRuntimeInfo{
			Version:   common.Version,
			GOOS:      runtime.GOOS,
			GOARCH:    runtime.GOARCH,
			StartedAt: common.StartTime,
		},
		Host: SystemInstanceHostInfo{
			Hostname: hostname,
		},
		Resources: SystemInstanceResources{
			CPU: SystemInstanceResourceUsage{
				UsagePercent: systemStatus.CPUUsage,
			},
			Memory: SystemInstanceResourceUsage{
				UsagePercent: systemStatus.MemoryUsage,
			},
			Storage: SystemInstanceStorageMetrics{
				TotalBytes:  diskInfo.Total,
				UsedBytes:   diskInfo.Used,
				FreeBytes:   diskInfo.Free,
				UsedPercent: diskInfo.UsedPercent,
			},
		},
		Sync: NodeSyncStates(),
	}
	if common.AppComponent != common.ComponentAll {
		info.Component = &SystemComponentIdentity{Name: common.AppComponent, Lane: os.Getenv("SYNC_LANE"), Instance: componentInstanceID}
		systemComponentLifecycle.Lock()
		info.Component.State, info.Component.StateChangedAt = systemComponentLifecycle.state, systemComponentLifecycle.changedAt
		systemComponentLifecycle.Unlock()
		active := systemComponentRequests.Load()
		info.Component.ActiveRequests = &active
	}
	if info.Role.IsSatellite {
		info.Role.IsMaster = false
		info.Sync = nil
		info.SatelliteSync = currentSatelliteSyncProgress()
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		info.ConsumeLogging, _ = model.GetSatelliteConsumeLogging(ctx)
		cancel()
	}
	return &info, nil
}

// The heartbeat sender reads each component's report; its own empty counters
// must not replace a gateway or a different synchronization lane's progress.
func currentSatelliteNodeInfo(ctx context.Context) (*SystemInstanceInfo, error) {
	if common.AppComponent == common.ComponentAll {
		return currentSystemInstanceInfo()
	}
	rows, err := model.ListSystemInstancesContext(ctx)
	if err != nil {
		return nil, err
	}
	now := common.GetTimestamp()
	var gateway *SystemInstanceInfo
	progress := SatelliteSyncProgress{UpdatedAt: now}
	latest := map[string]int64{}
	latestComponents := map[string]SystemComponentSnapshot{}
	var freshComponents []SystemComponentSnapshot
	for _, row := range rows {
		var info SystemInstanceInfo
		if common.UnmarshalJsonStr(row.Info, &info) != nil || info.Node.Name != common.SatelliteNodeID() || info.Component == nil {
			continue
		}
		component := info.Component
		snapshot := SystemComponentSnapshot{Component: *component, Runtime: info.Runtime, Host: info.Host, LastSeenAt: row.LastSeenAt}
		if !validSystemComponentSnapshot(snapshot, now) {
			continue
		}
		key := component.Name + ":" + component.Lane
		if previous, seen := latestComponents[key]; !seen || compareSystemComponentSnapshots(snapshot, previous) < 0 {
			latestComponents[key] = snapshot
		}
		if row.LastSeenAt < now-model.SystemInstanceStaleAfterSeconds || component.State == SystemComponentStopped {
			continue
		}
		freshComponents = append(freshComponents, snapshot)
		slices.SortFunc(freshComponents, compareSystemComponentSnapshots)
		if len(freshComponents) > 64 {
			freshComponents = freshComponents[:64]
		}
		if component.Name == common.ComponentGateway && (gateway == nil || info.Runtime.StartedAt > gateway.Runtime.StartedAt) {
			gateway = &info
		}
		if info.SatelliteSync == nil {
			continue
		}
		if previous, seen := latest[key]; seen && row.StartedAt <= previous {
			continue
		}
		latest[key] = row.StartedAt
		switch component.Name {
		case common.ComponentTrace:
			progress.Traces = info.SatelliteSync.Traces
		case common.ComponentSync:
			if component.Lane == "" || component.Lane == SatelliteSyncModeConfig {
				progress.Config = info.SatelliteSync.Config
			}
			if component.Lane == "" || component.Lane == SatelliteSyncModeLogs {
				progress.Logs = info.SatelliteSync.Logs
			}
			if component.Lane == "" || component.Lane == "daily_quota" {
				progress.DailyQuota = info.SatelliteSync.DailyQuota
			}
		}
	}
	if gateway == nil {
		return nil, errors.New("no live gateway component report")
	}
	gateway.Component = nil
	gateway.SatelliteSync = &progress
	seen := map[string]bool{}
	for _, snapshot := range latestComponents {
		gateway.Components = append(gateway.Components, snapshot)
		seen[snapshot.Component.Instance] = true
	}
	slices.SortFunc(gateway.Components, compareSystemComponentSnapshots)
	for _, snapshot := range freshComponents {
		if len(gateway.Components) == 64 {
			break
		}
		if !seen[snapshot.Component.Instance] {
			gateway.Components = append(gateway.Components, snapshot)
			seen[snapshot.Component.Instance] = true
		}
	}
	return gateway, nil
}

func compareSystemComponentSnapshots(a, b SystemComponentSnapshot) int {
	if result := cmp.Compare(b.Runtime.StartedAt, a.Runtime.StartedAt); result != 0 {
		return result
	}
	if result := cmp.Compare(b.LastSeenAt, a.LastSeenAt); result != 0 {
		return result
	}
	return strings.Compare(a.Component.Instance, b.Component.Instance)
}

func validSystemComponentSnapshot(snapshot SystemComponentSnapshot, now int64) bool {
	component := snapshot.Component
	if !slices.Contains([]string{common.ComponentAll, common.ComponentGateway, common.ComponentManagement, common.ComponentSync, common.ComponentTrace, common.ComponentJobs}, component.Name) ||
		(component.Name != common.ComponentSync && component.Lane != "") ||
		(component.Name == common.ComponentSync && !slices.Contains([]string{"", "config", "logs", "heartbeat", "key_usage", "daily_quota", "archive", "observations"}, component.Lane)) ||
		len(component.Instance) == 0 || len(component.Instance) > 64 ||
		!slices.Contains([]string{"", SystemComponentStarting, SystemComponentReady, SystemComponentDraining, SystemComponentStopped}, component.State) ||
		(component.State == "" && component.StateChangedAt != 0) ||
		(component.State != "" && (component.StateChangedAt < snapshot.Runtime.StartedAt || component.StateChangedAt > snapshot.LastSeenAt)) ||
		(component.ActiveRequests != nil && (*component.ActiveRequests < 0 || component.State == SystemComponentStopped && *component.ActiveRequests != 0)) ||
		snapshot.Runtime.StartedAt <= 0 || snapshot.LastSeenAt < snapshot.Runtime.StartedAt || snapshot.LastSeenAt > now+90 {
		return false
	}
	for _, char := range component.Instance {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '-' || char == '_' || char == '.') {
			return false
		}
	}
	for _, value := range []string{snapshot.Runtime.Version, snapshot.Runtime.GOOS, snapshot.Runtime.GOARCH, snapshot.Host.Hostname} {
		if len(value) > 256 || !utf8.ValidString(value) || strings.ContainsFunc(value, func(r rune) bool { return r < 32 || r == 127 }) {
			return false
		}
	}
	return true
}

var ErrInvalidSatelliteInstance = errors.New("invalid satellite instance heartbeat")

// RecordSatelliteSystemInstance accepts only the identity authenticated by the
// sync endpoint. Heartbeat time is the primary's receipt time, never peer input.
func RecordSatelliteSystemInstance(ctx context.Context, nodeID string, info *SystemInstanceInfo, receivedAt int64) error {
	if info == nil {
		return nil // Older nodes do not send instance metadata.
	}
	if !ValidSatelliteNodeID(nodeID) || strings.EqualFold(nodeID, strings.TrimSpace(common.NodeName)) || info.Node.Name != nodeID ||
		info.SchemaVersion != 1 || !info.Role.IsSatellite || info.Runtime.StartedAt <= 0 || info.Runtime.StartedAt > receivedAt+90 {
		return ErrInvalidSatelliteInstance
	}
	// Whitelist typed runtime fields. Arbitrary extensions and shared-database
	// sync revisions cannot be copied from an independent satellite.
	safe := SystemInstanceInfo{
		SchemaVersion: 1,
		Node:          info.Node,
		Role:          SystemInstanceRoleInfo{IsSatellite: true},
		Runtime:       info.Runtime,
		Host:          info.Host,
		Resources:     info.Resources,
	}
	if len(info.Components) > 64 {
		return ErrInvalidSatelliteInstance
	}
	seenComponents := make(map[string]bool, len(info.Components))
	for _, snapshot := range info.Components {
		if !validSystemComponentSnapshot(snapshot, receivedAt) || seenComponents[snapshot.Component.Instance] {
			return ErrInvalidSatelliteInstance
		}
		seenComponents[snapshot.Component.Instance] = true
		safe.Components = append(safe.Components, snapshot)
	}
	if progress := info.SatelliteSync; progress != nil {
		if progress.UpdatedAt < 0 || progress.UpdatedAt > receivedAt+90 {
			return ErrInvalidSatelliteInstance
		}
		for _, lane := range []SatelliteSyncLaneProgress{progress.Config, progress.Logs, progress.Traces} {
			if lane.UpdatedAt < 0 || lane.UpdatedAt > receivedAt+90 || lane.LastStartedAtMS < 0 || lane.LastStartedAtMS > (receivedAt+90)*1000 || lane.LastTransferAtMS < 0 || lane.LastTransferAtMS > (receivedAt+90)*1000 ||
				lane.LastSuccessAt < 0 || lane.LastSuccessAt > receivedAt+90 || lane.LastFailureAt < 0 || lane.LastFailureAt > receivedAt+90 || lane.DurationMS < 0 || lane.DurationMS > 3600000 || lane.LastAckCount < 0 || lane.LastAckCount > 128 ||
				lane.PendingCount != nil && *lane.PendingCount < 0 || lane.OldestPendingAt != nil && (*lane.OldestPendingAt < 0 || *lane.OldestPendingAt > receivedAt+90) {
				return ErrInvalidSatelliteInstance
			}
			if lane.AcknowledgedCount < 0 || lane.RateWindowSeconds < 0 || lane.RateWindowSeconds > 60 ||
				math.IsNaN(lane.RatePerSecond) || math.IsInf(lane.RatePerSecond, 0) || lane.RatePerSecond < 0 ||
				math.IsNaN(lane.BytesPerSecond) || math.IsInf(lane.BytesPerSecond, 0) || lane.BytesPerSecond < 0 {
				return ErrInvalidSatelliteInstance
			}
			if lane.ErrorCode != "" && lane.ErrorCode != "sync_failed" && lane.ErrorCode != "queue_unavailable" {
				return ErrInvalidSatelliteInstance
			}
			if lane.Digest != "" {
				decoded, err := hex.DecodeString(lane.Digest)
				if err != nil || len(decoded) != 32 {
					return ErrInvalidSatelliteInstance
				}
			}
		}
		if daily := progress.DailyQuota; daily != nil {
			if daily.UpdatedAt < 0 || daily.UpdatedAt > receivedAt+90 || daily.SnapshotAt < 0 || daily.SnapshotAt > receivedAt+90 ||
				daily.TotalCountAt < 0 || daily.TotalCountAt > daily.UpdatedAt ||
				daily.ProcessedCount < 0 || daily.RemainingCount < 0 || daily.TotalCount < daily.RemainingCount ||
				daily.ProcessedCount != daily.TotalCount-daily.RemainingCount || daily.PendingSyncCount < 0 ||
				daily.PendingSyncCount > daily.TotalCount || daily.ErrorCode != "" && daily.ErrorCode != "queue_unavailable" {
				return ErrInvalidSatelliteInstance
			}
		}
		safe.SatelliteSync = progress
	}
	if logging := info.ConsumeLogging; logging != nil {
		if logging.Since < 0 || logging.Since > receivedAt+90 || (logging.Enabled && logging.Since == 0) {
			return ErrInvalidSatelliteInstance
		}
		safe.ConsumeLogging = &model.SatelliteConsumeLogging{Enabled: logging.Enabled, Since: logging.Since}
	}
	encoded, err := common.Marshal(safe)
	if err != nil || len(encoded) > 60*1024 {
		return ErrInvalidSatelliteInstance
	}
	return model.UpsertSatelliteSystemInstance(ctx, nodeID, string(encoded), safe.Runtime.StartedAt, receivedAt)
}

func reportSystemInstanceWithLog() {
	if err := ReportCurrentSystemInstance(); err != nil {
		logger.LogWarn(context.Background(), common.LogText("system instance report failed: %v", err))
	}
}

type SatelliteSyncLaneProgress struct {
	Active            bool    `json:"active"`
	UpdatedAt         int64   `json:"updated_at"`
	LastStartedAtMS   int64   `json:"last_started_at_ms"`
	LastTransferAtMS  int64   `json:"last_transfer_at_ms"`
	PendingCount      *int64  `json:"pending_count,omitempty"`
	OldestPendingAt   *int64  `json:"oldest_pending_at,omitempty"`
	LastSuccessAt     int64   `json:"last_success_at"`
	LastFailureAt     int64   `json:"last_failure_at"`
	DurationMS        int64   `json:"duration_ms"`
	LastAckCount      int     `json:"last_ack_count"`
	ErrorCode         string  `json:"error_code,omitempty"`
	Digest            string  `json:"digest,omitempty"`
	AcknowledgedCount int64   `json:"acknowledged_count"`
	RatePerSecond     float64 `json:"rate_per_second"`
	BytesPerSecond    float64 `json:"bytes_per_second"`
	RateWindowSeconds int64   `json:"rate_window_seconds"`
	transfers         []satelliteSyncTransfer
}

type SatelliteSyncProgress struct {
	UpdatedAt     int64                                   `json:"updated_at"`
	Config        SatelliteSyncLaneProgress               `json:"config"`
	Logs          SatelliteSyncLaneProgress               `json:"logs"`
	Traces        SatelliteSyncLaneProgress               `json:"traces"`
	DailyQuota    *model.DailyQuotaInitializationProgress `json:"daily_quota,omitempty"`
	queueSampleAt int64
}

type satelliteSyncTransfer struct {
	at    int64
	count int64
	bytes int64
}

var satelliteProgressMu sync.Mutex
var satelliteProgress SatelliteSyncProgress

func recordSatelliteSyncTransfer(mode string, acknowledged int, compressedBytes int64) {
	satelliteProgressMu.Lock()
	defer satelliteProgressMu.Unlock()
	var lane *SatelliteSyncLaneProgress
	switch mode {
	case SatelliteSyncModeLogs:
		lane = &satelliteProgress.Logs
	case SatelliteSyncModeTraces:
		lane = &satelliteProgress.Traces
	default:
		return
	}
	if acknowledged <= 0 {
		return
	}
	lane.AcknowledgedCount += int64(acknowledged)
	// Workers send at most four batches per second; keep only a bounded minute.
	if len(lane.transfers) == 256 {
		copy(lane.transfers, lane.transfers[1:])
		lane.transfers = lane.transfers[:255]
	}
	lane.transfers = append(lane.transfers, satelliteSyncTransfer{at: common.GetTimestamp(), count: int64(acknowledged), bytes: compressedBytes})
}

func (lane *SatelliteSyncLaneProgress) updateTransferRates(now int64) {
	lane.RateWindowSeconds = max(1, min(60, now-common.StartTime))
	var acknowledged, compressedBytes int64
	first := 0
	for i, transfer := range lane.transfers {
		if transfer.at <= now-60 {
			first = i + 1
			continue
		}
		acknowledged += transfer.count
		compressedBytes += transfer.bytes
	}
	lane.transfers = lane.transfers[first:]
	lane.RatePerSecond = float64(acknowledged) / float64(lane.RateWindowSeconds)
	lane.BytesPerSecond = float64(compressedBytes) / float64(lane.RateWindowSeconds)
}

func recordDailyQuotaInitializationProgress(ctx context.Context) {
	if !common.IsSatellite() {
		return
	}
	sample, cancel := context.WithTimeout(ctx, 8*time.Second)
	satelliteProgressMu.Lock()
	previous := satelliteProgress.DailyQuota
	satelliteProgressMu.Unlock()
	progress, err := model.SampleSatelliteDailyQuotaProgress(sample, previous)
	cancel()
	if ctx.Err() != nil {
		return
	}
	satelliteProgressMu.Lock()
	defer satelliteProgressMu.Unlock()
	if err != nil {
		progress = &model.DailyQuotaInitializationProgress{}
		if previous := satelliteProgress.DailyQuota; previous != nil {
			*progress = *previous
		}
		progress.ErrorCode = "queue_unavailable"
		progress.UpdatedAt = common.GetTimestamp()
	}
	satelliteProgress.DailyQuota = progress
}

func recordSatelliteSyncProgress(mode string, active bool, started time.Time, acknowledged int, err error) {
	satelliteProgressMu.Lock()
	defer satelliteProgressMu.Unlock()
	var lane *SatelliteSyncLaneProgress
	switch mode {
	case SatelliteSyncModeConfig:
		lane = &satelliteProgress.Config
	case SatelliteSyncModeLogs:
		lane = &satelliteProgress.Logs
	case SatelliteSyncModeTraces:
		lane = &satelliteProgress.Traces
	default:
		return
	}
	now := common.GetTimestamp()
	lane.Active = active
	lane.UpdatedAt = now
	satelliteProgress.UpdatedAt = now
	if active {
		lane.LastStartedAtMS = started.UnixMilli()
		return
	}
	if mode != SatelliteSyncModeConfig && acknowledged == 0 && err == nil {
		lane.ErrorCode = ""
		return
	}
	lane.DurationMS = time.Since(started).Milliseconds()
	lane.LastAckCount = acknowledged
	if err != nil {
		lane.LastFailureAt, lane.ErrorCode = now, "sync_failed"
	} else {
		lane.ErrorCode = ""
		if mode == SatelliteSyncModeConfig || acknowledged > 0 {
			lane.LastSuccessAt = now
		}
		if acknowledged > 0 {
			lane.LastTransferAtMS = time.Now().UnixMilli()
		}
	}
}

func setSatelliteConfigProgressDigest(digest string) {
	satelliteProgressMu.Lock()
	defer satelliteProgressMu.Unlock()
	satelliteProgress.Config.Digest = digest
}

func currentSatelliteSyncProgress() *SatelliteSyncProgress {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	states, err := model.SatelliteLogQueueStates(ctx)
	satelliteProgressMu.Lock()
	defer satelliteProgressMu.Unlock()
	if err == nil {
		var logs, traces, oldestLog, oldestTrace int64
		for _, state := range states {
			switch state.Kind {
			case "log":
				logs = state.PendingCount
				oldestLog = state.OldestPendingAt
			case "trace", "trace_chunk":
				traces += state.PendingCount
				if oldestTrace == 0 || state.OldestPendingAt < oldestTrace {
					oldestTrace = state.OldestPendingAt
				}
			}
		}
		satelliteProgress.Logs.PendingCount, satelliteProgress.Logs.OldestPendingAt = &logs, &oldestLog
		satelliteProgress.Traces.PendingCount, satelliteProgress.Traces.OldestPendingAt = &traces, &oldestTrace
		if satelliteProgress.Logs.ErrorCode == "queue_unavailable" {
			satelliteProgress.Logs.ErrorCode = ""
		}
		if satelliteProgress.Traces.ErrorCode == "queue_unavailable" {
			satelliteProgress.Traces.ErrorCode = ""
		}
		satelliteProgress.UpdatedAt = common.GetTimestamp()
		satelliteProgress.queueSampleAt = satelliteProgress.UpdatedAt
	} else {
		satelliteProgress.queueSampleAt = 0
		satelliteProgress.Logs.ErrorCode, satelliteProgress.Traces.ErrorCode = "queue_unavailable", "queue_unavailable"
	}
	satelliteProgress.Logs.updateTransferRates(common.GetTimestamp())
	satelliteProgress.Traces.updateTransferRates(common.GetTimestamp())
	progress := satelliteProgress
	return &progress
}
