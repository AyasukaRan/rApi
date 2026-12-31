package service

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	"github.com/QuantumNous/new-api/service/authz"
)

const SatelliteSyncPath = "/internal/satellite/sync"
const SatelliteDailyQuotaPath = "/internal/satellite/daily-quota"
const SatelliteSyncBodyLimit int64 = 80 << 20

// Shared with the local trace egress. These limits never change the wire
// format or the remote receiver's independent admission checks.
const (
	TraceEgressLargeSlots      = 2
	TraceEgressSmallGzipLimit  = 16 << 20
	TraceEgressSmallPlainLimit = 24 << 20
)

type SatelliteSyncRequest struct {
	Version                     int                              `json:"version"`
	Mode                        string                           `json:"mode,omitempty"`
	ConfigDigest                string                           `json:"config_digest,omitempty"`
	Instance                    *SystemInstanceInfo              `json:"instance,omitempty"`
	Accounting                  []model.SatelliteAccountingDelta `json:"accounting,omitempty"`
	Events                      []model.SatelliteLogEvent        `json:"events,omitempty"`
	KeyRoutingRequested         bool                             `json:"key_routing_requested,omitempty"`
	OfficialSpend               map[int]keyusage.SpendSnapshot   `json:"official_spend,omitempty"`
	DailyQuota                  []model.DailyQuotaOperation      `json:"daily_quota,omitempty"`
	DailyQuotaReadyDay          int64                            `json:"daily_quota_ready_day,omitempty"`
	DailyQuotaVersion           int64                            `json:"daily_quota_version,omitempty"`
	DailyQuotaLocalAdmission    bool                             `json:"daily_quota_local_admission,omitempty"`
	DailyQuotaSnapshotRequested bool                             `json:"daily_quota_snapshot_requested,omitempty"`
	PacingDemand                map[int]uint32                   `json:"pacing_demand,omitempty"`
}

type SatelliteSyncResponse struct {
	Version                  int                            `json:"version"`
	Acknowledged             []int64                        `json:"acknowledged"`
	Config                   *model.SatelliteConfigSnapshot `json:"config"`
	DailyQuota               []model.DailyQuotaResult       `json:"daily_quota,omitempty"`
	TraceEncoding            string                         `json:"trace_encoding,omitempty"`
	KeyRouting               *keyusage.RoutingSnapshot      `json:"key_routing,omitempty"`
	OfficialSpend            map[int]keyusage.SpendSnapshot `json:"official_spend,omitempty"`
	DailyQuotaLocalAdmission bool                           `json:"daily_quota_local_admission,omitempty"`
	DailyQuotaSnapshot       *model.DailyQuotaSnapshot      `json:"daily_quota_snapshot,omitempty"`
	Pacing                   *PacingAllocation              `json:"pacing,omitempty"`
}

// Signing covers the endpoint, identity, expiry window, nonce and exact bytes.
// The connection additionally must be TLS or loopback inside an encrypted tunnel.
func SatelliteSyncSignature(secret, purpose, nodeID, timestamp, nonce string, body []byte) string {
	return SatelliteEndpointSignature(secret, purpose, SatelliteSyncPath, nodeID, timestamp, nonce, body)
}

func SatelliteEndpointSignature(secret, purpose, endpoint, nodeID, timestamp, nonce string, body []byte) string {
	hash := sha256.Sum256(body)
	mac := hmac.New(sha256.New, []byte(secret))
	fmt.Fprintf(mac, "%s\n%s\n%s\n%s\n%s\n%x", purpose, endpoint, nodeID, timestamp, nonce, hash)
	return hex.EncodeToString(mac.Sum(nil))
}

// SatelliteAdmissionKey selects one credential for admission, payload and
// reply. The peer must already be registered. During a rolling cutover only,
// a private file can authorize that peer's previous key for at most one hour.
// Reopen on fallback so unlinking the file revokes it without a restart.
func SatelliteAdmissionKey(primary, purpose, endpoint, nodeID, timestamp, nonce, signature string) (string, bool) {
	if len(primary) < 32 || !ValidSatelliteNodeID(nodeID) || len(signature) != sha256.Size*2 {
		return "", false
	}
	expected := SatelliteEndpointSignature(primary, purpose, endpoint, nodeID, timestamp, nonce, nil)
	if hmac.Equal([]byte(expected), []byte(signature)) {
		return primary, true
	}
	path := os.Getenv("SATELLITE_SYNC_PREVIOUS_FILE")
	if !filepath.IsAbs(path) {
		return "", false
	}
	const maxFileBytes = 4096
	meta, err := os.Lstat(path)
	if err != nil || !meta.Mode().IsRegular() || meta.Mode().Perm()&0077 != 0 || meta.Size() > maxFileBytes {
		return "", false
	}
	file, err := os.Open(path)
	if err != nil {
		return "", false
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !os.SameFile(meta, opened) || opened.Mode().Perm()&0077 != 0 {
		return "", false
	}
	raw, err := io.ReadAll(io.LimitReader(file, maxFileBytes+1))
	var previous struct {
		Node   string `json:"node"`
		Secret string `json:"secret"`
		From   int64  `json:"from"`
		Until  int64  `json:"until"`
	}
	if err != nil || len(raw) > maxFileBytes || common.Unmarshal(raw, &previous) != nil || previous.Node != nodeID || len(previous.Secret) < 32 {
		return "", false
	}
	now := time.Now().Unix()
	if previous.From <= 0 || previous.From > now || previous.Until <= now || previous.Until-previous.From > 3600 {
		return "", false
	}
	expected = SatelliteEndpointSignature(previous.Secret, purpose, endpoint, nodeID, timestamp, nonce, nil)
	if !hmac.Equal([]byte(expected), []byte(signature)) {
		return "", false
	}
	return previous.Secret, true
}

func ValidateSatelliteSyncConfiguration() error {
	if !common.IsSatellite() {
		return nil
	}
	if !ValidSatelliteNodeID(common.SatelliteNodeID()) || len(os.Getenv("SATELLITE_SYNC_SECRET")) < 32 {
		return errors.New("satellite requires a stable node ID and a dedicated sync secret of at least 32 bytes")
	}
	for _, key := range []string{"SATELLITE_SYNC_URL", "SATELLITE_TRACE_SYNC_URL"} {
		value := os.Getenv(key)
		if key == "SATELLITE_TRACE_SYNC_URL" && value == "" {
			continue
		}
		endpoint, err := url.Parse(value)
		if err != nil || endpoint.Host == "" || endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || endpoint.Fragment != "" || (endpoint.Path != "" && endpoint.Path != "/") {
			return errors.New("invalid satellite sync URL")
		}
		if endpoint.Scheme != "https" && !(endpoint.Scheme == "http" && (endpoint.Hostname() == "127.0.0.1" || endpoint.Hostname() == "::1")) {
			return errors.New("satellite sync requires HTTPS or a loopback tunnel")
		}
	}
	return nil
}

func ValidSatelliteNodeID(id string) bool {
	if len(id) < 1 || len(id) > 48 {
		return false
	}
	for _, c := range id {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_') {
			return false
		}
	}
	return true
}

const (
	SatelliteSyncModeConfig    = "config"
	SatelliteSyncModeLogs      = "logs"
	SatelliteSyncModeTraces    = "traces"
	SatelliteSyncModeHeartbeat = "heartbeat"
	SatelliteSyncModeKeyUsage  = "key_usage"
)

var satelliteSyncMu sync.Mutex
var satelliteLoadedConfigDigest string

// Startup and configuration exchanges keep the accounting fence. Queue delivery
// uses immutable receipt IDs and can retry independently of these anchors.
func SyncSatelliteOnce(ctx context.Context, includeEvents bool) error {
	if _, err := syncSatelliteMode(ctx, SatelliteSyncModeConfig, includeEvents, nil); err != nil {
		return err
	}
	if includeEvents {
		_, err := syncSatelliteMode(ctx, SatelliteSyncModeLogs, true, nil)
		return err
	}
	return nil
}

func syncSatelliteMode(ctx context.Context, mode string, reload bool, traceBatches *int) (count int, err error) {
	started := time.Now()
	defer func() { recordSatelliteSyncProgress(mode, false, started, count, err) }()
	if err = ValidateSatelliteSyncConfiguration(); err != nil {
		return 0, err
	}
	if mode == SatelliteSyncModeConfig {
		satelliteSyncMu.Lock()
		defer satelliteSyncMu.Unlock()
		err = model.WithSatelliteSyncLock(ctx, func() error {
			count, err = syncSatelliteExchange(ctx, mode, reload, false)
			return err
		})
		return count, err
	}
	if mode == SatelliteSyncModeKeyUsage {
		err = model.WithKeyUsageSyncLock(ctx, func() error {
			count, err = syncSatelliteExchange(ctx, mode, reload, false)
			return err
		})
		return count, err
	}
	// Give every eighth trace attempt a FIFO turn. Failed attempts also yield
	// their turn, so neither stalled normal traces nor errors block the other.
	traceFIFO := mode == SatelliteSyncModeTraces && traceBatches != nil && *traceBatches == 7
	count, err = syncSatelliteExchange(ctx, mode, reload, traceFIFO)
	if mode == SatelliteSyncModeTraces && traceBatches != nil && (err != nil || count > 0) {
		*traceBatches = (*traceBatches + 1) % 8
	}
	return count, err
}

func dedicatedTraceEndpoint() bool {
	traceURL := strings.TrimSuffix(os.Getenv("SATELLITE_TRACE_SYNC_URL"), "/")
	return traceURL != "" && !strings.EqualFold(traceURL, strings.TrimSuffix(os.Getenv("SATELLITE_SYNC_URL"), "/"))
}

func syncSatelliteExchange(ctx context.Context, mode string, reload bool, traceFIFO bool) (int, error) {
	inboxEnabled := common.GetEnvOrDefaultBool("SATELLITE_TRACE_INBOX_ENABLED", false)
	traceInbox := mode == SatelliteSyncModeTraces && inboxEnabled
	request := SatelliteSyncRequest{Version: 1, Mode: mode}
	var err error
	switch mode {
	case SatelliteSyncModeHeartbeat:
		request.Instance, err = currentSatelliteNodeInfo(ctx)
		if err == nil && request.Instance.Node.Name != common.SatelliteNodeID() {
			return 0, ErrInvalidSatelliteInstance
		}
	case SatelliteSyncModeConfig:
		recordSatelliteSyncProgress(mode, true, time.Now(), 0, nil)
		request.ConfigDigest, err = model.SatelliteConfigurationDigest(ctx)
		if err != nil {
			return 0, err
		}
		request.Accounting, err = model.PendingSatelliteAccountingDeltas(ctx)
	case SatelliteSyncModeLogs:
		request.Events, err = model.PendingSatelliteLogEvents(ctx, 64, 4<<20, "log")
	case SatelliteSyncModeKeyUsage:
		request.Events, err = model.PendingSatelliteLogEvents(ctx, 20, 1<<20, "key_usage")
	case SatelliteSyncModeTraces:
		if traceInbox {
			batch, err := prepareTraceUpload(ctx, traceFIFO, nil)
			if err != nil || len(batch.ids) == 0 {
				return 0, err
			}
			recordSatelliteSyncProgress(mode, true, batch.started, 0, nil)
			return batch.confirm(ctx, batch.send(ctx, nil))
		}
		if traceFIFO {
			request.Events, err = model.PendingSatelliteTraceEventsFIFO(ctx, 128, 2<<20)
		} else {
			request.Events, err = model.PendingSatelliteLogEvents(ctx, 128, 2<<20, "trace", "trace_chunk")
		}
	default:
		return 0, errors.New("unsupported satellite synchronization mode")
	}
	if err != nil {
		return 0, err
	}
	if mode == SatelliteSyncModeKeyUsage {
		// Only request a baseline from an empty outbox. A lost response may
		// already be in the primary's sums but still be in local counters.
		if len(request.Events) == 0 && keyUsageArchiveEnabled() && common.RedisEnabled &&
			time.Now().Unix() >= nextKeyRoutingRefresh.Load() {
			request.KeyRoutingRequested = true
			request.OfficialSpend = ExchangeKeySpend(ctx, "", nil)
		}
		retained := request.Events[:0]
		for _, event := range request.Events {
			payload, decodeErr := model.DecodeKeyUsageArchiveEvent(event)
			if errors.Is(decodeErr, keyusage.ErrNotFound) && payload.Operation == "finish" {
				// Settlements follow the existing 30-day retention. Archive
				// batches always require a durable primary acknowledgement.
				if err := model.AcknowledgeKeyUsageArchiveEvent(ctx, event); err != nil {
					return 0, err
				}
				continue
			}
			if decodeErr != nil {
				return 0, decodeErr
			}
			retained = append(retained, event)
		}
		request.Events = retained
	}
	if (mode == SatelliteSyncModeLogs || mode == SatelliteSyncModeTraces || mode == SatelliteSyncModeKeyUsage) && len(request.Events) == 0 && !request.KeyRoutingRequested {
		return 0, nil
	}
	if len(request.Events) > 0 {
		recordSatelliteSyncProgress(mode, true, time.Now(), 0, nil)
	}
	body, err := common.Marshal(request)
	if err != nil {
		return 0, err
	}
	if int64(len(body)) > SatelliteSyncBodyLimit {
		return 0, errors.New("satellite sync batch exceeds the transfer limit")
	}
	encodedBody, err := EncodeSatelliteSyncBody(body)
	if err != nil {
		return 0, err
	}
	responseBody, err := postSatelliteBatch(ctx, mode, body, encodedBody, false)
	if err != nil {
		return 0, err
	}
	var result SatelliteSyncResponse
	if err := common.Unmarshal(responseBody, &result); err != nil {
		return 0, errors.New("invalid satellite primary response")
	}
	if result.Version != 1 {
		return 0, errors.New("unsupported satellite primary response")
	}
	if request.KeyRoutingRequested {
		if result.Config != nil || len(result.Acknowledged) != 0 || len(result.DailyQuota) != 0 {
			return 0, errors.New("unexpected key routing snapshot response")
		}
		// A legacy receiver omits this field. Keep the old 24-hour archive
		// threshold until a signed, fresh primary baseline has been installed.
		if snapshot := result.KeyRouting; snapshot != nil {
			if snapshot.AsOf < time.Now().Add(-2*time.Minute).UnixMilli() {
				return 0, errors.New("stale key routing snapshot")
			}
			for channelID, totals := range snapshot.Channels {
				if err := keyusage.ReplaceRoutingTotals(ctx, channelID, snapshot.AsOf, totals); err != nil {
					return 0, err
				}
			}
		}
		ExchangeKeySpend(ctx, "primary", result.OfficialSpend)
		nextKeyRoutingRefresh.Store(time.Now().Add(20 * time.Second).Unix())
		return 0, nil
	}
	if !inboxEnabled {
		model.SetSatelliteTraceWireCapability(result.TraceEncoding)
	}
	if mode == SatelliteSyncModeHeartbeat {
		if result.Config != nil || len(result.Acknowledged) != 0 || len(result.DailyQuota) != 0 {
			return 0, errors.New("unexpected satellite heartbeat response")
		}
		return 0, nil
	}
	if mode != SatelliteSyncModeConfig {
		// Only exact IDs sent by this worker may be acknowledged by the peer.
		// A missing acknowledgement leaves the event in the durable queue.
		if result.Config != nil {
			return 0, errors.New("unexpected satellite queue configuration")
		}
		sent := make(map[int64]bool, len(request.Events))
		for _, event := range request.Events {
			sent[event.ID] = true
		}
		for _, id := range result.Acknowledged {
			if !sent[id] {
				return 0, errors.New("invalid satellite event acknowledgement")
			}
			delete(sent, id)
		}
		if len(result.Acknowledged) == 0 {
			return 0, errors.New("satellite events were not acknowledged")
		}
		if mode == SatelliteSyncModeKeyUsage {
			for _, event := range request.Events {
				if sent[event.ID] {
					continue
				}
				payload, err := model.DecodeKeyUsageArchiveEvent(event)
				if err != nil {
					return 0, err
				}
				if payload.Operation == "archive" {
					acknowledged, err := keyusage.AckArchive(ctx, payload.ChannelID, payload.Snapshots)
					if err != nil {
						return 0, err
					}
					for _, item := range acknowledged {
						if item.Status == "ineligible" {
							return 0, errors.New("key usage archive still has an active reservation")
						}
					}
				}
				if err := model.AcknowledgeKeyUsageArchiveEvent(ctx, event); err != nil {
					return 0, err
				}
			}
			return len(result.Acknowledged), nil
		}
		model.AcknowledgeSatelliteTraceWire(request.Events, result.Acknowledged)
		if err := model.AcknowledgeSatelliteLogEvents(ctx, result.Acknowledged); err != nil {
			return 0, err
		}
		recordSatelliteSyncTransfer(mode, len(result.Acknowledged), int64(len(encodedBody)))
		return len(result.Acknowledged), nil
	}
	if result.Config == nil || len(result.Acknowledged) != 0 {
		return 0, errors.New("unsupported satellite configuration response")
	}
	changed, syncErr := model.ApplySatelliteConfig(ctx, result.Config)
	if syncErr != nil && !changed {
		return 0, errors.New("satellite configuration could not be committed")
	}
	if reload && (changed || satelliteLoadedConfigDigest != result.Config.Digest) {
		if err := model.LoadOptionsFromDatabase(); err != nil {
			return 0, err
		}
		if common.AppComponent != common.ComponentSync {
			model.InitChannelCache()
			model.RefreshPricing()
			if err := model.PurgeSubscriptionPlanCache(); err != nil {
				return 0, err
			}
			if err := authz.ReloadPolicy(); err != nil {
				return 0, err
			}
		}
		satelliteLoadedConfigDigest = result.Config.Digest
	}
	if syncErr != nil {
		return 0, errors.New("satellite accounting reconciliation pending")
	}
	setSatelliteConfigProgressDigest(result.Config.Digest)
	if changed {
		return 1, nil
	}
	return 0, nil
}

func postSatelliteBatch(ctx context.Context, mode string, body, encodedBody []byte, traceInbox bool) ([]byte, error) {
	nonceBytes := make([]byte, 24)
	if _, err := rand.Read(nonceBytes); err != nil {
		return nil, err
	}
	nonce := hex.EncodeToString(nonceBytes)
	timestamp := strconv.FormatInt(time.Now().Unix(), 10)
	nodeID, secret := common.SatelliteNodeID(), os.Getenv("SATELLITE_SYNC_SECRET")
	baseURL := os.Getenv("SATELLITE_SYNC_URL")
	if mode == SatelliteSyncModeTraces {
		if traceURL := os.Getenv("SATELLITE_TRACE_SYNC_URL"); traceURL != "" {
			baseURL = traceURL
		}
	}
	endpoint := strings.TrimSuffix(baseURL, "/") + SatelliteSyncPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(encodedBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("Accept-Encoding", "gzip")
	req.Header.Set("X-Satellite-Node", nodeID)
	req.Header.Set("X-Satellite-Time", timestamp)
	req.Header.Set("X-Satellite-Nonce", nonce)
	admission, signature, response := "admission", "request", "response"
	signedBody := body
	responseLimit := SatelliteSyncBodyLimit
	if traceInbox {
		req.Header.Set("X-Satellite-Inbox", "1")
		req.Header.Set("X-Satellite-Trace-Codec", TraceGzipCodec)
		req.Header.Set("Accept-Encoding", "identity")
		admission, signature, response = "trace-admission", "trace-gzip", "trace-receipt"
		signedBody = encodedBody
		responseLimit = 1024
	}
	req.Header.Set("X-Satellite-Authorization", SatelliteSyncSignature(secret, admission, nodeID, timestamp, nonce, nil))
	req.Header.Set("X-Satellite-Signature", SatelliteSyncSignature(secret, signature, nodeID, timestamp, nonce, signedBody))
	client := &http.Client{Timeout: 50 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return nil, errors.New("satellite primary connection failed")
	}
	defer resp.Body.Close()
	responseBody, err := io.ReadAll(io.LimitReader(resp.Body, responseLimit+1))
	if err != nil {
		return nil, errors.New("satellite primary response could not be read")
	}
	if resp.StatusCode != http.StatusOK {
		if mode == SatelliteSyncModeTraces && !traceInbox && resp.StatusCode == http.StatusConflict {
			// The primary may have rolled back or expired a previously confirmed
			// chunk. Retain the queue and retry with complete inline bodies.
			model.ResetSatelliteTraceWireCache()
		}
		return nil, fmt.Errorf("satellite primary returned HTTP %d", resp.StatusCode)
	}
	if int64(len(responseBody)) > responseLimit {
		return nil, errors.New("satellite primary response exceeds limit")
	}
	if !traceInbox {
		responseBody, err = DecodeSatelliteSyncBody(responseBody, resp.Header.Get("Content-Encoding"))
		if err != nil {
			return nil, err
		}
	}
	expected := SatelliteSyncSignature(secret, response, nodeID, timestamp, nonce, responseBody)
	if !hmac.Equal([]byte(expected), []byte(resp.Header.Get("X-Satellite-Signature"))) {
		return nil, errors.New("satellite primary response authentication failed")
	}
	return responseBody, nil
}

type traceUpload struct {
	started                        time.Time
	ids                            []int64
	compressed                     []byte
	err                            error
	selection                      *model.SatelliteTraceReservation
	reserved                       int
	catchUp                        bool
	large                          bool
	selectTime, packTime, sendTime time.Duration
}

// Reuse the heartbeat's queue sample. Never put another queue scan on the
// upload path. Give an aging backlog more bytes per round trip only while
// model logs are current and the dedicated inbox is acknowledging batches.
func (p *SatelliteSyncProgress) traceUploadBudget(now int64) int {
	const normal = model.SatelliteTraceBatchBytes
	logs, traces := &p.Logs, &p.Traces
	// On a slow tunnel, retry smaller groups to avoid timing out repeatedly
	// on the same large batch. An individual large event is still sent whole.
	if traces.LastFailureAt > 0 && traces.LastFailureAt <= now && now-traces.LastFailureAt < 60 &&
		(traces.LastSuccessAt < traces.LastFailureAt+10 || now-traces.LastSuccessAt > 10) {
		return normal / 2
	}
	if p.queueSampleAt <= 0 || p.queueSampleAt > now || now-p.queueSampleAt > 30 ||
		logs.ErrorCode != "" || traces.ErrorCode != "" ||
		logs.PendingCount == nil || *logs.PendingCount >= 64 ||
		(*logs.PendingCount > 0 && (logs.OldestPendingAt == nil || p.queueSampleAt-*logs.OldestPendingAt > 3)) ||
		traces.LastSuccessAt == 0 || now-traces.LastSuccessAt > 30 ||
		logs.LastFailureAt > now-60 || traces.LastFailureAt > now ||
		traces.PendingCount == nil || *traces.PendingCount < 2048 ||
		traces.OldestPendingAt == nil || *traces.OldestPendingAt <= 0 || p.queueSampleAt-*traces.OldestPendingAt < 30 {
		return normal
	}
	if *traces.PendingCount >= 8192 {
		return 16 << 20
	}
	return 12 << 20
}

// SatelliteTraceFlightLimit bounds the sender and both private trace proxies.
// Operators widen the receiver first. A missing or invalid setting keeps the
// original six slots, including during a rolling deployment.
func SatelliteTraceFlightLimit() int {
	limit, err := strconv.Atoi(os.Getenv("SATELLITE_TRACE_INFLIGHT_LIMIT"))
	if err != nil || limit < 6 || limit > 12 {
		return 6
	}
	return limit
}

func (p *SatelliteSyncProgress) traceFlightWindow(now int64, limit int) int {
	if limit > 6 && p.traceUploadBudget(now) > model.SatelliteTraceBatchBytes {
		return limit
	}
	return 6
}

// The dispatcher owns the window. An encoding reservation counts at its
// expanded size. Only a completed gzip waiting for a receipt can use the
// additional allowance. Larger uploads keep counting toward the flight cap.
type traceUploadWindow struct {
	bytes  int
	excess int
}

func (w *traceUploadWindow) packed(size int) {
	w.bytes += size
	w.excess += max(0, size-model.SatelliteTraceBatchBytes)
}

func (w *traceUploadWindow) finished(size int) {
	w.bytes -= size
	w.excess -= max(0, size-model.SatelliteTraceBatchBytes)
}

func (w traceUploadWindow) canPrepare(now time.Time, flights int, overlapping bool, load common.SystemStatus) bool {
	budget := 32 << 20
	if flights > 6 {
		budget = 48 << 20
	}
	if flights == 12 && w.excess > 0 && load.TraceCatchUpHasHeadroom(now) {
		budget += min(w.excess, 32<<20)
	}
	if overlapping {
		budget += 16 << 20
	}
	return w.bytes < budget
}

// The dedicated importer accepts eight starts per second. Leave headroom
// for jitter and retries, and keep the existing rate without fresh telemetry.
func (b traceUpload) startInterval(flights int, load common.SystemStatus) time.Duration {
	if !b.catchUp || b.reserved > 16<<20 {
		return 250 * time.Millisecond
	}
	if flights == 12 && load.TraceCatchUpHasHeadroom(b.started) {
		return 143 * time.Millisecond
	}
	return 167 * time.Millisecond
}

// A single dispatcher selects disjoint outbox rows. Reserve them before
// compression, including candidates not yet submitted to the local egress.
func selectTraceUpload(ctx context.Context, fifo bool, inFlight []int64) (traceUpload, error) {
	batch := traceUpload{started: time.Now()}
	if err := ValidateSatelliteSyncConfiguration(); err != nil {
		return batch, err
	}
	if !dedicatedTraceEndpoint() {
		return batch, errors.New("satellite trace inbox requires a dedicated trace endpoint")
	}
	model.SetSatelliteTraceWireCapability("")
	satelliteProgressMu.Lock()
	budget := satelliteProgress.traceUploadBudget(batch.started.Unix())
	satelliteProgressMu.Unlock()
	selection, err := model.ReserveSatelliteTraceBatch(ctx, budget, fifo, inFlight)
	if err != nil || len(selection.IDs) == 0 {
		return batch, err
	}
	batch.selection = selection
	batch.catchUp = budget > model.SatelliteTraceBatchBytes
	batch.ids, batch.reserved = selection.IDs, selection.Bytes
	return batch, nil
}

func (b *traceUpload) compress(ctx context.Context) error {
	events, err := b.selection.Materialize(ctx)
	b.selection = nil
	if err != nil {
		return err
	}
	body, err := common.Marshal(SatelliteSyncRequest{Version: 1, Mode: SatelliteSyncModeTraces, Events: events})
	if err != nil {
		return err
	}
	b.compressed, err = EncodeSatelliteTraceBody(body)
	b.large = len(body) > TraceEgressSmallPlainLimit || len(b.compressed) > TraceEgressSmallGzipLimit
	return err
}

func prepareTraceUpload(ctx context.Context, fifo bool, inFlight []int64) (traceUpload, error) {
	b, err := selectTraceUpload(ctx, fifo, inFlight)
	if err == nil && len(b.ids) != 0 {
		err = b.compress(ctx)
	}
	return b, err
}

func (b traceUpload) send(ctx context.Context, largeSlots chan struct{}) error {
	// Wait before issuing the signed request. A third large batch must not
	// trip the local egress's 503 and slow down unrelated small batches.
	if b.large && largeSlots != nil {
		select {
		case largeSlots <- struct{}{}:
			defer func() { <-largeSlots }()
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	response, err := postSatelliteBatch(ctx, SatelliteSyncModeTraces, nil, b.compressed, true)
	if err != nil {
		return err
	}
	var receipt struct {
		Version      int    `json:"version"`
		StoredSHA256 string `json:"stored_sha256"`
	}
	if common.Unmarshal(response, &receipt) != nil || receipt.Version != 1 || receipt.StoredSHA256 != fmt.Sprintf("%x", sha256.Sum256(b.compressed)) {
		return errors.New("invalid satellite trace inbox receipt")
	}
	return nil
}

// Serialize local commits with selection, even when receipts arrive out of order.
func (b traceUpload) confirm(ctx context.Context, uploadErr error) (int, error) {
	if uploadErr != nil {
		return 0, uploadErr
	}
	if err := model.AcknowledgeSatelliteLogEvents(ctx, b.ids); err != nil {
		return 0, err
	}
	recordSatelliteSyncTransfer(SatelliteSyncModeTraces, len(b.ids), int64(len(b.compressed)))
	return len(b.ids), nil
}

// All uploads already in flight when a tunnel fails share one retry deadline.
// A late failure (or success) from that group cannot reschedule a newer retry.
type traceUploadBackoff struct {
	until time.Time
	delay time.Duration
}

func (b *traceUploadBackoff) record(started, finished time.Time, err error) {
	if started.Before(b.until) {
		return
	}
	if err == nil {
		b.delay = 0
		return
	}
	b.delay = min(30*time.Second, max(time.Second, b.delay*2))
	b.until = finished.Add(b.delay)
}

// The database remains the sole outbox. On cancellation or process death all
// unconfirmed IDs become eligible again, including batches already on the wire.
func runTraceUploads(ctx context.Context) {
	parallel := SatelliteTraceFlightLimit()
	largeSlots := make(chan struct{}, TraceEgressLargeSlots)
	const mode = SatelliteSyncModeTraces
	// More batches may wait for a distant receipt without adding compressor
	// workers or increasing the SQL parameter limit.
	const maxEncoders = 2
	prepared := make(chan traceUpload, maxEncoders)
	results := make(chan traceUpload, parallel)
	reserved := make(map[int64]struct{})
	var workers sync.WaitGroup
	defer workers.Wait()
	// Stop the reporter before releasing the uploader lease. A retiring sender
	// must not publish a late snapshot after its successor takes over.
	if satelliteHeartbeatFollowsUploader() {
		workers.Go(func() { runSatelliteSyncWorker(ctx, SatelliteSyncModeHeartbeat) })
	}
	pending, packing, turn := 0, 0, 0
	var memory traceUploadWindow
	encoders := 1
	var backoff traceUploadBackoff
	var next time.Time
	window := time.Now()
	var batches, acknowledged, failures int
	var reading, packingTime, sending, confirming time.Duration
	for ctx.Err() == nil {
		var ready <-chan time.Time
		satelliteProgressMu.Lock()
		now := time.Now()
		flights := satelliteProgress.traceFlightWindow(now.Unix(), parallel)
		satelliteProgressMu.Unlock()
		if pending < flights && packing < encoders && len(reserved) <= model.SatelliteTraceReservedIDLimit &&
			memory.canPrepare(now, flights, encoders > 1 && packing > 0, common.GetSystemStatus()) {
			ready = time.After(max(time.Until(next), time.Until(backoff.until)))
		}
		select {
		case <-ctx.Done():
			return
		case batch := <-prepared:
			packing--
			memory.bytes -= batch.reserved
			memory.packed(len(batch.compressed))
			if batch.err != nil {
				results <- batch
				continue
			}
			workers.Go(func() {
				sent := time.Now()
				batch.err = batch.send(ctx, largeSlots)
				batch.sendTime = time.Since(sent)
				results <- batch
			})
		case batch := <-results:
			pending--
			memory.finished(len(batch.compressed))
			ackStart := time.Now()
			ackCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			count, err := batch.confirm(ackCtx, batch.err)
			cancel()
			batches++
			acknowledged += count
			if err != nil {
				failures++
			}
			reading += batch.selectTime
			packingTime += batch.packTime
			sending += batch.sendTime
			confirming += time.Since(ackStart)
			if elapsed := time.Since(window); elapsed >= 30*time.Second {
				samples := int64(batches)
				common.SysLog(common.LogText("Trace delivery batches=%d ack=%d failures=%d seconds=%d mean_ms select=%d pack=%d send=%d confirm=%d",
					batches, acknowledged, failures, int(elapsed.Seconds()), reading.Milliseconds()/samples, packingTime.Milliseconds()/samples, sending.Milliseconds()/samples, confirming.Milliseconds()/samples))
				window = time.Now()
				batches, acknowledged, failures = 0, 0, 0
				reading, packingTime, sending, confirming = 0, 0, 0, 0
			}
			for _, id := range batch.ids {
				delete(reserved, id)
			}
			recordSatelliteSyncProgress(mode, false, batch.started, count, err)
			if pending > 0 {
				recordSatelliteSyncProgress(mode, true, time.Now(), 0, nil)
			}
			backoff.record(batch.started, time.Now(), err)
			if err != nil && ctx.Err() == nil {
				common.SysError("satellite traces synchronization failed: " + err.Error())
			}
		case <-ready:
			prepareCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			batch, err := selectTraceUpload(prepareCtx, turn == 7, slices.Collect(maps.Keys(reserved)))
			cancel()
			if err != nil {
				recordSatelliteSyncProgress(mode, false, batch.started, 0, err)
				common.SysError("satellite trace preparation failed: " + err.Error())
				turn = (turn + 1) % 8
				backoff.record(batch.started, time.Now(), err)
				continue
			}
			if len(batch.ids) == 0 {
				next = time.Now().Add(time.Second)
				if pending == 0 {
					recordSatelliteSyncProgress(mode, false, batch.started, 0, nil)
				}
				continue
			}
			for _, id := range batch.ids {
				reserved[id] = struct{}{}
			}
			pending++
			packing++
			memory.bytes += batch.reserved
			turn = (turn + 1) % 8
			encoders = 1
			next = batch.started.Add(batch.startInterval(flights, common.GetSystemStatus()))
			if batch.catchUp && batch.reserved <= 16<<20 {
				encoders = maxEncoders
			}
			recordSatelliteSyncProgress(mode, true, batch.started, 0, nil)
			workers.Go(func() {
				packStart := time.Now()
				batch.selectTime = packStart.Sub(batch.started)
				packCtx, stop := context.WithTimeout(ctx, 15*time.Second)
				defer stop()
				batch.err = batch.compress(packCtx)
				batch.packTime = time.Since(packStart)
				prepared <- batch
			})
		}
	}
}

// All-in-one deployments share an outbox, but transfer counters are local to
// the process holding the spool lease. A competing heartbeat would publish
// zero throughput and fence out the older sender even if rollout is aborted.
// Split deployments have their own heartbeat lane and aggregate worker reports.
func satelliteHeartbeatFollowsUploader() bool {
	return common.AppComponent == common.ComponentAll &&
		common.GetEnvOrDefaultBool("SATELLITE_TRACE_INBOX_ENABLED", false) &&
		strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_DIR")) != "" &&
		!strings.EqualFold(strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_ENABLED")), "false")
}

func StartSatelliteSync(ctx context.Context) {
	if !common.IsSatellite() {
		return
	}
	for _, mode := range []string{SatelliteSyncModeConfig, SatelliteSyncModeLogs, SatelliteSyncModeTraces, SatelliteSyncModeHeartbeat, SatelliteSyncModeKeyUsage} {
		if mode == SatelliteSyncModeHeartbeat && satelliteHeartbeatFollowsUploader() {
			continue
		}
		if mode == SatelliteSyncModeTraces {
			if !common.ComponentEnabled(common.ComponentTrace) {
				continue
			}
		} else if !componentSyncLaneEnabled(mode) {
			continue
		}
		startComponentWorker(func() { runSatelliteSyncWorker(ctx, mode) })
	}
	if componentSyncLaneEnabled(SatelliteSyncModeLogs) || common.ComponentEnabled(common.ComponentTrace) {
		startComponentWorker(func() {
			// Avoid running the first orphan scan against a cold directory in
			// parallel with index construction. Upload and ACK workers stay live.
			if common.ComponentEnabled(common.ComponentTrace) {
				model.WarmSatelliteTraceSpoolIndex()
			}
			runSatelliteCleanupWorker(ctx)
		})
	}
	if common.ComponentEnabled(common.ComponentTrace) && strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_DIR")) != "" {
		startComponentWorker(func() { runAcknowledgedTraceCleanup(ctx) })
	}
}

// An acknowledged request can own several spool files. Drain these independently
// of log retention and orphan scans, with bounded bursts under sustained load.
func runAcknowledgedTraceCleanup(ctx context.Context) {
	for ctx.Err() == nil {
		batch, cancel := context.WithTimeout(ctx, 2*time.Second)
		n, err := model.CleanupAcknowledgedSatelliteTraceSpool(batch)
		cancel()
		delay := time.Second
		switch {
		case ctx.Err() != nil:
			return
		case err != nil:
			common.SysError("acknowledged trace file cleanup deferred: " + err.Error())
			delay = 5 * time.Second
		case n >= model.SatelliteTraceCleanupBatch:
			delay = 200 * time.Millisecond
		case n == 0:
			delay = 3 * time.Second
		}
		if !waitSatelliteSync(ctx, delay) {
			return
		}
	}
}

// Delivery confirmation and local retention have separate workers. A locked
// cleanup row must not delay request serving or any synchronization lane.
func runSatelliteCleanupWorker(ctx context.Context) {
	cursor := ""
	spoolCursor := ""
	for ctx.Err() == nil {
		delay := 30 * time.Second
		if componentSyncLaneEnabled(SatelliteSyncModeLogs) {
			batchCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			next, _, err := model.CleanupAcknowledgedSatelliteLogs(batchCtx, cursor)
			cancel()
			if err != nil {
				common.SysError("satellite acknowledged log cleanup deferred: " + err.Error())
			} else {
				cursor = next
				if cursor != "" {
					delay = 5 * time.Second
				}
			}
		}
		if common.ComponentEnabled(common.ComponentTrace) {
			bufferCtx, cancelBuffer := context.WithTimeout(ctx, 2*time.Second)
			expired, bufferErr := model.CleanupExpiredSatelliteTraceBuffer(bufferCtx)
			cancelBuffer()
			if bufferErr != nil {
				common.SysError("satellite request trace cleanup deferred: " + bufferErr.Error())
			} else if expired >= 256 {
				delay = 5 * time.Second
			}
			spoolCtx, cancelSpool := context.WithTimeout(ctx, 2*time.Second)
			nextSpool, reclaimed, spoolErr := model.CleanupSatelliteTraceSpool(spoolCtx, spoolCursor)
			cancelSpool()
			if spoolErr != nil {
				common.SysError("satellite trace spool cleanup deferred: " + spoolErr.Error())
			} else {
				spoolCursor = nextSpool
				if spoolCursor != "" {
					delay = 5 * time.Second
				}
				if reclaimed >= 64 {
					delay = time.Second
				}
			}
		}
		if !waitSatelliteSync(ctx, delay) {
			return
		}
	}
}

func tryRunSatelliteTraceUploads(ctx context.Context) (bool, error) {
	ran, err := model.TryRunSatelliteTraceUploader(func() { runTraceUploads(ctx) })
	if err == nil || ctx.Err() != nil {
		return ran, err
	}
	// Lock contention returns (false, nil). An actual filesystem error can
	// leave the only process without an uploader, so keep reporting failure.
	recordSatelliteSyncProgress(SatelliteSyncModeTraces, false, time.Now(), 0, err)
	if satelliteHeartbeatFollowsUploader() {
		reportCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		if _, reportErr := syncSatelliteMode(reportCtx, SatelliteSyncModeHeartbeat, true, nil); reportErr != nil {
			common.SysError("satellite heartbeat synchronization failed: " + reportErr.Error())
		}
	}
	return ran, err
}

func runSatelliteSyncWorker(ctx context.Context, mode string) {
	if mode == SatelliteSyncModeTraces && common.GetEnvOrDefaultBool("SATELLITE_TRACE_INBOX_ENABLED", false) {
		for ctx.Err() == nil {
			ran, err := tryRunSatelliteTraceUploads(ctx)
			if ran || ctx.Err() != nil {
				return
			}
			delay := time.Second
			if err != nil {
				common.SysError("satellite trace uploader lock unavailable")
				delay = 10 * time.Second
			}
			if !waitSatelliteSync(ctx, delay) {
				return
			}
		}
		return
	}
	backoff := time.Second
	traceBatches := 0
	for ctx.Err() == nil {
		delay := time.Second
		// Only shared transports must yield to model logs. A dedicated
		// trace tunnel can keep draining during a control-plane backlog.
		if mode == SatelliteSyncModeTraces && !dedicatedTraceEndpoint() {
			pending, err := model.HasSatelliteModelLogBacklog(ctx)
			if err != nil || pending {
				recordSatelliteSyncProgress(mode, false, time.Now(), 0, err)
				if !waitSatelliteSync(ctx, time.Second) {
					return
				}
				continue
			}
		}
		timeout := 55 * time.Second
		if mode == SatelliteSyncModeHeartbeat {
			timeout = 5 * time.Second
		}
		batchCtx, cancel := context.WithTimeout(ctx, timeout)
		batchStarted := time.Now()
		count, err := syncSatelliteMode(batchCtx, mode, true, &traceBatches)
		cancel()
		if err != nil {
			common.SysError("satellite " + mode + " synchronization failed: " + err.Error())
			delay = backoff
			backoff = min(backoff*2, 30*time.Second)
		} else {
			backoff = time.Second
			switch {
			case mode == SatelliteSyncModeHeartbeat:
				delay = 5 * time.Second
			case mode == SatelliteSyncModeConfig:
				delay = 10 * time.Second
			case mode == SatelliteSyncModeKeyUsage && count > 0:
				// Small metadata batches progress independently of log delivery
				// without competing with its four-batches-per-second cadence.
				delay = max(0, time.Second-time.Since(batchStarted))
			case count > 0:
				// Bound batch starts rather than adding idle time after a slow
				// transfer. Each lane still sends at most four batches per second.
				delay = max(0, 250*time.Millisecond-time.Since(batchStarted))
			}
		}
		if !waitSatelliteSync(ctx, delay) {
			return
		}
	}
}

func waitSatelliteSync(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}
