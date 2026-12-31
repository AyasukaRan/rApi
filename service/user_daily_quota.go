package service

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
)

// Initialization happens after both databases are available, before the server
// accepts requests. Unit fixtures that do not start accounting remain isolated.
var dailyQuotaAccounting atomic.Bool
var dailyQuotaDeliveryMu sync.Mutex

func InitDailyQuotaAccounting() {
	dailyQuotaAccounting.Store(true)
}

func StartDailyQuotaAccounting(ctx context.Context) {
	if common.SatelliteReceiverOnly {
		return
	}
	InitDailyQuotaAccounting()
	if !componentSyncLaneEnabled("daily_quota") {
		return
	}
	if common.IsSatellite() {
		// Counting the day's records is diagnostic. Never make delivery or
		// the next limit snapshot wait for it. Keep a single read in flight
		// and leave more time between expensive samples on busy replicas.
		startComponentWorker(func() {
			for ctx.Err() == nil {
				started := time.Now()
				recordDailyQuotaInitializationProgress(ctx)
				delay := min(40*time.Second, max(5*time.Second, 8*time.Since(started)))
				select {
				case <-ctx.Done():
					return
				case <-time.After(delay):
				}
			}
		})
	}
	startComponentWorker(func() {
		lastCleanup := time.Time{}
		lastSnapshot := time.Time{}
		lastReady, lastVersion := int64(0), int64(-1)
		retryDelay := time.Second
		for ctx.Err() == nil {
			runCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
			version, err := model.DailyQuotaConfigurationVersion(runCtx)
			done := false
			projected := false
			if err == nil {
				projected, err = model.PrepareDailyQuotaProjections(runCtx)
			}
			if err == nil {
				done, err = model.PrepareDailyQuotaHistory(runCtx)
			}
			if err == nil && done && projected {
				err = model.MarkDailyQuotaProjectionReady(runCtx)
			}
			if common.IsSatellite() && time.Since(lastSnapshot) >= 10*time.Second {
				if _, snapshotErr := exchangeDailyQuota(runCtx, nil, 0); snapshotErr != nil {
					err = snapshotErr
				} else {
					lastSnapshot = time.Now()
				}
			}
			// Slow history repair must not leave the durable delivery queue
			// with an already expired deadline. Shutdown still cancels both.
			deliveryCtx, finishDelivery := context.WithTimeout(ctx, 20*time.Second)
			delivered, deliveryErr := flushDailyQuotaOperations(deliveryCtx)
			finishDelivery()
			if deliveryErr != nil {
				err = deliveryErr
			}
			if err == nil && time.Since(lastCleanup) > time.Minute {
				err = model.CleanupDailyQuotaRecords(runCtx)
				if err == nil {
					lastCleanup = time.Now()
				}
			}
			if err == nil && done && delivered < 64 {
				day := model.DailyQuotaDay(time.Now().Unix())
				if common.IsSatellite() && (day != lastReady || version != lastVersion) {
					_, err = exchangeDailyQuota(runCtx, nil, day, version)
				}
				if err == nil && (day != lastReady || version != lastVersion) {
					err = model.MarkDailyQuotaHistoryReady(runCtx, model.DailyQuotaNodeID(), day, version)
					if err == nil {
						lastReady, lastVersion = day, version
					}
				}
			}
			cancel()
			delay := time.Second
			if err != nil {
				common.SysError("daily billing accounting retry remains pending")
				delay = retryDelay
				retryDelay = min(retryDelay*2, 30*time.Second)
			} else {
				retryDelay = time.Second
				if !done || !projected || delivered == 64 {
					delay = 10 * time.Millisecond
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(delay):
			}
		}
	})
}

func exchangeDailyQuota(ctx context.Context, operations []model.DailyQuotaOperation, readyDay int64, version ...int64) ([]model.DailyQuotaResult, error) {
	request := SatelliteSyncRequest{Version: 1, Mode: "daily_quota", DailyQuota: operations, DailyQuotaReadyDay: readyDay, DailyQuotaLocalAdmission: true}
	request.DailyQuotaSnapshotRequested = len(operations) == 0 && readyDay == 0
	if len(version) > 0 {
		request.DailyQuotaVersion = version[0]
	}
	result, err := requestDailyQuota(ctx, request)
	if err != nil {
		return nil, err
	}
	if result.DailyQuotaSnapshot != nil {
		if err := model.ApplyDailyQuotaSnapshot(ctx, result.DailyQuotaSnapshot); err != nil {
			return nil, err
		}
	}
	return result.DailyQuota, nil
}

// Reading the signed aggregate for admission does not write daily snapshots,
// acknowledge an outbox entry or wait for an accounting worker.
func requestDailyQuota(ctx context.Context, request SatelliteSyncRequest) (*SatelliteSyncResponse, error) {
	if err := ValidateSatelliteSyncConfiguration(); err != nil {
		return nil, model.ErrDailyQuotaUnavailable
	}
	operations := request.DailyQuota
	body, err := common.Marshal(request)
	if err != nil {
		return nil, err
	}
	var nonceBytes [24]byte
	if _, err := rand.Read(nonceBytes[:]); err != nil {
		return nil, err
	}
	nonce, timestamp := hex.EncodeToString(nonceBytes[:]), strconv.FormatInt(time.Now().Unix(), 10)
	nodeID, secret := common.SatelliteNodeID(), os.Getenv("SATELLITE_SYNC_SECRET")
	endpoint := strings.TrimSuffix(os.Getenv("SATELLITE_SYNC_URL"), "/") + SatelliteDailyQuotaPath
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Satellite-Node", nodeID)
	req.Header.Set("X-Satellite-Time", timestamp)
	req.Header.Set("X-Satellite-Nonce", nonce)
	req.Header.Set("X-Satellite-Authorization", SatelliteEndpointSignature(secret, "admission", SatelliteDailyQuotaPath, nodeID, timestamp, nonce, nil))
	req.Header.Set("X-Satellite-Signature", SatelliteEndpointSignature(secret, "request", SatelliteDailyQuotaPath, nodeID, timestamp, nonce, body))
	client := &http.Client{Timeout: 8 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return nil, model.ErrDailyQuotaUnavailable
	}
	defer resp.Body.Close()
	response, err := io.ReadAll(io.LimitReader(resp.Body, (1<<20)+1))
	if err != nil || resp.StatusCode != http.StatusOK || len(response) > 1<<20 {
		return nil, model.ErrDailyQuotaUnavailable
	}
	if !hmac.Equal([]byte(SatelliteEndpointSignature(secret, "response", SatelliteDailyQuotaPath, nodeID, timestamp, nonce, response)), []byte(resp.Header.Get("X-Satellite-Signature"))) {
		return nil, model.ErrDailyQuotaUnavailable
	}
	var result SatelliteSyncResponse
	if common.Unmarshal(response, &result) != nil || result.Version != 1 || !result.DailyQuotaLocalAdmission || result.Config != nil || len(result.Acknowledged) != 0 || len(result.DailyQuota) != len(operations) || (result.DailyQuotaSnapshot != nil) != request.DailyQuotaSnapshotRequested {
		return nil, model.ErrDailyQuotaUnavailable
	}
	for i, operation := range operations {
		if result.DailyQuota[i].RequestID != operation.RequestID || result.DailyQuota[i].Revision != operation.Revision || result.DailyQuota[i].ChannelID != operation.ChannelID {
			return nil, model.ErrDailyQuotaUnavailable
		}
	}
	return &result, nil
}

func dailyQuotaResultError(code string) error {
	switch code {
	case "":
		return nil
	case "limit_exceeded":
		return model.ErrDailyQuotaExceeded
	case "initializing":
		return model.ErrDailyQuotaInitializing
	case "user_deleted":
		return model.ErrDailyQuotaUserDeleted
	default:
		return model.ErrDailyQuotaUnavailable
	}
}

func deliverDailyQuotaOperations(ctx context.Context, operations []model.DailyQuotaOperation) error {
	if len(operations) == 0 {
		return nil
	}
	if common.IsSatellite() {
		results, err := exchangeDailyQuota(ctx, operations, 0)
		if err != nil {
			return err
		}
		// exchangeDailyQuota verified the signature and every ID/revision in
		// order. Only acknowledge the successful prefix, as on a single retry.
		for i, result := range results {
			if resultErr := dailyQuotaResultError(result.Code); resultErr != nil && !errors.Is(resultErr, model.ErrDailyQuotaUserDeleted) {
				operations, err = operations[:i], resultErr
				break
			}
		}
		if ackErr := model.AcknowledgeDailyQuotaBatch(ctx, operations); ackErr != nil {
			return ackErr
		}
		return err
	}
	for _, operation := range operations {
		if err := model.ApplyDailyQuotaOperation(ctx, model.DailyQuotaNodeID(), operation, true); err != nil && !errors.Is(err, model.ErrDailyQuotaUserDeleted) {
			return err
		}
		if err := model.AcknowledgeDailyQuotaOperation(ctx, operation.RequestID, operation.Revision); err != nil {
			return err
		}
	}
	return nil
}

func flushDailyQuotaOperations(ctx context.Context) (int, error) {
	dailyQuotaDeliveryMu.Lock()
	defer dailyQuotaDeliveryMu.Unlock()
	// A live queue may never become empty. Yield between batches so snapshots,
	// initialization progress and housekeeping still advance under load.
	operations, err := model.PendingDailyQuotaOperations(ctx, 64)
	if err != nil {
		return 0, err
	}
	if err := deliverDailyQuotaOperations(ctx, operations); err != nil {
		return 0, err
	}
	return len(operations), nil
}

// The distributor selects the channel before the adapter initializes its
// metadata. A retry can still carry the previous adapter's ChannelMeta.
func prepareDailyChannel(c *gin.Context, info *relaycommon.RelayInfo) *types.NewAPIError {
	if info == nil || !dailyQuotaAccounting.Load() || info.IsChannelTest {
		return nil
	}
	channel := info.GetChannelID()
	if c != nil {
		if selected := common.GetContextKeyInt(c, constant.ContextKeyChannelId); selected > 0 {
			channel = selected
		}
	}
	if channel <= 0 || info.DailyChannelID == channel {
		return nil
	}
	previous := info.DailyChannelID
	info.DailyChannelID = channel
	if info.DailyQuotaTracked {
		if err := reserveDailyQuota(info, info.DailyReservedQuota, true); err != nil {
			info.DailyChannelID = previous
			return dailyQuotaAdmissionError(c, err)
		}
	}
	return nil
}

func reserveDailyQuota(info *relaycommon.RelayInfo, amount int, enforce bool) error {
	if !dailyQuotaAccounting.Load() || info == nil || info.IsChannelTest {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	action := "observe"
	if enforce {
		action = "reserve"
	}
	amount = max(amount, info.DailyReservedQuota)
	err := model.AdmitDailyQuota(ctx, model.DailyQuotaOperation{
		RequestID: info.RequestId, UserID: info.UserId, ChannelID: info.DailyChannelID, StartedAt: info.StartTime.Unix(),
		Action: action, Amount: int64(amount), Revision: 1, Retain: info.TaskRelayInfo != nil,
	}, !info.DailyQuotaTracked && info.Billing == nil, info.LedgerQueueWait)
	if err != nil {
		if errors.Is(err, model.ErrDailyQuotaExceeded) || errors.Is(err, model.ErrChannelDailyQuotaExceeded) || errors.Is(err, model.ErrAccountAdmissionBusy) {
			return err
		}
		return model.ErrDailyQuotaUnavailable
	}
	info.DailyQuotaTracked = true
	info.DailyReservedQuota = amount
	return nil
}

// A terminal operation is durable before returning. A disconnected satellite
// keeps retrying the same revision; a later task adjustment cannot be overwritten
// by an older settlement that was already in flight.
func recordDailyQuota(op model.DailyQuotaOperation) error {
	if !dailyQuotaAccounting.Load() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err := model.StageDailyQuota(ctx, op)
	if err != nil {
		return err
	}
	return nil
}

func settleDailyQuota(c *gin.Context, info *relaycommon.RelayInfo, amount int) error {
	if !dailyQuotaAccounting.Load() || info == nil || info.IsChannelTest {
		return nil
	}
	if amount < 0 {
		return model.ErrDailyQuotaUnavailable
	}
	if c != nil {
		c.Set("daily_quota_recorded", false)
		c.Set("daily_quota_operation_id", info.RequestId)
		c.Set("daily_quota_started_at", info.StartTime.Unix())
		c.Set("daily_quota_action", "settle")
	}
	err := recordDailyQuota(model.DailyQuotaOperation{RequestID: info.RequestId, UserID: info.UserId, ChannelID: info.GetChannelID(), StartedAt: info.StartTime.Unix(), Action: "settle", Amount: int64(amount), Retain: info.TaskRelayInfo != nil})
	if err == nil && c != nil {
		c.Set("daily_quota_recorded", true)
	}
	return err
}

func releaseDailyQuota(info *relaycommon.RelayInfo) {
	if info == nil || !info.DailyQuotaTracked {
		return
	}
	if err := recordDailyQuota(model.DailyQuotaOperation{RequestID: info.RequestId, UserID: info.UserId, StartedAt: info.StartTime.Unix(), Action: "release"}); err != nil {
		common.SysError("daily billing reservation release could not be persisted")
	}
}

func recordTaskDailyQuota(task *model.Task, actual, previous int) (bool, *model.DailyQuotaOperation) {
	if !dailyQuotaAccounting.Load() {
		return false, nil
	}
	startedAt := time.Now().Unix()
	if task.PrivateData.Execution != nil && task.PrivateData.Execution.RequestStartedAt > 0 {
		startedAt = task.PrivateData.Execution.RequestStartedAt
	}
	if task.PrivateData.Execution != nil && task.PrivateData.Execution.RequestID != "" && task.PrivateData.Execution.RequestStartedAt == 0 {
		var original model.DailyQuotaOutbox
		if err := model.DB.Where("request_id = ?", task.PrivateData.Execution.RequestID).Find(&original).Error; err != nil {
			common.SysError("daily task billing original date could not be loaded")
		}
		if original.RequestID != "" {
			startedAt = original.StartedAt
		}
	}
	// Each successful funding adjustment is an immutable signed delta. It does
	// not rewrite the initial request's terminal charge, even when delivered late.
	operation := &model.DailyQuotaOperation{RequestID: "task:" + common.GetUUID(), UserID: task.UserId, ChannelID: task.ChannelId, StartedAt: startedAt, Revision: 1, Action: "history", Amount: int64(actual) - int64(previous), Retain: true}
	err := recordDailyQuota(*operation)
	if err != nil {
		common.SysError("daily task billing must be recovered from its financial log")
	}
	return err == nil, operation
}

func IsDailyQuotaAdmissionError(err error) bool {
	return errors.Is(err, model.ErrDailyQuotaExceeded) || errors.Is(err, model.ErrChannelDailyQuotaExceeded) || errors.Is(err, model.ErrDailyQuotaInitializing) || errors.Is(err, model.ErrDailyQuotaUnavailable) || errors.Is(err, model.ErrAccountAdmissionBusy)
}

func dailyQuotaAdmissionError(c *gin.Context, err error) *types.NewAPIError {
	if errors.Is(err, model.ErrAccountAdmissionBusy) {
		if c != nil && c.Writer != nil {
			c.Header("Retry-After", "1")
		}
		return types.NewErrorWithStatusCode(errors.New(i18n.T(c, i18n.MsgUserBillingBusy)), types.ErrorCode("user_billing_queue_busy"), http.StatusTooManyRequests, types.ErrOptionWithSkipRetry())
	}
	if errors.Is(err, model.ErrChannelDailyQuotaExceeded) {
		return types.NewErrorWithStatusCode(errors.New(i18n.T(c, i18n.MsgQuotaChannelDailyExceeded)), types.ErrorCode("channel_daily_billing_limit"), http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
	}
	key := i18n.MsgQuotaDailyUnavailable
	status := http.StatusServiceUnavailable
	if errors.Is(err, model.ErrDailyQuotaExceeded) {
		key, status = i18n.MsgQuotaDailyExceeded, http.StatusForbidden
	}
	if errors.Is(err, model.ErrDailyQuotaInitializing) {
		key = i18n.MsgQuotaDailyInitializing
	}
	return types.NewErrorWithStatusCode(errors.New(i18n.T(c, key)), types.ErrorCode("daily_billing_limit"), status, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
}
