package model

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

// A receipt exists only after its money, token and daily updates committed.
// Keep the identity/hash after final delivery so an old acknowledgement is safe.
type RequestRealtimeReceipt struct {
	RequestID   string `gorm:"type:varchar(64);primaryKey;uniqueIndex:idx_request_realtime_turn,priority:1"`
	Sequence    int64  `gorm:"primaryKey;autoIncrement:false"`
	TurnID      string `gorm:"type:varchar(64);uniqueIndex:idx_request_realtime_turn,priority:2"`
	PayloadHash string `gorm:"type:varchar(64)"`
	Actual      int
	TurnQuota   int
	CreatedAt   int64
}

type RequestRealtimeCheckpoint struct {
	Sequence  int64
	TurnID    string
	TurnQuota int
}

var ErrRequestRealtimePending = errors.New("realtime financial checkpoint is pending")

// A failed callback never entered COMMIT. Keep the original error surface;
// callers must not reinterpret an unknown COMMIT error as a rejected admission.
type requestReservationRejectedError struct{ cause error }

func (e *requestReservationRejectedError) Error() string { return e.cause.Error() }
func (e *requestReservationRejectedError) Unwrap() error { return e.cause }

// Only a direct proof is sufficient. A joined error can include an earlier
// unknown COMMIT attempt even when a later attempt was definitely rejected.
func RequestReservationDefinitelyRejected(err error) bool {
	_, rejected := err.(*requestReservationRejectedError)
	return rejected
}

// Cumulative contains observed facts, not a delta inferred from a cached balance.
// The SQL parent remains the authority for how much money was already applied.
func NewRequestRealtimeIntent(requestID string, sequence int64, turnID string, turnQuota int, cumulative RequestSettlementPayload) (*RequestSettlementIntent, error) {
	cumulative.RealtimeSequence = sequence
	intent, err := NewRequestSettlementIntent(requestID, cumulative)
	if err != nil {
		return nil, err
	}
	if turnID == "" {
		turnID = fmt.Sprintf("sequence:%d", sequence)
	}
	intent.Realtime = &RequestRealtimeCheckpoint{Sequence: sequence, TurnID: fmt.Sprintf("%x", sha256.Sum256([]byte(turnID))), TurnQuota: turnQuota}
	if err := validateRequestRealtimeIntent(intent); err != nil {
		return nil, err
	}
	return intent, nil
}

func validateRequestRealtimeIntent(intent *RequestSettlementIntent) error {
	if intent == nil {
		return errors.New("invalid realtime financial checkpoint")
	}
	turn := intent.Realtime
	if turn == nil || turn.Sequence <= 0 || turn.Sequence > common.MaxWalletQuota || turn.Sequence != intent.RealtimeSequence || len(turn.TurnID) != 64 || strings.Trim(turn.TurnID, "0123456789abcdef") != "" || turn.TurnQuota < 0 || turn.TurnQuota > common.MaxQuota || intent.Refund || intent.ObservedUsage == nil || intent.ObservedUsage.PromptTokens < 0 || intent.ObservedUsage.CompletionTokens < 0 {
		return errors.New("invalid realtime financial checkpoint")
	}
	if intent.Log != nil && (intent.Log.PromptTokens != intent.ObservedUsage.PromptTokens || intent.Log.CompletionTokens != intent.ObservedUsage.CompletionTokens) {
		return ErrRequestSettlementConflict
	}
	return nil
}

func requestIntentFilename(intent *RequestSettlementIntent) string {
	name := fmt.Sprintf("%x", sha256.Sum256([]byte(intent.RequestID)))
	if intent.Realtime != nil {
		name += fmt.Sprintf(".turn.%020d", intent.Realtime.Sequence)
	}
	return name
}

// ApplyRequestRealtimeIntent commits an observed checkpoint once. Callers retain
// the same published intent across an uncertain COMMIT; never make a new delta.
func ApplyRequestRealtimeIntent(ctx context.Context, intent *RequestSettlementIntent) (*RequestSettlement, error) {
	if err := validateRequestRealtimeIntent(intent); err != nil {
		return nil, err
	}
	_, hash, err := requestIntentBytes(intent)
	if err != nil {
		return nil, err
	}
	payload := intent.Payload()
	encoded, err := common.Marshal(payload)
	if err != nil {
		return nil, err
	}
	turn := intent.Realtime
	var row RequestSettlement
	var walletDelta, tokenDelta int64
	var tokenKey string
	err = DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// A write fence also serializes SQLite, whose row-lock syntax is absent.
		if err := tx.Model(&RequestSettlement{}).Where("request_id = ?", intent.RequestID).Update("request_id", intent.RequestID).Error; err != nil {
			return err
		}
		if err := tx.First(&row, "request_id = ?", intent.RequestID).Error; err != nil {
			return err
		}
		if !row.Realtime || payload.Log != nil && (payload.Log.UserId != row.UserID || payload.Log.TokenId != row.TokenID) {
			return ErrRequestSettlementConflict
		}
		var receipt RequestRealtimeReceipt
		found := tx.Where("request_id = ? AND sequence = ?", intent.RequestID, turn.Sequence).Limit(1).Find(&receipt)
		if found.Error != nil {
			return found.Error
		}
		if found.RowsAffected > 0 {
			if receipt.TurnID != turn.TurnID || receipt.PayloadHash != hash || receipt.Actual != payload.Actual || receipt.TurnQuota != turn.TurnQuota {
				return ErrRequestSettlementConflict
			}
			return nil
		}
		var reused RequestRealtimeReceipt
		found = tx.Where("request_id = ? AND turn_id = ?", intent.RequestID, turn.TurnID).Limit(1).Find(&reused)
		if found.Error != nil {
			return found.Error
		}
		if found.RowsAffected > 0 || row.State != "reserved" && row.State != "pending" {
			return ErrRequestSettlementConflict
		}
		if turn.Sequence != row.RealtimeSequence+1 {
			return ErrRequestRealtimePending
		}
		if row.State == "pending" {
			var terminal RequestSettlementPayload
			if err := common.UnmarshalJsonStr(row.Payload, &terminal); err != nil {
				return err
			}
			if turn.Sequence > terminal.RealtimeSequence {
				return ErrRequestSettlementConflict
			}
		}
		// Both operands are bounded at the request quota ceiling before addition.
		target := min(int64(common.MaxQuota), int64(row.RealtimeActual)+int64(turn.TurnQuota))
		if int64(payload.Actual) != target {
			return ErrRequestSettlementConflict
		}
		if row.RealtimeSequence > 0 {
			var previous RequestSettlementPayload
			if err := common.UnmarshalJsonStr(row.RealtimePayload, &previous); err != nil {
				return err
			}
			if previous.ObservedUsage == nil || payload.ObservedUsage.PromptTokens < previous.ObservedUsage.PromptTokens || payload.ObservedUsage.CompletionTokens < previous.ObservedUsage.CompletionTokens || previous.CountUsage && !payload.CountUsage || previous.ChannelID != payload.ChannelID || previous.DailyQuota != payload.DailyQuota {
				return ErrRequestSettlementConflict
			}
		}
		before, _, err := satelliteAccountingEntity(tx, "user", row.UserID, true)
		if err != nil {
			return err
		}
		delta := int64(payload.Actual - row.ReservedQuota)
		switch row.Funding {
		case "wallet":
			walletDelta = -delta
			if err := recordSatelliteAccountingMutation(tx, before, walletDelta, 0, 0); err != nil {
				return err
			}
			if err := writeSatelliteAccountingEntity(tx, before, walletDelta, 0, 0); err != nil {
				return err
			}
			row.WalletReserved = int64(payload.Actual)
		case "subscription", "free_allowance":
			walletDelta, err = applyRequestRealtimeFundingTx(tx, &row, payload.Actual, false)
			if err != nil {
				return err
			}
		default:
			return errors.New("invalid request funding source")
		}
		if row.TokenID > 0 {
			before, key, err := satelliteAccountingEntity(tx, "token", row.TokenID, true)
			if err != nil {
				return err
			}
			tokenKey, tokenDelta = key, int64(row.TokenReserved-payload.Actual)
			if err := recordSatelliteAccountingMutation(tx, before, tokenDelta, -tokenDelta, 0); err != nil {
				return err
			}
			if err := writeSatelliteAccountingEntity(tx, before, tokenDelta, -tokenDelta, 0); err != nil {
				return err
			}
			row.TokenReserved = payload.Actual
		}
		if payload.DailyQuota {
			if _, err := stageDailyQuotaWithAccount(tx, DailyQuotaOperation{RequestID: row.RequestID, UserID: row.UserID, ChannelID: payload.ChannelID, StartedAt: row.StartedAt, Revision: 1, Action: "settle", Amount: int64(payload.Actual)}, nil); err != nil {
				return err
			}
		}
		if row.SubscriptionID > 0 {
			var sub UserSubscription
			if err := tx.Unscoped().Select("amount_total", "amount_used").First(&sub, row.SubscriptionID).Error; err != nil {
				return err
			}
			row.SubscriptionTotal, row.SubscriptionUsed = sub.AmountTotal, sub.AmountUsed
		}
		row.ReservedQuota, row.RealtimeActual = payload.Actual, payload.Actual
		row.RealtimeSequence, row.RealtimePayload = turn.Sequence, string(encoded)
		if err := tx.Model(&row).Select("reserved_quota", "token_reserved", "wallet_reserved", "free_reserved", "subscription_total", "subscription_used", "realtime_actual", "realtime_sequence", "realtime_payload").Updates(&row).Error; err != nil {
			return err
		}
		receipt = RequestRealtimeReceipt{RequestID: row.RequestID, Sequence: turn.Sequence, TurnID: turn.TurnID, PayloadHash: hash, Actual: payload.Actual, TurnQuota: turn.TurnQuota, CreatedAt: common.GetTimestamp()}
		return tx.Create(&receipt).Error
	})
	if err != nil {
		return nil, err
	}
	syncRequestQuotaCache(row.UserID, row.TokenID, tokenKey, walletDelta, tokenDelta)
	if err := acknowledgeRequestSettlementIntent(intent); err != nil {
		common.SysError(common.LogText("Terminal financial intent cleanup remains pending after SQL handoff: %s", intent.RequestID))
	}
	return &row, nil
}

// Apply observed usage to the admitted funding source, not a new admission.
// A subscription may owe more than its allowance after a completed turn; that
// debt belongs to the same subscription/period and never silently to a wallet.
func applyRequestRealtimeFundingTx(tx *gorm.DB, row *RequestSettlement, target int, final bool) (int64, error) {
	if !row.Realtime || target < 0 || target > common.MaxQuota {
		return 0, ErrRequestSettlementConflict
	}
	var sub UserSubscription
	if err := lockForUpdate(tx).First(&sub, row.SubscriptionID).Error; err != nil {
		return 0, err
	}
	var record SubscriptionPreConsumeRecord
	if err := tx.Where("request_id = ? AND user_subscription_id = ?", row.RequestID, row.SubscriptionID).First(&record).Error; err != nil {
		return 0, err
	}
	if record.UserId != row.UserID || sub.UserId != row.UserID || record.Status == "refunded" || record.PeriodGeneration > sub.ResetGeneration {
		return 0, ErrRequestSettlementConflict
	}
	beforeSub := SatelliteAccountingAnchor{Entity: "subscription", EntityID: sub.Id, Generation: record.PeriodGeneration, UsedQuota: sub.AmountUsed}
	delta := int64(target - row.ReservedQuota)
	walletDelta := int64(0)
	if row.Funding == "free_allowance" {
		if !record.FreeAllowance || record.Status != "reserved" {
			return 0, ErrRequestSettlementConflict
		}
		free := int64(target)
		if row.RealtimeFreeWalletOverflow {
			available := record.PreConsumed
			if record.PeriodGeneration == sub.ResetGeneration && record.PeriodStart == sub.LastResetTime && sub.Status == "active" && sub.EndTime > GetDBTimestampTx(tx) {
				available = max(sub.AmountTotal-sub.AmountUsed+record.PreConsumed, 0)
			}
			free = min(free, available)
		}
		wallet := int64(target) - free
		walletDelta = record.WalletQuota - wallet
		beforeUser, _, err := satelliteAccountingEntity(tx, "user", row.UserID, true)
		if err != nil {
			return 0, err
		}
		if err := recordSatelliteAccountingMutation(tx, beforeUser, walletDelta, 0, 0); err != nil {
			return 0, err
		}
		if err := writeSatelliteAccountingEntity(tx, beforeUser, walletDelta, 0, 0); err != nil {
			return 0, err
		}
		delta = free - record.PreConsumed
		record.PreConsumed, record.WalletQuota = free, wallet
		if final {
			record.Status, record.SettledQuota = "settled", int64(target)
			row.FreeQuota, row.WalletQuota = free, wallet
		} else {
			row.FreeReserved, row.WalletReserved = free, wallet
		}
		if err := tx.Save(&record).Error; err != nil {
			return 0, err
		}
	} else if row.Funding != "subscription" || record.FreeAllowance {
		return 0, ErrRequestSettlementConflict
	}
	if record.PeriodGeneration == sub.ResetGeneration {
		used, err := satelliteAccountingAdd(sub.AmountUsed, delta)
		if err != nil {
			return 0, err
		}
		used = max(used, 0)
		delta = used - sub.AmountUsed
		sub.AmountUsed = used
		if err := tx.Model(&UserSubscription{}).Where("id = ? AND reset_generation = ?", sub.Id, record.PeriodGeneration).Update("amount_used", used).Error; err != nil {
			return 0, err
		}
	}
	if err := recordSatelliteAccountingMutation(tx, beforeSub, 0, delta, 0); err != nil {
		return 0, err
	}
	row.SubscriptionTotal, row.SubscriptionUsed = sub.AmountTotal, sub.AmountUsed
	return walletDelta, nil
}

type requestRealtimeOwner struct {
	Version   int
	RequestID string
}

// The caller holds this inode until every request-owned producer has stopped.
// Missing or failed owner publication never proves that a session is dead.
// A nonnil handle must be closed even when fsync/publication returns an error.
func AcquireRequestRealtimeOwner(requestID string) (*os.File, error) {
	if requestID == "" || len(requestID) > 64 {
		return nil, errors.New("invalid realtime request identity")
	}
	journal := requestIntentStore.Load()
	if journal == nil {
		return nil, errors.New("financial intent journal unavailable")
	}
	name := fmt.Sprintf("%x", sha256.Sum256([]byte(requestID)))
	var owner *os.File
	err := journal.locked(name[:1], func(root *os.Root) error {
		if _, err := root.Stat(name + ".owner"); errors.Is(err, os.ErrNotExist) {
			directory, err := root.Open(".")
			if err != nil {
				return err
			}
			entries, readErr := directory.ReadDir(requestIntentShardLimit + 1)
			_ = directory.Close()
			if readErr != nil && !errors.Is(readErr, io.EOF) {
				return readErr
			}
			if len(entries) >= requestIntentShardLimit {
				return errors.New("financial intent journal capacity reached")
			}
		} else if err != nil {
			return err
		}
		file, err := root.OpenFile(name+".owner", os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		locked, err := tryLockSatelliteTraceSpool(file)
		if err != nil || !locked {
			_ = file.Close()
			if err != nil {
				return err
			}
			return ErrRequestSettlementIntentOwned
		}
		owner = file
		stat, err := file.Stat()
		if err != nil {
			return err
		}
		expected, err := common.Marshal(requestRealtimeOwner{Version: 1, RequestID: requestID})
		if err != nil {
			return err
		}
		if stat.Size() == 0 {
			n, err := file.Write(expected)
			if err != nil {
				return err
			}
			if n != len(expected) {
				return io.ErrShortWrite
			}
		} else {
			stored, err := readRequestRealtimeOwner(file)
			if err != nil {
				return err
			}
			if stored != requestID {
				return ErrRequestSettlementConflict
			}
		}
		if err := journal.sync(file); err != nil {
			return err
		}
		return journal.syncDir(root)
	})
	return owner, err
}

// AbandonRequestRealtimeOwner cleans an initial rejection, never an uncertain
// transaction or an observed financial fact. The caller still closes owner.
func AbandonRequestRealtimeOwner(ctx context.Context, requestID string, owner *os.File, reservationErr error) error {
	if owner == nil || !RequestReservationDefinitelyRejected(reservationErr) {
		return nil
	}
	if requestID == "" || len(requestID) > 64 {
		return ErrRequestSettlementConflict
	}
	var parents int64
	if err := DB.WithContext(ctx).Model(&RequestSettlement{}).Where("request_id = ?", requestID).Count(&parents).Error; err != nil {
		return err
	}
	if parents != 0 {
		return nil
	}
	journal := requestIntentStore.Load()
	if journal == nil {
		return errors.New("financial intent journal unavailable")
	}
	name := fmt.Sprintf("%x", sha256.Sum256([]byte(requestID)))
	return journal.locked(name[:1], func(root *os.Root) error {
		current, err := root.Stat(name + ".owner")
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		held, err := owner.Stat()
		if err != nil {
			return err
		}
		if !os.SameFile(current, held) {
			return ErrRequestSettlementConflict
		}
		locked, err := tryLockSatelliteTraceSpool(owner)
		if err != nil {
			return err
		}
		if !locked {
			return ErrRequestSettlementIntentOwned
		}
		if _, err := owner.Seek(0, io.SeekStart); err != nil {
			return err
		}
		stored, err := readRequestRealtimeOwner(owner)
		if err != nil {
			return err
		}
		if stored != requestID {
			return ErrRequestSettlementConflict
		}
		directory, err := root.Open(".")
		if err != nil {
			return err
		}
		entries, readErr := directory.ReadDir(requestIntentShardLimit + 1)
		_ = directory.Close()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		if len(entries) > requestIntentShardLimit {
			return ErrRequestRealtimePending
		}
		for _, entry := range entries {
			if entry.Name() == name+".json" || entry.Name() == name+".tmp" || strings.HasPrefix(entry.Name(), name+".turn.") {
				return ErrRequestRealtimePending
			}
		}
		if err := root.Remove(name + ".owner"); err != nil {
			return err
		}
		return journal.syncDir(root)
	})
}

func readRequestRealtimeOwner(file *os.File) (string, error) {
	stat, err := file.Stat()
	if err != nil {
		return "", err
	}
	if !stat.Mode().IsRegular() || stat.Size() > 1024 {
		return "", errors.New("invalid realtime owner record")
	}
	raw, err := io.ReadAll(io.LimitReader(file, 1025))
	if err != nil {
		return "", err
	}
	var record requestRealtimeOwner
	if err := common.Unmarshal(raw, &record); err != nil {
		return "", err
	}
	encoded, err := common.Marshal(record)
	if err != nil {
		return "", err
	}
	if record.Version != 1 || record.RequestID == "" || len(record.RequestID) > 64 || string(raw) != string(encoded) {
		return "", errors.New("invalid realtime owner record")
	}
	return record.RequestID, nil
}

// Called with the session inode exclusively locked by the recovery process.
// Any unacknowledged checkpoint or terminal file keeps the parent open.
func recoverRequestRealtimeOwner(ctx context.Context, journal *requestIntentJournal, requestID string, owner *os.File) error {
	var row RequestSettlement
	if err := DB.WithContext(ctx).First(&row, "request_id = ?", requestID).Error; err != nil {
		return err
	}
	if !row.Realtime || !row.RealtimeOwnerConfirmed && row.State != "settled" {
		return nil
	}
	name := fmt.Sprintf("%x", sha256.Sum256([]byte(requestID)))
	if err := journal.locked(name[:1], func(root *os.Root) error {
		directory, err := root.Open(".")
		if err != nil {
			return err
		}
		defer directory.Close()
		entries, err := directory.ReadDir(requestIntentShardLimit + 1)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		if len(entries) > requestIntentShardLimit {
			return ErrRequestRealtimePending
		}
		for _, entry := range entries {
			if (entry.Name() == name+".json" || entry.Name() == name+".tmp" || strings.HasPrefix(entry.Name(), name+".turn.")) && !entry.IsDir() {
				return ErrRequestRealtimePending
			}
		}
		return nil
	}); err != nil {
		return err
	}
	if row.State == "reserved" {
		if row.RealtimeSequence == 0 || row.RealtimePayload == "" {
			return nil
		}
		var observed RequestSettlementPayload
		if err := common.UnmarshalJsonStr(row.RealtimePayload, &observed); err != nil {
			return err
		}
		if observed.Actual != row.RealtimeActual || observed.RealtimeSequence != row.RealtimeSequence {
			return ErrRequestSettlementConflict
		}
		intent, err := NewRequestSettlementIntent(requestID, observed)
		if err != nil {
			return err
		}
		var receipt RequestRealtimeReceipt
		if err := DB.WithContext(ctx).Where("request_id = ? AND sequence = ?", requestID, row.RealtimeSequence).First(&receipt).Error; err != nil {
			return err
		}
		intent.Realtime = &RequestRealtimeCheckpoint{Sequence: receipt.Sequence, TurnID: receipt.TurnID, TurnQuota: receipt.TurnQuota}
		_, hash, err := requestIntentBytes(intent)
		if err != nil {
			return err
		}
		if receipt.Actual != observed.Actual || receipt.PayloadHash != hash {
			return ErrRequestSettlementConflict
		}
		intent.Realtime = nil
		if err := StageRequestSettlementIntent(ctx, intent, nil); err != nil {
			return err
		}
	}
	if row.State == "reserved" || row.State == "pending" {
		updated, err := ApplyRequestSettlement(ctx, requestID)
		if err != nil {
			return err
		}
		row = *updated
	}
	if row.State != "settled" {
		return nil
	}
	if err := DeliverRequestSettlementLog(ctx, requestID); err != nil {
		return err
	}
	return journal.locked(name[:1], func(root *os.Root) error {
		current, err := root.Stat(name + ".owner")
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		if err != nil {
			return err
		}
		held, err := owner.Stat()
		if err != nil {
			return err
		}
		if !os.SameFile(current, held) {
			return ErrRequestSettlementConflict
		}
		if err := root.Remove(name + ".owner"); err != nil {
			return err
		}
		return journal.syncDir(root)
	})
}
