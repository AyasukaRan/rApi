package model

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/ledgerstats"
	"github.com/jackc/pgx/v5"
	"github.com/shopspring/decimal"
	"golang.org/x/sync/semaphore"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// RequestSettlement owns an ordinary request's reservation and terminal intent.
// It does not infer a charge for a request that died before storing its usage.
// Completed identities/hashes are retained so an uncertain commit stays replayable.
type RequestSettlement struct {
	RequestID                  string `gorm:"type:varchar(64);primaryKey"`
	UserID                     int
	TokenID                    int
	Funding                    string `gorm:"type:varchar(24)"`
	ModelName                  string `gorm:"type:varchar(255)"`
	SubscriptionID             int    `gorm:"index:idx_request_settlement_subscription_state,priority:1"`
	ReservedQuota              int
	TokenReserved              int
	WalletReserved             int64
	FreeReserved               int64
	SubscriptionTotal          int64
	SubscriptionUsed           int64
	StartedAt                  int64
	State                      string `gorm:"type:varchar(16);index:idx_request_settlement_pending,priority:1;index:idx_request_settlement_subscription_state,priority:2"`
	LogDelivered               bool   `gorm:"index:idx_request_settlement_pending,priority:2"`
	PayloadHash                string `gorm:"type:varchar(64)"`
	Payload                    string `gorm:"type:text"`
	LogPayload                 string `gorm:"type:text"`
	ActualQuota                int
	WalletQuota                int64
	FreeQuota                  int64
	CreatedAt                  int64 `gorm:"index:idx_request_settlement_pending,priority:3"`
	Realtime                   bool
	RealtimeOwnerConfirmed     bool
	RealtimeFreeWalletOverflow bool
	RealtimeSequence           int64
	RealtimeActual             int
	RealtimePayload            string `gorm:"type:text"`
	InitialReservedQuota       int
	InitialTokenReserved       int
	InitialWalletReserved      int64
	InitialFreeReserved        int64
}

type requestSettlementMySQL struct {
	RequestSettlement `gorm:"embedded"`
	Payload           string `gorm:"type:longtext"`
	LogPayload        string `gorm:"type:longtext"`
	RealtimePayload   string `gorm:"type:longtext"`
}

func (requestSettlementMySQL) TableName() string { return "request_settlements" }

// RequestReservation has no API keys, prices, request body, or executable retry.
// Target is a cumulative reservation, never an independently replayable delta.
type RequestReservation struct {
	RequestID              string
	UserID                 int
	TokenID                int
	Funding                string
	ModelName              string
	StartedAt              int64
	Target                 int
	RequireQuota           bool
	Realtime               bool
	RealtimeOwnerConfirmed bool
	DailyQuota             bool
	ChannelID              int
	LedgerQueueWait        time.Duration
	ConfirmReservation     bool
}

type RequestSettlementUsage struct {
	PromptTokens     int
	CompletionTokens int
}

type RequestSettlementPayload struct {
	Version          int
	Actual           int
	ChannelID        int
	CountUsage       bool
	DailyQuota       bool
	Refund           bool
	ObservedUsage    *RequestSettlementUsage `json:",omitempty"`
	RealtimeSequence int64                   `json:",omitempty"`
	Log              *Log
	ActualObserved   bool `json:",omitempty"`
}

// Version two makes the observed terminal basis part of the immutable financial
// record. Version one retains its exact encoding and carries no such assertion.
func validRequestSettlementVersion(payload RequestSettlementPayload) bool {
	if payload.Version == 1 {
		return !payload.ActualObserved
	}
	if payload.Version != 2 || !payload.ActualObserved || payload.Refund || payload.RealtimeSequence != 0 || payload.ObservedUsage == nil {
		return false
	}
	usage := payload.ObservedUsage
	if usage.PromptTokens < 0 || usage.PromptTokens > common.MaxQuota || usage.CompletionTokens < 0 || usage.CompletionTokens > common.MaxQuota {
		return false
	}
	return payload.Log == nil || payload.Log.PromptTokens == usage.PromptTokens && payload.Log.CompletionTokens == usage.CompletionTokens
}

var ErrRequestSettlementConflict = errors.New("request settlement identity has different contents")
var ErrRequestWalletInsufficient = errors.New("request wallet quota insufficient")
var ErrRequestTokenInsufficient = errors.New("request token quota insufficient")

var requestSettlementStoreReady atomic.Bool

// Requests for the same account already serialize at the user's
// SQL row. Let one transaction and one successor acquire connections while
// the other requests wait in FIFO order outside the pool. A deadline must
// never turn a queued transaction into an unrestricted connection waiter.
// These slots are never held during model inference or cache projection.
type ledgerAccount struct {
	admission  *semaphore.Weighted
	slots      *semaphore.Weighted
	refs       int
	admissions int
	ready      chan struct{}
}

var ledgerAccounts = make(map[int]*ledgerAccount)
var ledgerAccountsMu sync.Mutex

const ledgerAdmissionTimeout = 2300 * time.Millisecond

// WaitForLedgerCapacity moves waiting ahead of large request parsing when
// this account already has several admissions lined up. Only a completed
// admission wakes a waiter. Emptying the queue releases everyone, including
// callers whose predecessor was cancelled. No SQL connection is held here.
func WaitForLedgerCapacity(ctx context.Context, userID int) (time.Duration, error) {
	ledgerAccountsMu.Lock()
	account := ledgerAccounts[userID]
	if account == nil || account.ready == nil && account.admissions < 4 {
		ledgerAccountsMu.Unlock()
		return 0, nil
	}
	if account.ready == nil {
		account.ready = make(chan struct{})
	}
	ready := account.ready
	ledgerAccountsMu.Unlock()

	start := time.Now()
	wait, cancel := context.WithTimeoutCause(ctx, ledgerAdmissionTimeout, ErrAccountAdmissionBusy)
	defer cancel()
	select {
	case <-ready:
		return time.Since(start), ctx.Err()
	case <-wait.Done():
		elapsed := time.Since(start)
		if errors.Is(context.Cause(wait), ErrAccountAdmissionBusy) {
			ledgerstats.ObserveQueue(elapsed)
		}
		return elapsed, context.Cause(wait)
	}
}

// LedgerAdmissionQueued tells the recovery worker when a user has fresh
// requests waiting outside the pool. It is never a balance or limit check.
func LedgerAdmissionQueued(userID int) bool {
	ledgerAccountsMu.Lock()
	defer ledgerAccountsMu.Unlock()
	account := ledgerAccounts[userID]
	return account != nil && account.admissions > 1
}

func enterLedgerAccount(ctx context.Context, userID int, initial bool) (func(), error) {
	ledgerAccountsMu.Lock()
	account := ledgerAccounts[userID]
	if account == nil {
		account = &ledgerAccount{admission: semaphore.NewWeighted(1), slots: semaphore.NewWeighted(2)}
		ledgerAccounts[userID] = account
	}
	account.refs++
	if initial {
		account.admissions++
	}
	ledgerAccountsMu.Unlock()
	release := func(entered bool) {
		ledgerAccountsMu.Lock()
		account.refs--
		if initial {
			account.admissions--
			if account.ready != nil {
				if account.admissions == 0 {
					close(account.ready)
					account.ready = nil
				} else if entered {
					select {
					case account.ready <- struct{}{}:
					default:
					}
				}
			}
		}
		if account.refs == 0 {
			delete(ledgerAccounts, userID)
		}
		ledgerAccountsMu.Unlock()
	}
	// Only one new admission can join the ledger queue at once. A flood
	// of fresh requests cannot get ahead of the account's terminal work.
	if initial {
		if err := account.admission.Acquire(ctx, 1); err != nil {
			release(false)
			return nil, err
		}
	}
	if err := account.slots.Acquire(ctx, 1); err != nil {
		if initial {
			account.admission.Release(1)
		}
		release(false)
		return nil, err
	}
	return func() {
		account.slots.Release(1)
		if initial {
			account.admission.Release(1)
		}
		release(true)
	}, nil
}

// Admission is process-local. The original database locks, transaction,
// quota checks and receipt identities remain authoritative across processes.
func accountLedgerTransaction(ctx context.Context, userID int, fn func(*gorm.DB) error) error {
	if userID > 0 {
		leave, err := enterLedgerAccount(ctx, userID, false)
		if err != nil {
			return err
		}
		defer leave()
	}
	return ledgerTransaction(ctx, fn)
}

// pgx accepts an execution mode before a statement's bound parameters.
// Keep the same SQL transaction, connection and commit/rollback owner.
// Only explicitly direct PostgreSQL satellites opt in. Transaction poolers
// and non-ledger queries must retain the gateway's usual simple protocol.
type directLedgerTx struct{ gorm.Tx }

func ledgerStatementArgs(query string, args []any) []any {
	// An additive migration can change the shape of a wildcard result
	// while an older gateway is still draining on the same database.
	if len(args) == 0 || strings.HasPrefix(query, "SELECT *") || strings.Contains(query, "RETURNING *") {
		return args
	}
	bound := make([]any, len(args)+1)
	bound[0] = pgx.QueryExecModeCacheStatement
	copy(bound[1:], args)
	return bound
}

func (tx *directLedgerTx) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return tx.Tx.ExecContext(ctx, query, ledgerStatementArgs(query, args)...)
}

func (tx *directLedgerTx) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	return tx.Tx.QueryContext(ctx, query, ledgerStatementArgs(query, args)...)
}

func (tx *directLedgerTx) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	return tx.Tx.QueryRowContext(ctx, query, ledgerStatementArgs(query, args)...)
}

func ledgerTransaction(ctx context.Context, fn func(*gorm.DB) error) error {
	defer ledgerstats.ObserveTransaction(time.Now())
	db := DB.WithContext(ctx)
	if !common.UsingMainDatabase(common.DatabaseTypePostgreSQL) || !common.IsSatellite() || os.Getenv("SATELLITE_DIRECT_PG_LEDGER_CACHE") != "true" {
		return db.Transaction(fn)
	}
	return db.Transaction(func(tx *gorm.DB) error {
		if conn, ok := tx.Statement.ConnPool.(gorm.Tx); ok {
			// Clone GORM's statement before setting a transaction-local mode.
			tx = tx.Session(&gorm.Session{Context: ctx, NewDB: true})
			tx.Statement.ConnPool = &directLedgerTx{Tx: conn}
		}
		return fn(tx)
	})
}

// RequestSettlementEnabled only opts new sessions in; recovery is independent.
func RequestSettlementEnabled() bool { return os.Getenv("REQUEST_SETTLEMENT_ENABLED") == "true" }

func InitRequestSettlementStore() error {
	if common.UsingMainDatabase(common.DatabaseTypeMySQL) {
		if err := DB.AutoMigrate(&requestSettlementMySQL{}); err != nil {
			return err
		}
	} else if err := DB.AutoMigrate(&RequestSettlement{}); err != nil {
		return err
	}
	if err := DB.AutoMigrate(&RequestRealtimeReceipt{}); err != nil {
		return err
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil
	}
	if err := DB.AutoMigrate(&SatelliteLogReceipt{}); err != nil {
		return err
	}
	if err := LOG_DB.AutoMigrate(&SatelliteLogReceipt{}); err != nil {
		return err
	}
	requestSettlementStoreReady.Store(true)
	return nil
}

// ReserveRequestSettlement commits wallet/subscription and token reservations
// with their identity. It never enters the process-local quota batch queue.
func ReserveRequestSettlement(ctx context.Context, spec RequestReservation) (*RequestSettlement, error) {
	if spec.RequestID == "" || len(spec.RequestID) > 64 || spec.UserID <= 0 || spec.TokenID < 0 || spec.Target < 0 || spec.Target > common.MaxQuota || spec.StartedAt <= 0 || !spec.Realtime && spec.RealtimeOwnerConfirmed {
		return nil, errors.New("invalid request reservation")
	}
	if spec.Funding != "wallet" && spec.Funding != "subscription" && spec.Funding != "free_allowance" {
		return nil, errors.New("invalid request funding source")
	}
	var row RequestSettlement
	var walletDelta, tokenDelta int64
	var tokenKey string
	var rejectedBeforeCommit bool
	daily := DailyQuotaOperation{RequestID: spec.RequestID, UserID: spec.UserID, ChannelID: spec.ChannelID, StartedAt: spec.StartedAt, Action: "reserve", Revision: 1, Amount: int64(spec.Target)}
	reserve := func(tx *gorm.DB) (reservationErr error) {
		defer func() { rejectedBeforeCommit = reservationErr != nil }()
		initial := RequestSettlement{RequestID: spec.RequestID, UserID: spec.UserID, TokenID: spec.TokenID, Funding: spec.Funding, ModelName: spec.ModelName, StartedAt: spec.StartedAt, CreatedAt: common.GetTimestamp(), State: "reserved", Realtime: spec.Realtime, RealtimeOwnerConfirmed: spec.RealtimeOwnerConfirmed}
		// The first ordinary wallet reservation has no funding-dependent
		// fields. Insert its final shape once; every check below still runs
		// before commit and a failed check rolls the identity back too.
		directWallet := spec.Funding == "wallet" && !spec.Realtime && common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL)
		if directWallet {
			initial.ReservedQuota, initial.WalletReserved = spec.Target, int64(spec.Target)
			if spec.TokenID > 0 {
				initial.TokenReserved = spec.Target
			}
		}
		created := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&initial)
		if created.Error != nil {
			return created.Error
		}
		if created.RowsAffected == 1 && common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
			// Our own INSERT already owns this new identity until commit.
			// Conflicts, including a lost commit acknowledgement, always
			// take the fenced read below and check the durable owner.
			row = initial
		} else {
			// A conditional write fences SQLite too; row locks alone are unavailable there.
			if err := tx.Model(&RequestSettlement{}).Where("request_id = ?", spec.RequestID).Update("request_id", spec.RequestID).Error; err != nil {
				return err
			}
			if err := tx.First(&row, "request_id = ?", spec.RequestID).Error; err != nil {
				return err
			}
		}
		if row.UserID != spec.UserID || row.TokenID != spec.TokenID || row.Funding != spec.Funding || row.ModelName != spec.ModelName || row.StartedAt != spec.StartedAt || row.Realtime != spec.Realtime || row.RealtimeOwnerConfirmed != spec.RealtimeOwnerConfirmed {
			return ErrRequestSettlementConflict
		}
		if row.State != "reserved" || row.RealtimeSequence > 0 {
			return errors.New("request already has a terminal settlement")
		}
		if created.RowsAffected == 0 && spec.Target <= row.ReservedQuota && (spec.Funding != "subscription" || row.SubscriptionID > 0) && (spec.Funding != "free_allowance" || row.SubscriptionID > 0) {
			return nil
		}
		var user User
		lockStart := time.Now()
		lockErr := lockForUpdate(tx).Select("id", "quota", "used_quota", "request_count", "daily_quota_limit", "daily_quota_revision").First(&user, spec.UserID).Error
		ledgerstats.ObserveLock(lockStart)
		if lockErr != nil {
			return lockErr
		}
		if spec.DailyQuota {
			if err := stageDailyAdmission(tx, daily, &user); err != nil {
				return err
			}
		}
		before := SatelliteAccountingAnchor{Entity: "user", EntityID: user.Id, Quota: int64(user.Quota), UsedQuota: int64(user.UsedQuota), RequestCount: int64(user.RequestCount), Acknowledged: SatelliteAccountingDelta{Entity: "user", EntityID: user.Id}}
		delta := int64(spec.Target - row.ReservedQuota)
		if directWallet && created.RowsAffected == 1 {
			delta = int64(spec.Target)
		}
		switch spec.Funding {
		case "wallet":
			if spec.RequireQuota && before.Quota < delta {
				return ErrRequestWalletInsufficient
			}
			walletDelta = -delta
			if err := applyRequestAccountingDelta(tx, before, walletDelta, 0, 0); err != nil {
				return err
			}
			row.WalletReserved = int64(spec.Target)
		case "subscription":
			if row.SubscriptionID == 0 {
				result, err := preConsumeUserSubscriptionTx(tx, spec.RequestID, spec.UserID, int64(spec.Target))
				if err != nil {
					return err
				}
				row.SubscriptionID = result.UserSubscriptionId
			} else if err := postConsumeRequestSubscriptionTx(tx, row.SubscriptionID, spec.RequestID, delta); err != nil {
				return err
			}
		case "free_allowance":
			result, err := updateRequestFreeAllowanceTx(tx, spec.RequestID, spec.UserID, spec.ModelName, int64(spec.Target), "reserve", nil)
			if err != nil {
				return err
			}
			walletDelta = row.WalletReserved - result.WalletQuota
			row.SubscriptionID, row.WalletReserved, row.FreeReserved = result.SubscriptionID, result.WalletQuota, result.FreeQuota
		}
		if spec.TokenID > 0 {
			var token Token
			if err := lockForUpdate(tx).Select("id", "user_id", "key", "remain_quota", "used_quota", "unlimited_quota").First(&token, spec.TokenID).Error; err != nil || token.UserId != spec.UserID {
				return errors.Join(err, ErrRequestSettlementConflict)
			}
			before := SatelliteAccountingAnchor{Entity: "token", EntityID: token.Id, Quota: int64(token.RemainQuota), UsedQuota: int64(token.UsedQuota), Acknowledged: SatelliteAccountingDelta{Entity: "token", EntityID: token.Id}}
			if !token.UnlimitedQuota && (before.Quota < delta || created.RowsAffected > 0 && before.Quota <= 0) {
				return ErrRequestTokenInsufficient
			}
			tokenKey, tokenDelta = token.Key, -delta
			if err := applyRequestAccountingDelta(tx, before, tokenDelta, delta, 0); err != nil {
				return err
			}
			row.TokenReserved = spec.Target
		}
		if directWallet && created.RowsAffected == 1 {
			return nil
		}
		if row.SubscriptionID > 0 {
			var sub UserSubscription
			if err := tx.Select("id", "amount_total", "amount_used", "allow_wallet_overflow").First(&sub, row.SubscriptionID).Error; err != nil {
				return err
			}
			row.SubscriptionTotal, row.SubscriptionUsed = sub.AmountTotal, sub.AmountUsed
			if created.RowsAffected > 0 && row.Realtime && row.Funding == "free_allowance" {
				row.RealtimeFreeWalletOverflow = sub.AllowWalletOverflow
			}
		}
		row.ReservedQuota = spec.Target
		if row.Realtime {
			row.InitialReservedQuota, row.InitialTokenReserved = row.ReservedQuota, row.TokenReserved
			row.InitialWalletReserved, row.InitialFreeReserved = row.WalletReserved, row.FreeReserved
		}
		return tx.Model(&row).Select("subscription_id", "reserved_quota", "token_reserved", "wallet_reserved", "free_reserved", "subscription_total", "subscription_used", "initial_reserved_quota", "initial_token_reserved", "initial_wallet_reserved", "initial_free_reserved", "realtime_free_wallet_overflow").Updates(&row).Error
	}
	var err error
	if spec.DailyQuota {
		err = dailyAdmissionTransaction(ctx, daily, !spec.ConfirmReservation, spec.LedgerQueueWait, reserve)
	} else {
		err = accountLedgerTransaction(ctx, spec.UserID, reserve)
	}
	if err != nil {
		if spec.Realtime && rejectedBeforeCommit {
			return nil, &requestReservationRejectedError{cause: err}
		}
		return nil, err
	}
	syncRequestQuotaCache(spec.UserID, spec.TokenID, tokenKey, walletDelta, tokenDelta)
	return &row, nil
}

// StageRequestSettlement freezes the log and amount before changing funds.
// The caller retains exactly this payload across an ambiguous INSERT/COMMIT.
func StageRequestSettlement(ctx context.Context, requestID string, payload RequestSettlementPayload) error {
	if payload.Version == 2 {
		intent, err := NewRequestSettlementIntent(requestID, payload)
		if err != nil {
			return err
		}
		return StageRequestSettlementIntent(ctx, intent, payload.Log)
	}
	return stageRequestSettlement(ctx, requestID, payload, "")
}

func stageRequestSettlement(ctx context.Context, requestID string, payload RequestSettlementPayload, logPayload string) error {
	if !validRequestSettlementVersion(payload) || payload.Actual < 0 || payload.Actual > common.MaxQuota || payload.ChannelID < 0 || payload.RealtimeSequence < 0 || payload.RealtimeSequence > common.MaxWalletQuota || payload.Refund && (payload.Actual != 0 || payload.CountUsage || payload.Log != nil) {
		return errors.New("invalid request settlement payload")
	}
	if payload.Log != nil {
		if payload.Log.Quota != payload.Actual || payload.Log.RequestId != requestID || payload.Log.Type != LogTypeConsume || payload.Log.Id != 0 {
			return ErrRequestSettlementConflict
		}
	}
	encoded, err := common.Marshal(payload)
	if err != nil {
		return err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(encoded))
	return ledgerTransaction(ctx, func(tx *gorm.DB) error {
		var row RequestSettlement
		claim := tx.Model(&row).Where("request_id = ? AND state = ?", requestID, "reserved")
		returning := common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL)
		if returning {
			claim = claim.Clauses(clause.Returning{Columns: []clause.Column{
				{Name: "user_id"}, {Name: "token_id"}, {Name: "payload_hash"}, {Name: "realtime"}, {Name: "realtime_sequence"},
			}})
		}
		claimed := claim.Updates(map[string]any{"state": "pending", "payload": string(encoded), "payload_hash": hash, "actual_quota": payload.Actual, "log_payload": logPayload})
		if claimed.Error != nil {
			return claimed.Error
		}
		if !returning || claimed.RowsAffected == 0 {
			// A lost commit acknowledgement must still verify the existing owner.
			row = RequestSettlement{}
			if err := tx.First(&row, "request_id = ?", requestID).Error; err != nil {
				return err
			}
		}
		if row.PayloadHash != hash || payload.Log != nil && (payload.Log.UserId != row.UserID || payload.Log.TokenId != row.TokenID) {
			return ErrRequestSettlementConflict
		}
		if payload.Version == 2 && row.Realtime || !row.Realtime && payload.RealtimeSequence != 0 || row.Realtime && (payload.RealtimeSequence < row.RealtimeSequence || payload.Refund && payload.RealtimeSequence > 0) {
			return ErrRequestSettlementConflict
		}
		return nil
	})
}

// requestSettlementLogOther isolates optional observations from the durable
// financial record. Valid, ordinary-sized metadata keeps its existing shape.
// The fallback preserves billing facts and links, never request bodies or
// arbitrary plugin diagnostics. Its values are independently encoded so a bad
// optional value cannot erase a valid cost or usage snapshot.
func requestSettlementLogOther(other *LogOther, contentTruncated bool) string {
	encoded, err := common.Marshal(other.toMap())
	if err == nil && len(encoded) <= 128<<10 && !contentTruncated {
		return string(encoded)
	}
	reason := "size_limit"
	if err != nil {
		reason = "encoding_error"
	}
	if other == nil {
		other = NewLogOther()
	}
	kept := make(map[string]json.RawMessage)
	admin := make(map[string]json.RawMessage)
	root := make(map[string]json.RawMessage)
	var unavailable []string
	for _, scope := range []struct {
		name   string
		values map[string]any
		keys   []string
		output map[string]json.RawMessage
	}{
		{"", other.public, []string{
			"model_ratio", "group_ratio", "completion_ratio", "cache_tokens", "cache_ratio", "model_price", "user_group_ratio",
			"billing_source", "billing_preference", "free_quota", "wallet_quota_deducted", "subscription_id", "subscription_pre_consumed",
			"subscription_post_delta", "subscription_plan_id", "subscription_plan_title", "subscription_total", "subscription_used", "subscription_remain", "subscription_consumed",
			"usage_semantic", "cached_tokens_details", "cache_creation_tokens", "cache_creation_ratio", "cache_creation_tokens_5m", "cache_creation_ratio_5m",
			"cache_creation_tokens_1h", "cache_creation_ratio_1h", "cache_creation_tokens_12h", "cache_creation_ratio_12h", "cache_write_tokens", "input_tokens_total",
			"audio", "audio_ratio", "audio_completion_ratio", "audio_input", "audio_output", "text_input", "text_output",
			"audio_input_seperate_price", "audio_input_token_count", "audio_input_price", "image", "image_ratio", "image_output", "image_cache_tokens", "image_count",
			"billing_mode", "billing_quota_per_unit", "expr_b64", "billing_tokens", "matched_tier", "billing_unit", "fixed_price", "request_rules",
			"metered_usage", "metered_usage_estimated", "metered_usage_basis", "metered_usage_engine", "tool_surcharges", "reasoning_tokens", "client_tool", "frt",
		}, kept},
		{"admin_info.", other.adminInfo, []string{"cost", "cost_unconfirmed", "quota_saturation", "billing_model", "sub2api_billing", "official_usage_key_identity", "upstream_usage_verified", "is_multi_key", "multi_key_index", "local_count_tokens", "trace_id", "key_routing"}, admin},
		{"root_info.", other.rootInfo, []string{"node_name", "ingress_host", "ingress_name", "node_display_name"}, root},
	} {
		for _, key := range scope.keys {
			value, exists := scope.values[key]
			if !exists {
				continue
			}
			raw, encodeErr := common.Marshal(value)
			if encodeErr != nil {
				unavailable = append(unavailable, scope.name+key)
				scope.output[key] = json.RawMessage("null")
				continue
			}
			scope.output[key] = raw
		}
	}
	if status, ok := other.public["stream_status"].(map[string]any); ok {
		terminal := make(map[string]string)
		for _, key := range []string{"status", "end_reason", "response_status"} {
			if value, ok := status[key].(string); ok && len(value) <= 128 {
				terminal[key] = value
			}
		}
		kept["stream_status"], _ = common.Marshal(terminal)
	}
	admin["request_settlement_metadata_truncated"] = json.RawMessage("true")
	admin["request_settlement_metadata_reason"], _ = common.Marshal(reason)
	if contentTruncated {
		admin["content_truncated"] = json.RawMessage("true")
	}
	if len(unavailable) > 0 {
		admin["request_settlement_metadata_unavailable"], _ = common.Marshal(unavailable)
		admin["cost_unconfirmed"] = json.RawMessage("true")
	}
	// All remaining values are valid JSON produced above; these maps contain
	// neither arbitrary values nor custom encoders.
	kept["admin_info"], _ = common.Marshal(admin)
	if len(root) > 0 {
		kept["root_info"], _ = common.Marshal(root)
	}
	encoded, _ = common.Marshal(kept)
	return string(encoded)
}

func ApplyRequestSettlement(ctx context.Context, requestID string) (*RequestSettlement, error) {
	return ApplyUserRequestSettlement(ctx, requestID, 0)
}

// ApplyUserRequestSettlement uses a known owner to queue before acquiring a
// connection. Always recheck it against the durable request inside the claim.
// Recovery callers with only a request ID still use the original SQL path.
func ApplyUserRequestSettlement(ctx context.Context, requestID string, userID int) (*RequestSettlement, error) {
	var row RequestSettlement
	var walletDelta, tokenDelta int64
	var tokenKey string
	err := accountLedgerTransaction(ctx, userID, func(tx *gorm.DB) error {
		update := tx.Model(&row).Where("request_id = ? AND state = ?", requestID, "pending")
		returning := common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL)
		if returning {
			update = update.Clauses(clause.Returning{})
		}
		claim := update.Update("state", "settled")
		if claim.Error != nil {
			return claim.Error
		}
		if !returning || claim.RowsAffected == 0 {
			row = RequestSettlement{}
			if err := tx.First(&row, "request_id = ?", requestID).Error; err != nil {
				return err
			}
		}
		if userID != 0 && row.UserID != userID {
			return ErrRequestSettlementConflict
		}
		if claim.RowsAffected == 0 && row.State != "settled" {
			return errors.New("request terminal intent is not durable")
		}
		if claim.RowsAffected == 0 && row.LogDelivered && row.Payload == "" {
			return nil
		}
		if fmt.Sprintf("%x", sha256.Sum256([]byte(row.Payload))) != row.PayloadHash {
			return errors.New("request settlement checksum mismatch")
		}
		var payload RequestSettlementPayload
		if err := common.UnmarshalJsonStr(row.Payload, &payload); err != nil {
			return err
		}
		if !validRequestSettlementVersion(payload) || payload.Actual != row.ActualQuota || payload.Version == 2 && row.Realtime {
			return ErrRequestSettlementConflict
		}
		if claim.RowsAffected == 0 {
			return nil
		}
		// The durable parent owns the final amount, including a zero-cost
		// completion, independently of its usage provenance.
		ordinaryTerminal := !row.Realtime && !payload.Refund
		if row.Realtime {
			if row.RealtimeSequence < payload.RealtimeSequence {
				return ErrRequestRealtimePending
			}
			if row.RealtimeSequence != payload.RealtimeSequence || payload.Refund && row.RealtimeSequence > 0 {
				return ErrRequestSettlementConflict
			}
		}
		lockStart := time.Now()
		before, _, err := satelliteAccountingEntity(tx, "user", row.UserID, true)
		ledgerstats.ObserveLock(lockStart)
		if err != nil {
			return err
		}
		delta := int64(row.ActualQuota - row.ReservedQuota)
		row.WalletQuota = int64(row.ActualQuota)
		switch row.Funding {
		case "wallet":
			walletDelta = -delta
		case "subscription":
			row.WalletQuota = 0
			if row.Realtime && row.RealtimeSequence > 0 {
				if _, err := applyRequestRealtimeFundingTx(tx, &row, row.ActualQuota, true); err != nil {
					return err
				}
			} else if ordinaryTerminal {
				if err := postConsumeTerminalRequestSubscriptionTx(tx, &row); err != nil {
					return err
				}
			} else if err := postConsumeRequestSubscriptionTx(tx, row.SubscriptionID, requestID, delta); err != nil {
				return err
			}
		case "free_allowance":
			if row.Realtime && row.RealtimeSequence > 0 {
				walletDelta, err = applyRequestRealtimeFundingTx(tx, &row, row.ActualQuota, true)
				if err != nil {
					return err
				}
			} else {
				action := "settle"
				if payload.Refund {
					action = "refund"
				}
				var terminalParent *RequestSettlement
				if ordinaryTerminal {
					terminalParent = &row
				}
				result, err := updateRequestFreeAllowanceTx(tx, requestID, row.UserID, row.ModelName, int64(row.ActualQuota), action, terminalParent)
				if err != nil {
					return err
				}
				if ordinaryTerminal && result.SubscriptionID != row.SubscriptionID {
					return ErrRequestSettlementConflict
				}
				row.WalletQuota, row.FreeQuota = result.WalletQuota, result.FreeQuota
				walletDelta = row.WalletReserved - row.WalletQuota
			}
			// The gift helper already changed the wallet and its satellite journal.
			before, _, err = satelliteAccountingEntity(tx, "user", row.UserID, true)
			if err != nil {
				return err
			}
		default:
			return errors.New("invalid request funding source")
		}
		used, requests := int64(0), int64(0)
		if payload.CountUsage {
			used, requests = int64(row.ActualQuota), 1
		}
		userDelta := walletDelta
		if row.Funding == "free_allowance" {
			userDelta = 0
		}
		if err := applyRequestAccountingDelta(tx, before, userDelta, used, requests); err != nil {
			return err
		}
		if row.TokenID > 0 {
			before, key, err := satelliteAccountingEntity(tx, "token", row.TokenID, true)
			if err != nil {
				return err
			}
			tokenKey, tokenDelta = key, int64(row.TokenReserved-row.ActualQuota)
			if err := applyRequestAccountingDelta(tx, before, tokenDelta, -tokenDelta, 0); err != nil {
				return err
			}
		}
		if payload.DailyQuota {
			action := "settle"
			if payload.Refund {
				action = "release"
			}
			op := DailyQuotaOperation{RequestID: requestID, UserID: row.UserID, ChannelID: payload.ChannelID, StartedAt: row.StartedAt, Revision: 1, Action: action, Amount: int64(row.ActualQuota)}
			if _, err := stageDailyQuotaWithAccount(tx, op, &before); err != nil {
				return err
			}
		}
		if row.SubscriptionID > 0 {
			var sub UserSubscription
			query := tx
			if ordinaryTerminal {
				query = lockForUpdate(tx)
			}
			if err := query.Select("id", "amount_total", "amount_used").First(&sub, row.SubscriptionID).Error; err != nil {
				return err
			}
			row.SubscriptionTotal, row.SubscriptionUsed = sub.AmountTotal, sub.AmountUsed
		}
		if err := tx.Model(&row).Select("wallet_quota", "free_quota", "subscription_total", "subscription_used").Updates(&row).Error; err != nil {
			return err
		}
		// The channel is shared by different accounts. Take its row lock
		// last, after the account-specific daily ledger and funding work.
		if payload.CountUsage && payload.ChannelID > 0 {
			before, _, err := satelliteAccountingEntity(tx, "channel", payload.ChannelID, true)
			if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return err
			}
			if err == nil {
				if err := applyRequestAccountingDelta(tx, before, 0, used, 0); err != nil {
					return err
				}
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	syncRequestQuotaCache(row.UserID, row.TokenID, tokenKey, walletDelta, tokenDelta)
	return &row, nil
}

// Cache changes are projections of a known successful commit, never a reason
// to replay money. Unknown COMMIT outcomes are resolved by the SQL receipt.
// Primary caches retain deltas while legacy batch reservations can still exist.
func syncRequestQuotaCache(userID, tokenID int, tokenKey string, walletDelta, tokenDelta int64) {
	if !common.RedisEnabled {
		return
	}
	if common.IsSatellite() {
		// A cache refill may already include this SQL commit. Match the existing
		// satellite writers instead of applying the same money delta twice.
		if walletDelta != 0 {
			invalidateSatelliteAccountingCache("user", userID, "")
		}
		if tokenID > 0 && tokenDelta != 0 && tokenKey != "" {
			invalidateSatelliteAccountingCache("token", tokenID, tokenKey)
		}
		return
	}
	if walletDelta != 0 {
		if _, err := cacheApplyUserQuotaDelta(userID, walletDelta); err != nil {
			common.SysError("request wallet committed; quota cache projection failed")
		}
	}
	if tokenID > 0 && tokenDelta != 0 && tokenKey != "" {
		if _, err := cacheApplyTokenQuotaDelta(tokenID, tokenKey, tokenDelta); err != nil {
			common.SysError("request token committed; quota cache projection failed")
		}
	}
}

func postConsumeRequestSubscriptionTx(tx *gorm.DB, subscriptionID int, requestID string, delta int64) error {
	var sub UserSubscription
	if err := lockForUpdate(tx).First(&sub, subscriptionID).Error; err != nil {
		return err
	}
	var reservation SubscriptionPreConsumeRecord
	if err := tx.Where("request_id = ? AND user_subscription_id = ?", requestID, subscriptionID).First(&reservation).Error; err != nil {
		return err
	}
	if reservation.FreeAllowance || reservation.Status == "refunded" || reservation.PeriodGeneration > sub.ResetGeneration {
		return ErrRequestSettlementConflict
	}
	// The request belongs to its reserved period. A late completion must not
	// subtract from, or consume the allowance of, the next reset generation.
	return applySatelliteSubscriptionDelta(tx, &sub, reservation.PeriodGeneration, delta)
}

// The existing parent settlement owns this terminal transaction. Its committed
// reservation includes any extra pre-submit funding; the initial grant record
// alone cannot supply that cumulative baseline.
func postConsumeTerminalRequestSubscriptionTx(tx *gorm.DB, row *RequestSettlement) error {
	if row.Realtime || row.Funding != "subscription" || row.ActualQuota < 0 || row.ActualQuota > common.MaxQuota || row.ReservedQuota < 0 || row.ReservedQuota > common.MaxQuota {
		return ErrRequestSettlementConflict
	}
	var sub UserSubscription
	if err := lockForUpdate(tx).First(&sub, row.SubscriptionID).Error; err != nil {
		return err
	}
	var reservation SubscriptionPreConsumeRecord
	if err := lockForUpdate(tx).Where("request_id = ? AND user_subscription_id = ?", row.RequestID, row.SubscriptionID).First(&reservation).Error; err != nil {
		return err
	}
	if reservation.FreeAllowance || sub.FreeAllowance || reservation.UserId != row.UserID || sub.UserId != row.UserID || reservation.Status != "consumed" || reservation.PreConsumed < 0 || reservation.PreConsumed > int64(row.ReservedQuota) || reservation.PeriodGeneration < 0 || reservation.PeriodGeneration > sub.ResetGeneration || sub.AmountUsed < 0 {
		return ErrRequestSettlementConflict
	}
	before := SatelliteAccountingAnchor{Entity: "subscription", EntityID: sub.Id, Generation: reservation.PeriodGeneration, UsedQuota: sub.AmountUsed}
	delta := int64(row.ActualQuota) - int64(row.ReservedQuota)
	if reservation.PeriodGeneration == sub.ResetGeneration {
		used, err := satelliteAccountingAdd(sub.AmountUsed, delta)
		if err != nil {
			return err
		}
		used = max(used, 0)
		delta = used - sub.AmountUsed
		if err := tx.Model(&UserSubscription{}).Where("id = ? AND reset_generation = ?", sub.Id, reservation.PeriodGeneration).Update("amount_used", used).Error; err != nil {
			return err
		}
	}
	return recordSatelliteAccountingMutation(tx, before, 0, delta, 0)
}

type RequestSettlementCursor struct {
	After   string
	Through string
}

// A fixed upper bound makes each recovery round finish despite new arrivals.
func PendingRequestSettlements(ctx context.Context, cursor RequestSettlementCursor, limit int) ([]RequestSettlement, RequestSettlementCursor, error) {
	if !requestSettlementStoreReady.Load() {
		return nil, cursor, nil
	}
	if cursor.Through == "" {
		var latest RequestSettlement
		if err := DB.WithContext(ctx).Select("request_id").Order("request_id DESC").Limit(1).Find(&latest).Error; err != nil {
			return nil, cursor, err
		}
		if latest.RequestID == "" {
			return nil, RequestSettlementCursor{}, nil
		}
		cursor.Through = latest.RequestID
	}
	var rows []RequestSettlement
	query := DB.WithContext(ctx).Select("request_id", "state", "user_id").Where("state = ? OR (state = ? AND log_delivered = ?)", "pending", "settled", false).Where("request_id <= ?", cursor.Through)
	if cursor.After != "" {
		query = query.Where("request_id > ?", cursor.After)
	}
	err := query.Order("request_id").Limit(min(max(limit, 1), 64)).Find(&rows).Error
	return rows, cursor, err
}

func DeliverRequestSettlementLog(ctx context.Context, requestID string) error {
	var row RequestSettlement
	if err := DB.WithContext(ctx).First(&row, "request_id = ?", requestID).Error; err != nil {
		return err
	}
	if row.LogDelivered {
		return nil
	}
	if row.State != "settled" {
		return errors.New("request settlement is pending")
	}
	if fmt.Sprintf("%x", sha256.Sum256([]byte(row.Payload))) != row.PayloadHash {
		return errors.New("request settlement checksum mismatch")
	}
	var payload RequestSettlementPayload
	if err := common.UnmarshalJsonStr(row.Payload, &payload); err != nil {
		return err
	}
	if !validRequestSettlementVersion(payload) || payload.Actual != row.ActualQuota || payload.Version == 2 && row.Realtime {
		return ErrRequestSettlementConflict
	}
	log := payload.Log
	if row.LogPayload != "" {
		var enhanced Log
		if common.UnmarshalJsonStr(row.LogPayload, &enhanced) == nil && requestIntentLogMatches(row.RequestID, payload, &enhanced, row.PayloadHash) {
			log = &enhanced
		} else {
			common.SysError(common.LogText("Request settlement diagnostic log rejected; financial log retained: %s", requestID))
		}
	}
	if log != nil {
		if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
			return errors.New("request settlement log requires transactional storage")
		}
		ensureLogNodeName(log, common.NodeName)
		if payload.DailyQuota {
			log.DailyQuotaRecorded = true
			log.DailyQuotaOperationID, log.DailyQuotaStartedAt, log.DailyQuotaAction = requestID, row.StartedAt, "settle"
		}
		if row.Funding == "subscription" || row.Funding == "free_allowance" {
			var other map[string]any
			if log.Other != "" {
				if err := common.UnmarshalJsonStr(log.Other, &other); err != nil {
					return err
				}
			}
			if other == nil {
				other = make(map[string]any)
			}
			consumed, reserved := int64(row.ActualQuota), int64(row.ReservedQuota)
			if row.Funding == "free_allowance" {
				consumed, reserved = row.FreeQuota, row.FreeReserved
			}
			if row.Realtime {
				reserved = int64(row.InitialReservedQuota)
				if row.Funding == "free_allowance" {
					reserved = row.InitialFreeReserved
				}
			}
			other["billing_source"], other["subscription_id"] = row.Funding, row.SubscriptionID
			other["subscription_consumed"], other["subscription_pre_consumed"] = consumed, reserved
			other["subscription_post_delta"], other["wallet_quota_deducted"] = consumed-reserved, row.WalletQuota
			other["subscription_total"], other["subscription_used"] = row.SubscriptionTotal, row.SubscriptionUsed
			other["subscription_remain"] = max(row.SubscriptionTotal-row.SubscriptionUsed, 0)
			other["free_quota"] = row.FreeQuota
			if admin, ok := other["admin_info"].(map[string]any); ok {
				if cost, ok := admin["cost"].(map[string]any); ok {
					if amount, ok := cost["cost_quota"].(float64); ok && amount >= 0 && amount <= common.MaxQuota {
						revenue := int64(row.ActualQuota) - row.FreeQuota
						cost["revenue_quota"], cost["free_quota"] = revenue, row.FreeQuota
						cost["profit_quota"] = decimal.NewFromInt(revenue).Sub(decimal.NewFromFloat(amount)).InexactFloat64()
					}
				}
			}
			encoded, err := common.Marshal(other)
			if err != nil {
				return err
			}
			log.Other = string(encoded)
		}
		err := LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			receipt := SatelliteLogReceipt{SourceNode: "request-settlement", Kind: "request_settle", SourceID: requestID, PayloadHash: row.PayloadHash, CreatedAt: log.CreatedAt}
			claim := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt)
			if claim.Error != nil {
				return claim.Error
			}
			if claim.RowsAffected == 0 {
				if err := tx.Where("source_node = ? AND kind = ? AND source_id = ?", receipt.SourceNode, receipt.Kind, receipt.SourceID).First(&receipt).Error; err != nil {
					return err
				}
				if receipt.PayloadHash != row.PayloadHash {
					return ErrRequestSettlementConflict
				}
				log.Id = receipt.TargetID
				return nil
			}
			if err := tx.Create(log).Error; err != nil {
				return err
			}
			if common.IsSatellite() {
				record := satelliteUsageLog{Log: *log, DailyQuotaRecorded: log.DailyQuotaRecorded, DailyQuotaOperationID: log.DailyQuotaOperationID, DailyQuotaStartedAt: log.DailyQuotaStartedAt, DailyQuotaAction: log.DailyQuotaAction}
				if err := queueSatelliteLogEvent(tx, "log", strconv.Itoa(log.Id), log.CreatedAt, record); err != nil {
					return err
				}
			}
			return tx.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", receipt.SourceNode, receipt.Kind, receipt.SourceID).Update("target_id", log.Id).Error
		})
		if err != nil {
			return err
		}
		if !common.IsSatellite() {
			if err := QueueSub2APIBill(ctx, log); err != nil {
				return err
			}
		}
	}
	if err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		if log != nil && !common.IsSatellite() {
			if err := projectSatelliteLogQuota(tx, "request-settlement", requestID, log); err != nil {
				return err
			}
		}
		return tx.Model(&RequestSettlement{}).Where("request_id = ? AND state = ?", requestID, "settled").Updates(map[string]any{"log_delivered": true, "payload": "", "log_payload": "", "realtime_payload": ""}).Error
	}); err != nil {
		return err
	}
	if log != nil {
		usageLiveFeed.committed(log)
	}
	return nil
}
