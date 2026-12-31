package model

import (
	"context"
	"database/sql"
	"errors"
	"math"
	"os"
	"strconv"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/ledgerstats"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var ErrDailyQuotaExceeded = errors.New("Daily billing limit exceeded")
var ErrDailyQuotaUserDeleted = errors.New("Daily billing user no longer exists")
var ErrDailyQuotaUnavailable = errors.New("Daily billing limit is unavailable")
var ErrDailyQuotaInitializing = errors.New("Daily usage is initializing; try again shortly")
var ErrAccountAdmissionBusy = errors.New("account ledger admission queue is busy")

// A primary stores the global ledger. A satellite stores its local ledger plus
// the last confirmed contribution from other nodes; wallets remain independent.
type UserDailyQuota struct {
	UserID           int   `gorm:"primaryKey;autoIncrement:false"`
	Day              int64 `gorm:"primaryKey;autoIncrement:false"`
	Used             int64
	Reserved         int64
	Revision         int64
	ExternalUsed     int64
	ExternalReserved int64
	SnapshotRevision int64
	SyncedAt         int64
	SnapshotReady    bool
}

type DailyQuotaNodeUsage struct {
	NodeID   string `gorm:"primaryKey;type:varchar(64)"`
	UserID   int    `gorm:"primaryKey;autoIncrement:false"`
	Day      int64  `gorm:"primaryKey;autoIncrement:false"`
	Used     int64
	Reserved int64
}

type DailyQuotaRequest struct {
	ChannelID    int
	NodeID       string `gorm:"primaryKey;type:varchar(64)"`
	RequestID    string `gorm:"primaryKey;type:varchar(128)"`
	UserID       int    `gorm:"index:idx_daily_quota_user_day,priority:1"`
	Day          int64  `gorm:"index:idx_daily_quota_user_day,priority:2;index:idx_daily_quota_day"`
	Revision     int64
	Action       string `gorm:"type:varchar(16)"`
	Amount       int64
	Reserved     int64
	Retain       bool
	NodeRevision int64
	NodeUsed     int64
	NodeReserved int64
}

type DailyQuotaOperation struct {
	RequestID string `json:"request_id"`
	UserID    int    `json:"user_id"`
	ChannelID int    `json:"channel_id,omitempty"`
	StartedAt int64  `json:"started_at"`
	Revision  int64  `json:"revision"`
	Action    string `json:"action"`
	Amount    int64  `json:"amount"`
	Retain    bool   `json:"retain,omitempty"`
}

type DailyQuotaResult struct {
	RequestID string `json:"request_id"`
	Revision  int64  `json:"revision"`
	ChannelID int    `json:"channel_id,omitempty"`
	Code      string `json:"code,omitempty"`
}

// One durable latest operation per request bounds retries and makes a delayed
// settlement/release supersede any previous operation from the same node.
type DailyQuotaOutbox struct {
	RequestID     string `gorm:"primaryKey;type:varchar(128)"`
	UserID        int
	ChannelID     int
	StartedAt     int64 `gorm:"index:idx_daily_quota_started_at"`
	Revision      int64
	Action        string `gorm:"type:varchar(16)"`
	Amount        int64
	Pending       bool `gorm:"index:idx_daily_quota_pending"`
	Retain        bool
	LocalRevision int64
}

type DailyQuotaHistoryState struct {
	NodeID          string `gorm:"primaryKey;type:varchar(64)"`
	ReadyDay        int64
	ConfigVersion   int64
	ProjectionReady bool
}

type DailyQuotaInitializationProgress struct {
	UpdatedAt        int64  `json:"updated_at"`
	Ready            bool   `json:"ready"`
	ProcessedCount   int64  `json:"processed_count"`
	RemainingCount   int64  `json:"remaining_count"`
	TotalCount       int64  `json:"total_count"`
	TotalCountAt     int64  `json:"total_count_at,omitempty"`
	PendingSyncCount int64  `json:"pending_sync_count"`
	SnapshotAt       int64  `json:"snapshot_at"`
	ErrorCode        string `json:"error_code,omitempty"`
}

// Called by background accounting, never admission or settlement. Counts come
// from durable markers so restarting the process cannot reset visible progress.
func GetSatelliteDailyQuotaProgress(ctx context.Context) (*DailyQuotaInitializationProgress, error) {
	return SampleSatelliteDailyQuotaProgress(ctx, nil)
}

// Once local accounting is ready, probe its two sparse queues at the normal
// heartbeat rate. Only the historical denominator has a slower cadence. A
// late unprojected entry must invalidate it before we report readiness.
func SampleSatelliteDailyQuotaProgress(ctx context.Context, previous *DailyQuotaInitializationProgress) (*DailyQuotaInitializationProgress, error) {
	progress := &DailyQuotaInitializationProgress{}
	now := time.Now().Unix()
	today := DailyQuotaDay(now)
	db := DB.WithContext(ctx)
	var state DailyQuotaHistoryState
	if err := db.Where("node_id = ?", DailyQuotaNodeID()).Find(&state).Error; err != nil {
		return nil, err
	}
	if state.ProjectionReady && previous != nil && previous.Ready && previous.ErrorCode == "" &&
		previous.TotalCountAt >= today && previous.TotalCountAt <= now && now-previous.TotalCountAt < 300 {
		var outstanding DailyQuotaOutbox
		// Match the sparse projection index even when there are no rows to find.
		probe := db.Select("request_id").Where("(local_revision < revision OR local_revision IS NULL) AND (started_at >= ? OR pending = ?)", today, true).
			Order("started_at, request_id").Limit(1).Find(&outstanding)
		if probe.Error != nil {
			return nil, probe.Error
		}
		if probe.RowsAffected == 0 {
			if err := db.Model(&DailyQuotaOutbox{}).Where("pending = ?", true).Count(&progress.PendingSyncCount).Error; err != nil {
				return nil, err
			}
			if progress.PendingSyncCount <= previous.TotalCount {
				progress.TotalCount, progress.TotalCountAt = previous.TotalCount, previous.TotalCountAt
			}
		}
	}
	if progress.TotalCountAt == 0 {
		if err := db.Model(&DailyQuotaOutbox{}).
			Where("started_at >= ? OR pending = ?", today, true).
			Select("COUNT(*) AS total_count, COALESCE(SUM(CASE WHEN local_revision < revision OR local_revision IS NULL THEN 1 ELSE 0 END), 0) AS remaining_count, COALESCE(SUM(CASE WHEN pending = ? THEN 1 ELSE 0 END), 0) AS pending_sync_count", true).
			Scan(progress).Error; err != nil {
			return nil, err
		}
		progress.TotalCountAt = now
	}
	if err := db.Model(&UserDailyQuota{}).Where("day = ?", today).
		Select("COALESCE(MAX(synced_at), 0)").Scan(&progress.SnapshotAt).Error; err != nil {
		return nil, err
	}
	progress.Ready = state.ProjectionReady && progress.RemainingCount == 0
	progress.ProcessedCount = progress.TotalCount - progress.RemainingCount
	progress.UpdatedAt = time.Now().Unix()
	return progress, nil
}

func DailyQuotaDay(timestamp int64) int64 { return (timestamp+8*3600)/86400*86400 - 8*3600 }

func DailyQuotaNodeID() string {
	if common.IsSatellite() {
		return common.SatelliteNodeID()
	}
	// Blue/green primary processes share one ledger; their display node names
	// must not create a second settlement identity after a process handover.
	return "primary"
}

// Only a fresh request can be rejected without taking the user row lock.
// One committed snapshot must cover the live limit, local + peer totals,
// projection readiness and absence of an existing reservation. This read
// never grants credit. Races on admission are resolved in the locked path.
func dailyQuotaWouldReject(db *gorm.DB, op DailyQuotaOperation) bool {
	day, node := DailyQuotaDay(op.StartedAt), DailyQuotaNodeID()
	ready := db.Model(&DailyQuotaHistoryState{}).Select("1").Where("node_id = ? AND projection_ready = ?", node, true)
	existing := db.Model(&DailyQuotaOutbox{}).Select("1").Where("request_id = ?", op.RequestID)
	recorded := db.Model(&DailyQuotaRequest{}).Select("1").Where("node_id = ? AND request_id = ?", node, op.RequestID)
	budget := db.Model(&UserDailyQuota{}).Select("1").Where("user_id = ? AND day = ?", op.UserID, day).
		Where("used + external_used >= daily_quota_limit OR used + external_used + reserved + external_reserved + ? > daily_quota_limit", op.Amount)
	var user User
	result := db.Select("id").Where("id = ? AND daily_quota_limit > 0", op.UserID).
		Where("EXISTS (?) AND EXISTS (?) AND NOT EXISTS (?) AND NOT EXISTS (?)", ready, budget, existing, recorded).
		Limit(1).Find(&user)
	return result.Error == nil && result.RowsAffected == 1
}

// AdmitDailyQuota bounds only NEW work. A retry, final charge or refund
// retains its full transaction deadline and cannot be rejected as a new call.
func AdmitDailyQuota(ctx context.Context, op DailyQuotaOperation, initial bool, priorWait time.Duration) error {
	return dailyAdmissionTransaction(ctx, op, initial, priorWait, func(tx *gorm.DB) error {
		var user User
		lockStart := time.Now()
		lockErr := lockForUpdate(tx).Select("id", "daily_quota_limit", "daily_quota_revision").First(&user, op.UserID).Error
		ledgerstats.ObserveLock(lockStart)
		if lockErr != nil {
			return lockErr
		}
		return stageDailyAdmission(tx, op, &user)
	})
}

func dailyAdmissionTransaction(ctx context.Context, op DailyQuotaOperation, initial bool, priorWait time.Duration, fn func(*gorm.DB) error) error {
	if op.Action != "reserve" && op.Action != "observe" {
		return ErrDailyQuotaUnavailable
	}
	if err := ValidateDailyQuotaOperation(op); err != nil {
		return err
	}
	wait := ctx
	if initial {
		var cancel context.CancelFunc
		// The two queue positions share a single waiting budget. Never cut
		// short a transaction once it owns its slot.
		wait, cancel = context.WithTimeoutCause(ctx, ledgerAdmissionTimeout-max(priorWait, 0), ErrAccountAdmissionBusy)
		defer cancel()
	}
	start := time.Now()
	leave, err := enterLedgerAccount(wait, op.UserID, initial)
	if initial {
		ledgerstats.ObserveQueue(max(priorWait, 0) + time.Since(start))
	}
	if err != nil {
		return context.Cause(wait)
	}
	defer leave()
	if initial && op.Action == "reserve" && dailyQuotaWouldReject(DB.WithContext(ctx), op) {
		return ErrDailyQuotaExceeded
	}
	if limit := UserChannelDailyLimit(op.UserID, op.ChannelID); initial && limit > 0 && channelQuotaWouldReject(DB.WithContext(ctx), op, limit) {
		return ErrChannelDailyQuotaExceeded
	}
	return ledgerTransaction(ctx, fn)
}

// Funding and budget admission use the same locked account. An error while
// writing either side must roll back the whole reservation.
func stageDailyAdmission(tx *gorm.DB, op DailyQuotaOperation, user *User) error {
	if user.DailyQuotaLimit <= 0 {
		op.Action = "observe"
	}
	_, err := stageDailyQuotaForLockedUser(tx, op, user)
	return err
}

// Backfills do not block admission. Once local projection is ready, a
// satellite can keep using its last confirmed external amount offline.
func dailyAdmissionReady(tx *gorm.DB, local bool, version int64) (bool, error) {
	if local {
		var state DailyQuotaHistoryState
		if err := tx.Where("node_id = ?", DailyQuotaNodeID()).Find(&state).Error; err != nil {
			return false, err
		}
		if common.IsSatellite() || state.ProjectionReady {
			return state.ProjectionReady, nil
		}
	}
	err := dailyQuotaReady(tx, DailyQuotaDay(time.Now().Unix()), version)
	if errors.Is(err, ErrDailyQuotaInitializing) {
		return false, nil
	}
	return err == nil, err
}

func dailyQuotaReady(tx *gorm.DB, day, version int64) error {
	nodes := []string{DailyQuotaNodeID()}
	var peers map[string]string
	if value := os.Getenv("SATELLITE_SYNC_NODES"); value != "" {
		if common.UnmarshalJsonStr(value, &peers) != nil {
			return ErrDailyQuotaUnavailable
		}
		for node := range peers {
			nodes = append(nodes, node)
		}
	}
	var count int64
	if err := tx.Model(&DailyQuotaHistoryState{}).Where("node_id IN ? AND ready_day >= ? AND config_version >= ?", nodes, day, version).Count(&count).Error; err != nil {
		return err
	}
	if count != int64(len(nodes)) {
		return ErrDailyQuotaInitializing
	}
	return nil
}

func ValidateDailyQuotaOperation(op DailyQuotaOperation) error {
	if op.RequestID == "" || len(op.RequestID) > 128 || op.UserID <= 0 || op.ChannelID < 0 || op.StartedAt <= 0 || op.StartedAt > time.Now().Unix()+90 || op.Revision <= 0 || op.Revision == math.MaxInt64 {
		return ErrDailyQuotaUnavailable
	}
	if op.Amount > common.MaxWalletQuota || op.Amount < -common.MaxWalletQuota {
		return ErrDailyQuotaUnavailable
	}
	switch op.Action {
	case "reserve", "observe", "settle", "release":
		if op.Amount < 0 || (op.Action == "release" && op.Amount != 0) {
			return ErrDailyQuotaUnavailable
		}
	case "history":
	default:
		return ErrDailyQuotaUnavailable
	}
	return nil
}

// The existing user row serializes creation of a new day's budget on every
// dialect, including simultaneous first requests from different nodes.
func ApplyDailyQuotaOperation(ctx context.Context, nodeID string, op DailyQuotaOperation, localAdmission ...bool) error {
	if nodeID == "" || len(nodeID) > 64 || ValidateDailyQuotaOperation(op) != nil {
		return ErrDailyQuotaUnavailable
	}
	return DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		return applyDailyQuotaOperation(tx, nodeID, op, len(localAdmission) > 0 && localAdmission[0], false)
	})
}

func applyDailyQuotaOperation(tx *gorm.DB, nodeID string, op DailyQuotaOperation, alreadyAdmitted, local bool) error {
	var user User
	if err := lockForUpdate(tx.Unscoped()).Select("id", "daily_quota_limit", "daily_quota_revision").First(&user, op.UserID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) && (op.Action != "reserve" || alreadyAdmitted) {
			return ErrDailyQuotaUserDeleted
		}
		return err
	}
	return applyDailyQuotaForLockedUser(tx, nodeID, op, &user, alreadyAdmitted, local)
}

// A new reservation and its outbox can be inserted in their final shape.
// Both are still uncommitted until the locked daily, channel and funding
// checks succeed. A conflicting identity always follows the replay path.
func (op DailyQuotaOperation) initialAdmission(user *User) bool {
	return (op.Action == "reserve" || op.Action == "observe" && user.DailyQuotaLimit == 0) && op.Revision == 1 && !op.Retain &&
		common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL) &&
		DailyQuotaDay(op.StartedAt) == DailyQuotaDay(time.Now().Unix())
}

// A successful initial insert leaves previous at revision zero so the
// existing budget checks and both aggregate updates still run exactly once.
// A conflict always reads the locked row, including the original owner's ACK.
func lockDailyQuotaRecord[T DailyQuotaRequest | DailyQuotaOutbox](tx *gorm.DB, previous, initial *T, action, predicate string, args ...any) (bool, error) {
	satellitePG := common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL)
	if satellitePG && (action == "settle" || action == "release") {
		return false, lockLedgerAggregate(tx, previous, predicate, args...)
	}
	insert := tx.Clauses(clause.OnConflict{DoNothing: true})
	returning := satellitePG && (action == "observe" || action == "reserve")
	row := previous
	if returning {
		insert = insert.Clauses(clause.Returning{})
		if initial != nil {
			fresh := *initial
			row = &fresh
		}
	}
	result := insert.Create(row)
	if result.Error != nil {
		return false, result.Error
	}
	if returning && result.RowsAffected == 1 {
		if initial != nil && *row != *initial {
			return false, ErrDailyQuotaUnavailable
		}
		return initial != nil, nil
	}
	return false, lockForUpdate(tx).Where(predicate, args...).First(previous).Error
}

// The caller must hold this user in this transaction, with the limit and
// revision loaded for admission. Settlement never re-evaluates the limit.
func applyDailyQuotaForLockedUser(tx *gorm.DB, nodeID string, op DailyQuotaOperation, user *User, alreadyAdmitted, local bool) error {
	if user == nil || user.Id != op.UserID {
		return ErrDailyQuotaUnavailable
	}
	day := DailyQuotaDay(op.StartedAt)
	var previous DailyQuotaRequest
	var insertedAdmission bool
	if day < DailyQuotaDay(time.Now().Unix())-30*86400 && !op.Retain {
		// Expired unknown identities remain ignored. A missing-row lock here
		// is safe because this branch never inserts that identity afterward.
		found := lockForUpdate(tx).Where("node_id = ? AND request_id = ?", nodeID, op.RequestID).Limit(1).Find(&previous)
		if found.Error != nil {
			return found.Error
		}
		if found.RowsAffected == 0 {
			return nil
		}
	} else {
		previous = DailyQuotaRequest{NodeID: nodeID, RequestID: op.RequestID, UserID: op.UserID, Day: day}
		var initial *DailyQuotaRequest
		if local && !alreadyAdmitted && op.initialAdmission(user) {
			initial = &DailyQuotaRequest{NodeID: nodeID, RequestID: op.RequestID, UserID: op.UserID, ChannelID: op.ChannelID, Day: day, Revision: 1,
				Action: op.Action, Amount: op.Amount, Reserved: op.Amount, NodeRevision: 1, NodeReserved: op.Amount}
		}
		var err error
		insertedAdmission, err = lockDailyQuotaRecord(tx, &previous, initial, op.Action, "node_id = ? AND request_id = ?", nodeID, op.RequestID)
		if err != nil {
			return err
		}
	}
	if previous.UserID != op.UserID || previous.Day != day {
		return ErrDailyQuotaUnavailable
	}
	if op.ChannelID == 0 {
		// Refunds and messages from an older writer may omit attribution.
		op.ChannelID = previous.ChannelID
	}
	// Revision zero exists only inside this transaction. Treat it as a new
	// operation; a zero-amount first reservation must still commit revision one.
	if previous.Revision > 0 {
		if previous.NodeRevision < previous.Revision {
			if err := projectDailyQuotaRequest(tx, previous); err != nil {
				return err
			}
		}
		if previous.Revision > op.Revision {
			return nil
		}
		if previous.Revision == op.Revision {
			if previous.Action != op.Action || previous.Amount != op.Amount || (previous.ChannelID != 0 && previous.ChannelID != op.ChannelID) {
				return ErrDailyQuotaUnavailable
			}
			if previous.ChannelID == 0 && op.ChannelID > 0 {
				// A rolling upgrade can resend an already committed revision
				// that an older receiver recorded without its channel.
				return attributeDailyChannel(tx, previous, op.ChannelID)
			}
			return nil
		}
		if (op.Action == "reserve" || op.Action == "observe") && previous.Action != "reserve" && previous.Action != "observe" {
			return ErrDailyQuotaUnavailable
		}
	}
	oldUsed := previous.Amount
	if previous.Action == "reserve" || previous.Action == "observe" {
		oldUsed = 0
	}
	used, reserved := op.Amount, int64(0)
	if op.Action == "reserve" || op.Action == "observe" {
		used, reserved = 0, op.Amount
	}
	usedDelta, reservedDelta := used-oldUsed, reserved-previous.Reserved
	// A cheaper or equal-price retry can move the entire reservation to
	// another channel without changing the user-wide amount. Both changes
	// share one transaction, including the rejection of the new channel.
	channelUsed, channelReserved := usedDelta, reservedDelta
	if previous.ChannelID != op.ChannelID {
		if previous.ChannelID != 0 {
			if previous.Action != "reserve" && previous.Action != "observe" {
				return ErrDailyQuotaUnavailable
			}
			if err := applyChannelDailyDelta(tx, nodeID, op.UserID, previous.ChannelID, day, -oldUsed, -previous.Reserved); err != nil {
				return err
			}
		}
		channelUsed, channelReserved = used, reserved
	}
	if err := applyDailyQuotaTotals(tx, nodeID, op, user, day, usedDelta, reservedDelta, channelUsed, channelReserved, local, alreadyAdmitted); err != nil {
		return err
	}
	if insertedAdmission {
		return nil
	}
	record := DailyQuotaRequest{NodeID: nodeID, RequestID: op.RequestID, UserID: op.UserID, ChannelID: op.ChannelID, Day: day, Revision: op.Revision, Action: op.Action, Amount: op.Amount, Reserved: reserved, Retain: op.Retain || previous.Retain, NodeRevision: op.Revision, NodeUsed: used, NodeReserved: reserved}
	return tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "node_id"}, {Name: "request_id"}}, DoUpdates: clause.AssignmentColumns([]string{"revision", "action", "channel_id", "amount", "reserved", "retain", "node_revision", "node_used", "node_reserved"})}).Create(&record).Error
}

// The request identity and user are locked. Enforce the daily cap on the
// current total, including other nodes, before advancing any projection.
func applyDailyQuotaTotals(tx *gorm.DB, nodeID string, op DailyQuotaOperation, user *User, day, usedDelta, reservedDelta, channelUsed, channelReserved int64, local, alreadyAdmitted bool) error {
	// A channel cap is independent of the global cap, including on accounts
	// which only observe their overall spend. Check it under the user lock
	// without forcing all such requests onto the slower two-budget path.
	enforce := !alreadyAdmitted && op.Action == "reserve" && user.DailyQuotaLimit > 0
	if !alreadyAdmitted && (op.Action == "reserve" || op.Action == "observe") {
		channelLimit := UserChannelDailyLimit(op.UserID, op.ChannelID)
		if enforce || channelLimit > 0 {
			ready, err := dailyAdmissionReady(tx, local, user.DailyQuotaRevision)
			if err != nil {
				return err
			}
			enforce = enforce && ready
			if channelLimit > 0 && ready {
				consumed, held, err := channelDailyBudget(tx, op.UserID, op.ChannelID, day, true)
				if err != nil {
					return err
				}
				if consumed >= channelLimit || held > channelLimit-consumed || channelReserved > channelLimit-consumed-held {
					return ErrChannelDailyQuotaExceeded
				}
			}
		}
	}
	if local && common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		// Update in the original order in one round trip. Bound the operands
		// before addition, including the negative delta on release. Never leave
		// a partial update committed if the second total is missing or invalid.
		const limit = int64(common.MaxWalletQuota)
		userTable := clause.Table{Name: tx.NamingStrategy.TableName("UserDailyQuota")}
		nodeTable := clause.Table{Name: tx.NamingStrategy.TableName("DailyQuotaNodeUsage")}
		// The UPDATE locks and tests the same version. If it does not match,
		// no projection changed. Fall through for a precise denial or to
		// initialize a missing aggregate under the ordinary locking protocol.
		budgetCheck := gorm.Expr("TRUE")
		if enforce {
			capacity := int64(user.DailyQuotaLimit)
			budgetCheck = gorm.Expr(`used + external_used < ?
				AND reserved + external_reserved <= ? - (used + external_used)
				AND ? <= ? - (used + external_used) - (reserved + external_reserved)`,
				capacity, capacity, reservedDelta, capacity)
		}
		// The channel projection adds no SQL round trip for an existing
		// bucket. Initialize an absent bucket only after the other two rows
		// were updated, within the same user lock.
		channelUpdate := gorm.Expr("SELECT 1 WHERE FALSE")
		if op.ChannelID > 0 && (channelUsed != 0 || channelReserved != 0) {
			channelUpdate = gorm.Expr(`UPDATE ? SET used = used + ?, reserved = reserved + ?
				WHERE day = ? AND user_id IN (SELECT user_id FROM node) AND channel_id = ? AND node_id = ?
				AND used BETWEEN ? AND ? AND reserved BETWEEN ? AND ? RETURNING user_id`,
				clause.Table{Name: tx.NamingStrategy.TableName("DailyQuotaChannelUsage")}, channelUsed, channelReserved, day, op.ChannelID, nodeID,
				-limit-min(channelUsed, 0), limit-max(channelUsed, 0), max(-channelReserved, 0), limit-max(channelReserved, 0))
		}
		var counts struct{ Accounts, Nodes, Channels int }
		err := tx.Raw(`WITH account AS (
			UPDATE ? SET used = used + ?, reserved = reserved + ?, revision = revision + 1
			WHERE user_id = ? AND day = ? AND revision BETWEEN 0 AND ?
			AND used BETWEEN ? AND ? AND reserved BETWEEN ? AND ?
			AND (?)
			AND EXISTS (SELECT 1 FROM ? WHERE node_id = ? AND user_id = ? AND day = ?)
			RETURNING user_id
		), node AS (
			UPDATE ? SET used = used + ?, reserved = reserved + ?
			WHERE node_id = ? AND user_id IN (SELECT user_id FROM account) AND day = ?
			AND used BETWEEN ? AND ? AND reserved BETWEEN ? AND ?
			RETURNING user_id
		), channel AS (?) SELECT (SELECT count(*) FROM account), (SELECT count(*) FROM node), (SELECT count(*) FROM channel)`,
			userTable, usedDelta, reservedDelta, op.UserID, day, int64(math.MaxInt64-2),
			-limit-min(usedDelta, 0), limit-max(usedDelta, 0), max(-reservedDelta, 0), limit-max(reservedDelta, 0),
			budgetCheck, nodeTable, nodeID, op.UserID, day,
			nodeTable, usedDelta, reservedDelta, nodeID, day,
			-limit-min(usedDelta, 0), limit-max(usedDelta, 0), max(-reservedDelta, 0), limit-max(reservedDelta, 0),
			channelUpdate,
		).Row().Scan(&counts.Accounts, &counts.Nodes, &counts.Channels)
		if err != nil {
			return err
		}
		if counts.Accounts != 0 || counts.Nodes != 0 {
			if counts.Accounts != 1 || counts.Nodes != 1 || counts.Channels > 1 {
				return ErrDailyQuotaUnavailable
			}
			if counts.Channels == 0 {
				return applyChannelDailyDelta(tx, nodeID, op.UserID, op.ChannelID, day, channelUsed, channelReserved)
			}
			return nil
		}
		// First request of the day or an older projection. No row changed.
	}
	budget := UserDailyQuota{UserID: op.UserID, Day: day}
	if err := lockLedgerAggregate(tx, &budget, "user_id = ? AND day = ?", op.UserID, day); err != nil {
		return err
	}
	if enforce {
		limit := int64(user.DailyQuotaLimit)
		usedTotal, reservedTotal := budget.Used+budget.ExternalUsed, budget.Reserved+budget.ExternalReserved
		if usedTotal >= limit || reservedTotal > limit-usedTotal || reservedDelta > limit-usedTotal-reservedTotal {
			return ErrDailyQuotaExceeded
		}
	}
	if usedDelta > 0 && budget.Used > common.MaxWalletQuota-usedDelta || usedDelta < 0 && budget.Used < -common.MaxWalletQuota-usedDelta || reservedDelta > 0 && budget.Reserved > common.MaxWalletQuota-reservedDelta || budget.Reserved+reservedDelta < 0 {
		return ErrDailyQuotaUnavailable
	}
	budget.Used += usedDelta
	budget.Reserved += reservedDelta
	if budget.Revision >= math.MaxInt64-1 {
		return ErrDailyQuotaUnavailable
	}
	budget.Revision++
	if err := tx.Model(&UserDailyQuota{}).Where("user_id = ? AND day = ?", op.UserID, day).Updates(map[string]any{"used": budget.Used, "reserved": budget.Reserved, "revision": budget.Revision}).Error; err != nil {
		return err
	}
	if err := updateDailyQuotaNodeUsage(tx, nodeID, op.UserID, day, usedDelta, reservedDelta); err != nil {
		return err
	}
	return applyChannelDailyDelta(tx, nodeID, op.UserID, op.ChannelID, day, channelUsed, channelReserved)
}

// The caller holds the user's row lock, shared by admission, settlement and
// backfill. A request is added to this aggregate exactly once during upgrades.
func updateDailyQuotaNodeUsage(tx *gorm.DB, nodeID string, userID int, day, usedDelta, reservedDelta int64) error {
	row := DailyQuotaNodeUsage{NodeID: nodeID, UserID: userID, Day: day}
	if err := lockLedgerAggregate(tx, &row, "node_id = ? AND user_id = ? AND day = ?", nodeID, userID, day); err != nil {
		return err
	}
	if usedDelta > 0 && row.Used > common.MaxWalletQuota-usedDelta || usedDelta < 0 && row.Used < -common.MaxWalletQuota-usedDelta || reservedDelta > 0 && row.Reserved > common.MaxWalletQuota-reservedDelta || row.Reserved+reservedDelta < 0 {
		return ErrDailyQuotaUnavailable
	}
	return tx.Model(&DailyQuotaNodeUsage{}).Where("node_id = ? AND user_id = ? AND day = ?", nodeID, userID, day).Updates(map[string]any{"used": row.Used + usedDelta, "reserved": row.Reserved + reservedDelta}).Error
}

func projectDailyQuotaRequest(tx *gorm.DB, row DailyQuotaRequest) error {
	used := row.Amount
	if row.Action == "reserve" || row.Action == "observe" {
		used = 0
	}
	if err := updateDailyQuotaNodeUsage(tx, row.NodeID, row.UserID, row.Day, used-row.NodeUsed, row.Reserved-row.NodeReserved); err != nil {
		return err
	}
	if err := applyChannelDailyDelta(tx, row.NodeID, row.UserID, row.ChannelID, row.Day, used-row.NodeUsed, row.Reserved-row.NodeReserved); err != nil {
		return err
	}
	if err := tx.Model(&UserDailyQuota{}).Where("user_id = ? AND day = ? AND COALESCE(revision, 0) < ?", row.UserID, row.Day, math.MaxInt64-1).Update("revision", gorm.Expr("COALESCE(revision, 0) + 1")).Error; err != nil {
		return err
	}
	return tx.Model(&DailyQuotaRequest{}).Where("node_id = ? AND request_id = ?", row.NodeID, row.RequestID).Updates(map[string]any{"node_revision": row.Revision, "node_used": used, "node_reserved": row.Reserved}).Error
}

func StageDailyQuotaOperation(ctx context.Context, requestID string, userID int, startedAt int64, action string, amount int64, retain ...bool) (DailyQuotaOperation, error) {
	op := DailyQuotaOperation{RequestID: requestID, UserID: userID, StartedAt: startedAt, Revision: 1, Action: action, Amount: amount}
	if len(retain) > 0 {
		op.Retain = retain[0]
	}
	return StageDailyQuota(ctx, op)
}

func StageDailyQuota(ctx context.Context, op DailyQuotaOperation) (DailyQuotaOperation, error) {
	op.Revision = 1
	if err := ValidateDailyQuotaOperation(op); err != nil {
		return op, err
	}
	err := accountLedgerTransaction(ctx, op.UserID, func(tx *gorm.DB) error {
		var err error
		op, err = stageDailyQuotaWithAccount(tx, op, nil)
		return err
	})
	return op, err
}

func stageDailyQuotaWithAccount(tx *gorm.DB, op DailyQuotaOperation, locked *SatelliteAccountingAnchor) (DailyQuotaOperation, error) {
	if err := ValidateDailyQuotaOperation(op); err != nil {
		return op, err
	}
	var user User
	if locked != nil && common.IsSatellite() && common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		// Only the terminal ledger transaction already owns this user lock.
		// A reservation must always read its live limit and revision.
		if locked.Entity != "user" || locked.EntityID != op.UserID || (op.Action != "settle" && op.Action != "release") {
			return op, ErrDailyQuotaUnavailable
		}
		user.Id = locked.EntityID
	} else if err := lockForUpdate(tx.Unscoped()).Select("id", "daily_quota_limit", "daily_quota_revision").First(&user, op.UserID).Error; err != nil {
		return op, err
	}
	return stageDailyQuotaForLockedUser(tx, op, &user)
}

func stageDailyQuotaForLockedUser(tx *gorm.DB, op DailyQuotaOperation, user *User) (DailyQuotaOperation, error) {
	previous := DailyQuotaOutbox{RequestID: op.RequestID, UserID: op.UserID, StartedAt: op.StartedAt}
	var initial *DailyQuotaOutbox
	if op.initialAdmission(user) {
		initial = &DailyQuotaOutbox{RequestID: op.RequestID, UserID: op.UserID, ChannelID: op.ChannelID, StartedAt: op.StartedAt, Revision: 1,
			Action: op.Action, Amount: op.Amount, Pending: true, LocalRevision: 1}
	}
	insertedAdmission, err := lockDailyQuotaRecord(tx, &previous, initial, op.Action, "request_id = ?", op.RequestID)
	if err != nil {
		return op, err
	}
	if previous.UserID != op.UserID || DailyQuotaDay(previous.StartedAt) != DailyQuotaDay(op.StartedAt) {
		return op, ErrDailyQuotaUnavailable
	}
	if previous.Revision > 0 {
		op.Retain = op.Retain || previous.Retain
		if op.ChannelID == 0 {
			op.ChannelID = previous.ChannelID
		}
		if previous.Action == op.Action && previous.Amount == op.Amount && previous.Retain == op.Retain && previous.ChannelID == op.ChannelID {
			op.Revision = previous.Revision
		} else if previous.Revision >= math.MaxInt64-1 {
			return op, ErrDailyQuotaUnavailable
		} else {
			op.Revision = previous.Revision + 1
		}
	}
	if err := applyDailyQuotaForLockedUser(tx, DailyQuotaNodeID(), op, user, false, true); err != nil {
		return op, err
	}
	if insertedAdmission {
		return op, nil
	}
	row := DailyQuotaOutbox{RequestID: op.RequestID, UserID: op.UserID, ChannelID: op.ChannelID, StartedAt: op.StartedAt, Revision: op.Revision, Action: op.Action, Amount: op.Amount, Pending: true, Retain: op.Retain, LocalRevision: op.Revision}
	if previous.Revision > 0 && previous.Revision == op.Revision {
		row.Pending = previous.Pending
	}
	return op, tx.Clauses(clause.OnConflict{Columns: []clause.Column{{Name: "request_id"}}, DoUpdates: clause.AssignmentColumns([]string{"revision", "action", "channel_id", "amount", "pending", "retain", "local_revision"})}).Create(&row).Error
}

func PendingDailyQuotaOperations(ctx context.Context, limit int) ([]DailyQuotaOperation, error) {
	var rows []DailyQuotaOutbox
	err := DB.WithContext(ctx).Where("pending = ?", true).Order("started_at, request_id").Limit(min(max(limit, 1), 64)).Find(&rows).Error
	ops := make([]DailyQuotaOperation, 0, len(rows))
	for _, row := range rows {
		ops = append(ops, DailyQuotaOperation{RequestID: row.RequestID, UserID: row.UserID, ChannelID: row.ChannelID, StartedAt: row.StartedAt, Revision: row.Revision, Action: row.Action, Amount: row.Amount, Retain: row.Retain})
	}
	return ops, err
}

func AcknowledgeDailyQuotaOperation(ctx context.Context, requestID string, revision int64) error {
	return DB.WithContext(ctx).Model(&DailyQuotaOutbox{}).Where("request_id = ? AND revision = ?", requestID, revision).Update("pending", false).Error
}

// AcknowledgeDailyQuotaBatch clears only the revisions accepted by the primary.
// A settlement may replace an observation while the batch is in flight. Group
// IDs by their exact revision so an older receipt cannot clear that settlement.
func AcknowledgeDailyQuotaBatch(ctx context.Context, accepted []DailyQuotaOperation) error {
	if len(accepted) == 1 {
		return AcknowledgeDailyQuotaOperation(ctx, accepted[0].RequestID, accepted[0].Revision)
	}
	byRevision := make(map[int64][]string)
	for _, op := range accepted {
		byRevision[op.Revision] = append(byRevision[op.Revision], op.RequestID)
	}
	for revision, ids := range byRevision {
		if err := DB.WithContext(ctx).Model(&DailyQuotaOutbox{}).
			Where("request_id IN ? AND revision = ?", ids, revision).
			Update("pending", false).Error; err != nil {
			return err
		}
	}
	return nil
}

type UserDailyQuotaUsage struct {
	Day       int64  `json:"day"`
	ResetAt   int64  `json:"reset_at"`
	Used      int64  `json:"used"`
	Reserved  int64  `json:"reserved"`
	Limit     int64  `json:"limit"`
	Remaining *int64 `json:"remaining"`
	Ready     bool   `json:"ready"`
	SyncedAt  int64  `json:"synced_at,omitempty"`
}

func GetUserDailyQuotaUsage(ctx context.Context, userID int, now int64) (UserDailyQuotaUsage, error) {
	var usage UserDailyQuotaUsage
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var user User
		if err := tx.Select("id", "daily_quota_limit", "daily_quota_revision").First(&user, userID).Error; err != nil {
			return err
		}
		usages, err := getUsersDailyQuotaUsage(tx, []*User{&user}, now)
		usage = usages[userID]
		return err
	})
	return usage, err
}

// Users come from the already authorized page, not from a scan of the log ledger.
func GetUsersDailyQuotaUsage(ctx context.Context, users []*User, now int64) (map[int]UserDailyQuotaUsage, error) {
	return getUsersDailyQuotaUsage(DB.WithContext(ctx), users, now)
}

func getUsersDailyQuotaUsage(tx *gorm.DB, users []*User, now int64) (map[int]UserDailyQuotaUsage, error) {
	usages := make(map[int]UserDailyQuotaUsage, len(users))
	if len(users) == 0 {
		return usages, nil
	}
	day := DailyQuotaDay(now)
	ids := make([]int, 0, len(users))
	for _, user := range users {
		ids = append(ids, user.Id)
	}
	var rows []UserDailyQuota
	if err := tx.Where("user_id IN ? AND day = ?", ids, day).Find(&rows).Error; err != nil {
		return nil, err
	}
	byUser := make(map[int]UserDailyQuota, len(rows))
	for _, row := range rows {
		byUser[row.UserID] = row
	}
	node := DailyQuotaNodeID()
	nodes := []string{node}
	peersReady := !common.IsSatellite()
	if peersReady {
		var peers map[string]string
		if value := os.Getenv("SATELLITE_SYNC_NODES"); value != "" {
			peersReady = common.UnmarshalJsonStr(value, &peers) == nil
			for peer := range peers {
				nodes = append(nodes, peer)
			}
		}
	}
	var states []DailyQuotaHistoryState
	if err := tx.Where("node_id IN ?", nodes).Find(&states).Error; err != nil {
		return nil, err
	}
	projectionReady := false
	minimumVersion := int64(math.MaxInt64)
	peersReady = peersReady && len(states) == len(nodes)
	for _, state := range states {
		if state.NodeID == node {
			projectionReady = state.ProjectionReady
		}
		peersReady = peersReady && state.ReadyDay >= day
		minimumVersion = min(minimumVersion, state.ConfigVersion)
	}
	for _, user := range users {
		row := byUser[user.Id]
		usage := UserDailyQuotaUsage{
			Day: day, ResetAt: day + 86400, Limit: int64(user.DailyQuotaLimit),
			Used: row.Used + row.ExternalUsed, Reserved: row.Reserved + row.ExternalReserved,
			Ready: projectionReady || (peersReady && minimumVersion >= user.DailyQuotaRevision), SyncedAt: row.SyncedAt,
		}
		if usage.Limit > 0 {
			remaining := max(int64(0), usage.Limit-usage.Used-usage.Reserved)
			usage.Remaining = &remaining
		}
		usages[user.Id] = usage
	}
	return usages, nil
}

type DailyQuotaAnchor struct {
	UserID      int                  `json:"user_id"`
	Revision    int64                `json:"revision"`
	Used        int64                `json:"used"`
	Reserved    int64                `json:"reserved"`
	OwnUsed     int64                `json:"own_used"`
	OwnReserved int64                `json:"own_reserved"`
	Channels    []DailyChannelAnchor `json:"channels,omitempty"`
}

type DailyQuotaSnapshot struct {
	Day        int64              `json:"day"`
	ObservedAt int64              `json:"observed_at"`
	Ready      bool               `json:"ready"`
	Users      []DailyQuotaAnchor `json:"users"`
}

// Read the global amount and the recipient's confirmed share in one snapshot.
// Subtracting that share (not the recipient's last received ACK) also handles a
// lost response and financial-log recovery that reaches the primary first.
func ExportDailyQuotaSnapshot(ctx context.Context, nodeID string) (*DailyQuotaSnapshot, error) {
	if common.IsSatellite() || nodeID == "" {
		return nil, ErrDailyQuotaUnavailable
	}
	now := time.Now().Unix()
	snapshot := &DailyQuotaSnapshot{Day: DailyQuotaDay(now), ObservedAt: now, Users: []DailyQuotaAnchor{}}
	isolation := sql.LevelRepeatableRead
	if common.UsingMainDatabase(common.DatabaseTypeSQLite) {
		isolation = sql.LevelSerializable
	}
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var pending DailyQuotaRequest
		if err := tx.Select("request_id").Where("day = ? AND (node_revision < revision OR node_revision IS NULL)", snapshot.Day).Limit(1).Find(&pending).Error; err != nil {
			return err
		}
		if pending.RequestID != "" {
			return nil
		}
		var budgets []UserDailyQuota
		if err := tx.Where("day = ?", snapshot.Day).Order("user_id").Limit(10001).Find(&budgets).Error; err != nil {
			return err
		}
		if len(budgets) > 10000 {
			return ErrDailyQuotaUnavailable
		}
		var own []DailyQuotaNodeUsage
		if err := tx.Where("node_id = ? AND day = ?", nodeID, snapshot.Day).Find(&own).Error; err != nil {
			return err
		}
		byUser := make(map[int]DailyQuotaNodeUsage, len(own))
		for _, row := range own {
			byUser[row.UserID] = row
		}
		channels, err := channelDailyAnchors(tx, nodeID, snapshot.Day)
		if err != nil {
			return err
		}
		for _, row := range budgets {
			part := byUser[row.UserID]
			snapshot.Users = append(snapshot.Users, DailyQuotaAnchor{UserID: row.UserID, Revision: row.Revision, Used: row.Used, Reserved: row.Reserved, OwnUsed: part.Used, OwnReserved: part.Reserved, Channels: channels[row.UserID]})
		}
		snapshot.Ready = true
		return nil
	}, &sql.TxOptions{Isolation: isolation})
	return snapshot, err
}

func ValidateDailyQuotaSnapshot(snapshot *DailyQuotaSnapshot) error {
	if !common.IsSatellite() || snapshot == nil || snapshot.Day != DailyQuotaDay(snapshot.Day) || snapshot.Day > DailyQuotaDay(time.Now().Unix()) || snapshot.ObservedAt <= 0 || snapshot.ObservedAt > time.Now().Unix()+90 || DailyQuotaDay(snapshot.ObservedAt) != snapshot.Day || len(snapshot.Users) > 10000 {
		return ErrDailyQuotaUnavailable
	}
	if !snapshot.Ready {
		return nil
	}
	seen := make(map[int]bool, len(snapshot.Users))
	for _, anchor := range snapshot.Users {
		if anchor.UserID <= 0 || seen[anchor.UserID] || anchor.Revision < 0 || anchor.Used > common.MaxWalletQuota || anchor.Used < -common.MaxWalletQuota || anchor.OwnUsed > common.MaxWalletQuota || anchor.OwnUsed < -common.MaxWalletQuota || anchor.Reserved < 0 || anchor.Reserved > common.MaxWalletQuota || anchor.OwnReserved < 0 || anchor.OwnReserved > anchor.Reserved {
			return ErrDailyQuotaUnavailable
		}
		seen[anchor.UserID] = true
		channels := make(map[int]bool, len(anchor.Channels))
		ownLeft, externalLeft := anchor.OwnReserved, anchor.Reserved-anchor.OwnReserved
		for _, ch := range anchor.Channels {
			if ch.ChannelID <= 0 || channels[ch.ChannelID] || anchor.Revision <= 0 ||
				ch.Used < -common.MaxWalletQuota || ch.Used > common.MaxWalletQuota ||
				ch.OwnUsed < -common.MaxWalletQuota || ch.OwnUsed > common.MaxWalletQuota ||
				ch.Used-ch.OwnUsed < -common.MaxWalletQuota || ch.Used-ch.OwnUsed > common.MaxWalletQuota ||
				ch.OwnReserved < 0 || ch.OwnReserved > ownLeft || ch.Reserved < ch.OwnReserved ||
				ch.Reserved-ch.OwnReserved > externalLeft {
				return ErrDailyQuotaUnavailable
			}
			ownLeft -= ch.OwnReserved
			externalLeft -= ch.Reserved - ch.OwnReserved
			channels[ch.ChannelID] = true
		}
	}
	return nil
}

func ApplyDailyQuotaSnapshot(ctx context.Context, snapshot *DailyQuotaSnapshot) error {
	if err := ValidateDailyQuotaSnapshot(snapshot); err != nil || !snapshot.Ready {
		return err
	}
	return applyLedgerSnapshots(ctx, snapshot.Users, func(a DailyQuotaAnchor) int { return a.UserID }, func(tx *gorm.DB, anchor DailyQuotaAnchor) error {
		var user User
		result := lockForUpdate(tx.Unscoped()).Select("id").Where("id = ?", anchor.UserID).Find(&user)
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected == 0 {
			return nil
		}
		row := UserDailyQuota{UserID: anchor.UserID, Day: snapshot.Day}
		if err := lockLedgerAggregate(tx, &row, "user_id = ? AND day = ?", anchor.UserID, snapshot.Day); err != nil {
			return err
		}
		if anchor.Revision < row.SnapshotRevision {
			return nil
		}
		externalUsed, externalReserved := anchor.Used-anchor.OwnUsed, anchor.Reserved-anchor.OwnReserved
		if externalUsed > common.MaxWalletQuota || externalUsed < -common.MaxWalletQuota {
			return ErrDailyQuotaUnavailable
		}
		if anchor.Revision == row.SnapshotRevision && row.SnapshotReady && (row.ExternalUsed != externalUsed || row.ExternalReserved != externalReserved) {
			return ErrDailyQuotaUnavailable
		}
		if err := applyChannelDailySnapshot(tx, snapshot.Day, anchor); err != nil {
			return err
		}
		if row.SnapshotReady && anchor.Revision == row.SnapshotRevision && snapshot.ObservedAt <= row.SyncedAt {
			return nil
		}
		return tx.Model(&UserDailyQuota{}).Where("user_id = ? AND day = ?", anchor.UserID, snapshot.Day).Updates(map[string]any{"external_used": externalUsed, "external_reserved": externalReserved, "snapshot_revision": anchor.Revision, "synced_at": max(row.SyncedAt, snapshot.ObservedAt), "snapshot_ready": true}).Error
	})
}

// Upgrade projections advance in bounded background batches. A concurrent
// request uses the same user lock and updates its marker in the same commit.
func PrepareDailyQuotaProjections(ctx context.Context) (bool, error) {
	today := DailyQuotaDay(time.Now().Unix())
	if common.IsSatellite() {
		var rows []DailyQuotaOutbox
		if err := DB.WithContext(ctx).Where("(local_revision < revision OR local_revision IS NULL) AND (started_at >= ? OR pending = ?)", today, true).Order("started_at, request_id").Limit(64).Find(&rows).Error; err != nil {
			return false, err
		}
		for _, row := range rows {
			err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				var user User
				if err := lockForUpdate(tx.Unscoped()).Select("id").Where("id = ?", row.UserID).Find(&user).Error; err != nil {
					return err
				}
				var current DailyQuotaOutbox
				if err := lockForUpdate(tx).Where("request_id = ?", row.RequestID).First(&current).Error; err != nil {
					return err
				}
				if current.LocalRevision >= current.Revision {
					return nil
				}
				op := DailyQuotaOperation{RequestID: current.RequestID, UserID: current.UserID, ChannelID: current.ChannelID, StartedAt: current.StartedAt, Revision: current.Revision, Action: current.Action, Amount: current.Amount, Retain: current.Retain}
				if err := applyDailyQuotaOperation(tx, DailyQuotaNodeID(), op, true, true); err != nil && !errors.Is(err, ErrDailyQuotaUserDeleted) {
					return err
				}
				// Rebuilding the local view does not invalidate the primary's ACK.
				return tx.Model(&DailyQuotaOutbox{}).Where("request_id = ? AND revision = ?", current.RequestID, current.Revision).Update("local_revision", current.Revision).Error
			})
			if err != nil {
				return false, err
			}
		}
		return len(rows) < 64, nil
	}
	var rows []DailyQuotaRequest
	if err := DB.WithContext(ctx).Where("day >= ? AND (node_revision < revision OR node_revision IS NULL)", today).Order("day").Limit(128).Find(&rows).Error; err != nil {
		return false, err
	}
	for _, row := range rows {
		if err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			var user User
			if err := lockForUpdate(tx.Unscoped()).Select("id").Where("id = ?", row.UserID).Find(&user).Error; err != nil {
				return err
			}
			var current DailyQuotaRequest
			if err := lockForUpdate(tx).Where("node_id = ? AND request_id = ?", row.NodeID, row.RequestID).First(&current).Error; err != nil {
				return err
			}
			if current.NodeRevision >= current.Revision {
				return nil
			}
			return projectDailyQuotaRequest(tx, current)
		}); err != nil {
			return false, err
		}
	}
	return len(rows) < 128, nil
}

func MarkDailyQuotaProjectionReady(ctx context.Context) error {
	row := DailyQuotaHistoryState{NodeID: DailyQuotaNodeID()}
	if err := DB.WithContext(ctx).Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
		return err
	}
	return DB.WithContext(ctx).Model(&DailyQuotaHistoryState{}).Where("node_id = ?", row.NodeID).Update("projection_ready", true).Error
}

func MarkDailyQuotaHistoryReady(ctx context.Context, nodeID string, day int64, version ...int64) error {
	if nodeID == "" || len(nodeID) > 64 || day != DailyQuotaDay(time.Now().Unix()) {
		return ErrDailyQuotaUnavailable
	}
	value := int64(0)
	if len(version) > 0 {
		value = version[0]
	}
	if value < 0 {
		return ErrDailyQuotaUnavailable
	}
	return DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		row := DailyQuotaHistoryState{NodeID: nodeID}
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
			return err
		}
		if err := lockForUpdate(tx).Where("node_id = ?", nodeID).First(&row).Error; err != nil {
			return err
		}
		return tx.Model(&DailyQuotaHistoryState{}).Where("node_id = ?", nodeID).Updates(map[string]any{"ready_day": max(row.ReadyDay, day), "config_version": max(row.ConfigVersion, value)}).Error
	})
}

// Existing logs use completion time; this one-time compatibility projection
// retains every consume/refund event. Receipts identify imported originals,
// unlike request IDs, which are absent on old task adjustment records.
func PrepareDailyQuotaHistory(ctx context.Context) (bool, error) {
	if LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return false, ErrDailyQuotaUnavailable
	}
	node := DailyQuotaNodeID()
	// Both recovery indexes start with the recorded flag. Separate the
	// nullable pre-upgrade rows from false and follow each index in time
	// order. Ordering by ID instead can walk the entire log table on every
	// empty poll. The marker, not an ID watermark, guards late commits.
	const limit = 256
	var rows []Log
	query := LOG_DB.WithContext(ctx).
		Select("id", "user_id", "channel_id", "created_at", "type", "quota", "daily_quota_recorded", "daily_quota_operation_id", "daily_quota_started_at", "daily_quota_action").
		Where("user_id > 0 AND type IN ?", []int{LogTypeConsume, LogTypeRefund})
	day := DailyQuotaDay(time.Now().Unix())
	recovery := query.Session(&gorm.Session{}).Where("daily_quota_started_at > 0").Order("daily_quota_recorded, daily_quota_started_at")
	legacy := query.Session(&gorm.Session{}).Where("created_at >= ? AND quota <> 0 AND (daily_quota_started_at IS NULL OR daily_quota_started_at = ?)", day, 0).Order("daily_quota_recorded, created_at")
	for _, source := range []*gorm.DB{recovery, legacy} {
		for _, q := range []*gorm.DB{
			source.Session(&gorm.Session{}).Where("daily_quota_recorded = ?", false),
			source.Session(&gorm.Session{}).Where("daily_quota_recorded IS NULL"),
		} {
			if len(rows) == limit {
				break
			}
			var batch []Log
			if err := q.Limit(limit - len(rows)).Find(&batch).Error; err != nil {
				return false, err
			}
			rows = append(rows, batch...)
		}
	}
	receipts := make(map[int]SatelliteLogReceipt)
	if !common.IsSatellite() && !common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		ids := make([]int, 0, len(rows))
		for _, row := range rows {
			if !row.DailyQuotaRecorded {
				ids = append(ids, row.Id)
			}
		}
		if len(ids) > 0 {
			var imported []SatelliteLogReceipt
			if err := LOG_DB.WithContext(ctx).Select("source_node", "source_id", "target_id").Where("kind = ? AND target_id IN ?", "log", ids).Find(&imported).Error; err != nil {
				return false, err
			}
			for _, receipt := range imported {
				receipts[receipt.TargetID] = receipt
			}
		}
	}
	for _, row := range rows {
		sourceNode, sourceID := node, strconv.Itoa(row.Id)
		if receipt, ok := receipts[row.Id]; ok {
			sourceNode, sourceID = receipt.SourceNode, receipt.SourceID
		}
		amount := int64(row.Quota)
		if row.Type == LogTypeRefund {
			amount = -amount
		}
		op := DailyQuotaOperation{RequestID: "history:" + sourceID, UserID: row.UserId, ChannelID: row.ChannelId, StartedAt: row.CreatedAt, Revision: 1, Action: "history", Amount: amount}
		if row.DailyQuotaOperationID != "" && row.DailyQuotaStartedAt > 0 && (row.DailyQuotaAction == "settle" || row.DailyQuotaAction == "history") {
			op.RequestID, op.StartedAt, op.Action = row.DailyQuotaOperationID, row.DailyQuotaStartedAt, row.DailyQuotaAction
			// A final financial log is stronger than a delayed admission or
			// partial observation. Later task adjustments are separate deltas.
			if op.Action == "settle" {
				op.Revision = math.MaxInt64 - 1
			}
			op.Retain = true
		}
		if common.IsSatellite() {
			if _, err := StageDailyQuota(ctx, op); err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
				return false, err
			}
		} else {
			var localRevision int64
			if sourceNode == node && row.DailyQuotaOperationID != "" {
				staged, err := StageDailyQuota(ctx, op)
				if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
					return false, err
				}
				if err == nil {
					localRevision = staged.Revision
				}
			}
			if err := ApplyDailyQuotaOperation(ctx, sourceNode, op); err != nil && !errors.Is(err, gorm.ErrRecordNotFound) && !errors.Is(err, ErrDailyQuotaUserDeleted) {
				return false, err
			}
			if localRevision > 0 {
				if err := AcknowledgeDailyQuotaOperation(ctx, op.RequestID, localRevision); err != nil {
					return false, err
				}
			}
		}

		// A separate log DB cannot share the ledger transaction. Mark only after
		// the idempotent ledger/outbox commit; retrying this write is safe.
		if err := LOG_DB.WithContext(ctx).Model(&Log{}).Where("id = ?", row.Id).Update("daily_quota_recorded", true).Error; err != nil {
			return false, err
		}
	}
	return len(rows) < limit, nil
}

// Keep pending work and asynchronous-task identities. Ordinary completed request
// identities expire after 30 days; old replays without an existing reservation
// cannot recreate a charge. Daily aggregates are tiny and remain available.
func CleanupDailyQuotaRecords(ctx context.Context) error {
	cutoff := DailyQuotaDay(time.Now().Unix()) - 30*86400
	terminal := []string{"settle", "release", "history"}
	var outbox []DailyQuotaOutbox
	if err := DB.WithContext(ctx).Select("request_id").Where("pending = ? AND retain = ? AND started_at < ? AND action IN ?", false, false, cutoff, terminal).Limit(250).Find(&outbox).Error; err != nil {
		return err
	}
	ids := make([]string, 0, len(outbox))
	for _, row := range outbox {
		ids = append(ids, row.RequestID)
	}
	if len(ids) > 0 {
		if err := DB.WithContext(ctx).Where("request_id IN ? AND pending = ? AND retain = ? AND started_at < ? AND action IN ?", ids, false, false, cutoff, terminal).Delete(&DailyQuotaOutbox{}).Error; err != nil {
			return err
		}
	}
	var records []DailyQuotaRequest
	if err := DB.WithContext(ctx).Select("node_id", "request_id").Where("retain = ? AND day < ? AND action IN ?", false, cutoff, terminal).Limit(250).Find(&records).Error; err != nil {
		return err
	}
	nodes := make(map[string][]string)
	for _, row := range records {
		nodes[row.NodeID] = append(nodes[row.NodeID], row.RequestID)
	}
	for node, ids := range nodes {
		if err := DB.WithContext(ctx).Where("node_id = ? AND request_id IN ? AND retain = ? AND day < ? AND action IN ?", node, ids, false, cutoff, terminal).Delete(&DailyQuotaRequest{}).Error; err != nil {
			return err
		}
	}
	return nil
}

func DailyQuotaConfigurationVersion(ctx context.Context) (int64, error) {
	var version int64
	err := DB.WithContext(ctx).Unscoped().Model(&User{}).Select("COALESCE(MAX(daily_quota_revision),0)").Scan(&version).Error
	return version, err
}

func nextDailyQuotaConfigurationVersion(tx *gorm.DB) (int64, error) {
	row := DailyQuotaHistoryState{NodeID: "_config"}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
		return 0, err
	}
	if err := lockForUpdate(tx).Where("node_id = ?", row.NodeID).First(&row).Error; err != nil {
		return 0, err
	}
	if row.ConfigVersion >= math.MaxInt64-1 {
		return 0, ErrDailyQuotaUnavailable
	}
	row.ConfigVersion++
	return row.ConfigVersion, tx.Model(&DailyQuotaHistoryState{}).Where("node_id = ?", row.NodeID).Update("config_version", row.ConfigVersion).Error
}

// Optional request logging can be disabled, but a failed terminal budget write
// still needs a minimal financial recovery record without prompts or headers.
func recordDailyQuotaRecoveryLog(userID, quota, logType int, operation *DailyQuotaOperation) {
	if operation == nil || operation.RequestID == "" {
		return
	}
	row := &Log{UserId: userID, ChannelId: operation.ChannelID, CreatedAt: time.Now().Unix(), Type: logType, Quota: quota, DailyQuotaOperationID: operation.RequestID, DailyQuotaStartedAt: operation.StartedAt, DailyQuotaAction: operation.Action}
	if err := createLog(row); err != nil {
		common.SysError("daily billing recovery log could not be persisted")
	}
}
