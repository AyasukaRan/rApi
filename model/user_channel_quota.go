package model

import (
	"context"
	"errors"
	"maps"
	"math"
	"slices"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const channelDailyOption = "UserChannelDailyLimits"

var ErrChannelDailyQuotaExceeded = errors.New("Daily channel billing limit exceeded")

// Only positive amounts are persisted. The existing signed options snapshot
// distributes the policy; the request path never reads it from another node.
type channelDailyPolicy map[int]map[int]int64

var publishedChannelDaily atomic.Pointer[channelDailyPolicy]

func UserChannelDailyLimit(userID, channelID int) int64 {
	if p := publishedChannelDaily.Load(); p != nil {
		return (*p)[userID][channelID]
	}
	return 0
}

func parseChannelDailyLimits(raw string) (channelDailyPolicy, error) {
	var policy channelDailyPolicy
	if common.UnmarshalJsonStr(raw, &policy) != nil || policy == nil {
		return nil, common.NewMessage("Invalid parameters")
	}
	for userID, limits := range policy {
		if userID <= 0 || len(limits) == 0 {
			return nil, common.NewMessage("Invalid parameters")
		}
		for channelID, amount := range limits {
			if channelID <= 0 || amount <= 0 || amount > common.MaxWalletQuota {
				return nil, common.NewMessage("Invalid parameters")
			}
		}
	}
	return policy, nil
}

func loadChannelDailyLimits(raw string) error {
	policy, err := parseChannelDailyLimits(raw)
	if err != nil {
		return err
	}
	publishedChannelDaily.Store(&policy)
	return nil
}

func UpdateChannelDailyLimitsWithTx(tx *gorm.DB, userID int, changes map[int]int64) error {
	if common.IsSatellite() || userID <= 0 || len(changes) == 0 {
		return common.NewMessage("Invalid parameters")
	}
	option := Option{Key: channelDailyOption, Value: "{}"}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&option).Error; err != nil {
		return err
	}
	if err := lockForUpdate(tx).Where(&Option{Key: channelDailyOption}).First(&option).Error; err != nil {
		return err
	}
	policy, err := parseChannelDailyLimits(option.Value)
	if err != nil {
		return err
	}
	next := make(map[int]int64)
	maps.Copy(next, policy[userID])
	var check []int
	for channelID, amount := range changes {
		if channelID <= 0 || amount < 0 || amount > common.MaxWalletQuota {
			return common.NewMessage("Invalid parameters")
		}
		if amount == 0 {
			// A deleted channel must still be removable from a saved policy.
			delete(next, channelID)
			continue
		}
		check = append(check, channelID)
		next[channelID] = amount
	}
	if len(check) > 0 {
		var known int64
		if err := tx.Model(&Channel{}).Where("id IN ?", check).Count(&known).Error; err != nil {
			return err
		}
		if known != int64(len(check)) {
			return common.NewMessage("Invalid parameters")
		}
	}
	if maps.Equal(policy[userID], next) {
		return nil
	}
	if len(next) == 0 {
		delete(policy, userID)
	} else {
		policy[userID] = next
	}
	data, err := common.Marshal(policy)
	if err != nil {
		return err
	}
	if err := tx.Model(&option).Update("value", string(data)).Error; err != nil {
		return err
	}
	return bumpSyncTopic(tx, SyncTopicOptions)
}

func PublishChannelDailyLimits() error {
	requestRulesMutationMu.Lock()
	defer requestRulesMutationMu.Unlock()
	var option Option
	if err := DB.Where(&Option{Key: channelDailyOption}).First(&option).Error; err != nil {
		return err
	}
	return loadChannelDailyLimits(option.Value)
}

// A row is one node's contribution to a user/channel/day. On a satellite its
// own row also holds the sum of all *other* nodes at the last signed snapshot.
type DailyQuotaChannelUsage struct {
	Day              int64  `gorm:"primaryKey;autoIncrement:false"`
	UserID           int    `gorm:"primaryKey;autoIncrement:false"`
	ChannelID        int    `gorm:"primaryKey;autoIncrement:false"`
	NodeID           string `gorm:"primaryKey;type:varchar(64)"`
	Used             int64
	Reserved         int64
	ExternalUsed     int64
	ExternalReserved int64
	ExternalRevision int64
}

type UserChannelDailyQuota struct {
	ChannelID int    `json:"channel_id"`
	Name      string `json:"name"`
	Limit     int64  `json:"limit"`
	Used      int64  `json:"used"`
	Reserved  int64  `json:"reserved"`
}

// Never expose the channel's configuration, credentials or upstream URL.
func GetUserChannelDailyQuotas(ctx context.Context, userID int, now int64) ([]UserChannelDailyQuota, error) {
	var channels []Channel
	db := DB.WithContext(ctx)
	if err := db.Select("id", "name").Order("id").Find(&channels).Error; err != nil {
		return nil, err
	}
	policy := publishedChannelDaily.Load()
	byID := make(map[int]UserChannelDailyQuota, len(channels))
	if policy != nil {
		for id, limit := range (*policy)[userID] {
			byID[id] = UserChannelDailyQuota{ChannelID: id, Limit: limit}
		}
	}
	for _, ch := range channels {
		x := byID[ch.Id]
		x.ChannelID, x.Name = ch.Id, ch.Name
		byID[ch.Id] = x
	}
	var totals []DailyQuotaChannelUsage
	if err := db.Where("day = ? AND user_id = ?", DailyQuotaDay(now), userID).Find(&totals).Error; err != nil {
		return nil, err
	}
	for _, row := range totals {
		x, ok := byID[row.ChannelID]
		if !ok {
			continue
		}
		x.Used += row.Used + row.ExternalUsed
		x.Reserved += row.Reserved + row.ExternalReserved
		byID[row.ChannelID] = x
	}
	out := make([]UserChannelDailyQuota, 0, len(byID))
	for _, id := range slices.Sorted(maps.Keys(byID)) {
		out = append(out, byID[id])
	}
	return out, nil
}

// The user row serializes writers. Locking reads see the current contributions
// even under MySQL repeatable read. A satellite holds its own contribution and
// the last acknowledged total from other nodes, never an RPC on this path.
func channelDailyBudget(tx *gorm.DB, userID, channelID int, day int64, locked bool) (used, reserved int64, err error) {
	var rows []DailyQuotaChannelUsage
	if locked {
		tx = lockForUpdate(tx)
	}
	if err = tx.Where("day = ? AND user_id = ? AND channel_id = ?", day, userID, channelID).Order("node_id").Find(&rows).Error; err != nil {
		return
	}
	for _, row := range rows {
		if row.Reserved < 0 || row.ExternalReserved < 0 || row.Reserved > common.MaxWalletQuota || row.ExternalReserved > common.MaxWalletQuota || row.Used < -common.MaxWalletQuota || row.Used > common.MaxWalletQuota || row.ExternalUsed < -common.MaxWalletQuota || row.ExternalUsed > common.MaxWalletQuota {
			return 0, 0, ErrDailyQuotaUnavailable
		}
		used += row.Used + row.ExternalUsed
		reserved += row.Reserved + row.ExternalReserved
		if used < -common.MaxWalletQuota || used > common.MaxWalletQuota || reserved > common.MaxWalletQuota {
			return 0, 0, ErrDailyQuotaUnavailable
		}
	}
	return
}

func applyChannelDailyDelta(tx *gorm.DB, node string, userID, channelID int, day, usedDelta, reservedDelta int64) error {
	if channelID == 0 || usedDelta == 0 && reservedDelta == 0 {
		return nil
	}
	row := DailyQuotaChannelUsage{Day: day, UserID: userID, ChannelID: channelID, NodeID: node}
	const match = "day = ? AND user_id = ? AND channel_id = ? AND node_id = ?"
	if common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		const limit = int64(common.MaxWalletQuota)
		result := tx.Model(&DailyQuotaChannelUsage{}).Where(match, day, userID, channelID, node).
			Where("used BETWEEN ? AND ? AND reserved BETWEEN ? AND ?", -limit-min(usedDelta, 0), limit-max(usedDelta, 0), max(-reservedDelta, 0), limit-max(reservedDelta, 0)).
			Updates(map[string]any{"used": gorm.Expr("used + ?", usedDelta), "reserved": gorm.Expr("reserved + ?", reservedDelta)})
		if result.Error != nil || result.RowsAffected == 1 {
			return result.Error
		}
	}
	if err := lockLedgerAggregate(tx, &row, match, day, userID, channelID, node); err != nil {
		return err
	}
	newUsed, err := satelliteAccountingAdd(row.Used, usedDelta)
	if err != nil {
		return ErrDailyQuotaUnavailable
	}
	newReserved, err := satelliteAccountingAdd(row.Reserved, reservedDelta)
	if err != nil || newReserved < 0 || row.Reserved < 0 {
		return ErrDailyQuotaUnavailable
	}
	return tx.Model(&row).Where(match, day, userID, channelID, node).Updates(map[string]any{"used": newUsed, "reserved": newReserved}).Error
}

func CheckRealtimeChannelBudget(ctx context.Context, userID, channelID int, day, ownReserved int64) error {
	limit := UserChannelDailyLimit(userID, channelID)
	if limit == 0 {
		return nil
	}
	used, held, err := channelDailyBudget(DB.WithContext(ctx), userID, channelID, day, false)
	if err != nil {
		return err
	}
	if used >= limit || used+held-min(held, max(ownReserved, 0)) >= limit {
		return ErrChannelDailyQuotaExceeded
	}
	return nil
}

type DailyChannelAnchor struct {
	ChannelID   int   `json:"channel_id"`
	Used        int64 `json:"used"`
	Reserved    int64 `json:"reserved"`
	OwnUsed     int64 `json:"own_used"`
	OwnReserved int64 `json:"own_reserved"`
}

// Populate only enabled budgets. Aggregate counters are recorded before a
// rule is enabled, so enabling a cap later in the day preserves earlier spend.
func channelDailyAnchors(tx *gorm.DB, node string, day int64) (map[int][]DailyChannelAnchor, error) {
	p := publishedChannelDaily.Load()
	// Standalone receivers do not run the all-in-one gateway's options
	// reload loop. Read that one policy inside the same snapshot.
	if common.SatelliteReceiverOnly {
		var opt Option
		result := tx.Where(&Option{Key: channelDailyOption}).Limit(1).Find(&opt)
		if result.Error != nil || result.RowsAffected == 0 {
			return nil, result.Error
		}
		policy, err := parseChannelDailyLimits(opt.Value)
		if err != nil {
			return nil, err
		}
		p = &policy
	}
	if p == nil || len(*p) == 0 {
		return nil, nil
	}
	var rows []DailyQuotaChannelUsage
	if err := tx.Where("day = ? AND user_id IN ?", day, slices.Collect(maps.Keys(*p))).Order("user_id, channel_id, node_id").Find(&rows).Error; err != nil {
		return nil, err
	}
	anchors := make(map[int][]DailyChannelAnchor)
	for _, row := range rows {
		if (*p)[row.UserID][row.ChannelID] <= 0 {
			continue
		}
		list := anchors[row.UserID]
		if len(list) == 0 || list[len(list)-1].ChannelID != row.ChannelID {
			list = append(list, DailyChannelAnchor{ChannelID: row.ChannelID})
			anchors[row.UserID] = list
		}
		c := &list[len(list)-1]
		if row.NodeID == node {
			c.OwnUsed, c.OwnReserved = row.Used, row.Reserved
		}
		c.Used += row.Used
		c.Reserved += row.Reserved
	}
	return anchors, nil
}

func applyChannelDailySnapshot(tx *gorm.DB, day int64, anchor DailyQuotaAnchor) error {
	for _, v := range anchor.Channels {
		row := DailyQuotaChannelUsage{Day: day, UserID: anchor.UserID, ChannelID: v.ChannelID, NodeID: DailyQuotaNodeID()}
		if err := lockLedgerAggregate(tx, &row, "day = ? AND user_id = ? AND channel_id = ? AND node_id = ?", day, anchor.UserID, v.ChannelID, row.NodeID); err != nil {
			return err
		}
		used, reserved := v.Used-v.OwnUsed, v.Reserved-v.OwnReserved
		if row.ExternalRevision > anchor.Revision {
			continue
		}
		if row.ExternalRevision == anchor.Revision {
			if row.ExternalUsed != used || row.ExternalReserved != reserved {
				return ErrDailyQuotaUnavailable
			}
			continue
		}
		if err := tx.Model(&row).Updates(map[string]any{"external_used": used, "external_reserved": reserved, "external_revision": anchor.Revision}).Error; err != nil {
			return err
		}
	}
	return nil
}

// A rejection-only probe, just like dailyQuotaWouldReject. A replay or an
// unready projection always continues to the ordinary locked budget check.
func channelQuotaWouldReject(db *gorm.DB, op DailyQuotaOperation, limit int64) bool {
	node := DailyQuotaNodeID()
	ready := db.Model(&DailyQuotaHistoryState{}).Select("1").Where("node_id = ? AND projection_ready = ?", node, true)
	outbox := db.Model(&DailyQuotaOutbox{}).Select("1").Where("request_id = ?", op.RequestID)
	recorded := db.Model(&DailyQuotaRequest{}).Select("1").Where("node_id = ? AND request_id = ?", node, op.RequestID)
	var row DailyQuotaChannelUsage
	found := db.Model(&row).Select("user_id").Where("user_id = ? AND day = ? AND channel_id = ?", op.UserID, DailyQuotaDay(op.StartedAt), op.ChannelID).
		Where("EXISTS (?) AND NOT EXISTS (?) AND NOT EXISTS (?)", ready, outbox, recorded).Group("user_id").
		Having("SUM(used + external_used) >= ? OR SUM(used + external_used + reserved + external_reserved) + ? > ?", limit, op.Amount, limit).Limit(1).Find(&row)
	return found.Error == nil && found.RowsAffected == 1
}

// The account and request rows are locked. Fill in only the missing
// attribution, without replaying any wallet or aggregate user charge.
func attributeDailyChannel(tx *gorm.DB, previous DailyQuotaRequest, channelID int) error {
	used := previous.Amount
	if previous.Action == "reserve" || previous.Action == "observe" {
		used = 0
	}
	if err := applyChannelDailyDelta(tx, previous.NodeID, previous.UserID, channelID, previous.Day, used, previous.Reserved); err != nil {
		return err
	}
	updated := tx.Model(&DailyQuotaRequest{}).Where("node_id = ? AND request_id = ? AND (channel_id IS NULL OR channel_id = 0)", previous.NodeID, previous.RequestID).Update("channel_id", channelID)
	if updated.Error != nil {
		return updated.Error
	}
	if updated.RowsAffected != 1 {
		return ErrDailyQuotaUnavailable
	}
	result := tx.Model(&UserDailyQuota{}).Where("user_id = ? AND day = ? AND revision < ?", previous.UserID, previous.Day, int64(math.MaxInt64-1)).Update("revision", gorm.Expr("revision + 1"))
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return ErrDailyQuotaUnavailable
	}
	return nil
}
