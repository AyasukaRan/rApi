package model

import (
	"context"
	"maps"
	"math"
	"os"
	"slices"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Limits are global per account. Only the primary may edit this signed option.
const minuteBillingOption = "UserMinuteBillingLimits"
const minutePacingOption = "UserMinuteBillingPacing"

type minuteBillingPolicy map[int]int64

// Keep fixed limits intact when switching modes. The budget is copied from
// the locked user row by the same transaction that changes the daily limit.
// Only the node count travels with the weights. The equal-share fallback
// works immediately on startup, even before the first allocation arrives.
type MinuteBillingPace struct {
	Daily int64      `json:"daily"`
	Day   int64      `json:"day"`
	Hours [24]uint32 `json:"hours"`
	Nodes int        `json:"nodes,omitempty"`
}

func MinutePacingPeers() []string {
	var peers map[string]string
	if common.IsSatellite() || common.UnmarshalJsonStr(os.Getenv("SATELLITE_SYNC_NODES"), &peers) != nil {
		return nil
	}
	return slices.Sorted(maps.Keys(peers))
}

type minuteBillingPolicies struct {
	fixed   minuteBillingPolicy
	dynamic map[int]MinuteBillingPace
}

var publishedBillingLimits atomic.Pointer[minuteBillingPolicies]

func UserMinuteBillingLimit(id int) int64 {
	if p := publishedBillingLimits.Load(); p != nil {
		return p.fixed[id]
	}
	return 0
}

func UserMinuteBillingPace(id int) MinuteBillingPace {
	if p := publishedBillingLimits.Load(); p != nil {
		return p.dynamic[id]
	}
	return MinuteBillingPace{}
}

func MinuteBillingEnabled() bool {
	p := publishedBillingLimits.Load()
	return p != nil && len(p.fixed)+len(p.dynamic) > 0
}

func MinuteBillingUsers() []int {
	p := publishedBillingLimits.Load()
	if p == nil {
		return nil
	}
	ids := slices.Collect(maps.Keys(p.fixed))
	for id := range p.dynamic {
		if p.fixed[id] == 0 {
			ids = append(ids, id)
		}
	}
	return ids
}

func parseMinuteBillingLimits(raw string) (minuteBillingPolicy, error) {
	var p minuteBillingPolicy
	if common.UnmarshalJsonStr(raw, &p) != nil || p == nil {
		return nil, common.NewMessage("Invalid parameters")
	}
	for id, value := range p {
		if id <= 0 || value <= 0 || value > common.MaxWalletQuota {
			return nil, common.NewMessage("Invalid parameters")
		}
	}
	return p, nil
}

func parseMinutePacing(raw string) (map[int]MinuteBillingPace, error) {
	var plans map[int]MinuteBillingPace
	if common.UnmarshalJsonStr(raw, &plans) != nil || plans == nil {
		return nil, common.NewMessage("Invalid parameters")
	}
	for id, plan := range plans {
		if id <= 0 || plan.Daily <= 0 || plan.Daily > common.MaxWalletQuota || plan.Nodes < 0 ||
			plan.Day < 0 || plan.Day != 0 && DailyQuotaDay(plan.Day) != plan.Day {
			return nil, common.NewMessage("Invalid parameters")
		}
		for _, weight := range plan.Hours {
			if weight > 1000000 || (weight == 0) != (plan.Hours[0] == 0) {
				return nil, common.NewMessage("Invalid parameters")
			}
		}
	}
	return plans, nil
}

func loadMinuteBillingLimits(raw, pacing string) error {
	p, err := parseMinuteBillingLimits(raw)
	if err != nil {
		return err
	}
	plans, err := parseMinutePacing(pacing)
	if err != nil {
		return err
	}
	publishedBillingLimits.Store(&minuteBillingPolicies{fixed: p, dynamic: plans})
	return nil
}

func UpdateMinuteBillingLimitWithTx(tx *gorm.DB, id int, limit int64) error {
	if common.IsSatellite() || id <= 0 || limit < 0 || limit > common.MaxWalletQuota {
		return common.NewMessage("Invalid parameters")
	}
	opt := Option{Key: minuteBillingOption, Value: "{}"}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&opt).Error; err != nil {
		return err
	}
	if err := lockForUpdate(tx).Where(&Option{Key: minuteBillingOption}).First(&opt).Error; err != nil {
		return err
	}
	policy, err := parseMinuteBillingLimits(opt.Value)
	if err != nil {
		return err
	}
	if policy[id] == limit {
		return nil
	}
	if limit == 0 {
		delete(policy, id)
	} else {
		policy[id] = limit
	}
	data, err := common.Marshal(policy)
	if err != nil {
		return err
	}
	if err := tx.Model(&opt).Update("value", string(data)).Error; err != nil {
		return err
	}
	return bumpSyncTopic(tx, SyncTopicOptions)
}

func PublishMinuteBillingLimits() error {
	requestRulesMutationMu.Lock()
	defer requestRulesMutationMu.Unlock()
	var options []Option
	if err := DB.Where(clause.IN{Column: clause.Column{Name: "key"}, Values: []any{minuteBillingOption, minutePacingOption}}).Find(&options).Error; err != nil {
		return err
	}
	fixed, pacing := "{}", "{}"
	for _, opt := range options {
		if opt.Key == minuteBillingOption {
			fixed = opt.Value
		} else if opt.Key == minutePacingOption {
			pacing = opt.Value
		}
	}
	return loadMinuteBillingLimits(fixed, pacing)
}

// SetSelfMinutePacing can only switch modes for an existing daily budget.
// Serialize with administrator edits and derive the budget from the locked row.
func SetSelfMinutePacing(ctx context.Context, userID int, enabled bool) error {
	if common.IsSatellite() || userID <= 0 {
		return gorm.ErrRecordNotFound
	}
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var user User
		if err := lockForUpdate(tx).Select("id", "daily_quota_limit").
			Where("status = ? AND daily_quota_limit > 0", common.UserStatusEnabled).
			First(&user, userID).Error; err != nil {
			return err
		}
		return UpdateMinutePacingWithTx(tx, &user, &enabled, true)
	})
	if err != nil {
		return err
	}
	// Republish even on a no-op retry after a previous publication failure.
	return PublishMinuteBillingLimits()
}

// Both writers lock the user before the option. Recheck authorization for an
// active plan in case a concurrent change raced the administrator's edit.
func UpdateMinutePacingWithTx(tx *gorm.DB, user *User, enable *bool, authorized bool) error {
	if common.IsSatellite() || user == nil || user.Id <= 0 {
		return common.NewMessage("Invalid parameters")
	}
	opt := Option{Key: minutePacingOption, Value: "{}"}
	if enable != nil && *enable {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&opt).Error; err != nil {
			return err
		}
	}
	result := lockForUpdate(tx).Where(&Option{Key: minutePacingOption}).Limit(1).Find(&opt)
	if result.Error != nil || result.RowsAffected == 0 {
		return result.Error
	}
	plans, err := parseMinutePacing(opt.Value)
	if err != nil {
		return err
	}
	plan, active := plans[user.Id]
	if !active && (enable == nil || !*enable) {
		return nil
	}
	if !authorized {
		return common.NewMessage("No permission to update users of same or higher permission level")
	}
	if enable != nil && !*enable {
		delete(plans, user.Id)
	} else {
		if user.DailyQuotaLimit <= 0 || user.DailyQuotaLimit > common.MaxWalletQuota {
			return common.NewMessage("Set a positive daily billing limit first.")
		}
		nodes := 1 + len(MinutePacingPeers())
		if plan.Daily == int64(user.DailyQuotaLimit) && plan.Nodes == nodes {
			return nil
		}
		plan.Daily = int64(user.DailyQuotaLimit)
		plan.Nodes = nodes
		plans[user.Id] = plan
	}
	return saveMinutePacing(tx, &opt, plans)
}

func saveMinutePacing(tx *gorm.DB, opt *Option, plans map[int]MinuteBillingPace) error {
	data, err := common.Marshal(plans)
	if err != nil {
		return err
	}
	if err := tx.Model(opt).Update("value", string(data)).Error; err != nil {
		return err
	}
	return bumpSyncTopic(tx, SyncTopicOptions)
}

// A profile only shapes pacing. Never use a dashboard projection to determine
// the remaining funds. Normalize each complete day separately so one burst
// cannot dominate the following fortnight. Keep some room for new hours.
func minutePacingWeights(history [14][24]int64) [24]uint32 {
	var shape [24]float64
	days := 0
	for _, daily := range history {
		var sum int64
		for _, amount := range daily {
			if amount < 0 || amount > common.MaxWalletQuota-sum {
				sum = 0
				break
			}
			sum += amount
		}
		if sum == 0 {
			continue
		}
		days++
		for hour, amount := range daily {
			shape[hour] += float64(amount) / float64(sum)
		}
	}
	var weights [24]uint32
	if days < 3 {
		return weights
	}
	// A peak in past evenings may never materialize today. Keep the current
	// hour at least as heavy as the mean of the hours still to come. Even
	// partway through an hour, the next minute then receives at least its
	// even share of the uncommitted budget. Busy hours can still get more.
	var later uint32
	for hour := len(weights) - 1; hour >= 0; hour-- {
		weight := uint32(math.Round(1_000_000 * (0.75*shape[hour]/float64(days) + 0.25/24)))
		if n := uint32(len(weights) - 1 - hour); n > 0 {
			weight = max(weight, (later+n-1)/n)
		}
		weights[hour] = weight
		later += weight
	}
	return weights
}

// The primary refreshes a bounded set once a day outside of the request
// path. A new or sparse account uses even pacing until its profile is ready.
func RefreshMinuteBillingProfiles(ctx context.Context, day int64) error {
	p := publishedBillingLimits.Load()
	if common.IsSatellite() || p == nil || len(p.dynamic) == 0 {
		return nil
	}
	var ids []int
	nodes := 1 + len(MinutePacingPeers())
	for id, plan := range p.dynamic {
		if plan.Day < day || plan.Nodes != nodes {
			ids = append(ids, id)
			if len(ids) == 40 {
				break
			}
		}
	}
	if len(ids) == 0 {
		return nil
	}
	first := day - 14*86400
	var rows []struct {
		UserID    int
		CreatedAt int64
		Amount    int64
	}
	err := DB.WithContext(ctx).Model(&QuotaData{}).
		Select("user_id, created_at, SUM(quota) AS amount").
		Where("user_id IN ? AND created_at >= ? AND created_at < ?", ids, first, day).
		Group("user_id, created_at").Find(&rows).Error
	if err != nil {
		return err
	}
	history := make(map[int]*[14][24]int64, len(ids))
	for _, id := range ids {
		history[id] = new([14][24]int64)
	}
	for _, row := range rows {
		h := (row.CreatedAt - first) / 3600
		if row.CreatedAt%3600 == 0 && h >= 0 && h < 14*24 && history[row.UserID] != nil {
			history[row.UserID][h/24][h%24] = row.Amount
		}
	}
	// Re-read the current policy under the same lock as the editor. Never
	// restore a disabled plan or overwrite a concurrent change of budget.
	err = DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var opt Option
		if err := lockForUpdate(tx).Where(&Option{Key: minutePacingOption}).First(&opt).Error; err != nil {
			return err
		}
		plans, err := parseMinutePacing(opt.Value)
		if err != nil {
			return err
		}
		changed := false
		for id, amounts := range history {
			plan, ok := plans[id]
			if !ok || plan.Day > day || plan.Day == day && plan.Nodes == nodes {
				continue
			}
			plan.Day, plan.Hours = day, minutePacingWeights(*amounts)
			plan.Nodes = nodes
			plans[id] = plan
			changed = true
		}
		if !changed {
			return nil
		}
		return saveMinutePacing(tx, &opt, plans)
	})
	if err != nil {
		return err
	}
	return PublishMinuteBillingLimits()
}

type MinuteBillingTotal struct {
	Today, Previous int64
	Reserved        int64
	// On a satellite this is the last signed share of the other nodes.
	// It is only used for daily funds, never as new spending after restart.
	PeerUsed, PeerReserved, PeerRevision int64
}

// Read the indexed settlement totals on both sides of midnight. A stream can
// finish after the day on which it was admitted. Keep today's reservations
// separate. They affect available daily funds, never the 60 s spend.
func ReadMinuteBillingTotals(ctx context.Context, users []int, day int64) (map[int]MinuteBillingTotal, error) {
	var state DailyQuotaHistoryState
	if err := DB.WithContext(ctx).Select("projection_ready").Where("node_id = ?", DailyQuotaNodeID()).Find(&state).Error; err != nil {
		return nil, err
	}
	if !state.ProjectionReady {
		return nil, ErrDailyQuotaInitializing
	}
	totals := make(map[int]MinuteBillingTotal, len(users))
	for part := range slices.Chunk(users, 400) {
		var rows []UserDailyQuota
		if err := DB.WithContext(ctx).
			Select("user_id", "day", "used", "reserved", "external_used", "external_reserved", "snapshot_ready", "snapshot_revision").
			Where("user_id IN ? AND day IN ?", part, []int64{day - 86400, day}).Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row.Used < -common.MaxWalletQuota || row.Used > common.MaxWalletQuota || row.Reserved < 0 || row.Reserved > common.MaxWalletQuota {
				return nil, ErrDailyQuotaUnavailable
			}
			amount := totals[row.UserID]
			if row.Day == day {
				amount.Today = row.Used
				amount.Reserved = row.Reserved
				if row.SnapshotReady && common.IsSatellite() {
					if row.ExternalUsed < -common.MaxWalletQuota || row.ExternalUsed > common.MaxWalletQuota || row.ExternalReserved < 0 || row.ExternalReserved > common.MaxWalletQuota {
						return nil, ErrDailyQuotaUnavailable
					}
					amount.PeerUsed, amount.PeerReserved, amount.PeerRevision = row.ExternalUsed, row.ExternalReserved, row.SnapshotRevision
				}
			} else {
				amount.Previous = row.Used
			}
			totals[row.UserID] = amount
		}
	}
	return totals, nil
}
