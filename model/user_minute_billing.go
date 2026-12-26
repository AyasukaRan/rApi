package model

import (
	"context"
	"maps"
	"slices"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Limits are global per account. Only the primary may edit this signed option.
const minuteBillingOption = "UserMinuteBillingLimits"

type minuteBillingPolicy map[int]int64

var publishedBillingLimits atomic.Pointer[minuteBillingPolicy]

func UserMinuteBillingLimit(id int) int64 {
	if p := publishedBillingLimits.Load(); p != nil {
		return (*p)[id]
	}
	return 0
}

func MinuteBillingEnabled() bool {
	p := publishedBillingLimits.Load()
	return p != nil && len(*p) != 0
}

func MinuteBillingUsers() []int {
	p := publishedBillingLimits.Load()
	if p == nil || len(*p) == 0 {
		return nil
	}
	return slices.Collect(maps.Keys(*p))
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

func loadMinuteBillingLimits(raw string) error {
	p, err := parseMinuteBillingLimits(raw)
	if err != nil {
		return err
	}
	publishedBillingLimits.Store(&p)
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
	var opt Option
	if err := DB.Where(&Option{Key: minuteBillingOption}).First(&opt).Error; err != nil {
		return err
	}
	return loadMinuteBillingLimits(opt.Value)
}

type MinuteBillingTotal struct {
	Today, Previous int64
}

// Read the indexed settlement totals on both sides of midnight. A stream can
// finish after the day on which it was admitted. Never include reservations.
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
		if err := DB.WithContext(ctx).Select("user_id", "day", "used").Where("user_id IN ? AND day IN ?", part, []int64{day - 86400, day}).Find(&rows).Error; err != nil {
			return nil, err
		}
		for _, row := range rows {
			if row.Used < -common.MaxWalletQuota || row.Used > common.MaxWalletQuota {
				return nil, ErrDailyQuotaUnavailable
			}
			amount := totals[row.UserID]
			if row.Day == day {
				amount.Today = row.Used
			} else {
				amount.Previous = row.Used
			}
			totals[row.UserID] = amount
		}
	}
	return totals, nil
}
