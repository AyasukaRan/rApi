package model

import (
	"maps"
	"math"
	"strings"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// This option travels with the existing signed configuration snapshot. Only
// positive limits are stored. A zero in an admin patch removes one override.
const userConcurrencyOption = "UserNodeConcurrencyLimits"

type userConcurrencyPolicy map[int]map[string]int

var publishedUserConcurrency atomic.Pointer[userConcurrencyPolicy]

func UserConcurrencyLimit(userID int, node string) int {
	if snapshot := publishedUserConcurrency.Load(); snapshot != nil {
		return (*snapshot)[userID][node]
	}
	return 0
}

// Return an independent map so the console can also list unlimited nodes.
func UserConcurrencyLimits(userID int) map[string]int {
	limits := make(map[string]int)
	if snapshot := publishedUserConcurrency.Load(); snapshot != nil {
		maps.Copy(limits, (*snapshot)[userID])
	}
	return limits
}

func parseUserConcurrencyLimits(value string) (userConcurrencyPolicy, error) {
	var policies userConcurrencyPolicy
	if err := common.UnmarshalJsonStr(value, &policies); err != nil {
		return nil, err
	}
	if policies == nil {
		return nil, common.NewMessage("Invalid parameters")
	}
	for id, limits := range policies {
		if id <= 0 || len(limits) == 0 {
			return nil, common.NewMessage("Invalid parameters")
		}
		for node, limit := range limits {
			if node == "" || node != strings.TrimSpace(node) || limit <= 0 || limit > math.MaxInt32 {
				return nil, common.NewMessage("Invalid parameters")
			}
		}
	}
	return policies, nil
}

func loadUserConcurrencyLimits(value string) error {
	policies, err := parseUserConcurrencyLimits(value)
	if err != nil {
		return err
	}
	publishedUserConcurrency.Store(&policies)
	return nil
}

// Merge only edited nodes under the option lock. Concurrent edits for other
// users or nodes must survive the same configuration publication.
func UpdateUserConcurrencyWithTx(tx *gorm.DB, userID int, changes map[string]int) error {
	if userID <= 0 || common.IsSatellite() {
		return common.NewMessage("Invalid parameters")
	}
	opt := Option{Key: userConcurrencyOption, Value: "{}"}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&opt).Error; err != nil {
		return err
	}
	if err := lockForUpdate(tx).Where(&Option{Key: userConcurrencyOption}).First(&opt).Error; err != nil {
		return err
	}
	policies, err := parseUserConcurrencyLimits(opt.Value)
	if err != nil {
		return err
	}
	next := make(map[string]int)
	maps.Copy(next, policies[userID])
	for node, n := range changes {
		if node == "" || node != strings.TrimSpace(node) || n < 0 || n > math.MaxInt32 {
			return common.NewMessage("Invalid parameters")
		}
		if n == 0 {
			delete(next, node)
		} else {
			next[node] = n
		}
	}
	if maps.Equal(policies[userID], next) {
		return nil
	}
	if len(next) == 0 {
		delete(policies, userID)
	} else {
		policies[userID] = next
	}
	data, err := common.Marshal(policies)
	if err != nil {
		return err
	}
	if err := tx.Model(&opt).Update("value", string(data)).Error; err != nil {
		return err
	}
	return bumpSyncTopic(tx, SyncTopicOptions)
}

func PublishUserConcurrencyLimits() error {
	requestRulesMutationMu.Lock()
	defer requestRulesMutationMu.Unlock()
	var opt Option
	if err := DB.Where(&Option{Key: userConcurrencyOption}).First(&opt).Error; err != nil {
		return err
	}
	return loadUserConcurrencyLimits(opt.Value)
}
