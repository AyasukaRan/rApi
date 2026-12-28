package model

import (
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Only the exceptions travel in the existing signed options snapshot. A
// missing entry preserves the global trace policy without a database read.
const userTraceOption = "UserRequestTraceErrorsOnly"

var traceErrorsOnlyUsers atomic.Pointer[map[int]bool]

func UserTraceErrorsOnly(userID int) bool {
	users := traceErrorsOnlyUsers.Load()
	return users != nil && (*users)[userID]
}

func parseTraceErrorsOnlyUsers(value string) (map[int]bool, error) {
	var users map[int]bool
	if err := common.UnmarshalJsonStr(value, &users); err != nil {
		return nil, err
	}
	if users == nil {
		return nil, common.NewMessage("Invalid parameters")
	}
	for id, enabled := range users {
		if id <= 0 || !enabled {
			return nil, common.NewMessage("Invalid parameters")
		}
	}
	return users, nil
}

func loadTraceErrorsOnlyUsers(value string) error {
	users, err := parseTraceErrorsOnlyUsers(value)
	if err != nil {
		return err
	}
	traceErrorsOnlyUsers.Store(&users)
	return nil
}

func UpdateUserTraceWithTx(tx *gorm.DB, userID int, errorsOnly bool) error {
	if userID <= 0 || common.IsSatellite() {
		return common.NewMessage("Invalid parameters")
	}
	opt := Option{Key: userTraceOption, Value: "{}"}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&opt).Error; err != nil {
		return err
	}
	if err := lockForUpdate(tx).Where(&Option{Key: userTraceOption}).First(&opt).Error; err != nil {
		return err
	}
	users, err := parseTraceErrorsOnlyUsers(opt.Value)
	if err != nil || users[userID] == errorsOnly {
		return err
	}
	if errorsOnly {
		users[userID] = true
	} else {
		delete(users, userID)
	}
	data, err := common.Marshal(users)
	if err != nil {
		return err
	}
	if err := tx.Model(&opt).Update("value", string(data)).Error; err != nil {
		return err
	}
	return bumpSyncTopic(tx, SyncTopicOptions)
}

func PublishUserTracePolicy() error {
	requestRulesMutationMu.Lock()
	defer requestRulesMutationMu.Unlock()
	var opt Option
	if err := DB.Where(&Option{Key: userTraceOption}).First(&opt).Error; err != nil {
		return err
	}
	return loadTraceErrorsOnlyUsers(opt.Value)
}
