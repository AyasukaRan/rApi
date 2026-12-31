package model

import (
	"context"
	"errors"
	"strconv"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// TaskSettlement is committed with the terminal task. Funds and the delivery
// outbox then commit together, so a worker restart never repeats a charge.
type TaskSettlement struct {
	Entity        string `gorm:"type:varchar(16);primaryKey"`
	TaskID        int64  `gorm:"primaryKey;autoIncrement:false"`
	EventID       string `gorm:"type:varchar(64);uniqueIndex"`
	PreviousQuota int
	ActualQuota   int
	Payload       string `gorm:"type:text"`
	Settled       bool   `gorm:"index:idx_task_settlement_pending,priority:1"`
	LogDelivered  bool   `gorm:"index:idx_task_settlement_pending,priority:2"`
	ReportClaimed bool
	CreatedAt     int64
}

type taskSettlementMySQL struct {
	TaskSettlement `gorm:"embedded"`
	Payload        string `gorm:"type:longtext"`
}

func (taskSettlementMySQL) TableName() string { return "task_settlements" }

type taskSettlementPayload struct {
	Log   *Log
	Daily *DailyQuotaOperation
}

func InitTaskSettlementStore() error {
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil
	}
	if common.UsingMainDatabase(common.DatabaseTypeMySQL) {
		if err := DB.AutoMigrate(&taskSettlementMySQL{}); err != nil {
			return err
		}
	} else if err := DB.AutoMigrate(&TaskSettlement{}); err != nil {
		return err
	}
	if err := DB.AutoMigrate(&SatelliteLogReceipt{}); err != nil {
		return err
	}
	return LOG_DB.AutoMigrate(&SatelliteLogReceipt{})
}

// CommitTaskTerminal freezes the computed amount before making the task
// terminal. The previous state predicate also fences a late polling response.
func CommitTaskTerminal(ctx context.Context, task *Task, from TaskStatus, actual int, log *Log, daily bool) (bool, error) {
	if task == nil || task.ID <= 0 || (task.Status != TaskStatusSuccess && task.Status != TaskStatusFailure) || actual < 0 || actual > common.MaxQuota || task.Quota < 0 || task.Quota > common.MaxQuota {
		return false, errors.New("invalid task settlement")
	}
	if from == TaskStatusSuccess || from == TaskStatusFailure {
		return false, nil
	}
	won := false
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(task).Where("status = ?", from).Select("*").Updates(task)
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		if err := stageTaskSettlement(tx, "task", task, actual, log, daily); err != nil {
			return err
		}
		won = true
		return nil
	})
	return won && err == nil, err
}

// CommitMidjourneyTerminal uses the same ledger as task plugins; its distinct
// entity prevents equal numeric IDs in the two source tables from colliding.
func CommitMidjourneyTerminal(ctx context.Context, task *Midjourney, from string, log *Log, daily bool) (bool, error) {
	if task == nil || task.Id <= 0 || task.Quota < 0 || task.Quota > common.MaxQuota || task.Status != "FAILURE" || task.Progress != "100%" {
		return false, errors.New("invalid Midjourney settlement")
	}
	won := false
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		result := tx.Model(task).Where("status = ? AND progress <> ?", from, "100%").Select("*").Updates(task)
		if result.Error != nil || result.RowsAffected == 0 {
			return result.Error
		}
		billingTask := &Task{ID: int64(task.Id), UserId: task.UserId, ChannelId: task.GetBillingChannelId(), Quota: task.Quota, SubmitTime: task.SubmitTime / 1000}
		billingTask.PrivateData.TokenId = task.TokenId
		if err := stageTaskSettlement(tx, "midjourney", billingTask, 0, log, daily); err != nil {
			return err
		}
		won = true
		return nil
	})
	return won && err == nil, err
}

func stageTaskSettlement(tx *gorm.DB, entity string, task *Task, actual int, log *Log, daily bool) error {
	intent := TaskSettlement{Entity: entity, TaskID: task.ID, EventID: "task:" + common.GetUUID(), PreviousQuota: task.Quota, ActualQuota: actual, CreatedAt: common.GetTimestamp()}
	payload := taskSettlementPayload{Log: log}
	if daily && actual != task.Quota {
		startedAt := task.SubmitTime
		if execution := task.PrivateData.Execution; execution != nil {
			if execution.RequestStartedAt > 0 {
				startedAt = execution.RequestStartedAt
			} else if execution.RequestID != "" {
				var original DailyQuotaOutbox
				if err := tx.Where("request_id = ?", execution.RequestID).Find(&original).Error; err != nil {
					return err
				}
				if original.StartedAt > 0 {
					startedAt = original.StartedAt
				}
			}
		}
		if startedAt <= 0 {
			startedAt = intent.CreatedAt
		}
		payload.Daily = &DailyQuotaOperation{RequestID: intent.EventID, UserID: task.UserId, ChannelID: task.ChannelId, StartedAt: startedAt, Revision: 1, Action: "history", Amount: int64(actual) - int64(task.Quota), Retain: true}
		if err := ValidateDailyQuotaOperation(*payload.Daily); err != nil {
			return err
		}
	}
	if log != nil {
		log.RequestId = intent.EventID
	}
	encoded, err := common.Marshal(payload)
	if err != nil {
		return err
	}
	intent.Payload = string(encoded)
	return tx.Create(&intent).Error
}

func PendingTaskSettlements(ctx context.Context, limit int) ([]TaskSettlement, error) {
	var rows []TaskSettlement
	err := DB.WithContext(ctx).Where("settled = ? OR log_delivered = ? OR report_claimed = ?", false, false, false).Order("task_id").Limit(min(max(limit, 1), 64)).Find(&rows).Error
	return rows, err
}

// ApplyTaskSettlement uses direct transactional writes, never the asynchronous
// quota cache/batch helpers. The task row orders concurrent retries.
func ApplyTaskSettlement(ctx context.Context, entity string, id int64) (int, error) {
	delta := 0
	var userID, tokenID int
	var tokenKey string
	err := DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var task Task
		var source any = &task
		switch entity {
		case "task":
			if err := lockForUpdate(tx).First(&task, id).Error; err != nil {
				return err
			}
		case "midjourney":
			var mj Midjourney
			if err := lockForUpdate(tx).First(&mj, id).Error; err != nil {
				return err
			}
			task = Task{ID: id, UserId: mj.UserId, ChannelId: mj.GetBillingChannelId(), Quota: mj.Quota}
			task.PrivateData.TokenId = mj.TokenId
			source = &mj
		default:
			return errors.New("invalid task settlement entity")
		}
		var intent TaskSettlement
		if err := tx.First(&intent, "entity = ? AND task_id = ?", entity, id).Error; err != nil {
			return err
		}
		userID, tokenID = task.UserId, task.PrivateData.TokenId
		if intent.Settled {
			return nil
		}
		if task.Quota != intent.PreviousQuota {
			return errors.New("task settlement baseline changed")
		}
		var payload taskSettlementPayload
		if err := common.UnmarshalJsonStr(intent.Payload, &payload); err != nil {
			return err
		}
		amount := int64(intent.ActualQuota) - int64(intent.PreviousQuota)
		if amount != 0 {
			walletDelta := -amount
			if task.PrivateData.BillingSource == "subscription" && task.PrivateData.SubscriptionId > 0 {
				walletDelta = 0
			}
			before, _, err := satelliteAccountingEntity(tx, "user", task.UserId, true)
			if err != nil {
				return err
			}
			if err := recordSatelliteAccountingMutation(tx, before, walletDelta, amount, 0); err != nil {
				return err
			}
			if err := writeSatelliteAccountingEntity(tx, before, walletDelta, amount, 0); err != nil {
				return err
			}
			if walletDelta == 0 {
				var sub UserSubscription
				if err := lockForUpdate(tx).First(&sub, task.PrivateData.SubscriptionId).Error; err != nil {
					return err
				}
				if common.IsSatellite() {
					if task.PrivateData.Execution == nil || task.PrivateData.Execution.RequestID == "" {
						return ErrSatelliteAccounting
					}
					var record SubscriptionPreConsumeRecord
					if err := tx.Where("request_id = ? AND user_subscription_id = ?", task.PrivateData.Execution.RequestID, sub.Id).First(&record).Error; err != nil {
						return err
					}
					if record.FreeAllowance || record.PeriodGeneration > sub.ResetGeneration {
						return ErrSatelliteAccounting
					}
					if err := applySatelliteSubscriptionDelta(tx, &sub, record.PeriodGeneration, amount); err != nil {
						return err
					}
				} else {
					used, err := satelliteAccountingAdd(sub.AmountUsed, amount)
					if err != nil {
						return err
					}
					used = max(used, 0)
					if sub.AmountTotal > 0 && used > sub.AmountTotal && used > sub.AmountUsed {
						return errors.New("subscription used exceeds total")
					}
					if err := tx.Model(&sub).Update("amount_used", used).Error; err != nil {
						return err
					}
				}
			}
			for _, entity := range []string{"token", "channel"} {
				entityID := task.ChannelId
				quotaDelta := int64(0)
				if entity == "token" {
					entityID, quotaDelta = tokenID, -amount
				}
				if entityID <= 0 {
					continue
				}
				before, key, err := satelliteAccountingEntity(tx, entity, entityID, true)
				if errors.Is(err, gorm.ErrRecordNotFound) {
					continue
				}
				if err != nil {
					return err
				}
				if entity == "token" {
					tokenKey = key
				}
				if err := recordSatelliteAccountingMutation(tx, before, quotaDelta, amount, 0); err != nil {
					return err
				}
				if err := writeSatelliteAccountingEntity(tx, before, quotaDelta, amount, 0); err != nil {
					return err
				}
			}
			if op := payload.Daily; op != nil {
				if err := applyDailyQuotaOperation(tx, DailyQuotaNodeID(), *op, false, true); err != nil {
					return err
				}
				row := DailyQuotaOutbox{RequestID: op.RequestID, UserID: op.UserID, ChannelID: op.ChannelID, StartedAt: op.StartedAt, Revision: op.Revision, Action: op.Action, Amount: op.Amount, Pending: true, Retain: true, LocalRevision: op.Revision}
				if err := tx.Create(&row).Error; err != nil {
					return err
				}
			}
		}
		if err := tx.Model(source).Update("quota", intent.ActualQuota).Error; err != nil {
			return err
		}
		if err := tx.Model(&intent).Update("settled", true).Error; err != nil {
			return err
		}
		delta = int(amount)
		return nil
	})
	if err != nil {
		return 0, err
	}
	// Invalidation is replayable even if the previous worker died after commit.
	if userID > 0 {
		invalidateSatelliteAccountingCache("user", userID, "")
	}
	if tokenID > 0 {
		if tokenKey == "" {
			var token Token
			if err := DB.Unscoped().Select("key").First(&token, tokenID).Error; err == nil {
				tokenKey = token.Key
			}
		}
		if tokenKey != "" {
			invalidateSatelliteAccountingCache("token", tokenID, tokenKey)
		}
	}
	return delta, nil
}

// DeliverTaskSettlementLog commits a receipt beside the log. A lost ACK can
// repeat this function, including with a separately configured log database.
func DeliverTaskSettlementLog(ctx context.Context, entity string, id int64) error {
	var intent TaskSettlement
	if err := DB.WithContext(ctx).First(&intent, "entity = ? AND task_id = ?", entity, id).Error; err != nil {
		return err
	}
	if intent.LogDelivered {
		return nil
	}
	if !intent.Settled {
		return errors.New("task settlement is pending")
	}
	var payload taskSettlementPayload
	if err := common.UnmarshalJsonStr(intent.Payload, &payload); err != nil {
		return err
	}
	log := payload.Log
	if log != nil {
		if op := payload.Daily; op != nil {
			log.DailyQuotaRecorded = true
			log.DailyQuotaOperationID, log.DailyQuotaStartedAt, log.DailyQuotaAction = op.RequestID, op.StartedAt, op.Action
		}
		err := LOG_DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			receipt := SatelliteLogReceipt{SourceNode: "task-settlement", Kind: "task_settlement", SourceID: intent.EventID, CreatedAt: intent.CreatedAt}
			claim := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt)
			if claim.Error != nil {
				return claim.Error
			}
			if claim.RowsAffected == 0 {
				if err := tx.Where("source_node = ? AND kind = ? AND source_id = ?", receipt.SourceNode, receipt.Kind, receipt.SourceID).First(&receipt).Error; err != nil {
					return err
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
			if err := projectSatelliteLogQuota(tx, "task-settlement", intent.EventID, log); err != nil {
				return err
			}
		}
		return tx.Model(&TaskSettlement{}).Where("entity = ? AND task_id = ? AND settled = ?", entity, id, true).Updates(map[string]any{"log_delivered": true, "payload": ""}).Error
	}); err != nil {
		return err
	}
	if log != nil {
		usageLiveFeed.committed(log)
	}
	return nil
}

// Plugin reports keep their existing at-most-once contract; unlike money,
// external plugin side effects cannot join the database transaction.
func ClaimTaskSettlementReport(ctx context.Context, entity string, id int64) (bool, error) {
	result := DB.WithContext(ctx).Model(&TaskSettlement{}).
		Where("entity = ? AND task_id = ? AND settled = ? AND log_delivered = ? AND report_claimed = ?", entity, id, true, true, false).
		Update("report_claimed", true)
	return result.RowsAffected > 0, result.Error
}
