package model

import (
	"context"
	"errors"
	"maps"
	"reflect"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"gorm.io/gorm"
)

const RollingBalanceSource = "rolling_1h_6h_24h"

type ChannelDailyBalanceWeighting struct {
	Enabled bool `json:"enabled"`
}

type ChannelDailyAccountUsage struct {
	Account               string   `json:"account"`
	KeyIdentities         []string `json:"key_identities"`
	Currency              string   `json:"currency"`
	StartBalance          string   `json:"start_balance"`
	EndBalance            string   `json:"end_balance"`
	GatewayUsage          string   `json:"gateway_usage"`
	ExternalUsage         string   `json:"external_usage"`
	Requests              int64    `json:"requests"`
	EstimatedRequests     int64    `json:"estimated_requests,omitempty"`
	ConfirmedFreeRequests int64    `json:"confirmed_free_requests,omitempty"`
	// Percentages follow the result's ordered rolling windows.
	WindowShares            []float64 `json:"window_shares,omitempty"`
	TargetShare             *float64  `json:"target_share,omitempty"`
	UnconfirmedRequests     int64     `json:"unconfirmed_requests,omitempty"`
	ExternalUsageUpperBound bool      `json:"external_usage_upper_bound,omitempty"`
	PriceVersions           []string  `json:"price_versions"`
	Status                  string    `json:"status"`
	StartedAt               int64     `json:"started_at"`
	EndedAt                 int64     `json:"ended_at"`
	Evidence                string    `json:"evidence,omitempty"`
}

func ListDailyBalanceWeightChannels(ctx context.Context) ([]*Channel, error) {
	var rows []*Channel
	err := DB.WithContext(ctx).Where("type = ?", constant.ChannelTypeDeepSeek).Order("id").Find(&rows).Error
	return rows, err
}

func (channel *Channel) BalanceHistoryIdentityByKey() (map[string]string, error) {
	identities, err := channelBalanceHistoryIdentities(channel)
	if err != nil {
		return nil, err
	}
	result := make(map[string]string, len(identities))
	for index, key := range channel.relayKeys() {
		result[channel.KeyIdentity(key)] = identities[index]
	}
	return result, nil
}

type ChannelDailyWeightResult struct {
	Day                      string                     `json:"day"`
	CheckedAt                int64                      `json:"checked_at"`
	Status                   string                     `json:"status"`
	AppliedDay               string                     `json:"applied_day,omitempty"`
	Source                   string                     `json:"source,omitempty"`
	StartedAt                int64                      `json:"started_at,omitempty"`
	EndedAt                  int64                      `json:"ended_at,omitempty"`
	AppliedSource            string                     `json:"applied_source,omitempty"`
	AppliedStartedAt         int64                      `json:"applied_started_at,omitempty"`
	AppliedEndedAt           int64                      `json:"applied_ended_at,omitempty"`
	AppliedAt                int64                      `json:"applied_at,omitempty"`
	Windows                  []ChannelWeightWindow      `json:"windows,omitempty"`
	Accounts                 []ChannelDailyAccountUsage `json:"accounts,omitempty"`
	Weights                  map[string]int             `json:"weights,omitempty"`
	BalanceConfigurationHash string                     `json:"balance_configuration_hash,omitempty"`
}

type ChannelWeightWindow struct {
	Hours     int     `json:"hours"`
	StartedAt int64   `json:"started_at"`
	Weight    float64 `json:"weight"`
}

// PendingUsage distinguishes a provisional allocation from a settled day.
// Only the primary's background job revisits these records.
func (r *ChannelDailyWeightResult) PendingUsage() bool {
	if r.Source != "calendar_day" {
		return false
	}
	if r.Status == "usage_incomplete" {
		return true
	}
	for _, account := range r.Accounts {
		if account.UnconfirmedRequests > 0 {
			return true
		}
	}
	return false
}

func (channel *Channel) ApplyDailyBalanceWeighting(input *ChannelDailyBalanceWeighting) error {
	if input == nil {
		return nil
	}
	config := *input
	if config.Enabled {
		if channel.Type != constant.ChannelTypeDeepSeek || !channel.ChannelInfo.IsMultiKey || channel.ChannelInfo.MultiKeyMode != constant.MultiKeyModeWeightedUsage ||
			!common.LogConsumeEnabled {
			return common.NewMessage("Invalid parameters")
		}
	}
	if previous := channel.ChannelInfo.DailyBalanceWeighting; previous == nil || previous.Enabled != config.Enabled {
		channel.ChannelInfo.DailyBalanceWeights = nil
	}
	channel.ChannelInfo.DailyBalanceWeighting = &config
	return nil
}

// Call under the channel's existing configuration write lock, never on relay.
func (channel *Channel) retainDailyBalanceWeights() {
	result := channel.ChannelInfo.DailyBalanceWeights
	if result == nil {
		return
	}
	configuration, err := channelBalanceConfigurationHash(channel)
	if err != nil || configuration != result.BalanceConfigurationHash ||
		channel.Type != constant.ChannelTypeDeepSeek || !channel.ChannelInfo.IsMultiKey || channel.ChannelInfo.MultiKeyMode != constant.MultiKeyModeWeightedUsage {
		channel.ChannelInfo.DailyBalanceWeights = nil
	}
}

// EffectiveRoutingWeightForKey reads only the last completed background result.
func (channel *Channel) EffectiveRoutingWeightForKey(key string) int {
	config, result := channel.ChannelInfo.DailyBalanceWeighting, channel.ChannelInfo.DailyBalanceWeights
	if channel.Type == constant.ChannelTypeDeepSeek && channel.ChannelInfo.IsMultiKey && channel.ChannelInfo.MultiKeyMode == constant.MultiKeyModeWeightedUsage && config != nil && config.Enabled && result != nil {
		if weight := result.Weights[channel.KeyIdentity(key)]; weight >= 1 && weight <= 1000 {
			return weight
		}
	}
	return channel.RoutingWeightForKey(key)
}

// RoutingTargetAppliedAt refuses to date a manual status edit back to an
// earlier weight update. Disabled Keys have no assigned rolling weight.
func (channel *Channel) RoutingTargetAppliedAt(weights map[string]int) int64 {
	applied := channel.ChannelInfo.DailyBalanceWeights
	if applied == nil || applied.AppliedSource != RollingBalanceSource || applied.AppliedAt <= 0 {
		return 0
	}
	active := 0
	for id, weight := range weights {
		if applied.Weights[id] != weight {
			return 0
		}
		if weight > 0 {
			active++
		}
	}
	if active != len(applied.Weights) {
		return 0
	}
	return applied.AppliedAt
}

// SaveChannelDailyWeights rejects a result computed across an administrator edit.
func SaveChannelDailyWeights(ctx context.Context, source *Channel, result *ChannelDailyWeightResult) error {
	if source == nil || result == nil || common.IsSatellite() {
		return errors.New("invalid daily key weight result")
	}
	_, revision, err := source.KeyConfiguration()
	if err != nil {
		return err
	}
	sourceConfiguration, err := channelBalanceConfigurationHash(source)
	if err != nil {
		return err
	}
	if common.UsingMainDatabase(common.DatabaseTypeSQLite) {
		lock := sqliteChannelKeyLock(source.Id)
		lock.Lock()
		defer lock.Unlock()
	}
	changed := false
	err = DB.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var current Channel
		if err := lockForUpdate(tx).First(&current, source.Id).Error; err != nil {
			return err
		}
		_, latest, err := current.KeyConfiguration()
		if err != nil {
			return err
		}
		currentConfiguration, err := channelBalanceConfigurationHash(&current)
		if err != nil {
			return err
		}
		if latest != revision || currentConfiguration != sourceConfiguration {
			return errors.New("channel configuration changed during daily weight calculation")
		}
		result.BalanceConfigurationHash = currentConfiguration
		if previous := current.ChannelInfo.DailyBalanceWeights; previous != nil {
			if previous.CheckedAt > result.CheckedAt {
				return errors.New("a newer daily weight calculation already completed")
			}
			if result.Status != "ready" && previous.BalanceConfigurationHash == currentConfiguration {
				result.Weights, result.AppliedDay = maps.Clone(previous.Weights), previous.AppliedDay
				result.AppliedSource, result.AppliedStartedAt, result.AppliedEndedAt = previous.AppliedSource, previous.AppliedStartedAt, previous.AppliedEndedAt
				result.AppliedAt = previous.AppliedAt
				if previous.AppliedSource == RollingBalanceSource && result.Source == RollingBalanceSource {
					result.Accounts, result.Windows = previous.Accounts, previous.Windows
					result.StartedAt, result.EndedAt = previous.AppliedStartedAt, previous.AppliedEndedAt
				}
			}
			if result.Status == "ready" && result.Source == RollingBalanceSource &&
				(previous.AppliedSource == RollingBalanceSource && previous.AppliedEndedAt >= result.EndedAt ||
					source.ChannelInfo.DailyBalanceWeights == nil || previous.CheckedAt != source.ChannelInfo.DailyBalanceWeights.CheckedAt) {
				return errors.New("rolling weights changed during calculation")
			}
			comparable := *previous
			comparable.CheckedAt = result.CheckedAt
			// An unchanged provisional result still needs its next review
			// deferred. Otherwise every scheduler tick rescans the entire day.
			if reflect.DeepEqual(&comparable, result) && !result.PendingUsage() {
				return nil
			}
		}
		current.ChannelInfo.DailyBalanceWeights = result
		changed = true
		return tx.Model(&current).Update("channel_info", current.ChannelInfo).Error
	})
	if err == nil && changed {
		BumpSyncTopic(SyncTopicChannels)
	}
	return err
}

// ListChannelDailyUsagePage seeks within the existing (created_at, id) index.
// IDs alone can start a daily scan at the beginning of the entire log history.
func ListChannelDailyUsagePage(ctx context.Context, channelID int, start, end int64, afterID int) ([]Log, error) {
	var rows []Log
	err := LOG_DB.WithContext(ctx).Select("id", "channel_id", "created_at", "type", "model_name", "prompt_tokens", "completion_tokens", "is_stream", "other").
		Where("channel_id = ? AND created_at >= ? AND created_at < ?", channelID, start, end).
		Where("(created_at > ? OR id > ?)", start, afterID).
		Where("type IN ?", []int{LogTypeConsume, LogTypeError, LogTypeTestConsume}).Order("created_at, id").Limit(256).Find(&rows).Error
	return rows, err
}
