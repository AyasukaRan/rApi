package model

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"math/rand"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"

	"github.com/samber/lo"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type Channel struct {
	Id                 int     `json:"id"`
	Type               int     `json:"type" gorm:"default:0"`
	Key                string  `json:"key" gorm:"not null"`
	OpenAIOrganization *string `json:"openai_organization"`
	TestModel          *string `json:"test_model"`
	Status             int     `json:"status" gorm:"default:1"`
	Name               string  `json:"name" gorm:"index"`
	Weight             *uint   `json:"weight" gorm:"default:0"`
	CreatedTime        int64   `json:"created_time" gorm:"bigint"`
	TestTime           int64   `json:"test_time" gorm:"bigint"`
	ResponseTime       int     `json:"response_time"` // in milliseconds
	BaseURL            *string `json:"base_url" gorm:"column:base_url;default:''"`
	Other              string  `json:"other"`
	Balance            float64 `json:"balance"` // in USD
	BalanceUpdatedTime int64   `json:"balance_updated_time" gorm:"bigint"`
	Models             string  `json:"models"`
	Group              string  `json:"group" gorm:"type:varchar(64);default:'default'"`
	UsedQuota          int64   `json:"used_quota" gorm:"bigint;default:0"`
	ModelMapping       *string `json:"model_mapping" gorm:"type:text"`
	//MaxInputTokens     *int    `json:"max_input_tokens" gorm:"default:0"`
	StatusCodeMapping *string `json:"status_code_mapping" gorm:"type:varchar(1024);default:''"`
	Priority          *int64  `json:"priority" gorm:"bigint;default:0"`
	AutoBan           *int    `json:"auto_ban" gorm:"default:1"`
	OtherInfo         string  `json:"other_info"`
	Tag               *string `json:"tag" gorm:"index"`
	Setting           *string `json:"setting" gorm:"type:text"` // 渠道额外设置
	ParamOverride     *string `json:"param_override" gorm:"type:text"`
	HeaderOverride    *string `json:"header_override" gorm:"type:text"`
	Remark            *string `json:"remark" gorm:"type:varchar(255)" validate:"max=255"`
	// add after v0.8.5
	ChannelInfo ChannelInfo `json:"channel_info" gorm:"type:json"`

	OtherSettings string `json:"settings" gorm:"column:settings"` // 其他设置，存储azure版本等不需要检索的信息，详见dto.ChannelOtherSettings

	// cache info
	Keys                    []string               `json:"-" gorm:"-"`
	BalanceMonitor          *ChannelBalanceMonitor `json:"balance_monitor,omitempty" gorm:"-"`
	RelayKeyIdentity        string                 `json:"-" gorm:"-"`
	RelayKeyPriority        int64                  `json:"-" gorm:"-"`
	RelayKeyIndex           int                    `json:"-" gorm:"-"`
	RelayModelExact         bool                   `json:"-" gorm:"-"`
	RelayCredentialIdentity string                 `json:"-" gorm:"-"`
	// BalanceDetail is the last balance query in channel responses; see
	// GetBalanceDetail.
	BalanceDetail *ChannelBalanceDetail `json:"balance_detail,omitempty" gorm:"-"`
}

const ChannelStatusReasonAllKeysDisabled = "All keys are disabled"

const ErrorCodeChannelGroupUnavailable types.ErrorCode = "channel_no_group_key"

var ErrChannelDisabled = errors.New("channel is disabled")

type ChannelInfo struct {
	DailyBalanceWeighting  *ChannelDailyBalanceWeighting  `json:"daily_balance_weighting,omitempty"`
	DailyBalanceWeights    *ChannelDailyWeightResult      `json:"daily_balance_weights,omitempty"`
	BalanceRouting         *ChannelBalanceRoutingSnapshot `json:"balance_routing,omitempty"`
	KeyWeights             map[string]int                 `json:"key_weights,omitempty"`
	KeyOrder               []string                       `json:"key_order,omitempty"`
	KeyGroupPriorities     map[string]map[string]int64    `json:"key_group_priorities,omitempty"`
	KeyCostRatios          map[string]float64             `json:"key_cost_ratios,omitempty"`
	KeyGroups              map[string][]string            `json:"key_groups,omitempty"`
	IsMultiKey             bool                           `json:"is_multi_key"`                        // 是否多Key模式
	MultiKeySize           int                            `json:"multi_key_size"`                      // 多Key模式下的Key数量
	MultiKeyStatusList     map[int]int                    `json:"multi_key_status_list"`               // key状态列表，key index -> status
	MultiKeyDisabledReason map[int]string                 `json:"multi_key_disabled_reason,omitempty"` // key禁用原因列表，key index -> reason
	MultiKeyDisabledTime   map[int]int64                  `json:"multi_key_disabled_time,omitempty"`   // key禁用时间列表，key index -> time
	MultiKeyPollingIndex   int                            `json:"multi_key_polling_index"`             // 多Key模式下轮询的key索引
	MultiKeyMode           constant.MultiKeyMode          `json:"multi_key_mode"`
}

type ChannelSortOptions struct {
	SortBy    string
	SortOrder string
	IDSort    bool
}

var channelSortColumns = map[string]string{
	"id":            "id",
	"name":          "name",
	"priority":      "priority",
	"balance":       "balance",
	"response_time": "response_time",
	"test_time":     "test_time",
}

func NewChannelSortOptions(sortBy string, sortOrder string, idSort bool) ChannelSortOptions {
	normalizedSortBy := strings.ToLower(strings.TrimSpace(sortBy))
	normalizedSortOrder := strings.ToLower(strings.TrimSpace(sortOrder))
	if _, ok := channelSortColumns[normalizedSortBy]; !ok {
		normalizedSortBy = ""
		normalizedSortOrder = ""
	} else if normalizedSortOrder != "asc" {
		normalizedSortOrder = "desc"
	}

	return ChannelSortOptions{
		SortBy:    normalizedSortBy,
		SortOrder: normalizedSortOrder,
		IDSort:    idSort,
	}
}

func (options ChannelSortOptions) Apply(query *gorm.DB) *gorm.DB {
	if columnName, ok := channelSortColumns[options.SortBy]; ok {
		column := clause.Column{Name: columnName}
		if columnName == "priority" {
			// Routing treats a missing priority as zero on every database.
			column = clause.Column{Name: "COALESCE(priority, 0)", Raw: true}
		}
		return query.Order(clause.OrderByColumn{
			Column: column,
			Desc:   options.SortOrder != "asc",
		}).Order(clause.OrderByColumn{Column: clause.Column{Name: "id"}, Desc: true})
	}
	if options.IDSort {
		return query.Order(clause.OrderByColumn{
			Column: clause.Column{Name: "id"},
			Desc:   true,
		})
	}
	return query.Order(clause.OrderByColumn{
		Column: clause.Column{Name: "COALESCE(priority, 0)", Raw: true},
		Desc:   true,
	}).Order(clause.OrderByColumn{Column: clause.Column{Name: "id"}, Desc: true})
}

func resolveChannelSortOptions(idSort bool, sortOptions []ChannelSortOptions) ChannelSortOptions {
	if len(sortOptions) == 0 {
		return NewChannelSortOptions("", "", idSort)
	}
	options := sortOptions[0]
	options.IDSort = options.IDSort || idSort
	return options
}

func NormalizeChannelGroupFilter(group string) string {
	group = strings.TrimSpace(group)
	if group == "" || strings.EqualFold(group, "all") || strings.EqualFold(group, "null") {
		return ""
	}
	return group
}

func channelGroupFilterCondition() string {
	if common.UsingMainDatabase(common.DatabaseTypeMySQL) {
		return `CONCAT(',', ` + commonGroupCol + `, ',') LIKE ? ESCAPE '!'`
	}
	return `(',' || ` + commonGroupCol + ` || ',') LIKE ? ESCAPE '!'`
}

func channelGroupFilterPattern(group string) string {
	group = strings.NewReplacer(
		"!", "!!",
		"%", "!%",
		"_", "!_",
	).Replace(group)
	return "%," + group + ",%"
}

func ApplyChannelGroupFilter(query *gorm.DB, group string) *gorm.DB {
	group = NormalizeChannelGroupFilter(group)
	if group == "" {
		return query
	}
	return query.Where(channelGroupFilterCondition(), channelGroupFilterPattern(group))
}

// Value implements driver.Valuer interface
// 必须返回 string 而非 []byte:PG simple protocol 下 []byte 参数按 bytea
// 编码,写 json 列会触发 SQLSTATE 22P02。
func (c ChannelInfo) Value() (driver.Value, error) {
	b, err := common.Marshal(&c)
	if err != nil {
		return nil, err
	}
	return string(b), nil
}

// Scan implements sql.Scanner interface
func (c *ChannelInfo) Scan(value any) error {
	return common.Unmarshal(jsonScanBytes(value), c)
}

func (channel *Channel) GetKeys() []string {
	if channel.Key == "" {
		return []string{}
	}
	if len(channel.Keys) > 0 {
		return channel.Keys
	}
	trimmed := strings.TrimSpace(channel.Key)
	// If the key starts with '[', try to parse it as a JSON array (e.g., for Vertex AI scenarios)
	if strings.HasPrefix(trimmed, "[") {
		var arr []json.RawMessage
		if err := common.Unmarshal([]byte(trimmed), &arr); err == nil {
			res := make([]string, len(arr))
			for i, v := range arr {
				res[i] = string(v)
			}
			return res
		}
	}
	// Otherwise, fall back to splitting by newline
	keys := strings.Split(strings.Trim(channel.Key, "\n"), "\n")
	return keys
}

const ErrorCodeChannelBalanceUnavailable types.ErrorCode = "insufficient_channel_balance"

func (channel *Channel) GetNextEnabledKey() (string, int, *types.NewAPIError) {
	return channel.nextEnabledKey(nil)
}

// GetNextRelayKey applies monitored balances only to real upstream requests.
// Administrative queries and probes keep using GetNextEnabledKey.
func (channel *Channel) GetNextRelayKey(batchRequest ...bool) (string, int, *types.NewAPIError) {
	return channel.nextEnabledKey(channelNegativeBalanceKeysForRelay(channel, len(batchRequest) > 0 && batchRequest[0]))
}

// GetNextRelayKeyForModel excludes failed probes as well as known debt without
// changing the key status or preventing administrative tests from recovering it.
type RelayKeySelection struct {
	Channel           *Channel
	Key               string
	Index             int
	UpstreamCostRatio *float64
	BatchBaseURL      string
}

func (channel *Channel) GetNextRelayKeyForModel(modelName string, batchRequest bool, groups ...string) (string, int, *types.NewAPIError) {
	selected, err := channel.SelectRelayKeyForModel(modelName, batchRequest, groups...)
	return selected.Key, selected.Index, err
}

func (channel *Channel) SelectRelayKeyForModel(modelName string, batchRequest bool, groups ...string) (RelayKeySelection, *types.NewAPIError) {
	if len(groups) > 0 {
		// Permission changes must not wait for another instance's routing cache.
		var current Channel
		if err := DB.Select("id", commonKeyCol, commonGroupCol, "channel_info", "status", "setting", "base_url").First(&current, channel.Id).Error; err != nil {
			return RelayKeySelection{}, types.NewError(err, types.ErrorCodeGetChannelFailed, types.ErrOptionWithSkipRetry())
		}
		if current.Status != common.ChannelStatusEnabled {
			return RelayKeySelection{}, types.NewError(ErrChannelDisabled, types.ErrorCodeGetChannelFailed, types.ErrOptionWithSkipRetry())
		}
		if (current.ChannelInfo.IsMultiKey || channel.RelayKeyIdentity != "") && !slices.Contains(current.GetGroups(), groups[0]) {
			return RelayKeySelection{}, types.NewError(errors.New("channel has no available key for this group"), ErrorCodeChannelGroupUnavailable, types.ErrOptionWithSkipRetry(), types.ErrOptionWithStatusCode(http.StatusServiceUnavailable))
		}
		snapshot := *channel
		snapshot.Key, snapshot.Keys = current.Key, nil
		snapshot.ChannelInfo, snapshot.Group, snapshot.Setting = current.ChannelInfo, current.Group, current.Setting
		snapshot.BaseURL = current.BaseURL
		channel = &snapshot
	}
	negativeKeys := channelNegativeBalanceKeysForRelay(channel, batchRequest)
	if len(groups) > 0 && len(channel.ChannelInfo.KeyGroups) > 0 {
		if !channel.HasEnabledKeyForGroup(groups[0]) {
			return RelayKeySelection{}, types.NewError(errors.New("channel has no available key for this group"), ErrorCodeChannelGroupUnavailable, types.ErrOptionWithSkipRetry(), types.ErrOptionWithStatusCode(http.StatusServiceUnavailable))
		}
		if batchRequest {
			_, batchKey := channel.GetBatchEndpoint("")
			if batchKey != "" && !channel.KeyAllowedForGroup(batchKey, groups[0]) {
				return RelayKeySelection{}, types.NewError(errors.New("channel has no available key for this group"), ErrorCodeChannelGroupUnavailable, types.ErrOptionWithSkipRetry(), types.ErrOptionWithStatusCode(http.StatusServiceUnavailable))
			}
		}
		negativeKeys = maps.Clone(negativeKeys)
		if negativeKeys == nil {
			negativeKeys = make(map[int]bool)
		}
		for index, key := range channel.GetKeys() {
			if !channel.KeyAllowedForGroup(key, groups[0]) {
				negativeKeys[index] = true
			}
		}
	}

	failures := make(map[int]*ChannelProbeError)
	if !batchRequest {
		failures = channel.probeKeyFailures(modelName)
	}
	if failure := channel.relayProbeError(failures, negativeKeys); failure != nil {
		return RelayKeySelection{}, failure.NewAPIError()
	}
	excluded := make(map[int]bool, len(negativeKeys)+len(failures))
	maps.Copy(excluded, negativeKeys)
	for index := range failures {
		excluded[index] = true
	}
	var key string
	var index int
	if channel.RelayKeyIdentity != "" {
		// The tier planner already reserved this credential under the polling
		// lock. Revalidate it without advancing or rewinding the shared cursor.
		found := false
		for candidateIndex, candidateKey := range channel.relayKeys() {
			if channel.KeyIdentity(candidateKey) != channel.RelayKeyIdentity || excluded[candidateIndex] {
				continue
			}
			if channel.ChannelInfo.IsMultiKey {
				if status, explicit := channel.ChannelInfo.MultiKeyStatusList[candidateIndex]; explicit && status != common.ChannelStatusEnabled {
					continue
				}
			}
			key, index, found = candidateKey, candidateIndex, true
			break
		}
		if !found {
			return RelayKeySelection{}, types.NewErrorWithStatusCode(errors.New("no enabled keys"), types.ErrorCodeChannelNoAvailableKey, http.StatusServiceUnavailable, types.ErrOptionWithSkipRetry())
		}
	} else {
		var apiErr *types.NewAPIError
		key, index, apiErr = channel.nextEnabledKey(excluded)
		if apiErr != nil {
			return RelayKeySelection{}, apiErr
		}
	}
	batchBaseURL := ""
	if batchRequest {
		batchBaseURL, key = channel.GetBatchEndpoint(key)
	}
	return RelayKeySelection{Channel: channel, Key: key, Index: index, UpstreamCostRatio: channel.UpstreamCostRatioForKey(key), BatchBaseURL: batchBaseURL}, nil
}

func (channel *Channel) nextEnabledKey(negativeKeys map[int]bool) (string, int, *types.NewAPIError) {
	// If not in multi-key mode, return the original key string directly.
	if !channel.ChannelInfo.IsMultiKey {
		if negativeKeys[0] {
			return "", 0, types.NewError(errors.New("channel has no credential with available balance"), ErrorCodeChannelBalanceUnavailable, types.ErrOptionWithSkipRetry(), types.ErrOptionWithStatusCode(http.StatusServiceUnavailable))
		}
		return channel.Key, 0, nil
	}

	// Obtain all keys (split by \n)
	keys := channel.GetKeys()
	if len(keys) == 0 {
		// No keys available, return error, should disable the channel
		return "", 0, types.NewError(errors.New("no keys available"), types.ErrorCodeChannelNoAvailableKey)
	}

	lock := GetChannelPollingLock(channel.Id)
	lock.Lock()
	defer lock.Unlock()

	statusList := channel.ChannelInfo.MultiKeyStatusList
	// helper to get key status, default to enabled when missing
	getStatus := func(idx int) int {
		if statusList == nil {
			return common.ChannelStatusEnabled
		}
		if status, ok := statusList[idx]; ok {
			return status
		}
		return common.ChannelStatusEnabled
	}

	// Collect indexes of enabled keys
	enabledIdx := make([]int, 0, len(keys))
	for i := range keys {
		if getStatus(i) == common.ChannelStatusEnabled && !negativeKeys[i] {
			enabledIdx = append(enabledIdx, i)
		}
	}
	// If no specific status list or none enabled, return an explicit error so caller can
	// properly handle a channel with no available keys (e.g. mark channel disabled).
	// Returning the first key here caused requests to keep using an already-disabled key.
	if len(enabledIdx) == 0 {
		if len(negativeKeys) > 0 {
			return "", 0, types.NewError(errors.New("channel has no credential with available balance"), ErrorCodeChannelBalanceUnavailable, types.ErrOptionWithSkipRetry(), types.ErrOptionWithStatusCode(http.StatusServiceUnavailable))
		}
		return "", 0, types.NewError(errors.New("no enabled keys"), types.ErrorCodeChannelNoAvailableKey)
	}

	switch channel.ChannelInfo.MultiKeyMode {
	case constant.MultiKeyModeFailover:
		for _, index := range channel.OrderedKeyIndices() {
			if getStatus(index) == common.ChannelStatusEnabled && !negativeKeys[index] {
				return keys[index], index, nil
			}
		}
		return "", 0, types.NewError(errors.New("no enabled keys"), types.ErrorCodeChannelNoAvailableKey)
	case constant.MultiKeyModeRandom:
		// Randomly pick one enabled key
		selectedIdx := enabledIdx[rand.Intn(len(enabledIdx))]
		return keys[selectedIdx], selectedIdx, nil
	case constant.MultiKeyModePolling:
		// Use channel-specific lock to ensure thread-safe polling

		channelInfo, err := CacheGetChannelInfo(channel.Id)
		if err != nil {
			return "", 0, types.NewError(err, types.ErrorCodeGetChannelFailed, types.ErrOptionWithSkipRetry())
		}
		defer func() {
			if common.DebugEnabled {
				logger.LogDebug(nil, "channel %d polling index: %d", channel.Id, channel.ChannelInfo.MultiKeyPollingIndex)
			}
			if !common.MemoryCacheEnabled {
				_ = channel.savePollingIndex()
			} else {
				// CacheUpdateChannel(channel)
			}
		}()
		// Start from the saved polling index and look for the next enabled key
		start := channelInfo.MultiKeyPollingIndex
		if start < 0 || start >= len(keys) {
			start = 0
		}
		for i := range keys {
			idx := (start + i) % len(keys)
			if getStatus(idx) == common.ChannelStatusEnabled && !negativeKeys[idx] {
				// update polling index for next call (point to the next position)
				channel.ChannelInfo.MultiKeyPollingIndex = (idx + 1) % len(keys)
				if common.MemoryCacheEnabled {
					channelSyncLock.Lock()
					if cached := channelsIDM[channel.Id]; cached != nil && cached.Key == channel.Key {
						cached.ChannelInfo.MultiKeyPollingIndex = channel.ChannelInfo.MultiKeyPollingIndex
					}
					channelSyncLock.Unlock()
				}
				return keys[idx], idx, nil
			}
		}
		// Fallback – should not happen, but return first enabled key
		return keys[enabledIdx[0]], enabledIdx[0], nil
	default:
		// Unknown mode, default to first enabled key (or original key string)
		return keys[enabledIdx[0]], enabledIdx[0], nil
	}
}

func (channel *Channel) SaveChannelInfo() error {
	return DB.Transaction(func(tx *gorm.DB) error {
		var current Channel
		if err := lockForUpdate(tx).Select("id", "channel_info").First(&current, channel.Id).Error; err != nil {
			return err
		}
		channel.ChannelInfo.KeyGroups = current.ChannelInfo.KeyGroups
		channel.ChannelInfo.KeyCostRatios = current.ChannelInfo.KeyCostRatios
		channel.ChannelInfo.KeyWeights = current.ChannelInfo.KeyWeights
		channel.ChannelInfo.DailyBalanceWeighting = current.ChannelInfo.DailyBalanceWeighting
		channel.ChannelInfo.DailyBalanceWeights = current.ChannelInfo.DailyBalanceWeights
		channel.ChannelInfo.KeyGroupPriorities = current.ChannelInfo.KeyGroupPriorities
		channel.ChannelInfo.KeyOrder = current.ChannelInfo.KeyOrder
		channel.ChannelInfo.BalanceRouting = current.ChannelInfo.BalanceRouting
		return tx.Model(channel).Update("channel_info", channel.ChannelInfo).Error
	})
}

func (channel *Channel) savePollingIndex() error {
	return DB.Transaction(func(tx *gorm.DB) error {
		var current Channel
		if err := lockForUpdate(tx).Select("id", "channel_info").First(&current, channel.Id).Error; err != nil {
			return err
		}
		current.ChannelInfo.MultiKeyPollingIndex = channel.ChannelInfo.MultiKeyPollingIndex
		return tx.Model(&current).Update("channel_info", current.ChannelInfo).Error
	})
}

func (channel *Channel) GetModels() []string {
	if channel.Models == "" {
		return []string{}
	}
	return strings.Split(strings.Trim(channel.Models, ","), ",")
}

func (channel *Channel) GetGroups() []string {
	if channel.Group == "" {
		return []string{}
	}
	groups := strings.Split(strings.Trim(channel.Group, ","), ",")
	for i, group := range groups {
		groups[i] = strings.TrimSpace(group)
	}
	return groups
}

// GetModelsForGroup is the shared route and catalog view. Intersecting with
// Models keeps stale saved scopes from resurrecting a removed model.
func (channel *Channel) GetModelsForGroup(group string) []string {
	if !channel.HasKeyForGroup(group) {
		return nil
	}
	setting := dto.ChannelSettings{}
	if channel.Setting != nil && *channel.Setting != "" {
		if err := common.UnmarshalJsonStr(*channel.Setting, &setting); err != nil {
			return nil
		}
	}
	models := channel.GetModels()
	allowed, limited := setting.GroupModels[group]
	if !limited {
		return models
	}
	result := make([]string, 0, len(allowed))
	for _, name := range models {
		if slices.Contains(allowed, name) && !slices.Contains(result, name) {
			result = append(result, name)
		}
	}
	return result
}

// HasGroupModelLimits also fails closed for malformed settings on pinned
// requests; reading routing settings must never clear them in the database.
func (channel *Channel) HasGroupModelLimits() bool {
	if len(channel.ChannelInfo.KeyGroups) > 0 {
		return true
	}
	if channel.Setting == nil || *channel.Setting == "" {
		return false
	}
	setting := dto.ChannelSettings{}
	if err := common.UnmarshalJsonStr(*channel.Setting, &setting); err != nil {
		return true
	}
	return len(setting.GroupModels) > 0
}

// PruneGroupModels keeps explicit empty scopes when a catalog operation
// removes models, while discarding scopes for groups removed from the channel.
func (channel *Channel) PruneGroupModels() error {
	if channel.Setting == nil || *channel.Setting == "" {
		return nil
	}
	setting := dto.ChannelSettings{}
	if err := common.UnmarshalJsonStr(*channel.Setting, &setting); err != nil {
		return err
	}
	if len(setting.GroupModels) == 0 {
		return nil
	}
	groups, models := channel.GetGroups(), channel.GetModels()
	for group, scoped := range setting.GroupModels {
		if !slices.Contains(groups, group) {
			delete(setting.GroupModels, group)
			continue
		}
		kept := make([]string, 0, len(scoped))
		for _, name := range scoped {
			if slices.Contains(models, name) && !slices.Contains(kept, name) {
				kept = append(kept, name)
			}
		}
		setting.GroupModels[group] = kept
	}
	// Only the scopes changed. Keep settings written by newer releases.
	var fields map[string]json.RawMessage
	if err := common.UnmarshalJsonStr(*channel.Setting, &fields); err != nil {
		return err
	}
	if len(setting.GroupModels) == 0 {
		delete(fields, "group_models")
	} else {
		raw, err := common.Marshal(setting.GroupModels)
		if err != nil {
			return err
		}
		fields["group_models"] = raw
	}
	raw, err := common.Marshal(fields)
	if err != nil {
		return err
	}
	channel.Setting = common.GetPointer(string(raw))
	return nil
}

func (channel *Channel) GetOtherInfo() map[string]any {
	otherInfo := make(map[string]any)
	if channel.OtherInfo != "" {
		err := common.Unmarshal([]byte(channel.OtherInfo), &otherInfo)
		if err != nil {
			common.SysLog(common.LogText("failed to unmarshal other info: channel_id=%d, tag=%s, name=%s, error=%v", channel.Id, channel.GetTag(), channel.Name, err))
		}
	}
	return otherInfo
}

func (channel *Channel) SetOtherInfo(otherInfo map[string]any) {
	otherInfoBytes, err := common.Marshal(otherInfo)
	if err != nil {
		common.SysLog(common.LogText("failed to marshal other info: channel_id=%d, tag=%s, name=%s, error=%v", channel.Id, channel.GetTag(), channel.Name, err))
		return
	}
	channel.OtherInfo = string(otherInfoBytes)
}

func (channel *Channel) GetTag() string {
	if channel.Tag == nil {
		return ""
	}
	return *channel.Tag
}

func (channel *Channel) SetTag(tag string) {
	channel.Tag = &tag
}

func (channel *Channel) GetAutoBan() bool {
	if channel.AutoBan == nil {
		return false
	}
	return *channel.AutoBan == 1
}

// ErrChannelOtherInfoBusy reports a channel whose other_info other writers
// kept changing through every attempt of UpdateChannelOtherInfo.
var ErrChannelOtherInfoBusy = errors.New("channel other_info kept changing during the update")

// saveStatusStateWithDB persists only the fields owned by the channel status flow.
// Keeping this allowlist here prevents a stale channel snapshot from
// overwriting credentials, accounting counters, or channel configuration.
func (channel *Channel) saveStatusStateWithDB(tx *gorm.DB) error {
	if channel.Id == 0 {
		return errors.New("channel ID is 0")
	}
	return tx.Transaction(func(tx *gorm.DB) error {
		updates := map[string]any{
			"status":     channel.Status,
			"other_info": channel.OtherInfo,
		}
		if channel.ChannelInfo.IsMultiKey {
			var current Channel
			if err := lockForUpdate(tx).Select("channel_info").First(&current, channel.Id).Error; err != nil {
				return err
			}
			channel.ChannelInfo.KeyGroups = current.ChannelInfo.KeyGroups
			channel.ChannelInfo.KeyCostRatios = current.ChannelInfo.KeyCostRatios
			channel.ChannelInfo.KeyWeights = current.ChannelInfo.KeyWeights
			channel.ChannelInfo.DailyBalanceWeighting = current.ChannelInfo.DailyBalanceWeighting
			channel.ChannelInfo.DailyBalanceWeights = current.ChannelInfo.DailyBalanceWeights
			channel.ChannelInfo.KeyGroupPriorities = current.ChannelInfo.KeyGroupPriorities
			channel.ChannelInfo.KeyOrder = current.ChannelInfo.KeyOrder
			channel.ChannelInfo.BalanceRouting = current.ChannelInfo.BalanceRouting
			updates["channel_info"] = channel.ChannelInfo
		}
		return tx.Model(&Channel{}).Where("id = ?", channel.Id).Updates(updates).Error
	})
}

const channelOtherInfoAttempts = 5

// UpdateChannelOtherInfo runs update on the stored channel and writes the
// other_info it leaves, with the columns update returns, only while the
// stored other_info is still the one read. When another writer, on any node,
// changed it in between, the channel is read again and update runs on that,
// so neither change is lost: update may run more than once and must not wait
// on the network. It returns nil to write nothing, and written reports a
// write. Only the returned columns and other_info are written, so a stale
// read never puts back the key, counters or settings. On SQLite, which serves
// one node, the channel's key lock also keeps the locked updates of this
// process out.
func UpdateChannelOtherInfo(channelID int, update func(channel *Channel) (map[string]any, error)) (written bool, err error) {
	if common.UsingMainDatabase(common.DatabaseTypeSQLite) {
		lock := sqliteChannelKeyLock(channelID)
		lock.Lock()
		defer lock.Unlock()
	}
	for range channelOtherInfoAttempts {
		var channel Channel
		if err := DB.First(&channel, "id = ?", channelID).Error; err != nil {
			return false, err
		}
		read := channel.OtherInfo
		updates, err := update(&channel)
		if err != nil || updates == nil {
			return false, err
		}
		updates["other_info"] = channel.OtherInfo
		query := DB.Model(&Channel{}).Where("id = ?", channelID)
		if read == "" {
			query = query.Where("(other_info IS NULL OR other_info = ?)", "")
		} else {
			query = query.Where("other_info = ?", read)
		}
		result := query.Updates(updates)
		if result.Error != nil {
			return false, result.Error
		}
		if result.RowsAffected > 0 {
			return true, nil
		}
		// MySQL counts changed rows only: when other_info is still the one
		// read, the row matched and already held every value written.
		if common.UsingMainDatabase(common.DatabaseTypeMySQL) && channel.OtherInfo == read {
			var stored Channel
			if err := DB.Select("other_info").First(&stored, "id = ?", channelID).Error; err != nil {
				return false, err
			}
			if stored.OtherInfo == read {
				return true, nil
			}
		}
	}
	return false, ErrChannelOtherInfoBusy
}

func GetAllChannels(startIdx int, num int, selectAll bool, idSort bool, sortOptions ...ChannelSortOptions) ([]*Channel, error) {
	var channels []*Channel
	var err error
	order := resolveChannelSortOptions(idSort, sortOptions)
	if selectAll {
		err = order.Apply(DB).Find(&channels).Error
	} else {
		err = order.Apply(DB).Limit(num).Offset(startIdx).Omit("key").Find(&channels).Error
	}
	return channels, err
}

func GetChannelsByTag(tag string, idSort bool, selectAll bool, sortOptions ...ChannelSortOptions) ([]*Channel, error) {
	var channels []*Channel
	order := resolveChannelSortOptions(idSort, sortOptions)
	query := order.Apply(DB.Where("tag = ?", tag))
	if !selectAll {
		query = query.Omit("key")
	}
	err := query.Find(&channels).Error
	return channels, err
}

func SearchChannels(keyword string, group string, model string, idSort bool, sortOptions ...ChannelSortOptions) ([]*Channel, error) {
	var channels []*Channel
	modelsCol := "`models`"

	// 如果是 PostgreSQL，使用双引号
	if common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		modelsCol = `"models"`
	}

	baseURLCol := "`base_url`"
	// 如果是 PostgreSQL，使用双引号
	if common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		baseURLCol = `"base_url"`
	}

	order := resolveChannelSortOptions(idSort, sortOptions)

	// 构造基础查询
	baseQuery := DB.Model(&Channel{}).Omit("key")

	// 构造WHERE子句
	whereClause := "(id = ? OR name LIKE ? OR " + commonKeyCol + " = ? OR " + baseURLCol + " LIKE ?) AND " + modelsCol + " LIKE ?"
	args := []any{common.String2Int(keyword), "%" + keyword + "%", keyword, "%" + keyword + "%", "%" + model + "%"}
	baseQuery = ApplyChannelGroupFilter(baseQuery.Where(whereClause, args...), group)

	// 执行查询
	err := order.Apply(baseQuery).Find(&channels).Error
	if err != nil {
		return nil, err
	}
	return channels, nil
}

// GetChannelById loads a channel directly from the database, bypassing the
// in-memory channel cache.
//
// WARNING: do NOT call this on request hot paths (middleware, distribution,
// relay submit/retry, polling). Every call is a synchronous DB query and will
// not see cache-only state. Use CacheGetChannel instead: it serves from the
// in-memory cache and falls back to this function automatically when
// MemoryCacheEnabled is false. Direct use is appropriate only where fresh DB
// state is required, e.g. admin CRUD, channel testing, or cache (re)building.
func GetChannelById(id int, selectAll bool) (*Channel, error) {
	channel := &Channel{Id: id}
	var err error = nil
	if selectAll {
		err = DB.First(channel, "id = ?", id).Error
	} else {
		err = DB.Omit("key").First(channel, "id = ?", id).Error
	}
	if err != nil {
		return nil, err
	}
	return channel, nil
}

func BatchInsertChannels(channels []Channel, keyConfigs ...[]ChannelKeyConfig) error {
	if len(channels) == 0 {
		return nil
	}
	if len(keyConfigs) > 1 || len(keyConfigs) == 1 && len(channels) != 1 {
		return common.NewMessage("Invalid parameters")
	}
	tx := DB.Begin()
	if tx.Error != nil {
		return tx.Error
	}
	defer func() {
		if r := recover(); r != nil {
			tx.Rollback()
			panic(r)
		}
	}()

	// Keep each chunk backed by channels so generated IDs reach the caller.
	for chunk := range slices.Chunk(channels, 50) {
		for index := range chunk {
			chunk[index].ChannelInfo.BalanceRouting = nil
			chunk[index].ChannelInfo.DailyBalanceWeighting = nil
			chunk[index].ChannelInfo.DailyBalanceWeights = nil
		}
		if err := tx.Create(&chunk).Error; err != nil {
			tx.Rollback()
			return err
		}
		for index := range chunk {
			channel := &chunk[index]
			if len(keyConfigs) == 1 {
				if err := channel.ApplyKeyConfigs(keyConfigs[0], true); err != nil {
					tx.Rollback()
					return err
				}
				if err := tx.Model(channel).Updates(map[string]any{"key": channel.Key, "channel_info": channel.ChannelInfo, "status": channel.Status, "other_info": channel.OtherInfo}).Error; err != nil {
					tx.Rollback()
					return err
				}
			}
			if err := channel.AddAbilities(tx); err != nil {
				tx.Rollback()
				return err
			}
		}
	}
	if err := tx.Commit().Error; err != nil {
		return err
	}
	BumpSyncTopic(SyncTopicChannels)
	return nil
}

func BatchDeleteChannels(ids []int) (int64, error) {
	if len(ids) == 0 {
		return 0, nil
	}
	// 使用事务 分批删除channel表和abilities表
	tx := DB.Begin()
	if tx.Error != nil {
		return 0, tx.Error
	}
	var deletedCount int64
	for _, chunk := range lo.Chunk(ids, 200) {
		result := tx.Where("id in (?)", chunk).Delete(&Channel{})
		if result.Error != nil {
			tx.Rollback()
			return 0, result.Error
		}
		deletedCount += result.RowsAffected
		if err := tx.Where("channel_id in (?)", chunk).Delete(&Ability{}).Error; err != nil {
			tx.Rollback()
			return 0, err
		}
	}
	if err := tx.Commit().Error; err != nil {
		return 0, err
	}
	BumpSyncTopic(SyncTopicChannels)
	return deletedCount, nil
}

func (channel *Channel) GetPriority() int64 {
	if channel.Priority == nil {
		return 0
	}
	return *channel.Priority
}

func (channel *Channel) GetWeight() int {
	if channel.Weight == nil {
		return 0
	}
	return int(*channel.Weight)
}

func (channel *Channel) GetBaseURL() string {
	if channel.BaseURL == nil {
		return ""
	}
	url := *channel.BaseURL
	if url == "" {
		url = constant.GetChannelBaseURL(channel.Type)
	}
	return url
}

// GetBatchEndpoint reports where this channel's batch traffic goes and what it
// presents there.
//
// The resolution mirrors GetBaseURL: an operator's explicit address wins, then
// the provider's built-in batch host, then the channel's own relay address for
// the providers that serve batch from it. So enabling batch on a known provider
// needs nothing but the switch, and a self-hosted or proxied deployment can
// still say where to reach it.
func (channel *Channel) GetBatchEndpoint(key string) (string, string) {
	baseURL := constant.GetChannelBatchBaseURL(channel.Type)
	if baseURL == "" {
		baseURL = channel.GetBaseURL()
	}
	setting := channel.GetSetting()
	return setting.BatchCredentials(baseURL, key)
}

func (channel *Channel) GetModelMapping() string {
	if channel.ModelMapping == nil {
		return ""
	}
	return *channel.ModelMapping
}

func (channel *Channel) GetStatusCodeMapping() string {
	if channel.StatusCodeMapping == nil {
		return ""
	}
	return *channel.StatusCodeMapping
}

func (channel *Channel) Insert() error {
	channel.ChannelInfo.BalanceRouting = nil
	channel.ChannelInfo.DailyBalanceWeighting = nil
	channel.ChannelInfo.DailyBalanceWeights = nil
	var err error
	err = DB.Create(channel).Error
	if err != nil {
		return err
	}
	defer BumpSyncTopic(SyncTopicChannels)
	err = channel.AddAbilities(nil)
	return err
}

// Update writes an edited channel, all but its key: a key changes only through
// UpdateChannelLocked, so an edit never writes back a key a refresh replaced
// after the edit read it.
func (channel *Channel) Update() error {
	return channel.UpdateWithKeyConfigs(nil)
}

func (channel *Channel) UpdateWithKeyConfigs(configuration *ChannelKeyConfigUpdate) error {
	if common.UsingMainDatabase(common.DatabaseTypeSQLite) {
		lock := sqliteChannelKeyLock(channel.Id)
		lock.Lock()
		defer lock.Unlock()
	}
	err := DB.Transaction(func(tx *gorm.DB) error {
		var current Channel
		if err := lockForUpdate(tx).First(&current, channel.Id).Error; err != nil {
			return err
		}
		if configuration == nil {
			channel.Key, channel.Keys = current.Key, nil
			if channel.ChannelInfo.IsMultiKey {
				channel.ChannelInfo.MultiKeySize = len(current.GetKeys())
				for idx := range channel.ChannelInfo.MultiKeyStatusList {
					if idx >= channel.ChannelInfo.MultiKeySize {
						delete(channel.ChannelInfo.MultiKeyStatusList, idx)
					}
				}
			}
		}
		channel.ChannelInfo.KeyGroups = current.ChannelInfo.KeyGroups
		channel.ChannelInfo.KeyCostRatios = current.ChannelInfo.KeyCostRatios
		channel.ChannelInfo.KeyWeights = current.ChannelInfo.KeyWeights
		channel.ChannelInfo.DailyBalanceWeighting = current.ChannelInfo.DailyBalanceWeighting
		channel.ChannelInfo.DailyBalanceWeights = current.ChannelInfo.DailyBalanceWeights
		channel.ChannelInfo.KeyGroupPriorities = current.ChannelInfo.KeyGroupPriorities
		channel.ChannelInfo.KeyOrder = current.ChannelInfo.KeyOrder
		channel.ChannelInfo.BalanceRouting = current.ChannelInfo.BalanceRouting
		if configuration != nil {
			_, revision, err := current.KeyConfiguration()
			if err != nil {
				return err
			}
			if configuration.Revision == "" || revision != configuration.Revision {
				return common.NewMessage("The key list changed. Refresh and try again.")
			}
			effective := current
			if channel.Group != "" {
				effective.Group = channel.Group
			}
			if channel.Type != 0 {
				effective.Type = channel.Type
			}
			if channel.OtherSettings != "" {
				effective.OtherSettings = channel.OtherSettings
			}
			effective.ChannelInfo.MultiKeyMode = channel.ChannelInfo.MultiKeyMode
			if configuration.Items != nil {
				if err := effective.ApplyKeyConfigs(configuration.Items, false); err != nil {
					return err
				}
			}
			if err := effective.ApplyDailyBalanceWeighting(configuration.DailyBalanceWeighting); err != nil {
				return err
			}
			channel.Key, channel.Keys = effective.Key, nil
			channel.ChannelInfo = effective.ChannelInfo
			channel.Status, channel.OtherInfo = effective.Status, effective.OtherInfo
		}
		// Match GORM's partial-edit semantics when checking the balance source.
		retained := *channel
		if retained.Type == 0 {
			retained.Type = current.Type
		}
		if retained.BaseURL == nil {
			retained.BaseURL = current.BaseURL
		}
		if retained.Setting == nil {
			retained.Setting = current.Setting
		}
		if retained.OtherSettings == "" {
			retained.OtherSettings = current.OtherSettings
		}
		if retained.HeaderOverride == nil {
			retained.HeaderOverride = current.HeaderOverride
		}
		retained.retainKeyConfiguration()
		channel.ChannelInfo = retained.ChannelInfo
		if channel.Group != "" && channel.Group != current.Group {
			for _, groups := range channel.ChannelInfo.KeyGroups {
				for _, group := range groups {
					if !slices.Contains(channel.GetGroups(), group) {
						return common.NewMessage("Key groups must be a subset of the channel groups.")
					}
				}
			}
		}
		resetEmail := false
		if channel.Setting != nil {
			var stored Channel
			if err := lockForUpdate(tx).Select("id", "setting").First(&stored, channel.Id).Error; err != nil {
				return err
			}
			var previous, next dto.ChannelSettings
			if stored.Setting != nil && *stored.Setting != "" {
				// A valid edit can repair malformed old settings.
				_ = common.UnmarshalJsonStr(*stored.Setting, &previous)
			}
			if *channel.Setting != "" {
				if err := common.UnmarshalJsonStr(*channel.Setting, &next); err != nil {
					return err
				}
			}
			resetEmail = (next.BalanceEmailEnabled || previous.BalanceEmailEnabled) && (next.BalanceEmailEnabled != previous.BalanceEmailEnabled ||
				next.BalanceQueryDisabled != previous.BalanceQueryDisabled || !sameBalanceThreshold(next.BalanceEmailThreshold, previous.BalanceEmailThreshold))
		}
		update := tx.Model(channel)
		if configuration == nil {
			update = update.Omit("key", "other_info")
		}
		if err := update.Updates(channel).Error; err != nil {
			return err
		}
		if resetEmail {
			// A configuration can be disabled and re-enabled between two observations.
			var last []ChannelBalanceSample
			if err := tx.Select("id").Where("channel_id = ?", channel.Id).Order("id desc").Limit(1).Find(&last).Error; err != nil {
				return err
			}
			if len(last) > 0 {
				if err := tx.Model(&last[0]).UpdateColumn("email_state", nil).Error; err != nil {
					return err
				}
			}
		}
		channel.Keys = nil
		if err := tx.First(channel, channel.Id).Error; err != nil {
			return err
		}
		return channel.UpdateAbilities(tx)
	})
	if err != nil {
		return err
	}
	BumpSyncTopic(SyncTopicChannels)
	return nil
}

func (channel *Channel) UpdateResponseTime(responseTime int64) {
	err := DB.Model(channel).Select("response_time", "test_time").Updates(Channel{
		TestTime:     common.GetTimestamp(),
		ResponseTime: int(responseTime),
	}).Error
	if err != nil {
		common.SysLog(common.LogText("failed to update response time: channel_id=%d, error=%v", channel.Id, err))
	}
}

func (channel *Channel) UpdateBalance(balance float64) {
	err := DB.Model(channel).Select("balance_updated_time", "balance").Updates(Channel{
		BalanceUpdatedTime: common.GetTimestamp(),
		Balance:            balance,
	}).Error
	if err != nil {
		common.SysLog(common.LogText("failed to update balance: channel_id=%d, error=%v", channel.Id, err))
	}
}

func (channel *Channel) Delete() error {
	var err error
	err = DB.Delete(channel).Error
	if err != nil {
		return err
	}
	defer BumpSyncTopic(SyncTopicChannels)
	err = channel.DeleteAbilities()
	return err
}

var channelStatusLock sync.Mutex

// channelPollingLocks stores locks for each channel.id to ensure thread-safe polling
var channelPollingLocks sync.Map

// GetChannelPollingLock returns or creates a mutex for the given channel ID
func GetChannelPollingLock(channelId int) *sync.Mutex {
	if lock, exists := channelPollingLocks.Load(channelId); exists {
		return lock.(*sync.Mutex)
	}
	// Create new lock for this channel
	newLock := &sync.Mutex{}
	actual, _ := channelPollingLocks.LoadOrStore(channelId, newLock)
	return actual.(*sync.Mutex)
}

// CleanupChannelPollingLocks removes locks for channels that no longer exist
// This is optional and can be called periodically to prevent memory leaks
func CleanupChannelPollingLocks() {
	var activeChannelIds []int
	DB.Model(&Channel{}).Pluck("id", &activeChannelIds)

	activeChannelSet := make(map[int]bool)
	for _, id := range activeChannelIds {
		activeChannelSet[id] = true
	}

	channelPollingLocks.Range(func(key, value any) bool {
		channelId := key.(int)
		if !activeChannelSet[channelId] {
			channelPollingLocks.Delete(channelId)
		}
		return true
	})
}

// sqlitePluginRefreshLocks serialize the credential refreshes of a channel on
// SQLite, which serves one node: channel id -> chan struct{} of capacity one.
var sqlitePluginRefreshLocks sync.Map

// pluginRefreshLockSpace is the first key of the PostgreSQL advisory locks of
// credential refreshes; the channel id is the second.
const pluginRefreshLockSpace = 0x6e617069

// WithPluginCredentialRefreshLock runs refresh while no other node or
// goroutine refreshes a credential of the channel, so a refresh token goes out
// once even when several nodes need a fresh credential at the same time. MySQL
// holds a named lock and PostgreSQL a transaction advisory lock, each on a
// connection of its own, and SQLite, which serves one node, a process lock.
// None of them locks the channel row: no writer of the channel waits for the
// network call refresh makes. ctx bounds the wait for the lock only.
func WithPluginCredentialRefreshLock(ctx context.Context, channelID int, refresh func() error) error {
	switch {
	case common.UsingMainDatabase(common.DatabaseTypeMySQL):
		name := fmt.Sprintf("new-api:plugin-refresh:%d", channelID)
		wait := 0
		if deadline, ok := ctx.Deadline(); ok {
			wait = max(int(time.Until(deadline)/time.Second), 0)
		}
		return DB.WithContext(ctx).Connection(func(conn *gorm.DB) error {
			var acquired sql.NullInt64
			if err := conn.Raw("SELECT GET_LOCK(?, ?)", name, wait).Row().Scan(&acquired); err != nil {
				return err
			}
			if acquired.Int64 != 1 {
				return ErrPluginRefreshLockTimeout
			}
			// The lock belongs to this connection until released, whatever
			// happened to ctx meanwhile.
			defer conn.WithContext(context.Background()).Exec("DO RELEASE_LOCK(?)", name)
			return refresh()
		})
	case common.UsingMainDatabase(common.DatabaseTypePostgreSQL):
		// The commit releases the lock; it must not fail because ctx ended
		// while refresh ran.
		return DB.Transaction(func(tx *gorm.DB) error {
			if err := tx.WithContext(ctx).Exec("SELECT pg_advisory_xact_lock(?, ?)", pluginRefreshLockSpace, channelID).Error; err != nil {
				return err
			}
			return refresh()
		})
	default:
		value, _ := sqlitePluginRefreshLocks.LoadOrStore(channelID, make(chan struct{}, 1))
		lock := value.(chan struct{})
		select {
		case lock <- struct{}{}:
		case <-ctx.Done():
			return ErrPluginRefreshLockTimeout
		}
		defer func() { <-lock }()
		return refresh()
	}
}

// ErrPluginRefreshLockTimeout reports a credential refresh that waited for
// another refresh of the channel longer than it may.
var ErrPluginRefreshLockTimeout = errors.New("timed out waiting for another credential refresh of the channel")

func handlerMultiKeyUpdate(channel *Channel, usingKey string, status int, reason string) {
	keys := channel.GetKeys()
	if len(keys) == 0 {
		channel.Status = status
	} else {
		keyIndex := -1
		for i, key := range keys {
			if key == usingKey {
				keyIndex = i
				break
			}
		}
		if keyIndex < 0 {
			if usingKey != "" {
				common.SysLog(common.LogText("failed to update multi-key status: channel_id=%d, using key not found", channel.Id))
				return
			}
			channel.Status = status
			info := channel.GetOtherInfo()
			info["status_reason"] = reason
			info["status_time"] = common.GetTimestamp()
			channel.SetOtherInfo(info)
			return
		}
		if channel.ChannelInfo.MultiKeyStatusList == nil {
			channel.ChannelInfo.MultiKeyStatusList = make(map[int]int)
		}
		if status == common.ChannelStatusEnabled {
			delete(channel.ChannelInfo.MultiKeyStatusList, keyIndex)
		} else {
			channel.ChannelInfo.MultiKeyStatusList[keyIndex] = status
			if channel.ChannelInfo.MultiKeyDisabledReason == nil {
				channel.ChannelInfo.MultiKeyDisabledReason = make(map[int]string)
			}
			if channel.ChannelInfo.MultiKeyDisabledTime == nil {
				channel.ChannelInfo.MultiKeyDisabledTime = make(map[int]int64)
			}
			channel.ChannelInfo.MultiKeyDisabledReason[keyIndex] = reason
			channel.ChannelInfo.MultiKeyDisabledTime[keyIndex] = common.GetTimestamp()
		}
		if !hasEnabledMultiKey(keys, channel.ChannelInfo.MultiKeyStatusList) {
			channel.Status = common.ChannelStatusAutoDisabled
			info := channel.GetOtherInfo()
			info["status_reason"] = ChannelStatusReasonAllKeysDisabled
			info["status_time"] = common.GetTimestamp()
			channel.SetOtherInfo(info)
		} else if status == common.ChannelStatusEnabled {
			channel.Status = common.ChannelStatusEnabled
		}
	}
}

func hasEnabledMultiKey(keys []string, statusList map[int]int) bool {
	for i := range keys {
		if statusList == nil {
			return true
		}
		status, ok := statusList[i]
		if !ok || status == common.ChannelStatusEnabled {
			return true
		}
	}
	return false
}

func UpdateChannelStatus(channelId int, usingKey string, status int, reason string) bool {
	changed, err := UpdateChannelStatusWithError(channelId, usingKey, status, reason)
	if err != nil {
		common.SysLog(common.LogText("failed to update channel status: channel_id=%d, status=%d, error=%v", channelId, status, err))
	}
	return changed
}

// A manual disable can replace the "all keys disabled" reason even if the
// channel status already matches. A request failure never overrides an admin.
func (channel *Channel) needsStatusUpdate(usingKey string, status int, reason string) bool {
	if status == common.ChannelStatusAutoDisabled && channel.Status == common.ChannelStatusManuallyDisabled {
		return false
	}
	if channel.Status != status || channel.ChannelInfo.IsMultiKey && usingKey != "" {
		return true
	}
	return channel.ChannelInfo.IsMultiKey && status == common.ChannelStatusManuallyDisabled &&
		reason != ChannelStatusReasonAllKeysDisabled && channel.GetOtherInfo()["status_reason"] == ChannelStatusReasonAllKeysDisabled
}

// UpdateChannelStatusWithError distinguishes an unchanged channel from a failed
// update. Channel status and routing abilities commit together before the change
// is published to the in-memory cache.
func UpdateChannelStatusWithError(channelId int, usingKey string, status int, reason string) (bool, error) {
	if common.MemoryCacheEnabled {
		channelStatusLock.Lock()
		defer channelStatusLock.Unlock()
	}

	// ChannelInfo stores both multi-key status and the polling cursor. Hold the
	// same per-channel lock from the first read through persistence so neither
	// writer can save a stale JSON snapshot over the other.
	pollingLock := GetChannelPollingLock(channelId)
	pollingLock.Lock()
	defer pollingLock.Unlock()

	// A newly created channel may not have reached this process's routing cache
	// yet. Management updates must use persisted state, never cache presence.
	if common.UsingMainDatabase(common.DatabaseTypeSQLite) {
		lock := sqliteChannelKeyLock(channelId)
		lock.Lock()
		defer lock.Unlock()
	}
	// Skip repeat status notifications without opening a write transaction.
	// Recheck under the row lock before applying a change.
	var channel Channel
	if err := DB.First(&channel, channelId).Error; err != nil {
		return false, err
	}
	if !channel.needsStatusUpdate(usingKey, status, reason) {
		return false, nil
	}
	var beforeStatus int
	changed := false
	err := DB.Transaction(func(tx *gorm.DB) error {
		channel = Channel{}
		if err := lockForUpdate(tx).First(&channel, channelId).Error; err != nil {
			return err
		}
		if !channel.needsStatusUpdate(usingKey, status, reason) {
			return nil
		}
		beforeStatus = channel.Status
		if channel.ChannelInfo.IsMultiKey {
			handlerMultiKeyUpdate(&channel, usingKey, status, reason)
		} else {
			info := channel.GetOtherInfo()
			info["status_reason"] = reason
			info["status_time"] = common.GetTimestamp()
			channel.SetOtherInfo(info)
			channel.Status = status
		}
		changed = true
		if err := channel.saveStatusStateWithDB(tx); err != nil {
			return err
		}
		if beforeStatus != channel.Status {
			return tx.Model(&Ability{}).Where("channel_id = ?", channelId).
				Select("enabled").Update("enabled", channel.Status == common.ChannelStatusEnabled).Error
		}
		return nil
	})
	if err != nil || !changed {
		return false, err
	}
	// Publish only persisted changes. Updating the cached object first would
	// make a failed write appear successful and suppress subsequent retries.
	if common.MemoryCacheEnabled {
		if channelCache, _ := CacheGetChannel(channelId); channelCache != nil {
			if channelCache.ChannelInfo.IsMultiKey {
				handlerMultiKeyUpdate(channelCache, usingKey, status, reason)
			}
			CacheUpdateChannelStatus(channelId, channel.Status)
		}
	}
	if beforeStatus != channel.Status {
		InvalidatePricingCache()
	}
	if usingKey == "" && status != common.ChannelStatusAutoDisabled || status == common.ChannelStatusAutoDisabled && !common.IsMasterNode && channelPluginHasHook(&channel, "scheduled") {
		BumpSyncTopic(SyncTopicChannels)
	}
	return true, nil
}

// DisableInvalidChannelKey quarantines a rejected physical credential only
// while its account and relay configuration still match the failed request.
// It preserves the latest key permissions under the database row lock and
// publishes the new state only after committing it.
func DisableInvalidChannelKey(snapshot *Channel, modelName, usingKey string) (*Channel, error) {
	if snapshot == nil || usingKey == "" {
		return nil, nil
	}
	expectedID, err := ChannelKeyObservationID(snapshot, modelName, usingKey)
	if err != nil {
		return nil, err
	}
	if common.MemoryCacheEnabled {
		channelStatusLock.Lock()
		defer channelStatusLock.Unlock()
	}
	pollingLock := GetChannelPollingLock(snapshot.Id)
	pollingLock.Lock()
	defer pollingLock.Unlock()
	if common.UsingMainDatabase(common.DatabaseTypeSQLite) {
		lock := sqliteChannelKeyLock(snapshot.Id)
		lock.Lock()
		defer lock.Unlock()
	}
	var updated *Channel
	statusChanged := false
	err = DB.Transaction(func(tx *gorm.DB) error {
		var current Channel
		if err := lockForUpdate(tx).First(&current, snapshot.Id).Error; err != nil {
			return err
		}
		if current.ChannelInfo.IsMultiKey != snapshot.ChannelInfo.IsMultiKey || current.Status == common.ChannelStatusManuallyDisabled || !slices.Contains(current.relayKeys(), usingKey) {
			return nil
		}
		currentID, err := ChannelKeyObservationID(&current, modelName, usingKey)
		if err != nil || currentID != expectedID {
			return err
		}
		if !current.ChannelInfo.IsMultiKey {
			statusChanged = current.Status != common.ChannelStatusAutoDisabled
			current.Status = common.ChannelStatusAutoDisabled
			info := current.GetOtherInfo()
			info["status_reason"], info["status_time"] = "Upstream API credential is invalid.", common.GetTimestamp()
			current.SetOtherInfo(info)
			if err := current.saveStatusStateWithDB(tx); err != nil {
				return err
			}
			if err := tx.Model(&Ability{}).Where("channel_id = ?", current.Id).Update("enabled", false).Error; err != nil {
				return err
			}
			updated = &current
			return nil
		}
		if current.ChannelInfo.MultiKeyStatusList == nil {
			current.ChannelInfo.MultiKeyStatusList = make(map[int]int)
		}
		if current.ChannelInfo.MultiKeyDisabledReason == nil {
			current.ChannelInfo.MultiKeyDisabledReason = make(map[int]string)
		}
		if current.ChannelInfo.MultiKeyDisabledTime == nil {
			current.ChannelInfo.MultiKeyDisabledTime = make(map[int]int64)
		}
		for index, key := range current.GetKeys() {
			if key != usingKey || current.ChannelInfo.MultiKeyStatusList[index] == common.ChannelStatusManuallyDisabled {
				continue
			}
			current.ChannelInfo.MultiKeyStatusList[index] = common.ChannelStatusAutoDisabled
			current.ChannelInfo.MultiKeyDisabledReason[index] = "Upstream API credential is invalid."
			current.ChannelInfo.MultiKeyDisabledTime[index] = common.GetTimestamp()
		}
		if !hasEnabledMultiKey(current.GetKeys(), current.ChannelInfo.MultiKeyStatusList) {
			statusChanged = current.Status != common.ChannelStatusAutoDisabled
			current.Status = common.ChannelStatusAutoDisabled
			info := current.GetOtherInfo()
			info["status_reason"], info["status_time"] = ChannelStatusReasonAllKeysDisabled, common.GetTimestamp()
			current.SetOtherInfo(info)
		}
		if err := current.saveStatusStateWithDB(tx); err != nil {
			return err
		}
		if statusChanged {
			if err := tx.Model(&Ability{}).Where("channel_id = ?", current.Id).Select("enabled").Update("enabled", false).Error; err != nil {
				return err
			}
		}
		updated = &current
		return nil
	})
	if err != nil || updated == nil {
		return nil, err
	}
	if common.MemoryCacheEnabled {
		if cached, _ := CacheGetChannel(updated.Id); cached != nil {
			cached.ChannelInfo = updated.ChannelInfo
			CacheUpdateChannelStatus(updated.Id, updated.Status)
		}
	}
	if statusChanged {
		InvalidatePricingCache()
	}
	if !common.IsMasterNode && channelPluginHasHook(updated, "scheduled") {
		BumpSyncTopic(SyncTopicChannels)
	}
	return updated, nil
}

// channelPluginHasHook reports a task plugin channel whose plugin exports
// hook. It reads the setting without GetSetting, which clears an invalid
// stored setting.
func channelPluginHasHook(ch *Channel, hook string) bool {
	var setting dto.ChannelSettings
	if ch.Type != constant.ChannelTypeTaskPlugin || ch.Setting == nil || common.UnmarshalJsonStr(*ch.Setting, &setting) != nil {
		return false
	}
	plugin, ok := jsplugin.DefaultRegistry.Get(setting.TaskPluginKey)
	return ok && plugin.HasProviderHook(hook)
}

func EnableChannelByTag(tag string) error {
	err := DB.Model(&Channel{}).Where("tag = ?", tag).Update("status", common.ChannelStatusEnabled).Error
	if err != nil {
		return err
	}
	defer BumpSyncTopic(SyncTopicChannels)
	err = UpdateAbilityStatusByTag(tag, true)
	return err
}

func DisableChannelByTag(tag string) error {
	// Explicit tag-level disable also cancels automatic restoration for
	// channels that were already disabled because all keys were unavailable.
	var channels []Channel
	if err := DB.Where("tag = ?", tag).Find(&channels).Error; err != nil {
		return err
	}
	for _, channel := range channels {
		if channel.ChannelInfo.IsMultiKey && channel.GetOtherInfo()["status_reason"] == ChannelStatusReasonAllKeysDisabled {
			if !UpdateChannelStatus(channel.Id, "", common.ChannelStatusManuallyDisabled, "manual tag operation") {
				return fmt.Errorf("failed to disable channel #%d by tag", channel.Id)
			}
		}
	}
	err := DB.Model(&Channel{}).Where("tag = ?", tag).Update("status", common.ChannelStatusManuallyDisabled).Error
	if err != nil {
		return err
	}
	defer BumpSyncTopic(SyncTopicChannels)
	err = UpdateAbilityStatusByTag(tag, false)
	return err
}

func EditChannelByTag(tag string, newTag *string, modelMapping *string, models *string, group *string, priority *int64, weight *uint, paramOverride *string, headerOverride *string) (err error) {
	defer func() {
		if err == nil {
			BumpSyncTopic(SyncTopicChannels)
		}
	}()
	updateData := Channel{}
	shouldReCreateAbilities := false
	// 如果 newTag 不为空且不等于 tag，则更新 tag
	if newTag != nil && *newTag != tag {
		updateData.Tag = newTag
	}
	if modelMapping != nil {
		updateData.ModelMapping = modelMapping
	}
	if models != nil && *models != "" {
		shouldReCreateAbilities = true
		updateData.Models = *models
	}
	if group != nil && *group != "" {
		shouldReCreateAbilities = true
		updateData.Group = *group
	}
	if priority != nil {
		updateData.Priority = priority
	}
	if weight != nil {
		updateData.Weight = weight
	}
	if paramOverride != nil {
		updateData.ParamOverride = paramOverride
	}
	if headerOverride != nil {
		updateData.HeaderOverride = headerOverride
	}

	if shouldReCreateAbilities || headerOverride != nil {
		return DB.Transaction(func(tx *gorm.DB) error {
			var channels []Channel
			if err := lockForUpdate(tx).Where("tag = ?", tag).Order("id").Find(&channels).Error; err != nil {
				return err
			}
			for _, channel := range channels {
				if err := tx.Model(&Channel{}).Where("id = ?", channel.Id).Updates(updateData).Error; err != nil {
					return err
				}
				if err := tx.First(&channel, channel.Id).Error; err != nil {
					return err
				}
				previousWeights := channel.ChannelInfo.DailyBalanceWeights
				channel.retainDailyBalanceWeights()
				if previousWeights != channel.ChannelInfo.DailyBalanceWeights {
					if err := tx.Model(&channel).Update("channel_info", channel.ChannelInfo).Error; err != nil {
						return err
					}
				}
				if shouldReCreateAbilities {
					if err := channel.PruneGroupModels(); err != nil {
						return err
					}
					if err := tx.Model(&Channel{}).Where("id = ?", channel.Id).Update("setting", channel.Setting).Error; err != nil {
						return err
					}
				}
				if err := channel.UpdateAbilities(tx); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err := DB.Model(&Channel{}).Where("tag = ?", tag).Updates(updateData).Error; err != nil {
		return err
	}
	return UpdateAbilityByTag(tag, newTag, priority, weight)
}

func UpdateChannelUsedQuota(id int, quota int) {
	if common.IsSatellite() {
		if _, err := mutateSatelliteAccounting("channel", id, 0, int64(quota), 0, false); err != nil {
			common.SysError("satellite channel usage accounting failed: " + err.Error())
		}
		return
	}
	if common.BatchUpdateEnabled {
		addNewRecord(BatchUpdateTypeChannelUsedQuota, id, quota)
		return
	}
	updateChannelUsedQuota(id, quota)
}

func updateChannelUsedQuota(id int, quota int) {
	err := DB.Model(&Channel{}).Where("id = ?", id).Update("used_quota", gorm.Expr("used_quota + ?", quota)).Error
	if err != nil {
		common.SysLog(common.LogText("failed to update channel used quota: channel_id=%d, delta_quota=%d, error=%v", id, quota, err))
	}
}

func DeleteChannelByStatus(status int64) (int64, error) {
	result := DB.Where("status = ?", status).Delete(&Channel{})
	return result.RowsAffected, result.Error
}

func DeleteDisabledChannel() (int64, error) {
	result := DB.Where("status = ? or status = ?", common.ChannelStatusAutoDisabled, common.ChannelStatusManuallyDisabled).Delete(&Channel{})
	if result.Error == nil {
		BumpSyncTopic(SyncTopicChannels)
	}
	return result.RowsAffected, result.Error
}

func GetPaginatedTags(offset int, limit int) ([]*string, error) {
	return GetPaginatedChannelTags(DB.Model(&Channel{}), offset, limit)
}

func GetPaginatedChannelTags(query *gorm.DB, offset int, limit int) ([]*string, error) {
	var tags []*string
	err := query.
		Select("DISTINCT tag").
		Where("tag is not null AND tag != ''").
		Order(clause.OrderByColumn{Column: clause.Column{Name: "tag"}}).
		Offset(offset).
		Limit(limit).
		Find(&tags).Error
	return tags, err
}

func SearchTags(keyword string, group string, model string, idSort bool) ([]*string, error) {
	var tags []*string
	modelsCol := "`models`"

	// 如果是 PostgreSQL，使用双引号
	if common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		modelsCol = `"models"`
	}

	baseURLCol := "`base_url`"
	// 如果是 PostgreSQL，使用双引号
	if common.UsingMainDatabase(common.DatabaseTypePostgreSQL) {
		baseURLCol = `"base_url"`
	}

	order := "priority desc"
	if idSort {
		order = "id desc"
	}

	// 构造基础查询
	baseQuery := DB.Model(&Channel{}).Omit("key")

	// 构造WHERE子句
	whereClause := "(id = ? OR name LIKE ? OR " + commonKeyCol + " = ? OR " + baseURLCol + " LIKE ?) AND " + modelsCol + " LIKE ?"
	args := []any{common.String2Int(keyword), "%" + keyword + "%", keyword, "%" + keyword + "%", "%" + model + "%"}
	baseQuery = ApplyChannelGroupFilter(baseQuery.Where(whereClause, args...), group)

	subQuery := baseQuery.
		Select("tag").
		Where("tag != ''").
		Order(order)

	err := DB.Table("(?) as sub", subQuery).
		Select("DISTINCT tag").
		Find(&tags).Error

	if err != nil {
		return nil, err
	}

	return tags, nil
}

func (channel *Channel) ValidateSettings() error {
	channelParams := &dto.ChannelSettings{}
	if channel.Setting != nil && *channel.Setting != "" {
		err := common.Unmarshal([]byte(*channel.Setting), channelParams)
		if err != nil {
			return err
		}
	}
	if err := channelParams.ValidateUpstreamCostRatio(); err != nil {
		return common.NewMessage(err.Error())
	}
	groups, models := channel.GetGroups(), channel.GetModels()
	for group, scoped := range channelParams.GroupModels {
		if !slices.Contains(groups, group) {
			return common.NewMessage("Group model scope contains an unknown group: {{group}}", map[string]any{"group": group})
		}
		for _, name := range scoped {
			if !slices.Contains(models, name) {
				return common.NewMessage("Group model scope contains an unknown model: {{model}}", map[string]any{"model": name})
			}
		}
	}
	if _, err := common.ParseProxyURLStrict(channelParams.Proxy); err != nil {
		return fmt.Errorf("invalid channel proxy: %w", err)
	}
	if err := channelParams.ValidateHTTPTransportForChannel(channel.Type == constant.ChannelTypeDeepSeek); err != nil {
		return err
	}
	if _, err := channelParams.EndpointURLs(channel.GetBaseURL()); err != nil {
		return common.NewMessage(err.Error())
	}
	if err := channelParams.ValidateBalanceQuery(); err != nil {
		return err
	}
	if !constant.IsValidBalanceQueryType(channelParams.BalanceQueryType) {
		return fmt.Errorf("invalid balance_query_type: %s", channelParams.BalanceQueryType)
	}
	if err := channelParams.ValidateBatch(); err != nil {
		return err
	}
	channelOtherSettings := &dto.ChannelOtherSettings{}
	if channel.OtherSettings != "" {
		err := common.UnmarshalJsonStr(channel.OtherSettings, channelOtherSettings)
		if err != nil {
			return err
		}
	}
	if err := channelOtherSettings.ValidateToolLossPolicy(); err != nil {
		return err
	}
	if preset := common.GetAdvancedCustomPreset(channel.Type); preset != nil {
		channelOtherSettings.AdvancedCustom = preset
	}
	if constant.IsAdvancedCustomChannel(channel.Type) {
		if channelOtherSettings.AdvancedCustom == nil {
			return fmt.Errorf("advanced_custom is required")
		}
	}
	if channelOtherSettings.AdvancedCustom != nil {
		if err := channelOtherSettings.AdvancedCustom.Validate(); err != nil {
			return err
		}
	}
	if constant.IsAdvancedCustomChannel(channel.Type) && channelOtherSettings.UpstreamModelUpdateCheckEnabled {
		if _, ok := channelOtherSettings.AdvancedCustom.ModelListRoute(); !ok {
			return fmt.Errorf("advanced custom channels require a %s route when upstream model update checks are enabled", dto.AdvancedCustomModelListPath)
		}
	}
	return nil
}

func (channel *Channel) GetSetting() dto.ChannelSettings {
	setting := dto.ChannelSettings{}
	if channel.Setting != nil && *channel.Setting != "" {
		err := common.Unmarshal([]byte(*channel.Setting), &setting)
		if err != nil {
			common.SysLog(common.LogText("failed to unmarshal setting: channel_id=%d, error=%v", channel.Id, err))
			channel.Setting = nil // 清空设置以避免后续错误
			// Only the cleared column is written: the rest of this copy, its key
			// included, may be older than the stored channel.
			_ = DB.Model(&Channel{}).Where("id = ?", channel.Id).Update("setting", nil).Error
		}
	}
	// A remote node may not be able to reach the primary's private proxy.
	if common.IsSatellite() && common.GetEnvOrDefaultBool("SATELLITE_DIRECT_UPSTREAM", false) {
		setting.Proxy = ""
	}
	return setting
}

func (channel *Channel) SetSetting(setting dto.ChannelSettings) {
	settingBytes, err := common.Marshal(setting)
	if err != nil {
		common.SysLog(common.LogText("failed to marshal setting: channel_id=%d, error=%v", channel.Id, err))
		return
	}
	channel.Setting = common.GetPointer[string](string(settingBytes))
}

func (channel *Channel) GetOtherSettings() dto.ChannelOtherSettings {
	setting := dto.ChannelOtherSettings{}
	if channel.OtherSettings != "" {
		err := common.UnmarshalJsonStr(channel.OtherSettings, &setting)
		if err != nil {
			common.SysLog(common.LogText("failed to unmarshal setting: channel_id=%d, error=%v", channel.Id, err))
			channel.OtherSettings = "{}" // 清空设置以避免后续错误
			// Only the cleared column is written, as in GetSetting.
			_ = DB.Model(&Channel{}).Where("id = ?", channel.Id).Update("settings", channel.OtherSettings).Error
		}
	}
	if preset := common.GetAdvancedCustomPreset(channel.Type); preset != nil {
		setting.AdvancedCustom = preset
	}
	return setting
}

func (channel *Channel) SetOtherSettings(setting dto.ChannelOtherSettings) {
	settingBytes, err := common.Marshal(setting)
	if err != nil {
		common.SysLog(common.LogText("failed to marshal setting: channel_id=%d, error=%v", channel.Id, err))
		return
	}
	channel.OtherSettings = string(settingBytes)
}

func (channel *Channel) GetParamOverride() map[string]any {
	paramOverride := make(map[string]any)
	if channel.ParamOverride != nil && *channel.ParamOverride != "" {
		err := common.Unmarshal([]byte(*channel.ParamOverride), &paramOverride)
		if err != nil {
			common.SysLog(common.LogText("failed to unmarshal param override: channel_id=%d, error=%v", channel.Id, err))
		}
	}
	return paramOverride
}

func (channel *Channel) GetHeaderOverride() map[string]any {
	headerOverride := make(map[string]any)
	if channel.HeaderOverride != nil && *channel.HeaderOverride != "" {
		err := common.Unmarshal([]byte(*channel.HeaderOverride), &headerOverride)
		if err != nil {
			common.SysLog(common.LogText("failed to unmarshal header override: channel_id=%d, error=%v", channel.Id, err))
		}
	}
	return headerOverride
}

func GetChannelsByIds(ids []int) ([]*Channel, error) {
	var channels []*Channel
	err := DB.Where("id in (?)", ids).Find(&channels).Error
	return channels, err
}

func BatchSetChannelTag(ids []int, tag *string) error {
	// 开启事务
	tx := DB.Begin()
	if tx.Error != nil {
		return tx.Error
	}

	// 更新标签
	err := tx.Model(&Channel{}).Where("id in (?)", ids).Update("tag", tag).Error
	if err != nil {
		tx.Rollback()
		return err
	}

	// Read our uncommitted tag changes before rebuilding abilities.
	var channels []*Channel
	err = tx.Where("id in (?)", ids).Find(&channels).Error
	if err != nil {
		tx.Rollback()
		return err
	}

	for _, channel := range channels {
		err = channel.UpdateAbilities(tx)
		if err != nil {
			tx.Rollback()
			return err
		}
	}

	// 提交事务
	if err = tx.Commit().Error; err != nil {
		return err
	}
	BumpSyncTopic(SyncTopicChannels)
	return nil
}

// CountAllChannels returns total channels in DB
func CountAllChannels() (int64, error) {
	var total int64
	err := DB.Model(&Channel{}).Count(&total).Error
	return total, err
}

// CountAllTags returns number of non-empty distinct tags
func CountAllTags() (int64, error) {
	return CountChannelTags(DB.Model(&Channel{}))
}

func CountChannelTags(query *gorm.DB) (int64, error) {
	var total int64
	err := query.Where("tag is not null AND tag != ''").Distinct("tag").Count(&total).Error
	return total, err
}

// Get channels of specified type with pagination
func GetChannelsByType(startIdx int, num int, idSort bool, channelType int) ([]*Channel, error) {
	var channels []*Channel
	order := "priority desc"
	if idSort {
		order = "id desc"
	}
	err := DB.Where("type = ?", channelType).Order(order).Limit(num).Offset(startIdx).Omit("key").Find(&channels).Error
	return channels, err
}

// Count channels of specific type
func CountChannelsByType(channelType int) (int64, error) {
	var count int64
	err := DB.Model(&Channel{}).Where("type = ?", channelType).Count(&count).Error
	return count, err
}

// Return map[type]count for all channels
func CountChannelsGroupByType() (map[int64]int64, error) {
	type result struct {
		Type  int64 `gorm:"column:type"`
		Count int64 `gorm:"column:count"`
	}
	var results []result
	err := DB.Model(&Channel{}).Select("type, count(*) as count").Group("type").Find(&results).Error
	if err != nil {
		return nil, err
	}
	counts := make(map[int64]int64)
	for _, r := range results {
		counts[r.Type] = r.Count
	}
	return counts, nil
}
