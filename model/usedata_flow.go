package model

import (
	"context"
	"fmt"
	"math"
	"slices"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

type FlowQuotaData struct {
	Finance            *DashboardFinance `json:"finance,omitempty" gorm:"-"`
	UserID             int               `json:"user_id,omitempty" gorm:"column:user_id"`
	Username           string            `json:"username,omitempty" gorm:"column:username"`
	NodeName           string            `json:"node_name,omitempty" gorm:"column:node_name"`
	TokenID            int               `json:"token_id,omitempty" gorm:"column:token_id"`
	TokenName          string            `json:"token_name,omitempty" gorm:"-"`
	UseGroup           string            `json:"use_group" gorm:"column:use_group"`
	ChannelID          int               `json:"channel_id,omitempty" gorm:"column:channel_id"`
	ChannelName        string            `json:"channel_name,omitempty" gorm:"-"`
	ChannelKeyIdentity string            `json:"channel_key_identity,omitempty" gorm:"-"`
	ChannelKeyName     string            `json:"channel_key_name,omitempty" gorm:"-"`
	ModelName          string            `json:"model_name" gorm:"column:model_name"`
	TokenUsed          int               `json:"token_used" gorm:"column:token_used"`
	Count              int               `json:"count" gorm:"column:count"`
	Quota              int               `json:"quota" gorm:"column:quota"`
}

// Reuse the safe ID/name directory for a cached flow projection. Callers strip
// restricted dimensions before resolving labels; no credential column is read.
func FillFlowTokenNames(ctx context.Context, rows []*FlowQuotaData) error {
	return fillFlowTokenNames(DB.WithContext(ctx), rows)
}

func GetFlowQuotaData(startTime int64, endTime int64, username string, userID int, role int) ([]*FlowQuotaData, error) {
	return GetFlowQuotaDataContext(context.Background(), startTime, endTime, username, userID, role)
}

func GetFlowQuotaDataContext(ctx context.Context, startTime int64, endTime int64, username string, userID int, role int) ([]*FlowQuotaData, error) {
	var rows []*FlowQuotaData
	var err error
	switch {
	case role >= common.RoleRootUser:
		rows, err = getRootFlowQuotaData(ctx, startTime, endTime, username)
	case role >= common.RoleAdminUser:
		rows, err = getAdminFlowQuotaData(ctx, startTime, endTime, username)
	default:
		rows, err = getSelfFlowQuotaData(ctx, startTime, endTime, userID)
	}
	if err != nil {
		return nil, err
	}
	if !common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		if endTime == math.MaxInt64 {
			return nil, ErrDashboardInvalid
		}
		var owner *int
		if role < common.RoleAdminUser {
			owner = &userID
			username = ""
		}
		facts, err := loadDashboardLedgerUsage(ctx, startTime, endTime+1, username, owner)
		if err != nil {
			return nil, err
		}
		indexed := map[dashboardFinanceKey]*FlowQuotaData{}
		for _, row := range rows {
			row.Quota, row.Count = 0, 0
			indexed[dashboardFinanceKey{UserID: row.UserID, Username: row.Username, ModelName: row.ModelName, UseGroup: row.UseGroup, ChannelID: row.ChannelID, TokenID: row.TokenID, NodeName: row.NodeName}] = row
		}
		for key, usage := range facts {
			if key.Group == "" {
				continue
			}
			group := dashboardFinanceKey{UseGroup: key.Group, ModelName: key.Model}
			if role >= common.RoleAdminUser {
				group.UserID = key.UserID
				group.Username = key.User
				group.ChannelID = key.Channel
			}
			if role < common.RoleAdminUser || role >= common.RoleRootUser {
				group.TokenID = key.TokenID
			}
			if role >= common.RoleRootUser {
				group.NodeName = key.Node
				if group.NodeName == "" {
					group.NodeName = key.FinanceNode
				}
			}
			row := indexed[group]
			if row == nil {
				row = &FlowQuotaData{UserID: group.UserID, Username: group.Username, ModelName: group.ModelName, UseGroup: group.UseGroup, ChannelID: group.ChannelID, TokenID: group.TokenID, NodeName: group.NodeName}
				indexed[group] = row
				rows = append(rows, row)
			}
			if usage.Quota > int64(common.MaxWalletQuota)-int64(row.Quota) {
				return nil, errDashboardLedgerLimit
			}
			row.Quota += int(usage.Quota)
			row.Count += int(usage.Count)
		}
		slices.SortStableFunc(rows, func(a, b *FlowQuotaData) int {
			if a.Quota > b.Quota {
				return -1
			}
			if a.Quota < b.Quota {
				return 1
			}
			return 0
		})
	}
	if role < common.RoleAdminUser || role >= common.RoleRootUser {
		if err := FillFlowTokenNames(ctx, rows); err != nil {
			return nil, err
		}
	}
	if role >= common.RoleAdminUser {
		if err := fillFlowChannelNames(ctx, rows); err != nil {
			return nil, err
		}
	}
	return rows, nil
}

func flowQuotaBaseQuery(ctx context.Context, startTime, endTime int64) *gorm.DB {
	query := DB.WithContext(ctx).Table("quota_data").
		Where("use_group <> ''").
		Where("created_at >= ? and created_at <= ?", startTime, endTime)
	return query
}

func getSelfFlowQuotaData(ctx context.Context, startTime, endTime int64, userID int) ([]*FlowQuotaData, error) {
	rows := make([]*FlowQuotaData, 0)
	err := flowQuotaBaseQuery(ctx, startTime, endTime).
		Select("token_id, use_group, model_name, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used").
		Where("user_id = ?", userID).
		Group("token_id, use_group, model_name").
		Order("quota DESC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func getAdminFlowQuotaData(ctx context.Context, startTime, endTime int64, username string) ([]*FlowQuotaData, error) {
	rows := make([]*FlowQuotaData, 0)
	query := flowQuotaBaseQuery(ctx, startTime, endTime).
		Select("user_id, username, use_group, model_name, channel_id, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used")
	if username != "" {
		query = query.Where("username = ?", username)
	}
	err := query.
		Group("user_id, username, use_group, model_name, channel_id").
		Order("quota DESC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func getRootFlowQuotaData(ctx context.Context, startTime, endTime int64, username string) ([]*FlowQuotaData, error) {
	rows := make([]*FlowQuotaData, 0)
	query := flowQuotaBaseQuery(ctx, startTime, endTime).
		Select("user_id, username, node_name, token_id, use_group, model_name, channel_id, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used")
	if username != "" {
		query = query.Where("username = ?", username)
	}
	err := query.
		Group("user_id, username, node_name, token_id, use_group, model_name, channel_id").
		Order("quota DESC").
		Find(&rows).Error
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func fillFlowTokenNames(db *gorm.DB, rows []*FlowQuotaData) error {
	tokenIDSet := make(map[int]struct{})
	tokenIDs := make([]int, 0)
	for _, row := range rows {
		if row.TokenID == 0 {
			continue
		}
		if _, ok := tokenIDSet[row.TokenID]; ok {
			continue
		}
		tokenIDSet[row.TokenID] = struct{}{}
		tokenIDs = append(tokenIDs, row.TokenID)
	}
	if len(tokenIDs) == 0 {
		return nil
	}

	var tokens []struct {
		Id   int    `gorm:"column:id"`
		Name string `gorm:"column:name"`
	}
	if err := db.Model(&Token{}).Select("id, name").Where("id IN ?", tokenIDs).Find(&tokens).Error; err != nil {
		return err
	}
	tokenNameByID := make(map[int]string, len(tokens))
	for _, token := range tokens {
		tokenNameByID[token.Id] = token.Name
	}
	// Deleted tokens are intentionally not resolved here: leave TokenName empty
	// so the frontend can render a localized "deleted (id)" label instead.
	for _, row := range rows {
		if name := tokenNameByID[row.TokenID]; name != "" {
			row.TokenName = name
		}
	}
	return nil
}

func fillFlowChannelNames(ctx context.Context, rows []*FlowQuotaData) error {
	channelIDSet := make(map[int]struct{})
	channelIDs := make([]int, 0)
	for _, row := range rows {
		if row.ChannelID == 0 {
			continue
		}
		if _, ok := channelIDSet[row.ChannelID]; ok {
			continue
		}
		channelIDSet[row.ChannelID] = struct{}{}
		channelIDs = append(channelIDs, row.ChannelID)
	}
	if len(channelIDs) == 0 {
		return nil
	}

	channelNameByID := make(map[int]string, len(channelIDs))
	if common.MemoryCacheEnabled {
		for _, channelID := range channelIDs {
			if channel, err := CacheGetChannel(channelID); err == nil {
				channelNameByID[channelID] = channel.Name
			}
		}
	} else {
		var channels []struct {
			Id   int    `gorm:"column:id"`
			Name string `gorm:"column:name"`
		}
		if err := DB.WithContext(ctx).Table("channels").Select("id, name").Where("id IN ?", channelIDs).Find(&channels).Error; err != nil {
			return err
		}
		for _, channel := range channels {
			channelNameByID[channel.Id] = channel.Name
		}
	}
	for _, row := range rows {
		if name := channelNameByID[row.ChannelID]; name != "" {
			row.ChannelName = name
			continue
		}
		if row.ChannelID > 0 {
			row.ChannelName = fmt.Sprintf("channel-%d", row.ChannelID)
		}
	}
	return nil
}
