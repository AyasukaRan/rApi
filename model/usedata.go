package model

import (
	"context"
	"fmt"
	"math"
	"slices"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

// QuotaData 柱状图数据
type QuotaData struct {
	Finance             *DashboardFinance `json:"finance,omitempty" gorm:"-"`
	Id                  int               `json:"id"`
	UserID              int               `json:"user_id" gorm:"index"`
	Username            string            `json:"username" gorm:"index:idx_qdt_model_user_name,priority:2;size:64;default:''"`
	ModelName           string            `json:"model_name" gorm:"index:idx_qdt_model_user_name,priority:1;size:64;default:''"`
	CreatedAt           int64             `json:"created_at" gorm:"bigint;index:idx_qdt_created_at,priority:2"`
	UseGroup            string            `json:"use_group" gorm:"index;size:64;default:''"`
	TokenID             int               `json:"token_id" gorm:"index;default:0"`
	ChannelID           int               `json:"channel_id" gorm:"index;default:0"`
	NodeName            string            `json:"node_name" gorm:"index;size:64;default:''"`
	TokenUsed           int               `json:"token_used" gorm:"default:0"`
	Count               int               `json:"count" gorm:"default:0"`
	Quota               int               `json:"quota" gorm:"default:0"`
	ClientTool          string            `json:"client_tool" gorm:"size:64;default:''"`
	CacheReadTokens     int64             `json:"cache_read_tokens" gorm:"default:0"`
	CacheCreationTokens int64             `json:"cache_creation_tokens" gorm:"default:0"`
}

type QuotaDataLogParams struct {
	UserID              int
	Username            string
	ModelName           string
	Quota               int
	CreatedAt           int64
	TokenUsed           int
	ClientTool          string
	CacheReadTokens     int64
	CacheCreationTokens int64
	UseGroup            string
	TokenID             int
	ChannelID           int
	NodeName            string
}

func UpdateQuotaData() {
	UpdateQuotaDataContext(context.Background())
}

func UpdateQuotaDataContext(ctx context.Context) {
	for ctx.Err() == nil {
		if common.DataExportEnabled {
			common.SysLog(common.LogText("updating dashboard data..."))
			SaveQuotaDataCache()
		}
		timer := time.NewTimer(time.Duration(common.DataExportInterval) * time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

var CacheQuotaData = make(map[string]*QuotaData)
var CacheQuotaDataLock = sync.Mutex{}

func logQuotaDataCache(quotaData *QuotaData) {
	key := fmt.Sprintf("%d\x00%s\x00%s\x00%d\x00%s\x00%d\x00%d\x00%s\x00%s",
		quotaData.UserID,
		quotaData.Username,
		quotaData.ModelName,
		quotaData.CreatedAt,
		quotaData.UseGroup,
		quotaData.TokenID,
		quotaData.ChannelID,
		quotaData.NodeName,
		quotaData.ClientTool,
	)
	count := quotaData.Count
	quota := quotaData.Quota
	tokenUsed := quotaData.TokenUsed
	cachedQuotaData, ok := CacheQuotaData[key]
	if ok {
		cachedQuotaData.Count += count
		cachedQuotaData.Quota += quota
		cachedQuotaData.TokenUsed += tokenUsed
		cachedQuotaData.CacheReadTokens += quotaData.CacheReadTokens
		cachedQuotaData.CacheCreationTokens += quotaData.CacheCreationTokens
		quotaData = cachedQuotaData
	}
	CacheQuotaData[key] = quotaData
}

func LogQuotaData(params QuotaDataLogParams) {
	// 只精确到小时
	createdAt := params.CreatedAt - (params.CreatedAt % 3600)
	quotaData := &QuotaData{
		UserID:              params.UserID,
		Username:            params.Username,
		ModelName:           params.ModelName,
		CreatedAt:           createdAt,
		UseGroup:            params.UseGroup,
		TokenID:             params.TokenID,
		ChannelID:           params.ChannelID,
		NodeName:            params.NodeName,
		Count:               1,
		Quota:               params.Quota,
		TokenUsed:           params.TokenUsed,
		ClientTool:          params.ClientTool,
		CacheReadTokens:     max(0, params.CacheReadTokens),
		CacheCreationTokens: max(0, params.CacheCreationTokens),
	}

	CacheQuotaDataLock.Lock()
	defer CacheQuotaDataLock.Unlock()
	logQuotaDataCache(quotaData)
}

func SaveQuotaDataCache() {
	CacheQuotaDataLock.Lock()
	defer CacheQuotaDataLock.Unlock()
	size := len(CacheQuotaData)
	// 如果缓存中有数据，就保存到数据库中
	// 1. 先查询数据库中是否有数据
	// 2. 如果有数据，就更新数据
	// 3. 如果没有数据，就插入数据
	for _, quotaData := range CacheQuotaData {
		quotaDataDB := &QuotaData{}
		DB.Table("quota_data").
			Where("user_id = ? and username = ? and model_name = ? and created_at = ? and use_group = ? and token_id = ? and channel_id = ? and node_name = ? and COALESCE(client_tool, '') = ?",
				quotaData.UserID, quotaData.Username, quotaData.ModelName, quotaData.CreatedAt, quotaData.UseGroup, quotaData.TokenID, quotaData.ChannelID, quotaData.NodeName, quotaData.ClientTool).
			First(quotaDataDB)
		if quotaDataDB.Id > 0 {
			//quotaDataDB.Count += quotaData.Count
			//quotaDataDB.Quota += quotaData.Quota
			//DB.Table("quota_data").Save(quotaDataDB)
			increaseQuotaData(quotaData)
		} else {
			DB.Table("quota_data").Create(quotaData)
		}
	}
	CacheQuotaData = make(map[string]*QuotaData)
	common.SysLog(common.LogText("saved dashboard data, %d records", size))
}

func increaseQuotaData(quotaData *QuotaData) {
	err := DB.Table("quota_data").
		Where("user_id = ? and username = ? and model_name = ? and created_at = ? and use_group = ? and token_id = ? and channel_id = ? and node_name = ? and COALESCE(client_tool, '') = ?",
			quotaData.UserID, quotaData.Username, quotaData.ModelName, quotaData.CreatedAt, quotaData.UseGroup, quotaData.TokenID, quotaData.ChannelID, quotaData.NodeName, quotaData.ClientTool).
		Updates(map[string]any{
			"count":                 gorm.Expr("count + ?", quotaData.Count),
			"quota":                 gorm.Expr("quota + ?", quotaData.Quota),
			"token_used":            gorm.Expr("token_used + ?", quotaData.TokenUsed),
			"cache_read_tokens":     gorm.Expr("cache_read_tokens + ?", quotaData.CacheReadTokens),
			"cache_creation_tokens": gorm.Expr("cache_creation_tokens + ?", quotaData.CacheCreationTokens),
		}).Error
	if err != nil {
		common.SysLog(common.LogText("increaseQuotaData error: %s", err))
	}
}

func GetQuotaDataByUsername(username string, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	return getQuotaDataByUsername(context.Background(), username, startTime, endTime)
}

func getQuotaDataByUsername(ctx context.Context, username string, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	var quotaDatas []*QuotaData
	// 从quota_data表中查询数据
	err = DB.WithContext(ctx).Table("quota_data").
		Select("user_id, username, model_name, created_at, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used, sum(cache_read_tokens) as cache_read_tokens, sum(cache_creation_tokens) as cache_creation_tokens").
		Where("username = ? and created_at >= ? and created_at <= ?", username, startTime, endTime).
		Group("user_id, username, model_name, created_at").
		Find(&quotaDatas).Error
	if err != nil {
		return nil, err
	}
	return attachLedgerQuotaRows(ctx, quotaDatas, startTime, endTime, username, nil, "user_model")
}

func GetQuotaDataByUserId(userId int, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	return GetQuotaDataByUserIdContext(context.Background(), userId, startTime, endTime)
}

func GetQuotaDataByUserIdContext(ctx context.Context, userId int, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	var quotaDatas []*QuotaData
	// 从quota_data表中查询数据
	err = DB.WithContext(ctx).Table("quota_data").
		Select("user_id, username, model_name, created_at, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used, sum(cache_read_tokens) as cache_read_tokens, sum(cache_creation_tokens) as cache_creation_tokens").
		Where("user_id = ? and created_at >= ? and created_at <= ?", userId, startTime, endTime).
		Group("user_id, username, model_name, created_at").
		Find(&quotaDatas).Error
	if err != nil {
		return nil, err
	}
	return attachLedgerQuotaRows(ctx, quotaDatas, startTime, endTime, "", &userId, "user_model")
}

func GetQuotaDataGroupByUser(startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	return GetQuotaDataGroupByUserContext(context.Background(), startTime, endTime)
}

func GetQuotaDataGroupByUserContext(ctx context.Context, startTime int64, endTime int64) (quotaData []*QuotaData, err error) {
	var quotaDatas []*QuotaData
	err = DB.WithContext(ctx).Table("quota_data").
		Select("user_id, username, created_at, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used, sum(cache_read_tokens) as cache_read_tokens, sum(cache_creation_tokens) as cache_creation_tokens").
		Where("created_at >= ? and created_at <= ?", startTime, endTime).
		Group("user_id, username, created_at").
		Find(&quotaDatas).Error
	if err != nil {
		return nil, err
	}
	return attachLedgerQuotaRows(ctx, quotaDatas, startTime, endTime, "", nil, "user")
}

func GetAllQuotaDates(startTime int64, endTime int64, username string) (quotaData []*QuotaData, err error) {
	return GetAllQuotaDatesContext(context.Background(), startTime, endTime, username)
}

func GetAllQuotaDatesContext(ctx context.Context, startTime int64, endTime int64, username string) (quotaData []*QuotaData, err error) {
	if username != "" {
		return getQuotaDataByUsername(ctx, username, startTime, endTime)
	}
	var quotaDatas []*QuotaData
	// 从quota_data表中查询数据
	// only select model_name, sum(count) as count, sum(quota) as quota, model_name, created_at from quota_data group by model_name, created_at;
	//err = DB.Table("quota_data").Where("created_at >= ? and created_at <= ?", startTime, endTime).Find(&quotaDatas).Error
	err = DB.WithContext(ctx).Table("quota_data").Select("model_name, sum(count) as count, sum(quota) as quota, sum(token_used) as token_used, sum(cache_read_tokens) as cache_read_tokens, sum(cache_creation_tokens) as cache_creation_tokens, created_at").Where("created_at >= ? and created_at <= ?", startTime, endTime).Group("model_name, created_at").Find(&quotaDatas).Error
	if err != nil {
		return nil, err
	}
	return attachLedgerQuotaRows(ctx, quotaDatas, startTime, endTime, "", nil, "model")
}

// SourceQuotaData uses the same consumed-request totals as the model dashboard.
// An empty client_tool preserves legacy and unrecognized requests as one group.
type SourceQuotaData struct {
	Finance    *DashboardFinance `json:"finance,omitempty" gorm:"-"`
	ClientTool string            `json:"client_tool"`
	CreatedAt  int64             `json:"created_at,omitempty"`
	Count      int64             `json:"count"`
	TokenUsed  int64             `json:"token_used"`
	Quota      int64             `json:"quota"`
}

func GetSourceQuotaData(startTime int64, endTime int64, username string, userID int, role int, timeSeries bool) ([]SourceQuotaData, error) {
	return GetSourceQuotaDataContext(context.Background(), startTime, endTime, username, userID, role, timeSeries)
}

func GetSourceQuotaDataContext(ctx context.Context, startTime int64, endTime int64, username string, userID int, role int, timeSeries bool) ([]SourceQuotaData, error) {
	rows := make([]SourceQuotaData, 0)
	selectColumns := "sum(count) as count, sum(token_used) as token_used, sum(quota) as quota"
	query := DB.WithContext(ctx).Table("quota_data").Where("created_at >= ? AND created_at <= ?", startTime, endTime)
	if timeSeries {
		selectColumns += ", created_at"
		query = query.Group("created_at").Order("created_at ASC")
	}
	if role < common.RoleAdminUser {
		// Group by the authenticated user so an empty range still returns no rows.
		query = query.Where("user_id = ?", userID).Group("user_id")
	} else {
		selectColumns += ", COALESCE(client_tool, '') as client_tool"
		query = query.Group("COALESCE(client_tool, '')").Order("count DESC, client_tool ASC")
		if username != "" {
			query = query.Where("username = ?", username)
		}
	}
	err := query.Select(selectColumns).Find(&rows).Error
	if err != nil {
		return nil, err
	}
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return rows, nil
	}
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
	indexed := map[dashboardFinanceKey]int{}
	for i := range rows {
		rows[i].Quota = 0
		rows[i].Count = 0
		indexed[dashboardFinanceKey{CreatedAt: rows[i].CreatedAt, ClientTool: rows[i].ClientTool}] = i
	}
	for key, usage := range facts {
		group := dashboardFinanceKey{}
		if timeSeries {
			group.CreatedAt = key.Minute
		}
		if role >= common.RoleAdminUser {
			group.ClientTool = key.ClientTool
		}
		i, ok := indexed[group]
		if !ok {
			i = len(rows)
			indexed[group] = i
			rows = append(rows, SourceQuotaData{CreatedAt: group.CreatedAt, ClientTool: group.ClientTool})
		}
		if usage.Quota > int64(common.MaxWalletQuota)-rows[i].Quota {
			return nil, errDashboardLedgerLimit
		}
		rows[i].Quota += usage.Quota
		rows[i].Count += usage.Count
	}
	return rows, nil
}

// Keep non-financial counters in the existing cache while authoritative fees
// and their request denominator come from published consumption-log facts.
func attachLedgerQuotaRows(ctx context.Context, rows []*QuotaData, start, end int64, username string, userID *int, mode string) ([]*QuotaData, error) {
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return rows, nil
	}
	if end == math.MaxInt64 {
		return nil, ErrDashboardInvalid
	}
	facts, err := loadDashboardLedgerUsage(ctx, start, end+1, username, userID)
	if err != nil {
		return nil, err
	}
	var names map[int]string
	if mode == "user" || mode == "user_model" {
		names, err = dashboardLedgerUserLabels(ctx, facts)
		if err != nil {
			return nil, err
		}
	}
	grouped := map[dashboardFinanceKey]*QuotaData{}
	for _, row := range rows {
		row.Quota, row.Count = 0, 0
		key := dashboardFinanceKey{CreatedAt: row.CreatedAt}
		if mode == "user" {
			key.UserID = row.UserID
			key.Username = dashboardLedgerUserLabel(names, row.UserID, row.Username)
		} else {
			key.ModelName = row.ModelName
		}
		if mode == "user_model" {
			key.UserID = row.UserID
			key.Username = dashboardLedgerUserLabel(names, row.UserID, row.Username)
		}
		if mode == "user" || mode == "user_model" {
			row.Username = key.Username
		}
		if previous := grouped[key]; previous != nil {
			previous.TokenUsed += row.TokenUsed
			previous.CacheReadTokens += row.CacheReadTokens
			previous.CacheCreationTokens += row.CacheCreationTokens
		} else {
			grouped[key] = row
		}
	}
	for key, usage := range facts {
		group := dashboardFinanceKey{CreatedAt: key.Minute}
		if mode == "user" {
			group.UserID = key.UserID
			group.Username = dashboardLedgerUserLabel(names, key.UserID, key.User)
		} else {
			group.ModelName = key.Model
		}
		if mode == "user_model" {
			group.UserID = key.UserID
			group.Username = dashboardLedgerUserLabel(names, key.UserID, key.User)
		}
		row := grouped[group]
		if row == nil {
			row = &QuotaData{CreatedAt: group.CreatedAt, UserID: group.UserID, Username: group.Username, ModelName: group.ModelName}
			grouped[group] = row
			rows = append(rows, row)
		}
		if usage.Quota > int64(common.MaxWalletQuota)-int64(row.Quota) {
			return nil, errDashboardLedgerLimit
		}
		row.Quota += int(usage.Quota)
		row.Count += int(usage.Count)
	}
	rows = rows[:0]
	for _, row := range grouped {
		rows = append(rows, row)
	}
	slices.SortStableFunc(rows, func(a, b *QuotaData) int {
		if a.CreatedAt < b.CreatedAt {
			return -1
		}
		if a.CreatedAt > b.CreatedAt {
			return 1
		}
		return 0
	})
	return rows, nil
}
