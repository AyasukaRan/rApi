package model

import (
	"context"

	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ChannelKeyDashboardSource is a read-only signature of one channel/hour. The
// count also detects a lower log ID committed after a higher ID was observed.
type ChannelKeyDashboardSource struct {
	Count       int64
	FirstID     int
	LastID      int
	PrefixCount int64
	Revision    int64
}

type ChannelKeyDashboardChannel struct {
	ID   int
	Name string
}

// Keep the management directory bounded and never load channel credentials.
// Disabled channels remain visible because their historical usage still counts.
func ListChannelKeyDashboardChannels(ctx context.Context, ids []int) ([]ChannelKeyDashboardChannel, error) {
	var channels []ChannelKeyDashboardChannel
	query := DB.WithContext(ctx).Model(&Channel{}).Select("id", "name").Order("id").Limit(101)
	if len(ids) > 0 {
		query = query.Where("id IN ?", ids)
	}
	err := query.Find(&channels).Error
	return channels, err
}

func channelKeyDashboardLogs(db *gorm.DB, channelID int, hour int64) *gorm.DB {
	return applyLogSourceFilter(db.Model(&Log{}).Table("?", clause.Table{Name: db.NamingStrategy.TableName("logs"), Alias: "logs"}).Where("channel_id = ? AND created_at >= ? AND created_at < ?", channelID, hour, hour+3600).
		Where("type IN ?", []int{LogTypeConsume, LogTypeError}))
}

func ReadChannelKeyDashboardSource(ctx context.Context, db *gorm.DB, channelID int, hour int64, after int) (ChannelKeyDashboardSource, error) {
	var result ChannelKeyDashboardSource
	err := channelKeyDashboardLogs(db.WithContext(ctx), channelID, hour).
		Select("COUNT(*) AS count, COALESCE(MIN(id), 0) AS first_id, COALESCE(MAX(id), 0) AS last_id, COALESCE(SUM(CASE WHEN id <= ? THEN 1 ELSE 0 END), 0) AS prefix_count", after).Scan(&result).Error
	if err != nil {
		return result, err
	}
	// The existing finance triggers invalidate corrected/deleted source hours.
	// Its projector can also advance the revision, causing a safe conservative
	// rebuild of this hour only. This reader never changes the finance payload.
	if db == LOG_DB && DashboardFinanceRollupEnabled() {
		err = db.WithContext(ctx).Model(&DashboardFinanceHour{}).Where("hour = ?", hour).Select("revision").Scan(&result.Revision).Error
	}
	return result, err
}

func ListChannelKeyDashboardPage(ctx context.Context, db *gorm.DB, channelID int, hour int64, after, until int) ([]Log, error) {
	var rows []Log
	err := channelKeyDashboardLogs(db.WithContext(ctx), channelID, hour).
		Select("id", "channel_id", "created_at", "type", "user_id", "username", "token_id", "group", "quota", "model_name", "prompt_tokens", "completion_tokens", "is_stream", "other").
		Where("id > ? AND id <= ?", after, until).Order("id").Limit(256).Find(&rows).Error
	return rows, err
}

// Balance pages use the primary database, independently of a separate log DB.
func ListChannelKeyDashboardBalances(ctx context.Context, db *gorm.DB, channelID int, start, end, after int64) ([]ChannelBalanceSample, error) {
	var rows []ChannelBalanceSample
	err := db.WithContext(ctx).Where("channel_id = ? AND checked_at >= ? AND checked_at < ? AND id > ?", channelID, start, end, after).
		Order("id").Limit(256).Find(&rows).Error
	return rows, err
}
