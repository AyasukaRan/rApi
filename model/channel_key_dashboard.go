package model

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ChannelKeyDashboardSnapshot is disposable, one row per channel and hour
// in the log DB. Only the background projector writes it. There is no trigger
// or dependency on this table in the relay, log import or settlement paths.
type ChannelKeyDashboardSnapshot struct {
	ChannelID int    `gorm:"primaryKey;autoIncrement:false"`
	Hour      int64  `gorm:"primaryKey;autoIncrement:false"`
	Checksum  string `gorm:"size:64"`
	Payload   []byte
}

var channelKeySnapshotDB atomic.Pointer[gorm.DB]

// DashboardSharedAccounts supplies membership only, never a balance or cost.
// Accept only the period covered by the observation and the following day.
// A pending rolling update may retain the last applied account membership.
func (channel *Channel) DashboardSharedAccounts(hour int64) map[string]string {
	config, day := channel.ChannelInfo.DailyBalanceWeighting, channel.ChannelInfo.DailyBalanceWeights
	if channel.Type != constant.ChannelTypeDeepSeek || !channel.ChannelInfo.IsMultiKey ||
		channel.ChannelInfo.MultiKeyMode != constant.MultiKeyModeWeightedUsage ||
		config == nil || !config.Enabled || day == nil || !(day.Status == "ready" && day.Source == "calendar_day" || day.AppliedSource == RollingBalanceSource) ||
		day.StartedAt <= 0 || day.EndedAt <= day.StartedAt || hour < day.StartedAt/3600*3600 || hour >= day.EndedAt/3600*3600+86400 {
		return nil
	}
	configuration, err := channelBalanceConfigurationHash(channel)
	if err != nil || configuration != day.BalanceConfigurationHash {
		return nil
	}
	groups := make(map[string]string)
	for i, account := range day.Accounts {
		if account.Status != "ready" || len(account.KeyIdentities) < 2 {
			continue
		}
		for _, id := range account.KeyIdentities {
			if _, duplicate := groups[id]; duplicate || id == "" {
				return nil
			}
			groups[id] = strconv.Itoa(i + 1)
		}
	}
	return groups
}

func InitChannelKeyDashboardSnapshots(migrate bool) error {
	channelKeySnapshotDB.Store(nil)
	if LOG_DB == nil || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return nil
	}
	if migrate {
		if err := LOG_DB.AutoMigrate(&ChannelKeyDashboardSnapshot{}); err != nil {
			return err
		}
	} else if !LOG_DB.Migrator().HasTable(&ChannelKeyDashboardSnapshot{}) {
		return nil
	}
	channelKeySnapshotDB.Store(LOG_DB)
	return nil
}

func ChannelKeySnapshotsEnabled(db *gorm.DB) bool {
	return db != nil && channelKeySnapshotDB.Load() == db
}

func LoadChannelKeySnapshot(ctx context.Context, db *gorm.DB, channelID int, hour int64) []byte {
	if !ChannelKeySnapshotsEnabled(db) {
		return nil
	}
	var row ChannelKeyDashboardSnapshot
	if err := db.WithContext(ctx).Where("channel_id = ? AND hour = ?", channelID, hour).Limit(1).Find(&row).Error; err != nil || len(row.Payload) == 0 || len(row.Payload) > 1<<20 {
		return nil
	}
	sum := sha256.Sum256(row.Payload)
	if hex.EncodeToString(sum[:]) != row.Checksum {
		return nil
	}
	return row.Payload
}

func StoreChannelKeySnapshot(ctx context.Context, db *gorm.DB, channelID int, hour int64, payload []byte) error {
	if !ChannelKeySnapshotsEnabled(db) || len(payload) == 0 || len(payload) > 1<<20 {
		return nil
	}
	sum := sha256.Sum256(payload)
	row := ChannelKeyDashboardSnapshot{ChannelID: channelID, Hour: hour, Checksum: hex.EncodeToString(sum[:]), Payload: payload}
	return db.WithContext(ctx).Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "channel_id"}, {Name: "hour"}},
		DoUpdates: clause.AssignmentColumns([]string{"checksum", "payload"}),
	}).Create(&row).Error
}

func PruneChannelKeySnapshots(ctx context.Context, db *gorm.DB, before int64) error {
	if !ChannelKeySnapshotsEnabled(db) {
		return nil
	}
	return db.WithContext(ctx).Where("hour < ?", before).Delete(&ChannelKeyDashboardSnapshot{}).Error
}

func ListDeepSeekDashboardChannels(ctx context.Context) ([]int, error) {
	var ids []int
	err := DB.WithContext(ctx).Model(&Channel{}).Where("type = ? AND status = ?", constant.ChannelTypeDeepSeek, common.ChannelStatusEnabled).
		Order("id").Limit(8).Pluck("id", &ids).Error
	return ids, err
}

// ChannelKeyDashboardSource is a read-only signature of one channel/hour. The
// count also detects a lower log ID committed after a higher ID was observed.
type ChannelKeyDashboardSource struct {
	Count         int64
	FirstID       int
	LastID        int
	PrefixCount   int64
	Revision      int64
	RowVersion    int64
	PrefixVersion int64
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
	return db.Model(&Log{}).Table("?", clause.Table{Name: db.NamingStrategy.TableName("logs"), Alias: "logs"}).Where("channel_id = ? AND created_at >= ? AND created_at < ?", channelID, hour, hour+3600).
		Where("type IN ?", []int{LogTypeConsume, LogTypeError, LogTypeTestConsume})
}

func ReadChannelKeyDashboardSource(ctx context.Context, db *gorm.DB, channelID int, hour int64, after int) (ChannelKeyDashboardSource, error) {
	var result ChannelKeyDashboardSource
	fields := "COUNT(*) AS count, COALESCE(MIN(id), 0) AS first_id, COALESCE(MAX(id), 0) AS last_id, COALESCE(SUM(CASE WHEN id <= ? THEN 1 ELSE 0 END), 0) AS prefix_count"
	args := []any{after}
	// On PostgreSQL xmin catches changes to errors and token fields outside
	// the finance triggers without fetching the (often toasted) JSON. Check
	// the old prefix separately so a simultaneous append cannot mask an edit.
	if common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		const version = "CAST(CAST(logs.xmin AS TEXT) AS BIGINT)"
		fields += ", COALESCE(SUM(" + version + "),0) AS row_version, COALESCE(SUM(CASE WHEN id <= ? THEN " + version + " ELSE 0 END),0) AS prefix_version"
		args = append(args, after)
	}
	err := channelKeyDashboardLogs(db.WithContext(ctx), channelID, hour).Select(fields, args...).Scan(&result).Error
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

// Revalidate the cached prefix and detect late imports before applying a
// routing target. Appends after the sampled time must not starve a busy hour.
func ChannelKeySpendCurrent(ctx context.Context, channelID int, hour, until int64, source ChannelKeyDashboardSource) (bool, error) {
	current, err := ReadChannelKeyDashboardSource(ctx, LOG_DB, channelID, hour, source.LastID)
	if err != nil || current.PrefixCount != source.Count || current.PrefixVersion != source.RowVersion {
		return false, err
	}
	if current.Count == source.Count {
		return true, nil
	}
	if until >= hour+3600 {
		return false, nil
	}
	var rows []int
	err = channelKeyDashboardLogs(LOG_DB.WithContext(ctx), channelID, hour).Where("id > ? AND created_at < ?", source.LastID, until).Limit(1).Pluck("id", &rows).Error
	return len(rows) == 0, err
}

// The ID lower bound is fixed for an incremental refresh. A synchronized
// record can have a higher ID but an earlier request time than its neighbors.
type ChannelKeyDashboardCursor struct {
	AfterID   int
	CreatedAt int64
	ID        int
}

func ListChannelKeyDashboardPage(ctx context.Context, db *gorm.DB, channelID int, hour int64, cursor ChannelKeyDashboardCursor, until int) ([]Log, error) {
	var rows []Log
	// Probes spend provider funds but must stay out of user traffic, flow,
	// and dashboard usage totals. Classify legacy probes without fetching content.
	query := channelKeyDashboardLogs(db.WithContext(ctx), channelID, hour).
		Select("id, channel_id, created_at, CASE WHEN ("+testLogCondition+") THEN ? ELSE logs.type END AS type, user_id, username, token_id, ?, quota, model_name, prompt_tokens, completion_tokens, is_stream, other", LogTypeTestConsume, LogTypeConsume, 0, "模型测试", "模型测试", LogTypeTestConsume, clause.Column{Name: "group"}).
		Where("id > ? AND id <= ?", cursor.AfterID, until)
	if cursor.ID > 0 {
		// Give the (created_at, id) index a seek bound, including on engines
		// that do not optimize a tuple comparison. Keep same-second ties.
		query = query.Where("created_at >= ? AND (created_at > ? OR id > ?)", cursor.CreatedAt, cursor.CreatedAt, cursor.ID)
	}
	err := query.Order("created_at, id").Limit(256).Find(&rows).Error
	return rows, err
}

// Balance pages use the primary database, independently of a separate log DB.
func ListChannelKeyDashboardBalances(ctx context.Context, db *gorm.DB, channelID int, start, end, after int64) ([]ChannelBalanceSample, error) {
	var rows []ChannelBalanceSample
	err := db.WithContext(ctx).Where("channel_id = ? AND checked_at >= ? AND checked_at < ? AND id > ?", channelID, start, end, after).
		Order("id").Limit(256).Find(&rows).Error
	return rows, err
}
