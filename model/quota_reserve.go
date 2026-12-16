package model

import (
	"context"
	"errors"
	"os"

	"github.com/QuantumNous/new-api/common"
	"gorm.io/gorm"
)

type cacheQuotaResult int

// RequestQuotaSQLAuthoritative requires every writer sharing this quota to have
// drained its legacy batch before a primary enables the compatibility switch.
// Disabling local batching alone does not establish that cross-process boundary.
func RequestQuotaSQLAuthoritative() bool {
	return common.IsSatellite() || RequestSettlementEnabled() || os.Getenv("REQUEST_QUOTA_SQL_AUTHORITY") == "true"
}

const (
	cacheQuotaInsufficient cacheQuotaResult = iota
	cacheQuotaOK
	cacheQuotaMiss
	cacheQuotaUnlimited
)

const userQuotaReserveScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or tonumber(redis.call('HGET', KEYS[1], 'CacheSchema') or '0') ~= tonumber(ARGV[3])
  or redis.call('HEXISTS', KEYS[1], 'Quota') == 0 then
  return -1
end
local quota = tonumber(redis.call('HGET', KEYS[1], 'Quota'))
if quota == nil or quota < tonumber(ARGV[1]) then
  return 0
end
redis.call('HINCRBY', KEYS[1], 'Quota', -tonumber(ARGV[1]))
return 1`

const userQuotaDeltaScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or tonumber(redis.call('HGET', KEYS[1], 'CacheSchema') or '0') ~= tonumber(ARGV[3])
  or redis.call('HEXISTS', KEYS[1], 'Quota') == 0 then
  return -1
end
redis.call('HINCRBY', KEYS[1], 'Quota', ARGV[1])
return 1`

const tokenQuotaReserveScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or redis.call('HEXISTS', KEYS[1], 'RemainQuota') == 0
  or redis.call('HEXISTS', KEYS[1], 'UsedQuota') == 0 then
  return -1
end
local remain = tonumber(redis.call('HGET', KEYS[1], 'RemainQuota'))
if remain == nil or (remain < tonumber(ARGV[1]) and ARGV[4] ~= '1') then
  return 0
end
redis.call('HINCRBY', KEYS[1], 'RemainQuota', -tonumber(ARGV[1]))
redis.call('HINCRBY', KEYS[1], 'UsedQuota', tonumber(ARGV[1]))
redis.call('HSET', KEYS[1], 'AccessedTime', ARGV[3])
if remain < tonumber(ARGV[1]) then
  return 2
end
return 1`

const tokenQuotaDeltaScript = `
if tonumber(redis.call('HGET', KEYS[1], 'Id') or '0') ~= tonumber(ARGV[2])
  or redis.call('HEXISTS', KEYS[1], 'RemainQuota') == 0
  or redis.call('HEXISTS', KEYS[1], 'UsedQuota') == 0 then
  return -1
end
redis.call('HINCRBY', KEYS[1], 'RemainQuota', tonumber(ARGV[1]))
redis.call('HINCRBY', KEYS[1], 'UsedQuota', -tonumber(ARGV[1]))
redis.call('HSET', KEYS[1], 'AccessedTime', ARGV[3])
return 1`

func quotaResultFromLua(result int, err error) (cacheQuotaResult, error) {
	if err != nil {
		return cacheQuotaMiss, err
	}
	switch result {
	case 1:
		return cacheQuotaOK, nil
	case 0:
		return cacheQuotaInsufficient, nil
	case 2:
		return cacheQuotaUnlimited, nil
	default:
		return cacheQuotaMiss, nil
	}
}

func cacheTryReserveUserQuota(userID int, amount int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), userQuotaReserveScript,
		[]string{getUserCacheKey(userID)}, amount, userID, userCacheSchemaVersion).Int()
	return quotaResultFromLua(result, err)
}

func cacheApplyUserQuotaDelta(userID int, delta int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), userQuotaDeltaScript,
		[]string{getUserCacheKey(userID)}, delta, userID, userCacheSchemaVersion).Int()
	return quotaResultFromLua(result, err)
}

func cacheTryReserveTokenQuota(id int, key string, amount int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), tokenQuotaReserveScript,
		[]string{getTokenCacheKey(key)}, amount, id, common.GetTimestamp()).Int()
	return quotaResultFromLua(result, err)
}

func cacheTryReserveUnlimitedTokenQuota(id int, key string, amount int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), tokenQuotaReserveScript,
		[]string{getTokenCacheKey(key)}, amount, id, common.GetTimestamp(), 1).Int()
	return quotaResultFromLua(result, err)
}

func cacheApplyTokenQuotaDelta(id int, key string, delta int64) (cacheQuotaResult, error) {
	result, err := common.RDB.Eval(context.Background(), tokenQuotaDeltaScript,
		[]string{getTokenCacheKey(key)}, delta, id, common.GetTimestamp()).Int()
	return quotaResultFromLua(result, err)
}

// persistUserQuotaDelta 把已在缓存侧预扣成功的增量落库；批量模式下入队，
// 直写模式下要求行存在（用户已删除时报错，交由调用方补偿缓存）。
func persistUserQuotaDelta(id int, delta int) error {
	if common.IsSatellite() {
		_, err := mutateSatelliteAccounting("user", id, int64(delta), 0, 0, false)
		return err
	}
	if common.BatchUpdateEnabled {
		addNewRecord(BatchUpdateTypeUserQuota, id, delta)
		return nil
	}
	result := DB.Model(&User{}).Where("id = ?", id).Update("quota", gorm.Expr("quota + ?", delta))
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func persistTokenQuotaDelta(id int, delta int) error {
	if common.IsSatellite() {
		_, err := mutateSatelliteAccounting("token", id, int64(delta), -int64(delta), 0, false)
		return err
	}
	if common.BatchUpdateEnabled {
		addNewRecord(BatchUpdateTypeTokenQuota, id, delta)
		return nil
	}
	result := DB.Model(&Token{}).Where("id = ?", id).Updates(
		map[string]any{
			"remain_quota":  gorm.Expr("remain_quota + ?", delta),
			"used_quota":    gorm.Expr("used_quota - ?", delta),
			"accessed_time": common.GetTimestamp(),
		},
	)
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return gorm.ErrRecordNotFound
	}
	return nil
}

func reserveUserQuotaDB(id int, quota int) (bool, error) {
	if common.IsSatellite() {
		return mutateSatelliteAccounting("user", id, -int64(quota), 0, 0, true)
	}
	result := DB.Model(&User{}).
		Where("id = ? AND quota >= ?", id, quota).
		Update("quota", gorm.Expr("quota - ?", quota))
	return result.RowsAffected == 1, result.Error
}

func reserveTokenQuotaDB(id int, quota int, requireUnlimited bool) (bool, error) {
	if common.IsSatellite() {
		return mutateSatelliteAccounting("token", id, -int64(quota), int64(quota), 0, true)
	}
	query := DB.Model(&Token{}).Where("id = ?", id)
	if requireUnlimited {
		query = query.Where("unlimited_quota = ?", true)
	} else if RequestQuotaSQLAuthoritative() || !common.BatchUpdateEnabled {
		query = query.Where("(unlimited_quota = ? OR remain_quota >= ?)", true, quota)
	} else {
		query = query.Where("remain_quota >= ?", quota)
	}
	result := query.Updates(map[string]any{
		"remain_quota":  gorm.Expr("remain_quota - ?", quota),
		"used_quota":    gorm.Expr("used_quota + ?", quota),
		"accessed_time": common.GetTimestamp(),
	})
	return result.RowsAffected == 1, result.Error
}

// TryReserveUserQuota atomically checks and deducts a user's wallet quota.
// Durable request settlement uses SQL admission for every request type.
// Legacy batch mode retains Redis admission to account for unflushed debits;
// missing or unavailable cache data falls back to a conditional SQL update.
func TryReserveUserQuota(id int, quota int) (bool, error) {
	if quota < 0 {
		return false, errors.New("quota cannot be negative")
	}
	if quota == 0 {
		return true, nil
	}
	if common.IsSatellite() || !common.RedisEnabled {
		return reserveUserQuotaDB(id, quota)
	}
	if RequestQuotaSQLAuthoritative() {
		// Legacy request types share the SQL wallet with durable reservations.
		// Redis may lag a committed debit and cannot authorize another one.
		reserved, err := reserveUserQuotaDB(id, quota)
		if err == nil && reserved {
			syncRequestQuotaCache(id, 0, "", -int64(quota), 0)
		}
		return reserved, err
	}

	result, err := cacheTryReserveUserQuota(id, int64(quota))
	if err == nil && result == cacheQuotaMiss {
		if _, hydrateErr := GetUserCache(id); hydrateErr == nil {
			result, err = cacheTryReserveUserQuota(id, int64(quota))
		}
	}
	if err != nil || result == cacheQuotaMiss {
		if err != nil {
			common.SysLog(common.LogText("user quota cache reserve unavailable, falling back to database: %s", err.Error()))
		}
		return reserveUserQuotaDB(id, quota)
	}
	if result == cacheQuotaInsufficient {
		return false, nil
	}
	reserved := true
	if common.BatchUpdateEnabled {
		err = persistUserQuotaDelta(id, -quota)
	} else {
		// Keep Redis admission while legacy writers drain, but never let a
		// stale high cache overdraw a wallet already reserved in SQL.
		reserved, err = reserveUserQuotaDB(id, quota)
	}
	if err != nil || !reserved {
		compensated, compensateErr := cacheApplyUserQuotaDelta(id, int64(quota))
		if compensateErr != nil || compensated != cacheQuotaOK {
			common.SysError(common.LogText("failed to compensate reserved user quota: result=%d error=%v", compensated, compensateErr))
		}
		return false, err
	}
	return true, nil
}

// TryReserveTokenQuota atomically checks and deducts a token quota. Unlimited
// tokens skip the balance check but still update remain/used accounting.
func TryReserveTokenQuota(id int, key string, quota int, unlimited bool) (bool, error) {
	if quota < 0 {
		return false, errors.New("quota cannot be negative")
	}
	if quota == 0 {
		return true, nil
	}
	if RequestQuotaSQLAuthoritative() && !common.IsSatellite() {
		// The caller may hold stale unlimited metadata. Read the actual SQL
		// setting in the same conditional update that reserves the quota.
		reserved, err := reserveTokenQuotaDB(id, quota, false)
		if err == nil && reserved {
			syncRequestQuotaCache(0, id, key, 0, -int64(quota))
		}
		return reserved, err
	}
	if unlimited && (common.BatchUpdateEnabled || common.IsSatellite()) {
		return true, DecreaseTokenQuota(id, key, quota)
	}
	if common.IsSatellite() || !common.RedisEnabled {
		return reserveTokenQuotaDB(id, quota, false)
	}
	reserveCache := cacheTryReserveTokenQuota
	if unlimited {
		// Unlimited admission still participates in shared Redis accounting
		// while older writers drain. A reservation exceeding the cache balance
		// requires SQL unlimited=true; otherwise it could spend a legacy hold.
		reserveCache = cacheTryReserveUnlimitedTokenQuota
	}
	result, err := reserveCache(id, key, int64(quota))
	if err == nil && result == cacheQuotaMiss {
		if _, hydrateErr := GetTokenByKey(key, true); hydrateErr == nil {
			result, err = reserveCache(id, key, int64(quota))
		}
	}
	if err != nil || result == cacheQuotaMiss {
		if err != nil {
			common.SysLog(common.LogText("token quota cache reserve unavailable, falling back to database: %s", err.Error()))
		}
		return reserveTokenQuotaDB(id, quota, false)
	}
	if result == cacheQuotaInsufficient {
		return false, nil
	}
	reserved := true
	if common.BatchUpdateEnabled {
		err = persistTokenQuotaDelta(id, -quota)
	} else {
		reserved, err = reserveTokenQuotaDB(id, quota, result == cacheQuotaUnlimited)
	}
	if err != nil || !reserved {
		compensated, compensateErr := cacheApplyTokenQuotaDelta(id, key, int64(quota))
		if compensateErr != nil || compensated != cacheQuotaOK {
			common.SysError(common.LogText("failed to compensate reserved token quota: result=%d error=%v", compensated, compensateErr))
		}
		return false, err
	}
	return true, nil
}
