package service

import (
	"context"
	"crypto/hmac"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/go-redis/redis/v8"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

func TestMinuteBillingTracksSettlementsAcrossNodes(t *testing.T) {
	const midnight = int64(1798214400)
	var w minuteBillingWindow
	sample := func(now, today, previous, revision, used, own int64) int64 {
		local := model.MinuteBillingTotal{Today: today, Previous: previous}
		remote := model.DailyQuotaAnchor{Revision: revision, Used: used, OwnUsed: own, Reserved: 10000}
		return w.sample(now, &local, now, remote, 100)
	}
	start := midnight - 4
	assert.Zero(t, sample(start, 400, 300, 1, 900, 400))
	assert.Zero(t, sample(start+1, 465, 300, 2, 965, 465), "a signed echo cannot count a local settlement twice")
	assert.Zero(t, sample(start+2, 465, 300, 1, 1500, 465), "stale revision")
	assert.Equal(t, start+61, sample(start+3, 465, 300, 3, 1000, 465))
	assert.Equal(t, start+61, sample(midnight, 5, 470, 1, 5, 5), "cross-midnight settlement")
	assert.Equal(t, start+63, sample(midnight+1, 5, 470, 2, 60, 5), "retry deadline expires when sufficient capacity is free")
	assert.Equal(t, start+61, sample(midnight+2, 5, 470, 3, 25, 5), "a partial refund leaves 130 spent")
	assert.Zero(t, sample(midnight+3, 5, 435, 4, 25, 5), "a previous-day correction brings spend below 100")
	assert.Zero(t, sample(midnight+76, 1000, 470, 100, 8000, 1000), "do not attribute outage backfill to the current window")
	after := model.MinuteBillingTotal{Today: 1100, Previous: 470}
	assert.Equal(t, midnight+137, w.sample(midnight+77, &after, midnight+69, model.DailyQuotaAnchor{}, 100), "local admission while the external sample is stale")
	assert.Zero(t, w.sample(midnight+137, nil, 0, model.DailyQuotaAnchor{}, 100))
}

func TestMinutePacingUsesUncommittedDailyBudget(t *testing.T) {
	const day = int64(1798300800)
	const noon = day + 12*3600
	plan := model.MinuteBillingPace{Daily: 144000}
	var w minuteBillingWindow
	// The anchor includes this node's own share. Count only the other
	// nodes' reservations in addition to this node's current reservation.
	local := model.MinuteBillingTotal{Today: 30000, Reserved: 5000, PeerUsed: 15000, PeerReserved: 4000, PeerRevision: 1}
	w.sample(noon-1, &local, 0, model.DailyQuotaAnchor{}, 0)
	restart, _ := w.pace(noon-1, plan)
	assert.EqualValues(t, 125, restart.Target, "use confirmed peer balances before the first live snapshot")
	assert.Zero(t, restart.Used)
	remote := model.DailyQuotaAnchor{Used: 48000, OwnUsed: 30000, Reserved: 12000, OwnReserved: 5000, Revision: 2}
	w.sample(noon, &local, noon, remote, 0)
	usage, rate := w.pace(noon, plan)
	assert.EqualValues(t, 117, usage.Target)
	assert.Zero(t, usage.Used)
	assert.InDelta(t, 84000.0/43200, rate, 1e-10)
	local.Today += 117
	w.sample(noon+1, &local, noon, remote, 0)
	usage, rate = w.pace(noon+1, plan)
	assert.EqualValues(t, 117, usage.Used)
	assert.InDelta(t, (84000.0-117)/43199, rate, 1e-10, "previous settlements change the remaining rate without a 60s lockout")
	local.Today -= 20
	w.sample(noon+2, &local, noon, remote, 0)
	_, refunded := w.pace(noon+2, plan)
	assert.Greater(t, refunded, rate, "refunds increase the current allowance")
	w.sample(noon+61, &local, noon, remote, 0)
	usage, _ = w.pace(noon+61, plan)
	assert.Zero(t, usage.Used)

	const evening = day + 22*3600
	w = minuteBillingWindow{local: model.MinuteBillingTotal{Today: 104000}}
	usage, _ = w.pace(evening+3600, plan)
	assert.EqualValues(t, 667, usage.Target, "400 remaining with one hour left can exceed a previous 5 per minute cap")
	plan.Day = day
	for h := range plan.Hours {
		plan.Hours[h] = 1
	}
	plan.Hours[23] = 3
	usage, _ = w.pace(evening, plan)
	assert.True(t, usage.Weighted)
	assert.EqualValues(t, 167, usage.Target, "reserve three quarters for the last hour")
	usage, _ = w.pace(evening+3570, plan)
	assert.EqualValues(t, 443, usage.Target, "both hours contribute to the next minute")
	w.spend = []minuteSpend{{at: day + 86350, amount: 4000}}
	usage, rate = w.pace(day+86399, plan)
	assert.EqualValues(t, 40000, rate, "the final second can use the unspent balance")
	assert.EqualValues(t, 40000, usage.Target)
	w.local.Reserved = 40000
	usage, rate = w.pace(day+86399, plan)
	assert.Zero(t, usage.Target)
	assert.Zero(t, rate)
	w = minuteBillingWindow{remoteAt: day + 86399, external: 144000}
	usage, _ = w.pace(day+86400, plan)
	assert.False(t, usage.Weighted)
	assert.EqualValues(t, 100, usage.Target, "yesterday's remote spend cannot exhaust today's budget")
}

func TestMinutePacingConcurrentAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b spendBucket
		b.configure(time.Now(), 40, 1)
		var attempts [5]*SpendReservation
		var retries [5]int64
		var wg sync.WaitGroup
		for i := range attempts {
			wg.Go(func() { attempts[i], retries[i] = b.reserve(time.Now(), "flash", false) })
		}
		wg.Wait()
		var pending []*SpendReservation
		for i, r := range attempts {
			if r == nil {
				require.EqualValues(t, 1, retries[i])
				continue
			}
			require.Zero(t, retries[i])
			pending = append(pending, r)
		}
		require.Len(t, pending, 4, "four forecasts exhaust the first second before any returns")
		pending[0].Finish()
		pending[0].Finish()
		retry, wait := b.reserve(time.Now(), "flash", false)
		require.NotNil(t, retry)
		require.Zero(t, wait)
		_, wait = b.reserve(time.Now(), "flash", false)
		require.EqualValues(t, 1, wait, "a failed request restores only its own provisional credit")
		for _, r := range append(pending[1:], retry) {
			info := &relaycommon.RelayInfo{PacedSpend: &r.Charged, OriginModelName: "flash"}
			recordRequestBilledQuota(info, 6)
			recordRequestBilledQuota(info, 10)
			recordRequestBilledQuota(info, 10)
			r.Finish()
		}
		// The virtual clock does not advance while goroutines are running.
		time.Sleep(250 * time.Millisecond)
		first, wait := b.reserve(time.Now(), "flash", false)
		require.NotNil(t, first, "partial cumulative charges must not multiply the cost")
		assert.Zero(t, wait)
		_, wait = b.reserve(time.Now(), "flash", false)
		assert.EqualValues(t, 1, wait)
		time.Sleep(10 * time.Second)
		b.configure(time.Now(), 40, 1)
		for range 8 {
			r, _ := b.reserve(time.Now(), "flash", false)
			require.NotNil(t, r)
		}
		_, wait = b.reserve(time.Now(), "flash", false)
		assert.EqualValues(t, 1, wait, "an idle account can only bank two seconds")
	})
}

func TestMinutePacingModelCostsAndLateCharges(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var b spendBucket
		b.configure(time.Now(), 40, 1)
		high, _ := b.reserve(time.Now(), "long", false)
		low, _ := b.reserve(time.Now(), "short", false)
		require.NotNil(t, high)
		require.NotNil(t, low)
		high.Charged.Store(18)
		low.Charged.Store(2)
		high.Finish()
		low.Finish()
		large, _ := b.reserve(time.Now(), "long", false)
		require.NotNil(t, large)
		small, _ := b.reserve(time.Now(), "short", false)
		require.NotNil(t, small, "each model has its own expected cost")
		_, wait := b.reserve(time.Now(), "short", false)
		require.Positive(t, wait, "18 and 2 consume the remaining 20 units exactly")
		large.Charged.Store(118)
		large.Finish()
		small.Charged.Store(2)
		small.Finish()
		time.Sleep(time.Second)
		for range 10 {
			r, _ := b.reserve(time.Now(), "short", false)
			require.NotNil(t, r, "a late large settlement cannot silence the whole account")
		}
		_, wait = b.reserve(time.Now(), "short", false)
		require.Positive(t, wait, "part of the refill must correct the earlier underestimate")
		time.Sleep(100 * time.Millisecond)
		large, _ = b.reserve(time.Now(), "long", false)
		require.NotNil(t, large, "a cheap stream cannot keep a more expensive request waiting for a full quote")
		_, wait = b.reserve(time.Now(), "short", false)
		assert.Positive(t, wait, "the next arrival must respect the cost of the long request")
		var tiny spendBucket
		tiny.configure(time.Now(), 0.1, 1)
		time.Sleep(time.Second)
		ticket, _ := tiny.reserve(time.Now(), "tiny", false)
		require.NotNil(t, ticket, "a single request can exceed the burst size")
		ticket.Charged.Store(1)
		ticket.Finish()
		time.Sleep(8 * time.Second)
		_, wait = tiny.reserve(time.Now(), "tiny", false)
		require.Positive(t, wait, "the expensive request consumes future budget")
		time.Sleep(3 * time.Second)
		ticket, _ = tiny.reserve(time.Now(), "tiny", false)
		require.NotNil(t, ticket)
	})
}

func TestMinutePacingSharesAcrossReceivers(t *testing.T) {
	oldRedis, enabled, prior := common.RDB, common.RedisEnabled, minuteBillingHolds.Load()
	client := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	common.RDB, common.RedisEnabled = client, true
	t.Cleanup(func() {
		common.RDB, common.RedisEnabled = oldRedis, enabled
		minuteBillingHolds.Store(prior)
		require.NoError(t, client.Close())
	})
	const id = 17
	ctx := t.Context()
	local := map[int]minuteBillingHold{id: {bucket: &spendBucket{pressure: 1}}}
	minuteBillingHolds.Store(&local)
	s := minuteBillingSampler{peers: []string{"us1", "us2"}}
	for node, load := range map[string]uint32{"us1": 3000, "us2": 0} {
		assert.Nil(t, ExchangePacingDemand(ctx, node, map[int]uint32{id: load}))
	}
	s.allocate(ctx)
	primary := s.allocation.Load()
	require.NotNil(t, primary)
	us1 := ExchangePacingDemand(ctx, "us1", map[int]uint32{id: 3000})
	us2 := ExchangePacingDemand(ctx, "us2", map[int]uint32{id: 0})
	require.NotNil(t, us1)
	require.NotNil(t, us2)
	now := time.Now().Unix()
	homeShare, a, b := primary.share(now, id, 3), us1.share(now, id, 3), us2.share(now, id, 3)
	assert.InDelta(t, 1, homeShare+a+b, 1e-9)
	assert.Greater(t, a, homeShare)
	assert.Greater(t, homeShare, b)
	assert.Positive(t, b, "idle nodes can resume")
	assert.Equal(t, 1.0/3, us1.share(now+9, id, 3), "stale shares return to an equal split")
	assert.Equal(t, 0.5, us1.share(now, id, 2), "an old roster cannot allocate the next budget")
	assert.Nil(t, ExchangePacingDemand(ctx, "us1", map[int]uint32{id: 4001}))
	require.NoError(t, client.Del(ctx, pacingDemandKey+"us1").Err())
	s.allocate(ctx)
	missing := ExchangePacingDemand(ctx, "us1", map[int]uint32{id: 0})
	idle := ExchangePacingDemand(ctx, "us2", map[int]uint32{id: 0})
	assert.InDelta(t, 1, s.allocation.Load().share(now, id, 3)+missing.share(now, id, 3)+idle.share(now, id, 3), 1e-9)
}

func TestAccountBusyAdmissionResponse(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	err := dailyQuotaAdmissionError(c, model.ErrAccountAdmissionBusy)
	require.NotNil(t, err)
	assert.Equal(t, http.StatusTooManyRequests, err.StatusCode)
	assert.Equal(t, "user_billing_queue_busy", string(err.GetErrorCode()))
	assert.Equal(t, "1", w.Header().Get("Retry-After"))
	assert.Equal(t, http.StatusForbidden, dailyQuotaAdmissionError(c, model.ErrDailyQuotaExceeded).StatusCode)
	assert.Equal(t, http.StatusServiceUnavailable, dailyQuotaAdmissionError(c, model.ErrDailyQuotaUnavailable).StatusCode)
}

func TestUserDailyQuotaDatabaseMatrix(t *testing.T) {
	for _, kind := range []common.DatabaseType{common.DatabaseTypeSQLite, common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL} {
		t.Run(string(kind), func(t *testing.T) {
			var driver gorm.Dialector = sqlite.Open(":memory:")
			if kind != common.DatabaseTypeSQLite {
				dsn := os.Getenv("TEST_" + strings.ToUpper(string(kind)) + "_DSN")
				if dsn == "" {
					t.Skip("isolated database is not configured")
				}
				if kind == common.DatabaseTypeMySQL {
					driver = mysql.Open(dsn)
				} else {
					driver = postgres.Open(dsn)
				}
			}
			db, err := gorm.Open(driver, &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: "daily_limit_"}})
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(4)
			if kind == common.DatabaseTypeSQLite {
				sqlDB.SetMaxOpenConns(1)
			}
			oldDB, oldLogDB, oldNode := model.DB, model.LOG_DB, common.NodeName
			oldMain, oldLog := common.MainDatabaseType(), common.LogDatabaseType()
			oldRedis, oldBatch, oldEnabled := common.RedisEnabled, common.BatchUpdateEnabled, dailyQuotaAccounting.Load()
			model.DB, model.LOG_DB, common.NodeName = db, db, "primary"
			common.RedisEnabled, common.BatchUpdateEnabled = false, false
			common.SetDatabaseTypes(kind, kind)
			t.Setenv("SATELLITE_ROLE", "primary")
			t.Setenv("SATELLITE_SYNC_NODES", `{"daily-us2":"test"}`)
			t.Cleanup(func() {
				model.DB, model.LOG_DB, common.NodeName = oldDB, oldLogDB, oldNode
				common.SetDatabaseTypes(oldMain, oldLog)
				common.RedisEnabled, common.BatchUpdateEnabled = oldRedis, oldBatch
				dailyQuotaAccounting.Store(oldEnabled)
				require.NoError(t, sqlDB.Close())
			})
			tables := []any{&model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.UserDailyQuota{}, &model.DailyQuotaHistoryState{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}, &model.Channel{}, &model.Option{}, &model.SatelliteLogReceipt{}, &model.Log{}, &model.SubscriptionPreConsumeRecord{}, &model.UserSubscription{}, &model.SubscriptionPlan{}, &model.Token{}, &model.User{}, &model.SystemTask{}}
			require.NoError(t, db.Migrator().DropTable(tables...))
			// A representative old users/log schema, including existing balances,
			// upgrades additively and remains stable on a second startup.
			require.NoError(t, db.AutoMigrate(&model.User{}, &model.Log{}))
			require.NoError(t, db.Migrator().DropColumn(&model.User{}, "DailyQuotaLimit"))
			require.NoError(t, db.Migrator().DropColumn(&model.User{}, "DailyQuotaRevision"))
			require.NoError(t, db.Migrator().DropColumn(&model.Log{}, "DailyQuotaRecorded"))
			for _, field := range []string{"DailyQuotaOperationID", "DailyQuotaStartedAt", "DailyQuotaAction"} {
				require.NoError(t, db.Migrator().DropColumn(&model.Log{}, field))
			}
			require.NoError(t, db.AutoMigrate(&model.UserDailyQuota{}, &model.DailyQuotaRequest{}, &model.DailyQuotaOutbox{}, &model.DailyQuotaHistoryState{}))
			for _, field := range []string{"Revision", "ExternalUsed", "ExternalReserved", "SnapshotRevision", "SyncedAt", "SnapshotReady"} {
				require.NoError(t, db.Migrator().DropColumn(&model.UserDailyQuota{}, field))
			}
			for _, field := range []string{"NodeRevision", "NodeUsed", "NodeReserved", "ChannelID"} {
				require.NoError(t, db.Migrator().DropColumn(&model.DailyQuotaRequest{}, field))
			}
			require.NoError(t, db.Migrator().DropColumn(&model.DailyQuotaOutbox{}, "LocalRevision"))
			require.NoError(t, db.Migrator().DropColumn(&model.DailyQuotaOutbox{}, "ChannelID"))
			require.NoError(t, db.Migrator().DropColumn(&model.DailyQuotaHistoryState{}, "ProjectionReady"))
			// An acknowledged receipt and an unsent settlement from the old
			// schema must both survive without acquiring a guessed channel.
			legacyAt := time.Now().Unix()
			legacy := map[string]any{"request_id": "pre-channel", "user_id": 1, "revision": 2, "action": "settle", "amount": 7}
			require.NoError(t, db.Model(&model.DailyQuotaOutbox{}).Create(map[string]any{
				"request_id": legacy["request_id"], "user_id": 1, "revision": 2, "action": "settle", "amount": 7, "started_at": legacyAt, "pending": true,
			}).Error)
			legacy["day"], legacy["node_id"] = model.DailyQuotaDay(legacyAt), "primary"
			require.NoError(t, db.Model(&model.DailyQuotaRequest{}).Create(legacy).Error)
			require.NoError(t, db.Model(&model.User{}).Create(map[string]any{"username": "daily-owner", "password": "hash", "aff_code": "daily-owner", "quota": 1000, "used_quota": 7, "auth_version": 1}).Error)
			for range 2 {
				require.NoError(t, db.AutoMigrate(tables...))
			}
			var original model.User
			require.NoError(t, db.First(&original, 1).Error)
			assert.Equal(t, 1000, original.Quota)
			assert.Equal(t, 7, original.UsedQuota)
			assert.Zero(t, original.DailyQuotaLimit)
			var receipt model.DailyQuotaRequest
			require.NoError(t, db.Where("node_id = ? AND request_id = ?", "primary", "pre-channel").First(&receipt).Error)
			assert.Zero(t, receipt.ChannelID)
			assert.EqualValues(t, 7, receipt.Amount)
			assert.EqualValues(t, 2, receipt.Revision)
			pendingBefore, err := model.PendingDailyQuotaOperations(t.Context(), 1)
			require.NoError(t, err)
			require.Equal(t, []model.DailyQuotaOperation{{UserID: 1, RequestID: "pre-channel", Action: "settle", Amount: 7, StartedAt: legacyAt, Revision: 2}}, pendingBefore)
			require.NoError(t, db.Delete(&receipt).Error)
			require.NoError(t, db.Where("request_id = ?", "pre-channel").Delete(&model.DailyQuotaOutbox{}).Error)
			query := "select version()"
			if kind == common.DatabaseTypeSQLite {
				query = "select sqlite_version()"
			}
			var version string
			require.NoError(t, db.Raw(query).Scan(&version).Error)
			t.Logf("database: %s", version)
			now := time.Now().Unix()
			day := model.DailyQuotaDay(now)
			ctx := t.Context()
			op := func(id, action string, revision, amount int64) model.DailyQuotaOperation {
				return model.DailyQuotaOperation{RequestID: id, UserID: 1, StartedAt: now, Revision: revision, Action: action, Amount: amount}
			}
			budget := func() model.UserDailyQuota {
				var value model.UserDailyQuota
				require.NoError(t, db.Where("user_id = ? AND day = ?", 1, day).First(&value).Error)
				return value
			}
			require.NoError(t, db.Model(&model.User{}).Where("id = ?", 1).Update("daily_quota_limit", 100).Error)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("initializing", "reserve", 1, 150)), "initial history preparation does not block live requests")
			assert.EqualValues(t, 150, budget().Reserved)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("initializing", "settle", 2, 120)))
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("initializing", "settle", 2, 120)), "initialization settlement remains idempotent")
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("initializing", "reserve", 1, 150)), "a delayed admission cannot restore a settled reservation")
			assert.EqualValues(t, 120, budget().Used)
			assert.Zero(t, budget().Reserved)
			require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, model.DailyQuotaNodeID(), day))
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "reserve", 1, 70)), "a satellite's unfinished history does not block live requests")
			require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, "daily-us2", day))
			assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("ready-blocked", "reserve", 1, 1)), model.ErrDailyQuotaExceeded, "ready budgets include charges accepted during initialization")
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "reserve", 1, 70)), "replaying an accepted admission after readiness does not re-evaluate its limit")
			assert.EqualValues(t, 70, budget().Reserved)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("initializing", "settle", 3, 0)))
			t.Run("readiness failures are not initialization", func(t *testing.T) {
				t.Setenv("SATELLITE_SYNC_NODES", "invalid configuration")
				assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("invalid-readiness", "reserve", 1, 1)), model.ErrDailyQuotaUnavailable)
			})
			assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("second", "reserve", 1, 40)), model.ErrDailyQuotaExceeded)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "settle", 2, 60)))
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("second", "reserve", 1, 40)))
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "reserve", 1, 70)), "late reserve cannot overwrite settlement")
			assert.EqualValues(t, 60, budget().Used)
			assert.EqualValues(t, 40, budget().Reserved)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("second", "release", 2, 0)))
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("second", "release", 2, 0)))
			assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "settle", 2, 61)), model.ErrDailyQuotaUnavailable)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "settle", 3, 120)), "actual in-flight fees are never truncated")
			assert.EqualValues(t, 120, budget().Used)
			assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("blocked", "reserve", 1, 1)), model.ErrDailyQuotaExceeded)
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("first", "settle", 4, 0)))
			previousDay := op("cross-midnight", "reserve", 1, 30)
			previousDay.StartedAt = day - 1
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", previousDay))
			previousDay.Action, previousDay.Revision, previousDay.Amount = "settle", 2, 25
			require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", previousDay))
			assert.Zero(t, budget().Used, "cross-midnight settlement remains on its request day")
			require.NoError(t, db.Model(&model.User{}).Where("id = ?", 1).Update("daily_quota_limit", 60).Error)
			start := make(chan struct{})
			results := make(chan error, 2)
			var workers sync.WaitGroup
			for _, node := range []string{"primary", "daily-us2"} {
				workers.Go(func() {
					<-start
					results <- model.ApplyDailyQuotaOperation(context.Background(), node, op("concurrent", "reserve", 1, 40))
				})
			}
			close(start)
			workers.Wait()
			close(results)
			var accepted, denied int
			for err := range results {
				if err == nil {
					accepted++
				} else {
					require.ErrorIs(t, err, model.ErrDailyQuotaExceeded)
					denied++
				}
			}
			assert.Equal(t, 1, accepted)
			assert.Equal(t, 1, denied)
			assert.EqualValues(t, 40, budget().Reserved)
			for _, node := range []string{"primary", "daily-us2"} {
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, node, op("concurrent", "release", 2, 0)))
			}
			for _, bad := range []model.DailyQuotaOperation{op("bad", "settle", 1, -1), op("bad", "reserve", 1, common.MaxWalletQuota+1), op("bad", "unknown", 1, 1)} {
				assert.Error(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", bad))
			}
			assert.Zero(t, budget().Used)
			assert.Zero(t, budget().Reserved)
			require.NoError(t, db.First(&original, 1).Error)
			assert.Equal(t, 1000, original.Quota, "daily budget never charges the wallet itself")

			t.Run("durable revisions and failed projection", func(t *testing.T) {
				userReads := 0
				require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:daily_staged_user_reads", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "User" {
						userReads++
					}
				}))
				t.Cleanup(func() { require.NoError(t, db.Callback().Query().Remove("test:daily_staged_user_reads")) })
				first, err := model.StageDailyQuotaOperation(ctx, "durable", 1, now, "observe", 30)
				require.NoError(t, err)
				_, err = model.StageDailyQuotaOperation(ctx, "over-limit", 1, now, "reserve", 31)
				require.ErrorIs(t, err, model.ErrDailyQuotaExceeded, "the locked budget already includes the 30-unit observation")
				final, err := model.StageDailyQuotaOperation(ctx, "durable", 1, now, "settle", 20)
				require.NoError(t, err)
				assert.LessOrEqual(t, userReads, 3, "avoid repeated user reads per transaction, including a rejected admission")
				assert.Zero(t, budget().Reserved)
				missing := op("missing", "settle", 1, 20)
				missing.UserID = 99999
				_, err = model.StageDailyQuotaOperation(ctx, missing.RequestID, missing.UserID, now, missing.Action, missing.Amount)
				assert.ErrorIs(t, err, gorm.ErrRecordNotFound)
				assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", missing), model.ErrDailyQuotaUserDeleted)
				require.NoError(t, model.AcknowledgeDailyQuotaOperation(ctx, first.RequestID, first.Revision))
				pending, err := model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				require.Len(t, pending, 1)
				assert.Equal(t, final, pending[0])
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register("daily-fail", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "UserDailyQuota" {
						tx.AddError(errors.New("injected budget write failure"))
					}
				}))
				_, err = model.StageDailyQuotaOperation(ctx, "durable", 1, now, "settle", 21)
				require.NoError(t, db.Callback().Update().Remove("daily-fail"))
				require.Error(t, err)
				assert.EqualValues(t, 20, budget().Used)
				var unchanged model.DailyQuotaOutbox
				require.NoError(t, db.Where("request_id = ?", final.RequestID).First(&unchanged).Error)
				assert.EqualValues(t, 20, unchanged.Amount, "failed local accounting cannot publish a newer outbox revision")
				require.NoError(t, deliverDailyQuotaOperations(ctx, pending))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", first))
				assert.EqualValues(t, 20, budget().Used)
				pending, err = model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				assert.Empty(t, pending)
			})
			t.Run("historical receipts and task refunds", func(t *testing.T) {
				logs := []model.Log{{Id: 101, UserId: 1, CreatedAt: now, Type: model.LogTypeConsume, Quota: 10}, {Id: 102, UserId: 1, CreatedAt: now, Type: model.LogTypeConsume, Quota: 50}, {Id: 103, UserId: 1, CreatedAt: now, Type: model.LogTypeRefund, Quota: 15}, {Id: 104, UserId: 1, CreatedAt: now, Type: model.LogTypeConsume, Quota: 500, DailyQuotaRecorded: true}}
				require.NoError(t, db.Create(&logs).Error)
				require.NoError(t, db.Model(&model.Log{}).Where("id = ?", 101).Updates(map[string]any{"daily_quota_recorded": nil, "daily_quota_started_at": nil}).Error)
				require.NoError(t, db.Create(&model.Log{Id: 105, UserId: 1, CreatedAt: day - 1, Type: model.LogTypeConsume, Quota: 900}).Error)
				require.NoError(t, db.Create(&model.SatelliteLogReceipt{SourceNode: "daily-us2", Kind: "log", SourceID: "900", TargetID: 102, PayloadHash: "historical"}).Error)
				done, err := model.PrepareDailyQuotaHistory(ctx)
				require.NoError(t, err)
				assert.True(t, done)
				assert.EqualValues(t, 65, budget().Used)
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", op("history:900", "history", 1, 50)), "US2's original is deduplicated against the imported primary row")
				_, err = model.PrepareDailyQuotaHistory(ctx)
				require.NoError(t, err)
				assert.EqualValues(t, 65, budget().Used)
				require.NoError(t, db.Create(&model.Log{Id: 99, UserId: 1, CreatedAt: now, Type: model.LogTypeRefund, Quota: 5}).Error)
				_, err = model.PrepareDailyQuotaHistory(ctx)
				require.NoError(t, err)
				assert.EqualValues(t, 60, budget().Used, "a late commit below a previously observed ID is still retained")
			})
			t.Run("failed funding keeps reservation without inventing a charge", func(t *testing.T) {
				dailyQuotaAccounting.Store(true)
				defer dailyQuotaAccounting.Store(false)
				require.NoError(t, db.Model(&model.User{}).Where("id = ?", 1).Update("daily_quota_limit", 0).Error)
				info := &relaycommon.RelayInfo{UserId: 1, RequestId: "failed-funding", StartTime: time.Unix(now, 0), OriginModelName: "display-model", BillingModelName: "price-alias", IsPlayground: true}
				require.NoError(t, reserveDailyQuota(info, 20, true))
				info.Billing = &BillingSession{relayInfo: info, funding: &WalletFunding{userId: 1}}
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register("daily-funding-fail", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "User" {
						tx.AddError(errors.New("injected funding failure"))
					}
				}))
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				err := SettleBilling(c, info, 15)
				require.NoError(t, db.Callback().Update().Remove("daily-funding-fail"))
				require.Error(t, err)
				assert.False(t, info.BillingFundingCommitted)
				assert.Zero(t, info.MetricsBilledQuota)
				assert.EqualValues(t, 60, budget().Used)
				assert.EqualValues(t, 20, budget().Reserved)
				releaseDailyQuota(info)
				assert.Zero(t, budget().Reserved)
				info.RequestId = "funded-token-failure"
				info.Billing = nil
				info.IsPlayground = false
				info.DailyQuotaTracked = false
				info.DailyReservedQuota = 0
				require.NoError(t, reserveDailyQuota(info, 20, true))
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register("daily-token-fail", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "Token" {
						tx.AddError(errors.New("injected token failure"))
					}
				}))
				err = SettleBilling(c, info, 15)
				require.NoError(t, db.Callback().Update().Remove("daily-token-fail"))
				require.Error(t, err)
				assert.True(t, info.BillingFundingCommitted)
				assert.Equal(t, info.RequestId, c.GetString("daily_quota_operation_id"))
				assert.Equal(t, 15, info.MetricsBilledQuota, "committed wallet money is counted even if the token write fails")
				assert.EqualValues(t, 75, budget().Used)
				assert.Zero(t, budget().Reserved)
			})
			t.Run("deleted user cannot poison other users delivery", func(t *testing.T) {
				ghost := model.User{Username: "daily-deleted", AffCode: "daily-deleted"}
				require.NoError(t, db.Create(&ghost).Error)
				_, err := model.StageDailyQuotaOperation(ctx, "a-deleted-terminal", ghost.Id, now, "settle", 10)
				require.NoError(t, err)
				_, err = model.StageDailyQuotaOperation(ctx, "a-deleted-reserve", ghost.Id, now, "reserve", 5)
				require.NoError(t, err)
				require.NoError(t, db.Unscoped().Delete(&ghost).Error)
				_, err = model.StageDailyQuotaOperation(ctx, "b-existing-terminal", 1, now, "settle", 0)
				require.NoError(t, err)
				_, err = flushDailyQuotaOperations(ctx)
				require.NoError(t, err)
				pending, err := model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				assert.Empty(t, pending)
				deletedReserve := op("deleted-admission", "reserve", 1, 1)
				deletedReserve.UserID = ghost.Id
				assert.Error(t, model.ApplyDailyQuotaOperation(ctx, "primary", deletedReserve), "deleted-user acknowledgement cannot admit a new request")
				_, err = model.StageDailyQuotaOperation(ctx, "deleted-local-admission", ghost.Id, now, "reserve", 1)
				assert.Error(t, err, "new local admission still rejects a deleted user")
			})
			t.Run("financial logs repair failed terminal writes without double reservation", func(t *testing.T) {
				dailyQuotaAccounting.Store(true)
				defer dailyQuotaAccounting.Store(false)
				previousLogging := common.LogConsumeEnabled
				common.LogConsumeEnabled = false
				defer func() { common.LogConsumeEnabled = previousLogging }()
				for _, actual := range []int{15, 0} {
					owner := model.User{Username: fmt.Sprintf("recovery-%d", actual), AffCode: fmt.Sprintf("recovery-%d", actual), Quota: 1000, DailyQuotaLimit: 30}
					require.NoError(t, db.Create(&owner).Error)
					start := now
					if actual == 0 {
						start = day - 1
					}
					requestDay := model.DailyQuotaDay(start)
					info := &relaycommon.RelayInfo{UserId: owner.Id, RequestId: fmt.Sprintf("recover-final-%d", actual), StartTime: time.Unix(start, 0), IsPlayground: true, OriginModelName: "recovery-model"}
					require.NoError(t, reserveDailyQuota(info, 20, true))
					info.Billing = &BillingSession{relayInfo: info, funding: &WalletFunding{userId: owner.Id}}
					require.NoError(t, db.Callback().Create().Before("gorm:create").Register("daily-terminal-fail", func(tx *gorm.DB) {
						if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "DailyQuotaOutbox" {
							tx.AddError(errors.New("injected terminal persistence failure"))
						}
					}))
					c, _ := gin.CreateTestContext(httptest.NewRecorder())
					c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
					require.NoError(t, SettleBilling(c, info, actual), "a budget projection failure does not fabricate a funding failure after money committed")
					require.True(t, info.BillingFundingCommitted)
					assert.False(t, c.GetBool("daily_quota_recorded"))
					model.RecordConsumeLog(c, owner.Id, model.RecordConsumeLogParams{Quota: actual, Other: model.NewLogOther()})
					require.NoError(t, db.Callback().Create().Remove("daily-terminal-fail"))
					var recovery model.Log
					require.NoError(t, db.Where("daily_quota_operation_id = ?", info.RequestId).First(&recovery).Error)
					assert.JSONEq(t, `{"root_info":{"node_name":"primary"}}`, recovery.Other, "disabled logging retains only node metadata, without request contents")
					assert.Equal(t, start, recovery.DailyQuotaStartedAt)
					if actual == 0 {
						require.NoError(t, db.Model(&model.Log{}).Where("id = ?", recovery.Id).Updates(map[string]any{"created_at": day - 1, "daily_quota_recorded": nil}).Error)
					}
					_, err := model.PrepareDailyQuotaHistory(ctx)
					require.NoError(t, err)
					var repaired model.UserDailyQuota
					require.NoError(t, db.Where("user_id = ? AND day = ?", owner.Id, requestDay).First(&repaired).Error)
					assert.EqualValues(t, actual, repaired.Used)
					assert.Zero(t, repaired.Reserved)
					_, err = model.PrepareDailyQuotaHistory(ctx)
					require.NoError(t, err)
					retry := &relaycommon.RelayInfo{UserId: owner.Id, RequestId: info.RequestId + "-next", StartTime: time.Unix(now, 0)}
					require.NoError(t, reserveDailyQuota(retry, 1, true))
					releaseDailyQuota(retry)
					late := model.DailyQuotaOperation{RequestID: info.RequestId, UserID: owner.Id, StartedAt: start, Revision: 1, Action: "observe", Amount: 20}
					require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", late))
					require.NoError(t, db.Where("user_id = ? AND day = ?", owner.Id, requestDay).First(&repaired).Error)
					assert.EqualValues(t, actual, repaired.Used)
					assert.Zero(t, repaired.Reserved)
				}
			})
			t.Run("gift and wallet share the cap", func(t *testing.T) {
				dailyQuotaAccounting.Store(true)
				defer dailyQuotaAccounting.Store(false)
				user, token, _, _ := newFreeAllowanceFixture(t, db)
				require.NoError(t, db.Model(user).Update("daily_quota_limit", 50).Error)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest("POST", "/v1/chat/completions", nil)
				info := &relaycommon.RelayInfo{UserId: user.Id, RequestId: fmt.Sprintf("daily-gift-%d", user.Id), StartTime: time.Unix(now, 0), OriginModelName: "deepseek-flash", TokenId: token.Id, TokenKey: token.Key}
				require.Nil(t, PreConsumeBilling(c, 40, info))
				require.NoError(t, SettleBilling(c, info, 40))
				assert.True(t, c.GetBool("daily_quota_recorded"))
				require.NoError(t, SettleBilling(c, info, 45))
				assert.Equal(t, 40, info.MetricsBilledQuota, "repeated settlement cannot invent a charge that funding never committed")
				var giftBudget model.UserDailyQuota
				require.NoError(t, db.Where("user_id = ? AND day = ?", user.Id, day).First(&giftBudget).Error)
				assert.EqualValues(t, 40, giftBudget.Used)
				other := &relaycommon.RelayInfo{UserId: user.Id, RequestId: fmt.Sprintf("daily-wallet-%d", user.Id), StartTime: time.Unix(now, 0), OriginModelName: "gpt-6", TokenId: token.Id, TokenKey: token.Key}
				denied := PreConsumeBilling(c, 20, other)
				require.NotNil(t, denied)
				assert.Equal(t, http.StatusForbidden, denied.StatusCode)
				require.NoError(t, db.First(user, user.Id).Error)
				assert.Equal(t, 1000, user.Quota, "a failed daily admission neither charges wallet nor bypasses through another funding source")
				task := &model.Task{UserId: user.Id, TaskID: "daily-task", PrivateData: model.TaskPrivateData{Execution: &model.TaskExecutionSnapshot{RequestID: info.RequestId}}}
				recorded, adjustment := recordTaskDailyQuota(task, 25, 40)
				assert.True(t, recorded)
				require.NotNil(t, adjustment)
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", *adjustment), "replayed task delta does not refund twice")
				var dayUsage model.UserDailyQuota
				require.NoError(t, db.Where("user_id = ? AND day = ?", user.Id, day).First(&dayUsage).Error)
				assert.EqualValues(t, 25, dayUsage.Used)
				require.NoError(t, db.Callback().Create().Before("gorm:create").Register("daily-task-delta-fail", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "DailyQuotaOutbox" {
						tx.AddError(errors.New("injected task delta persistence failure"))
					}
				}))
				recorded, failedDelta := recordTaskDailyQuota(task, 20, 25)
				assert.False(t, recorded)
				require.NotNil(t, failedDelta)
				model.RecordTaskBillingLog(model.RecordTaskBillingLogParams{UserId: user.Id, LogType: model.LogTypeRefund, Quota: 5, Other: model.NewLogOther(), DailyQuotaOperation: failedDelta})
				require.NoError(t, db.Callback().Create().Remove("daily-task-delta-fail"))
				_, err := model.PrepareDailyQuotaHistory(ctx)
				require.NoError(t, err)
				recorded, laterDelta := recordTaskDailyQuota(task, 30, 20)
				assert.True(t, recorded)
				require.NotNil(t, laterDelta)
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", *failedDelta))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", *laterDelta))
				require.NoError(t, db.Where("user_id = ? AND day = ?", user.Id, day).First(&dayUsage).Error)
				assert.EqualValues(t, 30, dayUsage.Used, "late/replayed negative deltas do not overwrite a later positive adjustment")
			})
			t.Run("satellite admission and durable terminal retry", func(t *testing.T) {
				owner := model.User{Username: "offline-owner", Password: "hash", AffCode: "offline-owner", DailyQuotaLimit: 60, Quota: 1000}
				require.NoError(t, db.Create(&owner).Error)
				dailyQuotaAccounting.Store(true)
				defer dailyQuotaAccounting.Store(false)
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "daily-us2")
				secret := strings.Repeat("daily-secret-", 4)
				t.Setenv("SATELLITE_SYNC_SECRET", secret)
				var calls atomic.Int64
				var unavailable atomic.Bool
				var tampered atomic.Bool
				var omitChannel atomic.Bool
				var legacy atomic.Bool
				var partial atomic.Bool
				duringReport := make(chan struct{}, 1)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					calls.Add(1)
					if unavailable.Load() {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					body, err := io.ReadAll(r.Body)
					if !assert.NoError(t, err) {
						w.WriteHeader(500)
						return
					}
					node, stamp, nonce := r.Header.Get("X-Satellite-Node"), r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
					assert.True(t, hmac.Equal([]byte(SatelliteEndpointSignature(secret, "request", SatelliteDailyQuotaPath, node, stamp, nonce, body)), []byte(r.Header.Get("X-Satellite-Signature"))))
					var request SatelliteSyncRequest
					if !assert.NoError(t, common.Unmarshal(body, &request)) {
						w.WriteHeader(400)
						return
					}
					assert.Equal(t, SatelliteDailyQuotaPath, r.URL.Path)
					assert.Equal(t, "daily_quota", request.Mode)
					assert.Empty(t, request.Events)
					assert.Empty(t, request.Accounting)
					assert.Empty(t, request.ConfigDigest)
					assert.Nil(t, request.Instance)
					assert.True(t, request.DailyQuotaLocalAdmission)
					response := SatelliteSyncResponse{Version: 1, DailyQuotaLocalAdmission: !legacy.Load()}
					if request.DailyQuotaSnapshotRequested {
						response.DailyQuotaSnapshot = &model.DailyQuotaSnapshot{Day: day, ObservedAt: now, Ready: true, Users: []model.DailyQuotaAnchor{}}
					}
					for _, op := range request.DailyQuota {
						if op.RequestID == "delivered-while-reporting" {
							select {
							case duringReport <- struct{}{}:
							default:
							}
						}
						result := model.DailyQuotaResult{RequestID: op.RequestID, Revision: op.Revision}
						if !omitChannel.Load() {
							result.ChannelID = op.ChannelID
						}
						if partial.Load() && op.RequestID == "partial-c" {
							result.Code = "unavailable"
						}
						response.DailyQuota = append(response.DailyQuota, result)
					}
					payload, err := common.Marshal(response)
					if !assert.NoError(t, err) {
						w.WriteHeader(500)
						return
					}
					w.Header().Set("X-Satellite-Signature", SatelliteEndpointSignature(secret, "response", SatelliteDailyQuotaPath, node, stamp, nonce, payload))
					if tampered.Load() {
						payload = []byte(`{"version":1,"config":null}`)
					}
					w.Header().Set("Content-Type", "application/json")
					_, _ = w.Write(payload)
				}))
				defer server.Close()
				t.Setenv("SATELLITE_SYNC_URL", server.URL)
				queued, stageErr := model.StageDailyQuotaOperation(ctx, "unrelated-pending-history", owner.Id, now, "history", 1)
				require.NoError(t, stageErr)
				require.NoError(t, model.MarkDailyQuotaProjectionReady(ctx), "completed local initialization does not need an online primary")
				unavailable.Store(true)
				beforeAdmission := calls.Load()
				info := &relaycommon.RelayInfo{UserId: owner.Id, RequestId: "remote-accepted", StartTime: time.Unix(now, 0)}
				require.NoError(t, reserveDailyQuota(info, 40, true))
				assert.Equal(t, beforeAdmission, calls.Load(), "offline admission never attempts a primary RPC or flush")
				var historical model.DailyQuotaOutbox
				require.NoError(t, db.Where("request_id = ?", queued.RequestID).First(&historical).Error)
				assert.True(t, historical.Pending, "the background worker retains ownership of queued history")
				deniedInfo := &relaycommon.RelayInfo{UserId: owner.Id, RequestId: "remote-denied", StartTime: time.Unix(now, 0)}
				assert.ErrorIs(t, reserveDailyQuota(deniedInfo, 20, true), model.ErrDailyQuotaExceeded, "local reservations still enforce the configured cap during an outage")
				assert.Equal(t, beforeAdmission, calls.Load())
				require.NoError(t, db.Where("request_id = ?", queued.RequestID).First(&historical).Error)
				assert.True(t, historical.Pending)
				require.NoError(t, recordDailyQuota(model.DailyQuotaOperation{RequestID: info.RequestId, UserID: owner.Id, StartedAt: now, Action: "settle", Amount: 35}))
				usage, err := model.GetUserDailyQuotaUsage(ctx, owner.Id, now)
				require.NoError(t, err)
				assert.EqualValues(t, 36, usage.Used)
				assert.Zero(t, usage.Reserved)
				assert.EqualValues(t, 24, *usage.Remaining)
				delivered, err := flushDailyQuotaOperations(ctx)
				assert.Error(t, err)
				assert.Zero(t, delivered)
				pending, err := model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				require.NotEmpty(t, pending)
				unavailable.Store(false)
				legacy.Store(true)
				delivered, err = flushDailyQuotaOperations(ctx)
				assert.ErrorIs(t, err, model.ErrDailyQuotaUnavailable, "an old primary cannot silently acknowledge the new admission contract")
				assert.Zero(t, delivered)
				legacy.Store(false)
				delivered, err = flushDailyQuotaOperations(ctx)
				require.NoError(t, err)
				assert.Equal(t, len(pending), delivered)
				pending, err = model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				assert.Empty(t, pending)
				tampered.Store(true)
				_, err = exchangeDailyQuota(ctx, nil, day)
				assert.ErrorIs(t, err, model.ErrDailyQuotaUnavailable)
				read := SatelliteSyncRequest{Version: 1, Mode: "daily_quota", DailyQuotaLocalAdmission: true, DailyQuotaSnapshotRequested: true}
				_, err = requestDailyQuota(ctx, read)
				assert.ErrorIs(t, err, model.ErrDailyQuotaUnavailable)
				tampered.Store(false)
				observed, err := requestDailyQuota(ctx, read)
				require.NoError(t, err)
				require.NoError(t, model.ValidateDailyQuotaSnapshot(observed.DailyQuotaSnapshot))
				assert.True(t, observed.DailyQuotaSnapshot.Ready)
				require.NoError(t, db.Model(&model.User{}).Where("id = ?", owner.Id).Update("daily_quota_limit", 0).Error)
				before := calls.Load()
				info.RequestId = "remote-unlimited"
				info.DailyChannelID = 17
				require.NoError(t, reserveDailyQuota(info, 25, true))
				assert.Equal(t, before, calls.Load(), "unlimited requests do not wait for a primary RTT")
				require.NoError(t, recordDailyQuota(model.DailyQuotaOperation{RequestID: info.RequestId, UserID: owner.Id, StartedAt: now, Action: "settle", Amount: 22}))
				omitChannel.Store(true)
				delivered, err = flushDailyQuotaOperations(ctx)
				require.ErrorIs(t, err, model.ErrDailyQuotaUnavailable)
				assert.Zero(t, delivered)
				omitChannel.Store(false)
				delivered, err = flushDailyQuotaOperations(ctx)
				require.NoError(t, err)
				assert.Equal(t, 1, delivered)
				pending, err = model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				assert.Empty(t, pending)
				// While a signed receipt is in flight, one observation becomes
				// a settlement. A different request already has that revision.
				var batch []model.DailyQuotaOperation
				for _, id := range []string{"partial-a", "partial-b", "partial-c", "partial-d"} {
					staged, err := model.StageDailyQuotaOperation(ctx, id, owner.Id, now, "observe", 2)
					require.NoError(t, err)
					if id == "partial-b" {
						staged, err = model.StageDailyQuotaOperation(ctx, id, owner.Id, now, "settle", 1)
						require.NoError(t, err)
					}
					batch = append(batch, staged)
				}
				newer, err := model.StageDailyQuotaOperation(ctx, "partial-a", owner.Id, now, "settle", 1)
				require.NoError(t, err)
				require.Equal(t, batch[1].Revision, newer.Revision)
				require.Greater(t, newer.Revision, batch[0].Revision)
				partial.Store(true)
				require.ErrorIs(t, deliverDailyQuotaOperations(ctx, batch), model.ErrDailyQuotaUnavailable)
				pending, err = model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				assert.Equal(t, []model.DailyQuotaOperation{newer, batch[2], batch[3]}, pending)
				partial.Store(false)
				delivered, err = flushDailyQuotaOperations(ctx)
				require.NoError(t, err)
				assert.Equal(t, 3, delivered)
				// One busy delivery turn must yield after one batch, leaving the rest durable.
				for index := range 65 {
					_, err = model.StageDailyQuotaOperation(ctx, fmt.Sprintf("bounded-delivery-%02d", index), owner.Id, now, "settle", 1)
					require.NoError(t, err)
				}
				beforeDelivery := calls.Load()
				ackWrites := 0
				require.NoError(t, db.Callback().Update().After("gorm:update").Register("test:daily_batch_ack", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Name == "DailyQuotaOutbox" {
						ackWrites++
					}
				}))
				delivered, err = flushDailyQuotaOperations(ctx)
				require.NoError(t, db.Callback().Update().Remove("test:daily_batch_ack"))
				require.NoError(t, err)
				assert.Equal(t, 64, delivered)
				assert.Equal(t, 1, ackWrites, "one confirmed revision group needs just one local write")
				assert.Equal(t, beforeDelivery+1, calls.Load())
				pending, err = model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				require.Len(t, pending, 1)
				assert.Equal(t, "bounded-delivery-64", pending[0].RequestID)
				delivered, err = flushDailyQuotaOperations(ctx)
				require.NoError(t, err)
				assert.Equal(t, 1, delivered)
				pending, err = model.PendingDailyQuotaOperations(ctx, 64)
				require.NoError(t, err)
				assert.Empty(t, pending)
				t.Run("delivery continues while the progress report is blocked", func(t *testing.T) {
					t.Setenv("SYNC_LANE", "daily_quota")
					component, receiver := common.AppComponent, common.SatelliteReceiverOnly
					common.AppComponent, common.SatelliteReceiverOnly = common.ComponentSync, false
					defer func() { common.AppComponent, common.SatelliteReceiverOnly = component, receiver }()
					prev := satelliteProgress.DailyQuota
					defer func() { satelliteProgress.DailyQuota = prev }()
					entered := make(chan context.Context, 1)
					var blocked atomic.Bool
					const hook = "test:hold_daily_report"
					require.NoError(t, db.Callback().Row().Before("gorm:row").Register(hook, func(tx *gorm.DB) {
						if _, ok := tx.Statement.Model.(*model.DailyQuotaOutbox); ok && blocked.CompareAndSwap(false, true) {
							entered <- tx.Statement.Context
							<-tx.Statement.Context.Done()
						}
					}))
					defer func() { require.NoError(t, db.Callback().Row().Remove(hook)) }()
					workerCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
					defer func() {
						cancel()
						require.NoError(t, WaitComponentWorkers(ctx))
					}()
					StartDailyQuotaAccounting(workerCtx)
					var report context.Context
					select {
					case report = <-entered:
					case <-workerCtx.Done():
						t.Fatal("the satellite did not start reporting")
					}
					op, err := model.StageDailyQuotaOperation(ctx, "delivered-while-reporting", owner.Id, now, "settle", 1)
					require.NoError(t, err)
					select {
					case <-duringReport:
					case <-report.Done():
						t.Fatal("quota delivery waited for the progress report")
					}
					// The server saw the request. Join this delivery before reading its durable local receipt.
					dailyQuotaDeliveryMu.Lock()
					dailyQuotaDeliveryMu.Unlock()
					var row model.DailyQuotaOutbox
					require.NoError(t, db.Where("request_id = ?", op.RequestID).First(&row).Error)
					assert.Equal(t, op.Revision, row.Revision)
					assert.False(t, row.Pending)
					assert.NoError(t, report.Err())
				})
			})
			t.Run("confirmed external share and upgrade projections", func(t *testing.T) {
				owner := model.User{Username: "replica-owner", Password: "hash", AffCode: "replica-owner", DailyQuotaLimit: 100, Quota: 1000}
				require.NoError(t, db.Create(&owner).Error)
				localOp := model.DailyQuotaOperation{RequestID: "replica-old", UserID: owner.Id, StartedAt: now, Revision: 1, Action: "settle", Amount: 20}
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", localOp, true))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", model.DailyQuotaOperation{RequestID: "external-spend", UserID: owner.Id, StartedAt: now, Revision: 1, Action: "settle", Amount: 30}))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", model.DailyQuotaOperation{RequestID: "external-pending", UserID: owner.Id, StartedAt: now, Revision: 1, Action: "observe", Amount: 10}))
				before, err := model.ExportDailyQuotaSnapshot(ctx, "daily-us2")
				require.NoError(t, err)
				require.True(t, before.Ready)
				// An old draining binary changes the authoritative receipt without
				// knowing any of the newly added projection columns.
				require.NoError(t, db.Model(&model.DailyQuotaRequest{}).Where("node_id = ? AND request_id = ?", "daily-us2", localOp.RequestID).Updates(map[string]any{"revision": 2, "amount": 25}).Error)
				require.NoError(t, db.Model(&model.UserDailyQuota{}).Where("user_id = ? AND day = ?", owner.Id, day).Update("used", 55).Error)
				incomplete, err := model.ExportDailyQuotaSnapshot(ctx, "daily-us2")
				require.NoError(t, err)
				assert.False(t, incomplete.Ready, "mixed-version updates cannot publish a double-counted external contribution")
				complete, err := model.PrepareDailyQuotaProjections(ctx)
				require.NoError(t, err)
				assert.True(t, complete)
				after, err := model.ExportDailyQuotaSnapshot(ctx, "daily-us2")
				require.NoError(t, err)
				require.True(t, after.Ready)
				var anchor model.DailyQuotaAnchor
				for _, row := range after.Users {
					if row.UserID == owner.Id {
						anchor = row
					}
				}
				require.Equal(t, owner.Id, anchor.UserID)
				assert.EqualValues(t, 55, anchor.Used)
				assert.EqualValues(t, 25, anchor.OwnUsed)
				assert.EqualValues(t, 10, anchor.Reserved)
				for _, row := range before.Users {
					if row.UserID == owner.Id {
						assert.Greater(t, anchor.Revision, row.Revision)
					}
				}
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "daily-us2", localOp, true), "older operation replay cannot undo repaired node totals")
				// Reuse the isolated database as a fresh replica: only this synthetic
				// user's primary projections are removed; its old durable outbox is kept.
				for _, table := range []any{&model.UserDailyQuota{}, &model.DailyQuotaRequest{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}} {
					require.NoError(t, db.Where("user_id = ?", owner.Id).Delete(table).Error)
				}
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "daily-us2")
				require.NoError(t, db.Model(&model.DailyQuotaHistoryState{}).Where("node_id = ?", "daily-us2").Update("projection_ready", false).Error)
				progressBefore, err := model.GetSatelliteDailyQuotaProgress(ctx)
				require.NoError(t, err)
				assert.False(t, progressBefore.Ready)
				assert.Zero(t, progressBefore.RemainingCount)
				assert.Zero(t, progressBefore.PendingSyncCount)
				assert.Zero(t, progressBefore.SnapshotAt)
				oldRows := []model.DailyQuotaOutbox{
					{RequestID: localOp.RequestID, UserID: owner.Id, StartedAt: now, Revision: 2, Action: "settle", Amount: 25, Pending: false},
					{RequestID: "replica-old-reserve", UserID: owner.Id, StartedAt: now, Revision: 1, Action: "reserve", Amount: 9, Pending: true},
				}
				require.NoError(t, db.Create(&oldRows).Error)
				require.NoError(t, db.Model(&model.DailyQuotaOutbox{}).Where("user_id = ?", owner.Id).Update("local_revision", nil).Error)
				_, err = model.StageDailyQuotaOperation(ctx, "replica-new", owner.Id, now, "observe", 5)
				require.NoError(t, err)
				initialProgress, err := model.GetSatelliteDailyQuotaProgress(ctx)
				require.NoError(t, err)
				assert.Equal(t, progressBefore.TotalCount+3, initialProgress.TotalCount)
				assert.EqualValues(t, 2, initialProgress.RemainingCount)
				assert.Equal(t, progressBefore.ProcessedCount+1, initialProgress.ProcessedCount)
				assert.EqualValues(t, 2, initialProgress.PendingSyncCount)
				assert.False(t, initialProgress.Ready)
				complete, err = model.PrepareDailyQuotaProjections(ctx)
				require.NoError(t, err)
				assert.True(t, complete)
				_, err = model.PrepareDailyQuotaProjections(ctx)
				require.NoError(t, err)
				var restored []model.DailyQuotaOutbox
				require.NoError(t, db.Where("user_id = ?", owner.Id).Order("request_id").Find(&restored).Error)
				require.Len(t, restored, 3)
				for _, row := range restored {
					assert.Equal(t, row.Revision, row.LocalRevision)
					if row.RequestID == localOp.RequestID {
						assert.False(t, row.Pending, "rebuilding local projections preserves an existing primary ACK")
						assert.EqualValues(t, 2, row.Revision)
						assert.EqualValues(t, 25, row.Amount)
					} else {
						assert.True(t, row.Pending, "unacknowledged operations remain queued")
					}
				}
				projectedProgress, err := model.GetSatelliteDailyQuotaProgress(ctx)
				require.NoError(t, err)
				assert.Equal(t, initialProgress.TotalCount, projectedProgress.ProcessedCount)
				assert.Zero(t, projectedProgress.RemainingCount)
				assert.EqualValues(t, 2, projectedProgress.PendingSyncCount)
				assert.False(t, projectedProgress.Ready, "the projection marker is published separately")
				_, err = model.ReadMinuteBillingTotals(ctx, []int{owner.Id}, day)
				require.ErrorIs(t, err, model.ErrDailyQuotaInitializing)
				require.NoError(t, model.MarkDailyQuotaProjectionReady(ctx))
				snapshot := &model.DailyQuotaSnapshot{Day: day, ObservedAt: now, Ready: true, Users: []model.DailyQuotaAnchor{anchor}}
				require.NoError(t, model.ApplyDailyQuotaSnapshot(ctx, snapshot))
				totals, err := model.ReadMinuteBillingTotals(ctx, []int{owner.Id}, day)
				require.NoError(t, err)
				assert.Equal(t, model.MinuteBillingTotal{Today: 25, Reserved: 14, PeerUsed: 30, PeerReserved: 10 - anchor.OwnReserved, PeerRevision: anchor.Revision}, totals[owner.Id], "keep peer funds and reservations separate from the node's settled spend")
				tomorrow, err := model.ReadMinuteBillingTotals(ctx, []int{owner.Id}, day+86400)
				require.NoError(t, err)
				assert.Equal(t, model.MinuteBillingTotal{Previous: 25}, tomorrow[owner.Id])
				readyProgress, err := model.GetSatelliteDailyQuotaProgress(ctx)
				require.NoError(t, err)
				assert.True(t, readyProgress.Ready)
				assert.Equal(t, now, readyProgress.SnapshotAt)
				assert.Equal(t, projectedProgress.TotalCount, readyProgress.TotalCount)
				assert.EqualValues(t, 2, readyProgress.PendingSyncCount)
				assert.GreaterOrEqual(t, readyProgress.UpdatedAt, now)
				require.Positive(t, readyProgress.TotalCountAt)
				prior := *readyProgress
				prior.PendingSyncCount = 0
				prior.TotalCountAt = max(day, prior.TotalCountAt-20)
				fresh, err := model.SampleSatelliteDailyQuotaProgress(ctx, &prior)
				require.NoError(t, err)
				assert.True(t, fresh.Ready)
				assert.Equal(t, prior.TotalCountAt, fresh.TotalCountAt)
				assert.EqualValues(t, 2, fresh.PendingSyncCount)
				stale := *readyProgress
				stale.TotalCountAt -= 301
				refreshed, err := model.SampleSatelliteDailyQuotaProgress(ctx, &stale)
				require.NoError(t, err)
				assert.Greater(t, refreshed.TotalCountAt, stale.TotalCountAt)
				// A draining old process can leave a new unprojected marker after readiness.
				require.NoError(t, db.Model(&model.DailyQuotaOutbox{}).Where("request_id = ?", localOp.RequestID).Update("local_revision", nil).Error)
				lateProgress, err := model.SampleSatelliteDailyQuotaProgress(ctx, fresh)
				require.NoError(t, err)
				assert.False(t, lateProgress.Ready)
				assert.EqualValues(t, 1, lateProgress.RemainingCount)
				assert.EqualValues(t, 2, lateProgress.PendingSyncCount)
				_, err = model.PrepareDailyQuotaProjections(ctx)
				require.NoError(t, err)
				lateProgress, err = model.GetSatelliteDailyQuotaProgress(ctx)
				require.NoError(t, err)
				assert.True(t, lateProgress.Ready)
				assert.Zero(t, lateProgress.RemainingCount)
				usage, err := model.GetUserDailyQuotaUsage(ctx, owner.Id, now)
				require.NoError(t, err)
				assert.EqualValues(t, 55, usage.Used, "confirmed own usage is subtracted even before an ACK is received locally")
				assert.EqualValues(t, 24, usage.Reserved, "external 10 plus local old 9 and new 5 reservations")
				assert.EqualValues(t, 21, *usage.Remaining)
				assert.True(t, usage.Ready)
				_, err = model.StageDailyQuotaOperation(ctx, "replica-new", owner.Id, now, "settle", 7)
				require.NoError(t, err)
				// An ACK for revision 1 must not erase pending revision 2.
				require.NoError(t, model.AcknowledgeDailyQuotaOperation(ctx, "replica-new", 1))
				var pending model.DailyQuotaOutbox
				require.NoError(t, db.Where("request_id = ?", "replica-new").First(&pending).Error)
				assert.True(t, pending.Pending)
				require.NoError(t, model.ApplyDailyQuotaSnapshot(ctx, snapshot), "replayed baseline leaves newer local settlement intact")
				usage, err = model.GetUserDailyQuotaUsage(ctx, owner.Id, now)
				require.NoError(t, err)
				assert.EqualValues(t, 62, usage.Used)
				assert.EqualValues(t, 19, usage.Reserved)
				older := *snapshot
				older.Users = append([]model.DailyQuotaAnchor(nil), snapshot.Users...)
				older.Users[0].Revision--
				older.Users[0].Used = 90
				require.NoError(t, model.ApplyDailyQuotaSnapshot(ctx, &older))
				usage, err = model.GetUserDailyQuotaUsage(ctx, owner.Id, now)
				require.NoError(t, err)
				assert.EqualValues(t, 62, usage.Used)
				_, err = model.StageDailyQuotaOperation(ctx, "replica-over", owner.Id, now, "reserve", 20)
				assert.ErrorIs(t, err, model.ErrDailyQuotaExceeded)
				// Two local concurrent requests share one atomic remaining amount.
				results := make(chan error, 2)
				var wg sync.WaitGroup
				for i := range 2 {
					wg.Go(func() {
						_, err := model.StageDailyQuotaOperation(ctx, fmt.Sprintf("replica-concurrent-%d", i), owner.Id, now, "reserve", 15)
						results <- err
					})
				}
				wg.Wait()
				close(results)
				accepted, denied := 0, 0
				for err := range results {
					if err == nil {
						accepted++
					} else {
						assert.ErrorIs(t, err, model.ErrDailyQuotaExceeded)
						denied++
					}
				}
				assert.Equal(t, 1, accepted)
				assert.Equal(t, 1, denied)
				// The same offline ledger remains initialized over a Beijing midnight.
				previousDay := day - 1
				_, err = model.StageDailyQuotaOperation(ctx, "replica-cross-midnight", owner.Id, previousDay, "observe", 10)
				require.NoError(t, err)
				_, err = model.StageDailyQuotaOperation(ctx, "replica-cross-midnight", owner.Id, previousDay, "settle", 8)
				require.NoError(t, err)
				yesterday, err := model.GetUserDailyQuotaUsage(ctx, owner.Id, previousDay)
				require.NoError(t, err)
				assert.EqualValues(t, 8, yesterday.Used)
				assert.Zero(t, yesterday.Reserved)
				assert.EqualValues(t, day, yesterday.ResetAt)
				assert.True(t, yesterday.Ready)
				require.NoError(t, db.First(&owner, owner.Id).Error)
				assert.Equal(t, 1000, owner.Quota)
			})
			t.Run("activation barrier and bounded retention", func(t *testing.T) {
				var managed model.User
				require.NoError(t, db.First(&managed, 1).Error)
				managed.DailyQuotaLimit = 200
				require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return managed.EditWithTx(tx, false, &managed.DailyQuotaLimit) }))
				firstVersion := managed.DailyQuotaRevision
				require.Positive(t, firstVersion)
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("barrier", "reserve", 1, 1)), "a new configuration revision does not interrupt requests while its history catches up")
				require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, "primary", day, firstVersion))
				require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, "daily-us2", day, firstVersion))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("barrier", "reserve", 1, 1)))
				managed.DailyQuotaLimit = 201
				require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return managed.EditWithTx(tx, false, &managed.DailyQuotaLimit) }))
				assert.Greater(t, managed.DailyQuotaRevision, firstVersion, "same-second edits use a serialized revision, not a timestamp")
				require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, "primary", day, managed.DailyQuotaRevision))
				require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, "primary", day, firstVersion))
				assert.Error(t, model.MarkDailyQuotaHistoryReady(ctx, "primary", day-86400, managed.DailyQuotaRevision))
				var readiness model.DailyQuotaHistoryState
				require.NoError(t, db.Where("node_id = ?", "primary").First(&readiness).Error)
				assert.Equal(t, managed.DailyQuotaRevision, readiness.ConfigVersion)
				assert.Equal(t, day, readiness.ReadyDay, "a retiring process cannot regress readiness")
				stale := managed
				stale.DailyQuotaLimit = 0
				require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return stale.EditWithTx(tx, false) }))
				assert.Equal(t, 201, stale.DailyQuotaLimit, "unrelated edits preserve the transaction's current cap rather than a stale caller value")
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("barrier-next", "reserve", 1, 1)), "the peer can prepare the new revision asynchronously")
				require.NoError(t, model.MarkDailyQuotaHistoryReady(ctx, "daily-us2", day, managed.DailyQuotaRevision))
				assert.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "primary", op("updated-ready-limit", "reserve", 1, 201)), model.ErrDailyQuotaExceeded, "the configured limit applies to new requests once the new revision is ready")
				oldDay := day - 31*86400
				oldRows := []model.DailyQuotaOutbox{{RequestID: "cleanup-complete", UserID: 1, StartedAt: oldDay, Revision: 1, Action: "settle", Amount: 3}, {RequestID: "cleanup-pending", UserID: 1, StartedAt: oldDay, Revision: 1, Action: "settle", Pending: true}, {RequestID: "cleanup-task", UserID: 1, StartedAt: oldDay, Revision: 1, Action: "settle", Retain: true}, {RequestID: "cleanup-live", UserID: 1, StartedAt: oldDay, Revision: 1, Action: "reserve"}}
				require.NoError(t, db.Create(&oldRows).Error)
				require.NoError(t, model.CleanupDailyQuotaRecords(ctx))
				var kept []model.DailyQuotaOutbox
				require.NoError(t, db.Where("request_id LIKE ?", "cleanup-%").Order("request_id").Find(&kept).Error)
				require.Len(t, kept, 3)
				for _, row := range kept {
					assert.NotEqual(t, "cleanup-complete", row.RequestID)
				}
				oldRequests := []model.DailyQuotaRequest{{NodeID: "primary", RequestID: "old-done", UserID: 1, Day: oldDay, Revision: 1, Action: "settle"}, {NodeID: "primary", RequestID: "old-task", UserID: 1, Day: oldDay, Revision: 1, Action: "settle", Retain: true}, {NodeID: "primary", RequestID: "old-live", UserID: 1, Day: oldDay, Revision: 1, Action: "reserve", Reserved: 10}}
				require.NoError(t, db.Create(&oldRequests).Error)
				require.NoError(t, model.CleanupDailyQuotaRecords(ctx))
				var count int64
				require.NoError(t, db.Model(&model.DailyQuotaRequest{}).Where("request_id LIKE ?", "old-%").Count(&count).Error)
				assert.EqualValues(t, 2, count)
				replay := op("old-done", "settle", 1, 10)
				replay.StartedAt = oldDay
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", replay))
				require.NoError(t, db.Model(&model.DailyQuotaRequest{}).Where("request_id = ?", "old-done").Count(&count).Error)
				assert.Zero(t, count)
			})
			t.Run("administrator page reads current day without per-user queries", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "primary")
				t.Setenv("SATELLITE_SYNC_NODES", `{"daily-us2":"test"}`)
				page := []*model.User{
					{Username: "daily-page-limited", AffCode: "daily-page-limited", DailyQuotaLimit: 100, DailyQuotaRevision: 7},
					{Username: "daily-page-unlimited", AffCode: "daily-page-unlimited", DailyQuotaRevision: 7},
					{Username: "daily-page-over", AffCode: "daily-page-over", DailyQuotaLimit: 10, DailyQuotaRevision: 8},
				}
				for _, user := range page {
					require.NoError(t, db.Create(user).Error)
				}
				rows := []model.UserDailyQuota{
					{UserID: page[0].Id, Day: day, Used: 20, ExternalUsed: 5, Reserved: 2, ExternalReserved: 3, SyncedAt: now},
					{UserID: page[1].Id, Day: day, Used: 9},
					{UserID: page[2].Id, Day: day, Used: 12},
					{UserID: page[0].Id, Day: day - 86400, Used: 999},
				}
				require.NoError(t, db.Create(&rows).Error)
				for _, node := range []string{"primary", "daily-us2"} {
					require.NoError(t, db.Save(&model.DailyQuotaHistoryState{NodeID: node, ReadyDay: day, ConfigVersion: 7}).Error)
				}
				queries := 0
				require.NoError(t, db.Callback().Query().After("gorm:query").Register("test:daily_page_queries", func(tx *gorm.DB) { queries++ }))
				t.Cleanup(func() { require.NoError(t, db.Callback().Query().Remove("test:daily_page_queries")) })
				_, err := model.GetUsersDailyQuotaUsage(ctx, page[:1], now)
				require.NoError(t, err)
				oneUserQueries := queries
				queries = 0
				usages, err := model.GetUsersDailyQuotaUsage(ctx, page, now)
				require.NoError(t, err)
				assert.LessOrEqual(t, queries, oneUserQueries, "a larger page must not add per-user database reads")
				require.Len(t, usages, len(page))
				assert.NotContains(t, usages, original.Id)
				limited := usages[page[0].Id]
				assert.Equal(t, day, limited.Day)
				assert.Equal(t, day+86400, limited.ResetAt)
				assert.EqualValues(t, 25, limited.Used)
				assert.EqualValues(t, 5, limited.Reserved)
				require.NotNil(t, limited.Remaining)
				assert.EqualValues(t, 70, *limited.Remaining)
				assert.True(t, limited.Ready)
				assert.Equal(t, now, limited.SyncedAt)
				assert.Zero(t, usages[page[1].Id].Limit)
				assert.Nil(t, usages[page[1].Id].Remaining)
				assert.EqualValues(t, 9, usages[page[1].Id].Used)
				over := usages[page[2].Id]
				require.NotNil(t, over.Remaining)
				assert.Zero(t, *over.Remaining)
				assert.False(t, over.Ready, "a newer limit revision retains the peer-readiness boundary")
				self, err := model.GetUserDailyQuotaUsage(ctx, page[0].Id, now)
				require.NoError(t, err)
				assert.Equal(t, limited, self, "admin and self use the same accounting projection")
				require.NoError(t, db.Model(&model.DailyQuotaHistoryState{}).Where("node_id = ?", "daily-us2").Update("ready_day", day-86400).Error)
				usages, err = model.GetUsersDailyQuotaUsage(ctx, page[:1], now)
				require.NoError(t, err)
				assert.False(t, usages[page[0].Id].Ready)
				require.NoError(t, model.MarkDailyQuotaProjectionReady(ctx))
				usages, err = model.GetUsersDailyQuotaUsage(ctx, page, day+86400)
				require.NoError(t, err)
				assert.Zero(t, usages[page[0].Id].Used, "Beijing midnight reads the next day's ledger")
				assert.Zero(t, usages[page[0].Id].Reserved)
				assert.EqualValues(t, 100, *usages[page[0].Id].Remaining)
				assert.True(t, usages[page[2].Id].Ready, "completed local projection preserves the existing display-readiness rule")
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				unavailable, err := model.GetUsersDailyQuotaUsage(cancelled, page, now)
				require.Error(t, err)
				assert.Empty(t, unavailable, "an unavailable ledger must not become zero usage")
			})
			t.Run("an exhausted account retries without ledger writes and other users still settle", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "daily-us2")
				owner := model.User{Username: "limited-account", AffCode: "limited-account", DailyQuotaLimit: 100}
				other := model.User{Username: "independent-account", AffCode: "independent-account"}
				require.NoError(t, db.Create(&owner).Error)
				require.NoError(t, db.Create(&other).Error)
				require.NoError(t, model.MarkDailyQuotaProjectionReady(ctx))
				op := model.DailyQuotaOperation{UserID: owner.Id, RequestID: "full", StartedAt: now, Revision: 1, Action: "reserve", Amount: 80}
				require.NoError(t, model.AdmitDailyQuota(ctx, op, true, 0))
				require.NoError(t, db.Model(&model.UserDailyQuota{}).Where("user_id = ? AND day = ?", owner.Id, day).Update("external_used", 20).Error)
				var writes atomic.Int32
				const hook = "count-over-limit-ledger-writes"
				require.NoError(t, db.Callback().Create().Before("gorm:create").Register(hook, func(tx *gorm.DB) { writes.Add(1) }))
				t.Cleanup(func() { require.NoError(t, db.Callback().Create().Remove(hook)) })
				retry := op
				retry.RequestID, retry.Amount = "denied", 1
				require.ErrorIs(t, model.AdmitDailyQuota(ctx, retry, true, 0), model.ErrDailyQuotaExceeded)
				assert.Zero(t, writes.Load(), "a fresh denied request must not insert rows even temporarily")
				require.NoError(t, model.AdmitDailyQuota(ctx, op, true, 0), "an already reserved request stays idempotent")
				retry.UserID, retry.RequestID = other.Id, "other"
				require.NoError(t, model.AdmitDailyQuota(ctx, retry, true, 0))
				_, err := model.StageDailyQuotaOperation(ctx, retry.RequestID, other.Id, now, "settle", 7)
				require.NoError(t, err)
				usage, err := model.GetUserDailyQuotaUsage(ctx, other.Id, now)
				require.NoError(t, err)
				assert.EqualValues(t, 7, usage.Used)
				assert.Zero(t, usage.Reserved)
				_, err = model.StageDailyQuotaOperation(ctx, op.RequestID, owner.Id, now, "release", 0)
				require.NoError(t, err)
				retry.UserID, retry.RequestID = owner.Id, "recovered"
				require.NoError(t, model.AdmitDailyQuota(ctx, retry, true, 0), "no denial is cached after a release")
			})
			t.Run("channel budgets share keys, follow retries and survive signed snapshot replay", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "primary")
				t.Setenv("SATELLITE_SYNC_NODES", "")
				previous := dailyQuotaAccounting.Swap(true)
				t.Cleanup(func() { dailyQuotaAccounting.Store(previous) })
				require.NoError(t, model.MarkDailyQuotaProjectionReady(ctx))
				u := model.User{Username: "channel-owner", AffCode: "ch-own", Quota: 500, Status: common.UserStatusEnabled}
				other := model.User{Username: "other-channel-owner", AffCode: "ch-other", Quota: 500, Status: common.UserStatusEnabled}
				require.NoError(t, db.Create(&u).Error)
				require.NoError(t, db.Create(&other).Error)
				first, second := model.Channel{Name: "Shared", Key: "never-return-this"}, model.Channel{Name: "Other", Key: "other-key"}
				require.NoError(t, db.Create(&first).Error)
				require.NoError(t, db.Create(&second).Error)
				configure := func(changes map[int]int64) {
					require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return model.UpdateChannelDailyLimitsWithTx(tx, u.Id, changes) }))
					require.NoError(t, model.PublishChannelDailyLimits())
				}
				t.Cleanup(func() {
					require.NoError(t, db.Model(&model.Option{}).Where(&model.Option{Key: "UserChannelDailyLimits"}).Update("value", "{}").Error)
					require.NoError(t, model.PublishChannelDailyLimits())
				})
				// A mid-day edit must count earlier charges, including imports.
				op := model.DailyQuotaOperation{UserID: u.Id, ChannelID: first.Id, StartedAt: now, RequestID: "prior-local", Action: "settle", Amount: 10, Revision: 1}
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", op))
				op.RequestID, op.Amount = "prior-remote", 20
				legacy := op
				legacy.ChannelID = 0
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "peer", legacy, true))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "peer", op, true))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "peer", op, true))
				configure(map[int]int64{first.Id: 50})
				info := &relaycommon.RelayInfo{UserId: u.Id, TokenId: 10, RequestId: "swap", StartTime: time.Unix(now, 0), DailyChannelID: first.Id}
				require.NoError(t, reserveDailyQuota(info, 20, true))
				require.NoError(t, reserveDailyQuota(info, 20, true))
				next := &relaycommon.RelayInfo{UserId: u.Id, TokenId: 11, RequestId: "second-key", StartTime: info.StartTime, DailyChannelID: first.Id}
				require.ErrorIs(t, reserveDailyQuota(next, 1, true), model.ErrChannelDailyQuotaExceeded)
				require.False(t, next.DailyQuotaTracked)
				next.UserId, next.RequestId = other.Id, "other-user"
				require.NoError(t, reserveDailyQuota(next, 75, true))
				releaseDailyQuota(next)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
				c.Set("channel_id", second.Id)
				require.Nil(t, prepareDailyChannel(c, info))
				require.Equal(t, second.Id, info.DailyChannelID)
				next = &relaycommon.RelayInfo{UserId: u.Id, TokenId: 11, RequestId: "now-free", StartTime: info.StartTime, DailyChannelID: first.Id}
				require.NoError(t, reserveDailyQuota(next, 20, true))
				c.Set("channel_id", first.Id)
				denied := prepareDailyChannel(c, info)
				require.NotNil(t, denied)
				assert.Equal(t, http.StatusForbidden, denied.StatusCode)
				assert.Equal(t, "channel_daily_billing_limit", string(denied.GetErrorCode()))
				assert.Equal(t, second.Id, info.DailyChannelID)
				global, err := model.GetUserDailyQuotaUsage(ctx, u.Id, now)
				require.NoError(t, err)
				assert.EqualValues(t, 40, global.Reserved)
				require.NoError(t, settleDailyQuota(c, info, 12))
				require.NoError(t, settleDailyQuota(c, info, 12))
				releaseDailyQuota(next)
				quotas, err := model.GetUserChannelDailyQuotas(ctx, u.Id, now)
				require.NoError(t, err)
				require.Equal(t, []model.UserChannelDailyQuota{
					{ChannelID: first.Id, Name: first.Name, Limit: 50, Used: 30},
					{ChannelID: second.Id, Name: second.Name, Used: 12},
				}, quotas)
				var delivered model.DailyQuotaOutbox
				require.NoError(t, db.Where("request_id = ?", info.RequestId).First(&delivered).Error)
				assert.Equal(t, second.Id, delivered.ChannelID)
				assert.EqualValues(t, 3, delivered.Revision)
				late := op
				late.RequestID, late.Revision, late.Action, late.Amount = info.RequestId, 1, "reserve", 20
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", late, true))
				late.Revision, late.Action, late.Amount = 3, "settle", 12
				require.ErrorIs(t, model.ApplyDailyQuotaOperation(ctx, "primary", late, true), model.ErrDailyQuotaUnavailable)
				// Administrative removal and re-enable cannot reset today's spend.
				configure(map[int]int64{first.Id: 0})
				assert.Zero(t, model.UserChannelDailyLimit(u.Id, first.Id))
				configure(map[int]int64{first.Id: 30})
				next = &relaycommon.RelayInfo{UserId: u.Id, TokenId: 11, RequestId: "after-reenable", StartTime: info.StartTime, DailyChannelID: first.Id}
				assert.ErrorIs(t, reserveDailyQuota(next, 1, true), model.ErrChannelDailyQuotaExceeded)
				adjust := op
				adjust.RequestID, adjust.Action, adjust.Amount = "adjustment", "history", -5
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", adjust))
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "primary", adjust))
				require.NoError(t, reserveDailyQuota(next, 5, true))
				releaseDailyQuota(next)
				require.NoError(t, db.Model(&u).Update("daily_quota_limit", 38).Error)
				next = &relaycommon.RelayInfo{UserId: u.Id, TokenId: 11, RequestId: "total-limit", StartTime: info.StartTime, DailyChannelID: second.Id}
				assert.ErrorIs(t, reserveDailyQuota(next, 2, true), model.ErrDailyQuotaExceeded)
				require.NoError(t, db.Model(&u).Update("daily_quota_limit", 0).Error)
				// Only one user's anchors are needed in the isolated peer.
				receiverOnly := common.SatelliteReceiverOnly
				t.Cleanup(func() { common.SatelliteReceiverOnly = receiverOnly })
				common.SatelliteReceiverOnly = true
				snap, err := model.ExportDailyQuotaSnapshot(ctx, "peer")
				common.SatelliteReceiverOnly = receiverOnly
				require.NoError(t, err)
				require.True(t, snap.Ready)
				var anchor model.DailyQuotaAnchor
				for _, a := range snap.Users {
					if a.UserID == u.Id {
						anchor = a
					}
				}
				require.Equal(t, []model.DailyChannelAnchor{{ChannelID: first.Id, Used: 25, OwnUsed: 20}}, anchor.Channels)
				snap.Users = []model.DailyQuotaAnchor{anchor}
				for _, table := range []any{&model.UserDailyQuota{}, &model.DailyQuotaNodeUsage{}, &model.DailyQuotaChannelUsage{}} {
					require.NoError(t, db.Where("user_id = ?", u.Id).Delete(table).Error)
				}
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "peer")
				require.NoError(t, model.MarkDailyQuotaProjectionReady(ctx))
				op.RequestID = "own-on-peer"
				require.NoError(t, model.ApplyDailyQuotaOperation(ctx, "peer", op, true))
				require.NoError(t, model.ApplyDailyQuotaSnapshot(ctx, snap))
				require.NoError(t, model.ApplyDailyQuotaSnapshot(ctx, snap))
				snap.Users[0].Channels[0].Reserved++
				require.ErrorIs(t, model.ValidateDailyQuotaSnapshot(snap), model.ErrDailyQuotaUnavailable)
				snap.Users[0].Channels[0].Reserved--
				next = &relaycommon.RelayInfo{UserId: u.Id, TokenId: 11, RequestId: "peer-denied", StartTime: info.StartTime, DailyChannelID: first.Id}
				require.ErrorIs(t, reserveDailyQuota(next, 6, true), model.ErrChannelDailyQuotaExceeded)
				require.NoError(t, reserveDailyQuota(next, 5, true))
				snap.Users[0].Channels[0].Used--
				require.ErrorIs(t, model.ApplyDailyQuotaSnapshot(ctx, snap), model.ErrDailyQuotaUnavailable)
				snap.Users[0].Revision--
				require.NoError(t, model.ApplyDailyQuotaSnapshot(ctx, snap))
				releaseDailyQuota(next)
				require.ErrorIs(t, reserveDailyQuota(&relaycommon.RelayInfo{UserId: u.Id, RequestId: "stale", StartTime: info.StartTime, DailyChannelID: first.Id}, 6, true), model.ErrChannelDailyQuotaExceeded)
				old := model.DailyQuotaOperation{RequestID: "yesterday", UserID: u.Id, ChannelID: first.Id, StartedAt: day - 1, Revision: 1, Action: "reserve", Amount: 30}
				require.NoError(t, model.AdmitDailyQuota(ctx, old, true, 0))
				old.Action, old.Amount = "settle", 35
				_, err = model.StageDailyQuota(ctx, old)
				require.NoError(t, err)
				quotas, err = model.GetUserChannelDailyQuotas(ctx, u.Id, now)
				require.NoError(t, err)
				require.EqualValues(t, 25, quotas[0].Used)
				require.Zero(t, quotas[0].Reserved)
			})
			require.NoError(t, db.Migrator().DropTable(tables...))
		})
	}
}
