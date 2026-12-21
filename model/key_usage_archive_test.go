package model

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	"github.com/glebarez/sqlite"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/schema"
)

func archiveSnapshot(t *testing.T, event keyusage.Event) keyusage.ArchiveSnapshot {
	t.Helper()
	raw, err := common.Marshal(event)
	require.NoError(t, err)
	return keyusage.ArchiveSnapshot{Event: event, Raw: string(raw)}
}

func TestKeyUsageArchiveDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLog := LOG_DB
			previousMainType, previousLogType := common.MainDatabaseType(), common.LogDatabaseType()
			previousSub2 := sub2APIStorageDB.Load()
			common.SetDatabaseTypes(common.DatabaseType(dialect), common.DatabaseType(dialect))
			LOG_DB = db
			t.Setenv("SATELLITE_ROLE", "")
			t.Setenv("SATELLITE_NODE_ID", "archive-us")
			t.Cleanup(func() {
				require.NoError(t, db.Migrator().DropTable(&KeyUsageArchive{}, &KeyUsageBucketVersion{}, &Sub2APIBill{}, &SatelliteLogOutbox{}, &SatelliteLogReceipt{}))
				LOG_DB = previousLog
				sub2APIStorageDB.Store(previousSub2)
				common.SetDatabaseTypes(previousMainType, previousLogType)
			})
			require.NoError(t, db.Migrator().DropTable(&KeyUsageArchive{}, &KeyUsageBucketVersion{}, &Sub2APIBill{}, &SatelliteLogOutbox{}, &SatelliteLogReceipt{}))
			ctx := context.Background()
			store := KeyUsageHistoryStore{}
			started := time.Now().Add(-25 * time.Hour).UnixMilli()
			base := keyusage.Event{ID: "attempt-A", KeyIdentity: strings.Repeat("a", 64), StartedAt: started, Status: "finished", InputTokens: 80, OutputTokens: 20, TokensEstimated: true, Revision: 1}

			t.Run("fresh and released schema upgrade are idempotent", func(t *testing.T) {
				require.NoError(t, MigrateKeyUsageArchive(db))
				require.NoError(t, MigrateKeyUsageArchive(db))
				assert.True(t, db.Migrator().HasIndex(&KeyUsageArchive{}, "idx_key_usage_archive_query"))
				assert.True(t, db.Migrator().HasIndex(&KeyUsageArchive{}, "idx_key_usage_archive_retention"))
				require.NoError(t, db.Migrator().DropTable(&KeyUsageArchive{}))
				// The released schema has the delivery tables but no archive.
				require.NoError(t, MigrateSatelliteLogSync())
				legacy := SatelliteLogOutbox{Kind: "log", SourceID: "old-log", Payload: "{}", CreatedAt: 100}
				require.NoError(t, db.Create(&legacy).Error)
				require.NoError(t, MigrateKeyUsageArchive(db))
				require.NoError(t, MigrateKeyUsageArchive(db))
				var retained SatelliteLogOutbox
				require.NoError(t, db.First(&retained, legacy.ID).Error)
				assert.Equal(t, legacy, retained)
				require.NoError(t, db.Delete(&legacy).Error)
				// Upgrade the previous release with real archived data, without
				// assuming that existing attempts have a version stamp.
				require.NoError(t, db.Migrator().DropTable(&KeyUsageBucketVersion{}))
				previous := KeyUsageArchive{Identity: keyUsageArchiveIdentity(90, base.ID), ReservationID: base.ID, ChannelID: 90, KeyIdentity: base.KeyIdentity, StartedAt: started, SourceNode: "old", Status: "finished", InputTokens: 80}
				require.NoError(t, db.Create(&previous).Error)
				require.NoError(t, MigrateKeyUsageArchive(db))
				require.NoError(t, MigrateKeyUsageArchive(db))
				var retainedUsage KeyUsageArchive
				require.NoError(t, db.First(&retainedUsage, previous.ID).Error)
				assert.Equal(t, previous, retainedUsage)
				assert.True(t, db.Migrator().HasIndex(&KeyUsageArchive{}, "idx_key_usage_archive_query"))
				assert.True(t, db.Migrator().HasIndex(&KeyUsageArchive{}, "idx_key_usage_archive_retention"))
				duplicate := previous
				duplicate.ID = 0
				require.Error(t, db.Create(&duplicate).Error)
				require.NoError(t, db.Delete(&previous).Error)
			})

			t.Run("rolling totals include late inserts, corrections and exact edges", func(t *testing.T) {
				require.NoError(t, db.AutoMigrate(&Channel{}))
				t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(&Channel{})) })
				channel := Channel{Type: 1, Name: "bucket", Key: "fixture"}
				require.NoError(t, db.Create(&channel).Error)
				now := time.Now().Add(-10 * time.Minute).Truncate(5 * time.Minute).Add(time.Minute).UnixMilli()
				cutoff := now - (24 * time.Hour).Milliseconds()
				var entries []keyusage.ArchiveSnapshot
				for i, at := range []int64{cutoff, cutoff + 1, now - 3600000, now + 90000, now + 90001} {
					e := base
					e.StartedAt, e.ID = at, fmt.Sprintf("bucket-edge-%d", i)
					e.InputTokens, e.OutputTokens = 1<<i, 0
					entries = append(entries, archiveSnapshot(t, e))
				}
				payload := KeyUsageArchivePayload{Operation: "archive", ChannelID: channel.Id, Snapshots: entries}
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", payload))
				observed, err := SatelliteRoutingTotals(ctx, now)
				require.NoError(t, err)
				assert.Equal(t, keyusage.RoutingTotal{Attempts: 3, Tokens: 14, Unknown: 3}, observed.Channels[channel.Id][base.KeyIdentity])
				for _, step := range []int64{300, 3600} {
					original, err := store.SatelliteUsageBuckets(ctx, channel.Id, cutoff, now+90000, step)
					require.NoError(t, err)
					var attempts int64
					for _, b := range original {
						attempts += b.RequestCount
					}
					assert.EqualValues(t, 3, attempts)
				}
				next, err := SatelliteRoutingTotals(ctx, now+300000)
				require.NoError(t, err)
				assert.Equal(t, keyusage.RoutingTotal{Attempts: 3, Tokens: 28, Unknown: 3}, next.Channels[channel.Id][base.KeyIdentity])
				late := base
				late.ID, late.StartedAt = "late", now-7200000
				payload.Snapshots = []keyusage.ArchiveSnapshot{archiveSnapshot(t, late)}
				require.NoError(t, ImportKeyUsageArchive(ctx, "second", payload))
				require.NoError(t, ImportKeyUsageArchive(ctx, "second", payload))
				require.NoError(t, store.CorrectCost(ctx, channel.Id, entries[2].Event.ID, 1.5))
				fresh, err := SatelliteRoutingTotals(ctx, now+300001)
				require.NoError(t, err)
				assert.Equal(t, keyusage.RoutingTotal{Attempts: 4, Tokens: 128, Unknown: 3, CostUSD: 1.5}, fresh.Channels[channel.Id][base.KeyIdentity])
				late.Revision, late.InputTokens = 2, 130
				payload.Snapshots = []keyusage.ArchiveSnapshot{archiveSnapshot(t, late)}
				require.NoError(t, ImportKeyUsageArchive(ctx, "second", payload))
				latest, err := SatelliteRoutingTotals(ctx, now+300002)
				require.NoError(t, err)
				assert.Equal(t, keyusage.RoutingTotal{Attempts: 4, Tokens: 178, Unknown: 3, CostUSD: 1.5}, latest.Channels[channel.Id][base.KeyIdentity])
				// Both an empty interior hour and an existing cost changed. The
				// edges now include the next millisecond at each end.
				for _, step := range []int64{300, 3600} {
					for range 2 {
						refreshed, err := store.SatelliteUsageBuckets(ctx, channel.Id, cutoff-1, now+90001, step)
						require.NoError(t, err)
						var attempts, inputs, unknown int64
						var cost float64
						for _, b := range refreshed {
							attempts += b.RequestCount
							inputs += b.InputTokens
							unknown += b.UnknownCostRequests
							if b.CostUSD != nil {
								cost += *b.CostUSD
							}
						}
						assert.EqualValues(t, 6, attempts)
						assert.EqualValues(t, 161, inputs)
						assert.EqualValues(t, 5, unknown)
						assert.Equal(t, 1.5, cost)
					}
				}
			})

			t.Run("revision replay and authoritative corrections", func(t *testing.T) {
				one, two, three, four := 1.0, 2.0, 3.0, 4.0
				event := base
				event.CostUSD, event.CostActual = &one, true
				payload := KeyUsageArchivePayload{Operation: "archive", ChannelID: 2, Snapshots: []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}}
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", payload))
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", payload))
				event.Revision, event.CostUSD = 2, &two
				newer := payload
				newer.Snapshots = []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", newer), "CorrectCost between archive and Redis CAS must update actual A to B")
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", payload), "old delivery replay cannot restore A")
				var row KeyUsageArchive
				require.NoError(t, db.Where("channel_id = ?", 2).Take(&row).Error)
				require.NotNil(t, row.CostUSD)
				assert.Equal(t, two, *row.CostUSD)
				event.CostUSD = &three
				conflicting := payload
				conflicting.Snapshots = []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}
				assert.ErrorIs(t, ImportKeyUsageArchive(ctx, "archive-us", conflicting), keyusage.ErrConflict)
				assert.ErrorIs(t, ImportKeyUsageArchive(ctx, "other-node", newer), keyusage.ErrConflict)
				newAttempt := event
				newAttempt.ID = "rollback-first"
				badIdentity := event
				badIdentity.KeyIdentity = strings.Repeat("b", 64)
				assert.ErrorIs(t, ImportKeyUsageArchive(ctx, "archive-us", KeyUsageArchivePayload{Operation: "archive", ChannelID: 2, Snapshots: []keyusage.ArchiveSnapshot{archiveSnapshot(t, newAttempt), archiveSnapshot(t, badIdentity)}}), keyusage.ErrConflict)
				var rolledBack int64
				require.NoError(t, db.Model(&KeyUsageArchive{}).Where("reservation_id = ?", newAttempt.ID).Count(&rolledBack).Error)
				assert.Zero(t, rolledBack, "a rejected batch must not acknowledge its partial insert")
				require.NoError(t, store.CorrectCost(ctx, 2, event.ID, four))
				event.Revision = 3
				conflicting.Snapshots = []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", conflicting))
				require.NoError(t, db.First(&row, row.ID).Error)
				assert.Equal(t, four, *row.CostUSD, "durable invoice correction survives a newer source replay")
				assert.True(t, row.CostReconciled)
				assert.EqualValues(t, 3, row.Revision)
				assert.ErrorIs(t, store.CorrectCost(ctx, 2, "not-arrived", 0), keyusage.ErrUnavailable)
				page, err := store.Query(ctx, 2, started-1, started+1, keyusage.Cursor{}, 10)
				require.NoError(t, err)
				assert.Empty(t, page.Events, "primary report must not silently mix satellite cold history with local Redis")
			})

			t.Run("mixed replay across insert batches and recent reporting", func(t *testing.T) {
				now := time.Now().UnixMilli()
				events := make([]keyusage.ArchiveSnapshot, 52)
				for i := range events {
					event := base
					event.ID = fmt.Sprintf("new-archive-%02d", i)
					event.StartedAt = now - int64(i)*1000
					event.CostUSD = common.GetPointer(0.25)
					events[i] = archiveSnapshot(t, event)
				}
				page := KeyUsageArchivePayload{Operation: "archive", ChannelID: 8, Snapshots: events}
				partial := page
				partial.Snapshots = events[16:22]
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", partial))
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", page))
				require.NoError(t, ImportKeyUsageArchive(ctx, "archive-us", page))
				buckets, err := store.SatelliteUsageBuckets(ctx, 8, now-51_000, now, 3600)
				require.NoError(t, err)
				var count, tokens, estimates int64
				for _, b := range buckets {
					count += b.RequestCount
					tokens += b.InputTokens + b.OutputTokens
					estimates += b.EstimatedCostRequests
					require.NotNil(t, b.CostUSD)
					assert.Equal(t, float64(b.RequestCount)/4, *b.CostUSD)
				}
				assert.EqualValues(t, 51, count, "exclusive start, inclusive end, retries counted once")
				assert.EqualValues(t, 5100, tokens)
				assert.Equal(t, count, estimates)
				assert.ErrorIs(t, ImportKeyUsageArchive(ctx, "wrong-node", page), keyusage.ErrConflict)
			})

			t.Run("released late finish and stable tuple pagination", func(t *testing.T) {
				for _, id := range []string{"z", "A", "a"} {
					event := base
					event.ID, event.Status, event.InputTokens, event.OutputTokens = id, "released", 0, 0
					require.NoError(t, ImportKeyUsageArchive(ctx, "primary", KeyUsageArchivePayload{Operation: "archive", ChannelID: 3, Snapshots: []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}}))
				}
				res := &keyusage.Reservation{ChannelID: 3, ID: "A", KeyIdentity: base.KeyIdentity, StartedAt: started / 1000}
				zero := 0.0
				observation := &keyusage.Observation{InputTokens: 11, OutputTokens: 7, CostUSD: &zero, CostActual: true}
				require.NoError(t, store.Finish(ctx, res, observation))
				require.NoError(t, store.Finish(ctx, res, &keyusage.Observation{InputTokens: 999}))
				stale := base
				stale.ID, stale.Status, stale.InputTokens, stale.OutputTokens, stale.Revision = "A", "released", 0, 0, 2
				require.NoError(t, ImportKeyUsageArchive(ctx, "primary", KeyUsageArchivePayload{Operation: "archive", ChannelID: 3, Snapshots: []keyusage.ArchiveSnapshot{archiveSnapshot(t, stale)}}))
				cursor := keyusage.Cursor{}
				var ids []string
				for range 3 {
					page, err := store.Query(ctx, 3, started-1, started, cursor, 1)
					require.NoError(t, err)
					require.Len(t, page.Events, 1)
					ids = append(ids, page.Events[0].ID)
					cursor = page.Next
					assert.Equal(t, started, page.ObservedSince)
					if page.Events[0].ID == "A" {
						assert.EqualValues(t, 11, page.Events[0].InputTokens)
						assert.EqualValues(t, 7, page.Events[0].OutputTokens)
						require.NotNil(t, page.Events[0].CostUSD)
						assert.Zero(t, *page.Events[0].CostUSD)
					} else {
						assert.Nil(t, page.Events[0].CostUSD, "unknown is not a zero charge")
					}
				}
				assert.Equal(t, []string{"A", "a", "z"}, ids)
				page, err := store.Query(ctx, 3, started-1, started, cursor, 1)
				require.NoError(t, err)
				assert.True(t, page.Done)
				assert.Equal(t, cursor, page.Next)
				assert.Empty(t, page.Events)
				actualB := 9.0
				stale.Revision, stale.CostUSD, stale.CostActual = 3, &actualB, true
				require.NoError(t, ImportKeyUsageArchive(ctx, "primary", KeyUsageArchivePayload{Operation: "archive", ChannelID: 3, Snapshots: []keyusage.ArchiveSnapshot{archiveSnapshot(t, stale)}}))
				var reconciled KeyUsageArchive
				require.NoError(t, db.Where("channel_id = ? AND reservation_id = ?", 3, "A").Take(&reconciled).Error)
				assert.EqualValues(t, 11, reconciled.InputTokens)
				assert.EqualValues(t, 7, reconciled.OutputTokens)
				require.NotNil(t, reconciled.CostUSD)
				assert.Equal(t, actualB, *reconciled.CostUSD, "newer supplier actual cost can correct a late Finish")
				assert.True(t, reconciled.FinishReconciled)
				assert.False(t, reconciled.CostReconciled)
				bad := *res
				bad.KeyIdentity = strings.Repeat("b", 64)
				assert.ErrorIs(t, store.Finish(ctx, &bad, observation), keyusage.ErrConflict)
			})

			t.Run("retention protects only live invoice repairs", func(t *testing.T) {
				require.NoError(t, db.AutoMigrate(&Sub2APIBill{}))
				sub2APIStorageDB.Store(db)
				for _, channel := range []int{41, 42, 43} {
					event := base
					event.ID, event.StartedAt = fmt.Sprintf("old-%d", channel), time.Now().Add(-31*24*time.Hour).UnixMilli()
					require.NoError(t, ImportKeyUsageArchive(ctx, "primary", KeyUsageArchivePayload{Operation: "archive", ChannelID: channel, Snapshots: []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}}))
				}
				require.NoError(t, db.Create(&[]Sub2APIBill{
					{MatchID: "active-repair", ChannelID: 41, CreatedAt: time.Now().Unix(), NextSyncAt: time.Now().Unix()},
					{MatchID: "expired-repair", ChannelID: 42, CreatedAt: time.Now().Add(-31 * 24 * time.Hour).Unix(), NextSyncAt: 1},
				}).Error)
				deleted, err := PruneKeyUsageArchive(ctx, 1)
				require.NoError(t, err)
				assert.Equal(t, 1, deleted)
				deleted, err = PruneKeyUsageArchive(ctx, 256)
				require.NoError(t, err)
				assert.Equal(t, 1, deleted)
				var remaining []int
				require.NoError(t, db.Model(&KeyUsageArchive{}).Where("channel_id >= ?", 41).Pluck("channel_id", &remaining).Error)
				assert.Equal(t, []int{41}, remaining)
			})

			t.Run("separate log database bounded durable delivery", func(t *testing.T) {
				var dialector gorm.Dialector
				switch dialect {
				case "sqlite":
					dialector = sqlite.Open(filepath.Join(t.TempDir(), "archive-log.db"))
				case "mysql":
					dsn := os.Getenv("TEST_MYSQL_LOG_DSN")
					if dsn == "" {
						t.Skip("TEST_MYSQL_LOG_DSN is not configured")
					}
					dialector = mysql.Open(dsn)
				case "postgres":
					dsn := os.Getenv("TEST_POSTGRES_LOG_DSN")
					if dsn == "" {
						t.Skip("TEST_POSTGRES_LOG_DSN is not configured")
					}
					dialector = postgres.Open(dsn)
				}
				logDB, err := gorm.Open(dialector, &gorm.Config{NamingStrategy: schema.NamingStrategy{TablePrefix: "archive_split_"}})
				require.NoError(t, err)
				logSQL, err := logDB.DB()
				require.NoError(t, err)
				logSQL.SetMaxOpenConns(1)
				LOG_DB = logDB
				t.Cleanup(func() {
					require.NoError(t, logDB.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &KeyUsageArchive{}))
					require.NoError(t, logSQL.Close())
					LOG_DB = db
				})
				require.NoError(t, logDB.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &KeyUsageArchive{}))
				t.Setenv("SATELLITE_ROLE", "satellite")
				require.NoError(t, MigrateKeyUsageArchive(logDB))
				assert.False(t, logDB.Migrator().HasTable(&KeyUsageArchive{}))
				assert.False(t, logDB.Migrator().HasTable(&KeyUsageBucketVersion{}))
				require.NoError(t, MigrateSatelliteLogSync())
				require.NoError(t, MigrateSatelliteLogSync())
				_, err = store.Query(ctx, 2, started-1, started+1, keyusage.Cursor{}, 10)
				assert.ErrorIs(t, err, keyusage.ErrUnavailable)
				assert.ErrorIs(t, store.CorrectCost(ctx, 2, "unknown", 0), keyusage.ErrUnavailable)
				res := &keyusage.Reservation{ChannelID: 5, ID: "late", KeyIdentity: base.KeyIdentity, StartedAt: started / 1000}
				require.NoError(t, store.Finish(ctx, res, &keyusage.Observation{InputTokens: 5}))
				event := base
				event.ID = "late"
				snapshots := []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}
				require.NoError(t, QueueKeyUsageArchive(ctx, 5, snapshots))
				require.NoError(t, QueueKeyUsageArchive(ctx, 5, snapshots))
				events, err := PendingSatelliteLogEvents(ctx, 64, 1<<20, "key_usage")
				require.NoError(t, err)
				require.Len(t, events, 2)
				payload, err := DecodeKeyUsageArchiveEvent(events[0])
				require.NoError(t, err)
				assert.Equal(t, "archive", payload.Operation, "a missing late settlement never blocks its archive baseline")
				t.Setenv("SATELLITE_ROLE", "")
				require.NoError(t, ImportSatelliteLogEvent(ctx, "archive-us", events[0]))
				require.NoError(t, ImportSatelliteLogEvent(ctx, "archive-us", events[1]))
				require.NoError(t, ImportSatelliteLogEvent(ctx, "archive-us", events[0]))
				assert.Error(t, ImportSatelliteLogEvent(ctx, "primary", events[0]))
				assert.Error(t, ImportSatelliteLogEvent(ctx, "PRIMARY", events[0]))
				assert.Error(t, ImportKeyUsageArchive(ctx, "Primary", payload))
				altered := events[0]
				altered.Payload = append(append([]byte{}, altered.Payload...), ' ')
				assert.ErrorIs(t, AcknowledgeKeyUsageArchiveEvent(ctx, altered), keyusage.ErrConflict)
				require.NoError(t, AcknowledgeKeyUsageArchiveEvent(ctx, events[0]))
				require.NoError(t, AcknowledgeKeyUsageArchiveEvent(ctx, events[0]))
				require.NoError(t, AcknowledgeKeyUsageArchiveEvent(ctx, events[1]))
				t.Setenv("SATELLITE_ROLE", "satellite")
				t.Setenv("SATELLITE_NODE_ID", "PRIMARY")
				assert.ErrorIs(t, QueueKeyUsageArchive(ctx, 5, snapshots), keyusage.ErrConflict)
				t.Setenv("SATELLITE_NODE_ID", "archive-us")
				for i := range 48 {
					event.ID = fmt.Sprintf("queued-%d", i)
					require.NoError(t, QueueKeyUsageArchive(ctx, 5, []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}))
				}
				event.ID = "queue-full"
				assert.ErrorIs(t, QueueKeyUsageArchive(ctx, 5, []keyusage.ArchiveSnapshot{archiveSnapshot(t, event)}), keyusage.ErrLimit)
				for i := range 16 {
					res.ID = fmt.Sprintf("unarrived-%d", i)
					require.NoError(t, store.Finish(ctx, res, &keyusage.Observation{InputTokens: 1}), "archive backlog reserves settlement capacity")
				}
				res.ID = "unarrived-full"
				assert.ErrorIs(t, store.Finish(ctx, res, &keyusage.Observation{InputTokens: 1}), keyusage.ErrLimit)
				pending, err := PendingSatelliteLogEvents(ctx, 4, 1<<20, "key_usage")
				require.NoError(t, err)
				require.Len(t, pending, 4)
				operations := make(map[string]int)
				for _, delivery := range pending {
					decoded, err := DecodeKeyUsageArchiveEvent(delivery)
					require.NoError(t, err)
					operations[decoded.Operation]++
				}
				assert.Equal(t, map[string]int{"archive": 3, "finish": 1}, operations, "both queue classes advance under sustained backlog")
				pending, err = PendingSatelliteLogEvents(ctx, 20, 1<<20, "key_usage")
				require.NoError(t, err)
				require.Len(t, pending, 20)
				var settlements []string
				archiveCount := 0
				for _, delivery := range pending {
					decoded, err := DecodeKeyUsageArchiveEvent(delivery)
					require.NoError(t, err)
					if decoded.Operation == "finish" {
						settlements = append(settlements, decoded.Reservation.ID)
					} else {
						archiveCount++
					}
				}
				assert.Equal(t, 4, archiveCount)
				require.Len(t, settlements, 16)
				assert.Equal(t, "unarrived-0", settlements[0])
				assert.Equal(t, "unarrived-15", settlements[15], "an older missing baseline cannot prevent delivery of later settlements")
				res.StartedAt = time.Now().Add(-31 * 24 * time.Hour).Unix()
				assert.ErrorIs(t, store.Finish(ctx, res, &keyusage.Observation{InputTokens: 1}), keyusage.ErrNotFound)
			})
		})
	}
}
