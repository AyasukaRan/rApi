package controller

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/middleware"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

func TestRequestOriginsDatabaseMatrix(t *testing.T) {
	gin.SetMode(gin.TestMode)
	previousMaster := common.IsMasterNode
	common.IsMasterNode = true
	t.Cleanup(func() { common.IsMasterNode = previousMaster })
	for _, tc := range []struct {
		kind, env string
		typ       common.DatabaseType
	}{
		{"sqlite", "", common.DatabaseTypeSQLite},
		{"mysql", "AUDIT_MYSQL_DSN", common.DatabaseTypeMySQL},
		{"postgres", "AUDIT_POSTGRES_DSN", common.DatabaseTypePostgreSQL},
		{"clickhouse", "AUDIT_CLICKHOUSE_DSN", common.DatabaseTypeClickHouse},
	} {
		t.Run(tc.kind, func(t *testing.T) {
			dsn := os.Getenv(tc.env)
			if tc.env != "" && dsn == "" {
				t.Skip(tc.env + " is not configured")
			}
			db, isolatedDSN := newAuditTestDatabase(t, tc.kind, dsn)
			mainDB, mainType := db, tc.typ
			if tc.kind == "clickhouse" {
				mainDB, _ = newAuditTestDatabase(t, "sqlite", "")
				mainType = common.DatabaseTypeSQLite
			}
			useLogExportDatabases(t, mainDB, db, mainType, tc.typ)
			require.NoError(t, mainDB.AutoMigrate(&model.User{}, &model.Option{}, &model.SystemTask{}))
			if tc.kind == "clickhouse" {
				t.Setenv("LOG_SQL_DSN", isolatedDSN)
				require.NoError(t, model.InitLogDB())
			} else {
				require.NoError(t, db.AutoMigrate(&model.Log{}))
			}
			require.True(t, model.LOG_DB.Migrator().HasColumn(&model.Log{}, "ingress_host"))
			// Reproduce the released schema, then preserve its rows through the
			// nullable-column upgrade instead of recreating a fresh fixture.
			require.NoError(t, model.LOG_DB.Migrator().DropColumn(&model.Log{}, "ingress_host"))
			if tc.kind == "postgres" {
				for range 2 {
					require.NoError(t, model.MigrateLogFilterIndexes())
				}
				require.NoError(t, db.Exec("DROP FUNCTION new_api_log_ingress_host_v1(text)").Error)
			}
			oldOptions := common.OptionMap
			oldLocations := operation_setting.RequestIngressHostLocationIPsJSONString()
			oldTopology := operation_setting.RequestOriginTopologyJSONString()
			common.OptionMap = make(map[string]string)
			t.Cleanup(func() {
				common.OptionMap = oldOptions
				require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(oldLocations))
				require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(oldTopology))
			})
			const optionKey = operation_setting.RequestIngressHostLocationIPsOptionKey
			require.NoError(t, model.UpdateOption(optionKey, `{" US2.Example.Test. ":" 1.1.1.1 "}`))
			assert.Equal(t, "1.1.1.1", operation_setting.RequestIngressHostLocationIP("us2.example.test"))
			var saved model.Option
			require.NoError(t, mainDB.First(&saved, model.Option{Key: optionKey}).Error)
			require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(`{}`))
			require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(saved.Value))
			assert.Equal(t, "1.1.1.1", operation_setting.RequestIngressHostLocationIP("us2.example.test"))
			require.Error(t, model.UpdateOption(optionKey, `{"us2.example.test":"127.0.0.1"}`))
			cancelled, stop := context.WithCancel(context.Background())
			stop()
			model.DB = mainDB.WithContext(cancelled)
			err := model.UpdateOption(optionKey, `{}`)
			model.DB = mainDB
			require.Error(t, err)
			assert.Equal(t, "1.1.1.1", operation_setting.RequestIngressHostLocationIP("us2.example.test"))
			const topologyKey = operation_setting.RequestOriginTopologyOptionKey
			require.NoError(t, model.UpdateOption(topologyKey, requestOriginTopologyFixture))
			canonical := operation_setting.RequestOriginTopologyJSONString()
			saved = model.Option{}
			require.NoError(t, mainDB.First(&saved, model.Option{Key: topologyKey}).Error)
			assert.JSONEq(t, canonical, saved.Value, "persist the same canonical configuration returned to clients")
			for range 2 {
				require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(`{"nodes":[],"edges":[]}`))
				require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(saved.Value))
				assert.Equal(t, canonical, operation_setting.RequestOriginTopologyJSONString())
			}
			require.Error(t, model.UpdateOptionsBulk(map[string]string{topologyKey: `{"nodes":[],"edges":[{}]}`, "topology-unrelated": "must-not-save"}))
			var unrelated int64
			require.NoError(t, mainDB.Model(&model.Option{}).Where(&model.Option{Key: "topology-unrelated"}).Count(&unrelated).Error)
			assert.Zero(t, unrelated)
			model.DB = mainDB.WithContext(cancelled)
			err = model.UpdateOption(topologyKey, `{"nodes":[],"edges":[]}`)
			model.DB = mainDB
			require.Error(t, err)
			assert.Equal(t, canonical, operation_setting.RequestOriginTopologyJSONString(), "a failed save must not publish an empty map")
			t.Run("satellite accepts replicated data but cannot write", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "satellite")
				require.Error(t, model.UpdateOption(topologyKey, `{"nodes":[],"edges":[]}`))
				require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(saved.Value))
				assert.Equal(t, canonical, operation_setting.RequestOriginTopologyJSONString())
			})
			versionSQL := "SELECT version()"
			if tc.kind == "sqlite" {
				versionSQL = "SELECT sqlite_version()"
			}
			var version string
			require.NoError(t, model.LOG_DB.Raw(versionSQL).Scan(&version).Error)
			t.Logf("log database: %s %s", tc.kind, version)
			require.NoError(t, mainDB.Create(&model.User{Id: 1, Username: "alice", AffCode: "geo-alice"}).Error)
			require.NoError(t, mainDB.Create(&model.User{Id: 2, Username: "bob", AffCode: "geo-bob"}).Error)
			now := time.Now().Unix()
			rows := []model.Log{
				{Id: 101, UserId: 1, Username: "alice", Ip: "8.8.8.8", CreatedAt: now - 20, RequestId: "alice-success", Type: model.LogTypeConsume, Other: `{"root_info":{"ingress_host":"US2.Example.Test.","node_name":"home"},"admin_info":{"ingress_host":"ignored.example.test","node_name":"ignored"},"request_body":"private prompt"}`},
				{Id: 102, UserId: 2, Username: "bob", Ip: "1.1.1.1", CreatedAt: now - 15, RequestId: "bob-success", Type: model.LogTypeConsume, Other: `{"admin_info":{"ingress_host":"8.8.4.4:8079","node_name":"ran-us2b"}}`},
				{Id: 103, UserId: 1, Username: "alice", Ip: "192.168.1.1", CreatedAt: now - 10, RequestId: "alice-error", Type: model.LogTypeError, Other: `{"root_info":`},
				{Id: 104, UserId: 1, Username: "alice", CreatedAt: now - 10, Type: model.LogTypeManage},
				{Id: 105, UserId: 1, Username: "alice", CreatedAt: now - 10, Type: model.LogTypeTestConsume},
				{Id: 106, UserId: 1, Username: "alice", CreatedAt: now - 10, Type: model.LogTypeConsume, TokenName: "模型测试", Content: "模型测试"},
				{Id: 107, UserId: 1, Username: "alice", CreatedAt: now - 10000, Type: model.LogTypeConsume},
			}
			for i := range rows {
				require.NoError(t, model.LOG_DB.Session(&gorm.Session{SkipHooks: true}).Omit("IngressHost").Create(&rows[i]).Error)
			}
			for range 2 {
				if tc.kind == "clickhouse" {
					require.NoError(t, model.InitLogDB())
				} else {
					require.NoError(t, db.AutoMigrate(&model.Log{}))
				}
			}
			if tc.kind == "postgres" {
				var before string
				var indexesBefore, indexesAfter []struct {
					Name       string
					Definition string
				}
				require.NoError(t, db.Raw("SELECT indexname AS name, indexdef AS definition FROM pg_indexes WHERE tablename = 'logs' ORDER BY indexname").Scan(&indexesBefore).Error)
				require.NoError(t, db.Raw("SELECT pg_get_functiondef('new_api_log_text_v1(text,text)'::regprocedure)").Scan(&before).Error)
				for range 2 {
					require.NoError(t, model.MigrateLogFilterIndexes())
				}
				var after string
				require.NoError(t, db.Raw("SELECT pg_get_functiondef('new_api_log_text_v1(text,text)'::regprocedure)").Scan(&after).Error)
				assert.Equal(t, before, after, "the old safe field extractor must retain its semantics")
				require.NoError(t, db.Raw("SELECT indexname AS name, indexdef AS definition FROM pg_indexes WHERE tablename = 'logs' ORDER BY indexname").Scan(&indexesAfter).Error)
				assert.Equal(t, indexesBefore, indexesAfter, "adding the narrow extractor must preserve the existing indexes")
			}
			query := fmt.Sprintf("start_timestamp=%d&end_timestamp=%d", now-100, now)
			self := callLogHandler(t, GetUserRequestOrigins, 1, common.RoleCommonUser, query+"&username=bob&user_id=2")[0]
			require.Equal(t, true, self["success"])
			data := self["data"].(map[string]any)
			assert.EqualValues(t, 2, data["total"])
			assert.EqualValues(t, 1, data["private"])
			assert.Equal(t, false, data["truncated"])
			assert.NotEmpty(t, data["cursor"])
			encoded, err := common.Marshal(data)
			require.NoError(t, err)
			assert.NotContains(t, string(encoded), "8.8.8.8")
			assert.NotContains(t, string(encoded), "192.168.1.1")
			assert.NotContains(t, string(encoded), "alice")
			assert.NotContains(t, string(encoded), "example.test")
			assert.NotContains(t, string(encoded), "node_id")
			assert.Empty(t, data["destinations"])
			assert.Empty(t, data["routes"])
			all := callLogHandler(t, GetAllRequestOrigins, 3, common.RoleAdminUser, query)[0]
			assert.EqualValues(t, 3, all["data"].(map[string]any)["total"])
			assert.Len(t, all["data"].(map[string]any)["destinations"], 2)
			adminSelf := callLogHandler(t, GetUserRequestOrigins, 1, common.RoleAdminUser, query)[0]
			assert.Len(t, adminSelf["data"].(map[string]any)["destinations"], 1)
			filtered := callLogHandler(t, GetAllRequestOrigins, 3, common.RoleAdminUser, query+"&username=alice")[0]
			assert.EqualValues(t, 2, filtered["data"].(map[string]any)["total"])
			refs := []model.LiveLogRef{
				{ID: 101, UserID: 1, CreatedAt: rows[0].CreatedAt, RequestID: rows[0].RequestId},
				{ID: 102, UserID: 2, CreatedAt: rows[1].CreatedAt, RequestID: rows[1].RequestId},
				{ID: 101, UserID: 1, CreatedAt: rows[0].CreatedAt, RequestID: rows[0].RequestId},
			}
			changed, truncated, err := model.GetRequestOriginRows(context.Background(), model.LogFilter{StartTimestamp: now - 100, Username: "bob"}, 1, refs, true)
			require.NoError(t, err)
			assert.False(t, truncated)
			require.Len(t, changed, 1)
			assert.Equal(t, "alice-success", changed[0].RequestId)
			assert.Equal(t, "US2.Example.Test.", changed[0].IngressHost)
			assert.Equal(t, "home", changed[0].NodeName, "the recorded processor takes precedence over legacy metadata")
			allRows, _, err := model.GetRequestOriginRows(context.Background(), model.LogFilter{StartTimestamp: now - 100}, 0, nil, true)
			require.NoError(t, err)
			observedNodes := make(map[int]string)
			for _, row := range allRows {
				observedNodes[row.Id] = row.NodeName
			}
			assert.Equal(t, map[int]string{101: "home", 102: "ran-us2b", 103: ""}, observedNodes, "malformed JSON does not break the snapshot or invent a processor")
			if tc.kind == "postgres" {
				// Preloaded processor metadata cannot select which rows are visible.
				filter := model.LogFilter{StartTimestamp: now - 100, Username: "bob"}
				bob, _, err := model.GetRequestOriginRows(t.Context(), filter, 0, nil, true)
				require.NoError(t, err)
				require.Len(t, bob, 1)
				assert.Equal(t, "ran-us2b", bob[0].NodeName)
				updated := `{"root_info":{"ingress_host":"8.8.4.4:8079","node_name":"new-node"}}`
				require.NoError(t, db.Model(&model.Log{}).Where("id = ?", 102).UpdateColumn("other", updated).Error)
				bob, _, err = model.GetRequestOriginRows(t.Context(), filter, 0, nil, true)
				require.NoError(t, err)
				require.Len(t, bob, 1)
				assert.Equal(t, "new-node", bob[0].NodeName)
				plain, _, err := model.GetRequestOriginRows(t.Context(), filter, 2, nil, false)
				require.NoError(t, err)
				require.Len(t, plain, 1)
				assert.Empty(t, plain[0].NodeName)
				assert.Empty(t, plain[0].IngressHost)
				require.NoError(t, db.Model(&model.Log{}).Where("id = ?", 102).UpdateColumn("other", rows[1].Other).Error)
			}
			ordinary, _, err := model.GetRequestOriginRows(context.Background(), model.LogFilter{StartTimestamp: now - 100}, 1, refs, false)
			require.NoError(t, err)
			require.Len(t, ordinary, 1)
			assert.Empty(t, ordinary[0].IngressHost)
			assert.Empty(t, ordinary[0].NodeName, "ordinary user projections do not select processing-node metadata")
			for i, metadata := range []string{
				`{"root_info":{"ingress_host":123,"node_name":123},"admin_info":{"ingress_host":"1.1.1.1","node_name":"legacy"}}`,
				`{"root_info":{"ingress_host":null,"node_name":null},"admin_info":{"ingress_host":["must not escape"],"node_name":["must not escape"]}}`,
				`{"root_info":{"ingress_host":"us2.ex\u0061mple.test","node_name":" RAN-US2 "}}`,
				`{"ROOT_INFO":{"ingress_host":"wrong.example","node_name":"wrong"},"root_info":{"Ingress_Host":"wrong.example","Node_Name":"wrong"},"admin_info":{"ingress_host":"fallback.example","node_name":"fallback"}}`,
				`{"root_info":[],"admin_info":{"ingress_host":"fallback.example","node_name":"legacy"}}`,
				`{"root_info":{"ingress_host":"first.example","ingress_host":"last.example","node_name":""},"admin_info":{"node_name":"fallback"}}`,
				`{"root_info":{"ingress_host":"` + strings.Repeat("x", 300) + `","node_name":"ran-us2b"}}`,
			} {
				untrusted := "not-from-stored-metadata.example"
				row := model.Log{Id: 110 + i, UserId: 1, CreatedAt: now - 1000, RequestId: fmt.Sprintf("metadata-%d", i), Type: model.LogTypeConsume, Other: metadata, IngressHost: &untrusted}
				require.NoError(t, model.LOG_DB.Create(&row).Error)
				want := []string{"1.1.1.1", "", "us2.example.test", "fallback.example", "fallback.example", "last.example", strings.Repeat("x", 300)}[i]
				require.NotNil(t, row.IngressHost)
				assert.Equal(t, want, *row.IngressHost)
				var stored model.Log
				require.NoError(t, model.LOG_DB.Where("id = ? AND request_id = ?", row.Id, row.RequestId).First(&stored).Error)
				require.NotNil(t, stored.IngressHost)
				assert.Equal(t, want, *stored.IngressHost)
				wire, err := common.Marshal(stored)
				require.NoError(t, err)
				var wireFields map[string]common.RawMessage
				require.NoError(t, common.Unmarshal(wire, &wireFields))
				assert.NotContains(t, wireFields, "ingress_host", "the derived column is not a new public or satellite wire field")
				projected, _, err := model.GetRequestOriginRows(context.Background(), model.LogFilter{StartTimestamp: now - 2000}, 1, []model.LiveLogRef{{ID: row.Id, UserID: 1, CreatedAt: row.CreatedAt, RequestID: row.RequestId}}, true)
				require.NoError(t, err)
				require.Len(t, projected, 1)
				assert.Equal(t, want, projected[0].IngressHost)
				assert.Equal(t, []string{"legacy", "", "RAN-US2", "fallback", "legacy", "fallback", "ran-us2b"}[i], projected[0].NodeName)
			}
			var legacyBefore []model.Log
			require.NoError(t, model.LOG_DB.Where("id BETWEEN 101 AND 107").Order("id").Find(&legacyBefore).Error)
			cancelled, stop = context.WithCancel(context.Background())
			stop()
			count, cursor, err := model.BackfillRequestOriginIngressHosts(cancelled, 0, 0, nil, 2)
			require.Error(t, err)
			assert.Zero(t, count)
			assert.Nil(t, cursor)
			count, cursor, err = model.BackfillRequestOriginIngressHosts(context.Background(), now-100, now, nil, 1)
			require.NoError(t, err)
			require.Equal(t, 1, count)
			require.NotNil(t, cursor)
			// Restart after a committed batch: NULL rows resume; completed empty
			// values must not be mistaken for work that still needs projection.
			cursor = nil
			for {
				count, cursor, err = model.BackfillRequestOriginIngressHosts(context.Background(), 0, 0, cursor, 2)
				require.NoError(t, err)
				if count == 0 {
					break
				}
			}
			var legacyAfter []model.Log
			require.NoError(t, model.LOG_DB.Where("id BETWEEN 101 AND 107").Order("id").Find(&legacyAfter).Error)
			require.Len(t, legacyAfter, len(legacyBefore))
			for i := range legacyAfter {
				if slices.Contains([]int{model.LogTypeConsume, model.LogTypeError}, legacyAfter[i].Type) {
					require.NotNil(t, legacyAfter[i].IngressHost)
				} else {
					assert.Nil(t, legacyAfter[i].IngressHost, "non-model rows do not keep the worker running")
				}
				legacyAfter[i].IngressHost = nil
				assert.Equal(t, legacyBefore[i], legacyAfter[i], "backfill may change only the private Host projection")
			}
			count, _, err = model.BackfillRequestOriginIngressHosts(context.Background(), 0, 0, nil, 2)
			require.NoError(t, err)
			assert.Zero(t, count)
			allProjected := callLogHandler(t, GetAllRequestOrigins, 3, common.RoleAdminUser, query)[0]
			assert.Equal(t, all["data"].(map[string]any)["total"], allProjected["data"].(map[string]any)["total"])
			assert.Equal(t, all["data"].(map[string]any)["destinations"], allProjected["data"].(map[string]any)["destinations"])
			if tc.kind != "clickhouse" {
				require.NoError(t, model.MigrateSatelliteLogSync())
				payload, err := common.Marshal(model.Log{Id: 912, UserId: 1, Type: model.LogTypeError, CreatedAt: now - 1000, RequestId: "satellite-host-projection", Other: `{"root_info":{"ingress_host":"satellite.example"}}`})
				require.NoError(t, err)
				event := model.SatelliteLogEvent{ID: 1, SourceID: "912", Kind: "log", Payload: payload}
				for range 2 {
					require.NoError(t, model.ImportSatelliteLogEvent(context.Background(), "satellite-origin", event))
				}
				var imported []model.Log
				require.NoError(t, model.LOG_DB.Where("request_id = ?", "satellite-host-projection").Find(&imported).Error)
				require.Len(t, imported, 1)
				require.NotNil(t, imported[0].IngressHost)
				assert.Equal(t, "satellite.example", *imported[0].IngressHost)
			}
			if tc.kind == "clickhouse" {
				var pending int64
				require.NoError(t, model.LOG_DB.Raw("SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 'logs' AND is_done = 0").Scan(&pending).Error)
				assert.Zero(t, pending, "completed backfill batches must not leave server-side mutations running")
			}
			require.NoError(t, model.UpdateOption(optionKey, `{}`))
			assert.Empty(t, operation_setting.RequestIngressHostLocationIP("us2.example.test"))
		})
	}
}

func TestRequestOriginsAccessAndParameters(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name    string
		handler gin.HandlerFunc
		id      int
		role    int
		query   string
		status  int
	}{
		{"anonymous self", GetUserRequestOrigins, 0, 0, "", http.StatusForbidden},
		{"unprivileged all", GetAllRequestOrigins, 1, common.RoleCommonUser, "", http.StatusForbidden},
		{"unprivileged all stream", StreamAllRequestOrigins, 1, common.RoleCommonUser, "", http.StatusForbidden},
		{"malformed start", GetUserRequestOrigins, 1, common.RoleCommonUser, "start_timestamp=invalid", http.StatusBadRequest},
		{"reversed range", GetUserRequestOrigins, 1, common.RoleCommonUser, "start_timestamp=100&end_timestamp=99", http.StatusBadRequest},
		{"negative end", StreamUserRequestOrigins, 1, common.RoleCommonUser, "end_timestamp=-1", http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			ctx, _ := gin.CreateTestContext(recorder)
			ctx.Request = httptest.NewRequest(http.MethodGet, "/api/data/origins?"+tc.query, nil)
			ctx.Set("id", tc.id)
			ctx.Set("role", tc.role)
			tc.handler(ctx)
			assert.Equal(t, tc.status, recorder.Code)
			assert.NotContains(t, recorder.Body.String(), "event:")
		})
	}
	t.Run("expired stream cursor requests a snapshot without replaying logs", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		ctx, _ := gin.CreateTestContext(recorder)
		ctx.Request = httptest.NewRequest(http.MethodGet, "/api/data/origins/self/stream?cursor=expired", nil)
		ctx.Set("id", 1)
		ctx.Set("role", common.RoleCommonUser)
		StreamUserRequestOrigins(ctx)
		assert.Equal(t, http.StatusOK, recorder.Code)
		assert.Contains(t, recorder.Body.String(), "event: ready")
		assert.Contains(t, recorder.Body.String(), "event: reset")
		assert.NotContains(t, recorder.Body.String(), "event: origins")
	})
}

func TestRequestOriginsGeoIP(t *testing.T) {
	missing := common.NewGeoIPResolver(filepath.Join(t.TempDir(), "absent.mmdb"))
	t.Cleanup(func() { require.NoError(t, missing.Close()) })
	available, updatedAt := missing.Status()
	assert.False(t, available)
	assert.Zero(t, updatedAt)
	for _, tc := range []struct{ ip, status string }{
		{"", "invalid"}, {"not-an-ip", "invalid"}, {"8.8.8.8:443", "invalid"},
		{"127.0.0.1", "private"}, {"::1", "private"}, {"10.0.0.2", "private"},
		{"192.168.2.1", "private"}, {"100.64.0.1", "private"}, {"fc00::1", "private"},
		{"::ffff:192.168.1.1", "private"}, {"192.0.2.1", "private"}, {"2001:db8::1", "private"},
		{"8.8.8.8", "unmapped"},
	} {
		t.Run(tc.ip, func(t *testing.T) {
			_, status := missing.Lookup(tc.ip)
			assert.Equal(t, tc.status, status)
		})
	}
	path := os.Getenv("GEOIP_TEST_DATABASE_PATH")
	if path == "" {
		t.Skip("GEOIP_TEST_DATABASE_PATH is not configured for verified database checks")
	}
	synctest.Test(t, func(t *testing.T) {
		active := filepath.Join(t.TempDir(), "city.mmdb")
		require.NoError(t, os.Symlink(path, active))
		resolver := common.NewGeoIPResolver(active)
		t.Cleanup(func() { require.NoError(t, resolver.Close()) })
		available, updatedAt = resolver.Status()
		require.True(t, available)
		assert.Positive(t, updatedAt)
		first, status := resolver.Lookup("8.8.8.8")
		require.Equal(t, "located", status)
		assert.Len(t, first.CountryCode, 2)
		mapped, status := resolver.Lookup("::ffff:8.8.8.8")
		assert.Equal(t, "located", status)
		assert.Equal(t, first, mapped)
		_, status = resolver.Lookup("2606:4700:4700::1111")
		assert.Equal(t, "located", status)
		result := aggregateRequestOrigins([]model.RequestOriginRow{
			{Ip: "8.8.8.8", CreatedAt: 1}, {Ip: "::ffff:8.8.8.8", CreatedAt: 2},
			{Ip: "127.0.0.1", CreatedAt: 3}, {Ip: "invalid", CreatedAt: 4},
		}, resolver)
		require.Len(t, result.Points, 1)
		assert.Equal(t, 4, result.Total)
		assert.Equal(t, 2, result.Located)
		assert.Equal(t, 2, result.Unmapped)
		assert.Equal(t, 1, result.Private)
		assert.Equal(t, 1, result.Invalid)
		assert.Equal(t, 2, result.Points[0].Count)
		assert.EqualValues(t, 2, result.Points[0].LastSeen)
		bad := active + ".replacement"
		require.NoError(t, os.WriteFile(bad, []byte("incomplete update"), 0600))
		require.NoError(t, os.Rename(bad, active))
		// Virtual time advances the reload clock without delaying the test.
		time.Sleep(31 * time.Second)
		available, _ = resolver.Status()
		assert.True(t, available)
		after, status := resolver.Lookup("8.8.8.8")
		assert.Equal(t, "located", status)
		assert.Equal(t, first, after, "a corrupt replacement must retain the last verified database")
	})
}

type requestOriginFixtureResolver map[string]common.GeoIPLocation

func (r requestOriginFixtureResolver) Status() (bool, int64) { return true, 100 }

func (r requestOriginFixtureResolver) Lookup(ip string) (common.GeoIPLocation, string) {
	if location, exists := r[ip]; exists {
		return location, "located"
	}
	return common.GeoIPLocation{}, ip
}

func TestRequestOriginsCityAggregation(t *testing.T) {
	t.Run("municipal districts join their documented city and retain the main city point", func(t *testing.T) {
		resolver := requestOriginFixtureResolver{
			"11.0.0.1": {CountryCode: "CN", Country: "China", Region: "Beijing", City: "Beijing", RegionZH: "北京", CityZH: "北京", Latitude: 39.9, Longitude: 116.4},
			"11.0.0.2": {CountryCode: "CN", Country: "China", Region: "Beijing", City: "Jinrongjie (Xicheng District)", Latitude: 39.91, Longitude: 116.36},
			"11.0.0.3": {CountryCode: "CN", Country: "China", Region: "Shanghai", City: "Pudong (Pudong Xinqu)", Latitude: 31.22, Longitude: 121.54},
			"11.0.0.4": {CountryCode: "CN", Country: "China", Region: "Shanghai", City: "Shanghai", RegionZH: "上海", CityZH: "上海", Latitude: 31.23, Longitude: 121.47},
			"11.0.0.5": {CountryCode: "CN", Country: "China", Region: "Shanghai", City: "Changning", RegionZH: "上海", CityZH: "长宁", Latitude: 31.22, Longitude: 121.42},
			"11.0.0.6": {CountryCode: "CN", Country: "China", Region: "Hunan", City: "Changning", Latitude: 26.4, Longitude: 112.4},
		}
		rows := []model.RequestOriginRow{
			{Ip: "11.0.0.1", CreatedAt: 10}, {Ip: "11.0.0.2", CreatedAt: 20},
			{Ip: "11.0.0.3", CreatedAt: 30}, {Ip: "11.0.0.4", CreatedAt: 15},
			{Ip: "11.0.0.5", CreatedAt: 40}, {Ip: "11.0.0.6", CreatedAt: 35},
			{Ip: "private", CreatedAt: 41}, {Ip: "invalid", CreatedAt: 42}, {Ip: "unmapped", CreatedAt: 43},
		}
		result := aggregateRequestOrigins(rows, resolver)
		require.Len(t, result.Points, 3)
		assert.Equal(t, 9, result.Total)
		assert.Equal(t, 6, result.Located)
		assert.Equal(t, 3, result.Unmapped)
		assert.Equal(t, 1, result.Private)
		assert.Equal(t, 1, result.Invalid)
		assert.EqualValues(t, 10, result.SampleStart)
		assert.Equal(t, "Shanghai", result.Points[0].City)
		assert.Equal(t, 3, result.Points[0].Count)
		assert.EqualValues(t, 40, result.Points[0].LastSeen)
		assert.Equal(t, resolver["11.0.0.4"], result.Points[0].GeoIPLocation)
		assert.Equal(t, "Beijing", result.Points[1].City)
		assert.Equal(t, 2, result.Points[1].Count)
		assert.EqualValues(t, 20, result.Points[1].LastSeen)
		assert.Equal(t, resolver["11.0.0.1"], result.Points[1].GeoIPLocation)
		assert.Equal(t, resolver["11.0.0.6"], result.Points[2].GeoIPLocation)
		reversed := slices.Clone(rows)
		slices.Reverse(reversed)
		assert.Equal(t, result.Points, aggregateRequestOrigins(reversed, resolver).Points)

		// The snapshot and a district-only live batch identify the same city.
		pulse := aggregateRequestOrigins(rows[2:3], resolver)
		require.Len(t, pulse.Points, 1)
		assert.Equal(t, result.Points[0].LocationID, pulse.Points[0].LocationID)
		assert.Equal(t, "Shanghai", pulse.Points[0].City)
		district := aggregateRequestOrigins(rows[4:5], resolver)
		assert.Equal(t, result.Points[0].LocationID, district.Points[0].LocationID)
		assert.Equal(t, "上海", district.Points[0].CityZH, "district labels must follow the merged municipality")
		assert.Equal(t, "上海", district.Points[0].RegionZH)
	})

	t.Run("city identity excludes coordinates but retains country and region", func(t *testing.T) {
		resolver := requestOriginFixtureResolver{
			"11.0.0.1": {CountryCode: "CN", Country: "China", Region: "Guangdong", City: "Shenzhen", Latitude: 22.5, Longitude: 114.0},
			"11.0.0.2": {CountryCode: "cn", Country: "China", Region: " Guangdong ", City: " shenzhen ", Latitude: 22.6, Longitude: 114.1},
			"11.0.0.3": {CountryCode: "US", Country: "United States", Region: "Illinois", City: "Springfield", Latitude: 39.8, Longitude: -89.6},
			"11.0.0.4": {CountryCode: "US", Country: "United States", Region: "Massachusetts", City: "Springfield", Latitude: 42.1, Longitude: -72.6},
			"11.0.0.5": {CountryCode: "CA", Country: "Canada", Region: "Manitoba", City: "Springfield", Latitude: 49.9, Longitude: -96.8},
			"11.0.0.6": {CountryCode: "US", Country: "United States", Region: "Shanghai", City: "Changning", Latitude: 35, Longitude: -100},
		}
		rows := []model.RequestOriginRow{
			{Ip: "11.0.0.1", CreatedAt: 1}, {Ip: "11.0.0.2", CreatedAt: 2},
			{Ip: "11.0.0.3", CreatedAt: 3}, {Ip: "11.0.0.4", CreatedAt: 4},
			{Ip: "11.0.0.5", CreatedAt: 5}, {Ip: "11.0.0.6", CreatedAt: 6},
		}
		result := aggregateRequestOrigins(rows, resolver)
		require.Len(t, result.Points, 5)
		assert.Equal(t, 2, result.Points[0].Count)
		assert.Equal(t, "Shenzhen", result.Points[0].City)
		assert.EqualValues(t, 2, result.Points[0].LastSeen)
		for _, point := range result.Points[1:] {
			assert.Equal(t, 1, point.Count)
			if point.CountryCode == "US" && point.Region == "Shanghai" {
				assert.Equal(t, "Changning", point.City)
			}
		}
	})

	t.Run("incomplete city identity keeps distinct unknown locations", func(t *testing.T) {
		resolver := requestOriginFixtureResolver{
			"11.0.0.1": {CountryCode: "CN", Country: "China", Region: "Guangdong", Latitude: 22.5, Longitude: 114.0},
			"11.0.0.2": {CountryCode: "CN", Country: "China", Region: "Guangdong", Latitude: 23.1, Longitude: 113.3},
			"11.0.0.3": {City: "Springfield", Latitude: 39.8, Longitude: -89.6},
			"11.0.0.4": {City: "Springfield", Latitude: 42.1, Longitude: -72.6},
			"11.0.0.5": {CountryCode: "US", Country: "United States", City: "Springfield", Latitude: 39.8, Longitude: -89.6},
			"11.0.0.6": {CountryCode: "US", Country: "United States", City: "Springfield", Latitude: 42.1, Longitude: -72.6},
		}
		result := aggregateRequestOrigins([]model.RequestOriginRow{
			{Ip: "11.0.0.1", CreatedAt: 1}, {Ip: "11.0.0.2", CreatedAt: 2},
			{Ip: "11.0.0.3", CreatedAt: 3}, {Ip: "11.0.0.4", CreatedAt: 4},
			{Ip: "11.0.0.5", CreatedAt: 5}, {Ip: "11.0.0.6", CreatedAt: 6},
		}, resolver)
		require.Len(t, result.Points, 6)
		for _, point := range result.Points {
			assert.Equal(t, 1, point.Count)
		}
	})
}

type requestOriginDNSFixture struct {
	mu     sync.Mutex
	calls  map[string]int
	lookup func(context.Context, string) ([]netip.Addr, error)
}

func (r *requestOriginDNSFixture) LookupNetIP(ctx context.Context, network, host string) ([]netip.Addr, error) {
	r.mu.Lock()
	r.calls[host]++
	r.mu.Unlock()
	return r.lookup(ctx, host)
}

func TestRequestOriginDestinations(t *testing.T) {
	previousNames := operation_setting.RequestIngressHostNamesJSONString()
	previousIPs := operation_setting.RequestIngressHostLocationIPsJSONString()
	t.Cleanup(func() {
		require.NoError(t, operation_setting.LoadRequestIngressHostNamesJSON(previousNames))
		require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(previousIPs))
	})
	require.NoError(t, operation_setting.LoadRequestIngressHostNamesJSON(`{"edge.example.test:443":"美国入口"}`))
	require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(`{"edge.example.test:443":"1.1.1.1"}`))
	dnsFixture := &requestOriginDNSFixture{calls: make(map[string]int), lookup: func(_ context.Context, host string) ([]netip.Addr, error) {
		if host == "private.example.test" {
			return []netip.Addr{netip.MustParseAddr("127.0.0.1"), netip.MustParseAddr("2001:db8::1")}, nil
		}
		return []netip.Addr{netip.MustParseAddr("2606:4700:4700::1111"), netip.MustParseAddr("8.8.8.8"), netip.MustParseAddr("::ffff:8.8.4.4")}, nil
	}}
	dns := newRequestOriginDNSCache(dnsFixture)
	geo := requestOriginFixtureResolver{
		"11.0.0.1":             {CountryCode: "CN", Country: "China", CountryZH: "中国", City: "Beijing", Region: "Beijing", Latitude: 39.9, Longitude: 116.4},
		"1.1.1.1":              {CountryCode: "US", Country: "United States", City: "Los Angeles", Region: "California", Latitude: 34, Longitude: -118},
		"8.8.4.4":              {CountryCode: "CN", Country: "China", City: "Wuhan", Region: "Hubei", Latitude: 30.5, Longitude: 114.3},
		"2606:4700:4700::1111": {CountryCode: "US", Country: "United States", City: "Chicago", Region: "Illinois", Latitude: 41.8, Longitude: -87.6},
	}
	rows := []model.RequestOriginRow{
		{Ip: "11.0.0.1", IngressHost: "EDGE.Example.Test.:0443", CreatedAt: 10},
		{Ip: "11.0.0.1", IngressHost: "edge.example.test:443", CreatedAt: 20},
		{Ip: "11.0.0.1", IngressHost: "dns.example.test", CreatedAt: 20},
		{Ip: "11.0.0.1", IngressHost: "dns.example.test:8080", CreatedAt: 20},
		{Ip: "11.0.0.1", IngressHost: "[2606:4700:4700::1111]:8443", CreatedAt: 20},
		{Ip: "11.0.0.1", IngressHost: "private.example.test", CreatedAt: 20},
		{Ip: "11.0.0.1", CreatedAt: 20},
		{Ip: "11.0.0.1", IngressHost: "https://invalid.example.test", CreatedAt: 20},
	}
	result := aggregateRequestOrigins(rows, geo)
	addRequestOriginDestinations(context.Background(), &result, rows, geo, dns)
	require.Len(t, result.Points, 1, "destination changes must not split source city ranking")
	assert.Equal(t, "中国", result.Points[0].CountryZH)
	require.Len(t, result.Destinations, 5)
	require.Len(t, result.Routes, 5, "request routes remain available for manually configured destination coordinates")
	assert.Equal(t, 2, result.DestinationMissing)
	assert.Equal(t, 1, result.DestinationUnmapped)
	assert.Equal(t, "edge.example.test:443", result.Destinations[0].Host)
	assert.Equal(t, "美国入口", result.Destinations[0].DisplayName)
	assert.Equal(t, "override", result.Destinations[0].LocationSource)
	assert.Equal(t, "Los Angeles", result.Destinations[0].Location.City)
	assert.Equal(t, 2, result.Destinations[0].Count)
	for _, destination := range result.Destinations[1:] {
		switch destination.Host {
		case "dns.example.test", "dns.example.test:8080":
			require.NotNil(t, destination.Location)
			assert.Equal(t, "Wuhan", destination.Location.City, "public IPv4 candidates use stable address ordering")
			assert.Equal(t, "dns", destination.LocationSource)
		case "private.example.test":
			assert.Nil(t, destination.Location)
			assert.Equal(t, "private", destination.Status)
			assert.Contains(t, result.Routes, requestOriginRoute{
				SourceLocationID: result.Points[0].LocationID,
				DestinationID:    destination.DestinationID,
				Count:            1,
				LastSeen:         20,
			})
		default:
			assert.Equal(t, "ip", destination.LocationSource)
		}
	}
	assert.Equal(t, map[string]int{"dns.example.test": 1, "private.example.test": 1}, dnsFixture.calls)
	reversed := slices.Clone(rows)
	slices.Reverse(reversed)
	again := aggregateRequestOrigins(reversed, geo)
	addRequestOriginDestinations(context.Background(), &again, reversed, geo, dns)
	assert.Equal(t, result.Destinations, again.Destinations)
	assert.Equal(t, result.Routes, again.Routes)
	assert.Equal(t, map[string]int{"dns.example.test": 1, "private.example.test": 1}, dnsFixture.calls, "positive and negative entries are reused")
	pulse := aggregateRequestOrigins(rows[:1], geo)
	addRequestOriginDestinations(context.Background(), &pulse, rows[:1], geo, dns)
	assert.Equal(t, result.Destinations[0].DestinationID, pulse.Destinations[0].DestinationID)
	assert.Equal(t, result.Points[0].LocationID, pulse.Routes[0].SourceLocationID)
	require.NoError(t, operation_setting.LoadRequestIngressHostNamesJSON(`{"edge.example.test:443":"新名称"}`))
	require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(`{}`))
	changed := aggregateRequestOrigins(rows[:1], geo)
	addRequestOriginDestinations(context.Background(), &changed, rows[:1], geo, dns)
	assert.Equal(t, "新名称", changed.Destinations[0].DisplayName)
	assert.Equal(t, "dns", changed.Destinations[0].LocationSource)
	assert.Equal(t, result.Destinations[0].DestinationID, changed.Destinations[0].DestinationID, "labels and location overrides cannot change destination identity")
}

func TestRequestOriginDNSBounds(t *testing.T) {
	fixture := &requestOriginDNSFixture{calls: make(map[string]int), lookup: func(_ context.Context, host string) ([]netip.Addr, error) {
		return nil, errors.New("DNS unavailable")
	}}
	dns := newRequestOriginDNSCache(fixture)
	now := time.Unix(1000, 0)
	dns.now = func() time.Time { return now }
	assert.Equal(t, "unresolved", dns.lookup(context.Background(), "absent.example.test").status)
	assert.Equal(t, "unresolved", dns.lookup(context.Background(), "absent.example.test").status)
	assert.Equal(t, 1, fixture.calls["absent.example.test"])
	now = now.Add(time.Minute)
	dns.lookup(context.Background(), "absent.example.test")
	assert.Equal(t, 2, fixture.calls["absent.example.test"])
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	assert.Equal(t, "limited", dns.lookup(cancelled, "cancelled.example.test").status)
	assert.Zero(t, fixture.calls["cancelled.example.test"])
	rows := make([]model.RequestOriginRow, 33)
	for i := range rows {
		rows[i] = model.RequestOriginRow{IngressHost: fmt.Sprintf("h%02d.example.test", i), Ip: "11.0.0.1"}
	}
	geo := requestOriginFixtureResolver{"11.0.0.1": {CountryCode: "CN", City: "Beijing"}}
	result := aggregateRequestOrigins(rows, geo)
	addRequestOriginDestinations(context.Background(), &result, rows, geo, dns)
	assert.Equal(t, "limited", result.Destinations[32].Status)
	assert.Zero(t, fixture.calls["h32.example.test"], "only the bounded set of hosts may reach DNS")
	assert.Len(t, fixture.calls, 33) // One previous negative entry and 32 batch hosts.
	assert.Equal(t, 33, result.DestinationUnmapped)
	assert.Len(t, result.Routes, 33, "DNS failures must not discard the observed source-to-host association")
	t.Run("DNS concurrency is shared across viewers and duplicate hosts", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			release := make(chan struct{})
			started := make(chan struct{}, 5)
			var mu sync.Mutex
			active, peak := 0, 0
			blocking := &requestOriginDNSFixture{calls: make(map[string]int), lookup: func(ctx context.Context, host string) ([]netip.Addr, error) {
				mu.Lock()
				active++
				peak = max(peak, active)
				mu.Unlock()
				started <- struct{}{}
				select {
				case <-release:
				case <-ctx.Done():
				}
				mu.Lock()
				active--
				mu.Unlock()
				return []netip.Addr{netip.MustParseAddr("8.8.8.8")}, nil
			}}
			cache := newRequestOriginDNSCache(blocking)
			var requests sync.WaitGroup
			for _, host := range []string{"one.test", "two.test", "three.test", "four.test", "five.test", "one.test"} {
				requests.Go(func() { cache.lookup(context.Background(), host) })
			}
			for range 4 {
				<-started
			}
			synctest.Wait()
			mu.Lock()
			assert.Equal(t, 4, active)
			mu.Unlock()
			close(release)
			requests.Wait()
			assert.Equal(t, 4, peak)
			assert.Len(t, blocking.calls, 5)
			assert.Equal(t, 1, blocking.calls["one.test"], "concurrent viewers must share an outstanding DNS lookup")
		})
	})
}

func TestRequestOriginRoutesKeepProcessorIdentity(t *testing.T) {
	geo := requestOriginFixtureResolver{
		"11.0.0.1": {CountryCode: "CN", City: "Beijing", Latitude: 39.9, Longitude: 116.4},
		"1.1.1.1":  {CountryCode: "US", City: "Dallas", Latitude: 32.8, Longitude: -96.8},
	}
	rows := []model.RequestOriginRow{
		{Ip: "11.0.0.1", IngressHost: "1.1.1.1", NodeName: "ran-us2", CreatedAt: 10},
		{Ip: "11.0.0.1", IngressHost: "1.1.1.1", NodeName: "ran-us2b", CreatedAt: 20},
		{Ip: "11.0.0.1", IngressHost: "1.1.1.1", NodeName: "ran-us2", CreatedAt: 30},
		{Ip: "11.0.0.1", IngressHost: "1.1.1.1", CreatedAt: 40},
		{Ip: "11.0.0.1", IngressHost: "1.1.1.1", NodeName: strings.Repeat("n", 129), CreatedAt: 40},
		{Ip: "11.0.0.1", IngressHost: "1.1.1.1", NodeName: "ran-us2\nprivate", CreatedAt: 40},
	}
	result := aggregateRequestOrigins(rows, geo)
	addRequestOriginDestinations(context.Background(), &result, rows, geo, nil)
	require.Len(t, result.Points, 1)
	require.Len(t, result.Destinations, 1, "the shared Host remains one ingress")
	assert.Equal(t, 6, result.Destinations[0].Count)
	require.Len(t, result.Routes, 3, "known processors and historical unknown requests remain distinct")
	assert.Equal(t, []requestOriginRoute{
		{SourceLocationID: result.Points[0].LocationID, DestinationID: result.Destinations[0].DestinationID, Count: 3, LastSeen: 40},
		{SourceLocationID: result.Points[0].LocationID, DestinationID: result.Destinations[0].DestinationID, NodeID: "ran-us2", Count: 2, LastSeen: 30},
		{SourceLocationID: result.Points[0].LocationID, DestinationID: result.Destinations[0].DestinationID, NodeID: "ran-us2b", Count: 1, LastSeen: 20},
	}, result.Routes)
	slices.Reverse(rows)
	again := aggregateRequestOrigins(rows, geo)
	addRequestOriginDestinations(context.Background(), &again, rows, geo, nil)
	assert.Equal(t, result.Routes, again.Routes)
}

func TestRequestOriginSyncUsesUniqueTransitPaths(t *testing.T) {
	previous := operation_setting.RequestOriginTopologyJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(previous)) })
	info := `{"role":{"is_satellite":true},"satellite_sync":{"updated_at":100,"config":{},"logs":{},"traces":{}}}`
	for _, tc := range []struct {
		name   string
		kind   string
		extra  []operation_setting.RequestOriginTopologyEdge
		mutate func(*operation_setting.RequestOriginTopology)
		want   bool
	}{
		{name: "configuration crosses relay", kind: "config_sync", want: true},
		{name: "usage crosses relay", kind: "usage_sync", want: true},
		{name: "unrelated branch cannot hide a unique route", kind: "config_sync", want: true, extra: []operation_setting.RequestOriginTopologyEdge{{ID: "dead-end", Source: "relay", Target: "other", Kind: "config_sync"}}},
		{name: "two routes to the same processor are ambiguous", kind: "config_sync", extra: []operation_setting.RequestOriginTopologyEdge{{ID: "direct", Source: "home", Target: "peer", Kind: "config_sync"}}},
		{name: "cycle on the route is rejected", kind: "config_sync", extra: []operation_setting.RequestOriginTopologyEdge{{ID: "cycle", Source: "relay", Target: "home", Kind: "config_sync"}}},
		{name: "wrong synchronization direction is excluded", kind: "usage_sync", mutate: func(topology *operation_setting.RequestOriginTopology) {
			for index := range topology.Edges {
				topology.Edges[index].Source, topology.Edges[index].Target = topology.Edges[index].Target, topology.Edges[index].Source
			}
		}},
		{name: "processor cannot act as a transparent relay", kind: "config_sync", mutate: func(topology *operation_setting.RequestOriginTopology) { topology.Nodes[1].Kind = "processor" }},
		{name: "duplicate processor identity is excluded", kind: "config_sync", mutate: func(topology *operation_setting.RequestOriginTopology) { topology.Nodes[3].NodeID = "ran-us2b" }},
		{name: "duplicate primary identity is excluded", kind: "config_sync", mutate: func(topology *operation_setting.RequestOriginTopology) { topology.Nodes[3].NodeID = "ran-110" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			topology := operation_setting.RequestOriginTopology{
				Nodes: []operation_setting.RequestOriginTopologyNode{
					{ID: "home", Name: "Home", Kind: "processor", Hosts: []string{}, NodeID: "ran-110", LocationMode: "logical"},
					{ID: "relay", Name: "Transit", Kind: "relay", Hosts: []string{}, LocationMode: "logical"},
					{ID: "peer", Name: "Dallas", Kind: "processor", Hosts: []string{}, NodeID: "ran-us2b", LocationMode: "logical"},
					{ID: "other", Name: "Other", Kind: "processor", Hosts: []string{}, LocationMode: "logical"},
				},
				Edges: []operation_setting.RequestOriginTopologyEdge{
					{ID: "first", Source: "home", Target: "relay", Kind: tc.kind},
					{ID: "second", Source: "relay", Target: "peer", Kind: tc.kind},
				},
			}
			if tc.kind == "usage_sync" {
				for index := range topology.Edges {
					topology.Edges[index].Source, topology.Edges[index].Target = topology.Edges[index].Target, topology.Edges[index].Source
				}
			}
			topology.Edges = append(topology.Edges, tc.extra...)
			if tc.mutate != nil {
				tc.mutate(&topology)
			}
			encoded, err := common.Marshal(topology)
			require.NoError(t, err)
			require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(string(encoded)))
			snapshot, err := projectRequestOriginSync([]*model.SystemInstance{{NodeName: "ran-us2b", Info: info}}, "ran-110", 110)
			require.NoError(t, err)
			if tc.want {
				require.Len(t, snapshot.Nodes, 1)
				assert.Equal(t, "ran-us2b", snapshot.Nodes[0].NodeID)
			} else {
				assert.Empty(t, snapshot.Nodes)
			}
		})
	}
}

func TestRequestIngressHostLocationIPValidation(t *testing.T) {
	previous := operation_setting.RequestIngressHostLocationIPsJSONString()
	t.Cleanup(func() { require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(previous)) })
	require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(`{" EXAMPLE.Test.:08443 ":" ::ffff:8.8.8.8 "}`))
	assert.Equal(t, "8.8.8.8", operation_setting.RequestIngressHostLocationIP("example.test:8443"))
	for _, value := range []string{
		`[]`, `null`, `{"x.test":null}`, `{"x.test":12}`, `{"x.test":""}`, `{"x.test":"dns.test"}`,
		`{"https://x.test":"8.8.8.8"}`, `{"x.test/path":"8.8.8.8"}`, `{"x.test":"8.8.8.8:443"}`,
		`{"x.test":"8.8.8.8","X.Test.":"1.1.1.1"}`, `{"x.test":"8.8.8.8","x.test":"1.1.1.1"}`,
		`{"x.test":"127.0.0.1"}`, `{"x.test":"10.0.0.1"}`, `{"x.test":"192.0.2.1"}`, `{"x.test":"100.64.0.1"}`,
		`{"x.test":"::1"}`, `{"x.test":"2001:db8::1"}`, `{"x.test":"fc00::1"}`, `{"x.test":"::ffff:127.0.0.1"}`,
		`{"x.test":"2606:4700:4700::1111%eth0"}`, `{"x.test":"224.0.0.1"}`, `{"x.test":"0.0.0.0"}`,
		`{}` + strings.Repeat(" ", 64*1024), "{\"x.test\":\"" + string([]byte{0xff}) + "\"}",
	} {
		require.Error(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(value), value)
		assert.Equal(t, "8.8.8.8", operation_setting.RequestIngressHostLocationIP("example.test:8443"))
	}
	require.NoError(t, operation_setting.LoadRequestIngressHostLocationIPsJSON(`{}`))
	assert.Empty(t, operation_setting.RequestIngressHostLocationIP("example.test:8443"))
}

const requestOriginTopologyFixture = `{"nodes":[{"id":" ingress ","name":" Hubei ","kind":"ingress","hosts":[" Gateway.Example.Test:8079 "],"nodeId":"","locationMode":"manual","location":{"country_code":"CN","country":"中国","region":"湖北","city":"十堰","latitude":32.65,"longitude":110.78},"position":{"x":0,"y":100}},{"id":"home","name":"R730XD","kind":"processor","hosts":[],"nodeId":"ran-110","locationMode":"logical"}],"edges":[{"id":"frp","source":"ingress","target":"home","kind":"forward","label":" FRP "}]}`

func TestRequestOriginTopologyValidationAndAccess(t *testing.T) {
	admin, _ := setupAccessTokenAudit(t)
	require.NoError(t, model.DB.AutoMigrate(&model.SystemTask{}))
	t.Setenv("SATELLITE_ROLE", "")
	oldTopology, oldOptions := operation_setting.RequestOriginTopologyJSONString(), common.OptionMap
	common.OptionMap = make(map[string]string)
	t.Cleanup(func() {
		common.OptionMap = oldOptions
		require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(oldTopology))
	})
	canonical, err := operation_setting.NormalizeRequestOriginTopologyJSON(requestOriginTopologyFixture)
	require.NoError(t, err)
	require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(canonical))
	assert.Contains(t, canonical, `"hosts":["gateway.example.test:8079"]`)
	assert.Contains(t, canonical, `"id":"ingress"`)
	for _, invalid := range []string{
		`null`, `[]`, `{}`, `{"nodes":null,"edges":[]}`, `{"nodes":[],"edges":null}`,
		strings.Replace(requestOriginTopologyFixture, `"id":"home"`, `"id":"ingress"`, 1),
		strings.Replace(requestOriginTopologyFixture, `"hosts":[]`, `"hosts":["gateway.example.test:8079"]`, 1),
		strings.Replace(requestOriginTopologyFixture, `"kind":"forward"`, `"kind":"route"`, 1),
		strings.Replace(requestOriginTopologyFixture, `"target":"home"`, `"target":"missing"`, 1),
		strings.Replace(requestOriginTopologyFixture, `"target":"home"`, `"target":"ingress"`, 1),
		strings.Replace(requestOriginTopologyFixture, `"latitude":32.65`, `"latitude":91`, 1),
		strings.Replace(requestOriginTopologyFixture, `"latitude":32.65`, `"latitude":32.65,"latitude":91`, 1),
		strings.Replace(requestOriginTopologyFixture, `"latitude":32.65,`, ``, 1),
		strings.Replace(requestOriginTopologyFixture, `"x":0`, `"x":10001`, 1),
		strings.Replace(requestOriginTopologyFixture, `"nodeId":"",`, ``, 1),
		strings.Replace(requestOriginTopologyFixture, `"label":" FRP "`, `"label":null`, 1),
		strings.Replace(requestOriginTopologyFixture, `Gateway.Example.Test:8079`, `https://gateway.example.test`, 1),
		requestOriginTopologyFixture + strings.Repeat(" ", 256*1024),
	} {
		require.Error(t, model.UpdateOption(operation_setting.RequestOriginTopologyOptionKey, invalid))
		require.Error(t, operation_setting.LoadRequestOriginTopologyJSON(invalid))
		assert.Equal(t, canonical, operation_setting.RequestOriginTopologyJSONString())
	}

	root := &model.User{Username: "topology-root", Password: "placeholder", Role: common.RoleRootUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1, AffCode: "topology-root"}
	user := &model.User{Username: "topology-user", Password: "placeholder", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1, AffCode: "topology-user"}
	require.NoError(t, model.DB.Create(root).Error)
	require.NoError(t, model.DB.Create(user).Error)
	_, rootSession := createAccessTokenTestSession(t, root.Id, "topology-root")
	_, adminSession := createAccessTokenTestSession(t, admin.Id, "topology-admin")
	_, userSession := createAccessTokenTestSession(t, user.Id, "topology-user")
	adminPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Add(time.Hour).Unix(), "log:read")
	wrongPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Add(time.Hour).Unix(), "usage:read")
	rootWritePAT, _ := createScopedAccessToken(t, root.Id, time.Now().Add(time.Hour).Unix(), "option:write")
	rootReadPAT, _ := createScopedAccessToken(t, root.Id, time.Now().Add(time.Hour).Unix(), "log:read")
	router := gin.New()
	router.GET("/api/data/origins/topology", middleware.DisableCache(), middleware.AdminAuth(), GetRequestOriginTopology)
	router.PUT("/api/option/", middleware.RootAuth(), UpdateOption)
	body, err := common.Marshal(map[string]any{"key": operation_setting.RequestOriginTopologyOptionKey, "value": requestOriginTopologyFixture})
	require.NoError(t, err)
	for _, tc := range []struct {
		name, method, path, credential string
		status                         int
	}{
		{"anonymous read", http.MethodGet, "/api/data/origins/topology", "", http.StatusUnauthorized},
		{"user read", http.MethodGet, "/api/data/origins/topology", userSession, http.StatusForbidden},
		{"wrong read scope", http.MethodGet, "/api/data/origins/topology", wrongPAT, http.StatusForbidden},
		{"admin read", http.MethodGet, "/api/data/origins/topology", adminSession, http.StatusOK},
		{"admin PAT read", http.MethodGet, "/api/data/origins/topology", adminPAT, http.StatusOK},
		{"root read", http.MethodGet, "/api/data/origins/topology", rootSession, http.StatusOK},
		{"user write", http.MethodPut, "/api/option/", userSession, http.StatusForbidden},
		{"admin write", http.MethodPut, "/api/option/", adminSession, http.StatusForbidden},
		{"wrong write scope", http.MethodPut, "/api/option/", rootReadPAT, http.StatusForbidden},
		{"root write", http.MethodPut, "/api/option/", rootSession, http.StatusOK},
		{"root PAT write", http.MethodPut, "/api/option/", rootWritePAT, http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := accessTokenRequest(router, tc.method, tc.path, tc.credential, "", string(body))
			require.Equal(t, tc.status, response.Code, response.Body.String())
			if tc.status != http.StatusOK {
				assert.NotContains(t, response.Body.String(), "gateway.example.test")
				assert.NotContains(t, response.Body.String(), "ran-110")
				return
			}
			var result struct {
				Success bool `json:"success"`
				Data    struct {
					Topology common.RawMessage `json:"topology"`
					Writable bool              `json:"writable"`
				} `json:"data"`
			}
			require.NoError(t, common.Unmarshal(response.Body.Bytes(), &result))
			require.True(t, result.Success, response.Body.String())
			assert.JSONEq(t, canonical, string(result.Data.Topology))
			assert.Equal(t, tc.credential == rootSession || tc.credential == rootWritePAT, result.Data.Writable)
		})
	}
	t.Setenv("SATELLITE_ROLE", "satellite")
	response := accessTokenRequest(router, http.MethodPut, "/api/option/", rootSession, "", string(body))
	require.Equal(t, http.StatusForbidden, response.Code)
	assert.Contains(t, response.Body.String(), "Edit request topology on the primary node")
	response = accessTokenRequest(router, http.MethodGet, "/api/data/origins/topology", rootSession, "", "")
	require.Equal(t, http.StatusOK, response.Code)
	assert.Contains(t, response.Body.String(), `"writable":false`)
	assert.Equal(t, canonical, operation_setting.RequestOriginTopologyJSONString())
}

const requestOriginSyncTopologyFixture = `{"nodes":[{"id":"home","name":"Home","kind":"processor","hosts":[],"nodeId":"ran-110","locationMode":"logical"},{"id":"us2","name":"US2","kind":"processor","hosts":[],"nodeId":"ran-us2","locationMode":"logical"},{"id":"wrong","name":"Wrong direction","kind":"processor","hosts":[],"nodeId":"wrong-peer","locationMode":"logical"}],"edges":[{"id":"config","source":"home","target":"us2","kind":"config_sync","label":""},{"id":"usage","source":"us2","target":"home","kind":"usage_sync","label":""},{"id":"wrong-edge","source":"home","target":"wrong","kind":"usage_sync","label":""}]}`

func TestRequestOriginSyncProjectionAndStreamAccess(t *testing.T) {
	admin, _ := setupAccessTokenAudit(t)
	previousTopology := operation_setting.RequestOriginTopologyJSONString()
	previousCache, previousNode := defaultRequestOriginSyncCache, common.NodeName
	common.NodeName = "ran-110"
	t.Cleanup(func() {
		defaultRequestOriginSyncCache, common.NodeName = previousCache, previousNode
		require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(previousTopology))
	})
	require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(requestOriginSyncTopologyFixture))
	info := `{"role":{"is_satellite":true},"host":{"hostname":"private-host"},"resources":{"storage":{"total_bytes":123}},"extra":{"secret":"must-not-leak"},"satellite_sync":{"updated_at":100,"config":{"active":false,"last_success_at":90,"digest":"private-digest"},"logs":{"active":false,"pending_count":0,"last_success_at":95,"last_ack_count":4},"traces":{"active":true,"pending_count":17,"oldest_pending_at":80,"last_success_at":96,"last_ack_count":128,"error_code":"private-error"}}}`
	rows := []*model.SystemInstance{
		{NodeName: "ran-us2", StartedAt: 10, LastSeenAt: 100, Info: info},
		{NodeName: "unconfigured-peer", StartedAt: 10, LastSeenAt: 100, Info: info},
		{NodeName: "wrong-peer", StartedAt: 10, LastSeenAt: 100, Info: info},
		{NodeName: "ran-110", StartedAt: 10, LastSeenAt: 100, Info: info},
	}
	calls := 0
	defaultRequestOriginSyncCache = &requestOriginSyncCache{load: func() ([]*model.SystemInstance, error) {
		calls++
		return rows, nil
	}}
	snapshot, err := projectRequestOriginSync(rows, common.NodeName, 110)
	require.NoError(t, err)
	require.Len(t, snapshot.Nodes, 1)
	assert.Equal(t, "ran-110", snapshot.PrimaryNodeID)
	assert.EqualValues(t, 110, snapshot.EmittedAt)
	assert.Equal(t, "ran-us2", snapshot.Nodes[0].NodeID)
	assert.EqualValues(t, 10, snapshot.Nodes[0].StartedAt)
	assert.EqualValues(t, 100, snapshot.Nodes[0].LastSeenAt)
	assert.Equal(t, model.SystemInstanceStaleAfterSeconds, snapshot.Nodes[0].StaleAfterSeconds)
	assert.Equal(t, 128, snapshot.Nodes[0].Progress.Traces.LastAckCount)
	assert.Equal(t, "sync_failed", snapshot.Nodes[0].Progress.Traces.ErrorCode, "unknown failures stay failures without disclosing their text")
	assert.Nil(t, snapshot.Nodes[0].Progress.Config.PendingCount, "unknown queue state is not zero")
	assert.Nil(t, snapshot.Nodes[0].Progress.Logs.LastTransferAtMS, "legacy snapshots must not invent transfer timing")
	assert.Nil(t, snapshot.Nodes[0].Progress.Logs.AcknowledgedCount)
	assert.Nil(t, snapshot.Nodes[0].Progress.DailyQuota)
	encoded, err := common.Marshal(snapshot)
	require.NoError(t, err)
	for _, hidden := range []string{"private-host", "resources", "must-not-leak", "private-digest", "digest", "private-error", "unconfigured-peer", "wrong-peer"} {
		assert.NotContains(t, string(encoded), hidden)
	}
	independent := strings.Replace(info, `"last_success_at":95`, `"last_success_at":95,"updated_at":97,"last_transfer_at_ms":95001`, 1)
	independent = strings.Replace(independent, `"last_success_at":96`, `"last_success_at":96,"updated_at":99,"last_started_at_ms":99002,"last_transfer_at_ms":0`, 1)
	projected, err := projectRequestOriginSync([]*model.SystemInstance{{NodeName: "ran-us2", Info: independent}}, common.NodeName, 110)
	require.NoError(t, err)
	require.Len(t, projected.Nodes, 1)
	assert.EqualValues(t, 95001, *projected.Nodes[0].Progress.Logs.LastTransferAtMS)
	assert.EqualValues(t, 97, *projected.Nodes[0].Progress.Logs.UpdatedAt)
	assert.EqualValues(t, 99002, *projected.Nodes[0].Progress.Traces.LastStartedAtMS)
	require.NotNil(t, projected.Nodes[0].Progress.Traces.LastTransferAtMS)
	assert.Zero(t, *projected.Nodes[0].Progress.Traces.LastTransferAtMS, "zero means no transfer, not a legacy missing field")
	independent = strings.Replace(independent, `"updated_at":100`, `"updated_at":100,"daily_quota":{"updated_at":100,"ready":false,"processed_count":40,"remaining_count":60,"total_count":100,"pending_sync_count":3,"snapshot_at":99,"error_code":"private-error"}`, 1)
	independent = strings.Replace(independent, `"last_ack_count":128`, `"last_ack_count":128,"acknowledged_count":1234,"rate_per_second":2.5,"bytes_per_second":4096,"rate_window_seconds":60`, 1)
	projected, err = projectRequestOriginSync([]*model.SystemInstance{{NodeName: "ran-us2", Info: independent}}, common.NodeName, 110)
	require.NoError(t, err)
	require.Len(t, projected.Nodes, 1)
	traceProgress := projected.Nodes[0].Progress.Traces
	require.NotNil(t, traceProgress.AcknowledgedCount)
	require.NotNil(t, traceProgress.RatePerSecond)
	require.NotNil(t, traceProgress.BytesPerSecond)
	require.NotNil(t, traceProgress.RateWindowSeconds)
	assert.EqualValues(t, 1234, *traceProgress.AcknowledgedCount)
	assert.Equal(t, 2.5, *traceProgress.RatePerSecond)
	assert.Equal(t, 4096.0, *traceProgress.BytesPerSecond)
	assert.EqualValues(t, 60, *traceProgress.RateWindowSeconds)
	daily := projected.Nodes[0].Progress.DailyQuota
	require.NotNil(t, daily)
	assert.False(t, daily.Ready)
	assert.EqualValues(t, 40, daily.ProcessedCount)
	assert.EqualValues(t, 60, daily.RemainingCount)
	assert.EqualValues(t, 100, daily.TotalCount)
	assert.EqualValues(t, 3, daily.PendingSyncCount)
	assert.EqualValues(t, 99, daily.SnapshotAt)
	assert.Equal(t, "queue_unavailable", daily.ErrorCode)
	encoded, err = common.Marshal(projected)
	require.NoError(t, err)
	assert.NotContains(t, string(encoded), "private-")

	for _, unavailable := range []string{`{"role":{"is_satellite":false},"satellite_sync":{}}`, `{"role":{"is_satellite":true}}`, `invalid`} {
		withoutProgress, err := projectRequestOriginSync([]*model.SystemInstance{{NodeName: "ran-us2", Info: unavailable}}, common.NodeName, 110)
		require.NoError(t, err)
		assert.Empty(t, withoutProgress.Nodes, "missing or non-satellite reports cannot become synchronization activity")
	}

	user := &model.User{Username: "sync-map-user", Password: "placeholder", Role: common.RoleCommonUser, Status: common.UserStatusEnabled, Group: "default", AuthVersion: 1, AffCode: "sync-map-user"}
	require.NoError(t, model.DB.Create(user).Error)
	_, adminSession := createAccessTokenTestSession(t, admin.Id, "sync-map-admin")
	_, userSession := createAccessTokenTestSession(t, user.Id, "sync-map-user")
	adminPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Add(time.Hour).Unix(), "log:read")
	wrongPAT, _ := createScopedAccessToken(t, admin.Id, time.Now().Add(time.Hour).Unix(), "usage:read")
	router := gin.New()
	router.GET("/api/data/origins/stream", middleware.AdminAuth(), StreamAllRequestOrigins)
	router.GET("/api/data/origins/self/stream", middleware.UserAuth(), StreamUserRequestOrigins)
	for _, tc := range []struct {
		name, path, credential string
		status                 int
		visible                bool
	}{
		{"anonymous", "/api/data/origins/stream", "", http.StatusUnauthorized, false},
		{"user cannot read all", "/api/data/origins/stream", userSession, http.StatusForbidden, false},
		{"wrong PAT scope", "/api/data/origins/stream", wrongPAT, http.StatusForbidden, false},
		{"admin session", "/api/data/origins/stream", adminSession, http.StatusOK, true},
		{"admin PAT", "/api/data/origins/stream", adminPAT, http.StatusOK, true},
		{"user self stream", "/api/data/origins/self/stream", userSession, http.StatusOK, false},
		{"admin self stream", "/api/data/origins/self/stream", adminSession, http.StatusOK, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			response := accessTokenRequest(router, http.MethodGet, tc.path+"?cursor=expired", tc.credential, "", "")
			require.Equal(t, tc.status, response.Code, response.Body.String())
			if tc.visible {
				assert.Contains(t, response.Body.String(), "event: sync\n")
				assert.Contains(t, response.Body.String(), `"node_id":"ran-us2"`)
			} else {
				assert.NotContains(t, response.Body.String(), "event: sync\n")
				assert.NotContains(t, response.Body.String(), "ran-us2")
			}
		})
	}
	assert.Equal(t, 1, calls, "admin viewers share one cached instance query; self streams do not query it")
	require.NoError(t, operation_setting.LoadRequestOriginTopologyJSON(`{"nodes":[],"edges":[]}`))
	response := accessTokenRequest(router, http.MethodGet, "/api/data/origins/stream?cursor=expired", adminSession, "", "")
	assert.Contains(t, response.Body.String(), `"nodes":[]`)
	assert.NotContains(t, response.Body.String(), "ran-us2", "topology edits apply without waiting for the instance cache")
	assert.Equal(t, 1, calls)
	defaultRequestOriginSyncCache = &requestOriginSyncCache{load: func() ([]*model.SystemInstance, error) { return nil, errors.New("private database error") }}
	response = accessTokenRequest(router, http.MethodGet, "/api/data/origins/stream?cursor=expired", adminSession, "", "")
	assert.Contains(t, response.Body.String(), "event: ready\n")
	assert.Contains(t, response.Body.String(), "event: reset\n")
	assert.NotContains(t, response.Body.String(), "event: sync\n", "failed monitoring must not invent fresh empty state")
	assert.NotContains(t, response.Body.String(), "private database error")
}

func TestRequestOriginSyncCacheRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		cache := requestOriginSyncCache{load: func() ([]*model.SystemInstance, error) {
			calls++
			if calls == 2 {
				return nil, errors.New("temporarily unavailable")
			}
			return []*model.SystemInstance{{NodeName: "ran-us2", LastSeenAt: int64(calls)}}, nil
		}}
		first, err := cache.get()
		require.NoError(t, err)
		again, err := cache.get()
		require.NoError(t, err)
		assert.Equal(t, first, again)
		assert.Equal(t, 1, calls)
		time.Sleep(5 * time.Second)
		_, err = cache.get()
		require.Error(t, err)
		_, err = cache.get()
		require.Error(t, err)
		assert.Equal(t, 2, calls, "failed queries are also shared instead of retried by every viewer")
		time.Sleep(5 * time.Second)
		fresh, err := cache.get()
		require.NoError(t, err)
		require.Len(t, fresh, 1)
		assert.EqualValues(t, 3, fresh[0].LastSeenAt)
	})
}

func TestRequestOriginSyncStreamRefresh(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		admin, _ := setupAccessTokenAudit(t)
		db, err := model.DB.DB()
		require.NoError(t, err)
		defer db.Close()
		_, credential := createAccessTokenTestSession(t, admin.Id, "persistent-origin-map")
		liveLogStreamsMu.Lock()
		previousContext, previousCancel, previousStopped := liveLogShutdown, cancelLiveLogStreams, liveLogStreamsStopped
		liveLogShutdown, cancelLiveLogStreams = context.WithCancel(context.Background())
		liveLogStreamsStopped = false
		liveLogStreamsMu.Unlock()
		defer func() {
			liveLogStreamsMu.Lock()
			cancelLiveLogStreams()
			liveLogShutdown, cancelLiveLogStreams, liveLogStreamsStopped = previousContext, previousCancel, previousStopped
			liveLogStreamsMu.Unlock()
		}()
		previous := defaultRequestOriginSyncCache
		t.Cleanup(func() { defaultRequestOriginSyncCache = previous })
		calls := 0
		defaultRequestOriginSyncCache = &requestOriginSyncCache{load: func() ([]*model.SystemInstance, error) {
			calls++
			return nil, nil
		}}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		response := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/api/data/origins/stream", nil).WithContext(ctx)
		request.Header.Set("Authorization", "Bearer "+credential)
		request.Header.Set("Last-Event-ID", model.LiveLogCursor())
		router := gin.New()
		router.GET("/api/data/origins/stream", middleware.AdminAuth(), StreamAllRequestOrigins)
		finished := make(chan struct{})
		go func() {
			router.ServeHTTP(response, request)
			close(finished)
		}()
		synctest.Wait()
		// Virtual time crosses the removed 45-second deadline and two
		// authorization checks without waiting on real time or traffic.
		time.Sleep(65 * time.Second)
		synctest.Wait()
		select {
		case <-finished:
			t.Fatal("a healthy map stream rotated instead of retaining its connection")
		default:
		}
		DrainLiveLogStreams()
		synctest.Wait()
		select {
		case <-finished:
		default:
			t.Fatal("drain left the map stream open")
		}
		<-finished
		assert.Equal(t, 14, calls)
		assert.Equal(t, 14, strings.Count(response.Body.String(), "event: sync\n"), "one connection receives synchronization updates beyond 45 seconds")
		assert.Equal(t, 1, strings.Count(response.Body.String(), "event: ready\n"))
		assert.Equal(t, 4, strings.Count(response.Body.String(), "event: origins\n"), "quiet streams keep heartbeats and the reconnect cursor")
		assert.NotContains(t, response.Body.String(), "event: reset\n")
		assert.Contains(t, response.Body.String(), `"cursor":"`+request.Header.Get("Last-Event-ID")+`"`)

		// Drain is reversible for rollback subscriptions; shutdown is not.
		reconnected := httptest.NewRecorder()
		reconnectedDone := make(chan struct{})
		go func() {
			router.ServeHTTP(reconnected, request.Clone(ctx))
			close(reconnectedDone)
		}()
		synctest.Wait()
		select {
		case <-reconnectedDone:
			t.Fatal("drain prevented a later map subscription")
		default:
		}
		StopLiveLogStreams()
		synctest.Wait()
		select {
		case <-reconnectedDone:
		default:
			t.Fatal("shutdown left the map stream open")
		}
	})
}

func TestRequestOriginStreamCredentialChanges(t *testing.T) {
	for _, change := range []string{"session revoked", "PAT scope removed", "PAT expiry"} {
		t.Run(change, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				admin, _ := setupAccessTokenAudit(t)
				db, err := model.DB.DB()
				require.NoError(t, err)
				defer db.Close()
				previous := defaultRequestOriginSyncCache
				t.Cleanup(func() { defaultRequestOriginSyncCache = previous })
				defaultRequestOriginSyncCache = &requestOriginSyncCache{load: func() ([]*model.SystemInstance, error) { return nil, nil }}
				expires := time.Now().Add(time.Hour).Unix()
				if change == "PAT expiry" {
					expires = time.Now().Add(10 * time.Second).Unix()
				}
				credential, token := createScopedAccessToken(t, admin.Id, expires, "log:read")
				const sid = "origin-revoked-session"
				if change == "session revoked" {
					_, credential = createAccessTokenTestSession(t, admin.Id, sid)
				}
				router := gin.New()
				router.GET("/api/data/origins/stream", middleware.AdminAuth(), StreamAllRequestOrigins)
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				request := httptest.NewRequest(http.MethodGet, "/api/data/origins/stream?cursor="+model.LiveLogCursor(), nil).WithContext(ctx)
				request.Header.Set("Authorization", "Bearer "+credential)
				response := httptest.NewRecorder()
				done := make(chan struct{})
				go func() {
					router.ServeHTTP(response, request)
					close(done)
				}()
				synctest.Wait()
				require.Contains(t, response.Body.String(), "event: ready\n")
				switch change {
				case "session revoked":
					_, err = model.RevokeUserSession(admin.Id, sid, "test")
					require.NoError(t, err)
				case "PAT scope removed":
					_, err = model.UpdateUserAccessToken(admin.Id, token.Id, token.Name, []string{"profile:read"})
					require.NoError(t, err)
				}
				wait := 31 * time.Second
				if change == "PAT expiry" {
					wait = 11 * time.Second
				}
				time.Sleep(wait)
				synctest.Wait()
				select {
				case <-done:
				default:
					t.Fatal("a map stream kept its obsolete authentication or permission")
				}
				body := response.Body.String()
				time.Sleep(20 * time.Second)
				synctest.Wait()
				assert.Equal(t, body, response.Body.String(), "no map data may follow credential rejection")
				assert.NotContains(t, body, "event: reset\n", "authorization failure must not ask the client to reload sensitive data")
			})
		})
	}
}

func TestRequestOriginRecentRequests(t *testing.T) {
	recent := requestOriginRecentRequests{keys: make(map[string]bool)}
	require.True(t, recent.add("first"))
	assert.False(t, recent.add("first"), "repeat logs for one request produce one pulse")
	// Fill the exact retained window and advance one event beyond its boundary.
	for i := 1; i < len(recent.order); i++ {
		require.True(t, recent.add(fmt.Sprint(i)))
	}
	assert.False(t, recent.add("first"))
	assert.True(t, recent.add("newest"), "a full deduplication window must keep accepting new request pulses")
	assert.False(t, recent.add("newest"))
	assert.True(t, recent.add("first"), "only the oldest request is evicted")
	assert.Len(t, recent.keys, len(recent.order), "connection memory stays bounded")
}
