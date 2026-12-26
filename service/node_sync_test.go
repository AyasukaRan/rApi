package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/keyusage"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/setting/config"
	"github.com/QuantumNous/new-api/setting/request_plugin_setting"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	"github.com/go-redis/redis/v8"
	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// useNodeSync installs a database with the sync tables (TEST_TASK_DB_DIALECT
// selects it, see useProviderPluginDatabase) and an empty topic registry.
func useNodeSync(t *testing.T) *gorm.DB {
	t.Helper()
	database := useProviderPluginDatabase(t)
	tables := []any{&model.SystemTask{}, &model.SystemInstance{}, &model.Option{}}
	require.NoError(t, database.AutoMigrate(tables...))
	t.Cleanup(func() { require.NoError(t, database.Migrator().DropTable(tables...)) })
	previousRegistry, previousNodeName := nodeSync, common.NodeName
	nodeSync = newNodeSyncRegistry()
	t.Cleanup(func() { nodeSync, common.NodeName = previousRegistry, previousNodeName })
	return database
}

func TestComponentAccountingAndWorkerShutdown(t *testing.T) {
	previousComponent, previousAccounting := common.AppComponent, dailyQuotaAccounting.Load()
	previousReceiver := common.SatelliteReceiverOnly
	t.Cleanup(func() {
		common.AppComponent = previousComponent
		common.SatelliteReceiverOnly = previousReceiver
		dailyQuotaAccounting.Store(previousAccounting)
	})
	t.Setenv("SYNC_LANE", "")
	dailyQuotaAccounting.Store(false)
	common.AppComponent = common.ComponentTrace
	common.SatelliteReceiverOnly = true
	StartDailyQuotaAccounting(t.Context())
	assert.False(t, dailyQuotaAccounting.Load(), "an ingress-only worker must not activate accounting for unrelated requests")
	common.SatelliteReceiverOnly = false
	common.AppComponent = common.ComponentGateway
	// Enabling request accounting must not depend on the independent worker.
	StartDailyQuotaAccounting(context.Background())
	assert.True(t, dailyQuotaAccounting.Load())
	require.NoError(t, WaitComponentWorkers(context.Background()))

	started, release := make(chan struct{}), make(chan struct{})
	startComponentWorker(func() { close(started); <-release })
	<-started
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, WaitComponentWorkers(ctx), context.Canceled)
	close(release)
	require.NoError(t, WaitComponentWorkers(context.Background()))

	for _, tc := range []struct {
		component, lane string
		valid           bool
	}{
		{common.ComponentAll, "", true},
		{common.ComponentSync, "config", true},
		{common.ComponentSync, "daily_quota", true},
		{common.ComponentSync, "archive", true},
		{common.ComponentSync, "observations", true},
		{common.ComponentSync, "traces", false},
		{common.ComponentGateway, "config", false},
		{common.ComponentAll, "logs", false},
	} {
		t.Run(tc.component+"/"+tc.lane, func(t *testing.T) {
			common.AppComponent = tc.component
			t.Setenv("SYNC_LANE", tc.lane)
			if tc.valid {
				require.NoError(t, ValidateComponentWorkers())
			} else {
				require.Error(t, ValidateComponentWorkers())
			}
		})
	}
}

func TestComponentHeartbeatUsesGatewayAndIndependentLaneReports(t *testing.T) {
	db := useNodeSync(t)
	previousComponent := common.AppComponent
	common.AppComponent = common.ComponentSync
	t.Cleanup(func() { common.AppComponent = previousComponent })
	t.Setenv("SATELLITE_NODE_ID", "split-us")
	now := common.GetTimestamp()
	for _, tc := range []struct {
		key, node, component, lane string
		started, seen              int64
		progress                   SatelliteSyncProgress
	}{
		{"gateway-new", "split-us", common.ComponentGateway, "", now - 10, now, SatelliteSyncProgress{}},
		{"gateway-old", "split-us", common.ComponentGateway, "", now - 100, now, SatelliteSyncProgress{}},
		{"config", "split-us", common.ComponentSync, "config", now - 20, now, SatelliteSyncProgress{Config: SatelliteSyncLaneProgress{Digest: strings.Repeat("a", 64)}}},
		{"logs-new", "split-us", common.ComponentSync, "logs", now - 10, now, SatelliteSyncProgress{Logs: SatelliteSyncLaneProgress{AcknowledgedCount: 42}}},
		{"logs-old", "split-us", common.ComponentSync, "logs", now - 100, now, SatelliteSyncProgress{Logs: SatelliteSyncLaneProgress{AcknowledgedCount: 999}}},
		{"trace", "split-us", common.ComponentTrace, "", now - 20, now, SatelliteSyncProgress{Traces: SatelliteSyncLaneProgress{LastAckCount: 7}}},
		{"foreign", "other-node", common.ComponentSync, "logs", now - 1, now, SatelliteSyncProgress{Logs: SatelliteSyncLaneProgress{AcknowledgedCount: 888}}},
		{"stale", "split-us", common.ComponentSync, "daily_quota", now - 200, now - 100, SatelliteSyncProgress{DailyQuota: &model.DailyQuotaInitializationProgress{TotalCount: 100}}},
		{"jobs-stopped", "split-us", common.ComponentJobs, "", now - 50, now - 10, SatelliteSyncProgress{}},
		{"jobs-retired", "split-us", common.ComponentJobs, "", now - 200, now - 20, SatelliteSyncProgress{}},
	} {
		info := SystemInstanceInfo{
			SchemaVersion: 1,
			Node:          common.NodeIdentity{Name: tc.node},
			Component:     &SystemComponentIdentity{Name: tc.component, Lane: tc.lane, Instance: tc.key},
			Runtime:       SystemInstanceRuntimeInfo{StartedAt: tc.started, Version: tc.key},
			SatelliteSync: &tc.progress,
		}
		if strings.HasPrefix(tc.key, "jobs-") {
			info.Component.State, info.Component.StateChangedAt = SystemComponentStopped, tc.seen
			info.Component.ActiveRequests = common.GetPointer(int64(0))
		}
		if tc.key == "gateway-old" {
			info.Component.State, info.Component.StateChangedAt = SystemComponentDraining, now-1
			info.Component.ActiveRequests = common.GetPointer(int64(3))
		}
		require.NoError(t, model.UpsertSystemInstance(tc.key, info, tc.started, tc.seen))
	}
	info, err := currentSatelliteNodeInfo(context.Background())
	require.NoError(t, err)
	assert.Equal(t, "gateway-new", info.Runtime.Version)
	assert.Equal(t, "split-us", info.Node.Name)
	assert.Nil(t, info.Component, "the peer receives the stable logical node identity")
	assert.Equal(t, strings.Repeat("a", 64), info.SatelliteSync.Config.Digest)
	assert.EqualValues(t, 42, info.SatelliteSync.Logs.AcknowledgedCount)
	assert.Equal(t, 7, info.SatelliteSync.Traces.LastAckCount)
	assert.Nil(t, info.SatelliteSync.DailyQuota)
	components := map[string]SystemComponentSnapshot{}
	for _, snapshot := range info.Components {
		components[snapshot.Component.Instance] = snapshot
	}
	assert.Len(t, components, 8)
	assert.Equal(t, SystemComponentDraining, components["gateway-old"].Component.State)
	assert.EqualValues(t, 3, *components["gateway-old"].Component.ActiveRequests)
	assert.Equal(t, now-100, components["stale"].LastSeenAt, "a fresh node report does not refresh a stale component")
	assert.Equal(t, SystemComponentStopped, components["jobs-stopped"].Component.State)
	assert.NotContains(t, components, "jobs-retired")
	assert.NotContains(t, components, "foreign")
	require.NoError(t, db.Where("node_name IN ?", []string{"gateway-new", "gateway-old"}).Delete(&model.SystemInstance{}).Error)
	_, err = currentSatelliteNodeInfo(context.Background())
	require.Error(t, err, "a healthy background worker cannot keep a missing gateway online")
}

func TestSystemComponentLifecycleTracksHTTPAndWebSocket(t *testing.T) {
	database := useNodeSync(t)
	previousComponent := common.AppComponent
	systemComponentLifecycle.Lock()
	previousState, previousChanged := systemComponentLifecycle.state, systemComponentLifecycle.changedAt
	systemComponentLifecycle.state, systemComponentLifecycle.changedAt = SystemComponentStarting, common.GetTimestamp()
	systemComponentLifecycle.Unlock()
	common.AppComponent, common.NodeName = common.ComponentGateway, "component-lifecycle"
	t.Setenv("SATELLITE_ROLE", "")
	t.Setenv("SYNC_LANE", "")
	t.Cleanup(func() {
		common.AppComponent = previousComponent
		systemComponentLifecycle.Lock()
		systemComponentLifecycle.state, systemComponentLifecycle.changedAt = previousState, previousChanged
		systemComponentLifecycle.Unlock()
	})
	readReport := func() SystemInstanceInfo {
		t.Helper()
		var rows []model.SystemInstance
		require.NoError(t, database.Find(&rows).Error)
		require.Len(t, rows, 1)
		var info SystemInstanceInfo
		require.NoError(t, common.UnmarshalJsonStr(rows[0].Info, &info))
		require.NotNil(t, info.Component)
		return info
	}
	require.NoError(t, ReportCurrentSystemInstance())
	initial := readReport()
	assert.Equal(t, SystemComponentStarting, initial.Component.State)
	assert.EqualValues(t, 0, *initial.Component.ActiveRequests)

	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce atomic.Bool
	releaseHTTP := func() {
		if releaseOnce.CompareAndSwap(false, true) {
			close(release)
		}
	}
	defer releaseHTTP()
	server := httptest.NewServer(TrackSystemComponentRequests(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/held":
			close(entered)
			<-release
			_, _ = io.WriteString(w, "complete")
		case "/ws":
			conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if !assert.NoError(t, err) {
				return
			}
			defer conn.Close()
			_, _, _ = conn.ReadMessage()
		default:
			_, _ = fmt.Fprint(w, systemComponentRequests.Load())
		}
	})))
	defer func() { releaseHTTP(); server.Close() }()
	SetSystemComponentState(SystemComponentReady)
	require.NoError(t, ReportCurrentSystemInstance())
	ready := readReport()
	assert.Equal(t, SystemComponentReady, ready.Component.State)
	assert.Equal(t, initial.Component.Instance, ready.Component.Instance)
	assert.Equal(t, common.Version, ready.Runtime.Version)
	SetSystemComponentState(SystemComponentReady)
	require.NoError(t, ReportCurrentSystemInstance())
	assert.Equal(t, ready.Component.StateChangedAt, readReport().Component.StateChangedAt)

	httpDone := make(chan error, 1)
	go func() {
		response, err := server.Client().Get(server.URL + "/held")
		if err == nil {
			_, err = io.Copy(io.Discard, response.Body)
			_ = response.Body.Close()
		}
		httpDone <- err
	}()
	<-entered
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(server.URL, "http")+"/ws", nil)
	require.NoError(t, err)
	defer conn.Close()
	for _, path := range []string{"/internal/health", "/internal/metrics"} {
		response, err := server.Client().Get(server.URL + path)
		require.NoError(t, err)
		body, err := io.ReadAll(response.Body)
		_ = response.Body.Close()
		require.NoError(t, err)
		assert.Equal(t, "2", string(body), "health/metrics are excluded from active requests")
	}
	SetSystemComponentState(SystemComponentDraining)
	require.NoError(t, ReportCurrentSystemInstance())
	draining := readReport()
	assert.Equal(t, SystemComponentDraining, draining.Component.State)
	assert.EqualValues(t, 2, *draining.Component.ActiveRequests)
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	require.ErrorIs(t, WaitSystemComponentRequests(canceled), context.Canceled)
	releaseHTTP()
	require.NoError(t, <-httpDone)
	ctx, stop := context.WithTimeout(context.Background(), 5*time.Second)
	defer stop()
	require.NoError(t, server.Config.Shutdown(ctx))
	assert.EqualValues(t, 1, systemComponentRequests.Load(), "HTTP shutdown does not join a held WebSocket handler")
	require.ErrorIs(t, WaitSystemComponentRequests(canceled), context.Canceled)
	require.NoError(t, conn.Close())
	require.NoError(t, WaitSystemComponentRequests(ctx))
	SetSystemComponentState(SystemComponentStopped)
	require.NoError(t, ReportCurrentSystemInstance())
	stopped := readReport()
	assert.Equal(t, SystemComponentStopped, stopped.Component.State)
	assert.EqualValues(t, 0, *stopped.Component.ActiveRequests)
	assert.Equal(t, initial.Component.Instance, stopped.Component.Instance)
	require.ErrorIs(t, ReportCurrentSystemInstanceContext(canceled), context.Canceled)
	assert.Equal(t, SystemComponentStopped, readReport().Component.State, "a failed heartbeat is not a new persisted status")
}

// storedSyncTopics is the id of the newest sync task of each topic.
func storedSyncTopics(t *testing.T) map[string]int64 {
	t.Helper()
	revisions, err := model.GetLatestSyncRevisions()
	require.NoError(t, err)
	return revisions
}

// Every bump adds its own pending task, none of them deduplicated against
// the active ones, so no write is lost.
func TestBumpSyncTopicAddsAPendingTask(t *testing.T) {
	useNodeSync(t)
	common.NodeName = "node-a"
	model.BumpSyncTopic("alpha")
	model.BumpSyncTopic("beta")
	first := storedSyncTopics(t)
	require.Len(t, first, 2)

	common.NodeName = "node-b"
	model.BumpSyncTopic("alpha")
	second := storedSyncTopics(t)
	assert.Greater(t, second["alpha"], first["alpha"])
	assert.Equal(t, first["beta"], second["beta"])

	var tasks []model.SystemTask
	require.NoError(t, model.DB.Order("id").Find(&tasks).Error)
	require.Len(t, tasks, 3)
	for index, want := range []struct{ taskType, node string }{{"sync_alpha", "node-a"}, {"sync_beta", "node-a"}, {"sync_alpha", "node-b"}} {
		assert.Equal(t, want.taskType, tasks[index].Type)
		assert.Equal(t, model.SystemTaskStatusPending, tasks[index].Status)
		assert.Nil(t, tasks[index].ActiveKey)
		assert.JSONEq(t, `{"node":"`+want.node+`"}`, tasks[index].Payload)
	}
}

func TestNodeSyncReloadsTopicsWhoseRevisionChanged(t *testing.T) {
	useNodeSync(t)
	ctx := context.Background()
	reloads := map[string]int{}
	var betaErr error
	bumpDuringAlpha := false
	RegisterSyncTopic("alpha", func(context.Context) error {
		reloads["alpha"]++
		if bumpDuringAlpha {
			bumpDuringAlpha = false
			model.BumpSyncTopic("alpha")
		}
		return nil
	})
	RegisterSyncTopic("beta", func(context.Context) error {
		reloads["beta"]++
		return betaErr
	})

	// Topics never applied load on the first tick; then nothing changed.
	require.True(t, syncNodeTopics(ctx))
	require.False(t, syncNodeTopics(ctx))
	assert.Equal(t, map[string]int{"alpha": 1, "beta": 1}, reloads)

	model.BumpSyncTopic("alpha")
	require.True(t, syncNodeTopics(ctx))
	require.False(t, syncNodeTopics(ctx))
	assert.Equal(t, map[string]int{"alpha": 2, "beta": 1}, reloads)
	assert.Equal(t, storedSyncTopics(t)["alpha"], NodeSyncStates()["alpha"].Revision)

	// A failed reload keeps the revision applied before, records the error and
	// runs again on the next tick.
	applied := NodeSyncStates()["beta"]
	betaErr = errors.New("database is down")
	model.BumpSyncTopic("beta")
	require.True(t, syncNodeTopics(ctx))
	failed := NodeSyncStates()["beta"]
	assert.Equal(t, applied.Revision, failed.Revision)
	assert.Equal(t, applied.AppliedAt, failed.AppliedAt)
	assert.Equal(t, "database is down", failed.Error)
	require.True(t, syncNodeTopics(ctx))
	assert.Equal(t, 3, reloads["beta"])
	betaErr = nil
	require.True(t, syncNodeTopics(ctx))
	require.False(t, syncNodeTopics(ctx))
	recovered := NodeSyncStates()["beta"]
	assert.Equal(t, storedSyncTopics(t)["beta"], recovered.Revision)
	assert.Empty(t, recovered.Error)

	// A write during the reload runs it again on the next tick.
	bumpDuringAlpha = true
	model.BumpSyncTopic("alpha")
	require.True(t, syncNodeTopics(ctx))
	require.True(t, syncNodeTopics(ctx))
	require.False(t, syncNodeTopics(ctx))
	assert.Equal(t, 4, reloads["alpha"])
}

func TestNodeSyncAppliesAnOptionAnotherNodeWrote(t *testing.T) {
	database := useNodeSync(t)
	originalOptions := common.OptionMap
	common.OptionMap = map[string]string{}
	originalInstances, err := common.Marshal(request_plugin_setting.GetInstances())
	require.NoError(t, err)
	t.Cleanup(func() {
		common.OptionMap = originalOptions
		require.NoError(t, config.UpdateConfigFromMap(config.GlobalConfig.Get("request_plugin_setting"), map[string]string{"instances": string(originalInstances)}))
	})
	RegisterSyncTopic(model.SyncTopicOptions, func(context.Context) error { return model.LoadOptionsFromDatabase() })
	require.True(t, syncNodeTopics(context.Background()))

	// Another node saves a request plugin instance and bumps the topic.
	instances := `[{"id":"rp_remote","name":"Remote","plugin":"request-filter","enabled":true,"global":true,"groups":[],"models":[],"config":{}}]`
	require.NoError(t, database.Create(&model.Option{Key: request_plugin_setting.InstancesOption, Value: instances}).Error)
	model.BumpSyncTopic(model.SyncTopicOptions)

	require.True(t, syncNodeTopics(context.Background()))
	applied := request_plugin_setting.GetInstances()
	require.Len(t, applied, 1)
	assert.Equal(t, "rp_remote", applied[0].ID)
	assert.Equal(t, instances, common.OptionMap[request_plugin_setting.InstancesOption])
}

// Each node is judged by the topics it keeps: the status lists those of this
// node and of every online node, and a node that reports other topics but not
// one reads that data straight from the database, so it is synced.
func TestOnlyLocalMasterReportsTraceImport(t *testing.T) {
	useNodeSync(t)
	previous := common.IsMasterNode
	t.Cleanup(func() { common.IsMasterNode = previous })
	common.IsMasterNode = true
	common.NodeName = "home"
	t.Setenv("SATELLITE_ROLE", "primary")
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	t.Setenv("TRACE_INBOX_PROGRESS_DIR", dir)
	now := common.GetTimestamp()
	for _, name := range []string{"home", "worker"} {
		require.NoError(t, model.UpsertSystemInstance(name, map[string]any{"schema_version": 1}, now, now))
	}
	raw, err := common.Marshal(map[string]any{"started_at": now - 150, "updated_at": now - 42, "queue": TraceInboxQueue{Batches: 6, Bytes: 8192, MaxBytes: 16384, OldestAt: now - 60}, "extra": "private"})
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "import.json"), raw, 0600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "receive.json"), []byte("broken"), 0600))
	status, err := GetNodeSyncStatus()
	require.NoError(t, err)
	require.Len(t, status.Nodes, 2)
	progress := status.Nodes[0].TraceInbox
	require.NotNil(t, progress)
	require.NotNil(t, progress.Import)
	assert.Equal(t, now-42, progress.Import.UpdatedAt)
	require.NotNil(t, progress.Import.Queue)
	assert.Equal(t, 6, progress.Import.Queue.Batches)
	assert.Nil(t, progress.Receive)
	assert.Nil(t, status.Nodes[1].TraceInbox)
	data, err := common.Marshal(progress)
	require.NoError(t, err)
	assert.NotContains(t, string(data), "private")
	common.IsMasterNode = false
	status, err = GetNodeSyncStatus()
	require.NoError(t, err)
	assert.Nil(t, status.Nodes[0].TraceInbox)
}

func TestNodeSyncStatusComparesEveryNodeWithTheLatestRevision(t *testing.T) {
	useNodeSync(t)
	noop := func(context.Context) error { return nil }
	RegisterSyncTopic("beta", noop)
	RegisterSyncTopic("alpha", noop)
	require.NoError(t, model.DB.Create(&[]model.SystemTask{
		{ID: 10, TaskID: "alpha-old", Type: "sync_alpha", Status: model.SystemTaskStatusSucceeded, Payload: `{"node":"node-b"}`, CreatedAt: 90},
		{ID: 20, TaskID: "alpha", Type: "sync_alpha", Status: model.SystemTaskStatusPending, Payload: `{"node":"node-a"}`, CreatedAt: 100},
		{ID: 30, TaskID: "gamma", Type: "sync_gamma", Status: model.SystemTaskStatusPending, Payload: `{"node":"node-b"}`, CreatedAt: 110},
	}).Error)
	now := common.GetTimestamp()
	require.NoError(t, model.UpsertSystemInstance("node-b", map[string]any{"sync": map[string]NodeSyncTopicState{
		"alpha": {Revision: 20, AppliedAt: 50},
		"beta":  {Revision: 0, AppliedAt: 60},
		"gamma": {Revision: 10, AppliedAt: 70},
	}}, now, now))
	require.NoError(t, model.UpsertSystemInstance("node-a", map[string]any{"sync": map[string]NodeSyncTopicState{
		"alpha": {Revision: 10, AppliedAt: 40, Error: "reload failed", Errors: map[string]string{"incho": "compile error"}},
	}}, now, now))
	require.NoError(t, model.UpsertSystemInstance("node-c", map[string]any{"schema_version": 1}, now-200, now-model.SystemInstanceStaleAfterSeconds-1))
	// An offline node's topics are not listed.
	require.NoError(t, model.UpsertSystemInstance("node-d", map[string]any{"sync": map[string]NodeSyncTopicState{
		"delta": {Revision: 40, AppliedAt: 80},
	}}, now-200, now-model.SystemInstanceStaleAfterSeconds-1))
	// Independent databases must not invent topics or join this comparison,
	// even if an older stored heartbeat contains their local revisions.
	require.NoError(t, model.UpsertSystemInstance("satellite", SystemInstanceInfo{
		Role: SystemInstanceRoleInfo{IsSatellite: true},
		Sync: map[string]NodeSyncTopicState{"private-topic": {Revision: 999, AppliedAt: now}},
	}, now, now))

	status, err := GetNodeSyncStatus()
	require.NoError(t, err)
	assert.Equal(t, []NodeSyncTopic{
		{Topic: "alpha", Revision: 20, UpdatedAt: 100, UpdatedBy: "node-a"},
		{Topic: "beta"},
		{Topic: "gamma", Revision: 30, UpdatedAt: 110, UpdatedBy: "node-b"},
	}, status.Topics)
	none := map[string]string{}
	assert.Equal(t, []NodeSyncNode{
		{NodeName: "node-a", Online: true, Topics: map[string]NodeSyncNodeTopic{
			"alpha": {AppliedAt: 40, Error: "reload failed", Errors: map[string]string{"incho": "compile error"}},
			"beta":  {Synced: true, Errors: none},
			"gamma": {Synced: true, Errors: none},
		}},
		{NodeName: "node-b", Online: true, Topics: map[string]NodeSyncNodeTopic{
			"alpha": {Synced: true, AppliedAt: 50, Errors: none},
			"beta":  {Synced: true, AppliedAt: 60, Errors: none},
			"gamma": {AppliedAt: 70, Errors: none},
		}},
		{NodeName: "node-c", Online: false, Topics: map[string]NodeSyncNodeTopic{
			"alpha": {Errors: none},
			"beta":  {Errors: none},
			"gamma": {Errors: none},
		}},
		{NodeName: "node-d", Online: false, Topics: map[string]NodeSyncNodeTopic{
			"alpha": {Synced: true, Errors: none},
			"beta":  {Synced: true, Errors: none},
			"gamma": {Synced: true, Errors: none},
		}},
	}, status.Nodes)
	encoded, err := common.Marshal(status.Nodes[2].Topics["beta"])
	require.NoError(t, err)
	assert.JSONEq(t, `{"synced":false,"applied_at":0,"error":"","errors":{}}`, string(encoded))
}

// The master marks a topic's sync tasks done once every online node that
// keeps the topic has applied them. The newest waiting task shows how many
// have, and the error of a node whose reload fails; a topic no online node
// keeps waits for nobody.
func TestMasterFinishesSyncTasksEveryOnlineNodeApplied(t *testing.T) {
	useNodeSync(t)
	for _, topic := range []string{"alpha", "alpha", "alpha", "beta", "gamma"} {
		model.BumpSyncTopic(topic)
	}
	_, err := model.CreateSystemTask(model.SystemTaskTypeChannelTest, nil, nil)
	require.NoError(t, err)
	var created []model.SystemTask
	require.NoError(t, model.DB.Order("id").Find(&created).Error)
	require.Len(t, created, 6)
	alpha, gamma := []int64{created[0].ID, created[1].ID, created[2].ID}, created[4].ID
	now := common.GetTimestamp()
	report := func(node string, lastSeen int64, sync map[string]NodeSyncTopicState) {
		require.NoError(t, model.UpsertSystemInstance(node, map[string]any{"sync": sync}, now, lastSeen))
	}
	report("node-a", now, map[string]NodeSyncTopicState{"alpha": {Revision: alpha[2], AppliedAt: now}})
	report("node-b", now, map[string]NodeSyncTopicState{"alpha": {Revision: alpha[1], AppliedAt: now}, "gamma": {Error: "database is down"}})
	// An offline node waits for nothing.
	report("node-c", now-model.SystemInstanceStaleAfterSeconds-1, map[string]NodeSyncTopicState{"alpha": {AppliedAt: now}, "beta": {AppliedAt: now}})
	require.NoError(t, model.UpsertSystemInstance("satellite", SystemInstanceInfo{
		Role: SystemInstanceRoleInfo{IsSatellite: true},
		Sync: map[string]NodeSyncTopicState{"alpha": {Revision: 0}, "beta": {Revision: 0}},
	}, now, now))
	type view struct {
		status model.SystemTaskStatus
		state  string
		error  string
	}
	requireTasks := func(want []view) {
		t.Helper()
		var tasks []model.SystemTask
		require.NoError(t, model.DB.Order("id").Find(&tasks).Error)
		require.Len(t, tasks, len(want))
		for index, task := range tasks {
			assert.Equal(t, want[index].status, task.Status, task.Type)
			assert.Equal(t, want[index].error, task.Error, task.Type)
			if want[index].state == "" {
				assert.Empty(t, task.State, task.Type)
			} else {
				assert.JSONEq(t, want[index].state, task.State, task.Type)
			}
		}
	}

	finishAppliedSyncTasks()
	requireTasks([]view{
		{model.SystemTaskStatusSucceeded, `{"total":2,"processed":2,"progress":100}`, ""},
		{model.SystemTaskStatusSucceeded, `{"total":2,"processed":2,"progress":100}`, ""},
		{model.SystemTaskStatusPending, `{"total":2,"processed":1,"progress":50}`, ""},
		{model.SystemTaskStatusSucceeded, `{"total":0,"processed":0,"progress":100}`, ""},
		{model.SystemTaskStatusPending, `{"total":1,"processed":0,"progress":0}`, "node-b: database is down"},
		{model.SystemTaskStatusPending, "", ""},
	})

	report("node-b", now, map[string]NodeSyncTopicState{"alpha": {Revision: alpha[2], AppliedAt: now}, "gamma": {Revision: gamma, AppliedAt: now}})
	finishAppliedSyncTasks()
	requireTasks([]view{
		{model.SystemTaskStatusSucceeded, `{"total":2,"processed":2,"progress":100}`, ""},
		{model.SystemTaskStatusSucceeded, `{"total":2,"processed":2,"progress":100}`, ""},
		{model.SystemTaskStatusSucceeded, `{"total":2,"processed":2,"progress":100}`, ""},
		{model.SystemTaskStatusSucceeded, `{"total":0,"processed":0,"progress":100}`, ""},
		{model.SystemTaskStatusSucceeded, `{"total":1,"processed":1,"progress":100}`, ""},
		{model.SystemTaskStatusPending, "", ""},
	})
}

// A topic whose startup load failed is not marked applied at startup: the
// node reports the error and the first tick loads the topic again.
func TestNodeSyncReloadsATopicWhoseStartupLoadFailed(t *testing.T) {
	useNodeSync(t)
	reloads := map[string]int{}
	for _, topic := range []string{"alpha", "beta"} {
		RegisterSyncTopic(topic, func(context.Context) error {
			reloads[topic]++
			return nil
		})
		model.BumpSyncTopic(topic)
	}
	ReadStartupSyncRevisions()
	SyncTopicLoadFailed("beta", errors.New("database is down"))
	applyStartupSyncRevisions()

	states := NodeSyncStates()
	stored := storedSyncTopics(t)
	assert.Equal(t, stored["alpha"], states["alpha"].Revision)
	assert.NotZero(t, states["alpha"].AppliedAt)
	assert.Zero(t, states["beta"].AppliedAt)
	assert.Equal(t, "database is down", states["beta"].Error)

	require.True(t, syncNodeTopics(context.Background()))
	assert.Equal(t, map[string]int{"beta": 1}, reloads)
	recovered := NodeSyncStates()["beta"]
	assert.Equal(t, stored["beta"], recovered.Revision)
	assert.NotZero(t, recovered.AppliedAt)
	assert.Empty(t, recovered.Error)
}

// Without the startup revisions every registered topic stays unapplied, and
// the node reports each one as not synced until the first tick loads it.
func TestNodeSyncWithoutStartupRevisionsReportsEveryTopicUnapplied(t *testing.T) {
	useNodeSync(t)
	RegisterSyncTopic("alpha", func(context.Context) error { return nil })
	applyStartupSyncRevisions()

	state, ok := NodeSyncStates()["alpha"]
	require.True(t, ok)
	assert.Zero(t, state.AppliedAt)
	require.True(t, syncNodeTopics(context.Background()))
	assert.NotZero(t, NodeSyncStates()["alpha"].AppliedAt)
}

// An OAuth provider write and its topic bump share a transaction, as nothing
// else reloads the providers on other nodes: a write whose bump fails is not
// stored.
func TestOAuthProviderWritesBumpTheirTopicInTheSameTransaction(t *testing.T) {
	database := useNodeSync(t)
	tables := []any{&model.CustomOAuthProvider{}, &model.UserOAuthBinding{}}
	require.NoError(t, database.AutoMigrate(tables...))
	t.Cleanup(func() { require.NoError(t, database.Migrator().DropTable(tables...)) })
	revision := func() int64 { return storedSyncTopics(t)[model.SyncTopicOAuthProviders] }
	provider := &model.CustomOAuthProvider{
		Name: "Example", Slug: "example", ClientId: "client", ClientSecret: "secret",
		AuthorizationEndpoint: "https://id.example.com/authorize", TokenEndpoint: "https://id.example.com/token",
		UserInfoEndpoint: "https://id.example.com/userinfo",
	}

	require.NoError(t, model.CreateCustomOAuthProvider(provider))
	created := revision()
	assert.NotZero(t, created)
	provider.Name = "Renamed"
	require.NoError(t, model.UpdateCustomOAuthProvider(provider))
	updated := revision()
	assert.NotEqual(t, created, updated)
	require.NoError(t, model.DeleteCustomOAuthProvider(provider.Id))
	assert.NotEqual(t, updated, revision())

	require.NoError(t, database.Migrator().DropTable(&model.SystemTask{}))
	failing := &model.CustomOAuthProvider{
		Name: "Lost", Slug: "lost", ClientId: "client", ClientSecret: "secret",
		AuthorizationEndpoint: "https://id.example.com/authorize", TokenEndpoint: "https://id.example.com/token",
		UserInfoEndpoint: "https://id.example.com/userinfo",
	}
	require.Error(t, model.CreateCustomOAuthProvider(failing))
	require.NoError(t, database.AutoMigrate(&model.SystemTask{}))
	var count int64
	require.NoError(t, database.Model(&model.CustomOAuthProvider{}).Where("slug = ?", "lost").Count(&count).Error)
	assert.Zero(t, count, "a provider whose bump failed is not stored")
}

func TestNodeSyncCapsWhatTheRegistryRowCarries(t *testing.T) {
	useNodeSync(t)
	common.NodeName = "node-caps"
	long := strings.Repeat("é", 400)
	loadErrors := map[string]string{}
	for i := range 60 {
		loadErrors[fmt.Sprintf("plugin-%02d", i)] = long
	}
	SetSyncTopicErrors(model.SyncTopicPlugins, loadErrors)
	RegisterSyncTopic(model.SyncTopicPlugins, func(context.Context) error { return errors.New(long) })
	require.True(t, syncNodeTopics(context.Background()))
	require.NoError(t, ReportCurrentSystemInstance())

	instances, err := model.ListSystemInstances()
	require.NoError(t, err)
	require.Len(t, instances, 1)
	var info SystemInstanceInfo
	require.NoError(t, common.UnmarshalJsonStr(instances[0].Info, &info))
	state := info.Sync[model.SyncTopicPlugins]
	assert.Zero(t, state.AppliedAt)
	assert.Equal(t, 300, utf8.RuneCountInString(state.Error))
	require.Len(t, state.Errors, 50)
	assert.Contains(t, state.Errors, "plugin-49")
	assert.NotContains(t, state.Errors, "plugin-50")
	for _, message := range state.Errors {
		assert.Equal(t, 300, utf8.RuneCountInString(message))
	}
}

func TestSatelliteInstanceHeartbeatPreservesIdentityAndNewestProcess(t *testing.T) {
	database := useNodeSync(t)
	common.NodeName = "home"
	now := common.GetTimestamp()
	require.NoError(t, model.UpsertSystemInstance("home", map[string]any{"primary": true}, now-200, now))
	info := &SystemInstanceInfo{
		SchemaVersion: 1,
		Node:          common.NodeIdentity{Name: "test-us2", Source: common.NodeNameSourceManual, ManuallyConfigured: true},
		Role:          SystemInstanceRoleInfo{IsMaster: true, IsSatellite: true},
		Runtime:       SystemInstanceRuntimeInfo{Version: "old", GOOS: "linux", GOARCH: "amd64", StartedAt: now - 100},
		Host:          SystemInstanceHostInfo{Hostname: "satellite-host"},
		Resources:     SystemInstanceResources{CPU: SystemInstanceResourceUsage{UsagePercent: 12.5}},
		Sync:          map[string]NodeSyncTopicState{"private-topic": {Revision: 999, Error: "private-sync-error"}},
		Extra:         map[string]any{"private-credential": "must-not-copy"},
		SatelliteSync: &SatelliteSyncProgress{UpdatedAt: now, Config: SatelliteSyncLaneProgress{LastSuccessAt: now - 1, Digest: strings.Repeat("a", 64)}, Logs: SatelliteSyncLaneProgress{LastAckCount: 64, LastFailureAt: now - 2, ErrorCode: "sync_failed"}},
	}
	ctx := context.Background()
	require.NoError(t, RecordSatelliteSystemInstance(ctx, "test-us2", info, now))
	var stored model.SystemInstance
	require.NoError(t, database.First(&stored, "node_name = ?", "test-us2").Error)
	assert.Equal(t, now, stored.LastSeenAt)
	assert.Equal(t, now-100, stored.StartedAt)
	assert.NotContains(t, stored.Info, "private-")
	assert.NotContains(t, stored.Info, "must-not-copy")
	var received SystemInstanceInfo
	require.NoError(t, common.UnmarshalJsonStr(stored.Info, &received))
	assert.True(t, received.Role.IsSatellite)
	assert.False(t, received.Role.IsMaster)
	assert.Empty(t, received.Sync)
	assert.Empty(t, received.Extra)
	require.NotNil(t, received.SatelliteSync)
	assert.Equal(t, 64, received.SatelliteSync.Logs.LastAckCount)
	assert.Nil(t, received.SatelliteSync.DailyQuota, "old nodes remain readable without initialization telemetry")
	assert.Nil(t, received.ConsumeLogging, "old heartbeats do not invent local log-collection evidence")
	assert.Equal(t, "old", received.Runtime.Version)
	assert.Equal(t, 12.5, received.Resources.CPU.UsagePercent)
	assert.NotEmpty(t, info.Extra, "receipt sanitization must not mutate the caller's snapshot")
	assert.Equal(t, model.SystemInstanceStatusOnline, stored.ToResponse(now+90).Status)
	assert.Equal(t, model.SystemInstanceStatusStale, stored.ToResponse(now+91).Status)

	newer := *info
	newer.Runtime.StartedAt, newer.Runtime.Version = now-50, "new"
	newer.Resources.CPU.UsagePercent = 3
	newer.Components = []SystemComponentSnapshot{
		{Component: SystemComponentIdentity{Name: common.ComponentGateway, Instance: "gateway-new", State: SystemComponentReady, StateChangedAt: now - 50, ActiveRequests: common.GetPointer(int64(0))}, Runtime: newer.Runtime, Host: info.Host, LastSeenAt: now},
		{Component: SystemComponentIdentity{Name: common.ComponentGateway, Instance: "gateway-old", State: SystemComponentDraining, StateChangedAt: now - 1, ActiveRequests: common.GetPointer(int64(3))}, Runtime: info.Runtime, Host: info.Host, LastSeenAt: now},
		{Component: SystemComponentIdentity{Name: common.ComponentTrace, Instance: "trace-stale"}, Runtime: SystemInstanceRuntimeInfo{Version: "trace-old", StartedAt: now - 300}, Host: info.Host, LastSeenAt: now - 100},
	}
	require.NoError(t, RecordSatelliteSystemInstance(ctx, "test-us2", &newer, now+10))
	require.NoError(t, RecordSatelliteSystemInstance(ctx, "test-us2", info, now+20))
	stale := newer
	stale.Runtime.Version = "outdated-sample"
	require.NoError(t, RecordSatelliteSystemInstance(ctx, "test-us2", &stale, now+5))
	stored = model.SystemInstance{}
	require.NoError(t, database.First(&stored, "node_name = ?", "test-us2").Error)
	assert.Equal(t, now-50, stored.StartedAt)
	assert.Equal(t, now+10, stored.LastSeenAt, "a draining old process must not keep its replacement online")
	require.NoError(t, common.UnmarshalJsonStr(stored.Info, &received))
	assert.Equal(t, "new", received.Runtime.Version)
	assert.Equal(t, 3.0, received.Resources.CPU.UsagePercent)
	assert.Equal(t, newer.Components, received.Components)
	assert.Equal(t, now-100, received.Components[2].LastSeenAt, "receipt time never refreshes an individual component")
	newer.SatelliteSync = &SatelliteSyncProgress{
		UpdatedAt:  now,
		Logs:       SatelliteSyncLaneProgress{AcknowledgedCount: 120, RatePerSecond: 2, BytesPerSecond: 4096, RateWindowSeconds: 60},
		DailyQuota: &model.DailyQuotaInitializationProgress{UpdatedAt: now, ProcessedCount: 40, RemainingCount: 60, TotalCount: 100, PendingSyncCount: 3, SnapshotAt: now - 1},
	}
	newer.ConsumeLogging = &model.SatelliteConsumeLogging{Enabled: true, Since: now - 86400}
	require.NoError(t, RecordSatelliteSystemInstance(ctx, "test-us2", &newer, now+21))
	require.NoError(t, database.First(&stored, "node_name = ?", "test-us2").Error)
	received = SystemInstanceInfo{}
	require.NoError(t, common.UnmarshalJsonStr(stored.Info, &received))
	assert.Equal(t, newer.SatelliteSync, received.SatelliteSync, "independent transfer and local-initialization progress survive heartbeat storage")
	assert.Equal(t, newer.ConsumeLogging, received.ConsumeLogging, "local continuous collection evidence survives heartbeat storage and process restarts")

	for _, tc := range []struct {
		name   string
		change func(*SystemComponentSnapshot)
	}{
		{"unknown component", func(s *SystemComponentSnapshot) { s.Component.Name = "unknown" }},
		{"invalid lane", func(s *SystemComponentSnapshot) { s.Component.Lane = "logs" }},
		{"unknown state", func(s *SystemComponentSnapshot) { s.Component.State = "updated" }},
		{"invalid instance", func(s *SystemComponentSnapshot) { s.Component.Instance = "../credential" }},
		{"negative active", func(s *SystemComponentSnapshot) { s.Component.ActiveRequests = common.GetPointer(int64(-1)) }},
		{"stopped active", func(s *SystemComponentSnapshot) {
			s.Component.State = SystemComponentStopped
			s.Component.ActiveRequests = common.GetPointer(int64(1))
		}},
		{"future heartbeat", func(s *SystemComponentSnapshot) { s.LastSeenAt = now + 91 }},
		{"invalid change time", func(s *SystemComponentSnapshot) { s.Component.StateChangedAt = s.Runtime.StartedAt - 1 }},
		{"oversized version", func(s *SystemComponentSnapshot) { s.Runtime.Version = strings.Repeat("x", 257) }},
		{"invalid host", func(s *SystemComponentSnapshot) { s.Host.Hostname = "host\nprivate" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			invalid := newer
			invalid.Components = []SystemComponentSnapshot{newer.Components[0]}
			tc.change(&invalid.Components[0])
			require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &invalid, now), ErrInvalidSatelliteInstance)
		})
	}
	duplicate := newer
	duplicate.Components = []SystemComponentSnapshot{newer.Components[0], newer.Components[0]}
	require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &duplicate, now), ErrInvalidSatelliteInstance)
	oversized := newer
	oversized.Components = make([]SystemComponentSnapshot, 65)
	require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &oversized, now), ErrInvalidSatelliteInstance)

	for _, invalid := range []SystemInstanceInfo{
		{SchemaVersion: 1, Node: common.NodeIdentity{Name: "home"}, Role: info.Role, Runtime: info.Runtime},
		{SchemaVersion: 1, Node: info.Node, Role: info.Role, Runtime: SystemInstanceRuntimeInfo{StartedAt: now + 91}},
		{SchemaVersion: 1, Node: info.Node, Runtime: info.Runtime},
	} {
		require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &invalid, now), ErrInvalidSatelliteInstance)
	}
	invalidProgress := *info
	invalidProgress.SatelliteSync = &SatelliteSyncProgress{UpdatedAt: now, Logs: SatelliteSyncLaneProgress{ErrorCode: "private-credential"}}
	require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &invalidProgress, now), ErrInvalidSatelliteInstance)
	for _, lane := range []SatelliteSyncLaneProgress{
		{UpdatedAt: now + 91}, {LastStartedAtMS: (now + 91) * 1000},
		{LastTransferAtMS: (now + 91) * 1000}, {LastTransferAtMS: -1},
		{AcknowledgedCount: -1}, {RateWindowSeconds: 61}, {RatePerSecond: -1},
		{RatePerSecond: math.NaN()}, {BytesPerSecond: math.Inf(1)},
	} {
		invalidProgress.SatelliteSync = &SatelliteSyncProgress{UpdatedAt: now, Logs: lane}
		require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &invalidProgress, now), ErrInvalidSatelliteInstance)
	}
	for _, daily := range []model.DailyQuotaInitializationProgress{
		{UpdatedAt: now + 91}, {SnapshotAt: now + 91}, {ProcessedCount: -1},
		{ProcessedCount: 2, RemainingCount: 1, TotalCount: 2}, {PendingSyncCount: 1},
		{ErrorCode: "private-error"},
	} {
		invalidProgress.SatelliteSync = &SatelliteSyncProgress{DailyQuota: &daily}
		require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &invalidProgress, now), ErrInvalidSatelliteInstance)
	}
	for _, logging := range []model.SatelliteConsumeLogging{
		{Since: -1}, {Enabled: true, Since: now + 91}, {Enabled: true},
	} {
		invalidLogging := *info
		invalidLogging.ConsumeLogging = &logging
		require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "test-us2", &invalidLogging, now), ErrInvalidSatelliteInstance)
	}
	self := *info
	self.Node.Name = "home"
	require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "home", &self, now), ErrInvalidSatelliteInstance)
	self.Node.Name = "HOME"
	require.ErrorIs(t, RecordSatelliteSystemInstance(ctx, "HOME", &self, now), ErrInvalidSatelliteInstance)
	require.NoError(t, RecordSatelliteSystemInstance(ctx, "test-us2", nil, now+30), "legacy sync without heartbeat remains compatible")
	var primary model.SystemInstance
	require.NoError(t, database.First(&primary, "node_name = ?", "home").Error)
	assert.JSONEq(t, `{"primary":true}`, primary.Info)
	assert.Equal(t, now, primary.LastSeenAt)
	var count int64
	require.NoError(t, database.Model(&model.SystemInstance{}).Count(&count).Error)
	assert.EqualValues(t, 2, count)
	// A case-insensitive database must not turn a separately authenticated
	// satellite identity into an update of another node's existing row.
	alias := newer
	alias.Node.Name = "TEST-US2"
	alias.Runtime.StartedAt, alias.Runtime.Version = now-1, "different-node"
	err := RecordSatelliteSystemInstance(ctx, "TEST-US2", &alias, now+30)
	if common.UsingMainDatabase(common.DatabaseTypeMySQL) {
		require.Error(t, err)
	} else {
		require.NoError(t, err)
	}
	stored = model.SystemInstance{}
	require.NoError(t, database.First(&stored, "node_name = ?", "test-us2").Error)
	assert.Equal(t, "test-us2", stored.NodeName)
	assert.Equal(t, now+21, stored.LastSeenAt)
	require.NoError(t, common.UnmarshalJsonStr(stored.Info, &received))
	assert.Equal(t, "new", received.Runtime.Version)
}

func TestChannelMonitoringSnapshots(t *testing.T) {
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
			db, err := gorm.Open(driver)
			require.NoError(t, err)
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(1)
			defer sqlDB.Close()
			tables := []any{&model.ChannelPerfMetric{}, &model.KeyUsageArchive{}, &model.KeyUsageBucketVersion{}, &model.Log{}}
			for _, table := range tables {
				require.False(t, db.Migrator().HasTable(table), "requires a clean isolated database")
			}
			require.NoError(t, db.AutoMigrate(tables...))
			defer func() { assert.NoError(t, db.Migrator().DropTable(tables...)) }()
			before, logs := model.DB, model.LOG_DB
			m, l := common.MainDatabaseType(), common.LogDatabaseType()
			redisBefore, enabled := common.RDB, common.RedisEnabled
			t.Setenv("SATELLITE_ROLE", "primary")
			common.SetDatabaseTypes(kind, kind)
			model.DB, model.LOG_DB = db, db
			common.RDB, common.RedisEnabled = redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()}), true
			defer func() {
				assert.NoError(t, common.RDB.Close())
				common.RDB, common.RedisEnabled = redisBefore, enabled
				model.DB, model.LOG_DB = before, logs
				common.SetDatabaseTypes(m, l)
			}()
			now := time.Now().Add(-2 * time.Hour).Unix()
			require.NoError(t, db.Create(&[]model.Log{
				{Type: model.LogTypeConsume, CreatedAt: now, ChannelId: 2, Quota: 110, PromptTokens: 100, CompletionTokens: 7},
				{Type: model.LogTypeRefund, CreatedAt: now, ChannelId: 2, Quota: 20},
				{Type: model.LogTypeConsume, CreatedAt: now, ChannelId: 3, Quota: 900},
			}).Error)
			require.NoError(t, db.Create(&model.KeyUsageArchive{Identity: "event", SourceNode: "test", ReservationID: "sample", StartedAt: now * 1000, ChannelID: 2, KeyIdentity: strings.Repeat("a", 64), Status: "finished", InputTokens: 100, OutputTokens: 7}).Error)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var reports channelMonitoringReports
			reports.start(ctx)
			first, ready, managed := reports.request(2, 720, false)
			require.True(t, managed)
			require.Nil(t, first)
			require.NotNil(t, ready)
			<-ready
			snapshot, pending, ok := reports.request(2, 720, false)
			require.True(t, ok)
			require.Nil(t, pending)
			require.NotNil(t, snapshot)
			require.NoError(t, snapshot.UsageErr)
			require.NoError(t, snapshot.ReportErr)
			assert.EqualValues(t, 90, snapshot.Usage.RecordedUsedQuota)
			assert.EqualValues(t, 7, snapshot.Usage.RecordedOutputTokens)
			require.Len(t, snapshot.Report.Keys, 1)
			assert.EqualValues(t, 1, snapshot.Report.Keys[0].RequestCount)
			assert.EqualValues(t, 100, snapshot.Report.Keys[0].InputTokens)
			// Leave the console, then record a late correction. An idle tick
			// shouldn't scan the month. Reopening must refresh it immediately.
			require.NoError(t, db.Create(&model.Log{Type: model.LogTypeRefund, ChannelId: 2, CreatedAt: now, Quota: 3}).Error)
			reports.Lock()
			entry := reports.entries[monitoringWindow{db, db, 2, 720}]
			entry.checked = time.Now().Add(-6 * time.Minute)
			entry.viewed = entry.checked
			reports.Unlock()
			_, idle, _ := reports.request(2, 720, true)
			require.Nil(t, idle)
			previous, refresh, _ := reports.request(2, 720, false)
			require.NotNil(t, refresh)
			assert.EqualValues(t, 90, previous.Usage.RecordedUsedQuota)
			<-refresh
			refreshed, pending, _ := reports.request(2, 720, false)
			require.Nil(t, pending)
			require.NoError(t, refreshed.UsageErr)
			require.NoError(t, refreshed.ReportErr)
			assert.EqualValues(t, 87, refreshed.Usage.RecordedUsedQuota)
			_, _, managed = reports.request(2, 23, false)
			assert.False(t, managed)
		})
	}
}

func TestKeyUsageRoutingSnapshotAcrossNodes(t *testing.T) {
	db := useNodeSync(t)
	t.Setenv("LOG_SQL_DSN", "")
	previousComponent := common.AppComponent
	common.AppComponent = common.ComponentGateway
	initErr := model.InitLogDB()
	common.AppComponent = previousComponent
	require.NoError(t, initErr)
	require.NoError(t, db.AutoMigrate(&model.ChannelKeyObservation{}))
	t.Cleanup(func() { require.NoError(t, db.Migrator().DropTable(&model.ChannelKeyObservation{})) })
	t.Setenv("SATELLITE_ROLE", "")
	t.Setenv("SATELLITE_NODE_ID", "routing-test")
	t.Setenv("SATELLITE_TRACE_SYNC_URL", "")
	t.Setenv("SATELLITE_SYNC_SECRET", strings.Repeat("s", 32))
	ctx := t.Context()
	require.NoError(t, model.MigrateKeyUsageArchive(db))
	require.NoError(t, db.AutoMigrate(&model.SatelliteLogReceipt{}, &model.SatelliteLogOutbox{}))
	previousClient, previousEnabled := common.RDB, common.RedisEnabled
	previousRefresh := nextKeyRoutingRefresh.Swap(0)
	common.OptionMapRWMutex.Lock()
	previousOptions := common.OptionMap
	common.OptionMap = map[string]string{"KeyUsageArchiveEnabled": "true"}
	common.OptionMapRWMutex.Unlock()
	primary := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	satellite := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	common.RDB, common.RedisEnabled = primary, true
	t.Cleanup(func() {
		common.RDB, common.RedisEnabled = previousClient, previousEnabled
		nextKeyRoutingRefresh.Store(previousRefresh)
		common.OptionMapRWMutex.Lock()
		common.OptionMap = previousOptions
		common.OptionMapRWMutex.Unlock()
		assert.NoError(t, primary.Close())
		assert.NoError(t, satellite.Close())
		assert.NoError(t, db.Migrator().DropTable(&model.KeyUsageArchive{}, &model.KeyUsageBucketVersion{}, &model.SatelliteLogReceipt{}, &model.SatelliteLogOutbox{}))
	})
	a, b := strings.Repeat("a", 64), strings.Repeat("b", 64)
	channel := model.Channel{Type: 1, Name: "routing", Key: "fixture"}
	require.NoError(t, db.Create(&channel).Error)
	require.NoError(t, db.Create(&model.Channel{Type: 1, Name: "idle", Key: "unused"}).Error)
	candidates := []keyusage.Candidate{{Identity: a, Weight: 1, InputTokens: 25}, {Identity: b, Weight: 1, InputTokens: 25}}
	_, err := keyusage.Reserve(ctx, channel.Id, "primary-active", candidates, b)
	require.NoError(t, err)
	start := time.Now().Add(-time.Minute).UnixMilli()
	for _, node := range []string{"a-node", "b-node"} {
		event := keyusage.Event{ID: node, KeyIdentity: a, Status: "finished", StartedAt: start, InputTokens: 120, OutputTokens: 30, Revision: 1}
		raw, err := common.Marshal(event)
		require.NoError(t, err)
		payload := model.KeyUsageArchivePayload{ChannelID: channel.Id, Operation: "archive", Snapshots: []keyusage.ArchiveSnapshot{{Raw: string(raw), Event: event}}}
		require.NoError(t, model.ImportKeyUsageArchive(ctx, node, payload))
		require.NoError(t, model.ImportKeyUsageArchive(ctx, node, payload))
	}
	snap, err := ExportKeyRoutingSnapshot(ctx)
	require.NoError(t, err)
	require.NotNil(t, snap)
	require.Equal(t, keyusage.RoutingTotal{Tokens: 300, Attempts: 2, Unknown: 2}, snap.Channels[channel.Id][a])
	require.Equal(t, keyusage.RoutingTotal{Tokens: 25, Attempts: 1, Unknown: 1}, snap.Channels[channel.Id][b])
	again, err := ExportKeyRoutingSnapshot(ctx)
	require.NoError(t, err)
	assert.Equal(t, snap.Channels, again.Channels, "no feedback from the previous published totals")
	require.NoError(t, (model.KeyUsageHistoryStore{}).CorrectCost(ctx, channel.Id, "a-node", 0.125))
	report, err := keyusage.QueryCluster(ctx, channel.Id, 24, model.KeyUsageHistoryStore{})
	require.NoError(t, err)
	require.Len(t, report.Keys, 2)
	assert.EqualValues(t, 2, report.Keys[0].RequestCount)
	assert.EqualValues(t, 240, report.Keys[0].InputTokens)
	assert.EqualValues(t, 60, report.Keys[0].OutputTokens)
	assert.EqualValues(t, 1, report.Keys[0].ActualCostRequests)
	assert.EqualValues(t, 1, report.Keys[0].UnknownCostRequests)
	require.NotNil(t, report.Keys[0].CostUSD)
	assert.Equal(t, 0.125, *report.Keys[0].CostUSD)
	assert.EqualValues(t, 1, report.Keys[1].PendingRequests)
	require.NotEmpty(t, report.Series)
	assert.EqualValues(t, 2, report.Series[0].Keys[0].RequestCount)
	local, err := keyusage.Reserve(ctx, channel.Id, "primary-next", candidates, "")
	require.NoError(t, err)
	assert.Equal(t, b, local.KeyIdentity)

	ds := model.Channel{Type: constant.ChannelTypeDeepSeek, Name: "spend", Key: "flash-a\nflash-b",
		Models: "deepseek-flash", Group: "default", Status: common.ChannelStatusEnabled,
		ChannelInfo: model.ChannelInfo{IsMultiKey: true, MultiKeySize: 2, MultiKeyMode: constant.MultiKeyModeWeightedUsage,
			DailyBalanceWeighting: &model.ChannelDailyBalanceWeighting{Enabled: true}}}
	require.NoError(t, db.Create(&ds).Error)
	first, second := ds.KeyIdentity("flash-a"), ds.KeyIdentity("flash-b")
	ds.ChannelInfo.KeyWeights = map[string]int{first: 1, second: 3}
	require.NoError(t, db.Model(&ds).Update("channel_info", ds.ChannelInfo).Error)
	plan := &keyusage.SpendPlan{Period: deepSeekSpendPeriod(&ds, time.Now()), Estimate: 0.01}
	dsCandidates := []keyusage.Candidate{{Identity: first, Weight: 1}, {Identity: second, Weight: 3}}
	billed, err := keyusage.ReserveWithSpend(ctx, ds.Id, "home", dsCandidates, second, plan)
	require.NoError(t, err)
	require.NoError(t, keyusage.Finish(ctx, billed, &keyusage.Observation{OfficialCNY: 1}))
	spend := ExchangeKeySpend(ctx, "", nil)
	require.Len(t, spend, 1)
	require.Equal(t, 1.0, spend[ds.Id].Totals[second].Paid)

	t.Setenv("SATELLITE_ROLE", "satellite")
	common.RDB = satellite
	answer, err := common.Marshal(SatelliteSyncResponse{Version: 1, KeyRouting: snap, OfficialSpend: spend})
	require.NoError(t, err)
	var sign atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		plain, err := DecodeSatelliteSyncBody(wire, r.Header.Get("Content-Encoding"))
		assert.NoError(t, err)
		var req SatelliteSyncRequest
		assert.NoError(t, common.Unmarshal(plain, &req))
		assert.True(t, req.KeyRoutingRequested)
		assert.Equal(t, plan.Period, req.OfficialSpend[ds.Id].Period)
		assert.Empty(t, req.OfficialSpend[ds.Id].Totals)
		assert.Equal(t, SatelliteSyncModeKeyUsage, req.Mode)
		assert.Empty(t, req.Events)
		if sign.Load() {
			w.Header().Set("X-Satellite-Signature", SatelliteSyncSignature(strings.Repeat("s", 32), "response", "routing-test", r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), answer))
		}
		_, _ = w.Write(answer)
	}))
	defer server.Close()
	t.Setenv("SATELLITE_SYNC_URL", server.URL)
	_, err = syncSatelliteMode(ctx, SatelliteSyncModeKeyUsage, false, nil)
	require.Error(t, err)
	require.Zero(t, satellite.DBSize(ctx).Val())
	sign.Store(true)
	_, err = syncSatelliteMode(ctx, SatelliteSyncModeKeyUsage, false, nil)
	require.NoError(t, err)
	server.Close()
	selection, err := keyusage.Reserve(ctx, channel.Id, "offline", candidates, "")
	require.NoError(t, err)
	assert.Equal(t, b, selection.KeyIdentity, "the satellite selects locally from the signed cross-node totals")
	// The signed price snapshot overrides the larger weight on the second
	// key, even if the local estimator cannot inspect the request.
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/chat/completions", nil)
	common.SetContextKey(c, constant.ContextKeyUsingGroup, "default")
	common.SetContextKey(c, constant.ContextKeyChannelKey, "flash-b")
	info := &relaycommon.RelayInfo{OriginModelName: ds.Models, ChannelMeta: &relaycommon.ChannelMeta{ChannelId: ds.Id, ChannelType: ds.Type}}
	_, apiErr := PrepareChannelKeyUsage(c, info, &ds, false)
	require.Nil(t, apiErr)
	require.NotNil(t, info.KeyUsageReservation)
	require.True(t, info.KeyUsageReservation.OfficialSpend)
	assert.Equal(t, first, info.KeyUsageReservation.KeyIdentity)
	info.KeyUsageObservation = &keyusage.Observation{OfficialCNY: 0.02}
	FinishChannelKeyUsage(c, info)
	remote := ExchangeKeySpend(ctx, "", nil)
	require.Equal(t, map[string]keyusage.SpendTotal{first: {Paid: 0.02, Recent: 0.02}}, remote[ds.Id].Totals)
	common.RDB = primary
	reply := ExchangeKeySpend(ctx, "routing-test", remote)
	assert.Equal(t, spend[ds.Id].Totals, reply[ds.Id].Totals)
}

func TestKeyUsageArchiveRequiresDurableAuthenticatedAcknowledgement(t *testing.T) {
	database := useNodeSync(t)
	tables := []any{&model.SatelliteLogOutbox{}, &model.SatelliteLogReceipt{}}
	require.NoError(t, database.AutoMigrate(tables...))
	t.Cleanup(func() { require.NoError(t, database.Migrator().DropTable(tables...)) })
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "archive-us")
	secret := strings.Repeat("s", 32)
	t.Setenv("SATELLITE_SYNC_SECRET", secret)
	t.Setenv("SATELLITE_TRACE_SYNC_URL", "")
	previousClient, previousEnabled := common.RDB, common.RedisEnabled
	server := miniredis.RunT(t)
	now := time.Now()
	server.SetTime(now)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	common.RDB, common.RedisEnabled = client, true
	common.OptionMapRWMutex.Lock()
	optionMapWasNil := common.OptionMap == nil
	if optionMapWasNil {
		common.OptionMap = make(map[string]string)
	}
	previousOption, optionExisted := common.OptionMap["KeyUsageArchiveEnabled"]
	common.OptionMap["KeyUsageArchiveEnabled"] = "false"
	common.OptionMapRWMutex.Unlock()
	t.Cleanup(func() {
		require.NoError(t, client.Close())
		common.RDB, common.RedisEnabled = previousClient, previousEnabled
		common.OptionMapRWMutex.Lock()
		if optionMapWasNil {
			common.OptionMap = nil
		} else if optionExisted {
			common.OptionMap["KeyUsageArchiveEnabled"] = previousOption
		} else {
			delete(common.OptionMap, "KeyUsageArchiveEnabled")
		}
		common.OptionMapRWMutex.Unlock()
	})
	ctx := context.Background()
	const channelID = 2
	prefix := "new-api:key_usage:v1:{2}:"
	var freshRaw string
	for _, id := range []string{"old-stable", "old-corrected", "fresh"} {
		started := now.Add(-25 * time.Hour)
		if id == "fresh" {
			started = now.Add(-time.Hour)
		}
		event := keyusage.Event{ID: id, KeyIdentity: strings.Repeat("a", 64), StartedAt: started.UnixMilli(), Status: "finished", InputTokens: 80, OutputTokens: 20, Revision: 1}
		raw, err := common.Marshal(event)
		require.NoError(t, err)
		require.NoError(t, client.HSet(ctx, prefix+"records", id, string(raw)).Err())
		require.NoError(t, client.ZAdd(ctx, prefix+"events", &redis.Z{Score: float64(event.StartedAt), Member: id}).Err())
		if id == "fresh" {
			freshRaw = string(raw)
		}
	}
	unrelated := model.SatelliteLogOutbox{Kind: "log", SourceID: "unrelated", Payload: "{}"}
	require.NoError(t, database.Create(&unrelated).Error)
	_, _, count, err := ArchiveChannelKeyUsagePage(ctx, channelID, keyusage.Cursor{})
	require.NoError(t, err)
	assert.Zero(t, count, "rollout switch must prevent both copying and removal")
	queued, err := model.PendingSatelliteLogEvents(ctx, 4, 1<<20, "key_usage")
	require.NoError(t, err)
	assert.Empty(t, queued)
	common.OptionMapRWMutex.Lock()
	common.OptionMap["KeyUsageArchiveEnabled"] = "true"
	common.OptionMapRWMutex.Unlock()
	_, _, count, err = ArchiveChannelKeyUsagePage(ctx, channelID, keyusage.Cursor{})
	require.NoError(t, err)
	assert.Equal(t, 2, count)
	assert.EqualValues(t, 3, client.HLen(ctx, prefix+"records").Val(), "enqueue alone cannot delete source history")

	responseMode := "unsigned"
	peer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, readErr := io.ReadAll(r.Body)
		require.NoError(t, readErr)
		decoded, decodeErr := DecodeSatelliteSyncBody(wire, r.Header.Get("Content-Encoding"))
		require.NoError(t, decodeErr)
		var request SatelliteSyncRequest
		require.NoError(t, common.Unmarshal(decoded, &request))
		require.Equal(t, SatelliteSyncModeKeyUsage, request.Mode)
		require.Len(t, request.Events, 1)
		result := SatelliteSyncResponse{Version: 1, Acknowledged: []int64{request.Events[0].ID}}
		switch responseMode {
		case "empty":
			result.Acknowledged = nil
		case "foreign":
			result.Acknowledged = []int64{request.Events[0].ID + 1000}
		case "correct-during-ack":
			require.NoError(t, keyusage.CorrectCost(ctx, channelID, "old-corrected", 2))
		}
		body, marshalErr := common.Marshal(result)
		require.NoError(t, marshalErr)
		if responseMode != "unsigned" {
			w.Header().Set("X-Satellite-Signature", SatelliteSyncSignature(secret, "response", "archive-us", r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), body))
		}
		_, _ = w.Write(body)
	}))
	t.Cleanup(peer.Close)
	t.Setenv("SATELLITE_SYNC_URL", peer.URL)
	for _, mode := range []string{"unsigned", "empty", "foreign"} {
		responseMode = mode
		_, err := syncSatelliteMode(ctx, SatelliteSyncModeKeyUsage, false, nil)
		require.Error(t, err)
		assert.EqualValues(t, 3, client.HLen(ctx, prefix+"records").Val())
		queued, err := model.PendingSatelliteLogEvents(ctx, 4, 1<<20, "key_usage")
		require.NoError(t, err)
		require.Len(t, queued, 1, "untrusted or missing ACK must preserve durable delivery")
	}
	responseMode = "correct-during-ack"
	count, err = syncSatelliteMode(ctx, SatelliteSyncModeKeyUsage, false, nil)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.False(t, client.HExists(ctx, prefix+"records", "old-stable").Val())
	assert.True(t, client.HExists(ctx, prefix+"records", "old-corrected").Val(), "concurrent correction must remain available for re-archival")
	_, _, count, err = ArchiveChannelKeyUsagePage(ctx, channelID, keyusage.Cursor{})
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	queued, err = model.PendingSatelliteLogEvents(ctx, 4, 1<<20, "key_usage")
	require.NoError(t, err)
	require.Len(t, queued, 1)
	payload, err := model.DecodeKeyUsageArchiveEvent(queued[0])
	require.NoError(t, err)
	require.Len(t, payload.Snapshots, 1)
	require.NotNil(t, payload.Snapshots[0].Event.CostUSD)
	assert.Equal(t, 2.0, *payload.Snapshots[0].Event.CostUSD)
	common.OptionMapRWMutex.Lock()
	common.OptionMap["KeyUsageArchiveEnabled"] = "false"
	common.OptionMapRWMutex.Unlock()
	responseMode = "valid"
	_, err = syncSatelliteMode(ctx, SatelliteSyncModeKeyUsage, false, nil)
	require.NoError(t, err, "turning off new copying must not strand confirmed deliveries")
	assert.EqualValues(t, 1, client.HLen(ctx, prefix+"records").Val())
	assert.Equal(t, freshRaw, client.HGet(ctx, prefix+"records", "fresh").Val())
	queued, err = model.PendingSatelliteLogEvents(ctx, 4, 1<<20, "key_usage")
	require.NoError(t, err)
	assert.Empty(t, queued)
	require.NoError(t, database.First(&model.SatelliteLogOutbox{}, unrelated.ID).Error)
	// A late settlement outside the original retention period must not occupy
	// the bounded retry queue forever; it never authorizes deleting an archive.
	expired, err := common.Marshal(model.KeyUsageArchivePayload{
		Operation: "finish", ChannelID: channelID,
		Reservation: &keyusage.Reservation{ChannelID: channelID, ID: "expired", KeyIdentity: strings.Repeat("a", 64), StartedAt: now.Add(-31 * 24 * time.Hour).Unix()},
	})
	require.NoError(t, err)
	require.NoError(t, database.Create(&model.SatelliteLogOutbox{Kind: "key_usage", SourceID: fmt.Sprintf("%x", common.Sha256Raw(expired)), Payload: string(expired)}).Error)
	peer.Close()
	count, err = syncSatelliteMode(ctx, SatelliteSyncModeKeyUsage, false, nil)
	require.NoError(t, err, "expired settlement cleanup must not contact the peer")
	assert.Zero(t, count)
	queued, err = model.PendingSatelliteLogEvents(ctx, 4, 1<<20, "key_usage")
	require.NoError(t, err)
	assert.Empty(t, queued)
	assert.Equal(t, freshRaw, client.HGet(ctx, prefix+"records", "fresh").Val())
}

func TestSatelliteSyncSendsCurrentInstanceHeartbeat(t *testing.T) {
	database := useNodeSync(t)
	require.NoError(t, database.AutoMigrate(&model.SatelliteAccountingState{}, &model.SatelliteReplicaState{}, &model.SatelliteLogOutbox{}))
	previousLogDB := model.LOG_DB
	model.LOG_DB = nil // Main performs its initial config exchange before InitLogDB.
	satelliteProgressMu.Lock()
	previousProgress := satelliteProgress
	satelliteProgress = SatelliteSyncProgress{}
	satelliteProgressMu.Unlock()
	t.Cleanup(func() {
		model.LOG_DB = previousLogDB
		satelliteProgressMu.Lock()
		satelliteProgress = previousProgress
		satelliteProgressMu.Unlock()
		require.NoError(t, database.Migrator().DropTable(&model.SatelliteAccountingState{}, &model.SatelliteReplicaState{}, &model.SatelliteLogOutbox{}))
	})
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	secret := strings.Repeat("s", 32)
	t.Setenv("SATELLITE_SYNC_SECRET", secret)
	common.NodeName = "test-us2"
	previousStart, previousVersion := common.StartTime, common.Version
	common.StartTime, common.Version = common.GetTimestamp()-10, "heartbeat-version"
	t.Cleanup(func() { common.StartTime, common.Version = previousStart, previousVersion })
	type capture struct {
		body   []byte
		header http.Header
		host   string
		path   string
	}
	captured := make(chan capture, 1)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		decoded, err := DecodeSatelliteSyncBody(body, r.Header.Get("Content-Encoding"))
		assert.NoError(t, err)
		assert.Equal(t, http.MethodPost, r.Method)
		assert.Equal(t, SatelliteEndpointSignature(secret, "admission", r.URL.Path, "test-us2", r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), nil), r.Header.Get("X-Satellite-Authorization"))
		assert.Equal(t, SatelliteEndpointSignature(secret, "request", r.URL.Path, "test-us2", r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), decoded), r.Header.Get("X-Satellite-Signature"))
		captured <- capture{body: body, header: r.Header.Clone(), host: r.Host, path: r.URL.Path}
		w.WriteHeader(http.StatusBadRequest) // Stop before applying any configuration.
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	traceServer := httptest.NewServer(handler)
	t.Cleanup(traceServer.Close)
	t.Setenv("SATELLITE_SYNC_URL", server.URL)
	t.Setenv("SATELLITE_TRACE_SYNC_URL", traceServer.URL+"/")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	// Telemetry must still reach the primary while configuration is locked.
	satelliteSyncMu.Lock()
	_, heartbeatErr := syncSatelliteMode(ctx, SatelliteSyncModeHeartbeat, false, nil)
	satelliteSyncMu.Unlock()
	require.EqualError(t, heartbeatErr, "satellite primary returned HTTP 400")
	wire := <-captured
	assert.Equal(t, server.URL, "http://"+wire.host)
	assert.Equal(t, SatelliteSyncPath, wire.path)
	decoded, err := DecodeSatelliteSyncBody(wire.body, wire.header.Get("Content-Encoding"))
	require.NoError(t, err)
	var request SatelliteSyncRequest
	require.NoError(t, common.Unmarshal(decoded, &request))
	assert.Equal(t, SatelliteSyncModeHeartbeat, request.Mode)
	assert.Empty(t, request.Events)
	assert.Empty(t, request.Accounting)
	assert.Empty(t, request.ConfigDigest)
	require.NotNil(t, request.Instance)
	assert.Equal(t, "test-us2", request.Instance.Node.Name)
	assert.Equal(t, "heartbeat-version", request.Instance.Runtime.Version)
	assert.Equal(t, common.StartTime, request.Instance.Runtime.StartedAt)
	assert.True(t, request.Instance.Role.IsSatellite)
	assert.False(t, request.Instance.Role.IsMaster)
	assert.Empty(t, request.Instance.Sync)
	assert.Empty(t, request.Instance.Extra)
	require.NotNil(t, request.Instance.SatelliteSync)
	assert.Nil(t, request.Instance.SatelliteSync.Logs.PendingCount)
	assert.Equal(t, "queue_unavailable", request.Instance.SatelliteSync.Logs.ErrorCode)
	model.LOG_DB = database
	assert.Equal(t, SatelliteSyncSignature(secret, "request", "test-us2", wire.header.Get("X-Satellite-Time"), wire.header.Get("X-Satellite-Nonce"), decoded), wire.header.Get("X-Satellite-Signature"))
	require.EqualError(t, SyncSatelliteOnce(ctx, false), "satellite primary returned HTTP 400")
	wire = <-captured
	assert.Equal(t, server.URL, "http://"+wire.host)
	assert.Equal(t, SatelliteSyncPath, wire.path)
	decoded, err = DecodeSatelliteSyncBody(wire.body, wire.header.Get("Content-Encoding"))
	require.NoError(t, err)
	request = SatelliteSyncRequest{}
	require.NoError(t, common.Unmarshal(decoded, &request))
	assert.Equal(t, SatelliteSyncModeConfig, request.Mode)
	assert.Nil(t, request.Instance, "configuration exchanges no longer couple lane telemetry to their completion")

	t.Run("heartbeat follows the shared uploader across handover", func(t *testing.T) {
		t.Setenv("SATELLITE_TRACE_INBOX_ENABLED", "true")
		t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
		held, err := model.TryRunSatelliteTraceUploader(func() {
			ran, err := tryRunSatelliteTraceUploads(ctx)
			require.NoError(t, err)
			assert.False(t, ran)
			assert.Empty(t, captured, "a waiting candidate cannot replace the serving node's heartbeat")
		})
		require.NoError(t, err)
		require.True(t, held)

		owner, stop := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() {
			_, err := tryRunSatelliteTraceUploads(owner)
			done <- err
		}()
		var heartbeat capture
		select {
		case heartbeat = <-captured:
		case <-ctx.Done():
			stop()
			<-done
			t.Fatal("new owner did not publish a heartbeat after handover")
		}
		stop()
		require.NoError(t, <-done)
		decoded, err := DecodeSatelliteSyncBody(heartbeat.body, heartbeat.header.Get("Content-Encoding"))
		require.NoError(t, err)
		var report SatelliteSyncRequest
		require.NoError(t, common.Unmarshal(decoded, &report))
		require.Equal(t, SatelliteSyncModeHeartbeat, report.Mode)
		require.NotNil(t, report.Instance)
		require.NotNil(t, report.Instance.SatelliteSync)
		assert.Empty(t, report.Instance.SatelliteSync.Traces.ErrorCode)

		// A real lock error must remain visible even with no previous sender.
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", "invalid-relative-directory")
		ran, err := tryRunSatelliteTraceUploads(ctx)
		require.Error(t, err)
		assert.False(t, ran)
		require.Len(t, captured, 1)
		heartbeat = <-captured
		decoded, err = DecodeSatelliteSyncBody(heartbeat.body, heartbeat.header.Get("Content-Encoding"))
		require.NoError(t, err)
		report = SatelliteSyncRequest{}
		require.NoError(t, common.Unmarshal(decoded, &report))
		require.Equal(t, SatelliteSyncModeHeartbeat, report.Mode)
		require.NotNil(t, report.Instance)
		require.NotNil(t, report.Instance.SatelliteSync)
		assert.Equal(t, "sync_failed", report.Instance.SatelliteSync.Traces.ErrorCode)
	})
	var traceEventID int64
	for _, mode := range []string{SatelliteSyncModeLogs, SatelliteSyncModeTraces, SatelliteSyncModeKeyUsage} {
		kind := "log"
		if mode == SatelliteSyncModeTraces {
			kind = "trace"
		} else if mode == SatelliteSyncModeKeyUsage {
			kind = "key_usage"
		}
		event := model.SatelliteLogOutbox{Kind: kind, SourceID: "42", CreatedAt: common.GetTimestamp(), Payload: `{"id":42}`, Priority: -1}
		if kind == "key_usage" {
			payload, err := common.Marshal(model.KeyUsageArchivePayload{
				Operation: "finish", ChannelID: 2,
				Reservation: &keyusage.Reservation{ChannelID: 2, ID: "late-attempt", KeyIdentity: strings.Repeat("a", 64), StartedAt: time.Now().Add(-25 * time.Hour).Unix()},
			})
			require.NoError(t, err)
			event.Payload, event.SourceID = string(payload), fmt.Sprintf("%x", common.Sha256Raw(payload))
		}
		require.NoError(t, database.Create(&event).Error)
		if mode == SatelliteSyncModeTraces {
			traceEventID = event.ID
		}
		_, err = syncSatelliteMode(ctx, mode, true, nil)
		require.EqualError(t, err, "satellite primary returned HTTP 400")
		wire = <-captured
		expectedURL := server.URL
		if mode == SatelliteSyncModeTraces {
			expectedURL = traceServer.URL
		}
		assert.Equal(t, expectedURL, "http://"+wire.host)
		assert.Equal(t, SatelliteSyncPath, wire.path)
		decoded, err = DecodeSatelliteSyncBody(wire.body, wire.header.Get("Content-Encoding"))
		require.NoError(t, err)
		request = SatelliteSyncRequest{}
		require.NoError(t, common.Unmarshal(decoded, &request))
		assert.Equal(t, mode, request.Mode)
		require.Len(t, request.Events, 1)
		assert.Equal(t, kind, request.Events[0].Kind)
		assert.NotContains(t, string(decoded), `"accounting"`)
		assert.NotContains(t, string(decoded), `"config_digest"`)
		assert.Nil(t, request.Instance)
		var count int64
		require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Where("id = ?", event.ID).Count(&count).Error)
		assert.EqualValues(t, 1, count, "failed delivery cannot remove the durable event")
	}
	_, err = exchangeDailyQuota(ctx, nil, 0)
	require.ErrorIs(t, err, model.ErrDailyQuotaUnavailable)
	wire = <-captured
	assert.Equal(t, server.URL, "http://"+wire.host, "daily accounting keeps the primary transport")
	assert.Equal(t, SatelliteDailyQuotaPath, wire.path)

	t.Setenv("SATELLITE_TRACE_SYNC_URL", "")
	_, err = syncSatelliteMode(ctx, SatelliteSyncModeTraces, true, nil)
	require.EqualError(t, err, "satellite primary returned HTTP 400")
	wire = <-captured
	assert.Equal(t, server.URL, "http://"+wire.host, "an unset trace URL preserves the existing destination")

	redirect := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Location", server.URL+SatelliteSyncPath)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirect.Close)
	t.Setenv("SATELLITE_TRACE_SYNC_URL", redirect.URL)
	_, err = syncSatelliteMode(ctx, SatelliteSyncModeTraces, true, nil)
	require.EqualError(t, err, "satellite primary returned HTTP 307")
	assert.Empty(t, captured, "signed requests cannot follow a redirect to another destination")

	unsigned := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		response, marshalErr := common.Marshal(SatelliteSyncResponse{Version: 1, Acknowledged: []int64{traceEventID}})
		assert.NoError(t, marshalErr)
		_, _ = w.Write(response)
	}))
	t.Cleanup(unsigned.Close)
	t.Setenv("SATELLITE_TRACE_SYNC_URL", unsigned.URL)
	_, err = syncSatelliteMode(ctx, SatelliteSyncModeTraces, true, nil)
	require.EqualError(t, err, "satellite primary response authentication failed")
	var remaining int64
	require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Where("id = ?", traceEventID).Count(&remaining).Error)
	assert.EqualValues(t, 1, remaining, "a redirect or unauthenticated ACK cannot remove queued traces")
}

func TestSatelliteTraceSyncURLValidation(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	t.Setenv("SATELLITE_SYNC_SECRET", strings.Repeat("s", 32))
	t.Setenv("SATELLITE_SYNC_URL", "http://127.0.0.1:18079")
	for _, tc := range []struct {
		name  string
		url   string
		valid bool
	}{
		{"unset", "", true},
		{"TLS", "https://primary.example:443/", true},
		{"IPv4 tunnel", "http://127.0.0.1:18080", true},
		{"IPv6 tunnel", "http://[::1]:18080/", true},
		{"HTTP public", "http://primary.example", false},
		{"HTTP private", "http://192.168.1.1", false},
		{"loopback hostname", "http://localhost:18080", false},
		{"userinfo", "https://user:secret@primary.example", false},
		{"query", "https://primary.example/?secret=value", false},
		{"empty query", "https://primary.example/?", false},
		{"fragment", "https://primary.example/#fragment", false},
		{"path", "https://primary.example/internal", false},
		{"relative", "/internal/satellite/sync", false},
		{"other scheme", "ftp://127.0.0.1", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SATELLITE_TRACE_SYNC_URL", tc.url)
			if tc.valid {
				require.NoError(t, ValidateSatelliteSyncConfiguration())
			} else {
				require.Error(t, ValidateSatelliteSyncConfiguration())
			}
		})
	}
	t.Setenv("SATELLITE_SYNC_URL", "http://primary.example")
	t.Setenv("SATELLITE_TRACE_SYNC_URL", "https://primary.example")
	require.Error(t, ValidateSatelliteSyncConfiguration(), "a valid trace URL cannot bypass validation of the primary transport")
}

func TestSatelliteSyncProgressKeepsLaneOutcomesIndependent(t *testing.T) {
	satelliteProgressMu.Lock()
	previous := satelliteProgress
	satelliteProgress = SatelliteSyncProgress{}
	satelliteProgressMu.Unlock()
	t.Cleanup(func() {
		satelliteProgressMu.Lock()
		satelliteProgress = previous
		satelliteProgressMu.Unlock()
	})
	started := time.Now().Add(-time.Second)
	recordSatelliteSyncProgress(SatelliteSyncModeLogs, true, started, 0, nil)
	recordSatelliteSyncProgress(SatelliteSyncModeLogs, false, started, 12, nil)
	logs := satelliteProgress.Logs
	assert.Equal(t, started.UnixMilli(), logs.LastStartedAtMS)
	assert.Positive(t, logs.LastTransferAtMS)
	assert.Equal(t, 12, logs.LastAckCount)
	recordSatelliteSyncProgress(SatelliteSyncModeConfig, false, started, 0, nil)
	assert.Positive(t, satelliteProgress.Config.LastSuccessAt)
	assert.Zero(t, satelliteProgress.Config.LastTransferAtMS, "an unchanged configuration check is not a transfer")
	assert.Equal(t, logs, satelliteProgress.Logs, "another worker cannot advance log progress")
	recordSatelliteSyncProgress(SatelliteSyncModeTraces, false, started, 0, errors.New("unavailable"))
	assert.Equal(t, "sync_failed", satelliteProgress.Traces.ErrorCode)
	assert.Zero(t, satelliteProgress.Traces.LastTransferAtMS)
	assert.Equal(t, logs, satelliteProgress.Logs, "a failing trace worker cannot reset log progress")
	recordSatelliteSyncProgress(SatelliteSyncModeLogs, false, started, 0, nil)
	assert.False(t, satelliteProgress.Logs.Active)
	assert.Equal(t, 12, satelliteProgress.Logs.LastAckCount, "idle polling retains the last acknowledged batch size")
	assert.Equal(t, logs.LastStartedAtMS, satelliteProgress.Logs.LastStartedAtMS)
	assert.Equal(t, logs.LastTransferAtMS, satelliteProgress.Logs.LastTransferAtMS, "empty queues cannot replay the last acknowledged batch")
	recordSatelliteSyncProgress(SatelliteSyncModeConfig, false, started, 1, nil)
	assert.Positive(t, satelliteProgress.Config.LastTransferAtMS, "only an applied change produces configuration activity")
	previousStart := common.StartTime
	common.StartTime = 1000
	t.Cleanup(func() { common.StartTime = previousStart })
	lane := SatelliteSyncLaneProgress{AcknowledgedCount: 100, transfers: []satelliteSyncTransfer{
		{at: 1000, count: 4, bytes: 400}, {at: 1020, count: 36, bytes: 3600},
	}}
	lane.updateTransferRates(1020)
	assert.EqualValues(t, 20, lane.RateWindowSeconds)
	assert.Equal(t, 2.0, lane.RatePerSecond, "startup rates use elapsed observation time")
	assert.Equal(t, 200.0, lane.BytesPerSecond)
	lane.updateTransferRates(1060)
	assert.EqualValues(t, 60, lane.RateWindowSeconds)
	assert.Equal(t, 0.6, lane.RatePerSecond, "only confirmed transfers in the last minute count")
	assert.Equal(t, 60.0, lane.BytesPerSecond)
	lane.updateTransferRates(1080)
	assert.Zero(t, lane.RatePerSecond, "idle lanes do not keep displaying old throughput")
	assert.Zero(t, lane.BytesPerSecond)
	assert.EqualValues(t, 100, lane.AcknowledgedCount, "window expiration does not erase confirmed history")
}

func TestSatelliteTraceDeliveryAdvancesLargeNormalEvents(t *testing.T) {
	database := useNodeSync(t)
	require.NoError(t, model.MigrateSatelliteLogSync())
	require.NoError(t, database.AutoMigrate(&model.RequestTrace{}))
	t.Cleanup(func() {
		require.NoError(t, database.Migrator().DropTable(&model.SatelliteLogOutbox{}, &model.SatelliteLogReceipt{}, &model.RequestTrace{}))
	})
	satelliteProgressMu.Lock()
	previousProgress := satelliteProgress
	satelliteProgress = SatelliteSyncProgress{}
	satelliteProgressMu.Unlock()
	t.Cleanup(func() {
		satelliteProgressMu.Lock()
		satelliteProgress = previousProgress
		satelliteProgressMu.Unlock()
	})
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	secret := strings.Repeat("s", 32)
	t.Setenv("SATELLITE_SYNC_SECRET", secret)
	t.Setenv("SATELLITE_TRACE_SYNC_URL", "")
	// This already-classified event is larger than a whole normal batch, so
	// sharing a byte reservation with priority traffic cannot deliver it.
	normal := model.SatelliteLogOutbox{Kind: "trace", SourceID: "1", CreatedAt: common.GetTimestamp(), Priority: -1, Payload: `{"body":"` + strings.Repeat("x", (2<<20)+1) + `"}`}
	require.NoError(t, database.Create(&normal).Error)
	captured := make(chan []int64, 1)
	var normalAttempts atomic.Int32
	var failPriority atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, err := io.ReadAll(r.Body)
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		body, err := DecodeSatelliteSyncBody(wire, r.Header.Get("Content-Encoding"))
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		var request SatelliteSyncRequest
		if !assert.NoError(t, common.Unmarshal(body, &request)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		assert.Equal(t, SatelliteSyncModeTraces, request.Mode)
		ids := make([]int64, 0, len(request.Events))
		for _, event := range request.Events {
			ids = append(ids, event.ID)
		}
		captured <- ids
		if len(ids) == 1 && ids[0] == normal.ID && normalAttempts.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if failPriority.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		response, err := common.Marshal(SatelliteSyncResponse{Version: 1, Acknowledged: ids})
		if !assert.NoError(t, err) {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		w.Header().Set("X-Satellite-Signature", SatelliteSyncSignature(secret, "response", "test-us2", r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), response))
		_, _ = w.Write(response)
	}))
	t.Cleanup(server.Close)
	t.Setenv("SATELLITE_SYNC_URL", server.URL)
	traceBatches := 0
	for i := range 7 {
		priority := model.SatelliteLogOutbox{Kind: "trace", SourceID: fmt.Sprintf("%d", i+2), CreatedAt: common.GetTimestamp(), Priority: 1, Payload: `{"status":500}`}
		require.NoError(t, database.Create(&priority).Error)
		count, err := syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
		require.NoError(t, err)
		assert.Equal(t, 1, count)
		assert.Equal(t, []int64{priority.ID}, <-captured, "failed traces are delivered first")
	}
	priority := model.SatelliteLogOutbox{Kind: "trace", SourceID: "9", CreatedAt: common.GetTimestamp(), Priority: 1, Payload: `{"status":500}`}
	require.NoError(t, database.Create(&priority).Error)
	_, err := syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
	require.EqualError(t, err, "satellite primary returned HTTP 503")
	assert.EqualValues(t, 7, satelliteProgress.Traces.AcknowledgedCount, "failed delivery must not advance confirmed progress")
	assert.Equal(t, []int64{normal.ID}, <-captured, "the eighth batch lets the large older event use the whole budget")
	var remaining int64
	require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Where("id = ?", normal.ID).Count(&remaining).Error)
	assert.EqualValues(t, 1, remaining, "failed transfer preserves the unacknowledged event")
	count, err := syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Equal(t, []int64{priority.ID}, <-captured, "a failed normal batch yields to the waiting error trace")
	priority = model.SatelliteLogOutbox{Kind: "trace", SourceID: "10", CreatedAt: common.GetTimestamp(), Priority: 1, Payload: `{"status":500}`}
	require.NoError(t, database.Create(&priority).Error)
	failPriority.Store(true)
	for range 6 {
		count, err = syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
		require.EqualError(t, err, "satellite primary returned HTTP 503")
		assert.Zero(t, count)
		assert.Equal(t, []int64{priority.ID}, <-captured)
	}
	assert.EqualValues(t, 8, satelliteProgress.Traces.AcknowledgedCount, "failed attempts only rotate scheduling, never acknowledge events")
	require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Where("id IN ?", []int64{normal.ID, priority.ID}).Count(&remaining).Error)
	assert.EqualValues(t, 2, remaining, "both unacknowledged traces survive repeated failures")
	failPriority.Store(false)
	count, err = syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Equal(t, []int64{normal.ID}, <-captured, "older normal traces retain a periodic FIFO retry even when error batches fail")
	count, err = syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	assert.Equal(t, []int64{priority.ID}, <-captured)
	require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Count(&remaining).Error)
	assert.Zero(t, remaining)
	for _, fifo := range []bool{false, true} {
		small := []model.SatelliteLogOutbox{
			{Kind: "trace", SourceID: "10", CreatedAt: common.GetTimestamp(), Priority: -1, Payload: `{"body":"` + strings.Repeat("a", 160<<10) + `"}`},
			{Kind: "trace", SourceID: "11", CreatedAt: common.GetTimestamp(), Priority: -1, Payload: `{"body":"` + strings.Repeat("b", 160<<10) + `"}`},
		}
		require.NoError(t, database.Create(&small).Error)
		traceBatches = 0
		if fifo {
			traceBatches = 7
		}
		count, err = syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
		require.NoError(t, err)
		assert.Equal(t, 2, count, "ordinary bodies share a transfer instead of paying one round trip each")
		assert.Equal(t, []int64{small[0].ID, small[1].ID}, <-captured)
		events := []model.SatelliteLogOutbox{
			{Kind: "trace", SourceID: "12", CreatedAt: common.GetTimestamp(), Priority: -1, Payload: `{"body":"` + strings.Repeat("a", 1200<<10) + `"}`},
			{Kind: "trace", SourceID: "13", CreatedAt: common.GetTimestamp(), Priority: -1, Payload: `{"body":"` + strings.Repeat("b", 1200<<10) + `"}`},
		}
		require.NoError(t, database.Create(&events).Error)
		for _, event := range events {
			traceBatches = 0
			if fifo {
				traceBatches = 7
			}
			count, err = syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, &traceBatches)
			require.NoError(t, err)
			assert.Equal(t, 1, count, "both trace schedulers still bound total batch bytes")
			assert.Equal(t, []int64{event.ID}, <-captured)
		}
	}
}

func TestSatelliteTraceInboxRequiresDurableReceipt(t *testing.T) {
	database := useNodeSync(t)
	require.NoError(t, model.MigrateSatelliteLogSync())
	require.NoError(t, database.AutoMigrate(&model.RequestTrace{}))
	satelliteProgressMu.Lock()
	previousProgress := satelliteProgress
	satelliteProgress = SatelliteSyncProgress{}
	satelliteProgressMu.Unlock()
	t.Cleanup(func() {
		model.SetSatelliteTraceWireCapability("")
		satelliteProgressMu.Lock()
		satelliteProgress = previousProgress
		satelliteProgressMu.Unlock()
		require.NoError(t, database.Migrator().DropTable(&model.SatelliteLogOutbox{}, &model.SatelliteLogReceipt{}, &model.RequestTrace{}))
	})

	secret := strings.Repeat("s", 32)
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	t.Setenv("SATELLITE_SYNC_SECRET", secret)
	t.Setenv("SATELLITE_TRACE_INBOX_ENABLED", "true")
	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("trace inbox requests must never use the primary transport")
		w.WriteHeader(http.StatusBadRequest)
	}))
	t.Cleanup(primary.Close)
	t.Setenv("SATELLITE_SYNC_URL", primary.URL)
	body := strings.Repeat("text", 300<<10)
	events := []model.SatelliteLogOutbox{
		{Kind: "log", SourceID: "1", Payload: `{"id":1}`},
		{Kind: "trace", SourceID: "2", Priority: -1, Payload: `{"body":"` + body + `"}`},
		{Kind: "trace", SourceID: "3", Priority: 1, Payload: `{"body":"` + body + `"}`},
	}
	require.NoError(t, database.Create(&events).Error)
	for _, endpoint := range []string{"", primary.URL + "/"} {
		t.Setenv("SATELLITE_TRACE_SYNC_URL", endpoint)
		_, err := syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, nil)
		require.ErrorContains(t, err, "dedicated trace endpoint")
	}

	model.SetSatelliteTraceWireCapability(model.SatelliteTraceWireEncoding)
	for _, test := range []struct {
		name   string
		accept bool
	}{
		{"wrong digest", false},
		{"wrong purpose", false},
		{"replayed nonce", false},
		{"unsupported version", false},
		{"inbox full", false},
		{"stored", true},
	} {
		t.Run(test.name, func(t *testing.T) {
			inbox := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				wire, err := io.ReadAll(r.Body)
				assert.NoError(t, err)
				stamp, nonce := r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce")
				assert.Equal(t, SatelliteSyncPath, r.URL.Path)
				assert.Equal(t, "1", r.Header.Get("X-Satellite-Inbox"))
				assert.Equal(t, TraceGzipCodec, r.Header.Get("X-Satellite-Trace-Codec"))
				assert.Equal(t, "gzip", r.Header.Get("Content-Encoding"))
				assert.Equal(t, SatelliteSyncSignature(secret, "trace-admission", "test-us2", stamp, nonce, nil), r.Header.Get("X-Satellite-Authorization"))
				assert.Equal(t, SatelliteSyncSignature(secret, "trace-gzip", "test-us2", stamp, nonce, wire), r.Header.Get("X-Satellite-Signature"))
				decoded, err := DecodeSatelliteSyncBody(wire, "gzip")
				assert.NoError(t, err)
				rebuilt, err := EncodeSatelliteTraceBody(decoded)
				assert.NoError(t, err)
				assert.Equal(t, wire, rebuilt, "the primary must reproduce the original signed gzip")
				var request SatelliteSyncRequest
				assert.NoError(t, common.Unmarshal(decoded, &request))
				assert.Equal(t, SatelliteSyncModeTraces, request.Mode)
				if assert.Len(t, request.Events, 2) {
					assert.Equal(t, events[2].ID, request.Events[0].ID)
					assert.Equal(t, events[1].ID, request.Events[1].ID)
					for _, event := range request.Events {
						var trace struct {
							Body string `json:"body"`
						}
						assert.NoError(t, common.Unmarshal(event.Payload, &trace))
						assert.True(t, trace.Body == body, "receipt must cover complete inline bodies")
					}
				}
				version, purpose := 1, "trace-receipt"
				digest := fmt.Sprintf("%x", common.Sha256Raw(wire))
				switch test.name {
				case "wrong digest":
					digest = fmt.Sprintf("%x", common.Sha256Raw(decoded))
				case "wrong purpose":
					purpose = "response"
				case "replayed nonce":
					nonce = strings.Repeat("1", 48)
				case "unsupported version":
					version = 2
				case "inbox full":
					w.WriteHeader(http.StatusInsufficientStorage)
					return
				}
				receipt, err := common.Marshal(map[string]any{"version": version, "stored_sha256": digest})
				assert.NoError(t, err)
				w.Header().Set("X-Satellite-Signature", SatelliteSyncSignature(secret, purpose, "test-us2", stamp, nonce, receipt))
				_, _ = w.Write(receipt)
			}))
			t.Cleanup(inbox.Close)
			t.Setenv("SATELLITE_TRACE_SYNC_URL", inbox.URL)
			count, err := syncSatelliteMode(t.Context(), SatelliteSyncModeTraces, true, nil)
			expected := []int64{events[0].ID}
			if test.accept {
				require.NoError(t, err)
				assert.Equal(t, 2, count)
			} else {
				require.Error(t, err)
				assert.Zero(t, count)
				expected = append(expected, events[1].ID, events[2].ID)
			}
			var remaining []int64
			require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Order("id").Pluck("id", &remaining).Error)
			assert.Equal(t, expected, remaining)
		})
	}
}

func TestSatelliteTraceConcurrentFailuresShareOneRetry(t *testing.T) {
	var backoff traceUploadBackoff
	lost := errors.New("tunnel disconnected")
	start := time.Unix(100, 0)
	drop := start.Add(3 * time.Second)
	for i := range 6 {
		backoff.record(start.Add(time.Duration(i)*250*time.Millisecond), drop.Add(time.Duration(i)*time.Millisecond), lost)
	}
	retry := drop.Add(time.Second)
	require.Equal(t, retry, backoff.until)

	// The first genuine retry fails. A delayed response from before the
	// disconnect cannot shorten the cooldown or multiply it again.
	backoff.record(retry, retry.Add(time.Second), lost)
	backoff.record(start, retry.Add(2*time.Second), nil)
	backoff.record(start, retry.Add(2*time.Second), lost)
	require.Equal(t, retry.Add(3*time.Second), backoff.until)
	for _, delay := range []time.Duration{4, 8, 16, 30, 30} {
		at := backoff.until
		backoff.record(at, at, lost)
		require.Equal(t, at.Add(delay*time.Second), backoff.until)
	}
	recovered := backoff.until
	backoff.record(recovered, recovered, nil)
	backoff.record(start, recovered, lost)
	require.Equal(t, recovered, backoff.until)
	backoff.record(recovered.Add(time.Second), recovered.Add(time.Second), lost)
	assert.Equal(t, recovered.Add(2*time.Second), backoff.until)
}

func TestSatelliteLargeTraceWaitDoesNotAcknowledgeOrStallSmallTraces(t *testing.T) {
	secret := strings.Repeat("s", 32)
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	t.Setenv("SATELLITE_SYNC_SECRET", secret)
	t.Setenv("SATELLITE_TRACE_INBOX_ENABLED", "true")
	t.Setenv("SATELLITE_SYNC_URL", "https://primary.invalid")
	var accepted atomic.Int32
	inbox := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wire, err := io.ReadAll(r.Body)
		assert.NoError(t, err)
		accepted.Add(1)
		receipt, err := common.Marshal(map[string]any{"version": 1, "stored_sha256": fmt.Sprintf("%x", common.Sha256Raw(wire))})
		assert.NoError(t, err)
		w.Header().Set("X-Satellite-Signature", SatelliteSyncSignature(secret, "trace-receipt", "test-us2",
			r.Header.Get("X-Satellite-Time"), r.Header.Get("X-Satellite-Nonce"), receipt))
		_, _ = w.Write(receipt)
	}))
	t.Cleanup(inbox.Close)
	t.Setenv("SATELLITE_TRACE_SYNC_URL", inbox.URL)
	small, err := EncodeSatelliteTraceBody([]byte(`{"mode":"traces","version":1}`))
	require.NoError(t, err)
	full := make(chan struct{}, 1)
	full <- struct{}{}
	ordinary := traceUpload{compressed: small}
	// An ordinary signed receipt succeeds even with no large slot available.
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	require.NoError(t, ordinary.send(ctx, full))
	assert.Equal(t, int32(1), accepted.Load())
	synctest.Test(t, func(t *testing.T) {
		slots := make(chan struct{}, 1)
		slots <- struct{}{}
		work, stop := context.WithCancel(t.Context())
		defer stop()
		done := make(chan error, 1)
		batch := traceUpload{compressed: small, large: true}
		go func() { done <- batch.send(work, slots) }()
		synctest.Wait()
		require.Empty(t, done)
		stop()
		require.ErrorIs(t, <-done, context.Canceled)
	})
	assert.Equal(t, int32(1), accepted.Load())
}

func TestSatelliteTraceCatchUpGivesWayToBilling(t *testing.T) {
	const now = int64(1000)
	oldest, traces, logs := now-60, int64(9000), int64(0)
	p := SatelliteSyncProgress{
		queueSampleAt: now,
		Logs:          SatelliteSyncLaneProgress{PendingCount: &logs},
		Traces:        SatelliteSyncLaneProgress{LastSuccessAt: now, PendingCount: &traces, OldestPendingAt: &oldest},
	}
	t.Setenv("SATELLITE_TRACE_INFLIGHT_LIMIT", "")
	assert.Equal(t, 6, p.traceFlightWindow(now, SatelliteTraceFlightLimit()))
	t.Setenv("SATELLITE_TRACE_INFLIGHT_LIMIT", "12")
	limit := SatelliteTraceFlightLimit()
	assert.Equal(t, 12, p.traceFlightWindow(now, limit))
	batch := traceUpload{started: time.Unix(now, 0), catchUp: true, reserved: 16 << 20}
	healthy := common.SystemStatus{SampledAt: time.Unix(now-1, 0), CPUUsage: 50, MemoryUsage: 35}
	normal := batch.startInterval(6, healthy)
	fast := batch.startInterval(p.traceFlightWindow(now, limit), healthy)
	assert.Less(t, fast, normal)
	assert.Greater(t, fast, time.Second/8)
	assert.Equal(t, normal, batch.startInterval(limit, common.SystemStatus{}))
	pressure := healthy
	pressure.CPUUsage = 90
	assert.Equal(t, normal, batch.startInterval(limit, pressure))
	// Two large attachments can hold most of the byte window until their
	// individual remote receipts arrive. Unrelated uploads still fit when
	// the dedicated sender has spare capacity.
	var window traceUploadWindow
	window.packed(23 << 20)
	window.packed(22 << 20)
	window.packed(6 << 20)
	assert.True(t, window.canPrepare(batch.started, limit, false, healthy))
	assert.False(t, window.canPrepare(batch.started, limit, false, pressure))
	assert.False(t, window.canPrepare(batch.started, limit, false, common.SystemStatus{}))
	assert.False(t, window.canPrepare(batch.started.Add(time.Minute), limit, false, healthy))
	window.packed(32 << 20)
	assert.False(t, window.canPrepare(batch.started, limit, false, healthy))
	window.finished(32 << 20)
	logs = 65
	assert.Equal(t, 6, p.traceFlightWindow(now, limit))
	assert.False(t, window.canPrepare(batch.started, p.traceFlightWindow(now, limit), false, healthy))
	window.finished(22 << 20)
	assert.True(t, window.canPrepare(batch.started, p.traceFlightWindow(now, limit), false, healthy))
	window.finished(23 << 20)
	window.finished(6 << 20)
	for range 7 {
		window.packed(7 << 20)
	}
	assert.False(t, window.canPrepare(batch.started, limit, false, healthy), "regular batches alone do not qualify for a larger window")
	assert.Equal(t, normal, batch.startInterval(p.traceFlightWindow(now, limit), healthy))
	logs = 0
	p.Logs.LastFailureAt = now - 1
	assert.Equal(t, 6, p.traceFlightWindow(now, limit))
	p.Logs.LastFailureAt = 0
	assert.Equal(t, 6, p.traceFlightWindow(now+31, limit))
	p.Traces.LastFailureAt = now
	assert.Equal(t, 6, p.traceFlightWindow(now, limit))
	t.Setenv("SATELLITE_TRACE_INFLIGHT_LIMIT", "9999")
	assert.Equal(t, 6, SatelliteTraceFlightLimit())
}

// A late WAN receipt must neither hold up the next request nor acknowledge it.
// Cancel with one outstanding batch, as happens on a drained node replacement.
func TestSatelliteTraceUploadsContinueWhileAwaitingReceipt(t *testing.T) {
	database := useNodeSync(t)
	require.NoError(t, model.MigrateSatelliteLogSync())
	require.NoError(t, database.AutoMigrate(&model.RequestTrace{}))
	satelliteProgressMu.Lock()
	previous := satelliteProgress
	satelliteProgress = SatelliteSyncProgress{}
	satelliteProgressMu.Unlock()
	t.Cleanup(func() {
		satelliteProgressMu.Lock()
		satelliteProgress = previous
		satelliteProgressMu.Unlock()
		require.NoError(t, database.Migrator().DropTable(&model.SatelliteLogOutbox{}, &model.SatelliteLogReceipt{}, &model.RequestTrace{}))
	})
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_NODE_ID", "test-us2")
	t.Setenv("SATELLITE_SYNC_SECRET", strings.Repeat("s", 32))
	t.Setenv("SATELLITE_TRACE_INBOX_ENABLED", "true")
	t.Setenv("SATELLITE_SYNC_URL", "https://primary.invalid")
	payload := `{"body":"` + strings.Repeat("a", 5<<20) + `"}`
	events := []model.SatelliteLogOutbox{
		{Kind: "trace", SourceID: "1", Priority: -1, Payload: payload},
		{Kind: "trace", SourceID: "2", Priority: -1, Payload: payload},
	}
	for i := range 65 {
		events = append(events, model.SatelliteLogOutbox{Kind: "log", SourceID: fmt.Sprint(i + 1), Payload: `{}`})
	}
	require.NoError(t, database.Create(&events).Error)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	observed := make(chan int64, 6)
	receiver := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, err := io.ReadAll(r.Body)
		if !assert.NoError(t, err) {
			return
		}
		body, err := DecodeSatelliteSyncBody(raw, "gzip")
		if !assert.NoError(t, err) {
			return
		}
		var batch SatelliteSyncRequest
		if !assert.NoError(t, common.Unmarshal(body, &batch)) || !assert.Len(t, batch.Events, 1) {
			return
		}
		observed <- batch.Events[0].ID
		<-ctx.Done()
	}))
	defer receiver.Close()
	t.Setenv("SATELLITE_TRACE_SYNC_URL", receiver.URL)
	// The same two inputs can share a round trip when billing is current.
	// Old telemetry or a backed-up log lane must restore normal-sized batches.
	now := time.Now().Unix()
	aged, pending, logs := now-120, int64(3000), int64(0)
	progress := SatelliteSyncProgress{
		queueSampleAt: now,
		Logs:          SatelliteSyncLaneProgress{PendingCount: &logs},
		Traces:        SatelliteSyncLaneProgress{LastSuccessAt: now, PendingCount: &pending, OldestPendingAt: &aged},
	}
	satelliteProgressMu.Lock()
	satelliteProgress = progress
	satelliteProgressMu.Unlock()
	combined, err := prepareTraceUpload(ctx, true, nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{events[0].ID, events[1].ID}, combined.ids)
	// Recovery must see a new successful receipt after the cooldown.
	// Stale successes and old queue telemetry cannot authorize a burst.
	recovery := progress
	recovery.Traces.LastFailureAt = now - 20
	recovery.Traces.LastSuccessAt = now - 19
	assert.Equal(t, model.SatelliteTraceBatchBytes/2, recovery.traceUploadBudget(now))
	recovery.Traces.LastSuccessAt = now
	assert.Equal(t, 12<<20, recovery.traceUploadBudget(now))
	recovery.queueSampleAt = now - 31
	assert.Equal(t, model.SatelliteTraceBatchBytes, recovery.traceUploadBudget(now))
	satelliteProgressMu.Lock()
	satelliteProgress.queueSampleAt = now - 90
	satelliteProgressMu.Unlock()
	single, err := prepareTraceUpload(ctx, true, nil)
	require.NoError(t, err)
	assert.Equal(t, []int64{events[0].ID}, single.ids)
	satelliteProgressMu.Lock()
	satelliteProgress.queueSampleAt = now
	logs = 65
	satelliteProgressMu.Unlock()
	done := make(chan struct{})
	go func() { defer close(done); runSatelliteSyncWorker(ctx, SatelliteSyncModeTraces) }()
	defer func() { cancel(); <-done }()
	var ids []int64
	for range 2 {
		select {
		case id := <-observed:
			ids = append(ids, id)
		case <-ctx.Done():
			t.Fatal("sender stalled behind unconfirmed transfer or log backlog")
		}
	}
	cancel()
	<-done
	assert.ElementsMatch(t, []int64{events[0].ID, events[1].ID}, ids)
	var remaining int64
	require.NoError(t, database.Model(&model.SatelliteLogOutbox{}).Count(&remaining).Error)
	assert.EqualValues(t, len(events), remaining)

	// The oldest pending body exceeds the recovery budget on its own.
	// It must still make progress, without bundling the next event on retry.
	tail := model.SatelliteLogOutbox{Kind: "trace", SourceID: "3", Priority: -1, Payload: `{"body":"next"}`}
	require.NoError(t, database.Create(&tail).Error)
	satelliteProgressMu.Lock()
	satelliteProgress.Traces.LastFailureAt = time.Now().Unix()
	satelliteProgressMu.Unlock()
	retry, err := prepareTraceUpload(t.Context(), false, []int64{events[0].ID})
	require.NoError(t, err)
	assert.Equal(t, []int64{events[1].ID}, retry.ids)
	satelliteProgressMu.Lock()
	satelliteProgress.Traces.LastFailureAt -= 120
	satelliteProgressMu.Unlock()
	recovered, err := prepareTraceUpload(t.Context(), false, []int64{events[0].ID})
	require.NoError(t, err)
	assert.Equal(t, []int64{events[1].ID, tail.ID}, recovered.ids)
}
