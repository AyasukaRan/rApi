package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToolFollowupProof(t *testing.T) {
	scope := toolScope{3, 19, "Client", "model"}
	const intro = `{"role":"user","content":"Read the weather"}`
	const action = `{"id":"call_794ebd006105dc87949d5a13","type":"function","function":{"name":"weather","arguments":"{\"units\":\"C\", \"city\":\"Oslo\"}"}}`
	const output = `{"role":"assistant","tool_calls":[` + action + `]}`
	const echo = `{"role":"tool","tool_call_id":"call_794ebd006105dc87949d5a13","content":"12 C"}`
	const prompt = `{"messages":[` + intro + `]}`
	const next = `{"messages":[` + intro + "," + output + "," + echo + `]}`
	const answer = `{"choices":[{"index":0,"message":` + output + `,"finish_reason":"tool_calls"}]}`
	stream := strings.Join([]string{
		`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"call_794ebd006105dc87949d5a13","function":{"name":"weather","arguments":"{\"city\":\"Oslo\","}}]}}]}`,
		`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"\"units\":\"C\"}"}}]},"finish_reason":"tool_calls"}]}`,
		`data: {"choices":[],"usage":{}}`, "data: [DONE]",
	}, "\r\n\r\n")
	noParent, history := toolInput(scope, prompt)
	require.Empty(t, noParent)
	edge, _ := toolInput(scope, next)
	require.NotEmpty(t, edge)
	assert.Equal(t, edge, toolOutput(history, answer))
	assert.Equal(t, edge, toolOutput(history, stream))
	assert.Empty(t, toolOutput(history, strings.TrimSuffix(stream, "data: [DONE]")))
	assert.Empty(t, toolOutput(history, strings.Replace(answer, "794ebd006105dc87949d5a13", "1", 1)))
	assert.Empty(t, toolOutput(history, strings.Replace(answer, "tool_calls\"}", "length\"}", 1)))
	for _, bad := range []string{
		strings.Replace(next, "Oslo", "Rome", 1), strings.Replace(next, "Read the weather", "Other", 1),
		strings.Replace(next, echo, intro, 1), strings.Replace(next, "tool_call_id", "missing", 1),
		strings.Replace(next, echo, echo+","+echo, 1), strings.Replace(next, "\"messages\"", "\"conversation_id\":\"explicit\",\"messages\"", 1),
	} {
		in, _ := toolInput(scope, bad)
		assert.NotEqual(t, edge, in)
	}
	for _, other := range []toolScope{{4, 19, "Client", "model"}, {3, 20, "Client", "model"}, {3, 19, "Other", "model"}, {3, 19, "Client", "other"}} {
		in, _ := toolInput(other, next)
		assert.NotEqual(t, edge, in)
	}
	// Out-of-order arrival, a parallel branch, and a continuation of only one branch.
	proofs := []toolProof{
		{ID: 3, Trace: "c", Owner: 3, At: 30, Started: 29000, In: "second"},
		{ID: 1, Trace: "a", Owner: 3, At: 10, Started: 9000, Out: edge},
		{ID: 2, Trace: "b", Owner: 3, At: 20, Started: 19000, In: edge, Out: "second"},
		{ID: 4, Trace: "d", Owner: 3, At: 21, Started: 17000, In: edge, Out: "sibling"},
		{ID: 5, Trace: "e", Owner: 3, At: 11, Started: 8000, In: edge},
	}
	groups := toolThreadGroups(proofs)
	require.Len(t, groups, 4)
	require.True(t, strings.HasPrefix(groups[1], "ct_"))
	for _, id := range []int{2, 3, 4} {
		assert.Equal(t, groups[1], groups[id])
	}
	assert.NotContains(t, groups, 5)
	ambiguous := append(proofs, toolProof{ID: 6, Trace: "f", Owner: 3, At: 12, Started: 11000, Out: edge})
	assert.NotContains(t, toolThreadGroups(ambiguous), 1)
}

func TestToolIndex(t *testing.T) {
	ctx := t.Context()
	dir := t.TempDir()
	require.NoError(t, os.Chmod(dir, 0700))
	dsn := os.Getenv("TEST_TRACE_LOG_DSN")
	if dsn == "" {
		file := filepath.Join(dir, "log.db")
		require.NoError(t, os.WriteFile(file, nil, 0600))
		dsn = "sqlite://" + file
	} else {
		require.Contains(t, dsn, "127.0.0.1:")
		require.Contains(t, dsn, "/matrixlog?")
	}
	config := filepath.Join(dir, "fixture.dsn")
	require.NoError(t, os.WriteFile(config, []byte(dsn), 0600))
	t.Setenv("TRACE_LOG_DSN_FILE", config)
	oldLog := model.LOG_DB
	defer func() { model.LOG_DB = oldLog }()
	defer common.SetDatabaseTypes(common.MainDatabaseType(), common.LogDatabaseType())
	db, err := openLogDB()
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	defer pool.Close()
	model.LOG_DB = db
	type owner struct {
		RequestID             string `gorm:"size:64"`
		UserID, TokenID, Type int
	}
	require.False(t, db.Migrator().HasTable(&model.RequestTrace{}))
	require.False(t, db.Migrator().HasTable("logs"))
	require.NoError(t, model.MigrateRequestTraces())
	require.NoError(t, db.Table("logs").AutoMigrate(&owner{}))
	const question = `{"role":"user","content":"Find the temperature"}`
	const action = `{"role":"assistant","tool_calls":[{"id":"call_77c304a8bc224623","type":"function","function":{"name":"temperature","arguments":"{}"}}]}`
	const result = `{"role":"tool","tool_call_id":"call_77c304a8bc224623","content":"12"}`
	const first = `{"messages":[` + question + `]}`
	const continuation = `{"messages":[` + question + "," + action + "," + result + `]}`
	const output = `{"choices":[{"message":` + action + `,"finish_reason":"tool_calls"}]}`
	const end = `{"choices":[{"message":{"role":"assistant","content":"done"},"finish_reason":"stop"}]}`
	client := "client"
	add := func(id, input, answer string, at int64, key string) {
		rows := []model.RequestTrace{
			{TraceId: id, RequestId: id, Direction: model.TraceDirectionClientRequest, Seq: 1, Format: "openai",
				Url: "/v1/chat/completions", Method: "POST", Body: input, BodySize: int64(len(input)), CreatedAt: at, ConversationKey: key,
				ConversationUserId: 3, ConversationClient: &client, ConversationModel: "model", ConversationTitle: "same title"},
			{TraceId: id, RequestId: id, Direction: model.TraceDirectionClientResponse, Seq: 4, Format: "openai",
				Status: 200, Body: answer, BodySize: int64(len(answer)), CreatedAt: at},
		}
		require.NoError(t, db.Create(&rows).Error)
	}
	add("before", first, output, 98, "before")
	add("parent", first, output, 101, "parent")
	add("child", continuation, end, 103, "child")
	add("session", continuation, end, 105, "c_explicit")
	add("unrelated", first, end, 108, "unrelated")
	require.NoError(t, model.MigrateRequestTraces())
	logs := []owner{{"before", 3, 19, model.LogTypeConsume}, {"parent", 3, 19, model.LogTypeConsume}, {"session", 3, 19, model.LogTypeConsume}, {"unrelated", 3, 19, model.LogTypeConsume}}
	require.NoError(t, db.Table("logs").Create(&logs).Error)
	state, err := openProofStore(dir)
	require.NoError(t, err)
	cache, err := state.DB()
	require.NoError(t, err)
	index := toolIndex{source: db, state: state, from: 100}
	// A late log must remain eligible, including after an index restart.
	require.NoError(t, index.backfill(ctx, 109))
	var delayed []toolRetry
	require.NoError(t, state.Find(&delayed).Error)
	require.Len(t, delayed, 1)
	assert.Equal(t, "child", delayed[0].Trace)
	require.NoError(t, cache.Close())
	index.state, err = openProofStore(dir)
	require.NoError(t, err)
	cache, err = index.state.DB()
	require.NoError(t, err)
	defer cache.Close()
	late := owner{"child", 3, 19, model.LogTypeConsume}
	require.NoError(t, db.Table("logs").Create(&late).Error)
	n, g, err := index.collect(ctx, []string{"child", "parent"})
	require.NoError(t, err)
	require.Equal(t, 1, n)
	assert.Zero(t, g)
	var count int64
	require.NoError(t, index.state.Model(&toolRetry{}).Count(&count).Error)
	assert.Zero(t, count)
	var prior []model.RequestTrace
	require.NoError(t, db.Order("id").Find(&prior).Error)
	require.Len(t, prior, 10)
	require.Equal(t, "parent", prior[2].ConversationKey)
	require.Equal(t, "child", prior[4].ConversationKey)
	_, n, err = index.publish(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.NoError(t, index.backfill(ctx, 109))
	_, n, err = index.publish(ctx)
	require.NoError(t, err)
	assert.Zero(t, n)
	cursor := model.TraceConversationCursor{Snapshot: 110}
	items, err := model.ListTraceConversations(ctx, cursor, 10, model.TraceConversationFilter{UserID: 3, SortBy: "turn_count", MinTurns: 2})
	require.NoError(t, err)
	require.Len(t, items, 1)
	thread := items[0].ConversationID
	require.True(t, strings.HasPrefix(thread, toolThreadPrefix))
	require.Equal(t, 2, items[0].TurnCount)
	turns, err := model.ListTraceConversationTreeTurns(ctx, thread, cursor, 10)
	require.NoError(t, err)
	require.Len(t, turns, 2)
	assert.Equal(t, "child", turns[0].TraceID)
	assert.Equal(t, "parent", turns[1].TraceID)
	var after []model.RequestTrace
	require.NoError(t, db.Order("id").Find(&after).Error)
	prior[2].ConversationKey, prior[4].ConversationKey = thread, thread
	assert.Equal(t, prior, after)
	var unchanged []owner
	require.NoError(t, db.Table("logs").Find(&unchanged).Error)
	assert.ElementsMatch(t, append(logs, late), unchanged)
	// Another identical tool response destroys uniqueness. Do not choose
	// a parent by arrival order, even if the first pairing was published.
	add("duplicate", first, output, 102, "duplicate")
	require.NoError(t, db.Table("logs").Create(&owner{"duplicate", 3, 19, model.LogTypeConsume}).Error)
	require.NoError(t, index.backfill(ctx, 109))
	_, n, err = index.publish(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n)
	require.NoError(t, db.Model(&model.RequestTrace{}).Where("conversation_key = ?", thread).Count(&count).Error)
	assert.Zero(t, count)
	// A client session assigned after collection takes precedence over the
	// background proof. The orphaned neighbour returns to a single capture.
	add("new-parent", first, strings.ReplaceAll(output, "77c304a8bc224623", "271efba68502c513"), 104, "new-parent")
	add("new-child", strings.ReplaceAll(continuation, "77c304a8bc224623", "271efba68502c513"), end, 106, "new-child")
	extra := []owner{{"new-parent", 3, 19, model.LogTypeConsume}, {"new-child", 3, 19, model.LogTypeConsume}}
	require.NoError(t, db.Table("logs").Create(&extra).Error)
	require.NoError(t, index.backfill(ctx, 109))
	require.NoError(t, db.Model(&model.RequestTrace{}).Where("conversation_key = ?", "new-parent").UpdateColumn("conversation_key", "c_other").Error)
	for range 2 {
		_, _, err = index.publish(ctx)
		require.NoError(t, err)
	}
	var labels []string
	require.NoError(t, db.Model(&model.RequestTrace{}).Where("trace_id IN ? AND direction = ?", []string{"new-parent", "new-child"}, model.TraceDirectionClientRequest).Order("id").Pluck("conversation_key", &labels).Error)
	assert.Equal(t, []string{"c_other", "new-child"}, labels)
}

func TestToolHistoryReadsVerifyCompressedPacks(t *testing.T) {
	data := []byte("abcdefghijkl")
	var reads atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		reads.Add(1)
		assert.Equal(t, "bytes=0-11", r.Header.Get("Range"))
		w.Header().Set("Content-Range", "bytes 0-11/12")
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(data)
	}))
	defer server.Close()
	key := filepath.Join(t.TempDir(), "fixture")
	require.NoError(t, os.WriteFile(key, []byte(strings.Repeat("test-only", 4)), 0600))
	t.Setenv("TRACE_S3_ACCESS_FILE", key)
	t.Setenv("TRACE_S3_SECRET_FILE", key)
	t.Setenv("TRACE_S3_ENDPOINT", server.URL)
	t.Setenv("TRACE_S3_BUCKET", "isolated-test")
	s, err := newStore()
	require.NoError(t, err)
	r := reader{store: s, packs: make([]readPack, 1)}
	p := part{digest: sha256.Sum256(data), size: len(data)}
	for _, start := range []int{0, 3, 7} {
		got, err := r.readRegion(t.Context(), "pack", p, start, start+3)
		require.NoError(t, err)
		assert.Equal(t, data[start:start+3], got)
	}
	assert.EqualValues(t, 1, reads.Load())
	p.digest[0] ^= 1
	for range 2 {
		_, err := r.readRegion(t.Context(), "corrupt", p, 0, 3)
		require.ErrorIs(t, err, tracearchive.ErrInvalid)
	}
	assert.EqualValues(t, 3, reads.Load())
}

func TestTraceArchiveProtocol(t *testing.T) {
	dir := t.TempDir()
	socket := filepath.Join(dir, "read")
	l, err := net.Listen("unix", socket)
	require.NoError(t, err)
	testBody := []byte("private test content")
	digest := hashString(testBody)
	ref, err := tracearchive.NewReference("u:1", digest)
	require.NoError(t, err)
	other, err := tracearchive.NewReference("u:2", digest)
	require.NoError(t, err)
	require.NotEqual(t, ref.Key(), other.Key())
	srv := http.Server{Handler: tracearchive.Handler(func(ctx context.Context, bucket int64, refs []tracearchive.Reference) ([][]byte, error) {
		if len(refs) != 1 || ref != refs[0] {
			return nil, errors.New("unknown archive owner")
		}
		if bucket == 2*tracearchive.Day {
			return [][]byte{[]byte("corrupt")}, nil
		}
		return [][]byte{testBody}, nil
	})}
	go func() { _ = srv.Serve(l) }()
	defer srv.Close()
	client := tracearchive.Client(socket)
	defer client.CloseIdleConnections()
	good, err := tracearchive.Read(t.Context(), client, tracearchive.Day, []tracearchive.Reference{ref}, len(testBody))
	require.NoError(t, err)
	assert.Equal(t, [][]byte{testBody}, good)
	for _, tc := range []struct {
		ref        tracearchive.Reference
		day, limit int
	}{
		{other, 1, 64}, {ref, 2, 64}, {ref, 1, 3},
	} {
		bad, err := tracearchive.Read(t.Context(), client, int64(tc.day)*tracearchive.Day, []tracearchive.Reference{tc.ref}, tc.limit)
		require.Error(t, err)
		assert.Nil(t, bad)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err = tracearchive.Read(ctx, client, tracearchive.Day, []tracearchive.Reference{ref}, 64)
	require.ErrorIs(t, err, context.Canceled)
}

func TestTraceArchiveRoundTrip(t *testing.T) {
	if os.Getenv("TEST_TRACE_ARCHIVE_ISOLATED") != "1" {
		t.Skip("requires a disposable loopback S3 fixture")
	}
	require.Equal(t, "http://127.0.0.1:9000", os.Getenv("TRACE_S3_ENDPOINT"))
	require.Equal(t, "isolated-test", os.Getenv("TRACE_S3_BUCKET"))
	ctx := t.Context()
	s, err := newStore()
	require.NoError(t, err)
	require.NoError(t, s.initialize(ctx))
	// Use one namespace per isolated invocation.
	day := int64(20000 * tracearchive.Day)
	require.NoError(t, s.list(ctx, objectRoot, func(string, int64) error { return errors.New("requires an empty fixture bucket") }))
	root := t.TempDir()
	socket := filepath.Join(root, "read.sock")
	t.Setenv("TRACE_ARCHIVE_SOCKET", socket)
	dbType := common.DatabaseType(os.Getenv("TEST_TRACE_DIALECT"))
	dsn := os.Getenv("TEST_TRACE_LOG_DSN")
	if dbType == common.DatabaseTypeSQLite {
		dbFile := filepath.Join(root, "log.db")
		require.NoError(t, os.WriteFile(dbFile, nil, 0600))
		dsn = "sqlite://" + dbFile
	} else {
		require.Contains(t, []common.DatabaseType{common.DatabaseTypeMySQL, common.DatabaseTypePostgreSQL}, dbType)
		require.Contains(t, dsn, "127.0.0.1:")
		require.Contains(t, dsn, "/matrixlog?")
	}
	dsnFile := filepath.Join(root, "fixture.dsn")
	require.NoError(t, os.WriteFile(dsnFile, []byte(dsn), 0600))
	t.Setenv("TRACE_LOG_DSN_FILE", dsnFile)
	oldMainType, oldLogType := common.MainDatabaseType(), common.LogDatabaseType()
	defer common.SetDatabaseTypes(oldMainType, oldLogType)
	db, err := openLogDB()
	require.NoError(t, err)
	pool, err := db.DB()
	require.NoError(t, err)
	defer pool.Close()
	oldLog := model.LOG_DB
	model.LOG_DB = db
	defer func() { model.LOG_DB = oldLog }()
	require.Equal(t, dbType, common.LogDatabaseType())
	require.False(t, db.Migrator().HasTable(&model.RequestTrace{}))
	require.NoError(t, model.MigrateRequestTraces())
	a, b := strings.Repeat("first-context", 697), strings.Repeat("response", 440)
	digestA, digestB := hashString([]byte(a)), hashString([]byte(b))
	// Cross a read and a retirement page within one owner, then change
	// owners with the same digest. Both scoped references must survive.
	bodies := []string{a, b}
	for i := range 2048 {
		bodies = append(bodies, "page boundary "+strconv.Itoa(i))
	}
	var sources []model.RequestTracePayloadChunk
	var packed bytes.Buffer
	z := gzip.NewWriter(&packed)
	for _, raw := range bodies {
		packed.Reset()
		z.Reset(&packed)
		_, err = z.Write([]byte(raw))
		require.NoError(t, err)
		require.NoError(t, z.Close())
		sources = append(sources, model.RequestTracePayloadChunk{Bucket: day, Owner: "u:417", Size: len(raw), Digest: hashString([]byte(raw)), Data: base64.StdEncoding.EncodeToString(packed.Bytes())})
	}
	shared := sources[0]
	shared.Owner = "u:418"
	sources = append(sources, shared)
	require.NoError(t, db.CreateInBatches(sources, 100).Error)
	chunkCount := int64(len(sources))
	manifest, err := common.Marshal(map[string]any{"owner": "u:417", "bucket": day, "size": len(a + b + a), "digest": hashString([]byte(a + b + a)), "chunks": []string{digestA, digestB, digestA}})
	require.NoError(t, err)
	short := "isolated, retained inline body"
	trace := model.RequestTrace{TraceId: "archive-fixture", Seq: 1, CreatedAt: day + 30, BodyEncoding: "chunks_v1", Body: string(manifest)}
	inline := model.RequestTrace{TraceId: trace.TraceId, Seq: 2, CreatedAt: day + 32, Body: short, BodySize: 999, Truncated: true}
	require.NoError(t, db.Create(&trace).Error)
	require.NoError(t, db.Create(&inline).Error)
	require.NoError(t, model.MigrateRequestTraces())
	j := job{db: db, s: s, dir: filepath.Join(root, "index"), socket: socket}
	// The consumer can wait on S3 indefinitely without retaining a SQL
	// snapshot. Cancellation before the next upload leaves every row hot.
	cancelCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var first int
	var scanErr error
	for _, err := range j.records(cancelCtx, day, chunks, true) {
		if err != nil {
			scanErr = err
			break
		}
		require.Zero(t, pool.Stats().InUse)
		first++
		cancel()
	}
	require.ErrorIs(t, scanErr, context.Canceled)
	require.Equal(t, 1, first)
	// Reuse one connection across the archive and an unrelated query.
	// Prefetch and planner hints must never escape the page read.
	const planner = "SELECT current_setting('enable_indexscan'),current_setting('enable_seqscan'),current_setting('effective_io_concurrency')"
	var settings [3]string
	if dbType == common.DatabaseTypePostgreSQL {
		pool.SetMaxOpenConns(1)
		require.NoError(t, db.Raw(planner).Row().Scan(&settings[0], &settings[1], &settings[2]))
	}
	_, err = j.stage(ctx, time.Now().Unix()/tracearchive.Day*tracearchive.Day, chunks)
	require.Error(t, err)
	for _, kind := range []string{chunks, legs} {
		st, err := j.stage(ctx, day, kind)
		require.NoError(t, err)
		assert.Equal(t, map[string]int64{chunks: chunkCount, legs: 1}[kind], st.Added)
		assert.Equal(t, int64(1), st.Objects)
		again, err := j.stage(ctx, day, kind)
		require.NoError(t, err)
		assert.Zero(t, again.Added)
		assert.Zero(t, again.Objects)
	}
	var hot int64
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Count(&hot).Error)
	assert.Equal(t, chunkCount, hot)
	r := reader{store: s, catalog: catalog{root: j.dir}}
	defer r.close()
	listener, err := net.Listen("unix", socket)
	require.NoError(t, err)
	srv := http.Server{Handler: tracearchive.Handler(r.read)}
	go func() { _ = srv.Serve(listener) }()
	defer srv.Close()
	verified := catalog{root: j.dir}
	audited, err := j.audit(ctx, &verified, day)
	require.NoError(t, err)
	if dbType == common.DatabaseTypePostgreSQL {
		var restored [3]string
		require.NoError(t, db.Raw(planner).Row().Scan(&restored[0], &restored[1], &restored[2]))
		assert.Equal(t, settings, restored)
		pool.SetMaxOpenConns(2)
	}
	assert.Equal(t, chunkCount, audited.Chunks)
	assert.Equal(t, int64(1), audited.Legs)
	require.NoError(t, j.checkReader(ctx, day, audited))
	broken := j
	broken.socket = filepath.Join(root, "offline")
	require.Error(t, broken.retire(ctx, &verified, audited, chunks))
	require.Error(t, broken.retire(ctx, &verified, audited, legs))
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Count(&hot).Error)
	require.Equal(t, chunkCount, hot)
	require.NoError(t, db.Model(&inline).Update("body", "modified after the audit").Error)
	require.Error(t, j.retire(ctx, &verified, audited, legs))
	require.NoError(t, db.Model(&inline).Update("body", short).Error)
	require.NoError(t, j.retire(ctx, &verified, audited, legs))
	require.NoError(t, j.retire(ctx, &verified, audited, chunks))
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Count(&hot).Error)
	require.Zero(t, hot)
	verified.close()
	otherOwner, err := tracearchive.NewReference("u:418", digestA)
	require.NoError(t, err)
	client := tracearchive.Client(socket)
	defer client.CloseIdleConnections()
	otherBody, err := tracearchive.Read(ctx, client, day, []tracearchive.Reference{otherOwner}, len(a))
	require.NoError(t, err)
	assert.Equal(t, [][]byte{[]byte(a)}, otherBody)
	// Lose the local cache entirely. The reader must recover it from S3.
	require.NoError(t, os.RemoveAll(j.dir))
	require.NoError(t, j.expire(ctx, time.Unix(day+400*tracearchive.Day, 0)))
	got, err := model.GetRequestTraceLegContext(ctx, trace.TraceId, 1)
	require.NoError(t, err)
	assert.Equal(t, a+b+a, got.Body)
	// A delayed import can place one of a manifest's chunks back in SQL.
	// Verify it there and read the other (repeated) digest from the archive.
	reimported := sources[1]
	reimported.Data = sources[0].Data
	require.NoError(t, db.Create(&reimported).Error)
	_, err = model.GetRequestTraceLegContext(ctx, trace.TraceId, 1)
	require.ErrorContains(t, err, "chunk integrity check failed")
	require.NoError(t, db.Model(&reimported).Update("data", sources[1].Data).Error)
	mixed, err := model.GetRequestTraceLegContext(ctx, trace.TraceId, 1)
	require.NoError(t, err)
	assert.Equal(t, a+b+a, mixed.Body)
	// A repeated late leg is staged and verified without touching previous references.
	late := model.RequestTrace{TraceId: trace.TraceId, Seq: 3, CreatedAt: day + 86400 - 1, Body: "late arrival"}
	require.NoError(t, db.Create(&late).Error)
	require.NoError(t, j.archiveDay(ctx, day))
	require.NoError(t, j.archiveDay(ctx, day))
	gotAll, err := model.GetRequestTraces(trace.TraceId)
	require.NoError(t, err)
	require.Len(t, gotAll, 3)
	assert.Equal(t, late.Body, gotAll[2].Body)
	assert.Equal(t, a+b+a, gotAll[0].Body)
	assert.Equal(t, short, gotAll[1].Body)
	assert.True(t, gotAll[1].Truncated)
	assert.Equal(t, int64(999), gotAll[1].BodySize)
	var own catalog
	own.root = j.dir
	defer own.close()
	require.NoError(t, own.refresh(day))
	require.NoError(t, own.verifyObjects(ctx, s))
	// An immutable pack containing repeated bytes exercises the real 64 MiB
	// boundary, a retry and an exact range ending at EOF without fake traffic.
	data := make([]byte, maxObjectBytes)
	copy(data[len(data)-8:], "tailread")
	object := objectName("pack", day, sha256.Sum256(data))
	require.NoError(t, s.putVerified(ctx, object, data))
	require.NoError(t, s.putVerified(ctx, object, data))
	window, err := s.readRange(ctx, object, len(data)-8, len(data), len(data))
	require.NoError(t, err)
	assert.Equal(t, "tailread", string(window))
	// Re-archive a daily S3 reference and a chunk manifest alongside
	// a newer hour. Header and body reads must survive either layout.
	hourly := j
	hourly.hourly = true
	require.NoError(t, db.AutoMigrate(&model.SatelliteLogReceipt{}))
	require.NoError(t, model.MigrateSatelliteLogSync())
	require.NoError(t, model.MigrateSatelliteLogSync())
	if dbType == common.DatabaseTypePostgreSQL {
		require.NoError(t, db.Exec("CREATE VIEW rapi_retirable_trace_receipts AS SELECT * FROM satellite_log_receipts WHERE kind='trace' AND target_id>0 WITH LOCAL CHECK OPTION").Error)
	}
	hour := day + tracearchive.Hour
	headers := "{\"X-Example\":[\"original\"]}"
	require.NoError(t, db.Model(&trace).Updates(map[string]any{"headers": headers, "direction": model.TraceDirectionClientRequest, "body_size": len(a + b + a)}).Error)
	hourChunk := shared
	hourChunk.Owner, hourChunk.Bucket = "u:417", hour
	require.NoError(t, db.Create(&hourChunk).Error)
	nowManifest, err := common.Marshal(map[string]any{"owner": "u:417", "bucket": hour, "size": len(a), "chunks": []string{digestA}, "digest": digestA})
	require.NoError(t, err)
	fresh := model.RequestTrace{TraceId: "fresh", Seq: 1, CreatedAt: hour + 13, Direction: model.TraceDirectionClientRequest, BodyEncoding: "chunks_v1", Body: string(nowManifest), BodySize: int64(len(a)), Headers: headers}
	require.NoError(t, db.Create(&fresh).Error)
	empty := model.RequestTrace{TraceId: "fresh", Seq: 2, CreatedAt: hour + 31, Headers: headers}
	require.NoError(t, db.Create(&empty).Error)
	// A detail page can end in the middle of one timestamp. An older
	// timestamp with a higher ID must not cause the next page to skip rows.
	sameTime := make([]model.RequestTrace, 129)
	for i := range sameTime {
		sameTime[i] = model.RequestTrace{TraceId: "page", Seq: i + 1, CreatedAt: hour + 17, Body: "message " + strconv.Itoa(i)}
	}
	require.NoError(t, db.CreateInBatches(sameTime, 20).Error)
	for _, withData := range []bool{true, false} {
		n := 0
		for record, err := range j.records(ctx, day, legs, withData) {
			require.NoError(t, err)
			require.Zero(t, pool.Stats().InUse)
			require.Less(t, n, len(sameTime))
			body := []byte(sameTime[n].Body)
			require.True(t, record.ref.Valid(body))
			if withData {
				assert.Equal(t, body, record.data)
			} else {
				assert.Empty(t, record.data)
			}
			n++
		}
		require.Equal(t, len(sameTime), n)
	}
	picked, err := hourly.pendingHour(ctx, day, hour+tracearchive.Hour)
	require.NoError(t, err)
	require.Equal(t, hour, picked)
	picked, err = hourly.pendingHour(ctx, day, hour+2*tracearchive.Hour)
	require.NoError(t, err)
	require.Equal(t, hour, picked, "a newer empty hour cannot hide older work")
	require.False(t, hourly.closed(hour, time.Unix(hour+2*tracearchive.Hour-1, 0)))
	require.True(t, hourly.closed(hour, time.Unix(hour+2*tracearchive.Hour, 0)))
	for _, kind := range hourly.sources() {
		_, err = hourly.stage(ctx, hour, kind)
		require.NoError(t, err)
	}
	cat := catalog{root: j.dir}
	proof, err := hourly.audit(ctx, &cat, hour)
	require.NoError(t, err)
	require.EqualValues(t, len(sameTime)+2, proof.Legs)
	postAudit := hourChunk
	postAudit.Owner = "u:416"
	require.NoError(t, db.Create(&postAudit).Error)
	require.ErrorIs(t, hourly.retire(ctx, &cat, proof, chunks), errUnstagedSource)
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Where("bucket = ?", hour).Count(&hot).Error)
	assert.EqualValues(t, 2, hot)
	require.NoError(t, db.Model(&fresh).Update("headers", "changed").Error)
	require.Error(t, hourly.retire(ctx, &cat, proof, details))
	require.NoError(t, db.Model(&fresh).Update("headers", headers).Error)
	cat.close()
	require.NoError(t, hourly.archiveDay(ctx, hour))
	require.NoError(t, hourly.archiveDay(ctx, day))
	require.NoError(t, hourly.archiveDay(ctx, day))
	picked, err = hourly.pendingHour(ctx, day, hour+tracearchive.Hour)
	require.NoError(t, err)
	assert.Zero(t, picked)
	require.NoError(t, os.RemoveAll(j.dir))
	meta, err := model.GetRequestTraceMetadata("fresh")
	require.NoError(t, err)
	require.Len(t, meta, 2)
	assert.Equal(t, headers, meta[0].Headers)
	assert.True(t, meta[0].HasBody)
	assert.Empty(t, meta[0].Body)
	assert.Equal(t, headers, meta[1].Headers)
	assert.False(t, meta[1].HasBody)
	restored, err := model.GetRequestTraces("fresh")
	require.NoError(t, err)
	require.Len(t, restored, 2)
	assert.Equal(t, a, restored[0].Body)
	assert.Empty(t, restored[1].Body)
	page, err := model.GetRequestTraceLegContext(ctx, "page", sameTime[len(sameTime)-1].Seq)
	require.NoError(t, err)
	assert.Equal(t, sameTime[len(sameTime)-1].Body, page.Body)
	gotAll, err = model.GetRequestTraces(trace.TraceId)
	require.NoError(t, err)
	require.Len(t, gotAll, 3)
	assert.Equal(t, headers, gotAll[0].Headers)
	assert.Equal(t, a+b+a, gotAll[0].Body)
	assert.Equal(t, short, gotAll[1].Body)
	assert.Equal(t, late.Body, gotAll[2].Body)
	assert.True(t, gotAll[1].Truncated)
	replay := model.RequestTrace{TraceId: "fresh", Seq: 3, CreatedAt: hour + 34, Body: "late hourly arrival", Headers: headers}
	require.NoError(t, db.Create(&replay).Error)
	// The importer commits an older request between an index upload and the
	// audit. Only the staged row can move to S3 during this pass.
	delayed := model.RequestTrace{TraceId: "fresh", Seq: 4, CreatedAt: hour + 12, Body: "arrived during upload", Headers: headers}
	// Chunks have no sequence number. A newly arrived chunk must defer the
	// newer hour without preventing the older one from making progress.
	newer := hour + tracearchive.Hour
	waiting := model.RequestTrace{TraceId: "fresh", Seq: 5, CreatedAt: newer + 17, Body: "waiting for next sweep"}
	require.NoError(t, db.Create(&waiting).Error)
	delayedChunk := shared
	delayedChunk.Bucket = newer
	opts := s.api.Options()
	transport := opts.HTTPClient
	opts.HTTPClient = smithyhttp.ClientDoFunc(func(req *http.Request) (*http.Response, error) {
		resp, err := transport.Do(req)
		if err != nil || req.Method != http.MethodPut {
			return resp, err
		}
		switch {
		case strings.Contains(req.URL.Path, "/"+prefix("index", newer)):
			err = db.Create(&delayedChunk).Error
		case strings.Contains(req.URL.Path, "/"+prefix("index", hour)):
			err = db.Create(&delayed).Error
		}
		if err != nil {
			resp.Body.Close()
			return nil, err
		}
		return resp, nil
	})
	concurrent := hourly
	concurrent.s = &store{bucket: s.bucket, api: s3.New(opts)}
	busy, err := concurrent.archiveClosedHours(ctx, day, newer+tracearchive.Hour)
	require.NoError(t, err)
	require.True(t, busy)
	require.Positive(t, delayed.Id)
	var staged, unverified model.RequestTrace
	require.NoError(t, db.First(&staged, replay.Id).Error)
	assert.Equal(t, "s3_detail_v2", staged.BodyEncoding)
	require.NoError(t, db.First(&unverified, delayed.Id).Error)
	assert.Empty(t, unverified.BodyEncoding)
	assert.Equal(t, delayed.Body, unverified.Body)
	assert.Equal(t, delayed.Headers, unverified.Headers)
	var deferred model.RequestTrace
	require.NoError(t, db.First(&deferred, waiting.Id).Error)
	assert.Equal(t, waiting.Body, deferred.Body)
	require.NoError(t, db.Model(&model.RequestTracePayloadChunk{}).Where("bucket = ?", newer).Count(&hot).Error)
	assert.EqualValues(t, 1, hot)
	_, err = hourly.archiveClosedHours(ctx, day, newer+tracearchive.Hour)
	require.NoError(t, err)
	waitingLeg, err := model.GetRequestTraceLegContext(ctx, waiting.TraceId, waiting.Seq)
	require.NoError(t, err)
	assert.Equal(t, waiting.Body, waitingLeg.Body)
	delayedLeg, err := model.GetRequestTraceLegContext(ctx, delayed.TraceId, delayed.Seq)
	require.NoError(t, err)
	assert.Equal(t, delayed.Body, delayedLeg.Body)
	assert.Equal(t, delayed.Headers, delayedLeg.Headers)
	picked, err = hourly.pendingHour(ctx, day, newer+tracearchive.Hour)
	require.NoError(t, err)
	assert.Zero(t, picked)
	got, err = model.GetRequestTraceLegContext(ctx, replay.TraceId, replay.Seq)
	require.NoError(t, err)
	assert.Equal(t, replay.Body, got.Body)
	// Only a verified, closed trace is eligible for receipt compaction.
	// Replays keep the exact pre-upgrade identity even after migration.
	const node = "fixture-us"
	eventBody, err := common.Marshal(model.RequestTrace{Id: 127, TraceId: "receipt-fixture", Seq: 1, CreatedAt: hour + 55, Body: "stored"})
	require.NoError(t, err)
	event := model.SatelliteLogEvent{ID: 127, Kind: "trace", SourceID: "127", Payload: eventBody}
	require.NoError(t, model.ImportSatelliteTraceEvents(ctx, node, []model.SatelliteLogEvent{event}))
	var claim model.SatelliteLogReceipt
	require.NoError(t, db.Where("kind=? AND source_node=? AND source_id=?", "trace", node, "127").First(&claim).Error)
	require.NoError(t, db.Model(&claim).Update("created_at", hour).Error)
	claim.CreatedAt = hour
	other := model.SatelliteLogReceipt{Kind: "log", SourceID: claim.SourceID, SourceNode: node, TargetID: claim.TargetID, CreatedAt: hour, PayloadHash: claim.PayloadHash}
	require.NoError(t, db.Create(&other).Error)
	cut := time.Now().Unix() - model.TraceReceiptGrace
	count, err := j.archiveReceipts(ctx, cut)
	require.NoError(t, err)
	assert.Zero(t, count)
	require.NoError(t, hourly.archiveDay(ctx, hour))
	changed := claim
	changed.PayloadHash = hashString([]byte("mismatch"))
	require.Error(t, model.CompactTraceReceipts(db, node, []model.SatelliteLogReceipt{changed}, cut))
	count, err = j.archiveReceipts(ctx, cut)
	require.NoError(t, err)
	assert.Equal(t, 1, count)
	require.NoError(t, model.ImportSatelliteTraceEvents(ctx, node, []model.SatelliteLogEvent{event}))
	var receiptCount int64
	require.NoError(t, db.Model(&model.SatelliteLogReceipt{}).Where("kind='trace'").Count(&receiptCount).Error)
	assert.Zero(t, receiptCount)
	require.NoError(t, db.Model(&model.SatelliteLogReceipt{}).Where("kind='log'").Count(&receiptCount).Error)
	assert.EqualValues(t, 1, receiptCount)
	conflict := event
	conflict.Payload, err = common.Marshal(model.RequestTrace{Id: 127, TraceId: "receipt-fixture", Seq: 1, CreatedAt: hour + 55, Body: "conflict"})
	require.NoError(t, err)
	require.Error(t, model.ImportSatelliteTraceEvents(ctx, node, []model.SatelliteLogEvent{conflict}))
	replayed, err := model.GetRequestTraces("receipt-fixture")
	require.NoError(t, err)
	require.Len(t, replayed, 1)
	assert.Equal(t, "stored", replayed[0].Body)
	var compact model.RequestTrace
	require.NoError(t, db.First(&compact, fresh.Id).Error)
	assert.Equal(t, digestA, compact.Body)
	assert.NotContains(t, compact.Headers, "original")
	require.NoError(t, db.Model(&fresh).Update("headers", compact.Headers+"0").Error)
	_, err = model.GetRequestTraceLegContext(ctx, "fresh", 1)
	require.Error(t, err)
	require.NoError(t, db.Model(&fresh).Update("headers", compact.Headers).Error)
	require.NoError(t, srv.Close())
	_, err = model.GetRequestTraceLegContext(ctx, trace.TraceId, 2)
	require.Error(t, err)
	_, err = model.GetRequestTraceMetadata(trace.TraceId)
	require.Error(t, err)
	require.NoError(t, db.Where("trace_id IN ?", []string{trace.TraceId, "fresh", "receipt-fixture", "page"}).Delete(&model.RequestTrace{}).Error)
	require.NoError(t, j.expire(ctx, time.Unix(day+400*tracearchive.Day, 0)))
	var remaining int
	var receiptKeys []*string
	require.NoError(t, s.list(ctx, objectRoot, func(k string, _ int64) error {
		if strings.HasPrefix(k, objectRoot+"receipts/") {
			receiptKeys = append(receiptKeys, &k)
		} else {
			remaining++
		}
		return nil
	}))
	assert.Zero(t, remaining)
	require.Len(t, receiptKeys, 1, "receipt proofs outlive trace expiry")
	for _, key := range receiptKeys {
		_, err = s.api.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: &s.bucket, Key: key})
		require.NoError(t, err)
	}
}
