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
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
	// Span one retirement page within an owner and cross to another
	// owner with the same digest. Both scoped references must survive.
	bodies := []string{a, b}
	for i := range 192 {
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
	picked, err := hourly.pendingHour(ctx, day, hour+tracearchive.Hour)
	require.NoError(t, err)
	require.Equal(t, hour, picked)
	require.False(t, hourly.closed(hour, time.Unix(hour+2*tracearchive.Hour-1, 0)))
	require.True(t, hourly.closed(hour, time.Unix(hour+2*tracearchive.Hour, 0)))
	for _, kind := range hourly.sources() {
		_, err = hourly.stage(ctx, hour, kind)
		require.NoError(t, err)
	}
	cat := catalog{root: j.dir}
	proof, err := hourly.audit(ctx, &cat, hour)
	require.NoError(t, err)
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
	require.NoError(t, hourly.archiveDay(ctx, hour))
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
	require.NoError(t, db.Where("trace_id IN ?", []string{trace.TraceId, "fresh", "receipt-fixture"}).Delete(&model.RequestTrace{}).Error)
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
