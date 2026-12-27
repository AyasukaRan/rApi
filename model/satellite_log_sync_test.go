package model

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha3"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/gin-gonic/gin"
	"github.com/glebarez/sqlite"
	fastgzip "github.com/klauspost/compress/gzip"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/sjson"
	"gorm.io/driver/mysql"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

func TestSatelliteTraceWireDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			oldLogDB, oldKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			t.Setenv("SATELLITE_ROLE", "")
			SetSatelliteTraceWireCapability("")
			satelliteTraceWireBatchEnabled()
			t.Cleanup(func() {
				SetSatelliteTraceWireCapability("")
				satelliteTraceWireBatchEnabled()
				assert.NoError(t, db.Migrator().DropTable(&TraceReceiptPage{}, &SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
				LOG_DB = oldLogDB
				common.SetLogDatabaseType(oldKind)
			})
			require.NoError(t, db.AutoMigrate(&RequestTrace{}, &RequestTracePayloadChunk{}))
			require.NoError(t, MigrateSatelliteLogSync())
			t.Setenv("TRACE_ARCHIVE_HOURLY", "true")
			detectHourlyTraceStorage(db)
			t.Cleanup(func() { hourlyTraceDB.Store(nil) })
			body := strings.Repeat("A shared prefix: \"quoted\", \\escaped, 中文\n", 2400)
			makeEvent := func(id int, owner int) (SatelliteLogEvent, satelliteTraceRecord) {
				record := satelliteTraceRecord{RequestTrace: RequestTrace{Id: id, TraceId: "wire-" + strconv.Itoa(id),
					RequestId: "wire-" + strconv.Itoa(id), Seq: 1, CreatedAt: time.Now().Unix(), Direction: TraceDirectionClientRequest,
					Body: body, BodySize: int64(len(body))}, PayloadUserID: owner}
				payload, err := common.Marshal(record)
				require.NoError(t, err)
				payload = append([]byte("{\"future\": { \"z\":2,\"a\":\"\\u4fdd留\" }, "), payload[1:]...)
				payload, err = sjson.SetBytes(payload, "body", body)
				require.NoError(t, err)
				return SatelliteLogEvent{ID: int64(id), Kind: "trace", SourceID: strconv.Itoa(id), Payload: payload}, record
			}
			first, record := makeEvent(7101, 77)
			wire, err := encodeSatelliteTraceWire(first.Payload, record, nil)
			require.NoError(t, err)
			var firstEnvelope satelliteTraceWireEnvelope
			require.NoError(t, common.Unmarshal(wire, &firstEnvelope))
			require.Equal(t, SatelliteTraceWireEncoding, firstEnvelope.Encoding)
			require.NotEmpty(t, firstEnvelope.Chunks)
			firstWire := first
			firstWire.Payload = wire
			SetSatelliteTraceWireCapability(SatelliteTraceWireEncoding)
			// Merely preparing a batch must not teach the sender any chunk keys.
			again, err := encodeSatelliteTraceWire(first.Payload, record, nil)
			require.NoError(t, err)
			assert.Equal(t, wire, again)
			// An inline delivery whose ACK was lost can safely retry as wire.
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{first}))
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{firstWire}))
			var receipt SatelliteLogReceipt
			require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "wire-node", "trace", first.SourceID).First(&receipt).Error)
			firstCanonical, err := canonicalSatelliteTracePayload(first.Payload)
			require.NoError(t, err)
			assert.Equal(t, requestTraceDigest(firstCanonical), receipt.PayloadHash)
			second, secondRecord := makeEvent(7102, 78)
			secondInline := second.Payload
			secondWire, err := encodeSatelliteTraceWire(second.Payload, secondRecord, nil)
			require.NoError(t, err)
			second.Payload = secondWire
			AcknowledgeSatelliteTraceWire([]SatelliteLogEvent{firstWire, second}, []int64{first.ID})
			cached, err := encodeSatelliteTraceWire(first.Payload, record, nil)
			require.NoError(t, err)
			var cachedEnvelope satelliteTraceWireEnvelope
			require.NoError(t, common.Unmarshal(cached, &cachedEnvelope))
			assert.Empty(t, cachedEnvelope.Chunks)
			assert.Less(t, len(cached), len(first.Payload)/4, "ACKed prefixes travel as small manifests")
			unacked, err := encodeSatelliteTraceWire(secondInline, secondRecord, nil)
			require.NoError(t, err)
			var unackedEnvelope satelliteTraceWireEnvelope
			require.NoError(t, common.Unmarshal(unacked, &unackedEnvelope))
			assert.NotEmpty(t, unackedEnvelope.Chunks, "partial ACK cannot confirm another owner")
			third, thirdRecord := makeEvent(7103, 77)
			thirdWire, err := encodeSatelliteTraceWire(third.Payload, thirdRecord, nil)
			require.NoError(t, err)
			thirdPacked := third
			thirdPacked.Payload = thirdWire
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{thirdPacked}))
			ResetSatelliteTraceWireCache()
			assert.False(t, satelliteTraceWireBatchEnabled(), "409 forces the next trace batch inline")
			assert.True(t, satelliteTraceWireBatchEnabled())
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{third}))
			stored, err := GetRequestTraceLegContext(t.Context(), thirdRecord.TraceId, 1)
			require.NoError(t, err)
			assert.Equal(t, body, stored.Body)
			// Unknown metadata, whitespace and non-ASCII escaping survive both
			// directions because receipt identity uses the reconstructed raw JSON.
			receipt = SatelliteLogReceipt{}
			require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "wire-node", "trace", third.SourceID).First(&receipt).Error)
			thirdCanonical, err := canonicalSatelliteTracePayload(third.Payload)
			require.NoError(t, err)
			assert.Equal(t, requestTraceDigest(thirdCanonical), receipt.PayloadHash)
			for _, corruption := range []string{"missing", "gzip", "owner", "digest", "budget"} {
				t.Run(corruption, func(t *testing.T) {
					event, r := makeEvent(7200, 900)
					packed, err := encodeSatelliteTraceWire(event.Payload, r, nil)
					require.NoError(t, err)
					var envelope satelliteTraceWireEnvelope
					require.NoError(t, common.Unmarshal(packed, &envelope))
					switch corruption {
					case "missing":
						envelope.Chunks = nil
					case "gzip":
						envelope.Chunks[0].Data = "eA=="
					case "owner":
						envelope.Manifest.Owner = "u:901"
					case "digest":
						envelope.PayloadDigest = strings.Repeat("0", 64)
					case "budget":
						envelope.PayloadSize = SatelliteLogEventMaxBytes + 1
					}
					event.Payload, err = common.Marshal(envelope)
					require.NoError(t, err)
					require.Error(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{event}))
					var count int64
					require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "wire-node", "trace", event.SourceID).Count(&count).Error)
					assert.Zero(t, count)
					require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Where("owner = ?", "u:900").Count(&count).Error)
					assert.Zero(t, count, "failed events roll their attachments back")
				})
			}
			// ACK must cover the persisted body, even if an existing same-key
			// chunk was damaged before this valid attachment arrived.
			repairEvent, repairRecord := makeEvent(7250, 902)
			repairEvent.Payload, err = encodeSatelliteTraceWire(repairEvent.Payload, repairRecord, nil)
			require.NoError(t, err)
			var repairEnvelope satelliteTraceWireEnvelope
			require.NoError(t, common.Unmarshal(repairEvent.Payload, &repairEnvelope))
			require.NotEmpty(t, repairEnvelope.Chunks)
			damaged := repairEnvelope.Chunks[0]
			damaged.Size, damaged.Data = 1, "eA=="
			require.NoError(t, db.Create(&damaged).Error)
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{repairEvent}))
			repaired, err := GetRequestTraceLegContext(t.Context(), repairRecord.TraceId, 1)
			require.NoError(t, err)
			assert.Equal(t, body, repaired.Body)
			t.Run("chunk_reuse_stays_in_import_transaction", func(t *testing.T) {
				event, record := makeEvent(7251, 903)
				packed, err := encodeSatelliteTraceWire(event.Payload, record, nil)
				require.NoError(t, err)
				var envelope satelliteTraceWireEnvelope
				require.NoError(t, common.Unmarshal(packed, &envelope))
				require.Greater(t, len(envelope.Chunks), 1)
				attachments := envelope.Chunks
				envelope.Chunks = nil
				reference, err := common.Marshal(envelope)
				require.NoError(t, err)

				abort := errors.New("abort import after resolving references")
				err = db.Transaction(func(tx *gorm.DB) error {
					require.NoError(t, tx.Create(&attachments).Error)
					state := satelliteTraceWireImport{}
					payload, _, err := state.normalize(tx, reference)
					require.NoError(t, err)
					assert.Equal(t, []byte(event.Payload), payload)
					return abort
				})
				require.ErrorIs(t, err, abort)
				// A replay without its attachments cannot use rolled-back data.
				event.Payload = reference
				require.Error(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{event}))
				event.Payload = packed
				require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", []SatelliteLogEvent{event}))
				saved, err := GetRequestTraceLegContext(t.Context(), record.TraceId, 1)
				require.NoError(t, err)
				assert.Equal(t, body, saved.Body)
			})
			t.Run("references_before_chunk_flush", func(t *testing.T) {
				for i, format := range []string{"inline", "trace_chunk"} {
					owner := 970 + i
					first, _ := makeEvent(7260+i, owner)
					ref, record := makeEvent(7270+i, owner)
					wire, err := encodeSatelliteTraceWire(ref.Payload, record, nil)
					require.NoError(t, err)
					var envelope satelliteTraceWireEnvelope
					require.NoError(t, common.Unmarshal(wire, &envelope))
					require.NotEmpty(t, envelope.Chunks)
					events := []SatelliteLogEvent{first}
					if format == "trace_chunk" {
						events = nil
						for j, row := range envelope.Chunks {
							payload, err := common.Marshal(row)
							require.NoError(t, err)
							key := row.Owner + "/" + strconv.FormatInt(row.Bucket, 10) + "/" + row.Digest
							events = append(events, SatelliteLogEvent{ID: int64(8100 + j), Kind: format, SourceID: requestTraceDigest([]byte(key)), Payload: payload})
						}
					}
					envelope.Chunks = nil
					ref.Payload, err = common.Marshal(envelope)
					require.NoError(t, err)
					require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", append(events, ref)), format)
					got, err := GetRequestTraceLegContext(t.Context(), record.TraceId, 1)
					require.NoError(t, err)
					assert.Equal(t, body, got.Body)
				}
			})
			// The 4MiB sender budget now applies to wire bytes, not repeatedly
			// expanded prefixes. A cold batch sends its attachments only once.
			for id := 7300; id < 7308; id++ {
				event, _ := makeEvent(id, 901)
				require.NoError(t, db.Create(&SatelliteLogOutbox{ID: event.ID, Kind: "trace", SourceID: event.SourceID, Payload: string(event.Payload)}).Error)
			}
			SetSatelliteTraceWireCapability("")
			inline, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, len(body)+4096)
			require.NoError(t, err)
			require.Len(t, inline, 1)
			SetSatelliteTraceWireCapability(SatelliteTraceWireEncoding)
			batch, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, len(body)+4096)
			require.NoError(t, err)
			require.Len(t, batch, 8)
			for i, event := range batch {
				var envelope satelliteTraceWireEnvelope
				require.NoError(t, common.Unmarshal(event.Payload, &envelope))
				if i == 0 {
					require.NotEmpty(t, envelope.Chunks)
				} else {
					assert.Empty(t, envelope.Chunks)
				}
			}
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", batch))
			require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-node", batch), "duplicate earlier receipts still supply later batch references")
			t.Logf("wire evidence: inline_bytes=%d cold_wire_bytes=%d acknowledged_wire_bytes=%d cold_batch_events=%d", len(first.Payload), len(wire), len(cached), len(batch))
			t.Run("batch_receipt_identity_and_rollback", func(t *testing.T) {
				const source = "batch-identity"
				events := make([]SatelliteLogEvent, 20)
				records := make([]satelliteTraceRecord, len(events))
				for i := range events {
					events[i], records[i] = makeEvent(7600+i, 990)
					if i > 0 {
						records[i].Body = "body-" + strconv.Itoa(i)
						records[i].BodySize = int64(len(records[i].Body))
						var err error
						events[i].Payload, err = common.Marshal(records[i])
						require.NoError(t, err)
					}
				}
				packed, err := encodeSatelliteTraceWire(events[0].Payload, records[0], nil)
				require.NoError(t, err)
				var envelope satelliteTraceWireEnvelope
				require.NoError(t, common.Unmarshal(packed, &envelope))
				require.NotEmpty(t, envelope.Chunks)
				chunk := envelope.Chunks[0]
				chunkPayload, err := common.Marshal(chunk)
				require.NoError(t, err)
				chunkEvent := SatelliteLogEvent{ID: 7800, Kind: "trace_chunk", SourceID: requestTraceDigest([]byte(chunk.Owner + "/" + strconv.FormatInt(chunk.Bucket, 10) + "/" + chunk.Digest)), Payload: chunkPayload}
				// Old single-event imports and new batches must agree on identity.
				for _, event := range events[:3] {
					require.NoError(t, ImportSatelliteLogEvent(t.Context(), source, event))
				}
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ?", source).Update("created_at", 123).Error)
				var earlier []SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ?", source).Order("source_id").Find(&earlier).Error)
				require.Len(t, earlier, 3)
				delivery := append([]SatelliteLogEvent{chunkEvent}, events...)
				delivery[1].Payload = packed
				delivery = append(delivery, events[4]) // One new event repeated inside the same transaction.
				for range 2 {
					require.NoError(t, ImportSatelliteTraceEvents(t.Context(), source, delivery))
				}
				var receipts []SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ? AND kind = ?", source, "trace").Find(&receipts).Error)
				require.Len(t, receipts, len(events))
				for _, receipt := range receipts {
					index, err := strconv.Atoi(receipt.SourceID)
					require.NoError(t, err)
					index -= 7600
					require.GreaterOrEqual(t, index, 0)
					require.Less(t, index, len(records))
					var stored RequestTrace
					require.NoError(t, db.First(&stored, receipt.TargetID).Error)
					assert.NotEqual(t, records[index].Id, stored.Id)
					assert.Equal(t, records[index].TraceId, stored.TraceId, "generated IDs must stay paired with their own receipts")
					require.NoError(t, materializeRequestTraceBody(t.Context(), &stored))
					assert.Equal(t, records[index].Body, stored.Body)
					canonical, err := canonicalSatelliteTracePayload(events[index].Payload)
					require.NoError(t, err)
					assert.Equal(t, requestTraceDigest(canonical), receipt.PayloadHash)
				}
				for _, previous := range earlier {
					var unchanged SatelliteLogReceipt
					require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", source, previous.Kind, previous.SourceID).First(&unchanged).Error)
					assert.Equal(t, previous, unchanged, "replays preserve ownership, target ID, payload hash and creation time")
				}
				t.Run("large_metadata", func(t *testing.T) {
					// Each TEXT value fits MySQL 5.7, while the combined SQL needs
					// byte-bounded batches independently of the row-count limit.
					large := make([]SatelliteLogEvent, 10)
					for i := range large {
						record := records[1]
						record.Id, record.TraceId = 8000+i, "large-metadata-"+strconv.Itoa(i)
						record.Headers = `{"X-Description":"` + strings.Repeat("h", 60<<10) + `"}`
						record.Url = "/" + strings.Repeat("p", 60<<10)
						payload, err := common.Marshal(record)
						require.NoError(t, err)
						large[i] = SatelliteLogEvent{ID: int64(record.Id), Kind: "trace", SourceID: strconv.Itoa(record.Id), Payload: payload}
					}
					large = append(large, events[1])
					require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "large-metadata", large))
					for _, event := range large {
						var expected satelliteTraceRecord
						require.NoError(t, common.Unmarshal(event.Payload, &expected))
						var receipt SatelliteLogReceipt
						require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "large-metadata", "trace", event.SourceID).First(&receipt).Error)
						var stored RequestTrace
						require.NoError(t, db.First(&stored, receipt.TargetID).Error)
						assert.Equal(t, expected.TraceId, stored.TraceId)
						assert.Equal(t, expected.Headers, stored.Headers)
						assert.Equal(t, expected.Url, stored.Url)
					}
				})
				var traceCount, receiptCount int64
				require.NoError(t, db.Model(&RequestTrace{}).Where("trace_id = ?", records[4].TraceId).Count(&traceCount).Error)
				assert.EqualValues(t, 1, traceCount, "duplicate event IDs in a batch cannot duplicate rows")
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ?", source).Count(&receiptCount).Error)
				assert.EqualValues(t, len(events)+1, receiptCount, "the mixed chunk retains its own receipt")

				for _, failure := range []string{"invalid_final_event", "conflicting_replay", "receipt_write"} {
					t.Run(failure, func(t *testing.T) {
						event, record := makeEvent(7900, 991)
						changedChunk := chunk
						changedChunk.Owner = "u:991"
						payload, err := common.Marshal(changedChunk)
						require.NoError(t, err)
						mixed := []SatelliteLogEvent{event, {ID: 7901, Kind: "trace_chunk", SourceID: requestTraceDigest([]byte(changedChunk.Owner + "/" + strconv.FormatInt(changedChunk.Bucket, 10) + "/" + changedChunk.Digest)), Payload: payload}}
						switch failure {
						case "invalid_final_event":
							mixed = append(mixed, SatelliteLogEvent{ID: 7902, Kind: "trace", SourceID: "7902", Payload: []byte(`{}`)})
						case "conflicting_replay":
							conflicting := events[4]
							conflicting.Payload, err = sjson.SetBytes(conflicting.Payload, "body", "changed after receipt")
							require.NoError(t, err)
							mixed = append(mixed, conflicting)
						case "receipt_write":
							traceWritten := false
							require.NoError(t, db.Callback().Create().Before("gorm:create").Register("batch_receipt_write_failure", func(tx *gorm.DB) {
								if tx.Statement.Schema == nil {
									return
								}
								if tx.Statement.Schema.Table == db.NamingStrategy.TableName("request_traces") {
									traceWritten = true
								}
								if traceWritten && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_receipts") {
									tx.AddError(errors.New("receipt storage unavailable"))
								}
							}))
							t.Cleanup(func() { require.NoError(t, db.Callback().Create().Remove("batch_receipt_write_failure")) })
						}
						require.Error(t, ImportSatelliteTraceEvents(t.Context(), source, mixed))
						var count int64
						require.NoError(t, db.Model(&RequestTrace{}).Where("trace_id = ?", record.TraceId).Count(&count).Error)
						assert.Zero(t, count)
						require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Where("owner = ?", "u:991").Count(&count).Error)
						assert.Zero(t, count, "late failure also rolls back prepared body chunks")
						require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ?", source).Count(&count).Error)
						assert.Equal(t, receiptCount, count)
						var retained []SatelliteLogReceipt
						require.NoError(t, db.Where("source_node = ? AND kind = ?", source, "trace").Find(&retained).Error)
						assert.ElementsMatch(t, receipts, retained, "failed overlaps never rewrite existing receipts")
					})
				}
			})
			for i, tc := range []struct {
				name      string
				wireFirst bool
				legacy    bool
			}{
				{name: "inline_then_wire"},
				{name: "wire_then_inline", wireFirst: true},
				{name: "legacy_receipt_inline_then_wire", legacy: true},
				{name: "legacy_receipt_wire_then_inline", wireFirst: true, legacy: true},
			} {
				t.Run("request_json_"+tc.name, func(t *testing.T) {
					// Exercise RawMessage inside the real request shape, not only
					// direct imports: retries must keep one receipt across encodings.
					type syncRequest struct {
						Version int                 `json:"version"`
						Mode    string              `json:"mode,omitempty"`
						Events  []SatelliteLogEvent `json:"events,omitempty"`
					}
					event, record := makeEvent(7400+i, 950+i)
					record.Body = strings.Repeat("<script>\"quoted\" & </script>\u2028\u2029 中文 \\u4fdd\n\t", 1600)
					record.BodySize = int64(len(record.Body))
					var err error
					event.Payload, err = sjson.SetBytes(event.Payload, "body", record.Body)
					require.NoError(t, err)
					event.Payload, err = sjson.SetBytes(event.Payload, "body_size", record.BodySize)
					require.NoError(t, err)
					event.TracePayloadTemplate, err = satelliteTraceInlineTemplate(event.Payload, record.Body)
					require.NoError(t, err)
					require.NotEmpty(t, event.TracePayloadTemplate)
					packed := event
					packed.TracePayloadTemplate = ""
					packed.Payload, err = encodeSatelliteTraceWire(event.Payload, record, nil)
					require.NoError(t, err)
					var envelope satelliteTraceWireEnvelope
					require.NoError(t, common.Unmarshal(packed.Payload, &envelope))
					require.Equal(t, SatelliteTraceWireEncoding, envelope.Encoding)
					deliveries := []SatelliteLogEvent{event, packed}
					if tc.wireFirst {
						deliveries[0], deliveries[1] = deliveries[1], deliveries[0]
					}
					if tc.legacy {
						legacy := record.RequestTrace
						legacy.Id = 0
						require.NoError(t, storeRequestTraceBody(db, &legacy, record.Body, record.PayloadUserID))
						require.NoError(t, db.Create(&legacy).Error)
						require.NoError(t, db.Create(&SatelliteLogReceipt{SourceNode: "wire-request-json", Kind: "trace",
							SourceID: event.SourceID, TargetID: legacy.Id, PayloadHash: requestTraceDigest(event.Payload),
							CreatedAt: common.GetTimestamp()}).Error)
					}
					var firstHash string
					for attempt, delivery := range deliveries {
						encoded, err := common.Marshal(syncRequest{Version: 1, Mode: "traces", Events: []SatelliteLogEvent{delivery}})
						require.NoError(t, err)
						var received syncRequest
						require.NoError(t, common.Unmarshal(encoded, &received))
						require.Equal(t, 1, received.Version)
						require.Equal(t, "traces", received.Mode)
						require.Len(t, received.Events, 1)
						assert.Equal(t, delivery.SourceID, received.Events[0].SourceID)
						t.Logf("request JSON evidence: attempt=%d before_digest=%s after_digest=%s", attempt,
							requestTraceDigest(delivery.Payload), requestTraceDigest(received.Events[0].Payload))
						require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "wire-request-json", received.Events), "attempt %d", attempt)
						var receipt SatelliteLogReceipt
						require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "wire-request-json", "trace", event.SourceID).First(&receipt).Error)
						if attempt == 0 {
							firstHash = receipt.PayloadHash
						} else {
							assert.Equal(t, firstHash, receipt.PayloadHash)
						}
						if tc.legacy {
							assert.Equal(t, requestTraceDigest(event.Payload), receipt.PayloadHash, "old receipts remain unchanged")
						}
					}
					var receipts int64
					require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "wire-request-json", "trace", event.SourceID).Count(&receipts).Error)
					assert.EqualValues(t, 1, receipts)
					stored, err := GetRequestTraceLegContext(t.Context(), record.TraceId, 1)
					require.NoError(t, err)
					assert.Equal(t, record.Body, stored.Body)
					for _, corruption := range []string{"template_body", "template_metadata", "payload_metadata", "payload_body"} {
						t.Run(corruption, func(t *testing.T) {
							changed := event
							var err error
							if strings.HasPrefix(corruption, "template_") {
								template, decodeErr := base64.StdEncoding.DecodeString(event.TracePayloadTemplate)
								require.NoError(t, decodeErr)
								if corruption == "template_body" {
									template, err = sjson.SetBytes(template, "body", "must be empty")
								} else {
									template, err = sjson.SetBytes(template, "future.z", 3)
								}
								require.NoError(t, err)
								changed.TracePayloadTemplate = base64.StdEncoding.EncodeToString(template)
							} else if corruption == "payload_metadata" {
								changed.Payload, err = sjson.SetBytes(changed.Payload, "future.z", 3)
							} else {
								changed.Payload, err = sjson.SetBytes(changed.Payload, "body", record.Body+"changed")
							}
							require.NoError(t, err)
							encoded, err := common.Marshal(syncRequest{Version: 1, Mode: "traces", Events: []SatelliteLogEvent{changed}})
							require.NoError(t, err)
							var received syncRequest
							require.NoError(t, common.Unmarshal(encoded, &received))
							require.Error(t, ImportSatelliteTraceEvents(t.Context(), "wire-request-json", received.Events))
							var unchanged SatelliteLogReceipt
							require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "wire-request-json", "trace", event.SourceID).First(&unchanged).Error)
							assert.Equal(t, firstHash, unchanged.PayloadHash)
						})
					}
				})
			}
		})
	}
}

func TestSatelliteTraceConcurrentImportDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previous, kind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			t.Setenv("SATELLITE_ROLE", "")
			t.Cleanup(func() {
				LOG_DB = previous
				common.SetLogDatabaseType(kind)
				assert.NoError(t, db.Migrator().DropTable(&TraceReceiptPage{}, &SatelliteLogReceipt{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
			})
			require.NoError(t, db.AutoMigrate(&RequestTrace{}, &RequestTracePayloadChunk{}, &SatelliteLogReceipt{}, &TraceReceiptPage{}))
			var batches [2][]SatelliteLogEvent
			bodies := []string{"a", "b", "b", "a"}
			// Pin the bucket even if the fixture runs at midnight UTC.
			at := time.Now().Add(24 * time.Hour).Unix()
			for i, text := range bodies {
				id := strconv.Itoa(4000 + i)
				body := strings.Repeat(text, 6000)
				record := satelliteTraceRecord{RequestTrace: RequestTrace{Id: 4000 + i, TraceId: id, RequestId: id,
					Seq: 1, CreatedAt: at, Direction: TraceDirectionClientRequest, Body: body, BodySize: int64(len(body))}, PayloadUserID: 771}
				payload, err := common.Marshal(record)
				require.NoError(t, err)
				batches[i/2] = append(batches[i/2], SatelliteLogEvent{ID: int64(4000 + i), Kind: "trace", SourceID: id, Payload: payload})
			}

			// Start both writers at their first chunk INSERT. A deadlock hidden by
			// a transaction retry is still a failure. SQLite has one writer.
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			var writes [2][]string
			type batchIndex struct{}
			ready := make(chan struct{}, 2)
			start := make(chan struct{})
			if dialect == "sqlite" {
				close(start)
			} else {
				pool, err := db.DB()
				require.NoError(t, err)
				pool.SetMaxOpenConns(2)
			}
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("test:trace_chunk_order", func(tx *gorm.DB) {
				if tx.Statement.Table != db.NamingStrategy.TableName("request_trace_payload_chunks") {
					return
				}
				i, ok := tx.Statement.Context.Value(batchIndex{}).(int)
				if !ok {
					return
				}
				if len(writes[i]) == 0 {
					ready <- struct{}{}
					select {
					case <-start:
					case <-ctx.Done():
						tx.AddError(ctx.Err())
						return
					}
				}
				switch value := tx.Statement.ReflectValue.Interface().(type) {
				case RequestTracePayloadChunk:
					writes[i] = append(writes[i], value.Digest)
				case []RequestTracePayloadChunk:
					for _, row := range value {
						writes[i] = append(writes[i], row.Digest)
					}
				}
			}))
			results := make(chan error, 2)
			for i := range batches {
				go func() {
					results <- ImportSatelliteTraceEvents(context.WithValue(ctx, batchIndex{}, i), "parallel", batches[i])
				}()
			}
			if dialect != "sqlite" {
				for range batches {
					select {
					case <-ready:
					case <-ctx.Done():
						cancel()
					}
				}
				close(start)
			}
			for range batches {
				assert.NoError(t, <-results)
			}
			require.NoError(t, ctx.Err())
			if dialect != "sqlite" {
				require.Len(t, writes[0], 2)
				assert.Equal(t, writes[0], writes[1], "opposite event order must take the same chunk locks exactly once")
			}
			for _, batch := range batches {
				require.NoError(t, ImportSatelliteTraceEvents(t.Context(), "parallel", batch))
			}
			var count int64
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&count).Error)
			assert.EqualValues(t, 2, count)
			require.NoError(t, db.Model(&RequestTrace{}).Count(&count).Error)
			assert.EqualValues(t, 4, count)
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("target_id > 0").Count(&count).Error)
			assert.EqualValues(t, 4, count)
			for i, text := range bodies {
				row, err := GetRequestTraceLegContext(t.Context(), strconv.Itoa(4000+i), 1)
				require.NoError(t, err)
				assert.Equal(t, strings.Repeat(text, 6000), row.Body)
			}
		})
	}
}

func TestSatelliteTracePrefetchDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			oldLogDB, oldKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			SetSatelliteTraceWireCapability("")
			satelliteTraceWireBatchEnabled()
			t.Cleanup(func() {
				SetSatelliteTraceWireCapability("")
				satelliteTraceWireBatchEnabled()
				assert.NoError(t, db.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}))
				LOG_DB = oldLogDB
				common.SetLogDatabaseType(oldKind)
			})
			require.NoError(t, MigrateSatelliteLogSync())
			rows := make([]SatelliteLogOutbox, 35)
			firstWindowBytes := 0
			for i := range rows {
				body := "消息🙂 <>& \"quoted\""
				if i == 16 {
					// Fewer than 64 Ki characters but more than 64 KiB in UTF-8.
					body = strings.Repeat("界🙂", 10000)
				}
				payload, err := common.Marshal(map[string]any{"body": body, "body_encoding": "", "future": map[string]any{"index": i}})
				require.NoError(t, err)
				rows[i] = SatelliteLogOutbox{Kind: "trace", SourceID: strconv.Itoa(i + 1), Payload: string(payload), Priority: -1}
				require.NoError(t, db.Create(&rows[i]).Error)
				if i < 16 {
					canonical, err := canonicalSatelliteTracePayload(payload)
					require.NoError(t, err)
					firstWindowBytes += len(canonical)
				}
			}
			callbackBound := "satellite_prefetch_memory_bound"
			require.NoError(t, db.Callback().Query().After("gorm:query").Register(callbackBound, func(tx *gorm.DB) {
				window, ok := tx.Statement.Dest.(*[]SatelliteLogOutbox)
				if !ok {
					return
				}
				bytes := 0
				for _, row := range *window {
					assert.LessOrEqual(t, len(row.Payload), 64<<10, "multibyte JSON must not bypass the small-record byte limit")
					bytes += len(row.Payload)
				}
				assert.LessOrEqual(t, bytes, 1<<20, "a pending read must not preload large historical bodies")
			}))
			t.Cleanup(func() { assert.NoError(t, db.Callback().Query().Remove(callbackBound)) })
			events, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, 2<<20)
			require.NoError(t, err)
			require.Len(t, events, len(rows))
			for i, event := range events {
				assert.Equal(t, rows[i].ID, event.ID)
				assert.Equal(t, rows[i].SourceID, event.SourceID)
				assert.Equal(t, rows[i].Payload, string(event.Payload), "prefetch must not rewrite receipt bytes")
			}
			replayed, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, 2<<20)
			require.NoError(t, err)
			assert.Equal(t, events, replayed)

			// Another sender can confirm a candidate after IDs are selected.
			deleted := false
			callback := "satellite_prefetch_concurrent_ack"
			require.NoError(t, db.Callback().Query().After("gorm:query").Register(callback, func(tx *gorm.DB) {
				if deleted || tx.Statement.Schema == nil || tx.Statement.Schema.Table != db.NamingStrategy.TableName("satellite_log_outboxes") {
					return
				}
				deleted = true
				tx.AddError(db.Where("id = ?", rows[17].ID).Delete(&SatelliteLogOutbox{}).Error)
			}))
			t.Cleanup(func() { assert.NoError(t, db.Callback().Query().Remove(callback)) })
			remaining, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, 2<<20)
			require.NoError(t, err)
			require.True(t, deleted)
			expected := append(append([]SatelliteLogEvent(nil), events[:17]...), events[18:]...)
			assert.Equal(t, expected, remaining, "missing candidates are skipped without reordering later events")

			// A later malformed candidate must not be parsed before the budget
			// stop, even when its JSON was read in the same bounded window.
			require.NoError(t, db.Model(&SatelliteLogOutbox{}).Where("id = ?", rows[20].ID).Update("payload", "{").Error)
			bounded, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, firstWindowBytes)
			require.NoError(t, err)
			assert.Equal(t, events[:16], bounded)
			require.NoError(t, db.Where("id <= ?", rows[15].ID).Delete(&SatelliteLogOutbox{}).Error)
			oversized, err := PendingSatelliteTraceEventsFIFO(t.Context(), 128, 1)
			require.NoError(t, err)
			assert.Equal(t, events[16:17], oversized, "one large first event must still advance")
			_, err = PendingSatelliteTraceEventsFIFO(t.Context(), 128, 2<<20)
			require.EqualError(t, err, "invalid satellite trace delivery record")
		})
	}
}

func TestSatelliteTraceSpoolDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLogDB, previousKind := LOG_DB, common.LogDatabaseType()
			previousMainKind := common.MainDatabaseType()
			previousDiskSpace := satelliteTraceSpoolDiskSpace
			previousDataExport := common.DataExportEnabled
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			common.SetMainDatabaseType(common.DatabaseType(dialect))
			common.DataExportEnabled = false
			satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 32 << 30, 24 << 30, nil }
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "spool-us2")
			directory := t.TempDir()
			t.Setenv("SATELLITE_TRACE_SPOOL_DIR", directory)
			t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")
			t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "1048576")
			t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "16")
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
				LOG_DB = previousLogDB
				common.SetLogDatabaseType(previousKind)
				common.SetMainDatabaseType(previousMainKind)
				satelliteTraceSpoolDiskSpace = previousDiskSpace
				common.DataExportEnabled = previousDataExport
			})
			require.NoError(t, db.AutoMigrate(&Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
			require.NoError(t, MigrateSatelliteLogSync())
			ctx, now := t.Context(), time.Now().Unix()
			short := &RequestTrace{CreatedAt: now, Direction: TraceDirectionClientRequest}
			require.NoError(t, StoreRequestTraceBody(short, "small body", 88))
			assert.Equal(t, "small body", short.Body)
			assert.Empty(t, short.BodyEncoding)
			body := strings.Repeat("A complete message: \"quoted\", \\escaped, 中文 <>& \u2028\u2029\n", 1200)
			encodedBody, err := common.Marshal(body)
			require.NoError(t, err)
			traces := []*RequestTrace{
				{TraceId: "spool-success", RequestId: "spool-success", Seq: 1, Direction: TraceDirectionClientRequest, CreatedAt: now},
				{TraceId: "spool-success", RequestId: "spool-success", Seq: 2, Direction: TraceDirectionUpstreamRequest, CreatedAt: now},
				{TraceId: "spool-failure", RequestId: "spool-failure", Seq: 1, Direction: TraceDirectionClientResponse, Status: 429, CreatedAt: now},
				{TraceId: "spool-pending", RequestId: "spool-pending", Seq: 1, Direction: TraceDirectionUpstreamResponse, Status: 200, CreatedAt: now},
			}
			refs := make([]satelliteTraceSpoolRef, len(traces))
			for i, trace := range traces {
				trace.BodySize = int64(len(body))
				require.NoError(t, StoreRequestTraceBody(trace, body, 88))
				assert.Equal(t, satelliteTraceSpoolEncoding, trace.BodyEncoding)
				var err error
				refs[i], err = parseSatelliteTraceSpoolRef(trace.Body)
				require.NoError(t, err)
				assert.EqualValues(t, len(encodedBody), refs[i].JSONSize, "expanded delivery budget includes JSON escaping")
				require.FileExists(t, filepath.Join(directory, refs[i].ID+".gz"))
				var staged SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, refs[i].ID).First(&staged).Error)
				assert.Zero(t, staged.TargetID, "files are registered before their source row is published")
			}
			t.Run("outbox failure rolls back the exchange and leaves each staged body retryable", func(t *testing.T) {
				attempt := make([]*RequestTrace, 0, len(traces))
				for _, trace := range traces {
					retry := *trace
					attempt = append(attempt, &retry)
				}
				require.NoError(t, db.Callback().Create().After("gorm:create").Register("reject_trace_outbox", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_outboxes") {
						tx.AddError(errors.New("trace queue unavailable"))
					}
				}))
				err := SaveRequestTraces(attempt)
				require.NoError(t, db.Callback().Create().Remove("reject_trace_outbox"))
				require.Error(t, err)
				var count int64
				for _, table := range []any{&RequestTrace{}, &SatelliteLogOutbox{}} {
					require.NoError(t, db.Model(table).Count(&count).Error)
					assert.Zero(t, count)
				}
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).
					Where("source_node = ? AND kind = ? AND target_id = 0", "spool-us2", satelliteLocalSpoolKind).Count(&count).Error)
				assert.EqualValues(t, len(refs), count)
			})
			require.NoError(t, SaveRequestTraces(traces))
			var chunkCount int64
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&chunkCount).Error)
			assert.Zero(t, chunkCount, "satellites do not duplicate large bodies into SQL chunks")
			for i, trace := range traces {
				var stored RequestTrace
				require.NoError(t, db.First(&stored, trace.Id).Error)
				assert.Less(t, len(stored.Body), 1024)
				assert.NotContains(t, stored.Body, "A complete message")
				var staged SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, refs[i].ID).First(&staged).Error)
				assert.Equal(t, trace.Id, staged.TargetID)
			}
			var queued []SatelliteLogOutbox
			require.NoError(t, db.Order("id").Find(&queued).Error)
			require.Len(t, queued, 4)
			for i, row := range queued {
				assert.Equal(t, "trace", row.Kind)
				assert.Equal(t, strconv.Itoa(traces[i].Id), row.SourceID)
				assert.Equal(t, traces[i].CreatedAt, row.CreatedAt)
				assert.Less(t, len(row.Payload), 4096)
				assert.NotContains(t, row.Payload, "A complete message")
			}

			// A disabled writer or a fresh read must still deliver existing files.
			t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "false")
			events, err := PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
			require.NoError(t, err)
			require.Len(t, events, 4)
			replayed, err := PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
			require.NoError(t, err)
			assert.Equal(t, events, replayed, "receipt hashes must survive retries without reserialization drift")
			selection, err := ReserveSatelliteTraceBatch(ctx, 4<<20, true, nil)
			require.NoError(t, err)
			require.Len(t, selection.IDs, len(events))
			next, err := ReserveSatelliteTraceBatch(ctx, 4<<20, true, selection.IDs)
			require.NoError(t, err)
			assert.Empty(t, next.IDs, "no other encoder may claim an in-flight file")
			cancelled, cancel := context.WithCancel(ctx)
			cancel()
			_, err = selection.Materialize(cancelled)
			require.ErrorIs(t, err, context.Canceled)
			packed, err := selection.Materialize(ctx)
			require.NoError(t, err)
			assert.Equal(t, events, packed, "deferred reads must preserve every legacy receipt")
			for i, event := range events {
				// Rebuild the pre-pipeline representation from the original
				// outbox record, including its escaped and non-ASCII text.
				legacy, err := sjson.SetBytes([]byte(queued[i].Payload), "body", body)
				require.NoError(t, err)
				legacy, err = sjson.SetBytes(legacy, "body_encoding", "")
				require.NoError(t, err)
				template, err := satelliteTraceInlineTemplate(legacy, body)
				require.NoError(t, err)
				require.NotEmpty(t, template)
				assert.Equal(t, template, event.TracePayloadTemplate)
				assert.Equal(t, legacy, []byte(event.Payload))
				var record satelliteTraceRecord
				require.NoError(t, common.Unmarshal(event.Payload, &record))
				assert.Equal(t, body, record.Body)
				assert.Empty(t, record.BodyEncoding)
				assert.Equal(t, 88, record.PayloadUserID)
				var reloaded RequestTrace
				require.NoError(t, db.First(&reloaded, traces[i].Id).Error)
				require.NoError(t, materializeRequestTraceBody(ctx, &reloaded))
				assert.Equal(t, body, reloaded.Body)
			}
			bounded, err := PendingSatelliteTraceEventsFIFO(ctx, 128, len(events[0].Payload))
			require.NoError(t, err)
			assert.Len(t, bounded, 1, "delivery limits count expanded wire bytes, not tiny SQL references")
			t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")

			// The primary imports the complete inline wire and deduplicates it in
			// its own transaction. The fixture keeps source and target IDs separate.
			t.Setenv("SATELLITE_ROLE", "primary")
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "spool-us2", events[:1]))
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&chunkCount).Error)
			require.Positive(t, chunkCount)
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "spool-us2", events[1:3]))
			var deduplicatedCount int64
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&deduplicatedCount).Error)
			assert.Equal(t, chunkCount, deduplicatedCount, "all legs retain the same user-scoped deduplication owner")
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "spool-us2", events[:3]))
			for _, event := range events[:3] {
				var receipt SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", "trace", event.SourceID).First(&receipt).Error)
				assert.NotEqual(t, event.SourceID, strconv.Itoa(receipt.TargetID))
				var imported RequestTrace
				require.NoError(t, db.First(&imported, receipt.TargetID).Error)
				assert.Equal(t, requestTraceChunksEncoding, imported.BodyEncoding)
				require.NoError(t, materializeRequestTraceBody(ctx, &imported))
				assert.Equal(t, body, imported.Body)
				assert.EqualValues(t, len(body), imported.BodySize)
			}
			var traceCount, receiptCount int64
			require.NoError(t, db.Model(&RequestTrace{}).Count(&traceCount).Error)
			assert.EqualValues(t, 7, traceCount, "replayed deliveries do not create duplicate traces")
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Count(&receiptCount).Error)
			rollback := make([]SatelliteLogEvent, 2)
			for i := range rollback {
				var record satelliteTraceRecord
				require.NoError(t, common.Unmarshal(events[0].Payload, &record))
				record.Id = 900001 + i
				record.TraceId = "rollback-" + strconv.Itoa(i)
				record.Body = strings.Repeat("new body that must roll back\n", 2000)
				if i == 1 {
					record.BodyEncoding = "unsupported"
				}
				payload, err := common.Marshal(record)
				require.NoError(t, err)
				rollback[i] = SatelliteLogEvent{ID: int64(900001 + i), Kind: "trace", SourceID: strconv.Itoa(record.Id), Payload: payload}
			}
			require.Error(t, ImportSatelliteTraceEvents(ctx, "spool-us2", rollback))
			for _, check := range []struct {
				model    any
				expected int64
			}{
				{&RequestTrace{}, traceCount}, {&SatelliteLogReceipt{}, receiptCount}, {&RequestTracePayloadChunk{}, chunkCount},
			} {
				var count int64
				require.NoError(t, db.Model(check.model).Count(&count).Error)
				assert.Equal(t, check.expected, count, "failed imports roll back bodies, traces and receipts together")
			}
			_, deleted, err := CleanupSatelliteTraceSpool(ctx, "")
			require.NoError(t, err)
			assert.Zero(t, deleted, "primary retention never owns satellite files")

			t.Setenv("SATELLITE_ROLE", "satellite")
			old := time.Unix(now-7200, 0)
			require.NoError(t, os.Chtimes(filepath.Join(directory, refs[3].ID+".gz"), old, old))
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ?", "spool-us2", satelliteLocalSpoolKind).Update("created_at", old.Unix()).Error)
			// A publisher must be able to store a body while the aged page
			// is being checked against the database, even with one connection.
			var concurrent string
			require.NoError(t, db.Callback().Query().After("gorm:query").Register("publish_during_spool_scan", func(tx *gorm.DB) {
				if _, batch := tx.Statement.Dest.(*[]string); !batch || concurrent != "" {
					return
				}
				var writeErr error
				concurrent, writeErr = storeSatelliteTraceSpool("during sweep", SatelliteLogEventMaxBytes, func(string) error { return nil })
				if writeErr != nil {
					tx.AddError(writeErr)
				}
			}))
			_, deleted, err = CleanupSatelliteTraceSpool(ctx, "")
			require.NoError(t, db.Callback().Query().Remove("publish_during_spool_scan"))
			require.NoError(t, err)
			assert.Zero(t, deleted, "age alone cannot reclaim an unacknowledged linked body")
			stored, err := readSatelliteTraceSpool(ctx, concurrent)
			require.NoError(t, err)
			assert.Equal(t, "during sweep", stored)
			written, err := parseSatelliteTraceSpoolRef(concurrent)
			require.NoError(t, err)
			require.NoError(t, removeAcknowledgedTraceSpoolFiles(ctx, []string{written.ID}))
			ack := []int64{events[0].ID, events[1].ID, events[2].ID}
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, ack))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, ack))
			for _, trace := range traces[:2] {
				var count int64
				require.NoError(t, db.Model(&RequestTrace{}).Where("id = ?", trace.Id).Count(&count).Error)
				assert.Zero(t, count)
			}
			var failed RequestTrace
			require.NoError(t, db.First(&failed, traces[2].Id).Error)
			assert.Equal(t, 429, failed.Status)
			assert.Empty(t, failed.Body)
			assert.Empty(t, failed.BodyEncoding)
			assert.True(t, failed.Truncated)
			require.FileExists(t, filepath.Join(directory, refs[0].ID+".gz"), "ACK commits cleanup metadata before deleting files")
			// A previous cleanup may have synced the directory and crashed
			// before clearing its receipts. A retry must finish the entire batch.
			require.NoError(t, os.Remove(filepath.Join(directory, refs[1].ID+".gz")))
			obstruction := filepath.Join(directory, refs[2].ID+".tmp")
			require.NoError(t, os.Mkdir(obstruction, 0700))
			require.NoError(t, os.WriteFile(filepath.Join(obstruction, "guard"), nil, 0600))
			_, err = CleanupAcknowledgedSatelliteTraceSpool(ctx)
			require.Error(t, err)
			var outstanding int64
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ?", "spool-us2", satelliteLocalSpoolCleanupKind).Count(&outstanding).Error)
			assert.EqualValues(t, 3, outstanding, "a partial unlink must leave all cleanup receipts retryable")
			require.NoError(t, os.Remove(filepath.Join(obstruction, "guard")))
			require.NoError(t, os.Remove(obstruction))
			deleted, err = CleanupAcknowledgedSatelliteTraceSpool(ctx)
			require.NoError(t, err)
			assert.Equal(t, 3, deleted)
			deleted, err = CleanupAcknowledgedSatelliteTraceSpool(ctx)
			require.NoError(t, err)
			assert.Zero(t, deleted)
			for _, ref := range refs[:3] {
				assert.NoFileExists(t, filepath.Join(directory, ref.ID+".gz"))
			}
			require.FileExists(t, filepath.Join(directory, refs[3].ID+".gz"))
			remaining, err := PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
			require.NoError(t, err)
			require.Len(t, remaining, 1)
			assert.Equal(t, events[3], remaining[0])

			// Corrupt or unsafe references leave their queued event unacknowledged.
			pendingPath := filepath.Join(directory, refs[3].ID+".gz")
			compressed, err := os.ReadFile(pendingPath)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(pendingPath, make([]byte, len(compressed)), 0600))
			_, err = PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
			require.Error(t, err)
			require.NoError(t, os.WriteFile(pendingPath, compressed, 0600))
			for _, invalid := range []string{`{"id":"../outside"}`, `not-json`} {
				var record satelliteTraceRecord
				require.NoError(t, common.UnmarshalJsonStr(queued[3].Payload, &record))
				record.Body = invalid
				payload, err := common.Marshal(record)
				require.NoError(t, err)
				require.NoError(t, db.Model(&SatelliteLogOutbox{}).Where("id = ?", queued[3].ID).Update("payload", string(payload)).Error)
				_, err = PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
				require.Error(t, err)
			}
			require.NoError(t, db.Model(&SatelliteLogOutbox{}).Where("id = ?", queued[3].ID).Update("payload", queued[3].Payload).Error)
			remaining, err = PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
			require.NoError(t, err)
			assert.Equal(t, events[3:], remaining)

			// Quotas reject only new diagnostic files. Billing logs keep their
			// existing amounts and retain a bounded admin-only request preview.
			for _, limits := range []struct{ bytes, files string }{
				{"1048576", "1"}, {strconv.Itoa(len(compressed)), "16"},
			} {
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", limits.bytes)
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", limits.files)
				refused := &RequestTrace{Body: "fallback", CreatedAt: now}
				require.Error(t, StoreRequestTraceBody(refused, body, 88))
				assert.Equal(t, "fallback", refused.Body)
				remaining, err = PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
				require.NoError(t, err)
				assert.Equal(t, events[3:], remaining)
			}
			enableRequestBodyLogging(t)
			other := NewLogOther()
			attachRequestBody(newRequestBodyContext(t, "application/json", body), other)
			admin := other.Snapshot()[logOtherAdminInfoKey].(map[string]any)
			assert.Len(t, admin["request_body"].(string), 2<<10)
			assert.EqualValues(t, len(body), admin["request_body_truncated"])
			log := Log{UserId: 88, RequestId: "spool-full-consume", Type: LogTypeConsume, CreatedAt: now, Quota: 456, DailyQuotaRecorded: true, Other: other.JSONString()}
			require.NoError(t, createSatelliteLog(&log))
			logs, err := PendingSatelliteLogEvents(ctx, 64, 4<<20, "log")
			require.NoError(t, err)
			require.Len(t, logs, 1)
			var delivered satelliteUsageLog
			require.NoError(t, common.Unmarshal(logs[0].Payload, &delivered))
			assert.Equal(t, log.Quota, delivered.Quota)
			assert.True(t, delivered.DailyQuotaRecorded)
			assert.Less(t, len(logs[0].Payload), 8<<10)
			t.Setenv("SATELLITE_ROLE", "primary")
			require.NoError(t, ImportSatelliteLogEvent(ctx, "spool-us2", logs[0]))
			var logReceipt SatelliteLogReceipt
			require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", "log", logs[0].SourceID).First(&logReceipt).Error)
			var importedLog Log
			require.NoError(t, db.First(&importedLog, logReceipt.TargetID).Error)
			assert.Equal(t, log.Quota, importedLog.Quota)
			assert.True(t, importedLog.DailyQuotaRecorded)
			t.Setenv("SATELLITE_ROLE", "satellite")

			// Retain the disk reserve as well as the independent spool quota.
			t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "1048576")
			t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "16")
			satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 32 << 30, 2 << 30, nil }
			require.Error(t, StoreRequestTraceBody(&RequestTrace{CreatedAt: now}, body, 88))
			satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 32 << 30, 24 << 30, nil }

			// An abandoned publication can expire; a failed DB cleanup cannot
			// remove its file before the transaction is safely committed.
			abandoned := &RequestTrace{TraceId: "abandoned", RequestId: "abandoned", CreatedAt: now}
			require.NoError(t, StoreRequestTraceBody(abandoned, body, 88))
			abandonedRef, err := parseSatelliteTraceSpoolRef(abandoned.Body)
			require.NoError(t, err)
			abandonedPath := filepath.Join(directory, abandonedRef.ID+".gz")
			require.NoError(t, os.Chtimes(abandonedPath, old, old))
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, abandonedRef.ID).Update("created_at", old.Unix()).Error)
			require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("reject_spool_orphan_cleanup", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_receipts") {
					tx.AddError(errors.New("cleanup unavailable"))
				}
			}))
			_, _, cleanupErr := CleanupSatelliteTraceSpool(ctx, "")
			require.NoError(t, db.Callback().Delete().Remove("reject_spool_orphan_cleanup"))
			require.Error(t, cleanupErr)
			require.FileExists(t, abandonedPath)
			_, deleted, err = CleanupSatelliteTraceSpool(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, 1, deleted)
			assert.NoFileExists(t, abandonedPath)
			require.Error(t, SaveRequestTraces([]*RequestTrace{abandoned}), "late publication must not queue a body already reclaimed")
			var abandonedCount int64
			require.NoError(t, db.Model(&RequestTrace{}).Where("trace_id = ?", abandoned.TraceId).Count(&abandonedCount).Error)
			assert.Zero(t, abandonedCount)
			remaining, err = PendingSatelliteTraceEventsFIFO(ctx, 128, 4<<20)
			require.NoError(t, err)
			assert.Equal(t, events[3:], remaining, "an old but linked pending body remains intact")
			missing := &RequestTrace{TraceId: "missing-stage", CreatedAt: now}
			require.NoError(t, StoreRequestTraceBody(missing, body, 88))
			missingRef, err := parseSatelliteTraceSpoolRef(missing.Body)
			require.NoError(t, err)
			require.NoError(t, os.Remove(filepath.Join(directory, missingRef.ID+".gz")))
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, missingRef.ID).Update("created_at", old.Unix()).Error)
			_, deleted, err = CleanupSatelliteTraceSpool(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, 1, deleted, "missing staged files cannot strand their registration forever")
			var missingCount int64
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, missingRef.ID).Count(&missingCount).Error)
			assert.Zero(t, missingCount)
			_, deleted, err = CleanupSatelliteTraceSpool(ctx, "")
			require.NoError(t, err)
			assert.Zero(t, deleted, "repeated cleanup preserves the outstanding linked body")

			// A mixed main/log database can skip the SQL row lock. Simulate a
			// writer claiming the registration after GC reads it but before DELETE.
			late := &RequestTrace{TraceId: "late-publication", CreatedAt: now}
			require.NoError(t, StoreRequestTraceBody(late, body, 88))
			lateRef, err := parseSatelliteTraceSpoolRef(late.Body)
			require.NoError(t, err)
			latePath := filepath.Join(directory, lateRef.ID+".gz")
			require.NoError(t, os.Chtimes(latePath, old, old))
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, lateRef.ID).Update("created_at", old.Unix()).Error)
			require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("claim_spool_before_cleanup", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_receipts") {
					result := tx.Session(&gorm.Session{NewDB: true}).Model(&SatelliteLogReceipt{}).
						Where("source_node = ? AND kind = ? AND source_id = ? AND target_id = ?", "spool-us2", satelliteLocalSpoolKind, lateRef.ID, 0).
						Update("target_id", 777)
					if result.Error != nil {
						tx.AddError(result.Error)
					}
				}
			}))
			common.SetMainDatabaseType(common.DatabaseTypeSQLite)
			_, deleted, cleanupErr = CleanupSatelliteTraceSpool(ctx, "")
			common.SetMainDatabaseType(common.DatabaseType(dialect))
			require.NoError(t, db.Callback().Delete().Remove("claim_spool_before_cleanup"))
			require.NoError(t, cleanupErr)
			assert.Zero(t, deleted, "a lost delete CAS must not unlink the newly claimed file")
			require.FileExists(t, latePath)
			var linked SatelliteLogReceipt
			require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "spool-us2", satelliteLocalSpoolKind, lateRef.ID).First(&linked).Error)
			assert.Equal(t, 777, linked.TargetID)

			t.Run("capacity follows other writers", func(t *testing.T) {
				capacityDirectory := t.TempDir()
				t.Setenv("SATELLITE_TRACE_SPOOL_DIR", capacityDirectory)
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "16")
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "1048576")
				warm, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.NoError(t, err)
				warmRef, err := parseSatelliteTraceSpoolRef(warm)
				require.NoError(t, err)
				legacyPath := filepath.Join(capacityDirectory, "legacy.gz")
				require.NoError(t, withSatelliteTraceSpoolLock(func() error {
					if err := os.Remove(filepath.Join(capacityDirectory, warmRef.ID+".gz")); err != nil {
						return err
					}
					if err := os.WriteFile(filepath.Join(capacityDirectory, "legacy.tmp"), make([]byte, 64), 0600); err != nil {
						return err
					}
					return os.Rename(filepath.Join(capacityDirectory, "legacy.tmp"), legacyPath)
				}))
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "1")
				_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.ErrorContains(t, err, "capacity reached", "old writers need no cache protocol, and unknown regular files still count")
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "16")
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", strconv.FormatInt(warmRef.CompressedSize+63, 10))
				_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.ErrorContains(t, err, "capacity reached")
				require.NoError(t, withSatelliteTraceSpoolLock(func() error { return os.Truncate(legacyPath, 32) }))
				fits, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.NoError(t, err, "in-place shrink must free capacity")
				fitsRef, err := parseSatelliteTraceSpoolRef(fits)
				require.NoError(t, err)
				require.NoError(t, withSatelliteTraceSpoolLock(func() error {
					if err := os.Remove(filepath.Join(capacityDirectory, fitsRef.ID+".gz")); err != nil {
						return err
					}
					if err := os.Truncate(legacyPath, 64); err != nil {
						return err
					}
					return os.Rename(legacyPath, filepath.Join(capacityDirectory, "renamed.gz"))
				}))
				_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.ErrorContains(t, err, "capacity reached", "in-place growth and rename must not lose its bytes")
				require.NoError(t, withSatelliteTraceSpoolLock(func() error {
					return os.Remove(filepath.Join(capacityDirectory, "renamed.gz"))
				}))
				_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.NoError(t, err, "another writer's deletion must free capacity")

				// A reused path is a different directory, not the previous watch.
				retired := filepath.Join(t.TempDir(), "retired")
				require.NoError(t, os.Rename(capacityDirectory, retired))
				require.NoError(t, os.Mkdir(capacityDirectory, 0700))
				require.NoError(t, os.WriteFile(filepath.Join(capacityDirectory, "replacement.gz"), make([]byte, 64), 0600))
				_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.ErrorContains(t, err, "capacity reached", "directory replacement must rebuild usage from its new inode")
				require.NoError(t, os.Remove(filepath.Join(capacityDirectory, "replacement.gz")))
				for _, invalid := range []string{"directory", "symlink"} {
					path := filepath.Join(capacityDirectory, "invalid")
					if invalid == "directory" {
						require.NoError(t, os.Mkdir(path, 0700))
					} else {
						require.NoError(t, os.Symlink(filepath.Join(retired, warmRef.ID+".gz"), path))
					}
					_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
					require.ErrorContains(t, err, "invalid file")
					require.NoError(t, os.Remove(path))
				}
				_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
				require.NoError(t, err, "removing invalid entries must allow a safe rescan")
			})

			// Separate writers share the directory cap rather than per-process
			// counters. No model request path participates in this contention.
			t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
			t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "1048576")
			t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "1")
			start := make(chan struct{})
			results := make(chan error, 2)
			var writers sync.WaitGroup
			for range 2 {
				writers.Go(func() {
					<-start
					results <- StoreRequestTraceBody(&RequestTrace{CreatedAt: now}, body, 88)
				})
			}
			close(start)
			writers.Wait()
			close(results)
			successful, rejected := 0, 0
			for err := range results {
				if err == nil {
					successful++
				} else {
					rejected++
				}
			}
			assert.Equal(t, 1, successful)
			assert.Equal(t, 1, rejected)
		})
	}
}

func TestSatelliteTraceUploaderHandoff(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")
	t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
	var senders []string
	ran, err := TryRunSatelliteTraceUploader(func() {
		senders = append(senders, "old")
		// Separate opens of the same shared spool must not select twice.
		other, err := TryRunSatelliteTraceUploader(func() { senders = append(senders, "duplicate") })
		require.NoError(t, err)
		assert.False(t, other)
		// Upload ownership neither blocks storage nor consumes a spool slot.
		remaining, err := satelliteTraceSpoolCapacity(1024, 1)
		require.NoError(t, err)
		assert.EqualValues(t, 1024, remaining)
	})
	require.NoError(t, err)
	require.True(t, ran)
	ran, err = TryRunSatelliteTraceUploader(func() { senders = append(senders, "new") })
	require.NoError(t, err)
	require.True(t, ran)
	assert.Equal(t, []string{"old", "new"}, senders)
}

func TestSatelliteTraceSpoolWaitingPublisherGetsTurn(t *testing.T) {
	t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
	synctest.Test(t, func(t *testing.T) {
		order := make(chan string, 3)
		done := make(chan error, 2)
		err := withSatelliteTraceSpoolLock(func() error {
			for _, op := range []string{"write", "collect"} {
				go func() {
					done <- withSatelliteTraceSpoolLock(func() error {
						order <- op
						return nil
					})
				}()
				synctest.Wait()
			}
			return nil
		})
		require.NoError(t, err)
		// A publisher immediately starting another leg cannot jump the queue.
		require.NoError(t, withSatelliteTraceSpoolLock(func() error {
			order <- "next"
			return nil
		}))
		require.NoError(t, <-done)
		require.NoError(t, <-done)
		assert.Equal(t, []string{"write", "collect", "next"}, []string{<-order, <-order, <-order})
	})
}

func TestSatelliteTraceSpoolCapacityBackpressure(t *testing.T) {
	t.Setenv("SATELLITE_ROLE", "satellite")
	t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")
	t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "1048576")
	t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "1")
	previousDiskSpace := satelliteTraceSpoolDiskSpace
	satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 32 << 30, 24 << 30, nil }
	t.Cleanup(func() { satelliteTraceSpoolDiskSpace = previousDiskSpace })
	body := strings.Repeat("A complete trace: \"quoted\", \\escaped, 中文\n", 4096)

	t.Run("spare CPU keeps the full body readable under the byte cap", func(t *testing.T) {
		now := time.Unix(1700000000, 0)
		available := common.SystemStatus{SampledAt: now, CPUUsage: 42, MemoryUsage: 31}
		var attachment bytes.Buffer
		enc := base64.NewEncoder(base64.StdEncoding, &attachment)
		_, err := io.CopyN(enc, sha3.NewSHAKE128(), 3<<20)
		require.NoError(t, err)
		require.NoError(t, enc.Close())
		var history strings.Builder
		for i := range 4096 {
			history.WriteString(`{"role":"assistant","content":"Received tool result ` + strconv.Itoa(i) + `"}`)
		}
		for _, raw := range [][]byte{[]byte(history.String()), attachment.Bytes()} {
			original := satelliteTraceSpoolBuffer{limit: 16 << 20, maxBytes: 16 << 20}
			require.NoError(t, original.compress(raw, now, available))
			capacity := int64(original.Len() - 1)
			for _, sample := range []common.SystemStatus{{}, {SampledAt: now.Add(-time.Minute), MemoryUsage: 31}, {SampledAt: now, CPUUsage: 96, MemoryUsage: 31}, {SampledAt: now, MemoryUsage: 92}} {
				limited := satelliteTraceSpoolBuffer{limit: capacity, maxBytes: capacity * 3, rechecked: true}
				require.ErrorIs(t, limited.compress(raw, now, sample), errSatelliteTraceSpoolCapacity)
			}
			full := satelliteTraceSpoolBuffer{limit: capacity, maxBytes: capacity * 3, rechecked: true}
			require.NoError(t, full.compress(raw, now, available))
			require.LessOrEqual(t, int64(full.Len()), capacity)
			reader, err := gzip.NewReader(&full)
			require.NoError(t, err)
			decoded, err := io.ReadAll(reader)
			require.NoError(t, err)
			require.NoError(t, reader.Close())
			require.True(t, bytes.Equal(raw, decoded))
		}
	})

	t.Run("a rejected gzip write cannot corrupt the next spool body or its receipt", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", dir)
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "18")
		var registered string
		register := func(value string) error { registered = value; return nil }
		_, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity)
		require.Empty(t, registered)

		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "1048576")
		next := strings.Repeat("工具 <>&\x00\xff\u2028\u2029\n", 6000)
		escaped, err := common.Marshal(next)
		require.NoError(t, err)
		value, err := storeSatelliteTraceSpool(next, len(escaped), register)
		require.NoError(t, err)
		require.Equal(t, value, registered)
		ref, err := parseSatelliteTraceSpoolRef(value)
		require.NoError(t, err)
		assert.EqualValues(t, len(escaped), ref.JSONSize)
		assert.EqualValues(t, len(next), ref.Size)
		assert.Equal(t, requestTraceDigest([]byte(next)), ref.Digest)
		// The old uploader must still be able to open a newly published file.
		data, err := os.ReadFile(filepath.Join(dir, ref.ID+".gz"))
		require.NoError(t, err)
		assert.EqualValues(t, len(data), ref.CompressedSize)
		reader, err := gzip.NewReader(bytes.NewReader(data))
		require.NoError(t, err)
		got, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		assert.Equal(t, next, string(got))
	})

	t.Run("a warm directory still observes the other writer and the free space reserve", func(t *testing.T) {
		dir := t.TempDir()
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", dir)
		WarmSatelliteTraceSpoolIndex()
		other := filepath.Join(dir, strings.Repeat("b", 64)+".tmp")
		require.NoError(t, os.WriteFile(other, []byte("in progress"), 0600))
		registered := 0
		register := func(string) error { registered++; return nil }
		_, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity)
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "1048576")
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "137438953473")
		_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorContains(t, err, "limit is invalid")
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", "137438953472")
		space := satelliteTraceSpoolDiskSpace
		t.Cleanup(func() { satelliteTraceSpoolDiskSpace = space })
		satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 200 << 30, 30 << 30, nil }
		_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorContains(t, err, "disk reserve")
		assert.Zero(t, registered)
		satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 200 << 30, 120 << 30, nil }
		value, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.NoError(t, err)
		assert.Equal(t, 1, registered)
		retained, err := readSatelliteTraceSpool(t.Context(), value)
		require.NoError(t, err)
		assert.Equal(t, body, retained)
		assert.FileExists(t, other)
	})

	t.Run("limits preserve stored bodies and recover after cleanup", func(t *testing.T) {
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
		registered := 0
		register := func(string) error { registered++; return nil }
		encoded, err := common.Marshal(body)
		require.NoError(t, err)
		_, err = storeSatelliteTraceSpool(body, len(encoded)-1, register)
		require.ErrorContains(t, err, "delivery limit")
		assert.Zero(t, registered, "an oversized escaped body must not consume a file or create a receipt")
		value, err := storeSatelliteTraceSpool(body, len(encoded), register)
		require.NoError(t, err)
		ref, err := parseSatelliteTraceSpoolRef(value)
		require.NoError(t, err)
		assert.EqualValues(t, len(encoded), ref.JSONSize)
		_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity, "the file cap rejects without publishing a new reference")
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "2")
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", strconv.FormatInt(ref.CompressedSize, 10))
		_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity, "the byte cap rejects independently of the file cap")
		assert.Equal(t, 1, registered)
		retained, err := readSatelliteTraceSpool(t.Context(), value)
		require.NoError(t, err)
		assert.Equal(t, body, retained)

		require.NoError(t, removeAcknowledgedTraceSpoolFiles(t.Context(), []string{ref.ID}))
		value, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.NoError(t, err, "use compressed size: the full body fits after cleanup, exactly at the byte cap")
		ref, err = parseSatelliteTraceSpoolRef(value)
		require.NoError(t, err)
		assert.Less(t, ref.CompressedSize, int64(len(body)))
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_BYTES", strconv.FormatInt(2*ref.CompressedSize-1, 10))
		_, err = storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, register)
		require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity, "a near-full spool cannot publish a body whose gzip footer exceeds the remaining bytes")
		assert.Equal(t, 2, registered)
		retained, err = readSatelliteTraceSpool(t.Context(), value)
		require.NoError(t, err)
		assert.Equal(t, body, retained)
	})

	t.Run("registration failure releases the unpublished file", func(t *testing.T) {
		directory := t.TempDir()
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", directory)
		_, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return errors.New("registration unavailable") })
		require.EqualError(t, err, "satellite trace spool registration failed")
		entries, err := os.ReadDir(directory)
		require.NoError(t, err)
		require.Len(t, entries, 1)
		assert.Equal(t, ".lock", entries[0].Name())
		value, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error { return nil })
		require.NoError(t, err, "a rolled-back publication must not consume the only file slot")
		retained, err := readSatelliteTraceSpool(t.Context(), value)
		require.NoError(t, err)
		assert.Equal(t, body, retained)
	})

	t.Run("registration does not block another capture and still consumes capacity", func(t *testing.T) {
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
		t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "2")
		var second string
		register := func(string) error { return nil }
		first, err := storeSatelliteTraceSpool(body, SatelliteLogEventMaxBytes, func(string) error {
			var err error
			second, err = storeSatelliteTraceSpool("independent", SatelliteLogEventMaxBytes, register)
			require.NoError(t, err)
			_, err = storeSatelliteTraceSpool("third", SatelliteLogEventMaxBytes, register)
			require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity)
			return nil
		})
		require.NoError(t, err)
		for ref, want := range map[string]string{first: body, second: "independent"} {
			got, err := readSatelliteTraceSpool(t.Context(), ref)
			require.NoError(t, err)
			assert.Equal(t, want, got)
		}
	})

	t.Run("compression stops consuming an oversized body", func(t *testing.T) {
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", t.TempDir())
		compressed := satelliteTraceSpoolBuffer{limit: 32, maxBytes: 32, maxFiles: 1}
		writer, err := fastgzip.NewWriterLevel(&compressed, fastgzip.BestSpeed)
		require.NoError(t, err)
		source := &io.LimitedReader{R: strings.NewReader(body), N: int64(len(body))}
		_, err = io.Copy(writer, source)
		require.ErrorIs(t, err, errSatelliteTraceSpoolCapacity)
		assert.Positive(t, source.N, "stop reading and hashing the rest of the body once it cannot fit")
		assert.LessOrEqual(t, compressed.Len(), 32)
		assert.ErrorIs(t, writer.Close(), errSatelliteTraceSpoolCapacity)
	})

	t.Run("cleanup during compression admits the current body", func(t *testing.T) {
		directory := t.TempDir()
		t.Setenv("SATELLITE_TRACE_SPOOL_DIR", directory)
		padding := filepath.Join(directory, "previous.gz")
		require.NoError(t, os.WriteFile(padding, make([]byte, 1048566), 0600))
		remaining, err := satelliteTraceSpoolCapacity(1048576, 2)
		require.NoError(t, err)
		compressed := satelliteTraceSpoolBuffer{limit: remaining, maxBytes: 1048576, maxFiles: 2}
		writer, err := fastgzip.NewWriterLevel(&compressed, fastgzip.BestSpeed)
		require.NoError(t, err)
		_, err = writer.Write([]byte("complete body"))
		require.NoError(t, err)
		require.NoError(t, withSatelliteTraceSpoolLock(func() error { return os.Remove(padding) }))
		require.NoError(t, writer.Close(), "recheck capacity before rejecting bytes buffered until Close")
		reader, err := gzip.NewReader(bytes.NewReader(compressed.Bytes()))
		require.NoError(t, err)
		decoded, err := io.ReadAll(reader)
		require.NoError(t, err)
		require.NoError(t, reader.Close())
		assert.Equal(t, "complete body", string(decoded))
	})
}

func TestSatelliteTraceNotificationsDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLogDB, previousKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			usageLiveFeed.mu.Lock()
			previousPending, previousOverflow := usageLiveFeed.pending, usageLiveFeed.overflow
			usageLiveFeed.pending, usageLiveFeed.overflow = nil, false
			usageLiveFeed.mu.Unlock()
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&Log{}))
				LOG_DB = previousLogDB
				common.SetLogDatabaseType(previousKind)
				usageLiveFeed.mu.Lock()
				usageLiveFeed.pending, usageLiveFeed.overflow = previousPending, previousOverflow
				usageLiveFeed.mu.Unlock()
			})
			require.NoError(t, db.AutoMigrate(&Log{}))
			rows := []*Log{
				{UserId: 101, RequestId: "shared", Type: LogTypeConsume},
				{UserId: 101, RequestId: "shared", Type: LogTypeError},
				{UserId: 202, RequestId: "shared", Type: LogTypeConsume},
				{UserId: 101, RequestId: "upstream-only", Type: LogTypeConsume},
				{UserId: 101, RequestId: "shared", Type: LogTypeSystem},
				{UserId: 202, RequestId: "second", Type: LogTypeConsume},
			}
			require.NoError(t, db.Create(&rows).Error)
			NotifyRetryTraceLogs([]*RequestTrace{
				{ConversationUserId: 101, RequestId: "shared", Direction: TraceDirectionClientRequest},
				{ConversationUserId: 101, RequestId: "shared", Direction: TraceDirectionClientRequest},
				{ConversationUserId: 202, RequestId: "second", Direction: TraceDirectionClientRequest},
				{ConversationUserId: 101, RequestId: "upstream-only", Direction: TraceDirectionUpstreamRequest},
				{ConversationUserId: 0, RequestId: "shared", Direction: TraceDirectionClientRequest},
			})
			usageLiveFeed.mu.Lock()
			refs := append([]LiveLogRef(nil), usageLiveFeed.pending...)
			usageLiveFeed.mu.Unlock()
			assert.ElementsMatch(t, []LiveLogRef{
				{ID: rows[0].Id, UserID: 101}, {ID: rows[1].Id, UserID: 101}, {ID: rows[5].Id, UserID: 202},
			}, refs, "batch notifications preserve user ownership, request kind and duplicate suppression")
		})
	}
}

func TestSatelliteSyncLockDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousKind := common.MainDatabaseType()
			common.SetMainDatabaseType(common.DatabaseType(dialect))
			t.Cleanup(func() { common.SetMainDatabaseType(previousKind) })
			t.Setenv("SATELLITE_NODE_ID", "lock-test-node")
			sqlDB, err := db.DB()
			require.NoError(t, err)
			sqlDB.SetMaxOpenConns(4)
			peer := db
			if dialect != "sqlite" {
				var driver gorm.Dialector
				if dialect == "mysql" {
					driver = mysql.Open(os.Getenv("TEST_MYSQL_DSN"))
				} else {
					driver = postgres.Open(os.Getenv("TEST_POSTGRES_DSN"))
				}
				peer, err = gorm.Open(driver, &gorm.Config{})
				require.NoError(t, err)
				peerSQL, err := peer.DB()
				require.NoError(t, err)
				require.NotSame(t, sqlDB, peerSQL, "overlapping gateways use independent connection pools")
				t.Cleanup(func() { assert.NoError(t, peerSQL.Close()) })
			}
			for _, scope := range []struct {
				name, key string
				acquire   func(context.Context, func() error) error
			}{
				{"satellite-sync", "lock-test-node", WithSatelliteSyncLock},
				{"sub2api", "account:41", func(ctx context.Context, operation func() error) error {
					return WithSub2APIAccountLock(ctx, 41, operation)
				}},
			} {
				t.Run(scope.name, func(t *testing.T) {
					ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					entered, release := make(chan struct{}), make(chan struct{})
					finished := make(chan error, 1)
					operationErr := errors.New("sync exchange failed")
					go func() {
						finished <- withDatabaseOperationLock(peer, ctx, scope.name, scope.key, func() error {
							close(entered)
							select {
							case <-release:
								return operationErr
							case <-ctx.Done():
								return ctx.Err()
							}
						})
					}()
					defer func() {
						close(release)
						assert.ErrorIs(t, <-finished, operationErr)
						called := false
						assert.NoError(t, scope.acquire(ctx, func() error { called = true; return nil }))
						assert.True(t, called, "a failed exchange releases the lock for the next process")
					}()
					select {
					case <-entered:
					case err := <-finished:
						// Keep the result available to the cleanup above.
						finished <- err
						require.NoError(t, err)
					case <-ctx.Done():
						t.Fatal("lock owner did not start")
					}
					waiting, stopWaiting := context.WithTimeout(ctx, 100*time.Millisecond)
					called := false
					err := scope.acquire(waiting, func() error { called = true; return nil })
					stopWaiting()
					assert.Error(t, err)
					assert.False(t, called, "a second gateway must not read or apply another sync snapshot while one is in flight")
					if dialect != "postgres" && scope.name == "sub2api" {
						assert.ErrorIs(t, err, ErrPluginRefreshLockTimeout, "credential refresh keeps its timeout contract")
					}
					require.NoError(t, withDatabaseOperationLock(db, ctx, scope.name, scope.key+"-other", func() error { return nil }), "unrelated nodes and accounts are not blocked")
				})
			}
		})
	}
}

func TestSatelliteLogDeliveryDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLogDB, previousKind := LOG_DB, common.LogDatabaseType()
			previousSub2Storage := sub2APIStorageDB.Load()
			previousDataExport := common.DataExportEnabled
			previousNodeName := common.NodeName
			common.NodeName = "test-us2"
			common.DataExportEnabled = true
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "test-us2")
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}, &Sub2APIBill{}, &QuotaData{}))
				LOG_DB = previousLogDB
				common.SetLogDatabaseType(previousKind)
				sub2APIStorageDB.Store(previousSub2Storage)
				common.DataExportEnabled = previousDataExport
				common.NodeName = previousNodeName
			})
			require.NoError(t, db.AutoMigrate(&Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}, &Sub2APIBill{}, &QuotaData{}))
			prepareSatelliteLogResultFilter(t, db)
			sub2APIStorageDB.Store(db)
			legacy := Log{UserId: 7, RequestId: "legacy", Type: LogTypeConsume, CreatedAt: 100, Quota: 123}
			require.NoError(t, db.Create(&legacy).Error)
			require.NoError(t, MigrateSatelliteLogSync())
			const queueIndex = "idx_satellite_outbox_kind_id_created_at"
			require.True(t, db.Migrator().HasIndex(&SatelliteLogOutbox{}, queueIndex), "fresh queues index priority selection and telemetry metadata")
			// Recreate the released index-free queue and migrate it in place.
			require.NoError(t, db.Migrator().DropIndex(&SatelliteLogOutbox{}, queueIndex))
			existingEvent := SatelliteLogOutbox{Kind: "trace", SourceID: "migration-existing", CreatedAt: 90, Payload: `{"migration":"preserved"}`}
			require.NoError(t, db.Create(&existingEvent).Error)
			for _, index := range []string{"idx_satellite_outbox_kind_priority_id", "idx_satellite_outbox_kind_source"} {
				require.True(t, db.Migrator().HasIndex(&SatelliteLogOutbox{}, index))
				require.NoError(t, db.Migrator().DropIndex(&SatelliteLogOutbox{}, index))
			}
			require.NoError(t, db.Migrator().DropColumn(&SatelliteLogOutbox{}, "Priority"))
			for range 2 {
				require.NoError(t, MigrateSatelliteLogSync())
				require.True(t, db.Migrator().HasIndex(&SatelliteLogOutbox{}, queueIndex))
				var retained SatelliteLogOutbox
				require.NoError(t, db.First(&retained, existingEvent.ID).Error)
				assert.Equal(t, existingEvent, retained, "adding the index must preserve queued IDs and payloads across restart")
				for _, index := range []string{"idx_satellite_outbox_kind_priority_id", "idx_satellite_outbox_kind_source"} {
					require.True(t, db.Migrator().HasIndex(&SatelliteLogOutbox{}, index))
				}
			}
			require.NoError(t, db.Delete(&existingEvent).Error)
			var preserved Log
			require.NoError(t, db.First(&preserved, legacy.Id).Error)
			assert.Equal(t, legacy.Quota, preserved.Quota)

			// Failing the queue write must roll back the source row as well.
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("satellite_test_reject_outbox", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_outboxes") {
					tx.AddError(errors.New("delivery queue unavailable"))
				}
			}))
			failed := Log{UserId: 7, RequestId: "must-roll-back", Type: LogTypeConsume, CreatedAt: 101}
			require.Error(t, createLog(&failed))
			var count int64
			require.NoError(t, db.Model(&Log{}).Where("request_id = ?", failed.RequestId).Count(&count).Error)
			assert.Zero(t, count)
			require.NoError(t, db.Callback().Create().Remove("satellite_test_reject_outbox"))

			metadata, err := common.Marshal(map[string]any{"root_info": map[string]any{"ingress_host": "US2.Example.com:8443"}, "admin_info": map[string]any{"sub2api_billing": Sub2APIBillingRef{
				AccountID: 1, APIKeyID: 2, KeyIdentity: strings.Repeat("a", 64), RequestID: "supplier-request",
			}}})
			require.NoError(t, err)
			log := Log{UserId: 7, TokenId: 4, ChannelId: 2, RequestId: "satellite-request", Type: LogTypeConsume, CreatedAt: 200, Quota: 456, DailyQuotaRecorded: true, DailyQuotaOperationID: "original-operation", DailyQuotaStartedAt: 123, DailyQuotaAction: "settle", Other: string(metadata)}
			require.NoError(t, createLog(&log))
			require.NoError(t, db.Model(&Sub2APIBill{}).Count(&count).Error)
			assert.Zero(t, count, "only the primary reconciles supplier bills")
			ctx := context.Background()
			events, err := PendingSatelliteLogEvents(ctx, 64, 4<<20)
			require.NoError(t, err)
			require.Len(t, events, 1)
			assert.Equal(t, strconv.Itoa(log.Id), events[0].SourceID)
			cutoff, err := SatelliteTraceCleanupCutoff(ctx, 1000)
			require.NoError(t, err)
			assert.EqualValues(t, log.CreatedAt, cutoff, "pending source age, not enqueue time, protects object payloads")
			require.NoError(t, db.Delete(&log).Error)
			// Force the destination's generated IDs to differ from the sender's.
			anchor := Log{Id: log.Id + 100, RequestId: "receiver-existing", CreatedAt: 150}
			require.NoError(t, db.Create(&anchor).Error)
			if dialect == "postgres" {
				// Explicit IDs do not advance PostgreSQL's sequence; ordinary
				// generated rows already establish a different destination ID.
				require.NoError(t, db.Create(&Log{RequestId: "receiver-sequence", CreatedAt: 151}).Error)
			}
			t.Setenv("SATELLITE_ROLE", "primary")
			common.NodeName = "test-home"
			require.NoError(t, ImportSatelliteLogEvent(ctx, "test-us2", events[0]))
			require.NoError(t, ImportSatelliteLogEvent(ctx, "test-us2", events[0]))
			var imported Log
			require.NoError(t, db.Where("request_id = ?", log.RequestId).First(&imported).Error)
			assert.NotEqual(t, log.Id, imported.Id)
			assert.Equal(t, log.Quota, imported.Quota)
			assert.True(t, imported.DailyQuotaRecorded, "satellite delivery preserves the private accounting marker")
			assert.Equal(t, log.DailyQuotaOperationID, imported.DailyQuotaOperationID)
			assert.Equal(t, log.DailyQuotaStartedAt, imported.DailyQuotaStartedAt)
			assert.Equal(t, log.DailyQuotaAction, imported.DailyQuotaAction)
			publicLog, err := common.Marshal(imported)
			require.NoError(t, err)
			assert.NotContains(t, string(publicLog), "daily_quota_")
			var origin struct {
				Root struct {
					NodeName    string `json:"node_name"`
					IngressHost string `json:"ingress_host"`
				} `json:"root_info"`
			}
			require.NoError(t, common.UnmarshalJsonStr(imported.Other, &origin))
			assert.Equal(t, "test-us2", origin.Root.NodeName, "import preserves the request origin, not the receiving node")
			assert.Equal(t, "US2.Example.com:8443", origin.Root.IngressHost, "import preserves the actual ingress authority")
			require.NoError(t, db.Model(&Log{}).Where("request_id = ?", log.RequestId).Count(&count).Error)
			assert.EqualValues(t, 1, count)
			var bills []Sub2APIBill
			require.NoError(t, db.Find(&bills).Error)
			require.Len(t, bills, 1)
			assert.Equal(t, imported.Id, bills[0].LogID)
			var quotaRows []QuotaData
			require.NoError(t, db.Find(&quotaRows).Error)
			require.Len(t, quotaRows, 1)
			assert.Equal(t, 1, quotaRows[0].Count)
			assert.Equal(t, log.Quota, quotaRows[0].Quota)
			assert.Equal(t, "test-us2", quotaRows[0].NodeName)
			conflicting := events[0]
			changed := log
			changed.Quota++
			conflicting.Payload, err = common.Marshal(changed)
			require.NoError(t, err)
			require.Error(t, ImportSatelliteLogEvent(ctx, "test-us2", conflicting))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{events[0].ID}))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{events[0].ID}))

			// The asynchronously captured trace can arrive after its usage log.
			t.Setenv("SATELLITE_ROLE", "satellite")
			cutoff, err = SatelliteTraceCleanupCutoff(ctx, 1000)
			require.NoError(t, err)
			assert.EqualValues(t, 1000, cutoff, "an empty queue must allow normal cleanup")
			// Older/non-HTTP records may lack a request ID. Exercise the storage
			// contract directly because createLog fills one for current writers.
			taskLog := Log{UserId: 7, Type: LogTypeConsume, CreatedAt: 250, Quota: 9}
			require.NoError(t, createSatelliteLog(&taskLog))
			taskEvents, err := PendingSatelliteLogEvents(ctx, 64, 4<<20)
			require.NoError(t, err)
			require.Len(t, taskEvents, 1)
			require.NoError(t, db.Delete(&taskLog).Error)
			t.Setenv("SATELLITE_ROLE", "primary")
			require.NoError(t, ImportSatelliteLogEvent(ctx, "test-us2", taskEvents[0]))
			require.NoError(t, ImportSatelliteLogEvent(ctx, "test-us2", taskEvents[0]))
			require.NoError(t, db.Model(&Log{}).Where("request_id = ?", "").Count(&count).Error)
			assert.EqualValues(t, 1, count)
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{taskEvents[0].ID}))
			var legacyImported Log
			require.NoError(t, db.Where("request_id = ?", "").First(&legacyImported).Error)
			require.NoError(t, common.UnmarshalJsonStr(legacyImported.Other, &origin))
			assert.Equal(t, "test-us2", origin.Root.NodeName, "missing historical metadata uses authenticated source node")
			t.Setenv("SATELLITE_ROLE", "satellite")
			client := "claude_code"
			trace := &RequestTrace{TraceId: "late-trace", RequestId: log.RequestId, Direction: TraceDirectionClientRequest,
				Headers: `{"Host":["US2.Example.com:8443"]}`,
				Seq:     1, Attempt: 1, CreatedAt: 200, ConversationKey: "conversation", ConversationParentKey: "parent",
				ConversationTurnKey: "turn", ConversationParentTurnKey: "parent-turn", ConversationAgent: "worker",
				ConversationUserId: 7, ConversationClient: &client, ConversationTitle: "hello", ConversationModel: "model"}
			body := strings.Repeat("long conversation message\n", 1000)
			require.NoError(t, StoreRequestTraceBody(trace, body, 7))
			require.NoError(t, SaveRequestTraces([]*RequestTrace{trace}))
			// An older trace backlog must never hide a later completed request.
			priorityLog := Log{UserId: 7, Type: LogTypeConsume, CreatedAt: 300, RequestId: "priority-log"}
			require.NoError(t, createSatelliteLog(&priorityLog))
			priorityEvents, err := PendingSatelliteLogEvents(ctx, 64, 4<<20, "log")
			require.NoError(t, err)
			require.Len(t, priorityEvents, 1)
			assert.Equal(t, strconv.Itoa(priorityLog.Id), priorityEvents[0].SourceID)
			hasLogs, err := HasSatelliteModelLogBacklog(ctx)
			require.NoError(t, err)
			assert.False(t, hasLogs, "one live request must not starve trace delivery")
			var backlog []SatelliteLogOutbox
			for index := range 64 {
				backlog = append(backlog, SatelliteLogOutbox{Kind: "log", SourceID: "fairness-extra-" + strconv.Itoa(index), CreatedAt: 301, Payload: `{}`})
			}
			require.NoError(t, db.Create(&backlog).Error)
			hasLogs, err = HasSatelliteModelLogBacklog(ctx)
			require.NoError(t, err)
			assert.True(t, hasLogs, "more than one 64-event model log batch gets priority")
			require.NoError(t, db.Delete(&backlog[0]).Error)
			hasLogs, err = HasSatelliteModelLogBacklog(ctx)
			require.NoError(t, err)
			assert.False(t, hasLogs, "exactly one model log batch can run beside trace delivery")
			require.NoError(t, db.Where("source_id LIKE ?", "fairness-extra-%").Delete(&SatelliteLogOutbox{}).Error)
			queue, err := SatelliteLogQueueStates(ctx)
			require.NoError(t, err)
			assert.Contains(t, queue, SatelliteLogQueueState{Kind: "log", PendingCount: 1, OldestPendingAt: 300})
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{priorityEvents[0].ID}))
			hasLogs, err = HasSatelliteModelLogBacklog(ctx)
			require.NoError(t, err)
			assert.False(t, hasLogs)
			traceEvents, err := PendingSatelliteLogEvents(ctx, 128, 4<<20, "trace", "trace_chunk")
			require.NoError(t, err)
			require.GreaterOrEqual(t, len(traceEvents), 2)
			require.NoError(t, db.Where("id = ?", trace.Id).Delete(&RequestTrace{}).Error)
			require.NoError(t, db.Where("owner = ?", "u:7").Delete(&RequestTracePayloadChunk{}).Error)
			t.Setenv("SATELLITE_ROLE", "primary")
			// A malformed final event must roll back every earlier payload and
			// receipt, while retaining the sender's complete unacknowledged queue.
			invalidBatch := append([]SatelliteLogEvent(nil), traceEvents...)
			invalidBatch = append(invalidBatch, SatelliteLogEvent{ID: 9002, Kind: "trace", SourceID: "9002", Payload: []byte(`{}`)})
			require.Error(t, ImportSatelliteTraceEvents(ctx, "test-us2", invalidBatch))
			require.NoError(t, db.Model(&RequestTrace{}).Where("trace_id = ?", trace.TraceId).Count(&count).Error)
			assert.Zero(t, count)
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Where("owner = ?", "u:7").Count(&count).Error)
			assert.Zero(t, count)
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind IN ?", "test-us2", []string{"trace", "trace_chunk"}).Count(&count).Error)
			assert.Zero(t, count)
			require.NoError(t, db.Model(&SatelliteLogOutbox{}).Count(&count).Error)
			assert.EqualValues(t, len(traceEvents), count)
			require.Error(t, ImportSatelliteTraceEvents(ctx, "test-us2", events), "the trace path cannot import model logs")
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "test-us2", traceEvents))
			// The sender may miss the ACK after the entire transaction commits.
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "test-us2", traceEvents))
			var ack []int64
			for _, event := range traceEvents {
				require.NoError(t, ImportSatelliteLogEvent(ctx, "test-us2", event), "legacy single-event replay remains compatible")
				ack = append(ack, event.ID)
			}
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind IN ?", "test-us2", []string{"trace", "trace_chunk"}).Count(&count).Error)
			assert.EqualValues(t, len(traceEvents), count)

			newTrace := satelliteTraceRecord{RequestTrace: RequestTrace{Id: 9002, TraceId: "batch-conflict-rollback", Seq: 0, CreatedAt: 201, Body: "diagnostic"}}
			newPayload, err := common.Marshal(newTrace)
			require.NoError(t, err)
			conflictingTrace := traceEvents[len(traceEvents)-1]
			require.Equal(t, "trace", conflictingTrace.Kind)
			var changedTrace satelliteTraceRecord
			require.NoError(t, common.Unmarshal(conflictingTrace.Payload, &changedTrace))
			changedTrace.Headers = `{"changed":true}`
			conflictingTrace.Payload, err = common.Marshal(changedTrace)
			require.NoError(t, err)
			require.Error(t, ImportSatelliteTraceEvents(ctx, "test-us2", []SatelliteLogEvent{
				{ID: 9002, Kind: "trace", SourceID: "9002", Payload: newPayload}, conflictingTrace,
			}))
			require.NoError(t, db.Model(&RequestTrace{}).Where("trace_id = ?", newTrace.TraceId).Count(&count).Error)
			assert.Zero(t, count, "a replay hash conflict must not leave preceding traces committed")
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "test-us2", "trace", "9002").Count(&count).Error)
			assert.Zero(t, count)
			stored, err := GetRequestTraceLegContext(ctx, trace.TraceId, trace.Seq)
			require.NoError(t, err)
			assert.Equal(t, body, stored.Body)
			assert.Equal(t, trace.Headers, stored.Headers)
			assert.Equal(t, trace.ConversationParentKey, stored.ConversationParentKey)
			assert.Equal(t, trace.ConversationTurnKey, stored.ConversationTurnKey)
			assert.Equal(t, trace.ConversationClient, stored.ConversationClient)
			assert.Equal(t, trace.ConversationUserId, stored.ConversationUserId)
			require.NoError(t, db.Model(&RequestTrace{}).Where("trace_id = ?", trace.TraceId).Count(&count).Error)
			assert.EqualValues(t, 1, count)
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, ack))
			pending, err := PendingSatelliteLogEvents(ctx, 64, 4<<20)
			require.NoError(t, err)
			assert.Empty(t, pending)

			// A separately configured log database cannot atomically commit the
			// dashboard with it. Replaying repairs only the failed primary side.
			primary, err := gorm.Open(sqlite.Open(":memory:"), &gorm.Config{})
			require.NoError(t, err)
			primarySQL, err := primary.DB()
			require.NoError(t, err)
			primarySQL.SetMaxOpenConns(1)
			oldMainKind := common.MainDatabaseType()
			t.Cleanup(func() { DB = db; common.SetMainDatabaseType(oldMainKind); assert.NoError(t, primarySQL.Close()) })
			DB = primary
			common.SetMainDatabaseType(common.DatabaseTypeSQLite)
			require.NoError(t, primary.AutoMigrate(&SatelliteLogReceipt{}, &QuotaData{}, &Sub2APIBill{}))
			sub2APIStorageDB.Store(primary)
			require.NoError(t, primary.Callback().Create().Before("gorm:create").Register("satellite_test_reject_projection", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == "quota_data" {
					tx.AddError(errors.New("dashboard temporarily unavailable"))
				}
			}))
			splitLog := log
			splitLog.Id, splitLog.RequestId, splitLog.Other = 9001, "separate-log-db", "{}"
			payload, err := common.Marshal(splitLog)
			require.NoError(t, err)
			splitEvent := SatelliteLogEvent{ID: 9001, SourceID: "9001", Kind: "log", Payload: payload}
			require.Error(t, ImportSatelliteLogEvent(ctx, "split-node", splitEvent))
			require.NoError(t, db.Model(&Log{}).Where("request_id = ?", splitLog.RequestId).Count(&count).Error)
			assert.EqualValues(t, 1, count)
			require.NoError(t, primary.Model(&QuotaData{}).Count(&count).Error)
			assert.Zero(t, count)
			require.NoError(t, primary.Callback().Create().Remove("satellite_test_reject_projection"))
			require.NoError(t, ImportSatelliteLogEvent(ctx, "split-node", splitEvent))
			require.NoError(t, ImportSatelliteLogEvent(ctx, "split-node", splitEvent))
			require.NoError(t, db.Model(&Log{}).Where("request_id = ?", splitLog.RequestId).Count(&count).Error)
			assert.EqualValues(t, 1, count)
			quotaRows = nil
			require.NoError(t, primary.Find(&quotaRows).Error)
			require.Len(t, quotaRows, 1)
			assert.Equal(t, 1, quotaRows[0].Count)
			assert.Equal(t, splitLog.Quota, quotaRows[0].Quota)

			// HTTP logs capture ingress even without optional trace/body logging
			// or text-relay metadata (for example image requests and early errors).
			previousConsume, previousBody := common.LogConsumeEnabled, common.LogRequestBodyEnabled
			common.LogConsumeEnabled, common.LogRequestBodyEnabled, common.DataExportEnabled = true, false, false
			t.Cleanup(func() { common.LogConsumeEnabled, common.LogRequestBodyEnabled = previousConsume, previousBody })
			for _, logType := range []int{LogTypeConsume, LogTypeError} {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
				c.Request.Host = "[2001:db8::1]:8079"
				c.Request.Header.Set("X-Forwarded-Host", "forged.example")
				requestID := "captured-ingress-" + strconv.Itoa(logType)
				c.Set(common.RequestIdKey, requestID)
				if logType == LogTypeConsume {
					RecordConsumeLog(c, 7, RecordConsumeLogParams{ModelName: "test-model"})
				} else {
					require.True(t, RecordErrorLog(c, 7, 2, "test-model", "", "request failed", 4, 0, false, "default", nil))
				}
				var captured Log
				require.NoError(t, db.Where("request_id = ?", requestID).First(&captured).Error)
				assert.Equal(t, logType, captured.Type)
				var metadata struct {
					Root struct {
						Host string `json:"ingress_host"`
					} `json:"root_info"`
				}
				require.NoError(t, common.UnmarshalJsonStr(captured.Other, &metadata))
				assert.Equal(t, "[2001:db8::1]:8079", metadata.Root.Host)
			}
		})
	}
}

// The matrix uses prefixed tables. Install the production result expression
// without unrelated console indexes whose migration targets the live logs table.
func prepareSatelliteLogResultFilter(t *testing.T, db *gorm.DB) {
	t.Helper()
	if !common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		return
	}
	require.NoError(t, db.Exec(`CREATE OR REPLACE FUNCTION new_api_log_result_v1(metadata text, log_type bigint)
RETURNS text LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE facts jsonb;
BEGIN
	facts := NULLIF(metadata, '')::jsonb;
	RETURN `+logResultCaseSQL("log_type")+`;
EXCEPTION WHEN data_exception OR program_limit_exceeded THEN
	RETURN CASE WHEN log_type = 5 THEN 'failure' ELSE 'success' END;
END; $$`).Error)
}

func TestSatelliteTracePriorityDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLogDB, previousKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "priority-us2")
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
				LOG_DB = previousLogDB
				common.SetLogDatabaseType(previousKind)
			})
			require.NoError(t, db.AutoMigrate(&Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
			prepareSatelliteLogResultFilter(t, db)
			require.NoError(t, MigrateSatelliteLogSync())
			ctx := t.Context()
			normal := &RequestTrace{TraceId: "ordinary", RequestId: "ordinary", Seq: 0, Direction: TraceDirectionClientRequest, CreatedAt: 100, Body: "ordinary input"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{normal}))
			sharedBody := strings.Repeat("shared conversation history\n", 1200)
			shared := &RequestTrace{TraceId: "shared-success", RequestId: "shared-success", Seq: 0, Direction: TraceDirectionClientRequest, CreatedAt: 101}
			require.NoError(t, StoreRequestTraceBody(shared, sharedBody, 88))
			require.NoError(t, SaveRequestTraces([]*RequestTrace{shared}))
			failedInput := &RequestTrace{TraceId: "retry-success", RequestId: "retry-success", Seq: 0, Direction: TraceDirectionClientRequest, CreatedAt: 102}
			require.NoError(t, StoreRequestTraceBody(failedInput, sharedBody, 88))
			require.NoError(t, SaveRequestTraces([]*RequestTrace{failedInput}))
			// No error leg has been persisted yet. A later failure must also
			// promote an already-classified request and chunks owned by a success.
			_, err := PendingSatelliteLogEvents(ctx, 128, 4<<20, "trace", "trace_chunk")
			require.NoError(t, err)
			failure := &RequestTrace{TraceId: failedInput.TraceId, RequestId: failedInput.RequestId, Seq: 1, Attempt: 1, Direction: TraceDirectionUpstreamResponse, Status: 429, CreatedAt: 103, Body: "limited"}
			retry := &RequestTrace{TraceId: failedInput.TraceId, RequestId: failedInput.RequestId, Seq: 2, Attempt: 2, Direction: TraceDirectionClientResponse, Status: 200, CreatedAt: 103, Body: "recovered"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{failure, retry}))
			stream := &RequestTrace{TraceId: "stream-failed", RequestId: "stream-failed", Seq: 0, Direction: TraceDirectionClientResponse, Status: 200, CreatedAt: 104, Body: "partial"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{stream}))
			completed := &RequestTrace{TraceId: "stream-completed", RequestId: "stream-completed", Seq: 0, Direction: TraceDirectionClientResponse, Status: 200, CreatedAt: 105, Body: "completed"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{completed}))
			logs := []Log{
				{RequestId: stream.RequestId, Type: LogTypeConsume, CreatedAt: 104, Other: `{"stream_status":{"response_status":"failed","status":"ok"}}`},
				{RequestId: completed.RequestId, Type: LogTypeConsume, CreatedAt: 105, Other: `{"stream_status":{"response_status":"completed","end_error":"recoverable diagnostic"}}`},
			}
			for i := range logs {
				require.NoError(t, createSatelliteLog(&logs[i]))
			}
			logEvents, err := PendingSatelliteLogEvents(ctx, 64, 4<<20, "log")
			require.NoError(t, err)
			require.Len(t, logEvents, 2, "trace scheduling does not consume or hold the separate log lane")
			for _, event := range logEvents {
				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{event.ID}))
			}
			before, err := PendingSatelliteLogEvents(ctx, 128, 4<<20)
			require.NoError(t, err)
			payloads := make(map[int64]string, len(before))
			var normalEventID int64
			for _, event := range before {
				payloads[event.ID] = string(event.Payload)
				if event.Kind == "trace" && event.SourceID == strconv.Itoa(normal.Id) {
					normalEventID = event.ID
				}
			}
			events, err := PendingSatelliteLogEvents(ctx, 128, 4<<20, "trace", "trace_chunk")
			require.NoError(t, err)
			require.Len(t, events, len(before))
			var high, ordinary []int64
			for _, event := range events {
				assert.Equal(t, payloads[event.ID], string(event.Payload), "priority cannot rewrite receipt payload hashes")
				priority := event.Kind == "trace_chunk" || event.SourceID == strconv.Itoa(failedInput.Id) || event.SourceID == strconv.Itoa(failure.Id) || event.SourceID == strconv.Itoa(retry.Id) || event.SourceID == strconv.Itoa(stream.Id)
				if priority {
					assert.Empty(t, ordinary, "all failed-exchange bodies precede ordinary FIFO")
					high = append(high, event.ID)
				} else {
					ordinary = append(ordinary, event.ID)
				}
			}
			require.NotEmpty(t, high)
			require.Contains(t, ordinary, normalEventID)
			short, err := PendingSatelliteLogEvents(ctx, 2, 4<<20, "trace", "trace_chunk")
			require.NoError(t, err)
			require.Len(t, short, 2)
			assert.Contains(t, high, short[0].ID)
			assert.Equal(t, normalEventID, short[1].ID, "a bounded ordinary share still advances")
			// A high-ID ACK must not delete any lower-ID normal event.
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{high[len(high)-1]}))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{high[len(high)-1]}))
			var retained SatelliteLogOutbox
			require.NoError(t, db.First(&retained, normalEventID).Error)
			assert.Equal(t, payloads[normalEventID], retained.Payload)
			// Round-trip every body into the receiver after removing the source
			// rows, including chunks shared by the successful and failed requests.
			require.NoError(t, db.Where("owner = ?", "u:88").Delete(&RequestTracePayloadChunk{}).Error)
			require.NoError(t, db.Where("trace_id IN ?", []string{normal.TraceId, shared.TraceId, failedInput.TraceId, stream.TraceId, completed.TraceId}).Delete(&RequestTrace{}).Error)
			t.Setenv("SATELLITE_ROLE", "primary")
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "priority-us2", events))
			require.NoError(t, ImportSatelliteTraceEvents(ctx, "priority-us2", events))
			for _, id := range []string{failedInput.TraceId, shared.TraceId} {
				leg, err := GetRequestTraceLegContext(ctx, id, 0)
				require.NoError(t, err)
				assert.Equal(t, sharedBody, leg.Body)
			}
			for _, event := range events {
				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{event.ID}))
			}
			pending, err := PendingSatelliteLogEvents(ctx, 128, 4<<20)
			require.NoError(t, err)
			assert.Empty(t, pending)
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Run("independent batches preserve error and explicit low cache priority", func(t *testing.T) {
				cases := []struct {
					name   string
					prompt int
					other  string
					status int
				}{
					{"not-reported", 12000, `{"cache_ratio":0.01}`, 200},
					{"at-half", 8192, `{"cache_tokens":4096}`, 200},
					{"small", 8191, `{"cache_tokens":0}`, 200},
					{"estimated", 12000, `{"cache_tokens":0,"usage_estimate_scope":"received_output"}`, 200},
					{"local", 12000, `{"cache_tokens":0,"admin_info":{"local_count_tokens":true}}`, 200},
					{"low", 8192, `{"cache_tokens":4095}`, 200},
					{"explicit-zero", 4000, `{"cache_tokens":0,"input_tokens_total":8192}`, 200},
					{"anthropic", 6000, `{"cache_tokens":3000,"usage_semantic":"anthropic"}`, 200},
					{"failed-first", 8192, `{"cache_tokens":0}`, 503},
				}
				var legs []*RequestTrace
				for _, tc := range cases {
					legs = append(legs, &RequestTrace{TraceId: tc.name, RequestId: tc.name, CreatedAt: 106, Status: tc.status, Body: "trace"})
					require.NoError(t, db.Create(&Log{RequestId: tc.name, Type: LogTypeConsume, PromptTokens: tc.prompt, Other: tc.other}).Error)
				}
				require.NoError(t, SaveRequestTraces(legs))
				first, err := PendingSatelliteTraceBatch(ctx, 1, false, nil)
				require.NoError(t, err)
				require.Len(t, first, 1)
				assert.Equal(t, strconv.Itoa(legs[8].Id), first[0].SourceID)
				second, err := PendingSatelliteTraceBatch(ctx, 1, false, []int64{first[0].ID})
				require.NoError(t, err)
				require.Len(t, second, 1)
				assert.Equal(t, strconv.Itoa(legs[5].Id), second[0].SourceID)
				inFlight := []int64{first[0].ID, second[0].ID}
				next, err := PendingSatelliteTraceBatch(ctx, 4<<20, false, inFlight)
				require.NoError(t, err)
				require.Len(t, next, len(legs)-2)
				for i, index := range []int{6, 7, 0, 1, 2, 3, 4} {
					assert.Equal(t, strconv.Itoa(legs[index].Id), next[i].SourceID)
					inFlight = append(inFlight, next[i].ID)
				}
				waiting, err := PendingSatelliteTraceBatch(ctx, 4<<20, true, inFlight)
				require.NoError(t, err)
				assert.Empty(t, waiting, "FIFO also excludes all unconfirmed batches")
				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, inFlight[1:]))
				retry, err := PendingSatelliteTraceBatch(ctx, 4<<20, true, nil)
				require.NoError(t, err)
				assert.Equal(t, first, retry, "only confirmed batches leave the outbox")
				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, inFlight[:1]))
			})
			// A damaged historical manifest cannot make optional priority
			// classification stop all durable trace delivery.
			corrupt := &RequestTrace{TraceId: "corrupt-manifest", Seq: 0, CreatedAt: 106, Status: 500, BodyEncoding: requestTraceChunksEncoding, Body: "{"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{corrupt}))
			following := &RequestTrace{TraceId: "after-corrupt", Seq: 0, CreatedAt: 107, Body: "ordinary"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{following}))
			fallback, err := PendingSatelliteLogEvents(ctx, 128, 4<<20, "trace", "trace_chunk")
			require.NoError(t, err)
			require.Len(t, fallback, 2)
			assert.Equal(t, strconv.Itoa(corrupt.Id), fallback[0].SourceID)
			assert.Equal(t, strconv.Itoa(following.Id), fallback[1].SourceID)

			t.Run("published files precede old previews without bypassing errors or FIFO", func(t *testing.T) {
				for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &RequestTrace{}} {
					require.NoError(t, db.Where("1 = 1").Delete(table).Error)
				}
				directory := t.TempDir()
				t.Setenv("SATELLITE_TRACE_SPOOL_DIR", directory)
				t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")
				t.Setenv("SATELLITE_TRACE_SPOOL_MAX_FILES", "64")
				previousSpace := satelliteTraceSpoolDiskSpace
				satelliteTraceSpoolDiskSpace = func(string) (uint64, uint64, error) { return 32 << 30, 24 << 30, nil }
				t.Cleanup(func() { satelliteTraceSpoolDiskSpace = previousSpace })
				previews := []*RequestTrace{
					{TraceId: "old-preview-1", RequestId: "old-preview-1", CreatedAt: 200, Body: "old preview one"},
					{TraceId: "old-preview-2", RequestId: "old-preview-2", CreatedAt: 201, Body: "old preview two"},
					{TraceId: "old-preview-3", RequestId: "old-preview-3", CreatedAt: 202, Body: "old preview three"},
				}
				require.NoError(t, SaveRequestTraces(previews))
				fileBody := strings.Repeat("complete file-backed request\n", 1200)
				files := []*RequestTrace{
					{TraceId: "new-error-file", RequestId: "new-error-file", CreatedAt: 203, Status: 500},
					{TraceId: "new-normal-file", RequestId: "new-normal-file", CreatedAt: 204, Status: 200},
				}
				refs := make([]satelliteTraceSpoolRef, len(files))
				for i, trace := range files {
					require.NoError(t, StoreRequestTraceBody(trace, fileBody, 88))
					require.Equal(t, satelliteTraceSpoolEncoding, trace.BodyEncoding)
					var err error
					refs[i], err = parseSatelliteTraceSpoolRef(trace.Body)
					require.NoError(t, err)
				}
				require.NoError(t, SaveRequestTraces(files))
				ignored := []SatelliteLogReceipt{
					{SourceNode: "other-node", Kind: satelliteLocalSpoolKind, SourceID: strings.Repeat("0", 64), TargetID: previews[0].Id},
					{SourceNode: "priority-us2", Kind: satelliteLocalSpoolCleanupKind, SourceID: strings.Repeat("1", 64), TargetID: previews[1].Id},
					{SourceNode: "priority-us2", Kind: satelliteLocalSpoolKind, SourceID: strings.Repeat("2", 64)},
				}
				require.NoError(t, db.Create(&ignored).Error)
				selected, err := PendingSatelliteLogEvents(ctx, 3, 4<<20, "trace", "trace_chunk")
				require.NoError(t, err)
				require.Len(t, selected, 3)
				assert.Equal(t, strconv.Itoa(files[0].Id), selected[0].SourceID)
				assert.Equal(t, strconv.Itoa(files[1].Id), selected[1].SourceID)
				assert.Equal(t, strconv.Itoa(previews[0].Id), selected[2].SourceID)
				catchup, err := PendingSatelliteTraceBatch(ctx, 16<<20, false, []int64{selected[2].ID})
				require.NoError(t, err)
				require.Len(t, catchup, 4)
				assert.Equal(t, []string{
					strconv.Itoa(files[0].Id), strconv.Itoa(previews[1].Id),
					strconv.Itoa(previews[2].Id), strconv.Itoa(files[1].Id),
				}, []string{catchup[0].SourceID, catchup[1].SourceID, catchup[2].SourceID, catchup[3].SourceID},
					"catch-up preserves errors first, skips in-flight events and keeps ordinary records together")
				ordinary, err := PendingSatelliteTraceBatch(ctx, SatelliteTraceBatchBytes, false, []int64{selected[2].ID})
				require.NoError(t, err)
				assert.Equal(t, catchup, ordinary, "a smaller upload budget must not scatter nearby requests by random file name")
				oldest, err := PendingSatelliteTraceBatch(ctx, 16<<20, true, nil)
				require.NoError(t, err)
				require.Len(t, oldest, 5)
				assert.Equal(t, strconv.Itoa(previews[0].Id), oldest[0].SourceID)
				inFlight := []int64{selected[0].ID, selected[1].ID, selected[2].ID}
				for len(inFlight) < 5*128 {
					inFlight = append(inFlight, int64(10000+len(inFlight)))
				}
				for _, fifo := range []bool{false, true} {
					rest, err := PendingSatelliteTraceBatch(ctx, 4<<20, fifo, inFlight)
					require.NoError(t, err)
					require.Len(t, rest, 2)
					assert.Equal(t, strconv.Itoa(previews[1].Id), rest[0].SourceID)
					assert.Equal(t, strconv.Itoa(previews[2].Id), rest[1].SourceID)
				}
				_, err = PendingSatelliteTraceBatch(ctx, 4<<20, false, append(inFlight, 100000))
				require.Error(t, err)
				var normalRow SatelliteLogOutbox
				require.NoError(t, db.Where("kind = ? AND source_id = ?", "trace", strconv.Itoa(files[1].Id)).First(&normalRow).Error)
				assert.NotEqual(t, 1, normalRow.Priority, "file-backed delivery is not an error classification")
				for _, ref := range refs {
					require.FileExists(t, filepath.Join(directory, ref.ID+".gz"), "selection never ACKs a file")
				}
				complete, err := PendingSatelliteLogEvents(ctx, 128, 4<<20, "trace", "trace_chunk")
				require.NoError(t, err)
				require.Len(t, complete, len(previews)+len(files))
				seen := make(map[int64]bool)
				for _, event := range complete {
					assert.False(t, seen[event.ID], "a candidate belongs to exactly one scheduling group")
					seen[event.ID] = true
				}
				require.NoError(t, db.Callback().Query().Before("gorm:query").Register("reject_file_scheduling", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_receipts") {
						tx.AddError(errors.New("file scheduling unavailable"))
					}
				}))
				withoutFiles, selectionErr := PendingSatelliteLogEvents(ctx, 3, 4<<20, "trace", "trace_chunk")
				require.NoError(t, db.Callback().Query().Remove("reject_file_scheduling"))
				require.NoError(t, selectionErr, "optional metadata selection cannot stop durable delivery")
				require.Len(t, withoutFiles, 3)
				assert.Equal(t, selected[0].ID, withoutFiles[0].ID)
				assert.Equal(t, strconv.Itoa(previews[0].Id), withoutFiles[1].SourceID)
				assert.Equal(t, strconv.Itoa(previews[1].Id), withoutFiles[2].SourceID)
				fifo, err := PendingSatelliteTraceEventsFIFO(ctx, 3, 4<<20)
				require.NoError(t, err)
				require.Len(t, fifo, 3)
				for i, preview := range previews {
					assert.Equal(t, strconv.Itoa(preview.Id), fifo[i].SourceID, "the periodic FIFO turn remains unchanged")
				}
				for _, limit := range []int{1, 2} {
					short, err := PendingSatelliteLogEvents(ctx, limit, 4<<20, "trace", "trace_chunk")
					require.NoError(t, err)
					require.Len(t, short, limit)
					assert.Equal(t, selected[0].ID, short[0].ID)
					if limit == 2 {
						assert.Equal(t, selected[2].ID, short[1].ID)
					}
				}
				t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "false")
				disabled, err := PendingSatelliteLogEvents(ctx, 3, 4<<20, "trace", "trace_chunk")
				require.NoError(t, err)
				require.Len(t, disabled, 3)
				assert.Equal(t, selected[0].ID, disabled[0].ID)
				assert.Equal(t, fifo[0].ID, disabled[1].ID)
				assert.Equal(t, fifo[1].ID, disabled[2].ID)
				t.Setenv("SATELLITE_TRACE_SPOOL_ENABLED", "true")
				// Only the exact confirmed error moves to GC; the selected normal
				// file stays registered and queued when its ACK is missing.
				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{selected[0].ID}))
				var pending SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ? AND kind = ? AND source_id = ?", "priority-us2", satelliteLocalSpoolKind, refs[1].ID).First(&pending).Error)
				assert.Equal(t, files[1].Id, pending.TargetID)
				require.NoError(t, db.First(&SatelliteLogOutbox{}, selected[1].ID).Error)
				require.FileExists(t, filepath.Join(directory, refs[1].ID+".gz"))
				bounded, err := PendingSatelliteLogEvents(ctx, 3, len(selected[1].Payload)-1, "trace", "trace_chunk")
				require.NoError(t, err)
				require.Len(t, bounded, 1, "one large first file remains deliverable without adding an over-budget preview")
				assert.Equal(t, selected[1].ID, bounded[0].ID)
				assert.Equal(t, selected[1].Payload, bounded[0].Payload, "scheduling cannot rewrite receipt hashes")
				failures := make([]*RequestTrace, 15)
				for i := range failures {
					failures[i] = &RequestTrace{TraceId: "priority-share-" + strconv.Itoa(i), CreatedAt: 205, Status: 500, Body: "failed"}
				}
				require.NoError(t, SaveRequestTraces(failures))
				shares, err := PendingSatelliteLogEvents(ctx, 16, 4<<20, "trace", "trace_chunk")
				require.NoError(t, err)
				require.Len(t, shares, 16)
				for i := range 14 {
					assert.Equal(t, strconv.Itoa(failures[i].Id), shares[i].SourceID, "errors retain seven eighths of a full batch")
				}
				assert.Equal(t, selected[1].ID, shares[14].ID)
				assert.Equal(t, selected[2].ID, shares[15].ID)
				require.NoError(t, SaveRequestTraces([]*RequestTrace{{TraceId: "spool-classification-fallback", CreatedAt: 206,
					Status: 500, BodyEncoding: requestTraceChunksEncoding, Body: "{"}}))
				degraded, err := PendingSatelliteLogEvents(ctx, 3, 4<<20, "trace", "trace_chunk")
				require.NoError(t, err)
				require.Len(t, degraded, 3)
				for i, preview := range previews {
					assert.Equal(t, strconv.Itoa(preview.Id), degraded[i].SourceID, "classification failure still uses pure FIFO with spool enabled")
				}
			})
		})
	}
}

func TestSatelliteAcknowledgementCleanupDatabaseMatrix(t *testing.T) {
	t.Setenv("SATELLITE_CONSUME_LOG_RETENTION_HOURS", "0")
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLogDB, previousKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "cleanup-us2")
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
				LOG_DB = previousLogDB
				common.SetLogDatabaseType(previousKind)
			})
			require.NoError(t, db.AutoMigrate(&Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
			prepareSatelliteLogResultFilter(t, db)
			require.NoError(t, MigrateSatelliteLogSync())
			ctx, now := t.Context(), time.Now().Unix()
			body := strings.Repeat("shared acknowledged conversation\n", 600)
			ordinary := &RequestTrace{TraceId: "ordinary", RequestId: "ordinary", CreatedAt: now}
			pending := &RequestTrace{TraceId: "retry", RequestId: "retry", CreatedAt: now}
			success := &RequestTrace{TraceId: "retry", RequestId: "retry", Seq: 2, Status: 200, CreatedAt: now, Body: "complete", ObjectKey: "shared-object"}
			failure := &RequestTrace{TraceId: "retry", RequestId: "retry", Seq: 1, Status: 429, CreatedAt: now, Body: "limited"}
			for _, trace := range []*RequestTrace{ordinary, pending} {
				require.NoError(t, StoreRequestTraceBody(trace, body, 88))
			}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{ordinary, pending, success, failure}))
			log := Log{UserId: 88, RequestId: "success-log", Type: LogTypeConsume, CreatedAt: now, DailyQuotaRecorded: true}
			require.NoError(t, createSatelliteLog(&log))
			var rows []SatelliteLogOutbox
			require.NoError(t, db.Select("id, kind, source_id").Order("id").Find(&rows).Error)
			var acknowledged []int64
			var ordinaryEventID int64
			for _, row := range rows {
				if row.Kind == "log" || row.Kind == "trace_chunk" || row.Kind == "trace" && (row.SourceID == strconv.Itoa(success.Id) || row.SourceID == strconv.Itoa(failure.Id)) {
					acknowledged = append(acknowledged, row.ID)
				}
				if row.Kind == "trace" && row.SourceID == strconv.Itoa(ordinary.Id) {
					ordinaryEventID = row.ID
				}
			}
			require.NotZero(t, ordinaryEventID)
			var chunkCount int64
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&chunkCount).Error)
			require.Positive(t, chunkCount)
			// Fail after source deletion and receipt insertion: the complete ACK
			// transaction must roll back, leaving delivery safely retryable.
			require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("reject_cleanup_ack", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_outboxes") {
					tx.AddError(errors.New("ACK unavailable"))
				}
			}))
			require.Error(t, AcknowledgeSatelliteLogEvents(ctx, acknowledged))
			require.NoError(t, db.Callback().Delete().Remove("reject_cleanup_ack"))
			var count int64
			require.NoError(t, db.Model(&RequestTrace{}).Where("id = ?", success.Id).Count(&count).Error)
			assert.EqualValues(t, 1, count)
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Count(&count).Error)
			assert.Zero(t, count)
			require.NoError(t, db.Model(&SatelliteLogOutbox{}).Where("id IN ?", acknowledged).Count(&count).Error)
			assert.EqualValues(t, len(acknowledged), count)
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, acknowledged))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, acknowledged))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{999999999}))
			var traceIDs []int
			require.NoError(t, db.Model(&RequestTrace{}).Order("id").Pluck("id", &traceIDs).Error)
			assert.Equal(t, []int{ordinary.Id, pending.Id, failure.Id}, traceIDs, "only the successful ACKed leg is reclaimed; failed and pending legs remain")
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&count).Error)
			assert.Equal(t, chunkCount, count, "ACKed chunks may still be referenced by another trace or writer")
			materialized, err := GetRequestTraceLegContext(ctx, pending.TraceId, 0)
			require.NoError(t, err)
			assert.Equal(t, body, materialized.Body)
			require.NoError(t, db.Model(&Log{}).Where("id = ?", log.Id).Count(&count).Error)
			assert.EqualValues(t, 1, count, "log deletion is deferred until its financial recovery state is checked")
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("kind = ?", satelliteLocalLogCleanupKind).Count(&count).Error)
			assert.EqualValues(t, 1, count)
			late := &RequestTrace{TraceId: failure.TraceId, RequestId: failure.RequestId, Seq: 3, CreatedAt: now, Body: "late retry leg"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{late}))
			_, err = PendingSatelliteLogEvents(ctx, 128, 4<<20, "trace", "trace_chunk")
			require.NoError(t, err)
			var promoted SatelliteLogOutbox
			require.NoError(t, db.Where("kind = ? AND source_id = ?", "trace", strconv.Itoa(late.Id)).First(&promoted).Error)
			assert.Equal(t, 1, promoted.Priority, "a retained failed ACKed leg still promotes later retry captures")
			t.Setenv("SATELLITE_ROLE", "primary")
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{ordinaryEventID}))
			require.NoError(t, db.Model(&RequestTrace{}).Where("id = ?", ordinary.Id).Count(&count).Error)
			assert.EqualValues(t, 1, count, "the primary's archive is never reclaimed by source ACK cleanup")
			_, deleted, err := CleanupAcknowledgedSatelliteLogs(ctx, "")
			require.NoError(t, err)
			assert.Zero(t, deleted)
			t.Setenv("SATELLITE_ROLE", "satellite")
			for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}} {
				require.NoError(t, db.Where("1 = 1").Delete(table).Error)
			}

			logs := []Log{
				{RequestId: "safe-success", Type: LogTypeConsume, UserId: 88, CreatedAt: now, Quota: 10, DailyQuotaRecorded: true},
				{RequestId: "daily-pending", Type: LogTypeConsume, UserId: 88, CreatedAt: now, Quota: 10},
				{RequestId: "daily-zero-pending", Type: LogTypeConsume, UserId: 88, CreatedAt: now - 2*86400, DailyQuotaStartedAt: now - 2*86400},
				{RequestId: "recent-failure", Type: LogTypeError, CreatedAt: now},
				{RequestId: "recent-stream-failure", Type: LogTypeConsume, CreatedAt: now, Other: `{"stream_status":{"response_status":"failed","status":"ok"}}`},
				{RequestId: "old-failure", Type: LogTypeConsume, CreatedAt: now - 2*86400, Other: `{"stream_status":{"response_status":"failed","status":"ok"}}`},
				{RequestId: "delivery-pending", Type: LogTypeConsume, CreatedAt: now},
			}
			for i := range logs {
				require.NoError(t, createSatelliteLog(&logs[i]))
			}
			rows = nil
			require.NoError(t, db.Select("id, kind, source_id").Find(&rows).Error)
			acknowledged = nil
			for _, row := range rows {
				if row.SourceID == strconv.Itoa(logs[6].Id) {
					// An old receipt must not override a still-pending delivery.
					require.NoError(t, db.Transaction(func(tx *gorm.DB) error { return queueAcknowledgedSatelliteLogCleanup(tx, []SatelliteLogOutbox{row}) }))
					continue
				}
				acknowledged = append(acknowledged, row.ID)
			}
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, acknowledged))
			backloggedTrace := &RequestTrace{TraceId: "old-failure", RequestId: "old-failure", Status: 200, CreatedAt: now - 2*86400, Body: "partial response"}
			require.NoError(t, SaveRequestTraces([]*RequestTrace{backloggedTrace}))
			var backloggedEvent SatelliteLogOutbox
			require.NoError(t, db.Select("id, kind, source_id").Where("kind = ? AND source_id = ?", "trace", strconv.Itoa(backloggedTrace.Id)).First(&backloggedEvent).Error)
			require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("reject_cleanup_receipt", func(tx *gorm.DB) {
				if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_receipts") {
					tx.AddError(errors.New("cleanup receipt unavailable"))
				}
			}))
			_, _, err = CleanupAcknowledgedSatelliteLogs(ctx, "")
			require.Error(t, err)
			require.NoError(t, db.Callback().Delete().Remove("reject_cleanup_receipt"))
			require.NoError(t, db.Model(&Log{}).Count(&count).Error)
			assert.EqualValues(t, len(logs), count, "receipt failure rolls back source log deletion")
			next, deleted, err := CleanupAcknowledgedSatelliteLogs(ctx, "")
			require.NoError(t, err)
			assert.Empty(t, next)
			assert.Equal(t, 1, deleted, "safe successes are reclaimed while trace delivery is backlogged")
			require.NoError(t, db.Model(&Log{}).Where("id = ?", logs[5].Id).Count(&count).Error)
			assert.EqualValues(t, 1, count, "old HTTP 200 failures still classify pending traces")
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{backloggedEvent.ID}))
			_, deleted, err = CleanupAcknowledgedSatelliteLogs(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, 1, deleted, "the old failure can expire after trace delivery is acknowledged")
			var remaining []string
			require.NoError(t, db.Model(&Log{}).Order("request_id").Pluck("request_id", &remaining).Error)
			assert.Equal(t, []string{"daily-pending", "daily-zero-pending", "delivery-pending", "recent-failure", "recent-stream-failure"}, remaining)
			require.NoError(t, db.Model(&SatelliteLogReceipt{}).Count(&count).Error)
			assert.EqualValues(t, len(remaining), count, "protected logs retain their cleanup receipts for a later pass")
			_, deleted, err = CleanupAcknowledgedSatelliteLogs(ctx, "")
			require.NoError(t, err)
			assert.Zero(t, deleted)

			for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}} {
				require.NoError(t, db.Where("1 = 1").Delete(table).Error)
			}
			// Exactly one batch of protected rows must not starve a later success.
			for range 129 {
				row := Log{Type: LogTypeConsume, UserId: 88, Quota: 1, CreatedAt: now}
				require.NoError(t, createSatelliteLog(&row))
			}
			rows = nil
			require.NoError(t, db.Select("id, kind, source_id").Order("source_id").Find(&rows).Error)
			require.Len(t, rows, 129)
			lastID, err := strconv.Atoi(rows[128].SourceID)
			require.NoError(t, err)
			require.NoError(t, db.Model(&Log{}).Where("id = ?", lastID).Update("daily_quota_recorded", true).Error)
			acknowledged = nil
			for _, row := range rows {
				acknowledged = append(acknowledged, row.ID)
			}
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, acknowledged[:128]))
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, acknowledged[128:]))
			next, deleted, err = CleanupAcknowledgedSatelliteLogs(ctx, "")
			require.NoError(t, err)
			assert.Equal(t, rows[127].SourceID, next)
			assert.Zero(t, deleted)
			next, deleted, err = CleanupAcknowledgedSatelliteLogs(ctx, next)
			require.NoError(t, err)
			assert.Empty(t, next)
			assert.Equal(t, 1, deleted)
			require.NoError(t, db.Model(&Log{}).Count(&count).Error)
			assert.EqualValues(t, 128, count)

			for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &RequestTrace{}, &RequestTracePayloadChunk{}} {
				require.NoError(t, db.Where("1 = 1").Delete(table).Error)
			}
			base := now / 86400 * 86400
			oldTraces := make([]RequestTrace, 257)
			oldChunks := make([]RequestTracePayloadChunk, 257)
			for i := range oldTraces {
				oldTraces[i] = RequestTrace{TraceId: "old-" + strconv.Itoa(i), CreatedAt: base - 4*86400 + 3600, Status: 500, ObjectKey: "primary-owned-object"}
				oldChunks[i] = RequestTracePayloadChunk{Owner: "u:88", Bucket: base - 4*86400, Digest: strconv.Itoa(i), Size: 1, Data: "retained"}
			}
			require.NoError(t, db.CreateInBatches(&oldTraces, 16).Error)
			require.NoError(t, db.CreateInBatches(&oldChunks, 128).Error)
			openDay := RequestTracePayloadChunk{Owner: "u:88", Bucket: base, Digest: "open-day", Size: 1, Data: "shared"}
			require.NoError(t, db.Create(&openDay).Error)
			unacknowledged := SatelliteLogOutbox{Kind: "trace", SourceID: strconv.Itoa(oldTraces[256].Id), CreatedAt: oldTraces[256].CreatedAt, Payload: "{}"}
			require.NoError(t, db.Create(&unacknowledged).Error)
			t.Setenv("SATELLITE_ROLE", "primary")
			deleted, err = CleanupExpiredSatelliteTraceBuffer(ctx)
			require.NoError(t, err)
			assert.Zero(t, deleted, "local buffer expiry must not shorten the primary archive")
			t.Setenv("SATELLITE_ROLE", "satellite")
			deleted, err = CleanupExpiredSatelliteTraceBuffer(ctx)
			require.NoError(t, err)
			assert.Zero(t, deleted, "the oldest pending event pins its complete source day")
			require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, []int64{unacknowledged.ID}))
			deleted, err = CleanupExpiredSatelliteTraceBuffer(ctx)
			require.NoError(t, err)
			assert.Equal(t, 256, deleted)
			require.NoError(t, db.Model(&RequestTrace{}).Count(&count).Error)
			assert.EqualValues(t, 1, count, "one pass bounds source row deletion")
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&count).Error)
			assert.EqualValues(t, 258, count, "a remaining source row protects its shared chunk bucket")
			deleted, err = CleanupExpiredSatelliteTraceBuffer(ctx)
			require.NoError(t, err)
			assert.Equal(t, 257, deleted, "the next pass deletes one remaining source and at most 256 chunks")
			require.NoError(t, db.Model(&RequestTracePayloadChunk{}).Count(&count).Error)
			assert.EqualValues(t, 2, count)
			deleted, err = CleanupExpiredSatelliteTraceBuffer(ctx)
			require.NoError(t, err)
			assert.Equal(t, 1, deleted)
			var remainingChunks []RequestTracePayloadChunk
			require.NoError(t, db.Find(&remainingChunks).Error)
			assert.Equal(t, []RequestTracePayloadChunk{openDay}, remainingChunks, "current-day shared chunks remain available to in-flight writers")

			t.Run("spool ACK batches preserve exact publication ownership", func(t *testing.T) {
				for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &RequestTrace{}} {
					require.NoError(t, db.Where("1 = 1").Delete(table).Error)
				}
				traces := make([]*RequestTrace, 66)
				staged := make([]SatelliteLogReceipt, 0, len(traces))
				for i := range traces {
					ref := satelliteTraceSpoolRef{ID: requestTraceDigest([]byte("batch-file-" + strconv.Itoa(i))), Digest: requestTraceDigest([]byte("body")), Size: 4, CompressedSize: 24, JSONSize: 6}
					encoded, err := common.Marshal(ref)
					require.NoError(t, err)
					traces[i] = &RequestTrace{TraceId: "spool-batch-" + strconv.Itoa(i), RequestId: "spool-batch-" + strconv.Itoa(i), CreatedAt: now, Status: 200, Body: string(encoded), BodyEncoding: satelliteTraceSpoolEncoding}
					if i == 0 || i == 64 {
						traces[i].Status = 429
					}
					staged = append(staged, SatelliteLogReceipt{SourceNode: "cleanup-us2", Kind: satelliteLocalSpoolKind, SourceID: ref.ID, PayloadHash: ref.Digest, CreatedAt: now})
				}
				require.NoError(t, db.CreateInBatches(&staged, 64).Error)
				require.NoError(t, SaveRequestTraces(traces))
				var events []SatelliteLogOutbox
				require.NoError(t, db.Select("id, kind, source_id").Order("id").Find(&events).Error)
				require.Len(t, events, len(traces))
				ids := make([]int64, 0, 65)
				for _, event := range events {
					if event.SourceID != strconv.Itoa(traces[65].Id) {
						ids = append(ids, event.ID)
					}
				}
				// Swapping two owners catches independent IN-list deletes, which
				// would incorrectly remove both of these nonmatching pairs.
				for i, owner := range []int{traces[1].Id, traces[0].Id} {
					require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", "cleanup-us2", satelliteLocalSpoolKind, staged[i].SourceID).Update("target_id", owner).Error)
				}
				otherNode := staged[2]
				otherNode.SourceNode, otherNode.TargetID = "unrelated-node", traces[2].Id
				require.NoError(t, db.Create(&otherNode).Error)
				existingGC := SatelliteLogReceipt{SourceNode: "cleanup-us2", Kind: satelliteLocalSpoolCleanupKind, SourceID: staged[0].SourceID, TargetID: traces[0].Id, PayloadHash: staged[0].PayloadHash, CreatedAt: now - 123}
				require.NoError(t, db.Create(&existingGC).Error)

				require.NoError(t, db.Model(&RequestTrace{}).Where("id = ?", traces[64].Id).Update("body", "invalid-ref").Error)
				require.Error(t, AcknowledgeSatelliteLogEvents(ctx, ids))
				require.NoError(t, db.Model(&RequestTrace{}).Where("id = ?", traces[64].Id).Update("body", traces[64].Body).Error)
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("kind = ?", satelliteLocalSpoolCleanupKind).Count(&count).Error)
				assert.EqualValues(t, 1, count, "invalid references cannot partly acknowledge earlier batches")
				require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register("reject_spool_batch_ack", func(tx *gorm.DB) {
					if tx.Statement.Schema != nil && tx.Statement.Schema.Table == db.NamingStrategy.TableName("satellite_log_outboxes") {
						tx.AddError(errors.New("ACK queue unavailable"))
					}
				}))
				err := AcknowledgeSatelliteLogEvents(ctx, ids)
				require.NoError(t, db.Callback().Delete().Remove("reject_spool_batch_ack"))
				require.Error(t, err)
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("kind = ?", satelliteLocalSpoolCleanupKind).Count(&count).Error)
				assert.EqualValues(t, 1, count)
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ?", "cleanup-us2", satelliteLocalSpoolKind).Count(&count).Error)
				assert.EqualValues(t, 66, count)
				require.NoError(t, db.Model(&SatelliteLogOutbox{}).Count(&count).Error)
				assert.EqualValues(t, 66, count)
				for _, index := range []int{0, 64} {
					var failed RequestTrace
					require.NoError(t, db.First(&failed, traces[index].Id).Error)
					assert.Equal(t, traces[index].Body, failed.Body)
					assert.False(t, failed.Truncated)
				}

				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, ids))
				require.NoError(t, AcknowledgeSatelliteLogEvents(ctx, ids))
				var gc []SatelliteLogReceipt
				require.NoError(t, db.Where("source_node = ? AND kind = ?", "cleanup-us2", satelliteLocalSpoolCleanupKind).Find(&gc).Error)
				require.Len(t, gc, 65)
				byFile := make(map[string]SatelliteLogReceipt, len(gc))
				for _, receipt := range gc {
					byFile[receipt.SourceID] = receipt
				}
				for i := range 65 {
					assert.Equal(t, traces[i].Id, byFile[staged[i].SourceID].TargetID)
					assert.Equal(t, staged[i].PayloadHash, byFile[staged[i].SourceID].PayloadHash)
				}
				assert.Equal(t, existingGC, byFile[existingGC.SourceID], "idempotent GC registration must not rewrite its receipt")
				var publication []SatelliteLogReceipt
				require.NoError(t, db.Where("kind = ?", satelliteLocalSpoolKind).Find(&publication).Error)
				require.Len(t, publication, 4, "preserve mismatched pairs, other nodes and unacknowledged publication")
				assert.Contains(t, publication, otherNode)
				for i, owner := range []int{traces[1].Id, traces[0].Id, traces[65].Id} {
					index := i
					if i == 2 {
						index = 65
					}
					expected := staged[index]
					expected.TargetID = owner
					assert.Contains(t, publication, expected)
				}
				var remaining []RequestTrace
				require.NoError(t, db.Order("id").Find(&remaining).Error)
				require.Len(t, remaining, 3)
				for _, trace := range remaining[:2] {
					assert.Equal(t, 429, trace.Status)
					assert.Empty(t, trace.Body)
					assert.Empty(t, trace.BodyEncoding)
					assert.True(t, trace.Truncated)
				}
				assert.Equal(t, traces[65].Body, remaining[2].Body)
				require.NoError(t, db.Model(&SatelliteLogOutbox{}).Count(&count).Error)
				assert.EqualValues(t, 1, count)
			})
		})
	}
}

func TestSatelliteConsumeLogRetentionDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			previousLogDB, previousKind := LOG_DB, common.LogDatabaseType()
			LOG_DB = db
			common.SetLogDatabaseType(common.DatabaseType(dialect))
			t.Setenv("SATELLITE_ROLE", "satellite")
			t.Setenv("SATELLITE_NODE_ID", "retention-us2b")
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
				LOG_DB = previousLogDB
				common.SetLogDatabaseType(previousKind)
			})
			require.NoError(t, db.AutoMigrate(&Log{}, &RequestTrace{}, &RequestTracePayloadChunk{}))
			prepareSatelliteLogResultFilter(t, db)
			require.NoError(t, MigrateSatelliteLogSync())

			t.Run("ack_age_recovery_and_trace", func(t *testing.T) {
				t.Setenv("SATELLITE_CONSUME_LOG_RETENTION_HOURS", "24")
				now := time.Now().Unix()
				logs := []Log{
					{RequestId: "recent", Type: LogTypeConsume, CreatedAt: now, DailyQuotaRecorded: true},
					{RequestId: "within-day", Type: LogTypeConsume, CreatedAt: now - 23*3600, DailyQuotaRecorded: true},
					{RequestId: "full-day", Type: LogTypeConsume, CreatedAt: now - 24*3600, DailyQuotaRecorded: true},
					{RequestId: "older", Type: LogTypeConsume, CreatedAt: now - 25*3600, DailyQuotaRecorded: true},
					{RequestId: "unacknowledged", Type: LogTypeConsume, CreatedAt: now - 48*3600, DailyQuotaRecorded: true},
					{RequestId: "recovery", Type: LogTypeConsume, UserId: 88, Quota: 10, CreatedAt: now - 48*3600, DailyQuotaStartedAt: now - 48*3600},
					{RequestId: "recent-error", Type: LogTypeError, CreatedAt: now},
					{RequestId: "old-error", Type: LogTypeError, CreatedAt: now - 25*3600},
				}
				for i := range logs {
					require.NoError(t, createSatelliteLog(&logs[i]))
				}
				trace := &RequestTrace{TraceId: "retention-trace", RequestId: "recent", CreatedAt: now, Status: 200, Body: "trace body has its own lifetime"}
				require.NoError(t, createSatelliteTraces([]*RequestTrace{trace}))
				var outbox []SatelliteLogOutbox
				require.NoError(t, db.Select("id, kind, source_id").Find(&outbox).Error)
				ids := make([]int64, 0, len(outbox))
				for _, event := range outbox {
					if event.Kind != "log" || event.SourceID != strconv.Itoa(logs[4].Id) {
						ids = append(ids, event.ID)
					}
				}
				require.NoError(t, AcknowledgeSatelliteLogEvents(t.Context(), ids))
				_, deleted, err := CleanupAcknowledgedSatelliteLogs(t.Context(), "")
				require.NoError(t, err)
				assert.Equal(t, 3, deleted)
				var remaining []string
				require.NoError(t, db.Model(&Log{}).Pluck("request_id", &remaining).Error)
				assert.ElementsMatch(t, []string{"recent", "within-day", "unacknowledged", "recovery", "recent-error"}, remaining)
				var count int64
				require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("kind = ?", satelliteLocalLogCleanupKind).Count(&count).Error)
				assert.EqualValues(t, 4, count, "retained acknowledged logs keep their cleanup receipts")
				require.NoError(t, db.Model(&SatelliteLogOutbox{}).Where("kind = ? AND source_id = ?", "log", strconv.Itoa(logs[4].Id)).Count(&count).Error)
				assert.EqualValues(t, 1, count, "age does not acknowledge delivery")
				require.NoError(t, db.Model(&RequestTrace{}).Where("id = ?", trace.Id).Count(&count).Error)
				assert.Zero(t, count, "consume retention does not retain an acknowledged successful trace body")
			})

			for _, config := range []struct {
				name, value       string
				invalid, retained bool
			}{
				{"default", "", false, false},
				{"disabled", "0", false, false},
				{"day", "24", false, true},
				{"maximum", "8760", false, true},
				{"negative", "-1", true, true},
				{"too-large", "8761", true, true},
				{"malformed", "not-hours", true, true},
				{"overflow", "18446744073709551616", true, true},
			} {
				t.Run("configuration/"+config.name, func(t *testing.T) {
					for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}} {
						require.NoError(t, db.Where("1 = 1").Delete(table).Error)
					}
					t.Setenv("SATELLITE_CONSUME_LOG_RETENTION_HOURS", config.value)
					log := Log{RequestId: "configured", Type: LogTypeConsume, CreatedAt: time.Now().Unix() + 3600, DailyQuotaRecorded: true}
					require.NoError(t, createSatelliteLog(&log))
					var event SatelliteLogOutbox
					require.NoError(t, db.Where("kind = ? AND source_id = ?", "log", strconv.Itoa(log.Id)).First(&event).Error)
					require.NoError(t, AcknowledgeSatelliteLogEvents(t.Context(), []int64{event.ID}))
					_, deleted, err := CleanupAcknowledgedSatelliteLogs(t.Context(), "")
					if config.invalid {
						require.ErrorContains(t, err, "invalid satellite consume log retention hours")
					} else {
						require.NoError(t, err)
					}
					var count int64
					require.NoError(t, db.Model(&Log{}).Where("id = ?", log.Id).Count(&count).Error)
					if config.retained {
						assert.Zero(t, deleted)
						assert.EqualValues(t, 1, count)
					} else {
						assert.Equal(t, 1, deleted)
						assert.Zero(t, count, "zero preserves existing ACK cleanup, including future timestamps")
					}
				})
			}

			for _, originalType := range []int{LogTypeConsume, LogTypeError} {
				t.Run("transaction-recheck/"+strconv.Itoa(originalType), func(t *testing.T) {
					for _, table := range []any{&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &Log{}} {
						require.NoError(t, db.Where("1 = 1").Delete(table).Error)
					}
					t.Setenv("SATELLITE_CONSUME_LOG_RETENTION_HOURS", "24")
					now := time.Now().Unix()
					log := Log{RequestId: "recheck", Type: originalType, CreatedAt: now - 48*3600, DailyQuotaRecorded: true}
					require.NoError(t, createSatelliteLog(&log))
					var event SatelliteLogOutbox
					require.NoError(t, db.Where("kind = ? AND source_id = ?", "log", strconv.Itoa(log.Id)).First(&event).Error)
					require.NoError(t, AcknowledgeSatelliteLogEvents(t.Context(), []int64{event.ID}))
					changed := false
					const callback = "test:consume-retention-recheck"
					require.NoError(t, db.Callback().Delete().Before("gorm:delete").Register(callback, func(tx *gorm.DB) {
						if tx.Statement.Table != db.NamingStrategy.TableName("logs") {
							return
						}
						changed = true
						tx.AddError(tx.Session(&gorm.Session{NewDB: true}).Model(&Log{}).Where("id = ?", log.Id).
							Updates(map[string]any{"type": LogTypeConsume, "created_at": now}).Error)
					}))
					t.Cleanup(func() { _ = db.Callback().Delete().Remove(callback) })
					_, deleted, err := CleanupAcknowledgedSatelliteLogs(t.Context(), "")
					require.NoError(t, db.Callback().Delete().Remove(callback))
					require.NoError(t, err)
					assert.True(t, changed)
					assert.Zero(t, deleted)
					require.NoError(t, db.First(&log, log.Id).Error)
					assert.Equal(t, LogTypeConsume, log.Type)
					assert.Equal(t, now, log.CreatedAt)
					var count int64
					require.NoError(t, db.Model(&SatelliteLogReceipt{}).Where("kind = ? AND target_id = ?", satelliteLocalLogCleanupKind, log.Id).Count(&count).Error)
					assert.EqualValues(t, 1, count, "a protected row must retain its later cleanup receipt")
				})
			}
		})
	}
}

func TestSatelliteConsumeLoggingDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			oldType, oldEnabled := common.MainDatabaseType(), common.LogConsumeEnabled
			common.SetMainDatabaseType(common.DatabaseType(dialect))
			common.LogConsumeEnabled = true
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(&SatelliteReplicaState{}))
				common.SetMainDatabaseType(oldType)
				common.LogConsumeEnabled = oldEnabled
			})
			for _, upgrade := range []bool{false, true} {
				require.NoError(t, db.Migrator().DropTable(&SatelliteReplicaState{}))
				common.LogConsumeEnabled = true
				if upgrade {
					statement := &gorm.Statement{DB: db}
					require.NoError(t, statement.Parse(&SatelliteReplicaState{}))
					legacy := struct {
						ID           string `gorm:"primaryKey;size:64"`
						ConfigDigest string `gorm:"size:64"`
						LastSyncAt   int64
					}{ID: "primary", ConfigDigest: "existing-digest", LastSyncAt: 100}
					require.NoError(t, db.Table(statement.Schema.Table).AutoMigrate(&legacy))
					require.NoError(t, db.Table(statement.Schema.Table).Create(&legacy).Error)
				}
				for range 2 {
					require.NoError(t, db.AutoMigrate(&SatelliteReplicaState{}))
				}
				ctx := t.Context()
				proof, err := GetSatelliteConsumeLogging(ctx)
				require.NoError(t, err)
				if upgrade {
					require.NotNil(t, proof)
					assert.False(t, proof.Enabled, "migrated data has no invented collection history")
					var state SatelliteReplicaState
					require.NoError(t, db.First(&state, "id = ?", "primary").Error)
					assert.Equal(t, "existing-digest", state.ConfigDigest)
					assert.EqualValues(t, 100, state.LastSyncAt)
				} else {
					assert.Nil(t, proof)
				}
				require.NoError(t, recordSatelliteConsumeLogging(ctx, true, 1000))
				require.NoError(t, recordSatelliteConsumeLogging(ctx, true, 2000))
				proof, err = GetSatelliteConsumeLogging(ctx)
				require.NoError(t, err)
				assert.Equal(t, &SatelliteConsumeLogging{Enabled: true, Since: 1000}, proof, "periodic reloads retain continuous collection")
				require.NoError(t, recordSatelliteConsumeLogging(ctx, false, 3000))
				common.LogConsumeEnabled = false
				require.NoError(t, recordSatelliteConsumeLogging(ctx, true, 4000))
				proof, err = GetSatelliteConsumeLogging(ctx)
				require.NoError(t, err)
				assert.False(t, proof.Enabled, "persisted intent is not proof until the running logger is enabled")
				common.LogConsumeEnabled = true
				proof, err = GetSatelliteConsumeLogging(ctx)
				require.NoError(t, err)
				assert.Equal(t, &SatelliteConsumeLogging{Enabled: true, Since: 4000}, proof)
				require.NoError(t, db.AutoMigrate(&SatelliteReplicaState{}))
				proof, err = GetSatelliteConsumeLogging(ctx)
				require.NoError(t, err)
				assert.EqualValues(t, 4000, proof.Since, "restart migrations preserve the local proof")
				callback := "test:consume-logging-write-failure"
				require.NoError(t, db.Callback().Update().Before("gorm:update").Register(callback, func(tx *gorm.DB) {
					tx.AddError(errors.New("local logging state unavailable"))
				}))
				assert.Error(t, recordSatelliteConsumeLogging(ctx, false, 5000))
				require.NoError(t, db.Callback().Update().Remove(callback))
				proof, err = GetSatelliteConsumeLogging(ctx)
				require.NoError(t, err)
				assert.Equal(t, &SatelliteConsumeLogging{Enabled: true, Since: 4000}, proof, "a failed state write preserves the actual unchanged logger")
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				proof, err = GetSatelliteConsumeLogging(cancelled)
				assert.Error(t, err)
				assert.Nil(t, proof, "failed reads must not claim complete collection")
				require.NoError(t, db.Model(&SatelliteReplicaState{}).Where("id = ?", "primary").Update("consume_logs_since", -1).Error)
				proof, err = GetSatelliteConsumeLogging(ctx)
				assert.Error(t, err)
				assert.Nil(t, proof, "invalid local evidence is omitted instead of breaking the heartbeat")
			}
		})
	}
}

func TestSatelliteConfigurationDatabaseMatrix(t *testing.T) {
	for _, dialect := range []string{"sqlite", "mysql", "postgres"} {
		t.Run(dialect, func(t *testing.T) {
			db := useSystemTaskMatrixDB(t, dialect)
			oldMain, oldLog, oldRedis := common.MainDatabaseType(), common.LogDatabaseType(), common.RedisEnabled
			common.SetDatabaseTypes(common.DatabaseType(dialect), common.DatabaseType(dialect))
			common.RedisEnabled = false
			initCol()
			t.Setenv("SATELLITE_ROLE", "primary")
			t.Setenv("SATELLITE_NODE_ID", "config-test-node")
			t.Setenv("SATELLITE_SYNC_NODES", `{"config-test-node":"fixture","second":"fixture"}`)
			var tables []any
			for _, spec := range satelliteConfigSpecs() {
				tables = append(tables, spec.model)
			}
			tables = append(tables, &SatelliteReplicaState{}, &SatelliteAccountingState{}, &ChannelBalanceSample{}, &QuotaData{})
			t.Cleanup(func() {
				assert.NoError(t, db.Migrator().DropTable(tables...))
				common.SetDatabaseTypes(oldMain, oldLog)
				common.RedisEnabled = oldRedis
				initCol()
			})
			require.NoError(t, db.AutoMigrate(tables...))
			user := User{Id: 41, Username: "config-user", Password: "private-password-hash", AffCode: "config-aff", Quota: 500, UsedQuota: 30, AuthVersion: 1, DailyQuotaLimit: 100, DailyQuotaRevision: 7}
			require.NoError(t, db.Create(&user).Error)
			token := Token{Id: 42, UserId: user.Id, Key: "private-relay-key", Name: "relay", RemainQuota: 200, UsedQuota: 20,
				AutoGroups: `["official","backup"]`, ModelLimitsEnabled: true, ModelLimits: "test-model"}
			require.NoError(t, db.Create(&token).Error)
			require.NoError(t, db.Model(&token).Update("expired_time", 0).Error)
			channelSetting := `{"deepseek_stable_tool_schema_groups":["official"]}`
			channel := Channel{Id: 43, Type: constant.ChannelTypeDeepSeek, Name: "original", Key: "private-upstream-key", Group: "official", Models: "test-model", UsedQuota: 10, Setting: &channelSetting,
				ChannelInfo: ChannelInfo{IsMultiKey: true, MultiKeySize: 1, MultiKeyMode: constant.MultiKeyModeWeightedUsage, KeyWeights: map[string]int{"physical-key": 7}}}
			channel.ChannelInfo.DailyBalanceWeighting = &ChannelDailyBalanceWeighting{Enabled: true}
			channel.ChannelInfo.DailyBalanceWeights = &ChannelDailyWeightResult{Day: "2026-12-04", AppliedDay: "2026-12-04", Status: "ready", Weights: map[string]int{channel.KeyIdentity(channel.Key): 350}}
			require.NoError(t, db.Create(&channel).Error)
			require.NoError(t, db.Create(&Ability{Group: "official", Model: "test-model", ChannelId: channel.Id, Enabled: true}).Error)
			plan := SubscriptionPlan{Id: 44, Title: "disabled-plan", Enabled: true, DurationValue: 1}
			require.NoError(t, db.Create(&plan).Error)
			require.NoError(t, db.Model(&plan).Update("enabled", false).Error)
			deletedToken := Token{Id: 45, UserId: user.Id, Key: "revoked-key", Name: "revoked", RemainQuota: 100}
			require.NoError(t, db.Create(&deletedToken).Error)
			require.NoError(t, db.Delete(&deletedToken).Error)
			account := Sub2APIAccount{ID: 46, ChannelID: channel.Id, Origin: "https://supplier.example", Identity: strings.Repeat("b", 64),
				Credential: "private-login-token", ProxyCredential: "private-proxy-auth", InventoryJSON: "private-inventory", SyncStateJSON: "private-sync-state"}
			require.NoError(t, db.Create(&account).Error)
			require.NoError(t, db.Create(&Sub2APIKeyBinding{ID: 47, ChannelID: channel.Id, AccountID: account.ID, KeyIdentity: strings.Repeat("c", 64), UpstreamAPIKeyID: 9, SyncBills: true}).Error)
			for _, key := range []string{"SMTPToken", "ResendApiKey", "GitHubClientSecret", "oidc.client_secret", "telegram.client_secret", "StripeApiSecret", "payment_setting.epay_merchant_private_key", "WaffoSandboxPrivateKey"} {
				require.NoError(t, db.Create(&Option{Key: key, Value: "console-secret-" + key}).Error)
			}
			require.NoError(t, db.Create(&Option{Key: "WorkerValidKey", Value: "relay-worker-secret"}).Error)
			require.NoError(t, db.Create(&Option{Key: "task_plugin.private_key", Value: "relay-plugin-secret"}).Error)
			previousLimits := publishedUserConcurrency.Load()
			previousBilling := publishedBillingLimits.Load()
			t.Cleanup(func() { publishedBillingLimits.Store(previousBilling) })
			t.Cleanup(func() { publishedUserConcurrency.Store(previousLimits) })
			require.NoError(t, db.Transaction(func(tx *gorm.DB) error {
				if err := UpdateMinuteBillingLimitWithTx(tx, user.Id, 127500); err != nil {
					return err
				}
				enable := true
				if err := UpdateMinutePacingWithTx(tx, &user, &enable, true); err != nil {
					return err
				}
				if err := UpdateUserConcurrencyWithTx(tx, user.Id, map[string]int{"config-test-node": 4, "second": 2}); err != nil {
					return err
				}
				return UpdateUserConcurrencyWithTx(tx, user.Id, map[string]int{"second": 0, "third": 3})
			}))
			interrupted := errors.New("configuration update interrupted")
			require.ErrorIs(t, db.Transaction(func(tx *gorm.DB) error {
				if err := UpdateMinuteBillingLimitWithTx(tx, user.Id, 0); err != nil {
					return err
				}
				disable := false
				if err := UpdateMinutePacingWithTx(tx, &user, &disable, true); err != nil {
					return err
				}
				if err := UpdateUserConcurrencyWithTx(tx, user.Id, map[string]int{"config-test-node": 1}); err != nil {
					return err
				}
				return interrupted
			}), interrupted)
			ctx := context.Background()
			const profileDay = int64(1798300800)
			require.NoError(t, PublishMinuteBillingLimits())
			for _, ago := range []int64{1, 2, 14} {
				require.NoError(t, db.Create(&QuotaData{UserID: user.Id, CreatedAt: profileDay - ago*86400 + 20*3600, Quota: 60}).Error)
			}
			require.NoError(t, db.Create(&QuotaData{UserID: user.Id, CreatedAt: profileDay, Quota: 8000}).Error)
			require.NoError(t, db.Create(&QuotaData{UserID: user.Id + 1, CreatedAt: profileDay - 86400, Quota: 8000}).Error)
			require.NoError(t, RefreshMinuteBillingProfiles(ctx, profileDay))
			require.NoError(t, RefreshMinuteBillingProfiles(ctx, profileDay))
			snapshot, err := ExportSatelliteConfig(ctx, common.SatelliteNodeID())
			require.NoError(t, err)
			unchangedExport, err := ExportSatelliteConfig(ctx, common.SatelliteNodeID(), snapshot.Digest)
			require.NoError(t, err)
			assert.True(t, unchangedExport.NotModified)
			assert.Nil(t, unchangedExport.Tables)
			assert.Equal(t, snapshot.Accounting, unchangedExport.Accounting)
			encoded, err := common.Marshal(snapshot)
			require.NoError(t, err)
			for _, secret := range []string{"private-password-hash", "private-login-token", "private-proxy-auth", "private-inventory", "private-sync-state"} {
				assert.NotContains(t, string(encoded), secret)
			}
			assert.Contains(t, string(encoded), "private-relay-key")
			assert.Contains(t, string(encoded), "private-upstream-key")
			assert.NotContains(t, string(encoded), "console-secret-")
			assert.Contains(t, string(encoded), "relay-worker-secret")
			assert.Contains(t, string(encoded), "relay-plugin-secret")
			// Start the recipient with empty configuration, preserving only the
			// received bytes as if the databases were on different machines.
			for _, spec := range satelliteConfigSpecs() {
				require.NoError(t, db.Session(&gorm.Session{AllowGlobalUpdate: true, SkipHooks: true}).Unscoped().Delete(spec.model).Error)
			}
			t.Setenv("SATELLITE_ROLE", "satellite")
			require.NoError(t, db.Create(&SatelliteReplicaState{ID: "primary", ConsumeLogsEnabled: true, ConsumeLogsSince: 1234}).Error)
			previousComponent := common.AppComponent
			common.AppComponent = common.ComponentSync
			t.Cleanup(func() { common.AppComponent = previousComponent })
			notificationFailure := errors.New("fixture: notification write failed")
			require.NoError(t, db.Callback().Create().Before("gorm:create").Register("fixture:config_notification", func(tx *gorm.DB) {
				if _, isTask := tx.Statement.Dest.(*SystemTask); isTask {
					tx.AddError(notificationFailure)
				}
			}))
			_, err = ApplySatelliteConfig(ctx, snapshot)
			require.ErrorIs(t, err, notificationFailure)
			require.NoError(t, db.Callback().Create().Remove("fixture:config_notification"))
			var recipientUsers int64
			require.NoError(t, db.Model(&User{}).Count(&recipientUsers).Error)
			assert.Zero(t, recipientUsers, "configuration and cross-process notifications must commit together")
			changed, err := ApplySatelliteConfig(ctx, snapshot)
			require.NoError(t, err)
			assert.True(t, changed)
			revisions, err := GetLatestSyncRevisions()
			require.NoError(t, err)
			for _, topic := range []string{SyncTopicOptions, SyncTopicChannels, SyncTopicAuthz, SyncTopicPlugins, SyncTopicOAuthProviders, SyncTopicModels, SyncTopicSubscriptionPlans} {
				assert.Positive(t, revisions[topic], "the gateway must reload %s after a config worker commits", topic)
			}
			var gotUser User
			require.NoError(t, db.First(&gotUser, user.Id).Error)
			assert.Empty(t, gotUser.Password)
			assert.Equal(t, user.Quota, gotUser.Quota)
			assert.Equal(t, user.DailyQuotaLimit, gotUser.DailyQuotaLimit)
			assert.Equal(t, user.DailyQuotaRevision, gotUser.DailyQuotaRevision, "private daily-limit revision is replicated even though the public user DTO omits it")
			require.NoError(t, PublishUserConcurrencyLimits())
			require.NoError(t, PublishMinuteBillingLimits())
			assert.Equal(t, int64(127500), UserMinuteBillingLimit(gotUser.Id))
			pace := UserMinuteBillingPace(gotUser.Id)
			assert.EqualValues(t, gotUser.DailyQuotaLimit, pace.Daily)
			assert.Equal(t, 3, pace.Nodes, "cold gateways share one allowance before the first live demand exchange")
			assert.Equal(t, profileDay, pace.Day)
			assert.Greater(t, pace.Hours[20], pace.Hours[1])
			assert.Equal(t, pace.Hours[1], pace.Hours[0], "ignore today and other accounts")
			assert.Positive(t, pace.Hours[0], "quiet hours still have a budget")
			var left uint32
			for hour := len(pace.Hours) - 1; hour >= 0; hour-- {
				left += pace.Hours[hour]
				assert.GreaterOrEqual(t, pace.Hours[hour]*uint32(24-hour), left,
					"the signed profile must not hold back today's spend for a projected evening peak at hour %d", hour)
			}
			assert.Equal(t, []int{gotUser.Id}, MinuteBillingUsers())
			assert.Equal(t, 4, UserConcurrencyLimit(gotUser.Id, common.SatelliteNodeID()))
			assert.Equal(t, map[string]int{"config-test-node": 4, "third": 3}, UserConcurrencyLimits(gotUser.Id))
			var gotToken Token
			require.NoError(t, db.First(&gotToken, token.Id).Error)
			assert.Equal(t, token.Key, gotToken.Key)
			assert.Equal(t, token.AutoGroups, gotToken.AutoGroups)
			assert.Zero(t, gotToken.ExpiredTime, "an explicit expired token must not become unlimited")
			var gotPlan SubscriptionPlan
			require.NoError(t, db.First(&gotPlan, plan.Id).Error)
			assert.False(t, gotPlan.Enabled)
			var gotChannel Channel
			require.NoError(t, db.First(&gotChannel, channel.Id).Error)
			assert.Equal(t, channel.ChannelInfo.KeyWeights, gotChannel.ChannelInfo.KeyWeights)
			assert.Equal(t, channel.ChannelInfo.DailyBalanceWeighting, gotChannel.ChannelInfo.DailyBalanceWeighting)
			assert.Equal(t, channel.ChannelInfo.DailyBalanceWeights, gotChannel.ChannelInfo.DailyBalanceWeights, "automatic weight snapshots reach independent nodes without recalculating from local-only traffic")
			assert.Equal(t, 350, gotChannel.EffectiveRoutingWeightForKey(gotChannel.Key))
			assert.Equal(t, []string{"official"}, gotChannel.GetSetting().DeepSeekStableToolSchemaGroups, "selected tool-schema groups survive storage and satellite configuration sync")
			var abilities []Ability
			require.NoError(t, db.Find(&abilities).Error)
			require.Len(t, abilities, 1)
			assert.Equal(t, channel.Id, abilities[0].ChannelId)
			var revoked Token
			require.ErrorIs(t, db.First(&revoked, deletedToken.Id).Error, gorm.ErrRecordNotFound)
			require.NoError(t, db.Unscoped().First(&revoked, deletedToken.Id).Error)
			assert.True(t, revoked.DeletedAt.Valid)
			bindings, err := ListSub2APIKeyBindings(channel.Id)
			require.NoError(t, err)
			require.Len(t, bindings, 1)
			assert.Equal(t, account.Origin, bindings[0].AccountOrigin)
			require.NoError(t, DecreaseUserQuota(user.Id, 7, true))
			changed, err = ApplySatelliteConfig(ctx, snapshot)
			require.NoError(t, err)
			assert.False(t, changed)
			replayedRevisions, err := GetLatestSyncRevisions()
			require.NoError(t, err)
			assert.Equal(t, revisions, replayedRevisions, "snapshot replay must not trigger repeated full cache reloads")
			common.AppComponent = previousComponent
			var localCollection SatelliteReplicaState
			require.NoError(t, db.First(&localCollection, "id = ?", "primary").Error)
			assert.True(t, localCollection.ConsumeLogsEnabled)
			assert.EqualValues(t, 1234, localCollection.ConsumeLogsSince, "configuration replacement must not overwrite local collection history")
			require.NoError(t, db.First(&gotUser, user.Id).Error)
			assert.Equal(t, user.Quota-7, gotUser.Quota, "replayed configuration must preserve unsynced local consumption")

			// An unchanged configuration still refreshes external wallet changes,
			// preserves unacknowledged local usage and invalidates quota caches.
			useUserCacheMiniRedis(t)
			require.NoError(t, populateUserCache(gotUser))
			unchanged := *unchangedExport
			unchanged.Accounting = append([]SatelliteAccountingAnchor(nil), unchangedExport.Accounting...)
			for index := range unchanged.Accounting {
				if unchanged.Accounting[index].Entity == "user" && unchanged.Accounting[index].EntityID == user.Id {
					unchanged.Accounting[index].Quota += 20
				}
			}
			changed, err = ApplySatelliteConfig(ctx, &unchanged)
			require.NoError(t, err)
			assert.False(t, changed)
			cached, err := GetUserCache(user.Id)
			require.NoError(t, err)
			assert.Equal(t, user.Quota-7+20, cached.Quota)
			badBaseline := unchanged
			badBaseline.Digest = strings.Repeat("0", 64)
			_, err = ApplySatelliteConfig(ctx, &badBaseline)
			require.Error(t, err)
			badBaseline = unchanged
			badBaseline.Tables = snapshot.Tables
			_, err = ApplySatelliteConfig(ctx, &badBaseline)
			require.Error(t, err)
			_, err = ApplySatelliteConfig(ctx, unchangedExport)
			require.NoError(t, err)
			require.NoError(t, db.First(&gotUser, user.Id).Error)
			assert.Equal(t, user.Quota-7, gotUser.Quota)

			// Synchronizing a revocation must fence a reader that captured old
			// metadata before the commit, including hard-deleted identities.
			require.NoError(t, populateUserCache(gotUser))
			staleUser := gotUser
			warmBinding, err := GetSub2APIKeyBinding(channel.Id, strings.Repeat("c", 64))
			require.NoError(t, err)
			assert.EqualValues(t, 9, warmBinding.UpstreamAPIKeyID)
			require.NoError(t, db.Model(&User{}).Where("id = ?", user.Id).Updates(map[string]any{"status": common.UserStatusDisabled, "auth_version": 2}).Error)
			require.NoError(t, db.Model(&Sub2APIKeyBinding{}).Where("id = ?", 47).Update("upstream_api_key_id", 11).Error)
			revokedSnapshot, err := ExportSatelliteConfig(ctx, common.SatelliteNodeID())
			require.NoError(t, err)
			require.NoError(t, db.Model(&User{}).Where("id = ?", user.Id).Updates(map[string]any{"status": staleUser.Status, "auth_version": staleUser.AuthVersion}).Error)
			require.NoError(t, db.Model(&Sub2APIKeyBinding{}).Where("id = ?", 47).Update("upstream_api_key_id", 9).Error)
			orphan := User{Id: 90, Username: "removed-user", AffCode: "removed-aff", Status: common.UserStatusEnabled, AuthVersion: 5}
			require.NoError(t, db.Create(&orphan).Error)
			require.NoError(t, populateUserCache(orphan))
			changed, err = ApplySatelliteConfig(ctx, revokedSnapshot)
			require.NoError(t, err)
			assert.True(t, changed)
			require.ErrorIs(t, populateUserCache(staleUser), ErrUserAuthCachePending)
			var tombstone User
			require.NoError(t, db.First(&tombstone, orphan.Id).Error)
			assert.Equal(t, common.UserStatusDisabled, tombstone.Status)
			assert.EqualValues(t, 6, tombstone.AuthVersion)
			require.ErrorIs(t, populateUserCache(orphan), ErrUserAuthCachePending)
			freshBinding, err := GetSub2APIKeyBinding(channel.Id, strings.Repeat("c", 64))
			require.NoError(t, err)
			assert.EqualValues(t, 11, freshBinding.UpstreamAPIKeyID)
			// A later changed snapshot must not keep advancing tombstone versions.
			for index := range revokedSnapshot.Tables {
				if revokedSnapshot.Tables[index].Name == db.NamingStrategy.TableName("options") {
					value, err := common.Marshal("updated-relay-secret")
					require.NoError(t, err)
					revokedSnapshot.Tables[index].Rows[0]["value"] = value
				}
			}
			payload, err := common.Marshal(revokedSnapshot.Tables)
			require.NoError(t, err)
			revokedSnapshot.Digest = requestTraceDigest(payload)
			_, err = ApplySatelliteConfig(ctx, revokedSnapshot)
			require.NoError(t, err)
			require.NoError(t, db.First(&tombstone, orphan.Id).Error)
			assert.EqualValues(t, 6, tombstone.AuthVersion)

			t.Run("balance_routing_without_replicating_monitoring_history", func(t *testing.T) {
				t.Setenv("SATELLITE_ROLE", "primary")
				previousMemoryCache := common.MemoryCacheEnabled
				common.MemoryCacheEnabled = false
				t.Cleanup(func() { common.MemoryCacheEnabled = previousMemoryCache })
				debt, funds := -35.18, 20.0
				routingChannel := Channel{Id: 51, Name: "balance-routing", Type: constant.ChannelTypeDeepSeek,
					Key: "empty-one\nfunded\nempty-two\nmanual-disabled", Group: "official", Models: "test-model", Status: common.ChannelStatusEnabled,
					ChannelInfo: ChannelInfo{IsMultiKey: true, MultiKeySize: 4, MultiKeyMode: constant.MultiKeyModeFailover,
						MultiKeyStatusList: map[int]int{3: common.ChannelStatusManuallyDisabled}}}
				configuration, err := channelBalanceConfigurationHash(&routingChannel)
				require.NoError(t, err)
				// Even a stored management value cannot forge primary routing facts.
				routingChannel.ChannelInfo.BalanceRouting = &ChannelBalanceRoutingSnapshot{ConfigurationHash: configuration, NegativeKeyIndices: []int{1}}
				require.NoError(t, db.Create(&routingChannel).Error)
				assert.True(t, routingChannel.HasRelayKeyBalance(1))
				var snapshots []*SatelliteConfigSnapshot
				for index, reading := range []struct {
					name     string
					balances []ChannelKeyBalance
					partial  bool
				}{
					{name: "no_observation"},
					{name: "negative", balances: []ChannelKeyBalance{{Index: 0, Balance: &debt}, {Index: 1, Balance: &funds}, {Index: 2, Balance: &debt}}},
					{name: "failed_refresh", balances: []ChannelKeyBalance{{Index: 0, Error: "balance_query_failed"}, {Index: 1, Error: "balance_query_failed"}, {Index: 2, Error: "balance_query_failed"}}, partial: true},
					{name: "recharged", balances: []ChannelKeyBalance{{Index: 0, Balance: &funds}, {Index: 1, Balance: &funds}, {Index: 2, Balance: &funds}}},
					{name: "negative_again", balances: []ChannelKeyBalance{{Index: 0, Balance: &debt}, {Index: 1, Balance: &funds}, {Index: 2, Balance: &debt}}},
				} {
					if reading.balances != nil {
						require.NoError(t, RecordChannelBalanceSample(&routingChannel, &ChannelBalanceSample{StartedAt: int64(index), CheckedAt: int64(index), Success: !reading.partial, Partial: reading.partial, KeyBalances: reading.balances}))
					}
					exported, err := ExportSatelliteConfig(ctx, common.SatelliteNodeID())
					require.NoError(t, err, reading.name)
					snapshots = append(snapshots, exported)
				}
				assert.Equal(t, snapshots[1].Digest, snapshots[2].Digest, "a failed refresh retains the same last-known routing facts")
				var originalStored Channel
				require.NoError(t, db.First(&originalStored, routingChannel.Id).Error)
				assert.Equal(t, []int{1}, originalStored.ChannelInfo.BalanceRouting.NegativeKeyIndices, "export must not mutate primary configuration")
				routingChannel.Key = "funded\nempty-one\nempty-two\nmanual-disabled"
				require.NoError(t, db.Model(&routingChannel).Update("key", routingChannel.Key).Error)
				reordered, err := ExportSatelliteConfig(ctx, common.SatelliteNodeID())
				require.NoError(t, err)
				// An independent ingress has no local balance history at all.
				require.NoError(t, db.Session(&gorm.Session{AllowGlobalUpdate: true}).Delete(&ChannelBalanceSample{}).Error)
				t.Setenv("SATELLITE_ROLE", "satellite")
				var staleChannel Channel
				for index, state := range []struct {
					name      string
					wantIndex int
				}{
					{"no_observation", 0}, {"negative", 1}, {"failed_refresh", 1}, {"recharged", 0}, {"negative_again", 1},
				} {
					_, err := ApplySatelliteConfig(ctx, snapshots[index])
					require.NoError(t, err, state.name)
					if index == 0 {
						require.NoError(t, db.First(&staleChannel, routingChannel.Id).Error)
						assert.Nil(t, staleChannel.ChannelInfo.BalanceRouting, "no sample cannot inherit the forged input")
					}
					for _, cold := range []bool{false, true} {
						if cold {
							channelBalanceRoutingCache.Delete(routingChannel.Id)
						}
						_, selected, apiErr := staleChannel.GetNextRelayKey()
						require.Nil(t, apiErr, state.name)
						assert.Equal(t, state.wantIndex, selected, "%s, cold cache=%t", state.name, cold)
						assert.True(t, staleChannel.HasRelayKeyBalance(1), "the funded credential remains eligible")
					}
					changed, err := ApplySatelliteConfig(ctx, snapshots[index])
					require.NoError(t, err)
					assert.False(t, changed, "identical synchronization is idempotent")
				}
				// Stale status/cursor writers must preserve newly synchronized health.
				require.NoError(t, staleChannel.SaveChannelInfo())
				staleChannel.ChannelInfo.BalanceRouting = nil
				require.NoError(t, staleChannel.saveStatusStateWithDB(db))
				staleChannel.ChannelInfo.BalanceRouting = nil
				require.NoError(t, staleChannel.savePollingIndex())
				require.NoError(t, staleChannel.Update())
				channelBalanceRoutingCache.Delete(routingChannel.Id)
				assert.False(t, staleChannel.HasRelayKeyBalance(0))
				assert.False(t, staleChannel.HasRelayKeyBalance(2))
				require.NoError(t, db.First(&originalStored, routingChannel.Id).Error)
				assert.Equal(t, common.ChannelStatusManuallyDisabled, originalStored.ChannelInfo.MultiKeyStatusList[3])
				_, err = ApplySatelliteConfig(ctx, reordered)
				require.NoError(t, err)
				var changedChannel Channel
				require.NoError(t, db.First(&changedChannel, routingChannel.Id).Error)
				assert.Nil(t, changedChannel.ChannelInfo.BalanceRouting, "reordered credentials cannot inherit positional balances")
				assert.True(t, changedChannel.HasRelayKeyBalance(0))
				var count int64
				require.NoError(t, db.Model(&ChannelBalanceSample{}).Count(&count).Error)
				assert.Zero(t, count, "configuration sync must not create fake monitoring history")
			})
		})
	}
}
