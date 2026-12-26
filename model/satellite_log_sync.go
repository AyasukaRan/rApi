package model

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"slices"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/common"
	"github.com/go-sql-driver/mysql"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/tidwall/sjson"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

const SatelliteLogEventMaxBytes = 64 << 20
const SatelliteTraceBatchBytes = 8 << 20

// Keep enough SQL parameter slots for the next page of spool candidates.
const SatelliteTraceReservedIDLimit = 5 * 128

type traceDeliveryOrder uint8

const (
	traceFIFO traceDeliveryOrder = iota
	tracePriorityThenFiles
	tracePriorityThenFIFO
)

// This queue lives beside its source rows, including when LOG_SQL_DSN is separate.
// A committed source row must never be left without a durable delivery record.
type SatelliteLogOutbox struct {
	ID        int64  `json:"id" gorm:"primaryKey;index:idx_satellite_outbox_kind_id_created_at,priority:2;index:idx_satellite_outbox_kind_priority_id,priority:3"`
	Kind      string `json:"kind" gorm:"type:varchar(16);index:idx_satellite_outbox_kind_id_created_at,priority:1;index:idx_satellite_outbox_kind_priority_id,priority:1;index:idx_satellite_outbox_kind_source,priority:1"`
	SourceID  string `json:"source_id" gorm:"type:varchar(64);index:idx_satellite_outbox_kind_source,priority:2"`
	Payload   string `json:"payload" gorm:"type:text"`
	CreatedAt int64  `json:"created_at" gorm:"type:bigint;index:idx_satellite_outbox_kind_id_created_at,priority:3"`
	// Local scheduling only: 0 awaits trace classification, -1 was checked,
	// 1 delivers failures first, then 2 delivers low-cache exchanges.
	Priority int `json:"-" gorm:"default:0;index:idx_satellite_outbox_kind_priority_id,priority:2"`
}

type satelliteLogOutboxMySQL struct {
	SatelliteLogOutbox `gorm:"embedded"`
	Payload            string `gorm:"type:longtext"`
}

func (satelliteLogOutboxMySQL) TableName() string { return "satellite_log_outboxes" }

// Receipts and imported rows commit together. A sender can retry an uncertain
// response without duplicating a log, even after either process restarts.
type SatelliteLogReceipt struct {
	SourceNode  string `gorm:"type:varchar(64);primaryKey"`
	Kind        string `gorm:"type:varchar(16);primaryKey"`
	SourceID    string `gorm:"type:varchar(64);primaryKey"`
	PayloadHash string `gorm:"type:varchar(64)"`
	TargetID    int    `gorm:"type:bigint"`
	CreatedAt   int64  `gorm:"type:bigint"`
}

type SatelliteLogEvent struct {
	ID                   int64           `json:"id"`
	Kind                 string          `json:"kind"`
	SourceID             string          `json:"source_id"`
	Payload              json.RawMessage `json:"payload"`
	TracePayloadTemplate string          `json:"trace_payload_template,omitempty"`
}

type satelliteUsageLog struct {
	Log
	DailyQuotaRecorded    bool   `json:"daily_quota_recorded"`
	DailyQuotaOperationID string `json:"daily_quota_operation_id,omitempty"`
	DailyQuotaStartedAt   int64  `json:"daily_quota_started_at,omitempty"`
	DailyQuotaAction      string `json:"daily_quota_action,omitempty"`
}

// RequestTrace's public JSON deliberately hides storage and conversation fields.
// The node protocol must include them to preserve replay and conversation trees.
type satelliteTraceRecord struct {
	RequestTrace
	PayloadUserID             int     `json:"payload_user_id,omitempty"`
	BodyEncoding              string  `json:"body_encoding"`
	ConversationKey           string  `json:"conversation_key"`
	ConversationParentKey     string  `json:"conversation_parent_key"`
	ConversationTurnKey       string  `json:"conversation_turn_key"`
	ConversationParentTurnKey string  `json:"conversation_parent_turn_key"`
	ConversationAgent         string  `json:"conversation_agent"`
	ConversationUserId        int     `json:"conversation_user_id"`
	ConversationClient        *string `json:"conversation_client"`
	ConversationGreeting      bool    `json:"conversation_greeting"`
	ConversationTitle         string  `json:"conversation_title"`
	ConversationModel         string  `json:"conversation_model"`
}

func satelliteLogStore(db *gorm.DB) *gorm.DB {
	// SQL traces must not contain captured request bodies, headers or prompts.
	return db.Session(&gorm.Session{Logger: logger.Discard})
}

func MigrateSatelliteLogSync() error {
	if common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		if common.IsSatellite() {
			return errors.New("satellite log delivery requires a transactional log database")
		}
		return nil
	}
	if common.UsingLogDatabase(common.DatabaseTypeMySQL) {
		if err := LOG_DB.Table(LOG_DB.NamingStrategy.TableName("satellite_log_outboxes")).AutoMigrate(&satelliteLogOutboxMySQL{}); err != nil {
			return err
		}
		return LOG_DB.AutoMigrate(&SatelliteLogReceipt{}, &TraceReceiptPage{})
	}
	return LOG_DB.AutoMigrate(&SatelliteLogOutbox{}, &SatelliteLogReceipt{}, &TraceReceiptPage{})
}

func newSatelliteLogOutbox(kind, sourceID string, createdAt int64, value any) (*SatelliteLogOutbox, error) {
	payload, err := common.Marshal(value)
	if err != nil {
		return nil, errors.New("satellite log event encoding failed")
	}
	if len(payload) > SatelliteLogEventMaxBytes {
		return nil, errors.New("satellite log event exceeds the delivery limit")
	}
	if record, ok := value.(satelliteTraceRecord); ok && record.BodyEncoding == satelliteTraceSpoolEncoding {
		ref, err := parseSatelliteTraceSpoolRef(record.Body)
		if err != nil {
			return nil, err
		}
		encodedRef, err := common.Marshal(record.Body)
		if err != nil || int64(len(payload)-len(encodedRef))+ref.JSONSize > SatelliteLogEventMaxBytes {
			return nil, errors.New("satellite trace metadata exceeds the delivery limit")
		}
	}
	return &SatelliteLogOutbox{
		Kind: kind, SourceID: sourceID, Payload: string(payload), CreatedAt: createdAt,
	}, nil
}

func queueSatelliteLogEvent(tx *gorm.DB, kind, sourceID string, createdAt int64, value any) error {
	row, err := newSatelliteLogOutbox(kind, sourceID, createdAt, value)
	if err != nil {
		return err
	}
	return tx.Create(row).Error
}

func createSatelliteLog(log *Log) error {
	err := satelliteLogStore(LOG_DB).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(log).Error; err != nil {
			return err
		}
		return queueSatelliteLogEvent(tx, "log", strconv.Itoa(log.Id), log.CreatedAt, satelliteUsageLog{Log: *log, DailyQuotaRecorded: log.DailyQuotaRecorded, DailyQuotaOperationID: log.DailyQuotaOperationID, DailyQuotaStartedAt: log.DailyQuotaStartedAt, DailyQuotaAction: log.DailyQuotaAction})
	})
	if err != nil {
		return errors.New("satellite log persistence failed")
	}
	return nil
}

func createSatelliteTraces(traces []*RequestTrace) error {
	return createSatelliteTracesInDB(LOG_DB, traces)
}

func createSatelliteTracesInDB(db *gorm.DB, traces []*RequestTrace) error {
	err := satelliteLogStore(db).Transaction(func(tx *gorm.DB) error {
		if err := tx.Create(&traces).Error; err != nil {
			return err
		}
		// Keep the original receipt lock order. Only batch the outbox inserts,
		// counting escaped metadata separately from the source trace rows.
		const maxRows, maxBytes = 16, 256 << 10
		outbox := make([]*SatelliteLogOutbox, 0, min(len(traces), maxRows))
		queued := 0
		for _, trace := range traces {
			if err := linkSatelliteTraceSpool(tx, trace); err != nil {
				return err
			}
			record := satelliteTraceRecord{
				RequestTrace: *trace, BodyEncoding: trace.BodyEncoding,
				PayloadUserID:   trace.TracePayloadUserID,
				ConversationKey: trace.ConversationKey, ConversationParentKey: trace.ConversationParentKey,
				ConversationTurnKey: trace.ConversationTurnKey, ConversationParentTurnKey: trace.ConversationParentTurnKey,
				ConversationAgent: trace.ConversationAgent, ConversationUserId: trace.ConversationUserId,
				ConversationClient: trace.ConversationClient, ConversationGreeting: trace.ConversationGreeting,
				ConversationTitle: trace.ConversationTitle, ConversationModel: trace.ConversationModel,
			}
			row, err := newSatelliteLogOutbox("trace", strconv.Itoa(trace.Id), trace.CreatedAt, record)
			if err != nil {
				return err
			}
			if len(outbox) > 0 && (len(outbox) >= maxRows || len(row.Payload) > maxBytes-queued) {
				if err := tx.Create(&outbox).Error; err != nil {
					return err
				}
				clear(outbox)
				outbox = outbox[:0]
				queued = 0
			}
			outbox = append(outbox, row)
			queued += len(row.Payload)
		}
		return tx.Create(&outbox).Error
	})
	if err != nil {
		return errors.New("satellite trace persistence failed")
	}
	return nil
}

func createSatelliteTraceChunks(chunks []RequestTracePayloadChunk) error {
	return createSatelliteTraceChunksInDB(LOG_DB, chunks)
}

func createSatelliteTraceChunksInDB(db *gorm.DB, chunks []RequestTracePayloadChunk) error {
	err := satelliteLogStore(db).Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&chunks).Error; err != nil {
			return err
		}
		for _, chunk := range chunks {
			identity := requestTraceDigest([]byte(chunk.Owner + "/" + strconv.FormatInt(chunk.Bucket, 10) + "/" + chunk.Digest))
			if err := queueSatelliteLogEvent(tx, "trace_chunk", identity, chunk.Bucket, chunk); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return errors.New("satellite trace chunk persistence failed")
	}
	return nil
}

// A byte budget bounds each delivery, while one larger event remains deliverable.
// Read IDs first so pending large requests do not all enter memory at once.
func PendingSatelliteLogEvents(ctx context.Context, limit, maxBytes int, kinds ...string) ([]SatelliteLogEvent, error) {
	return pendingSatelliteLogEvents(ctx, limit, maxBytes, tracePriorityThenFiles, nil, nil, kinds...)
}

// Periodic FIFO delivery lets an older large trace use the full byte budget.
// Otherwise it may never fit beside a continuous stream of priority events.
func PendingSatelliteTraceEventsFIFO(ctx context.Context, limit, maxBytes int) ([]SatelliteLogEvent, error) {
	return pendingSatelliteLogEvents(ctx, limit, maxBytes, traceFIFO, nil, nil, "trace", "trace_chunk")
}

// A reservation never contains a sendable event with a local file reference.
// Only the encoder that owns it may expand the files, in delivery order.
type SatelliteTraceReservation struct {
	events []SatelliteLogEvent
	files  []traceSpoolInput
	IDs    []int64
	Bytes  int
}

type traceSpoolInput struct {
	index     int
	reference string
	expanded  int
}

func (r *SatelliteTraceReservation) Materialize(ctx context.Context) ([]SatelliteLogEvent, error) {
	events := slices.Clone(r.events)
	for _, file := range r.files {
		body, err := readSatelliteTraceSpool(ctx, file.reference)
		if err != nil {
			return nil, err
		}
		event := &events[file.index]
		// The small template is already canonical. Escape only the body once
		// with the same codec used when reserving space on the source node.
		encoded, err := common.Marshal(body)
		if err != nil {
			return nil, err
		}
		if len(encoded)+len(event.Payload)-2 > file.expanded {
			return nil, errors.New("satellite trace exceeds its reserved bytes")
		}
		payload, err := sjson.SetRawBytes(event.Payload, "body", encoded)
		if err != nil || len(payload) > file.expanded {
			return nil, errors.New("satellite trace exceeds its reserved bytes")
		}
		event.Payload = payload
	}
	return events, nil
}

// PendingSatelliteTraceBatch lets a single dispatcher prepare the next
// disjoint upload while earlier batches await their durable receipts. The
// exclusions are volatile: after a crash the entire outbox is eligible again.
func PendingSatelliteTraceBatch(ctx context.Context, maxBytes int, fifo bool, inFlight []int64) ([]SatelliteLogEvent, error) {
	reservation, err := ReserveSatelliteTraceBatch(ctx, maxBytes, fifo, inFlight)
	if err != nil {
		return nil, err
	}
	return reservation.Materialize(ctx)
}

func ReserveSatelliteTraceBatch(ctx context.Context, maxBytes int, fifo bool, inFlight []int64) (*SatelliteTraceReservation, error) {
	// Leave room for the 128 spool candidates even with SQLite's 999 binds.
	if len(inFlight) > SatelliteTraceReservedIDLimit {
		return nil, errors.New("too many satellite trace events in flight")
	}
	// The dedicated sender can have several batches in flight. Read related
	// legs in publication order at every budget so the encoder can deduplicate
	// their context locally, even before a prior remote receipt arrives.
	order := tracePriorityThenFIFO
	if fifo {
		order = traceFIFO
	}
	r := &SatelliteTraceReservation{}
	events, err := pendingSatelliteLogEvents(ctx, 128, maxBytes, order, inFlight, r, "trace", "trace_chunk")
	if err != nil {
		return nil, err
	}
	r.events = events
	for _, e := range events {
		r.IDs = append(r.IDs, e.ID)
	}
	return r, nil
}

func pendingSatelliteLogEvents(ctx context.Context, limit, maxBytes int, order traceDeliveryOrder, inFlight []int64, reservation *SatelliteTraceReservation, kinds ...string) ([]SatelliteLogEvent, error) {
	limit = min(max(limit, 1), 128)
	maxBytes = min(max(maxBytes, 1), SatelliteLogEventMaxBytes)
	query := satelliteLogStore(LOG_DB).WithContext(ctx).Model(&SatelliteLogOutbox{})
	for _, kind := range kinds {
		if kind != "log" && kind != "trace" && kind != "trace_chunk" && kind != "key_usage" {
			return nil, errors.New("unsupported satellite log event kind")
		}
	}
	if len(kinds) > 0 {
		query = query.Where("kind IN ?", kinds)
	}
	if len(inFlight) > 0 {
		query = query.Where("id NOT IN ?", inFlight)
	}
	var priorityIDs, spoolIDs, ids []int64
	keyUsageDelivery := len(kinds) == 1 && kinds[0] == "key_usage"
	traceDelivery := order != traceFIFO && len(kinds) == 2 && slices.Contains(kinds, "trace") && slices.Contains(kinds, "trace_chunk")
	if traceDelivery {
		if err := prioritizeSatelliteTraceEvents(ctx); err != nil {
			// Priority is an optimization, not a prerequisite for durable delivery.
			common.SysError("satellite trace classification failed; using FIFO: " + err.Error())
			traceDelivery = false
		}
	}
	if traceDelivery || keyUsageDelivery {
		priorityLimit := limit
		priorities := []int{1, 2}
		if keyUsageDelivery {
			priorityLimit = min(limit, 4)
			priorities = []int{1}
		}
		if err := query.Session(&gorm.Session{}).Where("priority IN ?", priorities).Order("priority, id").Limit(priorityLimit).Pluck("id", &priorityIDs).Error; err != nil {
			return nil, err
		}
		query = query.Where("priority NOT IN ?", priorities)
		if traceDelivery && order == tracePriorityThenFiles && limit >= 3 && satelliteTraceSpoolEnabled() {
			// Published file registrations bypass old inline previews without
			// reading bodies or casting the indexed outbox source identity.
			var targets []int
			spoolErr := satelliteLogStore(LOG_DB).WithContext(ctx).Model(&SatelliteLogReceipt{}).
				Where("source_node = ? AND kind = ? AND target_id > ?", common.SatelliteNodeID(), satelliteLocalSpoolKind, 0).
				Order("source_id").Limit(limit).Pluck("target_id", &targets).Error
			if spoolErr == nil && len(targets) > 0 {
				sources := make([]string, 0, len(targets))
				for _, target := range targets {
					sources = append(sources, strconv.Itoa(target))
				}
				spoolErr = query.Session(&gorm.Session{}).Where("kind = ? AND source_id IN ?", "trace", sources).
					Order("id").Limit(limit).Pluck("id", &spoolIDs).Error
			}
			if spoolErr != nil {
				common.SysError("satellite trace file scheduling failed; using ordinary trace order: " + spoolErr.Error())
				spoolIDs = nil
			}
			if len(spoolIDs) > 0 {
				query = query.Where("id NOT IN ?", spoolIDs)
			}
		}
	}
	ordinaryLimit := limit
	if keyUsageDelivery {
		ordinaryLimit = min(limit, 16)
	}
	if err := query.Order("id").Limit(ordinaryLimit).Pluck("id", &ids).Error; err != nil {
		return nil, err
	}
	events := make([]SatelliteLogEvent, 0, limit)
	size := 0
	canonicalBytes := 0
	wireEnabled := slices.Contains(kinds, "trace") && satelliteTraceWireBatchEnabled()
	attached := make(map[satelliteTraceWireChunkKey]bool)
	payloadLength := ""
	switch {
	case common.UsingLogDatabase(common.DatabaseTypeSQLite):
		payloadLength = "length(CAST(payload AS BLOB))"
	case common.UsingLogDatabase(common.DatabaseTypeMySQL), common.UsingLogDatabase(common.DatabaseTypePostgreSQL):
		payloadLength = "octet_length(payload)"
	}
	for group, candidates := range [][]int64{priorityIDs, spoolIDs, ids} {
		budget, count := maxBytes, limit
		if group == 0 && (len(spoolIDs) > 0 || len(ids) > 0) && limit > 1 {
			// Keep the ordinary eighth; split it between file-backed bodies
			// and FIFO when both are pending. Small limits retain an error slot.
			minimum := 1
			if len(spoolIDs) > 0 && len(ids) > 0 {
				minimum = 2
			}
			budget = max(1, budget-max(minimum, maxBytes/8))
			count -= max(minimum, limit/8)
		} else if group == 1 && len(ids) > 0 {
			budget = max(1, budget-max(1, maxBytes/16))
			count -= max(1, limit/16)
		}
		var prefetched map[int64]SatelliteLogOutbox
		for index, id := range candidates {
			if len(events) >= count {
				break
			}
			var row SatelliteLogOutbox
			if payloadLength != "" {
				if index%16 == 0 {
					// Bound prefetched JSON to 1 MiB; large bodies stay on the
					// single-row path and spool references expand only in order.
					prefetched = nil
					var rows []SatelliteLogOutbox
					if err := satelliteLogStore(LOG_DB).WithContext(ctx).Model(&SatelliteLogOutbox{}).
						Select("id, kind, source_id, CASE WHEN "+payloadLength+" <= ? THEN payload ELSE '' END AS payload", 64<<10).
						Where("id IN ?", candidates[index:min(index+16, len(candidates))]).Find(&rows).Error; err != nil {
						return nil, err
					}
					prefetched = make(map[int64]SatelliteLogOutbox, len(rows))
					for _, candidate := range rows {
						prefetched[candidate.ID] = candidate
					}
				}
				var found bool
				row, found = prefetched[id]
				if !found {
					continue
				}
			}
			// Empty payloads and unsupported log dialects retain the original
			// read and validation behavior, as do rows above the prefetch cap.
			if payloadLength == "" || row.Payload == "" {
				row = SatelliteLogOutbox{}
				if err := satelliteLogStore(LOG_DB).WithContext(ctx).First(&row, id).Error; err != nil {
					if errors.Is(err, gorm.ErrRecordNotFound) {
						continue
					}
					return nil, err
				}
			}
			payload := []byte(row.Payload)
			canonicalSize := len(payload)
			deliverySize := len(payload)
			traceTemplate := ""
			var deferred string
			if row.Kind == "trace" {
				var record satelliteTraceRecord
				if err := common.Unmarshal(payload, &record); err != nil {
					return nil, errors.New("invalid satellite trace delivery record")
				}
				if record.BodyEncoding == satelliteTraceSpoolEncoding {
					ref, err := parseSatelliteTraceSpoolRef(record.Body)
					if err != nil {
						return nil, err
					}
					encodedRef, err := common.Marshal(record.Body)
					if err != nil {
						return nil, err
					}
					if len(events) > 0 && ref.JSONSize > 0 {
						expanded := int64(len(payload)-len(encodedRef)) + ref.JSONSize
						if expanded > int64(SatelliteLogEventMaxBytes-canonicalBytes) || !wireEnabled && expanded > int64(budget-size) {
							break
						}
					}
					// Build the legacy receipt template while this is still a
					// small spool reference. Insert the verified body just once.
					payload, err = sjson.SetBytes(payload, "body_encoding", "")
					if err != nil {
						return nil, err
					}
					if !wireEnabled {
						template, err := sjson.SetBytes(payload, "body", "")
						if err != nil {
							return nil, err
						}
						if ref.Size > requestTraceResponseInlineBytes {
							traceTemplate = base64.StdEncoding.EncodeToString(template)
						}
						payload = template
					}
					if !wireEnabled && reservation != nil {
						payload, err = common.Marshal(common.RawMessage(payload))
						if err != nil {
							return nil, err
						}
						deferred = record.Body
						canonicalSize = len(payload) - 2 + int(ref.JSONSize)
						deliverySize = canonicalSize
					} else {
						body, err := readSatelliteTraceSpool(ctx, record.Body)
						if err != nil {
							return nil, err
						}
						payload, err = sjson.SetBytes(payload, "body", body)
						if err != nil {
							return nil, err
						}
						record.Body, record.BodyEncoding = body, ""
					}
				}
				if deferred == "" {
					// Only the wire size is needed for admission. The receiver still
					// validates both the canonical and the exact legacy receipt.
					canonical, err := common.Marshal(common.RawMessage(payload))
					if err != nil {
						return nil, err
					}
					canonicalSize = len(canonical)
					inlinePayload := payload
					if len(events) > 0 && canonicalSize > SatelliteLogEventMaxBytes-canonicalBytes {
						break
					}
					if wireEnabled {
						var err error
						payload, err = encodeSatelliteTraceWire(payload, record, attached)
						if err != nil {
							return nil, err
						}
						if len(events) > 0 && len(payload) > budget-size {
							break
						}
					}
					deliverySize = len(payload)
					if bytes.Equal(payload, inlinePayload) {
						deliverySize = canonicalSize
						if traceTemplate == "" && record.BodyEncoding == "" && len(record.Body) > requestTraceResponseInlineBytes {
							var err error
							traceTemplate, err = satelliteTraceInlineTemplate(payload, record.Body)
							if err != nil {
								return nil, err
							}
						}
					}
				}
			} else {
				if len(events) > 0 && len(payload) > SatelliteLogEventMaxBytes-canonicalBytes {
					break
				}
			}
			eventBytes := deliverySize + len(traceTemplate)
			if eventBytes > SatelliteLogEventMaxBytes {
				return nil, errors.New("satellite trace exceeds the delivery limit")
			}
			if len(events) > 0 && eventBytes > budget-size {
				break
			}
			if deferred != "" {
				reservation.files = append(reservation.files, traceSpoolInput{len(events), deferred, canonicalSize})
			}
			events = append(events, SatelliteLogEvent{ID: row.ID, Kind: row.Kind, SourceID: row.SourceID,
				Payload: json.RawMessage(payload), TracePayloadTemplate: traceTemplate})
			canonicalBytes += canonicalSize
			if wireEnabled && row.Kind == "trace" {
				var envelope satelliteTraceWireEnvelope
				if common.Unmarshal(payload, &envelope) == nil && envelope.Encoding == SatelliteTraceWireEncoding {
					for _, chunk := range envelope.Chunks {
						attached[satelliteTraceWireChunkKey{chunk.Owner, chunk.Bucket, chunk.Digest}] = true
					}
				}
			}
			size += eventBytes
		}
	}
	if reservation != nil {
		reservation.Bytes = size
	}
	return events, nil
}

// Classification runs only in the background trace sender. Inspect bounded
// metadata at both ends of the queue, including rows created by older versions.
func prioritizeSatelliteTraceEvents(ctx context.Context) error {
	db := satelliteLogStore(LOG_DB).WithContext(ctx)
	var candidates []SatelliteLogOutbox
	for _, order := range []string{"id ASC", "id DESC"} {
		var rows []SatelliteLogOutbox
		if err := db.Model(&SatelliteLogOutbox{}).Select("id, source_id").
			Where("kind = ? AND priority = ?", "trace", 0).Order(order).Limit(64).Find(&rows).Error; err != nil {
			return err
		}
		candidates = append(candidates, rows...)
	}
	if len(candidates) == 0 {
		return nil
	}
	var eventIDs []int64
	var sourceIDs []int
	for _, row := range candidates {
		eventIDs = append(eventIDs, row.ID)
		if id, err := strconv.Atoi(row.SourceID); err == nil && id > 0 {
			sourceIDs = append(sourceIDs, id)
		}
	}
	var traces []RequestTrace
	if len(sourceIDs) > 0 {
		if err := db.Select("id, trace_id, request_id").Where("id IN ?", sourceIDs).Find(&traces).Error; err != nil {
			return err
		}
	}
	traceIDs, requestIDs := make([]string, 0, len(traces)), make([]string, 0, len(traces))
	for _, trace := range traces {
		if trace.TraceId != "" && !slices.Contains(traceIDs, trace.TraceId) {
			traceIDs = append(traceIDs, trace.TraceId)
		}
		if trace.RequestId != "" && !slices.Contains(requestIDs, trace.RequestId) {
			requestIDs = append(requestIDs, trace.RequestId)
		}
	}
	var failedTraces, lowCacheTraces []string
	if len(traceIDs) > 0 {
		if err := db.Model(&RequestTrace{}).Where("trace_id IN ? AND status >= ?", traceIDs, 400).
			Distinct().Pluck("trace_id", &failedTraces).Error; err != nil {
			return err
		}
	}
	if len(requestIDs) > 0 {
		// Reuse the indexed log lookup and the model list's terminal outcome.
		// Bound optional cache metadata so large legacy bodies stay in the DB.
		var outcomes []struct {
			RequestID    string
			Result       string
			PromptTokens int
			Metadata     []byte
		}
		if err := db.Model(&Log{}).Table("?", clause.Table{Name: db.NamingStrategy.TableName("logs"), Alias: "logs"}).
			Select("logs.request_id, logs.prompt_tokens, "+logResultFilterSQL()+" AS result, CASE WHEN LENGTH(logs.other) <= 65536 THEN logs.other ELSE '' END AS metadata").
			Where("request_id IN ? AND type IN ?", requestIDs, []int{LogTypeConsume, LogTypeError}).Find(&outcomes).Error; err != nil {
			return err
		}
		failedRequests, lowCacheRequests := make(map[string]bool), make(map[string]bool)
		for _, outcome := range outcomes {
			if outcome.Result == "failure" {
				failedRequests[outcome.RequestID] = true
			} else if satelliteTraceLowCache(outcome.PromptTokens, outcome.Metadata) {
				lowCacheRequests[outcome.RequestID] = true
			}
		}
		for _, trace := range traces {
			if trace.TraceId == "" || slices.Contains(failedTraces, trace.TraceId) {
				continue
			}
			if failedRequests[trace.RequestId] {
				failedTraces = append(failedTraces, trace.TraceId)
			} else if lowCacheRequests[trace.RequestId] && !slices.Contains(lowCacheTraces, trace.TraceId) {
				lowCacheTraces = append(lowCacheTraces, trace.TraceId)
			}
		}
	}
	if err := promoteSatelliteTraces(db, failedTraces, 1); err != nil {
		return err
	}
	if err := promoteSatelliteTraces(db, lowCacheTraces, 2); err != nil {
		return err
	}
	return db.Model(&SatelliteLogOutbox{}).Where("id IN ? AND priority = ?", eventIDs, 0).Update("priority", -1).Error
}

func satelliteTraceLowCache(prompt int, other []byte) bool {
	var usage struct {
		Read     *int   `json:"cache_tokens"`
		Estimate string `json:"usage_estimate_scope"`
		Admin    struct {
			Local bool `json:"local_count_tokens"`
		} `json:"admin_info"`
	}
	if common.Unmarshal(other, &usage) != nil || usage.Read == nil || *usage.Read < 0 || usage.Estimate != "" || usage.Admin.Local {
		return false
	}
	// Match the log UI, including explicit input totals and cache-exclusive
	// Anthropic prompts. The cache price multiplier is not a hit rate.
	var rates Stat
	rates.addLogTokenRates(prompt, 0, other)
	total := rates.InputTpm + rates.CacheTpm
	return total >= 8192 && *usage.Read < total-*usage.Read
}

func promoteSatelliteTraces(db *gorm.DB, traceIDs []string, priority int) error {
	if len(traceIDs) == 0 {
		return nil
	}
	// Fetch all matching legs together. Never downgrade a failed exchange or
	// a shared chunk already needed by a higher-priority request.
	var legs []RequestTrace
	if err := db.Model(&RequestTrace{}).
		Select("id, body_encoding, CASE WHEN body_encoding = ? THEN body ELSE '' END AS body", requestTraceChunksEncoding).
		Where("trace_id IN ?", traceIDs).Find(&legs).Error; err != nil {
		return err
	}
	pendingLegs := make([]string, 0, len(legs))
	var chunks []string
	for _, leg := range legs {
		pendingLegs = append(pendingLegs, strconv.Itoa(leg.Id))
		if leg.BodyEncoding != requestTraceChunksEncoding {
			continue
		}
		var manifest requestTraceBodyManifest
		if err := common.UnmarshalJsonStr(leg.Body, &manifest); err != nil {
			return errors.New("invalid satellite trace manifest")
		}
		for _, digest := range manifest.Chunks {
			chunks = append(chunks, requestTraceDigest([]byte(manifest.Owner+"/"+strconv.FormatInt(manifest.Bucket, 10)+"/"+digest)))
		}
	}
	// Publish the priority only after all referenced pending chunks are promoted.
	for _, group := range []struct {
		kind    string
		sources []string
	}{{"trace_chunk", chunks}, {"trace", pendingLegs}} {
		for ids := range slices.Chunk(group.sources, 128) {
			if err := db.Model(&SatelliteLogOutbox{}).Where("kind = ? AND source_id IN ? AND (priority <= 0 OR priority > ?)", group.kind, ids, priority).
				Update("priority", priority).Error; err != nil {
				return err
			}
		}
	}
	return nil
}

func HasSatelliteModelLogBacklog(ctx context.Context) (bool, error) {
	var ids []int64
	err := satelliteLogStore(LOG_DB).WithContext(ctx).Model(&SatelliteLogOutbox{}).
		Where("kind = ?", "log").Order("id").Offset(64).Limit(1).Pluck("id", &ids).Error
	return len(ids) > 0, err
}

type SatelliteLogQueueState struct {
	Kind            string
	PendingCount    int64
	OldestPendingAt int64
}

var ErrSatelliteLogQueueUnavailable = errors.New("satellite log queue is unavailable")

// Queue telemetry reads aggregate metadata only, never request payloads.
func SatelliteLogQueueStates(ctx context.Context) ([]SatelliteLogQueueState, error) {
	// Startup synchronizes configuration before InitLogDB. Telemetry remains
	// unknown until that database exists; it must not block the first snapshot.
	if LOG_DB == nil {
		return nil, ErrSatelliteLogQueueUnavailable
	}
	var states []SatelliteLogQueueState
	err := satelliteLogStore(LOG_DB).WithContext(ctx).Model(&SatelliteLogOutbox{}).
		Select("kind, COUNT(*) AS pending_count, MIN(created_at) AS oldest_pending_at").
		Group("kind").Scan(&states).Error
	return states, err
}

// Binary payloads are referenced by their object-storage key, not embedded in
// the queue. Keep their source retention window until delivery is acknowledged.
func SatelliteTraceCleanupCutoff(ctx context.Context, cutoff int64) (int64, error) {
	if !common.IsSatellite() {
		return cutoff, nil
	}
	var oldest struct{ CreatedAt *int64 }
	if err := satelliteLogStore(LOG_DB).WithContext(ctx).Model(&SatelliteLogOutbox{}).
		Select("MIN(created_at) AS created_at").Scan(&oldest).Error; err != nil {
		return 0, errors.New("satellite trace retention state is unavailable")
	}
	if oldest.CreatedAt != nil {
		cutoff = min(cutoff, *oldest.CreatedAt)
	}
	return cutoff, nil
}

func AcknowledgeSatelliteLogEvents(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	if len(ids) > 128 {
		return errors.New("too many satellite log acknowledgements")
	}
	for _, id := range ids {
		if id <= 0 {
			return errors.New("invalid satellite log acknowledgement")
		}
	}
	db := satelliteLogStore(LOG_DB).WithContext(ctx)
	if !common.IsSatellite() {
		return db.Where("id IN ?", ids).Delete(&SatelliteLogOutbox{}).Error
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var rows []SatelliteLogOutbox
		if err := tx.Select("id, kind, source_id").Where("id IN ?", ids).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return nil
		}
		if err := queueAcknowledgedSatelliteLogCleanup(tx, rows); err != nil {
			return err
		}
		var traceIDs []int
		for _, row := range rows {
			if row.Kind != "trace" {
				continue
			}
			id, err := strconv.Atoi(row.SourceID)
			if err != nil || id <= 0 || strconv.Itoa(id) != row.SourceID {
				return errors.New("invalid satellite trace acknowledgement identity")
			}
			traceIDs = append(traceIDs, id)
		}
		if len(traceIDs) > 0 {
			if err := queueAcknowledgedSatelliteTraceSpoolCleanup(tx, traceIDs); err != nil {
				return err
			}
			// Retain failed legs for bounded expiry: later legs still need their
			// failure classification. Shared chunks and objects have separate retention.
			if err := tx.Where("id IN ? AND status < ?", traceIDs, 400).Delete(&RequestTrace{}).Error; err != nil {
				return err
			}
		}
		return tx.Where("id IN ?", ids).Delete(&SatelliteLogOutbox{}).Error
	})
}

// ImportSatelliteLogEvent never settles a user's quota. Accounting has its own
// idempotent protocol; this path only imports immutable observability records.
func ImportSatelliteLogEvent(ctx context.Context, sourceNode string, event SatelliteLogEvent) error {
	if event.Kind == "key_usage" {
		payload, err := DecodeKeyUsageArchiveEvent(event)
		if err != nil || strings.EqualFold(sourceNode, "primary") {
			return errors.New("invalid satellite key usage archive")
		}
		return ImportKeyUsageArchive(ctx, sourceNode, payload)
	}
	if common.IsSatellite() || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return errors.New("satellite log receiver requires a primary transactional log database")
	}
	if err := validateSatelliteLogEvent(sourceNode, event); err != nil {
		return err
	}
	var importedLog *Log
	var importedTrace *RequestTrace
	err := satelliteLogStore(LOG_DB).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		var err error
		importedLog, importedTrace, err = importSatelliteLogEventTx(tx, sourceNode, event)
		return err
	})
	if err != nil {
		return errors.New("satellite log import failed")
	}
	if importedLog != nil {
		if DB != LOG_DB {
			if err := satelliteLogStore(DB).WithContext(ctx).Transaction(func(tx *gorm.DB) error {
				return projectSatelliteLogQuota(tx, sourceNode, event.SourceID, importedLog)
			}); err != nil {
				return errors.New("satellite dashboard projection is pending")
			}
		}
		if err := QueueSub2APIBill(ctx, importedLog); err != nil {
			return errors.New("satellite upstream bill reconciliation is pending")
		}
		// Replayed deliveries can be completing a previously failed projection.
		// The live feed references this same row ID, so clients update it in place.
		usageLiveFeed.committed(importedLog)
	}
	if importedTrace != nil {
		NotifyRetryTraceLogs([]*RequestTrace{importedTrace})
	}
	return nil
}

func validateSatelliteLogEvent(sourceNode string, event SatelliteLogEvent) error {
	if sourceNode == "" || len(sourceNode) > 64 || strings.ContainsAny(sourceNode, "\x00\r\n") ||
		event.ID <= 0 || event.SourceID == "" || len(event.SourceID) > 64 || len(event.Payload) == 0 || len(event.Payload) > SatelliteLogEventMaxBytes {
		return errors.New("invalid satellite log event")
	}
	if event.Kind != "log" && event.Kind != "trace" && event.Kind != "trace_chunk" {
		return errors.New("unsupported satellite log event kind")
	}
	if len(event.TracePayloadTemplate) > SatelliteLogEventMaxBytes-len(event.Payload) ||
		event.TracePayloadTemplate != "" && event.Kind != "trace" {
		return errors.New("invalid satellite trace compatibility template")
	}
	return nil
}

type satelliteTraceImportBatch struct {
	traces   []*RequestTrace
	receipts []SatelliteLogReceipt
	rowBytes []int
}

// ImportSatelliteTraceEvents commits one bounded payload batch before any ACK
// or live notification. Model logs retain their independent accounting path.
func ImportSatelliteTraceEvents(ctx context.Context, sourceNode string, events []SatelliteLogEvent) error {
	if common.IsSatellite() || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return errors.New("satellite log receiver requires a primary transactional log database")
	}
	if len(events) > 128 {
		return errors.New("too many satellite trace events")
	}
	for _, event := range events {
		if event.Kind != "trace" && event.Kind != "trace_chunk" {
			return errors.New("unsupported satellite trace event kind")
		}
		if err := validateSatelliteLogEvent(sourceNode, event); err != nil {
			return err
		}
	}
	if len(events) == 0 {
		return nil
	}
	db := satelliteLogStore(LOG_DB).WithContext(ctx)
	for attempt := 0; ; attempt++ {
		batch := &satelliteTraceImportBatch{}
		err := db.Transaction(func(tx *gorm.DB) error {
			return batch.importTx(tx, sourceNode, events)
		})
		if err == nil {
			NotifyRetryTraceLogs(batch.traces)
			return nil
		}
		// Overlapping receipt claims or an older writer may still deadlock.
		// Only retry a confirmed rollback, once, with fresh IDs and chunk state.
		var pgErr *pgconn.PgError
		var myErr *mysql.MySQLError
		deadlock := errors.As(err, &pgErr) && pgErr.Code == "40P01" ||
			errors.As(err, &myErr) && myErr.Number == 1213
		if attempt != 0 || !deadlock || ctx.Err() != nil {
			return errors.New("satellite trace import failed")
		}
	}
}

func (batch *satelliteTraceImportBatch) importTx(tx *gorm.DB, sourceNode string, events []SatelliteLogEvent) error {
	wire := &satelliteTraceWireImport{pending: make(satelliteTraceChunkWrites)}
	for _, event := range events {
		_, _, err := importSatelliteLogEventWithWireTx(tx, sourceNode, event, wire, batch)
		if err != nil {
			return err
		}
	}
	if err := wire.pending.flush(tx); err != nil {
		return err
	}
	if len(batch.traces) == 0 {
		return nil
	}
	// Bound both SQL parameters and text size, leaving room for MySQL
	// escaping. One larger row remains deliverable as it was before batching.
	for start := 0; start < len(batch.traces); {
		end, size := start, 0
		for end < len(batch.traces) && end-start < 16 {
			if end > start && size+batch.rowBytes[end] > 1<<20 {
				break
			}
			size += batch.rowBytes[end]
			end++
		}
		rows := batch.traces[start:end]
		if err := tx.Create(&rows).Error; err != nil {
			return err
		}
		start = end
	}
	for i, trace := range batch.traces {
		batch.receipts[i].TargetID = trace.Id
	}
	// Claims already belong to this transaction. Preserve their hash and
	// timestamp; only attach the generated destination IDs in one statement.
	return tx.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "source_node"}, {Name: "kind"}, {Name: "source_id"}},
		DoUpdates: clause.AssignmentColumns([]string{"target_id"}),
	}).Create(&batch.receipts).Error
}

func importSatelliteLogEventTx(tx *gorm.DB, sourceNode string, event SatelliteLogEvent) (*Log, *RequestTrace, error) {
	if event.Kind == "log" {
		return importSatelliteLogEventWithWireTx(tx, sourceNode, event, &satelliteTraceWireImport{}, nil)
	}
	wire := &satelliteTraceWireImport{pending: make(satelliteTraceChunkWrites)}
	log, trace, err := importSatelliteLogEventWithWireTx(tx, sourceNode, event, wire, nil)
	if err != nil {
		return nil, nil, err
	}
	return log, trace, wire.pending.flush(tx)
}

func importSatelliteLogEventWithWireTx(tx *gorm.DB, sourceNode string, event SatelliteLogEvent, wire *satelliteTraceWireImport, batch *satelliteTraceImportBatch) (*Log, *RequestTrace, error) {
	var wireManifest *requestTraceBodyManifest
	legacyPayloadHash := ""
	if event.Kind == "trace" {
		payload, manifest, err := wire.normalize(tx, event.Payload)
		if err != nil {
			return nil, nil, err
		}
		legacyPayloadHash = requestTraceDigest(payload)
		canonical, err := canonicalSatelliteTracePayload(payload)
		if err != nil {
			return nil, nil, err
		}
		if event.TracePayloadTemplate != "" {
			if manifest != nil {
				return nil, nil, errors.New("unexpected satellite trace compatibility template")
			}
			legacyPayloadHash, err = satelliteTraceLegacyPayloadHash(canonical, event.TracePayloadTemplate)
			if err != nil {
				return nil, nil, err
			}
		}
		wire.payloadBytes += len(canonical) - len(payload)
		if wire.payloadBytes > SatelliteLogEventMaxBytes {
			return nil, nil, errors.New("satellite trace expanded batch exceeds limit")
		}
		event.Payload, wireManifest = canonical, manifest
	} else {
		wire.payloadBytes += len(event.Payload)
		if wire.payloadBytes > SatelliteLogEventMaxBytes {
			return nil, nil, errors.New("satellite trace expanded batch exceeds limit")
		}
	}
	digest := sha256.Sum256(event.Payload)
	receipt := SatelliteLogReceipt{SourceNode: sourceNode, Kind: event.Kind, SourceID: event.SourceID,
		PayloadHash: hex.EncodeToString(digest[:]), CreatedAt: common.GetTimestamp()}
	var importedLog *Log
	var importedTrace *RequestTrace
	claim := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt)
	if claim.Error != nil {
		return nil, nil, claim.Error
	}
	if claim.RowsAffected == 0 {
		var previous SatelliteLogReceipt
		if err := tx.Where("source_node = ? AND kind = ? AND source_id = ?", sourceNode, event.Kind, event.SourceID).First(&previous).Error; err != nil {
			return nil, nil, err
		}
		if previous.PayloadHash != receipt.PayloadHash && (event.Kind != "trace" || previous.PayloadHash != legacyPayloadHash) {
			return nil, nil, errors.New("satellite log event conflicts with a stored receipt")
		}
		if event.Kind == "log" {
			var row Log
			if err := tx.First(&row, previous.TargetID).Error; err != nil {
				// An acknowledged source may outlive the main node's retention.
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return importedLog, importedTrace, nil
				}
				return nil, nil, err
			}
			importedLog = &row
		}
		return importedLog, importedTrace, nil
	}
	if event.Kind == "trace" {
		if replay, err := archivedTraceReplay(tx, receipt, legacyPayloadHash); err != nil || replay {
			return nil, nil, err
		}
	}
	switch event.Kind {
	case "log":
		var record satelliteUsageLog
		if common.Unmarshal(event.Payload, &record) != nil || record.Id <= 0 || strconv.Itoa(record.Id) != event.SourceID || len(record.RequestId) > 64 || len(record.UpstreamRequestId) > 128 || record.CreatedAt <= 0 || record.UserId < 0 {
			return nil, nil, errors.New("invalid satellite log payload")
		}
		row := record.Log
		row.DailyQuotaRecorded = record.DailyQuotaRecorded
		row.DailyQuotaOperationID, row.DailyQuotaStartedAt, row.DailyQuotaAction = record.DailyQuotaOperationID, record.DailyQuotaStartedAt, record.DailyQuotaAction
		row.Id = 0
		ensureLogNodeName(&row, sourceNode)
		if err := tx.Create(&row).Error; err != nil {
			return nil, nil, err
		}
		receipt.TargetID, importedLog = row.Id, &row
	case "trace":
		var record satelliteTraceRecord
		if common.Unmarshal(event.Payload, &record) != nil || record.Id <= 0 || strconv.Itoa(record.Id) != event.SourceID || record.TraceId == "" || len(record.TraceId) > 64 || record.Seq < 0 || record.CreatedAt <= 0 || len(record.Body) > requestTraceBodyMaxBytes || record.BodySize < 0 || record.PayloadUserID < 0 {
			return nil, nil, errors.New("invalid satellite trace payload")
		}
		row := record.RequestTrace
		row.Id, row.BodyEncoding = 0, record.BodyEncoding
		row.ConversationKey, row.ConversationParentKey = record.ConversationKey, record.ConversationParentKey
		row.ConversationTurnKey, row.ConversationParentTurnKey = record.ConversationTurnKey, record.ConversationParentTurnKey
		row.ConversationAgent, row.ConversationUserId = record.ConversationAgent, record.ConversationUserId
		row.ConversationClient, row.ConversationGreeting = record.ConversationClient, record.ConversationGreeting
		row.ConversationTitle, row.ConversationModel = record.ConversationTitle, record.ConversationModel
		if row.BodyEncoding != "" && row.BodyEncoding != requestTraceChunksEncoding {
			return nil, nil, errors.New("unsupported satellite trace encoding")
		}
		if wireManifest != nil {
			manifest, err := common.Marshal(wireManifest)
			if err != nil {
				return nil, nil, err
			}
			row.Body, row.BodyEncoding = string(manifest), requestTraceChunksEncoding
		} else if row.BodyEncoding == "" {
			if err := stageRequestTraceBody(tx, &row, row.Body, record.PayloadUserID, wire.pending); err != nil {
				return nil, nil, err
			}
		}
		if batch != nil {
			// Include private conversation columns when sizing the SQL payload.
			record.RequestTrace, record.BodyEncoding = row, row.BodyEncoding
			storedPayload, err := common.Marshal(record)
			if err != nil {
				return nil, nil, err
			}
			batch.traces = append(batch.traces, &row)
			batch.receipts = append(batch.receipts, receipt)
			batch.rowBytes = append(batch.rowBytes, len(storedPayload))
			return nil, &row, nil
		}
		if err := tx.Create(&row).Error; err != nil {
			return nil, nil, err
		}
		receipt.TargetID, importedTrace = row.Id, &row
	case "trace_chunk":
		var row RequestTracePayloadChunk
		if common.Unmarshal(event.Payload, &row) != nil || row.Owner == "" || len(row.Owner) > 72 || row.Bucket < 0 || row.Bucket%requestTraceBucketSeconds != 0 || len(row.Digest) != 64 || row.Size <= 0 || row.Size > requestTraceChunkMaxBytes || len(row.Data) > 64<<10 {
			return nil, nil, errors.New("invalid satellite trace chunk payload")
		}
		identity := requestTraceDigest([]byte(row.Owner + "/" + strconv.FormatInt(row.Bucket, 10) + "/" + row.Digest))
		if identity != event.SourceID {
			return nil, nil, errors.New("invalid satellite trace chunk identity")
		}
		if err := wire.verify(row); err != nil {
			return nil, nil, err
		}
		// As with wire attachments, a later event can reference these verified
		// bytes. A conflicting damaged row must not survive a successful ACK.
		wire.pending.stage(row, true)
	}
	if importedLog != nil && DB == LOG_DB {
		if err := projectSatelliteLogQuota(tx, sourceNode, event.SourceID, importedLog); err != nil {
			return nil, nil, err
		}
	}
	// Chunks use their composite identity; their receipt already has target ID 0.
	if receipt.TargetID == 0 {
		return importedLog, importedTrace, nil
	}
	err := tx.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", sourceNode, event.Kind, event.SourceID).Update("target_id", receipt.TargetID).Error
	return importedLog, importedTrace, err
}

// The receipt is in the primary database with quota_data, so a separate LOG_DB
// cannot turn a retry into either missing statistics or a repeated increment.
func projectSatelliteLogQuota(tx *gorm.DB, sourceNode, sourceID string, log *Log) error {
	if log.Type != LogTypeConsume || !common.DataExportEnabled {
		return nil
	}
	if log.Quota < 0 || log.Quota > common.MaxQuota || log.PromptTokens < 0 || log.PromptTokens > common.MaxQuota || log.CompletionTokens < 0 || log.CompletionTokens > common.MaxQuota {
		return errors.New("invalid satellite usage quantities")
	}
	receipt := SatelliteLogReceipt{SourceNode: sourceNode, Kind: "quota", SourceID: sourceID, TargetID: log.Id, CreatedAt: common.GetTimestamp()}
	claim := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&receipt)
	if claim.Error != nil || claim.RowsAffected == 0 {
		return claim.Error
	}
	var metadata struct {
		CacheRead  int64  `json:"cache_tokens"`
		CacheWrite int64  `json:"cache_write_tokens"`
		ClientTool string `json:"client_tool"`
		RootInfo   struct {
			NodeName string `json:"node_name"`
		} `json:"root_info"`
	}
	_ = common.UnmarshalJsonStr(log.Other, &metadata)
	if metadata.CacheRead < 0 || metadata.CacheRead > int64(common.MaxQuota) || metadata.CacheWrite < 0 || metadata.CacheWrite > int64(common.MaxQuota) {
		return errors.New("invalid satellite cache quantities")
	}
	other := NewLogOther()
	other.SetPublic("client_tool", metadata.ClientTool)
	nodeName := metadata.RootInfo.NodeName
	if nodeName == "" {
		nodeName = sourceNode
	}
	row := QuotaData{UserID: log.UserId, Username: log.Username, ModelName: log.ModelName, CreatedAt: log.CreatedAt - log.CreatedAt%3600,
		UseGroup: log.Group, TokenID: log.TokenId, ChannelID: log.ChannelId, NodeName: nodeName, ClientTool: other.ClientTool()}
	identity, err := common.Marshal(row)
	if err != nil {
		return errors.New("satellite dashboard identity encoding failed")
	}
	bucket := SatelliteLogReceipt{SourceNode: sourceNode, Kind: "quota_bucket", SourceID: requestTraceDigest(identity), CreatedAt: common.GetTimestamp()}
	if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&bucket).Error; err != nil {
		return err
	}
	if err := lockForUpdate(tx).Where("source_node = ? AND kind = ? AND source_id = ?", sourceNode, bucket.Kind, bucket.SourceID).First(&bucket).Error; err != nil {
		return err
	}
	row.Count, row.Quota, row.TokenUsed = 1, log.Quota, log.PromptTokens+log.CompletionTokens
	row.CacheReadTokens, row.CacheCreationTokens = metadata.CacheRead, metadata.CacheWrite
	if bucket.TargetID == 0 {
		if err := tx.Create(&row).Error; err != nil {
			return err
		}
		return tx.Model(&SatelliteLogReceipt{}).Where("source_node = ? AND kind = ? AND source_id = ?", sourceNode, bucket.Kind, bucket.SourceID).Update("target_id", row.Id).Error
	}
	result := tx.Model(&QuotaData{}).Where("id = ?", bucket.TargetID).Updates(map[string]any{
		"count": gorm.Expr("count + ?", row.Count), "quota": gorm.Expr("quota + ?", row.Quota),
		"token_used":            gorm.Expr("token_used + ?", row.TokenUsed),
		"cache_read_tokens":     gorm.Expr("cache_read_tokens + ?", row.CacheReadTokens),
		"cache_creation_tokens": gorm.Expr("cache_creation_tokens + ?", row.CacheCreationTokens),
	})
	if result.Error != nil {
		return result.Error
	}
	if result.RowsAffected != 1 {
		return errors.New("satellite dashboard bucket is missing")
	}
	return nil
}
