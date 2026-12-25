package model

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	requestTraceChunksEncoding      = "chunks_v1"
	requestTraceInlineBytes         = 4 << 10
	requestTraceResponseInlineBytes = 32 << 10
	requestTraceChunkMinBytes       = 2 << 10
	requestTraceChunkMaxBytes       = 32 << 10
	requestTraceBodyMaxBytes        = 32 << 20
	requestTraceBucketSeconds       = int64(24 * 60 * 60)
	requestTraceChunkBatch          = 128
)

// Enable the new write format only on opted-in stores. Mixed-version readers
// can always resolve old days. The gateway does no schema checks per request.
var hourlyTraceDB atomic.Pointer[gorm.DB]

func detectHourlyTraceStorage(db *gorm.DB) {
	hourlyTraceDB.Store(nil)
	if db == nil || common.IsSatellite() || common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
		return
	}
	enabled := common.GetEnvOrDefaultBool("TRACE_ARCHIVE_HOURLY", false)
	if !enabled && common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		var provisioned bool
		if db.Raw("SELECT EXISTS (SELECT 1 FROM pg_class WHERE oid=to_regclass('request_trace_payload_chunks') AND relkind='p')").Scan(&provisioned).Error == nil {
			enabled = provisioned
		}
	}
	if enabled {
		hourlyTraceDB.Store(db)
	}
}

// Chunks are immutable and scoped to one user and UTC bucket. Every trace keeps
// its own complete manifest, so deleting an earlier conversation cannot break it.
type RequestTracePayloadChunk struct {
	Owner  string `gorm:"type:varchar(72);primaryKey"`
	Bucket int64  `gorm:"type:bigint;primaryKey;autoIncrement:false;index"`
	Digest string `gorm:"type:varchar(64);primaryKey"`
	Size   int
	Data   string `gorm:"type:text"`
}

type requestTraceBodyManifest struct {
	Owner  string   `json:"owner"`
	Bucket int64    `json:"bucket"`
	Size   int      `json:"size"`
	Digest string   `json:"digest"`
	Chunks []string `json:"chunks"`
}

// Gear hashing finds boundaries from content, letting an inserted message
// resynchronize with unchanged history instead of shifting every later chunk.
var requestTraceGear = func() [256]uint64 {
	var table [256]uint64
	for i := range table {
		value := uint64(i) + 0x9e3779b97f4a7c15
		value = (value ^ (value >> 30)) * 0xbf58476d1ce4e5b9
		value = (value ^ (value >> 27)) * 0x94d049bb133111eb
		table[i] = value ^ (value >> 31)
	}
	return table
}()

// Each checked-out compressor is private to one trace writer. Drop its output
// buffer on return so the pool retains only the compressor's reusable state.
var requestTraceCompressors = sync.Pool{New: func() any {
	writer, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return writer
}}

// StoreRequestTraceBody persists sanitized text before publishing its manifest.
// A failed insert leaves the caller's fallback body unchanged; orphaned chunks
// are reclaimed with their day bucket, without cross-node reference counting.
func StoreRequestTraceBody(trace *RequestTrace, body string, userID int) error {
	if trace != nil && common.IsSatellite() {
		trace.TracePayloadUserID = userID
		if satelliteTraceSpoolEnabled() {
			if len(body) > requestTraceBodyMaxBytes {
				return errors.New("request trace body exceeds the storage limit")
			}
			if len(body) > requestTraceInlineBytes {
				return storeSatelliteTraceBody(trace, body)
			}
			trace.Body, trace.BodyEncoding = body, ""
			return nil
		}
	}
	return storeRequestTraceBody(LOG_DB, trace, body, userID)
}

// Importers pass their transaction so chunks, trace metadata and delivery
// receipts commit together. The public writer uses the ordinary log database.
func storeRequestTraceBody(db *gorm.DB, trace *RequestTrace, body string, userID int) error {
	return stageRequestTraceBody(db, trace, body, userID, nil)
}

// An importing transaction holds back all its chunk inserts until every event
// has been checked. Ordinary writers still persist before publishing a manifest.
func stageRequestTraceBody(db *gorm.DB, trace *RequestTrace, body string, userID int, pending satelliteTraceChunkWrites) error {
	if trace == nil {
		return errors.New("request trace is nil")
	}
	if len(body) > requestTraceBodyMaxBytes {
		return errors.New("request trace body exceeds the storage limit")
	}
	// Short responses can be saved with the rest of the exchange in one write.
	// Keep the lower threshold for requests so repeated conversation history
	// still shares chunks across turns.
	inlineLimit := requestTraceInlineBytes
	if trace.Direction == TraceDirectionClientResponse || trace.Direction == TraceDirectionUpstreamResponse {
		inlineLimit = requestTraceResponseInlineBytes
	}
	if len(body) <= inlineLimit {
		trace.Body, trace.BodyEncoding = body, ""
		return nil
	}
	owner := "u:" + strconv.Itoa(userID)
	if userID <= 0 {
		if trace.TraceId == "" {
			return errors.New("request trace without a user requires a trace ID")
		}
		owner = "t:" + requestTraceDigest([]byte(trace.TraceId))
	}
	timestamp := max(trace.CreatedAt, time.Now().Unix())
	// Satellite wire envelopes and legacy chunks retain their original
	// daily identities. Only the primary's new material uses hour buckets.
	bucketSeconds := requestTraceBucketSeconds
	if LOG_DB != nil && hourlyTraceDB.Load() == LOG_DB && !common.IsSatellite() {
		bucketSeconds = tracearchive.Hour
	}
	manifest := requestTraceBodyManifest{
		Owner: owner, Bucket: timestamp / bucketSeconds * bucketSeconds,
		Size: len(body), Digest: requestTraceDigest([]byte(body)),
	}
	chunks := make(map[string]string)
	var rolling uint64
	start := 0
	for i := range len(body) {
		rolling = (rolling << 1) + requestTraceGear[body[i]]
		size := i + 1 - start
		if i+1 != len(body) && size < requestTraceChunkMaxBytes && (size < requestTraceChunkMinBytes || rolling&8191 != 0) {
			continue
		}
		chunk := body[start : i+1]
		digest := requestTraceDigest([]byte(chunk))
		manifest.Chunks = append(manifest.Chunks, digest)
		chunks[digest] = chunk
		start, rolling = i+1, 0
	}
	digests := make([]string, 0, len(chunks))
	for digest := range chunks {
		if _, staged := pending[satelliteTraceWireChunkKey{owner, manifest.Bucket, digest}]; staged {
			delete(chunks, digest)
			continue
		}
		digests = append(digests, digest)
	}
	// Concurrent writers acquire unique-key locks in the same order.
	slices.Sort(digests)
	for start := 0; start < len(digests); start += requestTraceChunkBatch {
		batch := digests[start:min(start+requestTraceChunkBatch, len(digests))]
		var existing []string
		if err := db.Model(&RequestTracePayloadChunk{}).
			Where("owner = ? AND bucket = ? AND digest IN ?", owner, manifest.Bucket, batch).
			Pluck("digest", &existing).Error; err != nil {
			return err
		}
		for _, digest := range existing {
			delete(chunks, digest)
		}
	}
	// Each compressed/base64 chunk stays below MySQL's 64 KiB TEXT limit.
	if len(chunks) > 0 {
		var compressed bytes.Buffer
		writer := requestTraceCompressors.Get().(*gzip.Writer)
		defer func() {
			writer.Reset(io.Discard)
			requestTraceCompressors.Put(writer)
		}()
		var missing []RequestTracePayloadChunk
		if pending == nil {
			missing = make([]RequestTracePayloadChunk, 0, len(chunks))
		}
		for _, digest := range digests {
			chunk, ok := chunks[digest]
			if !ok {
				continue
			}
			compressed.Reset()
			writer.Reset(&compressed)
			if _, err := io.WriteString(writer, chunk); err != nil {
				return err
			}
			if err := writer.Close(); err != nil {
				return err
			}
			row := RequestTracePayloadChunk{
				Owner: owner, Bucket: manifest.Bucket, Digest: digest, Size: len(chunk),
				Data: base64.StdEncoding.EncodeToString(compressed.Bytes()),
			}
			if pending != nil {
				pending.stage(row, false)
				continue
			}
			missing = append(missing, row)
		}
		query := db
		if !common.UsingLogDatabase(common.DatabaseTypeClickHouse) {
			query = query.Clauses(clause.OnConflict{DoNothing: true})
		}
		// Keep each batch below MySQL's default 4 MiB packet limit. ClickHouse
		// duplicates are harmless immutable rows until ReplacingMergeTree merges.
		for start := 0; start < len(missing); start += 32 {
			batch := missing[start:min(start+32, len(missing))]
			if common.IsSatellite() {
				if err := createSatelliteTraceChunksInDB(db, batch); err != nil {
					return err
				}
			} else if err := query.Create(&batch).Error; err != nil {
				return err
			}
		}
	}
	encoded, err := common.Marshal(manifest)
	if err != nil {
		return err
	}
	trace.Body, trace.BodyEncoding = string(encoded), requestTraceChunksEncoding
	return nil
}

func requestTraceDigest(body []byte) string {
	digest := sha256.Sum256(body)
	return hex.EncodeToString(digest[:])
}

func materializeRequestTraceBody(ctx context.Context, trace *RequestTrace) error {
	if trace.BodyEncoding == archivedDetail || trace.BodyEncoding == archivedEmpty {
		original, err := trace.archiveDetail(ctx)
		if err != nil {
			return err
		}
		trace.Headers, trace.Body, trace.BodyEncoding = original.Headers, original.Body, original.Encoding
	}
	if trace.BodyEncoding == satelliteTraceSpoolEncoding {
		body, err := readSatelliteTraceSpool(ctx, trace.Body)
		if err != nil {
			return err
		}
		trace.Body = body
		return nil
	}
	if trace.BodyEncoding == "" {
		return nil
	}
	if trace.BodyEncoding == tracearchive.InlineEncoding {
		ref, err := tracearchive.NewReference(tracearchive.LegScope(trace.TraceId, trace.Seq, trace.Id), trace.Body)
		if err != nil {
			return err
		}
		day := trace.CreatedAt / requestTraceBucketSeconds * requestTraceBucketSeconds
		raw, err := tracearchive.Fetch(ctx, day, []tracearchive.Reference{ref}, requestTraceBodyMaxBytes)
		if err != nil {
			return err
		}
		trace.Body = string(raw[0])
		return nil
	}
	if trace.BodyEncoding != requestTraceChunksEncoding {
		return fmt.Errorf("unsupported request trace body encoding %q", trace.BodyEncoding)
	}
	var manifest requestTraceBodyManifest
	if err := common.UnmarshalJsonStr(trace.Body, &manifest); err != nil {
		return fmt.Errorf("invalid request trace body manifest: %w", err)
	}
	if manifest.Owner == "" || len(manifest.Owner) > 72 || manifest.Bucket < 0 || manifest.Bucket%tracearchive.Hour != 0 ||
		manifest.Size <= 0 || manifest.Size > requestTraceBodyMaxBytes || len(manifest.Digest) != 64 ||
		len(manifest.Chunks) == 0 || len(manifest.Chunks) > requestTraceBodyMaxBytes/requestTraceChunkMinBytes+1 {
		return errors.New("invalid request trace body manifest")
	}
	chunks := make(map[string]string)
	digests := make([]string, 0, len(manifest.Chunks))
	for _, digest := range manifest.Chunks {
		if len(digest) != 64 {
			return errors.New("invalid request trace chunk digest")
		}
		if _, seen := chunks[digest]; !seen {
			digests = append(digests, digest)
			chunks[digest] = ""
		}
	}
	for start := 0; start < len(digests); start += requestTraceChunkBatch {
		batch := digests[start:min(start+requestTraceChunkBatch, len(digests))]
		stored, err := loadTracePayloadChunks(ctx, manifest.Owner, manifest.Bucket, batch)
		if err != nil {
			return err
		}
		for _, chunk := range stored {
			if err := ctx.Err(); err != nil {
				return err
			}
			if chunk.Size <= 0 || chunk.Size > requestTraceChunkMaxBytes || len(chunk.Data) > 64<<10 {
				return errors.New("invalid request trace chunk size")
			}
			compressed, err := base64.StdEncoding.DecodeString(chunk.Data)
			if err != nil {
				return fmt.Errorf("invalid request trace chunk encoding: %w", err)
			}
			reader, err := gzip.NewReader(bytes.NewReader(compressed))
			if err != nil {
				return fmt.Errorf("invalid request trace chunk compression: %w", err)
			}
			body, readErr := io.ReadAll(io.LimitReader(reader, requestTraceChunkMaxBytes+1))
			closeErr := reader.Close()
			if readErr != nil || closeErr != nil || len(body) != chunk.Size || requestTraceDigest(body) != chunk.Digest {
				return errors.New("request trace chunk integrity check failed")
			}
			chunks[chunk.Digest] = string(body)
		}
	}
	// An archived day can also have late arrivals still in the hot table.
	// Resolve only absent chunks and preserve complete-body integrity checks.
	var missing []tracearchive.Reference
	for _, digest := range digests {
		if chunks[digest] != "" {
			continue
		}
		if common.IsSatellite() {
			return errors.New("request trace chunk is missing")
		}
		ref, err := tracearchive.NewReference(manifest.Owner, digest)
		if err != nil {
			return err
		}
		missing = append(missing, ref)
	}
	if len(missing) > 0 {
		data, err := tracearchive.Fetch(ctx, manifest.Bucket, missing, manifest.Size)
		if err != nil {
			return fmt.Errorf("request trace chunk is missing: %w", err)
		}
		for i, ref := range missing {
			if len(data[i]) > requestTraceChunkMaxBytes {
				return errors.New("invalid archived request trace chunk size")
			}
			chunks[hex.EncodeToString(ref[32:])] = string(data[i])
		}
	}
	var body strings.Builder
	body.Grow(manifest.Size)
	for _, digest := range manifest.Chunks {
		chunk := chunks[digest]
		if chunk == "" {
			return errors.New("request trace chunk is missing")
		}
		if len(chunk) > manifest.Size-body.Len() {
			return errors.New("request trace body length check failed")
		}
		body.WriteString(chunk)
	}
	if body.Len() != manifest.Size || requestTraceDigest([]byte(body.String())) != manifest.Digest {
		return errors.New("request trace body integrity check failed")
	}
	trace.Body = body.String()
	return nil
}

// PostgreSQL can turn a digest IN list into a filter over the owner's entire
// hour, especially just after archived chunks have been retired. Probe the
// complete unique key per digest in one round trip. Missing chunks still go
// through the normal archive and whole-body integrity checks.
func loadTracePayloadChunks(ctx context.Context, owner string, bucket int64, digests []string) ([]RequestTracePayloadChunk, error) {
	var stored []RequestTracePayloadChunk
	db := LOG_DB.WithContext(ctx)
	query := db.Model(&RequestTracePayloadChunk{}).Where("owner = ? AND bucket = ?", owner, bucket)
	if len(digests) < 2 || !common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
		err := query.Where("digest IN ?", digests).Find(&stored).Error
		return stored, err
	}
	keys := clause.Expr{SQL: "ARRAY[?]::text[]", Vars: []any{digests}, WithoutParentheses: true}
	hit := query.Where("digest = wanted.chunk_digest").Limit(1)
	err := LOG_DB.WithContext(ctx).Raw(`SELECT hit.* FROM unnest(?) AS wanted(chunk_digest)
		CROSS JOIN LATERAL (?) AS hit`, keys, hit).Scan(&stored).Error
	return stored, err
}
