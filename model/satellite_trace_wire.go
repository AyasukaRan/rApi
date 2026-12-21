package model

import (
	"bytes"
	"cmp"
	"compress/gzip"
	"encoding/base64"
	"errors"
	"io"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/tidwall/sjson"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Old primaries reject this body_encoding rather than acknowledging a manifest
// whose attachments they do not understand. New receipts hash the enclosing
// JSON codec's inline representation; verified old exact hashes remain valid.
const SatelliteTraceWireEncoding = "chunks_wire_v1"

const satelliteTraceWireCacheLimit = 32768

// Match the codec's RawMessage handling in the enclosing synchronization
// request, including escaping and whitespace, without rebuilding trace fields.
func canonicalSatelliteTracePayload(payload []byte) ([]byte, error) {
	encoded, err := common.Marshal(SatelliteLogEvent{Payload: payload})
	if err != nil {
		return nil, err
	}
	var event SatelliteLogEvent
	if err := common.Unmarshal(encoded, &event); err != nil {
		return nil, err
	}
	return event.Payload, nil
}

// Old wire receipts hashed the original exact JSON. Keep its body-free template
// when falling back to inline, whose enclosing JSON may normalize those bytes.
func satelliteTraceInlineTemplate(payload []byte, body string) (string, error) {
	template, err := sjson.SetBytes(payload, "body", "")
	if err != nil {
		return "", err
	}
	restored, err := sjson.SetBytes(template, "body", body)
	if err != nil {
		return "", err
	}
	if !bytes.Equal(restored, payload) {
		return "", nil // This representation could never have produced a wire receipt.
	}
	if len(template) > SatelliteLogEventMaxBytes {
		return "", errors.New("satellite trace compatibility template exceeds limit")
	}
	return base64.StdEncoding.EncodeToString(template), nil
}

func satelliteTraceLegacyPayloadHash(payload []byte, encodedTemplate string) (string, error) {
	if len(encodedTemplate) > SatelliteLogEventMaxBytes {
		return "", errors.New("satellite trace compatibility template exceeds limit")
	}
	template, err := base64.StdEncoding.DecodeString(encodedTemplate)
	if err != nil {
		return "", errors.New("invalid satellite trace compatibility template")
	}
	var record, fields struct {
		Body         *string `json:"body"`
		BodyEncoding string  `json:"body_encoding"`
	}
	if common.Unmarshal(payload, &record) != nil || record.Body == nil || record.BodyEncoding != "" ||
		common.Unmarshal(template, &fields) != nil || fields.Body == nil || *fields.Body != "" || fields.BodyEncoding != "" {
		return "", errors.New("invalid satellite trace compatibility template")
	}
	original, err := sjson.SetBytes(template, "body", *record.Body)
	if err != nil || len(original) > SatelliteLogEventMaxBytes {
		return "", errors.New("invalid satellite trace compatibility payload")
	}
	canonical, err := canonicalSatelliteTracePayload(original)
	if err != nil || !bytes.Equal(canonical, payload) {
		return "", errors.New("satellite trace compatibility payload mismatch")
	}
	return requestTraceDigest(original), nil
}

type satelliteTraceWireEnvelope struct {
	Encoding      string                     `json:"body_encoding"`
	Template      string                     `json:"template"`
	PayloadDigest string                     `json:"payload_digest"`
	PayloadSize   int                        `json:"payload_size"`
	Manifest      requestTraceBodyManifest   `json:"manifest"`
	Chunks        []RequestTracePayloadChunk `json:"chunks"`
}

type satelliteTraceWireChunkKey struct {
	Owner  string
	Bucket int64
	Digest string
}

var satelliteTraceWireCache = struct {
	sync.Mutex
	enabled    bool
	inlineOnce bool
	known      map[satelliteTraceWireChunkKey]bool
	order      []satelliteTraceWireChunkKey
	next       int
}{}

func SetSatelliteTraceWireCapability(value string) {
	satelliteTraceWireCache.Lock()
	defer satelliteTraceWireCache.Unlock()
	satelliteTraceWireCache.enabled = value == SatelliteTraceWireEncoding
	if !satelliteTraceWireCache.enabled {
		satelliteTraceWireCache.known = nil
		satelliteTraceWireCache.order = nil
		satelliteTraceWireCache.next = 0
	}
}

// A rejected wire batch retries inline once; a later successful capability
// exchange can then resume with a cold cache. Missing chunks never get ACKed.
func ResetSatelliteTraceWireCache() {
	satelliteTraceWireCache.Lock()
	defer satelliteTraceWireCache.Unlock()
	satelliteTraceWireCache.known = nil
	satelliteTraceWireCache.order = nil
	satelliteTraceWireCache.next = 0
	satelliteTraceWireCache.inlineOnce = true
}

func satelliteTraceWireBatchEnabled() bool {
	satelliteTraceWireCache.Lock()
	defer satelliteTraceWireCache.Unlock()
	if satelliteTraceWireCache.inlineOnce {
		satelliteTraceWireCache.inlineOnce = false
		return false
	}
	return satelliteTraceWireCache.enabled
}

// Call only after authenticated, exact-ID ACK validation. No body or chunk data
// is retained on the satellite; this bounded cache remembers confirmed keys.
func AcknowledgeSatelliteTraceWire(events []SatelliteLogEvent, ids []int64) {
	acknowledged := make(map[int64]bool, len(ids))
	for _, id := range ids {
		acknowledged[id] = true
	}
	satelliteTraceWireCache.Lock()
	defer satelliteTraceWireCache.Unlock()
	if !satelliteTraceWireCache.enabled {
		return
	}
	if satelliteTraceWireCache.known == nil {
		satelliteTraceWireCache.known = make(map[satelliteTraceWireChunkKey]bool)
	}
	for _, event := range events {
		if event.Kind != "trace" || !acknowledged[event.ID] {
			continue
		}
		var envelope satelliteTraceWireEnvelope
		if common.Unmarshal(event.Payload, &envelope) != nil || envelope.Encoding != SatelliteTraceWireEncoding {
			continue
		}
		for _, digest := range envelope.Manifest.Chunks {
			key := satelliteTraceWireChunkKey{envelope.Manifest.Owner, envelope.Manifest.Bucket, digest}
			if satelliteTraceWireCache.known[key] {
				continue
			}
			if len(satelliteTraceWireCache.order) < satelliteTraceWireCacheLimit {
				satelliteTraceWireCache.order = append(satelliteTraceWireCache.order, key)
			} else {
				delete(satelliteTraceWireCache.known, satelliteTraceWireCache.order[satelliteTraceWireCache.next])
				satelliteTraceWireCache.order[satelliteTraceWireCache.next] = key
				satelliteTraceWireCache.next = (satelliteTraceWireCache.next + 1) % satelliteTraceWireCacheLimit
			}
			satelliteTraceWireCache.known[key] = true
		}
	}
}

func encodeSatelliteTraceWire(payload []byte, record satelliteTraceRecord, attached map[satelliteTraceWireChunkKey]bool) ([]byte, error) {
	if record.BodyEncoding != "" || len(record.Body) <= requestTraceResponseInlineBytes {
		return payload, nil
	}
	if len(record.Body) > requestTraceBodyMaxBytes || record.PayloadUserID < 0 {
		return nil, errors.New("invalid satellite trace wire body")
	}
	template, err := sjson.SetBytes(payload, "body", "")
	if err != nil {
		return nil, err
	}
	// Archived inline JSON may use a different string escaping convention. It
	// remains deliverable inline rather than changing an existing receipt hash.
	restored, err := sjson.SetBytes(template, "body", record.Body)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(restored, payload) {
		return payload, nil
	}
	owner := "u:" + strconv.Itoa(record.PayloadUserID)
	if record.PayloadUserID == 0 {
		owner = "t:" + requestTraceDigest([]byte(record.TraceId))
	}
	manifest := requestTraceBodyManifest{
		Owner: owner, Bucket: max(record.CreatedAt, time.Now().Unix()) / requestTraceBucketSeconds * requestTraceBucketSeconds,
		Size: len(record.Body), Digest: requestTraceDigest([]byte(record.Body)),
	}
	chunks := make(map[string]string)
	var rolling uint64
	start := 0
	for i := range len(record.Body) {
		rolling = (rolling << 1) + requestTraceGear[record.Body[i]]
		size := i + 1 - start
		if i+1 != len(record.Body) && size < requestTraceChunkMaxBytes && (size < requestTraceChunkMinBytes || rolling&8191 != 0) {
			continue
		}
		chunk := record.Body[start : i+1]
		digest := requestTraceDigest([]byte(chunk))
		manifest.Chunks = append(manifest.Chunks, digest)
		chunks[digest] = chunk
		start, rolling = i+1, 0
	}
	envelope := satelliteTraceWireEnvelope{Encoding: SatelliteTraceWireEncoding,
		Template: base64.StdEncoding.EncodeToString(template), PayloadDigest: requestTraceDigest(payload),
		PayloadSize: len(payload), Manifest: manifest}
	digests := make([]string, 0, len(chunks))
	for digest := range chunks {
		digests = append(digests, digest)
	}
	slices.Sort(digests)
	var compressed bytes.Buffer
	writer := requestTraceCompressors.Get().(*gzip.Writer)
	defer func() { writer.Reset(io.Discard); requestTraceCompressors.Put(writer) }()
	for _, digest := range digests {
		satelliteTraceWireCache.Lock()
		key := satelliteTraceWireChunkKey{owner, manifest.Bucket, digest}
		known := satelliteTraceWireCache.known[key]
		satelliteTraceWireCache.Unlock()
		if known || attached[key] {
			continue
		}
		compressed.Reset()
		writer.Reset(&compressed)
		if _, err := io.WriteString(writer, chunks[digest]); err != nil {
			return nil, err
		}
		if err := writer.Close(); err != nil {
			return nil, err
		}
		envelope.Chunks = append(envelope.Chunks, RequestTracePayloadChunk{Owner: owner, Bucket: manifest.Bucket,
			Digest: digest, Size: len(chunks[digest]), Data: base64.StdEncoding.EncodeToString(compressed.Bytes())})
	}
	wire, err := common.Marshal(envelope)
	if err != nil {
		return nil, err
	}
	if len(wire) >= len(payload) {
		return payload, nil
	}
	return wire, nil
}

// Transactions may receive the same chunks in opposite event order. All
// formats must acquire their unique-key locks in one order across the entire
// transaction, including repairs for an already acknowledged wire event.
type satelliteTraceChunkWrite struct {
	row    RequestTracePayloadChunk
	repair bool
}

type satelliteTraceChunkWrites map[satelliteTraceWireChunkKey]satelliteTraceChunkWrite

func (pending satelliteTraceChunkWrites) stage(row RequestTracePayloadChunk, repair bool) {
	key := satelliteTraceWireChunkKey{row.Owner, row.Bucket, row.Digest}
	if !pending[key].repair {
		pending[key] = satelliteTraceChunkWrite{row, repair}
	}
}

func (pending satelliteTraceChunkWrites) flush(tx *gorm.DB) error {
	if len(pending) == 0 {
		return nil
	}
	keys := slices.SortedFunc(maps.Keys(pending), func(a, b satelliteTraceWireChunkKey) int {
		return cmp.Or(cmp.Compare(a.Owner, b.Owner), cmp.Compare(a.Bucket, b.Bucket), cmp.Compare(a.Digest, b.Digest))
	})
	for len(keys) > 0 {
		repair := pending[keys[0]].repair
		// Keep statements below the MySQL packet limit. Splitting by conflict
		// policy is safe only for consecutive keys in the sorted sequence.
		rows := make([]RequestTracePayloadChunk, 0, min(32, len(keys)))
		for len(rows) < cap(rows) {
			item := pending[keys[len(rows)]]
			if item.repair != repair {
				break
			}
			rows = append(rows, item.row)
		}
		conflict := clause.OnConflict{DoNothing: true}
		if repair {
			conflict = clause.OnConflict{
				Columns:   []clause.Column{{Name: "owner"}, {Name: "bucket"}, {Name: "digest"}},
				DoUpdates: clause.AssignmentColumns([]string{"size", "data"}),
			}
		}
		if err := tx.Clauses(conflict).Create(&rows).Error; err != nil {
			return err
		}
		keys = keys[len(rows):]
	}
	return nil
}

// Only this transaction's verified chunks are reused. A process-wide receiver
// cache could outlive database retention or a rollback and ACK missing data.
type satelliteTraceWireImport struct {
	chunks       map[satelliteTraceWireChunkKey]string
	pending      satelliteTraceChunkWrites
	decodedBytes int
	payloadBytes int
}

func (state *satelliteTraceWireImport) normalize(tx *gorm.DB, payload []byte) ([]byte, *requestTraceBodyManifest, error) {
	var envelope satelliteTraceWireEnvelope
	if err := common.Unmarshal(payload, &envelope); err != nil {
		return nil, nil, errors.New("invalid satellite trace wire payload")
	}
	if envelope.Encoding != SatelliteTraceWireEncoding {
		state.payloadBytes += len(payload)
		if state.payloadBytes > SatelliteLogEventMaxBytes {
			return nil, nil, errors.New("satellite trace expanded batch exceeds limit")
		}
		return payload, nil, nil
	}
	m := envelope.Manifest
	if envelope.PayloadSize <= 0 || envelope.PayloadSize > SatelliteLogEventMaxBytes-state.payloadBytes ||
		!satelliteTraceSpoolValidID(envelope.PayloadDigest) || m.Owner == "" || len(m.Owner) > 72 || m.Bucket < 0 || m.Bucket%requestTraceBucketSeconds != 0 ||
		m.Size <= 0 || m.Size > requestTraceBodyMaxBytes || !satelliteTraceSpoolValidID(m.Digest) ||
		len(m.Chunks) == 0 || len(m.Chunks) > requestTraceBodyMaxBytes/requestTraceChunkMinBytes+1 || len(envelope.Chunks) > len(m.Chunks) {
		return nil, nil, errors.New("invalid satellite trace wire manifest")
	}
	template, err := base64.StdEncoding.DecodeString(envelope.Template)
	if err != nil || len(template) > envelope.PayloadSize {
		return nil, nil, errors.New("invalid satellite trace wire template")
	}
	var record satelliteTraceRecord
	if common.Unmarshal(template, &record) != nil || record.Body != "" || record.BodyEncoding != "" || record.PayloadUserID < 0 || record.TraceId == "" || len(record.TraceId) > 64 {
		return nil, nil, errors.New("invalid satellite trace wire template")
	}
	owner := "u:" + strconv.Itoa(record.PayloadUserID)
	if record.PayloadUserID == 0 {
		owner = "t:" + requestTraceDigest([]byte(record.TraceId))
	}
	if m.Owner != owner {
		return nil, nil, errors.New("satellite trace wire owner mismatch")
	}
	wanted := make(map[string]bool, len(m.Chunks))
	for _, digest := range m.Chunks {
		if !satelliteTraceSpoolValidID(digest) {
			return nil, nil, errors.New("invalid satellite trace wire chunk digest")
		}
		wanted[digest] = true
	}
	seen := make(map[string]bool, len(envelope.Chunks))
	for _, chunk := range envelope.Chunks {
		if chunk.Owner != owner || chunk.Bucket != m.Bucket || !wanted[chunk.Digest] || seen[chunk.Digest] {
			return nil, nil, errors.New("unexpected satellite trace wire attachment")
		}
		seen[chunk.Digest] = true
		if err := state.verify(chunk); err != nil {
			return nil, nil, err
		}
		state.pending.stage(chunk, true)
	}
	missing := make([]string, 0, len(wanted))
	for digest := range wanted {
		key := satelliteTraceWireChunkKey{owner, m.Bucket, digest}
		if _, ok := state.chunks[key]; ok {
			continue
		}
		// An earlier inline or legacy chunk event has not reached SQL yet.
		if staged, ok := state.pending[key]; ok {
			if err := state.verify(staged.row); err != nil {
				return nil, nil, err
			}
			state.pending.stage(staged.row, true)
			continue
		}
		// A mixed delivery can refer to an inline request staged earlier in
		// this transaction. Bind its verified bytes to the wire's original
		// daily key even though fresh primary writes use hour buckets.
		for hour := m.Bucket + 3600; hour < m.Bucket+requestTraceBucketSeconds; hour += 3600 {
			staged, ok := state.pending[satelliteTraceWireChunkKey{owner, hour, digest}]
			if !ok {
				continue
			}
			row := staged.row
			row.Bucket = m.Bucket
			if err := state.verify(row); err != nil {
				return nil, nil, err
			}
			state.pending.stage(row, true)
			break
		}
		if _, ok := state.chunks[key]; !ok {
			missing = append(missing, digest)
		}
	}
	slices.Sort(missing)
	for start := 0; start < len(missing); start += requestTraceChunkBatch {
		var chunks []RequestTracePayloadChunk
		batch := missing[start:min(start+requestTraceChunkBatch, len(missing))]
		if err := tx.Where("owner = ? AND bucket = ? AND digest IN ?", owner, m.Bucket, batch).Find(&chunks).Error; err != nil {
			return nil, nil, err
		}
		for _, chunk := range chunks {
			if err := state.verify(chunk); err != nil {
				return nil, nil, err
			}
		}
	}
	var body strings.Builder
	body.Grow(m.Size)
	for _, digest := range m.Chunks {
		chunk, ok := state.chunks[satelliteTraceWireChunkKey{owner, m.Bucket, digest}]
		if !ok || len(chunk) > m.Size-body.Len() {
			return nil, nil, errors.New("satellite trace wire chunk is missing or oversized")
		}
		body.WriteString(chunk)
	}
	if body.Len() != m.Size || requestTraceDigest([]byte(body.String())) != m.Digest {
		return nil, nil, errors.New("satellite trace wire body integrity failed")
	}
	canonical, err := sjson.SetBytes(template, "body", body.String())
	if err != nil || len(canonical) != envelope.PayloadSize || requestTraceDigest(canonical) != envelope.PayloadDigest {
		return nil, nil, errors.New("satellite trace wire payload integrity failed")
	}
	state.payloadBytes += len(canonical)
	return canonical, &m, nil
}

func (state *satelliteTraceWireImport) verify(chunk RequestTracePayloadChunk) error {
	if chunk.Size <= 0 || chunk.Size > requestTraceChunkMaxBytes || len(chunk.Data) > 64<<10 {
		return errors.New("invalid satellite trace wire chunk size")
	}
	compressed, err := base64.StdEncoding.DecodeString(chunk.Data)
	if err != nil {
		return errors.New("invalid satellite trace wire chunk encoding")
	}
	reader, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		return errors.New("invalid satellite trace wire chunk compression")
	}
	body, readErr := io.ReadAll(io.LimitReader(reader, requestTraceChunkMaxBytes+1))
	closeErr := reader.Close()
	if readErr != nil || closeErr != nil || len(body) != chunk.Size || requestTraceDigest(body) != chunk.Digest {
		return errors.New("satellite trace wire chunk integrity failed")
	}
	if state.chunks == nil {
		state.chunks = make(map[satelliteTraceWireChunkKey]string)
	}
	key := satelliteTraceWireChunkKey{chunk.Owner, chunk.Bucket, chunk.Digest}
	if _, exists := state.chunks[key]; !exists {
		if len(body) > SatelliteLogEventMaxBytes-state.decodedBytes {
			return errors.New("satellite trace decoded batch exceeds limit")
		}
		state.decodedBytes += len(body)
		state.chunks[key] = string(body)
	}
	return nil
}
