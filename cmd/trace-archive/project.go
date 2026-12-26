package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/base64"
	"errors"
	"iter"
	"log"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
	"gorm.io/gorm"
)

const (
	chunks  = "chunks"
	legs    = "legs"
	details = "details"
)

type job struct {
	db     *gorm.DB
	s      *store
	dir    string
	rate   int64
	socket string
	hourly bool
	// An hourly worker pins the same upper ID for staging, audit and retirement.
	// Direct audit/retire commands always check the entire selected hour.
	detailThrough *int
}

func eligible(bucket int64, now time.Time) bool {
	return bucket > 0 && bucket%tracearchive.Day == 0 && bucket <= now.Unix()-2*tracearchive.Day
}

func (j job) closed(bucket int64, now time.Time) bool {
	if j.hourly {
		return bucket > 0 && bucket%tracearchive.Hour == 0 && bucket <= now.Unix()-2*tracearchive.Hour
	}
	return eligible(bucket, now)
}

func (j job) sources() [2]string {
	if j.hourly {
		return [2]string{chunks, details}
	}
	return [2]string{chunks, legs}
}

// Only published references are skipped. A failed upload or interrupted
// retirement leaves the original row eligible for the next pass.
const pendingDetails = "COALESCE(body_encoding, '') NOT IN ('s3_detail_v2','s3_empty_v2') AND (headers <> '' OR body <> '')"
const detailColumns = "id,trace_id,seq,created_at,COALESCE(headers,''),COALESCE(body,''),COALESCE(body_encoding,'')"

func (j job) source(ctx context.Context, bucket int64, kind string) *gorm.DB {
	db := j.db.WithContext(ctx)
	if kind == chunks {
		return db.Model(&model.RequestTracePayloadChunk{}).Where("bucket = ?", bucket)
	}
	if kind == details {
		q := db.Model(&model.RequestTrace{}).Where("created_at >= ? AND created_at < ?", bucket, bucket+tracearchive.Hour).Where(pendingDetails)
		if j.detailThrough != nil {
			q = q.Where("id <= ?", *j.detailThrough)
		}
		return q
	}
	return db.Model(&model.RequestTrace{}).Where("created_at >= ? AND created_at < ?", bucket, bucket+tracearchive.Day).
		Where("(body_encoding IS NULL OR body_encoding = '') AND body IS NOT NULL AND body <> ''")
}

type archiveRecord struct {
	ref  tracearchive.Reference
	data []byte
	size int
}

type sourceCursor struct {
	owner, digest string
	createdAt     int64
	id            int
}

// Don't pin a transaction snapshot while compressing, throttling or waiting
// for object storage. Each page is materialized and closed before it is used.
// Late arrivals behind a cursor stay in SQL: audit scans independently and
// retirement still requires a verified reference for each individual row.
func (j job) records(ctx context.Context, bucket int64, kind string, withData bool) iter.Seq2[archiveRecord, error] {
	return func(yield func(archiveRecord, error) bool) {
		var cursor sourceCursor
		limit := 128
		if kind == chunks {
			limit = 1024
		}
		page := make([]archiveRecord, 0, limit)
		for {
			var err error
			if kind == chunks && cursor.owner != "" && common.UsingLogDatabase(common.DatabaseTypePostgreSQL) {
				page, err = j.readChunkPage(ctx, bucket, &cursor, withData, page[:0])
			} else {
				page, err = cursor.readPage(j.source(ctx, bucket, kind), bucket, kind, withData, page[:0])
			}
			if err != nil {
				yield(archiveRecord{}, err)
				return
			}
			if len(page) == 0 {
				return
			}
			for _, record := range page {
				if err := ctx.Err(); err != nil {
					yield(archiveRecord{}, err)
					return
				}
				if !yield(record, nil) {
					return
				}
			}
			clear(page)
		}
	}
}

// Digest order scatters reads across the heap. Locate the end of one page
// in the primary index, then let PostgreSQL prefetch the matching heap
// blocks in disk order. Only use a bitmap for a bounded single-owner range.
// The cursor still moves in digest order and never skips a row at the byte cap.
func (j job) readChunkPage(ctx context.Context, bucket int64, cursor *sourceCursor, withData bool, page []archiveRecord) ([]archiveRecord, error) {
	var upper []string
	err := j.source(ctx, bucket, chunks).
		Where("owner = ? AND digest > ?", cursor.owner, cursor.digest).
		Order("digest").Offset(cap(page)-1).Limit(1).Pluck("digest", &upper).Error
	if err != nil {
		return nil, err
	}
	if len(upper) == 0 {
		return cursor.readPage(j.source(ctx, bucket, chunks), bucket, chunks, withData, page)
	}
	var next sourceCursor
	err = j.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// Scope planner settings to this read-only transaction. Leave
		// prefetch disabled on systems where it is not available.
		if err := tx.Exec(`SELECT set_config('enable_indexscan','off',true),
			set_config('enable_seqscan','off',true),
			set_config('effective_io_concurrency',CASE WHEN current_setting('effective_io_concurrency') = '0' THEN '0' ELSE '16' END,true)`).Error; err != nil {
			return err
		}
		q := tx.Model(&model.RequestTracePayloadChunk{}).
			Where("bucket = ? AND owner = ? AND digest > ? AND digest <= ?", bucket, cursor.owner, cursor.digest, upper[0])
		var readErr error
		page, readErr = next.readPage(q, bucket, chunks, withData, page)
		return readErr
	}, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	if len(page) == 0 {
		// A disappearing range is not evidence that the bucket is done.
		return nil, errUnstagedSource
	}
	*cursor = next
	return page, nil
}

func (c *sourceCursor) readPage(q *gorm.DB, bucket int64, kind string, withData bool, page []archiveRecord) ([]archiveRecord, error) {
	if kind == chunks {
		columns := "owner,digest,size"
		if withData {
			columns += ",data"
		}
		if c.owner != "" {
			q = q.Where("(owner, bucket, digest) > (?, ?, ?)", c.owner, bucket, c.digest)
		}
		q = q.Select(columns).Order("owner,digest")
	} else {
		columns := "id,trace_id,seq,created_at,body"
		if kind == details {
			columns = detailColumns
		}
		if c.id != 0 {
			q = q.Where("(created_at, id) > (?, ?)", c.createdAt, c.id)
		}
		q = q.Select(columns).Order("created_at,id")
	}
	rows, err := q.Limit(cap(page)).Rows()
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	// Large inline bodies can exceed a normal page on their own. Always
	// advance at least one row, then resume from the last row actually used.
	var bytesRead int
	for bytesRead < 8<<20 && rows.Next() {
		var record archiveRecord
		switch kind {
		case chunks:
			if withData {
				err = rows.Scan(&c.owner, &c.digest, &record.size, &record.data)
			} else {
				err = rows.Scan(&c.owner, &c.digest, &record.size)
			}
			if err != nil {
				return nil, err
			}
			if record.size < 1 || record.size > tracearchive.MaxChunk || len(record.data) > 64<<10 {
				return nil, tracearchive.ErrInvalid
			}
			record.ref, err = tracearchive.NewReference(c.owner, c.digest)
		case details:
			var t model.RequestTrace
			if err := rows.Scan(&t.Id, &t.TraceId, &t.Seq, &t.CreatedAt, &t.Headers, &t.Body, &t.BodyEncoding); err != nil {
				return nil, err
			}
			c.id, c.createdAt = t.Id, t.CreatedAt
			record.ref, record.data, err = t.ArchiveDetail()
			record.size = len(record.data)
		case legs:
			var traceID string
			var seq int
			if err := rows.Scan(&c.id, &traceID, &seq, &c.createdAt, &record.data); err != nil {
				return nil, err
			}
			record.size = len(record.data)
			if c.id <= 0 || record.size == 0 || record.size > tracearchive.MaxBody {
				return nil, tracearchive.ErrInvalid
			}
			record.ref, err = tracearchive.NewReference(tracearchive.LegScope(traceID, seq, c.id), hashString(record.data))
		default:
			return nil, tracearchive.ErrInvalid
		}
		if err != nil {
			return nil, err
		}
		bytesRead += len(record.data)
		if !withData {
			record.data = nil
		}
		page = append(page, record)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return page, rows.Close()
}

// A bounded in-memory copy is only used during an offline bulk scan. The online
// reader uses one SSD range per digest and never allocates a day's worth of data.
func (c *catalog) preload() error {
	budget := 768 << 20
	for _, idx := range c.items {
		size := idx.count * entryBytes
		if size > budget {
			break
		}
		idx.memory = make([]byte, size)
		if _, err := idx.file.ReadAt(idx.memory, idx.base); err != nil {
			return err
		}
		budget -= size
	}
	return nil
}

type stats struct {
	Scanned, Added, Objects, Raw, Packed int64
}

// stage is deliberately read-only with respect to SQL. Interrupted scans can
// reuse committed segments, and an unindexed object is never authoritative.
func (j job) stage(ctx context.Context, bucket int64, kind string) (stats, error) {
	var st stats
	if !j.closed(bucket, time.Now()) || (kind != chunks && kind != j.sources()[1]) {
		return st, errors.New("invalid or still active archive day")
	}
	cat := catalog{root: j.dir}
	defer cat.close()
	if err := j.s.syncIndexes(ctx, j.dir, bucket); err != nil {
		return st, err
	}
	if err := cat.refresh(bucket); err != nil {
		return st, err
	}
	if err := cat.preload(); err != nil {
		return st, err
	}
	b := builder{store: j.s, root: j.dir, bucket: bucket, rate: j.rate, started: time.Now()}
	// Verify small groups in parallel and keep one ordered pack writer.
	var refs []tracearchive.Reference
	var batch []auditEntry
	var buffer []byte
	flushChunks := func() error {
		if len(batch) == 0 {
			return nil
		}
		if err := verifyRanges(ctx, buffer, batch); err != nil {
			return err
		}
		for i, rec := range batch {
			if err := b.add(ctx, refs[i], buffer[rec.start:rec.end], int(rec.plain)); err != nil {
				return err
			}
		}
		refs, batch, buffer = refs[:0], batch[:0], buffer[:0]
		return nil
	}
	var output bytes.Buffer
	encoder, err := gzip.NewWriterLevel(&output, gzip.BestSpeed)
	if err != nil {
		return st, err
	}
	compressed := make([]byte, base64.StdEncoding.DecodedLen(64<<10))
	for record, err := range j.records(ctx, bucket, kind, true) {
		if err != nil {
			return st, err
		}
		ref, source, size := record.ref, record.data, record.size
		st.Scanned++
		if _, known, err := cat.find(ref.Key()); err != nil {
			return st, err
		} else if known {
			continue
		}
		if kind == chunks {
			n, err := base64.StdEncoding.Decode(compressed, source)
			if err != nil {
				return st, tracearchive.ErrInvalid
			}
			if n == 0 {
				return st, tracearchive.ErrInvalid
			}
			refs = append(refs, ref)
			batch = append(batch, auditEntry{uint32(len(buffer)), uint32(len(buffer) + n), uint32(size), [32]byte(ref[32:])})
			buffer = append(buffer, compressed[:n]...)
			if len(batch) == 256 || len(buffer) >= 2<<20 {
				if err := flushChunks(); err != nil {
					return st, err
				}
			}
		} else {
			output.Reset()
			encoder.Reset(&output)
			if _, err = encoder.Write(source); err != nil {
				return st, err
			}
			if err = encoder.Close(); err != nil {
				return st, err
			}
			if err := b.add(ctx, ref, output.Bytes(), size); err != nil {
				return st, err
			}
		}
		if st.Scanned%250000 == 0 {
			log.Printf("stage progress bucket=%d kind=%s rows=%d objects=%d bytes=%d", bucket, kind, st.Scanned, b.objects, b.packed)
		}
	}
	if err := flushChunks(); err != nil {
		return st, err
	}
	if err = b.commit(ctx); err != nil {
		return st, err
	}
	st.Added, st.Objects, st.Raw, st.Packed = b.added, b.objects, b.raw, b.packed
	return st, nil
}
