package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"errors"
	"io"
	"log"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

type auditEntry struct {
	start, end, plain uint32
	digest            [32]byte
}

var errUnstagedSource = errors.New("archive index does not cover all source records")

type auditResult struct {
	Chunks, Legs, Packs int64
	Raw, Packed         int64
	// The first item of each kind is also verified through the actual reader.
	sample [2]tracearchive.Reference
}

func (j job) checkReader(ctx context.Context, day int64, result auditResult) error {
	client := tracearchive.Client(j.socket)
	defer client.CloseIdleConnections()
	for _, sample := range result.sample {
		if sample == (tracearchive.Reference{}) {
			continue
		}
		if _, err := tracearchive.Read(ctx, client, day, []tracearchive.Reference{sample}, tracearchive.MaxBody); err != nil {
			return err
		}
	}
	return nil
}

// Audit uses the original SQL rows as the authority, independently of the
// builder. Reopen the S3 indexes and verify every referenced byte range and
// plaintext digest in pack order, using one sequential disk read per pack.
func (j job) audit(ctx context.Context, c *catalog, bucket int64) (auditResult, error) {
	var result auditResult
	if !j.closed(bucket, time.Now()) {
		return result, errors.New("archive day is still active")
	}
	if err := j.s.syncIndexes(ctx, j.dir, bucket); err != nil {
		return result, err
	}
	if err := c.refresh(bucket); err != nil {
		return result, err
	}
	if err := c.preload(); err != nil {
		return result, err
	}
	for id, idx := range c.items {
		idx.checked = make([]bool, idx.count)
		if err := j.s.verify(ctx, prefix("index", bucket)+id, idx.base+int64(idx.count)*entryBytes); err != nil {
			return result, err
		}
	}
	regions := make(map[part][]auditEntry)
	// Both sources must be covered before a retirement pass is allowed.
	for k, kind := range j.sources() {
		q := j.source(ctx, bucket, kind)
		if kind == chunks {
			q = q.Select("owner,digest,size")
		} else if kind == details {
			q = q.Select(detailColumns)
		} else {
			q = q.Select("id,trace_id,seq,body")
		}
		rows, err := q.Rows()
		if err != nil {
			return result, err
		}
		defer rows.Close()
		for rows.Next() {
			var ref tracearchive.Reference
			var scope, digest string
			var size int
			if kind == chunks {
				if err := rows.Scan(&scope, &digest, &size); err != nil {
					return result, err
				}
				if size <= 0 || size > tracearchive.MaxChunk {
					return result, tracearchive.ErrInvalid
				}
				result.Chunks++
			} else if kind == details {
				var raw []byte
				ref, raw, err = scanDetail(rows)
				if err != nil {
					return result, err
				}
				size = len(raw)
				result.Legs++
			} else {
				var id, seq int
				var traceID string
				var raw []byte
				if err := rows.Scan(&id, &traceID, &seq, &raw); err != nil {
					return result, err
				}
				scope = tracearchive.LegScope(traceID, seq, id)
				digest = hashString(raw)
				size = len(raw)
				if size <= 0 || size > tracearchive.MaxBody {
					return result, tracearchive.ErrInvalid
				}
				result.Legs++
			}
			if kind != details {
				ref, err = tracearchive.NewReference(scope, digest)
				if err != nil {
					return result, err
				}
			}
			loc, ok, err := c.find(ref.Key())
			if err != nil {
				return result, err
			}
			if !ok {
				return result, errUnstagedSource
			}
			loc.index.checked[loc.row] = true
			regions[loc.part] = append(regions[loc.part], auditEntry{uint32(loc.start), uint32(loc.end), uint32(size), [32]byte(ref[32:])})
			result.Raw += int64(size)
			if result.sample[k] == (tracearchive.Reference{}) {
				result.sample[k] = ref
			}
		}
		if err = rows.Err(); err != nil {
			return result, err
		}
		if err = rows.Close(); err != nil {
			return result, err
		}
	}
	for p, entries := range regions {
		if err := ctx.Err(); err != nil {
			return result, err
		}
		data, err := j.s.readRange(ctx, objectName("pack", bucket, p.digest), 0, p.size, p.size)
		if err != nil {
			return result, err
		}
		if sha256.Sum256(data) != p.digest {
			return result, tracearchive.ErrInvalid
		}
		if err = verifyRanges(ctx, data, entries); err != nil {
			return result, err
		}
		result.Packs++
		result.Packed += int64(len(data))
		delete(regions, p)
		if result.Packs%64 == 0 {
			log.Printf("audit progress day=%d packs=%d bytes=%d", bucket, result.Packs, result.Packed)
		}
	}
	c.audited = true
	return result, nil
}

func verifyRanges(ctx context.Context, data []byte, records []auditEntry) error {
	slices.SortFunc(records, func(a, b auditEntry) int { return int(a.start) - int(b.start) })
	n := min(4, runtime.GOMAXPROCS(0), len(records))
	var wg sync.WaitGroup
	errs := make([]error, n)
	for i := range n {
		wg.Go(func() {
			var input bytes.Reader
			var decoder gzip.Reader
			h := sha256.New()
			buf := make([]byte, tracearchive.MaxChunk)
			for _, rec := range records[i*len(records)/n : (i+1)*len(records)/n] {
				if ctx.Err() != nil {
					errs[i] = ctx.Err()
					return
				}
				if rec.start >= rec.end || int(rec.end) > len(data) || rec.plain == 0 || rec.plain > tracearchive.MaxBody {
					errs[i] = tracearchive.ErrInvalid
					return
				}
				input.Reset(data[rec.start:rec.end])
				if err := decoder.Reset(&input); err != nil {
					errs[i] = tracearchive.ErrInvalid
					return
				}
				h.Reset()
				size, err := io.CopyBuffer(h, io.LimitReader(&decoder, int64(rec.plain)+1), buf)
				if err != nil || decoder.Close() != nil || size != int64(rec.plain) || [32]byte(h.Sum(nil)) != rec.digest {
					errs[i] = tracearchive.ErrInvalid
					return
				}
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}
