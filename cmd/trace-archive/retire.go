package main

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

func (c *catalog) verified(ref tracearchive.Reference) bool {
	return c.requireVerified(ref) == nil
}

func (c *catalog) requireVerified(ref tracearchive.Reference) error {
	if !c.audited {
		return errors.New("unverified archive catalog")
	}
	spot, ok, err := c.find(ref.Key())
	if err != nil {
		return err
	}
	if !ok || !spot.index.checked[spot.row] {
		return errUnstagedSource
	}
	return nil
}

// The write account is never used for staging. Even with write privileges a
// new process must audit the source and the objects again before retiring any
// hot rows. Any SQL change since the audit fails closed, one short batch at a
// time. The original trace ID, headers, captured size and truncation survive.
func (j job) retire(ctx context.Context, c *catalog, proof auditResult, kind string) error {
	day := c.bucket
	if !c.audited || !j.closed(day, time.Now()) || kind != chunks && kind != j.sources()[1] {
		return errors.New("unverified retirement request")
	}
	if err := j.checkReader(ctx, day, proof); err != nil {
		return err
	}
	const pageSize = 192
	var done int64
	var lastCheck time.Time
	pace := func() error {
		if time.Since(lastCheck) >= 30*time.Second {
			if err := j.checkReader(ctx, day, proof); err != nil {
				return err
			}
			lastCheck = time.Now()
		}
		wait := 12 * time.Millisecond
		if j.hourly {
			wait = 8 * time.Millisecond
		}
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			return nil
		}
	}
	if kind == legs || kind == details {
		cursor := day
		id := 0
		for done < proof.Legs {
			var rows []struct {
				ID        int
				CreatedAt int64
				Chars     int
			}
			columns := "id,created_at,LENGTH(body) AS chars"
			limit := pageSize
			if kind == details {
				columns = "id,created_at,COALESCE(LENGTH(body),0)+COALESCE(LENGTH(headers),0) AS chars"
				limit = 128
			}
			q := j.source(ctx, day, kind).Select(columns).
				Where("created_at >= ? AND (created_at > ? OR id > ?)", cursor, cursor, id).
				Order("created_at,id").Limit(limit)
			if err := q.Find(&rows).Error; err != nil {
				return err
			}
			if len(rows) == 0 {
				return errors.New("inline trace source changed during retirement")
			}
			for len(rows) > 0 {
				if err := pace(); err != nil {
					return err
				}
				ids := make([]int, 0, len(rows))
				size := 0
				for _, r := range rows {
					if size >= 1<<20 {
						break
					}
					ids = append(ids, r.ID)
					size += r.Chars
					cursor, id = r.CreatedAt, r.ID
				}
				retire := model.ReferenceArchivedTraceLegs
				if kind == details {
					retire = model.ReferenceArchivedTraceDetails
				}
				if err := retire(j.db.WithContext(ctx), day, ids, c.verified); err != nil {
					return err
				}
				done += int64(len(ids))
				rows = rows[len(ids):]
			}
		}
		if done != proof.Legs {
			return errors.New("inline trace retirement count mismatch")
		}
		return nil
	}
	var owner, digest string
	for done < proof.Chunks {
		if err := pace(); err != nil {
			return err
		}
		var rows []struct{ Owner, Digest string }
		q := j.source(ctx, day, chunks).Select("owner,digest")
		if owner != "" {
			// Seek the full primary key. A disjunction can repeatedly walk a
			// large owner's retired prefix until the database vacuums it.
			q = q.Where("(owner, bucket, digest) > (?, ?, ?)", owner, day, digest)
		}
		if err := q.Order("owner,digest").Limit(pageSize).Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) == 0 {
			return errors.New("chunk source changed during retirement")
		}
		// Each immutable chunk is addressed by its scoped plaintext digest.
		// Keep the bucket predicate outside the disjunction for every dialect.
		var matches []string
		var args []any
		for len(rows) > 0 {
			owner = rows[0].Owner
			var digests []string
			for len(rows) > 0 && rows[0].Owner == owner {
				digest = rows[0].Digest
				ref, err := tracearchive.NewReference(owner, digest)
				if err != nil {
					return err
				}
				if err := c.requireVerified(ref); err != nil {
					return err
				}
				digests = append(digests, digest)
				rows = rows[1:]
			}
			matches = append(matches, "(owner = ? AND digest IN ?)")
			args = append(args, owner, digests)
		}
		result := j.db.WithContext(ctx).Where("bucket = ?", day).
			Where("("+strings.Join(matches, " OR ")+")", args...).Delete(&model.RequestTracePayloadChunk{})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected <= 0 {
			return errors.New("no verified chunks retired")
		}
		done += result.RowsAffected
	}
	if done != proof.Chunks {
		return errors.New("chunk retirement count mismatch")
	}
	return nil
}
