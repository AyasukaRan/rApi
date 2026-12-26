package main

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

// Completed days have a durable cursor. After an interruption the same day
// can be replayed: staging skips indexed keys and retirement selects only hot
// data. Each pass also revisits a recent day for out-of-order trace deliveries.
func (j job) worker(ctx context.Context, start int64) error {
	if start <= 0 || start%tracearchive.Day != 0 {
		return errors.New("expected an initial UTC midnight")
	}
	cursor := filepath.Join(j.dir, "next-day")
	if raw, err := os.ReadFile(cursor); err == nil {
		n, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
		if err != nil || n < start || n%tracearchive.Day != 0 {
			return errors.New("invalid archive cursor")
		}
		start = n
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	for {
		if ctx.Err() != nil {
			return nil
		}
		if !eligible(start, time.Now()) {
			next := time.Unix(start+2*tracearchive.Day, 0)
			timer := time.NewTimer(min(30*time.Minute, time.Until(next)))
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
			continue
		}
		if err := j.archiveDay(ctx, start); err != nil {
			return err
		}
		// A late chunk can be referenced by a trace created on an earlier
		// day. Never discard it just because a day was previously archived.
		var late []int64
		if err := j.db.WithContext(ctx).Model(&model.RequestTracePayloadChunk{}).Where("bucket < ?", start).
			Order("bucket").Limit(1).Pluck("bucket", &late).Error; err != nil {
			return err
		}
		if len(late) != 0 {
			if err := j.archiveDay(ctx, late[0]); err != nil {
				return err
			}
		}
		if err := j.archiveDay(ctx, start-2*tracearchive.Day); err != nil {
			return err
		}
		if err := j.expire(ctx, time.Now()); err != nil {
			return err
		}
		start += tracearchive.Day
		if err := os.WriteFile(cursor+".pending", []byte(strconv.FormatInt(start, 10)+"\n"), 0600); err != nil {
			return err
		}
		if err := os.Rename(cursor+".pending", cursor); err != nil {
			return err
		}
	}
}

func (j job) archiveDay(ctx context.Context, day int64) error {
	started := time.Now()
	if j.hourly {
		// Imported legs receive local IDs even when their creation time is hours
		// old. Bound this pass without holding a snapshot open during S3 I/O.
		// A late commit below the bound must still pass every normal check.
		var through int
		if err := j.db.WithContext(ctx).Model(&model.RequestTrace{}).Select("COALESCE(MAX(id),0)").Scan(&through).Error; err != nil {
			return err
		}
		j.detailThrough = &through
	}
	pending := false
	for _, kind := range j.sources() {
		var present []int
		if err := j.source(ctx, day, kind).Select("1").Limit(1).Scan(&present).Error; err != nil {
			return err
		}
		if len(present) == 0 {
			continue
		}
		pending = true
		st, err := j.stage(ctx, day, kind)
		if err != nil {
			return err
		}
		log.Printf("staged bucket=%d kind=%s rows=%d added=%d objects=%d raw=%d packed=%d", day, kind, st.Scanned, st.Added, st.Objects, st.Raw, st.Packed)
	}
	if !pending {
		return nil
	}
	c := catalog{root: j.dir}
	defer c.close()
	a, err := j.audit(ctx, &c, day)
	if err != nil {
		return err
	}
	for _, kind := range []string{j.sources()[1], chunks} {
		if err := j.retire(ctx, &c, a, kind); err != nil {
			return err
		}
	}
	log.Printf("archived bucket=%d chunks=%d legs=%d objects=%d elapsed=%s", day, a.Chunks, a.Legs, a.Packs, time.Since(started).Round(time.Millisecond))
	return nil
}

// The remaining SQL rows are the progress journal. Select the newest closed
// hour first, including late records for hours that were previously empty.
// Interrupted passes reuse immutable indexes and resume from remaining rows.
func (j job) pendingHour(ctx context.Context, first, end int64) (int64, error) {
	if first < 0 || first%tracearchive.Hour != 0 || end%tracearchive.Hour != 0 || !j.hourly {
		return 0, errors.New("invalid hourly archive range")
	}
	db := j.db.WithContext(ctx)
	// Most passes start with a populated closed hour. Probe that partition
	// alone before asking for the newest row across recently emptied indexes.
	if latest := end - tracearchive.Hour; latest > first {
		var found []int64
		if err := db.Model(&model.RequestTracePayloadChunk{}).Where("bucket >= ? AND bucket < ?", latest, end).
			Order("bucket DESC").Limit(1).Pluck("bucket", &found).Error; err != nil {
			return 0, err
		}
		if len(found) != 0 {
			if found[0] != latest {
				return 0, tracearchive.ErrInvalid
			}
			return latest, nil
		}
	}
	var hot, meta []int64
	if err := db.Model(&model.RequestTracePayloadChunk{}).Where("bucket >= ? AND bucket < ?", first, end).
		Order("bucket DESC").Limit(1).Pluck("bucket", &hot).Error; err != nil {
		return 0, err
	}
	if err := db.Model(&model.RequestTrace{}).Where(pendingDetails).Where("created_at >= ? AND created_at < ?", first, end).
		Order("created_at DESC").Limit(1).Pluck("created_at", &meta).Error; err != nil {
		return 0, err
	}
	var next int64
	if len(hot) > 0 {
		if hot[0]%tracearchive.Hour != 0 || hot[0] <= 0 {
			return 0, tracearchive.ErrInvalid
		}
		next = hot[0]
	}
	if len(meta) > 0 {
		if meta[0] < tracearchive.Hour {
			return 0, tracearchive.ErrInvalid
		}
		next = max(next, meta[0]/tracearchive.Hour*tracearchive.Hour)
	}
	return next, nil
}

// Visit each closed hour at most once per sweep. A late chunk or a delayed
// commit may not have a staged index yet. Leave unverified rows in SQL and
// revisit them next time without starving older hours or restarting the worker.
func (j job) archiveClosedHours(ctx context.Context, first, end int64) (bool, error) {
	busy := false
	for {
		bucket, err := j.pendingHour(ctx, first, end)
		if err != nil {
			return busy, err
		}
		if bucket == 0 {
			return busy, nil
		}
		busy = true
		if err := j.archiveDay(ctx, bucket); errors.Is(err, errUnstagedSource) {
			log.Print(common.LogText("archive deferred bucket=%d reason=unstaged_source", bucket))
		} else if err != nil {
			return busy, err
		}
		end = bucket
	}
}

func (j job) hourlyWorker(ctx context.Context, first int64) error {
	var lastExpiry time.Time
	for ctx.Err() == nil {
		now := time.Now()
		end := now.Unix()/tracearchive.Hour*tracearchive.Hour - tracearchive.Hour
		busy, err := j.archiveClosedHours(ctx, first, end)
		if err != nil {
			return err
		}
		if !busy && time.Since(lastExpiry) >= 24*time.Hour {
			if err := j.expire(ctx, now); err != nil {
				return err
			}
			lastExpiry = now
		}
		timer := time.NewTimer(time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
	return nil
}

// Maintenance has no lifecycle dependency on the API. The fallback partition
// accepts new writes even while this worker or object storage is offline.
func (j job) maintainPartitions(ctx context.Context) {
	for ctx.Err() == nil {
		work, done := context.WithTimeout(ctx, 1200*time.Millisecond)
		var changed int
		err := j.db.WithContext(work).Raw("SELECT rapi_trace_parts.maintain()").Scan(&changed).Error
		done()
		if err != nil && ctx.Err() == nil {
			log.Print("trace partition maintenance deferred")
		}
		if err == nil && changed != 0 {
			log.Printf("trace partition maintenance change=%d", changed)
		}
		timer := time.NewTimer(2 * time.Minute)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}
