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
	pending := false
	for _, kind := range []string{chunks, legs} {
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
	for _, kind := range []string{legs, chunks} {
		if err := j.retire(ctx, &c, a, kind); err != nil {
			return err
		}
	}
	log.Printf("archived bucket=%d chunks=%d legs=%d objects=%d elapsed=%s", day, a.Chunks, a.Legs, a.Packs, time.Since(started).Round(time.Millisecond))
	return nil
}
