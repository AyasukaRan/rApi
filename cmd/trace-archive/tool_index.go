package main

import (
	"context"
	"errors"
	"log"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/model"
	"github.com/glebarez/sqlite"
	"golang.org/x/sync/errgroup"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/logger"
)

// The private evidence cache belongs only to this worker. Never add message
// text, tool parameters, API keys or full log rows to it. Replaying evidence
// after a crash only attempts the same conditional label update.
type toolCheckpoint struct {
	ID     int
	Cursor int
}

// Missing logs and bodies are rechecked independently of the high-water
// mark. A long transfer delay must not stall discovery of newer requests.
type toolRetry struct {
	Trace string `gorm:"primaryKey"`
	Next  int64  `gorm:"index"`
	Delay int64
	At    int64
}

type toolIndex struct {
	source, state *gorm.DB
	from          int64
	rate          int64
}

func openProofStore(dir string) (*gorm.DB, error) {
	info, err := os.Lstat(dir)
	if err != nil || !filepath.IsAbs(dir) || !info.IsDir() || info.Mode().Perm()&0077 != 0 || strings.ContainsAny(dir, "?#") {
		return nil, errors.New("private conversation index directory required")
	}
	path := filepath.Join(dir, "tool-links.sqlite")
	if s, err := os.Lstat(path); err == nil && !s.Mode().IsRegular() || err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("invalid conversation index path")
	}
	db, err := gorm.Open(sqlite.Open(path+"?_pragma=busy_timeout(6000)&_pragma=journal_mode(WAL)&_pragma=synchronous(FULL)&_pragma=temp_store(MEMORY)"), &gorm.Config{Logger: logger.Discard})
	if err != nil {
		return nil, err
	}
	pool, err := db.DB()
	if err != nil {
		return nil, err
	}
	pool.SetMaxOpenConns(1)
	if err := db.AutoMigrate(&toolProof{}, &toolCheckpoint{}, &toolRetry{}); err != nil {
		pool.Close()
		return nil, err
	}
	return db, nil
}

// Both client legs can arrive independently. Reading either observes the
// completed pair. A delayed log or object is retried from private state.
func (w *toolIndex) collect(ctx context.Context, ids []string) (int, int, error) {
	if len(ids) == 0 {
		return 0, 0, nil
	}
	db := w.source.WithContext(ctx)
	var legs []model.RequestTrace
	columns := "id, trace_id, request_id, seq, direction, created_at, status, format, truncated, body_size, conversation_user_id, conversation_client, conversation_model, conversation_key, conversation_parent_key, conversation_turn_key, conversation_parent_turn_key"
	if err := db.Select(columns).Where("trace_id IN ? AND direction IN ?", ids, []string{model.TraceDirectionClientRequest, model.TraceDirectionClientResponse}).Find(&legs).Error; err != nil {
		return 0, 0, err
	}
	type pair struct {
		input, output *model.RequestTrace
		ambiguous     bool
	}
	traces := make(map[string]*pair, len(ids))
	var rows []int
	for i := range legs {
		leg := &legs[i]
		p := traces[leg.TraceId]
		if p == nil {
			p = &pair{}
			traces[leg.TraceId] = p
		}
		if leg.Direction == model.TraceDirectionClientRequest {
			p.ambiguous = p.ambiguous || p.input != nil
			p.input = leg
			rows = append(rows, leg.Id)
		} else {
			p.ambiguous = p.ambiguous || p.output != nil
			p.output = leg
		}
	}
	if len(rows) == 0 {
		return 0, 0, nil
	}
	var seen []int
	if err := w.state.WithContext(ctx).Model(&toolProof{}).Where("id IN ?", rows).Pluck("id", &seen).Error; err != nil {
		return 0, 0, err
	}
	var requests []string
	var ready []pair
	var missing []toolRetry
	for _, p := range traces {
		a, b := p.input, p.output
		if a == nil || p.ambiguous || slices.Contains(seen, a.Id) || a.Truncated || a.Format != "openai" || a.CreatedAt < w.from ||
			a.ConversationUserId <= 0 || a.ConversationClient == nil || *a.ConversationClient == "" || a.ConversationModel == "" ||
			a.RequestId == "" || a.TraceId == "" || a.ConversationKey != a.TraceId || a.ConversationParentKey != "" ||
			a.ConversationTurnKey != "" || a.ConversationParentTurnKey != "" {
			continue
		}
		if b == nil {
			missing = append(missing, toolRetry{Trace: a.TraceId, At: a.CreatedAt})
			continue
		}
		if b.Status != 200 || b.Truncated || b.RequestId != a.RequestId || b.CreatedAt != a.CreatedAt || b.Format != a.Format || a.BodySize <= 0 || b.BodySize <= 0 {
			continue
		}
		requests = append(requests, a.RequestId)
		ready = append(ready, *p)
	}
	var owners []struct {
		RequestId       string
		UserId, TokenId int
	}
	if len(requests) > 0 {
		if err := db.Model(&model.Log{}).Select("request_id,user_id,token_id").Where("request_id IN ? AND type = ?", requests, model.LogTypeConsume).Scan(&owners).Error; err != nil {
			return 0, 0, err
		}
	}
	type client struct{ uid, token int }
	owner := make(map[string]client)
	for _, row := range owners {
		if _, exists := owner[row.RequestId]; exists {
			owner[row.RequestId] = client{}
			continue
		}
		owner[row.RequestId] = client{row.UserId, row.TokenId}
	}
	// Bound in-memory work even when the outbox contains unusually large
	// attachments. Only these background readers touch archived payloads.
	proofs := make([]toolProof, len(ready))
	incomplete := make([]bool, len(ready))
	start := time.Now()
	var readBytes int64
	var readers sync.WaitGroup
	for i, p := range ready {
		if err := ctx.Err(); err != nil {
			readers.Wait()
			return 0, 0, err
		}
		in, out := p.input, p.output
		o, ok := owner[in.RequestId]
		if !ok {
			incomplete[i] = true
			continue
		}
		if o.uid != in.ConversationUserId || o.token <= 0 {
			continue
		}
		size := int64(in.BodySize) + int64(out.BodySize)
		if i%3 == 0 || size > 8<<20 {
			readers.Wait()
			if w.rate > 0 {
				d := time.Duration(readBytes)*time.Second/time.Duration(w.rate) - time.Since(start)
				if d > 0 {
					select {
					case <-ctx.Done():
						return 0, 0, ctx.Err()
					case <-time.After(d):
					}
				}
			}
		}
		readBytes += size
		readers.Go(func() {
			a, err := model.GetRequestTraceLegContext(ctx, in.TraceId, in.Seq)
			if err != nil || a == nil || a.Id != in.Id {
				incomplete[i] = true
				return
			}
			if !model.IsConversationTrace(a.Format, a.Url) || a.Method != "POST" || a.Truncated || a.ConversationKey != a.TraceId {
				return
			}
			before, history := toolInput(toolScope{o.uid, o.token, *in.ConversationClient, in.ConversationModel}, a.Body)
			if len(history) == 0 {
				return
			}
			b, err := model.GetRequestTraceLegContext(ctx, out.TraceId, out.Seq)
			if err != nil || b == nil || b.Id != out.Id {
				incomplete[i] = true
				return
			}
			if b.Truncated || b.Status != 200 {
				return
			}
			after := toolOutput(history, b.Body)
			// Negative observations prevent repeated decoding on an overlap scan.
			proofs[i] = toolProof{ID: a.Id, Trace: a.TraceId, Owner: o.uid, At: a.CreatedAt,
				Started: model.TraceStartMilliseconds(a.TraceId, a.CreatedAt), In: before, Out: after,
				Current: a.TraceId, Pending: before != "" || after != ""}
		})
		if size > 8<<20 {
			readers.Wait()
		}
	}
	readers.Wait()
	for i, failed := range incomplete {
		if failed {
			a := ready[i].input
			missing = append(missing, toolRetry{Trace: a.TraceId, At: a.CreatedAt})
		}
	}
	proofs = slices.DeleteFunc(proofs, func(p toolProof) bool { return p.ID == 0 })
	n := 0
	var retries []toolRetry
	state := w.state.WithContext(ctx)
	if err := state.Where("trace IN ?", ids).Find(&retries).Error; err != nil {
		return 0, 0, err
	}
	if len(proofs)+len(missing)+len(retries) == 0 {
		return 0, 0, ctx.Err()
	}
	now := time.Now().Unix()
	for i, item := range missing {
		delay := int64(30)
		for _, old := range retries {
			if item.Trace == old.Trace {
				delay = min(1800, 2*old.Delay)
				break
			}
		}
		missing[i].Delay, missing[i].Next = delay, now+delay
	}
	err := state.Transaction(func(tx *gorm.DB) error {
		if len(retries) > 0 {
			if err := tx.Where("trace IN ?", ids).Delete(&toolRetry{}).Error; err != nil {
				return err
			}
		}
		if len(missing) > 0 {
			if err := tx.Clauses(clause.OnConflict{DoNothing: true}).Create(&missing).Error; err != nil {
				return err
			}
		}
		if len(proofs) > 0 {
			r := tx.Clauses(clause.OnConflict{DoNothing: true}).CreateInBatches(proofs, 64)
			n = int(r.RowsAffected)
			return r.Error
		}
		return nil
	})
	return n, len(missing), err
}

// Resolve only components touched by new evidence. A second, late root may
// disambiguate a branch or invalidate an earlier match.
func (w *toolIndex) components(ctx context.Context) ([]toolProof, error) {
	var rows []toolProof
	db := w.state.WithContext(ctx)
	if e := db.Where("pending = ?", true).Order("id").Limit(96).Find(&rows).Error; e != nil {
		return nil, e
	}
	found := make(map[int]bool)
	scanned := make(map[string]bool)
	for _, p := range rows {
		found[p.ID] = true
	}
	for start := 0; start < len(rows); {
		keys := make([]string, 0, 256)
		for start < len(rows) && len(keys) < 254 {
			p := rows[start]
			start++
			for _, s := range []string{p.In, p.Out} {
				if s != "" && !scanned[s] {
					scanned[s] = true
					keys = append(keys, s)
				}
			}
		}
		if len(keys) == 0 {
			continue
		}
		var neighbors []toolProof
		if err := db.Where("input_sig IN ? OR output_sig IN ?", keys, keys).Find(&neighbors).Error; err != nil {
			return nil, err
		}
		for _, p := range neighbors {
			if !found[p.ID] {
				found[p.ID] = true
				rows = append(rows, p)
			}
		}
	}
	return rows, nil
}

func (w *toolIndex) publish(ctx context.Context) (int, int, error) {
	rows, err := w.components(ctx)
	if err != nil || len(rows) == 0 {
		return 0, 0, err
	}
	groups := toolThreadGroups(rows)
	var changed []toolProof
	var processed []int
	for _, p := range rows {
		if p.Pending {
			processed = append(processed, p.ID)
		}
		target := groups[p.ID]
		if target == "" {
			target = p.Trace
		}
		if p.Current != target && p.At >= w.from {
			changed = append(changed, p)
		}
	}
	// Only the derived conversation_key is mutable. Archive manifests, trace
	// receipts, log rows and existing explicit session labels are never updated.
	var stale []int
	for batch := range slices.Chunk(changed, 32) {
		err := w.source.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, p := range batch {
				if p.Current != p.Trace && !strings.HasPrefix(p.Current, toolThreadPrefix) {
					return errors.New("invalid conversation proof")
				}
				key := groups[p.ID]
				if key == "" {
					key = p.Trace
				}
				result := tx.Model(&model.RequestTrace{}).
					Where("id = ? AND trace_id = ? AND direction = ? AND conversation_key = ? AND conversation_user_id = ? AND created_at = ?",
						p.ID, p.Trace, model.TraceDirectionClientRequest, p.Current, p.Owner, p.At).
					Where("COALESCE(conversation_parent_key, '') = '' AND COALESCE(conversation_turn_key, '') = '' AND COALESCE(conversation_parent_turn_key, '') = ''").
					UpdateColumn("conversation_key", key)
				if result.Error != nil {
					return result.Error
				}
				if result.RowsAffected == 0 {
					// The previous run may have committed its source transaction just
					// before crashing. Only accept an exact match on the current row.
					var current []string
					if err := tx.Model(&model.RequestTrace{}).Where("id = ? AND trace_id = ? AND conversation_user_id = ?", p.ID, p.Trace, p.Owner).Pluck("conversation_key", &current).Error; err != nil {
						return err
					}
					if len(current) != 1 || current[0] != key {
						// An explicit edit or retention won the race. Remove this
						// witness and reconsider its neighbours without it.
						stale = append(stale, p.ID)
					}
				}
			}
			return nil
		})
		if err != nil {
			return 0, 0, err
		}
		if err = w.state.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			for _, p := range batch {
				if slices.Contains(stale, p.ID) {
					continue
				}
				key := groups[p.ID]
				if key == "" {
					key = p.Trace
				}
				if err := tx.Model(&toolProof{}).Where("id = ?", p.ID).UpdateColumn("current", key).Error; err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return 0, 0, err
		}
	}
	if len(stale) > 0 {
		err := w.state.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
			ids := make([]int, 0, len(rows))
			for _, p := range rows {
				ids = append(ids, p.ID)
			}
			for batch := range slices.Chunk(ids, 256) {
				if err := tx.Model(&toolProof{}).Where("id IN ?", batch).UpdateColumn("pending", true).Error; err != nil {
					return err
				}
			}
			for batch := range slices.Chunk(stale, 256) {
				if err := tx.Model(&toolProof{}).Where("id IN ?", batch).Delete(&toolProof{}).Error; err != nil {
					return err
				}
			}
			return nil
		})
		return len(processed), len(changed) - len(stale), err
	}
	if len(processed) > 0 {
		for batch := range slices.Chunk(processed, 256) {
			if err := w.state.WithContext(ctx).Model(&toolProof{}).Where("id IN ?", batch).UpdateColumn("pending", false).Error; err != nil {
				return 0, 0, err
			}
		}
	}
	return len(processed), len(changed), nil
}

func (w *toolIndex) backfill(ctx context.Context, until int64) error {
	at, id := w.from, 0
	var scanned, observed, gaps int
	last := time.Now()
	for ctx.Err() == nil {
		var refs []struct {
			Id        int
			TraceId   string
			CreatedAt int64
		}
		// Restrict each sorted page to one short slice. The created_at index
		// remains selective even for an all-day historical repair.
		end := min(at+60, until)
		err := w.source.WithContext(ctx).Model(&model.RequestTrace{}).Select("id,trace_id,created_at").
			Where("direction = ? AND format = ? AND conversation_key = trace_id AND conversation_user_id > 0", model.TraceDirectionClientRequest, "openai").
			Where("created_at >= ? AND created_at < ? AND (created_at > ? OR id > ?)", at, end, at, id).
			Order("created_at,id").Limit(96).Scan(&refs).Error
		if err != nil {
			return err
		}
		if len(refs) == 0 {
			if end == until {
				break
			}
			at, id = end, 0
			continue
		}
		ids := make([]string, 0, len(refs))
		for _, r := range refs {
			ids = append(ids, r.TraceId)
			at, id = r.CreatedAt, r.Id
		}
		n, g, err := w.collect(ctx, ids)
		if err != nil {
			return err
		}
		scanned += len(ids)
		observed += n
		gaps += g
		if time.Since(last) > time.Minute {
			log.Printf("tool index scan at=%d scanned=%d observed=%d incomplete=%d", at, scanned, observed, gaps)
			last = time.Now()
		}
	}
	if ctx.Err() != nil {
		return ctx.Err()
	}
	log.Printf("tool index scan complete from=%d until=%d scanned=%d observed=%d incomplete=%d", w.from, until, scanned, observed, gaps)
	return nil
}

func (w *toolIndex) follow(ctx context.Context) error {
	pos := toolCheckpoint{ID: 1}
	if err := w.state.WithContext(ctx).Where("id = 1").Limit(1).Find(&pos).Error; err != nil {
		return err
	}
	if pos.Cursor == 0 {
		if err := w.source.WithContext(ctx).Model(&model.RequestTrace{}).Select("COALESCE(MAX(id),0)").Scan(&pos.Cursor).Error; err != nil {
			return err
		}
		pos.Cursor = max(0, pos.Cursor-12000)
	}
	report, overlap, clean, retry := time.Now(), time.Now().Add(time.Minute), time.Now().Add(time.Hour), time.Now()
	observed, incomplete := 0, 0
	for ctx.Err() == nil {
		var legs []struct {
			Id                         int
			TraceId, Direction, Format string
		}
		if err := w.source.WithContext(ctx).Model(&model.RequestTrace{}).Select("id,trace_id,direction,format").Where("id > ?", pos.Cursor).Order("id").Limit(384).Scan(&legs).Error; err != nil {
			return err
		}
		ids := make([]string, 0, 128)
		for _, l := range legs {
			pos.Cursor = l.Id
			if l.Format == "openai" && (l.Direction == model.TraceDirectionClientRequest || l.Direction == model.TraceDirectionClientResponse) {
				ids = append(ids, l.TraceId)
			}
		}
		if len(legs) > 0 {
			slices.Sort(ids)
			for batch := range slices.Chunk(slices.Compact(ids), 96) {
				n, g, err := w.collect(ctx, batch)
				if err != nil {
					return err
				}
				observed += n
				incomplete += g
			}
			if err := w.state.WithContext(ctx).Save(&pos).Error; err != nil {
				return err
			}
		}
		if time.Now().After(retry) {
			var due []string
			if err := w.state.WithContext(ctx).Model(&toolRetry{}).Where("next <= ? AND at >= ?", time.Now().Unix(), w.from).
				Order("next").Limit(48).Pluck("trace", &due).Error; err != nil {
				return err
			}
			if len(due) > 0 {
				n, _, err := w.collect(ctx, due)
				if err != nil {
					return err
				}
				observed += n
			}
			retry = time.Now().Add(3 * time.Second)
		}
		if time.Now().After(report) {
			log.Printf("tool index cursor=%d observed=%d incomplete=%d", pos.Cursor, observed, incomplete)
			report = time.Now().Add(30 * time.Second)
			observed, incomplete = 0, 0
		}
		if time.Now().After(clean) {
			// Expire cache metadata only. The source and the grouping stay durable.
			cutoff := time.Now().Add(-48 * time.Hour).Unix()
			if err := w.state.WithContext(ctx).Where("at < ?", cutoff).Delete(&toolRetry{}).Error; err != nil {
				return err
			}
			if err := w.state.WithContext(ctx).Where("at < ? AND pending = ?", cutoff, false).Delete(&toolProof{}).Error; err != nil {
				return err
			}
			clean = time.Now().Add(time.Hour)
		}
		if len(legs) < 384 {
			if time.Now().After(overlap) {
				pos.Cursor = max(0, pos.Cursor-12000)
				overlap = time.Now().Add(3 * time.Minute)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Second):
			}
		}
	}
	return ctx.Err()
}

// Bulk repairs and live arrivals share one publisher. Pace small conditional
// updates independently of the cost of reconstructing individual messages.
func (w *toolIndex) publishPending(ctx context.Context) error {
	last := time.Now()
	observed, changed := 0, 0
	for ctx.Err() == nil {
		work, n, err := w.publish(ctx)
		if err != nil {
			return err
		}
		observed += work
		changed += n
		if time.Since(last) >= 30*time.Second && observed > 0 {
			log.Printf("tool index checked=%d updated=%d", observed, changed)
			last, observed, changed = time.Now(), 0, 0
		}
		delay := 250 * time.Millisecond
		if work == 0 {
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
	}
	return ctx.Err()
}

func runToolIndex(ctx context.Context, dir string, from, until int64, follow, apply bool, rate int64) error {
	if from <= 0 || from > time.Now().Unix() || follow != apply || (follow && until != 0) || (!follow && (until <= from || until > time.Now().Unix()+1)) {
		return errors.New("invalid conversation scan range or publication mode")
	}
	db, err := openLogDB()
	if err != nil {
		return err
	}
	pool, _ := db.DB()
	defer pool.Close()
	model.LOG_DB = db
	state, err := openProofStore(dir)
	if err != nil {
		return err
	}
	cache, _ := state.DB()
	defer cache.Close()
	w := &toolIndex{source: db, state: state, from: from, rate: rate}
	if follow {
		workers, run := errgroup.WithContext(ctx)
		workers.Go(func() error { return w.follow(run) })
		workers.Go(func() error { return w.publishPending(run) })
		return workers.Wait()
	}
	return w.backfill(ctx, until)
}
