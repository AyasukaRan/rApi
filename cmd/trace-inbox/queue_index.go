package main

import (
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"time"
)

var errReindex = errors.New("trace inbox notification history lost")

type queueEntry struct {
	key                  string
	stamp, size, retryAt int64
}

// This cache can always be dropped. It never authorizes a receipt or owns
// any data. The same on-disk batches and replay markers work after rollback.
type queueIndex struct {
	directory         os.FileInfo
	watch             *queueWatch
	entries           map[string]queueEntry
	nonces            map[string]int
	files, markers    []string // sorted timestamp-prefixed IDs
	bytes, latestNano int64
}

func (q *diskQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.invalidate()
}

func (q *diskQueue) invalidate() {
	if q.index != nil && q.index.watch != nil {
		q.index.watch.close()
	}
	q.index = nil
}

func (idx *queueIndex) drop(name string) {
	e, ok := idx.entries[name]
	if !ok {
		return
	}
	delete(idx.entries, name)
	if idx.nonces[e.key]--; idx.nonces[e.key] == 0 {
		delete(idx.nonces, e.key)
	}
	list := &idx.files
	if strings.HasSuffix(name, ".ack") {
		list = &idx.markers
	}
	id := name[:len(name)-len(filepath.Ext(name))]
	if len(*list) > 0 && (*list)[0] == id {
		(*list)[0] = ""
		*list = (*list)[1:]
	} else if at, ok := slices.BinarySearch(*list, id); ok {
		*list = slices.Delete(*list, at, at+1)
	}
	idx.bytes -= e.size
}

// Coalesce multiple notifications (including rename, retry and remove) by
// looking up each changed path once. An ACK and gzip can coexist on crash.
func (idx *queueIndex) refresh(d *queueDir, name string, initial bool) error {
	if name == "" || strings.ContainsRune(name, '/') {
		return errReindex
	}
	fi, err := d.root.Lstat(name)
	if !initial && errors.Is(err, os.ErrNotExist) {
		idx.drop(name)
		return nil
	}
	if err != nil {
		return err
	}
	if !fi.Mode().IsRegular() {
		return errors.New("unexpected trace inbox entry")
	}
	if name == ".partial" {
		// Legacy writers only create this while holding the directory lock.
		return d.root.Remove(name)
	}
	ext := filepath.Ext(name)
	id := strings.TrimSuffix(name, ext)
	match := queueID.FindStringSubmatch(id)
	if match == nil || ext != ".gz" && ext != ".ack" {
		return errors.New("invalid trace inbox filename")
	}
	stamp, err := strconv.ParseInt(match[1], 10, 64)
	if err != nil || stamp <= 0 {
		return errors.New("invalid trace inbox timestamp")
	}
	entry := queueEntry{key: match[3], stamp: stamp}
	list := &idx.markers
	if ext == ".gz" {
		entry.size, entry.retryAt = fi.Size(), fi.ModTime().UnixNano()
		list = &idx.files
	}
	if old, ok := idx.entries[name]; ok {
		idx.bytes -= old.size
	} else {
		idx.nonces[entry.key]++
		if initial || len(*list) == 0 || (*list)[len(*list)-1] < id {
			*list = append(*list, id)
		} else {
			at, _ := slices.BinarySearch(*list, id)
			*list = slices.Insert(*list, at, id)
		}
	}
	if entry.size < 0 || idx.bytes > (1<<63-1)-entry.size {
		return errors.New("invalid trace inbox batch size")
	}
	idx.entries[name] = entry
	idx.latestNano = max(idx.latestNano, stamp)
	idx.bytes += entry.size
	return nil
}

func (q *diskQueue) rebuild(ctx context.Context, d *queueDir, info os.FileInfo) error {
	q.invalidate()
	// If the host cannot allocate a watch, keep validating the directory
	// on each operation rather than trusting a stale view.
	w, _ := watchDirectory(d)
	idx := &queueIndex{directory: info, watch: w, entries: make(map[string]queueEntry), nonces: make(map[string]int)}
	q.index = idx
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		names, err := d.Readdirnames(256)
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		for _, name := range names {
			if err := idx.refresh(d, name, true); err != nil {
				return err
			}
		}
	}
	slices.Sort(idx.files)
	slices.Sort(idx.markers)
	return nil
}

// Caller holds the inter-process lock. The Go mutex protects only the local
// view. Never publish partial results after an interrupted or failed scan.
func (q *diskQueue) snapshot(ctx context.Context, d *queueDir, replayKey string, claim bool) (s queueState, err error) {
	if err := ctx.Err(); err != nil {
		return s, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	defer func() {
		if err != nil && !errors.Is(err, errQueueReplay) {
			q.invalidate()
		}
	}()
	info, err := d.Stat()
	if err != nil {
		return s, err
	}
	idx := q.index
	if idx != nil && idx.watch != nil && os.SameFile(idx.directory, info) {
		names, readErr := idx.watch.changes()
		if readErr == nil {
			for name := range names {
				if err := idx.refresh(d, name, false); err != nil {
					return s, err
				}
			}
		} else {
			// Overflow or a replaced watch: rescan before deciding admission.
			idx = nil
		}
	} else {
		idx = nil
	}
	if idx == nil {
		if err := q.rebuild(ctx, d, info); err != nil {
			return s, err
		}
		idx = q.index
	}
	now := time.Now()
	expired := now.Add(-queueReplayWindow).UnixNano()
	for len(idx.markers) > 0 {
		name := idx.markers[0] + ".ack"
		if idx.entries[name].stamp > expired {
			break
		}
		if err := d.root.Remove(name); err != nil {
			return s, err
		}
		idx.drop(name)
	}
	if replayKey != "" && idx.nonces[replayKey] != 0 {
		return s, errQueueReplay
	}
	s.files, s.markers, s.bytes, s.latestNano = len(idx.files), len(idx.markers), idx.bytes, idx.latestNano
	if len(idx.files) != 0 {
		s.oldestUnix = idx.entries[idx.files[0]+".gz"].stamp / int64(time.Second)
	}
	if claim {
		for _, id := range idx.files {
			if idx.entries[id+".gz"].retryAt > now.UnixNano() {
				continue
			}
			s.heads = append(s.heads, id)
			s.ready++
			if s.ready == maxImportWorkers {
				break
			}
		}
	}
	return s, nil
}
