package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

type catalog struct {
	root    string
	bucket  int64
	items   map[string]*index
	scratch []byte
	order   []*index
	audited bool
}

func (c *catalog) close() {
	for _, i := range c.items {
		i.file.Close()
	}
	c.items = nil
	c.order = nil
	c.audited = false
}

func (c *catalog) refresh(bucket int64) error {
	if c.bucket != bucket {
		c.close()
		c.bucket = bucket
	}
	if c.items == nil {
		c.items = make(map[string]*index)
		c.scratch = make([]byte, 8192)
	}
	dir := cacheDir(c.root, bucket)
	entries, err := os.ReadDir(dir)
	if errors.Is(err, os.ErrNotExist) {
		c.close()
		return nil
	}
	if err != nil {
		return err
	}
	seen := map[string]bool{}
	c.order = nil
	c.audited = false
	for _, file := range entries {
		id := file.Name()
		if len(id) != 64 {
			continue
		}
		if _, err := hex.DecodeString(id); err != nil || !file.Type().IsRegular() {
			return tracearchive.ErrInvalid
		}
		seen[id] = true
		if old := c.items[id]; old != nil {
			before, err := old.file.Stat()
			after, e := file.Info()
			if err == nil && e == nil && os.SameFile(before, after) && before.Size() == after.Size() {
				c.order = append(c.order, old)
				continue
			}
			old.file.Close()
			delete(c.items, id)
		}
		idx, err := openIndex(filepath.Join(dir, id), bucket)
		if err != nil {
			return err
		}
		c.items[id] = idx
		c.order = append(c.order, idx)
	}
	for id, idx := range c.items {
		if !seen[id] {
			idx.file.Close()
			delete(c.items, id)
		}
	}
	return nil
}

func (c *catalog) find(key [32]byte) (location, bool, error) {
	for _, item := range c.order {
		loc, found, err := item.find(key, c.scratch)
		if err != nil || found {
			return loc, found, err
		}
	}
	return location{}, false, nil
}

type reader struct {
	store   *store
	mu      sync.Mutex
	catalog catalog
	recent  []catalog
	packMu  sync.Mutex
	packs   []readPack
}

type readPack struct {
	key  string
	data []byte
}

// Keep the ordinary interactive reader on small range requests. A separate
// bulk reader can trade a bounded amount of RAM for sequential disk reads.
// Serialize cold misses so simultaneous tools cannot flood the archive disk.
func (r *reader) readRegion(ctx context.Context, key string, p part, start, end int) ([]byte, error) {
	if len(r.packs) == 0 {
		return r.store.readRange(ctx, key, start, end, p.size)
	}
	if start < 0 || end <= start || end > p.size || p.size > maxObjectBytes {
		return nil, tracearchive.ErrInvalid
	}
	r.packMu.Lock()
	defer r.packMu.Unlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	for i, pack := range r.packs {
		if key != pack.key {
			continue
		}
		if len(pack.data) != p.size {
			return nil, tracearchive.ErrInvalid
		}
		copy(r.packs[1:i+1], r.packs[:i])
		r.packs[0] = pack
		return pack.data[start:end:end], nil
	}
	data, err := r.store.readRange(ctx, key, 0, p.size, p.size)
	if err != nil {
		return nil, err
	}
	if sha256.Sum256(data) != p.digest {
		return nil, tracearchive.ErrInvalid
	}
	copy(r.packs[1:], r.packs)
	r.packs[0] = readPack{key, data}
	return data[start:end:end], nil
}

func (r *reader) close() {
	r.catalog.close()
	for i := range r.recent {
		r.recent[i].close()
	}
}

// An hourly detail can point into a legacy daily pack. Keep their checked
// index descriptors open across alternating lookups, without caching bodies.
func (r *reader) useBucket(bucket int64) {
	if r.catalog.bucket == bucket {
		return
	}
	for i := range r.recent {
		if r.recent[i].bucket == bucket {
			r.catalog, r.recent[i] = r.recent[i], r.catalog
			return
		}
	}
	if r.catalog.bucket != 0 {
		if len(r.recent) >= 3 {
			r.recent[0].close()
			r.recent = slices.Delete(r.recent, 0, 1)
		}
		r.recent = append(r.recent, r.catalog)
	}
	r.catalog = catalog{root: r.catalog.root, bucket: bucket}
}

type requestedRegion struct {
	location
	ordinal int
}

func (r *reader) resolve(ctx context.Context, bucket int64, refs []tracearchive.Reference) ([]requestedRegion, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.useBucket(bucket)
	regions := make([]requestedRegion, len(refs))
	for attempt := range 2 {
		if attempt == 1 {
			if err := r.store.syncIndexes(ctx, r.catalog.root, bucket); err != nil {
				return nil, err
			}
		}
		if err := r.catalog.refresh(bucket); err != nil {
			if attempt == 0 {
				r.catalog.close()
				continue
			}
			return nil, err
		}
		found := 0
		for i, ref := range refs {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			loc, ok, err := r.catalog.find(ref.Key())
			if err != nil {
				return nil, err
			}
			if !ok {
				break
			}
			regions[i] = requestedRegion{loc, i}
			found++
		}
		if found == len(refs) {
			return regions, nil
		}
	}
	return nil, tracearchive.ErrUnavailable
}

// The response order follows the manifest, even though nearby compressed
// regions in one pack are coalesced to limit seeks on a rotational disk.
func (r *reader) read(ctx context.Context, bucket int64, refs []tracearchive.Reference) ([][]byte, error) {
	regions, err := r.resolve(ctx, bucket, refs)
	if err != nil {
		return nil, err
	}
	slices.SortFunc(regions, func(a, b requestedRegion) int {
		if a.part.digest == b.part.digest {
			return a.start - b.start
		}
		return bytes.Compare(a.part.digest[:], b.part.digest[:])
	})
	out := make([][]byte, len(regions))
	left := tracearchive.MaxBody
	var source bytes.Reader
	var gz gzip.Reader
	for len(regions) > 0 {
		first := regions[0]
		n, end := 1, first.end
		for n < len(regions) && first.part == regions[n].part && regions[n].start-end <= 48<<10 && regions[n].end-first.start <= 1<<20 {
			end = max(end, regions[n].end)
			n++
		}
		key := objectName("pack", bucket, first.part.digest)
		data, err := r.readRegion(ctx, key, first.part, first.start, end)
		if err != nil {
			return nil, err
		}
		for _, loc := range regions[:n] {
			limit := left
			if len(refs) > 1 {
				limit = min(limit, tracearchive.MaxChunk)
			}
			source.Reset(data[loc.start-first.start : loc.end-first.start])
			if err := gz.Reset(&source); err != nil {
				return nil, tracearchive.ErrInvalid
			}
			raw, err := io.ReadAll(io.LimitReader(&gz, int64(limit)+1))
			if err != nil || gz.Close() != nil || len(raw) > limit || !refs[loc.ordinal].Valid(raw) {
				return nil, tracearchive.ErrInvalid
			}
			left -= len(raw)
			out[loc.ordinal] = raw
		}
		regions = regions[n:]
	}
	return out, nil
}
