package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

type builder struct {
	store                       *store
	root                        string
	bucket                      int64
	current                     segment
	data                        []byte
	packed, raw, added, objects int64
	rate                        int64
	started                     time.Time
	// Publishing an index follows full object verification. No SQL reference
	// can be retired by the staging pass, even after successful publication.
}

func (b *builder) add(ctx context.Context, ref tracearchive.Reference, compressed []byte, rawSize int) error {
	if rawSize <= 0 || rawSize > tracearchive.MaxBody || len(compressed) == 0 || len(compressed) > maxObjectBytes {
		return tracearchive.ErrInvalid
	}
	if len(b.data)+len(compressed) > cap(b.data) {
		if err := b.flush(ctx); err != nil {
			return err
		}
		if len(b.current.parts) == maxPacks {
			if err := b.commit(ctx); err != nil {
				return err
			}
		}
	}
	if b.data == nil {
		b.data = make([]byte, 0, maxObjectBytes)
	}
	var e entry
	copy(e[:32], ref[:32])
	order.PutUint32(e[32:], uint32(len(b.current.parts)))
	order.PutUint32(e[36:], uint32(len(b.data)))
	order.PutUint32(e[40:], uint32(len(compressed)))
	b.data = append(b.data, compressed...)
	b.current.entries = append(b.current.entries, e)
	b.added++
	b.raw += int64(rawSize)
	if len(b.current.entries) == maxRecords {
		return b.commit(ctx)
	}
	return nil
}

func (b *builder) flush(ctx context.Context) error {
	if len(b.data) == 0 {
		return nil
	}
	p := part{sha256.Sum256(b.data), len(b.data)}
	if err := b.store.putVerified(ctx, objectName("pack", b.bucket, p.digest), b.data); err != nil {
		return err
	}
	b.current.parts = append(b.current.parts, p)
	b.packed += int64(p.size)
	b.objects++
	b.data = b.data[:0]
	if b.rate > 0 {
		target := time.Duration(float64(b.packed) / float64(b.rate) * float64(time.Second))
		if delay := target - time.Since(b.started); delay > 0 {
			timer := time.NewTimer(delay)
			defer timer.Stop()
			select {
			case <-timer.C:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
	}
	return nil
}

func (b *builder) commit(ctx context.Context) error {
	if len(b.current.entries) == 0 {
		return nil
	}
	if err := b.flush(ctx); err != nil {
		return err
	}
	blob, err := b.current.encode(b.bucket)
	if err != nil {
		return err
	}
	id := hashString(blob)
	if err = b.store.putVerified(ctx, prefix("index", b.bucket)+id, blob); err != nil {
		return err
	}
	if err = installIndex(b.root, b.bucket, id, blob); err != nil {
		return err
	}
	idx, err := openIndex(cacheDir(b.root, b.bucket)+"/"+id, b.bucket)
	if err != nil {
		return err
	}
	if err = idx.file.Close(); err != nil {
		return err
	}
	b.current = segment{}
	return nil
}

func (c *catalog) verifyObjects(ctx context.Context, s *store) error {
	if len(c.items) == 0 {
		return errors.New("no committed archive index")
	}
	for id, idx := range c.items {
		if err := s.verify(ctx, prefix("index", c.bucket)+id, idx.base+int64(idx.count)*entryBytes); err != nil {
			return err
		}
		for _, p := range idx.parts {
			if err := s.verify(ctx, objectName("pack", c.bucket, p.digest), int64(p.size)); err != nil {
				return err
			}
		}
	}
	return nil
}
