package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

// Each index is itself a committed, immutable S3 object. The SSD copy is a
// disposable read accelerator. Entries are sorted by the scoped digest, with
// a short directory so cold lookups need just one small SSD read per segment.
const (
	magic          = "RAPIAR01"
	maxObjectBytes = 64 << 20
	maxRecords     = 1 << 20
	maxPacks       = 4096
	prefixCount    = 1 << 14
	headerBytes    = 24 + (prefixCount+1)*4
	entryBytes     = 44
)

var order = binary.BigEndian

type part struct {
	digest [32]byte
	size   int
}
type location struct {
	part       part
	start, end int
	index      *index
	row        int
}

type entry [entryBytes]byte

func group(id [32]byte) int { return int(order.Uint16(id[:])) >> 2 }

type segment struct {
	parts   []part
	entries []entry
}

func (s *segment) encode(bucket int64) ([]byte, error) {
	if len(s.entries) == 0 || len(s.entries) > maxRecords || len(s.parts) == 0 || len(s.parts) > maxPacks {
		return nil, tracearchive.ErrInvalid
	}
	slices.SortFunc(s.entries, func(a, b entry) int { return bytes.Compare(a[:32], b[:32]) })
	buf := make([]byte, headerBytes+len(s.parts)*36, headerBytes+len(s.parts)*36+len(s.entries)*entryBytes)
	copy(buf, magic)
	order.PutUint64(buf[8:], uint64(bucket))
	order.PutUint32(buf[16:], uint32(len(s.entries)))
	order.PutUint32(buf[20:], uint32(len(s.parts)))
	for i, p := range s.parts {
		dst := buf[headerBytes+i*36:]
		copy(dst, p.digest[:])
		order.PutUint32(dst[32:], uint32(p.size))
	}
	next := 0
	for i, row := range s.entries {
		if i > 0 && bytes.Equal(row[:32], s.entries[i-1][:32]) {
			return nil, errors.New("duplicate archive index key")
		}
		for next <= group([32]byte(row[:32])) {
			order.PutUint32(buf[24+next*4:], uint32(i))
			next++
		}
		buf = append(buf, row[:]...)
	}
	for ; next <= prefixCount; next++ {
		order.PutUint32(buf[24+next*4:], uint32(len(s.entries)))
	}
	return buf, nil
}

type index struct {
	file    *os.File
	parts   []part
	starts  []uint32
	count   int
	base    int64
	memory  []byte
	checked []bool
}

func openIndex(path string, bucket int64) (*index, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	idx := &index{file: f}
	if err := idx.validate(filepath.Base(path), bucket); err != nil {
		f.Close()
		return nil, err
	}
	return idx, nil
}

func (i *index) validate(id string, bucket int64) error {
	stat, err := i.file.Stat()
	if err != nil {
		return err
	}
	if !stat.Mode().IsRegular() || stat.Size() < headerBytes || stat.Size() > maxObjectBytes {
		return tracearchive.ErrInvalid
	}
	sum := sha256.New()
	if _, err := io.Copy(sum, i.file); err != nil {
		return err
	}
	if hex.EncodeToString(sum.Sum(nil)) != id {
		return tracearchive.ErrInvalid
	}
	header := make([]byte, headerBytes)
	if _, err := i.file.ReadAt(header, 0); err != nil {
		return err
	}
	count, n := int(order.Uint32(header[16:])), int(order.Uint32(header[20:]))
	if string(header[:8]) != magic || order.Uint64(header[8:]) != uint64(bucket) || count < 1 || count > maxRecords || n < 1 || n > maxPacks ||
		stat.Size() != int64(headerBytes+n*36+count*entryBytes) {
		return tracearchive.ErrInvalid
	}
	i.count, i.base = count, int64(headerBytes+n*36)
	i.starts = make([]uint32, prefixCount+1)
	for j := range i.starts {
		i.starts[j] = order.Uint32(header[24+j*4:])
		if int(i.starts[j]) > count || j > 0 && i.starts[j] < i.starts[j-1] || j == 0 && i.starts[j] != 0 {
			return tracearchive.ErrInvalid
		}
	}
	if int(i.starts[prefixCount]) != count {
		return tracearchive.ErrInvalid
	}
	table := make([]byte, n*36)
	if _, err := i.file.ReadAt(table, headerBytes); err != nil {
		return err
	}
	i.parts = make([]part, n)
	for j := range i.parts {
		p := table[j*36:]
		i.parts[j] = part{[32]byte(p[:32]), int(order.Uint32(p[32:]))}
		if i.parts[j].size <= 0 || i.parts[j].size > maxObjectBytes {
			return tracearchive.ErrInvalid
		}
	}
	return nil
}

func (i *index) find(key [32]byte, scratch []byte) (location, bool, error) {
	g := group(key)
	start, n := i.starts[g], int(i.starts[g+1]-i.starts[g])
	if n == 0 {
		return location{}, false, nil
	}
	if n > 4096 {
		return location{}, false, tracearchive.ErrInvalid
	}
	var data []byte
	if i.memory != nil {
		data = i.memory[int(start)*entryBytes : (int(start)+n)*entryBytes]
	} else {
		if cap(scratch) < n*entryBytes {
			scratch = make([]byte, n*entryBytes)
		}
		data = scratch[:n*entryBytes]
		if _, err := i.file.ReadAt(data, i.base+int64(start)*entryBytes); err != nil {
			return location{}, false, err
		}
	}
	j := sort.Search(n, func(pos int) bool { return bytes.Compare(data[pos*entryBytes:pos*entryBytes+32], key[:]) >= 0 })
	if j == n {
		return location{}, false, nil
	}
	r := data[j*entryBytes:]
	if !bytes.Equal(r[:32], key[:]) {
		return location{}, false, nil
	}
	p, off, length := int(order.Uint32(r[32:])), int(order.Uint32(r[36:])), int(order.Uint32(r[40:]))
	if p < 0 || p >= len(i.parts) || length < 1 || off < 0 || int64(off)+int64(length) > int64(i.parts[p].size) {
		return location{}, false, tracearchive.ErrInvalid
	}
	return location{i.parts[p], off, off + length, i, int(start) + j}, true, nil
}

func cacheDir(root string, bucket int64) string {
	return filepath.Join(root, strconv.FormatInt(bucket, 10))
}

func installIndex(root string, bucket int64, id string, data []byte) error {
	if hashString(data) != id {
		return tracearchive.ErrInvalid
	}
	dir := cacheDir(root, bucket)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".pending-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, werr := f.Write(data)
	err = errors.Join(werr, f.Sync(), f.Close())
	if err != nil {
		return err
	}
	if err = os.Rename(f.Name(), filepath.Join(dir, id)); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// Rebuild a missing or damaged SSD index only from a digest-verified S3 copy.
func (s *store) syncIndexes(ctx context.Context, root string, bucket int64) error {
	pre := prefix("index", bucket)
	return s.list(ctx, pre, func(key string, size int64) error {
		id, ok := strings.CutPrefix(key, pre)
		if !ok || len(id) != 64 || size <= 0 || size > maxObjectBytes {
			return tracearchive.ErrInvalid
		}
		if _, err := hex.DecodeString(id); err != nil {
			return tracearchive.ErrInvalid
		}
		idx, err := openIndex(filepath.Join(cacheDir(root, bucket), id), bucket)
		if err == nil {
			return idx.file.Close()
		}
		raw, err := s.readRange(ctx, key, 0, int(size), int(size))
		if err != nil {
			return err
		}
		return installIndex(root, bucket, id, raw)
	})
}
