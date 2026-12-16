package main

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"iter"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	deltaMagic        = "TD01"
	deltaHeaderSize   = len(deltaMagic) + 4 + sha256.Size
	deltaChunkHeader  = 2 + sha256.Size
	deltaMinChunk     = 2 << 10
	deltaMaxChunk     = 32 << 10
	deltaMaxChunks    = (queueBatchLimit + deltaMinChunk - 1) / deltaMinChunk
	deltaFrameLimit   = deltaHeaderSize + queueBatchLimit + deltaMaxChunks*deltaChunkHeader
	deltaCacheEntries = 65536
)

var (
	errMissingChunk = errors.New("trace delta reference unavailable")
	errDeltaInvalid = errors.New("invalid trace delta")
	// EncodeAll and DecodeAll share bounded, concurrency-safe worker pools.
	deltaEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
		return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithWindowSize(8<<20), zstd.WithSingleSegment(false))
	})
	deltaDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
		return zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(8<<20),
			zstd.WithDecoderMaxMemory(uint64(deltaFrameLimit)))
	})
)

// The high bits of this rolling Gear hash depend only on the last 64 bytes.
// An insertion therefore shifts boundaries locally, not through the whole chat.
var deltaGear = func() [256]uint64 {
	var table [256]uint64
	for i := range table {
		v := uint64(i) + 0x9e3779b97f4a7c15
		v = (v ^ (v >> 30)) * 0xbf58476d1ce4e5b9
		v = (v ^ (v >> 27)) * 0x94d049bb133111eb
		table[i] = v ^ (v >> 31)
	}
	return table
}()

func deltaChunks(data []byte) iter.Seq[[]byte] {
	return func(yield func([]byte) bool) {
		for len(data) > 0 {
			limit := min(deltaMaxChunk, len(data))
			end := limit
			// Periodic input may never cross the cut threshold. In that case
			// prefer a local hash minimum to an offset-dependent forced cut.
			best := ^uint64(0)
			var hash uint64
			for i := deltaMinChunk - 64; i < limit; i++ {
				hash = hash<<1 + deltaGear[data[i]]
				if i+1 >= deltaMinChunk && hash < ^uint64(0)/(6<<10) {
					end = i + 1
					break
				}
				if limit == deltaMaxChunk && i+1 >= deltaMaxChunk/2 && hash < best {
					best, end = hash, i+1
				}
			}
			if !yield(data[:end]) {
				return
			}
			data = data[end:]
		}
	}
}

type deltaDigest = [sha256.Size]byte

type deltaEntry struct {
	digest deltaDigest
	data   []byte
}

// One node per cache. Entries are immutable and are published only by remember
// after a durable receipt. Neither endpoint needs the cache for crash recovery.
type deltaCache struct {
	mu       sync.RWMutex
	maxBytes int
	used     int
	entries  map[deltaDigest]*list.Element
	recent   list.List
}

func newDeltaCache(maxBytes int) *deltaCache {
	return &deltaCache{maxBytes: maxBytes, entries: make(map[deltaDigest]*list.Element)}
}

func (c *deltaCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[deltaDigest]*list.Element)
	c.recent.Init()
	c.used = 0
}

func (c *deltaCache) lookup(digest deltaDigest) []byte {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if e := c.entries[digest]; e != nil {
		return e.Value.(deltaEntry).data
	}
	return nil
}

func (c *deltaCache) remember(plain []byte) {
	if c.maxBytes <= 0 || len(plain) > queueBatchLimit {
		return
	}
	for chunk := range deltaChunks(plain) {
		if len(chunk) > c.maxBytes {
			continue
		}
		digest := sha256.Sum256(chunk)
		c.mu.Lock()
		if e := c.entries[digest]; e != nil {
			c.recent.MoveToFront(e)
		} else {
			for c.used > c.maxBytes-len(chunk) || len(c.entries) >= deltaCacheEntries {
				removed := c.recent.Remove(c.recent.Back()).(deltaEntry)
				delete(c.entries, removed.digest)
				c.used -= len(removed.data)
			}
			c.entries[digest] = c.recent.PushFront(deltaEntry{digest, bytes.Clone(chunk)})
			c.used += len(chunk)
		}
		c.mu.Unlock()
	}
}

// Zstd encloses a version, a big-endian uint32 length, the SHA-256 of the
// reconstructed batch and a sequence of (uint16 size, digest, literal) records.
// A zero size references an earlier literal here or a previously stored chunk.
func (c *deltaCache) encode(plain []byte) ([]byte, error) {
	if len(plain) == 0 || len(plain) > queueBatchLimit {
		return nil, errDeltaInvalid
	}
	encoder, err := deltaEncoder()
	if err != nil {
		return nil, err
	}
	seen := make(map[deltaDigest]bool)
	var records []deltaEntry
	size := deltaHeaderSize
	for chunk := range deltaChunks(plain) {
		digest := sha256.Sum256(chunk)
		if seen[digest] || c.lookup(digest) != nil {
			chunk = nil
		}
		seen[digest] = true
		size += deltaChunkHeader + len(chunk)
		records = append(records, deltaEntry{digest, chunk})
	}
	frame := make([]byte, 0, size)
	frame = append(frame, deltaMagic...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(plain)))
	digest := sha256.Sum256(plain)
	frame = append(frame, digest[:]...)
	for _, record := range records {
		frame = binary.BigEndian.AppendUint16(frame, uint16(len(record.data)))
		frame = append(frame, record.digest[:]...)
		frame = append(frame, record.data...)
	}
	return encoder.EncodeAll(frame, nil), nil
}

func (c *deltaCache) decode(encoded []byte) ([]byte, error) {
	if len(encoded) == 0 || len(encoded) > deltaFrameLimit+1<<20 {
		return nil, errDeltaInvalid
	}
	decoder, err := deltaDecoder()
	if err != nil {
		return nil, err
	}
	frame, err := decoder.DecodeAll(encoded, nil)
	if err != nil || len(frame) < deltaHeaderSize || string(frame[:len(deltaMagic)]) != deltaMagic {
		return nil, errDeltaInvalid
	}
	size := int(binary.BigEndian.Uint32(frame[len(deltaMagic):]))
	if size <= 0 || size > queueBatchLimit {
		return nil, errDeltaInvalid
	}
	expected := deltaDigest(frame[deltaHeaderSize-sha256.Size : deltaHeaderSize])
	frame = frame[deltaHeaderSize:]
	seen := make(map[deltaDigest][]byte)
	plain := make([]byte, 0, size)
	for count := 0; len(frame) > 0; count++ {
		if count >= deltaMaxChunks || len(frame) < deltaChunkHeader {
			return nil, errDeltaInvalid
		}
		n := int(binary.BigEndian.Uint16(frame))
		digest := deltaDigest(frame[2:deltaChunkHeader])
		frame = frame[deltaChunkHeader:]
		if n > deltaMaxChunk || n > len(frame) {
			return nil, errDeltaInvalid
		}
		chunk := frame[:n]
		frame = frame[n:]
		if n == 0 {
			chunk = seen[digest]
			if chunk == nil {
				chunk = c.lookup(digest)
			}
			if chunk == nil {
				return nil, errMissingChunk
			}
		} else if sha256.Sum256(chunk) != digest {
			return nil, errDeltaInvalid
		}
		if len(chunk) > size-len(plain) || (len(chunk) < deltaMinChunk && len(frame) > 0) {
			return nil, errDeltaInvalid
		}
		seen[digest] = chunk
		plain = append(plain, chunk...)
	}
	if len(plain) != size || sha256.Sum256(plain) != expected {
		return nil, errDeltaInvalid
	}
	return plain, nil
}
