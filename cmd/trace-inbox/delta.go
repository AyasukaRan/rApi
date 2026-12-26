package main

import (
	"bytes"
	"container/list"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"iter"
	"strconv"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	deltaMagic         = "TD01"
	deltaMagicV2       = "TD02"
	deltaHeaderSize    = len(deltaMagic) + 4 + sha256.Size
	deltaChunkHeader   = 2 + sha256.Size
	deltaMinChunk      = 2 << 10
	deltaMaxChunk      = 32 << 10
	deltaMaxChunks     = (queueBatchLimit + deltaMinChunk - 1) / deltaMinChunk
	deltaFrameLimit    = deltaHeaderSize + queueBatchLimit + deltaMaxChunks*deltaChunkHeader
	deltaCacheEntries  = 65536
	defaultSenderMiB   = 320
	defaultReceiverMiB = 480
	maxHistoryMiB      = 4096
)

var (
	errMissingChunk = errors.New("trace delta reference unavailable")
	errDeltaInvalid = errors.New("invalid trace delta")
	// EncodeAll and DecodeAll share bounded, concurrency-safe worker pools.
	deltaEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
		return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedBetterCompression),
			zstd.WithWindowSize(8<<20), zstd.WithSingleSegment(false))
	})
	deltaDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
		return zstd.NewReader(nil, zstd.WithDecoderConcurrency(1), zstd.WithDecoderMaxWindow(8<<20),
			zstd.WithDecoderMaxMemory(uint64(deltaFrameLimit)), zstd.WithDecoderDicts(traceDictionary))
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
	size   int
	data   []byte
}

// A sender only tracks the receiver's known digests and logical byte budget.
// A receiver also keeps the immutable bytes needed to expand a reference.
type deltaCache struct {
	mu         sync.RWMutex
	maxBytes   int
	maxEntries int
	used       int
	entries    map[deltaDigest]*list.Element
	recent     list.List
}

func newDeltaCache(maxBytes int) *deltaCache {
	return &deltaCache{maxBytes: maxBytes, maxEntries: deltaCacheEntries, entries: make(map[deltaDigest]*list.Element)}
}

func (c *deltaCache) reset() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.entries = make(map[deltaDigest]*list.Element)
	c.recent.Init()
	c.used = 0
}

func (c *deltaCache) lookup(digest deltaDigest) deltaEntry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if e := c.entries[digest]; e != nil {
		return e.Value.(deltaEntry)
	}
	return deltaEntry{}
}

func (c *deltaCache) insert(item deltaEntry) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if item.size > c.maxBytes {
		return
	}
	if e := c.entries[item.digest]; e != nil {
		c.recent.MoveToFront(e)
		return
	}
	c.makeRoom(item.size, 1)
	item.data = bytes.Clone(item.data)
	c.entries[item.digest] = c.recent.PushFront(item)
	c.used += item.size
}

// The caller holds mu. Shrinking after a peer downgrade must also evict
// entries when the next receipt only references previously known chunks.
func (c *deltaCache) makeRoom(bytes, entries int) {
	for c.used > c.maxBytes-bytes || len(c.entries) > c.maxEntries-entries {
		removed := c.recent.Remove(c.recent.Back()).(deltaEntry)
		delete(c.entries, removed.digest)
		c.used -= removed.size
	}
}

// Only the signed durable receipt can advertise a wider reference window.
// Keep at least 25% spare at the receiver for out-of-order delivery and ACKs.
func (c *deltaCache) setSenderHistory(localMiB, peerMiB int) {
	size := defaultSenderMiB
	if localMiB >= defaultReceiverMiB && localMiB <= maxHistoryMiB &&
		peerMiB > defaultReceiverMiB && peerMiB <= maxHistoryMiB && strconv.IntSize == 64 {
		size = min(localMiB, peerMiB*3/4)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.maxBytes = size << 20
	c.maxEntries = max(48<<10, size*128)
	c.makeRoom(0, 0)
}

func (c *deltaCache) remember(plain []byte) {
	if c.maxBytes <= 0 || len(plain) > queueBatchLimit {
		return
	}
	for chunk := range deltaChunks(plain) {
		c.insert(deltaEntry{digest: sha256.Sum256(chunk), size: len(chunk), data: chunk})
	}
}

type deltaRecord struct {
	digest  deltaDigest
	size    int
	literal bool
}

// Advance the sender's LRU in the original chunk order only after a verified
// durable receipt. Records contain no references to the expanded request.
func (c *deltaCache) acknowledge(records []deltaRecord) {
	for _, r := range records {
		c.insert(deltaEntry{digest: r.digest, size: r.size})
	}
}

// Zstd encloses a version, a big-endian uint32 length, the SHA-256 of the
// reconstructed batch and a sequence of (uint16 size, digest, literal) records.
// A zero size references an earlier literal here or a previously stored chunk.
func (c *deltaCache) encode(plain []byte) ([]byte, []deltaRecord, error) {
	if len(plain) == 0 || len(plain) > queueBatchLimit {
		return nil, nil, errDeltaInvalid
	}
	encoder, err := deltaEncoder()
	if err != nil {
		return nil, nil, err
	}
	hint := len(plain) / (8 << 10)
	seen := make(map[deltaDigest]bool, hint)
	records := make([]deltaRecord, 0, hint)
	size := deltaHeaderSize
	for chunk := range deltaChunks(plain) {
		digest := sha256.Sum256(chunk)
		literal := !seen[digest] && c.lookup(digest).size == 0
		if literal {
			size += len(chunk)
		}
		seen[digest] = true
		size += deltaChunkHeader
		records = append(records, deltaRecord{digest: digest, size: len(chunk), literal: literal})
	}
	frame := make([]byte, 0, size)
	frame = append(frame, deltaMagic...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(plain)))
	digest := sha256.Sum256(plain)
	frame = append(frame, digest[:]...)
	for _, record := range records {
		n := 0
		if record.literal {
			n = record.size
		}
		frame = binary.BigEndian.AppendUint16(frame, uint16(n))
		frame = append(frame, record.digest[:]...)
		frame = append(frame, plain[:n]...)
		plain = plain[record.size:]
	}
	return encoder.EncodeAll(frame, nil), records, nil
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
	if err != nil || len(frame) < deltaHeaderSize {
		return nil, errDeltaInvalid
	}
	format := string(frame[:len(deltaMagic)])
	size := int(binary.BigEndian.Uint32(frame[len(deltaMagic):]))
	if size <= 0 || size > queueBatchLimit {
		return nil, errDeltaInvalid
	}
	expected := deltaDigest(frame[deltaHeaderSize-sha256.Size : deltaHeaderSize])
	frame = frame[deltaHeaderSize:]
	var plain []byte
	switch format {
	case deltaMagic:
		plain, err = c.decodeV1Frame(frame, size)
	case deltaMagicV2:
		plain, err = c.decodeV2Frame(frame, size)
	default:
		return nil, errDeltaInvalid
	}
	if err != nil {
		return nil, err
	}
	if len(plain) != size || sha256.Sum256(plain) != expected {
		return nil, errDeltaInvalid
	}
	return plain, nil
}

func (c *deltaCache) decodeV1Frame(frame []byte, size int) ([]byte, error) {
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
				chunk = c.lookup(digest).data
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
	return plain, nil
}
