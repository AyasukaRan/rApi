package main

import (
	"crypto/sha256"
	_ "embed"
	"encoding/binary"
	"sync"

	"github.com/klauspost/compress/zstd"
)

// Fixed zstd dictionary 0x72617069 trained only on 384 synthetic trace
// batches (chat requests and escaped SSE responses). Its bytes are part of
// the TD02 wire format. Never train this dictionary on captured requests.
//
//go:embed trace-v2.dict
var traceDictionary []byte

const dictionaryFrameLimit = 128 << 10

var dictEncoder = sync.OnceValues(func() (*zstd.Encoder, error) {
	return zstd.NewWriter(nil, zstd.WithEncoderConcurrency(1), zstd.WithEncoderLevel(zstd.SpeedBetterCompression),
		zstd.WithWindowSize(dictionaryFrameLimit), zstd.WithSingleSegment(false), zstd.WithEncoderDict(traceDictionary))
})

// TD02 follows the size and SHA-256 with a big-endian uint32 command length,
// then commands and contiguous literal data. The low two bits of each varint
// select the operation. Only cross-batch references carry a full digest.
const (
	opLiteral = iota
	opLocal
	opHistory
	opEvents
)

type deltaCommand struct {
	kind   int
	off, n int
	key    deltaDigest
	packed []byte
}

func (c *deltaCache) encodeV2(src []byte) ([]byte, []deltaRecord, error) {
	if len(src) == 0 || len(src) > queueBatchLimit {
		return nil, nil, errDeltaInvalid
	}
	hint := len(src) / (8 << 10)
	records := make([]deltaRecord, 0, hint)
	index := make(map[deltaDigest]int, hint)
	ops := make([]deltaCommand, 0, hint)
	pos := 0
	literalBytes := 0
	for part := range deltaChunks(src) {
		sum := sha256.Sum256(part)
		n := len(part)
		from, local := index[sum]
		mode := opLiteral
		switch {
		case local:
			mode = opLocal
		case c.lookup(sum).size != 0:
			mode = opHistory
		default:
			literalBytes += n
		}
		if !local {
			index[sum] = pos
		}
		records = append(records, deltaRecord{digest: sum, size: n, literal: mode == opLiteral})
		if mode == opLiteral {
			from = pos
		}
		if len(ops) > 0 && mode != opHistory {
			last := &ops[len(ops)-1]
			if last.kind == mode && last.off+last.n == from && (mode == opLiteral || from+n <= pos-last.n) {
				last.n += n
				pos += n
				continue
			}
		}
		ops = append(ops, deltaCommand{kind: mode, off: from, n: n, key: sum})
		pos += n
	}
	frame := make([]byte, 0, deltaHeaderSize+4+deltaChunkHeader*len(ops)+literalBytes)
	frame = append(frame, deltaMagicV2...)
	frame = binary.BigEndian.AppendUint32(frame, uint32(len(src)))
	whole := sha256.Sum256(src)
	frame = append(frame, whole[:]...)
	frame = binary.BigEndian.AppendUint32(frame, 0)
	for i := range ops {
		op := &ops[i]
		if op.kind == opLiteral {
			op.packed = packEvents(src[op.off : op.off+op.n])
			if len(op.packed) != 0 {
				op.kind = opEvents
			}
		}
		if op.kind == opHistory {
			frame = append(frame, opHistory)
			frame = append(frame, op.key[:]...)
			continue
		}
		frame = binary.AppendUvarint(frame, uint64(op.n)<<2|uint64(op.kind))
		if op.kind == opEvents {
			frame = binary.AppendUvarint(frame, uint64(len(op.packed)))
		}
		if op.kind == opLocal {
			frame = binary.AppendUvarint(frame, uint64(op.off))
		}
	}
	binary.BigEndian.PutUint32(frame[deltaHeaderSize:], uint32(len(frame)-deltaHeaderSize-4))
	for _, op := range ops {
		if op.kind == opLiteral {
			frame = append(frame, src[op.off:op.off+op.n]...)
		} else if op.kind == opEvents {
			frame = append(frame, op.packed...)
		}
	}
	if len(frame) > deltaFrameLimit {
		return nil, nil, errDeltaInvalid
	}
	getEncoder := deltaEncoder
	if len(frame) <= dictionaryFrameLimit {
		getEncoder = dictEncoder
	}
	enc, err := getEncoder()
	if err != nil {
		return nil, nil, err
	}
	return enc.EncodeAll(frame, nil), records, nil
}

func (c *deltaCache) decodeV2Frame(buf []byte, size int) ([]byte, error) {
	if len(buf) < 4 {
		return nil, errDeltaInvalid
	}
	nn := int(binary.BigEndian.Uint32(buf))
	buf = buf[4:]
	if nn <= 0 || nn > len(buf) || nn > deltaMaxChunks*deltaChunkHeader {
		return nil, errDeltaInvalid
	}
	cmd, literals := buf[:nn], buf[nn:]
	out := make([]byte, 0, size)
	for i := 0; len(cmd) > 0; i++ {
		if i >= deltaMaxChunks {
			return nil, errDeltaInvalid
		}
		tag, k := binary.Uvarint(cmd)
		if k <= 0 || tag > (uint64(size)<<2|3) {
			return nil, errDeltaInvalid
		}
		cmd = cmd[k:]
		n := int(tag >> 2)
		if n > size-len(out) {
			return nil, errDeltaInvalid
		}
		switch tag & 3 {
		case opLiteral:
			if n < 1 || n > len(literals) {
				return nil, errDeltaInvalid
			}
			out = append(out, literals[:n]...)
			literals = literals[n:]
		case opEvents:
			length, k := binary.Uvarint(cmd)
			if k <= 0 || length == 0 || length > uint64(len(literals)) || length >= uint64(n) {
				return nil, errDeltaInvalid
			}
			cmd = cmd[k:]
			var err error
			out, err = unpackEvents(out, literals[:length], n)
			if err != nil {
				return nil, err
			}
			literals = literals[length:]
		case opLocal:
			off, k := binary.Uvarint(cmd)
			if k <= 0 || n < 1 || n > len(out) || off > uint64(len(out)-n) {
				return nil, errDeltaInvalid
			}
			cmd = cmd[k:]
			out = append(out, out[int(off):int(off)+n]...)
		case opHistory:
			if n != 0 || len(cmd) < sha256.Size {
				return nil, errDeltaInvalid
			}
			ref := deltaDigest(cmd[:sha256.Size])
			cmd = cmd[sha256.Size:]
			chunk := c.lookup(ref).data
			if len(chunk) == 0 {
				return nil, errMissingChunk
			}
			if len(chunk) > size-len(out) {
				return nil, errDeltaInvalid
			}
			out = append(out, chunk...)
		default:
			return nil, errDeltaInvalid
		}
	}
	if len(literals) != 0 || len(out) != size {
		return nil, errDeltaInvalid
	}
	return out, nil
}
