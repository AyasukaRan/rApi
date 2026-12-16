package main

import (
	"bytes"
	"encoding/binary"
)

const (
	maxEventSpan  = 12 << 20
	maxEventLines = 128
	maxEventSize  = 4096
)

func escapedEventLength(data []byte) int {
	if len(data) < 48 || !bytes.HasPrefix(data, []byte("data: {")) {
		return 0
	}
	head := data[:min(len(data), maxEventSize)]
	mark := bytes.Index(head, []byte("\\n\\n"))
	if mark >= 44 && head[mark-1] == '}' {
		return mark + 4
	}
	mark = bytes.Index(head, []byte("\\r\\n\\r\\n"))
	if mark >= 44 && head[mark-1] == '}' {
		return mark + 8
	}
	return 0
}

// Factor byte-identical prefixes/suffixes of adjacent SSE events inside a
// serialized JSON string. Keep every differing byte, including escape forms.
func packEvents(src []byte) []byte {
	if len(src) < 384 || len(src) > maxEventSpan {
		return nil
	}
	var out []byte
	var spans [maxEventLines][]byte
	base, invalid := 0, 0
	for cursor := 0; cursor < len(src); {
		i := bytes.Index(src[cursor:], []byte("data: {"))
		if i < 0 {
			break
		}
		start := cursor + i
		data := src[start:]
		size := escapedEventLength(data)
		if size == 0 {
			// Stop scanning on repeated misleading markers in unstructured text.
			invalid += min(len(data), maxEventSize)
			if invalid > len(src)*2 {
				break
			}
			cursor = start + 7
			continue
		}
		first := data[:size]
		spans[0] = first
		left, right := 0, 0
		count, used := 1, size
		for count < maxEventLines && used < len(data) {
			n := escapedEventLength(data[used:])
			if n == 0 {
				break
			}
			v := data[used : used+n]
			capHead := min(n, len(first))
			if count > 1 {
				capHead = min(left, capHead)
			}
			a, b := 0, 0
			for a < capHead && first[a] == v[a] {
				a++
			}
			capTail := min(n, len(first)) - a
			if count > 1 {
				capTail = min(right, capTail)
			}
			for b < capTail && first[len(first)-b-1] == v[n-b-1] {
				b++
			}
			if a+b < 40 {
				break
			}
			left, right = a, b
			spans[count] = v
			count++
			used += n
		}
		cursor = start + used
		if count < 6 {
			continue
		}
		if len(out)+start-base > len(src)*3/4 {
			return nil
		}
		if start > base {
			out = binary.AppendUvarint(out, uint64(start-base)*2)
			out = append(out, src[base:start]...)
		}
		out = binary.AppendUvarint(out, uint64(count*2+1))
		out = binary.AppendUvarint(out, uint64(left))
		out = binary.AppendUvarint(out, uint64(right))
		out = append(out, first[:left]...)
		out = append(out, first[len(first)-right:]...)
		for _, v := range spans[:count] {
			out = binary.AppendUvarint(out, uint64(len(v)-left-right))
		}
		for _, v := range spans[:count] {
			out = append(out, v[left:len(v)-right]...)
		}
		base = cursor
	}
	if base == 0 || len(out)+len(src)-base > len(src)*3/4 {
		return nil
	}
	if base < len(src) {
		out = binary.AppendUvarint(out, uint64(len(src)-base)*2)
		out = append(out, src[base:]...)
	}
	if len(out)*4 > len(src)*3 {
		return nil
	}
	return out
}

func unpackEvents(dst, encoded []byte, size int) ([]byte, error) {
	if size <= 0 || size > maxEventSpan || size > cap(dst)-len(dst) {
		return nil, errDeltaInvalid
	}
	end := len(dst) + size
	var lens [maxEventLines]int
	for len(encoded) > 0 {
		tag, k := binary.Uvarint(encoded)
		if k <= 0 || tag < 2 || tag > uint64(size)*2+1 {
			return nil, errDeltaInvalid
		}
		count := int(tag >> 1)
		encoded = encoded[k:]
		if tag&1 == 0 {
			if count > end-len(dst) || count > len(encoded) {
				return nil, errDeltaInvalid
			}
			dst = append(dst, encoded[:count]...)
			encoded = encoded[count:]
			continue
		}
		if count < 6 || count > maxEventLines {
			return nil, errDeltaInvalid
		}
		left, k := binary.Uvarint(encoded)
		if k <= 0 || left > maxEventSize {
			return nil, errDeltaInvalid
		}
		encoded = encoded[k:]
		right, k := binary.Uvarint(encoded)
		if k <= 0 || right > maxEventSize {
			return nil, errDeltaInvalid
		}
		encoded = encoded[k:]
		hdr := int(left + right)
		if hdr < 40 || hdr > maxEventSize || hdr > len(encoded) || hdr*count > end-len(dst) {
			return nil, errDeltaInvalid
		}
		prefix, suffix := encoded[:int(left)], encoded[int(left):hdr]
		encoded = encoded[hdr:]
		extras := 0
		for i := range count {
			n, z := binary.Uvarint(encoded)
			if z <= 0 || n > uint64(maxEventSize-hdr) {
				return nil, errDeltaInvalid
			}
			lens[i] = int(n)
			extras += int(n)
			encoded = encoded[z:]
		}
		if extras > len(encoded) || extras+count*hdr > end-len(dst) {
			return nil, errDeltaInvalid
		}
		for _, sz := range lens[:count] {
			dst = append(dst, prefix...)
			dst = append(dst, encoded[:sz]...)
			dst = append(dst, suffix...)
			encoded = encoded[sz:]
		}
	}
	if len(dst) != end {
		return nil, errDeltaInvalid
	}
	return dst, nil
}
