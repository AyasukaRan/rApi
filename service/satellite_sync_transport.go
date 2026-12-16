package service

import (
	"bytes"
	"compress/gzip"
	"errors"
	"io"

	tracegzip "github.com/klauspost/compress/gzip"
)

var ErrSatelliteSyncBodyTooLarge = errors.New("satellite sync body exceeds limit")

// TraceGzipCodec names the exact gzip byte representation reconstructed from
// trace deltas. Change it if the pinned compressor or its settings change.
const TraceGzipCodec = "kp-1"

// EncodeSatelliteTraceBody must produce the same signed bytes on different Go
// toolchains. Use the module-pinned compressor, one write and a fixed header.
func EncodeSatelliteTraceBody(body []byte) ([]byte, error) {
	return encodeSatelliteGzip(body, true)
}

// EncodeSatelliteSyncBody compresses background replication, never the relay
// request path. Signatures continue to cover the original JSON bytes so older
// peers and HTTP transports that automatically decompress remain compatible.
func EncodeSatelliteSyncBody(body []byte) ([]byte, error) {
	return encodeSatelliteGzip(body, false)
}

func encodeSatelliteGzip(body []byte, trace bool) ([]byte, error) {
	if int64(len(body)) > SatelliteSyncBodyLimit {
		return nil, ErrSatelliteSyncBodyTooLarge
	}
	var compressed bytes.Buffer
	var writer io.WriteCloser
	var err error
	if trace {
		writer, err = tracegzip.NewWriterLevel(&compressed, tracegzip.BestSpeed)
	} else {
		writer, err = gzip.NewWriterLevel(&compressed, gzip.BestSpeed)
	}
	if err != nil {
		return nil, err
	}
	if _, err := writer.Write(body); err != nil {
		return nil, err
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	if int64(compressed.Len()) > SatelliteSyncBodyLimit {
		return nil, ErrSatelliteSyncBodyTooLarge
	}
	return compressed.Bytes(), nil
}

// DecodeSatelliteSyncBody bounds both wire and expanded sizes. The admission
// credential is checked before calling this for an incoming request.
func DecodeSatelliteSyncBody(body []byte, encoding string) ([]byte, error) {
	if int64(len(body)) > SatelliteSyncBodyLimit {
		return nil, ErrSatelliteSyncBodyTooLarge
	}
	if encoding == "" || encoding == "identity" {
		return body, nil
	}
	if encoding != "gzip" {
		return nil, errors.New("unsupported satellite sync encoding")
	}
	reader, err := gzip.NewReader(bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	defer reader.Close()
	decoded, err := io.ReadAll(io.LimitReader(reader, SatelliteSyncBodyLimit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(decoded)) > SatelliteSyncBodyLimit {
		return nil, ErrSatelliteSyncBodyTooLarge
	}
	return decoded, nil
}
