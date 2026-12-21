// Package tracearchive provides the private, read-only transport used to
// resolve archived trace bodies. The gateway never receives S3 credentials.
package tracearchive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"strconv"
	"time"
)

const (
	Hour           = 3600
	Day            = 24 * Hour
	MaxBody        = 32 << 20
	MaxChunk       = 32 << 10
	MaxRecords     = MaxBody/(2<<10) + 1
	Socket         = "/data/trace-archive/read.sock"
	InlineEncoding = "s3_text_v1"
)

// The lookup key binds the content hash to an owner or a single trace leg.
// The second half is used for end-to-end plaintext verification.
type Reference [64]byte

func NewReference(scope, digest string) (Reference, error) {
	var ref Reference
	if len(scope) == 0 || len(scope) > 128 || len(digest) != 64 {
		return ref, errors.New("invalid archive reference")
	}
	if _, err := hex.Decode(ref[32:], []byte(digest)); err != nil {
		return ref, errors.New("invalid archive digest")
	}
	key := sha256.Sum256(append([]byte(scope+"\x00"), ref[32:]...))
	copy(ref[:32], key[:])
	return ref, nil
}

func (r Reference) Valid(body []byte) bool {
	return len(body) > 0 && sha256.Sum256(body) == [32]byte(r[32:])
}

func (r Reference) Key() [32]byte { return [32]byte(r[:32]) }

func LegScope(id string, seq, row int) string {
	return "leg:" + id + ":" + strconv.Itoa(seq) + ":" + strconv.Itoa(row)
}

var ErrUnavailable = errors.New("trace archive unavailable")
var ErrInvalid = errors.New("trace archive integrity failure")

func Client(socket string) *http.Client {
	dialer := net.Dialer{Timeout: time.Second}
	return &http.Client{
		Timeout:       45 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
				return dialer.DialContext(ctx, "unix", socket)
			},
			DisableCompression: true, MaxConnsPerHost: 6, MaxIdleConnsPerHost: 3, IdleConnTimeout: 15 * time.Second,
		},
	}
}

var gatewayClient = Client(Socket)

// Only attempt the optional local handoff on a genuine miss. No negative
// capability cache: the reader can start after a gateway or be restarted.
func Fetch(ctx context.Context, bucket int64, refs []Reference, limit int) ([][]byte, error) {
	socket, client := Socket, gatewayClient
	if path := os.Getenv("TRACE_ARCHIVE_SOCKET"); path != "" {
		socket, client = path, Client(path)
		defer client.CloseIdleConnections()
	}
	if info, err := os.Lstat(socket); err != nil || info.Mode()&os.ModeSocket == 0 {
		return nil, ErrUnavailable
	}
	return Read(ctx, client, bucket, refs, limit)
}

func Read(ctx context.Context, client *http.Client, bucket int64, refs []Reference, limit int) ([][]byte, error) {
	if bucket < 0 || bucket%Hour != 0 || len(refs) == 0 || len(refs) > MaxRecords || limit <= 0 || limit > MaxBody {
		return nil, ErrInvalid
	}
	buf := make([]byte, 0, len(refs)*64)
	for i := range refs {
		buf = append(buf, refs[i][:]...)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://archive/v1/read/"+strconv.FormatInt(bucket, 10), bytes.NewReader(buf))
	if err != nil {
		return nil, ErrInvalid
	}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, ErrUnavailable
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, ErrUnavailable
	}
	result := make([][]byte, len(refs))
	for i := range refs {
		var header [4]byte
		if _, err = io.ReadFull(resp.Body, header[:]); err != nil {
			return nil, ErrInvalid
		}
		size := int(binary.BigEndian.Uint32(header[:]))
		if size <= 0 || size > limit || (len(refs) > 1 && size > MaxChunk) {
			return nil, ErrInvalid
		}
		result[i] = make([]byte, size)
		if _, err = io.ReadFull(resp.Body, result[i]); err != nil || !refs[i].Valid(result[i]) {
			return nil, ErrInvalid
		}
		limit -= size
	}
	if _, err = io.CopyN(io.Discard, resp.Body, 1); err != io.EOF {
		return nil, ErrInvalid
	}
	return result, nil
}

// Handler is served exclusively on a private Unix socket. A caller cannot
// specify a path, a bucket name, a range, or an arbitrary object key.
func Handler(lookup func(context.Context, int64, []Reference) ([][]byte, error)) http.Handler {
	mux := http.NewServeMux()
	slots := make(chan struct{}, 4)
	mux.HandleFunc("POST /v1/read/{day}", func(w http.ResponseWriter, r *http.Request) {
		bucket, err := strconv.ParseInt(r.PathValue("day"), 10, 64)
		if err != nil || bucket < 0 || bucket%Hour != 0 || r.ContentLength <= 0 || r.ContentLength > MaxRecords*64 || r.ContentLength%64 != 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		select {
		case slots <- struct{}{}:
			defer func() { <-slots }()
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		refs := make([]Reference, r.ContentLength/64)
		for i := range refs {
			if _, err := io.ReadFull(r.Body, refs[i][:]); err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
		}
		ctx, cancel := context.WithTimeout(r.Context(), 40*time.Second)
		defer cancel()
		results, err := lookup(ctx, bucket, refs)
		if err != nil || len(results) != len(refs) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		size := 0
		for i, b := range results {
			size += len(b)
			if size > MaxBody || !refs[i].Valid(b) {
				w.WriteHeader(http.StatusBadGateway)
				return
			}
		}
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Content-Length", strconv.Itoa(size+4*len(refs)))
		for _, b := range results {
			var header [4]byte
			binary.BigEndian.PutUint32(header[:], uint32(len(b)))
			if _, err = w.Write(header[:]); err != nil {
				return
			}
			if _, err = w.Write(b); err != nil {
				return
			}
		}
	})
	return mux
}
