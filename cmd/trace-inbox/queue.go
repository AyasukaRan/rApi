package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	queueBatchLimit   = 80 << 20
	queueReplayWindow = 200 * time.Second
)

var (
	errQueueFull   = errors.New("trace inbox capacity reached")
	errQueueReplay = errors.New("trace inbox nonce already used")
	queueNode      = regexp.MustCompile(`^[A-Za-z0-9_-]{1,48}$`)
	queueNonce     = regexp.MustCompile(`^[0-9A-Fa-f]{48}$`)
	// Unix nanoseconds, node, nonce hash, checksum of the preceding fields and gzip.
	queueID = regexp.MustCompile(`^([0-9]{19})\.([A-Za-z0-9_-]{1,48})\.([0-9a-f]{64})\.[0-9a-f]{64}$`)
)

type diskQueue struct {
	mu       sync.Mutex
	index    *queueIndex
	dir      string
	maxBytes int64
	maxFiles int
}

type diskBatch struct {
	ID   string
	Node string
	Raw  []byte
}

type batchClaim struct {
	diskBatch
	file  *os.File
	ready int
}

type queueDir struct {
	*os.File
	root *os.Root
}

func (d *queueDir) Close() error {
	return errors.Join(d.File.Close(), d.root.Close())
}

type queueState struct {
	files, markers                int
	bytes, oldestUnix, latestNano int64
	ready                         int
	heads                         []string
}

func newDiskQueue(dir string, maxBytes int64, maxFiles int) (*diskQueue, error) {
	dir = filepath.Clean(dir)
	if !filepath.IsAbs(dir) || filepath.Dir(dir) == dir || maxBytes <= 0 || maxFiles <= 0 {
		return nil, errors.New("invalid trace inbox configuration")
	}
	if err := os.MkdirAll(dir, 0700); err != nil {
		return nil, err
	}
	// A deployment may pre-create the mount point with its default umask.
	// Only tighten permissions on an empty, dedicated directory.
	info, err := os.Lstat(dir)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSticky != 0 {
		return nil, errors.New("invalid trace inbox directory")
	}
	if info.Mode().Perm() != 0700 {
		empty, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
		if err != nil {
			return nil, err
		}
		defer empty.Close()
		if _, err := empty.Readdirnames(1); err != io.EOF {
			return nil, errors.New("trace inbox requires a private 0700 directory")
		}
		if err := empty.Chmod(0700); err != nil {
			return nil, err
		}
	}
	q := &diskQueue{dir: dir, maxBytes: maxBytes, maxFiles: maxFiles}
	d, err := q.lock(context.Background())
	if err != nil {
		return nil, err
	}
	defer d.Close()
	if _, err := q.snapshot(context.Background(), d, "", false); err != nil {
		return nil, err
	}
	parent, err := os.Open(filepath.Dir(dir))
	if err != nil {
		q.Close()
		return nil, err
	}
	defer parent.Close()
	if err := parent.Sync(); err != nil {
		q.Close()
		return nil, err
	}
	return q, nil
}

// Each open has its own flock, shared by all receiver and importer processes.
// Closing the directory descriptor releases it, including on process death.
func (q *diskQueue) lock(ctx context.Context) (*queueDir, error) {
	info, err := os.Lstat(q.dir)
	if err != nil || !info.IsDir() || info.Mode().Perm() != 0700 {
		return nil, errors.New("trace inbox requires a private 0700 directory")
	}
	root, err := os.OpenRoot(q.dir)
	if err != nil {
		return nil, err
	}
	file, err := root.Open(".")
	if err != nil {
		root.Close()
		return nil, err
	}
	d := &queueDir{File: file, root: root}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		d.Close()
		return nil, errors.New("trace inbox directory changed")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		err = syscall.Flock(int(d.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return d, nil
		}
		if err != syscall.EWOULDBLOCK && err != syscall.EINTR {
			d.Close()
			return nil, err
		}
		select {
		case <-ctx.Done():
		case <-time.After(10 * time.Millisecond):
		}
	}
	d.Close()
	return nil, ctx.Err()
}

func batchChecksum(prefix string, raw []byte) string {
	h := sha256.New()
	io.WriteString(h, prefix)
	h.Write(raw)
	return fmt.Sprintf("%x", h.Sum(nil))
}

// Reject before staging on a volume near its safety reserve. Recheck under
// the directory lock using the current free space before publication.
func queueSpace(fd int, extra uint64) error {
	var disk syscall.Statfs_t
	if err := syscall.Fstatfs(fd, &disk); err != nil {
		return err
	}
	total := uint64(disk.Blocks) * uint64(disk.Bsize)
	available := uint64(disk.Bavail) * uint64(disk.Bsize)
	reserve := max(uint64(2<<30), total/100*15)
	if available > total || available <= reserve || extra > available-reserve {
		return errQueueFull
	}
	return nil
}

// The receiver validates the protocol and decompressed content before enqueue.
// Stage the large write and file sync before taking the shared lock. The
// publish and directory sync remain atomic with replay/capacity decisions.
func (q *diskQueue) enqueue(ctx context.Context, node, nonce string, raw []byte) (string, error) {
	if !queueNode.MatchString(node) || !queueNonce.MatchString(nonce) ||
		len(raw) < 18 || len(raw) > queueBatchLimit || raw[0] != 0x1f || raw[1] != 0x8b || raw[2] != 8 {
		return "", errors.New("invalid trace inbox batch")
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if int64(len(raw)) > q.maxBytes {
		return "", errQueueFull
	}
	stage, err := stageFile(q.dir)
	if err != nil {
		return "", err
	}
	extra := uint64(len(raw))
	if stage != nil {
		defer stage.Close()
		if err := queueSpace(int(stage.Fd()), extra); err != nil {
			return "", err
		}
		if _, err = stage.Write(raw); err != nil {
			return "", err
		}
		if err = stampStage(stage, time.Now()); err != nil {
			return "", err
		}
		if err = stage.Sync(); err != nil {
			return "", err
		}
		extra = 0
	}
	// Hash the body while uploads can still run in parallel. If another
	// producer won the publish race, rebind only that out-of-order stamp.
	key := fmt.Sprintf("%x", sha256.Sum256([]byte(node+"."+strings.ToLower(nonce))))
	now := time.Now()
	stamp := now.UnixNano()
	prefix := fmt.Sprintf("%019d.%s.%s.", stamp, node, key)
	id := prefix + batchChecksum(prefix, raw)
	d, err := q.lock(ctx)
	if err != nil {
		return "", err
	}
	defer d.Close()
	state, err := q.snapshot(ctx, d, key, false)
	if err != nil {
		return "", err
	}
	if state.files >= q.maxFiles || int64(len(raw)) > q.maxBytes-state.bytes || state.markers >= 65536 {
		return "", errQueueFull
	}
	if err := queueSpace(int(d.Fd()), extra); err != nil {
		return "", err
	}
	if stamp <= state.latestNano {
		prefix = fmt.Sprintf("%019d.%s.%s.", state.latestNano+1, node, key)
		id = prefix + batchChecksum(prefix, raw)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if stage != nil {
		if err = publishStage(stage, d, id+".gz"); err != nil {
			return "", err
		}
	} else {
		// Portable fallback for filesystems without O_TMPFILE.
		file, err := d.root.OpenFile(".partial", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
		if err != nil {
			return "", err
		}
		defer d.root.Remove(".partial")
		_, err = file.Write(raw)
		if err == nil {
			err = d.root.Chtimes(".partial", now, now)
		}
		if err == nil {
			err = file.Sync()
		}
		if err := errors.Join(err, file.Close(), ctx.Err()); err != nil {
			return "", err
		}
		if err = d.root.Rename(".partial", id+".gz"); err != nil {
			return "", err
		}
	}
	if err := d.Sync(); err != nil {
		return "", err
	}
	return id, nil
}

// Hold only a per-file lock during import. The gzip still counts toward
// capacity and replay protection. Closing the file or crashing releases it.
func (q *diskQueue) claim(ctx context.Context) (*batchClaim, error) {
	d, err := q.lock(ctx)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	state, err := q.snapshot(ctx, d, "", true)
	if err != nil {
		return nil, err
	}
	for _, id := range state.heads {
		file, err := d.root.Open(id + ".gz")
		if err != nil {
			return nil, err
		}
		if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			file.Close()
			if err == syscall.EWOULDBLOCK {
				continue
			}
			return nil, err
		}
		return &batchClaim{
			diskBatch: diskBatch{ID: id, Node: queueID.FindStringSubmatch(id)[2]},
			file:      file, ready: state.ready,
		}, nil
	}
	return nil, nil
}

func (b *batchClaim) read(ctx context.Context, limit int64) error {
	info, err := b.file.Stat()
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > queueBatchLimit {
		return errors.New("invalid trace inbox batch size")
	}
	if info.Size() > limit {
		return errExclusiveImport
	}
	raw := make([]byte, info.Size())
	if _, err := io.ReadFull(b.file, raw); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	prefix := b.ID[:len(b.ID)-sha256.Size*2]
	if prefix+batchChecksum(prefix, raw) != b.ID {
		return errors.New("trace inbox checksum mismatch")
	}
	b.Raw = raw
	return nil
}

// The name preserves admission order. mtime only controls retry eligibility,
// so losing a delay on a crash merely causes an earlier retry.
func (q *diskQueue) deferBatch(ctx context.Context, id string, delay time.Duration) error {
	if !queueID.MatchString(id) || delay < 0 {
		return errors.New("invalid trace inbox retry")
	}
	d, err := q.lock(ctx)
	if err != nil {
		return err
	}
	defer d.Close()
	now := time.Now()
	return d.root.Chtimes(id+".gz", now, now.Add(delay))
}

// Only called after the import commits. Durably install an empty replay marker
// before unlinking the gzip. A crash between the two can repeat a safe import.
func (q *diskQueue) complete(ctx context.Context, id string) error {
	if !queueID.MatchString(id) {
		return errors.New("invalid trace inbox batch ID")
	}
	d, err := q.lock(ctx)
	if err != nil {
		return err
	}
	defer d.Close()
	marker, err := d.root.OpenFile(id+".ack", os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	if marker != nil {
		if err := marker.Close(); err != nil {
			return err
		}
	}
	if err := d.Sync(); err != nil {
		return err
	}
	if err := d.root.Remove(id + ".gz"); err != nil {
		return err
	}
	return d.Sync()
}

func (q *diskQueue) backlog() (files int, bytes int64, oldestUnix int64, err error) {
	d, err := q.lock(context.Background())
	if err != nil {
		return 0, 0, 0, err
	}
	defer d.Close()
	state, err := q.snapshot(context.Background(), d, "", false)
	return state.files, state.bytes, state.oldestUnix, err
}
