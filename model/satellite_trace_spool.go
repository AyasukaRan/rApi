package model

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	fastgzip "github.com/klauspost/compress/gzip"
	"golang.org/x/sync/semaphore"
)

const (
	satelliteTraceUploadLock    = ".upload.lock"
	satelliteTraceSpoolEncoding = "spool_v1"
	// Validation ceilings only. The configured quotas and filesystem reserve
	// still apply independently to every publication.
	satelliteTraceSpoolMaxBytes = 128 << 30
	satelliteTraceSpoolMaxFiles = 1 << 20
)

var satelliteTraceSpoolDiskSpace = getSatelliteTraceSpoolDiskSpace
var errSatelliteTraceSpoolCapacity = errors.New("satellite trace spool capacity reached")

var traceSpoolWriters = sync.Pool{New: func() any {
	w, _ := fastgzip.NewWriterLevel(io.Discard, fastgzip.BestSpeed)
	return w
}}

var compactTraceSpoolWriters = sync.Pool{New: func() any {
	w, _ := fastgzip.NewWriterLevel(io.Discard, 4)
	return w
}}

var largeTraceSpoolWriters = sync.Pool{New: func() any {
	w, _ := gzip.NewWriterLevel(io.Discard, gzip.BestSpeed)
	return w
}}

type traceSpoolWriter interface {
	io.WriteCloser
	Reset(io.Writer)
}

type satelliteTraceSpoolRef struct {
	ID             string `json:"id"`
	Digest         string `json:"digest"`
	Size           int64  `json:"size"`
	CompressedSize int64  `json:"compressed_size"`
	JSONSize       int64  `json:"json_size"`
}

type satelliteTraceSpoolFile struct {
	ID        string
	Size      int64
	ModTime   int64
	Temporary bool
}

type satelliteTraceSpoolUsage struct {
	files map[string]int64
	bytes int64
}

type satelliteTraceSpoolBuffer struct {
	bytes.Buffer
	limit, maxBytes, maxFiles int64
	rechecked                 bool
}

// Only spend spare CPU when the backlog already occupies half the spool.
// The standard library's fast encoder handles large base64 attachments more
// densely. All variants remain gzip, including across rollbacks, and the
// original bytes remain the basis of the receipt.
func (b *satelliteTraceSpoolBuffer) compress(raw []byte, now time.Time, load common.SystemStatus) error {
	writers := &traceSpoolWriters
	if len(raw) >= 128<<10 && b.limit <= b.maxBytes/2 && load.MemoryUsage > 0 && load.TraceCatchUpHasHeadroom(now) {
		writers = &compactTraceSpoolWriters
		if len(raw) >= 4<<20 {
			writers = &largeTraceSpoolWriters
		}
	}
	writer := writers.Get().(traceSpoolWriter)
	writer.Reset(b)
	var err error
	// Keep the gzip checksum work bounded when the spool fills mid-write.
	for chunk := range slices.Chunk(raw, 32<<10) {
		if _, err = writer.Write(chunk); err != nil {
			break
		}
	}
	if err == nil {
		err = writer.Close()
	}
	writer.Reset(io.Discard)
	writers.Put(writer)
	return err
}

func (buffer *satelliteTraceSpoolBuffer) Write(value []byte) (int, error) {
	if int64(len(value)) > buffer.limit-int64(buffer.Len()) && !buffer.rechecked {
		// Cleanup may have freed space while compression ran outside the lock.
		buffer.rechecked = true
		var err error
		buffer.limit, err = satelliteTraceSpoolCapacity(buffer.maxBytes, buffer.maxFiles)
		if err != nil {
			return 0, err
		}
	}
	if int64(len(value)) > buffer.limit-int64(buffer.Len()) {
		return 0, errSatelliteTraceSpoolCapacity
	}
	return buffer.Buffer.Write(value)
}

func satelliteTraceSpoolCapacity(maxBytes, maxFiles int64) (int64, error) {
	var remaining int64
	err := withSatelliteTraceSpoolLock(func() error {
		directory, err := satelliteTraceSpoolDirectory()
		if err != nil {
			return err
		}
		root, err := os.OpenRoot(directory)
		if err != nil {
			return errors.New("satellite trace spool directory cannot be opened")
		}
		defer root.Close()
		dir, err := root.Open(".")
		if err != nil {
			return errors.New("satellite trace spool directory cannot be read")
		}
		defer dir.Close()
		files, usedBytes, err := getSatelliteTraceSpoolUsage(root, dir)
		if err != nil {
			return err
		}
		remaining = maxBytes - usedBytes
		if files >= maxFiles || remaining <= 0 {
			return errSatelliteTraceSpoolCapacity
		}
		return nil
	})
	return remaining, err
}

// Scan is also the fallback when filesystem notifications cannot be trusted.
// Count unknown regular files too; temporary files still consume capacity.
func scanSatelliteTraceSpoolUsage(root *os.Root, watched bool) (*satelliteTraceSpoolUsage, error) {
	dir, err := root.Open(".")
	if err != nil {
		return nil, errors.New("satellite trace spool directory cannot be read")
	}
	defer dir.Close()
	usage := &satelliteTraceSpoolUsage{files: make(map[string]int64)}
	for {
		entries, readErr := dir.ReadDir(256)
		for _, entry := range entries {
			if entry.Name() == ".lock" || entry.Name() == satelliteTraceUploadLock {
				continue
			}
			info, err := entry.Info()
			// An old writer can retire a file during an advisory warm-up.
			// New names and replacements are reconciled by the watcher.
			if watched && errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil || !info.Mode().IsRegular() || info.Size() < 0 {
				return nil, errors.New("satellite trace spool contains an invalid file")
			}
			if len(usage.files) >= satelliteTraceSpoolMaxFiles || info.Size() > satelliteTraceSpoolMaxBytes-usage.bytes {
				return nil, errSatelliteTraceSpoolCapacity
			}
			usage.files[entry.Name()] = info.Size()
			usage.bytes += info.Size()
		}
		if errors.Is(readErr, io.EOF) {
			return usage, nil
		}
		if readErr != nil {
			return nil, errors.New("satellite trace spool directory cannot be read")
		}
	}
}

func satelliteTraceSpoolEnabled() bool {
	return common.IsSatellite() && strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_DIR")) != "" &&
		!strings.EqualFold(strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_ENABLED")), "false")
}

func satelliteTraceSpoolDirectory() (string, error) {
	directory := strings.TrimSpace(os.Getenv("SATELLITE_TRACE_SPOOL_DIR"))
	if directory == "" || !filepath.IsAbs(directory) {
		return "", errors.New("satellite trace spool requires an absolute directory")
	}
	directory = filepath.Clean(directory)
	if filepath.Dir(directory) == directory {
		return "", errors.New("satellite trace spool requires a dedicated directory")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return "", errors.New("satellite trace spool directory is unavailable")
	}
	info, err := os.Lstat(directory)
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return "", errors.New("satellite trace spool directory is invalid")
	}
	if info.Mode().Perm() != 0700 {
		if err := os.Chmod(directory, 0700); err != nil {
			return "", errors.New("satellite trace spool directory permissions failed")
		}
	}
	return directory, nil
}

func parseSatelliteTraceSpoolRef(value string) (satelliteTraceSpoolRef, error) {
	var ref satelliteTraceSpoolRef
	if len(value) > 1024 || common.UnmarshalJsonStr(value, &ref) != nil ||
		!satelliteTraceSpoolValidID(ref.ID) || !satelliteTraceSpoolValidID(ref.Digest) ||
		ref.Size < 0 || ref.Size > requestTraceBodyMaxBytes || ref.CompressedSize < 18 ||
		ref.JSONSize < ref.Size+2 || ref.JSONSize > ref.Size*6+2 ||
		ref.CompressedSize > requestTraceBodyMaxBytes+(64<<10) {
		return satelliteTraceSpoolRef{}, errors.New("satellite trace spool reference is invalid")
	}
	return ref, nil
}

func satelliteTraceSpoolValidID(id string) bool {
	if len(id) != 64 {
		return false
	}
	for _, character := range id {
		if (character < '0' || character > '9') && (character < 'a' || character > 'f') {
			return false
		}
	}
	return true
}

func openSatelliteTraceSpoolLock(name string) (*os.File, error) {
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, errors.New("satellite trace spool directory cannot be opened")
	}
	defer root.Close()
	if info, err := root.Lstat(name); err == nil && !info.Mode().IsRegular() {
		return nil, errors.New("satellite trace spool lock is invalid")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("satellite trace spool lock is unavailable")
	}
	file, err := root.OpenFile(name, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, errors.New("satellite trace spool lock cannot be opened")
	}
	if err := file.Chmod(0600); err != nil {
		file.Close()
		return nil, errors.New("satellite trace spool lock permissions failed")
	}
	return file, nil
}

// TryRunSatelliteTraceUploader elects a single sender across overlapping gateway
// releases with the same spool. Never hold the write/cleanup lock during upload.
// The OS releases the lease if the owner exits, including an unclean shutdown.
func TryRunSatelliteTraceUploader(run func()) (bool, error) {
	if !satelliteTraceSpoolEnabled() {
		run()
		return true, nil
	}
	file, err := openSatelliteTraceSpoolLock(satelliteTraceUploadLock)
	if err != nil {
		return false, err
	}
	defer file.Close()
	locked, err := tryLockSatelliteTraceSpool(file)
	if err != nil || !locked {
		return false, err
	}
	defer unlockSatelliteTraceSpool(file)
	run()
	return true, nil
}

// Wait our turn locally before competing with another process. Independent
// flock polling let a busy publisher repeatedly overtake a sleeping writer.
var satelliteTraceSpoolWriters = semaphore.NewWeighted(1)

// Keep the same bounded wait across both locks. The process-shared file lock
// still protects publication and collection during a rolling deployment.
func withSatelliteTraceSpoolLock(fn func() error) error {
	deadline := time.Now().Add(250 * time.Millisecond)
	if !satelliteTraceSpoolWriters.TryAcquire(1) {
		ctx, cancel := context.WithDeadline(context.Background(), deadline)
		defer cancel()
		if err := satelliteTraceSpoolWriters.Acquire(ctx, 1); err != nil {
			return errors.New("satellite trace spool is busy")
		}
	}
	defer satelliteTraceSpoolWriters.Release(1)
	file, err := openSatelliteTraceSpoolLock(".lock")
	if err != nil {
		return err
	}
	defer file.Close()
	for {
		locked, err := tryLockSatelliteTraceSpool(file)
		if err != nil {
			return errors.New("satellite trace spool lock failed")
		}
		if locked {
			defer unlockSatelliteTraceSpool(file)
			return fn()
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return errors.New("satellite trace spool is busy")
		}
		time.Sleep(min(10*time.Millisecond, remaining))
	}
}

// Background writers reserve a counted temporary file, then stage its database
// receipt before publication. No outbox row can reference it until the rename
// and directory sync succeed. Staged receipts use the existing orphan policy.
func storeSatelliteTraceSpool(body string, maxJSONBytes int, register func(string) error) (string, error) {
	if !satelliteTraceSpoolEnabled() {
		return "", errors.New("satellite trace spool is disabled")
	}
	if register == nil || len(body) > requestTraceBodyMaxBytes {
		return "", errors.New("satellite trace spool write is invalid")
	}
	// Calculate the escaped size once for admission and the stored reference.
	// Unencodable batches must never reach the spool or its registry.
	jsonBody, err := common.Marshal(body)
	if err != nil || len(jsonBody) > maxJSONBytes {
		return "", errors.New("satellite trace body exceeds the delivery limit")
	}
	jsonSize := int64(len(jsonBody))
	maxBytes, maxFiles := int64(2<<30), int64(16384)
	for _, limit := range []struct {
		name    string
		maximum int64
		value   *int64
	}{
		{"SATELLITE_TRACE_SPOOL_MAX_BYTES", satelliteTraceSpoolMaxBytes, &maxBytes},
		{"SATELLITE_TRACE_SPOOL_MAX_FILES", satelliteTraceSpoolMaxFiles, &maxFiles},
	} {
		if value := strings.TrimSpace(os.Getenv(limit.name)); value != "" {
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 || parsed > limit.maximum {
				return "", errors.New("satellite trace spool limit is invalid")
			}
			*limit.value = parsed
		}
	}

	remaining, err := satelliteTraceSpoolCapacity(maxBytes, maxFiles)
	if err != nil {
		return "", err
	}
	// Only the escaped length is needed now. Reuse its storage for the gzip
	// output, leaving the original bytes intact for compression and receipts.
	compressed := satelliteTraceSpoolBuffer{
		Buffer: *bytes.NewBuffer(jsonBody[:0]),
		limit:  remaining, maxBytes: maxBytes, maxFiles: maxFiles,
	}
	raw := common.StringToByteSlice(body)
	load := common.GetSystemStatus()
	if err := compressed.compress(raw, time.Now(), load); err != nil {
		return "", err
	}
	var randomID [32]byte
	if _, err := rand.Read(randomID[:]); err != nil {
		return "", errors.New("satellite trace spool ID generation failed")
	}
	ref := satelliteTraceSpoolRef{
		ID: hex.EncodeToString(randomID[:]), Digest: requestTraceDigest(raw),
		Size: int64(len(body)), CompressedSize: int64(compressed.Len()), JSONSize: jsonSize,
	}
	encoded, err := common.Marshal(ref)
	if err != nil {
		return "", errors.New("satellite trace spool reference encoding failed")
	}
	value := string(encoded)
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return "", errors.New("satellite trace spool directory cannot be opened")
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return "", errors.New("satellite trace spool directory cannot be read")
	}
	defer dir.Close()
	temporary := ref.ID + ".tmp"
	var file *os.File
	err = withSatelliteTraceSpoolLock(func() error {
		files, usedBytes, err := getSatelliteTraceSpoolUsage(root, dir)
		if err != nil {
			return err
		}
		if files >= maxFiles || ref.CompressedSize > maxBytes-usedBytes {
			return errSatelliteTraceSpoolCapacity
		}
		total, available, err := satelliteTraceSpoolDiskSpace(directory)
		if err != nil || total == 0 || available > total {
			return errors.New("satellite trace spool disk space is unavailable")
		}
		reserve := max(uint64(2<<30), total/100*15+(total%100*15+99)/100)
		if available <= reserve || uint64(ref.CompressedSize) > available-reserve {
			return errors.New("satellite trace spool disk reserve reached")
		}
		file, err = root.OpenFile(temporary, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return errors.New("satellite trace spool file cannot be created")
		}
		// Account for the entire compressed file before another writer
		// checks capacity, including over a blue/green handover.
		if _, err := file.Write(compressed.Bytes()); err != nil {
			_ = file.Close()
			_ = root.Remove(temporary)
			return errors.New("satellite trace spool file write failed")
		}
		return nil
	})
	if err != nil {
		return "", err
	}
	// Neither disk flush nor SQL may hold up every other trace publisher.
	// If the process dies here, the temporary file is still counted and
	// eligible for the same one-hour orphan sweep as before.
	unpublished := temporary
	defer func() {
		if unpublished != "" {
			_ = withSatelliteTraceSpoolLock(func() error { return root.Remove(unpublished) })
		}
	}()
	syncErr := file.Sync()
	written, statErr := file.Stat()
	if closeErr := file.Close(); syncErr != nil || statErr != nil || closeErr != nil {
		return "", errors.New("satellite trace spool file write failed")
	}
	if err := register(value); err != nil {
		return "", errors.New("satellite trace spool registration failed")
	}
	err = withSatelliteTraceSpoolLock(func() error {
		info, err := root.Lstat(temporary)
		if err != nil || !os.SameFile(written, info) || !info.Mode().IsRegular() || info.Size() != ref.CompressedSize {
			return errors.New("satellite trace spool staged file changed")
		}
		if err := root.Rename(temporary, ref.ID+".gz"); err != nil {
			return errors.New("satellite trace spool file publication failed")
		}
		unpublished = ref.ID + ".gz"
		return nil
	})
	if err != nil {
		return "", err
	}
	if err := dir.Sync(); err != nil {
		return "", errors.New("satellite trace spool directory synchronization failed")
	}
	unpublished = ""
	return value, nil
}

func readSatelliteTraceSpool(ctx context.Context, value string) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	ref, err := parseSatelliteTraceSpoolRef(value)
	if err != nil {
		return "", err
	}
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return "", err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return "", errors.New("satellite trace spool directory cannot be opened")
	}
	defer root.Close()
	info, err := root.Lstat(ref.ID + ".gz")
	if err != nil || !info.Mode().IsRegular() || info.Size() != ref.CompressedSize {
		return "", errors.New("satellite trace spool file is missing or invalid")
	}
	file, err := root.Open(ref.ID + ".gz")
	if err != nil {
		return "", errors.New("satellite trace spool file cannot be opened")
	}
	defer file.Close()
	reader, err := gzip.NewReader(io.LimitReader(file, ref.CompressedSize+1))
	if err != nil {
		return "", errors.New("satellite trace spool compressed body is invalid")
	}
	defer reader.Close()
	var body strings.Builder
	body.Grow(int(ref.Size))
	digest := sha256.New()
	buffer := make([]byte, 32<<10)
	limited := io.LimitReader(reader, ref.Size+1)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		count, readErr := limited.Read(buffer)
		if count > 0 {
			_, _ = body.Write(buffer[:count])
			_, _ = digest.Write(buffer[:count])
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return "", errors.New("satellite trace spool decompression failed")
		}
	}
	if int64(body.Len()) != ref.Size || hex.EncodeToString(digest.Sum(nil)) != ref.Digest {
		return "", errors.New("satellite trace spool body integrity check failed")
	}
	return body.String(), nil
}

// The caller holds the publication lock. Removing an absent file is safe
// when retrying a committed cleanup whose receipt has not yet been cleared.
func unlinkSatelliteTraceSpoolIDsLocked(root *os.Root, ids []string) error {
	for _, id := range ids {
		if !satelliteTraceSpoolValidID(id) {
			return errors.New("satellite trace spool ID is invalid")
		}
	}
	for _, id := range ids {
		for _, suffix := range []string{".gz", ".tmp"} {
			if err := root.Remove(id + suffix); err != nil && !errors.Is(err, os.ErrNotExist) {
				return errors.New("satellite trace spool file removal failed")
			}
		}
	}
	return nil
}

// ACKs already own every ID in the batch. Release the publication lock
// between small unlink groups and before flushing the directory. The caller
// retains all durable receipts if any group or the final flush fails.
func removeAcknowledgedTraceSpoolFiles(ctx context.Context, ids []string) error {
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return errors.New("satellite trace spool directory cannot be opened")
	}
	defer root.Close()
	for group := range slices.Chunk(ids, 16) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := withSatelliteTraceSpoolLock(func() error {
			return unlinkSatelliteTraceSpoolIDsLocked(root, group)
		}); err != nil {
			return err
		}
	}
	return syncSatelliteTraceSpoolDirectory(root)
}

func syncSatelliteTraceSpoolDirectory(root *os.Root) error {
	dir, err := root.Open(".")
	if err != nil {
		return errors.New("satellite trace spool directory cannot be opened")
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return errors.New("satellite trace spool directory synchronization failed")
	}
	return nil
}

// Return a bounded metadata page in ID order without reading any body. Both
// published and interrupted temporary files count toward storage capacity.
// The caller holds the publication lock while collecting the candidate page.
// Registry checks must revalidate each deletion after acquiring it again.
func listSatelliteTraceSpoolFilesLocked(afterID string, limit int) ([]satelliteTraceSpoolFile, error) {
	if (afterID != "" && !satelliteTraceSpoolValidID(afterID)) || limit <= 0 || limit > 1024 {
		return nil, errors.New("satellite trace spool listing is invalid")
	}
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return nil, errors.New("satellite trace spool directory cannot be opened")
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return nil, errors.New("satellite trace spool directory cannot be opened")
	}
	defer dir.Close()

	// Select the page before reading metadata. A stat and sort per directory
	// entry would hold the publishers' lock for seconds on a large backlog.
	names := make([]string, 0, limit+1)
	consider := func(name string) {
		if len(names) == limit && name >= names[limit-1] {
			return
		}
		if len(name) < 64 || name[:64] <= afterID || (name[64:] != ".gz" && name[64:] != ".tmp") || !satelliteTraceSpoolValidID(name[:64]) {
			return
		}
		index, _ := slices.BinarySearch(names, name)
		names = slices.Insert(names, index, name)
		if len(names) > limit {
			names = names[:limit]
		}
	}
	if !visitSatelliteTraceSpoolIndex(root, dir, consider) {
		for {
			entries, readErr := dir.Readdirnames(256)
			for _, name := range entries {
				consider(name)
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			if readErr != nil {
				return nil, errors.New("satellite trace spool directory cannot be read")
			}
		}
	}
	files := make([]satelliteTraceSpoolFile, 0, len(names))
	for _, name := range names {
		info, err := root.Lstat(name)
		if err != nil || !info.Mode().IsRegular() {
			return nil, errors.New("satellite trace spool file metadata is invalid")
		}
		files = append(files, satelliteTraceSpoolFile{
			ID: name[:64], Size: info.Size(), ModTime: info.ModTime().Unix(), Temporary: name[64:] == ".tmp",
		})
	}
	return files, nil
}
