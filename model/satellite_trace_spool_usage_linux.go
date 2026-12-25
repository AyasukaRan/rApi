//go:build linux

package model

import (
	"bytes"
	"encoding/binary"
	"os"
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sys/unix"
)

const satelliteTraceSpoolWatchMask = unix.IN_CREATE | unix.IN_DELETE | unix.IN_MOVED_FROM | unix.IN_MOVED_TO |
	unix.IN_MODIFY | unix.IN_CLOSE_WRITE | unix.IN_ATTRIB | unix.IN_DELETE_SELF | unix.IN_MOVE_SELF

var satelliteTraceSpoolUsageCache = struct {
	sync.Mutex
	watch satelliteTraceSpoolUsageWatch
}{watch: satelliteTraceSpoolUsageWatch{fd: -1}}

type satelliteTraceSpoolUsageWatch struct {
	fd        int
	wd        int
	directory os.FileInfo
	usage     *satelliteTraceSpoolUsage
}

// WarmSatelliteTraceSpoolIndex builds the process-local watch before the first
// large conversation. No quota decision is made here. Live writers still
// reconcile all pending events under the file lock before trusting the map.
func WarmSatelliteTraceSpoolIndex() {
	if !satelliteTraceSpoolEnabled() {
		return
	}
	directory, err := satelliteTraceSpoolDirectory()
	if err != nil {
		return
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return
	}
	defer root.Close()
	dir, err := root.Open(".")
	if err != nil {
		return
	}
	defer dir.Close()
	// Build privately. A concurrent writer must never hold the cross-process
	// publication lock while waiting for an advisory directory scan.
	candidate := satelliteTraceSpoolUsageWatch{fd: -1}
	if _, err = candidate.load(root, dir); err != nil || candidate.fd < 0 {
		candidate.close()
		return
	}
	satelliteTraceSpoolUsageCache.Lock()
	defer satelliteTraceSpoolUsageCache.Unlock()
	if satelliteTraceSpoolUsageCache.watch.fd < 0 {
		satelliteTraceSpoolUsageCache.watch = candidate
	} else {
		candidate.close()
	}
}

func (watch *satelliteTraceSpoolUsageWatch) close() {
	if watch.fd >= 0 {
		_ = unix.Close(watch.fd)
	}
	*watch = satelliteTraceSpoolUsageWatch{fd: -1}
}

// The caller holds the existing cross-process flock. Old and new writers both
// finish filesystem operations before releasing it, so queued events describe
// their final state; coalesced events must never be counted as writes/deletes.
func getSatelliteTraceSpoolUsage(root *os.Root, dir *os.File) (int64, int64, error) {
	satelliteTraceSpoolUsageCache.Lock()
	defer satelliteTraceSpoolUsageCache.Unlock()
	usage, err := satelliteTraceSpoolUsageCache.watch.load(root, dir)
	if err != nil {
		return 0, 0, err
	}
	return int64(len(usage.files)), usage.bytes, nil
}

// Cleanup can reuse a live writer index. On a cold start, queue overflow or
// directory replacement it falls back to listing names without trusting it.
func visitSatelliteTraceSpoolIndex(root *os.Root, dir *os.File, visit func(string)) bool {
	satelliteTraceSpoolUsageCache.Lock()
	defer satelliteTraceSpoolUsageCache.Unlock()
	watch := &satelliteTraceSpoolUsageCache.watch
	info, err := dir.Stat()
	if err != nil || watch.directory == nil || !os.SameFile(info, watch.directory) {
		return false
	}
	if !watch.refresh(root) {
		watch.close()
		return false
	}
	for name := range watch.usage.files {
		visit(name)
	}
	return true
}

// The watch is private until installed, then protected by the cache mutex.
func (watch *satelliteTraceSpoolUsageWatch) load(root *os.Root, dir *os.File) (*satelliteTraceSpoolUsage, error) {
	info, err := dir.Stat()
	if err != nil {
		watch.close()
		return nil, err
	}
	if watch.directory != nil && os.SameFile(info, watch.directory) && watch.refresh(root) {
		return watch.usage, nil
	}
	watch.close()

	// Network/unknown filesystems do not guarantee local inotify delivery.
	var filesystem unix.Statfs_t
	if unix.Fstatfs(int(dir.Fd()), &filesystem) != nil {
		return scanSatelliteTraceSpoolUsage(root, false)
	}
	switch filesystem.Type {
	case unix.EXT4_SUPER_MAGIC, unix.XFS_SUPER_MAGIC, unix.BTRFS_SUPER_MAGIC, unix.TMPFS_MAGIC, unix.OVERLAYFS_SUPER_MAGIC:
	default:
		return scanSatelliteTraceSpoolUsage(root, false)
	}
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		return scanSatelliteTraceSpoolUsage(root, false)
	}
	// Watch the exact opened inode, even if an external operator replaces its path.
	wd, err := unix.InotifyAddWatch(fd, "/proc/self/fd/"+strconv.FormatUint(uint64(dir.Fd()), 10), satelliteTraceSpoolWatchMask|unix.IN_ONLYDIR)
	if err != nil {
		_ = unix.Close(fd)
		return scanSatelliteTraceSpoolUsage(root, false)
	}
	watch.fd, watch.wd, watch.directory = fd, wd, info
	watch.usage, err = scanSatelliteTraceSpoolUsage(root, true)
	if err != nil {
		watch.close()
		return nil, err
	}
	// Install before scanning, then reconcile events generated during that scan.
	if !watch.refresh(root) {
		watch.close()
		return scanSatelliteTraceSpoolUsage(root, false)
	}
	return watch.usage, nil
}

func (watch *satelliteTraceSpoolUsageWatch) refresh(root *os.Root) bool {
	if watch.fd < 0 || watch.usage == nil {
		return false
	}
	changed := make(map[string]int64)
	var buffer [64 << 10]byte
	drained := false
	for range 64 {
		count, err := unix.Read(watch.fd, buffer[:])
		if err == unix.EINTR {
			continue
		}
		if err == unix.EAGAIN {
			drained = true
			break
		}
		if err != nil || count == 0 {
			return false
		}
		for offset := 0; offset < count; {
			if count-offset < unix.SizeofInotifyEvent {
				return false
			}
			event := buffer[offset:count]
			wd := int(int32(binary.NativeEndian.Uint32(event[:4])))
			mask := binary.NativeEndian.Uint32(event[4:8])
			nameLength := uint64(binary.NativeEndian.Uint32(event[12:16]))
			if nameLength > uint64(len(event)-unix.SizeofInotifyEvent) || wd != watch.wd ||
				mask&(unix.IN_Q_OVERFLOW|unix.IN_IGNORED|unix.IN_UNMOUNT|unix.IN_DELETE_SELF|unix.IN_MOVE_SELF) != 0 ||
				mask & ^uint32(satelliteTraceSpoolWatchMask|unix.IN_ISDIR) != 0 {
				return false
			}
			offset += unix.SizeofInotifyEvent + int(nameLength)
			if nameLength == 0 {
				if mask & ^uint32(unix.IN_ATTRIB|unix.IN_ISDIR) != 0 {
					return false
				}
				continue
			}
			nameBytes := event[unix.SizeofInotifyEvent : unix.SizeofInotifyEvent+int(nameLength)]
			end := bytes.IndexByte(nameBytes, 0)
			if end <= 0 {
				return false
			}
			name := string(nameBytes[:end])
			if name == "." || name == ".." || strings.ContainsRune(name, '/') {
				return false
			}
			if name != ".lock" && name != satelliteTraceUploadLock {
				changed[name] = 0
				if len(changed) > 65536 {
					return false
				}
			}
		}
	}
	if !drained {
		return false
	}
	// A rename can deliver both names in one refresh. Exclude every previous
	// size first so map order cannot briefly charge both .tmp and .gz.
	files, used := len(watch.usage.files), watch.usage.bytes
	for name := range changed {
		if previous, exists := watch.usage.files[name]; exists {
			files--
			used -= previous
		}
	}
	for name := range changed {
		info, err := root.Lstat(name)
		if os.IsNotExist(err) {
			changed[name] = -1
			continue
		}
		if err != nil || !info.Mode().IsRegular() || info.Size() < 0 {
			return false
		}
		if files >= satelliteTraceSpoolMaxFiles || info.Size() > satelliteTraceSpoolMaxBytes-used {
			return false
		}
		files++
		used += info.Size()
		changed[name] = info.Size()
	}
	// Publish under the same cache mutex only after validating the whole batch.
	for name, size := range changed {
		if size < 0 {
			delete(watch.usage.files, name)
		} else {
			watch.usage.files[name] = size
		}
	}
	watch.usage.bytes = used
	return true
}
