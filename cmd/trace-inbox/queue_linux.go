//go:build linux

package main

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"golang.org/x/sys/unix"
)

// Each process watches the same private directory. Mutations are serialized
// by its existing flock, so draining the watch *after* locking gives a view
// of completed changes, even when the other process exited unexpectedly.
// The files remain authoritative. Losing notifications forces a rebuild.
type queueWatch struct {
	fd  int
	buf []byte
}

func watchDirectory(d *queueDir) (*queueWatch, error) {
	fd, err := unix.InotifyInit1(unix.IN_NONBLOCK | unix.IN_CLOEXEC)
	if err != nil {
		return nil, err
	}
	_, err = unix.InotifyAddWatch(fd, fmt.Sprintf("/proc/self/fd/%d", d.Fd()),
		unix.IN_ONLYDIR|unix.IN_CREATE|unix.IN_DELETE|unix.IN_MOVED_FROM|unix.IN_MOVED_TO|
			unix.IN_ATTRIB|unix.IN_MODIFY|unix.IN_DELETE_SELF|unix.IN_MOVE_SELF)
	if err != nil {
		unix.Close(fd)
		return nil, err
	}
	return &queueWatch{fd: fd, buf: make([]byte, 64<<10)}, nil
}

func (w *queueWatch) close() { _ = unix.Close(w.fd) }

func (w *queueWatch) changes() (map[string]struct{}, error) {
	var names map[string]struct{}
	for {
		n, err := unix.Read(w.fd, w.buf)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if errors.Is(err, unix.EAGAIN) {
			return names, nil
		}
		if err != nil {
			return nil, err
		}
		if n == 0 {
			return nil, errReindex
		}
		for data := w.buf[:n]; len(data) > 0; {
			if len(data) < unix.SizeofInotifyEvent {
				return nil, errReindex
			}
			mask := binary.NativeEndian.Uint32(data[4:8])
			size := int(binary.NativeEndian.Uint32(data[12:16]))
			data = data[unix.SizeofInotifyEvent:]
			if mask&(unix.IN_Q_OVERFLOW|unix.IN_IGNORED|unix.IN_UNMOUNT|unix.IN_MOVE_SELF|unix.IN_DELETE_SELF) != 0 || size <= 0 || size > len(data) {
				return nil, errReindex
			}
			name, _, _ := strings.Cut(string(data[:size]), "\x00")
			if names == nil {
				names = make(map[string]struct{})
			}
			names[name] = struct{}{}
			data = data[size:]
		}
	}
}

// Unlinked files need no crash cleanup. Neither legacy consumers nor a
// concurrent scanner can mistake a partial upload for an admitted batch.
func stageFile(dir string) (*os.File, error) {
	fd, err := unix.Open(dir, unix.O_TMPFILE|unix.O_WRONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if errors.Is(err, unix.EOPNOTSUPP) || errors.Is(err, unix.EINVAL) || errors.Is(err, unix.EISDIR) || errors.Is(err, unix.ENOENT) || errors.Is(err, unix.EPERM) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), "trace-upload"), nil
}

func publishStage(file *os.File, d *queueDir, name string) error {
	// The unprivileged inbox can link its own inode via procfs without
	// granting the container any additional capabilities.
	return unix.Linkat(unix.AT_FDCWD, fmt.Sprintf("/proc/self/fd/%d", file.Fd()), int(d.Fd()), name, unix.AT_SYMLINK_FOLLOW)
}

func stampStage(f *os.File, now time.Time) error {
	return os.Chtimes(fmt.Sprintf("/proc/self/fd/%d", f.Fd()), now, now)
}
