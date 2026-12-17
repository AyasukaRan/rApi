package perfmetrics

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/common"
)

const (
	deepSeekJournalDayLimit    = 64 << 20
	deepSeekJournalSampleLimit = 48 << 20 // reserve the rest for failures and closes
)

var deepSeekJournalZone = time.FixedZone("UTC+8", 8*60*60)

// Gateways overlap while draining. Append each line in a single write and
// namespace the process-local connection IDs by collector start time.
type deepSeekJournal struct {
	dir         string
	runID       int64
	lastCleanup string
}

func (m *deepSeekConnections) start(ctx context.Context, dir string) <-chan struct{} {
	lines := make(chan string, 512)
	done := make(chan struct{})
	go m.run(ctx, lines)
	go func() {
		defer close(done)
		defer func() {
			if recover() != nil {
				m.logErrors.Inc()
				common.SysError(common.LogText("DeepSeek connection journal stopped unexpectedly"))
			}
		}()
		j := deepSeekJournal{dir: dir, runID: time.Now().UnixNano()}
		var lastWarning time.Time
		for line := range lines {
			now := time.Now()
			written, err := j.append(now, line)
			if err != nil {
				m.logErrors.Inc()
				if now.Sub(lastWarning) >= time.Minute {
					lastWarning = now
					common.SysError(common.LogText("DeepSeek connection journal unavailable: %v", err))
				}
			} else if !written {
				m.logDrops.Inc()
			}
		}
	}()
	return done
}

// Retain today and the seven preceding full local days. The private
// directory is shared with neither the ordinary log cleaner nor trace spools.
func (j *deepSeekJournal) append(now time.Time, line string) (bool, error) {
	now = now.In(deepSeekJournalZone)
	day := now.Format(time.DateOnly)
	if day != j.lastCleanup {
		if err := os.MkdirAll(j.dir, 0700); err != nil {
			return false, err
		}
	}
	root, err := os.OpenRoot(j.dir)
	if err != nil {
		return false, err
	}
	defer root.Close()
	var cleanupErr error
	if day != j.lastCleanup {
		j.lastCleanup = day
		cleanupErr = j.expire(root, now)
	}
	name := "connections-" + day + ".log"
	if st, err := root.Lstat(name); err == nil && !st.Mode().IsRegular() {
		return false, errors.New("unexpected DeepSeek connection journal file type")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	file, err := root.OpenFile(name, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0600)
	if err != nil {
		return false, err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return false, err
	}
	limit := int64(deepSeekJournalDayLimit)
	if strings.HasPrefix(line, "deepseek_connection event=sample ") {
		limit = deepSeekJournalSampleLimit
	}
	record := fmt.Sprintf("%s run=%d %s\n", now.Format(time.RFC3339Nano), j.runID, line)
	if info.Size()+int64(len(record)) > limit {
		return false, cleanupErr
	}
	if _, err := file.WriteString(record); err != nil {
		return false, err
	}
	return true, cleanupErr
}

func (j *deepSeekJournal) expire(root *os.Root, now time.Time) error {
	entries, err := os.ReadDir(j.dir)
	if err != nil {
		return err
	}
	cutoff := now.AddDate(0, 0, -7).Format(time.DateOnly)
	var failure error
	for _, entry := range entries {
		name := entry.Name()
		date, ok := strings.CutPrefix(name, "connections-")
		if !ok || !entry.Type().IsRegular() {
			continue
		}
		date, ok = strings.CutSuffix(date, ".log")
		if !ok || date >= cutoff {
			continue
		}
		if _, err := time.Parse(time.DateOnly, date); err != nil {
			continue
		}
		if err := root.Remove(name); err != nil && !errors.Is(err, os.ErrNotExist) {
			failure = err
		}
	}
	return failure
}
