package service

import (
	"io"
	"os"
	"path/filepath"

	"github.com/QuantumNous/new-api/common"
)

// The two private sidecars publish independently. A durable file receipt
// does not imply that the trace events have reached the database.
type TraceInboxProgress struct {
	Receive *TraceInboxStage `json:"receive,omitempty"`
	Import  *TraceInboxStage `json:"import,omitempty"`
}

type TraceInboxStage struct {
	StartedAt     int64            `json:"started_at"`
	UpdatedAt     int64            `json:"updated_at"`
	LastSuccessAt int64            `json:"last_success_at"`
	LastFailureAt int64            `json:"last_failure_at"`
	Failed        bool             `json:"failed"`
	Batches       int64            `json:"batches"`
	Events        int64            `json:"events"`
	WindowSeconds int64            `json:"window_seconds"`
	WindowBatches int64            `json:"window_batches"`
	WindowEvents  int64            `json:"window_events"`
	Queue         *TraceInboxQueue `json:"queue,omitempty"`
}

type TraceInboxQueue struct {
	Batches  int   `json:"batches"`
	Bytes    int64 `json:"bytes"`
	MaxBytes int64 `json:"max_bytes"`
	OldestAt int64 `json:"oldest_at"`
}

// Only read small, fixed-name snapshots, never a spool file or a payload.
// A missing installation is different from a worker that stopped reporting.
func localTraceInboxProgress(now int64) *TraceInboxProgress {
	dir := os.Getenv("TRACE_INBOX_PROGRESS_DIR")
	if dir == "" {
		dir = "/data/trace-inbox-progress"
		if _, err := os.Lstat(dir); os.IsNotExist(err) {
			return nil
		}
	}
	progress := &TraceInboxProgress{}
	info, err := os.Lstat(dir)
	if err != nil || !filepath.IsAbs(dir) || !info.IsDir() || info.Mode().Perm()&0077 != 0 {
		return progress
	}
	progress.Receive = readTraceInboxStage(filepath.Join(dir, "receive.json"), now)
	progress.Import = readTraceInboxStage(filepath.Join(dir, "import.json"), now)
	return progress
}

func readTraceInboxStage(path string, now int64) *TraceInboxStage {
	const maxSize = 4096
	before, err := os.Lstat(path)
	if err != nil || !before.Mode().IsRegular() || before.Mode().Perm()&0077 != 0 || before.Size() > maxSize {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	current, err := f.Stat()
	if err != nil || !os.SameFile(before, current) {
		return nil
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxSize+1))
	var s TraceInboxStage
	if err != nil || len(raw) > maxSize || common.Unmarshal(raw, &s) != nil || s.StartedAt <= 0 || s.StartedAt > s.UpdatedAt || s.UpdatedAt > now+5 ||
		s.LastSuccessAt < 0 || s.LastFailureAt < 0 || s.LastSuccessAt > s.UpdatedAt || s.LastFailureAt > s.UpdatedAt ||
		s.WindowSeconds < 0 || s.WindowSeconds > 60 || s.WindowBatches < 0 || s.WindowEvents < 0 || s.Batches < s.WindowBatches || s.Events < s.WindowEvents {
		return nil
	}
	if q := s.Queue; q != nil && (q.Batches < 0 || q.Bytes < 0 || q.MaxBytes <= 0 || q.OldestAt < 0 || q.OldestAt > now+5 || (q.Batches > 0 && (q.OldestAt == 0 || q.Bytes == 0))) {
		return nil
	}
	return &s
}
