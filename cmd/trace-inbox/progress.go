package main

import (
	"context"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/service"
)

// The receipt path only increments in-memory counters. Filesystem work
// and polling the existing queue index stay on the reporter goroutine.
type inboxProgress struct {
	mu      sync.Mutex
	current service.TraceInboxStage
}

func (p *inboxProgress) record(events int, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.current.Failed = err != nil
	if err != nil {
		p.current.LastFailureAt = time.Now().Unix()
		return
	}
	p.current.Batches++
	p.current.Events += int64(events)
	p.current.LastSuccessAt = time.Now().Unix()
}

func (s *inbox) reportProgress(ctx context.Context, dir, mode string) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	start := time.Now().Unix()
	var previous service.TraceInboxStage
	reportFailed := false
	for {
		s.progress.mu.Lock()
		stage := s.progress.current
		s.progress.mu.Unlock()
		stage.StartedAt = start
		stage.UpdatedAt = time.Now().Unix()
		if seconds := stage.UpdatedAt - previous.UpdatedAt; previous.UpdatedAt > 0 && seconds > 0 && seconds <= 60 {
			stage.WindowSeconds = seconds
			stage.WindowBatches = stage.Batches - previous.Batches
			stage.WindowEvents = stage.Events - previous.Events
		}
		previous = stage
		if mode == "import" {
			count, size, oldest, err := s.q.backlog()
			if err == nil {
				stage.Queue = &service.TraceInboxQueue{Batches: count, Bytes: size, OldestAt: oldest, MaxBytes: s.q.maxBytes}
			} else {
				stage.Failed = true
			}
		}
		// An unsuccessful write leaves the last sample intact. The console
		// treats it as stale instead of inferring that the queue is empty.
		failed := publishInboxStage(dir, mode, stage) != nil
		if failed && !reportFailed {
			log.Print("trace inbox progress snapshot unavailable")
		}
		reportFailed = failed
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func publishInboxStage(dir, mode string, stage service.TraceInboxStage) error {
	raw, err := common.Marshal(stage)
	if err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".progress-")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name())
	_, err = f.Write(raw)
	if e := f.Close(); err == nil {
		err = e
	}
	if err != nil {
		return err
	}
	return os.Rename(f.Name(), filepath.Join(dir, mode+".json"))
}
