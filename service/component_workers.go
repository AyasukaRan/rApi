package service

import (
	"context"
	"fmt"
	"os"
	"slices"
	"sync"

	"github.com/QuantumNous/new-api/common"
	"github.com/bytedance/gopkg/util/gopool"
)

var componentWorkers sync.WaitGroup
var billingRefunds sync.WaitGroup

// Register before the HTTP handler returns; shutdown flushes quota batches only
// after every accepted refund has finished adding its financial deltas.
func startBillingRefund(run func()) {
	billingRefunds.Add(1)
	gopool.Go(func() {
		defer billingRefunds.Done()
		run()
	})
}

// WaitBillingRefunds joins accepted work; it does not assert that every refund
// succeeded. Existing refund paths retain their own error reporting.
func WaitBillingRefunds(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		billingRefunds.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ValidateComponentWorkers catches a misspelled lane before a process can report ready.
func ValidateComponentWorkers() error {
	lane := os.Getenv("SYNC_LANE")
	if lane == "" {
		return nil
	}
	if common.AppComponent != common.ComponentSync || !slices.Contains([]string{
		SatelliteSyncModeConfig, SatelliteSyncModeLogs, SatelliteSyncModeHeartbeat,
		SatelliteSyncModeKeyUsage, "daily_quota", "archive", "observations",
	}, lane) {
		return fmt.Errorf("SYNC_LANE requires APP_COMPONENT=sync and a supported synchronization lane")
	}
	return nil
}

func componentSyncLaneEnabled(lane string) bool {
	if common.SatelliteReceiverOnly || !common.ComponentEnabled(common.ComponentSync) {
		return false
	}
	configured := os.Getenv("SYNC_LANE")
	return configured == "" || configured == lane
}

func startComponentWorker(run func()) {
	componentWorkers.Add(1)
	go func() {
		defer componentWorkers.Done()
		run()
	}()
}

// WaitComponentWorkers is called after cancellation and before closing either database.
func WaitComponentWorkers(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		componentWorkers.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
