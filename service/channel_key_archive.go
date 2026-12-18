package service

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/keyusage"
)

var nextKeyRoutingRefresh atomic.Int64

// The primary uses its live counters plus confirmed satellite history. Every
// satellite gets the combined view. No model request waits for this exchange.
func ExportKeyRoutingSnapshot(ctx context.Context) (*keyusage.RoutingSnapshot, error) {
	if !keyUsageArchiveEnabled() || !common.RedisEnabled || common.RDB == nil {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	snapshot, err := model.SatelliteRoutingTotals(ctx, time.Now().UnixMilli())
	if err != nil {
		return nil, err
	}
	for channelID, totals := range snapshot.Channels {
		local, err := keyusage.LocalRoutingTotals(ctx, channelID)
		if err != nil {
			return nil, err
		}
		if err := keyusage.ReplaceRoutingTotals(ctx, channelID, snapshot.AsOf, totals); err != nil {
			return nil, err
		}
		for identity, current := range local {
			t := totals[identity]
			t.Tokens += current.Tokens
			t.CostUSD += current.CostUSD
			t.Unknown += current.Unknown
			t.Attempts += current.Attempts
			totals[identity] = t
		}
	}
	return snapshot, nil
}

// ExchangeKeySpend piggybacks on the signed routing snapshot only. A missing
// or stale peer must not hold up archive acknowledgements or live admission.
func ExchangeKeySpend(ctx context.Context, peer string, incoming map[int]keyusage.SpendSnapshot) map[int]keyusage.SpendSnapshot {
	if !common.RedisEnabled || common.RDB == nil || !keyUsageArchiveEnabled() || peer != "" && len(incoming) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	channels, err := model.ListDailyBalanceWeightChannels(ctx)
	if err != nil {
		common.SysError("failed to load DeepSeek routing channels")
		return nil
	}
	now := time.Now()
	outgoing := make(map[int]keyusage.SpendSnapshot)
	for _, channel := range channels {
		period := deepSeekSpendPeriod(channel, now)
		if period == "" {
			continue
		}
		var offer *keyusage.SpendSnapshot
		if peer != "" {
			value, ok := incoming[channel.Id]
			if !ok || value.Period != period {
				continue
			}
			offer = &value
		}
		snapshot, err := keyusage.ExchangeSpend(ctx, channel.Id, period, peer, offer)
		if err != nil || snapshot == nil {
			common.SysError(common.LogText("key spend exchange failed for channel %d", channel.Id))
			continue
		}
		outgoing[channel.Id] = *snapshot
	}
	return outgoing
}

// Activation follows deployment of compatible readers and natural retirement
// of old writers. The existing option stream distributes the switch to satellites.
func keyUsageArchiveEnabled() bool {
	common.OptionMapRWMutex.RLock()
	defer common.OptionMapRWMutex.RUnlock()
	return common.OptionMap["KeyUsageArchiveEnabled"] == "true"
}

func InitKeyUsageHistory() {
	keyusage.SetHistoryStore(model.KeyUsageHistoryStore{})
}

func StartKeyUsageArchive(ctx context.Context) {
	InitKeyUsageHistory()
	if !componentSyncLaneEnabled("archive") {
		return
	}
	if !common.IsMasterNode && !common.IsSatellite() {
		return
	}
	startComponentWorker(func() { runKeyUsageArchiveWorker(ctx) })
}

// ArchiveChannelKeyUsagePage copies one bounded page before requesting removal.
// Satellites only enqueue it: their authenticated durable ACK performs removal.
func ArchiveChannelKeyUsagePage(ctx context.Context, channelID int, after keyusage.Cursor) (keyusage.Cursor, bool, int, error) {
	if !keyUsageArchiveEnabled() {
		return after, false, 0, nil
	}
	page, err := keyusage.ReadArchivePage(ctx, channelID, after, 128)
	if err != nil {
		return after, false, 0, err
	}
	if len(page.Items) > 0 {
		if common.IsSatellite() {
			err = model.QueueKeyUsageArchive(ctx, channelID, page.Items)
		} else {
			err = model.ImportKeyUsageArchive(ctx, "primary", model.KeyUsageArchivePayload{
				Operation: "archive", ChannelID: channelID, Snapshots: page.Items,
			})
			if err == nil {
				_, err = keyusage.AckArchive(ctx, channelID, page.Items)
			}
		}
		if err != nil {
			return after, false, 0, err
		}
	}
	return page.Next, page.Done, len(page.Items), nil
}

func runKeyUsageArchiveWorker(ctx context.Context) {
	var scan uint64
	var channels []int
	var after keyusage.Cursor
	var lastError time.Time
	for ctx.Err() == nil {
		if !keyUsageArchiveEnabled() || !common.RedisEnabled || common.RDB == nil {
			if !waitSatelliteSync(ctx, 5*time.Second) {
				return
			}
			continue
		}
		batchCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		var err error
		if len(channels) == 0 {
			var keys []string
			keys, scan, err = common.RDB.Scan(batchCtx, scan, "new-api:key_usage:v1:*:events", 64).Result()
			for _, key := range keys {
				value, ok := strings.CutPrefix(key, "new-api:key_usage:v1:{")
				if !ok {
					continue
				}
				value, ok = strings.CutSuffix(value, "}:events")
				channel, parseErr := strconv.Atoi(value)
				if !ok || parseErr != nil || channel <= 0 {
					continue
				}
				channels = append(channels, channel)
			}
		}
		if err == nil && len(channels) > 0 {
			var done bool
			after, done, _, err = ArchiveChannelKeyUsagePage(batchCtx, channels[0], after)
			if done || err != nil {
				// Retry this channel on the next scan without starving others.
				channels, after = channels[1:], keyusage.Cursor{}
			}
		}
		cancel()
		delay := 250 * time.Millisecond
		if err != nil {
			if time.Since(lastError) >= time.Minute && !errors.Is(err, context.Canceled) {
				common.SysError(common.LogText("channel key usage archival deferred; source records retained"))
				lastError = time.Now()
			}
			delay = 5 * time.Second
		} else if len(channels) == 0 && scan == 0 {
			delay = 30 * time.Second
			if common.IsSatellite() {
				delay = 2 * time.Second
			} else {
				cleanupCtx, stopCleanup := context.WithTimeout(ctx, 2*time.Second)
				deleted, cleanupErr := model.PruneKeyUsageArchive(cleanupCtx, 256)
				stopCleanup()
				if cleanupErr != nil && time.Since(lastError) >= time.Minute {
					common.SysError(common.LogText("channel key usage history cleanup deferred"))
					lastError = time.Now()
				} else if deleted == 256 {
					delay = 250 * time.Millisecond
				}
			}
		}
		if !waitSatelliteSync(ctx, delay) {
			return
		}
	}
}
