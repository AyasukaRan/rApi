package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"io"
	"log"
	"slices"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/tracearchive"
)

// Receipts have a separate immutable prefix. They remain available even
// after a detail ages out, so a delayed replay cannot recreate an old row.
func (j job) archiveReceipts(ctx context.Context, cutoff int64) (int, error) {
	if cutoff <= 0 || cutoff > time.Now().Unix()-model.TraceReceiptGrace {
		return 0, errors.New("invalid trace receipt cutoff")
	}
	db := j.db.WithContext(ctx)
	var rows []model.SatelliteLogReceipt
	ready := db.Model(&model.RequestTrace{}).Select("1").Where("request_traces.id = target_id AND body_encoding IN ?", []string{"s3_detail_v2", "s3_empty_v2"})
	if err := model.TraceReceiptStore(db).
		Where("kind = ? AND target_id > 0 AND created_at > 0 AND created_at < ?", "trace", cutoff).
		Where("EXISTS (?)", ready).Order("created_at, source_node, source_id").Limit(8192).Find(&rows).Error; err != nil {
		return 0, err
	}
	if len(rows) == 0 {
		return 0, nil
	}
	data, err := common.Marshal(rows)
	if err != nil || len(data) > 8<<20 {
		return 0, tracearchive.ErrInvalid
	}
	var buf bytes.Buffer
	encoder := gzip.NewWriter(&buf)
	if _, err = encoder.Write(data); err != nil {
		return 0, err
	}
	if err = encoder.Close(); err != nil {
		return 0, err
	}
	key := prefix("receipts", rows[0].CreatedAt/tracearchive.Day*tracearchive.Day) + hashString(buf.Bytes())
	if err := j.s.putVerified(ctx, key, buf.Bytes()); err != nil {
		return 0, err
	}
	raw, err := j.s.readRange(ctx, key, 0, buf.Len(), buf.Len())
	if err != nil {
		return 0, err
	}
	z, err := gzip.NewReader(bytes.NewReader(raw))
	if err != nil {
		return 0, err
	}
	check, err := io.ReadAll(io.LimitReader(z, int64(len(data))+1))
	if err != nil || z.Close() != nil || !bytes.Equal(check, data) {
		return 0, tracearchive.ErrInvalid
	}
	var verified []model.SatelliteLogReceipt
	if err := common.Unmarshal(check, &verified); err != nil || !slices.Equal(verified, rows) {
		return 0, tracearchive.ErrInvalid
	}
	grouped := map[string][]model.SatelliteLogReceipt{}
	for _, r := range verified {
		grouped[r.SourceNode] = append(grouped[r.SourceNode], r)
	}
	total := 0
	for node, group := range grouped {
		for batch := range slices.Chunk(group, 192) {
			if err := model.CompactTraceReceipts(db, node, batch, cutoff); err != nil {
				return total, err
			}
			total += len(batch)
			timer := time.NewTimer(12 * time.Millisecond)
			select {
			case <-ctx.Done():
				timer.Stop()
				return total, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return total, nil
}

func (j job) receiptWorker(ctx context.Context) error {
	for ctx.Err() == nil {
		n, err := j.archiveReceipts(ctx, time.Now().Unix()-model.TraceReceiptGrace)
		if err != nil {
			return err
		}
		if n > 0 {
			log.Printf("archived receipts rows=%d", n)
		}
		if n < 8192 {
			timer := time.NewTimer(5 * time.Minute)
			select {
			case <-ctx.Done():
				timer.Stop()
				return nil
			case <-timer.C:
			}
		}
	}
	return nil
}
