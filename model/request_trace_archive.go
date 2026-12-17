package model

import (
	"errors"
	"strings"
	"time"

	"github.com/QuantumNous/new-api/pkg/tracearchive"
	"gorm.io/gorm"
)

// ReferenceArchivedTraceLegs replaces only inline bodies in one small batch.
// Recompute the digest under the row lock: a late correction or a deleted row
// must never acquire a reference verified against different bytes. No object
// store or network calls are made while holding these locks.
func ReferenceArchivedTraceLegs(db *gorm.DB, bucket int64, ids []int, verified func(tracearchive.Reference) bool) error {
	if bucket <= 0 || bucket%tracearchive.Day != 0 || bucket > time.Now().Unix()-2*tracearchive.Day || len(ids) == 0 || len(ids) > 256 || verified == nil {
		return errors.New("invalid archived trace batch")
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var rows []RequestTrace
		err := lockForUpdate(tx).Select("id,trace_id,seq,body").
			Where("id IN ? AND created_at >= ? AND created_at < ?", ids, bucket, bucket+tracearchive.Day).
			Where("(body_encoding IS NULL OR body_encoding = '') AND body IS NOT NULL AND body <> ''").
			Order("id").Find(&rows).Error
		if err != nil {
			return err
		}
		if len(rows) != len(ids) {
			return errors.New("archived trace source changed")
		}
		var expr strings.Builder
		expr.WriteString("CASE id")
		args := make([]any, 0, len(rows)*2)
		for i := range rows {
			row := &rows[i]
			digest := requestTraceDigest([]byte(row.Body))
			ref, err := tracearchive.NewReference(tracearchive.LegScope(row.TraceId, row.Seq, row.Id), digest)
			if err != nil || !verified(ref) {
				return errors.New("archived trace body has not been verified")
			}
			expr.WriteString(" WHEN ? THEN ?")
			args = append(args, row.Id, digest)
		}
		expr.WriteString(" ELSE body END")
		result := tx.Model(&RequestTrace{}).Where("id IN ?", ids).UpdateColumns(map[string]any{
			"body": gorm.Expr(expr.String(), args...), "body_encoding": tracearchive.InlineEncoding,
		})
		if result.Error != nil {
			return result.Error
		}
		if result.RowsAffected != int64(len(rows)) {
			return errors.New("archived trace reference count mismatch")
		}
		return nil
	})
}
