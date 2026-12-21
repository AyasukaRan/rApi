package model

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/QuantumNous/new-api/common"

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

// A detail contains only the captured headers and the original body field.
// A chunked body stays a manifest: archive migration never concatenates
// histories or expands them in the gateway's request path.
const (
	archivedDetail      = "s3_detail_v2"
	archivedEmpty       = "s3_empty_v2"
	archiveHeaderPrefix = "s3h2:"
)

type archivedTraceDetail struct {
	Headers  string `json:"headers"`
	Body     string `json:"body"`
	Encoding string `json:"encoding"`
}

func (t *RequestTrace) detailReference(digest string) (tracearchive.Reference, error) {
	if t.Id <= 0 || t.Seq < 0 || t.TraceId == "" || t.CreatedAt <= 0 {
		return tracearchive.Reference{}, tracearchive.ErrInvalid
	}
	return tracearchive.NewReference("detail:"+tracearchive.LegScope(t.TraceId, t.Seq, t.Id), digest)
}

func (t *RequestTrace) ArchiveDetail() (tracearchive.Reference, []byte, error) {
	if !utf8.ValidString(t.Headers) || !utf8.ValidString(t.Body) || !utf8.ValidString(t.BodyEncoding) ||
		(t.BodyEncoding != "" && t.BodyEncoding != requestTraceChunksEncoding && t.BodyEncoding != tracearchive.InlineEncoding) {
		return tracearchive.Reference{}, nil, tracearchive.ErrInvalid
	}
	fields := archivedTraceDetail{Headers: t.Headers, Body: t.Body, Encoding: t.BodyEncoding}
	data, err := common.Marshal(fields)
	if err != nil || len(data) > tracearchive.MaxBody {
		return tracearchive.Reference{}, nil, tracearchive.ErrInvalid
	}
	ref, err := t.detailReference(requestTraceDigest(data))
	return ref, data, err
}

func (t *RequestTrace) archiveDetail(ctx context.Context) (archivedTraceDetail, error) {
	var fields archivedTraceDetail
	digest, ok := strings.CutPrefix(t.Headers, archiveHeaderPrefix)
	if !ok || common.IsSatellite() {
		return fields, tracearchive.ErrInvalid
	}
	ref, err := t.detailReference(digest)
	if err != nil {
		return fields, err
	}
	raw, err := tracearchive.Fetch(ctx, t.CreatedAt/tracearchive.Hour*tracearchive.Hour, []tracearchive.Reference{ref}, tracearchive.MaxBody)
	if err != nil {
		return fields, err
	}
	if common.Unmarshal(raw[0], &fields) != nil ||
		(fields.Encoding != "" && fields.Encoding != requestTraceChunksEncoding && fields.Encoding != tracearchive.InlineEncoding) {
		return archivedTraceDetail{}, tracearchive.ErrInvalid
	}
	return fields, nil
}

// RestoreTraceHeaders never follows a chunk manifest or loads a binary object.
func (t *RequestTrace) RestoreTraceHeaders(ctx context.Context) error {
	if !strings.HasPrefix(t.Headers, archiveHeaderPrefix) {
		return nil
	}
	fields, err := t.archiveDetail(ctx)
	if err != nil {
		return err
	}
	t.Headers = fields.Headers
	return nil
}

// Replace only rows whose current contents still match an audited S3 range.
// Keep the retry identity in SQL so log filtering never depends on S3.
func ReferenceArchivedTraceDetails(db *gorm.DB, hour int64, ids []int, verified func(tracearchive.Reference) bool) error {
	if hour <= 0 || hour%tracearchive.Hour != 0 || hour > time.Now().Unix()-2*tracearchive.Hour || len(ids) == 0 || len(ids) > 128 || verified == nil {
		return errors.New("invalid trace detail retirement window")
	}
	return db.Transaction(func(tx *gorm.DB) error {
		var rows []RequestTrace
		if err := lockForUpdate(tx).Select("id,trace_id,seq,created_at,headers,body,body_encoding,body_size,truncated,direction").
			Where("id IN ? AND created_at >= ? AND created_at < ?", ids, hour, hour+tracearchive.Hour).
			Order("id").Find(&rows).Error; err != nil {
			return err
		}
		if len(rows) != len(ids) {
			return errors.New("trace detail changed during archival")
		}
		var expression strings.Builder
		expression.WriteString("CASE id")
		headers := make([]any, 0, len(rows)*2)
		bodies := make([]any, 0, len(rows)*2)
		encodings := make([]any, 0, len(rows)*2)
		for i := range rows {
			r := &rows[i]
			ref, _, err := r.ArchiveDetail()
			if err != nil || !verified(ref) {
				return errors.New("trace detail was not verified")
			}
			identity, encoding := "", archivedDetail
			if r.Body == "" && r.BodyEncoding == "" {
				encoding = archivedEmpty
			} else if r.Direction == TraceDirectionClientRequest {
				identity = logRetryBodyIdentity(r)
			}
			expression.WriteString(" WHEN ? THEN ?")
			headers = append(headers, r.Id, archiveHeaderPrefix+hex.EncodeToString(ref[32:]))
			bodies = append(bodies, r.Id, identity)
			encodings = append(encodings, r.Id, encoding)
		}
		expression.WriteString(" END")
		update := tx.Model(&RequestTrace{}).Where("id IN ?", ids).UpdateColumns(map[string]any{
			"headers":       gorm.Expr(expression.String(), headers...),
			"body":          gorm.Expr(expression.String(), bodies...),
			"body_encoding": gorm.Expr(expression.String(), encodings...),
		})
		if update.Error != nil {
			return update.Error
		}
		if update.RowsAffected != int64(len(ids)) {
			return errors.New("trace detail retirement count mismatch")
		}
		return nil
	})
}
