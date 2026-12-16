package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/model"
)

// One encoder materializes one leg at a time. Waiting jobs retain the existing
// bounded capture buffers/spills rather than another complete copy.
var traceHandoffEncoder sync.Mutex
var putTraceHandoffObject = PutObject

func InitTraceHandoff() error {
	if common.SatelliteReceiverOnly || common.AppComponent != common.ComponentGateway && common.AppComponent != common.ComponentTrace {
		return nil
	}
	return model.ValidateTraceHandoff()
}

func StartTraceHandoff(ctx context.Context) {
	if common.SatelliteReceiverOnly || common.AppComponent != common.ComponentTrace {
		return
	}
	startComponentWorker(func() {
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		lastReport := time.Time{}
		for ctx.Err() == nil {
			if err := model.ProcessTraceHandoffs(ctx, persistTraceHandoff); err != nil && ctx.Err() == nil && time.Since(lastReport) >= 30*time.Second {
				common.SysError("trace handoff remains pending: " + err.Error())
				lastReport = time.Now()
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	})
}

// Scrub decoded JSON string tokens too, without reserializing the surrounding
// wire body. This prevents escaped credentials resurfacing in derived titles.
func sanitizeTraceHandoffText(redactor *requestTraceCollector, text string) string {
	text = redactor.scrub(text)
	var output strings.Builder
	last := 0
	for start := 0; start < len(text); start++ {
		if text[start] != '"' {
			continue
		}
		end := start + 1
		for end < len(text) {
			if text[end] == '\\' {
				end += 2
				continue
			}
			if text[end] == '"' {
				break
			}
			end++
		}
		if end >= len(text) {
			break
		}
		var decoded string
		if common.Unmarshal([]byte(text[start:end+1]), &decoded) == nil {
			if sanitized := redactor.scrub(decoded); sanitized != decoded {
				encoded, err := common.Marshal(sanitized)
				if err == nil {
					output.WriteString(text[last:start])
					output.Write(encoded)
					last = end + 1
				}
			}
		}
		start = end
	}
	if last == 0 {
		return text
	}
	output.WriteString(text[last:])
	return output.String()
}

func prepareTraceHandoffLeg(job *traceWriteJob, index int) (model.TraceHandoffLeg, error) {
	redactor := requestTraceCollector{secrets: job.secrets}
	leg := job.legs[index]
	row := *leg.record
	row.Url = sanitizeTraceHandoffText(&redactor, row.Url)
	row.Headers = sanitizeTraceHandoffText(&redactor, row.Headers)
	row.Body = sanitizeTraceHandoffText(&redactor, row.Body)
	row.ConversationModel = redactor.scrub(row.ConversationModel)
	if row.ConversationClient != nil {
		client := redactor.scrub(*row.ConversationClient)
		row.ConversationClient = &client
	}
	if b := leg.buffer; b != nil {
		row.BodySize = b.preview.total
		body, complete := b.CompletePayload()
		if complete {
			row.Body = sanitizeTraceHandoffText(&redactor, body)
			row.Truncated = false
		} else {
			row.Body, _, row.Truncated = b.payload(&redactor)
			row.Body = sanitizeTraceHandoffText(&redactor, row.Body)
		}
	}
	var object []byte
	if leg.object != nil {
		row.BodySize, row.Truncated, row.ContentType = leg.object.total, leg.object.overflow, leg.objectContentType
		if !leg.object.overflow {
			object = leg.object.data
			for _, secret := range job.secrets {
				if bytes.Contains(object, []byte(secret)) {
					// Changing bytes could corrupt audio/images. Keep diagnostic
					// metadata but never publish known credential-bearing media.
					object, row.Truncated = nil, true
					break
				}
			}
		}
	}
	return model.NewTraceHandoffLeg(&row, object), nil
}

// The queue owns job until publication is durable. Full disk or a stopped
// consumer cannot silently discard an accepted capture. The deployment drain
// must observe success before it retires this gateway.
func (job *traceWriteJob) handoff() {
	traceHandoffEncoder.Lock()
	defer traceHandoffEncoder.Unlock()
	handoff := model.TraceHandoff{Version: 1, Node: common.NodeName, UserID: job.userID, TraceID: job.legs[0].record.TraceId}
	load := func(index int) (model.TraceHandoffLeg, error) { return prepareTraceHandoffLeg(job, index) }
	lastReport := time.Time{}
	for {
		if err := model.PublishTraceHandoff(context.Background(), handoff, len(job.legs), load); err == nil {
			return
		} else if time.Since(lastReport) >= 30*time.Second {
			common.SysError("request trace awaiting durable handoff: " + err.Error())
			lastReport = time.Now()
		}
		time.Sleep(time.Second)
	}
}

func persistTraceHandoff(ctx context.Context, handoff model.TraceHandoff, id, digest string, load func(int) (model.TraceHandoffLeg, error)) error {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	records := make([]*model.RequestTrace, 0, len(handoff.Parts))
	err := model.SaveTraceHandoff(ctx, handoff, id, digest, func(index int) (*model.RequestTrace, error) {
		leg, err := load(index)
		if err != nil {
			return nil, err
		}
		row := leg.Trace()
		if len(leg.Object) > 0 {
			key := fmt.Sprintf("traces/%s/%d-%s", row.TraceId, row.Seq, row.Direction)
			if err := putTraceHandoffObject(ctx, key, row.ContentType, int64(len(leg.Object)), bytes.NewReader(leg.Object)); err != nil {
				return nil, errors.New("trace handoff object upload failed")
			}
			row.ObjectKey = key
		}
		if row.Direction == model.TraceDirectionClientRequest && model.IsConversationTrace(row.Format, row.Url) {
			headers := http.Header{}
			if row.Headers != "" {
				_ = common.UnmarshalJsonStr(row.Headers, &headers)
			}
			body := row.Body
			if row.Truncated {
				body = ""
			}
			meta := TraceConversationMetadata(handoff.UserID, headers, body)
			row.ConversationKey, row.ConversationParentKey = meta.Key, meta.ParentKey
			row.ConversationGreeting = meta.GreetingOnly
			row.ConversationTitle, row.ConversationAgent = traceConversationLabel(meta.Title, 96), traceConversationLabel(meta.Agent, 96)
			row.ConversationTurnKey, row.ConversationParentTurnKey = meta.TurnKey, meta.ParentTurnKey
			if meta.Model != "" {
				row.ConversationModel = traceConversationLabel(meta.Model, 192)
			}
			if row.ConversationKey == "" {
				row.ConversationKey = row.TraceId
			}
			row.ConversationUserId = handoff.UserID
		}
		records = append(records, row)
		return row, nil
	})
	if err != nil {
		return err
	}
	model.NotifyRetryTraceLogs(records)
	return nil
}
