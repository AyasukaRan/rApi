package openai

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/logger"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relay/helper"
	"github.com/QuantumNous/new-api/relay/requestplugin"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
	"github.com/gorilla/websocket"
)

func OpenaiRealtimeHandler(c *gin.Context, info *relaycommon.RelayInfo) (*types.NewAPIError, *dto.RealtimeUsage) {
	if info == nil || info.ClientWs == nil || info.TargetWs == nil {
		return types.NewError(fmt.Errorf("invalid websocket connection"), types.ErrorCodeBadResponse), nil
	}
	if apiErr := service.PrepareRealtimeBillingSession(c, info); apiErr != nil {
		return apiErr, nil
	}

	info.IsStream = true
	clientConn := info.ClientWs
	targetConn := info.TargetWs

	clientClosed := make(chan struct{})
	targetClosed := make(chan struct{})
	errChan := make(chan error, 2)

	localUsage := &dto.RealtimeUsage{}
	sumUsage := &dto.RealtimeUsage{}
	var readers sync.WaitGroup
	var usageMu sync.Mutex
	countState := relaycommon.RelayInfo{InputAudioFormat: info.InputAudioFormat, OutputAudioFormat: info.OutputAudioFormat, RealtimeTools: info.RealtimeTools, IsFirstRequest: info.IsFirstRequest}
	reportError := func(err error) {
		select {
		case errChan <- err:
		default:
		}
	}
	countTokens := func(event dto.RealtimeEvent) (int, int, error) {
		usageMu.Lock()
		snapshot := &relaycommon.RelayInfo{InputAudioFormat: countState.InputAudioFormat, OutputAudioFormat: countState.OutputAudioFormat, RealtimeTools: countState.RealtimeTools, IsFirstRequest: countState.IsFirstRequest}
		usageMu.Unlock()
		return service.CountTokenRealtime(snapshot, event, info.UpstreamModelName)
	}

	// The request plugins answer the client and cancel upstream responses
	// from either reader, so each socket takes one writer at a time.
	var clientWriteMu, targetWriteMu sync.Mutex
	sessionCtx, stopSession := context.WithCancel(c.Request.Context())
	defer stopSession()
	admissionSlot := make(chan struct{}, 1)
	var responseAdmissionGeneration, audioAdmissionGeneration atomic.Uint64
	writeClient := func(message []byte) error {
		clientWriteMu.Lock()
		defer clientWriteMu.Unlock()
		return helper.WssString(c, clientConn, string(message))
	}
	writeTarget := func(message []byte) error {
		targetWriteMu.Lock()
		defer targetWriteMu.Unlock()
		return helper.WssString(c, targetConn, string(message))
	}
	forwardClientEvent := func(event dto.RealtimeEvent, message []byte, generation *atomic.Uint64, expected uint64) error {
		if generation != nil && generation.Load() != expected {
			return nil
		}
		textToken, audioToken, err := countTokens(event)
		if err != nil {
			return fmt.Errorf("error counting text token: %v", err)
		}
		targetWriteMu.Lock()
		defer targetWriteMu.Unlock()
		if err := sessionCtx.Err(); err != nil {
			return err
		}
		// A cancel/clear that passed while SQL admission was waiting revokes
		// this unsent event. The write lock preserves order once it is sent.
		if generation != nil && generation.Load() != expected {
			return nil
		}
		logger.LogInfo(c, common.LogText("type: %s, textToken: %d, audioToken: %d", event.Type, textToken, audioToken))
		// Count only an admitted frame that is about to be sent. A rejected
		// audio frame must never become fallback usage on disconnect.
		usageMu.Lock()
		localUsage.TotalTokens += textToken + audioToken
		localUsage.InputTokens += textToken + audioToken
		localUsage.InputTokenDetails.TextTokens += textToken
		localUsage.InputTokenDetails.AudioTokens += audioToken
		usageMu.Unlock()
		return helper.WssString(c, targetConn, string(message))
	}
	admissionError := func(eventID string, err error) {
		code, key := "billing_pending", i18n.MsgRelayRealtimeBillingPending
		if !errors.Is(err, service.ErrRealtimeSettlementPending) {
			code, key = "billing_unavailable", i18n.MsgRelayRealtimeBillingUnavailable
		}
		event := dto.RealtimeEvent{Type: dto.RealtimeEventTypeError, EventId: eventID, Error: &types.OpenAIError{Type: "invalid_request_error", Code: code, Message: i18n.T(c, key)}}
		encoded, marshalErr := common.Marshal(event)
		if marshalErr != nil {
			reportError(marshalErr)
			return
		}
		if writeErr := writeClient(encoded); writeErr != nil {
			reportError(writeErr)
		}
	}
	plugins := requestplugin.NewRealtime(c, info, func(message []byte) {
		if err := writeClient(message); err != nil {
			reportError(fmt.Errorf("error writing to client: %v", err))
		}
	}, func(message []byte) {
		if err := writeTarget(message); err != nil {
			reportError(fmt.Errorf("error writing to target: %v", err))
		}
	})
	if plugins != nil {
		// The consume log reads what the plugins did once the session ends.
		defer plugins.Close(info)
	}

	readers.Add(1)
	gopool.Go(func() {
		defer readers.Done()
		defer close(clientClosed)
		defer func() {
			if r := recover(); r != nil {
				reportError(fmt.Errorf("panic in client reader: %v", r))
			}
		}()
		for {
			select {
			case <-c.Request.Context().Done():
				return
			default:
				_, message, err := clientConn.ReadMessage()
				if err != nil {
					if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
						reportError(fmt.Errorf("error reading from client: %v", err))
					}
					return
				}

				realtimeEvent := &dto.RealtimeEvent{}
				err = common.Unmarshal(message, realtimeEvent)
				if err != nil {
					reportError(fmt.Errorf("error unmarshalling message: %v", err))
					return
				}
				if plugins != nil {
					patched, dropped := plugins.ClientEvent(realtimeEvent.Type, message)
					if dropped {
						continue
					}
					if patched != nil {
						message, realtimeEvent = patched, &dto.RealtimeEvent{}
						if err = common.Unmarshal(message, realtimeEvent); err != nil {
							reportError(fmt.Errorf("error unmarshalling message: %v", err))
							return
						}
					}
				}

				switch realtimeEvent.Type {
				case "response.cancel":
					var cancel struct {
						ResponseID string `json:"response_id"`
					}
					// An explicit upstream response ID targets an older response,
					// not a create that has not yet reached the upstream.
					if common.Unmarshal(message, &cancel) == nil && cancel.ResponseID == "" {
						responseAdmissionGeneration.Add(1)
					}
				case "input_audio_buffer.clear":
					audioAdmissionGeneration.Add(1)
				}
				if realtimeEvent.Type == dto.RealtimeEventTypeSessionUpdate {
					if realtimeEvent.Session != nil {
						if realtimeEvent.Session.Tools != nil {
							usageMu.Lock()
							countState.RealtimeTools = realtimeEvent.Session.Tools
							usageMu.Unlock()
						}
					}
				}

				if service.RealtimeAdmissionRequired(info, realtimeEvent.Type) {
					generation := &responseAdmissionGeneration
					if realtimeEvent.Type != dto.RealtimeEventTypeResponseCreate {
						generation = &audioAdmissionGeneration
					}
					expected := generation.Load()
					select {
					case admissionSlot <- struct{}{}:
						readers.Add(1)
						gopool.Go(func() {
							defer readers.Done()
							defer func() { <-admissionSlot }()
							if err := service.CheckRealtimeAdmission(sessionCtx, info); err != nil {
								admissionError(realtimeEvent.EventId, err)
								return
							}
							if err := forwardClientEvent(*realtimeEvent, message, generation, expected); err != nil {
								reportError(err)
							}
						})
					default:
						admissionError(realtimeEvent.EventId, service.ErrRealtimeSettlementPending)
					}
					continue
				}
				err = forwardClientEvent(*realtimeEvent, message, nil, 0)
				if err != nil {
					reportError(fmt.Errorf("error writing to target: %v", err))
					return
				}

			}
		}
	})

	readers.Add(1)
	gopool.Go(func() {
		defer readers.Done()
		defer close(targetClosed)
		defer func() {
			if r := recover(); r != nil {
				reportError(fmt.Errorf("panic in target reader: %v", r))
			}
		}()
		for {
			select {
			case <-c.Request.Context().Done():
				return
			default:
				_, message, err := targetConn.ReadMessage()
				if err != nil {
					if !websocket.IsCloseError(err, websocket.CloseNormalClosure, websocket.CloseGoingAway) {
						reportError(fmt.Errorf("error reading from target: %v", err))
					}
					return
				}
				info.SetFirstResponseTime()
				realtimeEvent := &dto.RealtimeEvent{}
				err = common.Unmarshal(message, realtimeEvent)
				if err != nil {
					reportError(fmt.Errorf("error unmarshalling message: %v", err))
					return
				}

				// quota is what a response.done was charged.
				quota := 0
				if realtimeEvent.Type == dto.RealtimeEventTypeResponseDone {
					if realtimeEvent.Response == nil {
						reportError(fmt.Errorf("response.done is missing its response"))
						return
					}
					turnUsage := realtimeEvent.Response.Usage
					var detachedLocal *dto.RealtimeUsage
					if turnUsage == nil {
						textToken, audioToken, countErr := countTokens(*realtimeEvent)
						if countErr != nil {
							reportError(fmt.Errorf("error counting text token: %v", countErr))
							return
						}
						usageMu.Lock()
						countState.IsFirstRequest = false
						localUsage.TotalTokens += textToken + audioToken
						localUsage.InputTokens += textToken + audioToken
						localUsage.InputTokenDetails.TextTokens += textToken
						localUsage.InputTokenDetails.AudioTokens += audioToken
						turnUsage = localUsage
						detachedLocal = localUsage
						localUsage = &dto.RealtimeUsage{}
						usageMu.Unlock()
					} else {
						usageMu.Lock()
						detachedLocal = localUsage
						localUsage = &dto.RealtimeUsage{}
						usageMu.Unlock()
					}
					// Detach this turn before SQL: a concurrent disconnect must
					// join its charge, never replay a partially applied charge.
					var observed bool
					quota, observed, err = preConsumeUsage(c, info, turnUsage, sumUsage, realtimeEvent.EventId)
					if !observed && detachedLocal != nil {
						usageMu.Lock()
						accumulateRealtimeUsage(localUsage, detachedLocal)
						usageMu.Unlock()
					}
					if err != nil && !errors.Is(err, service.ErrRealtimeSettlementPending) {
						reportError(fmt.Errorf("error consume usage: %v", err))
						return
					}
					logger.LogInfo(c, common.LogText("realtime streaming sumUsage: %v", sumUsage))
				} else if realtimeEvent.Type == dto.RealtimeEventTypeSessionUpdated || realtimeEvent.Type == dto.RealtimeEventTypeSessionCreated {
					realtimeSession := realtimeEvent.Session
					if realtimeSession != nil {
						// update audio format
						usageMu.Lock()
						countState.InputAudioFormat = common.GetStringIfEmpty(realtimeSession.InputAudioFormat, countState.InputAudioFormat)
						countState.OutputAudioFormat = common.GetStringIfEmpty(realtimeSession.OutputAudioFormat, countState.OutputAudioFormat)
						usageMu.Unlock()
					}
				} else {
					textToken, audioToken, err := countTokens(*realtimeEvent)
					if err != nil {
						reportError(fmt.Errorf("error counting text token: %v", err))
						return
					}
					logger.LogInfo(c, common.LogText("type: %s, textToken: %d, audioToken: %d", realtimeEvent.Type, textToken, audioToken))
					usageMu.Lock()
					localUsage.TotalTokens += textToken + audioToken
					localUsage.OutputTokens += textToken + audioToken
					localUsage.OutputTokenDetails.TextTokens += textToken
					localUsage.OutputTokenDetails.AudioTokens += audioToken
					usageMu.Unlock()
				}

				if plugins != nil {
					var responseUsage *dto.RealtimeUsage
					if realtimeEvent.Response != nil {
						responseUsage = realtimeEvent.Response.Usage
					}
					plugins.ServerEvent(realtimeEvent.Type, message, responseUsage, quota)
				} else if err = writeClient(message); err != nil {
					reportError(fmt.Errorf("error writing to client: %v", err))
					return
				}

			}
		}
	})

	select {
	case <-clientClosed:
	case <-targetClosed:
	case err := <-errChan:
		//return service.OpenAIErrorWrapper(err, "realtime_error", http.StatusInternalServerError), nil
		logger.LogError(c, common.LogText("realtime error: %s", err.Error()))
	case <-c.Request.Context().Done():
	}

	// Only a terminated session reaches here. Closing its sockets releases a
	// peer blocked in ReadMessage; maintenance does not close live sessions.
	stopSession()
	_ = clientConn.Close()
	_ = targetConn.Close()
	readers.Wait()
	info.InputAudioFormat, info.OutputAudioFormat = countState.InputAudioFormat, countState.OutputAudioFormat
	info.RealtimeTools, info.IsFirstRequest = countState.RealtimeTools, countState.IsFirstRequest
	if localUsage.TotalTokens != 0 {
		_, _, _ = preConsumeUsage(c, info, localUsage, sumUsage, "")
	}

	return nil, sumUsage
}

func preConsumeUsage(ctx *gin.Context, info *relaycommon.RelayInfo, usage *dto.RealtimeUsage, totalUsage *dto.RealtimeUsage, eventID string) (int, bool, error) {
	if usage == nil || totalUsage == nil {
		return 0, false, fmt.Errorf("invalid usage pointer")
	}

	quota, observed, err := service.PreWssConsumeQuotaWithID(ctx, info, usage, eventID)
	if observed {
		accumulateRealtimeUsage(totalUsage, usage)
	}
	return quota, observed, err
}

func accumulateRealtimeUsage(totalUsage, usage *dto.RealtimeUsage) {
	// A session-wide reasoning count is exact only when every turn that
	// generated output reported its reasoning count. Zero has no presence bit.
	if usage.OutputTokens > 0 {
		reasoning := usage.OutputTokenDetails.ReasoningTokens
		previousTurnsKnown := totalUsage.OutputTokens == 0 || totalUsage.OutputTokenDetails.ReasoningTokens > 0
		if previousTurnsKnown && reasoning > 0 && reasoning <= usage.OutputTokens {
			totalUsage.OutputTokenDetails.ReasoningTokens += reasoning
		} else {
			totalUsage.OutputTokenDetails.ReasoningTokens = 0
		}
	}
	totalUsage.TotalTokens += usage.TotalTokens
	totalUsage.InputTokens += usage.InputTokens
	totalUsage.OutputTokens += usage.OutputTokens
	totalUsage.InputTokenDetails.Add(usage.InputTokenDetails)
	totalUsage.OutputTokenDetails.TextTokens += usage.OutputTokenDetails.TextTokens
	totalUsage.OutputTokenDetails.AudioTokens += usage.OutputTokenDetails.AudioTokens
}
