package service

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/logger"
	"github.com/QuantumNous/new-api/model"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/bytedance/gopkg/util/gopool"
	"github.com/gin-gonic/gin"
	"github.com/shopspring/decimal"
)

// ---------------------------------------------------------------------------
// BillingSession — 统一计费会话
// ---------------------------------------------------------------------------

// BillingSession 封装单次请求的预扣费/结算/退款生命周期。
// 实现 relaycommon.BillingSettler 接口。
type BillingSession struct {
	relayInfo                  *relaycommon.RelayInfo
	funding                    FundingSource
	preConsumedQuota           int  // 实际预扣额度（信任用户可能为 0）
	tokenConsumed              int  // 令牌额度实际扣减量
	extraReserved              int  // 发送前补充预扣的额度（订阅退款时需要单独回滚）
	trusted                    bool // 是否命中信任额度旁路
	committedActual            int
	fundingSettled             bool   // funding.Settle 已成功，资金来源已提交
	settled                    bool   // Settle 全部完成（资金 + 令牌）
	refunded                   bool   // Refund 已调用
	lang                       string // 请求声明的语言，为空表示未声明
	mu                         sync.Mutex
	durable                    bool
	reservationModelName       string
	terminalPayload            *model.RequestSettlementPayload
	terminalIntent             *model.RequestSettlementIntent
	terminalDiagnosticLog      *model.Log
	realtimeDurable            bool
	realtimeOwner              *os.File
	realtimeOwnerConfirmed     bool
	realtimeFreeWalletOverflow bool
	realtimePendingGate        atomic.Bool
	realtimeSequence           int64
	realtimeActual             int
	realtimeUsage              dto.RealtimeUsage
	realtimeEvents             map[string]string
	realtimePending            []*realtimeCheckpoint
	realtimeObserved           bool // Actual Realtime usage must never be treated as a failed unbilled reservation.
	terminalStaged             bool // The immutable terminal intent is durable, even if its application is pending.
}

var ErrRealtimeSettlementPending = errors.New("realtime financial settlement is pending")

// PrepareRealtimeBillingSession fixes the financial owner before either
// websocket reader starts. A free channel has an explicit zero baseline;
// it never adopts an unknown monetary reservation from an earlier process.
func PrepareRealtimeBillingSession(c *gin.Context, info *relaycommon.RelayInfo) *types.NewAPIError {
	if info == nil || info.Billing != nil || !durableRequestSettlementEnabled(info) {
		return nil
	}
	if !info.PriceData.FreeModel {
		return PreConsumeBilling(c, 0, info)
	}
	session := &BillingSession{relayInfo: info, lang: i18n.StatedLang(c), funding: &WalletFunding{userId: info.UserId}}
	if apiErr := session.preConsume(c, 0); apiErr != nil {
		return apiErr
	}
	info.Billing = session
	return nil
}

func RealtimeAdmissionRequired(info *relaycommon.RelayInfo, eventType string) bool {
	if info == nil {
		return false
	}
	session, ok := info.Billing.(*BillingSession)
	if !ok || !session.realtimeDurable {
		return false
	}
	return eventType == dto.RealtimeEventTypeResponseCreate || (eventType == dto.RealtimeEventInputAudioBufferAppend || eventType == "input_audio_buffer.commit") && session.realtimePendingGate.Load()
}

// CheckRealtimeAdmission runs in the session's bounded admission task, so
// response.cancel and other control frames never wait for a ledger query.
func CheckRealtimeAdmission(ctx context.Context, info *relaycommon.RelayInfo) (err error) {
	if info == nil {
		return ErrRealtimeSettlementPending
	}
	session, ok := info.Billing.(*BillingSession)
	if !ok || !session.realtimeDurable {
		return nil
	}
	budgetCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if !session.mu.TryLock() {
		return ErrRealtimeSettlementPending
	}
	defer func() { session.realtimePendingGate.Store(err != nil); session.mu.Unlock() }()
	if session.settled || session.terminalPayload != nil || session.refunded {
		return ErrRealtimeSettlementPending
	}
	if err := session.applyRealtimePendingLocked(budgetCtx); err != nil {
		return err
	}
	var parent model.RequestSettlement
	if err := model.DB.WithContext(budgetCtx).Where("request_id = ?", info.RequestId).First(&parent).Error; err != nil {
		return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
	}
	if !parent.Realtime || parent.State != "reserved" || parent.UserID != info.UserId || parent.TokenID != info.TokenId || parent.Funding != session.funding.Source() || parent.SubscriptionID != info.SubscriptionId || parent.StartedAt != info.StartTime.Unix() || parent.ModelName != session.reservationModelName || parent.RealtimeSequence != session.realtimeSequence || parent.RealtimeActual != session.realtimeActual || parent.ReservedQuota < 0 || parent.ReservedQuota > common.MaxQuota || parent.RealtimeActual < 0 || parent.RealtimeActual > parent.ReservedQuota || parent.TokenReserved < 0 || parent.TokenReserved > common.MaxQuota || parent.FreeReserved < 0 || parent.FreeReserved > int64(parent.ReservedQuota) || parent.WalletReserved < 0 || parent.WalletReserved > int64(parent.ReservedQuota) {
		return model.ErrRequestSettlementConflict
	}
	// Current reservations include money already owned by this session. Only
	// their unobserved remainder can fund another turn, never the initial hold
	// after an earlier checkpoint has replaced it with completed consumption.
	ownUnused := int64(parent.ReservedQuota - max(parent.RealtimeActual, session.realtimeActual))
	ownFree := min(ownUnused, max(parent.FreeReserved-int64(parent.RealtimeActual), 0))
	ownWallet := min(ownUnused-ownFree, max(parent.WalletReserved-max(int64(parent.RealtimeActual)-parent.FreeReserved, 0), 0))
	ownToken := min(ownUnused, max(int64(parent.TokenReserved)-int64(parent.RealtimeActual), 0))
	noAdditionalCharge := info.PriceData.FreeModel || (info.UsePrice || info.PriceData.UsePrice) && parent.RealtimeSequence > 0
	var user model.User
	if err := model.DB.WithContext(budgetCtx).Select("id", "quota", "status").First(&user, info.UserId).Error; err != nil {
		return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
	}
	if user.Status != common.UserStatusEnabled {
		return errors.New("user is not enabled")
	}
	switch session.funding.Source() {
	case BillingSourceWallet:
		if !noAdditionalCharge && int64(user.Quota)+ownWallet <= 0 {
			return ErrInsufficientWalletQuota
		}
	case BillingSourceSubscription, BillingSourceFreeAllowance:
		var sub model.UserSubscription
		if err := model.DB.WithContext(budgetCtx).Where("user_id = ?", info.UserId).First(&sub, info.SubscriptionId).Error; err != nil {
			return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
		}
		if sub.Status != "active" || sub.EndTime <= common.GetTimestamp() {
			return ErrInsufficientWalletQuota
		}
		var reservation model.SubscriptionPreConsumeRecord
		if err := model.DB.WithContext(budgetCtx).Where("request_id = ? AND user_subscription_id = ?", info.RequestId, sub.Id).First(&reservation).Error; err != nil {
			return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
		}
		if reservation.PeriodGeneration != sub.ResetGeneration || reservation.PeriodStart != sub.LastResetTime || reservation.Status == "refunded" {
			return ErrInsufficientWalletQuota
		}
		if session.funding.Source() == BillingSourceSubscription {
			if !noAdditionalCharge && sub.AmountTotal > 0 && sub.AmountUsed-ownUnused >= sub.AmountTotal {
				return ErrInsufficientWalletQuota
			}
		} else if !noAdditionalCharge && sub.AmountUsed-ownFree >= sub.AmountTotal && (!parent.RealtimeFreeWalletOverflow || int64(user.Quota)+ownWallet <= 0) {
			return ErrInsufficientWalletQuota
		}
	}
	if !info.IsPlayground {
		var token model.Token
		if err := model.DB.WithContext(budgetCtx).Where(&model.Token{UserId: info.UserId, Key: strings.TrimPrefix(info.TokenKey, "sk-")}).First(&token, info.TokenId).Error; err != nil {
			return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
		}
		if token.Status != common.TokenStatusEnabled || token.ExpiredTime != -1 && token.ExpiredTime < common.GetTimestamp() {
			return model.ErrTokenInvalid
		}
		if !noAdditionalCharge && !token.UnlimitedQuota && int64(token.RemainQuota)+ownToken <= 0 {
			return model.ErrRequestTokenInsufficient
		}
	}
	if info.DailyQuotaTracked {
		budget, err := model.GetUserDailyQuotaUsage(budgetCtx, info.UserId, info.StartTime.Unix())
		if err != nil {
			return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
		}
		if budget.Ready && !noAdditionalCharge && (budget.Limit > 0 || model.UserChannelDailyLimit(info.UserId, info.DailyChannelID) > 0) {
			var own model.DailyQuotaRequest
			if err := model.DB.WithContext(budgetCtx).Where("node_id = ? AND request_id = ? AND user_id = ? AND day = ?", model.DailyQuotaNodeID(), parent.RequestID, parent.UserID, model.DailyQuotaDay(parent.StartedAt)).Limit(1).Find(&own).Error; err != nil {
				return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
			}
			ownDaily := min(ownUnused, max(own.Reserved, 0))
			if budget.Limit > 0 && budget.Used+budget.Reserved-ownDaily >= budget.Limit {
				return model.ErrDailyQuotaExceeded
			}
			if own.ChannelID != info.DailyChannelID {
				ownDaily = 0
			}
			if err := model.CheckRealtimeChannelBudget(budgetCtx, info.UserId, info.DailyChannelID, budget.Day, ownDaily); err != nil {
				return err
			}
		}
	}
	return nil
}

type realtimeCheckpoint struct {
	intent       *model.RequestSettlementIntent
	file         *os.File
	published    bool
	publishError error
}

// ReleaseRealtimeOwner runs only after the request and its readers finish.
// Closing a lease never guesses an unpersisted financial outcome.
func ReleaseRealtimeOwner(info *relaycommon.RelayInfo) {
	if info == nil {
		return
	}
	session, ok := info.Billing.(*BillingSession)
	if !ok {
		return
	}
	session.mu.Lock()
	defer session.mu.Unlock()
	for _, pending := range session.realtimePending {
		if pending.file != nil {
			_ = pending.file.Close()
			pending.file = nil
		}
	}
	if session.realtimeOwner != nil {
		_ = session.realtimeOwner.Close()
		session.realtimeOwner = nil
	}
}

// Settle 根据实际消耗额度进行结算。
// 资金来源和令牌额度分两步提交：若资金来源已提交但令牌调整失败，
// 会标记 fundingSettled 防止 Refund 对已提交的资金来源执行退款。
func (s *BillingSession) Settle(actualQuota int) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.durable {
		return errors.New("durable request settlement requires its consumption log")
	}
	if s.settled {
		return nil
	}
	delta := actualQuota - s.preConsumedQuota
	if delta == 0 && s.funding.Source() != BillingSourceFreeAllowance {
		s.committedActual = actualQuota
		s.settled = true
		return nil
	}
	// 1) 调整资金来源（仅在尚未提交时执行，防止重复调用）
	if !s.fundingSettled {
		if err := s.funding.Settle(delta); err != nil {
			return err
		}
		s.fundingSettled = true
		s.committedActual = actualQuota
	}
	// 2) 调整令牌额度
	var tokenErr error
	if !s.relayInfo.IsPlayground && delta != 0 {
		if delta > 0 {
			tokenErr = model.DecreaseTokenQuota(s.relayInfo.TokenId, s.relayInfo.TokenKey, delta)
		} else {
			tokenErr = model.IncreaseTokenQuota(s.relayInfo.TokenId, s.relayInfo.TokenKey, -delta)
		}
		if tokenErr != nil {
			// 资金来源已提交，令牌调整失败只能记录日志；标记 settled 防止 Refund 误退资金
			common.SysLog(common.LogText("error adjusting token quota after funding settled (userId=%d, tokenId=%d, delta=%d): %s",
				s.relayInfo.UserId, s.relayInfo.TokenId, delta, tokenErr.Error()))
		}
	}
	// 3) 更新 relayInfo 上的订阅 PostDelta（用于日志）
	if s.funding.Source() == BillingSourceSubscription {
		s.relayInfo.SubscriptionPostDelta += int64(delta)
	}
	if free, ok := s.funding.(*FreeAllowanceFunding); ok && free.result != nil && free.result.Settled {
		s.relayInfo.FreeQuotaConsumed = free.result.FreeQuota
		s.relayInfo.WalletQuotaDeducted = free.result.WalletQuota
		s.relayInfo.SubscriptionPostDelta = free.result.FreeQuota - s.relayInfo.SubscriptionPreConsumed
	}
	s.settled = true
	return tokenErr
}

// applyRealtimePendingLocked only replays immutable observations. It does not
// derive a replacement delta from an uncertain SQL acknowledgement.
func (s *BillingSession) applyRealtimePendingLocked(parentCtx context.Context) error {
	if len(s.realtimePending) == 0 {
		return nil
	}
	for _, pending := range s.realtimePending {
		if pending.published {
			continue
		}
		// A failed sync/rename is not durable ownership. Release only our descriptor
		// and retry the same immutable file; never substitute a terminal summary.
		if pending.file != nil {
			_ = pending.file.Close()
			pending.file = nil
		}
		pending.file, pending.publishError = model.PublishRequestSettlementIntent(pending.intent)
		pending.published = pending.publishError == nil
		if pending.publishError != nil {
			common.SysError(common.LogText("Terminal financial intent local persistence failed; SQL handoff will be attempted: %s", s.relayInfo.RequestId))
		}
	}
	ctx, cancel := context.WithTimeout(parentCtx, 5*time.Second)
	defer cancel()
	for len(s.realtimePending) > 0 {
		pending := s.realtimePending[0]
		if errors.Is(pending.publishError, model.ErrRequestSettlementConflict) || errors.Is(pending.publishError, model.ErrRequestSettlementIntentOwned) {
			return pending.publishError
		}
		row, err := model.ApplyRequestRealtimeIntent(ctx, pending.intent)
		if err != nil {
			s.realtimePendingGate.Store(true)
			if pending.published {
				// SQL recovery may take over this turn while the separate session
				// lease still prevents recovery from declaring the live session ended.
				if pending.file != nil {
					_ = pending.file.Close()
					pending.file = nil
				}
				common.SysError(common.LogText("Financial intent SQL handoff remains pending: %s", s.relayInfo.RequestId))
				return fmt.Errorf("%w: %v", ErrRealtimeSettlementPending, err)
			}
			if pending.publishError != nil {
				common.SysError(common.LogText("Terminal financial intent is not confirmed durable; reservation retained; operator reconciliation required: %s", s.relayInfo.RequestId))
			}
			return errors.Join(err, pending.publishError)
		}
		s.preConsumedQuota, s.tokenConsumed = row.ReservedQuota, row.TokenReserved
		s.syncRelayInfo()
		recordRequestBilledQuota(s.relayInfo, row.RealtimeActual)
		if pending.file != nil {
			_ = pending.file.Close()
		}
		s.realtimePending[0] = nil
		s.realtimePending = s.realtimePending[1:]
	}
	return nil
}

// observeRealtimeTurn freezes sequence, monetary target and usage before any I/O.
// The returned observed flag is independent of whether the SQL commit is known.
func (s *BillingSession) observeRealtimeTurn(ctx *gin.Context, turnID string, turnQuota int, usage *dto.RealtimeUsage) (int, bool, error) {
	raw, err := common.Marshal(struct {
		Quota, ChannelID int
		ModelName, Group string
		Usage            *dto.RealtimeUsage
	}{turnQuota, s.relayInfo.ChannelId, s.relayInfo.GetBillingModelName(), s.relayInfo.UsingGroup, usage})
	if err != nil {
		return 0, false, err
	}
	fingerprint := fmt.Sprintf("%x", sha256.Sum256(raw))
	eventKey := ""
	if turnID != "" {
		eventKey = fmt.Sprintf("%x", sha256.Sum256([]byte(turnID)))
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.realtimeDurable || !s.durable || s.settled || s.terminalPayload != nil || usage == nil {
		return 0, false, errors.New("invalid realtime settlement state")
	}
	if eventKey != "" && s.realtimeEvents[eventKey] != "" {
		if s.realtimeEvents[eventKey] != fingerprint {
			return 0, false, model.ErrRequestSettlementConflict
		}
		return 0, false, s.applyRealtimePendingLocked(context.Background())
	}
	if s.realtimeSequence >= common.MaxWalletQuota {
		return 0, false, errors.New("realtime observation sequence limit reached")
	}
	if s.relayInfo.UsePrice || s.relayInfo.PriceData.UsePrice {
		if s.realtimeSequence > 0 {
			turnQuota = 0
		}
	}
	nextUsage := accumulateObservedRealtimeUsage(s.relayInfo, s.realtimeUsage, *usage)
	actual, clamp := common.QuotaFromDecimalChecked(decimal.NewFromInt(int64(s.realtimeActual)).Add(decimal.NewFromInt(int64(turnQuota))))
	noteQuotaClamp(s.relayInfo, clamp)
	sequence := s.realtimeSequence + 1
	params := realtimeCheckpointLogParams(ctx, s.relayInfo, &nextUsage, actual)
	log := model.BuildConsumeLog(ctx, s.relayInfo.UserId, params, false)
	log.RequestId = s.relayInfo.RequestId
	intent, err := model.NewRequestRealtimeIntent(s.relayInfo.RequestId, sequence, turnID, turnQuota, model.RequestSettlementPayload{Version: 1, Actual: actual, ObservedUsage: &model.RequestSettlementUsage{PromptTokens: nextUsage.InputTokens, CompletionTokens: nextUsage.OutputTokens}, ChannelID: s.relayInfo.ChannelId, CountUsage: nextUsage.TotalTokens > 0 || s.relayInfo.UsePrice || s.relayInfo.PriceData.UsePrice, DailyQuota: s.relayInfo.DailyQuotaTracked, Log: log})
	if err != nil {
		return 0, false, err
	}
	s.realtimeObserved = true
	s.realtimeSequence = sequence
	s.realtimeActual = actual
	s.realtimeUsage = nextUsage
	// A successful charge may exhaust a budget too. Require one admission
	// before further VAD audio, then restore the per-frame SQL-free path.
	s.realtimePendingGate.Store(true)
	if eventKey != "" {
		if s.realtimeEvents == nil {
			s.realtimeEvents = make(map[string]string)
		}
		s.realtimeEvents[eventKey] = fingerprint
	}
	s.realtimePending = append(s.realtimePending, &realtimeCheckpoint{intent: intent})
	return turnQuota, true, s.applyRealtimePendingLocked(context.Background())
}

// Refund 退还所有预扣费，幂等安全，异步执行。
func (s *BillingSession) Refund(c *gin.Context) {
	s.mu.Lock()
	if s.durable {
		if s.terminalPayload != nil || s.settled || s.realtimeObserved {
			s.mu.Unlock()
			return
		}
		s.mu.Unlock()
		if err := s.finishDurableRequest(model.RequestSettlementPayload{Version: 1, Refund: true, DailyQuota: s.relayInfo.DailyQuotaTracked}); err != nil {
			logger.LogError(c, "durable request refund remains pending: "+err.Error())
		}
		return
	}
	if !s.settled && !s.refunded && !s.fundingSettled {
		releaseDailyQuota(s.relayInfo)
	}
	if s.settled || s.refunded || !s.needsRefundLocked() {
		s.mu.Unlock()
		return
	}
	s.refunded = true
	s.mu.Unlock()

	logger.LogInfo(c, common.LogText("user %d request failed, refunding the pre-consumed quota (token_quota=%s, funding=%s)",
		s.relayInfo.UserId,
		logger.FormatQuota(s.tokenConsumed),
		s.funding.Source(),
	))

	// 复制需要的值到闭包中
	tokenId := s.relayInfo.TokenId
	tokenKey := s.relayInfo.TokenKey
	isPlayground := s.relayInfo.IsPlayground
	tokenConsumed := s.tokenConsumed
	extraReserved := s.extraReserved
	subscriptionId := s.relayInfo.SubscriptionId
	requestID := s.relayInfo.RequestId
	funding := s.funding

	startBillingRefund(func() {
		// 1) 退还资金来源
		if err := funding.Refund(); err != nil {
			common.SysLog(common.LogText("error refunding billing source: %s", err.Error()))
		}
		if extraReserved > 0 && funding.Source() == BillingSourceSubscription && subscriptionId > 0 {
			if err := model.PostConsumeUserSubscriptionDeltaForRequest(subscriptionId, requestID, -int64(extraReserved)); err != nil {
				common.SysLog(common.LogText("error refunding subscription extra reserved quota: %s", err.Error()))
			}
		}
		// 2) 退还令牌额度
		if tokenConsumed > 0 && !isPlayground {
			if err := model.IncreaseTokenQuota(tokenId, tokenKey, tokenConsumed); err != nil {
				common.SysLog(common.LogText("error refunding token quota: %s", err.Error()))
			}
		}
	})
}

// NeedsRefund 返回是否存在需要退还的预扣状态。
func (s *BillingSession) NeedsRefund() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.needsRefundLocked()
}

func (s *BillingSession) needsRefundLocked() bool {
	if s.durable {
		return !s.settled && s.terminalPayload == nil && !s.realtimeObserved
	}
	if s.settled || s.refunded || s.fundingSettled {
		// fundingSettled 时资金来源已提交结算，不能再退预扣费
		return false
	}
	if s.relayInfo != nil && s.relayInfo.DailyQuotaTracked {
		return true
	}
	if s.tokenConsumed > 0 {
		return true
	}
	// 订阅可能在 tokenConsumed=0 时仍预扣了额度
	if sub, ok := s.funding.(*SubscriptionFunding); ok && sub.preConsumed > 0 {
		return true
	}
	if free, ok := s.funding.(*FreeAllowanceFunding); ok && free.result != nil {
		return true
	}
	return false
}

// GetPreConsumedQuota 返回实际预扣的额度。
func (s *BillingSession) GetPreConsumedQuota() int {
	return s.preConsumedQuota
}

func (s *BillingSession) Reserve(targetQuota int) error {
	return s.reserve(targetQuota, false)
}

// ReserveBeforeSubmit 在发起上游请求前补扣，钱包余额必须覆盖差额。
func (s *BillingSession) ReserveBeforeSubmit(targetQuota int) error {
	return s.reserve(targetQuota, true)
}

func (s *BillingSession) reserve(targetQuota int, requireAvailableQuota bool) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.settled && !s.refunded && targetQuota > s.preConsumedQuota {
		if err := reserveDailyQuota(s.relayInfo, targetQuota, true); err != nil {
			return err
		}
	}

	if s.relayInfo != nil {
		_, imageRequest := s.relayInfo.Request.(*dto.ImageRequest)
		requireAvailableQuota = requireAvailableQuota || imageRequest || s.relayInfo.ImageRequestCount > 0
	}
	if s.settled || s.refunded || s.trusted && !requireAvailableQuota || targetQuota <= s.preConsumedQuota {
		return nil
	}

	delta := targetQuota - s.preConsumedQuota
	if delta <= 0 {
		return nil
	}
	if s.durable {
		return s.reserveDurableRequest(targetQuota, requireAvailableQuota)
	}

	if err := s.reserveFunding(delta, requireAvailableQuota); err != nil {
		return err
	}
	if err := s.reserveToken(delta); err != nil {
		s.rollbackFundingReserve(delta)
		return err
	}

	s.preConsumedQuota += delta
	s.tokenConsumed += delta
	s.extraReserved += delta
	if requireAvailableQuota {
		s.trusted = false
	}
	s.syncRelayInfo()
	return nil
}

// ---------------------------------------------------------------------------
// PreConsume — 统一预扣费入口（含信任额度旁路）
// ---------------------------------------------------------------------------

// preConsume 执行预扣费：信任检查 -> 令牌预扣 -> 资金来源预扣。
// 任一步骤失败时原子回滚已完成的步骤。
func (s *BillingSession) preConsume(c *gin.Context, quota int) *types.NewAPIError {
	effectiveQuota := quota

	// ---- 信任额度旁路 ----
	if !durableRequestSettlementEnabled(s.relayInfo) && s.shouldTrust(c) {
		s.trusted = true
		effectiveQuota = 0
		logger.LogInfo(c, common.LogText("user %d has enough quota, trusted without pre-consume (funding=%s)", s.relayInfo.UserId, s.funding.Source()))
	} else if effectiveQuota > 0 {
		logger.LogInfo(c, common.LogText("user %d needs pre-consume %s (funding=%s)", s.relayInfo.UserId, logger.FormatQuota(effectiveQuota), s.funding.Source()))
	}
	if durableRequestSettlementEnabled(s.relayInfo) {
		s.durable = true
		s.realtimeDurable = s.relayInfo.RelayFormat == types.RelayFormatOpenAIRealtime
		if s.realtimeDurable {
			owner, err := model.AcquireRequestRealtimeOwner(s.relayInfo.RequestId)
			s.realtimeOwner = owner
			s.realtimeOwnerConfirmed = err == nil
			if errors.Is(err, model.ErrRequestSettlementConflict) || errors.Is(err, model.ErrRequestSettlementIntentOwned) {
				if owner != nil {
					_ = owner.Close()
					s.realtimeOwner = nil
				}
				return types.NewError(err, types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
			}
			if err != nil {
				common.SysError(common.LogText("Terminal financial intent local persistence failed; SQL handoff will be attempted: %s", s.relayInfo.RequestId))
			}
		}
		s.reservationModelName = s.relayInfo.GetBillingModelName()
		requireQuota := !(s.realtimeDurable && s.relayInfo.PriceData.FreeModel && effectiveQuota == 0)
		if err := s.reserveDurableRequest(effectiveQuota, requireQuota); err != nil {
			if s.realtimeOwner != nil {
				if model.RequestReservationDefinitelyRejected(err) {
					cleanupCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					cleanupErr := model.AbandonRequestRealtimeOwner(cleanupCtx, s.relayInfo.RequestId, s.realtimeOwner, err)
					cancel()
					if cleanupErr != nil {
						common.SysError(common.LogText("Realtime reservation owner cleanup remains pending: %s", s.relayInfo.RequestId))
					}
				}
				_ = s.realtimeOwner.Close()
				s.realtimeOwner = nil
			}
			if IsDailyQuotaAdmissionError(err) {
				return dailyQuotaAdmissionError(c, err)
			}
			if errors.Is(err, model.ErrRequestTokenInsufficient) {
				return types.NewErrorWithStatusCode(err, types.ErrorCodePreConsumeTokenQuotaFailed, http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
			}
			if errors.Is(err, model.ErrRequestWalletInsufficient) || errors.Is(err, model.ErrFreeAllowanceWalletInsufficient) || strings.Contains(err.Error(), "subscription quota insufficient") || strings.Contains(err.Error(), "no active subscription") {
				return types.NewErrorWithStatusCode(err, types.ErrorCodeInsufficientUserQuota, http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
			}
			return types.NewError(err, types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
		}
		return nil
	}

	// ---- 1) 预扣令牌额度 ----
	if effectiveQuota > 0 {
		if err := PreConsumeTokenQuota(s.relayInfo, effectiveQuota); err != nil {
			return types.NewErrorWithStatusCode(err, types.ErrorCodePreConsumeTokenQuotaFailed, http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
		}
		s.tokenConsumed = effectiveQuota
	}

	// ---- 2) 预扣资金来源 ----
	if err := s.funding.PreConsume(effectiveQuota); err != nil {
		// 预扣费失败，回滚令牌额度
		if s.tokenConsumed > 0 && !s.relayInfo.IsPlayground {
			if rollbackErr := model.IncreaseTokenQuota(s.relayInfo.TokenId, s.relayInfo.TokenKey, s.tokenConsumed); rollbackErr != nil {
				common.SysLog(common.LogText("error rolling back token quota (userId=%d, tokenId=%d, amount=%d, fundingErr=%s): %s",
					s.relayInfo.UserId, s.relayInfo.TokenId, s.tokenConsumed, err.Error(), rollbackErr.Error()))
			}
			s.tokenConsumed = 0
		}
		// TODO: model 层应定义哨兵错误（如 ErrNoActiveSubscription），用 errors.Is 替代字符串匹配
		if errors.Is(err, ErrInsufficientWalletQuota) || errors.Is(err, model.ErrFreeAllowanceWalletInsufficient) {
			userQuota, quotaErr := model.GetUserQuota(s.relayInfo.UserId, false)
			if quotaErr != nil {
				userQuota = 0
			}
			return types.NewErrorWithStatusCode(
				errors.New(i18n.T(c, i18n.MsgQuotaUserInsufficient, map[string]any{"Remaining": logger.FormatQuota(userQuota)})),
				types.ErrorCodeInsufficientUserQuota, http.StatusForbidden,
				types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
		}
		errMsg := err.Error()
		if strings.Contains(errMsg, "no active subscription") || strings.Contains(errMsg, "subscription quota insufficient") {
			return types.NewErrorWithStatusCode(errors.New(i18n.T(c, i18n.MsgQuotaSubscriptionInsufficient, map[string]any{"Error": errMsg})), types.ErrorCodeInsufficientUserQuota, http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
		}
		return types.NewError(err, types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
	}

	s.preConsumedQuota = effectiveQuota

	// ---- 同步 RelayInfo 兼容字段 ----
	s.syncRelayInfo()

	return nil
}

// New sessions opt in only after the operator has drained and flushed legacy
// batch writers. An existing session never acquires a second reservation.
func durableRequestSettlementEnabled(info *relaycommon.RelayInfo) bool {
	if !model.RequestSettlementEnabled() || common.BatchUpdateEnabled || common.UsingLogDatabase(common.DatabaseTypeClickHouse) || info == nil || info.IsChannelTest || info.IsPlayground || info.TaskRelayInfo != nil || info.ImageRequestCount > 0 {
		return false
	}
	if info.RelayFormat == types.RelayFormatOpenAIRealtime {
		return true
	}
	if info.ClientWs != nil {
		return false
	}
	switch info.RelayFormat {
	case types.RelayFormatOpenAI, types.RelayFormatOpenAIResponses, types.RelayFormatOpenAIResponsesCompaction, types.RelayFormatClaude, types.RelayFormatGemini:
		return true
	default:
		return false
	}
}

// Ordinary response handlers must not adopt a Realtime reservation.
func ordinaryRequestSettlementEnabled(info *relaycommon.RelayInfo) bool {
	return info != nil && info.RelayFormat != types.RelayFormatOpenAIRealtime && durableRequestSettlementEnabled(info)
}

func (s *BillingSession) reserveDurableRequest(target int, requireQuota bool) error {
	info := s.relayInfo
	tokenID := info.TokenId
	if info.IsPlayground {
		tokenID = 0
	}
	// A channel retry can change the pricing alias. The original reservation's
	// funding identity stays fixed while its cumulative quota target can grow.
	spec := model.RequestReservation{RequestID: info.RequestId, UserID: info.UserId, TokenID: tokenID, Funding: s.funding.Source(), ModelName: s.reservationModelName, StartedAt: info.StartTime.Unix(), Target: target, RequireQuota: requireQuota, Realtime: s.realtimeDurable, RealtimeOwnerConfirmed: s.realtimeOwnerConfirmed}
	spec.DailyQuota = dailyQuotaAccounting.Load() && !s.realtimeDurable && !info.DailyQuotaTracked && info.Billing == nil
	spec.ChannelID = info.DailyChannelID
	spec.LedgerQueueWait = info.LedgerQueueWait
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	row, err := model.ReserveRequestSettlement(ctx, spec)
	if err != nil && ctx.Err() == nil && !IsDailyQuotaAdmissionError(err) {
		// Same identity and cumulative target: this also resolves a lost COMMIT ACK.
		firstErr := err
		spec.ConfirmReservation = true
		row, err = model.ReserveRequestSettlement(ctx, spec)
		if err != nil && !(model.RequestReservationDefinitelyRejected(firstErr) && model.RequestReservationDefinitelyRejected(err)) {
			err = errors.Join(firstErr, err)
		}
	}
	if err != nil {
		return err
	}
	if spec.DailyQuota {
		info.DailyQuotaTracked = true
		info.DailyReservedQuota = row.ReservedQuota
	}
	s.preConsumedQuota, s.tokenConsumed = row.ReservedQuota, row.TokenReserved
	s.realtimeFreeWalletOverflow = row.RealtimeFreeWalletOverflow
	switch funding := s.funding.(type) {
	case *WalletFunding:
		funding.consumed = row.ReservedQuota
	case *SubscriptionFunding:
		funding.subscriptionId, funding.preConsumed = row.SubscriptionID, int64(row.ReservedQuota)
		funding.AmountTotal, funding.AmountUsedAfter = row.SubscriptionTotal, row.SubscriptionUsed
		if plan, err := model.GetSubscriptionPlanInfoByUserSubscriptionId(row.SubscriptionID); err == nil && plan != nil {
			funding.PlanId, funding.PlanTitle = plan.PlanId, plan.PlanTitle
		}
	case *FreeAllowanceFunding:
		funding.reserved = int64(row.ReservedQuota)
		funding.result = &model.FreeAllowanceResult{SubscriptionID: row.SubscriptionID, FreeQuota: row.FreeReserved, WalletQuota: row.WalletReserved, AmountTotal: row.SubscriptionTotal, AmountUsed: row.SubscriptionUsed}
		if plan, err := model.GetSubscriptionPlanInfoByUserSubscriptionId(row.SubscriptionID); err == nil && plan != nil {
			funding.result.PlanID, funding.result.PlanTitle = plan.PlanId, plan.PlanTitle
		}
	}
	s.syncRelayInfo()
	return nil
}

func (s *BillingSession) finishDurableRequest(payload model.RequestSettlementPayload) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.realtimeDurable {
		payload.RealtimeSequence = s.realtimeSequence
		if s.realtimeObserved {
			if payload.Refund {
				return model.ErrRequestSettlementConflict
			}
			// Preserve a terminal even when the last checkpoint is still pending.
			// Its expected sequence prevents premature final accounting.
			_ = s.applyRealtimePendingLocked(context.Background())
		}
	}
	if s.terminalPayload != nil {
		if s.terminalPayload.Actual != payload.Actual || s.terminalPayload.Refund != payload.Refund || s.terminalPayload.Version != payload.Version || s.terminalPayload.ActualObserved != payload.ActualObserved {
			return model.ErrRequestSettlementConflict
		}
		if payload.ActualObserved && (payload.ObservedUsage == nil || s.terminalPayload.ObservedUsage == nil || *payload.ObservedUsage != *s.terminalPayload.ObservedUsage) {
			return model.ErrRequestSettlementConflict
		}
	} else {
		intent, err := model.NewRequestSettlementIntent(s.relayInfo.RequestId, payload)
		if err != nil {
			return err
		}
		s.terminalIntent = intent
		s.terminalDiagnosticLog = payload.Log
		frozen := intent.Payload()
		s.terminalPayload = &frozen
	}
	if s.settled {
		return nil
	}
	// The terminal response is never retried or converted into a gateway error
	// because an observation store failed. At least one durable owner is needed.
	journalOwner, journalErr := model.PublishRequestSettlementIntent(s.terminalIntent)
	if journalOwner != nil {
		defer journalOwner.Close()
	}
	if errors.Is(journalErr, model.ErrRequestSettlementConflict) || errors.Is(journalErr, model.ErrRequestSettlementIntentOwned) {
		return journalErr
	}
	if journalErr != nil {
		common.SysError(common.LogText("Terminal financial intent local persistence failed; SQL handoff will be attempted: %s", s.relayInfo.RequestId))
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var row *model.RequestSettlement
	var err error
	for range 2 {
		err = model.StageRequestSettlementIntent(ctx, s.terminalIntent, s.terminalDiagnosticLog)
		if err == nil {
			s.terminalStaged = true
			row, err = model.ApplyUserRequestSettlement(ctx, s.relayInfo.RequestId, s.relayInfo.UserId)
		}
		if err == nil || ctx.Err() != nil {
			break
		}
	}
	if err != nil {
		if journalErr != nil && !s.terminalStaged {
			// The journal shard may have become available while SQL was
			// blocked. Retry only the frozen intent, never the model call or
			// a fresh calculation. Do not disturb an existing file owner.
			if journalOwner == nil && !errors.Is(err, model.ErrRequestSettlementConflict) {
				owner, retryErr := model.PublishRequestSettlementIntent(s.terminalIntent)
				if owner != nil {
					_ = owner.Close()
				}
				if retryErr == nil {
					common.SysError(common.LogText("Financial intent SQL handoff remains pending: %s", s.relayInfo.RequestId))
					return err
				}
				journalErr = errors.Join(journalErr, retryErr)
			}
			common.SysError(common.LogText("Terminal financial intent is not confirmed durable; reservation retained; operator reconciliation required: %s", s.relayInfo.RequestId))
		}
		return errors.Join(err, journalErr)
	}
	s.settled, s.fundingSettled, s.committedActual = true, true, row.ActualQuota
	s.relayInfo.BillingFundingCommitted = true
	s.relayInfo.FreeQuotaConsumed, s.relayInfo.WalletQuotaDeducted = row.FreeQuota, row.WalletQuota
	if row.Funding == BillingSourceSubscription {
		s.relayInfo.SubscriptionPostDelta = int64(row.ActualQuota) - s.relayInfo.SubscriptionPreConsumed
	}
	if row.Funding == BillingSourceFreeAllowance {
		s.relayInfo.SubscriptionPostDelta = row.FreeQuota - s.relayInfo.SubscriptionPreConsumed
	}
	recordRequestBilledQuota(s.relayInfo, row.ActualQuota)
	if row.ActualQuota > 0 {
		switch row.Funding {
		case BillingSourceSubscription:
			checkAndSendSubscriptionQuotaNotify(s.relayInfo)
		case BillingSourceFreeAllowance:
			if row.WalletQuota > 0 {
				checkAndSendQuotaNotify(s.relayInfo, int(row.WalletQuota), 0)
			}
		default:
			checkAndSendQuotaNotify(s.relayInfo, row.ActualQuota-row.ReservedQuota, row.ReservedQuota)
		}
	}
	// Delivery can be dropped or interrupted without losing the committed log
	// payload: the independent recovery pass reads it from the primary database.
	requestID := row.RequestID
	gopool.Go(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := model.DeliverRequestSettlementLog(ctx, requestID); err != nil {
			common.SysError("request consumption log delivery remains pending")
		}
	})
	return nil
}

func (s *BillingSession) reserveFunding(delta int, requireAvailableQuota bool) error {
	switch funding := s.funding.(type) {
	case *FreeAllowanceFunding:
		if err := funding.PreConsume(s.preConsumedQuota + delta); err != nil {
			return types.NewErrorWithStatusCode(err, types.ErrorCodeInsufficientUserQuota, http.StatusForbidden, types.ErrOptionWithSkipRetry())
		}
		return nil
	case *WalletFunding:
		if requireAvailableQuota {
			// Image quantities and task retry prices are known before
			// submission. Reserve atomically instead of admitting wallet debt.
			if err := funding.PreConsume(delta); err != nil {
				if errors.Is(err, ErrInsufficientWalletQuota) {
					return types.NewErrorWithStatusCode(err, types.ErrorCodeInsufficientUserQuota, http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
				}
				return types.NewError(err, types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
			}
			return nil
		}
		// 与结算补扣（SettleBilling 正差额 → WalletFunding.Settle）语义一致：
		// 全额无条件扣减，余额不足的部分记为欠费（余额可为负），不中断请求，
		// 保证日志记录的预扣额度与用户余额的实际变动始终对账一致。
		// DecreaseUserQuota 仅在数据库错误时失败。
		if err := model.DecreaseUserQuota(funding.userId, delta, false); err != nil {
			return types.NewError(err, types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
		}
		funding.consumed += delta
		return nil
	case *SubscriptionFunding:
		if err := model.PostConsumeUserSubscriptionDeltaForRequest(funding.subscriptionId, funding.requestId, int64(delta)); err != nil {
			return types.NewErrorWithStatusCode(
				errors.New(i18n.Translate(s.lang, i18n.MsgQuotaSubscriptionInsufficient, map[string]any{"Error": err.Error()})),
				types.ErrorCodeInsufficientUserQuota,
				http.StatusForbidden,
				types.ErrOptionWithSkipRetry(),
				types.ErrOptionWithNoRecordErrorLog(),
			)
		}
		return nil
	default:
		return types.NewError(fmt.Errorf("unsupported funding source: %s", s.funding.Source()), types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
	}
}

func (s *BillingSession) rollbackFundingReserve(delta int) {
	switch funding := s.funding.(type) {
	case *FreeAllowanceFunding:
		if err := funding.PreConsume(s.preConsumedQuota); err != nil {
			common.SysError(common.LogText("failed to roll back free allowance reserve: %s", err.Error()))
		}
	case *WalletFunding:
		if err := model.IncreaseUserQuota(funding.userId, delta, false); err != nil {
			common.SysLog(common.LogText("error rolling back wallet funding reserve: %s", err.Error()))
		} else {
			funding.consumed -= delta
		}
	case *SubscriptionFunding:
		if err := model.PostConsumeUserSubscriptionDeltaForRequest(funding.subscriptionId, funding.requestId, -int64(delta)); err != nil {
			common.SysLog(common.LogText("error rolling back subscription funding reserve: %s", err.Error()))
		}
	}
}

func (s *BillingSession) reserveToken(delta int) error {
	if delta <= 0 || s.relayInfo.IsPlayground {
		return nil
	}
	if err := PreConsumeTokenQuota(s.relayInfo, delta); err != nil {
		return types.NewErrorWithStatusCode(err, types.ErrorCodePreConsumeTokenQuotaFailed, http.StatusForbidden, types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
	}
	return nil
}

// shouldTrust 统一信任额度检查，适用于钱包和订阅。
func (s *BillingSession) shouldTrust(c *gin.Context) bool {
	// Synchronous writers must reserve before relay, including during the
	// Redis-to-SQL authority transition. A cached balance cannot bypass it.
	if !common.BatchUpdateEnabled || model.RequestQuotaSQLAuthoritative() {
		return false
	}
	// 异步任务（ForcePreConsume=true）必须预扣全额，不允许信任旁路
	if s.relayInfo.ForcePreConsume {
		return false
	}

	trustQuota := operation_setting.GetQuotaSetting().TrustQuotaUSD * common.QuotaPerUnit
	if trustQuota <= 0 || math.IsNaN(trustQuota) || math.IsInf(trustQuota, 0) {
		return false
	}

	// 检查令牌是否充足
	tokenTrusted := s.relayInfo.TokenUnlimited
	if !tokenTrusted {
		tokenQuota := c.GetInt("token_quota")
		tokenTrusted = float64(tokenQuota) > trustQuota
	}
	if !tokenTrusted {
		return false
	}

	switch s.funding.Source() {
	case BillingSourceWallet:
		return float64(s.relayInfo.UserQuota) > trustQuota
	case BillingSourceSubscription:
		// 订阅不能启用信任旁路。原因：
		// 1. PreConsumeUserSubscription 要求 amount>0 来创建预扣记录并锁定订阅
		// 2. SubscriptionFunding.PreConsume 忽略参数，始终用 s.amount 预扣
		// 3. 若信任旁路将 effectiveQuota 设为 0，会导致 preConsumedQuota 与实际订阅预扣不一致
		return false
	default:
		return false
	}
}

// syncRelayInfo 将 BillingSession 的状态同步到 RelayInfo 的兼容字段上。
func (s *BillingSession) syncRelayInfo() {
	info := s.relayInfo
	info.FinalPreConsumedQuota = s.preConsumedQuota
	info.BillingSource = s.funding.Source()

	if sub, ok := s.funding.(*SubscriptionFunding); ok {
		info.SubscriptionId = sub.subscriptionId
		info.SubscriptionPreConsumed = sub.preConsumed + int64(s.extraReserved)
		info.SubscriptionPostDelta = 0
		info.SubscriptionAmountTotal = sub.AmountTotal
		info.SubscriptionAmountUsedAfterPreConsume = sub.AmountUsedAfter + int64(s.extraReserved)
		info.SubscriptionPlanId = sub.PlanId
		info.SubscriptionPlanTitle = sub.PlanTitle
	} else if free, ok := s.funding.(*FreeAllowanceFunding); ok && free.result != nil {
		info.SubscriptionId = free.result.SubscriptionID
		info.SubscriptionPlanId = free.result.PlanID
		info.SubscriptionPlanTitle = free.result.PlanTitle
		info.SubscriptionPreConsumed = free.result.FreeQuota
		info.SubscriptionPostDelta = 0
		info.SubscriptionAmountTotal = free.result.AmountTotal
		info.SubscriptionAmountUsedAfterPreConsume = free.result.AmountUsed
	} else {
		info.SubscriptionId = 0
		info.SubscriptionPreConsumed = 0
	}
}

// ---------------------------------------------------------------------------
// NewBillingSession 工厂 — 根据计费偏好创建会话并处理回退
// ---------------------------------------------------------------------------

// NewBillingSession 根据用户计费偏好创建 BillingSession，处理 subscription_first / wallet_first 的回退。
func NewBillingSession(c *gin.Context, relayInfo *relaycommon.RelayInfo, preConsumedQuota int) (*BillingSession, *types.NewAPIError) {
	if relayInfo == nil {
		return nil, types.NewError(fmt.Errorf("relayInfo is nil"), types.ErrorCodeInvalidRequest, types.ErrOptionWithSkipRetry())
	}

	// A designated gift applies before the user's paid-source preference.
	if !relayInfo.IsChannelTest && relayInfo.TaskRelayInfo == nil {
		matched, err := model.HasMatchingFreeAllowance(relayInfo.UserId, relayInfo.GetBillingModelName())
		if err != nil {
			return nil, types.NewError(err, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
		}
		if matched {
			userQuota, err := model.GetUserQuotaForAdmission(relayInfo.UserId, preConsumedQuota)
			if err != nil {
				return nil, types.NewError(err, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
			}
			relayInfo.UserQuota = userQuota
			session := &BillingSession{relayInfo: relayInfo, lang: i18n.StatedLang(c), funding: &FreeAllowanceFunding{requestID: relayInfo.RequestId, userID: relayInfo.UserId, modelName: relayInfo.GetBillingModelName()}}
			if apiErr := session.preConsume(c, preConsumedQuota); apiErr == nil {
				return session, nil
			} else if !errors.Is(apiErr, model.ErrNoFreeAllowance) {
				return nil, apiErr
			}
		}
	}
	pref := common.NormalizeBillingPreference(relayInfo.UserSetting.BillingPreference)

	// 钱包路径需要先检查用户额度
	tryWallet := func() (*BillingSession, *types.NewAPIError) {
		userQuota, err := model.GetUserQuotaForAdmission(relayInfo.UserId, preConsumedQuota)
		if err != nil {
			return nil, types.NewError(err, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
		}
		if userQuota <= 0 {
			return nil, types.NewErrorWithStatusCode(
				errors.New(i18n.T(c, i18n.MsgQuotaUserInsufficient, map[string]any{"Remaining": logger.FormatQuota(userQuota)})),
				types.ErrorCodeInsufficientUserQuota, http.StatusForbidden,
				types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
		}
		if userQuota-preConsumedQuota < 0 {
			return nil, types.NewErrorWithStatusCode(
				errors.New(i18n.T(c, i18n.MsgQuotaPreConsumeInsufficient, map[string]any{"Remaining": logger.FormatQuota(userQuota), "Required": logger.FormatQuota(preConsumedQuota)})),
				types.ErrorCodeInsufficientUserQuota, http.StatusForbidden,
				types.ErrOptionWithSkipRetry(), types.ErrOptionWithNoRecordErrorLog())
		}
		relayInfo.UserQuota = userQuota

		session := &BillingSession{
			relayInfo: relayInfo,
			funding:   &WalletFunding{userId: relayInfo.UserId},
			lang:      i18n.StatedLang(c),
		}
		if apiErr := session.preConsume(c, preConsumedQuota); apiErr != nil {
			return nil, apiErr
		}
		return session, nil
	}

	trySubscription := func() (*BillingSession, *types.NewAPIError) {
		subConsume := int64(preConsumedQuota)
		if subConsume <= 0 {
			subConsume = 1
		}
		session := &BillingSession{
			relayInfo: relayInfo,
			lang:      i18n.StatedLang(c),
			funding: &SubscriptionFunding{
				requestId: relayInfo.RequestId,
				userId:    relayInfo.UserId,
				modelName: relayInfo.GetBillingModelName(),
				amount:    subConsume,
			},
		}
		// 必须传 subConsume 而非 preConsumedQuota，保证 SubscriptionFunding.amount、
		// preConsume 参数和 FinalPreConsumedQuota 三者一致，避免订阅多扣费。
		if apiErr := session.preConsume(c, int(subConsume)); apiErr != nil {
			return nil, apiErr
		}
		return session, nil
	}

	switch pref {
	case "subscription_only":
		return trySubscription()
	case "wallet_only":
		return tryWallet()
	case "wallet_first":
		session, err := tryWallet()
		if err != nil {
			if err.GetErrorCode() == types.ErrorCodeInsufficientUserQuota {
				return trySubscription()
			}
			return nil, err
		}
		return session, nil
	case "subscription_first":
		fallthrough
	default:
		hasSub, subCheckErr := model.HasActiveUserSubscription(relayInfo.UserId)
		if subCheckErr != nil {
			return nil, types.NewError(subCheckErr, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
		}
		if !hasSub {
			return tryWallet()
		}
		session, apiErr := trySubscription()
		if apiErr != nil {
			if apiErr.GetErrorCode() == types.ErrorCodeInsufficientUserQuota {
				// 仅当用户的活跃订阅允许钱包回退时才回退到钱包，否则返回订阅额度不足错误
				allowOverflow, overflowErr := model.UserActiveSubscriptionsAllowWalletOverflow(relayInfo.UserId)
				if overflowErr != nil {
					return nil, types.NewError(overflowErr, types.ErrorCodeQueryDataError, types.ErrOptionWithSkipRetry())
				}
				if allowOverflow {
					return tryWallet()
				}
				return nil, apiErr
			}
			return nil, apiErr
		}
		return session, nil
	}
}

// settleConsumption persists only financial metadata on the request path.
// Request trace/body capture is independent and must not delay this intent.
func (s *BillingSession) settleConsumption(ctx *gin.Context, params model.RecordConsumeLogParams, countUsage, actualObserved bool) error {
	if actualObserved && (!s.durable || s.realtimeDurable) {
		return model.ErrRequestSettlementConflict
	}
	common.SetContextKey(ctx, constant.ContextKeyConsumeLog, &params)
	var log *model.Log
	if common.LogConsumeEnabled {
		log = model.BuildConsumeLog(ctx, s.relayInfo.UserId, params, false)
		log.RequestId = s.relayInfo.RequestId
	}
	version := 1
	if actualObserved {
		version = 2
	}
	if err := s.finishDurableRequest(model.RequestSettlementPayload{Version: version, ActualObserved: actualObserved, Actual: params.Quota, ObservedUsage: &model.RequestSettlementUsage{PromptTokens: params.PromptTokens, CompletionTokens: params.CompletionTokens}, ChannelID: params.ChannelId, CountUsage: countUsage, DailyQuota: s.relayInfo.DailyQuotaTracked, Log: log}); err != nil {
		return err
	}
	ctx.Set("daily_quota_recorded", s.relayInfo.DailyQuotaTracked)
	observeDeepSeekSpend(ctx, s.relayInfo, log)
	return nil
}
