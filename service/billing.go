package service

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/logger"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/gin-gonic/gin"
)

const (
	BillingSourceWallet        = "wallet"
	BillingSourceSubscription  = "subscription"
	BillingSourceFreeAllowance = "free_allowance"
)

// PreConsumeBilling 根据用户计费偏好创建 BillingSession 并执行预扣费。
// 会话存储在 relayInfo.Billing 上，供后续 Settle / Refund 使用。
// 会话已存在时（任务重试换到另一个渠道）把预扣补到 preConsumedQuota，
// 和首次预扣一样必须由余额覆盖。
func PreConsumeBilling(c *gin.Context, preConsumedQuota int, relayInfo *relaycommon.RelayInfo) *types.NewAPIError {
	if relayInfo != nil && relayInfo.QuotaClamp != nil {
		return types.NewErrorWithStatusCode(
			relayInfo.QuotaClamp,
			types.ErrorCodeModelPriceError,
			http.StatusBadRequest,
			types.ErrOptionWithSkipRetry(),
		)
	}
	if preConsumedQuota < 0 {
		return types.NewErrorWithStatusCode(
			fmt.Errorf("pre-consume quota cannot be negative: %d", preConsumedQuota),
			types.ErrorCodeModelPriceError,
			http.StatusBadRequest,
			types.ErrOptionWithSkipRetry(),
		)
	}
	if apiErr := prepareDailyChannel(c, relayInfo); apiErr != nil {
		return apiErr
	}
	if relayInfo != nil && relayInfo.Billing != nil {
		if err := relayInfo.Billing.ReserveBeforeSubmit(preConsumedQuota); err != nil {
			if IsDailyQuotaAdmissionError(err) {
				return dailyQuotaAdmissionError(c, err)
			}
			var apiErr *types.NewAPIError
			if errors.As(err, &apiErr) {
				return apiErr
			}
			return types.NewErrorWithStatusCode(err, types.ErrorCodeInsufficientUserQuota, http.StatusForbidden, types.ErrOptionWithSkipRetry())
		}
		return nil
	}
	// Ordinary durable requests reserve the daily budget in the same SQL
	// transaction as the wallet and token. Legacy and realtime paths keep
	// their existing independent reservation.
	if relayInfo == nil || !ordinaryRequestSettlementEnabled(relayInfo) || relayInfo.DailyQuotaTracked {
		if err := reserveDailyQuota(relayInfo, preConsumedQuota, true); err != nil {
			releaseDailyQuota(relayInfo)
			return dailyQuotaAdmissionError(c, err)
		}
	}
	session, apiErr := NewBillingSession(c, relayInfo, preConsumedQuota)
	if apiErr != nil {
		releaseDailyQuota(relayInfo)
		return apiErr
	}
	relayInfo.Billing = session
	return nil
}

// PrepareBillingForSelectedChannel reserves the selected channel's estimate
// before sending upstream, including a retry from a free channel to a paid one.
// Cheaper attempts retain the reservation until final settlement/refund.
func PrepareBillingForSelectedChannel(c *gin.Context, info *relaycommon.RelayInfo) *types.NewAPIError {
	if info.QuotaClamp != nil || info.PriceData.QuotaToPreConsume < 0 {
		return types.NewErrorWithStatusCode(fmt.Errorf("invalid channel pre-consume estimate"), types.ErrorCodeModelPriceError, http.StatusBadRequest, types.ErrOptionWithSkipRetry())
	}
	if apiErr := prepareDailyChannel(c, info); apiErr != nil {
		return apiErr
	}
	if info.TieredBillingSnapshot != nil {
		return PrepareTieredBillingForSelectedGroup(c, info)
	}
	if info.Billing == nil {
		if info.PriceData.FreeModel {
			return nil
		}
		return PreConsumeBilling(c, info.PriceData.QuotaToPreConsume, info)
	}
	info.PriceData.FreeModel = false
	if info.PriceData.QuotaToPreConsume > info.Billing.GetPreConsumedQuota() {
		if err := info.Billing.Reserve(info.PriceData.QuotaToPreConsume); err != nil {
			if IsDailyQuotaAdmissionError(err) {
				return dailyQuotaAdmissionError(c, err)
			}
			return types.NewError(err, types.ErrorCodeUpdateDataError, types.ErrOptionWithSkipRetry())
		}
	}
	info.FinalPreConsumedQuota = info.Billing.GetPreConsumedQuota()
	return nil
}

// ---------------------------------------------------------------------------
// SettleBilling — 后结算辅助函数
// ---------------------------------------------------------------------------

// SettleBilling 执行计费结算。如果 RelayInfo 上有 BillingSession 则通过 session 结算，
// 否则回退到旧的 PostConsumeQuota 路径（兼容按次计费等场景）。
func SettleBilling(ctx *gin.Context, relayInfo *relaycommon.RelayInfo, actualQuota int) error {
	if relayInfo.Billing != nil {
		preConsumed := relayInfo.Billing.GetPreConsumedQuota()
		delta := actualQuota - preConsumed

		if delta > 0 {
			logger.LogInfo(ctx, common.LogText("charging the difference after pre-consume: %s (actual %s, pre-consumed %s)",
				logger.FormatQuota(delta),
				logger.FormatQuota(actualQuota),
				logger.FormatQuota(preConsumed),
			))
		} else if delta < 0 {
			logger.LogInfo(ctx, common.LogText("refunding the difference after pre-consume: %s (actual %s, pre-consumed %s)",
				logger.FormatQuota(-delta),
				logger.FormatQuota(actualQuota),
				logger.FormatQuota(preConsumed),
			))
		} else {
			logger.LogInfo(ctx, common.LogText("pre-consumed quota matches the actual quota, no adjustment: %s (per-request billing)",
				logger.FormatQuota(actualQuota),
			))
		}

		settleErr := relayInfo.Billing.Settle(actualQuota)
		fundingCommitted := settleErr == nil
		if session, ok := relayInfo.Billing.(*BillingSession); ok {
			session.mu.Lock()
			fundingCommitted = session.settled || session.fundingSettled
			if fundingCommitted {
				actualQuota = session.committedActual
			}
			session.mu.Unlock()
		}
		var dailyErr error
		if fundingCommitted {
			relayInfo.BillingFundingCommitted = true
			recordRequestBilledQuota(relayInfo, actualQuota)
			dailyErr = settleDailyQuota(ctx, relayInfo, actualQuota)
		} else if ctx != nil {
			// A failed funding commit is not a new charge. Keep its reservation
			// conservative until the ordinary refund path releases it.
			ctx.Set("daily_quota_recorded", true)
		}
		if dailyErr != nil {
			common.SysError("daily billing settlement must be recovered from its financial log")
		}
		if settleErr != nil {
			return settleErr
		}

		// 发送额度通知（订阅计费使用订阅剩余额度）
		if actualQuota != 0 {
			if relayInfo.BillingSource == BillingSourceFreeAllowance {
				if relayInfo.WalletQuotaDeducted > 0 {
					checkAndSendQuotaNotify(relayInfo, int(relayInfo.WalletQuotaDeducted), 0)
				}
			} else if relayInfo.BillingSource == BillingSourceSubscription {
				checkAndSendSubscriptionQuotaNotify(relayInfo)
			} else {
				checkAndSendQuotaNotify(relayInfo, actualQuota-preConsumed, preConsumed)
			}
		}
		return nil
	}

	// 回退：无 BillingSession 时使用旧路径
	quotaDelta := actualQuota - relayInfo.FinalPreConsumedQuota
	var fundingErr error
	if quotaDelta != 0 {
		result, err := postConsumeQuotaWithResult(relayInfo, quotaDelta, relayInfo.FinalPreConsumedQuota, true)
		if !result.FundingApplied {
			return err
		}
		fundingErr = err
	}
	relayInfo.BillingFundingCommitted = true
	recordRequestBilledQuota(relayInfo, actualQuota)
	dailyErr := settleDailyQuota(ctx, relayInfo, actualQuota)
	if dailyErr != nil {
		common.SysError("daily billing settlement must be recovered from its financial log")
	}
	return fundingErr
}

// Realtime partial charges and final settlement share this request total;
// repeating an idempotent settlement must not publish the same charge again.
func recordRequestBilledQuota(info *relaycommon.RelayInfo, actual int) {
	if info == nil || info.IsChannelTest || actual < 0 {
		return
	}
	delta := actual - info.MetricsBilledQuota
	perfmetrics.RecordBilledQuota(info.OriginModelName, info.GetChannelID(), delta)
	info.MetricsBilledQuota = actual
	if info.PacedSpend != nil {
		// Use the same committed cumulative amount as the metrics. Retries,
		// partial realtime charges and the final event share one observer.
		info.PacedSpend.Store(int64(actual))
	}
}
