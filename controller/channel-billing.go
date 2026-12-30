package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/model"
	"github.com/QuantumNous/new-api/pkg/jsplugin"
	"github.com/QuantumNous/new-api/relay/channel/advancedcustom"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	relayconstant "github.com/QuantumNous/new-api/relay/constant"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/QuantumNous/new-api/setting/operation_setting"

	"github.com/shopspring/decimal"

	"github.com/gin-gonic/gin"
)

// https://github.com/songquanpeng/one-api/issues/79

type OpenAISubscriptionResponse struct {
	Object             string  `json:"object"`
	HasPaymentMethod   bool    `json:"has_payment_method"`
	SoftLimitUSD       float64 `json:"soft_limit_usd"`
	HardLimitUSD       float64 `json:"hard_limit_usd"`
	SystemHardLimitUSD float64 `json:"system_hard_limit_usd"`
	AccessUntil        int64   `json:"access_until"`
}

type OpenAIUsageDailyCost struct {
	Timestamp float64 `json:"timestamp"`
	LineItems []struct {
		Name string  `json:"name"`
		Cost float64 `json:"cost"`
	}
}

type OpenAICreditGrants struct {
	Object         string  `json:"object"`
	TotalGranted   float64 `json:"total_granted"`
	TotalUsed      float64 `json:"total_used"`
	TotalAvailable float64 `json:"total_available"`
}

const maxAdvancedCustomBalanceResponseBytes = 256 << 10

type channelBalanceResult struct {
	Detail        *model.ChannelBalanceDetail
	Balance       float64
	RawBalance    string
	RawCurrency   string
	ObservedAt    int64
	ObservedNanos int
	RawResponse   string
	KeyBalances   []model.ChannelKeyBalance
	Partial       bool
	Monitor       *model.ChannelBalanceMonitor
	sample        *model.ChannelBalanceSample
}

type OpenAIUsageResponse struct {
	Object string `json:"object"`
	//DailyCosts []OpenAIUsageDailyCost `json:"daily_costs"`
	TotalUsage float64 `json:"total_usage"` // unit: 0.01 dollar
}

type OpenAISBUsageResponse struct {
	Msg  string `json:"msg"`
	Data *struct {
		Credit string `json:"credit"`
	} `json:"data"`
}

type AIProxyUserOverviewResponse struct {
	Success   bool   `json:"success"`
	Message   string `json:"message"`
	ErrorCode int    `json:"error_code"`
	Data      struct {
		TotalPoints float64 `json:"totalPoints"`
	} `json:"data"`
}

type API2GPTUsageResponse struct {
	Object         string  `json:"object"`
	TotalGranted   float64 `json:"total_granted"`
	TotalUsed      float64 `json:"total_used"`
	TotalRemaining float64 `json:"total_remaining"`
}

type APGC2DGPTUsageResponse struct {
	//Grants         interface{} `json:"grants"`
	Object         string  `json:"object"`
	TotalAvailable float64 `json:"total_available"`
	TotalGranted   float64 `json:"total_granted"`
	TotalUsed      float64 `json:"total_used"`
}

type SiliconFlowUsageResponse struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Status  bool   `json:"status"`
	Data    struct {
		ID            string `json:"id"`
		Name          string `json:"name"`
		Image         string `json:"image"`
		Email         string `json:"email"`
		IsAdmin       bool   `json:"isAdmin"`
		Balance       string `json:"balance"`
		Status        string `json:"status"`
		Introduction  string `json:"introduction"`
		Role          string `json:"role"`
		ChargeBalance string `json:"chargeBalance"`
		TotalBalance  string `json:"totalBalance"`
		Category      string `json:"category"`
	} `json:"data"`
}

type DeepSeekUsageResponse struct {
	IsAvailable  bool `json:"is_available"`
	BalanceInfos []struct {
		Currency        string `json:"currency"`
		TotalBalance    string `json:"total_balance"`
		GrantedBalance  string `json:"granted_balance"`
		ToppedUpBalance string `json:"topped_up_balance"`
	} `json:"balance_infos"`
}

type OpenRouterCreditResponse struct {
	Data struct {
		TotalCredits float64 `json:"total_credits"`
		TotalUsage   float64 `json:"total_usage"`
	} `json:"data"`
}

// GetAuthHeader get auth header
func GetAuthHeader(token string) http.Header {
	h := http.Header{}
	h.Add("Authorization", fmt.Sprintf("Bearer %s", token))
	return h
}

// GetClaudeAuthHeader get claude auth header
func GetClaudeAuthHeader(token string) http.Header {
	h := http.Header{}
	h.Add("x-api-key", token)
	h.Add("anthropic-version", "2023-06-01")
	return h
}

func GetResponseBody(ctx context.Context, method, url string, channel *model.Channel, headers http.Header) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, nil)
	if err != nil {
		return nil, err
	}
	for k := range headers {
		req.Header.Add(k, headers.Get(k))
	}
	setting := channel.GetSetting()
	client, err := service.GetHttpClientWithProxySettings(setting.Proxy, setting)
	if err != nil {
		return nil, err
	}
	res, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("status code: %d", res.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(res.Body, maxAdvancedCustomBalanceResponseBytes+1))
	if err != nil {
		return nil, err
	}
	if len(body) > maxAdvancedCustomBalanceResponseBytes {
		return nil, errors.New("balance response too large")
	}
	return body, nil
}

func updateChannelCloseAIBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := fmt.Sprintf("%s/dashboard/billing/credit_grants", channel.GetBaseURL())
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))

	if err != nil {
		return 0, err
	}
	response := OpenAICreditGrants{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	return response.TotalAvailable, nil
}

func updateChannelOpenAISBBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := fmt.Sprintf("https://api.openai-sb.com/sb-api/user/status?api_key=%s", channel.Key)
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	response := OpenAISBUsageResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	if response.Data == nil {
		return 0, errors.New(response.Msg)
	}
	balance, err := strconv.ParseFloat(response.Data.Credit, 64)
	if err != nil {
		return 0, err
	}
	return balance, nil
}

func updateChannelAIProxyBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := "https://aiproxy.io/api/report/getUserOverview"
	headers := http.Header{}
	headers.Add("Api-Key", channel.Key)
	body, err := GetResponseBody(ctx, "GET", url, channel, headers)
	if err != nil {
		return 0, err
	}
	response := AIProxyUserOverviewResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	if !response.Success {
		return 0, fmt.Errorf("code: %d, message: %s", response.ErrorCode, response.Message)
	}
	return response.Data.TotalPoints, nil
}

func updateChannelAPI2GPTBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := "https://api.api2gpt.com/dashboard/billing/credit_grants"
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))

	if err != nil {
		return 0, err
	}
	response := API2GPTUsageResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	return response.TotalRemaining, nil
}

func updateChannelSiliconFlowBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := "https://api.siliconflow.cn/v1/user/info"
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	response := SiliconFlowUsageResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	if response.Code != 20000 {
		return 0, fmt.Errorf("code: %d, message: %s", response.Code, response.Message)
	}
	balance, err := strconv.ParseFloat(response.Data.TotalBalance, 64)
	if err != nil {
		return 0, err
	}
	return balance, nil
}

// DeepSeek balances have historically been stored in CNY in this fork.
// Prefer that balance, and convert USD-only accounts without changing the
// monitoring history's unit. Negative balances identify exhausted credentials.
func getDeepSeekBalanceCNY(response DeepSeekUsageResponse, usdExchangeRate float64) (float64, error) {
	result, err := getDeepSeekBalanceObservation(response, usdExchangeRate)
	return result.Balance, err
}

func getDeepSeekBalanceObservation(response DeepSeekUsageResponse, usdExchangeRate float64) (channelBalanceResult, error) {
	var usdBalance, cnyBalance *string
	for i := range response.BalanceInfos {
		info := &response.BalanceInfos[i]
		switch info.Currency {
		case "CNY":
			if cnyBalance == nil {
				cnyBalance = &info.TotalBalance
			}
		case "USD":
			if usdBalance == nil {
				usdBalance = &info.TotalBalance
			}
		}
	}
	value, currency := cnyBalance, "CNY"
	if value == nil {
		value, currency = usdBalance, "USD"
	}
	if value == nil {
		return channelBalanceResult{}, errors.New("currency USD or CNY not found")
	}
	balance, err := strconv.ParseFloat(*value, 64)
	if err != nil {
		return channelBalanceResult{}, err
	}
	if math.IsNaN(balance) || math.IsInf(balance, 0) {
		return channelBalanceResult{}, fmt.Errorf("%s balance must be finite", currency)
	}
	if len(*value) > 64 {
		return channelBalanceResult{}, errors.New("balance must be a decimal amount")
	}
	raw, err := decimal.NewFromString(*value)
	// Bound decimal work to the existing float range without dropping provider precision.
	if err != nil || raw.Exponent() < -324 || raw.Exponent() > 308 {
		return channelBalanceResult{}, errors.New("balance must be a decimal amount")
	}
	result := channelBalanceResult{Balance: balance, RawBalance: *value, RawCurrency: currency}
	if currency == "CNY" {
		return result, nil
	}
	if math.IsNaN(usdExchangeRate) || math.IsInf(usdExchangeRate, 0) {
		return channelBalanceResult{}, errors.New("USD exchange rate must be finite")
	}
	if usdExchangeRate <= 0 {
		return channelBalanceResult{}, errors.New("USD exchange rate must be greater than zero")
	}
	balance = decimal.NewFromFloat(balance).Mul(decimal.NewFromFloat(usdExchangeRate)).InexactFloat64()
	if math.IsNaN(balance) || math.IsInf(balance, 0) {
		return channelBalanceResult{}, errors.New("converted CNY balance must be finite")
	}
	result.Balance = balance
	return result, nil
}

func updateChannelDeepSeekBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	result, err := queryChannelDeepSeekBalance(ctx, channel)
	return result.Balance, err
}

func queryChannelDeepSeekBalance(ctx context.Context, channel *model.Channel) (channelBalanceResult, error) {
	url := "https://api.deepseek.com/user/balance"
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	observedAt := time.Now()
	if err != nil {
		return channelBalanceResult{}, err
	}
	response := DeepSeekUsageResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return channelBalanceResult{}, err
	}
	result, err := getDeepSeekBalanceObservation(response, operation_setting.USDExchangeRate)
	if err != nil {
		return channelBalanceResult{}, err
	}
	result.ObservedAt, result.ObservedNanos = observedAt.Unix(), observedAt.Nanosecond()
	return result, nil
}

func updateChannelAIGC2DBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := "https://api.aigc2d.com/dashboard/billing/credit_grants"
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	response := APGC2DGPTUsageResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	return response.TotalAvailable, nil
}

func updateChannelOpenRouterBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := "https://openrouter.ai/api/v1/credits"
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	response := OpenRouterCreditResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	balance := response.Data.TotalCredits - response.Data.TotalUsage
	return balance, nil
}

func updateChannelMoonshotBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	url := "https://api.moonshot.cn/v1/users/me/balance"
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}

	type MoonshotBalanceData struct {
		AvailableBalance float64 `json:"available_balance"`
		VoucherBalance   float64 `json:"voucher_balance"`
		CashBalance      float64 `json:"cash_balance"`
	}

	type MoonshotBalanceResponse struct {
		Code   int                 `json:"code"`
		Data   MoonshotBalanceData `json:"data"`
		Scode  string              `json:"scode"`
		Status bool                `json:"status"`
	}

	response := MoonshotBalanceResponse{}
	err = common.Unmarshal(body, &response)
	if err != nil {
		return 0, err
	}
	if !response.Status || response.Code != 0 {
		return 0, fmt.Errorf("failed to update moonshot balance, status: %v, code: %d, scode: %s", response.Status, response.Code, response.Scode)
	}
	availableBalanceCny := response.Data.AvailableBalance
	availableBalanceUsd := decimal.NewFromFloat(availableBalanceCny).Div(decimal.NewFromFloat(operation_setting.Price)).InexactFloat64()
	return availableBalanceUsd, nil
}

func updateChannelSub2APIBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	baseURL := channel.GetBaseURL()
	if baseURL == "" {
		return 0, errors.New("Sub2API channel is missing base_url")
	}
	url := fmt.Sprintf("%s/v1/usage", strings.TrimRight(baseURL, "/"))
	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}

	type sub2apiUsageResponse struct {
		Balance      *float64 `json:"balance"`
		Remaining    *float64 `json:"remaining"`
		IsValid      *bool    `json:"isValid"`
		Subscription *struct {
			DailyLimitUSD   *float64 `json:"daily_limit_usd"`
			WeeklyLimitUSD  *float64 `json:"weekly_limit_usd"`
			MonthlyLimitUSD *float64 `json:"monthly_limit_usd"`
		} `json:"subscription"`
	}
	usage := sub2apiUsageResponse{}
	if err := common.Unmarshal(body, &usage); err != nil {
		return 0, err
	}
	if usage.IsValid != nil && !*usage.IsValid {
		return 0, errors.New("Sub2API key is invalid (isValid=false)")
	}

	balance := usage.Remaining
	if balance == nil {
		balance = usage.Balance
	}
	if balance == nil {
		return 0, errors.New("Sub2API /v1/usage response is missing remaining and balance fields (the key may belong to a subscription group without an available balance)")
	}
	// Sub2API reports remaining=-1 for a subscription group with no daily, weekly,
	// or monthly limit. A wallet balance can legitimately be negative, so detect
	// the unlimited case from the subscription limits rather than the value.
	subscription := usage.Subscription
	if subscription != nil && subscription.DailyLimitUSD == nil && subscription.WeeklyLimitUSD == nil && subscription.MonthlyLimitUSD == nil {
		return 0, errors.New("Sub2API /v1/usage reports an unlimited subscription without a finite balance")
	}
	return *balance, nil
}

// updateChannelNewAPIBalance reads the upstream key's remaining quota. When the
// upstream also returns its owner's quota, the smaller of the two is what the
// key can still spend. Quota converts to USD with the upstream's quota_per_unit.
func updateChannelNewAPIBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	baseURL := strings.TrimRight(channel.GetBaseURL(), "/")
	if _, overrideBaseURL := resolveBalanceQuery(channel); overrideBaseURL != "" {
		baseURL = overrideBaseURL
	}
	if baseURL == "" {
		return 0, errors.New("New API channel is missing base_url")
	}
	body, err := GetResponseBody(ctx, "GET", baseURL+"/api/usage/token/", channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	var usage struct {
		Code    bool   `json:"code"`
		Message string `json:"message"`
		Data    struct {
			TotalAvailable float64 `json:"total_available"`
			UnlimitedQuota bool    `json:"unlimited_quota"`
			UserQuota      *struct {
				TotalAvailable float64 `json:"total_available"`
			} `json:"user_quota"`
		} `json:"data"`
	}
	if err := common.Unmarshal(body, &usage); err != nil {
		return 0, err
	}
	if !usage.Code {
		return 0, fmt.Errorf("New API usage query failed: %s", usage.Message)
	}
	remaining := usage.Data.TotalAvailable
	if usage.Data.UnlimitedQuota {
		remaining = math.Inf(1)
	}
	if userQuota := usage.Data.UserQuota; userQuota != nil {
		remaining = min(remaining, userQuota.TotalAvailable)
	}
	if math.IsInf(remaining, 1) {
		return 0, common.NewMessage(`The upstream key has unlimited quota. Turn on "Allow querying user quota" for this key on the upstream to see the real balance.`)
	}

	body, err = GetResponseBody(ctx, "GET", baseURL+"/api/status", channel, nil)
	if err != nil {
		return 0, err
	}
	var status struct {
		Data struct {
			QuotaPerUnit float64 `json:"quota_per_unit"`
		} `json:"data"`
	}
	if err := common.Unmarshal(body, &status); err != nil {
		return 0, err
	}
	if status.Data.QuotaPerUnit <= 0 {
		return 0, errors.New("New API /api/status response is missing quota_per_unit")
	}
	balance := remaining / status.Data.QuotaPerUnit
	return balance, nil
}

func fetchAdvancedCustomBalance(ctx context.Context, channel *model.Channel) (channelBalanceResult, error) {
	key := strings.TrimSpace(channel.Key)
	info := &relaycommon.RelayInfo{
		RelayFormat:    types.RelayFormatOpenAI,
		RelayMode:      relayconstant.RelayModeUnknown,
		RequestURLPath: dto.AdvancedCustomBalancePath,
		ChannelMeta: &relaycommon.ChannelMeta{
			ChannelType:          constant.ChannelTypeAdvancedCustom,
			ChannelBaseUrl:       channel.GetBaseURL(),
			ApiKey:               key,
			ChannelOtherSettings: channel.GetOtherSettings(),
		},
	}
	requestURL, headers, err := (&advancedcustom.Adaptor{}).BuildBalanceRequest(info)
	if err != nil {
		return channelBalanceResult{}, sanitizeFetchModelsError(err, key)
	}
	if err := applyFetchModelsHeaderOverrides(channel, key, headers); err != nil {
		return channelBalanceResult{}, sanitizeFetchModelsError(err, key)
	}

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return channelBalanceResult{}, sanitizeFetchModelsError(err, key)
	}
	for name, values := range headers {
		for _, value := range values {
			request.Header.Add(name, value)
		}
		if strings.EqualFold(name, "Host") {
			request.Host = headers.Get(name)
		}
	}
	setting := channel.GetSetting()
	client, err := service.GetHttpClientWithProxySettings(setting.Proxy, setting)
	if err != nil {
		return channelBalanceResult{}, sanitizeFetchModelsError(err, key)
	}
	response, err := client.Do(request)
	if err != nil {
		return channelBalanceResult{}, sanitizeAdvancedCustomRequestError(err, key, requestURL)
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return channelBalanceResult{}, fmt.Errorf("status code: %d", response.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(response.Body, maxAdvancedCustomBalanceResponseBytes+1))
	if err != nil {
		return channelBalanceResult{}, sanitizeAdvancedCustomRequestError(err, key, requestURL)
	}
	if len(body) > maxAdvancedCustomBalanceResponseBytes {
		return channelBalanceResult{}, fmt.Errorf("balance response exceeds %d bytes", maxAdvancedCustomBalanceResponseBytes)
	}

	var validated json.RawMessage
	if err := common.Unmarshal(body, &validated); err != nil {
		return channelBalanceResult{}, fmt.Errorf("invalid balance JSON response: %w", err)
	}
	if common.GetJsonType(validated) == "object" {
		var creditSummary struct {
			Object         string          `json:"object"`
			TotalAvailable json.RawMessage `json:"total_available"`
		}
		if err := common.Unmarshal(body, &creditSummary); err != nil {
			return channelBalanceResult{}, fmt.Errorf("invalid balance JSON response: %w", err)
		}
		if creditSummary.Object == "credit_summary" &&
			common.GetJsonType(creditSummary.TotalAvailable) == "number" {
			var balance float64
			if err := common.Unmarshal(creditSummary.TotalAvailable, &balance); err == nil &&
				!math.IsNaN(balance) &&
				!math.IsInf(balance, 0) {
				return channelBalanceResult{Balance: balance}, nil
			}
		}
	}

	formatted, err := common.IndentJson(body)
	if err != nil {
		return channelBalanceResult{}, fmt.Errorf("invalid balance JSON response: %w", err)
	}
	return channelBalanceResult{RawResponse: string(formatted)}, nil
}

func updateChannelBalance(channel *model.Channel) (channelBalanceResult, error) {
	return updateChannelBalanceWithContext(context.Background(), channel)
}

func updateChannelBalanceWithContext(ctx context.Context, channel *model.Channel) (channelBalanceResult, error) {
	return queryChannelBalance(ctx, channel, false)
}

func queryChannelBalance(ctx context.Context, channel *model.Channel, scheduled bool) (channelBalanceResult, error) {
	return queryChannelBalanceKeys(ctx, channel, scheduled, false)
}

var errNoEnabledPluginBalanceKeys = errors.New("no enabled plugin keys to query")

var errPluginBalanceUnsupported = common.NewMessage("The plugin of this channel does not report a balance")

func queryChannelBalanceKeys(ctx context.Context, channel *model.Channel, scheduled, sweep bool) (channelBalanceResult, error) {
	return queryChannelBalanceKeysAtBoundary(ctx, channel, scheduled, sweep, 0)
}

func balanceObservation(index int, boundaryAt int64, value channelBalanceResult, numeric bool, err error) model.ChannelKeyBalance {
	entry := model.ChannelKeyBalance{Index: index, BoundaryAt: boundaryAt}
	switch {
	case err != nil:
		// Never expose an upstream error that could contain credentials.
		entry.Error = "balance_query_failed"
	case !numeric || value.RawResponse != "":
		entry.Error = "non_numeric_balance"
	case math.IsNaN(value.Balance) || math.IsInf(value.Balance, 0):
		entry.Error = "invalid_balance"
	default:
		balance := value.Balance
		entry.Balance = &balance
		entry.RawBalance, entry.RawCurrency, entry.ObservedAt = value.RawBalance, value.RawCurrency, value.ObservedAt
		entry.ObservedNanos = value.ObservedNanos
	}
	return entry
}

func queryChannelBalanceKeysAtBoundary(ctx context.Context, channel *model.Channel, scheduled, sweep bool, boundaryAt int64) (channelBalanceResult, error) {
	if boundaryAt != 0 && (common.IsSatellite() || boundaryAt <= 0 || model.DailyQuotaDay(boundaryAt) != boundaryAt || !dailyChannelBalanceEligible(channel)) {
		return channelBalanceResult{}, errors.New("invalid daily balance boundary")
	}
	startedAt := time.Now().UnixNano()
	var plugin *jsplugin.LoadedPlugin
	var reports map[int]model.ChannelBalanceDetail
	if channel.Type == constant.ChannelTypeTaskPlugin {
		var ok bool
		plugin, ok = service.PluginOfChannel(channel)
		if !ok || !pluginReportsBalance(plugin) {
			return channelBalanceResult{}, errPluginBalanceUnsupported
		}
		reports = make(map[int]model.ChannelBalanceDetail)
	}
	keys := []string{channel.Key}
	if channel.ChannelInfo.IsMultiKey {
		keys = channel.GetKeys()
	}
	result := channelBalanceResult{KeyBalances: make([]model.ChannelKeyBalance, len(keys))}
	// Shared DeepSeek wallets can change between reads. Overlap only network
	// calls, keeping the switch checks serial and the final snapshot ordered.
	var probes sync.WaitGroup
	parallel := false
	if channel.Type == constant.ChannelTypeDeepSeek && len(keys) > 1 {
		queryType, _ := resolveBalanceQuery(channel)
		parallel = queryType == constant.ChannelTypeDeepSeek
	}
	if parallel {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer probes.Wait()
		defer cancel()
	}
	pluginSucceeded := 0
	var firstPluginError string
	var currency string
	mixedCurrencies := false
	for index, key := range keys {
		const deepSeekBalanceBatch = 16
		if parallel && index > 0 && index%deepSeekBalanceBatch == 0 {
			probes.Wait()
		}
		if err := ctx.Err(); err != nil {
			return channelBalanceResult{}, err
		}
		// Missing the boundary never turns an old balance into a midnight reading.
		now := common.GetTimestamp()
		if boundaryAt != 0 && (now < boundaryAt || now-boundaryAt > channelDailyBalanceMaxSkewSeconds) {
			result.KeyBalances[index] = model.ChannelKeyBalance{Index: index, BoundaryAt: boundaryAt, Error: "balance_boundary_missed"}
			continue
		}
		// A batch may hold an older snapshot, and an operator can stop checks
		// between keys. Read the current switch before issuing each key query.
		current, err := model.GetChannelById(channel.Id, false)
		if err != nil {
			return channelBalanceResult{}, err
		}
		if err := current.CheckBalanceQueryEnabled(); err != nil {
			return channelBalanceResult{}, err
		}
		if boundaryAt != 0 && !dailyChannelBalanceEligible(current) {
			return channelBalanceResult{}, errors.New("daily balance snapshots disabled")
		}
		if parallel {
			probe := *channel
			probe.Key, probe.Keys, probe.ChannelInfo.IsMultiKey = key, nil, false
			probes.Go(func() {
				keyCtx, cancel := context.WithTimeout(ctx, balanceQueryTimeout)
				defer cancel()
				value, err := queryChannelDeepSeekBalance(keyCtx, &probe)
				result.KeyBalances[index] = balanceObservation(index, boundaryAt, value, true, err)
			})
			continue
		}
		if plugin != nil && sweep {
			if current.Status != common.ChannelStatusEnabled {
				return channelBalanceResult{}, errNoEnabledPluginBalanceKeys
			}
			if status, ok := current.ChannelInfo.MultiKeyStatusList[index]; channel.ChannelInfo.IsMultiKey && ok && status != common.ChannelStatusEnabled {
				result.KeyBalances[index] = model.ChannelKeyBalance{Index: index, Error: "balance_key_disabled"}
				continue
			}
		}
		// All probes finish before the snapshot and its upstream detail commit together.
		keyCtx, cancel := context.WithTimeout(ctx, balanceQueryTimeout)
		var keyResult channelBalanceResult
		numeric := true
		if plugin != nil {
			var report jsplugin.BalanceResult
			report, err = queryPluginKeyBalance(keyCtx, channel, plugin, index, key)
			detail := model.ChannelBalanceDetail{BalanceResult: report}
			if err != nil {
				detail.Error = balanceErrorText(err, key)
				if firstPluginError == "" {
					firstPluginError = detail.Error
				}
			} else {
				pluginSucceeded++
				keyResult.Balance, numeric = service.PluginBalanceUSD(report)
				if numeric {
					if currency != "" && currency != report.Currency {
						mixedCurrencies = true
					}
					currency = report.Currency
				}
			}
			reports[index] = detail
		} else {
			probe := *channel
			probe.Key = key
			probe.Keys = nil
			probe.ChannelInfo.IsMultiKey = false
			keyResult, err = updateSingleKeyChannelBalance(keyCtx, &probe)
		}
		cancel()
		if ctx.Err() != nil {
			return channelBalanceResult{}, ctx.Err()
		}
		if keyResult.RawResponse != "" && !channel.ChannelInfo.IsMultiKey {
			result.RawResponse = keyResult.RawResponse
		}
		result.KeyBalances[index] = balanceObservation(index, boundaryAt, keyResult, numeric, err)
	}
	probes.Wait()
	succeeded := 0
	for _, entry := range result.KeyBalances {
		if entry.Balance != nil {
			succeeded++
		}
	}
	if plugin != nil && sweep && len(reports) == 0 {
		return channelBalanceResult{}, errNoEnabledPluginBalanceKeys
	}
	result.Partial = succeeded > 0 && (succeeded < len(keys) || mixedCurrencies)
	sample := &model.ChannelBalanceSample{
		Scheduled: scheduled, StartedAt: startedAt, CheckedAt: common.GetTimestamp(),
		KnownBalance: result.Balance, Partial: result.Partial,
		Success: len(keys) > 0 && succeeded == len(keys) && !mixedCurrencies, KeyBalances: result.KeyBalances,
	}
	if err := ctx.Err(); err != nil {
		return channelBalanceResult{}, err
	}
	if err := model.RecordChannelBalanceSampleWithDetail(channel, sample, func(current *model.Channel, stored *model.ChannelBalanceDetail) *model.ChannelBalanceDetail {
		if plugin != nil {
			result.Detail, _ = service.MergePluginKeyBalances(current, stored, reports)
		} else if sample.Success {
			result.Detail = &model.ChannelBalanceDetail{BalanceResult: jsplugin.BalanceResult{Amount: sample.Balance, Currency: channelBalanceUnit(current)}}
		} else if stored != nil && result.RawResponse == "" {
			if current.Type == constant.ChannelTypeDeepSeek && current.ChannelInfo.IsMultiKey {
				stored.Amount = sample.Balance
			}
			stored.Error = "balance_query_failed"
			result.Detail = stored
		}
		return result.Detail
	}); err != nil {
		return channelBalanceResult{}, err
	}
	result.Balance = sample.KnownBalance
	result.sample = sample
	result.Monitor = &model.ChannelBalanceMonitor{
		CheckedAt: sample.CheckedAt, Balance: sample.Balance,
		BalanceUpdatedTime: sample.BalanceUpdatedTime, KnownBalance: sample.KnownBalance,
		Partial: sample.Partial, Success: sample.Success, KeyBalances: sample.KeyBalances,
		KeyAccounts: channel.BalanceKeyAccounts(),
	}
	if plugin != nil && sweep && ctx.Err() == nil && channel.Status == common.ChannelStatusEnabled && channel.GetAutoBan() {
		for index, key := range keys {
			if report, ok := reports[index]; ok && report.Error == "" && emptyBalance(report.BalanceResult) {
				usingKey := ""
				if channel.ChannelInfo.IsMultiKey {
					usingKey = key
				}
				service.DisableChannel(*types.NewChannelError(channel.Id, channel.Type, channel.Name, channel.ChannelInfo.IsMultiKey, usingKey, true), "Insufficient balance")
			}
		}
	}
	if succeeded == 0 && pluginSucceeded == 0 && result.RawResponse == "" {
		if firstPluginError != "" {
			return result, errors.New(firstPluginError)
		}
		return result, errors.New("balance query failed for all keys")
	}
	return result, nil
}

func updateSingleKeyChannelBalance(ctx context.Context, channel *model.Channel) (channelBalanceResult, error) {
	if channel.Type == constant.ChannelTypeAdvancedCustom {
		return fetchAdvancedCustomBalance(ctx, channel)
	}
	if queryType, _ := resolveBalanceQuery(channel); queryType == constant.ChannelTypeDeepSeek {
		return queryChannelDeepSeekBalance(ctx, channel)
	}
	balance, err := updateStandardChannelBalance(ctx, channel)
	return channelBalanceResult{Balance: balance}, err
}

// resolveBalanceQuery reports which billing API to query and where to send it.
// An unrecognized override is ignored rather than failing the query, so a
// setting written by a newer release cannot break balance checks on an older one.
func resolveBalanceQuery(channel *model.Channel) (int, string) {
	queryType := channel.Type
	baseURL := ""
	settings := channel.GetSetting()
	if mapped, ok := constant.BalanceQueryChannelType(settings.BalanceQueryType); ok {
		queryType = mapped
	}
	if override := strings.TrimRight(strings.TrimSpace(settings.BalanceQueryBaseURL), "/"); override != "" {
		baseURL = override
	}
	return queryType, baseURL
}

func updateStandardChannelBalance(ctx context.Context, channel *model.Channel) (float64, error) {
	queryType, overrideBaseURL := resolveBalanceQuery(channel)
	baseURL := constant.GetChannelBaseURL(channel.Type)
	if channel.GetBaseURL() == "" {
		channel.BaseURL = &baseURL
	}
	switch queryType {
	case constant.ChannelTypeOpenAI:
		if channel.GetBaseURL() != "" {
			baseURL = channel.GetBaseURL()
		}
	case constant.ChannelTypeAzure:
		return 0, common.NewMessage("Not implemented yet")
	case constant.ChannelTypeCustom:
		baseURL = channel.GetBaseURL()
	//case common.ChannelTypeOpenAISB:
	//	return updateChannelOpenAISBBalance(ctx, channel)
	case constant.ChannelTypeAIProxy:
		return updateChannelAIProxyBalance(ctx, channel)
	case constant.ChannelTypeAPI2GPT:
		return updateChannelAPI2GPTBalance(ctx, channel)
	case constant.ChannelTypeAIGC2D:
		return updateChannelAIGC2DBalance(ctx, channel)
	case constant.ChannelTypeSiliconFlow:
		return updateChannelSiliconFlowBalance(ctx, channel)
	case constant.ChannelTypeDeepSeek:
		return updateChannelDeepSeekBalance(ctx, channel)
	case constant.ChannelTypeOpenRouter:
		return updateChannelOpenRouterBalance(ctx, channel)
	case constant.ChannelTypeMoonshot:
		return updateChannelMoonshotBalance(ctx, channel)
	case constant.ChannelTypeSub2API:
		return updateChannelSub2APIBalance(ctx, channel)
	case constant.ChannelTypeNewAPI:
		return updateChannelNewAPIBalance(ctx, channel)
	default:
		return 0, common.NewMessage("Not implemented yet")
	}
	// The override wins over both the channel's relay base URL and the
	// provider default: it exists precisely for a gateway whose billing API
	// does not sit where its relay endpoint does.
	if overrideBaseURL != "" {
		baseURL = overrideBaseURL
	}
	url := fmt.Sprintf("%s/v1/dashboard/billing/subscription", baseURL)

	body, err := GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	subscription := OpenAISubscriptionResponse{}
	err = common.Unmarshal(body, &subscription)
	if err != nil {
		return 0, err
	}
	now := time.Now()
	startDate := fmt.Sprintf("%s-01", now.Format("2006-01"))
	endDate := now.Format("2006-01-02")
	if !subscription.HasPaymentMethod {
		startDate = now.AddDate(0, 0, -100).Format("2006-01-02")
	}
	url = fmt.Sprintf("%s/v1/dashboard/billing/usage?start_date=%s&end_date=%s", baseURL, startDate, endDate)
	body, err = GetResponseBody(ctx, "GET", url, channel, GetAuthHeader(channel.Key))
	if err != nil {
		return 0, err
	}
	usage := OpenAIUsageResponse{}
	err = common.Unmarshal(body, &usage)
	if err != nil {
		return 0, err
	}
	balance := subscription.HardLimitUSD - usage.TotalUsage/100
	return balance, nil
}

func UpdateChannelBalance(c *gin.Context) {
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil {
		common.ApiError(c, err)
		return
	}
	channel, err := model.GetChannelById(id, true)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	result, err := updateChannelBalanceWithContext(c.Request.Context(), channel)
	if err != nil {
		if result.Monitor != nil {
			common.ApiErrorStatus(c, http.StatusOK, err, gin.H{"balance_monitor": result.Monitor, "balance_detail": result.Detail})
			return
		}
		common.ApiError(c, err)
		return
	}
	response := gin.H{
		"success": true,
		"message": "",
	}
	if result.RawResponse == "" {
		response["balance"] = result.Monitor.Balance
		response["known_balance"] = result.Balance
		response["partial"] = result.Partial
	} else {
		response["raw_response"] = result.RawResponse
	}
	if result.Detail != nil {
		response["balance_detail"] = result.Detail
	}
	response["balance_monitor"] = result.Monitor
	if len(result.KeyBalances) > 0 {
		response["key_balances"] = result.KeyBalances
	}
	c.JSON(http.StatusOK, response)
}

// channelBalanceSummary 记录一轮余额刷新的结果，写进 system task 的 result 里，
// 管理员在任务列表就能看到这次刷新覆盖了多少渠道、有多少家上游没答复。
type channelBalanceSummary struct {
	Total               int `json:"total"`
	Succeeded           int `json:"succeeded"`
	Partial             int `json:"partial"`
	Failed              int `json:"failed"`
	Skipped             int `json:"skipped"`
	EmailsSent          int `json:"emails_sent,omitempty"`
	EmailFailedChannels int `json:"email_failed_channels,omitempty"`
}

func updateAllChannelsBalance(ctx context.Context, report func(processed, total int)) (channelBalanceSummary, error) {
	return refreshChannelBalances(ctx, report, false)
}

func refreshChannelBalances(ctx context.Context, report func(processed, total int), scheduled bool) (channelBalanceSummary, error) {
	channels, err := model.GetAllChannels(0, 0, true, false)
	if err != nil {
		return channelBalanceSummary{}, err
	}
	if scheduled && (channelRollingBalanceHandler{}).Enabled() {
		selected := channels[:0]
		for _, channel := range channels {
			if !rollingBalanceEligible(channel) {
				selected = append(selected, channel)
			}
		}
		channels = selected
	}
	return refreshBalanceBatch(ctx, channels, report, scheduled)
}

func refreshBalanceBatch(ctx context.Context, channels []*model.Channel, report func(processed, total int), scheduled bool) (channelBalanceSummary, error) {
	summary := channelBalanceSummary{Total: len(channels)}
	for index, channel := range channels {
		if err := ctx.Err(); err != nil {
			return summary, err
		}
		if scheduled && dailyChannelBalanceEligible(channel) {
			now := common.GetTimestamp()
			if now-model.DailyQuotaDay(now) <= channelDailyBalanceMaxSkewSeconds {
				summary.Skipped++
				if report != nil {
					report(index+1, len(channels))
				}
				continue
			}
		}
		result, err := updateBalanceInRun(ctx, channel, scheduled)
		if errors.Is(err, model.ErrChannelBalanceQueryDisabled) || errors.Is(err, errPluginBalanceUnsupported) || errors.Is(err, errNoEnabledPluginBalanceKeys) {
			summary.Skipped++
		} else if err != nil {
			if ctx.Err() != nil {
				return summary, ctx.Err()
			}
			summary.Failed++
		} else if result.RawResponse != "" {
			summary.Skipped++
		} else if result.Partial {
			summary.Partial++
		} else {
			summary.Succeeded++
			if scheduled && result.sample.EmailState != nil {
				sent, notifyErr := service.SendChannelBalanceEmails(result.sample, channelBalanceUnit(channel))
				summary.EmailsSent += sent
				if notifyErr != nil {
					summary.EmailFailedChannels++
					common.SysError(fmt.Sprintf("channel %d balance email failed: %v", channel.Id, notifyErr))
				}
			}
		}
		if report != nil {
			report(index+1, len(channels))
		}
		if index+1 < len(channels) && common.RequestInterval > 0 {
			timer := time.NewTimer(common.RequestInterval)
			select {
			case <-ctx.Done():
				timer.Stop()
				return summary, ctx.Err()
			case <-timer.C:
			}
		}
	}
	return summary, nil
}

// UpdateAllChannelsBalance queues an update of all balances as a system task
// and answers at once with its task id. When one is already queued or
// running, it answers with that one, and started is false.
func UpdateAllChannelsBalance(c *gin.Context) {
	task, created, err := service.EnqueueSystemTask(model.SystemTaskTypeChannelBalance, nil)
	if err != nil {
		common.ApiError(c, err)
		return
	}
	data := gin.H{"started": created, "task_id": task.TaskID, "status": task.Status}
	if !created {
		common.ApiSuccessT(c, "A balance update is already running", data)
		return
	}
	common.ApiSuccessT(c, "Balance update started in the background", data)
}

// GetChannelBalanceTask answers the progress of an update of all balances,
// read from the system task any node can see: its status, how many enabled
// channels it has queried of how many, and its failure. It reads no other
// kind of system task.
func GetChannelBalanceTask(c *gin.Context) {
	task, err := model.GetSystemTaskByTaskID(c.Param("task_id"))
	if err != nil {
		common.ApiError(c, err)
		return
	}
	if task == nil || task.Type != model.SystemTaskTypeChannelBalance {
		common.ApiErrorT(c, "Balance update task not found")
		return
	}
	response := task.ToResponse()
	common.ApiSuccess(c, gin.H{
		"task_id": response.TaskID,
		"status":  response.Status,
		"state":   response.State,
		"error":   response.Error,
	})
}
