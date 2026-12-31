package middleware

import (
	"context"
	"errors"
	"math"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/i18n"
	"github.com/QuantumNous/new-api/model"
	perfmetrics "github.com/QuantumNous/new-api/pkg/perf_metrics"
	"github.com/QuantumNous/new-api/relaykit/types"
	"github.com/QuantumNous/new-api/service"
	"github.com/gin-gonic/gin"
	"github.com/go-redis/redis/v8"
	"github.com/google/uuid"
)

// One lease covers a single request, including retries and the entire response
// stream. Redis is local to the node and shared by its overlapping deployments.
const (
	userLeaseTTL     = 90 * time.Second
	userLeaseTimeout = 150 * time.Millisecond
)

// Redis time keeps expiry and renewal consistent across workers. A repeated
// acquire for the same member (e.g. a transport retry) is idempotent.
var reserveUserLease = redis.NewScript(`
local stamp=redis.call('TIME')
local now=stamp[1]*1000+math.floor(stamp[2]/1000)
redis.call('ZREMRANGEBYSCORE',KEYS[1],'-inf',now)
if not redis.call('ZSCORE',KEYS[1],ARGV[1]) and redis.call('ZCARD',KEYS[1]) >= tonumber(ARGV[2]) then
  return 0
end
redis.call('ZADD',KEYS[1],now+tonumber(ARGV[3]),ARGV[1])
redis.call('PEXPIRE',KEYS[1],ARGV[3])
return 1
`)

type concurrencyCounter struct {
	mu     sync.Mutex
	active map[string]int
}

var localUserRequests = concurrencyCounter{active: make(map[string]int)}
var lastUserLeaseWarning atomic.Int64

func userLeaseWarning() {
	now := time.Now().Unix()
	last := lastUserLeaseWarning.Load()
	if now-last >= 60 && lastUserLeaseWarning.CompareAndSwap(last, now) {
		common.SysError(common.LogText("User concurrency tracking could not reach Redis. The local limit remains active."))
	}
}

type userLease struct {
	key, member string
	client      *redis.Client
	local       *concurrencyCounter
	mu          sync.Mutex
	renewal     *time.Timer
}

func (pool *concurrencyCounter) acquire(ctx context.Context, client *redis.Client, node string, userID, limit int) *userLease {
	key := "relay:concurrency:" + node + ":" + strconv.Itoa(userID)
	pool.mu.Lock()
	if pool.active[key] >= limit {
		pool.mu.Unlock()
		return nil
	}
	pool.active[key]++
	pool.mu.Unlock()
	lease := &userLease{local: pool, key: key}
	if client == nil {
		return lease
	}
	id := uuid.NewString()
	acquireCtx, cancel := context.WithTimeout(ctx, userLeaseTimeout)
	defer cancel()
	accepted, err := reserveUserLease.Run(acquireCtx, client, []string{key}, id, limit, userLeaseTTL.Milliseconds()).Int()
	if err == nil && accepted != 1 {
		lease.release()
		return nil
	}
	// A Redis outage must not interrupt the relay or its settlement. Keep
	// counting locally, including requests admitted before the outage.
	if err != nil {
		userLeaseWarning()
	}
	lease.client, lease.member = client, id
	lease.mu.Lock()
	lease.renewal = time.AfterFunc(userLeaseTTL/3, lease.renew)
	lease.mu.Unlock()
	return lease
}

func (l *userLease) renew() {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.renewal == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), userLeaseTimeout)
	defer cancel()
	// An already running request still occupies a slot after a limit decrease
	// or a Redis restart. Only new admissions use the current cap.
	if err := reserveUserLease.Run(ctx, l.client, []string{l.key}, l.member, math.MaxInt32, userLeaseTTL.Milliseconds()).Err(); err != nil {
		userLeaseWarning()
	}
	l.renewal.Reset(userLeaseTTL / 3)
}

func (l *userLease) release() {
	if l.client != nil {
		l.mu.Lock()
		l.renewal.Stop()
		l.renewal = nil
		l.mu.Unlock()
		// The request context may already be cancelled by a downstream disconnect.
		ctx, cancel := context.WithTimeout(context.Background(), userLeaseTimeout)
		defer cancel()
		if err := l.client.ZRem(ctx, l.key, l.member).Err(); err != nil {
			userLeaseWarning()
		}
	}
	l.local.mu.Lock()
	l.local.active[l.key]--
	if l.local.active[l.key] == 0 {
		delete(l.local.active, l.key)
	}
	l.local.mu.Unlock()
}

func userQoSRequest(c *gin.Context) bool {
	return c.Request.Method == http.MethodPost || c.Request.URL.Path == "/v1/realtime" || c.Request.URL.Path == "/v1/tools/tts"
}

// WaitForUserLedger runs after token authentication and before decoding chat
// histories. A saturated account pays its existing queue wait here, without
// occupying a parser, a channel, or another user's database connections.
func WaitForUserLedger(c *gin.Context) {
	if c.Request.Method != http.MethodPost || !common.IsSatellite() {
		return
	}
	format := string(types.RelayFormatOpenAI)
	switch c.Request.URL.Path {
	case "/v1/chat/completions":
	case "/v1/messages":
		format = types.RelayFormatClaude
	case "/v1/responses":
		format = types.RelayFormatOpenAIResponses
	case "/v1/responses/compact":
		format = types.RelayFormatOpenAIResponsesCompaction
	default:
		return
	}
	id := c.GetInt("id")
	if id <= 0 || !model.LedgerAdmissionQueued(id) {
		return
	}
	// Preserve the existing bounded body reader. Large HTTP/1 requests must
	// be fully received before sending a local rejection on this connection.
	if _, err := common.GetBodyStorage(c); err != nil {
		abortWithOpenAiMessage(c, invalidRequestStatus(err), "invalid request body")
		return
	}
	waited, err := model.WaitForLedgerCapacity(c.Request.Context(), id)
	if err == nil {
		common.SetContextKey(c, constant.ContextKeyLedgerQueueWait, waited)
		return
	}
	if !errors.Is(err, model.ErrAccountAdmissionBusy) {
		c.AbortWithStatus(499)
		return
	}
	// No relay, key selection or upstream attempt has started. Count this
	// once at the gateway, even when the model has not been decoded.
	start := common.GetContextKeyTime(c, constant.ContextKeyRequestStartTime)
	if start.IsZero() {
		start = time.Now().Add(-waited)
	}
	perfmetrics.RecordBillingQueueFailure(c.GetString("original_model"), c.GetString("group"), start)
	if service.BeginRequestTrace(c, format) != "" {
		defer service.FinishRequestTrace(c)
	}
	c.Header("Retry-After", "1")
	message := i18n.T(c, i18n.MsgUserBillingBusy)
	abortWithOpenAiMessage(c, http.StatusTooManyRequests, message, "user_billing_queue_busy")
	c.Writer.Flush()
	service.RecordFinalRelayErrorLog(c, types.NewErrorWithStatusCode(errors.New(message), "user_billing_queue_busy", http.StatusTooManyRequests, types.ErrOptionWithSkipRetry()), nil)
}

func admitUserSpend(c *gin.Context, name string, checkOnly bool) (*service.SpendReservation, bool) {
	reservation, retry := service.ReserveMinuteSpend(c.GetInt("id"), name, checkOnly)
	if retry == 0 {
		if reservation != nil {
			common.SetContextKey(c, constant.ContextKeyPacedSpend, &reservation.Charged)
		}
		return reservation, true
	}
	perfmetrics.RecordAdmissionRejection("user_minute_billing_limit_exceeded")
	c.Header("Retry-After", strconv.FormatInt(retry, 10))
	message := i18n.MsgUserMinuteBillingLimit
	if model.UserMinuteBillingPace(c.GetInt("id")).Daily > 0 {
		message = i18n.MsgUserSpendPacing
	}
	abortWithOpenAiMessage(c, http.StatusTooManyRequests, i18n.T(c, message), "user_minute_billing_limit_exceeded")
	return nil, false
}

// Responses WebSocket calls enter once per response.create.
func WithUserQoS(next gin.HandlerFunc) gin.HandlerFunc {
	return withUserQoS(false, next)
}

func withUserQoS(distributing bool, next gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		if !userQoSRequest(c) {
			next(c)
			return
		}
		if model.MinuteBillingEnabled() {
			name, _ := c.Request.Context().Value(constant.ContextKeyPacingModel).(string)
			reservation, allowed := admitUserSpend(c, name, distributing)
			if !allowed {
				return
			}
			if reservation != nil {
				defer reservation.Finish()
			}
		}
		id := c.GetInt("id")
		node := common.NodeName
		limit := model.UserConcurrencyLimit(id, node)
		if limit <= 0 {
			next(c)
			return
		}
		var client *redis.Client
		if common.RedisEnabled {
			client = common.RDB
		}
		lease := localUserRequests.acquire(c.Request.Context(), client, node, id, limit)
		if lease == nil {
			perfmetrics.RecordAdmissionRejection("user_concurrency_limit_exceeded")
			c.Header("Retry-After", "1")
			abortWithOpenAiMessage(c, http.StatusTooManyRequests, i18n.T(c, i18n.MsgUserConcurrencyLimit, map[string]any{"Max": limit}), "user_concurrency_limit_exceeded")
			return
		}
		defer lease.release()
		next(c)
	}
}
