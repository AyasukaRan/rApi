package perfmetrics

import (
	"crypto/sha256"
	"crypto/subtle"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"

	"github.com/QuantumNous/new-api/common"
	"github.com/QuantumNous/new-api/constant"
	"github.com/QuantumNous/new-api/pkg/ledgerstats"
	relaycommon "github.com/QuantumNous/new-api/relay/common"
	"github.com/QuantumNous/new-api/relaykit/dto"
	"github.com/QuantumNous/new-api/setting/operation_setting"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Metrics stay in memory on the relay path. Prometheus pulls them independently
// of database flushing, the dashboard, and satellite log/trace synchronization.
type prometheusMetrics struct {
	registry          *prometheus.Registry
	handler           http.Handler
	secret            [32]byte
	mu                sync.Mutex
	series            map[[2]string]struct{}
	active            prometheus.Gauge
	started           prometheus.Counter
	rejected          map[string]prometheus.Counter
	requests          *prometheus.CounterVec
	attempts          *prometheus.CounterVec
	latency           *prometheus.HistogramVec
	ttft              *prometheus.HistogramVec
	generation        *prometheus.CounterVec
	output            *prometheus.CounterVec
	tokens            *prometheus.CounterVec
	requestTokens     *prometheus.HistogramVec
	cache             *prometheus.CounterVec
	cacheHit          *prometheus.HistogramVec
	cacheHitStart     prometheus.Gauge
	cacheHitDrops     prometheus.Counter
	cacheHitLastDrop  prometheus.Gauge
	cacheHitQueue     chan requestCacheHitSample
	cacheHitGate      sync.RWMutex
	cacheHitAccepting bool
	tasks             *prometheus.CounterVec
	billed            *prometheus.CounterVec
	refunded          *prometheus.CounterVec
	upstreamHTTP      *prometheus.HistogramVec
	upstreamEnd       *prometheus.CounterVec
	connections       *deepSeekConnections
}

var exportedMetrics *prometheusMetrics

func newPrometheusMetrics(secret string) *prometheusMetrics {
	labels := []string{"model", "channel"}
	p := &prometheusMetrics{
		registry: prometheus.NewRegistry(), secret: sha256.Sum256([]byte(secret)), series: make(map[[2]string]struct{}),
		active:     prometheus.NewGauge(prometheus.GaugeOpts{Name: "new_api_requests_active", Help: "Logical synchronous requests currently running, including retry time."}),
		rejected:   make(map[string]prometheus.Counter),
		started:    prometheus.NewCounter(prometheus.CounterOpts{Name: "new_api_requests_started_total", Help: "Logical synchronous requests admitted to the relay."}),
		requests:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_requests_total", Help: "Completed logical requests. Only success and failure count toward health. Missing fetch targets and limit rejections are separate."}, []string{"model", "channel", "outcome"}),
		attempts:   prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_upstream_attempts_total", Help: "Observed upstream attempts including retries, excluding channel tests."}, []string{"model", "channel", "outcome"}),
		latency:    prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "new_api_request_duration_seconds", Help: "End-to-end logical request duration for observed health results.", Buckets: []float64{.05, .1, .25, .5, 1, 2, 3, 5, 8, 13, 20, 30, 45, 60, 90, 120, 180, 300, 600, 1200, 3600}}, labels),
		ttft:       prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "new_api_ttft_seconds", Help: "Measured time to first output on streaming requests; absent when unmeasured.", Buckets: []float64{.05, .1, .2, .35, .5, .75, 1, 1.5, 2, 3, 5, 8, 13, 20, 30, 45, 60, 90, 120, 300}}, labels),
		generation: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_generation_seconds_total", Help: "Measured generation time paired with new_api_generated_tokens_total, excluding unmeasured TTFT."}, labels),
		output:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_generated_tokens_total", Help: "Output tokens of successful measured generations, for weighted generation throughput."}, labels),
		tokens:     prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_tokens_total", Help: "Upstream usage tokens recorded during settlement, including cached input in the input total."}, []string{"model", "channel", "direction"}),
		requestTokens: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "new_api_request_tokens", Help: "Reported tokens per completed logical request, including cached input. Missing usage and known local estimates are excluded; cache fields use normalized usage defaults. Realtime sessions and asynchronous tasks are excluded.",
			Buckets: []float64{0, 1, 8, 32, 128, 512, 1024, 2048, 4096, 8192, 16384, 32768, 65536, 98304, 131072, 196608, 262144, 393216, 524288, 786432, 1048576, 1572864, 2097152, 4194304, 8388608, 16777216, 2147483647},
		}, []string{"model", "channel", "kind"}),
		cache: prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_cache_tokens_total", Help: "Cache tokens within input usage; only reported write durations are labelled."}, []string{"model", "channel", "kind", "ttl"}),
		cacheHit: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "new_api_request_cache_hit_ratio", Help: "Reported cache-read / inclusive-input ratio per completed logical request. Valid reported usage only; bucket quantiles are approximate. Collected asynchronously, independent of billing and tracing.",
			Buckets: []float64{0, .01, .025, .05, .1, .2, .3, .4, .5, .6, .7, .8, .85, .9, .925, .95, .975, .98, .99, .995, .999, 1},
		}, labels),
		cacheHitStart:    prometheus.NewGauge(prometheus.GaugeOpts{Name: "new_api_request_cache_hit_collector_started_seconds", Help: "Start time of the independent per-request cache-hit collector; zero when not accepting observations."}),
		cacheHitDrops:    prometheus.NewCounter(prometheus.CounterOpts{Name: "new_api_request_cache_hit_dropped_total", Help: "Valid request cache-hit samples omitted by the bounded nonblocking collector handoff."}),
		cacheHitLastDrop: prometheus.NewGauge(prometheus.GaugeOpts{Name: "new_api_request_cache_hit_last_drop_seconds", Help: "Last omitted cache-hit observation time; preserves first-drop visibility without a counter baseline."}),
		cacheHitQueue:    make(chan requestCacheHitSample, 4096),
		tasks:            prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_tasks_total", Help: "Asynchronous tasks observed at their terminal transition, separate from synchronous requests."}, []string{"model", "channel", "outcome"}),
		billed:           prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_billed_quota_total", Help: "User billed quota units observed during settlement, not upstream cost."}, labels),
		refunded:         prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_refunded_quota_total", Help: "Negative quota adjustments observed during settlement, represented as positive refunded units."}, labels),
		upstreamHTTP: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "new_api_deepseek_http_phase_seconds", Help: "DeepSeek HTTP phase elapsed spans per transport attempt. Repeated connection operations span first start to last completion and may overlap. Connection acquisition includes new connection setup; request_write includes headers, body writing and scheduling, not pure wire time; response_headers measures request-written to first response-header byte. Body includes upstream generation and consumer read time. Unobserved phases are absent.",
			Buckets: []float64{.001, .005, .01, .025, .05, .1, .25, .5, 1, 2, 5, 10, 30, 60, 90, 120, 300, 600, 1800},
		}, []string{"phase", "connection"}),
		upstreamEnd: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "new_api_deepseek_http_results_total", Help: "DeepSeek HTTP headers and body terminal results. Cause comes from the original transport error; client_context is an independent observation, not an attribution. Closed bodies without EOF are not successful reads.",
		}, []string{"stage", "cause", "client_context", "protocol"}),
	}
	rejections := prometheus.NewCounterVec(prometheus.CounterOpts{Name: "new_api_admission_rejections_total", Help: "Pre-relay rejections by admission policy or node overload."}, []string{"reason"})
	for _, reason := range []string{"user_minute_billing_limit_exceeded", "user_billing_queue_busy", "user_concurrency_limit_exceeded", "model_request_rate_limit_exceeded", "system_cpu_overloaded", "system_memory_overloaded", "system_disk_overloaded"} {
		p.rejected[reason] = rejections.WithLabelValues(reason)
	}
	p.registry.MustRegister(p.active, p.started, rejections, p.requests, p.attempts, p.latency, p.ttft, p.generation, p.output, p.tokens, p.requestTokens, p.cache, p.cacheHit, p.cacheHitStart, p.cacheHitDrops, p.cacheHitLastDrop, p.tasks, p.billed, p.refunded, p.upstreamHTTP, p.upstreamEnd,
		collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "new_api_quota_per_usd", Help: "Configured quota units per billing USD."}, func() float64 { return common.QuotaPerUnit }),
		prometheus.NewGaugeFunc(prometheus.GaugeOpts{Name: "new_api_usd_to_cny", Help: "Configured CNY display value per billing USD; not a market or historical exchange rate."}, func() float64 {
			rate := operation_setting.USDExchangeRate
			if rate <= 0 || math.IsNaN(rate) || math.IsInf(rate, 0) {
				return math.NaN()
			}
			return rate
		}))
	ledgerstats.Register(p.registry)
	p.connections = newDeepSeekConnections(p.registry)
	p.handler = promhttp.HandlerFor(p.registry, promhttp.HandlerOpts{MaxRequestsInFlight: 2})
	return p
}

// A malicious/model-discovery client must not create unbounded series. Once
// full, extra model/channel pairs share an explicitly named overflow series.
func (p *prometheusMetrics) labels(modelName string, channel int) []string {
	if len(modelName) > 128 {
		modelName = "other"
	}
	key := [2]string{modelName, strconv.Itoa(channel)}
	p.mu.Lock()
	if _, exists := p.series[key]; !exists {
		if len(p.series) >= 128 {
			key = [2]string{"other", "other"}
		} else {
			p.series[key] = struct{}{}
			// Publish a baseline for rare Fetch outcomes before their first
			// occurrence so increase() can see transitions from zero.
			if modelName == constant.DeepSeekFetchModel {
				for _, outcome := range []Outcome{OutcomeSuccess, OutcomeFailure, OutcomeFetch404} {
					p.requests.WithLabelValues(key[0], key[1], string(outcome))
				}
			}
		}
	}
	p.mu.Unlock()
	return key[:]
}

func (p *prometheusMetrics) recordResult(sample Sample, outcome Outcome) {
	labels := p.labels(sample.Model, sample.ChannelID)
	p.requests.WithLabelValues(labels[0], labels[1], string(outcome)).Inc()
	if !outcome.countsForHealth() {
		return
	}
	p.latency.WithLabelValues(labels...).Observe(float64(max(int64(0), sample.LatencyMs)) / 1000)
	if sample.HasTtft && sample.TtftMs >= 0 && sample.TtftMs <= sample.LatencyMs {
		p.ttft.WithLabelValues(labels...).Observe(float64(sample.TtftMs) / 1000)
		if outcome == OutcomeSuccess && sample.OutputTokens > 0 && sample.LatencyMs > sample.TtftMs {
			p.output.WithLabelValues(labels...).Add(float64(sample.OutputTokens))
			p.generation.WithLabelValues(labels...).Add(float64(sample.LatencyMs-sample.TtftMs) / 1000)
		}
	}
}

func (p *prometheusMetrics) recordUsage(modelName string, channel int, input, output int64) {
	labels := p.labels(modelName, channel)
	p.tokens.WithLabelValues(labels[0], labels[1], "input").Add(float64(max(int64(0), input)))
	p.tokens.WithLabelValues(labels[0], labels[1], "output").Add(float64(max(int64(0), output)))
}

func (p *prometheusMetrics) recordRequestTokens(info *relaycommon.RelayInfo) {
	usage := info.PerformanceTokenUsage
	if !usage.Recorded {
		return
	}
	labels := p.labels(info.OriginModelName, info.GetChannelID())
	p.requestTokens.WithLabelValues(labels[0], labels[1], "input").Observe(float64(usage.Input))
	p.requestTokens.WithLabelValues(labels[0], labels[1], "output").Observe(float64(usage.Output))
	p.requestTokens.WithLabelValues(labels[0], labels[1], "cache_read").Observe(float64(usage.CacheRead))
	p.requestTokens.WithLabelValues(labels[0], labels[1], "cache_write").Observe(float64(usage.CacheWrite))
	if info.PerformanceCacheHitValid && usage.Input > 0 && usage.CacheRead >= 0 && usage.CacheRead <= usage.Input {
		p.enqueueCacheHit(requestCacheHitSample{model: labels[0], channel: labels[1], input: usage.Input, read: usage.CacheRead})
	}
}

// RecordRequestUsage snapshots canonical provider usage independently of pricing
// adjustments. It does not observe a histogram until the logical request ends.
func RecordRequestUsage(info *relaycommon.RelayInfo, usage *dto.Usage, exclusiveInput bool) {
	if info == nil || info.IsChannelTest {
		return
	}
	info.PerformanceTokenUsage = relaycommon.PerformanceTokenUsage{}
	info.PerformanceCacheHitValid = false
	if !dto.HasOpenAIUsageTokens(usage) || usage.BillingUsage != nil && usage.BillingUsage.Estimated {
		return
	}
	read := int64(min(max(0, usage.PromptTokensDetails.CachedTokens), common.MaxQuota))
	write := int64(min(usage.PromptTokensDetails.CacheCreationTokensTotal(), common.MaxQuota))
	splitWrite := int64(min(max(0, usage.ClaudeCacheCreation5mTokens), common.MaxQuota)) + int64(min(max(0, usage.ClaudeCacheCreation1hTokens), common.MaxQuota))
	write = min(int64(common.MaxQuota), max(write, splitWrite))
	input := int64(min(max(0, usage.PromptTokens), common.MaxQuota))
	if exclusiveInput {
		input = min(int64(common.MaxQuota), input+read+write)
	} else if input == 0 {
		input = int64(min(max(0, usage.InputTokens), common.MaxQuota))
	}
	output := int64(min(max(0, usage.CompletionTokens), common.MaxQuota))
	if output == 0 {
		output = int64(min(max(0, usage.OutputTokens), common.MaxQuota))
	}
	// Keep the existing token snapshot and settlement semantics unchanged. A
	// malformed or saturated upstream count cannot become a plausible 0%/100%.
	validCacheHit := input > 0 && read <= input && usage.PromptTokens >= 0 && usage.PromptTokens <= common.MaxQuota && usage.PromptTokensDetails.CachedTokens >= 0 && usage.PromptTokensDetails.CachedTokens <= common.MaxQuota
	if !exclusiveInput && usage.PromptTokens == 0 {
		validCacheHit = validCacheHit && usage.InputTokens >= 0 && usage.InputTokens <= common.MaxQuota
	}
	if exclusiveInput {
		for _, count := range [...]int{usage.PromptTokensDetails.CacheWriteTokens, usage.PromptTokensDetails.CachedCreationTokens, usage.PromptTokensDetails.CacheCreationInputTokens, usage.ClaudeCacheCreation5mTokens, usage.ClaudeCacheCreation1hTokens} {
			validCacheHit = validCacheHit && count >= 0 && count <= common.MaxQuota
		}
		validCacheHit = validCacheHit && int64(usage.ClaudeCacheCreation5mTokens)+int64(usage.ClaudeCacheCreation1hTokens) <= common.MaxQuota && int64(usage.PromptTokens)+read+write <= common.MaxQuota
	}
	info.PerformanceTokenUsage = relaycommon.PerformanceTokenUsage{
		Input: input, Output: output,
		CacheRead: read, CacheWrite: write, Recorded: true,
	}
	info.PerformanceCacheHitValid = validCacheHit
}

// RecordAdmissionRejection keeps pre-relay limits out of model success rates.
// Only gateway-owned error codes are exported, without user or token labels.
func RecordAdmissionRejection(reason string) {
	p := exportedMetrics
	if p == nil {
		return
	}
	if rejected := p.rejected[reason]; rejected != nil {
		rejected.Inc()
	}
}

// RecordBilledQuota observes a successful financial mutation at its originating
// node. Settlement retries, satellite imports and history backfills must not
// call it again. A negative delta represents a refund/settlement correction.
func RecordBilledQuota(modelName string, channelID int, delta int) {
	p := exportedMetrics
	if p == nil {
		return
	}
	labels := p.labels(modelName, channelID)
	// Initialize both series so a real zero refund is distinct from missing data.
	billed, refunded := p.billed.WithLabelValues(labels...), p.refunded.WithLabelValues(labels...)
	if delta >= 0 {
		billed.Add(float64(delta))
	} else {
		refunded.Add(math.Abs(float64(delta)))
	}
}

// RecordCacheUsage keeps cache components separate and normalizes Anthropic's
// exclusive ordinary-input count for monitoring, without changing settlement.
func RecordCacheUsage(info *relaycommon.RelayInfo, read, write, write5m, write1h, write12h int, exclusiveInput bool) {
	p := exportedMetrics
	if p == nil || info == nil || info.IsChannelTest {
		return
	}
	labels := p.labels(info.OriginModelName, info.GetChannelID())
	readCount := float64(max(0, read))
	known := float64(max(0, write5m)) + float64(max(0, write1h)) + float64(max(0, write12h))
	writeCount := max(float64(max(0, write)), known)
	p.cache.WithLabelValues(labels[0], labels[1], "read", "").Add(readCount)
	for _, part := range []struct {
		ttl   string
		count float64
	}{{"5m", float64(max(0, write5m))}, {"1h", float64(max(0, write1h))}, {"12h", float64(max(0, write12h))}, {"", writeCount - known}} {
		if part.count > 0 {
			p.cache.WithLabelValues(labels[0], labels[1], "write", part.ttl).Add(part.count)
		}
	}
	if exclusiveInput {
		p.tokens.WithLabelValues(labels[0], labels[1], "input").Add(readCount + writeCount)
	}
}

// ServePrometheus never accepts application API keys, browser cookies or query
// credentials. The dedicated random token is carried only over a local tunnel.
func ServePrometheus(w http.ResponseWriter, r *http.Request) {
	// Scrapes must not keep an idle application connection alive during a
	// draining rollout. This affects only the private HTTP/1 metrics endpoint.
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
	p := exportedMetrics
	if p == nil || len(strings.TrimSpace(os.Getenv("METRICS_TOKEN"))) < 32 {
		http.NotFound(w, r)
		return
	}
	raw, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
	provided := sha256.Sum256([]byte(raw))
	if !ok || subtle.ConstantTimeCompare(provided[:], p.secret[:]) != 1 {
		w.Header().Set("Cache-Control", "no-store")
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	p.handler.ServeHTTP(w, r)
}
