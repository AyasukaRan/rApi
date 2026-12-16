package model

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"time"

	"github.com/QuantumNous/new-api/common"
)

const requestIntentMaxBytes = 64 << 10
const requestIntentShardLimit = 256

// RequestSettlementIntent is a fixed financial record, not a captured log.
// No Content, body, API key, arbitrary Other map or upstream replay is stored.
type RequestSettlementIntent struct {
	Version          int
	RequestID        string
	Actual           int
	ChannelID        int
	CountUsage       bool
	DailyQuota       bool
	Refund           bool
	ObservedUsage    *RequestSettlementUsage
	Log              *requestIntentLog
	RealtimeSequence int64                      `json:",omitempty"`
	Realtime         *RequestRealtimeCheckpoint `json:",omitempty"`
	ActualObserved   bool                       `json:",omitempty"`
}

type requestIntentLog struct {
	UserID           int
	TokenID          int
	CreatedAt        int64
	Username         string
	TokenName        string
	ModelName        string
	Group            string
	IP               string
	IngressHost      *string
	PromptTokens     int
	CompletionTokens int
	Facts            requestIntentFacts
}

type requestIntentCost struct {
	Ratio     float64 `json:"cost_ratio"`
	Base      float64 `json:"base_quota"`
	Quota     float64 `json:"cost_quota"`
	Revenue   float64 `json:"revenue_quota"`
	Profit    float64 `json:"profit_quota"`
	Free      float64 `json:"free_quota,omitempty"`
	Estimated bool    `json:"estimated"`
}

type requestIntentTokens struct {
	P     float64 `json:"p"`
	C     float64 `json:"c"`
	Len   float64 `json:"len"`
	CR    float64 `json:"cr"`
	CC    float64 `json:"cc"`
	CC1h  float64 `json:"cc1h"`
	CC12h float64 `json:"cc12h"`
	Img   float64 `json:"img"`
	ImgCR float64 `json:"img_cr"`
	ImgO  float64 `json:"img_o"`
	AI    float64 `json:"ai"`
	AO    float64 `json:"ao"`
}

type requestIntentFacts struct {
	RequestPurpose      string `json:"request_purpose,omitempty"`
	CachedTokensDetails *struct {
		TextTokens  int `json:"text_tokens"`
		AudioTokens int `json:"audio_tokens"`
		ImageTokens int `json:"image_tokens"`
	} `json:"cached_tokens_details,omitempty"`

	ModelRatio              float64 `json:"model_ratio,omitempty"`
	GroupRatio              float64 `json:"group_ratio,omitempty"`
	CompletionRatio         float64 `json:"completion_ratio,omitempty"`
	CacheRatio              float64 `json:"cache_ratio,omitempty"`
	ModelPrice              float64 `json:"model_price,omitempty"`
	UserGroupRatio          float64 `json:"user_group_ratio,omitempty"`
	CacheCreationRatio      float64 `json:"cache_creation_ratio,omitempty"`
	CacheCreationRatio5m    float64 `json:"cache_creation_ratio_5m,omitempty"`
	CacheCreationRatio1h    float64 `json:"cache_creation_ratio_1h,omitempty"`
	CacheCreationRatio12h   float64 `json:"cache_creation_ratio_12h,omitempty"`
	AudioRatio              float64 `json:"audio_ratio,omitempty"`
	AudioCompletionRatio    float64 `json:"audio_completion_ratio,omitempty"`
	AudioInputPrice         float64 `json:"audio_input_price,omitempty"`
	ImageRatio              float64 `json:"image_ratio,omitempty"`
	BillingQuotaPerUnit     float64 `json:"billing_quota_per_unit,omitempty"`
	FixedPrice              float64 `json:"fixed_price,omitempty"`
	CacheTokens             int64   `json:"cache_tokens,omitempty"`
	CacheCreationTokens     int64   `json:"cache_creation_tokens,omitempty"`
	CacheCreationTokens5m   int64   `json:"cache_creation_tokens_5m,omitempty"`
	CacheCreationTokens1h   int64   `json:"cache_creation_tokens_1h,omitempty"`
	CacheCreationTokens12h  int64   `json:"cache_creation_tokens_12h,omitempty"`
	CacheWriteTokens        int64   `json:"cache_write_tokens,omitempty"`
	InputTokensTotal        int64   `json:"input_tokens_total,omitempty"`
	AudioInput              int64   `json:"audio_input,omitempty"`
	AudioOutput             int64   `json:"audio_output,omitempty"`
	TextInput               int64   `json:"text_input,omitempty"`
	TextOutput              int64   `json:"text_output,omitempty"`
	AudioInputTokenCount    int64   `json:"audio_input_token_count,omitempty"`
	ImageOutput             int64   `json:"image_output,omitempty"`
	ImageCacheTokens        int64   `json:"image_cache_tokens,omitempty"`
	ImageCount              int64   `json:"image_count,omitempty"`
	ReasoningTokens         int64   `json:"reasoning_tokens,omitempty"`
	FreeQuota               int64   `json:"free_quota,omitempty"`
	WalletQuotaDeducted     int64   `json:"wallet_quota_deducted,omitempty"`
	SubscriptionId          int64   `json:"subscription_id,omitempty"`
	SubscriptionPreConsumed int64   `json:"subscription_pre_consumed,omitempty"`
	SubscriptionPostDelta   int64   `json:"subscription_post_delta,omitempty"`
	SubscriptionPlanId      int64   `json:"subscription_plan_id,omitempty"`
	SubscriptionTotal       int64   `json:"subscription_total,omitempty"`
	SubscriptionUsed        int64   `json:"subscription_used,omitempty"`
	SubscriptionRemain      int64   `json:"subscription_remain,omitempty"`
	SubscriptionConsumed    int64   `json:"subscription_consumed,omitempty"`
	Audio                   bool    `json:"audio,omitempty"`
	AudioInputSeperatePrice bool    `json:"audio_input_seperate_price,omitempty"`
	Image                   bool    `json:"image,omitempty"`
	MeteredUsageEstimated   bool    `json:"metered_usage_estimated,omitempty"`
	BillingSource           string  `json:"billing_source,omitempty"`
	BillingPreference       string  `json:"billing_preference,omitempty"`
	BillingMode             string  `json:"billing_mode,omitempty"`
	BillingUnit             string  `json:"billing_unit,omitempty"`
	UsageSemantic           string  `json:"usage_semantic,omitempty"`
	MeteredUsageBasis       string  `json:"metered_usage_basis,omitempty"`
	MeteredUsageEngine      string  `json:"metered_usage_engine,omitempty"`
	SubscriptionPlanTitle   string  `json:"subscription_plan_title,omitempty"`
	MatchedTier             string  `json:"matched_tier,omitempty"`
	ExprB64                 string  `json:"expr_b64,omitempty"`
	RequestRules            []struct {
		Cond       string  `json:"cond"`
		Multiplier float64 `json:"multiplier"`
		Matched    bool    `json:"matched"`
	} `json:"request_rules,omitempty"`
	BillingTokens *requestIntentTokens `json:"billing_tokens,omitempty"`
	MeteredUsage  *struct {
		Unit  string `json:"unit"`
		Count int    `json:"count"`
	} `json:"metered_usage,omitempty"`
	Admin struct {
		QuotaSaturation          *common.QuotaClamp `json:"quota_saturation,omitempty"`
		Cost                     *requestIntentCost `json:"cost,omitempty"`
		CostUnconfirmed          bool               `json:"cost_unconfirmed,omitempty"`
		OfficialUsageKeyIdentity string             `json:"official_usage_key_identity,omitempty"`
		UpstreamUsageVerified    bool               `json:"upstream_usage_verified,omitempty"`
		IsMultiKey               bool               `json:"is_multi_key,omitempty"`
		MultiKeyIndex            int                `json:"multi_key_index,omitempty"`
		LocalCountTokens         bool               `json:"local_count_tokens,omitempty"`
		BillingModel             string             `json:"billing_model,omitempty"`
		Sub2API                  *Sub2APIBillingRef `json:"sub2api_billing,omitempty"`
		FinancialIntent          bool               `json:"request_settlement_financial_intent"`
	} `json:"admin_info"`
	Root struct {
		NodeName    string `json:"node_name,omitempty"`
		IngressHost string `json:"ingress_host,omitempty"`
	} `json:"root_info"`
}

// NewRequestSettlementIntent freezes observed usage and amount once. Optional
// metadata failure never replaces the already-computed financial amount.
func NewRequestSettlementIntent(requestID string, payload RequestSettlementPayload) (*RequestSettlementIntent, error) {
	if requestID == "" || len(requestID) > 64 || !validRequestSettlementVersion(payload) || payload.Actual < 0 || payload.Actual > common.MaxQuota || payload.ChannelID < 0 || payload.RealtimeSequence < 0 || payload.RealtimeSequence > common.MaxWalletQuota || payload.Refund && (payload.Actual != 0 || payload.CountUsage || payload.Log != nil) {
		return nil, errors.New("invalid terminal financial intent")
	}
	intent := &RequestSettlementIntent{Version: payload.Version, RequestID: requestID, Actual: payload.Actual, ChannelID: payload.ChannelID, CountUsage: payload.CountUsage, DailyQuota: payload.DailyQuota, Refund: payload.Refund, ObservedUsage: payload.ObservedUsage, RealtimeSequence: payload.RealtimeSequence, ActualObserved: payload.ActualObserved}
	if payload.ObservedUsage != nil {
		usage := *payload.ObservedUsage
		intent.ObservedUsage = &usage
	}
	if log := payload.Log; log != nil {
		if log.RequestId != requestID || log.Quota != payload.Actual || log.Type != LogTypeConsume || log.Id != 0 || log.ChannelId != payload.ChannelID || log.UserId <= 0 || log.TokenId < 0 {
			return nil, ErrRequestSettlementConflict
		}
		if intent.ObservedUsage == nil {
			intent.ObservedUsage = &RequestSettlementUsage{PromptTokens: log.PromptTokens, CompletionTokens: log.CompletionTokens}
		}
		facts := requestIntentFacts{}
		if len(log.Other) > 128<<10 || common.UnmarshalJsonStr(log.Other, &facts) != nil {
			facts = requestIntentFacts{}
			facts.Admin.CostUnconfirmed = true
		}
		facts.RequestPurpose = requestIntentText(facts.RequestPurpose, 64)
		facts.Admin.FinancialIntent = true
		facts.ExprB64 = requestIntentText(facts.ExprB64, 8192)
		if len(facts.RequestRules) > 32 {
			facts.RequestRules = nil
		}
		for i := range facts.RequestRules {
			facts.RequestRules[i].Cond = requestIntentText(facts.RequestRules[i].Cond, 256)
		}
		if clamp := facts.Admin.QuotaSaturation; clamp != nil {
			clamp.Op = requestIntentText(clamp.Op, 64)
			clamp.Kind = common.QuotaClampKind(requestIntentText(string(clamp.Kind), 32))
		}
		// Keep identifiers bounded. Request bodies and diagnostic text have no field.
		facts.BillingSource = requestIntentText(facts.BillingSource, 256)
		facts.BillingPreference = requestIntentText(facts.BillingPreference, 256)
		facts.BillingMode = requestIntentText(facts.BillingMode, 256)
		facts.BillingUnit = requestIntentText(facts.BillingUnit, 256)
		facts.UsageSemantic = requestIntentText(facts.UsageSemantic, 256)
		facts.MeteredUsageBasis = requestIntentText(facts.MeteredUsageBasis, 256)
		facts.MeteredUsageEngine = requestIntentText(facts.MeteredUsageEngine, 256)
		facts.SubscriptionPlanTitle = requestIntentText(facts.SubscriptionPlanTitle, 256)
		facts.MatchedTier = requestIntentText(facts.MatchedTier, 256)
		facts.Admin.OfficialUsageKeyIdentity = requestIntentText(facts.Admin.OfficialUsageKeyIdentity, 64)
		facts.Admin.BillingModel = requestIntentText(facts.Admin.BillingModel, 255)
		facts.Root.NodeName = requestIntentText(facts.Root.NodeName, 128)
		facts.Root.IngressHost = requestIntentText(facts.Root.IngressHost, 255)
		if facts.MeteredUsage != nil {
			facts.MeteredUsage.Unit = requestIntentText(facts.MeteredUsage.Unit, 32)
		}
		if ref := facts.Admin.Sub2API; ref != nil {
			ref.KeyIdentity = requestIntentText(ref.KeyIdentity, 64)
			ref.RequestID = requestIntentText(ref.RequestID, 160)
			ref.ResponseID = requestIntentText(ref.ResponseID, 160)
		}
		var host *string
		if log.IngressHost != nil {
			value := requestIntentText(*log.IngressHost, 255)
			host = &value
		}
		intent.Log = &requestIntentLog{UserID: log.UserId, TokenID: log.TokenId, CreatedAt: log.CreatedAt, Username: requestIntentText(log.Username, 255), TokenName: requestIntentText(log.TokenName, 255), ModelName: requestIntentText(log.ModelName, 255), Group: requestIntentText(log.Group, 255), IP: requestIntentText(log.Ip, 64), IngressHost: host, PromptTokens: log.PromptTokens, CompletionTokens: log.CompletionTokens, Facts: facts}
	}
	return intent, nil
}

func requestIntentText(value string, limit int) string {
	if len(value) > limit {
		return ""
	}
	return value
}

func (intent *RequestSettlementIntent) Payload() RequestSettlementPayload {
	payload := RequestSettlementPayload{Version: intent.Version, Actual: intent.Actual, ChannelID: intent.ChannelID, CountUsage: intent.CountUsage, DailyQuota: intent.DailyQuota, Refund: intent.Refund, ObservedUsage: intent.ObservedUsage, RealtimeSequence: intent.RealtimeSequence, ActualObserved: intent.ActualObserved}
	if source := intent.Log; source != nil {
		facts, _ := common.Marshal(source.Facts)
		payload.Log = &Log{UserId: source.UserID, TokenId: source.TokenID, CreatedAt: source.CreatedAt, Type: LogTypeConsume, Username: source.Username, TokenName: source.TokenName, ModelName: source.ModelName, Quota: intent.Actual, PromptTokens: source.PromptTokens, CompletionTokens: source.CompletionTokens, ChannelId: intent.ChannelID, Group: source.Group, Ip: source.IP, IngressHost: source.IngressHost, RequestId: intent.RequestID, Other: string(facts)}
	}
	return payload
}

type requestIntentEnvelope struct {
	Intent RequestSettlementIntent
	Hash   string
}
type requestIntentJournal struct {
	directory string
	// Persistence operations are injectable for crash/ENOSPC verification.
	syncFile      func(*os.File) error
	rename        func(*os.Root, string, string) error
	syncDirectory func(*os.Root) error
}

func (journal *requestIntentJournal) sync(file *os.File) error {
	if journal.syncFile != nil {
		return journal.syncFile(file)
	}
	return file.Sync()
}
func (journal *requestIntentJournal) publish(root *os.Root, from, to string) error {
	if journal.rename != nil {
		return journal.rename(root, from, to)
	}
	return root.Rename(from, to)
}
func (journal *requestIntentJournal) syncDir(root *os.Root) error {
	if journal.syncDirectory != nil {
		return journal.syncDirectory(root)
	}
	return syncRequestIntentDirectory(root)
}

var requestIntentStore atomic.Pointer[requestIntentJournal]
var ErrRequestSettlementIntentOwned = errors.New("financial intent is owned by an active request")

// This mount must be shared by gateway and jobs and survive rollback. It is
// independent of trace retention and remains open with new admission disabled.
func InitRequestSettlementJournal() error {
	requestIntentStore.Store(nil)
	directory := os.Getenv("REQUEST_SETTLEMENT_INTENT_DIR")
	if directory == "" {
		if RequestSettlementEnabled() {
			return errors.New("request settlement requires a persistent intent directory")
		}
		requestIntentStore.Store(nil)
		return nil
	}
	if !filepath.IsAbs(directory) {
		return errors.New("request settlement intent directory must be absolute")
	}
	if err := os.MkdirAll(directory, 0700); err != nil {
		return err
	}
	if err := os.Chmod(directory, 0700); err != nil {
		return err
	}
	root, err := os.OpenRoot(directory)
	if err != nil {
		return err
	}
	defer root.Close()
	for _, shard := range "0123456789abcdef" {
		if err := root.MkdirAll(string(shard), 0700); err != nil {
			return err
		}
	}
	dir, err := root.Open(".")
	if err != nil {
		return err
	}
	defer dir.Close()
	if err := dir.Sync(); err != nil {
		return err
	}
	requestIntentStore.Store(&requestIntentJournal{directory: directory})
	return nil
}

func requestIntentBytes(intent *RequestSettlementIntent) ([]byte, string, error) {
	if intent == nil {
		return nil, "", errors.New("invalid financial intent")
	}
	payload := intent.Payload()
	if _, err := NewRequestSettlementIntent(intent.RequestID, payload); err != nil {
		return nil, "", err
	}
	if intent.Realtime != nil && intent.Version != 1 {
		return nil, "", errors.New("unsupported financial intent version")
	}
	var value any = payload
	if intent.Realtime != nil {
		if err := validateRequestRealtimeIntent(intent); err != nil {
			return nil, "", err
		}
		value = struct {
			Payload  RequestSettlementPayload
			Realtime RequestRealtimeCheckpoint
		}{payload, *intent.Realtime}
	}
	raw, err := common.Marshal(value)
	if err != nil {
		return nil, "", err
	}
	hash := fmt.Sprintf("%x", sha256.Sum256(raw))
	encoded, err := common.Marshal(requestIntentEnvelope{Intent: *intent, Hash: hash})
	if err != nil {
		return nil, "", err
	}
	if len(encoded) > requestIntentMaxBytes {
		return nil, "", errors.New("financial intent exceeds size limit")
	}
	return encoded, hash, nil
}

// Reuse only the platform's nonblocking advisory lock, never trace queue/GC.
func (journal *requestIntentJournal) locked(shard string, operation func(*os.Root) error) error {
	root, err := os.OpenRoot(journal.directory)
	if err != nil {
		return err
	}
	defer root.Close()
	lock, err := root.OpenFile(shard+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	deadline := time.Now().Add(100 * time.Millisecond)
	for {
		ok, err := tryLockSatelliteTraceSpool(lock)
		if err != nil {
			return err
		}
		if ok {
			break
		}
		if time.Now().After(deadline) {
			return errors.New("financial intent shard busy")
		}
		time.Sleep(time.Millisecond)
	}
	defer unlockSatelliteTraceSpool(lock)
	sub, err := root.OpenRoot(shard)
	if err != nil {
		return err
	}
	defer sub.Close()
	return operation(sub)
}

func readRequestIntent(root *os.Root, name string) (*requestIntentEnvelope, error) {
	file, err := root.Open(name)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	return decodeRequestIntent(file)
}

func decodeRequestIntent(file *os.File) (*requestIntentEnvelope, error) {
	stat, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !stat.Mode().IsRegular() || stat.Size() > requestIntentMaxBytes {
		return nil, errors.New("invalid financial intent file")
	}
	raw, err := io.ReadAll(io.LimitReader(file, requestIntentMaxBytes+1))
	if err != nil {
		return nil, err
	}
	var record requestIntentEnvelope
	if err := common.Unmarshal(raw, &record); err != nil {
		return nil, err
	}
	canonical, hash, err := requestIntentBytes(&record.Intent)
	if err != nil {
		return nil, err
	}
	// Exact canonical bytes reject unknown fields, corruption and mixed versions.
	if string(canonical) != string(raw) || hash != record.Hash {
		return nil, errors.New("financial intent checksum mismatch")
	}
	return &record, nil
}

func syncRequestIntentDirectory(root *os.Root) error {
	directory, err := root.Open(".")
	if err != nil {
		return err
	}
	defer directory.Close()
	return directory.Sync()
}

// PublishRequestSettlementIntent returns ownership of this exact file inode.
// Keep the handle open through SQL staging, including an uncertain commit. Jobs
// skip live owners; process exit releases the lock without delaying other IDs.
// The caller must close a nonnil handle even when publication returns an error.
func PublishRequestSettlementIntent(intent *RequestSettlementIntent) (*os.File, error) {
	journal := requestIntentStore.Load()
	if journal == nil {
		return nil, errors.New("financial intent journal unavailable")
	}
	encoded, hash, err := requestIntentBytes(intent)
	if err != nil {
		return nil, err
	}
	name := requestIntentFilename(intent)
	var owner *os.File
	err = journal.locked(name[:1], func(root *os.Root) error {
		for _, suffix := range []string{".json", ".tmp"} {
			file, err := root.OpenFile(name+suffix, os.O_RDWR, 0)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			locked, err := tryLockSatelliteTraceSpool(file)
			if err != nil || !locked {
				_ = file.Close()
				if err != nil {
					return err
				}
				return ErrRequestSettlementIntentOwned
			}
			owner = file
			record, err := decodeRequestIntent(file)
			if err != nil {
				return err
			}
			if record.Hash != hash {
				return ErrRequestSettlementConflict
			}
			if err := journal.sync(file); err != nil {
				return err
			}
			if suffix == ".tmp" {
				if err := journal.publish(root, name+suffix, name+".json"); err != nil {
					return err
				}
			}
			return journal.syncDir(root)
		}
		directory, err := root.Open(".")
		if err != nil {
			return err
		}
		entries, readErr := directory.ReadDir(requestIntentShardLimit + 1)
		_ = directory.Close()
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return readErr
		}
		if len(entries) >= requestIntentShardLimit {
			return errors.New("financial intent journal capacity reached")
		}
		file, err := root.OpenFile(name+".tmp", os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		locked, err := tryLockSatelliteTraceSpool(file)
		if err != nil || !locked {
			_ = file.Close()
			if err != nil {
				return err
			}
			return ErrRequestSettlementIntentOwned
		}
		owner = file
		written, writeErr := file.Write(encoded)
		if writeErr == nil && written != len(encoded) {
			writeErr = io.ErrShortWrite
		}
		if writeErr != nil {
			return writeErr
		}
		if err := journal.sync(file); err != nil {
			return err
		}
		if err := journal.publish(root, name+".tmp", name+".json"); err != nil {
			return err
		}
		return journal.syncDir(root)
	})
	return owner, err
}

// Acknowledge only after StageRequestSettlement has confirmed the same hash.
// Failed cleanup is safe: the next replay confirms SQL ownership again.
func acknowledgeRequestSettlementIntent(intent *RequestSettlementIntent) error {
	journal := requestIntentStore.Load()
	if journal == nil {
		return nil
	}
	_, hash, err := requestIntentBytes(intent)
	if err != nil {
		return err
	}
	name := requestIntentFilename(intent)
	return journal.locked(name[:1], func(root *os.Root) error {
		for _, suffix := range []string{".json", ".tmp"} {
			record, err := readRequestIntent(root, name+suffix)
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			if err != nil {
				return err
			}
			if record.Hash != hash {
				return ErrRequestSettlementConflict
			}
			if err := root.Remove(name + suffix); err != nil {
				return err
			}
		}
		return journal.syncDir(root)
	})
}

// StageRequestSettlementIntent hands ownership to SQL before acknowledging disk.
// Cleanup failure cannot change a known successful SQL commit into a failed charge.
func StageRequestSettlementIntent(ctx context.Context, intent *RequestSettlementIntent, diagnosticLog *Log) error {
	_, hash, err := requestIntentBytes(intent)
	if err != nil {
		return err
	}
	if intent.Realtime != nil {
		_, err := ApplyRequestRealtimeIntent(ctx, intent)
		return err
	}
	payload := intent.Payload()
	diagnostic := ""
	if diagnosticLog != nil && requestIntentLogMatches(intent.RequestID, payload, diagnosticLog, hash) {
		if encoded, err := common.Marshal(diagnosticLog); err == nil && len(encoded) <= 256<<10 {
			diagnostic = string(encoded)
		}
	}
	if err := stageRequestSettlement(ctx, intent.RequestID, payload, diagnostic); err != nil {
		return err
	}
	if err := acknowledgeRequestSettlementIntent(intent); err != nil {
		common.SysError(common.LogText("Terminal financial intent cleanup remains pending after SQL handoff: %s", intent.RequestID))
	}
	return nil
}

type RequestIntentCursor struct {
	Shard int
	After string
}

// One bounded shard per pass: malformed records are retained but cannot starve
// other names. New arrivals cannot extend a pass indefinitely.
func RecoverRequestSettlementIntents(ctx context.Context, cursor RequestIntentCursor) RequestIntentCursor {
	journal := requestIntentStore.Load()
	if journal == nil {
		return cursor
	}
	initial := cursor
	shard := string("0123456789abcdef"[cursor.Shard%16])
	var owners []struct {
		requestID string
		owner     *os.File
	}
	defer func() {
		for _, item := range owners {
			_ = item.owner.Close()
		}
	}()
	var records []struct {
		record *requestIntentEnvelope
		owner  *os.File
	}
	defer func() {
		for _, item := range records {
			_ = item.owner.Close()
		}
	}()
	err := journal.locked(shard, func(root *os.Root) error {
		directory, err := root.Open(".")
		if err != nil {
			return err
		}
		defer directory.Close()
		entries, err := directory.ReadDir(requestIntentShardLimit + 1)
		if err != nil && !errors.Is(err, io.EOF) {
			return err
		}
		names := make([]string, 0, len(entries))
		for _, entry := range entries {
			if !entry.IsDir() && (strings.HasSuffix(entry.Name(), ".json") || strings.HasSuffix(entry.Name(), ".tmp") || strings.HasSuffix(entry.Name(), ".owner")) {
				names = append(names, entry.Name())
			}
		}
		slices.Sort(names)
		attempted := 0
		for _, name := range names {
			if name <= cursor.After {
				continue
			}
			if ctx.Err() != nil || attempted >= 64 {
				return nil
			}
			cursor.After = name
			attempted++
			file, err := root.OpenFile(name, os.O_RDWR, 0)
			if err != nil {
				continue
			}
			locked, err := tryLockSatelliteTraceSpool(file)
			if err != nil || !locked {
				_ = file.Close()
				continue
			}
			if strings.HasSuffix(name, ".owner") {
				requestID, err := readRequestRealtimeOwner(file)
				expected := fmt.Sprintf("%x.owner", sha256.Sum256([]byte(requestID)))
				if err != nil || name != expected {
					_ = file.Close()
					common.SysError(common.LogText("Financial intent recovery retained an invalid record: %s", name))
					continue
				}
				owners = append(owners, struct {
					requestID string
					owner     *os.File
				}{requestID, file})
				continue
			}
			record, err := decodeRequestIntent(file)
			if err != nil {
				_ = file.Close()
				common.SysError(common.LogText("Financial intent recovery retained an invalid record: %s", name))
				continue
			}
			digest := requestIntentFilename(&record.Intent)
			if name != digest+".json" && name != digest+".tmp" {
				_ = file.Close()
				common.SysError(common.LogText("Financial intent recovery found a filename identity mismatch: %s", name))
				continue
			}
			records = append(records, struct {
				record *requestIntentEnvelope
				owner  *os.File
			}{record, file})
		}
		cursor.Shard = (cursor.Shard + 1) % 16
		cursor.After = ""
		return nil
	})
	if err != nil {
		common.SysError(common.LogText("Financial intent recovery could not read its persistent directory"))
		return cursor
	}
	// SQL can be unavailable for seconds; never hold the publication lock while
	// waiting for it. Duplicate replayers use the same immutable SQL identity.
	for _, item := range records {
		record := item.record
		if ctx.Err() != nil {
			return initial
		}
		if err := StageRequestSettlementIntent(ctx, &record.Intent, nil); err != nil {
			common.SysError(common.LogText("Financial intent SQL handoff remains pending: %s", record.Intent.RequestID))
		}
	}
	for _, item := range owners {
		if ctx.Err() != nil {
			return initial
		}
		if err := recoverRequestRealtimeOwner(ctx, journal, item.requestID, item.owner); err != nil && !errors.Is(err, ErrRequestRealtimePending) {
			common.SysError(common.LogText("Financial intent SQL handoff remains pending: %s", item.requestID))
		}
	}
	return cursor
}

// Optional diagnostics must represent the same frozen financial observation.
// Invalid or unavailable enrichment never prevents the minimal log/charge.
func requestIntentLogMatches(requestID string, payload RequestSettlementPayload, log *Log, hash string) bool {
	if payload.Log == nil {
		return false
	}
	var metadata map[string]json.RawMessage
	if len(log.Other) > 128<<10 || log.Other != "" && common.UnmarshalJsonStr(log.Other, &metadata) != nil {
		return false
	}
	payload.Log = log
	intent, err := NewRequestSettlementIntent(requestID, payload)
	if err != nil {
		return false
	}
	_, candidate, err := requestIntentBytes(intent)
	return err == nil && candidate == hash
}
