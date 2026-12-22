import type { RequestOriginLocation } from '@/features/dashboard/lib/request-origins-api'
/*
Copyright (C) 2023-2026 QuantumNous

This program is free software: you can redistribute it and/or modify
it under the terms of the GNU Affero General Public License as
published by the Free Software Foundation, either version 3 of the
License, or (at your option) any later version.

This program is distributed in the hope that it will be useful,
but WITHOUT ANY WARRANTY; without even the implied warranty of
MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
GNU Affero General Public License for more details.

You should have received a copy of the GNU Affero General Public License
along with this program. If not, see <https://www.gnu.org/licenses/>.

For commercial licensing, please contact support@quantumnous.com
*/
import type { DashboardFinance } from '@/features/dashboard/types'
import type { RequestRuleTrace } from '@/features/pricing/lib/billing-expr'
/**
 * Type definitions for usage logs
 */
import type { BillingUnit } from '@/features/pricing/lib/billing-expression/types'
import type { PolicyEvent } from '@/features/system-settings/request-policies/api'
import type { LocalizedTextValue } from '@/lib/localized-text'

import type { UsageLog } from './data/schema'
import type { LogTimePreset } from './lib/time-range'
// ============================================================================
// Log Category Types
// ============================================================================

/**
 * Log category for different log types
 */
export type LogCategory = 'common' | 'drawing' | 'task'
export type LogSource = 'usage' | 'test'

export type UsageLogDetailSelection = {
  log: UsageLog
  initialView: 'overview' | 'technical'
}

// ============================================================================
// Filter Types
// ============================================================================

/**
 * Common filters (shared across all log types)
 */
export interface CommonFilters {
  startTime?: Date
  endTime?: Date
  channel?: string
}

/**
 * Common logs specific filters
 */
export type LogFilterValue = string | string[]

export interface CommonLogFilters extends Omit<CommonFilters, 'channel'> {
  timeRange?: LogTimePreset
  channel?: LogFilterValue
  model?: LogFilterValue
  token?: LogFilterValue
  group?: LogFilterValue
  username?: LogFilterValue
  reasoningEffort?: LogFilterValue
  clientTool?: LogFilterValue
  responseTransport?: LogFilterValue
  requestPath?: LogFilterValue
  ip?: LogFilterValue
  requestId?: string
  upstreamRequestId?: string
}

/**
 * Drawing logs specific filters
 */
export interface DrawingLogFilters extends CommonFilters {
  mjId?: string
}

/**
 * Task logs specific filters
 */
export interface TaskLogFilters extends CommonFilters {
  taskId?: string
}

/**
 * Union type for all log filters
 */
export type LogFilters = CommonLogFilters | DrawingLogFilters | TaskLogFilters

// ============================================================================
// Common Logs Additional Types
// ============================================================================

/**
 * Parsed data from the 'other' field in usage logs
 */
export interface ChannelAffinityInfo {
  rule_name?: string
  selected_group?: string
  key_source?: string
  key_path?: string
  key_key?: string
  key_hint?: string
  key_fp?: string
  using_group?: string
}

export const USAGE_BILLING_PATH = {
  LOCAL: 'local',
  UPSTREAM: 'upstream',
  OPENAI: 'billing-usage-openai',
  OPENAI_ESTIMATED: 'billing-usage-openai-estimated',
  ANTHROPIC: 'billing-usage-anthropic',
  ANTHROPIC_ESTIMATED: 'billing-usage-anthropic-estimated',
  GEMINI: 'billing-usage-gemini',
  GEMINI_ESTIMATED: 'billing-usage-gemini-estimated',
} as const

export type UsageBillingPath =
  (typeof USAGE_BILLING_PATH)[keyof typeof USAGE_BILLING_PATH]

export interface ToolSurchargeItem {
  name: string
  count: number
  price: number
}

export interface LogCostEstimate {
  free_quota?: number
  cost_ratio?: number
  base_quota?: number
  cost_quota: number
  revenue_quota: number
  profit_quota: number
  estimated: boolean
  source?: 'upstream_bill'
  actual_cost_usd?: number | string
  billing_type?: 0 | 1
  synced_at?: number
  rate_multiplier?: number
}

/** One change a request processing plugin made, as the log owner sees it. */
export type RequestPluginRecordChange = {
  op: string
  path: string
  /** Set for move and copy: where the value came from. */
  from?: string
  /** The new value, when it is safe to show. */
  value?: unknown
  /** Otherwise the kind of value and its length. */
  type?: string
  length?: number
  /** The channel's own settings ran later and replaced this change. */
  overridden?: boolean
}

/**
 * What a plugin did with one attachment of the request. The record never
 * holds the file's name or content.
 */
export type RequestPluginRecordAttachment = {
  kind: string
  mime: string
  /** checked, truncated (only the first part was read) or unchecked. */
  status: string
  /** Why an unchecked attachment was left out, when known. */
  reason?: string
  /** The plugin replaced the attachment's text. */
  rewritten?: boolean
}

/** What one request processing plugin did to a request, public on the log. */
export type RequestPluginRecordEntry = {
  plugin: string
  name?: LocalizedTextValue
  stage: string
  changes?: RequestPluginRecordChange[]
  more_changes?: number
  headers?: {
    set?: string[]
    remove?: string[]
    /** Header names the channel's own settings replaced afterwards. */
    overridden?: string[]
  }
  reasoning_effort?: string
  media?: {
    index: number
    from: { mime: string; bytes: number }
    to: { mime: string; bytes: number }
    lossless?: boolean
  }[]
  findings?: { category: string; count: number }[]
  notice?: LocalizedTextValue
  rejected?: { code: string }
  /** How many parts of the answer a reply check masked. */
  masked?: number
  /** The plugin could not read the request body or the answer, so it did not run. */
  unchecked?: boolean
  /** With unchecked: the audio input of a Realtime session went unchecked. */
  audio?: boolean
  /** The attachments the plugin looked at, in request order. */
  attachments?: RequestPluginRecordAttachment[]
  more_attachments?: number
}

/** The record ends with a count of the entries left out, when it was cut. */
export type RequestPluginRecordItem =
  | RequestPluginRecordEntry
  | { truncated: number }

/** One request processing run as administrators see it. */
export type RequestPluginAdminStep = {
  instance: string
  name?: string
  plugin: string
  version?: string
  stage: string
  action?: string
  duration_ms?: number
  error?: string
  error_class?: string
  rule?: string
  findings?: { rule: string; category?: string; count: number }[]
}

export type InputCategory =
  | 'system'
  | 'developer'
  | 'user'
  | 'assistant'
  | 'tool_results'
  | 'tool_definitions'

export interface LogInputAnalysis {
  status: 'complete' | 'partial' | 'unavailable'
  reasons: string[]
  source: 'trace' | 'log_body' | 'none'
  model: string
  method: 'tokenkit_estimate'
  family: string
  estimated_tokens: number
  categories: Record<
    InputCategory,
    { count: number; estimated_tokens: number; texts?: string[] }
  >
}

export interface LogOtherData {
  output_limited?: boolean
  ip_location?: RequestOriginLocation
  status_code?: number
  error_code?: string
  error_type?: string
  error_summary?: {
    category?: 'canceled' | 'parameter' | 'service'
    label: string
    rule_id?: string
    matched: boolean
    status_code?: number
    context_limit?: number
    requested_tokens?: number
  }
  admin_info?: {
    user_agent?: string
    cost?: LogCostEstimate
    cost_unconfirmed?: boolean
    request_policy?: PolicyEvent[]
    request_plugins?: RequestPluginAdminStep[]
    is_multi_key?: boolean
    multi_key_index?: number
    use_channel?: number[]
    local_count_tokens?: boolean
    usage_billing_path?: UsageBillingPath | string
    channel_affinity?: ChannelAffinityInfo
    // Top-up audit fields (type=1, admin only)
    payment_method?: string
    callback_payment_method?: string
    caller_ip?: string
    server_ip?: string
    version?: string
    node_name?: string
    node_display_name?: string
    ingress_host?: string
    ingress_name?: string
    // Operator identity for audit logs (type=3, admin only)
    admin_username?: string
    admin_id?: number | string
    admin_role?: number
    auth_method?: 'session' | 'access_token' | string
    // Quota saturation marker: set when a quota conversion clamped at the
    // supported single-request bound (overflow/underflow) or hit a NaN fallback while computing
    // this request's charge. Admin-only (nested under admin_info).
    quota_saturation?: {
      op: string
      kind: 'overflow' | 'underflow' | 'nan'
      original: number
      clamped: number
    }
    // Verbatim relay request payload, captured only while
    // LogRequestBodyEnabled is on. Admin-only (nested under admin_info).
    request_body?: string
    request_body_ref?: string
    // Original byte size, present only when request_body was truncated.
    request_body_truncated?: number
    // Key of the full four-leg exchange stored outside the log row, present
    // only while RequestTraceEnabled is on. Admin-only.
    trace_id?: string
    // Per-channel price multiplier folded into the public group_ratio.
    channel_ratio?: number
    // Reject / intercept reason (admin only)
    reject_reason?: string
    task_plugin?: TaskPluginInfo
  }
  root_info?: {
    task_plugin?: TaskPluginRuntimeInfo
    upstream_task_id?: string
    node_name?: string
  }
  // Structured log content: English source keys plus params, rendered in the
  // viewer's language. `content` keeps the English text for older clients.
  content_parts?: {
    key: string
    params?: Record<string, string | number | boolean>
  }[]
  // Language-independent operation descriptor (audit/login logs).
  // Frontend renders localized content from action + params via i18n templates.
  op?: {
    action?: string
    params?: Record<string, string | number | boolean | string[]>
  }
  // Operation audit details written by the admin-audit fallback in authHelper (type=3, admin only)
  audit_info?: {
    method?: string
    route?: string
    path?: string
    status?: number
    success?: boolean
    params?: Record<string, string>
  }
  // Historical login audit fields (type=7); administrators only
  login_method?: string
  user_agent?: string
  request_path?: string
  request_conversion?: string[]
  response_transport?: 'ws' | 'sse' | 'http'
  prepared_response_transport?: 'sse'
  upstream_stream_buffered?: boolean
  ws?: boolean
  audio?: boolean
  audio_input?: number
  audio_output?: number
  text_input?: number
  text_output?: number
  cache_tokens?: number
  cached_tokens_details?: {
    text_tokens?: number
    audio_tokens?: number
    image_tokens?: number
  }
  input_tokens_total?: number
  reasoning_tokens?: number
  cache_write_tokens?: number
  usage_semantic?: string
  usage_estimate_scope?: 'received_output'
  image_cache_tokens?: number
  billing_tokens?: Record<string, number>
  billing_quota_per_unit?: number
  cache_creation_tokens?: number
  cache_creation_tokens_5m?: number
  cache_creation_tokens_1h?: number
  cache_creation_tokens_12h?: number
  claude?: boolean
  model_ratio?: number
  completion_ratio?: number
  model_price?: number
  group_ratio?: number
  user_group_ratio?: number
  cache_ratio?: number
  cache_creation_ratio?: number
  cache_creation_ratio_5m?: number
  cache_creation_ratio_1h?: number
  cache_creation_ratio_12h?: number
  is_model_mapped?: boolean
  upstream_model_name?: string
  // Diagnostic only. Whether the names disagree is derived in the UI via
  // isResponseModelMismatch so old rows follow the current comparison rule.
  response_model?: {
    requested_model: string
    upstream_model: string
    returned_model: string
  }
  audio_ratio?: number
  audio_completion_ratio?: number
  duration_ms?: number
  frt?: number
  live_progress?: {
    input_source?: 'estimated' | 'reported'
    output_source?: 'estimated' | 'reported'
    output_tokens?: number
    first_response_ms?: number
    elapsed_ms: number
    output_tps?: number
    updated_at_ms: number
  }
  retry_decision?: {
    action: 'retry_same_key' | 'retry_other_key' | 'stop'
    reason: string
  }
  // Tiered (expression-based) billing fields, set by backend when
  // billing_mode === 'tiered_expr'. expr_b64 is the base64-encoded billing
  // expression; the matched tier and request-rule traces come from the actual
  // settlement run.
  billing_mode?: string
  billing_unit?: BillingUnit
  fixed_price?: number
  image_count?: number
  metered_usage?: { unit: 'page' | 'second' | 'character'; count: number }
  metered_usage_basis?: 'request_text' | 'local_pagination'
  metered_usage_engine?: string
  metered_usage_estimated?: boolean
  expr_b64?: string
  matched_tier?: string
  request_rules?: RequestRuleTrace[]
  usage_facts?: Record<string, string | number>
  model_parameters?: {
    temperature?: number
    top_p?: number
    top_k?: number
    max_tokens?: number
    max_completion_tokens?: number
    max_output_tokens?: number
    max_tokens_to_sample?: number
    n?: number
    candidate_count?: number
    frequency_penalty?: number
    presence_penalty?: number
    seed?: number | string
    parallel_tool_calls?: boolean
    tool_choice?: string
    service_tier?: string
    max_tool_calls?: number
    thinking_mode?: string
    enable_thinking?: boolean
    thinking_budget?: number
    include_thoughts?: boolean
    reasoning_effort?: string
    reasoning_summary?: string
    response_format?: string
    verbosity?: string
  }
  reasoning_effort?: string
  client_tool?: string
  client_tool_source?: 'headers' | 'system_prompt'
  client_tool_header?: string
  request_purpose?: 'test'
  invoked_tools?: string[]
  invoked_tool_counts?: Record<string, number>
  tool_observation?: 'complete' | 'partial'
  image?: boolean
  image_ratio?: number
  image_output?: number
  web_search?: boolean
  web_search_call_count?: number
  web_search_price?: number
  file_search?: boolean
  file_search_call_count?: number
  file_search_price?: number
  tool_surcharges?: ToolSurchargeItem[]
  audio_input_seperate_price?: boolean
  audio_input_token_count?: number
  audio_input_price?: number
  image_generation_call?: boolean
  image_generation_call_price?: number
  image_generation_call_count?: number
  is_system_prompt_overwritten?: boolean
  po?: string[]
  request_plugins?: RequestPluginRecordItem[]
  billing_source?: string
  free_quota?: number
  wallet_quota_deducted?: number
  group?: string
  stream_status?: {
    status?: string
    response_status?: string
    incomplete_reason?: string
    end_reason?: string
    error_count?: number
    end_error?: string
    errors?: string[]
  }
  // Violation fee fields
  violation_fee?: boolean
  violation_fee_code?: string
  violation_fee_marker?: string
  fee_quota?: number
  // Task-related fields (for refund logs, type=6)
  is_task?: boolean
  // The submitting request returned the task result itself (an immediate
  // result, or an OpenAI Images request the gateway waited on).
  task_sync?: boolean
  // The inline result was not persisted, so no artifact can be retrieved.
  result_discarded?: boolean
  task_id?: string
  reason?: string
  // Subscription billing fields
  subscription_plan_id?: string
  subscription_plan_title?: string
  subscription_id?: string
  subscription_pre_consumed?: number
  subscription_post_delta?: number
  subscription_consumed?: number
  subscription_remain?: number
  subscription_total?: number
}

/**
 * Log statistics data
 */
export interface LogStatistics {
  live_total?: number
  quota: number
  rpm: number
  tpm: number
  input_tpm?: number
  output_tpm?: number
  cache_tpm?: number
  finance?: DashboardFinance
}

// ============================================================================
// Drawing Logs (MjProxy) Types
// ============================================================================

export interface MidjourneyLog {
  id: number
  user_id: number
  channel_id: number
  code: number
  mj_id: string
  action: string // IMAGINE, UPSCALE, VARIATION, etc. (backend field name)
  submit_time: number // milliseconds
  finish_time?: number // milliseconds
  start_time?: number // milliseconds
  fail_reason?: string
  progress: string
  prompt: string
  prompt_en?: string
  description?: string
  buttons?: string
  properties?: string
  image_url?: string
  status: string // NOT_START, SUBMITTED, IN_PROGRESS, SUCCESS, FAILURE, MODAL
  other?: string
  created_at?: number
  updated_at?: number
}

// ============================================================================
// Task Logs Types
// ============================================================================

export interface TaskLog {
  id: number
  user_id: number
  username?: string
  platform: string // suno, kling, runway, etc.
  task_id: string
  action: string // MUSIC, LYRICS, GENERATE, TEXT_GENERATE, etc.
  channel_id: number
  group: string
  quota: number
  submit_time: number // seconds
  start_time?: number // seconds
  finish_time?: number // seconds
  progress?: string
  progress_message_en?: string
  data?: unknown
  properties?: {
    input?: string
    upstream_model_name?: string
    origin_model_name?: string
  }
  legacy_video_available?: boolean
  // A synchronous result returned inline and never persisted; artifact
  // retrieval is not offered for it.
  result_discarded?: boolean
  fail_reason?: string
  status: string // NOT_START, SUBMITTED, IN_PROGRESS, SUCCESS, FAILURE, QUEUED, UNKNOWN
  admin_info?: {
    request_id?: string
    request_path?: string
    task_plugin?: TaskPluginInfo
  }
  root_info?: {
    task_plugin?: TaskPluginRuntimeInfo
    upstream_task_id?: string
    node_name?: string
  }
  created_at?: number
  updated_at?: number
}

export interface TaskPluginInfo {
  key: string
  name: string
  version?: string
  author?: TaskPluginAuthor
}

export interface TaskPluginAuthor {
  name: string
  url?: string
}

export interface TaskPluginRuntimeInfo {
  key: string
  version: string
  api_version: number
  generation: number
}

export type TaskArtifactType = 'image' | 'video' | 'audio' | 'file'

export interface TaskArtifact {
  key: string
  type: TaskArtifactType
  mime_type?: string
  content_url: string
}

export interface AudioClip {
  clip_id?: string
  id?: string
  title?: string
  tags?: string
  duration?: number
  audio_url?: string
  image_url?: string
  image_large_url?: string
  metadata?: {
    tags?: string
    duration?: number
  }
}

export interface TaskArtifactProjection {
  artifacts: TaskArtifact[]
  legacyContentUrl?: string
  legacyAudioClips?: AudioClip[]
}

export interface TaskArtifactsResponse {
  success: boolean
  message?: string
  code?: string
  data?: {
    artifacts?: unknown
    legacy_content_url?: unknown
    legacy_audio_clips?: unknown
  }
}

// ============================================================================
// Common Log Types
// ============================================================================

export interface GetLogsParams {
  live?: 1
  source?: LogSource
  category?: 'model'
  result?: 'success' | 'failure' | 'limited'
  p?: number
  page_size?: number
  type?: number
  username?: LogFilterValue
  token_name?: LogFilterValue
  model_name?: LogFilterValue
  reasoning_effort?: LogFilterValue
  client_tool?: LogFilterValue
  response_transport?: LogFilterValue
  request_path?: LogFilterValue
  ip?: LogFilterValue
  start_timestamp?: number
  end_timestamp?: number
  channel?: number | number[]
  group?: LogFilterValue
  request_id?: string
  upstream_request_id?: string
}

export interface LiveLogSnapshot {
  cursor: string
  filters: GetLogsParams
  items: UsageLog[]
  total: number
}

export interface GetLogsResponse {
  success: boolean
  message?: string
  data?: {
    live_cursor?: string
    items: UsageLog[] | MidjourneyLog[] | TaskLog[]
    total: number
    page: number
    page_size: number
  }
}

export interface GetLogStatsParams {
  live_total?: 1
  source?: LogSource
  category?: 'model'
  result?: 'success' | 'failure' | 'limited'
  type?: number
  username?: LogFilterValue
  token_name?: LogFilterValue
  model_name?: LogFilterValue
  reasoning_effort?: LogFilterValue
  client_tool?: LogFilterValue
  response_transport?: LogFilterValue
  request_path?: LogFilterValue
  ip?: LogFilterValue
  start_timestamp?: number
  end_timestamp?: number
  channel?: number | number[]
  group?: LogFilterValue
  request_id?: string
  upstream_request_id?: string
}

export interface GetLogStatsResponse {
  success: boolean
  message?: string
  data?: LogStatistics
}

// ============================================================================
// Drawing Log Types
// ============================================================================

export interface GetMidjourneyLogsParams {
  p?: number
  page_size?: number
  channel_id?: string
  mj_id?: string
  start_timestamp?: number
  end_timestamp?: number
}

// ============================================================================
// Task Log Types
// ============================================================================

export interface GetTaskLogsParams {
  p?: number
  page_size?: number
  channel_id?: string
  task_id?: string
  start_timestamp?: number
  end_timestamp?: number
}

// ============================================================================
// Fetch Logs Configuration
// ============================================================================

/**
 * Configuration for fetching logs by category
 */
export interface FetchLogsConfig {
  livePreset?: LogTimePreset
  source?: LogSource
  logCategory: LogCategory
  isAdmin: boolean
  page: number
  pageSize: number
  searchParams: Record<string, unknown>
  columnFilters: Array<{ id: string; value: unknown }>
}

// ============================================================================
// User Info Types
// ============================================================================

export interface UserInfo {
  id: number
  username: string
  display_name?: string
  quota: number
  used_quota: number
  request_count: number
  group?: string
  remark?: string
}

// ============================================================================
// Request Trace Types
// ============================================================================

/** The four legs of a relayed exchange, in the order they happen. */
export type RequestTraceDirection =
  | 'client_request'
  | 'upstream_request'
  | 'upstream_response'
  | 'client_response'

export interface RequestTraceToolCall {
  id?: string
  name: string
  arguments?: string
}

/** The assistant turn the backend recovered from a captured response. */
export interface RequestTraceRendered {
  reasoning?: string
  content?: string
  images?: { data: string; media_type?: string }[]
  tool_calls?: RequestTraceToolCall[]
  finish_reason?: string
  has_alternatives?: boolean
  stream: boolean
}

export interface RequestTraceLeg {
  seq: number
  attempt: number
  direction: RequestTraceDirection
  channel_id: number
  format: string
  method: string
  url: string
  status: number
  headers: Record<string, string[]> | null
  body: string
  /** Metadata-only responses fetch this text separately. */
  has_body?: boolean
  /** Payload size before truncation, so the viewer can say what was dropped. */
  body_size: number
  truncated: boolean
  /** A binary payload held in object storage, fetched separately. */
  has_object: boolean
  content_type?: string
  rendered?: RequestTraceRendered
}

export interface RequestTraceResponse {
  success: boolean
  message: string
  data?: {
    trace_id: string
    legs: RequestTraceLeg[]
  }
}
