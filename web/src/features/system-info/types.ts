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
export type SatelliteSyncLane = {
  active: boolean
  updated_at?: number
  last_started_at_ms?: number
  last_transfer_at_ms?: number
  pending_count?: number
  oldest_pending_at?: number
  last_success_at: number
  last_failure_at: number
  duration_ms: number
  last_ack_count: number
  error_code?: string
  digest?: string
  acknowledged_count?: number
  rate_per_second?: number
  bytes_per_second?: number
  rate_window_seconds?: number
}

export type SatelliteDailyQuotaProgress = {
  updated_at: number
  ready: boolean
  processed_count?: number
  remaining_count?: number
  total_count?: number
  total_count_at?: number
  pending_sync_count?: number
  snapshot_at?: number
  error_code?: string
}

export type SatelliteSyncProgress = {
  updated_at: number
  config: SatelliteSyncLane
  logs: SatelliteSyncLane
  traces: SatelliteSyncLane
  daily_quota?: SatelliteDailyQuotaProgress
}

export type SystemInstanceStatus = 'online' | 'stale'

export type SystemComponent = {
  name: string
  lane?: string
  instance?: string
  state?: 'starting' | 'ready' | 'draining' | 'stopped'
  state_changed_at?: number
  active_requests?: number
}

export type SatelliteComponentReport = {
  component: SystemComponent
  runtime: NonNullable<SystemInstanceInfo['runtime']>
  host?: NonNullable<SystemInstanceInfo['host']>
  last_seen_at: number
}

export type WebRelease = {
  version: string
  published_at?: number
  previous_version?: string
}

export type SystemInstanceInfo = {
  schema_version?: number
  component?: SystemComponent
  components?: SatelliteComponentReport[]
  node?: {
    name?: string
    source?: string
    manually_configured?: boolean
    should_configure_manually?: boolean
    [key: string]: unknown
  }
  role?: {
    is_satellite?: boolean
    is_master?: boolean
    [key: string]: unknown
  }
  runtime?: {
    version?: string
    goos?: string
    goarch?: string
    started_at?: number
    [key: string]: unknown
  }
  host?: {
    hostname?: string
    [key: string]: unknown
  }
  resources?: {
    cpu?: {
      usage_percent?: number
      [key: string]: unknown
    }
    memory?: {
      usage_percent?: number
      [key: string]: unknown
    }
    storage?: {
      total_bytes?: number
      used_bytes?: number
      free_bytes?: number
      used_percent?: number
      [key: string]: unknown
    }
    [key: string]: unknown
  }
  satellite_sync?: SatelliteSyncProgress
  /** What this node last loaded, per sync topic. */
  sync?: Record<
    string,
    {
      revision: number
      applied_at: number
      error?: string
      errors?: Record<string, string>
    }
  >
  [key: string]: unknown
}

export type SystemInstance = {
  node_name: string
  status: SystemInstanceStatus
  stale_after_seconds: number
  started_at: number
  last_seen_at: number
  info?: SystemInstanceInfo
}

export type SystemInstanceListResponse = {
  success: boolean
  message: string
  data?: SystemInstance[]
}

export type SystemInstanceDeleteResponse = {
  success: boolean
  message: string
  data?: {
    deleted_count: number
  }
}

export type NodeSyncTopicState = {
  synced: boolean
  applied_at: number
  error: string
  /** Per-item load failures, such as plugins, by item key. */
  errors: Record<string, string>
}

export type TraceInboxStage = {
  started_at: number
  updated_at: number
  last_success_at: number
  last_failure_at: number
  failed: boolean
  batches: number
  events: number
  window_seconds: number
  window_batches: number
  window_events: number
  queue?: {
    batches: number
    bytes: number
    max_bytes: number
    oldest_at: number
  }
}

export type TraceInboxProgress = {
  receive?: TraceInboxStage
  import?: TraceInboxStage
}

export type NodeSyncNode = {
  trace_inbox?: TraceInboxProgress
  node_name: string
  online: boolean
  topics: Record<string, NodeSyncTopicState>
}

export type NodeSync = {
  topics: Array<{
    topic: string
    revision: number
    updated_at: number
    updated_by: string
  }>
  nodes: NodeSyncNode[]
}

export type NodeSyncResponse = {
  success: boolean
  message: string
  data?: Partial<NodeSync>
}

export type SystemTaskHistoryDeleteResponse = {
  success: boolean
  message: string
  data?: { deleted_count: number }
}
