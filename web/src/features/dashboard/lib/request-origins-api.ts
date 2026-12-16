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
import { createParser, type EventSourceMessage } from 'eventsource-parser'

import type {
  SatelliteDailyQuotaProgress,
  SatelliteSyncLane,
} from '@/features/system-info/types'
import { api } from '@/lib/api'
import { requireServerSuccess } from '@/lib/server-error-message'

export interface RequestOriginLocation {
  country_code: string
  country: string
  region: string
  city: string
  country_zh?: string
  region_zh?: string
  city_zh?: string
  latitude: number
  longitude: number
}

export interface RequestOriginPoint extends RequestOriginLocation {
  source_ip?: string
  location_id: string
  count: number
  last_seen: number
}

export interface RequestOriginDestination {
  destination_id: string
  host: string
  display_name: string
  location?: RequestOriginLocation
  status:
    | 'located'
    | 'unmapped'
    | 'private'
    | 'invalid'
    | 'unresolved'
    | 'limited'
  location_source: 'ip' | 'dns' | 'override'
  count: number
  last_seen: number
}

export interface RequestOriginRoute {
  source_location_id: string
  destination_id: string
  node_id?: string
  count: number
  last_seen: number
}

export interface RequestOriginsSnapshot {
  points: RequestOriginPoint[]
  destinations?: RequestOriginDestination[]
  routes?: RequestOriginRoute[]
  destination_missing?: number
  destination_unmapped?: number
  total: number
  located: number
  unmapped: number
  private: number
  invalid: number
  truncated: boolean
  sample_start: number
  cursor: string
  geoip_available: boolean
  geoip_updated_at: number
}

export interface RequestOriginsParams {
  start_timestamp: number
  end_timestamp: number
  username?: string
}

export type RequestOriginSyncKind = 'config' | 'logs' | 'traces'

export type RequestOriginSyncLane = SatelliteSyncLane

export interface RequestOriginSyncNode {
  node_id: string
  started_at: number
  last_seen_at: number
  stale_after_seconds: number
  progress: Record<RequestOriginSyncKind, RequestOriginSyncLane> & {
    updated_at: number
    daily_quota?: SatelliteDailyQuotaProgress
  }
}

export interface RequestOriginSyncSnapshot {
  primary_node_id: string
  emitted_at: number
  nodes: RequestOriginSyncNode[]
}

export function isRequestOriginSyncSnapshot(
  value: unknown
): value is RequestOriginSyncSnapshot {
  if (!value || typeof value !== 'object') return false
  const snapshot = value as RequestOriginSyncSnapshot
  if (
    typeof snapshot.primary_node_id !== 'string' ||
    !snapshot.primary_node_id ||
    snapshot.primary_node_id.length > 128 ||
    !Number.isSafeInteger(snapshot.emitted_at) ||
    snapshot.emitted_at <= 0 ||
    !Array.isArray(snapshot.nodes) ||
    snapshot.nodes.length > 48
  ) {
    return false
  }
  const nodeIds = new Set<string>()
  return snapshot.nodes.every((node) => {
    if (
      !node ||
      typeof node.node_id !== 'string' ||
      !node.node_id ||
      node.node_id.length > 128 ||
      node.node_id === snapshot.primary_node_id ||
      nodeIds.has(node.node_id) ||
      ![node.started_at, node.last_seen_at, node.stale_after_seconds].every(
        (number) => Number.isSafeInteger(number) && number >= 0
      ) ||
      node.stale_after_seconds <= 0 ||
      node.stale_after_seconds > 300 ||
      !node.progress ||
      !Number.isSafeInteger(node.progress.updated_at) ||
      node.progress.updated_at < 0
    ) {
      return false
    }
    nodeIds.add(node.node_id)
    const daily = node.progress.daily_quota
    if (
      daily !== undefined &&
      (!daily ||
        typeof daily.ready !== 'boolean' ||
        !Number.isSafeInteger(daily.updated_at) ||
        daily.updated_at < 0 ||
        [
          daily.processed_count,
          daily.remaining_count,
          daily.total_count,
          daily.pending_sync_count,
          daily.snapshot_at,
        ].some(
          (number) =>
            number !== undefined &&
            (!Number.isSafeInteger(number) || number < 0)
        ) ||
        (daily.error_code !== undefined &&
          daily.error_code !== 'queue_unavailable'))
    ) {
      return false
    }
    return (['config', 'logs', 'traces'] as const).every((kind) => {
      const lane = node.progress[kind]
      return (
        lane &&
        typeof lane.active === 'boolean' &&
        [
          lane.last_success_at,
          lane.last_failure_at,
          lane.duration_ms,
          lane.last_ack_count,
        ].every((number) => Number.isSafeInteger(number) && number >= 0) &&
        lane.last_ack_count <= 128 &&
        [
          lane.pending_count,
          lane.oldest_pending_at,
          lane.updated_at,
          lane.last_started_at_ms,
          lane.last_transfer_at_ms,
          lane.acknowledged_count,
        ].every(
          (number) =>
            number === undefined ||
            (Number.isSafeInteger(number) && number >= 0)
        ) &&
        [
          lane.rate_per_second,
          lane.bytes_per_second,
          lane.rate_window_seconds,
        ].every(
          (number) =>
            number === undefined || (Number.isFinite(number) && number >= 0)
        ) &&
        (lane.error_code === undefined ||
          lane.error_code === 'sync_failed' ||
          lane.error_code === 'queue_unavailable')
      )
    })
  })
}

export function isRequestOriginLocation(
  value: unknown
): value is RequestOriginLocation {
  if (!value || typeof value !== 'object') return false
  const point = value as RequestOriginLocation
  return (
    typeof point.country_code === 'string' &&
    typeof point.country === 'string' &&
    typeof point.region === 'string' &&
    typeof point.city === 'string' &&
    Number.isFinite(point.latitude) &&
    Number.isFinite(point.longitude) &&
    Math.abs(point.latitude) <= 90 &&
    Math.abs(point.longitude) <= 180 &&
    [point.country_zh, point.region_zh, point.city_zh].every(
      (name) => name === undefined || typeof name === 'string'
    )
  )
}

export function isRequestOriginPoint(
  value: unknown
): value is RequestOriginPoint {
  if (!isRequestOriginLocation(value)) return false
  const point = value as RequestOriginPoint
  return (
    typeof point.location_id === 'string' &&
    (point.source_ip === undefined ||
      (typeof point.source_ip === 'string' && point.source_ip.length <= 64)) &&
    Number.isSafeInteger(point.count) &&
    point.count >= 0 &&
    Number.isFinite(point.last_seen)
  )
}

export function isRequestOriginDestination(
  value: unknown
): value is RequestOriginDestination {
  if (!value || typeof value !== 'object') return false
  const destination = value as RequestOriginDestination
  return (
    typeof destination.destination_id === 'string' &&
    typeof destination.host === 'string' &&
    typeof destination.display_name === 'string' &&
    [
      'located',
      'unmapped',
      'private',
      'invalid',
      'unresolved',
      'limited',
    ].includes(destination.status) &&
    ['ip', 'dns', 'override'].includes(destination.location_source) &&
    (destination.location === undefined ||
      isRequestOriginLocation(destination.location)) &&
    (destination.status !== 'located' ||
      isRequestOriginLocation(destination.location)) &&
    Number.isSafeInteger(destination.count) &&
    destination.count >= 0 &&
    Number.isFinite(destination.last_seen)
  )
}

export function isRequestOriginRoute(
  value: unknown
): value is RequestOriginRoute {
  if (!value || typeof value !== 'object') return false
  const route = value as RequestOriginRoute
  return (
    typeof route.source_location_id === 'string' &&
    typeof route.destination_id === 'string' &&
    (route.node_id === undefined ||
      (typeof route.node_id === 'string' &&
        route.node_id.length > 0 &&
        route.node_id.length <= 128)) &&
    Number.isSafeInteger(route.count) &&
    route.count >= 0 &&
    Number.isFinite(route.last_seen)
  )
}

export async function getRequestOrigins(
  params: RequestOriginsParams,
  isAdmin: boolean,
  signal?: AbortSignal
): Promise<RequestOriginsSnapshot> {
  const response = await api.get<{
    success: boolean
    data?: RequestOriginsSnapshot
  }>(isAdmin ? '/api/data/origins' : '/api/data/origins/self', {
    params,
    signal,
    // React Query owns deduplication. A remount must not reuse an aborted GET.
    disableDuplicate: true,
  })
  const data = requireServerSuccess(response.data).data
  if (
    !data ||
    !Array.isArray(data.points) ||
    !data.points.every(isRequestOriginPoint) ||
    (data.destinations !== undefined &&
      (!Array.isArray(data.destinations) ||
        !data.destinations.every(isRequestOriginDestination))) ||
    (data.routes !== undefined &&
      (!Array.isArray(data.routes) ||
        !data.routes.every(isRequestOriginRoute))) ||
    typeof data.cursor !== 'string' ||
    typeof data.geoip_available !== 'boolean' ||
    ![
      data.total,
      data.located,
      data.unmapped,
      data.private,
      data.invalid,
    ].every((value) => Number.isSafeInteger(value) && value >= 0)
  ) {
    throw new Error('Invalid response')
  }
  return data
}

export async function streamRequestOrigins(
  params: Omit<RequestOriginsParams, 'end_timestamp'>,
  isAdmin: boolean,
  cursor: string,
  signal: AbortSignal,
  onEvent: (event: EventSourceMessage) => void
) {
  const endpoint = isAdmin
    ? '/api/data/origins/stream'
    : '/api/data/origins/self/stream'
  // Match the usage-log stream: heartbeats bound inactivity, rather than the
  // total lifetime of an otherwise healthy authenticated connection.
  const idle = new AbortController()
  const connectionSignal = AbortSignal.any([signal, idle.signal])
  let timer: ReturnType<typeof setTimeout> | undefined
  const markActivity = () => {
    clearTimeout(timer)
    timer = setTimeout(() => idle.abort(), 75_000)
  }
  markActivity()
  try {
    const response = await api.get<ReadableStream<Uint8Array>>(endpoint, {
      params: { ...params, cursor },
      headers: { Accept: 'text/event-stream' },
      timeout: 0,
      adapter: 'fetch',
      responseType: 'stream',
      signal: connectionSignal,
      disableDuplicate: true,
      skipErrorHandler: true,
    })
    const reader = response.data.getReader()
    const cancelRead = () => {
      void reader.cancel().catch(() => {})
    }
    connectionSignal.addEventListener('abort', cancelRead, { once: true })
    const decoder = new TextDecoder()
    const parser = createParser({ onEvent })
    try {
      while (!connectionSignal.aborted) {
        const { done, value } = await reader.read()
        if (done || connectionSignal.aborted) break
        markActivity()
        parser.feed(decoder.decode(value, { stream: true }))
      }
    } finally {
      connectionSignal.removeEventListener('abort', cancelRead)
      await reader.cancel().catch(() => {})
      reader.releaseLock()
    }
  } finally {
    clearTimeout(timer)
  }
}
