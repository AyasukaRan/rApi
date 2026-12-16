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
import type { SystemTaskFilters } from '@/features/system-settings/types'
import { api } from '@/lib/api'
import { requireServerSuccess } from '@/lib/server-error-message'

import type {
  NodeSync,
  NodeSyncResponse,
  SystemInstanceDeleteResponse,
  SystemInstanceListResponse,
  SystemTaskHistoryDeleteResponse,
  WebRelease,
} from './types'

/** Each sync topic and whether every node has loaded its latest change. */
export async function getNodeSync(): Promise<NodeSync> {
  const res = await api.get<NodeSyncResponse>('/api/system-info/sync')
  const sync = requireServerSuccess(res.data).data
  return { topics: sync?.topics ?? [], nodes: sync?.nodes ?? [] }
}

export async function getNodeOptions(): Promise<string[]> {
  const res = await api.get<{
    success: boolean
    message: string
    data?: string[]
  }>('/api/system-info/node-options')
  return requireServerSuccess(res.data).data ?? []
}

export async function listSystemInstances() {
  const res = await api.get<SystemInstanceListResponse>(
    '/api/system-info/instances'
  )
  return res.data
}

// The static release belongs to this browser origin, even when the management
// API is hosted elsewhere. Older sites may answer with their SPA's index.html.
export async function getWebRelease(
  signal: AbortSignal
): Promise<WebRelease | null> {
  const response = await fetch('/__web/version.json', {
    cache: 'no-store',
    credentials: 'omit',
    signal,
  })
  if (
    !response.ok ||
    !response.headers.get('content-type')?.includes('application/json')
  ) {
    return null
  }
  const release = await response.json()
  if (
    release?.success !== true ||
    typeof release.data?.version !== 'string' ||
    !release.data.version.trim()
  ) {
    return null
  }
  const publishedAt = release.data.published_at
  return {
    version: release.data.version,
    previous_version:
      typeof release.data.previous_version === 'string'
        ? release.data.previous_version
        : undefined,
    published_at:
      Number.isSafeInteger(publishedAt) &&
      publishedAt > 0 &&
      Number.isFinite(new Date(publishedAt * 1000).getTime())
        ? publishedAt
        : undefined,
  }
}

export async function deleteStaleSystemInstances() {
  const res = await api.delete<SystemInstanceDeleteResponse>(
    '/api/system-info/stale-instances'
  )
  return res.data
}

export async function deleteStaleSystemInstance(nodeName: string) {
  const res = await api.delete<SystemInstanceDeleteResponse>(
    `/api/system-info/instances/${encodeURIComponent(nodeName)}`
  )
  return res.data
}

export async function deleteSystemTaskHistory(
  filters: Pick<SystemTaskFilters, 'type' | 'status'>
) {
  const res = await api.delete<SystemTaskHistoryDeleteResponse>(
    '/api/system-task/history',
    { params: filters }
  )
  return res.data
}
