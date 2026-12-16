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
import { useQuery } from '@tanstack/react-query'
import { isAxiosError } from 'axios'
import { useEffect, useEffectEvent, useMemo, useRef, useState } from 'react'

import { ROLE } from '@/lib/roles'
import { useAuthStore } from '@/stores/auth-store'

import { isDomesticRequestOrigin } from '../lib/request-origin-layout'
import {
  getRequestOrigins,
  isRequestOriginPoint,
  isRequestOriginDestination,
  isRequestOriginRoute,
  isRequestOriginSyncSnapshot,
  streamRequestOrigins,
  type RequestOriginPoint,
  type RequestOriginDestination,
  type RequestOriginsSnapshot,
  type RequestOriginsParams,
  type RequestOriginSyncKind,
  type RequestOriginSyncSnapshot,
} from '../lib/request-origins-api'

export interface RequestOriginPulse extends RequestOriginPoint {
  pulse_id: string
  started_at: number
  expires_at: number
  lane: number
  destination?: RequestOriginDestination
  node_id?: string
}

export interface RequestOriginSyncPulse {
  pulse_id: string
  node_id: string
  kind: RequestOriginSyncKind
  started_at: number
  expires_at: number
  ack_count: number
  completed_at: number
  animation_delay_ms: number
}

type ActivityLocation = Pick<
  RequestOriginPoint,
  'location_id' | 'country_code' | 'last_seen'
>

function requestActivityLocations(
  snapshot?: Pick<RequestOriginsSnapshot, 'points' | 'destinations'>
): ActivityLocation[] {
  return [
    ...(snapshot?.points ?? []).map((point) => ({
      ...point,
      location_id: `source:${point.location_id}`,
    })),
    ...(snapshot?.destinations ?? []).flatMap((destination) =>
      destination.location
        ? [
            {
              location_id: `destination:${destination.destination_id}`,
              country_code: destination.location.country_code,
              last_seen: destination.last_seen,
            },
          ]
        : []
    ),
  ]
}

type StreamStatus =
  | 'connecting'
  | 'live'
  | 'reconnecting'
  | 'paused'
  | 'history'

export function useRequestOrigins(options: {
  params?: RequestOriginsParams
  hours: number
  paused: boolean
}) {
  const userId = useAuthStore((state) => state.auth.user?.id)
  const role = useAuthStore((state) => state.auth.user?.role)
  const isAdmin = Boolean(role && role >= ROLE.ADMIN)
  const [visible, setVisible] = useState(() => !document.hidden)
  const [mountedAt] = useState(() => Date.now())
  const periodEnd = Math.floor(mountedAt / 1000)
  const [activity, setActivity] = useState<{
    scope: string
    pulses: RequestOriginPulse[]
    destinations: RequestOriginDestination[]
    pendingInternational: ActivityLocation[]
    status: StreamStatus
  }>()
  const [syncActivity, setSyncActivity] = useState<{
    scope: string
    snapshot: RequestOriginSyncSnapshot
    received_at: number
    stale: boolean
    pulses: RequestOriginSyncPulse[]
  }>()
  const checkpoint = useRef<{
    scope: string
    cursor: string
    seen: Set<string>
    destinations: RequestOriginDestination[]
    pendingInternational: ActivityLocation[]
    refreshingInternational: boolean
  }>(undefined)
  const requestedStart = options.params?.start_timestamp
  const requestedEnd = options.params?.end_timestamp
  const requestedUsername = isAdmin ? options.params?.username : undefined
  const params = useMemo(
    () => ({
      start_timestamp: requestedStart ?? periodEnd - options.hours * 3600,
      end_timestamp: requestedEnd ?? periodEnd,
      ...(requestedUsername ? { username: requestedUsername } : {}),
    }),
    [requestedStart, requestedEnd, requestedUsername, options.hours, periodEnd]
  )
  const scope = JSON.stringify([userId, role, params, options.hours])
  const live = useMemo(
    () =>
      requestedEnd === undefined ||
      requestedEnd >= Math.floor(Date.now() / 1000) - 90,
    [requestedEnd]
  )
  const query = useQuery({
    queryKey: ['dashboard', 'request-origins', userId, role, params],
    queryFn: ({ signal }) => {
      if (!live) return getRequestOrigins(params, isAdmin, signal)
      const now = Math.floor(Date.now() / 1000)
      return getRequestOrigins(
        {
          ...params,
          start_timestamp: options.params
            ? params.start_timestamp
            : now - options.hours * 3600,
          end_timestamp: now,
        },
        isAdmin,
        signal
      )
    },
    enabled: userId != null,
    staleTime: 30_000,
    refetchInterval: live && !options.paused && visible ? 30_000 : false,
    meta: { errorToast: false },
  })
  const latestSnapshot = useEffectEvent(() => query.data)
  const cachedBeforeMount = useEffectEvent(
    () => query.dataUpdatedAt < mountedAt
  )
  const reload = useEffectEvent(() => query.refetch())
  const reloadInternational = useEffectEvent(() => {
    if (!query.isFetching) return query.refetch()
  })
  const ready = Boolean(query.data && (query.data.geoip_available || isAdmin))
  const destinations = useMemo(() => {
    const byId = new Map(
      (query.data?.destinations ?? []).map((destination) => [
        destination.destination_id,
        destination,
      ])
    )
    if (activity?.scope === scope) {
      for (const destination of activity.destinations) {
        if (
          destination.last_seen >= (query.data?.sample_start ?? 0) &&
          destination.last_seen >
            (byId.get(destination.destination_id)?.last_seen ?? 0)
        ) {
          const confirmed = byId.get(destination.destination_id)
          byId.set(destination.destination_id, {
            ...destination,
            count: confirmed?.count ?? destination.count,
          })
        }
      }
    }
    return [...byId.values()]
  }, [query.data, activity, scope])
  const hasInternationalActivity = useMemo(() => {
    if (activity?.scope !== scope) return false
    const confirmed = new Map(
      requestActivityLocations(query.data).map((point) => [
        point.location_id,
        point.last_seen,
      ])
    )
    return activity.pendingInternational.some(
      (point) =>
        point.last_seen >= (query.data?.sample_start ?? 0) &&
        point.last_seen > (confirmed.get(point.location_id) ?? 0)
    )
  }, [activity, scope, query.data])

  useEffect(() => {
    const onVisibility = () => setVisible(!document.hidden)
    document.addEventListener('visibilitychange', onVisibility)
    return () => document.removeEventListener('visibilitychange', onVisibility)
  }, [])

  useEffect(() => {
    if (activity?.scope !== scope || !activity.pulses.length) return
    const nextExpiry = Math.min(
      ...activity.pulses.map((pulse) => pulse.expires_at)
    )
    const timer = setTimeout(
      () => {
        const now = Date.now()
        setActivity((previous) =>
          previous?.scope === scope
            ? {
                ...previous,
                pulses: previous.pulses.filter(
                  (pulse) => pulse.expires_at > now
                ),
              }
            : previous
        )
      },
      Math.max(0, nextExpiry - Date.now())
    )
    return () => clearTimeout(timer)
  }, [activity?.pulses, activity?.scope, scope])

  useEffect(() => {
    if (syncActivity?.scope !== scope || syncActivity.stale) return
    const expiry = Math.min(
      syncActivity.received_at + 15_000,
      ...syncActivity.pulses.map((pulse) => pulse.expires_at)
    )
    const timer = setTimeout(
      () => {
        const now = Date.now()
        setSyncActivity((previous) => {
          if (previous?.scope !== scope) return previous
          const stale = now >= previous.received_at + 15_000
          return {
            ...previous,
            stale,
            pulses: stale
              ? []
              : previous.pulses.filter((pulse) => pulse.expires_at > now),
          }
        })
      },
      Math.max(0, expiry - Date.now())
    )
    return () => clearTimeout(timer)
  }, [syncActivity, scope])

  useEffect(() => {
    if (options.paused || !live || !ready || !visible) {
      let status: StreamStatus = 'connecting'
      if (!live) status = 'history'
      if (options.paused || !visible) status = 'paused'
      setActivity((previous) => ({
        scope,
        status,
        pulses: [],
        destinations: previous?.scope === scope ? previous.destinations : [],
        pendingInternational:
          previous?.scope === scope ? previous.pendingInternational : [],
      }))
      setSyncActivity((previous) =>
        previous?.scope === scope
          ? { ...previous, stale: true, pulses: [] }
          : previous
      )
      return
    }
    let stopped = false
    let active: AbortController | undefined
    let retryTimer: ReturnType<typeof setTimeout> | undefined
    let retryDelay = 1000
    let needsBaseline =
      checkpoint.current?.scope === scope || cachedBeforeMount()
    if (checkpoint.current?.scope !== scope) {
      checkpoint.current = {
        scope,
        cursor: latestSnapshot()?.cursor ?? '',
        seen: new Set([latestSnapshot()?.cursor ?? '']),
        pendingInternational: [],
        destinations: [],
        refreshingInternational: false,
      }
    }
    const current = checkpoint.current
    let cursor = current.cursor
    const seen = current.seen
    const publishStatus = (status: StreamStatus) =>
      setActivity((previous) => ({
        scope,
        status,
        pulses:
          status === 'live' && previous?.scope === scope ? previous.pulses : [],
        pendingInternational: current.pendingInternational,
        destinations: current.destinations,
      }))
    const connect = async () => {
      if (stopped || active || document.hidden) return
      const connection = new AbortController()
      active = connection
      let connectedAt: number | undefined
      publishStatus('connecting')
      setSyncActivity((previous) =>
        previous?.scope === scope
          ? { ...previous, stale: true, pulses: [] }
          : previous
      )
      // Every connection establishes a baseline; replayed heartbeats after a
      // pause or reconnect must not masquerade as new synchronization work.
      let previousSync: RequestOriginSyncSnapshot | undefined
      try {
        // Deliberate pauses and server resets need a fresh baseline. Ordinary
        // transport reconnects retain the cursor and batch deduplication.
        if (needsBaseline) {
          const result = await reload()
          if (stopped || connection.signal.aborted || document.hidden) return
          if (result.isError) throw result.error
          if (!result.data || (!result.data.geoip_available && !isAdmin)) {
            throw new Error('Request origin snapshot unavailable')
          }
          cursor = result.data.cursor
          current.cursor = cursor
          seen.clear()
          seen.add(cursor)
        }
        needsBaseline = false
        // Omit the end so this connection follows newly arriving requests.
        connectedAt = Date.now()
        await streamRequestOrigins(
          {
            start_timestamp: params.start_timestamp,
            username: params.username,
          },
          isAdmin,
          cursor,
          connection.signal,
          (event) => {
            if (stopped || connection.signal.aborted || document.hidden) return
            if (event.event === 'reset') {
              needsBaseline = true
              connection.abort()
              return
            }
            if (event.event === 'ready') {
              publishStatus('live')
              return
            }
            if (event.event === 'sync') {
              if (!isAdmin) return
              let snapshot: unknown
              try {
                snapshot = JSON.parse(event.data)
              } catch {
                return
              }
              if (!isRequestOriginSyncSnapshot(snapshot)) return
              if (
                previousSync &&
                snapshot.emitted_at < previousSync.emitted_at
              ) {
                return
              }
              const receivedAt = Date.now()
              const additions: RequestOriginSyncPulse[] = []
              const samePrimary =
                previousSync?.primary_node_id === snapshot.primary_node_id
              const previousNodes = new Map(
                (samePrimary ? (previousSync?.nodes ?? []) : []).map((node) => [
                  node.node_id,
                  node,
                ])
              )
              for (const node of snapshot.nodes) {
                const previous = previousNodes.get(node.node_id)
                if (
                  !previous ||
                  previous.started_at !== node.started_at ||
                  snapshot.emitted_at - node.last_seen_at >
                    node.stale_after_seconds
                ) {
                  continue
                }
                for (const kind of ['config', 'logs', 'traces'] as const) {
                  const lane = node.progress[kind]
                  const previousLane = previous.progress[kind]
                  // Legacy nodes only prove nonempty log/trace batches. A
                  // successful config poll does not prove configuration changed.
                  let transferredAt = lane.last_transfer_at_ms
                  let previousTransferAt = previousLane.last_transfer_at_ms
                  if (transferredAt === undefined) {
                    if (kind === 'config' || lane.last_ack_count === 0) continue
                    transferredAt = lane.last_success_at * 1000
                    previousTransferAt = previousLane.last_success_at * 1000
                  }
                  const age = Math.max(
                    0,
                    snapshot.emitted_at * 1000 - transferredAt
                  )
                  if (
                    lane.error_code ||
                    lane.last_failure_at * 1000 > transferredAt ||
                    snapshot.emitted_at -
                      (lane.updated_at ?? node.progress.updated_at) >
                      node.stale_after_seconds ||
                    transferredAt <= (previousTransferAt ?? 0) ||
                    transferredAt > (snapshot.emitted_at + 1) * 1000 ||
                    age >= 15_000
                  ) {
                    continue
                  }
                  additions.push({
                    pulse_id: `${snapshot.primary_node_id}:${node.node_id}:${node.started_at}:${kind}:${transferredAt}`,
                    node_id: node.node_id,
                    kind,
                    started_at: receivedAt - age,
                    expires_at: receivedAt - age + 15_000,
                    animation_delay_ms: -age,
                    ack_count: lane.last_ack_count,
                    completed_at: transferredAt / 1000,
                  })
                }
              }
              previousSync = snapshot
              const confirmed = snapshot
              setSyncActivity((previous) => ({
                scope,
                snapshot: confirmed,
                received_at: receivedAt,
                stale: false,
                pulses: [
                  ...(samePrimary && previous?.scope === scope
                    ? previous.pulses.filter((pulse) => {
                        const node = confirmed.nodes.find(
                          (entry) => entry.node_id === pulse.node_id
                        )
                        return (
                          pulse.expires_at > receivedAt &&
                          node &&
                          previousNodes.get(node.node_id)?.started_at ===
                            node.started_at &&
                          confirmed.emitted_at - node.last_seen_at <=
                            node.stale_after_seconds &&
                          confirmed.emitted_at -
                            (node.progress[pulse.kind].updated_at ??
                              node.progress.updated_at) <=
                            node.stale_after_seconds &&
                          !node.progress[pulse.kind].error_code &&
                          node.progress[pulse.kind].last_failure_at <=
                            pulse.completed_at
                        )
                      })
                    : []),
                  ...additions,
                ].slice(-144),
              }))
              return
            }
            if (event.event !== 'origins') return
            const batch = JSON.parse(event.data) as {
              cursor?: string
              points?: unknown[]
              destinations?: unknown[]
              routes?: unknown[]
              emitted_at?: number
            }
            if (
              typeof batch.cursor !== 'string' ||
              !batch.cursor ||
              !Array.isArray(batch.points) ||
              !batch.points.every(isRequestOriginPoint) ||
              (batch.destinations !== undefined &&
                (!Array.isArray(batch.destinations) ||
                  !batch.destinations.every(isRequestOriginDestination))) ||
              (batch.routes !== undefined &&
                (!Array.isArray(batch.routes) ||
                  !batch.routes.every(isRequestOriginRoute)))
            ) {
              needsBaseline = true
              connection.abort()
              return
            }
            if (seen.has(batch.cursor)) return
            seen.add(batch.cursor)
            while (seen.size > 1000) {
              const oldest = seen.values().next()
              if (oldest.done) break
              seen.delete(oldest.value)
            }
            cursor = batch.cursor
            current.cursor = cursor
            const receivedAt = Date.now()
            const emittedAt = Number.isFinite(batch.emitted_at)
              ? Number(batch.emitted_at)
              : receivedAt / 1000
            const freshAfter = emittedAt - 10
            const pulses: Omit<RequestOriginPulse, 'lane'>[] = []
            const appendRequestPulses = (
              pulse: Omit<RequestOriginPulse, 'lane'>
            ) => {
              for (let index = 0; index < Math.min(pulse.count, 60); index++) {
                if (pulses.length === 60) pulses.shift()
                pulses.push({
                  ...pulse,
                  count: 1,
                  pulse_id: `${pulse.pulse_id}:${index}`,
                })
              }
            }
            const snapshot = latestSnapshot()
            const confirmedDestinations = new Map(
              (snapshot?.destinations ?? []).map((destination) => [
                destination.destination_id,
                destination.last_seen,
              ])
            )
            current.destinations = [
              ...new Map(
                [
                  ...current.destinations.filter(
                    (destination) =>
                      destination.last_seen >= (snapshot?.sample_start ?? 0) &&
                      destination.last_seen >
                        (confirmedDestinations.get(
                          destination.destination_id
                        ) ?? 0)
                  ),
                  ...(batch.destinations ?? []),
                ].map((destination) => [
                  destination.destination_id,
                  destination,
                ])
              ).values(),
            ].slice(-500)
            const destinations = new Map(
              [
                ...(snapshot?.destinations ?? []),
                ...(batch.destinations ?? []),
              ].map((destination) => [destination.destination_id, destination])
            )
            const sourcePoints = new Map(
              [...(snapshot?.points ?? []), ...batch.points].map((point) => [
                point.location_id,
                point,
              ])
            )
            const routedSources = new Set<string>()
            for (const route of batch.routes ?? []) {
              const source = sourcePoints.get(route.source_location_id)
              const destination = destinations.get(route.destination_id)
              if (!source || !destination) continue
              routedSources.add(source.location_id)
              if (route.last_seen < freshAfter) continue
              const key = JSON.stringify([
                batch.cursor,
                route.source_location_id,
                route.destination_id,
                route.node_id ?? '',
              ])
              appendRequestPulses({
                ...source,
                count: route.count,
                last_seen: route.last_seen,
                pulse_id: key,
                started_at: receivedAt,
                expires_at: receivedAt + 3000,
                destination,
                node_id: route.node_id,
              })
            }
            for (const point of batch.points) {
              if (point.last_seen < freshAfter) continue
              const key = `${batch.cursor}:${point.location_id}`
              if (!routedSources.has(point.location_id)) {
                appendRequestPulses({
                  ...point,
                  pulse_id: key,
                  started_at: receivedAt,
                  expires_at: receivedAt + 3000,
                })
              }
            }
            const confirmed = new Map(
              requestActivityLocations(snapshot).map((point) => [
                point.location_id,
                point.last_seen,
              ])
            )
            const pending = new Map(
              current.pendingInternational
                .filter(
                  (point) =>
                    point.last_seen >= (snapshot?.sample_start ?? 0) &&
                    point.last_seen > (confirmed.get(point.location_id) ?? 0)
                )
                .map((point) => [point.location_id, point])
            )
            const hadPending = pending.size > 0
            for (const point of requestActivityLocations({
              points: batch.points,
              destinations: batch.destinations,
            })) {
              if (
                !isDomesticRequestOrigin(point) &&
                point.last_seen >= (snapshot?.sample_start ?? 0) &&
                point.last_seen > (confirmed.get(point.location_id) ?? 0)
              ) {
                pending.set(point.location_id, point)
              }
            }
            current.pendingInternational = [...pending.values()].slice(-100)
            setActivity((previous) => {
              const activePulses =
                previous?.scope === scope
                  ? previous.pulses.filter(
                      (pulse) => pulse.expires_at > receivedAt
                    )
                  : []
              const occupied = new Map<string, Set<number>>()
              for (const pulse of activePulses) {
                const path = JSON.stringify([
                  pulse.location_id,
                  pulse.destination?.host.trim().toLowerCase() ?? null,
                  pulse.node_id ?? null,
                ])
                const lanes = occupied.get(path) ?? new Set<number>()
                lanes.add(pulse.lane)
                occupied.set(path, lanes)
              }
              const additions = pulses.map((pulse) => {
                const path = JSON.stringify([
                  pulse.location_id,
                  pulse.destination?.host.trim().toLowerCase() ?? null,
                  pulse.node_id ?? null,
                ])
                const lanes = occupied.get(path) ?? new Set<number>()
                let lane = 0
                while (lanes.has(lane)) lane++
                lanes.add(lane)
                occupied.set(path, lanes)
                return { ...pulse, lane }
              })
              return {
                scope,
                status: 'live',
                pendingInternational: current.pendingInternational,
                destinations: current.destinations,
                pulses: [...activePulses, ...additions].slice(-60),
              }
            })
            if (
              !hadPending &&
              pending.size > 0 &&
              requestActivityLocations(snapshot).every(
                isDomesticRequestOrigin
              ) &&
              !current.refreshingInternational
            ) {
              const refresh = reloadInternational()
              if (refresh) {
                current.refreshingInternational = true
                void refresh.finally(() => {
                  current.refreshingInternational = false
                })
              }
            }
          }
        )
      } catch (error) {
        if (
          isAxiosError(error) &&
          [401, 403].includes(error.response?.status ?? 0)
        ) {
          stopped = true
          publishStatus('paused')
          return
        }
      } finally {
        active = undefined
        if (!stopped) publishStatus('reconnecting')
      }
      if (stopped || document.hidden) return
      // A ready event alone is not a healthy connection: a proxy may accept
      // headers and immediately close the body repeatedly.
      if (connectedAt != null && Date.now() - connectedAt >= 30_000) {
        retryDelay = 1000
      }
      retryTimer = setTimeout(() => void connect(), retryDelay)
      retryDelay = Math.min(retryDelay * 2, 10_000)
    }
    void connect()
    return () => {
      stopped = true
      active?.abort()
      clearTimeout(retryTimer)
    }
  }, [scope, ready, options.paused, live, isAdmin, params, visible])

  let status: StreamStatus =
    activity?.scope === scope ? activity.status : 'connecting'
  if (!live) status = 'history'
  if (options.paused || !visible) status = 'paused'
  const currentSync =
    isAdmin && syncActivity?.scope === scope ? syncActivity : undefined
  let syncStatus: 'live' | 'stale' | 'paused' | 'history' | 'connecting' =
    'connecting'
  if (currentSync) {
    syncStatus =
      currentSync.stale || status === 'reconnecting' ? 'stale' : 'live'
  }
  if (status === 'connecting') syncStatus = 'connecting'
  if (!live) syncStatus = 'history'
  if (options.paused || !visible) syncStatus = 'paused'
  return {
    query,
    status,
    pulses:
      query.data?.geoip_available &&
      live &&
      visible &&
      !options.paused &&
      activity?.scope === scope
        ? activity.pulses
        : [],
    params,
    isAdmin,
    live,
    hasInternationalActivity,
    destinations,
    syncNodes: currentSync?.snapshot.nodes ?? [],
    syncPrimaryNodeId: currentSync?.snapshot.primary_node_id ?? '',
    syncEmittedAt: currentSync?.snapshot.emitted_at ?? 0,
    syncStatus,
    syncPulses: syncStatus === 'live' ? (currentSync?.pulses ?? []) : [],
  }
}
