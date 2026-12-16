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
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { act, cleanup, renderHook, waitFor } from '@testing-library/react'
import type { ReactNode } from 'react'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'
import { useAuthStore } from '@/stores/auth-store'

import type {
  RequestOriginDestination,
  RequestOriginPoint,
  RequestOriginRoute,
  RequestOriginsSnapshot,
  RequestOriginsParams,
  RequestOriginSyncSnapshot,
} from '../../lib/request-origins-api'
import { useRequestOrigins } from '../use-request-origins'

const now = Date.parse('2026-11-30T10:00:00Z')
const encoder = new TextEncoder()
let client: QueryClient
let hidden = false

function point(
  location_id: string,
  last_seen = Math.floor(Date.now() / 1000)
): RequestOriginPoint {
  return {
    location_id,
    country_code: 'CN',
    country: 'China',
    region: 'Beijing',
    city: 'Beijing',
    latitude: 39.9,
    longitude: 116.4,
    count: 1,
    last_seen,
  }
}

function routedRequests(
  count: number,
  host = 'api.example.com',
  destinationId = 'home'
) {
  const source = { ...point('shared-source'), count }
  const destination: RequestOriginDestination = {
    destination_id: destinationId,
    host,
    display_name: 'Home',
    status: 'unmapped',
    location_source: 'dns',
    count,
    last_seen: source.last_seen,
  }
  return {
    points: [source],
    extra: {
      destinations: [destination],
      routes: [
        {
          source_location_id: source.location_id,
          destination_id: destination.destination_id,
          count,
          last_seen: source.last_seen,
        },
      ],
    },
  }
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['Date'] })
  vi.setSystemTime(now)
  hidden = false
  vi.spyOn(document, 'hidden', 'get').mockImplementation(() => hidden)
  useAuthStore.getState().auth.setUser({ id: 7, username: 'admin', role: 10 })
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
})

afterEach(() => {
  cleanup()
  client.clear()
  useAuthStore.getState().auth.reset()
  vi.useRealTimers()
  vi.restoreAllMocks()
})

async function liveOrigins(
  snapshotCursor = 'snapshot-1',
  params?: RequestOriginsParams
) {
  let snapshot: RequestOriginsSnapshot = {
    points: [point('historical', now / 1000 - 60)],
    destinations: [],
    total: 10,
    located: 10,
    unmapped: 0,
    private: 0,
    invalid: 0,
    truncated: false,
    sample_start: now / 1000 - 3600,
    cursor: snapshotCursor,
    geoip_available: true,
    geoip_updated_at: now / 1000,
  }
  const streams: {
    controller: ReadableStreamDefaultController<Uint8Array>
    signal: AbortSignal
    cursor: string
  }[] = []
  const get = vi.spyOn(api, 'get').mockImplementation(async (url, config) => {
    if (String(url).endsWith('/stream')) {
      const signal = config?.signal as AbortSignal
      return {
        data: new ReadableStream<Uint8Array>({
          start(controller) {
            streams.push({
              controller,
              signal,
              cursor: String((config?.params as { cursor?: string })?.cursor),
            })
            signal.addEventListener(
              'abort',
              () => {
                try {
                  controller.close()
                } catch {
                  /* An errored stream is already closed. */
                }
              },
              { once: true }
            )
            controller.enqueue(encoder.encode('event: ready\ndata: {}\n\n'))
          },
        }),
      }
    }
    return { data: { success: true, data: snapshot } }
  })
  function Wrapper(props: { children: ReactNode }) {
    return (
      <QueryClientProvider client={client}>
        {props.children}
      </QueryClientProvider>
    )
  }
  const hook = renderHook(
    ({ paused }) => useRequestOrigins({ hours: 24, paused, params }),
    { initialProps: { paused: false }, wrapper: Wrapper }
  )
  const history = params && params.end_timestamp < now / 1000 - 90
  await waitFor(() =>
    expect(hook.result.current.status).toBe(history ? 'history' : 'live')
  )
  return {
    ...hook,
    streams,
    get,
    baseline: (cursor: string) => {
      snapshot = { ...snapshot, cursor }
    },
    emitSync: async (data: RequestOriginSyncSnapshot) => {
      await act(async () => {
        streams
          .at(-1)
          ?.controller.enqueue(
            encoder.encode(`event: sync\ndata: ${JSON.stringify(data)}\n\n`)
          )
      })
    },
    emit: async (
      cursor: string,
      points: RequestOriginPoint[],
      extra?: {
        emitted_at?: number
        destinations?: RequestOriginDestination[]
        routes?: RequestOriginRoute[]
      }
    ) => {
      await act(async () => {
        streams
          .at(-1)
          ?.controller.enqueue(
            encoder.encode(
              `event: origins\ndata: ${JSON.stringify({ cursor, points, emitted_at: Math.floor(Date.now() / 1000), ...extra })}\n\n`
            )
          )
      })
    },
  }
}

function syncSnapshot(seconds: number): RequestOriginSyncSnapshot {
  const lane = {
    active: false,
    updated_at: seconds,
    last_started_at_ms: seconds * 1000 - 200,
    last_transfer_at_ms: seconds * 1000,
    last_success_at: seconds,
    last_failure_at: 0,
    duration_ms: 200,
    last_ack_count: 8,
    pending_count: 10,
  }
  return {
    primary_node_id: 'ran-110',
    emitted_at: seconds,
    nodes: [
      {
        node_id: 'ran-us2',
        started_at: now / 1000 - 100,
        last_seen_at: seconds,
        stale_after_seconds: 90,
        progress: {
          updated_at: seconds,
          config: { ...lane, last_ack_count: 0 },
          logs: { ...lane },
          traces: { ...lane },
        },
      },
    ],
  }
}

test('sync baseline stays still and only newly confirmed batches animate once without changing request totals', async () => {
  const view = await liveOrigins()
  await view.emitSync(syncSnapshot(now / 1000))
  expect(view.result.current.syncPulses).toEqual([])
  vi.setSystemTime(now + 5000)
  const next = syncSnapshot(now / 1000 + 5)
  await view.emitSync(next)
  expect(view.result.current.syncPulses.map((pulse) => pulse.kind)).toEqual([
    'config',
    'logs',
    'traces',
  ])
  await view.emitSync(next)
  expect(view.result.current.syncPulses).toHaveLength(3)
  expect(view.result.current.pulses).toEqual([])
  expect(view.result.current.query.data?.total).toBe(10)
  expect(view.result.current.syncNodes[0].progress.logs.pending_count).toBe(10)
})

test('failed, stale and empty sync acknowledgements never create transfer pulses', async () => {
  const view = await liveOrigins()
  await view.emitSync(syncSnapshot(now / 1000))
  vi.setSystemTime(now + 5000)
  const next = syncSnapshot(now / 1000 + 5)
  next.nodes[0].progress.config.error_code = 'sync_failed'
  next.nodes[0].progress.logs.last_ack_count = 0
  next.nodes[0].progress.logs.last_transfer_at_ms = now
  next.nodes[0].progress.traces.last_success_at = now / 1000 - 30
  next.nodes[0].progress.traces.last_transfer_at_ms = now - 30_000
  await view.emitSync(next)
  expect(view.result.current.syncPulses).toEqual([])
  const stale = syncSnapshot(now / 1000 + 10)
  stale.nodes[0].last_seen_at = now / 1000 - 100
  await view.emitSync(stale)
  expect(view.result.current.syncPulses).toEqual([])
  expect(view.result.current.syncNodes[0].last_seen_at).toBe(now / 1000 - 100)
  const oldReport = syncSnapshot(now / 1000 + 15)
  for (const kind of ['config', 'logs', 'traces'] as const) {
    oldReport.nodes[0].progress[kind].updated_at = now / 1000 - 100
  }
  await view.emitSync(oldReport)
  expect(view.result.current.syncPulses).toEqual([])
})

test('sync pulses expire, telemetry becomes stale, and pausing suppresses new activity', async () => {
  const view = await liveOrigins()
  await view.emitSync(syncSnapshot(now / 1000))
  vi.useFakeTimers()
  await act(async () => vi.advanceTimersByTimeAsync(5000))
  await view.emitSync(syncSnapshot(now / 1000 + 5))
  expect(view.result.current.syncPulses).toHaveLength(3)
  await act(async () => vi.advanceTimersByTimeAsync(10_000))
  const heartbeat = syncSnapshot(now / 1000 + 5)
  heartbeat.emitted_at = now / 1000 + 15
  await view.emitSync(heartbeat)
  await act(async () => vi.advanceTimersByTimeAsync(5001))
  expect(view.result.current.syncPulses).toEqual([])
  expect(view.result.current.syncStatus).toBe('live')
  await act(async () => vi.advanceTimersByTimeAsync(10_000))
  expect(view.result.current.syncStatus).toBe('stale')
  await act(async () => view.rerender({ paused: true }))
  expect(view.result.current.syncStatus).toBe('paused')
  expect(view.result.current.syncPulses).toEqual([])
})

test('independent transfers in one heartbeat keep their actual phases while idle checks remain still', async () => {
  const view = await liveOrigins()
  const baseline = syncSnapshot(now / 1000)
  baseline.nodes[0].progress.config.last_transfer_at_ms = 0
  await view.emitSync(baseline)
  vi.setSystemTime(now + 12_000)
  const next = syncSnapshot(now / 1000 + 12)
  next.nodes[0].progress.config.last_transfer_at_ms = 0
  next.nodes[0].progress.logs.last_transfer_at_ms = now + 4000
  next.nodes[0].progress.traces.last_transfer_at_ms = now + 6500
  // A subsequent idle check may clear last_ack_count without erasing the transfer.
  next.nodes[0].progress.logs.last_ack_count = 0
  await view.emitSync(next)
  expect(view.result.current.syncPulses).toMatchObject([
    {
      kind: 'logs',
      started_at: now + 4000,
      animation_delay_ms: -8000,
      expires_at: now + 19_000,
    },
    {
      kind: 'traces',
      started_at: now + 6500,
      animation_delay_ms: -5500,
      expires_at: now + 21_500,
    },
  ])
  await view.emitSync(next)
  expect(view.result.current.syncPulses).toHaveLength(2)
  vi.setSystemTime(now + 30_000)
  next.emitted_at += 18
  // Newly reported transfers older than the activity window are not replayed.
  next.nodes[0].progress.logs.last_transfer_at_ms = now + 13_000
  next.nodes[0].progress.traces.last_transfer_at_ms = now + 14_000
  for (const kind of ['config', 'logs', 'traces'] as const) {
    next.nodes[0].progress[kind].updated_at = next.emitted_at
    next.nodes[0].progress[kind].last_success_at = next.emitted_at
  }
  await view.emitSync(next)
  expect(view.result.current.syncPulses).toEqual([])
})

test('legacy nodes animate acknowledged log batches but never configuration checks', async () => {
  const view = await liveOrigins()
  const baseline = syncSnapshot(now / 1000)
  const next = syncSnapshot(now / 1000 + 5)
  for (const snapshot of [baseline, next]) {
    for (const kind of ['config', 'logs', 'traces'] as const) {
      delete snapshot.nodes[0].progress[kind].updated_at
      delete snapshot.nodes[0].progress[kind].last_started_at_ms
      delete snapshot.nodes[0].progress[kind].last_transfer_at_ms
    }
  }
  await view.emitSync(baseline)
  vi.setSystemTime(now + 5000)
  next.nodes[0].progress.traces.last_ack_count = 0
  await view.emitSync(next)
  expect(view.result.current.syncPulses.map((pulse) => pulse.kind)).toEqual([
    'logs',
  ])
})

test('member streams ignore global sync data without interrupting their request updates', async () => {
  useAuthStore.getState().auth.setUser({ id: 7, username: 'member', role: 1 })
  const view = await liveOrigins()
  await view.emitSync(syncSnapshot(now / 1000))
  expect(view.result.current.syncNodes).toEqual([])
  await view.emit('member-request', [point('member-origin')])
  expect(view.result.current.pulses).toHaveLength(1)
  expect(view.result.current.syncPulses).toEqual([])
})

test('malformed sync and older envelopes cannot overwrite confirmed telemetry or stop the request stream', async () => {
  const view = await liveOrigins()
  await view.emitSync(syncSnapshot(now / 1000))
  const malformed = syncSnapshot(now / 1000 + 1)
  malformed.nodes[0].progress.logs.pending_count = -1
  await view.emitSync(malformed)
  await view.emitSync(syncSnapshot(now / 1000 - 1))
  expect(view.result.current.syncEmittedAt).toBe(now / 1000)
  await view.emit('after-malformed-sync', [point('request-origin')])
  expect(view.result.current.pulses).toHaveLength(1)
  expect(view.result.current.status).toBe('live')
})

test('accepts confirmed throughput and local initialization without animating local work, and rejects invalid counters', async () => {
  const view = await liveOrigins()
  const snapshot = syncSnapshot(now / 1000)
  snapshot.nodes[0].progress.traces = {
    ...snapshot.nodes[0].progress.traces,
    acknowledged_count: 800,
    rate_per_second: 20.5,
    bytes_per_second: 24000,
    rate_window_seconds: 60,
  }
  snapshot.nodes[0].progress.daily_quota = {
    updated_at: now / 1000,
    ready: false,
    processed_count: 750,
    remaining_count: 250,
    total_count: 1000,
    pending_sync_count: 3,
  }
  await view.emitSync(snapshot)
  expect(view.result.current.syncNodes[0].progress).toEqual(
    snapshot.nodes[0].progress
  )
  const localUpdate = structuredClone(snapshot)
  localUpdate.emitted_at += 1
  localUpdate.nodes[0].progress.daily_quota = {
    ...snapshot.nodes[0].progress.daily_quota,
    updated_at: now / 1000 + 1,
    processed_count: 900,
    remaining_count: 100,
  }
  await view.emitSync(localUpdate)
  expect(view.result.current.syncPulses).toEqual([])
  expect(
    view.result.current.syncNodes[0].progress.daily_quota?.processed_count
  ).toBe(900)
  const malformedRate = structuredClone(localUpdate)
  malformedRate.emitted_at += 1
  malformedRate.nodes[0].progress.traces.rate_per_second = -1
  await view.emitSync(malformedRate)
  const malformedCount = structuredClone(localUpdate)
  malformedCount.emitted_at += 2
  malformedCount.nodes[0].progress.daily_quota = {
    updated_at: now / 1000 + 3,
    ready: false,
    processed_count: -1,
  }
  await view.emitSync(malformedCount)
  expect(view.result.current.syncEmittedAt).toBe(now / 1000 + 1)
  expect(
    view.result.current.syncNodes[0].progress.daily_quota?.processed_count
  ).toBe(900)
})

test('resuming a paused map establishes a new sync baseline and a restarted node does not replay acknowledgements', async () => {
  const view = await liveOrigins()
  await view.emitSync(syncSnapshot(now / 1000))
  await act(async () => view.rerender({ paused: true }))
  vi.setSystemTime(now + 5000)
  await act(async () => view.rerender({ paused: false }))
  await waitFor(() => expect(view.streams).toHaveLength(2))
  await view.emitSync(syncSnapshot(now / 1000 + 5))
  expect(view.result.current.syncPulses).toEqual([])
  const restarted = syncSnapshot(now / 1000 + 10)
  restarted.nodes[0].started_at = now / 1000 + 6
  await view.emitSync(restarted)
  expect(view.result.current.syncPulses).toEqual([])
})

test('historical totals stay visible while live pulses expire independently under continuous traffic', async () => {
  const view = await liveOrigins()
  expect(view.result.current.pulses).toEqual([])
  expect(view.result.current.query.data?.total).toBe(10)
  vi.useFakeTimers()
  await view.emit('first', [point('first')])
  await act(async () => vi.advanceTimersByTimeAsync(2000))
  await view.emit('second', [point('second')])
  await act(async () => vi.advanceTimersByTimeAsync(1001))
  expect(view.result.current.pulses.map((pulse) => pulse.location_id)).toEqual([
    'second',
  ])
  expect(view.result.current.pulses[0]).toMatchObject({
    started_at: now + 2000,
    expires_at: now + 5000,
  })
  expect(view.result.current.query.data?.total).toBe(10)
  await act(async () => vi.advanceTimersByTimeAsync(2000))
  expect(view.result.current.pulses).toEqual([])
})

test('a remount replaces a cached snapshot cursor without adding a fetch to the first mount', async () => {
  const first = await liveOrigins('cached-snapshot')
  expect(
    first.get.mock.calls.filter(([url]) => !String(url).endsWith('/stream'))
  ).toHaveLength(1)
  await act(async () => first.unmount())
  first.get.mockClear()
  vi.setSystemTime(now + 500)

  const remount = await liveOrigins('fresh-remount-snapshot')
  expect(remount.streams[0].cursor).toBe('fresh-remount-snapshot')
  expect(
    remount.get.mock.calls.filter(([url]) => !String(url).endsWith('/stream'))
  ).toHaveLength(1)
  expect(remount.result.current.pulses).toEqual([])
})

test('repeated batches do not animate twice but distinct batches in the same second do', async () => {
  const view = await liveOrigins()
  const current = point('same-source')
  await view.emit('batch-1', [current])
  await view.emit('batch-1', [current])
  expect(view.result.current.pulses).toHaveLength(1)
  await view.emit('batch-2', [current])
  expect(view.result.current.pulses).toHaveLength(2)
  expect(
    new Set(view.result.current.pulses.map((pulse) => pulse.pulse_id)).size
  ).toBe(2)
})

test('old records in a newly received batch do not pretend to be live traffic', async () => {
  const view = await liveOrigins()
  await view.emit('late-backlog', [point('old', now / 1000 - 30)])
  expect(view.result.current.pulses).toEqual([])
  await view.emit('fresh', [point('current')])
  expect(view.result.current.pulses.map((pulse) => pulse.location_id)).toEqual([
    'current',
  ])
})

test('server timestamps determine freshness even when the browser clock differs', async () => {
  const view = await liveOrigins()
  const serverNow = now / 1000 - 7200
  await view.emit(
    'server-batch',
    [point('server-fresh', serverNow), point('server-stale', serverNow - 30)],
    { emitted_at: serverNow }
  )
  expect(view.result.current.pulses.map((pulse) => pulse.location_id)).toEqual([
    'server-fresh',
  ])
  expect(view.result.current.pulses[0]).toMatchObject({
    started_at: now,
    expires_at: now + 3000,
  })
})

test('an unlocated Host retains its route identity so configured map coordinates can be used', async () => {
  const view = await liveOrigins()
  const source = point('manual-source')
  const destination: RequestOriginDestination = {
    destination_id: 'manual-host',
    host: 'manual.example.com',
    display_name: 'Manual host',
    status: 'unmapped',
    location_source: 'dns',
    count: 1,
    last_seen: source.last_seen,
  }
  await view.emit('manual-route', [source], {
    destinations: [destination],
    routes: [
      {
        source_location_id: source.location_id,
        destination_id: destination.destination_id,
        count: 1,
        last_seen: source.last_seen,
      },
    ],
  })
  expect(view.result.current.pulses).toHaveLength(1)
  expect(view.result.current.pulses[0].destination).toEqual(destination)
})

test('pause clears pulses and resume connects using a fresh snapshot rather than the previous cursor', async () => {
  const view = await liveOrigins()
  await view.emit('before-pause', [point('first')])
  await act(async () => view.rerender({ paused: true }))
  expect(view.result.current.pulses).toEqual([])
  expect(view.streams[0].signal.aborted).toBe(true)
  view.baseline('after-pause-snapshot')
  await act(async () => view.rerender({ paused: false }))
  await waitFor(() => expect(view.streams).toHaveLength(2))
  expect(view.streams[1].cursor).toBe('after-pause-snapshot')
  expect(view.result.current.pulses).toEqual([])
})

test('a hidden tab clears activity and resumes with a fresh cursor instead of replaying its backlog', async () => {
  const view = await liveOrigins()
  await view.emit('before-hidden', [point('first')])
  await act(async () => {
    hidden = true
    document.dispatchEvent(new Event('visibilitychange'))
  })
  expect(view.result.current.pulses).toEqual([])
  view.baseline('visible-snapshot')
  await act(async () => {
    hidden = false
    document.dispatchEvent(new Event('visibilitychange'))
  })
  await waitFor(() => expect(view.streams).toHaveLength(2))
  expect(view.streams[1].cursor).toBe('visible-snapshot')
})

test.each(['error', 'eof'])(
  'a stream %s clears pulses and resumes the last confirmed cursor without reloading totals',
  async (reason) => {
    const view = await liveOrigins()
    vi.useFakeTimers()
    await view.emit('before-disconnect', [point('first')])
    await act(async () => {
      if (reason === 'error') {
        view.streams[0].controller.error(new Error('offline'))
      } else {
        view.streams[0].controller.close()
      }
    })
    expect(view.result.current.status).toBe('reconnecting')
    expect(view.result.current.pulses).toEqual([])
    view.baseline('reconnected-snapshot')
    await act(async () => vi.advanceTimersByTimeAsync(1000))
    expect(view.streams).toHaveLength(2)
    expect(view.streams[1].cursor).toBe('before-disconnect')
    expect(
      view.get.mock.calls.filter(([url]) => !String(url).endsWith('/stream'))
    ).toHaveLength(1)
    await view.emit('before-disconnect', [point('first')])
    expect(view.result.current.pulses).toEqual([])
    await view.emit('after-disconnect', [point('second')])
    expect(
      view.result.current.pulses.map((pulse) => pulse.location_id)
    ).toEqual(['second'])
  }
)

test('server reset reloads the snapshot before starting a new baseline', async () => {
  const view = await liveOrigins()
  vi.useFakeTimers()
  await view.emit('before-reset', [point('first')])
  view.baseline('reset-snapshot')
  await act(async () =>
    view.streams[0].controller.enqueue(
      encoder.encode('event: reset\ndata: {}\n\n')
    )
  )
  expect(view.result.current.pulses).toEqual([])
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  expect(view.streams[1].cursor).toBe('reset-snapshot')
  expect(
    view.get.mock.calls.filter(([url]) => !String(url).endsWith('/stream'))
  ).toHaveLength(2)
})

test('healthy heartbeats and totals refresh keep one stream beyond ninety seconds; only inactivity reconnects it', async () => {
  const view = await liveOrigins()
  vi.useFakeTimers()
  view.baseline('refreshed-total-snapshot')
  await act(async () => view.result.current.query.refetch())
  for (const cursor of ['heartbeat-1', 'heartbeat-2', 'heartbeat-3']) {
    await act(async () => vi.advanceTimersByTimeAsync(30_000))
    await view.emit(cursor, [])
  }
  expect(view.streams).toHaveLength(1)
  expect(view.streams[0].signal.aborted).toBe(false)
  expect(view.result.current.query.data?.cursor).toBe(
    'refreshed-total-snapshot'
  )
  expect(
    view.get.mock.calls.find(([url]) => String(url).endsWith('/stream'))?.[1]
      ?.timeout
  ).toBe(0)
  await act(async () => vi.advanceTimersByTimeAsync(76_000))
  expect(view.streams[0].signal.aborted).toBe(true)
  expect(view.streams).toHaveLength(2)
  expect(view.streams[1].cursor).toBe('heartbeat-3')
})

test('ready followed by immediate EOF backs off instead of restarting every second', async () => {
  const view = await liveOrigins()
  vi.useFakeTimers()
  await act(async () => view.streams[0].controller.close())
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  expect(view.streams).toHaveLength(2)
  await act(async () => view.streams[1].controller.close())
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  expect(view.streams).toHaveLength(2)
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  expect(view.streams).toHaveLength(3)
  expect(
    view.get.mock.calls.filter(([url]) => !String(url).endsWith('/stream'))
  ).toHaveLength(1)
})

test('historical ranges load a static snapshot without opening a live stream', async () => {
  const view = await liveOrigins('history', {
    start_timestamp: now / 1000 - 7200,
    end_timestamp: now / 1000 - 3600,
  })
  await waitFor(() =>
    expect(view.result.current.query.data?.cursor).toBe('history')
  )
  expect(view.streams).toHaveLength(0)
  expect(view.result.current.status).toBe('history')
  expect(view.result.current.pulses).toEqual([])
})

test('GeoIP becoming unavailable removes request pulses while administrator sync stays connected', async () => {
  const view = await liveOrigins()
  await view.emit('active', [point('first')])
  await act(async () => {
    client.setQueriesData<RequestOriginsSnapshot>(
      { queryKey: ['dashboard', 'request-origins'] },
      (previous) => previous && { ...previous, geoip_available: false }
    )
  })
  await waitFor(() =>
    expect(view.result.current.query.data?.geoip_available).toBe(false)
  )
  expect(view.result.current.pulses).toEqual([])
  expect(view.streams[0].signal.aborted).toBe(false)
  await view.emitSync(syncSnapshot(now / 1000))
  vi.setSystemTime(now + 5000)
  await view.emitSync(syncSnapshot(now / 1000 + 5))
  expect(view.result.current.syncPulses).toHaveLength(3)
})

test('live animation is bounded to sixty pulses while keeping the latest requests', async () => {
  const view = await liveOrigins()
  await view.emit(
    'burst',
    Array.from({ length: 61 }, (_, index) => point(`source-${index}`))
  )
  expect(view.result.current.pulses).toHaveLength(60)
  expect(view.result.current.pulses[0].location_id).toBe('source-1')
  expect(view.result.current.pulses.at(-1)?.location_id).toBe('source-60')
})

test('concurrent requests in one aggregated route receive distinct single-request pulses and lanes', async () => {
  const view = await liveOrigins()
  const batch = routedRequests(3)
  await view.emit('parallel-three', batch.points, batch.extra)
  expect(view.result.current.pulses).toHaveLength(3)
  expect(view.result.current.pulses.map((pulse) => pulse.count)).toEqual([
    1, 1, 1,
  ])
  expect(view.result.current.pulses.map((pulse) => pulse.lane)).toEqual([
    0, 1, 2,
  ])
  expect(
    new Set(view.result.current.pulses.map((pulse) => pulse.pulse_id)).size
  ).toBe(3)
})

test('requests sharing one Host retain distinct processor identities and pulse keys', async () => {
  const view = await liveOrigins()
  const batch = routedRequests(2)
  const routes = ['ran-us2', 'ran-us2b'].map((node_id) => ({
    ...batch.extra.routes[0],
    node_id,
    count: 1,
  }))
  await view.emit('shared-host', batch.points, { ...batch.extra, routes })
  expect(view.result.current.pulses).toHaveLength(2)
  expect(view.result.current.pulses.map((pulse) => pulse.node_id)).toEqual([
    'ran-us2',
    'ran-us2b',
  ])
  expect(
    new Set(view.result.current.pulses.map((pulse) => pulse.pulse_id)).size
  ).toBe(2)
  expect(view.result.current.pulses.map((pulse) => pulse.lane)).toEqual([0, 0])
})

test('concurrent requests keep their lanes when later batches arrive and earlier pulses expire', async () => {
  const view = await liveOrigins()
  vi.useFakeTimers()
  const initial = routedRequests(2)
  await view.emit('first-two', initial.points, initial.extra)
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  const sameHost = routedRequests(1, ' API.EXAMPLE.COM ', 'same-host-alias')
  await view.emit('later-one', sameHost.points, sameHost.extra)
  const survivor = view.result.current.pulses.at(-1)
  expect(survivor?.lane).toBe(2)
  await act(async () => vi.advanceTimersByTimeAsync(2001))
  expect(
    view.result.current.pulses.map((pulse) => [pulse.pulse_id, pulse.lane])
  ).toEqual([[survivor?.pulse_id, 2]])

  const next = routedRequests(1)
  await view.emit('reuse-expired-slot', next.points, next.extra)
  expect(view.result.current.pulses.map((pulse) => pulse.lane)).toEqual([2, 0])
  expect(view.result.current.pulses[0].pulse_id).toBe(survivor?.pulse_id)
})

test('zero and huge aggregated counts remain bounded and unlocated sources never invent destinations', async () => {
  const view = await liveOrigins()
  const empty = routedRequests(0)
  await view.emit(
    'no-requests',
    [...empty.points, { ...point('point-only'), count: 0 }],
    empty.extra
  )
  expect(view.result.current.pulses).toEqual([])

  const large = routedRequests(Number.MAX_SAFE_INTEGER)
  await view.emit('many-requests', large.points, large.extra)
  expect(view.result.current.pulses).toHaveLength(60)
  expect(view.result.current.pulses.every((pulse) => pulse.count === 1)).toBe(
    true
  )
  expect(
    new Set(view.result.current.pulses.map((pulse) => pulse.lane)).size
  ).toBe(60)

  await view.emit('point-requests', [{ ...point('point-only'), count: 3 }])
  const points = view.result.current.pulses.filter(
    (pulse) => pulse.location_id === 'point-only'
  )
  expect(view.result.current.pulses).toHaveLength(60)
  expect(points.map((pulse) => pulse.lane)).toEqual([0, 1, 2])
  expect(
    points.every(
      (pulse) => pulse.destination === undefined && pulse.count === 1
    )
  ).toBe(true)
})
