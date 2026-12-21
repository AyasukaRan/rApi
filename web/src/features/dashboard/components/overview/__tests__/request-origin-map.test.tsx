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
import {
  act,
  cleanup,
  fireEvent,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import i18next from 'i18next'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import { api } from '@/lib/api'
import { formatTimestampToDate } from '@/lib/format'
import { useAuthStore } from '@/stores/auth-store'

import {
  globeProjection,
  PACIFIC_VIEW,
  CHINA_VIEW,
  MIN_ZOOM,
} from '../../../lib/request-origin-globe'
import type { RequestOriginTopology } from '../../../lib/request-origin-topology'
import type {
  RequestOriginDestination,
  RequestOriginPoint,
  RequestOriginsSnapshot,
  RequestOriginSyncSnapshot,
} from '../../../lib/request-origins-api'
import { RequestOriginMap } from '../request-origin-map'

const projectRequestOrigin = globeProjection(PACIFIC_VIEW, {
  width: 1000,
  height: 500,
}).project
function camera(map: HTMLElement) {
  const [longitude, latitude, zoom] = (
    map.getAttribute('data-origin-map-camera') ?? ''
  )
    .split(' ')
    .map(Number)
  return { longitude, latitude, zoom, horizon: 0 }
}

let sharedTopology: RequestOriginTopology
let client: QueryClient
let streams: ReadableStreamDefaultController<Uint8Array>[]
const encoder = new TextEncoder()
const initialTimestamp = 1_700_000_000
const point: RequestOriginPoint = {
  location_id: 'tokyo',
  country_code: 'JP',
  country: 'Japan',
  region: 'Tokyo',
  city: 'Tokyo',
  latitude: 35.68,
  longitude: 139.69,
  count: 7,
  last_seen: initialTimestamp,
}
const snapshot: RequestOriginsSnapshot = {
  points: [point],
  total: 10,
  located: 7,
  unmapped: 3,
  private: 2,
  invalid: 1,
  truncated: false,
  sample_start: 100,
  cursor: 'snapshot-1',
  geoip_available: true,
  geoip_updated_at: 100,
}
const beijing: RequestOriginPoint = {
  ...point,
  location_id: 'beijing',
  country_code: 'CN',
  country: 'China',
  region: 'Beijing',
  city: 'Beijing',
  latitude: 39.9,
  longitude: 116.4,
}
const shanghai: RequestOriginPoint = {
  ...beijing,
  location_id: 'shanghai',
  city: 'Shanghai',
  region: 'Shanghai',
  longitude: 121.47,
  latitude: 31.23,
  count: 28,
}
const home: RequestOriginDestination = {
  destination_id: 'home',
  host: 'home.example.com:8079',
  display_name: 'Home API',
  location: { ...beijing, city: 'Shiyan', latitude: 32.57, longitude: 110.78 },
  status: 'located',
  location_source: 'override',
  count: 5,
  last_seen: initialTimestamp,
}
const us: RequestOriginDestination = {
  ...home,
  destination_id: 'us',
  host: 'us.example.com',
  display_name: 'US API',
  location: {
    ...point,
    country_code: 'US',
    country: 'United States',
    city: 'Los Angeles',
    region: 'California',
    latitude: 34.05,
    longitude: -118.24,
  },
  location_source: 'dns',
  count: 2,
}

beforeEach(async () => {
  vi.spyOn(Date, 'now').mockReturnValue(initialTimestamp * 1000)
  vi.spyOn(HTMLCanvasElement.prototype, 'getContext').mockReturnValue(null)
  await i18next.changeLanguage('en')
  useAuthStore
    .getState()
    .auth.setUser({ id: 7, username: 'member', role: 1, quota: 0 })
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  streams = []
  sharedTopology = { nodes: [], edges: [] }
  vi.spyOn(window, 'matchMedia').mockImplementation((query) => ({
    matches: false,
    media: query,
    onchange: null,
    addListener: vi.fn(),
    removeListener: vi.fn(),
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    dispatchEvent: vi.fn(),
  }))
})

afterEach(async () => {
  cleanup()
  client.clear()
  vi.useRealTimers()
  vi.restoreAllMocks()
  useAuthStore.getState().auth.reset()
  await i18next.changeLanguage('en')
})

function mockOrigins(data = snapshot) {
  return vi.spyOn(api, 'get').mockImplementation(async (url, config) => {
    if (url === '/api/data/origins/topology') {
      return {
        data: {
          success: true,
          data: { topology: sharedTopology, writable: false },
        },
      }
    }
    if (String(url).endsWith('/stream')) {
      return {
        data: new ReadableStream<Uint8Array>({
          start(controller) {
            streams.push(controller)
            config?.signal?.addEventListener?.('abort', () => {
              try {
                controller.close()
              } catch {
                /* Already closed by test. */
              }
            })
            controller.enqueue(encoder.encode('event: ready\ndata: {}\n\n'))
          },
        }),
      }
    }
    return { data: { success: true, data } }
  })
}

function renderMap(props: Parameters<typeof RequestOriginMap>[0] = {}) {
  return render(
    <QueryClientProvider client={client}>
      <RequestOriginMap {...props} />
    </QueryClientProvider>
  )
}

function syncTopology(): RequestOriginTopology {
  return {
    nodes: [
      {
        id: 'home-node',
        name: 'R730XD',
        kind: 'processor',
        hosts: [],
        nodeId: 'ran-110',
        locationMode: 'manual',
        location: home.location,
      },
      {
        id: 'us-node',
        name: 'Los Angeles 2',
        kind: 'processor',
        hosts: [],
        nodeId: 'ran-us2',
        locationMode: 'manual',
        location: us.location,
      },
    ],
    edges: [
      {
        id: 'config',
        source: 'home-node',
        target: 'us-node',
        kind: 'config_sync',
        label: '',
      },
      {
        id: 'usage',
        source: 'us-node',
        target: 'home-node',
        kind: 'usage_sync',
        label: '',
      },
    ],
  }
}

function syncSnapshot(lastSuccess: number): RequestOriginSyncSnapshot {
  const lane = {
    active: false,
    updated_at: initialTimestamp,
    last_started_at_ms: lastSuccess * 1000 - 30,
    last_transfer_at_ms: lastSuccess * 1000,
    last_success_at: lastSuccess,
    last_failure_at: 0,
    last_ack_count: 0,
    duration_ms: 30,
  }
  return {
    primary_node_id: 'ran-110',
    emitted_at: initialTimestamp + 1,
    nodes: [
      {
        node_id: 'ran-us2',
        started_at: initialTimestamp - 3600,
        last_seen_at: initialTimestamp,
        stale_after_seconds: 60,
        progress: {
          updated_at: initialTimestamp,
          config: lane,
          logs: {
            ...lane,
            pending_count: 108,
            last_ack_count: 64,
            oldest_pending_at: initialTimestamp - 60,
          },
          traces: {
            ...lane,
            pending_count: 4096,
            last_ack_count: 128,
            oldest_pending_at: initialTimestamp - 600,
          },
        },
      },
    ],
  }
}

it.each([false, true])(
  'shows only fresh sync confirmations on their configured directions, with reduced motion %s',
  async (reducedMotion) => {
    useAuthStore
      .getState()
      .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
    vi.mocked(window.matchMedia).mockImplementation((query) => ({
      matches: reducedMotion && query === '(prefers-reduced-motion: reduce)',
      media: query,
      onchange: null,
      addListener: vi.fn(),
      removeListener: vi.fn(),
      addEventListener: vi.fn(),
      removeEventListener: vi.fn(),
      dispatchEvent: vi.fn(),
    }))
    sharedTopology = syncTopology()
    mockOrigins({ ...snapshot, points: [], geoip_available: false })
    const { container } = renderMap()
    await screen.findByText('Live')
    await act(async () => {
      streams[0].enqueue(
        encoder.encode(
          `event: sync\ndata: ${JSON.stringify(syncSnapshot(initialTimestamp - 30))}\n\n`
        )
      )
    })
    const summary = screen.getByRole('region', { name: 'Sync progress' })
    expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(
      0
    )
    expect(
      within(summary).getByRole('button', {
        name: /Model Logs · Los Angeles 2 → R730XD/,
      })
    ).toHaveTextContent('108')

    await act(async () => {
      streams[0].enqueue(
        encoder.encode(
          `event: sync\ndata: ${JSON.stringify(syncSnapshot(initialTimestamp + 1))}\n\n`
        )
      )
    })
    const config = container.querySelector('[data-sync-kind="config"]')
    const logs = container.querySelector('[data-sync-kind="logs"]')
    const traces = container.querySelector('[data-sync-kind="traces"]')
    expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(
      3
    )
    expect(config).toHaveAttribute('data-sync-source', 'ran-110')
    expect(config).toHaveAttribute('data-sync-target', 'ran-us2')
    expect(logs).toHaveAttribute('data-sync-source', 'ran-us2')
    expect(logs).toHaveAttribute('data-sync-target', 'ran-110')
    expect(traces).toHaveAttribute('data-sync-source', 'ran-us2')
    expect(traces).toHaveAttribute('data-sync-target', 'ran-110')
    if (!home.location || !us.location) {
      throw new Error('Sync fixture requires processor coordinates')
    }
    const homePosition = projectRequestOrigin(home.location)
    const usPosition = projectRequestOrigin(us.location)
    expect(config?.querySelector('path')?.getAttribute('d')).toMatch(
      new RegExp(`^M ${homePosition.x} ${homePosition.y} L `)
    )
    expect(
      config
        ?.querySelector('path')
        ?.getAttribute('d')
        ?.endsWith(`${usPosition.x} ${usPosition.y}`)
    ).toBe(true)
    expect(
      logs
        ?.querySelector('path')
        ?.getAttribute('d')
        ?.endsWith(`${homePosition.x} ${homePosition.y}`)
    ).toBe(true)
    expect(logs?.querySelector('path')?.getAttribute('d')).not.toBe(
      traces?.querySelector('path')?.getAttribute('d')
    )
    expect(container.querySelectorAll('.origin-map-flight-head')).toHaveLength(
      reducedMotion ? 0 : 3
    )
    expect(container.querySelectorAll('[data-origin-live-route]')).toHaveLength(
      0
    )

    await userEvent.hover(
      within(summary).getByRole('button', {
        name: /Request Trace · Los Angeles 2 → R730XD/,
      })
    )
    const tooltip = (await screen.findByText('Last batch records')).closest(
      '[data-slot="tooltip-content"]'
    )
    expect(tooltip).toHaveTextContent('Last batch records')
    expect(tooltip).toHaveTextContent('Trace records and chunks')
    expect(tooltip).toHaveTextContent('128')
    expect(tooltip).toHaveTextContent('4,096')

    const failed = syncSnapshot(initialTimestamp + 1)
    failed.nodes[0].progress.logs.error_code = 'sync_failed'
    await act(async () => {
      streams[0].enqueue(
        encoder.encode(`event: sync\ndata: ${JSON.stringify(failed)}\n\n`)
      )
    })
    expect(container.querySelector('[data-sync-kind="logs"]')).toBeNull()
    expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(
      2
    )
    expect(
      within(summary).getByRole('button', { name: /Model Logs.*Sync failed/ })
    ).toBeInTheDocument()
    const recovered = syncSnapshot(initialTimestamp + 1)
    recovered.nodes[0].progress.logs.pending_count = 0
    recovered.nodes[0].progress.logs.last_failure_at = initialTimestamp + 2
    await act(async () => {
      streams[0].enqueue(
        encoder.encode(`event: sync\ndata: ${JSON.stringify(recovered)}\n\n`)
      )
    })
    expect(
      within(summary).getByRole('button', { name: /Model Logs.*Synced/ })
    ).toBeInTheDocument()
    expect(container.querySelector('[data-sync-kind="logs"]')).toBeNull()
    const stale = syncSnapshot(initialTimestamp + 1)
    for (const kind of ['config', 'logs', 'traces'] as const) {
      stale.nodes[0].progress[kind].updated_at = initialTimestamp - 61
    }
    await act(async () => {
      streams[0].enqueue(
        encoder.encode(`event: sync\ndata: ${JSON.stringify(stale)}\n\n`)
      )
    })
    expect(
      within(summary).getAllByRole('button', { name: /Sync report is stale/ })
    ).toHaveLength(3)
    await userEvent.click(
      screen.getByRole('button', { name: 'Pause live map' })
    )
    expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(
      0
    )
  }
)

it.each(['unique', 'ambiguous', 'cycle'])(
  'draws only an unambiguous relay synchronization path: %s',
  async (shape) => {
    useAuthStore
      .getState()
      .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
    sharedTopology = syncTopology()
    sharedTopology.nodes.push({
      id: 'relay-node',
      name: 'Relay',
      kind: 'relay',
      hosts: [],
      nodeId: '',
      locationMode: 'manual',
      location: {
        country_code: 'JP',
        country: 'Japan',
        region: '',
        city: '',
        latitude: 35,
        longitude: 140,
      },
    })
    const directEdges = sharedTopology.edges
    sharedTopology.edges = directEdges.flatMap((edge) => [
      { ...edge, target: 'relay-node' },
      { ...edge, id: `${edge.id}-relay`, source: 'relay-node' },
    ])
    if (shape !== 'unique') {
      sharedTopology.edges.push(
        ...directEdges.map((edge) => ({
          ...edge,
          id: `${edge.id}-extra`,
          source: shape === 'cycle' ? 'relay-node' : edge.source,
          target: shape === 'cycle' ? edge.source : edge.target,
        }))
      )
    }
    mockOrigins({ ...snapshot, points: [], geoip_available: false })
    const { container } = renderMap()
    await screen.findByText('Live')
    for (const transferredAt of [initialTimestamp - 30, initialTimestamp + 1]) {
      await act(async () => {
        streams[0].enqueue(
          encoder.encode(
            `event: sync\ndata: ${JSON.stringify(syncSnapshot(transferredAt))}\n\n`
          )
        )
      })
    }
    expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(
      shape === 'unique' ? 3 : 0
    )
    if (shape !== 'unique') return
    const relay = projectRequestOrigin({ latitude: 35, longitude: 140 })
    for (const kind of ['config', 'logs', 'traces']) {
      const pulse = container.querySelector(`[data-sync-kind="${kind}"]`)
      const path = pulse?.querySelector('path')?.getAttribute('d')
      const hop = `${relay.x} ${relay.y} L `
      if (kind === 'traces') expect(path).not.toContain(hop)
      else expect(path).toContain(hop)
      expect(pulse?.querySelector('path')).not.toHaveAttribute('marker-end')
      expect(pulse).toHaveAttribute(
        'data-sync-source',
        kind === 'config' ? 'ran-110' : 'ran-us2'
      )
    }
  }
)

it('renders independent transfer ages from one heartbeat without restarting their animation phases', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  sharedTopology = syncTopology()
  mockOrigins()
  const { container } = renderMap()
  await screen.findByText('Live')
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: sync\ndata: ${JSON.stringify(syncSnapshot(initialTimestamp - 30))}\n\n`
      )
    )
  })
  const frame = syncSnapshot(initialTimestamp + 1)
  frame.nodes[0].progress.config.last_transfer_at_ms = 0
  frame.nodes[0].progress.logs.last_transfer_at_ms =
    frame.emitted_at * 1000 - 1200
  frame.nodes[0].progress.traces.last_transfer_at_ms =
    frame.emitted_at * 1000 - 2700
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: sync\ndata: ${JSON.stringify(frame)}\n\n`)
    )
  })
  expect(container.querySelector('[data-sync-kind="config"]')).toBeNull()
  expect(container.querySelector('[data-sync-kind="logs"]')).toHaveStyle({
    '--origin-flight-delay': '-1200ms',
  })
  expect(container.querySelector('[data-sync-kind="traces"]')).toHaveStyle({
    '--origin-flight-delay': '-2700ms',
  })
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: sync\ndata: ${JSON.stringify(frame)}\n\n`)
    )
  })
  expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(2)

  const newer = syncSnapshot(initialTimestamp + 1)
  newer.nodes[0].progress.config.last_transfer_at_ms = 0
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: sync\ndata: ${JSON.stringify(newer)}\n\n`)
    )
  })
  for (const kind of ['logs', 'traces']) {
    expect(
      container.querySelectorAll(`[data-sync-kind="${kind}"] path`)
    ).toHaveLength(1)
    expect(
      container.querySelectorAll(
        `[data-sync-kind="${kind}"] .origin-map-flight-head`
      )
    ).toHaveLength(2)
  }
})

it.each(['missing edge', 'logical location', 'unknown node'] as const)(
  'keeps sync progress visible without inventing a map path for %s',
  async (missing) => {
    useAuthStore
      .getState()
      .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
    sharedTopology = syncTopology()
    if (missing === 'missing edge') sharedTopology.edges = []
    if (missing === 'logical location') {
      sharedTopology.nodes[1].locationMode = 'logical'
    }
    if (missing === 'unknown node') {
      sharedTopology.nodes[1].nodeId = 'different-node'
    }
    mockOrigins()
    const { container } = renderMap()
    await screen.findByText('Live')
    await act(async () => {
      streams[0].enqueue(
        encoder.encode(
          `event: sync\ndata: ${JSON.stringify(syncSnapshot(initialTimestamp - 30))}\n\n`
        )
      )
    })
    await act(async () => {
      streams[0].enqueue(
        encoder.encode(
          `event: sync\ndata: ${JSON.stringify(syncSnapshot(initialTimestamp + 1))}\n\n`
        )
      )
    })
    expect(
      screen.getByRole('region', { name: 'Sync progress' })
    ).toHaveTextContent('4.1K')
    expect(container.querySelectorAll('[data-origin-sync-pulse]')).toHaveLength(
      0
    )
    expect(container.querySelectorAll('[data-origin-live-route]')).toHaveLength(
      0
    )
  }
)

it('shows historical Host markers without drawing request connections before live traffic', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  mockOrigins({
    ...snapshot,
    points: [beijing],
    destinations: [
      home,
      { ...us, count: 1 },
      {
        ...us,
        destination_id: 'us2',
        host: 'us2.example.com',
        display_name: 'US2 API',
        location: {
          ...point,
          ...us.location,
          latitude: 34.0549,
          longitude: -118.243,
        },
        count: 1,
      },
    ],
    routes: [
      {
        source_location_id: 'beijing',
        destination_id: 'home',
        count: 5,
        last_seen: initialTimestamp,
      },
      {
        source_location_id: 'beijing',
        destination_id: 'us',
        count: 1,
        last_seen: initialTimestamp,
      },
      {
        source_location_id: 'beijing',
        destination_id: 'us2',
        count: 1,
        last_seen: initialTimestamp,
      },
    ],
  })
  const { container } = renderMap()
  await screen.findByRole('group', { name: 'Request origin world map' })
  expect(container.querySelectorAll('[data-origin-route]')).toHaveLength(0)
  expect(container.querySelector('[data-origin-pulse]')).toBeNull()
  const labels = ['us', 'us2'].map((id) => {
    const label = container.querySelector(
      `[data-origin-label="destination:${id}"]`
    )
    expect(label).not.toBeNull()
    return label?.getAttribute('data-label-box')?.split(',').map(Number) ?? []
  })
  const [first, second] = labels
  expect(
    first[0] + first[2] <= second[0] ||
      second[0] + second[2] <= first[0] ||
      first[1] + first[3] <= second[1] ||
      second[1] + second[3] <= first[1]
  ).toBe(true)
  expect(
    container.querySelector('[data-origin-destination="home"]')
  ).toHaveTextContent('Home API')
  expect(
    container.querySelector('[data-origin-destination="us"]')
  ).toHaveTextContent('us.example.com')
  expect(container.querySelectorAll('ol li')).toHaveLength(1)
  expect(screen.queryByText('Shiyan, Hubei · Gateway')).not.toBeInTheDocument()
})

it('shows a rotatable dotted globe and only draws a confirmed historical route on selection', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  const get = mockOrigins({
    ...snapshot,
    points: [beijing],
    destinations: [home, us],
    routes: [
      {
        source_location_id: beijing.location_id,
        destination_id: home.destination_id,
        count: 7,
        last_seen: initialTimestamp,
      },
    ],
  })
  const { container } = renderMap({
    params: { start_timestamp: 50, end_timestamp: 200 },
  })
  const map = await screen.findByRole('group', {
    name: 'Request origin world map',
  })
  expect(
    container.querySelector('canvas[data-origin-globe]')
  ).toBeInTheDocument()
  expect(map.querySelector('[data-origin-selected-route]')).toBeNull()
  const row = within(screen.getByRole('list')).getByRole('button', {
    name: /Beijing/,
  })
  await userEvent.click(row)
  expect(row).toHaveAttribute('aria-pressed', 'true')
  expect(map.querySelectorAll('[data-origin-selected-route]')).toHaveLength(1)
  expect(map.querySelector('[data-origin-destination="us"]')).toBeNull()
  expect(
    map.querySelector('[data-origin-destination="home"]')
  ).toBeInTheDocument()
  expect(
    map.querySelector(
      '[data-origin-live-route],marker,[marker-end],.origin-map-flight-head'
    )
  ).toBeNull()
  const spin = screen.getByRole('button', { name: 'Rotate globe' })
  await userEvent.click(spin)
  expect(spin).toHaveAttribute('aria-pressed', 'true')
  expect(row).toHaveAttribute('aria-pressed', 'false')
  expect(map.querySelector('[data-origin-selected-route]')).toBeNull()
  await userEvent.click(screen.getByRole('button', { name: 'Reset view' }))
  expect(spin).toHaveAttribute('aria-pressed', 'false')
  expect(map).toHaveAttribute('data-origin-map-view', 'auto')
  expect(
    get.mock.calls.filter(([url]) => url === '/api/data/origins')
  ).toHaveLength(1)
  expect(streams).toHaveLength(0)
})

it('changes layers locally and keeps a single live subscription', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  sharedTopology = syncTopology()
  mockOrigins({ ...snapshot, points: [beijing] })
  renderMap()
  await screen.findByText('Live')
  const map = screen.getByRole('group', { name: 'Request origin world map' })
  await userEvent.click(screen.getByRole('button', { name: 'Sync' }))
  expect(
    map.querySelector('[data-origin-location], [data-origin-selected-route]')
  ).toBeNull()
  await userEvent.click(screen.getByRole('button', { name: 'Request' }))
  expect(
    map.querySelector('[data-origin-location="beijing"]')
  ).toBeInTheDocument()
  expect(streams).toHaveLength(1)
})

it('keeps a source-only map when the target Host was not recorded', async () => {
  mockOrigins({ ...snapshot, points: [beijing], destinations: [], routes: [] })
  const { container } = renderMap()
  await screen.findByRole('group', { name: 'Request origin China map' })
  expect(container.querySelectorAll('[data-origin-route]')).toHaveLength(0)
  expect(container.querySelectorAll('.origin-map-gateway')).toHaveLength(0)
})

it('draws separated parallel lines during bursts, preserving quieter routes, counts and independent expiry', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  mockOrigins({
    ...snapshot,
    points: [beijing],
    destinations: [home],
    routes: [
      {
        source_location_id: 'beijing',
        destination_id: 'home',
        count: 7,
        last_seen: initialTimestamp,
      },
    ],
  })
  const { container } = renderMap()
  await screen.findByText('Live')
  expect(
    screen.getByRole('group', { name: 'Request origin China map' })
  ).toBeInTheDocument()
  const batch = {
    cursor: 'dual-host',
    points: [{ ...beijing, count: 121, last_seen: initialTimestamp + 1 }],
    destinations: [
      { ...home, count: 120, last_seen: initialTimestamp + 1 },
      { ...us, last_seen: initialTimestamp + 1 },
    ],
    routes: [
      {
        source_location_id: 'beijing',
        destination_id: 'home',
        count: 120,
        last_seen: initialTimestamp + 1,
      },
      {
        source_location_id: 'beijing',
        destination_id: 'us',
        count: 1,
        last_seen: initialTimestamp + 1,
      },
    ],
  }
  vi.useFakeTimers({ now: initialTimestamp * 1000 })
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: origins\ndata: ${JSON.stringify(batch)}\n\n`)
    )
  })
  expect(container.querySelectorAll('[data-origin-pulse]')).toHaveLength(2)
  expect(
    container.querySelector('[data-origin-destination="us"]')
  ).toHaveTextContent('US API')
  expect(
    container.querySelector('[data-origin-destination="home"] title')
  ).toHaveTextContent('5 request records')
  const busyRoute = container.querySelector(
    '[data-origin-pulse][data-origin-count="120"]'
  )
  if (!busyRoute) throw new Error('Missing busy route')
  const paths = Array.from(
    busyRoute.querySelectorAll('[data-origin-live-route]'),
    (line) => line.getAttribute('d')
  )
  expect(paths.length).toBeGreaterThan(1)
  expect(paths.length).toBeLessThanOrEqual(9)
  expect(new Set(paths).size).toBe(paths.length)
  const dots = busyRoute.querySelectorAll<SVGElement>('[data-origin-dots]')
  expect(dots).toHaveLength(paths.length)
  expect(
    new Set(Array.from(dots, (dot) => dot.style.animationDelay)).size
  ).toBe(paths.length)
  expect(
    container.querySelector(
      '.origin-map-flight-glow,.origin-map-flight-trail,.origin-map-arrival'
    )
  ).toBeNull()
  expect(
    container.querySelectorAll(
      '[data-origin-count="1"] [data-origin-live-route]'
    )
  ).toHaveLength(1)
  const label = container.querySelector(
    '[data-origin-label="source:beijing"] text'
  )
  expect(label).toHaveTextContent('×121')
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: origins\ndata: ${JSON.stringify(batch)}\n\n`)
    )
  })
  expect(container.querySelectorAll('[data-origin-pulse]')).toHaveLength(2)
  expect(busyRoute).toHaveAttribute('data-origin-count', '120')
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ ...batch, cursor: 'another', routes: [{ ...batch.routes[0], count: 2 }] })}\n\n`
      )
    )
  })
  expect(container.querySelectorAll('[data-origin-pulse]')).toHaveLength(2)
  expect(busyRoute).toHaveAttribute('data-origin-count', '122')
  expect(label).toHaveTextContent('×123')
  await act(async () => vi.advanceTimersByTimeAsync(2001))
  expect(container.querySelectorAll('[data-origin-live-route]')).toHaveLength(2)
  expect(label).toHaveTextContent('×2')
  expect(busyRoute).toHaveAttribute('data-origin-count', '2')
  await act(async () => vi.advanceTimersByTimeAsync(1000))
  expect(container.querySelectorAll('[data-origin-pulse]')).toHaveLength(0)
  expect(label).not.toHaveTextContent('×')
  expect(
    screen.getByRole('group', { name: 'Request origin world map' })
  ).toBeInTheDocument()
})

it('keeps the live city count distinct from historical totals when changing languages', async () => {
  mockOrigins()
  const { container } = renderMap()
  await screen.findByText('Live')
  const event = { cursor: 'burst', points: [{ ...point, count: 12345 }] }
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: origins\ndata: ${JSON.stringify(event)}\n\n`)
    )
  })
  for (const [language, display] of [
    ['en', '12,345'],
    ['zhCN', '12,345'],
    ['zhTW', '12,345'],
    ['fr', '12 345'],
    ['ru', '12 345'],
    ['ja', '12,345'],
    ['vi', '12.345'],
    ['bad_locale!', '12,345'],
  ]) {
    await act(async () => {
      await i18next.changeLanguage(language)
    })
    expect(
      container.querySelector('[data-origin-label="source:tokyo"] text')
    ).toHaveTextContent(`×${display}`)
    expect(container.querySelector('ol li button')).toHaveAttribute(
      'title',
      expect.stringContaining(' · 7')
    )
  }
  expect(streams).toHaveLength(1)
})

it('keeps map counts in K/M/G when the interface language changes and preserves exact hover values', async () => {
  await i18next.changeLanguage('zhCN')
  mockOrigins({
    ...snapshot,
    total: 1_200_000_000,
    located: 1_200_000,
    unmapped: 1_198_800_000,
    private: 1500,
    points: [
      { ...beijing, count: 1_200_000, city_zh: '北京', region_zh: '北京' },
    ],
  })
  const { container } = renderMap({
    params: { start_timestamp: 50, end_timestamp: 200 },
  })
  await waitFor(() =>
    expect(
      container.querySelector('[data-origin-location="beijing"]')
    ).toBeInTheDocument()
  )
  const total = screen
    .getByText(i18next.t('Request records'))
    .parentElement?.querySelector('strong')
  expect(total).toHaveTextContent('1.2G')
  expect(total).toHaveAttribute('title', '1,200,000,000')
  expect(
    screen.getByText(i18next.t('Located')).parentElement
  ).toHaveTextContent('1.2M')
  expect(
    container.querySelector('[data-origin-label="source:beijing"]')
  ).toHaveTextContent('1.2M')
  expect(container.querySelector('ol li button')).toHaveTextContent('1.2M')
  expect(container.querySelector('ol li button')).toHaveAttribute(
    'title',
    expect.stringContaining('1,200,000')
  )
  await act(async () => {
    await i18next.changeLanguage('fr')
  })
  expect(
    screen.getByText(i18next.t('Request records')).parentElement
  ).toHaveTextContent('1,2G')
  expect(container.querySelector('ol li button')).toHaveTextContent('1,2M')
  await act(async () => {
    await i18next.changeLanguage('zhTW')
  })
  expect(
    screen.getByText(i18next.t('Request records')).parentElement
  ).toHaveTextContent('1.2G')
  expect(
    container.querySelector('[data-origin-label="source:beijing"]')
  ).toHaveTextContent('1.2M')
})

it('shows each sync lane status and its own completion time with compact backlog counts', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  sharedTopology = syncTopology()
  mockOrigins()
  renderMap()
  await screen.findByText('Live')
  const frame = syncSnapshot(initialTimestamp - 10)
  frame.nodes[0].progress.config.last_success_at = initialTimestamp - 5
  frame.nodes[0].progress.config.last_transfer_at_ms =
    (initialTimestamp - 40) * 1000
  frame.nodes[0].progress.logs.last_transfer_at_ms =
    (initialTimestamp - 30) * 1000
  frame.nodes[0].progress.logs.active = true
  frame.nodes[0].progress.traces.last_transfer_at_ms =
    (initialTimestamp - 20) * 1000
  frame.nodes[0].progress.traces.updated_at = initialTimestamp - 61
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: sync\ndata: ${JSON.stringify(frame)}\n\n`)
    )
  })
  const summary = screen.getByRole('region', { name: 'Sync progress' })
  const config = within(summary).getByRole('button', {
    name: /Configuration sync/,
  })
  const logs = within(summary).getByRole('button', { name: /Model Logs/ })
  const traces = within(summary).getByRole('button', { name: /Request Trace/ })
  expect(config).toHaveTextContent('Synced')
  expect(config).toHaveTextContent(
    formatTimestampToDate(initialTimestamp - 40).slice(11)
  )
  expect(logs).toHaveTextContent('Updating')
  expect(logs).toHaveTextContent(
    formatTimestampToDate(initialTimestamp - 30).slice(11)
  )
  expect(traces).toHaveTextContent('Sync report is stale.')
  expect(traces).toHaveTextContent(
    formatTimestampToDate(initialTimestamp - 20).slice(11)
  )
  expect(traces).toHaveTextContent('4.1K')
  await userEvent.hover(traces)
  const tooltip = (await screen.findByText('Last batch records')).closest(
    '[data-slot="tooltip-content"]'
  )
  expect(tooltip).toHaveTextContent('4,096')
  expect(tooltip).not.toHaveTextContent('Last updated')
  expect(tooltip).toHaveTextContent('Last check time')
  expect(tooltip).toHaveTextContent(
    formatTimestampToDate(initialTimestamp - 61)
  )
  expect(tooltip).toHaveTextContent('Last data transfer')
})

it('shows Chinese city labels without changing source identity and preserves original names on hover', async () => {
  await i18next.changeLanguage('zhCN')
  mockOrigins({
    ...snapshot,
    points: [{ ...beijing, city_zh: '北京', region_zh: '北京' }],
  })
  const { container } = renderMap({
    params: { start_timestamp: 50, end_timestamp: 200 },
  })
  await waitFor(() =>
    expect(
      container.querySelector('[data-origin-location="beijing"]')
    ).toBeInTheDocument()
  )
  expect(container.querySelector('ol li')).toHaveTextContent('北京')
  expect(container.querySelector('ol li button')).toHaveAttribute(
    'title',
    expect.stringContaining('Beijing')
  )
  expect(container.querySelectorAll('ol li')).toHaveLength(1)
  await act(async () => {
    await i18next.changeLanguage('en')
  })
  expect(container.querySelector('ol li')).toHaveTextContent('Beijing')
})

it('uses the personal endpoint and omits a forged user filter for an ordinary member', async () => {
  const get = mockOrigins()
  renderMap({
    params: {
      start_timestamp: 50,
      end_timestamp: 200,
      username: 'someone-else',
    },
  })
  const map = await screen.findByRole('group', {
    name: 'Request origin world map',
  })
  expect(
    within(map).getByRole('button', {
      name: 'Tokyo, Japan · 7 request records',
    })
  ).toBeInTheDocument()
  expect(get).toHaveBeenCalledWith(
    '/api/data/origins/self',
    expect.objectContaining({
      params: { start_timestamp: 50, end_timestamp: 200 },
    })
  )
  expect(
    get.mock.calls.some(([url]) => url === '/api/data/origins/topology')
  ).toBe(false)
  expect(
    screen.queryByRole('button', { name: 'Base topology' })
  ).not.toBeInTheDocument()
  expect(screen.getByText('Only mine')).toBeInTheDocument()
  expect(screen.getByText('Historical range')).toBeInTheDocument()
  expect(streams).toHaveLength(0)
  expect(screen.getByText('Unlocated').parentElement).toHaveTextContent('3')
})

it('retains the admin user and time filter and lets keyboard users inspect a location', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  const get = mockOrigins()
  renderMap({
    params: { start_timestamp: 50, end_timestamp: 200, username: 'member' },
  })
  const map = await screen.findByRole('group', {
    name: 'Request origin world map',
  })
  expect(get).toHaveBeenCalledWith(
    '/api/data/origins',
    expect.objectContaining({
      params: { start_timestamp: 50, end_timestamp: 200, username: 'member' },
    })
  )
  const marker = within(map).getByRole('button', {
    name: 'Tokyo, Japan · 7 request records',
  })
  marker.focus()
  await userEvent.keyboard('{Enter}')
  expect(marker).toHaveAttribute('aria-pressed', 'true')
  expect(
    screen.getByText('Tokyo, Japan', { selector: 'span' })
  ).toBeInTheDocument()
})

it('animates only newly streamed locations without counting a snapshot or replay twice', async () => {
  const get = mockOrigins()
  const view = renderMap()
  await screen.findByText('Live')
  expect(view.container.querySelector('[data-origin-pulse]')).toBeNull()
  expect(
    view.container.querySelector('[data-origin-route="tokyo"]')
  ).not.toBeInTheDocument()
  const next = { ...point, last_seen: initialTimestamp + 1, count: 1 }
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ cursor: 'next', points: [next] })}\n\n`
      )
    )
  })
  expect(view.container.querySelectorAll('[data-origin-pulse]')).toHaveLength(1)
  expect(view.container.querySelector('.origin-map-flight-head')).toBeNull()
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ cursor: 'next', points: [next] })}\n\n`
      )
    )
  })
  expect(view.container.querySelectorAll('[data-origin-pulse]')).toHaveLength(1)
  expect(screen.getByText('Request records').parentElement).toHaveTextContent(
    '10'
  )
  expect(
    get.mock.calls.find(([url]) => String(url).endsWith('/stream'))?.[1]?.params
  ).not.toHaveProperty('end_timestamp')
  await userEvent.click(screen.getByRole('button', { name: 'Pause live map' }))
  expect(view.container.querySelector('[data-origin-pulse]')).toBeNull()
  expect(screen.getByText('Paused')).toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Resume live map' }))
  await screen.findByText('Live')
  expect(streams).toHaveLength(2)
  expect(view.container.querySelector('[data-origin-pulse]')).toBeNull()
  await act(async () => {
    streams[1].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ cursor: 'after-resume', points: [{ ...point, count: 1, last_seen: initialTimestamp + 2 }] })}\n\n`
      )
    )
  })
  expect(view.container.querySelectorAll('[data-origin-pulse]')).toHaveLength(1)
  expect(
    view.container.querySelector('[data-origin-pulse*="after-resume"]')
  ).toBeInTheDocument()
})

it.each([{ points: [beijing] }, { points: [beijing, shanghai] }])(
  'zooms domestic sources and retains request counts and keyboard selection',
  async ({ points }) => {
    mockOrigins({ ...snapshot, points })
    const view = renderMap({
      params: { start_timestamp: 50, end_timestamp: 200 },
    })
    const map = await screen.findByRole('group', {
      name: 'Request origin China map',
    })
    expect(map).toHaveAttribute('data-origin-map-mode', 'china')
    expect(camera(map).zoom).toBeGreaterThan(PACIFIC_VIEW.zoom)
    expect(
      within(map).queryByText('Shiyan, Hubei · Gateway')
    ).not.toBeInTheDocument()
    expect(view.container.querySelector('[data-origin-pulse]')).toBeNull()
    const marker = within(map).getByRole('button', {
      name: 'Beijing, China · 7 request records',
    })
    marker.focus()
    await userEvent.keyboard(' ')
    expect(marker).toHaveAttribute('aria-pressed', 'true')
    expect(screen.getByTitle('7 request records')).toHaveTextContent(
      'Request records 7'
    )
    expect(
      screen.queryByText('Marker size and route width show request counts.')
    ).not.toBeInTheDocument()
  }
)

it('keeps source and ingress markers the same size regardless of historical request counts', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  mockOrigins({
    ...snapshot,
    points: [beijing, shanghai],
    destinations: [home],
    routes: [
      {
        source_location_id: 'beijing',
        destination_id: 'home',
        count: 7,
        last_seen: initialTimestamp,
      },
      {
        source_location_id: 'shanghai',
        destination_id: 'home',
        count: 28,
        last_seen: initialTimestamp,
      },
    ],
  })
  const view = renderMap({
    params: { start_timestamp: 50, end_timestamp: 200 },
  })
  await screen.findByRole('group', { name: 'Request origin China map' })
  const smallerMarker = view.container.querySelector(
    '[data-origin-location="beijing"] .origin-map-dot'
  )
  const largerMarker = view.container.querySelector(
    '[data-origin-location="shanghai"] .origin-map-dot'
  )
  const ingressMarker = view.container.querySelector(
    '[data-origin-destination="home"] .origin-map-dot'
  )
  expect(Number(smallerMarker?.getAttribute('r'))).toBeGreaterThan(0)
  expect(largerMarker?.getAttribute('r')).toBe(smallerMarker?.getAttribute('r'))
  expect(ingressMarker?.getAttribute('r')).toBe(
    smallerMarker?.getAttribute('r')
  )
  expect(view.container.querySelector('[data-origin-route]')).toBeNull()
  expect(view.container.querySelector('[data-origin-live-route]')).toBeNull()
})

it('keeps the world view when an overseas location falls outside the displayed top 500', async () => {
  const domestic = Array.from({ length: 500 }, (_, index) => ({
    ...beijing,
    location_id: `domestic-${index}`,
    count: 8,
  }))
  mockOrigins({ ...snapshot, points: [...domestic, point] })
  const view = renderMap({
    params: { start_timestamp: 50, end_timestamp: 200 },
  })
  const map = await screen.findByRole('group', {
    name: 'Request origin world map',
  })
  expect(map).toHaveAttribute('viewBox', '0 0 1000 500')
  expect(within(map).getAllByRole('button')).toHaveLength(500)
  expect(
    view.container.querySelector('[data-origin-location="tokyo"]')
  ).toBeNull()
})

it('keeps the world view for a mapped source with an unknown country', async () => {
  mockOrigins({
    ...snapshot,
    points: [beijing, { ...point, country_code: '', country: '' }],
  })
  renderMap({ params: { start_timestamp: 50, end_timestamp: 200 } })
  expect(
    await screen.findByRole('group', { name: 'Request origin world map' })
  ).toHaveAttribute('data-origin-map-mode', 'world')
})

it('shows a new overseas request immediately and keeps the world view until the snapshot catches up', async () => {
  mockOrigins({ ...snapshot, points: [beijing] })
  const view = renderMap()
  await screen.findByText('Live')
  expect(
    screen.getByRole('group', { name: 'Request origin China map' })
  ).toBeInTheDocument()
  vi.useFakeTimers({ now: initialTimestamp * 1000 })
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ cursor: 'overseas', points: [{ ...point, count: 1, last_seen: initialTimestamp + 1 }] })}\n\n`
      )
    )
  })
  expect(
    screen.getByRole('group', { name: 'Request origin world map' })
  ).toBeInTheDocument()
  expect(
    view.container.querySelector('[data-origin-pulse*="overseas"]')
  ).toBeInTheDocument()
  expect(screen.getByText('Request records').parentElement).toHaveTextContent(
    '10'
  )
  await act(async () => {
    await vi.advanceTimersByTimeAsync(3000)
  })
  expect(view.container.querySelector('[data-origin-pulse]')).toBeNull()
  expect(
    screen.getByRole('group', { name: 'Request origin world map' })
  ).toBeInTheDocument()
  expect(screen.getByText('Located').parentElement).toHaveTextContent('7')
})

it('keeps nearby source names and counts readable on a narrow map and prioritizes the selected city', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  vi.spyOn(SVGElement.prototype, 'getBoundingClientRect').mockReturnValue({
    width: 360,
    height: 180,
    x: 0,
    y: 0,
    top: 0,
    left: 0,
    right: 360,
    bottom: 180,
    toJSON: () => ({}),
  })
  mockOrigins({
    ...snapshot,
    points: [beijing, shanghai],
    destinations: [home],
  })
  const view = renderMap({
    params: { start_timestamp: 50, end_timestamp: 200 },
  })
  const map = await screen.findByRole('group', {
    name: 'Request origin China map',
  })
  expect(within(map).getByText('Home API')).toBeInTheDocument()
  expect(
    map.querySelector('[data-origin-label="destination:home"] title')
  ).toHaveTextContent('5')
  expect(
    view.container.querySelectorAll('.origin-map-location-label').length
  ).toBeGreaterThan(0)
  await userEvent.click(
    within(map).getByRole('button', {
      name: 'Beijing, China · 7 request records',
    })
  )
  expect(
    view.container.querySelector('[data-origin-label="source:beijing"]')
  ).toHaveTextContent(/Beijing.*7/)
})

it('keeps configured links hidden until a live request and follows its Host forward chain without sync or logical locations', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  sharedTopology = {
    nodes: [
      {
        id: 'cf',
        name: 'Cloudflare ingress',
        kind: 'ingress',
        hosts: ['HOME.EXAMPLE.COM:8079', 'cf-new.example.com'],
        nodeId: '',
        locationMode: 'logical',
      },
      {
        id: 'us-entry',
        name: 'US entry',
        kind: 'ingress',
        hosts: ['us.example.com'],
        nodeId: '',
        locationMode: 'auto',
      },
      {
        id: 'frp',
        name: 'FRP relay',
        kind: 'relay',
        hosts: [],
        nodeId: '',
        locationMode: 'manual',
        location: home.location,
      },
      {
        id: 'home-node',
        name: 'Home processor',
        kind: 'processor',
        hosts: [],
        nodeId: 'ran-110',
        locationMode: 'manual',
        location: home.location,
      },
      {
        id: 'us-node',
        name: 'US processor',
        kind: 'processor',
        hosts: [],
        nodeId: 'ran-us2',
        locationMode: 'manual',
        location: {
          ...point,
          country_code: 'US',
          longitude: -122.3,
          latitude: 37.7,
        },
      },
    ],
    edges: [
      {
        id: 'cf-home',
        source: 'cf',
        target: 'frp',
        kind: 'forward',
        label: '',
      },
      {
        id: 'frp-home',
        source: 'frp',
        target: 'home-node',
        kind: 'forward',
        label: '',
      },
      {
        id: 'us-forward',
        source: 'us-entry',
        target: 'us-node',
        kind: 'forward',
        label: '',
      },
      {
        id: 'config',
        source: 'home-node',
        target: 'us-node',
        kind: 'config_sync',
        label: '',
      },
      {
        id: 'usage',
        source: 'us-node',
        target: 'home-node',
        kind: 'usage_sync',
        label: '',
      },
    ],
  }
  mockOrigins({
    ...snapshot,
    points: [beijing],
    destinations: [home, us],
    routes: [
      {
        source_location_id: 'beijing',
        destination_id: 'home',
        count: 5,
        last_seen: initialTimestamp,
      },
      {
        source_location_id: 'beijing',
        destination_id: 'us',
        count: 2,
        last_seen: initialTimestamp,
      },
    ],
  })
  const { container } = renderMap()
  await screen.findByText('Live')
  await screen.findByRole('group', { name: 'Request origin world map' })
  expect(container.querySelector('[data-origin-destination="home"]')).toBeNull()
  expect(container.querySelectorAll('[data-origin-route]')).toHaveLength(0)
  expect(container.querySelectorAll('[data-topology-edge]')).toHaveLength(0)
  expect(container.querySelector('[data-origin-live-route]')).toBeNull()
  expect(
    container.querySelector('[data-topology-node="home-node"]')
  ).toHaveTextContent('ran-110')
  expect(screen.getByText('Request records').parentElement).toHaveTextContent(
    '10'
  )
  expect(container.querySelector('[data-origin-topology-summary]')).toBeNull()
  expect(container.querySelectorAll('ol li')).toHaveLength(1)
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({
          cursor: 'new-logical-host',
          points: [{ ...beijing, count: 1, last_seen: initialTimestamp + 1 }],
          destinations: [
            {
              ...us,
              destination_id: 'new-cf',
              host: 'cf-new.example.com',
              count: 1,
              last_seen: initialTimestamp + 1,
            },
          ],
          routes: [
            {
              source_location_id: 'beijing',
              destination_id: 'new-cf',
              count: 1,
              last_seen: initialTimestamp + 1,
            },
          ],
        })}\n\n`
      )
    )
  })
  await waitFor(() =>
    expect(container.querySelectorAll('[data-origin-pulse]')).toHaveLength(1)
  )
  expect(
    container.querySelector('[data-origin-destination="new-cf"]')
  ).toBeNull()
  expect(container.querySelectorAll('.origin-map-flight-head')).toHaveLength(0)
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({
          cursor: 'actual-us-request',
          emitted_at: initialTimestamp + 1,
          points: [{ ...beijing, count: 1, last_seen: initialTimestamp + 1 }],
          destinations: [{ ...us, count: 1, last_seen: initialTimestamp + 1 }],
          routes: [
            {
              source_location_id: 'beijing',
              destination_id: 'us',
              count: 1,
              last_seen: initialTimestamp + 1,
            },
          ],
        })}\n\n`
      )
    )
  })
  const flight = container.querySelector('[data-origin-live-route]')
  const processor = projectRequestOrigin({ longitude: -122.3, latitude: 37.7 })
  expect(flight).not.toHaveAttribute('marker-end')
  if (!us.location) throw new Error('Located US fixture required')
  const relay = projectRequestOrigin(us.location)
  expect(flight?.getAttribute('d')).toContain(`${relay.x} ${relay.y} L `)
  expect(
    flight?.getAttribute('d')?.endsWith(`${processor.x} ${processor.y}`)
  ).toBe(true)
  expect(container.querySelectorAll('[data-origin-live-route]')).toHaveLength(1)
  await userEvent.click(screen.getByRole('button', { name: 'Pause live map' }))
  expect(container.querySelector('[data-origin-live-route]')).toBeNull()
})

it('keeps manual zoom through live updates and resets to the current automatic view', async () => {
  mockOrigins({ ...snapshot, points: [beijing] })
  renderMap()
  await screen.findByText('Live')
  const map = screen.getByRole('group', { name: 'Request origin China map' })
  await userEvent.click(screen.getByRole('button', { name: 'Zoom in' }))
  const manualView = camera(map)
  expect(map).toHaveAttribute('data-origin-map-view', 'manual')
  expect(manualView.zoom).toBeGreaterThan(CHINA_VIEW.zoom)
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ cursor: 'manual-overseas', points: [{ ...point, count: 1, last_seen: initialTimestamp + 2 }] })}\n\n`
      )
    )
  })
  expect(camera(map)).toEqual(manualView)
  expect(screen.getByText('Request records').parentElement).toHaveTextContent(
    '10'
  )
  await userEvent.click(screen.getByRole('button', { name: 'Reset view' }))
  expect(map).toHaveAttribute('data-origin-map-view', 'auto')
  expect(map).toHaveAttribute('viewBox', '0 0 1000 500')
})

it('zooms around the wheel pointer, pans by dragging, and supports keyboard reset', async () => {
  vi.spyOn(SVGElement.prototype, 'getBoundingClientRect').mockReturnValue({
    width: 360,
    height: 180,
    x: 0,
    y: 0,
    top: 0,
    left: 0,
    right: 360,
    bottom: 180,
    toJSON: () => ({}),
  })
  mockOrigins({ ...snapshot, points: [beijing] })
  renderMap({ params: { start_timestamp: 50, end_timestamp: 200 } })
  const map = await screen.findByRole('group', {
    name: 'Request origin China map',
  })
  const automatic = camera(map)
  const size = { width: 360, height: 180 }
  const anchor = globeProjection(automatic, size).project(beijing)
  expect(
    fireEvent.wheel(map, {
      deltaY: -100,
      clientX: anchor.x,
      clientY: anchor.y,
      cancelable: true,
    })
  ).toBe(false)
  const zoomed = camera(map)
  expect(zoomed.zoom).toBeGreaterThan(automatic.zoom)
  expect(zoomed.longitude).toBeGreaterThan(automatic.longitude)
  const anchored = globeProjection(zoomed, size).project(beijing)
  expect(Math.hypot(anchored.x - anchor.x, anchored.y - anchor.y)).toBeLessThan(
    0.03
  )
  const user = userEvent.setup()
  await user.pointer([
    { target: map, keys: '[MouseLeft>]', coords: { x: 180, y: 90 } },
    { target: map, coords: { x: 220, y: 105 } },
    { keys: '[/MouseLeft]' },
  ])
  const panned = camera(map)
  expect(panned.longitude).toBeLessThan(zoomed.longitude)
  expect(panned.latitude).toBeGreaterThan(zoomed.latitude)
  expect(panned.zoom).toEqual(zoomed.zoom)
  map.focus()
  await user.keyboard('{ArrowRight}')
  expect(camera(map).longitude).toBeGreaterThan(panned.longitude)
  await user.keyboard('{Home}')
  expect(camera(map)).toEqual(automatic)
  expect(map).toHaveAttribute('data-origin-map-view', 'auto')
})

it('keeps the geographic wheel anchor after a manual view is resized into a wider canvas', async () => {
  const measure = vi
    .spyOn(SVGElement.prototype, 'getBoundingClientRect')
    .mockReturnValue({
      width: 1000,
      height: 500,
      x: 0,
      y: 0,
      top: 0,
      left: 0,
      right: 1000,
      bottom: 500,
      toJSON: () => ({}),
    })
  mockOrigins({ ...snapshot, points: [beijing] })
  renderMap({ params: { start_timestamp: 50, end_timestamp: 200 } })
  const map = await screen.findByRole('group', {
    name: 'Request origin China map',
  })
  await userEvent.click(screen.getByRole('button', { name: 'Zoom in' }))
  const size = { width: 1600, height: 680 }
  const anchor = globeProjection(camera(map), size).project(beijing)
  measure.mockReturnValue({
    width: 1600,
    height: 680,
    x: 0,
    y: 0,
    top: 0,
    left: 0,
    right: 1600,
    bottom: 680,
    toJSON: () => ({}),
  })
  fireEvent.wheel(map, { deltaY: -100, clientX: anchor.x, clientY: anchor.y })
  const after = globeProjection(camera(map), size).project(beijing)
  expect(Math.hypot(anchor.x - after.x, anchor.y - after.y)).toBeLessThan(0.03)
})

it('allows zooming out from the domestic view to the entire world', async () => {
  mockOrigins({ ...snapshot, points: [beijing] })
  renderMap({ params: { start_timestamp: 50, end_timestamp: 200 } })
  const map = await screen.findByRole('group', {
    name: 'Request origin China map',
  })
  const zoomOut = screen.getByRole('button', { name: 'Zoom out' })
  for (let step = 0; step < 6; step++) await userEvent.click(zoomOut)
  expect(camera(map).zoom).toBe(MIN_ZOOM)
  expect(zoomOut).toBeDisabled()
  await userEvent.click(screen.getByRole('button', { name: 'Reset view' }))
  expect(camera(map)).toEqual(CHINA_VIEW)
})

it('keeps map explanations in the details tooltip while counts remain visible', async () => {
  mockOrigins()
  renderMap({ params: { start_timestamp: 50, end_timestamp: 200 } })
  await screen.findByRole('group', { name: 'Request origin world map' })
  expect(
    screen.queryByText('Marker size and route width show request counts.')
  ).not.toBeInTheDocument()
  expect(
    screen.queryByText('Routes show request direction only.')
  ).not.toBeInTheDocument()
  expect(screen.getByText('Request records')).toBeInTheDocument()
  await userEvent.hover(screen.getByRole('button', { name: 'Details' }))
  expect(
    await screen.findByText('Locations in the selected range')
  ).toBeVisible()
})

it('keeps real location counts but suppresses pulse motion when reduced motion is requested', async () => {
  vi.spyOn(window, 'matchMedia').mockImplementation((query) => ({
    matches: query.includes('prefers-reduced-motion'),
    media: query,
    onchange: null,
    addListener: vi.fn(),
    removeListener: vi.fn(),
    addEventListener: vi.fn(),
    removeEventListener: vi.fn(),
    dispatchEvent: vi.fn(),
  }))
  mockOrigins()
  const view = renderMap()
  await screen.findByText('Live')
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(
        `event: origins\ndata: ${JSON.stringify({ cursor: 'next', points: [{ ...point, count: 1, last_seen: initialTimestamp + 1 }] })}\n\n`
      )
    )
  })
  expect(view.container.querySelector('[data-origin-pulse]')).toBeNull()
  expect(screen.getByText('Located').parentElement).toHaveTextContent('7')
})

it('shows an unavailable database without inventing a location or opening a stream', async () => {
  mockOrigins({
    ...snapshot,
    points: [],
    located: 0,
    unmapped: 10,
    geoip_available: false,
  })
  renderMap()
  expect(
    await screen.findByText('GeoIP database unavailable')
  ).toBeInTheDocument()
  expect(streams).toHaveLength(0)
  expect(
    screen.getByRole('link', { name: 'IP Geolocation by DB-IP' })
  ).toHaveAttribute('href', 'https://db-ip.com')
})

it('shows load failures and retries without dropping the selected historical range', async () => {
  const get = vi
    .spyOn(api, 'get')
    .mockRejectedValueOnce(new Error('offline'))
    .mockResolvedValue({ data: { success: true, data: snapshot } })
  renderMap({ params: { start_timestamp: 50, end_timestamp: 200 } })
  expect(
    await screen.findByText('Failed to load request origins')
  ).toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
  expect(
    await screen.findByRole('group', { name: 'Request origin world map' })
  ).toBeInTheDocument()
  await waitFor(() => expect(get).toHaveBeenCalledTimes(2))
})

it('rejects invalid coordinates instead of drawing an incorrect marker', async () => {
  mockOrigins({ ...snapshot, points: [{ ...point, latitude: 100 }] })
  renderMap()
  expect(
    await screen.findByText('Failed to load request origins')
  ).toBeInTheDocument()
  expect(
    screen.queryByRole('group', { name: 'Request origin world map' })
  ).not.toBeInTheDocument()
})

it('keeps a live range connected across unrelated rerenders but stops for a historical range', async () => {
  const get = mockOrigins()
  const now = Math.floor(Date.now() / 1000)
  const params = { start_timestamp: now - 86400, end_timestamp: now }
  const view = renderMap({ params })
  await screen.findByText('Live')
  expect(streams).toHaveLength(1)
  vi.useFakeTimers({ toFake: ['Date'] })
  vi.setSystemTime((now + 180) * 1000)
  view.rerender(
    <QueryClientProvider client={client}>
      <RequestOriginMap params={{ ...params }} />
    </QueryClientProvider>
  )
  expect(screen.getByText('Live')).toBeInTheDocument()
  expect(streams).toHaveLength(1)
  view.rerender(
    <QueryClientProvider client={client}>
      <RequestOriginMap params={{ ...params, end_timestamp: now - 3600 }} />
    </QueryClientProvider>
  )
  expect(await screen.findByText('Historical range')).toBeInTheDocument()
  expect(
    get.mock.calls.filter(([url]) => String(url).endsWith('/stream'))
  ).toHaveLength(1)
})

it('shows one continuous fan to Dallas when direct and proxied requests arrive together', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'admin', role: 10, quota: 0 })
  const source = {
    ...point,
    location_id: 'hillsboro',
    city: 'Hillsboro',
    country: 'United States',
    country_code: 'US',
    latitude: 45.52,
    longitude: -122.99,
  }
  const dallas = {
    ...source,
    city: 'Dallas',
    latitude: 32.7767,
    longitude: -96.797,
  }
  const entrances = ['direct', 'proxied'].map((id) => ({
    ...us,
    destination_id: id,
    host: `${id}.example.com`,
    count: 80,
  }))
  sharedTopology = {
    nodes: [
      ...entrances.map((item) => ({
        id: item.destination_id,
        name: item.host,
        kind: 'ingress' as const,
        hosts: [item.host],
        nodeId: '',
        locationMode: 'logical' as const,
      })),
      {
        id: 'dallas',
        nodeId: 'ran-us2b',
        name: 'Dallas',
        kind: 'processor',
        locationMode: 'manual',
        location: dallas,
        hosts: [],
      },
    ],
    edges: entrances.map((item) => ({
      id: `${item.destination_id}-dallas`,
      source: item.destination_id,
      target: 'dallas',
      kind: 'forward',
      label: '',
    })),
  }
  const routes = entrances.map((item) => ({
    source_location_id: source.location_id,
    destination_id: item.destination_id,
    node_id: 'ran-us2b',
    count: item.count,
    last_seen: initialTimestamp,
  }))
  mockOrigins({
    ...snapshot,
    points: [source],
    destinations: entrances,
    routes,
  })
  const { container } = renderMap()
  await screen.findByText('Live')
  await screen.findByText('Dallas')
  const batch = {
    cursor: 'traffic',
    points: [source],
    destinations: entrances,
    routes,
  }
  await act(async () => {
    streams[0].enqueue(
      encoder.encode(`event: origins\ndata: ${JSON.stringify(batch)}\n\n`)
    )
  })
  const paths = Array.from(
    container.querySelectorAll('[data-origin-live-route]'),
    (e) => e.getAttribute('d') ?? ''
  )
  expect(paths.length).toBeGreaterThan(1)
  expect(new Set(paths).size).toBe(paths.length)
  expect(
    container.querySelector('[data-origin-label="source:hillsboro"] text')
  ).toHaveTextContent('×160')
  const start = projectRequestOrigin(source),
    end = projectRequestOrigin(dallas)
  for (const path of paths) {
    expect(path.startsWith(`M ${start.x} ${start.y} `)).toBe(true)
    expect(path.endsWith(`L ${end.x} ${end.y}`)).toBe(true)
  }
  const heads = container.querySelectorAll<SVGElement>('[data-origin-dots]')
  expect(heads).toHaveLength(paths.length)
  for (const dot of heads) {
    expect(Number.parseFloat(dot.style.animationDelay)).toBeGreaterThanOrEqual(
      0
    )
    expect(
      Number.parseFloat(dot.style.animationDelay) +
        Number.parseFloat(dot.style.animationDuration)
    ).toBeLessThan(3000)
  }
})
