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
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'
import { formatTimestampToDate } from '@/lib/format'
import { ROLE } from '@/lib/roles'
import { useAuthStore } from '@/stores/auth-store'

import { SystemInstancesPanel } from '../components/system-instances-panel'
import type {
  NodeSync,
  NodeSyncTopicState,
  SatelliteSyncLane,
  SystemInstance,
  SystemInstanceStatus,
} from '../types'

const synced: NodeSyncTopicState = {
  synced: true,
  applied_at: 1730650000,
  error: '',
  errors: {},
}
const lagging: NodeSyncTopicState = { ...synced, synced: false, applied_at: 0 }
const applied = { revision: 1, applied_at: 1730650000 }

function instance(
  name: string,
  status: SystemInstanceStatus,
  withSync = true
): SystemInstance {
  return {
    node_name: name,
    status,
    stale_after_seconds: 90,
    started_at: 1730640000,
    last_seen_at: 1730650000,
    info: withSync ? { sync: { options: applied } } : {},
  }
}

const instances = [
  instance('node-a', 'online'),
  instance('node-b', 'online'),
  instance('node-c', 'online'),
  instance('node-d', 'stale'),
  instance('node-e', 'online', false),
]

const sync: NodeSync = {
  topics: ['options', 'plugins', 'search_index'].map((topic) => ({
    topic,
    revision: 1,
    updated_at: 1730650000,
    updated_by: 'node-a',
  })),
  nodes: [
    {
      node_name: 'node-a',
      online: true,
      topics: { options: synced, plugins: synced, search_index: synced },
    },
    {
      node_name: 'node-b',
      online: true,
      topics: { options: synced, plugins: lagging, search_index: synced },
    },
    {
      node_name: 'node-c',
      online: true,
      topics: {
        options: synced,
        plugins: { ...synced, errors: { incho: 'missing export' } },
        search_index: { ...lagging, error: 'index busy' },
      },
    },
    {
      node_name: 'node-d',
      online: false,
      topics: { options: synced, plugins: synced, search_index: synced },
    },
    {
      node_name: 'node-e',
      online: true,
      topics: { options: lagging, plugins: lagging, search_index: lagging },
    },
  ],
}

let responseInstances = instances
let responseSync = sync

beforeEach(() => {
  responseSync = sync
  responseInstances = instances
  vi.spyOn(Date, 'now').mockReturnValue(1730650000 * 1000)
  vi.spyOn(globalThis, 'fetch').mockImplementation(
    async () =>
      new Response('<html></html>', {
        headers: { 'content-type': 'text/html' },
      })
  )
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'root', role: ROLE.SUPER_ADMIN })
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    if (url === '/api/system-info/instances') {
      return { data: { success: true, message: '', data: responseInstances } }
    }
    if (url === '/api/system-info/sync') {
      return { data: { success: true, message: '', data: responseSync } }
    }
    throw new Error(`Unexpected GET ${url}`)
  })
})

afterEach(() => {
  useAuthStore.getState().auth.setUser(null)
  vi.restoreAllMocks()
})

function renderPanel() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  render(
    <QueryClientProvider client={client}>
      <SystemInstancesPanel />
    </QueryClientProvider>
  )
}

async function syncCells() {
  await waitFor(() =>
    expect(screen.getAllByRole('row')[1]).toHaveTextContent('Synced')
  )
  const headers = screen.getAllByRole('columnheader')
  const column = headers.findIndex(
    (header) => header.textContent === 'Sync status'
  )
  return Object.fromEntries(
    screen
      .getAllByRole('row')
      .slice(1)
      .map((row) => {
        const cells = within(row).getAllByRole('cell')
        return [cells[0].textContent?.match(/node-\w/)?.[0], cells[column]]
      })
  )
}

test('the sync column shows each online node as synced, updating or failed', async () => {
  renderPanel()
  const cells = await syncCells()

  expect(cells['node-a']).toHaveTextContent('Synced')
  expect(cells['node-b']).toHaveTextContent('Updating')
  expect(cells['node-c']).toHaveTextContent('Update failed')
})

const received = {
  started_at: 1730649200,
  updated_at: 1730650000,
  last_success_at: 1730649999,
  last_failure_at: 0,
  batches: 240,
  events: 0,
  window_seconds: 5,
  window_batches: 15,
  window_events: 0,
  failed: false,
}

test('a synced configuration does not hide a primary trace import backlog', async () => {
  const user = userEvent.setup()
  const queue = {
    batches: 23280,
    bytes: 20_000_000_000,
    max_bytes: 80_000_000_000,
    oldest_at: 1730646400,
  }
  responseSync = {
    ...sync,
    nodes: sync.nodes.map((node) =>
      node.node_name === 'node-a'
        ? {
            ...node,
            trace_inbox: {
              receive: received,
              import: {
                ...received,
                window_batches: 31,
                window_events: 670,
                batches: 562,
                events: 17500,
                queue,
              },
            },
          }
        : node
    ),
  }
  renderPanel()
  const cells = await syncCells()
  const primary = within(cells['node-a'])
  expect(primary.getByText('Configuration sync')).toBeInTheDocument()
  const status = primary.getByRole('button', { name: 'Trace import progress' })
  expect(status).toHaveTextContent('23,280')
  expect(status).toHaveTextContent('3 batches/s')
  expect(status).toHaveTextContent('6.2 batches/s')
  expect(cells['node-b']).not.toHaveTextContent('Pending batches')
  await user.click(status)
  const details = within(
    screen.getByRole('dialog', { name: 'Trace import progress' })
  )
  expect(details.getByText('Oldest pending batch')).toBeInTheDocument()
  expect(details.getByText('20 GB / 80 GB')).toBeInTheDocument()
  expect(
    details.getByRole('progressbar', { name: 'Queue storage' })
  ).toHaveAttribute('aria-valuenow', '25')
  expect(
    details.getByRole('region', { name: 'Trace import' })
  ).toHaveTextContent('17,500 · 134 events/s')
  expect(
    details.getByRole('region', { name: 'Trace reception' })
  ).toHaveTextContent('240')
})

test('unavailable, stale and stalled primary import reports never show an empty queue', async () => {
  responseSync = {
    ...sync,
    nodes: sync.nodes.map((node, i) => ({
      ...node,
      trace_inbox: {
        receive: received,
        import:
          i === 0
            ? undefined
            : {
                ...received,
                updated_at: i === 1 ? 1730649950 : 1730650000,
                last_success_at: 1730649670,
                window_batches: 0,
                queue: {
                  batches: i === 1 ? 0 : 7,
                  bytes: i === 1 ? 0 : 7300,
                  max_bytes: 8000,
                  oldest_at: i === 1 ? 0 : 1730649600,
                },
              },
      },
    })),
  }
  renderPanel()
  const cells = await syncCells()
  expect(cells['node-a']).toHaveTextContent('Not reported')
  expect(cells['node-b']).toHaveTextContent('Sync report is stale.')
  expect(cells['node-b']).not.toHaveTextContent('0 batches/s')
  expect(cells['node-c']).toHaveTextContent('No recent imports')
  for (const name of ['node-a', 'node-b', 'node-c']) {
    expect(cells[name]).not.toHaveTextContent('No pending batches')
  }
})

test('an offline node or one that reports no sync shows a dash', async () => {
  renderPanel()
  const cells = await syncCells()

  expect(cells['node-d']).toHaveTextContent(/^-$/)
  expect(cells['node-e']).toHaveTextContent(/^-$/)
})

test('hovering a node lists each topic with its state and failures', async () => {
  const user = userEvent.setup()
  renderPanel()
  const cells = await syncCells()

  await user.hover(within(cells['node-c']).getByText('Update failed'))

  const tooltip = await waitFor(() => {
    const content = document.querySelector('[data-slot="tooltip-content"]')
    expect(content).not.toBeNull()
    return content as HTMLElement
  })
  const topics = within(tooltip).getAllByRole('listitem')
  expect(topics.map((topic) => topic.textContent)).toEqual([
    'SettingsSynced',
    'PluginsUpdate failedincho: missing export',
    'search_indexUpdate failedindex busy',
  ])
})

test.each(['online', 'stale'] as const)(
  'a %s satellite shows its independent database role without claiming shared-database sync',
  async (status) => {
    const satellite = instance('node-satellite', status)
    satellite.info = {
      role: { is_master: true, is_satellite: true },
      sync: { options: applied },
    }
    responseInstances = [...instances, satellite]
    const user = userEvent.setup()
    renderPanel()
    const row = await screen.findByRole('row', { name: /node-satellite/ })
    const role = within(row).getByRole('button', { name: 'Node role' })
    expect(role).toHaveTextContent('Satellite')
    expect(role).not.toHaveTextContent('master')
    expect(role).not.toHaveTextContent('worker')
    const column = screen
      .getAllByRole('columnheader')
      .findIndex((header) => header.textContent === 'Sync status')
    const cell = within(row).getAllByRole('cell')[column]
    expect(cell).not.toHaveTextContent('Synced')
    expect(cell).not.toHaveTextContent('Updating')
    expect(cell).toHaveTextContent('Not reported')
    await user.click(
      within(cell).getByRole('button', { name: 'Sync progress' })
    )
    const dialog = screen.getByRole('dialog', { name: 'Sync progress' })
    expect(
      within(dialog).getByRole('region', { name: 'Model Logs' })
    ).toHaveTextContent('Unknown')
    expect(within(dialog).queryByText('Synced')).not.toBeInTheDocument()
  }
)

test('shared-database instances retain their master and worker roles', async () => {
  responseInstances = [
    {
      ...instance('node-master', 'online'),
      info: { role: { is_master: true } },
    },
    {
      ...instance('node-worker', 'online'),
      info: { role: { is_master: false } },
    },
  ]
  renderPanel()
  const master = await screen.findByRole('row', { name: /node-master/ })
  const worker = await screen.findByRole('row', { name: /node-worker/ })
  expect(
    within(master).getByRole('button', { name: 'Node role' })
  ).toHaveTextContent('master')
  expect(
    within(worker).getByRole('button', { name: 'Node role' })
  ).toHaveTextContent('worker')
})

test('shows separate configuration, model-log and trace backlogs and a 43-minute oldest wait', async () => {
  const lane: SatelliteSyncLane = {
    active: false,
    pending_count: 0,
    last_success_at: 1730649940,
    last_failure_at: 0,
    duration_ms: 120,
    last_ack_count: 100,
  }
  const satellite = instance('node-satellite', 'online')
  satellite.info = {
    role: { is_satellite: true },
    satellite_sync: {
      updated_at: 1730650000,
      config: { ...lane, digest: 'config-revision-3' },
      logs: {
        ...lane,
        active: true,
        pending_count: 5610,
        oldest_pending_at: 1730647420,
      },
      traces: {
        ...lane,
        pending_count: 159329,
        oldest_pending_at: 1730647420,
        error_code: 'sync_failed',
        last_failure_at: 1730649990,
      },
    },
  }
  responseInstances = [satellite]
  const user = userEvent.setup()
  renderPanel()
  const row = await screen.findByRole('row', { name: /node-satellite/ })
  const trigger = within(row).getByRole('button', { name: 'Sync progress' })
  expect(row).toHaveTextContent('Model Logs5.6K')
  expect(row).toHaveTextContent('Request Trace159.3K')
  expect(trigger).toHaveTextContent('Sync failed')
  await user.click(trigger)
  const dialog = screen.getByRole('dialog', { name: 'Sync progress' })
  const configuration = within(dialog).getByRole('region', {
    name: 'Configuration sync',
  })
  const logs = within(dialog).getByRole('region', { name: 'Model Logs' })
  const traces = within(dialog).getByRole('region', { name: 'Request Trace' })
  expect(configuration).toHaveTextContent('Synced')
  expect(configuration).toHaveTextContent('config-revision-3')
  expect(logs).toHaveTextContent('Updating')
  expect(logs).toHaveTextContent('5,610')
  expect(logs).toHaveTextContent('43 minutes ago')
  expect(logs).not.toHaveTextContent('159,329')
  expect(traces).toHaveTextContent('159,329')
  expect(traces).toHaveTextContent('Trace records and chunks')
  expect(within(traces).getByRole('alert')).toHaveTextContent('Sync failed')
  for (const progress of within(dialog).getAllByRole('progressbar')) {
    expect(progress).not.toHaveAttribute('aria-valuenow')
  }
})

test.each(['stale', 'expired'] as const)(
  'marks a %s satellite report as historical rather than healthy',
  async (condition) => {
    const lane: SatelliteSyncLane = {
      active: false,
      pending_count: 0,
      last_success_at: 1730649940,
      last_failure_at: 0,
      duration_ms: 120,
      last_ack_count: 100,
    }
    const satellite = instance(
      'node-satellite',
      condition === 'stale' ? 'stale' : 'online'
    )
    satellite.info = {
      role: { is_satellite: true },
      satellite_sync: {
        updated_at: condition === 'expired' ? 1730649800 : 1730650000,
        config: lane,
        logs: lane,
        traces: lane,
      },
    }
    responseInstances = [satellite]
    const user = userEvent.setup()
    renderPanel()
    const row = await screen.findByRole('row', { name: /node-satellite/ })
    const trigger = within(row).getByRole('button', { name: 'Sync progress' })
    expect(trigger).toHaveTextContent('Sync report is stale.')
    await user.click(trigger)
    expect(
      within(screen.getByRole('dialog')).queryByText('Synced')
    ).not.toBeInTheDocument()
  }
)

test('keeps each lane check time independent and marks only its expired report stale', async () => {
  const lane: SatelliteSyncLane = {
    active: false,
    pending_count: 0,
    updated_at: 1730649990,
    last_success_at: 1730649940,
    last_failure_at: 0,
    duration_ms: 20,
    last_ack_count: 0,
    last_transfer_at_ms: 1730649940123,
  }
  const satellite = instance('node-satellite', 'online')
  satellite.info = {
    role: { is_satellite: true },
    satellite_sync: {
      updated_at: 1730650000,
      config: lane,
      logs: { ...lane, updated_at: 1730649995, active: true },
      traces: { ...lane, updated_at: 1730649700, active: true },
    },
  }
  responseInstances = [satellite]
  renderPanel()
  await userEvent.click(
    await screen.findByRole('button', { name: 'Sync progress' })
  )
  const dialog = screen.getByRole('dialog', { name: 'Sync progress' })
  const logs = within(dialog).getByRole('region', { name: 'Model Logs' })
  const traces = within(dialog).getByRole('region', { name: 'Request Trace' })
  expect(logs).toHaveTextContent('Updating')
  expect(logs).toHaveTextContent(
    `Last check time${formatTimestampToDate(1730649995)}`
  )
  expect(logs).toHaveTextContent('Last data transfer')
  expect(traces).toHaveTextContent('Sync report is stale.')
  expect(traces).not.toHaveTextContent('Updating')
  expect(traces).toHaveTextContent(
    `Last check time${formatTimestampToDate(1730649700)}`
  )
})

test('keeps missing queue counts unknown and translates safe queue errors', async () => {
  const lane: SatelliteSyncLane = {
    active: false,
    last_success_at: 1730649940,
    last_failure_at: 1730649990,
    duration_ms: 120,
    last_ack_count: 0,
    error_code: 'queue_unavailable',
  }
  const satellite = instance('node-satellite', 'online')
  satellite.info = {
    role: { is_satellite: true },
    satellite_sync: {
      updated_at: 1730650000,
      config: lane,
      logs: lane,
      traces: lane,
    },
  }
  responseInstances = [satellite]
  const user = userEvent.setup()
  renderPanel()
  await user.click(await screen.findByRole('button', { name: 'Sync progress' }))
  const logs = within(screen.getByRole('dialog')).getByRole('region', {
    name: 'Model Logs',
  })
  expect(logs).toHaveTextContent('Pending recordsUnknown')
  expect(within(logs).getByRole('alert')).toHaveTextContent(
    'Sync queue unavailable'
  )
  expect(logs).not.toHaveTextContent('queue_unavailable')
  expect(logs).not.toHaveTextContent('Synced')
})

test('shows live transfer activity without inventing completion and separates local usage initialization', async () => {
  const lane: SatelliteSyncLane = {
    active: true,
    updated_at: 1730650000,
    pending_count: 200,
    oldest_pending_at: 1730649940,
    last_success_at: 1730649999,
    last_failure_at: 0,
    duration_ms: 100,
    last_ack_count: 12,
    acknowledged_count: 800,
    rate_per_second: 20,
    bytes_per_second: 24000,
    rate_window_seconds: 60,
  }
  const satellite = instance('node-satellite', 'online')
  satellite.info = {
    role: { is_satellite: true },
    satellite_sync: {
      updated_at: 1730650000,
      config: { ...lane, active: false, pending_count: undefined },
      logs: { ...lane, pending_count: 0, active: false },
      traces: lane,
      daily_quota: {
        updated_at: 1730650000,
        ready: false,
        processed_count: 750,
        remaining_count: 250,
        total_count: 1000,
        total_count_at: 1730649940,
        pending_sync_count: 3,
        snapshot_at: 1730649998,
      },
    },
  }
  responseInstances = [satellite]
  renderPanel()
  const row = await screen.findByRole('row', { name: /node-satellite/ })
  const transfer = within(row).getByRole('progressbar', {
    name: 'Sync activity: Request Trace',
  })
  expect(transfer).not.toHaveAttribute('aria-valuenow')
  expect(
    within(row).getByRole('progressbar', {
      name: 'Local usage initialization',
    })
  ).toHaveAttribute('aria-valuenow', '75')

  await userEvent.click(
    within(row).getByRole('button', { name: 'Sync progress' })
  )
  const dialog = screen.getByRole('dialog', { name: 'Sync progress' })
  const traces = within(dialog).getByRole('region', { name: 'Request Trace' })
  expect(traces).toHaveTextContent('Confirmed since start800')
  expect(traces).toHaveTextContent('20 records/s')
  expect(traces).toHaveTextContent('24 KB/s')
  expect(traces).not.toHaveTextContent('80%')
  const daily = within(dialog).getByRole('region', {
    name: 'Local usage initialization',
  })
  expect(within(daily).getByText('750 / 1K')).toHaveAttribute(
    'title',
    expect.stringContaining('Processed / total records · Last updated')
  )
  expect(daily).toHaveTextContent('Daily usage awaiting sync3')
  expect(daily).not.toHaveTextContent('Synced')
})

test.each(['missing', 'unavailable'] as const)(
  'does not treat %s initialization counts or a stale report as completed or current throughput',
  async (state) => {
    const lane: SatelliteSyncLane = {
      active: true,
      updated_at: 1730649700,
      pending_count: 0,
      last_success_at: 1730649700,
      last_failure_at: 0,
      duration_ms: 100,
      last_ack_count: 12,
      rate_per_second: 20,
      bytes_per_second: 24000,
    }
    const satellite = instance('node-satellite', 'online')
    satellite.info = {
      role: { is_satellite: true },
      satellite_sync: {
        updated_at: 1730650000,
        config: lane,
        logs: lane,
        traces: lane,
        daily_quota:
          state === 'missing'
            ? { updated_at: 1730650000, ready: false }
            : {
                updated_at: 1730650000,
                ready: false,
                processed_count: 0,
                total_count: 0,
                remaining_count: 0,
                pending_sync_count: 0,
                error_code: 'queue_unavailable',
              },
      },
    }
    responseInstances = [satellite]
    renderPanel()
    await userEvent.click(
      await screen.findByRole('button', { name: 'Sync progress' })
    )
    const dialog = screen.getByRole('dialog', { name: 'Sync progress' })
    const traces = within(dialog).getByRole('region', { name: 'Request Trace' })
    expect(traces).not.toHaveTextContent('20 records/s')
    expect(traces).not.toHaveTextContent('24 KB/s')
    expect(within(traces).getByRole('progressbar')).not.toHaveAttribute(
      'aria-valuenow',
      '100'
    )
    const daily = within(dialog).getByRole('region', {
      name: 'Local usage initialization',
    })
    expect(daily).toHaveTextContent('Unknown')
    expect(within(daily).getByRole('progressbar')).not.toHaveAttribute(
      'aria-valuenow'
    )
    expect(daily).not.toHaveTextContent('100%')
    expect(daily).not.toHaveTextContent('0 / 0')
  }
)

test('a completed local initialization stays compact in the table while its confirmed details remain available', async () => {
  const lane: SatelliteSyncLane = {
    active: false,
    updated_at: 1730650000,
    pending_count: 0,
    last_success_at: 1730650000,
    last_failure_at: 0,
    duration_ms: 100,
    last_ack_count: 0,
  }
  const satellite = instance('node-satellite', 'online')
  satellite.info = {
    role: { is_satellite: true },
    satellite_sync: {
      updated_at: 1730650000,
      config: lane,
      logs: lane,
      traces: lane,
      daily_quota: {
        updated_at: 1730650000,
        ready: true,
        processed_count: 0,
        total_count: 0,
        remaining_count: 0,
        pending_sync_count: 0,
      },
    },
  }
  responseInstances = [satellite]
  renderPanel()
  const row = await screen.findByRole('row', { name: /node-satellite/ })
  const summary = within(row).getByRole('region', {
    name: 'Local usage initialization',
  })
  expect(summary).toHaveTextContent('Ready')
  expect(within(summary).queryByRole('progressbar')).not.toBeInTheDocument()
  await userEvent.click(
    within(row).getByRole('button', { name: 'Sync progress' })
  )
  const detail = within(screen.getByRole('dialog')).getByRole('region', {
    name: 'Local usage initialization',
  })
  expect(within(detail).getByRole('progressbar')).toHaveAttribute(
    'aria-valuenow',
    '100'
  )
  expect(detail).toHaveTextContent('Daily usage awaiting sync0')
})

test('lists separate process versions, drain counts and confirmed stops under the logical node', async () => {
  const legacy = instance('old-node', 'online', false)
  const starting = instance('node-1/gateway/new', 'online', false)
  starting.info = {
    node: { name: 'node-1' },
    component: {
      name: 'gateway',
      instance: 'new',
      state: 'starting',
      state_changed_at: 1730649998,
      active_requests: 0,
    },
    runtime: { version: 'gateway-v2' },
  }
  const draining = instance('node-1/gateway/old', 'online', false)
  draining.info = {
    node: { name: 'node-1' },
    component: {
      name: 'gateway',
      instance: 'old',
      state: 'draining',
      active_requests: 2,
    },
    runtime: { version: 'gateway-v1' },
  }
  const stopped = instance('node-1/sync/logs', 'stale', false)
  stopped.info = {
    node: { name: 'node-1' },
    component: {
      name: 'sync',
      lane: 'logs',
      instance: 'stopped-sync',
      state: 'stopped',
      active_requests: 0,
    },
    runtime: { version: 'sync-v1' },
  }
  responseInstances = [legacy, stopped, starting, draining]
  vi.mocked(fetch).mockImplementation(async () =>
    Response.json({
      success: true,
      data: {
        version: 'web-v2',
        previous_version: 'web-v1',
        published_at: 1730648000,
      },
    })
  )
  renderPanel()
  const first = await screen.findByRole('row', { name: /gateway-v2/ })
  const old = screen.getByRole('row', { name: /gateway-v1/ })
  const finished = screen.getByRole('row', { name: /sync-v1/ })
  const activeIndex = screen
    .getAllByRole('columnheader')
    .findIndex((header) => header.textContent === 'Active requests')
  expect(first).toHaveTextContent('node-1')
  expect(first).toHaveTextContent('Starting')
  expect(first).toHaveTextContent(formatTimestampToDate(1730649998))
  expect(within(first).getAllByRole('cell')[activeIndex]).toHaveTextContent(
    /^0$/
  )
  expect(old).toHaveTextContent('Draining')
  expect(within(old).getAllByRole('cell')[activeIndex]).toHaveTextContent(/^2$/)
  expect(finished).toHaveTextContent('sync / logs')
  expect(finished).toHaveTextContent('Stopped')
  expect(within(finished).getAllByRole('cell')[activeIndex]).toHaveTextContent(
    /^—$/
  )
  expect(screen.getByRole('row', { name: /old-node/ })).toHaveTextContent(
    'Not reported'
  )
  expect(screen.getByText('Auto-refreshing every 5s')).toBeInTheDocument()
  const release = await screen.findByLabelText('Web release for this site')
  expect(release).toHaveTextContent('web-v2')
  expect(release).toHaveTextContent('web-v1')
  expect(release).toHaveTextContent(formatTimestampToDate(1730648000))
  expect(first).not.toHaveTextContent('web-v2')
})

test.each(['online', 'stale'] as const)(
  'an %s satellite keeps each component heartbeat independent',
  async (status) => {
    const satellite = instance('satellite-west', status, false)
    satellite.info = {
      role: { is_satellite: true },
      components: [
        {
          component: {
            name: 'gateway',
            instance: 'new-gateway',
            state: 'ready',
            active_requests: 5,
          },
          runtime: { version: 'gw-local-v2' },
          last_seen_at: 1730649998,
        },
        {
          component: {
            name: 'sync',
            lane: 'logs',
            instance: 'missing-sync',
            state: 'draining',
            active_requests: 3,
          },
          runtime: { version: 'sync-local-v1' },
          last_seen_at: 1730649800,
        },
        {
          component: { name: 'jobs', instance: 'old-jobs', state: 'stopped' },
          runtime: { version: 'jobs-local-v1' },
          last_seen_at: 1730649800,
        },
        {
          component: { name: 'trace', instance: 'unreported' },
          runtime: { version: 'trace-local-v1' },
          last_seen_at: 1730649999,
        },
      ],
    }
    responseInstances = [satellite]
    renderPanel()
    const table = await screen.findByRole('table', {
      name: 'Components on satellite-west',
    })
    const rows = within(table)
    const gateway = rows.getByRole('row', { name: /gw-local-v2/ })
    const missing = rows.getByRole('row', { name: /missing-sync/ })
    expect(gateway).toHaveTextContent(status === 'online' ? 'Ready' : 'stale')
    expect(within(gateway).getAllByRole('cell')[3]).toHaveTextContent(
      status === 'online' ? /^5$/ : /^—$/
    )
    expect(missing).toHaveTextContent('stale')
    expect(missing).not.toHaveTextContent('Draining')
    expect(within(missing).getAllByRole('cell')[3]).toHaveTextContent(/^—$/)
    expect(rows.getByRole('row', { name: /old-jobs/ })).toHaveTextContent(
      'Stopped'
    )
    expect(rows.getByRole('row', { name: /unreported/ })).toHaveTextContent(
      status === 'online' ? 'Not reported' : 'stale'
    )
    expect(
      await screen.findByLabelText('Web release for this site')
    ).toHaveTextContent('Not reported')
  }
)

test('a version-only web manifest works independently of a legacy server', async () => {
  vi.mocked(fetch).mockImplementation(async () =>
    Response.json({ success: true, data: { version: 'web-only' } })
  )
  renderPanel()
  const release = await screen.findByLabelText('Web release for this site')
  expect(release).toHaveTextContent('web-only')
  expect(release).not.toHaveTextContent('Published at')
  expect(release).not.toHaveTextContent('Previous version')
  expect(
    screen.queryByRole('columnheader', { name: 'Active requests' })
  ).not.toBeInTheDocument()
})
