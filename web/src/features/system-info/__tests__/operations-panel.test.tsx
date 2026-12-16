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
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'
import { ROLE } from '@/lib/roles'
import { STATUS_QUERY_KEY, STATUS_STORAGE_KEY } from '@/lib/status-query'
import { Route as OperationsRoute } from '@/routes/_authenticated/operations'
import { useAuthStore } from '@/stores/auth-store'
import { useSystemConfigStore } from '@/stores/system-config-store'

import { OperationsComponents } from '../components/operations-components'
import { OperationsPanel } from '../components/operations-panel'
import type { OperationRun, OperationTarget } from '../operations-api'
import type { SystemInstance } from '../types'

const target: OperationTarget = {
  target_id: 'home-web',
  node_name: 'ran-110',
  component: 'web',
  lane: 'public',
  current_version: 'v1',
  active_instance: 'v1:digest',
  last_seen_at: 1730650000,
  runtime_state: null,
  active_requests: null,
  capabilities: ['publish', 'rollback'],
  blocked_reason: null,
}
const run: OperationRun = {
  run_id: 'abc123',
  target_id: target.target_id,
  node_name: target.node_name,
  component: 'web',
  lane: 'public',
  release_id: 'next',
  from_version: 'v1',
  to_version: 'v2',
  direction: 'apply',
  status: 'ready',
  phase: 'preflight',
  revision: 3,
  actor_id: 1,
  created_at: 1730650000,
  updated_at: 1730650000,
  gate_checks: [
    { name: 'Release preflight', passed: true, code: 'preflight_passed' },
  ],
  pending_requests: null,
  pending_connections: null,
  last_error_code: null,
  allowed_actions: ['apply', 'pause'],
  events: [
    { action: 'create', actor_id: 1, at: 1730650000, phase: 'preflight' },
  ],
}
let client: QueryClient
let enabled: boolean
let currentTarget: OperationTarget
let additionalTargets: OperationTarget[]
let currentRun: OperationRun
let runs: OperationRun[]
let method: 'session' | 'password'
let failAction: boolean
let instances: SystemInstance[]
let failInstances: boolean
let serverAddress: unknown

const enterOperations = OperationsRoute.options.beforeLoad as (options: {
  context: { queryClient: QueryClient }
  location?: { href: string }
}) => Promise<void>

beforeEach(() => {
  localStorage.removeItem(STATUS_STORAGE_KEY)
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
  vi.stubGlobal('crypto', {
    getRandomValues: globalThis.crypto.getRandomValues.bind(globalThis.crypto),
  })
  vi.stubGlobal(
    'fetch',
    vi.fn(
      async () =>
        new Response(
          JSON.stringify({
            success: true,
            data: { version: 'web-current', previous_version: 'web-previous' },
          }),
          { headers: { 'content-type': 'application/json' } }
        )
    )
  )
  enabled = true
  currentTarget = structuredClone(target)
  additionalTargets = []
  currentRun = structuredClone(run)
  runs = []
  method = 'session'
  failAction = false
  instances = []
  failInstances = false
  serverAddress = undefined
  client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  })
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'root', role: ROLE.SUPER_ADMIN })
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    if (url === '/api/status') {
      return {
        data: { success: true, data: { server_address: serverAddress } },
      }
    }
    if (url === '/api/system-info/instances') {
      return {
        data: {
          success: !failInstances,
          message: failInstances ? 'Inventory unavailable' : '',
          data: instances,
        },
      }
    }
    if (url === '/api/operations/targets') {
      return {
        data: {
          success: true,
          enabled,
          data: enabled ? [currentTarget, ...additionalTargets] : [],
        },
      }
    }
    if (url === '/api/operations/releases') {
      return {
        data: {
          success: true,
          data: [
            {
              release_id: 'next',
              version: 'v2',
              artifact_digest: 'digest',
              compatible: true,
              blocked_reason: null,
            },
          ],
        },
      }
    }
    if (url === '/api/operations/runs') {
      return { data: { success: true, data: runs } }
    }
    if (url === '/api/verify/methods') {
      return {
        data: {
          success: true,
          data: {
            scope: 'operations.release',
            methods: [{ method, available: true }],
            oauth_providers: [],
            password_encryption_enabled: false,
          },
        },
      }
    }
    throw new Error(`Unexpected GET ${url}`)
  })
  vi.spyOn(api, 'post').mockImplementation(async (url, body) => {
    if (url === '/api/operations/runs') {
      runs = [currentRun]
      return { data: { success: true, data: currentRun } }
    }
    if (url === '/api/verify') {
      return {
        data: {
          success: true,
          data: {
            scope: 'operations.release',
            method,
            proof_token: 'one-use-proof',
            expires_at: Math.floor(Date.now() / 1000) + 60,
          },
        },
      }
    }
    if (url === '/api/operations/runs/abc123/actions') {
      if (failAction) {
        return {
          data: {
            success: false,
            message: 'Operations run changed. Refresh and try again.',
          },
        }
      }
      currentRun = {
        ...currentRun,
        status: 'running',
        phase: 'checking',
        revision: 4,
        allowed_actions: ['pause'],
      }
      runs = [currentRun]
      return { data: { success: true, data: currentRun } }
    }
    throw new Error(`Unexpected POST ${url} ${String(body)}`)
  })
})

afterEach(() => {
  cleanup()
  client.clear()
  useAuthStore.getState().auth.setUser(null)
  vi.restoreAllMocks()
  vi.unstubAllGlobals()
  localStorage.removeItem(STATUS_STORAGE_KEY)
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
})

function renderPanel() {
  render(
    <QueryClientProvider client={client}>
      <OperationsPanel />
    </QueryClientProvider>
  )
}

test('an unconnected executor never offers preflight or reports an empty success', async () => {
  enabled = false
  renderPanel()
  expect(
    await screen.findByText('Operations executor is not connected.')
  ).toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: 'Run preflight' })
  ).not.toBeInTheDocument()
  expect(api.post).not.toHaveBeenCalled()
  expect(api.get).not.toHaveBeenCalledWith(
    '/api/operations/runs',
    expect.anything()
  )
})

test('observe targets remain read-only and unknown pending counts remain unreported', async () => {
  currentTarget.capabilities = []
  currentTarget.blocked_reason =
    'Release execution is not available for this target.'
  runs = [currentRun]
  renderPanel()
  expect(
    await screen.findByText(
      'Release execution is not available for this target.'
    )
  ).toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: 'Run preflight' })
  ).not.toBeInTheDocument()
  expect(
    await screen.findByRole('button', { name: 'Publish release' })
  ).toBeDisabled()
  expect(screen.getByText('Pending requests').parentElement).toHaveTextContent(
    'Not reported'
  )
  expect(
    screen.getByText('Pending connections').parentElement
  ).toHaveTextContent('Not reported')
})

test('preflight binds the observed instance and publication uses one proof bound to the confirmed revision', async () => {
  renderPanel()
  await screen.findByRole('option', { name: 'v2' })
  await userEvent.selectOptions(
    screen.getByLabelText('Release version'),
    'next'
  )
  await userEvent.click(screen.getByRole('button', { name: 'Run preflight' }))
  await screen.findByRole('button', { name: 'Publish release' })
  expect(api.post).toHaveBeenCalledWith(
    '/api/operations/runs',
    expect.objectContaining({
      target_id: 'home-web',
      release_id: 'next',
      expected_instance: 'v1:digest',
      request_id: expect.any(String),
    }),
    expect.objectContaining({
      headers: {
        'X-Operations-Request': '1',
        'Content-Type': 'application/json',
      },
      singleUseAuthorization: true,
    })
  )
  await userEvent.click(screen.getByRole('button', { name: 'Publish release' }))
  const confirmation = screen.getByRole('alertdialog')
  expect(confirmation).toHaveTextContent('v1 → v2')
  await userEvent.click(
    within(confirmation).getByRole('button', { name: 'Publish release' })
  )
  await waitFor(() =>
    expect(api.post).toHaveBeenCalledWith(
      '/api/operations/runs/abc123/actions',
      expect.objectContaining({ action: 'apply', expected_revision: 3 }),
      expect.objectContaining({
        headers: {
          'X-Operations-Request': '1',
          'Content-Type': 'application/json',
          'X-Security-Proof': 'one-use-proof',
        },
        singleUseAuthorization: true,
      })
    )
  )
  const verification = vi
    .mocked(api.post)
    .mock.calls.find(([url]) => url === '/api/verify')
  const submission = vi
    .mocked(api.post)
    .mock.calls.find(([url]) => url === '/api/operations/runs/abc123/actions')
  expect(verification?.[1]).toMatchObject({
    scope: 'operations.release',
    context: {
      ...(submission?.[1] as Record<string, unknown>),
      run_id: 'abc123',
    },
  })
  expect((await screen.findAllByText('Running')).length).toBeGreaterThan(0)
  expect(submission?.[1]).toMatchObject({
    request_id: expect.stringMatching(/^ops-[A-Za-z0-9_-]+$/),
  })
  expect(
    screen.queryByRole('button', { name: 'Roll back release' })
  ).not.toBeInTheDocument()
})

test('cancelling verification leaves the release unchanged and sends no action', async () => {
  method = 'password'
  runs = [currentRun]
  renderPanel()
  await userEvent.click(
    await screen.findByRole('button', { name: 'Publish release' })
  )
  await userEvent.click(
    within(screen.getByRole('alertdialog')).getByRole('button', {
      name: 'Publish release',
    })
  )
  const dialog = await screen.findByRole('dialog', { name: 'Publish release' })
  await userEvent.click(within(dialog).getByRole('button', { name: 'Cancel' }))
  expect(
    vi
      .mocked(api.post)
      .mock.calls.filter(([url]) => String(url).endsWith('/actions'))
  ).toHaveLength(0)
})

test('a rejected revision is shown without retrying the one-use action', async () => {
  failAction = true
  runs = [currentRun]
  renderPanel()
  await userEvent.click(
    await screen.findByRole('button', { name: 'Publish release' })
  )
  await userEvent.click(
    within(screen.getByRole('alertdialog')).getByRole('button', {
      name: 'Publish release',
    })
  )
  expect(await screen.findByRole('alert')).toHaveTextContent(
    'Operations run changed. Refresh and try again.'
  )
  expect(
    vi
      .mocked(api.post)
      .mock.calls.filter(([url]) => String(url).endsWith('/actions'))
  ).toHaveLength(1)
})

test('rollback confirmation shows the actual reverse version direction', async () => {
  currentRun = {
    ...currentRun,
    status: 'completed',
    allowed_actions: ['rollback'],
  }
  runs = [currentRun]
  renderPanel()
  await userEvent.click(
    await screen.findByRole('button', { name: 'Roll back release' })
  )
  expect(screen.getByRole('alertdialog')).toHaveTextContent('v2 → v1')
  expect(api.post).not.toHaveBeenCalled()
})

test('component inventory groups nodes and selecting a read-only component hides release actions', async () => {
  additionalTargets = [
    {
      ...target,
      target_id: 'us-gateway',
      node_name: 'ran-us2',
      component: 'gateway',
      lane: '',
      current_version: 'runtime-v3',
      active_instance: 'instance-3',
      runtime_state: 'draining',
      last_seen_at: Math.floor(Date.now() / 1000),
      active_requests: 4,
      capabilities: [],
      blocked_reason: 'Release execution is not available for this target.',
    },
  ]
  renderPanel()
  const region = await screen.findByRole('region', {
    name: 'Components on ran-us2',
  })
  expect(within(region).getByText('runtime-v3')).toBeInTheDocument()
  expect(within(region).getByText('Draining')).toBeInTheDocument()
  expect(within(region).getByText('4')).toBeInTheDocument()
  const select = within(region).getByRole('button', {
    name: 'Manage gateway on ran-us2',
  })
  select.focus()
  await userEvent.keyboard('{Enter}')
  expect(select).toHaveAttribute('aria-pressed', 'true')
  expect(screen.getByLabelText('Target')).toHaveValue('us-gateway')
  expect(
    screen.queryByRole('button', { name: 'Run preflight' })
  ).not.toBeInTheDocument()
  expect(api.post).not.toHaveBeenCalled()
})

test('stale component inventory does not report old request counts as live', async () => {
  currentTarget.runtime_state = 'ready'
  currentTarget.active_requests = 9
  renderPanel()
  const region = await screen.findByRole('region', {
    name: 'Components on ran-110',
  })
  expect(within(region).getByText('stale')).toBeInTheDocument()
  expect(within(region).queryByText('9')).not.toBeInTheDocument()
})

test('heartbeat inventory preserves mixed versions and draining instances without granting operations', async () => {
  const now = Math.floor(Date.now() / 1000)
  instances = [
    {
      node_name: 'home-process',
      status: 'online',
      stale_after_seconds: 90,
      started_at: now - 20,
      last_seen_at: now,
      info: { node: { name: 'ran-110' }, runtime: { version: 'ran-9a' } },
    },
    {
      node_name: 'canary-process',
      status: 'online',
      stale_after_seconds: 90,
      started_at: now - 20,
      last_seen_at: now,
      info: {
        node: { name: 'ran-120-split' },
        component: {
          name: 'gateway',
          instance: 'canary-old',
          state: 'draining',
          active_requests: 7,
        },
        runtime: { version: 'ran-1e091' },
      },
    },
    {
      node_name: 'us-heartbeat',
      status: 'online',
      stale_after_seconds: 90,
      started_at: now - 20,
      last_seen_at: now,
      info: {
        node: { name: 'ran-us2' },
        components: [
          {
            component: {
              name: 'sync',
              lane: 'logs',
              instance: 'sync-old',
              state: 'ready',
              active_requests: 99,
            },
            runtime: { version: 'ran-old' },
            last_seen_at: now - 120,
          },
          {
            component: {
              name: 'sync',
              lane: 'logs',
              instance: 'sync-new',
              state: 'ready',
              active_requests: 2,
            },
            runtime: { version: 'ran-9a' },
            last_seen_at: now,
          },
        ],
      },
    },
  ]
  client.setQueryData(['system-info', 'instances'], structuredClone(instances))
  render(
    <QueryClientProvider client={client}>
      <OperationsComponents />
    </QueryClientProvider>
  )
  const home = await screen.findByRole('region', {
    name: 'Components on ran-110',
  })
  expect(await screen.findByText('web-current')).toBeInTheDocument()
  expect(screen.getByText('web-previous')).toBeInTheDocument()
  expect(within(home).getByText('ran-9a')).toBeInTheDocument()
  expect(within(home).getByText('Node summary')).toBeInTheDocument()
  expect(within(home).getByText('Online')).toBeInTheDocument()
  expect(
    within(home).getByText('Component lifecycle not reported')
  ).toBeInTheDocument()
  expect(within(home).queryByText('Ready')).not.toBeInTheDocument()
  const canary = screen.getByRole('region', {
    name: 'Components on ran-120-split',
  })
  expect(within(canary).getByText('ran-1e091')).toBeInTheDocument()
  expect(within(canary).getByText('Draining')).toBeInTheDocument()
  expect(within(canary).getByText('7')).toBeInTheDocument()
  const us = screen.getByRole('region', { name: 'Components on ran-us2' })
  expect(within(us).getAllByRole('row')).toHaveLength(3)
  expect(within(us).getByText('stale')).toBeInTheDocument()
  expect(within(us).queryByText('99')).not.toBeInTheDocument()
  expect(within(us).getByText('2')).toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: /Manage|Run preflight|Publish/ })
  ).not.toBeInTheDocument()
  expect(api.post).not.toHaveBeenCalled()
})

test('inventory refresh retains last known versions as stale on failure and recovers without granting actions', async () => {
  const now = Math.floor(Date.now() / 1000)
  instances = [
    {
      node_name: 'worker',
      status: 'online',
      stale_after_seconds: 90,
      started_at: now,
      last_seen_at: now,
      info: {
        node: { name: 'ran-120-split' },
        component: {
          name: 'trace',
          instance: 'worker',
          state: 'ready',
          active_requests: 3,
        },
        runtime: { version: 'old-version' },
      },
    },
  ]
  render(
    <QueryClientProvider client={client}>
      <OperationsComponents />
    </QueryClientProvider>
  )
  expect(await screen.findByText('old-version')).toBeInTheDocument()
  failInstances = true
  await userEvent.click(screen.getByRole('button', { name: 'Refresh' }))
  expect(await screen.findByText('Inventory unavailable')).toBeInTheDocument()
  expect(screen.getByText('old-version')).toBeInTheDocument()
  expect(screen.getByText('stale')).toBeInTheDocument()
  expect(screen.queryByText('3')).not.toBeInTheDocument()
  failInstances = false
  instances = [
    {
      ...instances[0],
      info: {
        ...instances[0].info,
        runtime: { ...instances[0].info?.runtime, version: 'new-version' },
      },
    },
  ]
  await userEvent.click(screen.getByRole('button', { name: 'Refresh' }))
  expect(await screen.findByText('new-version')).toBeInTheDocument()
  expect(screen.queryByText('stale')).not.toBeInTheDocument()
  expect(screen.getByText('3')).toBeInTheDocument()
  expect(api.post).not.toHaveBeenCalled()
})

test.each([
  ['verified', 'Current release verified'],
  ['failed', 'Current release could not be verified.'],
  ['expired', 'stale'],
  ['legacy', 'Not reported'],
] as const)(
  'a %s static release does not claim process readiness',
  async (state, label) => {
    currentTarget.last_seen_at = Math.floor(Date.now() / 1000)
    if (state !== 'legacy') {
      Object.assign(currentTarget, { adapter: 'static_web' })
    }
    if (state === 'failed') {
      currentTarget.current_version = null
      currentTarget.active_instance = null
      currentTarget.last_seen_at = null
      currentTarget.capabilities = []
      currentTarget.blocked_reason = 'Current release could not be verified.'
    } else if (state === 'expired') {
      currentTarget.last_seen_at -= 120
    }
    renderPanel()
    const region = await screen.findByRole('region', {
      name: 'Components on ran-110',
    })
    const row = within(region).getAllByRole('row')[1]
    expect(within(row).getByText(label)).toBeInTheDocument()
    expect(within(row).queryByText('Ready')).not.toBeInTheDocument()
    expect(within(row).getAllByRole('cell')[3]).toHaveTextContent(/^—$/)
    if (state !== 'legacy') {
      expect(within(region).getByText('Last checked')).toBeInTheDocument()
    }
    if (state !== 'verified') {
      expect(
        within(row).queryByText('Current release verified')
      ).not.toBeInTheDocument()
    }
    expect(api.post).not.toHaveBeenCalled()
  }
)

test('an expired node-only heartbeat keeps its version without claiming component readiness', async () => {
  const now = Math.floor(Date.now() / 1000)
  instances = [
    {
      node_name: 'us-process',
      status: 'stale',
      stale_after_seconds: 90,
      started_at: now - 200,
      last_seen_at: now - 120,
      info: { node: { name: 'ran-us2' }, runtime: { version: 'node-version' } },
    },
  ]
  render(
    <QueryClientProvider client={client}>
      <OperationsComponents />
    </QueryClientProvider>
  )
  const region = await screen.findByRole('region', {
    name: 'Components on ran-us2',
  })
  expect(within(region).getByText('Node summary')).toBeInTheDocument()
  expect(within(region).getByText('node-version')).toBeInTheDocument()
  expect(within(region).getByText('stale')).toBeInTheDocument()
  expect(
    within(region).getByText('Component lifecycle not reported')
  ).toBeInTheDocument()
  expect(within(region).queryByText('Online')).not.toBeInTheDocument()
  expect(within(region).queryByText('Ready')).not.toBeInTheDocument()
  expect(within(region).getAllByRole('row')[1].children[3]).toHaveTextContent(
    /^—$/
  )
  expect(api.post).not.toHaveBeenCalled()
})

test.each([
  ['canary_pause_required', 'Pending'],
  ['artifact_changed', 'Failed'],
] as const)(
  'a false %s preflight gate preserves its exact pending or failure meaning',
  async (code, label) => {
    currentRun.gate_checks = [
      { name: 'Release preflight', passed: false, code },
    ]
    runs = [currentRun]
    renderPanel()
    const gates = await screen.findByRole('list', { name: 'Release preflight' })
    expect(within(gates).getByText(label)).toBeInTheDocument()
    expect(within(gates).queryByText('Passed')).not.toBeInTheDocument()
    if (code === 'canary_pause_required') {
      expect(gates).toHaveTextContent(
        'Canary sampling will be paused before the full release preflight.'
      )
      expect(within(gates).queryByText('Failed')).not.toBeInTheDocument()
    } else {
      expect(within(gates).queryByText('Pending')).not.toBeInTheDocument()
    }
    expect(api.post).not.toHaveBeenCalled()
  }
)

test('operations navigation refreshes stale status and leaves the HTTP origin before calling its legacy executor', async () => {
  serverAddress = 'https://operations.example.com'
  client.setQueryData(
    STATUS_QUERY_KEY,
    { server_address: 'https://stale.example.com' },
    { updatedAt: Date.now() - 600_000 }
  )
  localStorage.setItem(
    STATUS_STORAGE_KEY,
    JSON.stringify({ server_address: 'https://stored.example.com' })
  )
  vi.stubGlobal('window', {
    location: new URL(
      'http://gateway.example.com/operations?token=private#proof'
    ),
    localStorage,
  })

  await expect(
    enterOperations({
      context: { queryClient: client },
      location: { href: '/operations?token=private#proof' },
    })
  ).rejects.toMatchObject({
    options: {
      href: 'https://operations.example.com/operations/',
      replace: true,
    },
  })
  expect(api.get).toHaveBeenCalledTimes(1)
  expect(api.get).toHaveBeenCalledWith('/api/status')
  expect(api.post).not.toHaveBeenCalled()
})

test.each([
  'https://operations.example.com',
  'https://OPERATIONS.example.com:443/',
])(
  'operations navigation stays on its configured HTTPS origin %s',
  async (address) => {
    serverAddress = address
    vi.stubGlobal('window', {
      location: new URL('https://operations.example.com/operations/'),
      localStorage,
    })

    await expect(
      enterOperations({ context: { queryClient: client } })
    ).resolves.toBeUndefined()
    expect(api.get).toHaveBeenCalledWith('/api/status')
    expect(api.post).not.toHaveBeenCalled()
  }
)

test.each([
  undefined,
  123,
  '',
  'not a URL',
  'http://operations.example.com',
  '//operations.example.com',
  'javascript:alert(1)',
  'https://user:password@operations.example.com',
  'https://@operations.example.com',
  'https://operations.example.com/path/..',
  'https://operations.example.com?token=private',
  'https://operations.example.com#proof',
  'https:\\operations.example.com',
  'https://operations.example.com\n.attacker.example',
])(
  'operations navigation keeps the existing isolation for an invalid origin %s',
  async (address) => {
    serverAddress = address

    await expect(
      enterOperations({ context: { queryClient: client } })
    ).resolves.toBeUndefined()
    expect(api.get).toHaveBeenCalledTimes(1)
    expect(api.get).toHaveBeenCalledWith('/api/status')
    expect(api.post).not.toHaveBeenCalled()
  }
)

test('operations navigation does not use stale configuration when status fails', async () => {
  client.setQueryData(
    STATUS_QUERY_KEY,
    { server_address: 'https://stale.example.com' },
    { updatedAt: Date.now() - 600_000 }
  )
  vi.mocked(api.get).mockRejectedValueOnce(new Error('Status unavailable'))

  await expect(
    enterOperations({ context: { queryClient: client } })
  ).resolves.toBeUndefined()
  expect(api.post).not.toHaveBeenCalled()
})

test.each([ROLE.USER, ROLE.ADMIN])(
  'operations navigation preserves the Root-only guard for role %s',
  async (role) => {
    useAuthStore.getState().auth.setUser({ id: 2, username: 'member', role })

    await expect(
      enterOperations({ context: { queryClient: client } })
    ).rejects.toMatchObject({ options: { to: '/403' } })
    expect(api.get).not.toHaveBeenCalled()
    expect(api.post).not.toHaveBeenCalled()
  }
)
