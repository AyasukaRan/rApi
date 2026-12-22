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
  createMemoryHistory,
  createRootRoute,
  createRoute,
  createRouter,
  RouterProvider,
} from '@tanstack/react-router'
import { act, cleanup, render, screen, waitFor } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, it, vi } from 'vitest'

import { api } from '@/lib/api'
import { Route as LogsRoute } from '@/routes/_authenticated/usage-logs/$section'
import { Route as AuditRoute } from '@/routes/_authenticated/usage-logs/audit'
import { Route as ConversationsRoute } from '@/routes/_authenticated/usage-logs/conversations'
import { useAuthStore } from '@/stores/auth-store'

import { usageLogSchema } from '../../data/schema'
import { UsageLogs } from '../../index'
import { DetailsDialog } from '../dialogs/details-dialog'

const clients: QueryClient[] = []
const testLog = usageLogSchema.parse({
  id: 81,
  user_id: 0,
  created_at: 1,
  type: 8,
  content: '模型测试',
  model_name: 'probe-model',
  channel: 4,
  channel_name: 'Test channel',
  prompt_tokens: 120,
  completion_tokens: 16,
  use_time: 2,
  other: JSON.stringify({
    model_ratio: 1,
    completion_ratio: 2,
    group_ratio: 1,
  }),
})
const usageLog = {
  ...testLog,
  id: 82,
  type: 2,
  model_name: 'real-request-model',
}

function makeClient() {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  client.setQueryData(['status'], {}, { updatedAt: Date.now() + 60_000 })
  clients.push(client)
  return client
}

async function renderLogs(section: string, role = 100) {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role })
  const root = createRootRoute()
  const auth = createRoute({ getParentRoute: () => root, id: '_authenticated' })
  const logs = createRoute({
    getParentRoute: () => auth,
    path: '/usage-logs/$section',
    component: UsageLogs,
    beforeLoad: (context) => LogsRoute.options.beforeLoad?.(context as never),
    validateSearch: (search: Record<string, unknown>) => search,
  })
  const audit = createRoute({
    getParentRoute: () => auth,
    path: '/usage-logs/audit',
    component: AuditRoute.options.component,
    beforeLoad: (context) => AuditRoute.options.beforeLoad?.(context as never),
  })
  const conversations = createRoute({
    getParentRoute: () => auth,
    path: '/usage-logs/conversations',
    component: ConversationsRoute.options.component,
    beforeLoad: (context) =>
      ConversationsRoute.options.beforeLoad?.(context as never),
  })
  const forbidden = createRoute({
    getParentRoute: () => root,
    path: '/403',
    component: () => <h1>Forbidden</h1>,
  })
  const router = createRouter({
    routeTree: root.addChildren([
      auth.addChildren([logs, audit, conversations]),
      forbidden,
    ]),
    history: createMemoryHistory({
      initialEntries: [`/usage-logs/${section}`],
    }),
  })
  render(
    <QueryClientProvider client={makeClient()}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
  const titles: Record<string, string> = {
    test: 'Test Logs',
    audit: 'Audit Logs',
    conversations: 'Conversation Records',
    common: 'Model Logs',
  }
  let heading = titles[section]
  if (role < 10 && ['test', 'audit', 'conversations'].includes(section)) {
    heading = 'Forbidden'
  }
  await screen.findByRole('heading', { name: heading })
  return router
}

afterEach(() => {
  cleanup()
  clients.splice(0).forEach((client) => client.clear())
  useAuthStore.getState().auth.reset()
  localStorage.clear()
  vi.restoreAllMocks()
})

it('keeps the independent test page and its filters on test-only API requests', async () => {
  const get = vi.spyOn(api, 'get').mockImplementation(async (path) => {
    const url = new URL(path, 'http://localhost')
    if (url.pathname === '/api/group/') {
      return { data: { success: true, data: ['default'] } }
    }
    if (url.pathname.endsWith('/stat')) {
      return { data: { success: true, data: { quota: 0, rpm: 1, tpm: 136 } } }
    }
    return {
      data: {
        success: true,
        data: {
          items: [
            testLog,
            { ...testLog, id: 80, type: 2, model_name: 'legacy-probe-model' },
          ],
          total: 201,
        },
      },
    }
  })
  const router = await renderLogs('test')
  await screen.findByText('probe-model')
  expect(screen.getByText('legacy-probe-model')).toBeInTheDocument()
  expect(screen.getAllByText('Model test')).toHaveLength(2)
  expect(screen.queryByText('Consume')).not.toBeInTheDocument()
  expect(
    screen.queryByRole('tab', { name: 'Only Mine' })
  ).not.toBeInTheDocument()
  expect(screen.queryByText('All Types')).not.toBeInTheDocument()
  expect(screen.getByText('Estimated test cost')).toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Go to next page' }))
  await waitFor(() => expect(router.state.location.search.page).toBe(2))
  expect(router.state.location.pathname).toBe('/usage-logs/test')
  await userEvent.type(screen.getByPlaceholderText('Model Name'), 'probe')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({ model: 'probe' })
  )
  expect(router.state.location.pathname).toBe('/usage-logs/test')
  await userEvent.click(screen.getByRole('button', { name: 'Reset' }))
  await waitFor(() =>
    expect(router.state.location.search.model).toBeUndefined()
  )
  expect(router.state.location.pathname).toBe('/usage-logs/test')
  const logRequests = get.mock.calls
    .map(([path]) => new URL(path, 'http://localhost'))
    .filter((url) => url.pathname.startsWith('/api/log'))
  expect(
    logRequests.some(
      (url) =>
        url.pathname === '/api/log/' && url.searchParams.get('compact') === '1'
    )
  ).toBe(true)
  expect(logRequests.some((url) => url.pathname === '/api/log/stat')).toBe(true)
  expect(
    logRequests.every((url) => url.searchParams.get('source') === 'test')
  ).toBe(true)
})

it('filters all Model Logs by request result without a personal-scope toggle', async () => {
  const get = vi.spyOn(api, 'get').mockImplementation(async (path) => {
    const url = new URL(path, 'http://localhost')
    if (url.pathname === '/api/group/') {
      return { data: { success: true, data: ['default'] } }
    }
    if (url.pathname.endsWith('/stat')) {
      return { data: { success: true, data: { quota: 0, rpm: 0, tpm: 0 } } }
    }
    return { data: { success: true, data: { items: [usageLog], total: 1 } } }
  })
  const router = await renderLogs('common')
  const user = userEvent.setup()
  expect(
    screen.queryByRole('button', { name: 'Only Mine' })
  ).not.toBeInTheDocument()
  expect(screen.getByRole('tab', { name: 'All' })).toHaveAttribute(
    'aria-selected',
    'true'
  )
  expect(
    screen.queryByRole('columnheader', { name: 'Result' })
  ).not.toBeInTheDocument()
  await user.click(screen.getByRole('tab', { name: 'Failed' }))
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({
      result: 'failure',
      page: 1,
    })
  )
  await waitFor(() =>
    expect(
      get.mock.calls.some(([path]) => {
        const url = new URL(path, 'http://localhost')
        return (
          url.pathname === '/api/log/' &&
          url.searchParams.get('category') === 'model' &&
          url.searchParams.get('result') === 'failure'
        )
      })
    ).toBe(true)
  )
  await user.click(screen.getByRole('tab', { name: 'Output limit' }))
  await waitFor(() =>
    expect(router.state.location.search.result).toBe('limited')
  )
  await waitFor(() =>
    expect(
      get.mock.calls.some(([path]) => {
        const url = new URL(path, 'http://localhost')
        return (
          url.pathname === '/api/log/' &&
          url.searchParams.get('result') === 'limited'
        )
      })
    ).toBe(true)
  )
  await user.click(screen.getByRole('tab', { name: 'Success' }))
  await waitFor(() =>
    expect(
      get.mock.calls.some(([path]) => {
        const url = new URL(path, 'http://localhost')
        return (
          url.pathname === '/api/log/' &&
          url.searchParams.get('category') === 'model' &&
          url.searchParams.get('result') === 'success'
        )
      })
    ).toBe(true)
  )
  await user.click(screen.getByRole('tab', { name: 'All' }))
  await waitFor(() =>
    expect(router.state.location.search.result).toBeUndefined()
  )
  expect(
    get.mock.calls.some(([path]) => path.startsWith('/api/log/self'))
  ).toBe(false)
})

it('returns to all Model Logs after viewing only personal task logs', async () => {
  const get = vi.spyOn(api, 'get').mockImplementation(async (path) => {
    const url = new URL(path, 'http://localhost')
    if (url.pathname === '/api/group/') {
      return { data: { success: true, data: ['default'] } }
    }
    if (url.pathname.endsWith('/stat')) {
      return { data: { success: true, data: { quota: 0, rpm: 0, tpm: 0 } } }
    }
    return { data: { success: true, data: { items: [], total: 0 } } }
  })
  const router = await renderLogs('common')
  await act(async () => {
    await router.navigate({
      to: '/usage-logs/$section',
      params: { section: 'task' },
    })
  })
  await userEvent.click(await screen.findByRole('tab', { name: 'Only Mine' }))
  await waitFor(() =>
    expect(
      get.mock.calls.some(([path]) => path.startsWith('/api/task/self'))
    ).toBe(true)
  )
  get.mockClear()
  await act(async () => {
    await router.navigate({
      to: '/usage-logs/$section',
      params: { section: 'common' },
    })
  })
  await waitFor(() =>
    expect(get.mock.calls.some(([path]) => path.startsWith('/api/log/?'))).toBe(
      true
    )
  )
  expect(
    screen.queryByRole('button', { name: 'Only Mine' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('tab', { name: 'Only Mine' })
  ).not.toBeInTheDocument()
  expect(
    get.mock.calls.some(([path]) => path.startsWith('/api/log/self'))
  ).toBe(false)
})

it('keeps ordinary users on their own Model Logs without a scope toggle', async () => {
  const get = vi.spyOn(api, 'get').mockResolvedValue({
    data: { success: true, data: { items: [usageLog], total: 1 } },
  })
  await renderLogs('common', 1)
  await screen.findByText('real-request-model')
  expect(
    screen.queryByRole('button', { name: 'Only Mine' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('tab', { name: 'Only Mine' })
  ).not.toBeInTheDocument()
  expect(
    get.mock.calls.some(([path]) => path.startsWith('/api/log/self?'))
  ).toBe(true)
  expect(get.mock.calls.some(([path]) => path.startsWith('/api/log/?'))).toBe(
    false
  )
  expect(
    screen.queryByRole('button', { name: 'Filter · User' })
  ).not.toBeInTheDocument()
})

it('does not show usage rows while the separate test page is loading', async () => {
  let completeTests: ((value: unknown) => void) | undefined
  const pending = new Promise((resolve) => {
    completeTests = resolve
  })
  vi.spyOn(api, 'get').mockImplementation(async (path) => {
    const url = new URL(path, 'http://localhost')
    if (url.pathname === '/api/group/') {
      return { data: { success: true, data: ['default'] } }
    }
    if (url.pathname.endsWith('/stat')) {
      return { data: { success: true, data: { quota: 0, rpm: 0, tpm: 0 } } }
    }
    if (url.searchParams.get('source') === 'test') return pending
    return { data: { success: true, data: { items: [usageLog], total: 1 } } }
  })
  const router = await renderLogs('common')
  await screen.findByText('real-request-model')
  await act(() =>
    router.navigate({ to: '/usage-logs/$section', params: { section: 'test' } })
  )
  await screen.findByRole('heading', { name: 'Test Logs' })
  expect(screen.queryByText('real-request-model')).not.toBeInTheDocument()
  await act(async () => {
    completeTests?.({ data: { success: true, data: { items: [], total: 0 } } })
  })
  expect(
    await screen.findByText(
      'No test logs available. Successful model tests with usage data will appear here.'
    )
  ).toBeInTheDocument()
})

it.each([2, 8])(
  'shows test tokens, timing and billing details for test-page type %i',
  (type) => {
    render(
      <QueryClientProvider client={makeClient()}>
        <DetailsDialog
          log={{ ...testLog, type }}
          source='test'
          isAdmin
          isRoot
          open
          onOpenChange={() => undefined}
        />
      </QueryClientProvider>
    )
    expect(screen.getByText('Model test')).toBeInTheDocument()
    expect(screen.getByText('Input Tokens')).toBeInTheDocument()
    expect(screen.getByText('Output Tokens')).toBeInTheDocument()
    expect(screen.getByText('Billing Details')).toBeInTheDocument()
  }
)

it.each(['test', 'audit', 'conversations'])(
  'denies direct %s page access to regular users before any log API request',
  async (section) => {
    const get = vi.spyOn(api, 'get')
    const router = await renderLogs(section, 1)
    expect(router.state.location.pathname).toBe('/403')
    expect(
      get.mock.calls.some(([path]) => /\/api\/(log|audit)/.test(path))
    ).toBe(false)
  }
)

it.each([
  ['audit', 'Audit Logs', '/api/audit/self'],
  ['conversations', 'Conversation Records', '/api/log/conversations'],
])(
  'closes the open %s page when the account loses administrator access',
  async (section, title, apiPath) => {
    const get = vi.spyOn(api, 'get').mockResolvedValue({
      data: { success: true, data: { items: [], total: 0 } },
    })
    const router = await renderLogs(section, 10)
    await waitFor(() =>
      expect(get).toHaveBeenCalledWith(apiPath, expect.anything())
    )
    await act(() =>
      useAuthStore
        .getState()
        .auth.setUser({ id: 1, username: 'alice', role: 1 })
    )
    expect(
      await screen.findByRole('heading', { name: 'Forbidden' })
    ).toBeVisible()
    expect(router.state.location.pathname).toBe('/403')
    expect(
      screen.queryByRole('heading', { name: title })
    ).not.toBeInTheDocument()
  }
)

it('discarding the administrator role also discards cached administrator log rows', async () => {
  let resolve: ((value: { data: unknown }) => void) | undefined
  const pending = new Promise<{ data: unknown }>((complete) => {
    resolve = complete
  })
  vi.spyOn(api, 'get').mockImplementation(async (path) => {
    const url = new URL(path, 'http://localhost')
    if (url.pathname === '/api/group/') {
      return { data: { success: true, data: [] } }
    }
    if (url.pathname.endsWith('/stat')) {
      return { data: { success: true, data: { quota: 0, rpm: 0, tpm: 0 } } }
    }
    if (url.pathname === '/api/log/self') {
      return pending
    }
    if (url.pathname === '/api/log/') {
      return {
        data: {
          success: true,
          data: {
            items: [
              { ...usageLog, type: 5, content: 'historical-model-error' },
            ],
            total: 1,
          },
        },
      }
    }
    return { data: { success: true, data: { items: [], total: 0 } } }
  })
  await renderLogs('common', 10)
  await userEvent.click(
    await screen.findByRole('button', { name: /Details · #82/ })
  )
  expect(await screen.findByRole('dialog')).toBeVisible()
  await act(() =>
    useAuthStore.getState().auth.setUser({ id: 1, username: 'alice', role: 1 })
  )
  expect(screen.queryByText('historical-model-error')).not.toBeInTheDocument()
  expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  await act(() =>
    resolve?.({ data: { success: true, data: { items: [], total: 0 } } })
  )
})
