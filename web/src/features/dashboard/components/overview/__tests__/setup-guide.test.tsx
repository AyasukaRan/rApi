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
  createRouter,
  RouterProvider,
} from '@tanstack/react-router'
import {
  act,
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { getUserQuotaDates } from '@/features/dashboard/api'
import { api } from '@/lib/api'
import { useAuthStore } from '@/stores/auth-store'
import { useSystemConfigStore } from '@/stores/system-config-store'

import { OverviewDashboard } from '../overview-dashboard'

const storageKey = 'dashboard_overview_setup_guide_expanded'
let client: QueryClient
let keyLookupError: Error | null

beforeEach(() => {
  window.localStorage.clear()
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
  useAuthStore.getState().auth.setUser({
    id: 1,
    username: 'dashboard-user',
    role: 1,
    quota: 1000000,
    used_quota: 1000,
    request_count: 1,
  })
  client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  keyLookupError = null
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    switch (url) {
      case '/api/token/?p=1&size=10':
        if (keyLookupError) throw keyLookupError
        return {
          data: {
            success: true,
            data: {
              items: [{ id: 1, name: 'App key', key: 'masked', status: 1 }],
            },
          },
        }
      case '/api/status':
        return {
          data: {
            data: {
              api_info_enabled: false,
              announcements_enabled: false,
              faq_enabled: false,
              uptime_kuma_enabled: false,
            },
          },
        }
      case '/api/user/models':
        return {
          data: {
            success: true,
            data:
              useAuthStore.getState().auth.user?.group === 'empty'
                ? []
                : ['gpt-4o-mini'],
          },
        }
      case '/api/subscription/self':
        return {
          data: {
            success: true,
            data: { subscriptions: [], all_subscriptions: [] },
          },
        }
      case '/api/user/self':
        return {
          data: { success: true, data: useAuthStore.getState().auth.user },
        }
      case '/api/data/perf-metrics/summary':
        return {
          data: {
            success: true,
            data: {
              summary: null,
              models: [],
              diagnostics: {
                hours: [],
                models: [],
                total: {
                  request_count: 0,
                  success_count: 0,
                  avg_ttft_ms: null,
                  avg_latency_ms: 0,
                  avg_tps: 0,
                },
              },
            },
          },
        }
      case '/api/data/':
      case '/api/data/self':
        return { data: { success: true, data: [] } }
      default:
        throw new Error(`Unexpected dashboard request: ${url}`)
    }
  })
})

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  client.clear()
  useAuthStore.setState(useAuthStore.getInitialState(), true)
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
  window.localStorage.clear()
})

async function renderOverview() {
  const router = createRouter({
    routeTree: createRootRoute({ component: OverviewDashboard }),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  })
  await router.load()
  const result = render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
  await act(() => vi.dynamicImportSettled())
  return result
}

describe('overview setup guide', () => {
  it('requests quota history directly from the canonical route for each dashboard view', async () => {
    const params = { start_timestamp: 1, end_timestamp: 2 }
    await getUserQuotaDates(params, true)
    expect(api.get).toHaveBeenLastCalledWith('/api/data/', { params })
    await getUserQuotaDates(params, false)
    expect(api.get).toHaveBeenLastCalledWith('/api/data/self', { params })
  })

  it('shows usage first and only a header entry when setup is complete', async () => {
    await renderOverview()

    const toggle = await screen.findByRole('button', { name: 'Setup guide' })
    expect(toggle).toHaveAttribute('aria-expanded', 'false')
    expect(
      screen.queryByRole('region', { name: 'Gateway activity' })
    ).not.toBeInTheDocument()
    expect(
      vi
        .mocked(api.get)
        .mock.calls.some(
          ([url]) =>
            url === '/api/data/perf-metrics/summary' || url === '/api/data/'
        )
    ).toBe(false)
    const usage = screen.getByRole('group', { name: 'Last 24h usage' })
    const trend = await screen.findByRole('heading', {
      name: 'My usage trends',
    })
    expect(usage.compareDocumentPosition(trend)).toBe(
      Node.DOCUMENT_POSITION_FOLLOWING
    )
    expect(screen.queryByText('Setup guide complete')).not.toBeInTheDocument()
    expect(screen.queryByText('Setup progress: 3/3')).not.toBeInTheDocument()
    for (const name of ['API Keys', 'Channels', 'Usage Logs', 'Pricing']) {
      expect(screen.queryByRole('button', { name })).not.toBeInTheDocument()
    }
    expect(
      screen.queryByRole('heading', {
        name: 'Build on your API gateway in minutes',
      })
    ).not.toBeInTheDocument()
  })

  it('removes the previous model from request examples when the account loses model access', async () => {
    const user = userEvent.setup()
    await renderOverview()
    await user.click(await screen.findByRole('button', { name: 'Setup guide' }))
    expect(await screen.findByText('gpt-4o-mini')).toBeVisible()
    const member = useAuthStore.getState().auth.user
    if (!member) throw new Error('Expected a signed-in user')
    await act(() =>
      useAuthStore.getState().auth.setUser({ ...member, group: 'empty' })
    )
    expect(screen.queryAllByText(/gpt-4o-mini/)).toHaveLength(0)
    expect(
      screen.queryByRole('button', { name: 'Copy ready-to-run curl' })
    ).not.toBeInTheDocument()
  })

  it('keeps gateway diagnostics and finance on the selected calendar range without changing personal trends', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date(2027, 0, 1, 10, 7, 9)
    vi.setSystemTime(now)
    useAuthStore
      .getState()
      .auth.setUser({ id: 42, username: 'admin', role: 10, quota: 0 })
    await renderOverview()
    const site = within(
      await screen.findByRole('region', { name: 'Gateway activity' })
    )
    expect(
      await site.findByRole('region', { name: 'Monitored model hotspots' })
    ).toBeVisible()
    expect(
      await site.findByRole('region', { name: 'Financial summary' })
    ).toBeVisible()
    expect(site.queryByRole('button', { name: 'Last 24 hours' })).toBeNull()
    for (const [name, start, end, description] of [
      ['Today', new Date(2027, 0, 1), now, 'today'],
      [
        'Yesterday',
        new Date(2026, 11, 31),
        new Date(2026, 11, 31, 23, 59, 59),
        'yesterday',
      ],
      ['Last 7 days', new Date(2026, 11, 26), now, 'last 7 days'],
    ] as const) {
      const button = site.getByRole('button', { name })
      if (name !== 'Today') await userEvent.click(button)
      expect(button).toHaveAttribute('aria-pressed', 'true')
      const range = {
        start_timestamp: start.getTime() / 1000,
        end_timestamp: end.getTime() / 1000,
      }
      await waitFor(() => {
        expect(api.get).toHaveBeenCalledWith(
          '/api/data/perf-metrics/summary',
          expect.objectContaining({ params: { ...range, diagnostics: true } })
        )
        expect(api.get).toHaveBeenCalledWith('/api/data/', {
          params: { ...range, default_time: 'hour' },
        })
        expect(
          site.getAllByText(`Monitored gateway requests · ${description}`)
        ).toHaveLength(3)
        expect(site.getByText(`All users · ${name}`)).toBeVisible()
      })
    }
    expect(
      within(screen.getByRole('region', { name: 'My usage trends' })).getByRole(
        'button',
        { name: 'Last 24 hours' }
      )
    ).toHaveAttribute('aria-pressed', 'true')
  })

  it('moves yesterday forward when the overview resumes after midnight', async () => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date(2026, 11, 31, 23, 59, 58))
    useAuthStore
      .getState()
      .auth.setUser({ id: 42, username: 'admin', role: 10, quota: 0 })
    await renderOverview()
    const site = within(
      await screen.findByRole('region', { name: 'Gateway activity' })
    )
    await userEvent.click(site.getByRole('button', { name: 'Yesterday' }))
    vi.setSystemTime(new Date(2027, 0, 1, 0, 0, 2))
    act(() => {
      document.dispatchEvent(new Event('visibilitychange'))
    })
    const range = {
      start_timestamp: new Date(2026, 11, 31).getTime() / 1000,
      end_timestamp: new Date(2026, 11, 31, 23, 59, 59).getTime() / 1000,
    }
    await waitFor(() => {
      expect(api.get).toHaveBeenCalledWith(
        '/api/data/perf-metrics/summary',
        expect.objectContaining({ params: { ...range, diagnostics: true } })
      )
      expect(api.get).toHaveBeenCalledWith('/api/data/', {
        params: { ...range, default_time: 'hour' },
      })
    })
  })

  it('toggles the completed guide with the keyboard and restores focus after hiding it', async () => {
    const user = userEvent.setup()
    await renderOverview()
    const toggle = await screen.findByRole('button', { name: 'Setup guide' })

    await user.tab()
    expect(toggle).toHaveFocus()
    await user.keyboard('{Enter}')
    expect(toggle).toHaveAttribute('aria-expanded', 'true')
    expect(
      screen.getByRole('heading', {
        name: 'Build on your API gateway in minutes',
      })
    ).toBeVisible()
    await waitFor(() =>
      expect(screen.getByRole('button', { name: /^API Keys/ })).toBeVisible()
    )

    await user.keyboard(' ')
    expect(toggle).toHaveAttribute('aria-expanded', 'false')
    expect(toggle).toHaveFocus()
    await user.click(toggle)
    await user.click(screen.getByRole('button', { name: 'Hide setup guide' }))
    expect(toggle).toHaveAttribute('aria-expanded', 'false')
    expect(toggle).toHaveFocus()
  })

  it('restores the completed guide preference after remounting', async () => {
    const user = userEvent.setup()
    const first = await renderOverview()
    await user.click(await screen.findByRole('button', { name: 'Setup guide' }))
    first.unmount()

    const second = await renderOverview()
    expect(
      await screen.findByRole('button', { name: 'Setup guide' })
    ).toHaveAttribute('aria-expanded', 'true')
    await user.click(screen.getByRole('button', { name: 'Hide setup guide' }))
    second.unmount()

    await renderOverview()
    expect(
      await screen.findByRole('button', { name: 'Setup guide' })
    ).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByText('Setup guide complete')).not.toBeInTheDocument()
  })

  it('keeps the existing progress banner when an incomplete guide is manually collapsed', async () => {
    const user = userEvent.setup()
    useAuthStore
      .getState()
      .auth.setUser({ id: 1, username: 'new-user', role: 1 })
    await renderOverview()

    await user.click(
      await screen.findByRole('button', { name: 'Hide setup guide' })
    )
    expect(screen.getByText('Setup progress: 1/3')).toBeVisible()
    expect(
      screen.getByText('Setup guide is collapsed. Expand it anytime.')
    ).toBeVisible()
    expect(screen.getByRole('button', { name: 'API Keys' })).toBeVisible()
    expect(
      screen.queryByRole('button', { name: 'Setup guide' })
    ).not.toBeInTheDocument()
    await user.click(screen.getByRole('button', { name: 'Show setup guide' }))
    expect(
      screen.getByRole('button', { name: 'Hide setup guide' })
    ).toBeVisible()
  })

  it('removes the collapsed progress banner when the remaining setup step completes', async () => {
    useAuthStore.getState().auth.setUser({
      id: 1,
      username: 'dashboard-user',
      role: 1,
      quota: 1000000,
    })
    window.localStorage.setItem(storageKey, 'collapsed')
    await renderOverview()
    expect(await screen.findByText('Setup progress: 2/3')).toBeVisible()

    act(() => {
      useAuthStore.getState().auth.setUser({
        id: 1,
        username: 'dashboard-user',
        role: 1,
        quota: 1000000,
        request_count: 1,
      })
    })
    expect(
      await screen.findByRole('button', { name: 'Setup guide' })
    ).toHaveAttribute('aria-expanded', 'false')
    expect(screen.queryByText(/Setup progress:/)).not.toBeInTheDocument()
  })

  it('does not show a completed setup entry when the key lookup fails', async () => {
    keyLookupError = new Error('Key lookup unavailable')
    await renderOverview()

    expect(
      await screen.findByRole('button', { name: 'Hide setup guide' })
    ).toBeVisible()
    expect(
      screen.queryByRole('button', { name: 'Setup guide' })
    ).not.toBeInTheDocument()
  })
})
