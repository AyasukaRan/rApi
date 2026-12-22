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
import { getCoreRowModel, useReactTable } from '@tanstack/react-table'
import {
  act,
  cleanup,
  render,
  screen,
  waitFor,
  within,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, it, vi } from 'vitest'

import { api } from '@/lib/api'
import { useAuthStore } from '@/stores/auth-store'

import { CommonLogsFilterBar } from '../common-logs-filter-bar'
import { UsageLogsProvider } from '../usage-logs-provider'

const pointerCaptureDescriptor = Object.getOwnPropertyDescriptor(
  HTMLElement.prototype,
  'setPointerCapture'
)

function FilterFixture() {
  const table = useReactTable({
    data: [],
    columns: [],
    getCoreRowModel: getCoreRowModel(),
  })
  return (
    <UsageLogsProvider>
      <CommonLogsFilterBar table={table} />
    </UsageLogsProvider>
  )
}

async function renderFilter(
  initialEntry = '/usage-logs/common',
  groups: Record<string, { desc: string; ratio: number }> | null = {
    default: { desc: '', ratio: 1 },
    premium: { desc: '', ratio: 2 },
  }
) {
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    const request = new URL(url, 'http://localhost')
    if (
      request.pathname === '/api/user/' ||
      request.pathname === '/api/user/search'
    ) {
      const keyword = request.searchParams.get('keyword')
      const username =
        request.pathname === '/api/user/' ? 'recent-user' : 'older-user'
      const items =
        !keyword || username.includes(keyword) ? [{ id: 12, username }] : []
      return { data: { success: true, data: { items, total: items.length } } }
    }
    if (url === '/api/user/self/groups' || url === '/api/group/') {
      if (groups === null) throw new Error('Group loading failed')
      return {
        data: {
          success: true,
          data: url === '/api/group/' ? Object.keys(groups) : groups,
        },
      }
    }
    return { data: { success: true, data: { quota: 0, rpm: 0, tpm: 0 } } }
  })
  const root = createRootRoute()
  const auth = createRoute({ getParentRoute: () => root, id: '_authenticated' })
  const logs = createRoute({
    getParentRoute: () => auth,
    path: '/usage-logs/$section',
    component: FilterFixture,
    validateSearch: (search: Record<string, unknown>) => search,
  })
  const router = createRouter({
    routeTree: root.addChildren([auth.addChildren([logs])]),
    history: createMemoryHistory({ initialEntries: [initialEntry] }),
  })
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
  if (window.matchMedia('(max-width: 640px)').matches) {
    await userEvent.click(
      await screen.findByRole('button', { name: /^Filter/ })
    )
  }
  await screen.findByRole('combobox', { name: 'Group' })
  return router
}

afterEach(() => {
  cleanup()
  vi.restoreAllMocks()
  useAuthStore.getState().auth.setUser(null)
  if (pointerCaptureDescriptor) {
    Object.defineProperty(
      HTMLElement.prototype,
      'setPointerCapture',
      pointerCaptureDescriptor
    )
  } else {
    Reflect.deleteProperty(HTMLElement.prototype, 'setPointerCapture')
  }
})

it('loads personal groups and filters choices without submitting until Search', async () => {
  const router = await renderFilter()
  const input = screen.getByRole('combobox', { name: 'Group' })
  await userEvent.click(input)
  expect(await screen.findByRole('option', { name: 'default' })).toBeVisible()
  await userEvent.type(
    within(screen.getByRole('dialog', { name: 'Group' })).getByRole('combobox'),
    'prem'
  )
  expect(
    screen.queryByRole('option', { name: 'default' })
  ).not.toBeInTheDocument()
  await userEvent.click(screen.getByRole('option', { name: 'premium' }))
  expect(input).toHaveTextContent('premium')
  expect(router.state.location.search).not.toHaveProperty('group')
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({
      group: 'premium',
      page: 1,
    })
  )
  const paths = vi.mocked(api.get).mock.calls.map(([url]) => url)
  expect(paths).toContain('/api/user/self/groups')
  expect(paths).not.toContain('/api/group/')
})

it('loads all groups in the administrator view', async () => {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 10 })
  await renderFilter()
  await userEvent.click(screen.getByRole('combobox', { name: 'Group' }))
  expect(await screen.findByRole('option', { name: 'premium' })).toBeVisible()
  const paths = vi.mocked(api.get).mock.calls.map(([url]) => url)
  expect(paths).toContain('/api/group/')
  expect(paths).not.toContain('/api/user/self/groups')
})

it.each([1, 10])(
  'only exposes upstream ID filtering to administrators (role %s)',
  async (role) => {
    useAuthStore.getState().auth.setUser({ id: 1, username: 'viewer', role })
    await renderFilter()
    await userEvent.click(screen.getByRole('button', { name: 'Expand' }))
    expect(screen.getByPlaceholderText('Request ID')).toBeVisible()
    if (role >= 10) {
      expect(screen.getByPlaceholderText('Upstream Request ID')).toBeVisible()
    } else {
      expect(
        screen.queryByPlaceholderText('Upstream Request ID')
      ).not.toBeInTheDocument()
    }
  }
)

it('keeps keyboard choices open until the group filters are submitted', async () => {
  const router = await renderFilter()
  const trigger = screen.getByRole('combobox', { name: 'Group' })
  await userEvent.click(trigger)
  const panel = screen.getByRole('dialog', { name: 'Group' })
  await userEvent.type(within(panel).getByRole('combobox'), 'default{Enter}')
  expect(trigger).toHaveTextContent('default')
  expect(trigger).toHaveAttribute('aria-expanded', 'true')
  expect(router.state.location.search).not.toHaveProperty('group')
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({ group: 'default' })
  )
})

it.each([{}, null])(
  'preserves historical choices and supports custom values and clearing when groups are unavailable (%s)',
  async (groups) => {
    const router = await renderFilter(
      '/usage-logs/common?group=retired',
      groups
    )
    const trigger = screen.getByRole('combobox', { name: 'Group' })
    expect(trigger).toHaveTextContent('retired')
    await userEvent.click(trigger)
    let panel = screen.getByRole('dialog', { name: 'Group' })
    expect(
      within(panel).getByRole('option', { name: 'retired' })
    ).toHaveAttribute('data-checked', 'true')
    await userEvent.type(
      within(panel).getByRole('combobox'),
      'historical{Enter}'
    )
    await userEvent.keyboard('{Escape}')
    await userEvent.click(screen.getByRole('button', { name: 'Search' }))
    await waitFor(() =>
      expect(router.state.location.search.group).toEqual([
        'retired',
        'historical',
      ])
    )
    await userEvent.click(trigger)
    panel = screen.getByRole('dialog', { name: 'Group' })
    await userEvent.click(within(panel).getByRole('button', { name: 'Clear' }))
    await userEvent.keyboard('{Escape}')
    await userEvent.click(screen.getByRole('button', { name: 'Search' }))
    await waitFor(() =>
      expect(router.state.location.search).not.toHaveProperty('group')
    )
  }
)

it('keeps custom group search available when there are no configured groups', async () => {
  await renderFilter('/usage-logs/common', {})
  const trigger = screen.getByRole('combobox', { name: 'Group' })
  await userEvent.click(trigger)
  expect(trigger).toHaveAttribute('aria-expanded', 'true')
  const panel = screen.getByRole('dialog', { name: 'Group' })
  expect(within(panel).getAllByRole('option')).toHaveLength(1)
  expect(within(panel).getByRole('option', { name: 'All' })).toBeVisible()
  await userEvent.type(within(panel).getByRole('combobox'), 'retired')
  expect(
    within(panel).getByRole('option', { name: 'Search · retired' })
  ).toBeVisible()
})

it('resets the selected group and restores a group from URL navigation', async () => {
  const router = await renderFilter('/usage-logs/common?group=premium')
  const input = screen.getByRole('combobox', { name: 'Group' })
  expect(input).toHaveTextContent('premium')
  await userEvent.click(screen.getByRole('button', { name: 'Reset' }))
  await waitFor(() => expect(input).toHaveTextContent(/^Group$/))
  expect(router.state.location.search).not.toHaveProperty('group')
  await router.history.push('/usage-logs/common?group=retired')
  await waitFor(() => expect(input).toHaveTextContent('retired'))
})

it('keeps a selected group visible and can clear it without choosing another option', async () => {
  const router = await renderFilter('/usage-logs/common?group=premium')
  const trigger = screen.getByRole('combobox', { name: 'Group' })
  await userEvent.click(trigger)
  const panel = screen.getByRole('dialog', { name: 'Group' })
  expect(
    within(panel).getByRole('option', { name: 'premium' })
  ).toHaveAttribute('data-checked', 'true')
  await userEvent.click(within(panel).getByRole('option', { name: 'All' }))
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).not.toHaveProperty('group')
  )
})

it('keeps the compact input and masks the dropdown together with other sensitive filters', async () => {
  await renderFilter()
  const input = screen.getByRole('combobox', { name: 'Group' })
  expect(input).toHaveClass('h-8', 'text-sm', 'leading-5')
  await userEvent.click(screen.getByRole('button', { name: /^Hide$/ }))
  await userEvent.click(input)
  const option = await screen.findByRole('option', { name: 'premium' })
  const maskedField = input.closest('.\\[-webkit-text-security\\:disc\\]')
  expect(maskedField).not.toBeNull()
  expect(option.closest('.\\[-webkit-text-security\\:disc\\]')).not.toBeNull()
  await userEvent.keyboard('{Escape}')
  expect(input).toHaveAttribute('aria-expanded', 'false')
  await userEvent.tab()
  expect(screen.queryByRole('listbox')).not.toBeInTheDocument()
})

it('lets mobile users select a long group name inside the filter drawer and submit it', async () => {
  Object.defineProperty(HTMLElement.prototype, 'setPointerCapture', {
    configurable: true,
    value: vi.fn(),
  })
  const originalMatchMedia = window.matchMedia
  vi.spyOn(window, 'matchMedia').mockImplementation((query) => ({
    ...originalMatchMedia(query),
    matches: query
      .split(',')
      .some((part) => Number(part.match(/max-width:\s*(\d+)px/)?.[1]) >= 390),
  }))
  const longGroup = 'enterprise-team-with-a-long-group-name'
  const router = await renderFilter('/usage-logs/common', {
    [longGroup]: { desc: '', ratio: 1 },
  })
  const dialog = screen.getByRole('dialog')
  const input = within(dialog).getByRole('combobox', { name: 'Group' })
  const submit = within(dialog).getByRole('button', { name: 'Search' })
  act(() => input.focus())
  expect(input).toHaveFocus()
  expect(input).toHaveAttribute('aria-expanded', 'false')
  expect(within(dialog).queryByRole('listbox')).not.toBeInTheDocument()
  await userEvent.click(input)
  const option = await screen.findByRole('option', { name: longGroup })
  expect(option).toBeVisible()
  await userEvent.click(option)
  expect(input).toHaveTextContent(longGroup)
  expect(dialog).toBeVisible()
  await userEvent.keyboard('{Escape}')
  await userEvent.click(submit)
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({ group: longGroup })
  )
  await waitFor(() =>
    expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
  )
})

it.each([1, 10])(
  'excludes only auto from group choices for role %s',
  async (role) => {
    useAuthStore.getState().auth.setUser({ id: 1, username: 'viewer', role })
    const router = await renderFilter('/usage-logs/common', {
      auto: { desc: '', ratio: 1 },
      'auto-team': { desc: '', ratio: 1 },
    })
    const input = screen.getByRole('combobox', { name: 'Group' })
    await userEvent.click(input)
    const option = await screen.findByRole('option', { name: 'auto-team' })
    expect(
      screen.queryByRole('option', { name: 'auto' })
    ).not.toBeInTheDocument()
    await userEvent.click(option)
    await userEvent.keyboard('{Escape}')
    await userEvent.click(screen.getByRole('button', { name: 'Search' }))
    await waitFor(() =>
      expect(router.state.location.search).toMatchObject({ group: 'auto-team' })
    )
  }
)

it('keeps historical auto values clearable without offering auto as a selectable group', async () => {
  const router = await renderFilter('/usage-logs/common?group=auto', {
    auto: { desc: '', ratio: 1 },
  })
  const trigger = screen.getByRole('combobox', { name: 'Group' })
  expect(trigger).toHaveTextContent('auto')
  await userEvent.click(trigger)
  const panel = screen.getByRole('dialog', { name: 'Group' })
  expect(
    within(panel).queryByRole('option', { name: 'auto' })
  ).not.toBeInTheDocument()
  await userEvent.click(within(panel).getByRole('button', { name: 'Clear' }))
  await userEvent.type(within(panel).getByRole('combobox'), 'retired{Enter}')
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search.group).toBe('retired')
  )
})

it('searches the user directory beyond the initial suggestions and applies the username with a group', async () => {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 100 })
  const router = await renderFilter()
  await userEvent.click(screen.getByRole('button', { name: 'Expand' }))
  const username = screen.getByRole('combobox', { name: 'Username' })
  expect(
    vi.mocked(api.get).mock.calls.some(([url]) => url.startsWith('/api/user/'))
  ).toBe(false)
  await userEvent.click(screen.getByRole('button', { name: /^Hide$/ }))
  await userEvent.click(username)
  const recent = await screen.findByRole('option', { name: 'recent-user' })
  expect(recent.closest('.\\[-webkit-text-security\\:disc\\]')).not.toBeNull()
  await userEvent.type(
    within(screen.getByRole('dialog', { name: 'Username' })).getByRole(
      'combobox'
    ),
    'older'
  )
  expect(
    await screen.findByRole('option', { name: 'older-user' })
  ).toBeVisible()
  await userEvent.click(screen.getByRole('option', { name: 'older-user' }))
  expect(username).toHaveTextContent('older-user')
  expect(username).toHaveAttribute('aria-expanded', 'true')
  await userEvent.keyboard('{Escape}')
  const group = screen.getByRole('combobox', { name: 'Group' })
  await userEvent.click(group)
  await userEvent.click(await screen.findByRole('option', { name: 'premium' }))
  expect(router.state.location.search).not.toHaveProperty('username')
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({
      username: 'older-user',
      group: 'premium',
      page: 1,
    })
  )
  await userEvent.click(screen.getByRole('button', { name: 'Reset' }))
  await waitFor(() => expect(username).toHaveTextContent(/^Username$/))
  expect(group).toHaveTextContent(/^Group$/)
  expect(router.state.location.search).not.toHaveProperty('username')
})

it('accepts additional historical usernames outside the directory and clears them on the next search', async () => {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 100 })
  const router = await renderFilter('/usage-logs/common?username=retired')
  await userEvent.click(screen.getByRole('button', { name: /^Expand/ }))
  const trigger = screen.getByRole('combobox', { name: 'Username' })
  expect(trigger).toHaveTextContent('retired')
  await userEvent.click(trigger)
  let panel = screen.getByRole('dialog', { name: 'Username' })
  await userEvent.type(
    within(panel).getByRole('combobox'),
    'former-user{Enter}'
  )
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search.username).toEqual([
      'retired',
      'former-user',
    ])
  )
  await userEvent.click(trigger)
  panel = screen.getByRole('dialog', { name: 'Username' })
  await userEvent.click(within(panel).getByRole('button', { name: 'Clear' }))
  await userEvent.keyboard('{Escape}')
  await userEvent.click(screen.getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).not.toHaveProperty('username')
  )
})

it('keeps the account directory private when a regular user expands personal log filters', async () => {
  useAuthStore.getState().auth.setUser({ id: 7, username: 'viewer', role: 1 })
  await renderFilter()
  await userEvent.click(screen.getByRole('button', { name: 'Expand' }))
  expect(
    screen.queryByRole('combobox', { name: 'Username' })
  ).not.toBeInTheDocument()
  await userEvent.click(screen.getByRole('combobox', { name: 'Group' }))
  expect(await screen.findByRole('option', { name: 'default' })).toBeVisible()
  expect(
    vi
      .mocked(api.get)
      .mock.calls.some(([url]) => /^\/api\/user\/(?:\?|$|search)/.test(url))
  ).toBe(false)
})
