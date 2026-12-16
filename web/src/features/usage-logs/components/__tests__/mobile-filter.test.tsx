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
  render,
  screen,
  waitFor,
  within,
  fireEvent,
  cleanup,
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import i18next from 'i18next'
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import zhTW from '@/i18n/locales/zh-TW.json'
import zh from '@/i18n/locales/zh.json'
import { api } from '@/lib/api'

import { CommonLogsFilterBar } from '../common-logs-filter-bar'
import { CompactDateTimeRangePicker } from '../compact-date-time-range-picker'
import { LogsFilterToolbar } from '../logs-filter-toolbar'
import { UsageLogsProvider } from '../usage-logs-provider'

const captureDescriptor = Object.getOwnPropertyDescriptor(
  HTMLElement.prototype,
  'setPointerCapture'
)
beforeEach(() => {
  Object.defineProperty(HTMLElement.prototype, 'setPointerCapture', {
    configurable: true,
    value: vi.fn(),
  })
  vi.spyOn(window, 'scrollTo').mockImplementation(() => {})
})

function Fixture() {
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
async function renderMobileFilter(width = 390) {
  const original = window.matchMedia
  vi.spyOn(window, 'matchMedia').mockImplementation((query) => ({
    ...original(query),
    matches: query.split(',').some((part) => {
      const maximum = part.match(/max-width:\s*(\d+)px/)
      return maximum != null && width <= Number(maximum[1])
    }),
  }))
  vi.spyOn(api, 'get').mockImplementation(async (url) => ({
    data: {
      success: true,
      data: url === '/api/user/self/groups' ? {} : { quota: 0, rpm: 0, tpm: 0 },
    },
  }))
  const root = createRootRoute()
  const auth = createRoute({ getParentRoute: () => root, id: '_authenticated' })
  const logs = createRoute({
    getParentRoute: () => auth,
    path: '/usage-logs/$section',
    component: Fixture,
    validateSearch: (search: Record<string, unknown>) => search,
  })
  const router = createRouter({
    routeTree: root.addChildren([auth.addChildren([logs])]),
    history: createMemoryHistory({
      initialEntries: [
        '/usage-logs/common?page=3&result=success&group=default',
      ],
    }),
  })
  render(
    <QueryClientProvider
      client={
        new QueryClient({ defaultOptions: { queries: { retry: false } } })
      }
    >
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
  await screen.findByRole('button', { name: /^\d{4}-\d{2}/ })
  return router
}
afterEach(async () => {
  if (captureDescriptor) {
    Object.defineProperty(
      HTMLElement.prototype,
      'setPointerCapture',
      captureDescriptor
    )
  } else Reflect.deleteProperty(HTMLElement.prototype, 'setPointerCapture')
  cleanup()
  vi.restoreAllMocks()
  vi.useRealTimers()
  await i18next.changeLanguage('en')
})

it.each([390, 932])(
  'applies the date range directly on a %ipx touch screen while retaining filters',
  async (width) => {
    const router = await renderMobileFilter(width)
    const user = userEvent.setup()
    await user.click(screen.getByRole('button', { name: /^\d{4}-\d{2}/ }))
    fireEvent.change(screen.getByLabelText('Start Time'), {
      target: { value: '2026-09-07T09:30' },
    })
    fireEvent.change(screen.getByLabelText('End Time'), {
      target: { value: '2026-09-08T17:45' },
    })
    await user.click(screen.getByRole('button', { name: 'Confirm' }))
    await waitFor(() =>
      expect(router.state.location.search).toMatchObject({
        page: 1,
        group: 'default',
        result: 'success',
        startTime: new Date('2026-09-07T09:30').getTime(),
        endTime: new Date('2026-09-08T17:45').getTime(),
      })
    )
  }
)

it.each([390, 1440])(
  'applies yesterday as a fixed calendar day on a %ipx screen and restores live mode on Today',
  async (width) => {
    vi.useFakeTimers({ toFake: ['Date'] })
    const now = new Date(2027, 0, 1, 9, 15)
    vi.setSystemTime(now)
    const router = await renderMobileFilter(width)
    const user = userEvent.setup()
    await user.click(screen.getByRole('button', { name: /^2027/ }))
    await user.click(screen.getByRole('button', { name: 'Yesterday' }))
    await waitFor(() =>
      expect(router.state.location.search).toMatchObject({
        page: 1,
        group: 'default',
        result: 'success',
        startTime: new Date(2026, 11, 31).getTime(),
        endTime: new Date(2026, 11, 31, 23, 59, 59, 999).getTime(),
      })
    )
    expect(router.state.location.search).not.toHaveProperty('timeRange')
    expect(screen.getByRole('button', { name: 'Auto refresh' })).toBeDisabled()
    const trigger = screen.getByRole('button', {
      name: '2026-12-31 00:00:00 ~ 2026-12-31 23:59:59',
    })
    expect(trigger).toHaveTextContent('Yesterday')
    await user.click(trigger)
    expect(screen.getByRole('button', { name: 'Yesterday' })).toHaveAttribute(
      'aria-pressed',
      'true'
    )
    await user.click(screen.getByRole('button', { name: 'Today' }))
    await waitFor(() =>
      expect(router.state.location.search).toMatchObject({
        timeRange: 'today',
        startTime: new Date(2027, 0, 1).getTime(),
        endTime: now.getTime(),
      })
    )
    expect(screen.getByRole('button', { name: 'Auto refresh' })).toBeEnabled()
  }
)

it('keeps landscape touch filters in the drawer instead of filling the log viewport', async () => {
  await renderMobileFilter(932)
  expect(
    screen.queryByRole('combobox', { name: 'Model Name' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: 'Expand' })
  ).not.toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Filter' }))
  const drawer = await screen.findByRole('dialog', { name: 'Filter' })
  expect(
    within(drawer).getByRole('combobox', { name: 'Model Name' })
  ).toBeVisible()
})

it('applies mobile drawer filters only when Search is pressed', async () => {
  const router = await renderMobileFilter()
  const user = userEvent.setup()
  await user.click(screen.getByRole('button', { name: 'Filter' }))
  const dialog = await screen.findByRole('dialog', { name: 'Filter' })
  await user.click(within(dialog).getByRole('combobox', { name: 'Model Name' }))
  const models = screen.getByRole('dialog', { name: 'Model Name' })
  await user.type(
    within(models).getByRole('combobox'),
    'gemini-3.7-flash{Enter}'
  )
  await user.type(within(models).getByRole('combobox'), 'model-two{Enter}')
  expect(models).toBeVisible()
  await user.keyboard('{Escape}')
  expect(
    within(dialog).queryByRole('combobox', { name: 'Type' })
  ).not.toBeInTheDocument()
  expect(within(dialog).queryByLabelText('Endpoint')).not.toBeInTheDocument()
  await user.click(
    within(dialog).getByRole('combobox', { name: 'Response mode' })
  )
  await user.click(await screen.findByRole('option', { name: 'WS' }))
  await user.keyboard('{Escape}')
  expect(router.state.location.search).not.toHaveProperty('model')
  await user.click(within(dialog).getByRole('button', { name: 'Search' }))
  await waitFor(() =>
    expect(router.state.location.search).toMatchObject({
      page: 1,
      model: ['gemini-3.7-flash', 'model-two'],
      responseTransport: 'ws',
    })
  )
  await waitFor(() =>
    expect(
      screen.queryByRole('dialog', { name: 'Filter' })
    ).not.toBeInTheDocument()
  )
})

it('keeps all quick actions visible without opening a menu', async () => {
  await renderMobileFilter()
  const user = userEvent.setup()
  for (const name of [
    'Hide',
    'Filter',
    'Search',
    'Export',
    'Column settings',
  ]) {
    expect(screen.getByRole('button', { name })).toBeVisible()
  }
  expect(screen.queryByRole('button', { name: 'More' })).not.toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: 'Hide' }))
  expect(screen.getByRole('button', { name: 'Show' })).toBeVisible()
  screen.getByRole('button', { name: 'Show' }).focus()
  for (const name of ['Filter', 'Search', 'Export', 'Column settings']) {
    await user.tab()
    expect(screen.getByRole('button', { name })).toHaveFocus()
  }
})

function LoadingFixture(props: { loading: boolean; onSearch: () => void }) {
  const table = useReactTable({
    data: [],
    columns: [],
    getCoreRowModel: getCoreRowModel(),
  })
  return (
    <LogsFilterToolbar
      table={table}
      compactMobile
      mobilePinnedFilters={<span>Date Range</span>}
      primaryFilters={null}
      hasActiveFilters={false}
      onReset={() => {}}
      onSearch={props.onSearch}
      searchLoading={props.loading}
    />
  )
}

it('keeps Search visible while loading and prevents repeated searches', async () => {
  const original = window.matchMedia
  vi.spyOn(window, 'matchMedia').mockImplementation((query) => ({
    ...original(query),
    matches: query.includes('max-width:'),
  }))
  const onSearch = vi.fn()
  const user = userEvent.setup()
  const view = render(<LoadingFixture loading onSearch={onSearch} />)
  const search = screen.getByRole('button', { name: 'Search' })
  expect(search).toBeVisible()
  expect(search).toBeDisabled()
  expect(search).toHaveAttribute('aria-busy', 'true')
  await user.click(search)
  expect(onSearch).not.toHaveBeenCalled()
  view.rerender(<LoadingFixture loading={false} onSearch={onSearch} />)
  expect(search).toBeEnabled()
  await user.click(search)
  expect(onSearch).toHaveBeenCalledTimes(1)
})

it('places the end action between Search and View on desktop', () => {
  function DesktopFixture() {
    const table = useReactTable({
      data: [],
      columns: [],
      getCoreRowModel: getCoreRowModel(),
    })
    return (
      <LogsFilterToolbar
        table={table}
        primaryFilters={null}
        actionEnd={<button type='button'>Export</button>}
        hasActiveFilters={false}
        onReset={() => {}}
        onSearch={() => {}}
      />
    )
  }
  render(<DesktopFixture />)
  const names = screen
    .getAllByRole('button')
    .map((button) => button.textContent)
  expect(names.slice(-4)).toEqual(['Reset', 'Search', 'Export', 'View'])
})

it('keeps the common-log column menu open for keyboard edits and restores field preferences when a column is shown again', async () => {
  function ColumnFixture() {
    const table = useReactTable({
      data: [{ ip: '192.0.2.1' }],
      columns: [
        {
          id: 'request_source',
          accessorKey: 'ip',
          header: 'Request source',
          meta: { displayFields: [{ id: 'ip', label: 'IP Address' }] },
        },
      ],
      getCoreRowModel: getCoreRowModel(),
    })
    return (
      <LogsFilterToolbar
        commonUsage
        table={table}
        primaryFilters={null}
        hasActiveFilters={false}
        onReset={() => {}}
        onSearch={() => {}}
      />
    )
  }
  render(<ColumnFixture />)
  const user = userEvent.setup()
  const trigger = screen.getByRole('button', { name: 'Column settings' })
  trigger.focus()
  await user.keyboard('{Enter}')
  const parent = screen.getByRole('menuitemcheckbox', {
    name: 'Request source',
  })
  const field = screen.getByRole('menuitemcheckbox', { name: 'IP Address' })
  await waitFor(() => expect(parent).toHaveFocus())
  await user.keyboard('{ArrowDown}{Enter}')
  expect(field).not.toBeChecked()
  await user.keyboard('{ArrowUp}{Enter}')
  expect(parent).not.toBeChecked()
  expect(
    screen.queryByRole('menuitemcheckbox', { name: 'IP Address' })
  ).toBeNull()
  await user.keyboard('{Enter}')
  expect(
    screen.getByRole('menuitemcheckbox', { name: 'IP Address' })
  ).not.toBeChecked()
  await user.keyboard('{Escape}')
  expect(trigger).toHaveFocus()
})

it('collapses only date and statistics while keeping the right-hand quick actions visible', async () => {
  await renderMobileFilter()
  const user = userEvent.setup()
  const date =
    screen
      .getByRole('button', { name: /^\d{4}-\d{2}/ })
      .getAttribute('aria-label') ?? ''
  expect(await screen.findByText('Usage')).toBeVisible()
  expect(screen.getByRole('group', { name: 'Cache TPM' })).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Collapse' }))
  expect(screen.getByRole('button', { name: 'Expand' })).toHaveAttribute(
    'aria-expanded',
    'false'
  )
  expect(screen.queryByRole('button', { name: date })).not.toBeInTheDocument()
  expect(screen.queryByText('Usage')).not.toBeInTheDocument()
  expect(
    screen.queryByRole('group', { name: 'Cache TPM' })
  ).not.toBeInTheDocument()
  const actions = screen.getByRole('group', { name: 'Actions' })
  for (const name of [
    'Hide',
    'Filter',
    'Search',
    'Export',
    'Column settings',
  ]) {
    expect(within(actions).getByRole('button', { name })).toBeVisible()
  }
  expect(
    within(actions).queryByRole('button', { name: 'Expand' })
  ).not.toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: 'Expand' }))
  expect(screen.getByRole('button', { name: 'Collapse' })).toHaveAttribute(
    'aria-expanded',
    'true'
  )
  expect(screen.getByRole('button', { name: date })).toBeVisible()
  expect(await screen.findByText('Usage')).toBeVisible()
  expect(screen.getByRole('group', { name: 'Cache TPM' })).toBeVisible()
})

it.each([
  { language: 'zh', resources: zh.translation },
  { language: 'zh-TW', resources: zhTW.translation },
])(
  'labels the calendar-month preset as 本月 in $language and selects the complete month',
  async ({ language, resources }) => {
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date(2026, 8, 8, 12))
    i18next.addResourceBundle(language, 'translation', resources, true, true)
    await i18next.changeLanguage(language)
    const user = userEvent.setup()
    const onChange = vi.fn()
    render(
      <CompactDateTimeRangePicker
        start={new Date(2026, 7, 10)}
        end={new Date(2026, 8, 8)}
        onChange={onChange}
      />
    )
    await user.click(screen.getByRole('button', { name: /^2026/ }))
    const preset = screen.getByRole('button', { name: '本月' })
    expect(preset).toBeVisible()
    await user.click(preset)
    expect(onChange).toHaveBeenCalledWith({
      start: new Date(2026, 8, 1),
      end: new Date(2026, 8, 30, 23, 59, 59, 999),
    })
  }
)

it('keeps the seconds of the current range when it is confirmed again', async () => {
  const user = userEvent.setup()
  const onChange = vi.fn()
  render(
    <CompactDateTimeRangePicker
      start={new Date(2026, 8, 7, 9, 30, 15)}
      end={new Date(2026, 8, 8, 17, 45, 59)}
      onChange={onChange}
    />
  )
  await user.click(screen.getByRole('button', { name: /^2026/ }))
  await user.click(screen.getByRole('button', { name: 'Confirm' }))
  expect(onChange).toHaveBeenCalledWith({
    start: new Date(2026, 8, 7, 9, 30, 15),
    end: new Date(2026, 8, 8, 17, 45, 59),
  })
})

it('shows the seconds of the selected range on the trigger', () => {
  render(
    <CompactDateTimeRangePicker
      start={new Date(2026, 8, 7, 9, 30, 15)}
      end={new Date(2026, 8, 8, 17, 45, 59)}
      onChange={() => undefined}
    />
  )
  expect(
    screen.getByRole('button', {
      name: '2026-09-07 09:30:15 ~ 2026-09-08 17:45:59',
    })
  ).toBeVisible()
})

it('selects a live preset without converting it into a fixed date range', async () => {
  const onChange = vi.fn()
  const onPresetSelect = vi.fn()
  const user = userEvent.setup()
  render(
    <CompactDateTimeRangePicker
      start={new Date(2026, 10, 12)}
      end={new Date(2026, 10, 12, 17, 42)}
      preset='today'
      onPresetSelect={onPresetSelect}
      onChange={onChange}
    />
  )
  await user.click(screen.getByRole('button', { name: /^2026/ }))
  expect(screen.getByRole('button', { name: 'Today' })).toHaveAttribute(
    'aria-pressed',
    'true'
  )
  await user.click(screen.getByRole('button', { name: '7 Days' }))
  expect(onPresetSelect).toHaveBeenCalledWith('7d')
  expect(onChange).not.toHaveBeenCalled()
})
