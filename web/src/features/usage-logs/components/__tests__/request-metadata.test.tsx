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
  flexRender,
  getCoreRowModel,
  useReactTable,
  type VisibilityState,
} from '@tanstack/react-table'
import { render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import i18next from 'i18next'
import { useState, type ReactNode } from 'react'
import { I18nextProvider } from 'react-i18next'
import { afterEach, expect, test, vi } from 'vitest'

import { DataTableViewOptions } from '@/components/data-table'
import { api } from '@/lib/api'
import { useAuthStore } from '@/stores/auth-store'

import { usageLogSchema } from '../../data/schema'
import type { LogOtherData, RequestTraceLeg } from '../../types'
import { useCommonLogsColumns } from '../columns/common-logs-columns'
import { DetailsDialog } from '../dialogs/details-dialog'
import { RequestTraceSection } from '../dialogs/request-trace-section'
import { LogSourceCell } from '../log-identity-cells'
import { LogRequestInfoCards } from '../log-request-info-cards'
import { LogValueFilterProvider } from '../log-value-filter'
import { RequestMetadataTags } from '../request-metadata-tags'
import { UsageLogsMobileList } from '../usage-logs-mobile-card'
import { UsageLogsProvider, useUsageLogsContext } from '../usage-logs-provider'

const metadata: LogOtherData = {
  reasoning_effort: 'high',
  request_path: '/v1/responses',
  response_transport: 'sse',
  user_agent: 'codex-tui/1.0',
  client_tool: 'Codex CLI',
  invoked_tools: ['exec_command', 'apply_patch', 'read_resource'],
  invoked_tool_counts: { exec_command: 3 },
  admin_info: { trace_id: 'private-trace' },
  tool_observation: 'complete',
}
const log = usageLogSchema.parse({
  id: 1,
  user_id: 1,
  created_at: 1,
  type: 2,
  content: '',
  model_name: 'deepseek-v4-pro',
  username: 'account-user',
  user_admin_nickname: 'Private account alias',
  token_name: 'token-1',
  group: 'DeepSeek',
  ip: '192.0.2.25',
  is_stream: true,
  use_time: 4,
  completion_tokens: 100,
  other: JSON.stringify({ ...metadata, frt: 450 }),
})
const clients: QueryClient[] = []

const ipLocation = {
  country_code: 'CN',
  country: 'China',
  region: 'Shanghai',
  city: 'Shanghai',
  latitude: 31.23,
  longitude: 121.47,
}

function IPSourceFixture() {
  const { sensitiveVisible, setSensitiveVisible } = useUsageLogsContext()
  const [visibleIP, setVisibleIP] = useState(true)
  return (
    <>
      <button
        type='button'
        onClick={() => setSensitiveVisible(!sensitiveVisible)}
      >
        Mask source
      </button>
      <button type='button' onClick={() => setVisibleIP(!visibleIP)}>
        Hide IP column
      </button>
      <LogSourceCell
        log={{
          ...log,
          other: JSON.stringify({
            ...metadata,
            ip_location: ipLocation,
            client_tool_source: 'system_prompt',
            client_tool_header: 'Sub2-API',
          }),
        }}
        isAdmin
        visibility={{ ip: visibleIP }}
      />
    </>
  )
}

const onShowDetails = () => undefined

function renderWithQueries(element: ReactNode, client?: QueryClient) {
  const queryClient =
    client ?? new QueryClient({ defaultOptions: { queries: { retry: false } } })
  clients.push(queryClient)
  const updatedAt = Date.now() + 60_000
  queryClient.setQueryData(['status'], {}, { updatedAt })
  queryClient.setQueryData(
    ['pricing'],
    { data: [], vendors: [] },
    { updatedAt }
  )
  return render(
    <QueryClientProvider client={queryClient}>
      <UsageLogsProvider>{element}</UsageLogsProvider>
    </QueryClientProvider>
  )
}

function LogSurface(props: {
  mobile: boolean
  isAdmin: boolean
  compact?: boolean
  visibility?: VisibilityState
  showViewMenu?: boolean
  metadata?: LogOtherData
}) {
  const columns = useCommonLogsColumns(
    props.isAdmin,
    onShowDetails,
    'usage',
    false,
    props.compact
  )
  const table = useReactTable({
    data: [
      props.metadata ? { ...log, other: JSON.stringify(props.metadata) } : log,
    ],
    columns,
    state: { columnVisibility: props.visibility ?? {} },
    getCoreRowModel: getCoreRowModel(),
  })
  if (props.showViewMenu) return <DataTableViewOptions table={table} />
  if (props.mobile) {
    return <UsageLogsMobileList table={table} logCategory='common' />
  }
  return (
    <table>
      <tbody>
        <tr>
          {table
            .getRowModel()
            .rows[0].getVisibleCells()
            .map((cell) => (
              <td key={cell.id} aria-label={cell.column.id}>
                {flexRender(cell.column.columnDef.cell, cell.getContext())}
              </td>
            ))}
        </tr>
      </tbody>
    </table>
  )
}

afterEach(() => {
  for (const client of clients) client.clear()
  clients.length = 0
  useAuthStore.getState().auth.reset()
  vi.restoreAllMocks()
})

test('distinguishes an identified client from an unrecorded User-Agent', () => {
  renderWithQueries(
    <LogSourceCell
      log={{ ...log, other: JSON.stringify({ client_tool: 'Claude Code' }) }}
      isAdmin
      visibility={{}}
    />
  )
  expect(screen.getByText('Claude Code')).toBeVisible()
  expect(screen.getByText('Not recorded')).toBeVisible()
})

test('shows the IP region without changing IP filtering and hides it with sensitive data or the IP column', async () => {
  await i18next.changeLanguage('en')
  const user = userEvent.setup()
  const filter = vi.fn()
  renderWithQueries(
    <LogValueFilterProvider enabled isAdmin values={{}} onFilter={filter}>
      <IPSourceFixture />
    </LogValueFilterProvider>
  )
  expect(
    await screen.findByRole('note', { name: 'IP location' })
  ).toHaveTextContent('Shanghai')
  await user.click(
    screen.getByRole('button', { name: `Filter · IP Address: ${log.ip}` })
  )
  expect(filter).toHaveBeenCalledWith('ip', log.ip)
  expect(
    screen.getByRole('img', { name: 'Inferred from system prompt' })
  ).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Mask source' }))
  expect(
    screen.queryByRole('note', { name: 'IP location' })
  ).not.toBeInTheDocument()
  expect(screen.queryByText(log.ip)).not.toBeInTheDocument()
  expect(
    screen.queryByRole('img', { name: 'Inferred from system prompt' })
  ).not.toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: 'Mask source' }))
  expect(await screen.findByRole('note', { name: 'IP location' })).toBeVisible()
  await user.click(screen.getByRole('button', { name: 'Hide IP column' }))
  expect(
    screen.queryByRole('note', { name: 'IP location' })
  ).not.toBeInTheDocument()
})

test('does not show stale or malformed location data without a usable source IP', () => {
  const view = renderWithQueries(
    <LogSourceCell
      log={{
        ...log,
        ip: '',
        other: JSON.stringify({ ip_location: ipLocation }),
      }}
      isAdmin
      visibility={{}}
    />
  )
  expect(
    screen.queryByRole('note', { name: 'IP location' })
  ).not.toBeInTheDocument()
  view.unmount()
  renderWithQueries(
    <LogSourceCell
      log={{
        ...log,
        other: JSON.stringify({
          ip_location: { ...ipLocation, city: { invalid: true } },
        }),
      }}
      isAdmin
      visibility={{}}
    />
  )
  expect(
    screen.queryByRole('note', { name: 'IP location' })
  ).not.toBeInTheDocument()
})

test('updates localized IP regions across supported interface languages without invalid Intl locales', async () => {
  renderWithQueries(
    <LogSourceCell
      log={{ ...log, other: JSON.stringify({ ip_location: ipLocation }) }}
      isAdmin
      visibility={{}}
    />
  )
  try {
    for (const language of [
      'en',
      'zhCN',
      'zhTW',
      'fr',
      'ru',
      'ja',
      'vi',
      'invalid-locale',
    ]) {
      await i18next.changeLanguage(language)
      const location = await screen.findByRole('note')
      expect(location).toBeVisible()
      if (language === 'zhCN' || language === 'zhTW') {
        expect(location).toHaveTextContent('上海')
      }
    }
  } finally {
    await i18next.changeLanguage('en')
  }
})

test.each([
  ['ran-110', 'Home node'],
  ['ran-us2', 'US2 node'],
  ['ran-us2b', 'ran-us2b'],
  ['custom-gateway', 'custom-gateway'],
])(
  'shows the recorded gateway %s to administrators with the exact node on focus',
  async (node, label) => {
    const user = userEvent.setup()
    renderWithQueries(
      <LogSurface
        mobile={false}
        isAdmin
        metadata={{ ...metadata, admin_info: { node_name: node } }}
      />
    )
    expect(screen.getByText(label)).toBeVisible()
    expect(
      screen.getByText(label).closest('[data-slot="status-badge"]')
    ).toHaveClass('text-muted-foreground')
    screen.getByRole('img', { name: `Node Name: ${label}` }).focus()
    await user.keyboard('{Shift}')
    expect(await screen.findByRole('tooltip')).toHaveTextContent(
      `Node ID: ${node}`
    )
  }
)

test('does not expose cached node metadata to personal views or guess an unrecorded node', () => {
  renderWithQueries(
    <LogSurface
      mobile={false}
      isAdmin={false}
      metadata={{
        ...metadata,
        admin_info: { node_name: 'ran-us2' },
        root_info: { node_name: 'ran-110' },
      }}
    />
  )
  expect(screen.queryByText('US2 node')).not.toBeInTheDocument()
  expect(screen.queryByText('Home node')).not.toBeInTheDocument()
  renderWithQueries(<LogSurface mobile={false} isAdmin metadata={{}} />)
  expect(screen.queryByText('Home node')).not.toBeInTheDocument()
})

test.each(['source', 'details'] as const)(
  'marks test requests without replacing their client and explains the marker on focus (%s)',
  async (surface) => {
    const user = userEvent.setup()
    const markedMetadata = {
      client_tool: 'Sub2-API',
      request_purpose: 'test',
    } as const
    render(
      <UsageLogsProvider>
        {surface === 'source' ? (
          <LogSourceCell
            log={{ ...log, other: JSON.stringify(markedMetadata) }}
            isAdmin
            visibility={{ user_agent: false, ip: false }}
          />
        ) : (
          <RequestMetadataTags isAdmin metadata={markedMetadata} expanded />
        )}
      </UsageLogsProvider>
    )
    expect(screen.getByText('Sub2-API')).toBeVisible()
    const marker = screen.getByRole('img', { name: 'Test request' })
    expect(screen.queryByText('Test request')).not.toBeInTheDocument()
    await user.tab()
    if (surface === 'source') await user.tab()
    expect(marker).toHaveFocus()
    expect(await screen.findByRole('tooltip')).toHaveTextContent('Test request')
  }
)

test.each(['source', 'tags', 'overview'] as const)(
  'explains prompt-based client inference and preserves the header-based client (%s)',
  async (surface) => {
    const user = userEvent.setup()
    const inferred: LogOtherData = {
      client_tool: 'Claude Code',
      client_tool_source: 'system_prompt',
      client_tool_header: 'Sub2-API',
    }
    let content: ReactNode
    if (surface === 'source') {
      content = (
        <LogSourceCell
          log={{ ...log, other: JSON.stringify(inferred) }}
          isAdmin
          visibility={{ user_agent: false, ip: false }}
        />
      )
    } else if (surface === 'tags') {
      content = <RequestMetadataTags isAdmin metadata={inferred} expanded />
    } else {
      content = <LogRequestInfoCards log={log} other={inferred} isAdmin />
    }
    render(<UsageLogsProvider>{content}</UsageLogsProvider>)
    expect(screen.getByText('Claude Code')).toBeVisible()
    expect(screen.queryByText('Sub2-API')).not.toBeInTheDocument()
    const marker = screen.getByRole('img', {
      name: 'Inferred from system prompt',
    })
    marker.focus()
    await user.keyboard('{Shift}')
    const explanation = await screen.findByRole('tooltip')
    expect(explanation).toHaveTextContent('Inferred from system prompt')
    expect(explanation).toHaveTextContent('Header-based client: Sub2-API')
  }
)

test('does not add an inference marker to historical header records or disclose it in personal views', () => {
  const view = render(<RequestMetadataTags isAdmin metadata={metadata} />)
  expect(
    screen.queryByRole('img', { name: 'Inferred from system prompt' })
  ).not.toBeInTheDocument()
  view.rerender(
    <RequestMetadataTags
      isAdmin
      metadata={{ ...metadata, client_tool_source: 'headers' }}
    />
  )
  expect(
    screen.queryByRole('img', { name: 'Inferred from system prompt' })
  ).not.toBeInTheDocument()
  const inferred: LogOtherData = {
    ...metadata,
    client_tool_source: 'system_prompt',
    client_tool_header: 'Sub2-API',
  }
  view.rerender(
    <UsageLogsProvider>
      <LogSourceCell
        log={{ ...log, other: JSON.stringify(inferred) }}
        isAdmin={false}
        visibility={{}}
      />
      <RequestMetadataTags isAdmin={false} metadata={inferred} />
      <LogRequestInfoCards log={log} other={inferred} isAdmin={false} />
    </UsageLogsProvider>
  )
  expect(
    screen.queryByRole('img', { name: 'Inferred from system prompt' })
  ).not.toBeInTheDocument()
  expect(screen.queryByText('Sub2-API')).not.toBeInTheDocument()
  expect(screen.queryByText('Codex CLI')).not.toBeInTheDocument()
})

test.each(['source', 'details'] as const)(
  'does not label ordinary, unknown-purpose or personal requests as tests (%s)',
  (surface) => {
    const view = render(<UsageLogsProvider>{null}</UsageLogsProvider>)
    for (const [purpose, isAdmin] of [
      [undefined, true],
      ['load_test', true],
      [['test'], true],
      ['test', false],
    ] as const) {
      const row = {
        ...log,
        other: JSON.stringify({
          client_tool: 'Sub2-API',
          request_purpose: purpose,
        }),
      }
      const rowMetadata: LogOtherData = JSON.parse(row.other)
      view.rerender(
        <UsageLogsProvider>
          {surface === 'source' ? (
            <LogSourceCell log={row} isAdmin={isAdmin} visibility={{}} />
          ) : (
            <RequestMetadataTags
              isAdmin={isAdmin}
              metadata={rowMetadata}
              expanded
            />
          )}
        </UsageLogsProvider>
      )
      expect(
        screen.queryByRole('img', { name: 'Test request' })
      ).not.toBeInTheDocument()
      if (isAdmin) expect(screen.getByText('Sub2-API')).toBeVisible()
    }
  }
)

test('leaves old records without metadata unlabelled instead of claiming no tools were called', () => {
  const view = render(<RequestMetadataTags isAdmin metadata={{}} expanded />)
  expect(
    screen.queryByRole('group', { name: 'Request attributes' })
  ).not.toBeInTheDocument()
  view.rerender(
    <RequestMetadataTags
      isAdmin
      metadata={{ tool_observation: 'complete' }}
      expanded
    />
  )
  expect(screen.queryByText('No tools invoked')).not.toBeInTheDocument()
  view.rerender(
    <RequestMetadataTags
      isAdmin
      metadata={{ reasoning_effort: 'none' }}
      expanded
    />
  )
  expect(screen.getByText('Reasoning: none')).toBeInTheDocument()
  expect(screen.queryByText('No tools invoked')).not.toBeInTheDocument()
})

test('distinguishes confirmed empty tools from a partial observation and explains the icon on focus', async () => {
  const user = userEvent.setup()
  const label = 'Tool details incomplete'
  const view = render(
    <RequestMetadataTags
      isAdmin
      metadata={{ invoked_tools: [], tool_observation: 'complete' }}
      expanded
    />
  )
  expect(screen.getByText('No tools invoked')).toBeInTheDocument()
  expect(screen.queryByRole('img', { name: label })).not.toBeInTheDocument()
  view.rerender(
    <RequestMetadataTags
      isAdmin
      metadata={{ invoked_tools: [], tool_observation: 'partial' }}
      expanded
    />
  )
  const indicator = screen.getByRole('img', { name: label })
  expect(screen.queryByText(label)).not.toBeInTheDocument()
  expect(screen.queryByText('No tools invoked')).not.toBeInTheDocument()
  await user.tab()
  expect(indicator).toHaveFocus()
  expect(await screen.findByRole('tooltip')).toHaveTextContent(label)
})

test('explains the partial observation icon on hover alongside recorded tool calls', async () => {
  const user = userEvent.setup()
  const label = 'Tool details incomplete'
  render(
    <RequestMetadataTags
      isAdmin
      field='invoked_tools'
      metadata={{
        invoked_tools: ['exec_command'],
        tool_observation: 'partial',
      }}
    />
  )
  expect(
    screen.getByRole('button', { name: 'Tool: exec_command' })
  ).toBeVisible()
  expect(screen.queryByText(label)).not.toBeInTheDocument()
  await user.hover(screen.getByRole('img', { name: label }))
  expect(await screen.findByRole('tooltip')).toHaveTextContent(label)
})

test('shows two tools and lets keyboard users expand the remaining tool names', async () => {
  const user = userEvent.setup()
  render(<RequestMetadataTags isAdmin metadata={metadata} />)
  expect(screen.getByText('Reasoning: high')).toBeInTheDocument()
  expect(screen.getByTitle('Client: Codex CLI')).toHaveTextContent('Codex CLI')
  expect(screen.queryByText('Tool: read_resource')).not.toBeInTheDocument()
  const more = screen.getByRole('button', { name: 'Show all invoked tools' })
  expect(more).toHaveTextContent('+1')
  expect(more.closest('[data-slot=request-tool-tags]')).toHaveClass(
    'w-full',
    '[&>div]:flex-wrap',
    '[&>div>div]:flex-wrap'
  )
  expect(
    screen.getByText('Tool: exec_command').closest('[data-slot=status-badge]')
  ).toHaveClass('h-auto', 'min-h-5', 'shrink-0')
  more.focus()
  await user.keyboard('{Enter}')
  expect(await screen.findByText('Tool: read_resource')).toHaveClass(
    'whitespace-normal',
    'break-all'
  )
  expect(more).toHaveAttribute('aria-expanded', 'true')
  expect(
    screen.getByText('Tool: read_resource').closest('[data-slot=status-badge]')
  ).toHaveClass('h-auto', 'min-h-5')
  await user.keyboard('{Escape}')
  await waitFor(() => expect(more).toHaveAttribute('aria-expanded', 'false'))
  expect(more).toHaveFocus()
})

test('wraps complete long tool names in details and ignores malformed or duplicate names', async () => {
  const longName =
    'mcp__company_support__lookup_customer_account_and_active_subscriptions'
  const malformed = {
    client_tool: 123,
    reasoning_effort: {},
    invoked_tools: [
      null,
      '',
      '  ',
      longName,
      longName,
      '<img src=x onerror=alert(1)>',
    ],
  } as unknown as LogOtherData
  const i18n = i18next.createInstance()
  await i18n.init({
    lng: 'en',
    fallbackLng: 'en',
    resources: { en: { translation: {} } },
    // Match the app: React escapes text after i18next interpolation.
    interpolation: { escapeValue: false },
  })
  const view = render(
    <I18nextProvider i18n={i18n}>
      <RequestMetadataTags isAdmin metadata={malformed} expanded />
    </I18nextProvider>
  )
  const group = screen.getByRole('group', { name: 'Request attributes' })
  expect(group).toHaveClass('flex-wrap', 'min-w-0')
  expect(screen.getAllByText(`Tool: ${longName}`)).toHaveLength(1)
  expect(screen.getByText(`Tool: ${longName}`)).toHaveClass(
    'whitespace-normal',
    'break-all'
  )
  expect(
    screen.getByText(`Tool: ${longName}`).closest('[data-slot=status-badge]')
  ).toHaveClass('h-auto', 'min-h-5')
  expect(
    screen.getByText('Tool: <img src=x onerror=alert(1)>')
  ).toBeInTheDocument()
  expect(view.container.querySelector('img')).toBeNull()
  expect(screen.queryByText(/Reasoning:/)).not.toBeInTheDocument()
})

test('separates user, token and group while preserving request source and token metrics', () => {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 10 })
  renderWithQueries(<LogSurface mobile={false} isAdmin />)
  const cell = (name: string) => screen.getByRole('cell', { name })
  expect(cell('model_name')).toHaveTextContent(log.model_name)
  expect(cell('model_name')).not.toHaveTextContent(
    /Codex CLI|high|exec_command/
  )
  expect(cell('reasoning_effort')).toHaveTextContent('high')
  expect(cell('username')).toHaveTextContent('Private account alias')
  expect(cell('username')).not.toHaveTextContent(log.username)
  expect(within(cell('username')).getByTitle(log.username)).toHaveTextContent(
    'Private account alias'
  )
  expect(cell('username')).not.toHaveTextContent(log.token_name)
  expect(cell('token_name')).toHaveTextContent(log.token_name)
  expect(cell('token_name')).not.toHaveTextContent(log.group)
  expect(cell('group')).toHaveTextContent(log.group)
  expect(cell('group')).not.toHaveTextContent(log.username)
  const source = within(cell('request_source'))
  for (const text of ['Codex CLI', 'codex-tui/1.0', log.ip]) {
    expect(source.getByText(text)).toBeVisible()
  }
  const tools = within(cell('invoked_tools'))
  for (const name of ['exec_command', 'apply_patch', 'read_resource']) {
    expect(tools.getByText(name)).toHaveClass('sr-only')
  }
  expect(
    tools.queryByRole('button', { name: 'Show all invoked tools' })
  ).not.toBeInTheDocument()
  const transport = within(cell('is_stream'))
  expect(transport.getByText('/v1/responses')).toBeVisible()
  expect(transport.getByText('SSE')).toBeVisible()
  const performance = within(cell('prompt_tokens'))
  expect(performance.getByRole('term', { name: 'Output Tokens' })).toBeVisible()
  for (const text of ['450ms', '4.0s', '25 t/s']) {
    expect(performance.getByText(text)).toBeVisible()
  }
  expect(cell('is_stream')).not.toHaveTextContent('t/s')
})

test('opens a fourth tool with the keyboard when using compact tool icons', async () => {
  const user = userEvent.setup()
  render(
    <RequestMetadataTags
      field='invoked_tools'
      isAdmin
      metadata={{
        invoked_tools: ['bash', 'read', 'web_search', 'file_search'],
        invoked_tool_counts: { bash: 4, file_search: 0.5 },
        web_search_call_count: 3,
        file_search_call_count: 7,
      }}
    />
  )
  expect(screen.getByText('web_search')).toHaveClass('sr-only')
  expect(screen.queryByText('file_search')).not.toBeInTheDocument()
  const more = screen.getByRole('button', { name: 'Show all invoked tools' })
  more.focus()
  await user.keyboard('{Enter}')
  const panel = within(await screen.findByRole('dialog'))
  const counts = panel.getAllByRole('definition').map((row) => row.textContent)
  expect(counts).toEqual([
    'Count ×4',
    'Count Not recorded',
    'Count ×3',
    'Count ×7',
  ])
  expect(panel.getAllByRole('term').map((term) => term.textContent)).toEqual([
    'bash',
    'read',
    'web_search',
    'file_search',
  ])
  await user.keyboard('{Escape}')
  await waitFor(() => expect(more).toHaveAttribute('aria-expanded', 'false'))
  expect(more).toHaveFocus()
})

test.each(['desktop', 'compact', 'mobile'] as const)(
  'shows only the selected tool type and count without loading its trace (%s)',
  async (surface) => {
    useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 10 })
    const get = vi.spyOn(api, 'get')
    renderWithQueries(
      <LogSurface
        mobile={surface === 'mobile'}
        compact={surface === 'compact'}
        isAdmin
      />
    )
    const area =
      surface === 'compact'
        ? within(screen.getByRole('cell', { name: 'model_name' }))
        : screen
    const target = area.getByRole('button', { name: 'Tool: exec_command' })
    if (surface === 'mobile') await userEvent.click(target)
    else await userEvent.hover(target)
    const dialog = within(await screen.findByRole('dialog'))
    expect(dialog.getAllByRole('term')).toHaveLength(1)
    expect(dialog.getByRole('term')).toHaveTextContent('exec_command')
    expect(dialog.getByRole('definition')).toHaveTextContent('×3')
    expect(dialog.queryByText('Parameters')).not.toBeInTheDocument()
    expect(dialog.queryByText('Tool result')).not.toBeInTheDocument()
    expect(
      get.mock.calls.some(([path]) => String(path).startsWith('/api/log/trace'))
    ).toBe(false)
  }
)

test.each([false, true])(
  'allows hiding model and client independently of reasoning and tools (mobile: %s)',
  (mobile) => {
    useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 10 })
    renderWithQueries(
      <LogSurface
        mobile={mobile}
        isAdmin
        visibility={{
          model_name: false,
          client_tool: false,
          request_path: false,
        }}
      />
    )
    expect(screen.queryByText(log.model_name)).not.toBeInTheDocument()
    expect(screen.queryByText('Codex CLI')).not.toBeInTheDocument()
    expect(screen.queryByText('/v1/responses')).not.toBeInTheDocument()
    expect(screen.getByText('codex-tui/1.0')).toBeVisible()
    expect(screen.getByText(log.ip)).toBeVisible()
    expect(screen.getByText('SSE')).toBeVisible()
    expect(screen.getByText(/^(Reasoning: )?high$/)).toBeVisible()
    expect(screen.getByText(/^(Tool: )?exec_command$/)).toBeVisible()
  }
)

test.each([false, true])(
  'allows hiding the IP and response mode while keeping the other details (mobile: %s)',
  (mobile) => {
    useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 10 })
    renderWithQueries(
      <LogSurface
        mobile={mobile}
        isAdmin
        visibility={{ ip: false, response_transport: false }}
      />
    )
    expect(screen.queryByText(log.ip)).not.toBeInTheDocument()
    expect(screen.queryByText('SSE')).not.toBeInTheDocument()
    expect(screen.getByText('Codex CLI')).toBeVisible()
    expect(screen.getByText('codex-tui/1.0')).toBeVisible()
    expect(screen.getByText('/v1/responses')).toBeVisible()
  }
)

test.each([false, true])(
  'hides admin metadata from personal logs even if the row contains it (mobile: %s)',
  (mobile) => {
    renderWithQueries(<LogSurface mobile={mobile} isAdmin={false} />)
    expect(screen.getByText(/^(Reasoning: )?high$/)).toBeVisible()
    expect(screen.queryByText('Codex CLI')).not.toBeInTheDocument()
    expect(screen.queryByText(/exec_command/)).not.toBeInTheDocument()
    expect(screen.queryByText('codex-tui/1.0')).not.toBeInTheDocument()
    expect(
      screen.queryByText(/Private account alias|account-user/)
    ).not.toBeInTheDocument()
    expect(screen.getByText(log.ip)).toBeVisible()
    expect(screen.getByText(log.token_name)).toBeVisible()
    expect(screen.getByText('SSE')).toBeVisible()
    expect(screen.queryByText('/v1/responses')).not.toBeInTheDocument()
  }
)

test('updates the column picker when an admin switches from all logs to personal logs', async () => {
  const user = userEvent.setup()
  function SwitchScope() {
    const [isAdmin, setIsAdmin] = useState(true)
    return (
      <>
        <button type='button' onClick={() => setIsAdmin(false)}>
          Personal logs
        </button>
        <LogSurface mobile={false} isAdmin={isAdmin} showViewMenu />
      </>
    )
  }
  renderWithQueries(<SwitchScope />)
  await user.click(screen.getByRole('button', { name: 'View' }))
  expect(screen.getByRole('menuitemcheckbox', { name: 'Tools' })).toBeVisible()
  for (const name of ['User', 'Token', 'Group']) {
    expect(screen.getByRole('menuitemcheckbox', { name })).toBeVisible()
  }
  await user.keyboard('{Escape}')
  await user.click(screen.getByRole('button', { name: 'Personal logs' }))
  await user.click(screen.getByRole('button', { name: 'View' }))
  expect(
    screen.getByRole('menuitemcheckbox', { name: 'Reasoning Effort' })
  ).toBeVisible()
  expect(
    screen.queryByRole('menuitemcheckbox', { name: 'Tools' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('menuitemcheckbox', { name: 'Client' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('menuitemcheckbox', { name: 'User' })
  ).not.toBeInTheDocument()
  expect(screen.getByRole('menuitemcheckbox', { name: 'Token' })).toBeVisible()
  expect(screen.getByRole('menuitemcheckbox', { name: 'Group' })).toBeVisible()
})

test('shows only reasoning in owner details even when cached data contains admin tags', () => {
  renderWithQueries(
    <DetailsDialog
      log={log}
      isAdmin={false}
      isRoot={false}
      open
      onOpenChange={() => undefined}
    />
  )
  expect(screen.getByText('Reasoning Effort')).toBeVisible()
  expect(screen.getByText('high')).toBeVisible()
  expect(screen.queryByText('Codex CLI')).not.toBeInTheDocument()
  expect(screen.queryByText(/Tool:/)).not.toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: 'Show all invoked tools' })
  ).not.toBeInTheDocument()
})

test('keeps request tags visible when the administrator opens the trace', async () => {
  useAuthStore.getState().auth.setUser({ id: 1, username: 'admin', role: 10 })
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const leg: RequestTraceLeg = {
    seq: 0,
    attempt: 0,
    direction: 'client_response',
    channel_id: 0,
    format: 'openai',
    method: '',
    url: '',
    status: 200,
    headers: null,
    body: '',
    body_size: 0,
    truncated: false,
    has_object: false,
    rendered: { content: 'Hello', stream: false },
  }
  client.setQueryData(
    ['usage-logs', 'request-trace', 1, 10, 'trace-tags'],
    [leg]
  )
  renderWithQueries(
    <RequestTraceSection traceId='trace-tags' enabled metadata={metadata} />,
    client
  )
  await userEvent.click(
    screen.getByRole('button', { name: 'View request trace' })
  )
  const dialog = await screen.findByRole('dialog', { name: 'Request Trace' })
  await userEvent.click(
    await within(dialog).findByRole('button', {
      name: 'Show all invoked tools',
    })
  )
  expect(await screen.findByText('Tool: read_resource')).toBeInTheDocument()
  expect(within(dialog).getByText('Reasoning: high')).toBeInTheDocument()
  expect(within(dialog).getByText('Codex CLI')).toBeInTheDocument()
})

test.each([
  ['enabled', 'enabled'],
  ['adaptive', 'adaptive'],
  ['low', 'low'],
  ['medium', 'medium'],
  ['xhigh', 'xhigh'],
  ['max', 'max'],
  ['  Provider_Custom_Level  ', 'Provider_Custom_Level'],
])(
  'preserves provider effort %s without translation or case normalization',
  (effort, label) => {
    render(
      <RequestMetadataTags isAdmin metadata={{ reasoning_effort: effort }} />
    )
    expect(screen.getByText(`Reasoning: ${label}`)).toBeInTheDocument()
  }
)

test.each(['US API', ''])(
  'shows ingress %s separately from its processing node and exposes the recorded Host on focus',
  async (name) => {
    const user = userEvent.setup()
    renderWithQueries(
      <LogSurface
        mobile={false}
        isAdmin
        metadata={{
          ...metadata,
          admin_info: {
            ingress_host: 'us.example.com:443',
            ingress_name: name,
            node_name: 'ran-us2',
          },
        }}
      />
    )
    expect(screen.getByText('US2 node')).toBeVisible()
    const label = name || 'us.example.com:443'
    screen.getByLabelText(`Request ingress: ${label}`).focus()
    await user.keyboard('{Shift}')
    expect(await screen.findByRole('tooltip')).toHaveTextContent(
      'Ingress Host: us.example.com:443'
    )
  }
)

test('omits ingress names for personal views and missing historical Hosts', () => {
  const { rerender } = renderWithQueries(
    <LogSurface
      mobile={false}
      isAdmin={false}
      metadata={{
        ...metadata,
        admin_info: {
          ingress_host: 'private.example.com',
          ingress_name: 'Private ingress',
        },
      }}
    />
  )
  expect(screen.queryByText('Private ingress')).not.toBeInTheDocument()
  expect(screen.queryByText('private.example.com')).not.toBeInTheDocument()
  rerender(
    <UsageLogsProvider>
      <LogRequestInfoCards
        log={log}
        other={{ admin_info: { ingress_name: 'Stale label' } }}
        isAdmin={false}
      />
    </UsageLogsProvider>
  )
  expect(screen.queryByText('Stale label')).not.toBeInTheDocument()
})

test('shows the raw ingress Host as a copyable value in administrator request details', () => {
  render(
    <LogRequestInfoCards
      log={log}
      other={{
        admin_info: {
          ingress_host: '[2001:db8::1]:8079',
          ingress_name: 'Home ingress',
        },
      }}
      isAdmin
    />
  )
  expect(screen.getByText('Home ingress')).toBeVisible()
  expect(screen.getByText('[2001:db8::1]:8079')).toBeVisible()
  expect(
    screen.getByRole('button', { name: 'Copy to clipboard · Ingress Host' })
  ).toBeVisible()
})

test('updates an existing log node label from the current mapping and restores its default after removal', async () => {
  const user = userEvent.setup()
  const current = {
    ...metadata,
    admin_info: {
      node_name: 'ran-110',
      node_display_name: 'Home processing gateway',
    },
  }
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  const { rerender } = renderWithQueries(
    <LogSurface mobile={false} isAdmin metadata={current} />,
    client
  )
  expect(screen.getByText('Home processing gateway')).toBeVisible()
  screen
    .getByRole('img', { name: 'Node Name: Home processing gateway' })
    .focus()
  await user.keyboard('{Shift}')
  expect(await screen.findByRole('tooltip')).toHaveTextContent(
    'Home processing gateway'
  )
  expect(screen.getByRole('tooltip')).toHaveTextContent('Node ID: ran-110')
  rerender(
    <QueryClientProvider client={client}>
      <UsageLogsProvider>
        <LogSurface
          mobile={false}
          isAdmin
          metadata={{ ...metadata, admin_info: { node_name: 'ran-110' } }}
        />
      </UsageLogsProvider>
    </QueryClientProvider>
  )
  expect(screen.getByText('Home node')).toBeVisible()
  expect(screen.queryByText('Home processing gateway')).not.toBeInTheDocument()
})

test('shows the custom processing name beside a copyable stable node ID in details', () => {
  render(
    <LogRequestInfoCards
      log={log}
      other={{
        admin_info: {
          node_name: 'ran-us2',
          node_display_name: 'US processing gateway',
        },
      }}
      isAdmin
    />
  )
  expect(screen.getByText('US processing gateway')).toBeVisible()
  expect(screen.getByText('ran-us2')).toBeVisible()
  expect(
    screen.getByRole('button', { name: 'Copy to clipboard · Node ID' })
  ).toBeVisible()
})

test('does not expose custom node labels in personal views or invent a node for a label without an ID', () => {
  const current = {
    admin_info: {
      node_name: 'ran-110',
      node_display_name: 'Private processing gateway',
    },
  }
  renderWithQueries(
    <LogSurface mobile={false} isAdmin={false} metadata={current} />
  )
  render(<LogRequestInfoCards log={log} other={current} isAdmin={false} />)
  renderWithQueries(
    <LogSurface
      mobile={false}
      isAdmin
      metadata={{ admin_info: { node_display_name: 'Orphan label' } }}
    />
  )
  expect(
    screen.queryByText('Private processing gateway')
  ).not.toBeInTheDocument()
  expect(screen.queryByText('Orphan label')).not.toBeInTheDocument()
})
