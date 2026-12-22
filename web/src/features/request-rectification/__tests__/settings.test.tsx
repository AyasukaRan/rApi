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
import { afterEach, beforeEach, expect, test, vi } from 'vitest'

import { api } from '@/lib/api'

import { RequestRectification } from '..'
import { rules } from '../rules'

let client: QueryClient
const endpoint = '/api/option/request_policy'
const first = 'Group tool calls with their results'
let options: Record<string, string>
let statsFailure: boolean

beforeEach(() => {
  client = new QueryClient({
    defaultOptions: { queries: { retry: false }, mutations: { retry: false } },
  })
  vi.spyOn(window, 'scrollTo').mockImplementation(() => undefined)
  statsFailure = false
  options = {
    ...Object.fromEntries(rules.map((r) => [`rectification.${r.id}`, 'apply'])),
    'rectification.enabled': 'true',
    'rectification.deepseek_repeated_call_id': 'observe',
    RetryTimes: '2',
  }
  vi.spyOn(api, 'get').mockImplementation(async (url) => {
    if (url === endpoint) return { data: { success: true, data: { options } } }
    if (url === `${endpoint}/rectification_activity`) {
      if (statsFailure) throw new Error('offline')
      return {
        data: {
          success: true,
          data: {
            scanned: 200,
            matched: 17,
            p95_us: 456,
            rules: {
              deepseek_assistant_tool_order: {
                applied: 12,
                observed: 5,
                last_at: 1700000000,
              },
            },
          },
        },
      }
    }
    throw new Error('unexpected API call')
  })
  vi.spyOn(api, 'patch').mockImplementation(async (_url, body) => {
    const patch = body as { options: Record<string, string> }
    options = { ...options, ...patch.options }
    return { data: { success: true, data: { options } } }
  })
})
afterEach(() => {
  cleanup()
  client.clear()
  vi.restoreAllMocks()
})

function mount() {
  const router = createRouter({
    routeTree: createRootRoute({ component: RequestRectification }),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  })
  render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
  return userEvent.setup()
}

test('shows the matching rule, counters and safe before and after example', async () => {
  const user = mount()
  const title = await screen.findByRole('button', { name: first })
  const row = within(screen.getByRole('row', { name: /Group tool calls/ }))
  expect(await row.findByText('12')).toBeInTheDocument()
  expect(row.getByText('5')).toBeInTheDocument()
  expect(screen.getByText(/456 µs/)).toBeInTheDocument()
  await user.click(title)
  expect(title).toHaveAttribute('aria-expanded', 'true')
  expect(
    row.getByText('assistant · call a · call b · output b · output a')
  ).toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: 'Messages' }))
  expect(title).not.toBeInTheDocument()
  expect(
    screen.getByRole('button', { name: 'Wrap text fragments' })
  ).toBeInTheDocument()
  await user.type(screen.getByRole('searchbox'), 'not-in-the-rules')
  expect(screen.getByText('No matches')).toBeInTheDocument()
})

test('confirms only changed settings and keeps the draft after a failed save', async () => {
  const user = mount()
  const row = within(
    await screen.findByRole('row', { name: /Group tool calls/ })
  )
  const observe = row.getByRole('button', { name: 'Observe only' })
  const save = screen.getByRole('button', { name: 'Save changes' })
  expect(save).toBeDisabled()
  await user.click(observe)
  expect(observe).toHaveAttribute('aria-pressed', 'true')
  await user.click(save)
  expect(api.patch).not.toHaveBeenCalled()
  vi.mocked(api.patch).mockResolvedValueOnce({
    data: { success: false, message: 'Rejected' },
  })
  await user.click(await screen.findByRole('button', { name: 'Apply changes' }))
  await waitFor(() =>
    expect(screen.queryByRole('alertdialog')).not.toBeInTheDocument()
  )
  expect(save).toBeEnabled()
  expect(observe).toHaveAttribute('aria-pressed', 'true')
  await user.click(save)
  await user.click(await screen.findByRole('button', { name: 'Apply changes' }))
  await waitFor(() => expect(save).toBeDisabled())
  expect(api.patch).toHaveBeenCalledTimes(2)
  expect(api.patch).toHaveBeenLastCalledWith(endpoint, {
    options: { 'rectification.deepseek_assistant_tool_order': 'observe' },
  })
})

test('a statistics outage does not disable configuration or turn unavailable counts into zero', async () => {
  statsFailure = true
  const user = mount()
  await screen.findByText('Failed to query statistics')
  const enabled = screen.getByRole('switch', {
    name: 'DeepSeek request rectification',
  })
  await user.click(enabled)
  expect(enabled).not.toBeChecked()
  const row = within(screen.getByRole('row', { name: /Group tool calls/ }))
  expect(row.getByRole('button', { name: 'Auto-fix' })).toHaveAttribute(
    'aria-disabled',
    'true'
  )
  expect(row.queryByText('0')).not.toBeInTheDocument()
  await user.click(screen.getByRole('button', { name: 'Discard changes' }))
  expect(enabled).toBeChecked()
  expect(api.patch).not.toHaveBeenCalled()
})

test('a policy refresh keeps the draft without overwriting another rule on save', async () => {
  const user = mount()
  const row = within(
    await screen.findByRole('row', { name: /Group tool calls/ })
  )
  await user.click(row.getByRole('button', { name: 'Observe only' }))
  options = { ...options, 'rectification.deepseek_chat_tool_order': 'off' }
  await act(async () => {
    await client.invalidateQueries({ queryKey: ['request-policy'] })
  })
  const other = within(
    screen.getByRole('row', { name: /Restore the next tool result/ })
  )
  await waitFor(() =>
    expect(other.getByRole('button', { name: 'Off' })).toHaveAttribute(
      'aria-pressed',
      'true'
    )
  )
  expect(row.getByRole('button', { name: 'Observe only' })).toHaveAttribute(
    'aria-pressed',
    'true'
  )
  await user.click(screen.getByRole('button', { name: 'Save changes' }))
  await user.click(await screen.findByRole('button', { name: 'Apply changes' }))
  await waitFor(() =>
    expect(api.patch).toHaveBeenCalledWith(endpoint, {
      options: { 'rectification.deepseek_assistant_tool_order': 'observe' },
    })
  )
})

test('a gateway without the rule catalog cannot be edited with guessed defaults', async () => {
  delete options['rectification.deepseek_assistant_tool_order']
  mount()
  expect(
    await screen.findByText('This gateway version does not expose all rules.')
  ).toBeInTheDocument()
  expect(screen.queryByRole('switch')).not.toBeInTheDocument()
})
