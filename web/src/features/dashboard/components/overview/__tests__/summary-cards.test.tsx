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
import { afterEach, beforeEach, expect, it, vi } from 'vitest'

import { formatTimestamp } from '@/features/subscriptions/lib/format'
import type { UserSubscription } from '@/features/subscriptions/types'
import { api } from '@/lib/api'
import { formatQuota } from '@/lib/format'
import { useAuthStore, type UserDailyQuota } from '@/stores/auth-store'
import { useSystemConfigStore } from '@/stores/system-config-store'

import { SummaryCards } from '../summary-cards'

let client: QueryClient
let dailyQuota: UserDailyQuota | null
let dynamicPacing: boolean | undefined
const now = Math.floor(Date.now() / 1000)
const dailyQuotaFixture: UserDailyQuota = {
  day: now - 3600,
  reset_at: now + 82800,
  limit: 5000000,
  used: 1300000,
  reserved: 500000,
  remaining: 3200000,
  ready: true,
}
const subscription: UserSubscription = {
  id: 1,
  user_id: 1,
  plan_id: 1,
  status: 'active',
  start_time: now - 3600,
  end_time: now + 864000,
  amount_total: 1000000,
  amount_used: 250000,
  next_reset_time: now + 86400,
}

beforeEach(() => {
  localStorage.clear()
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
  dailyQuota = { ...dailyQuotaFixture }
  dynamicPacing = undefined
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'member', role: 1, quota: 0 })
  client = new QueryClient({ defaultOptions: { queries: { retry: false } } })
  client.setQueryData(['status'], {}, { updatedAt: Date.now() + 60000 })
})
afterEach(() => {
  cleanup()
  client.clear()
  useAuthStore.getState().auth.reset()
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
  localStorage.clear()
})

function mockSubscriptions(subscriptions: UserSubscription[]) {
  return vi.spyOn(api, 'get').mockImplementation(async (path) => {
    if (path === '/api/user/self') {
      return {
        data: {
          success: true,
          data: {
            ...useAuthStore.getState().auth.user,
            daily_quota: dailyQuota,
            minute_billing_dynamic: dynamicPacing,
          },
        },
      }
    }
    return {
      data: {
        success: true,
        data:
          path === '/api/subscription/self'
            ? {
                billing_preference: 'wallet_only',
                subscriptions: subscriptions.map((subscription) => ({
                  subscription,
                })),
                all_subscriptions: [],
              }
            : [],
      },
    }
  })
}
async function renderSummary() {
  const router = createRouter({
    routeTree: createRootRoute({ component: SummaryCards }),
    history: createMemoryHistory({ initialEntries: ['/'] }),
  })
  await router.load()
  return render(
    <QueryClientProvider client={client}>
      <RouterProvider router={router} />
    </QueryClientProvider>
  )
}

it('shows an active subscription instead of reporting an empty wallet as depleted', async () => {
  mockSubscriptions([subscription])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(await within(card).findByText('Subscription remaining')).toBeVisible()
  expect(within(card).getByText(formatQuota(750000))).toBeVisible()
  expect(within(card).getByText('Current period usage')).toBeVisible()
  expect(within(card).getByText(formatQuota(250000))).toBeVisible()
  expect(within(card).getByText('Next subscription refresh')).toBeVisible()
  expect(within(card).getByText(formatTimestamp(now + 86400))).toBeVisible()
  expect(within(card).queryByText('Balance depleted')).not.toBeInTheDocument()
  expect(within(card).queryByText('Runway')).not.toBeInTheDocument()
})

it('clamps each active subscription before summing and selects its next scheduled refresh', async () => {
  mockSubscriptions([
    { ...subscription, amount_used: 1200000 },
    {
      ...subscription,
      id: 2,
      amount_total: 500000,
      amount_used: 50000,
      next_reset_time: now + 3600,
    },
    { ...subscription, id: 3, end_time: now - 1, amount_used: 0 },
    { ...subscription, id: 4, status: 'cancelled', amount_used: 0 },
  ])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(await within(card).findByText(formatQuota(450000))).toBeVisible()
  expect(within(card).getByText(formatTimestamp(now + 3600))).toBeVisible()
})

it('keeps an exhausted active subscription and its refresh time instead of falling back to the wallet', async () => {
  mockSubscriptions([{ ...subscription, amount_used: 1000000 }])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(
    await within(card).findByText('Subscription quota depleted')
  ).toBeVisible()
  expect(within(card).getByText('Subscription remaining')).toBeVisible()
  expect(within(card).getByText(formatTimestamp(now + 86400))).toBeVisible()
  expect(within(card).queryByText('Balance depleted')).not.toBeInTheDocument()
})

it('preserves unlimited subscription quota and the absence of a periodic reset', async () => {
  mockSubscriptions([{ ...subscription, amount_total: 0, next_reset_time: 0 }])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(await within(card).findByText('Unlimited')).toBeVisible()
  expect(within(card).getByText('No Reset')).toBeVisible()
  expect(
    within(card).queryByText('Subscription quota depleted')
  ).not.toBeInTheDocument()
})

it.each([
  { subscriptions: [] },
  { subscriptions: [{ ...subscription, end_time: now - 1 }] },
  { subscriptions: [{ ...subscription, status: 'cancelled' }] },
])(
  'falls back to the wallet when there are no active subscriptions: %j',
  async ({ subscriptions }) => {
    mockSubscriptions(subscriptions)
    await renderSummary()
    const card = await screen.findByRole('group', { name: 'Credit remaining' })
    expect(await within(card).findByText('Runway')).toBeVisible()
    expect(within(card).getAllByText('Balance depleted')).toHaveLength(2)
    expect(
      within(card).queryByText('Subscription remaining')
    ).not.toBeInTheDocument()
  }
)

it('does not report wallet depletion before the subscription query resolves', async () => {
  let complete: (value: unknown) => void = () => undefined
  const pending = new Promise((resolve) => {
    complete = resolve
  })
  vi.spyOn(api, 'get').mockImplementation((path) =>
    path === '/api/subscription/self'
      ? (pending as never)
      : Promise.resolve({ data: { success: true, data: [] } })
  )
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(within(card).getByText('Loading...')).toBeVisible()
  expect(within(card).queryByText('Balance depleted')).not.toBeInTheDocument()
  await act(() =>
    complete({
      data: {
        success: true,
        data: { subscriptions: [{ subscription }], all_subscriptions: [] },
      },
    })
  )
  expect(await within(card).findByText('Subscription remaining')).toBeVisible()
})

it.each([{ success: false, data: null }, { success: true }])(
  'shows a retryable error for an unsuccessful or incomplete response: %j',
  async (response) => {
    vi.spyOn(api, 'get').mockImplementation(async (path) => ({
      data:
        path === '/api/subscription/self'
          ? response
          : { success: true, data: [] },
    }))
    await renderSummary()
    const card = await screen.findByRole('group', { name: 'Credit remaining' })
    expect(
      await within(card).findByRole('button', { name: 'Retry' })
    ).toBeVisible()
    expect(within(card).queryByText('Balance depleted')).not.toBeInTheDocument()
    expect(within(card).queryByText('Runway')).not.toBeInTheDocument()
  }
)

it('removes the previous account subscription while the next account is loading', async () => {
  const get = mockSubscriptions([subscription])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(await within(card).findByText(formatQuota(750000))).toBeVisible()

  let complete: (value: unknown) => void = () => undefined
  const pending = new Promise((resolve) => {
    complete = resolve
  })
  get.mockImplementation((path) =>
    path === '/api/subscription/self'
      ? (pending as never)
      : Promise.resolve({ data: { success: true, data: [] } })
  )
  await act(() =>
    useAuthStore
      .getState()
      .auth.setUser({ id: 2, username: 'second-member', role: 1, quota: 0 })
  )
  expect(await within(card).findByText('Loading...')).toBeVisible()
  expect(within(card).queryByText(formatQuota(750000))).not.toBeInTheDocument()
  await waitFor(() => {
    expect(
      client.getQueryData(['dashboard', 'self-subscriptions', 1])
    ).toBeUndefined()
  })
  await act(() =>
    complete({
      data: {
        success: true,
        data: { subscriptions: [], all_subscriptions: [] },
      },
    })
  )
  expect(await within(card).findByText('Runway')).toBeVisible()
  expect(within(card).getAllByText('Balance depleted')).toHaveLength(2)
})

it('offers a retry when subscription loading fails without claiming the wallet is depleted', async () => {
  let failed = true
  vi.spyOn(api, 'get').mockImplementation(async (path) => {
    if (path !== '/api/subscription/self') {
      return { data: { success: true, data: [] } }
    }
    if (failed) throw new Error('offline')
    return {
      data: {
        success: true,
        data: { subscriptions: [{ subscription }], all_subscriptions: [] },
      },
    }
  })
  const user = userEvent.setup()
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(
    await within(card).findByRole('button', { name: 'Retry' })
  ).toBeVisible()
  expect(within(card).queryByText('Balance depleted')).not.toBeInTheDocument()
  failed = false
  await user.click(within(card).getByRole('button', { name: 'Retry' }))
  expect(await within(card).findByText('Subscription remaining')).toBeVisible()
})

it('names the free allowance and its monthly refresh separately from the wallet', async () => {
  mockSubscriptions([
    {
      ...subscription,
      free_allowance: true,
      applicable_models: 'deepseek-*',
      end_time: 253402300799,
    },
  ])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(
    await within(card).findByText('Free allowance remaining')
  ).toBeVisible()
  expect(within(card).getByText(formatQuota(750000))).toBeVisible()
  expect(within(card).getByText('Next allowance refresh')).toBeVisible()
  expect(within(card).getByText(formatTimestamp(now + 86400))).toBeVisible()
})

it('keeps a pending or unavailable 24h measurement distinct from a confirmed empty day', async () => {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'member', role: 1, quota: 1000000 })
  let finishUsage!: (value: { data: { success: boolean; data: null } }) => void
  const pending = new Promise<{ data: { success: boolean; data: null } }>(
    (resolve) => {
      finishUsage = resolve
    }
  )
  const get = vi.spyOn(api, 'get').mockImplementation((path) =>
    path === '/api/data/self'
      ? pending
      : Promise.resolve({
          data: { success: true, data: { subscriptions: [] } },
        })
  )
  await renderSummary()
  const usage = await screen.findByRole('group', { name: 'Last 24h usage' })
  const tokens = await screen.findByRole('group', { name: 'Tokens (24h)' })
  const credit = await screen.findByRole('group', { name: 'Credit remaining' })
  expect(usage).toHaveAttribute('aria-busy', 'true')
  expect(tokens).toHaveAttribute('aria-busy', 'true')
  expect(within(tokens).queryByText('0')).not.toBeInTheDocument()
  expect(within(usage).queryByText(formatQuota(0))).not.toBeInTheDocument()
  expect(within(credit).queryByText('No recent usage')).not.toBeInTheDocument()
  await act(() => finishUsage({ data: { success: false, data: null } }))
  expect(await within(usage).findByText('Unavailable')).toBeVisible()
  expect(await within(tokens).findByText('Unavailable')).toBeVisible()
  expect(await within(credit).findByText('Unavailable')).toBeVisible()
  expect(within(credit).queryByText('Healthy')).not.toBeInTheDocument()

  get.mockResolvedValue({ data: { success: true, data: [] } })
  await act(() => client.refetchQueries())
  expect(await within(usage).findByText(formatQuota(0))).toBeVisible()
  expect(await within(tokens).findByText('0')).toBeVisible()
  expect(await within(credit).findByText('No recent usage')).toBeVisible()
})

it('shows the personal 24h token count across models without adding cached tokens twice', async () => {
  useAuthStore.getState().auth.setUser({
    id: 1,
    username: 'member',
    role: 1,
    quota: 0,
    request_count: 7300,
  })
  vi.spyOn(api, 'get').mockImplementation(async (path) => ({
    data: {
      success: true,
      data:
        path === '/api/data/self'
          ? [
              {
                model_name: 'A',
                created_at: now - 3600,
                count: 13,
                token_used: 100000000,
                cache_read_tokens: 85000000,
                quota: 10,
              },
              {
                model_name: 'B',
                created_at: now - 7200,
                count: 7,
                token_used: 23456789,
                cache_creation_tokens: 3000,
                quota: 5,
              },
              {
                model_name: 'A',
                created_at: now - 2 * 86400,
                count: 100,
                token_used: 12000,
              },
            ]
          : { subscriptions: [] },
    },
  }))
  await renderSummary()
  const tokens = await screen.findByRole('group', { name: 'Tokens (24h)' })
  expect(await within(tokens).findByText('123.5M')).toBeVisible()
  expect(within(tokens).getByText('123,456,789')).toBeVisible()
  const requests = screen.getByRole('group', { name: 'Requests (24h)' })
  expect(within(requests).getByText('20')).toBeVisible()
  expect(
    within(requests).getByText('All-time requests: 7,300')
  ).toBeInTheDocument()
})

it('shows today’s settled use and remaining daily limit including reservations in the configured currency', async () => {
  const config = useSystemConfigStore.getState().config.currency
  useSystemConfigStore.getState().setConfig({
    currency: { ...config, quotaDisplayType: 'CNY', usdExchangeRate: 1 },
  })
  mockSubscriptions([])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Daily billing usage' })
  expect(
    await within(card).findByText('Billed today / Daily limit')
  ).toBeVisible()
  expect(await within(card).findByText('¥2.6')).toBeVisible()
  expect(within(card).queryByRole('switch')).not.toBeInTheDocument()
  expect(within(card).getByText('¥10')).toBeVisible()
  expect(within(card).getByText('¥6.4')).toBeVisible()
  expect(
    within(card).getByText('Reserved for in-flight requests: ¥1')
  ).toBeVisible()
  expect(within(card).getByText('Resets daily at 00:00 (UTC+8)')).toBeVisible()
  expect(
    within(card).getByRole('progressbar', { name: 'Daily limit usage' })
  ).toHaveAttribute('aria-valuenow', '26')
  expect(
    within(card).getByRole('progressbar', { name: 'Daily limit usage' })
  ).toHaveAttribute('aria-valuetext', 'Used today ¥2.6 / Daily limit ¥10')
})

it('shows unlimited daily allowance with settled use and no percentage when no limit is set', async () => {
  dailyQuota = { ...dailyQuotaFixture, limit: 0, remaining: null, reserved: 0 }
  dynamicPacing = true
  mockSubscriptions([])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Daily billing usage' })
  expect(await within(card).findByText(formatQuota(1300000))).toBeVisible()
  expect(within(card).getAllByText('Unlimited')).toHaveLength(2)
  expect(within(card).queryByRole('switch')).not.toBeInTheDocument()
  expect(within(card).queryByRole('progressbar')).not.toBeInTheDocument()
  expect(
    within(card).queryByText(/Reserved for in-flight requests/)
  ).not.toBeInTheDocument()
})

it('saves only the spending preference and waits for confirmation before changing it', async () => {
  dynamicPacing = false
  mockSubscriptions([])
  const user = userEvent.setup()
  const save = vi.spyOn(api, 'put')
  let confirm!: () => void
  save.mockImplementationOnce(
    () =>
      new Promise((resolve) => {
        confirm = () => {
          dynamicPacing = true
          resolve({
            data: { success: true, data: { minute_billing_dynamic: true } },
          })
        }
      })
  )
  await renderSummary()
  const control = await screen.findByRole('switch', {
    name: 'Adjust the minute limit automatically',
  })
  expect(control).not.toBeChecked()
  control.focus()
  await user.keyboard(' ')
  await waitFor(() => expect(control).toHaveAttribute('aria-disabled', 'true'))
  expect(save).toHaveBeenCalledWith('/api/user/self/minute-billing', {
    minute_billing_dynamic: true,
  })
  expect(control).not.toBeChecked()
  await act(() => confirm())
  await waitFor(() => expect(control).toBeChecked())
  save.mockImplementationOnce(async () => {
    dynamicPacing = false
    return { data: { success: true, data: { minute_billing_dynamic: false } } }
  })
  await user.click(control)
  await waitFor(() => expect(control).not.toBeChecked())
  expect(save).toHaveBeenLastCalledWith('/api/user/self/minute-billing', {
    minute_billing_dynamic: false,
  })
})

it('keeps the confirmed preference on failure and hides it if the daily limit is withdrawn', async () => {
  dynamicPacing = true
  mockSubscriptions([])
  const user = userEvent.setup()
  const save = vi.spyOn(api, 'put').mockResolvedValue({
    data: { success: false, message: 'Failed to update setting' },
  })
  await renderSummary()
  const control = await screen.findByRole('switch', {
    name: 'Adjust the minute limit automatically',
  })
  expect(control).toBeChecked()
  await user.click(control)
  await waitFor(() => expect(save).toHaveBeenCalledTimes(1))
  await waitFor(() =>
    expect(control).not.toHaveAttribute('aria-disabled', 'true')
  )
  expect(control).toBeChecked()
  dailyQuota = { ...dailyQuotaFixture, limit: 0, remaining: null }
  dynamicPacing = undefined
  await act(() => client.invalidateQueries({ queryKey: ['dashboard', 'self'] }))
  await waitFor(() => expect(control).not.toBeInTheDocument())
})

it.each(['unavailable', 'initializing'])(
  'keeps %s daily usage distinct from a confirmed zero and allows retry',
  async (state) => {
    dailyQuota =
      state === 'unavailable' ? null : { ...dailyQuotaFixture, ready: false }
    mockSubscriptions([])
    const user = userEvent.setup()
    await renderSummary()
    const card = await screen.findByRole('group', {
      name: 'Daily billing usage',
    })
    expect(
      await within(card).findByText('Daily billing limit is unavailable')
    ).toBeVisible()
    expect(
      within(card).queryByText('Billed today / Daily limit')
    ).not.toBeInTheDocument()
    expect(within(card).queryByRole('progressbar')).not.toBeInTheDocument()
    dailyQuota = {
      day: now,
      reset_at: now + 86400,
      limit: 5000000,
      used: 0,
      reserved: 0,
      remaining: 5000000,
      ready: true,
    }
    await user.click(within(card).getByRole('button', { name: 'Retry' }))
    expect(await within(card).findByText(formatQuota(0))).toBeVisible()
    expect(within(card).getByRole('progressbar')).toHaveAttribute(
      'aria-valuenow',
      '0'
    )
  }
)

it.each([5000000, 6000000])(
  'shows the reached daily limit at %s settled units while retaining the actual billed amount',
  async (used) => {
    dailyQuota = {
      ...dailyQuotaFixture,
      used,
      remaining: 0,
      reserved: 0,
    }
    mockSubscriptions([])
    await renderSummary()
    const card = await screen.findByRole('group', {
      name: 'Daily billing usage',
    })
    expect(
      await within(card).findByText('Daily billing limit reached')
    ).toBeVisible()
    expect(within(card).getAllByText(formatQuota(used))[0]).toBeVisible()
    expect(within(card).getByText(formatQuota(0))).toBeVisible()
    expect(within(card).getByRole('progressbar')).toHaveAttribute(
      'aria-valuenow',
      '100'
    )
  }
)

it('updates the billed amount, limit and remaining allowance when the display currency changes', async () => {
  mockSubscriptions([])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Daily billing usage' })
  expect(await within(card).findByText('$2.6')).toBeVisible()
  await act(() => {
    const config = useSystemConfigStore.getState().config.currency
    useSystemConfigStore.getState().setConfig({
      currency: { ...config, quotaDisplayType: 'CNY', usdExchangeRate: 7 },
    })
  })
  expect(within(card).getByText('¥18.2')).toBeVisible()
  expect(within(card).getByText('¥70')).toBeVisible()
  expect(within(card).getByText('¥44.8')).toBeVisible()
  expect(within(card).getByRole('progressbar')).toHaveAttribute(
    'aria-valuenow',
    '26'
  )
})

it('removes the previous account’s daily usage while another account is loading and handles failure', async () => {
  const get = mockSubscriptions([])
  await renderSummary()
  const card = await screen.findByRole('group', { name: 'Daily billing usage' })
  expect(await within(card).findByText(formatQuota(1300000))).toBeVisible()
  let fail!: (reason: Error) => void
  const pending = new Promise((_, reject) => {
    fail = reject
  })
  get.mockImplementation((path) =>
    path === '/api/user/self'
      ? (pending as never)
      : Promise.resolve({
          data: { success: true, data: { subscriptions: [] } },
        })
  )
  await act(() =>
    useAuthStore.getState().auth.setUser({ id: 2, username: 'next', role: 1 })
  )
  expect(await within(card).findByText('Loading...')).toBeVisible()
  expect(within(card).queryByText(formatQuota(1300000))).not.toBeInTheDocument()
  await act(() => fail(new Error('offline')))
  expect(
    await within(card).findByRole('button', { name: 'Retry' })
  ).toBeVisible()
  expect(
    within(card).queryByText('Billed today / Daily limit')
  ).not.toBeInTheDocument()
})
