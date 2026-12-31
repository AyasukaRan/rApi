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
} from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import { afterEach, expect, it, vi } from 'vitest'

import { api } from '@/lib/api'
import { useAuthStore, type UserDailyQuota } from '@/stores/auth-store'
import {
  DEFAULT_CURRENCY_CONFIG,
  useSystemConfigStore,
} from '@/stores/system-config-store'

import type { User, UserGroupAccess } from '../../types'
import { UsersMutateDrawer } from '../users-mutate-drawer'
import { UsersProvider } from '../users-provider'

const target: User = {
  id: 2,
  username: 'managed-admin',
  display_name: 'Managed admin',
  role: 10,
  status: 1,
  quota: 0,
  used_quota: 0,
  request_count: 0,
  group: 'default',
}
const label = "View other accounts' audit logs"
const description =
  'View audit records from user and admin roles. Root records are always excluded.'

function renderPermissions(
  viewerRole: number,
  allowed?: boolean,
  dailyQuotaLimit?: number,
  groupAccess?: UserGroupAccess,
  dailyQuota?: UserDailyQuota | null,
  nodeLimits?: Record<string, number>,
  dynamic = false,
  errorsOnly = false,
  channelBudgets?: Array<{
    channel_id: number
    name: string
    limit: number
    used: number
    reserved: number
  }>
) {
  useAuthStore
    .getState()
    .auth.setUser({ id: 1, username: 'operator', role: viewerRole })
  const get = vi.spyOn(api, 'get').mockImplementation(async (url) => {
    if (url === '/api/authz/catalog') {
      return {
        data: {
          success: true,
          data: {
            resources: [
              {
                resource: 'audit',
                label_key: 'Audit Logs',
                actions: [
                  {
                    action: 'read',
                    label_key: label,
                    description_key: description,
                  },
                ],
              },
            ],
            roles: [{ key: 'admin', grants: { audit: { read: false } } }],
          },
        },
      }
    }
    if (url === '/api/group/') {
      return { data: { success: true, data: ['default', 'vip', 'auto'] } }
    }
    if (url === '/api/verify/methods') {
      return {
        data: {
          success: true,
          data: {
            scope: 'admin.user.update',
            methods: [{ method: '2fa', available: true }],
            oauth_providers: [],
            password_encryption_enabled: false,
          },
        },
      }
    }
    return {
      data: {
        success: true,
        data: {
          ...target,
          daily_quota_limit: dailyQuotaLimit,
          channel_daily_quotas: channelBudgets,
          minute_billing_limit: 500_000,
          minute_billing_dynamic: dynamic,
          request_trace_errors_only: errorsOnly,
          minute_billing_usage: dynamic
            ? {
                used: 500_000,
                target: 1_500_000,
                weighted: true,
                observed_at: 1798300800,
              }
            : undefined,
          daily_quota: dailyQuota,
          group_access: groupAccess,
          node_concurrency_limits: nodeLimits,
          admin_permissions:
            allowed === undefined ? {} : { audit: { read: allowed } },
        },
      },
    }
  })
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  render(
    <QueryClientProvider client={client}>
      <UsersProvider>
        <UsersMutateDrawer
          open
          onOpenChange={() => undefined}
          currentRow={target}
        />
      </UsersProvider>
    </QueryClientProvider>
  )
  return get
}

afterEach(() => {
  cleanup()
  vi.useRealTimers()
  vi.restoreAllMocks()
  useAuthStore.getState().auth.reset()
  useSystemConfigStore.setState(useSystemConfigStore.getInitialState(), true)
})

it('shows the target daily usage under its limit field without applying unsaved limits to the progress', async () => {
  renderPermissions(100, undefined, 1000000, undefined, {
    day: 20261203,
    reset_at: 1796313600,
    limit: 1000000,
    used: 500000,
    reserved: 0,
    remaining: 500000,
    ready: true,
  })
  expect(screen.getByText('Loading...')).toBeVisible()
  const progress = await screen.findByRole('progressbar', {
    name: 'Daily limit usage',
  })
  expect(progress).toHaveAttribute('aria-valuenow', '50')
  const input = screen.getByRole('spinbutton', { name: /Daily billing limit/ })
  await userEvent.clear(input)
  await userEvent.type(input, '10')
  expect(progress).toHaveAttribute('aria-valuenow', '50')
})

it('retries unavailable daily usage without resetting other edits', async () => {
  const get = renderPermissions(100, undefined, 1000000, undefined, null)
  const input = await screen.findByRole('textbox', { name: 'Display Name' })
  await screen.findByText('Unavailable')
  await userEvent.clear(input)
  await userEvent.type(input, 'Keep this edit')
  const before = get.mock.calls.filter(([url]) => url === '/api/user/2').length
  await userEvent.click(screen.getByRole('button', { name: 'Retry' }))
  await waitFor(() =>
    expect(
      get.mock.calls.filter(([url]) => url === '/api/user/2').length
    ).toBeGreaterThan(before)
  )
  expect(input).toHaveValue('Keep this edit')
})

it('refreshes daily usage across Beijing midnight without resetting unsaved edits or duplicating the initial read', async () => {
  vi.useFakeTimers()
  const midnight = Date.parse('2026-12-04T00:00:00+08:00') / 1000
  vi.setSystemTime(new Date((midnight - 30) * 1000))
  const daily: UserDailyQuota = {
    day: midnight - 86400,
    reset_at: midnight,
    limit: 1000000,
    used: 500000,
    reserved: 0,
    remaining: 500000,
    ready: true,
  }
  const get = renderPermissions(100, undefined, daily.limit, undefined, daily)
  await act(async () => {
    await vi.advanceTimersByTimeAsync(0)
  })
  expect(
    screen.getByRole('progressbar', { name: 'Daily limit usage' })
  ).toHaveAttribute('aria-valuenow', '50')
  expect(get.mock.calls.filter(([url]) => url === '/api/user/2')).toHaveLength(
    1
  )
  const name = screen.getByRole('textbox', { name: 'Display Name' })
  const limit = screen.getByRole('spinbutton', { name: /Daily billing limit/ })
  fireEvent.change(name, { target: { value: 'Keep this edit' } })
  fireEvent.change(limit, { target: { value: '10' } })
  get.mockResolvedValueOnce({
    data: {
      success: true,
      data: {
        ...target,
        daily_quota_limit: daily.limit,
        daily_quota: {
          ...daily,
          day: midnight,
          reset_at: midnight + 86400,
          used: 0,
          remaining: daily.limit,
        },
      },
    },
  })
  await act(async () => {
    await vi.advanceTimersByTimeAsync(60_000)
    // The interval queues React Query's zero-delay observer notification.
    // Fake timers run a timer queued at the clock boundary on the next tick.
    await vi.advanceTimersByTimeAsync(1)
  })
  expect(get.mock.calls.filter(([url]) => url === '/api/user/2')).toHaveLength(
    2
  )
  expect(
    screen.getByRole('progressbar', { name: 'Daily limit usage' })
  ).toHaveAttribute('aria-valuenow', '0')
  expect(
    screen.getByRole('button', { name: 'Used today $0 / Daily limit $2' })
  ).toBeVisible()
  expect(name).toHaveValue('Keep this edit')
  expect(limit).toHaveValue(10)
})

it('waits for the current account detail before enabling edits to group access', async () => {
  renderPermissions(100, true, undefined, { mode: 'inherit', groups: [] })
  expect(screen.getByRole('button', { name: 'Save changes' })).toBeDisabled()
  expect(
    screen.queryByRole('combobox', { name: 'Group access' })
  ).not.toBeInTheDocument()
  await screen.findByRole('combobox', { name: 'Group access' })
  expect(screen.getByRole('button', { name: 'Save changes' })).toBeEnabled()
})

it.each(['inherit', 'restricted', 'empty'] as const)(
  'root can save %s group access after verification without changing other permissions',
  async (nextMode) => {
    const put = vi
      .spyOn(api, 'put')
      .mockResolvedValue({ data: { success: true } })
    vi.spyOn(api, 'post').mockResolvedValue({
      data: {
        success: true,
        data: {
          proof_token: 'group-proof',
          expires_at: Math.floor(Date.now() / 1000) + 60,
          method: '2fa',
          scope: 'admin.user.update',
        },
      },
    })
    renderPermissions(100, true, undefined, {
      mode: 'restricted',
      groups: ['vip'],
    })
    const mode = await screen.findByRole('combobox', { name: 'Group access' })
    expect(screen.getByLabelText('Allowed groups')).toBeVisible()
    if (nextMode === 'inherit') {
      await userEvent.click(mode)
      await userEvent.click(
        await screen.findByRole('option', { name: 'Follow group settings' })
      )
      expect(screen.queryByLabelText('Allowed groups')).not.toBeInTheDocument()
    } else {
      await userEvent.click(screen.getByLabelText('Allowed groups'))
      expect(
        screen.queryByRole('option', { name: 'auto' })
      ).not.toBeInTheDocument()
      await userEvent.click(
        await screen.findByRole('option', {
          name: nextMode === 'empty' ? 'vip' : 'default',
        })
      )
      await userEvent.keyboard('{Escape}')
    }
    await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
    expect(put).not.toHaveBeenCalled()
    await userEvent.type(
      await screen.findByLabelText('Authenticator code or backup code'),
      '123456'
    )
    await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
    await waitFor(() =>
      expect(put).toHaveBeenCalledWith(
        '/api/user/',
        expect.objectContaining({
          id: 2,
          group_access: {
            mode: nextMode === 'inherit' ? 'inherit' : 'restricted',
            groups: nextMode === 'restricted' ? ['default', 'vip'] : [],
          },
        }),
        expect.objectContaining({
          headers: { 'X-Security-Proof': 'group-proof' },
          singleUseAuthorization: true,
        })
      )
    )
    expect(put.mock.calls[0][1]).not.toHaveProperty('admin_permissions')
  }
)

it.each([false, true])(
  'changes error-only tracing after verifying the selected user (previous=%s)',
  async (previous) => {
    const put = vi
      .spyOn(api, 'put')
      .mockResolvedValue({ data: { success: true } })
    vi.spyOn(api, 'post').mockResolvedValue({
      data: {
        success: true,
        data: {
          proof_token: 'trace-proof',
          method: '2fa',
          scope: 'admin.user.update',
          expires_at: Math.floor(Date.now() / 1000) + 60,
        },
      },
    })
    renderPermissions(
      100,
      undefined,
      undefined,
      undefined,
      undefined,
      undefined,
      false,
      previous
    )
    const toggle = await screen.findByRole('switch', {
      name: 'Keep only error traces',
    })
    expect(toggle).toHaveAttribute('aria-checked', String(previous))
    await userEvent.click(toggle)
    await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
    expect(put).not.toHaveBeenCalled()
    await userEvent.type(
      await screen.findByLabelText('Authenticator code or backup code'),
      '123456'
    )
    await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
    await waitFor(() =>
      expect(put).toHaveBeenCalledWith(
        '/api/user/',
        expect.objectContaining({
          id: 2,
          request_trace_errors_only: !previous,
        }),
        expect.objectContaining({
          headers: { 'X-Security-Proof': 'trace-proof' },
          singleUseAuthorization: true,
        })
      )
    )
    expect(put.mock.calls[0][1]).not.toHaveProperty('daily_quota_limit')
    expect(put.mock.calls[0][1]).not.toHaveProperty('minute_billing_limit')
  }
)

it('root sets one node cap and removes another after verification, preserving other nodes', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  vi.spyOn(api, 'post').mockResolvedValue({
    data: {
      success: true,
      data: {
        proof_token: 'limit-proof',
        method: '2fa',
        scope: 'admin.user.update',
        expires_at: Math.floor(Date.now() / 1000) + 60,
      },
    },
  })
  renderPermissions(100, undefined, undefined, undefined, undefined, {
    'node.a': 5,
    west: 10,
    east: 3,
  })
  const home = await screen.findByRole('spinbutton', { name: 'node.a' })
  expect(home).toHaveValue(5)
  const west = screen.getByRole('spinbutton', { name: 'west' })
  await userEvent.clear(home)
  await userEvent.type(home, '17')
  await userEvent.clear(west)
  await userEvent.type(west, '0')
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(put).not.toHaveBeenCalled()
  await userEvent.type(
    await screen.findByLabelText('Authenticator code or backup code'),
    '123456'
  )
  await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
  await waitFor(() =>
    expect(put).toHaveBeenCalledWith(
      '/api/user/',
      expect.objectContaining({
        id: 2,
        node_concurrency_limits: { 'node.a': 17, west: 0 },
      }),
      expect.objectContaining({
        headers: { 'X-Security-Proof': 'limit-proof' },
        singleUseAuthorization: true,
      })
    )
  )
})

it.each([
  ['14', 1_000_000],
  ['0', 0],
] as const)(
  'verifies the account-wide minute limit before saving %s CNY',
  async (input, units) => {
    useSystemConfigStore.getState().setConfig({
      currency: {
        ...DEFAULT_CURRENCY_CONFIG,
        quotaDisplayType: 'CNY',
        quotaPerUnit: 500_000,
        usdExchangeRate: 7,
      },
    })
    const put = vi
      .spyOn(api, 'put')
      .mockResolvedValue({ data: { success: true } })
    vi.spyOn(api, 'post').mockResolvedValue({
      data: {
        success: true,
        data: {
          proof_token: 'minute-proof',
          method: '2fa',
          scope: 'admin.user.update',
          expires_at: Math.floor(Date.now() / 1000) + 60,
        },
      },
    })
    renderPermissions(100)
    const field = await screen.findByRole('spinbutton', {
      name: /Spending limit per minute/,
    })
    expect(field).toHaveValue(7)
    await userEvent.clear(field)
    await userEvent.type(field, input)
    await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
    expect(put).not.toHaveBeenCalled()
    await userEvent.type(
      await screen.findByLabelText('Authenticator code or backup code'),
      '123456'
    )
    await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
    await waitFor(() =>
      expect(put).toHaveBeenCalledWith(
        '/api/user/',
        expect.objectContaining({ id: 2, minute_billing_limit: units }),
        expect.objectContaining({
          headers: { 'X-Security-Proof': 'minute-proof' },
          singleUseAuthorization: true,
        })
      )
    )
    expect(put.mock.calls[0][1]).not.toHaveProperty('daily_quota_limit')
    expect(put.mock.calls[0][1]).not.toHaveProperty('node_concurrency_limits')
    expect(put.mock.calls[0][1]).not.toHaveProperty('quota')
  }
)

it('requires a daily budget and account verification to replace the fixed minute cap with pacing', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  const post = vi.spyOn(api, 'post').mockResolvedValue({
    data: {
      success: true,
      data: {
        proof_token: 'pacing-proof',
        method: '2fa',
        scope: 'admin.user.update',
        expires_at: Math.floor(Date.now() / 1000) + 60,
      },
    },
  })
  renderPermissions(100, undefined, 0)
  const toggle = await screen.findByRole('switch', {
    name: 'Adjust the minute limit automatically',
  })
  expect(toggle).not.toBeChecked()
  const fixed = screen.getByRole('spinbutton', {
    name: /Spending limit per minute/,
  })
  await userEvent.clear(fixed)
  toggle.focus()
  await userEvent.keyboard(' ')
  expect(toggle).toBeChecked()
  expect(fixed).not.toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(
    await screen.findByText('Set a positive daily billing limit first.')
  ).toBeVisible()
  expect(post).not.toHaveBeenCalled()
  const daily = screen.getByRole('spinbutton', { name: /Daily billing limit/ })
  await userEvent.clear(daily)
  await userEvent.type(daily, '10')
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(put).not.toHaveBeenCalled()
  await userEvent.type(
    await screen.findByLabelText('Authenticator code or backup code'),
    '123456'
  )
  await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
  await waitFor(() =>
    expect(put).toHaveBeenCalledWith(
      '/api/user/',
      expect.objectContaining({
        id: 2,
        minute_billing_dynamic: true,
        daily_quota_limit: 5_000_000,
      }),
      expect.objectContaining({
        headers: { 'X-Security-Proof': 'pacing-proof' },
        singleUseAuthorization: true,
      })
    )
  )
  expect(put.mock.calls[0][1]).not.toHaveProperty('minute_billing_limit')
})

it('displays the observed minute and restores the saved fixed cap when pacing is switched off', async () => {
  renderPermissions(
    100,
    undefined,
    50_000_000,
    undefined,
    undefined,
    undefined,
    true
  )
  const toggle = await screen.findByRole('switch', {
    name: 'Adjust the minute limit automatically',
  })
  expect(toggle).toBeChecked()
  expect(screen.getByText('Last 60 seconds $1 / Target $3')).toBeVisible()
  expect(
    screen.queryByRole('spinbutton', { name: /Spending limit per minute/ })
  ).not.toBeInTheDocument()
  await userEvent.click(toggle)
  expect(
    screen.getByRole('spinbutton', { name: /Spending limit per minute/ })
  ).toHaveValue(1)
  expect(
    screen.queryByText('Last 60 seconds $1 / Target $3')
  ).not.toBeInTheDocument()
})

it('does not submit empty or fractional concurrency limits', async () => {
  const put = vi.spyOn(api, 'put')
  const post = vi.spyOn(api, 'post')
  renderPermissions(100, undefined, undefined, undefined, undefined, {
    west: 2,
  })
  const field = await screen.findByRole('spinbutton', { name: 'west' })
  await userEvent.clear(field)
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(
    await screen.findByText('Enter a non-negative whole number.')
  ).toBeInTheDocument()
  await userEvent.type(field, '2.5')
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(field).toBeInvalid()
  expect(put).not.toHaveBeenCalled()
  expect(post).not.toHaveBeenCalled()
})

it('ordinary administrators cannot edit account group restrictions', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  renderPermissions(
    10,
    undefined,
    undefined,
    {
      mode: 'restricted',
      groups: ['vip'],
    },
    undefined,
    { west: 1 }
  )
  await screen.findByDisplayValue('Managed admin')
  expect(
    screen.queryByRole('spinbutton', { name: 'west' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('spinbutton', { name: /Spending limit per minute/ })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('switch', {
      name: 'Adjust the minute limit automatically',
    })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('combobox', { name: 'Group access' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('switch', { name: 'Keep only error traces' })
  ).not.toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  await waitFor(() => expect(put).toHaveBeenCalled())
  expect(put.mock.calls[0][1]).not.toHaveProperty('group_access')
  expect(put.mock.calls[0][1]).not.toHaveProperty('minute_billing_limit')
  expect(put.mock.calls[0][1]).not.toHaveProperty('minute_billing_dynamic')
  expect(put.mock.calls[0][1]).not.toHaveProperty('request_trace_errors_only')
  expect(put.mock.calls[0][1]).not.toHaveProperty('node_concurrency_limits')
})

it.each([undefined, true])(
  'root can save an audit grant or revocation after step-up verification (previous=%s)',
  async (allowed) => {
    const put = vi
      .spyOn(api, 'put')
      .mockResolvedValue({ data: { success: true } })
    vi.spyOn(api, 'post').mockResolvedValue({
      data: {
        success: true,
        data: {
          proof_token: 'update-proof',
          method: '2fa',
          scope: 'admin.user.update',
          expires_at: Math.floor(Date.now() / 1000) + 60,
        },
      },
    })
    renderPermissions(100, allowed)
    await screen.findByDisplayValue('Managed admin')
    const toggle = await screen.findByRole('button', { name: label })
    await waitFor(() =>
      expect(toggle).toHaveAttribute('aria-pressed', String(!!allowed))
    )
    expect(toggle).toHaveAccessibleDescription(description)
    await userEvent.click(toggle)
    await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
    // The permission matrix changed, so the save waits for verification.
    expect(put).not.toHaveBeenCalled()
    await userEvent.type(
      await screen.findByLabelText('Authenticator code or backup code'),
      '123456'
    )
    await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
    await waitFor(() =>
      expect(put).toHaveBeenCalledWith(
        '/api/user/',
        expect.objectContaining({
          id: 2,
          admin_permissions: { audit: { read: !allowed } },
        }),
        expect.objectContaining({
          headers: { 'X-Security-Proof': 'update-proof' },
          singleUseAuthorization: true,
        })
      )
    )
  }
)

it('root saving an administrator without changing permissions or password does not verify', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  const get = renderPermissions(100, true, undefined, {
    mode: 'restricted',
    groups: ['vip'],
  })
  const displayName = await screen.findByDisplayValue('Managed admin')
  await userEvent.clear(displayName)
  await userEvent.type(displayName, 'Renamed admin')
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  await waitFor(() =>
    expect(put).toHaveBeenCalledWith(
      '/api/user/',
      expect.objectContaining({ id: 2, display_name: 'Renamed admin' }),
      {}
    )
  )
  expect(put.mock.calls[0][1]).not.toHaveProperty('admin_permissions')
  expect(put.mock.calls[0][1]).not.toHaveProperty('daily_quota_limit')
  expect(put.mock.calls[0][1]).not.toHaveProperty('group_access')
  expect(get).not.toHaveBeenCalledWith('/api/verify/methods', expect.anything())
})

it('admin cannot edit the audit permission even when the catalog is available', async () => {
  renderPermissions(10)
  await screen.findByDisplayValue('Managed admin')
  expect(screen.queryByRole('button', { name: label })).not.toBeInTheDocument()
})

it.each([
  ['CNY', 7, '14', 1_000_000],
  ['USD', 1, '2', 1_000_000],
  ['TOKENS', 500_000, '750000', 750_000],
] as const)(
  'saves the daily billing limit in quota units from %s display amounts',
  async (quotaDisplayType, initialAmount, inputAmount, expectedQuota) => {
    useSystemConfigStore.getState().setConfig({
      currency: {
        ...DEFAULT_CURRENCY_CONFIG,
        quotaDisplayType,
        quotaPerUnit: 500_000,
        usdExchangeRate: 7,
      },
    })
    const put = vi
      .spyOn(api, 'put')
      .mockResolvedValue({ data: { success: true } })
    renderPermissions(100, true, 500_000)
    const input = await screen.findByRole('spinbutton', {
      name: /Daily billing limit/,
    })
    await waitFor(() => expect(input).toHaveValue(initialAmount))
    await userEvent.clear(input)
    await userEvent.type(input, inputAmount)
    await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
    await waitFor(() =>
      expect(put).toHaveBeenCalledWith(
        '/api/user/',
        expect.objectContaining({ id: 2, daily_quota_limit: expectedQuota }),
        {}
      )
    )
    expect(put.mock.calls[0][1]).not.toHaveProperty('quota')
  }
)

it('keeps the user cap and unrelated channels unchanged when the root sets and clears channel caps', async () => {
  useSystemConfigStore.getState().setConfig({
    currency: {
      ...DEFAULT_CURRENCY_CONFIG,
      quotaDisplayType: 'CNY',
      quotaPerUnit: 500_000,
      usdExchangeRate: 7,
    },
  })
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  vi.spyOn(api, 'post').mockResolvedValue({
    data: {
      success: true,
      data: {
        proof_token: 'channel-proof',
        method: '2fa',
        scope: 'admin.user.update',
        expires_at: Math.floor(Date.now() / 1000) + 60,
      },
    },
  })
  renderPermissions(
    100,
    true,
    10_000_000,
    undefined,
    undefined,
    undefined,
    false,
    false,
    [
      {
        channel_id: 2,
        name: 'DeepSeek',
        limit: 500_000,
        used: 250_000,
        reserved: 100_000,
      },
      { channel_id: 8, name: 'Other', limit: 0, used: 0, reserved: 0 },
      { channel_id: 13, name: 'Other', limit: 500_000, used: 0, reserved: 0 },
      ...[14, 15, 16, 17].map((channel_id) => ({
        channel_id,
        name: 'Other',
        limit: 0,
        used: 0,
        reserved: 0,
      })),
    ]
  )
  const first = await screen.findByRole('spinbutton', { name: /DeepSeek.*#2/ })
  expect(first).toHaveValue(7)
  await userEvent.clear(first)
  await userEvent.type(first, '0')
  const search = screen.getByRole('searchbox', { name: 'Search channels' })
  await userEvent.type(search, '#8')
  expect(first).not.toBeInTheDocument()
  const next = screen.getByRole('spinbutton', { name: /Other.*#8/ })
  expect(next).toHaveValue(0)
  await userEvent.clear(next)
  await userEvent.type(next, '14.7')
  await userEvent.clear(search)
  expect(screen.getByRole('spinbutton', { name: /DeepSeek.*#2/ })).toHaveValue(
    0
  )
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  expect(put).not.toHaveBeenCalled()
  await userEvent.type(
    await screen.findByLabelText('Authenticator code or backup code'),
    '123456'
  )
  await userEvent.click(screen.getByRole('button', { name: 'Verify' }))
  await waitFor(() =>
    expect(put).toHaveBeenCalledWith(
      '/api/user/',
      expect.objectContaining({
        id: 2,
        channel_daily_limits: { '2': 0, '8': 1_050_000 },
      }),
      expect.objectContaining({
        headers: { 'X-Security-Proof': 'channel-proof' },
        singleUseAuthorization: true,
      })
    )
  )
  expect(put.mock.calls[0][1]).not.toHaveProperty('daily_quota_limit')
})

it('never shows channel quotas or submits them for a delegated administrator', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  renderPermissions(
    10,
    undefined,
    0,
    undefined,
    null,
    undefined,
    false,
    false,
    [{ channel_id: 2, name: 'DeepSeek', limit: 100, used: 31, reserved: 12 }]
  )
  await screen.findByDisplayValue('Managed admin')
  expect(
    screen.queryByRole('spinbutton', { name: /DeepSeek/ })
  ).not.toBeInTheDocument()
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  await waitFor(() => expect(put).toHaveBeenCalled())
  expect(put.mock.calls[0][1]).not.toHaveProperty('channel_daily_limits')
})

it('sends an explicit zero to disable a daily limit and describes the billing boundary', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  renderPermissions(100, true, 500_000)
  const input = await screen.findByRole('spinbutton', {
    name: /Daily billing limit/,
  })
  await waitFor(() => expect(input).not.toHaveValue(0))
  expect(input).toHaveAccessibleDescription(
    '0 = unlimited. Includes subscription and free-allowance usage. Resets at 00:00 Beijing time; in-flight requests may settle above the limit.'
  )
  await userEvent.clear(input)
  await userEvent.type(input, '0')
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  await waitFor(() =>
    expect(put).toHaveBeenCalledWith(
      '/api/user/',
      expect.objectContaining({ daily_quota_limit: 0 }),
      {}
    )
  )
})

it('hides the daily limit input for a non-administrator and omits it from ordinary edits', async () => {
  const put = vi
    .spyOn(api, 'put')
    .mockResolvedValue({ data: { success: true } })
  renderPermissions(1, undefined, 500_000)
  const name = await screen.findByDisplayValue('Managed admin')
  expect(
    screen.queryByRole('spinbutton', { name: /Daily billing limit/ })
  ).not.toBeInTheDocument()
  await userEvent.clear(name)
  await userEvent.type(name, 'Renamed')
  await userEvent.click(screen.getByRole('button', { name: 'Save changes' }))
  await waitFor(() => expect(put).toHaveBeenCalled())
  expect(put.mock.calls[0][1]).not.toHaveProperty('daily_quota_limit')
  expect(put.mock.calls[0][1]).not.toHaveProperty('group_access')
})
