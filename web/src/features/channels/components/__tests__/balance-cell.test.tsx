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
import { act, render, screen, waitFor, within } from '@testing-library/react'
import userEvent from '@testing-library/user-event'
import i18next from 'i18next'
import { I18nextProvider } from 'react-i18next'
import { toast } from 'sonner'
import { afterEach, describe, expect, test, vi } from 'vitest'

import { Button } from '@/components/ui/button'
import { toIntlLocale } from '@/i18n/languages'
import { api } from '@/lib/api'
import { formatNumber } from '@/lib/format'

import type {
  Channel,
  ChannelBalanceMonitor,
  ChannelDailyWeightResult,
  ChannelMonitoring,
} from '../../types'
import {
  BalanceAccountLabel,
  ChannelBalanceSummary,
} from '../channel-balance-summary'
import { ChannelDailyWeightSummary } from '../channel-daily-weight-summary'
import { ChannelKeyBalanceHistory } from '../channel-key-balance-history'
import { ChannelKeyUsageMonitoring } from '../channel-key-usage-monitoring'
import { ChannelRowActionsLayoutContext } from '../channel-row-actions-context'
import { BalanceCell } from '../channels-columns'
import { ChannelsProvider, useChannels } from '../channels-provider'
import { BalanceQueryDialog } from '../dialogs/balance-query-dialog'
import { ChannelMonitoringContent } from '../dialogs/channel-monitoring-dialog'

const clients: QueryClient[] = []
afterEach(() => clients.splice(0).forEach((client) => client.clear()))

const complete: ChannelBalanceMonitor = {
  checked_at: 1789300000,
  balance: 7,
  balance_updated_time: 1789300000,
  known_balance: 7,
  partial: false,
  success: true,
  configuration_changed: false,
  key_accounts: [
    { index: 0, groups: ['Low cost'], status: 1 },
    { index: 1, groups: ['Premium'], status: 2 },
  ],
  key_balances: [
    { index: 0, balance: 3 },
    { index: 1, balance: 4 },
  ],
}

function BalanceDialogFixture(props: { type?: number; disabled?: boolean }) {
  const { open, setOpen, setCurrentRow } = useChannels()
  return (
    <>
      {[1, 2].map((id) => (
        <Button
          key={id}
          onClick={() => {
            setCurrentRow({
              id,
              name: `Channel ${id}`,
              type: props.type ?? 1,
              setting: JSON.stringify({
                balance_query_disabled: props.disabled,
              }),
              balance: 7,
              balance_updated_time: complete.balance_updated_time,
              balance_monitor: complete,
              channel_info: { is_multi_key: true, multi_key_mode: 'failover' },
            } as Channel)
            setOpen('balance-query')
          }}
        >
          Open channel {id}
        </Button>
      ))}
      <BalanceQueryDialog
        open={open === 'balance-query'}
        onOpenChange={(value) => !value && setOpen(null)}
      />
    </>
  )
}

function renderBalanceDialog(type = 1, disabled = false) {
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  clients.push(client)
  render(
    <QueryClientProvider client={client}>
      <ChannelsProvider>
        <BalanceDialogFixture type={type} disabled={disabled} />
      </ChannelsProvider>
    </QueryClientProvider>
  )
}

function SelectedBalanceDialog() {
  const { open, setOpen } = useChannels()
  return (
    <BalanceQueryDialog
      open={open === 'balance-query'}
      onOpenChange={(value) => !value && setOpen(null)}
    />
  )
}

function HideBalancesButton() {
  const { setSensitiveVisible } = useChannels()
  return (
    <Button onClick={() => setSensitiveVisible(false)}>Hide balances</Button>
  )
}

function renderBalance(
  monitor?: ChannelBalanceMonitor,
  multi = true,
  disabled = false,
  layout: 'table' | 'card' = 'table',
  mode: 'random' | 'polling' | 'failover' | 'weighted_usage' = 'failover',
  balanceRechargeMultiplier?: number,
  usedQuota = 0
) {
  const channel = {
    id: 1,
    type: mode === 'weighted_usage' ? 43 : 1,
    name: 'multi-key',
    setting: JSON.stringify({
      balance_query_disabled: disabled,
      balance_recharge_multiplier: balanceRechargeMultiplier,
    }),
    balance: 7,
    balance_updated_time: 1789300000,
    used_quota: usedQuota,
    balance_monitor: monitor,
    channel_info: {
      is_multi_key: multi,
      multi_key_size: 2,
      multi_key_polling_index: 0,
      multi_key_mode: mode,
    },
  } as Channel
  const client = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })
  clients.push(client)
  render(
    <QueryClientProvider client={client}>
      <ChannelsProvider>
        <HideBalancesButton />
        <ChannelRowActionsLayoutContext.Provider value={layout}>
          <BalanceCell channel={channel} />
        </ChannelRowActionsLayoutContext.Provider>
        <SelectedBalanceDialog />
      </ChannelsProvider>
    </QueryClientProvider>
  )
}

describe('channel balance monitoring', () => {
  test('shared balances display one row per account and keep independently funded keys with the same balance', async () => {
    const rows = [
      { index: 0, balance: 100, account_index: 2 },
      { index: 1, balance: 99 },
      { index: 2, balance: 99, account_index: 2 },
      { index: 3, balance: 50, account_index: 3 },
      { index: 4, balance: 50, account_index: 3 },
      { index: 5, balance: 50, account_index: 3 },
    ]
    renderBalance(
      {
        ...complete,
        balance: 248,
        known_balance: 248,
        key_accounts: rows.map(({ index }) => ({
          index,
          status: 1,
          groups: [index === 2 ? 'Premium' : 'Default'],
        })),
        key_balances: rows,
      },
      true,
      false,
      'table',
      'weighted_usage'
    )
    expect(
      screen.getByRole('button', { name: 'Update balance' })
    ).toHaveTextContent('$248')
    await userEvent.click(
      screen.getByRole('button', { name: '3 accounts · 6 keys' })
    )
    const table = within(screen.getByRole('dialog')).getByRole('table')
    expect(within(table).getAllByRole('row')).toHaveLength(4)
    const shared = within(table).getByRole('row', { name: /Key #1,3/ })
    expect(shared).toHaveTextContent('$99')
    expect(shared).toHaveTextContent('Premium')
    expect(
      within(table).getByRole('row', { name: /Key #2/ })
    ).toHaveTextContent('$99')
    expect(
      within(table).getByRole('row', { name: /Key #4–6/ })
    ).toHaveTextContent('$50')
  })

  test('a shared account with one failed probe retains the other reading and identifies the failed key', () => {
    const balances = [
      {
        index: 0,
        balance: null,
        error: 'balance_query_failed',
        account_index: 1,
      },
      { index: 1, balance: 81, account_index: 1 },
    ]
    render(
      <ChannelBalanceSummary
        monitor={{
          ...complete,
          success: false,
          partial: true,
          balance: 93,
          key_balances: balances,
        }}
      />
    )
    const table = within(screen.getByRole('table'))
    expect(table.getAllByRole('row')).toHaveLength(2)
    expect(table.getByText('$81')).toBeVisible()
    expect(table.getByText(/Query failed.*Key #1/)).toBeVisible()
    expect(table.getByText('Key #1 · Enabled')).toBeVisible()
    expect(table.getByText('Key #2 · Manual Disabled')).toBeVisible()
    expect(screen.getByText('$93')).toBeVisible()
  })

  test('account key numbers follow locale changes and invalid languages fall back safely', async () => {
    const languageInstance = i18next.createInstance()
    const key = 'Key #{{index}}'
    const member = { index: 12344, balance: 10 }
    const languages = [
      'zhCN',
      'zhTW',
      'fr',
      'ru',
      'vi',
      'ja',
      'invalid_locale',
      'en',
    ]
    await languageInstance.init({
      lng: 'en',
      resources: Object.fromEntries(
        languages.map((lang) => [lang, { translation: { [key]: key } }])
      ),
    })
    const { container } = render(
      <I18nextProvider i18n={languageInstance}>
        <BalanceAccountLabel
          row={{ ...member, historyIndex: member.index, members: [member] }}
        />
      </I18nextProvider>
    )
    for (const language of languages) {
      await act(async () => {
        await languageInstance.changeLanguage(language)
      })
      expect(container.textContent).toBe(
        `Key #${formatNumber(12345, toIntlLocale(language))}`
      )
    }
  })

  test('the history selector lists each wallet once while rotating its representative', async () => {
    const history = [0, 2].map((index) => ({
      ...complete,
      id: index + 1,
      channel_id: 1,
      checked_at: 10000 + index * 300,
      used_quota: 0,
      key_balances: [
        { index: 0, balance: 5, account_index: index },
        { index: 1, balance: 5 },
        { index: 2, balance: 5, account_index: index },
      ],
    }))
    render(<ChannelKeyBalanceHistory history={history} />)
    const selector = screen.getByRole('combobox', {
      name: 'Balance history key',
    })
    expect(selector).toHaveTextContent('Key #1,3')
    await userEvent.click(selector)
    expect(await screen.findAllByRole('option')).toHaveLength(2)
    await userEvent.click(screen.getByRole('option', { name: 'Key #2' }))
    expect(selector).toHaveTextContent('Key #2')
  })

  test('a recently added key winning the last check keeps the wallet daily decrease', () => {
    const key_balances = [
      { index: 0, balance: 81, history_identity: 'old', account_index: 1 },
      { index: 1, balance: 80, history_identity: 'new', account_index: 1 },
    ]
    const monitor = {
      ...complete,
      key_balances,
      balance: 80,
      known_balance: 80,
    }
    const last = { ...monitor, id: 2, channel_id: 1, used_quota: 0 }
    const first = {
      ...last,
      id: 1,
      checked_at: last.checked_at - 86400,
      key_balances: [{ index: 0, balance: 100, history_identity: 'old' }],
    }
    render(<ChannelBalanceSummary monitor={monitor} history={[first, last]} />)
    expect(
      screen.getByRole('button', { name: /Daily balance decrease:/ })
    ).toHaveTextContent('$20')
  })

  test.each(['table', 'card'] as const)(
    'the %s total and every key use the same display divisor',
    async (layout) => {
      renderBalance(complete, true, false, layout, 'failover', 2, 500000)
      expect(
        screen.getByRole('button', { name: 'Channel monitoring' })
      ).toHaveTextContent('1')
      expect(
        screen.getByRole('button', { name: 'Update balance' })
      ).toHaveTextContent('3.5')
      await userEvent.click(
        screen.getByRole('button', { name: 'View all 2 keys' })
      )
      const dialog = within(screen.getByRole('dialog'))
      expect(dialog.getByText('$3.5')).toBeVisible()
      const keys = within(dialog.getByRole('table'))
      expect(keys.getByText('$1.5')).toBeVisible()
      expect(keys.getByText('$2')).toBeVisible()
      expect(complete.balance).toBe(7)
      expect(complete.key_balances[0].balance).toBe(3)
    }
  )

  test.each([
    ['polling', 400],
    ['random', 400],
    ['failover', 300],
  ] as const)(
    '%s mode displays its server-calculated balance while preserving every key in details',
    async (mode, balance) => {
      renderBalance(
        {
          ...complete,
          balance,
          known_balance: balance,
          key_accounts: [0, 1, 2].map((index) => ({
            index,
            groups: [`Group ${index + 1}`],
            status: 1,
          })),
          key_balances: [
            { index: 0, balance: 100 },
            { index: 1, balance: 100 },
            { index: 2, balance: 200 },
          ],
        },
        true,
        false,
        'table',
        mode
      )
      expect(
        screen.getByRole('button', { name: 'Update balance' })
      ).toHaveTextContent(`$${balance}`)
      expect(screen.queryByTestId('multi-key-balances')).not.toBeInTheDocument()
      await userEvent.click(
        screen.getByRole('button', { name: 'View all 3 keys' })
      )
      const table = within(screen.getByRole('dialog')).getByRole('table')
      expect(within(table).getAllByText('$100')).toHaveLength(2)
      expect(within(table).getByText('Group 2')).toBeVisible()
      expect(
        within(screen.getByRole('dialog')).getByText(`$${balance}`)
      ).toBeVisible()
    }
  )

  test('priority keys with equal balances show a single balance summary', () => {
    renderBalance({
      ...complete,
      balance: 100,
      known_balance: 100,
      key_balances: [
        { index: 0, balance: 100 },
        { index: 1, balance: 100 },
      ],
    })
    expect(screen.getAllByText('$100')).toHaveLength(1)
    expect(screen.queryByText('$200')).not.toBeInTheDocument()
  })

  test('partial queries retain the last complete server total and each key result in the dialog', () => {
    render(
      <ChannelBalanceSummary
        monitor={{
          ...complete,
          partial: true,
          known_balance: 3,
          key_balances: [
            { index: 0, balance: 3 },
            {
              index: 1,
              balance: null,
              last_known_balance: 4,
              error: 'balance_query_failed',
            },
          ],
        }}
      />
    )
    expect(screen.getByText('$7')).toBeVisible()
    expect(screen.getByText('Last known balance: $4')).toBeVisible()
    expect(
      screen.getByText(
        'Some accounts could not be queried. The total retains the last complete balance.'
      )
    ).toBeVisible()
  })

  test('disabled balance queries retain the total without sending mouse or keyboard requests', async () => {
    const request = vi.spyOn(api, 'get')
    const user = userEvent.setup()
    renderBalance(complete, true, true)
    const badge = screen.getByRole('button', { name: 'Update balance' })
    expect(badge).toHaveAttribute('aria-disabled', 'true')
    expect(screen.getByText('$7')).toBeVisible()
    expect(screen.getByText('Balance queries disabled')).toBeVisible()
    expect(screen.queryByTestId('multi-key-balances')).not.toBeInTheDocument()
    expect(
      screen.queryByText('Click to update balance')
    ).not.toBeInTheDocument()
    await user.click(badge)
    badge.focus()
    await user.keyboard('{Enter} ')
    expect(request).not.toHaveBeenCalled()
  })

  test('opening a disabled balance dialog preserves separate balances and disables updating', async () => {
    const request = vi.spyOn(api, 'get')
    const user = userEvent.setup()
    renderBalanceDialog(1, true)
    await user.click(screen.getByRole('button', { name: 'Open channel 1' }))
    expect(
      screen.getByRole('button', { name: 'Update Balance' })
    ).toBeDisabled()
    expect(
      screen.getByText(
        'Balance queries are disabled. Previously recorded balances are retained.'
      )
    ).toBeVisible()
    expect(screen.getByText('$7')).toBeVisible()
    expect(screen.getByText('$3')).toBeVisible()
    expect(screen.getByText('$4')).toBeVisible()
    expect(request).not.toHaveBeenCalled()
  })

  test('a stale enabled dialog translates the server rejection after balance queries are disabled', async () => {
    vi.spyOn(api, 'get').mockResolvedValueOnce({
      data: { success: false, message: 'channel balance query is disabled' },
    })
    const error = vi.spyOn(toast, 'error')
    const user = userEvent.setup()
    renderBalanceDialog()
    await user.click(screen.getByRole('button', { name: 'Open channel 1' }))
    await user.click(screen.getByRole('button', { name: 'Update Balance' }))
    await waitFor(() =>
      expect(error).toHaveBeenCalledWith(
        'Balance queries are disabled. Previously recorded balances are retained.'
      )
    )
    expect(screen.getByText('$7')).toBeVisible()
    expect(screen.getByText('$3')).toBeVisible()
    expect(screen.getByText('$4')).toBeVisible()
  })

  test('an old partial balance response cannot replace another channel after closing its dialog', async () => {
    const response = {
      data: {
        success: true,
        partial: true,
        balance_monitor: { ...complete, partial: true, known_balance: 3 },
      },
    }
    let finish: (value: typeof response) => void = () => undefined
    vi.spyOn(api, 'get').mockReturnValueOnce(
      new Promise((resolve) => {
        finish = resolve
      })
    )
    const user = userEvent.setup()
    renderBalanceDialog()
    await user.click(screen.getByRole('button', { name: 'Open channel 1' }))
    await user.click(screen.getByRole('button', { name: 'Update Balance' }))
    await user.keyboard('{Escape}')
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    )
    await user.click(screen.getByRole('button', { name: 'Open channel 2' }))
    await act(async () => finish(response))
    expect(
      within(screen.getByRole('dialog')).getByText('Channel 2')
    ).toBeVisible()
    expect(
      within(screen.getByRole('dialog')).queryByText('Channel 1')
    ).not.toBeInTheDocument()
  })

  test('Codex usage remains available with balance queries disabled and ignores responses from a closed dialog', async () => {
    const oldResponse = {
      data: { success: true, data: { email: 'old@example.com' } },
    }
    let finish: (value: typeof oldResponse) => void = () => undefined
    vi.spyOn(api, 'get')
      .mockReturnValueOnce(
        new Promise((resolve) => {
          finish = resolve
        })
      )
      .mockResolvedValueOnce({
        data: { success: true, data: { email: 'current@example.com' } },
      })
    const user = userEvent.setup()
    renderBalanceDialog(57, true)
    await user.click(screen.getByRole('button', { name: 'Open channel 1' }))
    await user.keyboard('{Escape}')
    await waitFor(() =>
      expect(screen.queryByRole('dialog')).not.toBeInTheDocument()
    )
    await user.click(screen.getByRole('button', { name: 'Open channel 1' }))
    expect(await screen.findByText('current@example.com')).toBeVisible()
    await act(async () => finish(oldResponse))
    expect(screen.getByText('current@example.com')).toBeVisible()
    expect(screen.queryByText('old@example.com')).not.toBeInTheDocument()
  })

  test('the balance dialog keeps each key balance, groups and status beneath the total', async () => {
    renderBalance(complete)
    await userEvent.click(
      screen.getByRole('button', { name: 'View all 2 keys' })
    )
    const rows = screen.getByRole('table')
    expect(within(rows).getByText('$3')).toBeVisible()
    expect(within(rows).getByText('$4')).toBeVisible()
    expect(within(rows).getByText('Low cost')).toBeVisible()
    expect(within(rows).getByText('Premium')).toBeVisible()
    expect(within(rows).getByText('Manual Disabled')).toBeVisible()
    expect(within(screen.getByRole('dialog')).getByText('$7')).toBeVisible()
  })

  test('details keep configured key order, including unqueried accounts and equal balances', async () => {
    renderBalance({
      ...complete,
      key_accounts: [
        { index: 1, groups: ['Premium'], status: 1 },
        { index: 2, groups: [], status: 1 },
        { index: 0, groups: ['Low cost'], status: 1 },
      ],
      key_balances: [
        { index: 0, balance: 3 },
        { index: 1, balance: 3 },
      ],
    })
    await userEvent.click(
      screen.getByRole('button', { name: 'View all 3 keys' })
    )
    const rows = screen.getByRole('table')
    expect(
      within(rows)
        .getAllByText(/Key #/)
        .map((node) => node.textContent)
    ).toEqual(['Key #2', 'Key #3', 'Key #1'])
    expect(within(rows).getAllByText('$3')).toHaveLength(2)
    expect(within(rows).getByText('Not queried')).toBeVisible()
    expect(within(rows).getByText('No groups')).toBeVisible()
    expect(within(screen.getByRole('dialog')).getByText('$7')).toBeVisible()
  })

  test('cards show the total and sensitive mode hides the amount, tooltip and key details', async () => {
    renderBalance(complete, true, false, 'card')
    const badge = screen.getByRole('button', { name: 'Update balance' })
    expect(badge).toHaveTextContent('7')
    await userEvent.click(screen.getByRole('button', { name: 'Hide balances' }))
    expect(badge).toHaveTextContent('••••')
    await userEvent.hover(badge)
    expect(await screen.findByText('••••', { selector: 'p' })).toBeVisible()
    expect(document.querySelector('[title="7"]')).toBeNull()
    await userEvent.click(
      screen.getByRole('button', { name: 'View all 2 keys' })
    )
    expect(
      within(screen.getByRole('dialog')).getByText(
        'Sensitive information is hidden'
      )
    ).toBeVisible()
    expect(screen.queryByText('Low cost')).not.toBeInTheDocument()
    expect(screen.queryByText('Premium')).not.toBeInTheDocument()
    expect(screen.queryByRole('table')).not.toBeInTheDocument()
  })

  test('refreshes the channel balance and retains the server-calculated total', async () => {
    vi.spyOn(api, 'get').mockResolvedValueOnce({
      data: { success: true, balance: 7, balance_monitor: complete },
    })
    const success = vi.spyOn(toast, 'success')
    renderBalance(complete)
    await userEvent.click(
      screen.getByRole('button', { name: 'Update balance' })
    )
    await waitFor(() =>
      expect(success).toHaveBeenCalledWith('Balance updated successfully')
    )
    expect(screen.getByText('$7')).toBeVisible()
  })

  test('keeps the list short and opens every current key in the balance dialog', async () => {
    const monitor = {
      ...complete,
      key_accounts: [0, 1, 2, 3].map((index) => ({
        index,
        status: 1,
        groups: [`Group ${index + 1}`],
      })),
      key_balances: [0, 1, 2, 3].map((index) => ({
        index,
        balance: 10 + index,
      })),
    }
    renderBalance(monitor)
    expect(
      screen.getByRole('button', { name: 'Update balance' })
    ).toHaveTextContent('$7')
    expect(screen.queryByText('$13')).not.toBeInTheDocument()
    await userEvent.click(
      screen.getByRole('button', { name: 'View all 4 keys' })
    )
    const dialog = screen.getByRole('dialog')
    expect(within(dialog).getByText('Key #4')).toBeVisible()
    expect(within(dialog).getByText('Group 4')).toBeVisible()
    expect(within(dialog).getByText('$13')).toBeVisible()
    expect(within(dialog).getByText('$7')).toBeVisible()
  })

  test('a legacy channel without monitor data uses its recorded server balance', () => {
    renderBalance()
    expect(
      screen.getByRole('button', { name: 'Update balance' })
    ).toHaveTextContent('$7')
  })

  test.each(['list', 'dialog'] as const)(
    'preserves an unrecognized custom balance response from the %s even when a monitor is returned',
    async (entry) => {
      vi.spyOn(api, 'get').mockResolvedValueOnce({
        data: {
          success: true,
          raw_response: '{"credits":"unrecognized format"}',
          balance_monitor: { ...complete, success: false },
        },
      })
      const success = vi.spyOn(toast, 'success')
      if (entry === 'list') {
        renderBalance(complete)
        await userEvent.click(
          screen.getByRole('button', { name: 'Update balance' })
        )
      } else {
        renderBalanceDialog()
        await userEvent.click(
          screen.getByRole('button', { name: 'Open channel 1' })
        )
        await userEvent.click(
          screen.getByRole('button', { name: 'Update Balance' })
        )
      }
      expect(
        await screen.findByText('Balance response not recognized')
      ).toBeVisible()
      expect(
        await screen.findByLabelText('Upstream JSON response')
      ).toHaveTextContent('unrecognized format')
      expect(success).not.toHaveBeenCalled()
    }
  )

  test('partial queries show the failed key and its stale value without a subtotal', async () => {
    renderBalance({
      ...complete,
      partial: true,
      known_balance: 3,
      key_balances: [
        { index: 0, balance: 3 },
        {
          index: 1,
          balance: null,
          last_known_balance: 4,
          error: 'balance_query_failed',
        },
      ],
    })
    expect(
      screen.getByRole('button', { name: 'Update balance' })
    ).toHaveTextContent('$7')
    await userEvent.hover(
      screen.getByRole('button', { name: 'Update balance' })
    )
    expect(await screen.findByText('Partial result')).toBeVisible()
    await userEvent.click(
      screen.getByRole('button', { name: 'View all 2 keys' })
    )
    const rows = screen.getByRole('table')
    expect(within(rows).getByText('$3')).toBeVisible()
    expect(within(rows).getByText('Query failed')).toBeVisible()
    expect(within(rows).getByText('Last known balance: $4')).toBeVisible()
    expect(screen.queryByText(/Queried subtotal/)).not.toBeInTheDocument()
    expect(within(screen.getByRole('dialog')).getByText('$7')).toBeVisible()
  })

  test('changed accounts hide stale totals and keep current groups without stale key amounts', async () => {
    renderBalance({ ...complete, configuration_changed: true })
    expect(
      screen.getByRole('button', { name: 'Update balance' })
    ).toHaveTextContent('Not queried')
    expect(screen.queryByText('$7')).not.toBeInTheDocument()
    await userEvent.click(
      screen.getByRole('button', { name: 'View all 2 keys' })
    )
    const rows = screen.getByRole('table')
    expect(within(rows).getAllByText('Not queried')).toHaveLength(2)
    expect(within(rows).getByText('Low cost')).toBeVisible()
    expect(screen.queryByText('$3')).not.toBeInTheDocument()
    expect(screen.queryByText('$4')).not.toBeInTheDocument()
    expect(
      within(screen.getByRole('dialog')).getByText(
        'Channel accounts changed. Refresh balances to see the current accounts.'
      )
    ).toBeVisible()
  })

  test('a single-key channel has no multi-key tooltip', async () => {
    renderBalance(
      {
        ...complete,
        key_accounts: [{ index: 0, groups: ['default'], status: 1 }],
        key_balances: [{ index: 0, balance: 7 }],
      },
      false
    )
    await userEvent.hover(
      screen.getByRole('button', { name: 'Update balance' })
    )
    expect(await screen.findByText('Click to update balance')).toBeVisible()
    expect(screen.queryByTestId('multi-key-balances')).not.toBeInTheDocument()
  })

  test('an initial failed query is unknown instead of zero and preserves failed account visibility', () => {
    render(
      <ChannelBalanceSummary
        monitor={{
          ...complete,
          balance: null,
          balance_updated_time: 0,
          known_balance: 0,
          success: false,
          key_accounts: [{ index: 0, groups: ['default'], status: 1 }],
          key_balances: [
            { index: 0, balance: null, error: 'balance_query_failed' },
          ],
        }}
      />
    )
    expect(screen.getByText('Not queried')).toBeVisible()
    expect(screen.getByText('Query failed')).toBeVisible()
    expect(
      screen.getByText(
        'The latest balance query failed. The last complete balance is retained.'
      )
    ).toBeVisible()
  })

  test.each([
    [false, 1],
    [true, 1],
    [true, 2],
  ] as const)(
    'monitoring preserves usage with history %s and display multiplier %s',
    (withHistory, multiplier) => {
      const data: ChannelMonitoring = {
        used_quota: 10000,
        balance: withHistory ? complete : null,
        balance_history: withHistory
          ? [
              {
                ...complete,
                id: 1,
                channel_id: 1,
                used_quota: 10000,
                key_balances: [
                  { index: 0, balance: 3 },
                  {
                    index: 1,
                    balance: null,
                    last_known_balance: 4,
                    error: 'balance_query_failed',
                  },
                ],
              },
            ]
          : [],
        usage: {
          channel_id: 1,
          hours: 24,
          request_count: 8,
          success_count: 6,
          success_rate: 75,
          input_tokens: 1200,
          output_tokens: 600,
          used_quota: 10000,
          recorded_used_quota: 10000,
          recorded_input_tokens: 1200,
          recorded_output_tokens: 600,
          billing_record_count: 6,
          probe_count: 100,
          avg_latency_ms: 230,
          series: [],
        },
      }
      render(
        <ChannelMonitoringContent
          data={data}
          balanceRechargeMultiplier={multiplier}
        />
      )
      expect(screen.getByText('8')).toBeVisible()
      expect(screen.getByText('75.0%')).toBeVisible()
      if (withHistory) {
        const history = screen.getByRole('region', { name: 'Balance history' })
        expect(within(history).getAllByText('Key #1').length).toBeGreaterThan(0)
        expect(within(history).getByText(`$${3 / multiplier}`)).toBeVisible()
        expect(
          within(history).getByText(`Last known balance: $${4 / multiplier}`)
        ).toBeVisible()
        expect(within(history).queryByText('Premium')).not.toBeInTheDocument()
        expect(history.querySelector('[data-slot="chart"]')).not.toBeNull()
        expect(screen.getByText(`$${7 / multiplier}`)).toBeVisible()
        expect(
          screen.getByText(
            'Key numbers reflect the configuration at query time.'
          )
        ).toBeVisible()
      } else {
        expect(screen.getByText('No balance history yet')).toBeInTheDocument()
        expect(screen.getByText('Not queried')).toBeVisible()
      }
    }
  )
})

test('key usage distinguishes zero and unknown costs, changes metric and keeps raw balance units', async () => {
  const user = userEvent.setup()
  const zero = {
    key_identity: 'zero',
    key_index: 0,
    key_preview: 'masked-zero',
    weight: 3,
    target_share: 0.75,
    input_tokens: 300,
    output_tokens: 100,
    request_count: 2,
    cost_usd: 0,
    actual_cost_requests: 2,
    estimated_cost_requests: 0,
    unknown_cost_requests: 0,
    pending_requests: 0,
  }
  const unknown = {
    ...zero,
    key_identity: 'unknown',
    key_index: 1,
    key_preview: 'masked-unknown',
    weight: 1,
    target_share: 0.25,
    input_tokens: 100,
    output_tokens: 0,
    cost_usd: null,
    actual_cost_requests: 0,
    unknown_cost_requests: 2,
    pending_requests: 1,
  }
  const data: ChannelMonitoring = {
    used_quota: 0,
    balance: complete,
    balance_history: [],
    balance_currency: 'CNY',
    balance_recharge_multiplier: 2,
    usage: {
      channel_id: 1,
      hours: 24,
      request_count: 4,
      success_count: 4,
      probe_count: 0,
      input_tokens: 400,
      output_tokens: 100,
      used_quota: 0,
      recorded_used_quota: 0,
      recorded_input_tokens: 400,
      recorded_output_tokens: 100,
      billing_record_count: 0,
      avg_latency_ms: 0,
      series: [],
    },
    key_usage: {
      observed_since: 100,
      window_start: 100,
      window_end: 86500,
      keys: [zero, unknown],
      series: [{ timestamp: 100, keys: [zero, unknown] }],
    },
  }
  const { rerender } = render(<ChannelKeyUsageMonitoring data={data} />)
  const table = screen.getByRole('table', { name: 'Key usage statistics' })
  const rows = within(table).getAllByRole('row')
  expect(within(rows[1]).getByText('3 / 75%')).toBeVisible()
  expect(within(rows[1]).getByText('80%')).toBeVisible()
  expect(within(rows[1]).getAllByText('$0').length).toBeGreaterThan(0)
  expect(within(rows[1]).getByText(/1.5/)).toBeVisible()
  expect(within(rows[2]).getAllByText('Unknown').length).toBeGreaterThan(0)
  expect(within(rows[2]).getByText('Pending: 1')).toBeVisible()
  expect(
    within(rows[2]).getByText('Actual: 0 · Estimated: 0 · Unknown: 2')
  ).toBeVisible()
  const costButton = screen.getByRole('button', { name: 'Upstream cost (USD)' })
  await user.click(costButton)
  expect(costButton).toHaveAttribute('aria-pressed', 'true')
  expect(screen.getByRole('button', { name: 'Tokens' })).toHaveAttribute(
    'aria-pressed',
    'false'
  )
  await user.click(screen.getByRole('combobox', { name: 'Usage history key' }))
  await user.click(screen.getByRole('option', { name: 'Key #2' }))
  expect(
    screen.getByRole('combobox', { name: 'Usage history key' })
  ).toHaveTextContent('Key #2')
  if (!data.key_usage) throw new Error('Missing usage fixture')
  rerender(
    <ChannelKeyUsageMonitoring
      data={{
        ...data,
        key_usage: { ...data.key_usage, observed_since: 82900 },
      }}
    />
  )
  expect(within(table).getAllByText('Less than 1 day recorded')).toHaveLength(2)
  expect(within(table).queryByText('400 tokens')).not.toBeInTheDocument()
  const daily = {
    day: '2026-12-03',
    checked_at: 100,
    status: 'ready',
    applied_day: '2026-12-03',
    accounts: [
      {
        account: 'shared-one',
        currency: 'CNY',
        start_balance: '1000',
        end_balance: '900',
        gateway_usage: '60',
        external_usage: '40',
        requests: 4,
        price_versions: ['official-v1'],
        status: 'ready',
        started_at: 100,
        ended_at: 86500,
        key_identities: ['zero', 'unknown'],
      },
    ],
    weights: { zero: 3, unknown: 1 },
  }
  rerender(
    <ChannelKeyUsageMonitoring
      data={{
        ...data,
        daily_balance_weighting: { enabled: true },
        daily_balance_weights: daily,
      }}
    />
  )
  const dailyTable = screen.getByRole('table', {
    name: 'Daily weight calculation',
  })
  expect(within(dailyTable).getAllByRole('row')).toHaveLength(2)
  expect(within(dailyTable).getByText('Key #1 · Key #2')).toBeVisible()
  expect(within(dailyTable).getByText(/¥60$/)).toBeVisible()
  expect(within(dailyTable).getByText(/¥40$/)).toBeVisible()
  expect(screen.getByText('Daily weights updated')).toBeVisible()
  rerender(
    <ChannelDailyWeightSummary
      data={{
        ...data,
        daily_balance_weighting: { enabled: true },
        daily_balance_weights: {
          ...daily,
          source: 'rolling_1h_6h_24h',
          applied_source: 'rolling_1h_6h_24h',
          applied_at: 86680,
          windows: [
            { hours: 1, started_at: 82900, weight: 0.5 },
            { hours: 6, started_at: 64900, weight: 0.3 },
            { hours: 24, started_at: 100, weight: 0.2 },
          ],
          accounts: [
            {
              ...daily.accounts[0],
              target_share: 27.3,
              window_shares: [38, 31, 22],
              estimated_requests: 2,
              unconfirmed_requests: 3,
              confirmed_free_requests: 6,
            },
          ],
        },
      }}
    />
  )
  const rolling = screen.getByRole('table', { name: 'Rolling key weights' })
  expect(within(rolling).getByText('27.3%')).toBeVisible()
  expect(within(rolling).getByText('38%')).toBeVisible()
  expect(within(rolling).getByText('22%')).toBeVisible()
  expect(
    within(rolling).getByText('Estimated 2 · Unknown 1 · No charge 6')
  ).toBeVisible()
  rerender(
    <ChannelKeyUsageMonitoring
      data={{
        ...data,
        daily_balance_weighting: { enabled: true },
        daily_balance_weights: {
          ...daily,
          day: '2026-12-04',
          status: 'waiting_logs',
          accounts: [],
        },
      }}
    />
  )
  expect(
    screen.getByText('Waiting for model log synchronization')
  ).toBeVisible()
  expect(screen.getByText(/Using weights from 2026-12-03/)).toBeVisible()
  expect(
    screen.queryByRole('table', { name: 'Daily weight calculation' })
  ).not.toBeInTheDocument()
  for (const [status, message] of [
    [
      'balance_increased',
      'Balance increased, possibly from a top-up; previous weights retained.',
    ],
    [
      'usage_incomplete',
      'Usage records incomplete; previous weights retained.',
    ],
    [
      'no_external_usage',
      'No external usage yesterday; previous weights retained.',
    ],
    [
      'balance_mismatch',
      'Balance change does not match usage at official prices; previous weights retained.',
    ],
  ]) {
    rerender(
      <ChannelKeyUsageMonitoring
        data={{
          ...data,
          daily_balance_weighting: { enabled: true },
          daily_balance_weights: {
            ...daily,
            day: '2026-12-04',
            status,
            accounts: [],
          },
        }}
      />
    )
    expect(screen.getByRole('status')).toHaveTextContent(message)
    expect(screen.getByText(/Using weights from 2026-12-03/)).toBeVisible()
  }
  rerender(
    <ChannelKeyUsageMonitoring
      data={{ ...data, daily_balance_weighting: { enabled: true } }}
    />
  )
  expect(
    screen.getByText(
      'Waiting for complete balance samples. Previous weights retained.'
    )
  ).toBeVisible()
})

test('historical weights identify upper bounds and retained shares before midnight replacement', async () => {
  const user = userEvent.setup()
  const history: ChannelDailyWeightResult = {
    day: '2026-12-03',
    checked_at: 100,
    status: 'ready',
    source: 'history_24h',
    started_at: Date.parse('2026-12-01T18:20:00Z') / 1000,
    ended_at: Date.parse('2026-12-02T18:20:00Z') / 1000,
    applied_source: 'history_24h',
    applied_started_at: Date.parse('2026-12-01T18:20:00Z') / 1000,
    applied_ended_at: Date.parse('2026-12-02T18:20:00Z') / 1000,
    accounts: [
      {
        account: 'history-one',
        currency: 'CNY',
        start_balance: '100',
        end_balance: '80',
        gateway_usage: '5',
        external_usage: '15',
        requests: 5,
        status: 'ready',
        started_at: 0,
        ended_at: 0,
        key_identities: ['known'],
        evidence: 'normalized_cny_history',
        unconfirmed_requests: 2,
        estimated_requests: 3,
        external_usage_upper_bound: true,
      },
      {
        account: 'new-key',
        currency: 'CNY',
        start_balance: '',
        end_balance: '',
        gateway_usage: '',
        external_usage: '',
        requests: 0,
        status: 'incomplete_history',
        started_at: 0,
        ended_at: 0,
        key_identities: ['new'],
        evidence: 'retained_target_share',
      },
    ],
  }
  const data: ChannelMonitoring = {
    used_quota: 0,
    balance: null,
    balance_history: [],
    usage: {
      channel_id: 1,
      hours: 24,
      request_count: 0,
      success_count: 0,
      probe_count: 0,
      input_tokens: 0,
      output_tokens: 0,
      used_quota: 0,
      recorded_used_quota: 0,
      recorded_input_tokens: 0,
      recorded_output_tokens: 0,
      billing_record_count: 0,
      avg_latency_ms: 0,
      series: [],
    },
    daily_balance_weighting: { enabled: true },
    daily_balance_weights: history,
    key_usage: {
      window_start: 0,
      window_end: 0,
      series: [],
      keys: [
        { key_identity: 'known', key_index: 0 },
        { key_identity: 'new', key_index: 11 },
      ].map((key) => ({
        ...key,
        input_tokens: 0,
        output_tokens: 0,
        request_count: 0,
        cost_usd: null,
        actual_cost_requests: 0,
        estimated_cost_requests: 0,
        unknown_cost_requests: 0,
        pending_requests: 0,
        key_preview: '',
        weight: 1,
        target_share: 0.5,
      })),
    },
  }
  const { rerender } = render(<ChannelDailyWeightSummary data={data} />)
  expect(screen.getByRole('status')).toHaveTextContent(
    'Historical preallocation'
  )
  expect(screen.queryByText(/Beijing calendar day/)).not.toBeInTheDocument()
  expect(screen.getByText('Historical CNY balance')).toBeVisible()
  expect(screen.getByText('Upper bound')).toBeVisible()
  const newKeyRow = screen.getByText('Key #12').closest('tr')
  if (!newKeyRow) {
    throw new Error('Missing Key #12 row')
  }
  expect(
    within(newKeyRow).getByText('Original target share retained')
  ).toBeVisible()
  expect(within(newKeyRow).queryByText('Not applied')).not.toBeInTheDocument()
  await user.hover(screen.getByRole('button', { name: 'Unconfirmed: 2' }))
  expect(await screen.findByRole('tooltip')).toHaveTextContent(
    'These gateway requests have unconfirmed charges. Their unknown cost remains in the external usage upper bound.'
  )
  await user.unhover(screen.getByRole('button', { name: 'Unconfirmed: 2' }))
  await waitFor(() =>
    expect(screen.queryByRole('tooltip')).not.toBeInTheDocument()
  )
  await user.hover(screen.getByRole('button', { name: 'Estimated: 3' }))
  expect(await screen.findByRole('tooltip')).toHaveTextContent(
    'Official-price usage is estimated from the tokens and cache usage recorded in these historical requests.'
  )
  await user.unhover(screen.getByRole('button', { name: 'Estimated: 3' }))
  const observed = screen.getByText(/Historical 24h interval/)
  expect(observed).toHaveTextContent('12/02/2026, 02:20')
  expect(observed).toHaveTextContent('12/03/2026, 02:20')
  rerender(
    <ChannelDailyWeightSummary
      data={{
        ...data,
        daily_balance_weights: {
          ...history,
          source: 'calendar_day',
          status: 'waiting_boundaries',
          accounts: [],
          started_at: Date.parse('2026-12-02T16:00:00Z') / 1000,
          ended_at: Date.parse('2026-12-03T16:00:00Z') / 1000,
        },
      }}
    />
  )
  expect(screen.getByRole('status')).toHaveTextContent(
    'Waiting for midnight balance snapshots'
  )
  const retained = screen.getByText(/Using historical preallocation/)
  expect(retained).toHaveTextContent('12/02/2026, 02:20')
  expect(retained).toHaveTextContent('12/03/2026, 02:20')
  expect(retained).not.toHaveTextContent('00:00')
  rerender(
    <ChannelDailyWeightSummary
      data={{
        ...data,
        daily_balance_weights: {
          ...history,
          source: 'calendar_day',
          applied_source: 'calendar_day',
          status: 'ready',
          accounts: [],
        },
      }}
    />
  )
  expect(screen.getByRole('status')).toHaveTextContent('Daily weights updated')
  expect(
    screen.queryByText(/Using historical preallocation/)
  ).not.toBeInTheDocument()
})

test('missing historical key usage is an empty state rather than zero spending', () => {
  render(
    <ChannelKeyUsageMonitoring
      data={{ key_usage: undefined } as ChannelMonitoring}
    />
  )
  expect(screen.getByText('No key usage recorded yet')).toBeVisible()
  expect(screen.queryByRole('table')).not.toBeInTheDocument()
  expect(screen.queryByText('$0')).not.toBeInTheDocument()
})

test('the first monitor response can show balances without inventing zero usage', () => {
  render(
    <ChannelMonitoringContent
      data={{
        used_quota: 150,
        balance: complete,
        balance_history: [],
        monitoring_refreshing: true,
      }}
    />
  )
  expect(screen.getByText('$7')).toBeVisible()
  expect(screen.getByText('Preparing channel statistics…')).toBeVisible()
  expect(
    screen.queryByText('No key usage recorded yet')
  ).not.toBeInTheDocument()
  expect(screen.queryByText('Request attempts')).not.toBeInTheDocument()
})

test('a long balance interval pages its newest readings without losing the oldest one', async () => {
  const user = userEvent.setup()
  const history = Array.from({ length: 11 }, (_, i) => ({
    ...complete,
    id: i + 1,
    channel_id: 1,
    checked_at: 10000 + 300 * i,
    used_quota: 0,
    key_balances: [{ index: 0, balance: 1234 - i }],
  }))
  render(
    <ChannelMonitoringContent
      multiKey
      data={{
        used_quota: 0,
        balance: complete,
        balance_history: history,
        balance_currency: 'CNY',
      }}
    />
  )
  const region = within(screen.getByRole('region', { name: 'Balance history' }))
  expect(region.getAllByRole('row')).toHaveLength(11)
  expect(region.getByText('CN¥1,224')).toBeVisible()
  expect(region.queryByText('CN¥1,234')).not.toBeInTheDocument()
  await user.click(region.getByRole('button', { name: 'Go to next page' }))
  expect(region.getAllByRole('row')).toHaveLength(2)
  expect(region.getByText('CN¥1,234')).toBeVisible()
})

test('24h monitoring uses older balance readings for daily averages without expanding the chart period', async () => {
  const user = userEvent.setup()
  const now = 200000
  const history = [
    { hoursAgo: 48, balance: 100 },
    { hoursAgo: 25, balance: 77 },
    { hoursAgo: 23, balance: 75 },
    { hoursAgo: 1, balance: 53 },
  ].map((sample, index) => ({
    ...complete,
    id: index + 1,
    channel_id: 1,
    checked_at: now - sample.hoursAgo * 3600,
    used_quota: 0,
    configuration_segment: 1,
    key_balances: [{ index: 0, balance: sample.balance }],
  }))
  const data = {
    used_quota: 0,
    balance: complete,
    balance_history: history.slice(2),
    balance_daily_history: history,
    balance_currency: 'CNY',
    balance_recharge_multiplier: 2,
    usage: {
      channel_id: 1,
      hours: 24,
      request_count: 0,
      success_count: 0,
      probe_count: 0,
      input_tokens: 0,
      output_tokens: 0,
      used_quota: 0,
      recorded_used_quota: 0,
      recorded_input_tokens: 0,
      recorded_output_tokens: 0,
      billing_record_count: 0,
      avg_latency_ms: 0,
      series: [],
    },
  }
  const { rerender } = render(<ChannelMonitoringContent data={data} />)
  const daily = screen.getAllByRole('button', {
    name: /Daily balance decrease:/,
  })
  expect(daily[0]).toHaveTextContent('CN¥12')
  expect(
    screen.getByRole('button', { name: 'Waiting for balance observations' })
  ).toBeVisible()
  const chartHistory = screen.getByRole('region', { name: 'Balance history' })
  expect(within(chartHistory).getByText('CN¥37.5')).toBeVisible()
  expect(within(chartHistory).getByText('CN¥26.5')).toBeVisible()
  expect(within(chartHistory).queryByText('CN¥50')).not.toBeInTheDocument()
  expect(within(chartHistory).queryByText('CN¥38.5')).not.toBeInTheDocument()
  await user.tab()
  expect(daily[0]).toHaveFocus()
  expect(
    await screen.findByText(
      /Shared balances do not measure individual key spending/
    )
  ).toBeVisible()
  rerender(
    <ChannelMonitoringContent
      data={{ ...data, balance: { ...complete, configuration_changed: true } }}
    />
  )
  expect(
    screen.queryByRole('combobox', { name: 'Balance history key' })
  ).not.toBeInTheDocument()
  expect(
    screen.queryByRole('button', { name: /Daily balance decrease:/ })
  ).not.toBeInTheDocument()
  expect(
    screen.getByText('Key numbers reflect the configuration at query time.')
  ).toBeVisible()
  expect(
    within(screen.getByRole('region', { name: 'Balance history' })).getByText(
      'CN¥26.5'
    )
  ).toBeVisible()
})

test('short balance history displays an estimate and observed hours instead of an unexplained dash', () => {
  const history = [100, 90].map((balance, index) => ({
    ...complete,
    id: index + 1,
    channel_id: 1,
    checked_at: 100 + index * 3600,
    used_quota: 0,
    configuration_segment: 1,
    key_balances: [{ index: 0, balance, history_identity: 'same-account' }],
  }))
  render(
    <ChannelBalanceSummary
      monitor={complete}
      history={history}
      storedCurrency='CNY'
    />
  )
  expect(
    screen.getByRole('button', {
      name: /Estimated daily balance decrease: CN¥240/,
    })
  ).toHaveTextContent('Observed: 1 h')
  expect(
    screen.getByRole('button', { name: 'Waiting for balance observations' })
  ).toBeVisible()
})
