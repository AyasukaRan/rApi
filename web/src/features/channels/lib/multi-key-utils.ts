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
import { formatNumber } from '@/lib/format'

import {
  MULTI_KEY_STATUS_CONFIG,
  MULTI_KEY_CONFIRM_MESSAGES,
} from '../constants'
import type {
  ChannelBalanceMonitor,
  ChannelKeyBalance,
  MultiKeyConfirmAction,
} from '../types'

/**
 * Get status badge configuration for multi-key status
 */
export function getMultiKeyStatusConfig(status: number) {
  return (
    MULTI_KEY_STATUS_CONFIG[status as keyof typeof MULTI_KEY_STATUS_CONFIG] || {
      variant: 'neutral' as const,
      label: 'Unknown',
    }
  )
}

/**
 * Get confirmation message for multi-key action
 */
export function getMultiKeyConfirmMessage(
  action: MultiKeyConfirmAction | null
): string {
  if (!action) return ''

  switch (action.type) {
    case 'delete':
      return MULTI_KEY_CONFIRM_MESSAGES.DELETE
    case 'enable':
      return MULTI_KEY_CONFIRM_MESSAGES.ENABLE
    case 'disable':
      return MULTI_KEY_CONFIRM_MESSAGES.DISABLE
    case 'enable-all':
      return MULTI_KEY_CONFIRM_MESSAGES.ENABLE_ALL
    case 'disable-all':
      return MULTI_KEY_CONFIRM_MESSAGES.DISABLE_ALL
    case 'delete-disabled':
      return MULTI_KEY_CONFIRM_MESSAGES.DELETE_DISABLED
    default:
      return ''
  }
}

/**
 * Check if action is destructive
 */
export function isDestructiveAction(
  action: MultiKeyConfirmAction | null
): boolean {
  if (!action) return false
  return (
    action.type === 'delete' ||
    action.type === 'delete-disabled' ||
    action.type === 'disable-all'
  )
}

export type ChannelKeyBalanceRow = ChannelKeyBalance & {
  groups?: string[]
  status?: number
}

export type BalanceAccountRow = ChannelKeyBalanceRow & {
  // Anchor the chart and daily average to the same member even when a
  // different credential returns the newest successful reading.
  historyIndex: number
  members: ChannelKeyBalanceRow[]
}

// Account indexes only identify a representative within one response. A balance,
// a label or a key's position in another response cannot establish membership.
export function getBalanceAccountRows(
  rows: ChannelKeyBalanceRow[]
): BalanceAccountRow[] {
  const byIndex = new Map(rows.map((row) => [row.index, row]))
  const accounts = new Map<number, BalanceAccountRow>()
  for (const row of rows) {
    const selected =
      row.account_index == null ? undefined : byIndex.get(row.account_index)
    const representative =
      selected && selected.account_index === selected.index ? selected : row
    let account = accounts.get(representative.index)
    if (!account) {
      account = { ...representative, historyIndex: row.index, members: [] }
      accounts.set(representative.index, account)
    }
    account.historyIndex = Math.min(row.index, account.historyIndex)
    account.members.push(row)
  }
  for (const account of accounts.values()) {
    if (
      account.members.length > 1 &&
      account.members.every((member) => member.groups)
    ) {
      account.groups = [
        ...new Set(account.members.flatMap((member) => member.groups ?? [])),
      ]
    }
  }
  return [...accounts.values()]
}

export function balanceKeyNumbers(
  keys: ChannelKeyBalance[],
  locale?: string
): string {
  const indices = keys.map((key) => key.index + 1).sort((a, b) => a - b)
  const parts: string[] = []
  for (let start = 0; start < indices.length; start++) {
    let end = start
    while (indices[end + 1] === indices[end] + 1) end++
    const first = formatNumber(indices[start], locale)
    if (end - start >= 2) {
      parts.push(`${first}–${formatNumber(indices[end], locale)}`)
      start = end
    } else {
      parts.push(first)
    }
  }
  return parts.join(',')
}

// Current accounts define order and membership. Query results may be incomplete
// or belong to a previous configuration; never attach those old amounts again.
export function getChannelKeyBalanceRows(
  monitor: ChannelBalanceMonitor | null | undefined
): ChannelKeyBalanceRow[] {
  if (!monitor) return []
  if (!monitor.key_accounts) {
    return monitor.configuration_changed ? [] : monitor.key_balances
  }
  const balances = new Map(monitor.key_balances.map((row) => [row.index, row]))
  return monitor.key_accounts.map((account) => ({
    ...(!monitor.configuration_changed
      ? balances.get(account.index)
      : undefined),
    balance: !monitor.configuration_changed
      ? (balances.get(account.index)?.balance ?? null)
      : null,
    ...account,
  }))
}
