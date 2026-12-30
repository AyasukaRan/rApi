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
import { getCurrencyFractionDigits } from '@/lib/currency'

import type {
  ChannelBalanceSample,
  ChannelKeyBalance,
  ChannelKeyUsageMonitoring,
} from '../types'
import { getChannelDisplayBalance } from './channel-utils'

/** Ledger costs are USD amounts, independent of the site's display currency. */
export function formatKeyUsageUSD(amount: number, locale?: string): string {
  const digits = getCurrencyFractionDigits(amount, {
    digitsLarge: 4,
    digitsSmall: 8,
    abbreviate: false,
  })
  const formatter = new Intl.NumberFormat(locale, {
    style: 'currency',
    currency: 'USD',
    minimumFractionDigits: 0,
    maximumFractionDigits: digits,
  })
  const minimum = 10 ** -digits
  return amount > 0 && amount < minimum
    ? `<${formatter.format(minimum)}`
    : formatter.format(amount)
}

function accountReading(
  rows: ChannelKeyBalance[],
  identity: string | undefined,
  keyIndex: number
): ChannelKeyBalance | undefined {
  const member = rows.find((key) =>
    identity ? key.history_identity === identity : key.index === keyIndex
  )
  if (member?.account_index == null || member.account_index === member.index) {
    return member
  }
  return (
    rows.find(
      (row) =>
        row.index === member.account_index && row.account_index === row.index
    ) ?? member
  )
}

export function getKeyBalanceHistory(
  history: ChannelBalanceSample[],
  keyIndex: number | null,
  multiplier?: number
): { timestamp: number; balance: number | null }[] {
  const points: { timestamp: number; balance: number | null }[] = []
  const identity = history
    .at(-1)
    ?.key_balances.find((key) => key.index === keyIndex)?.history_identity
  let previous: ChannelBalanceSample | undefined
  for (const sample of history) {
    // Without a segment marker old index-only observations cannot be joined safely.
    if (
      previous &&
      !identity &&
      (sample.configuration_segment == null ||
        previous.configuration_segment == null ||
        previous.configuration_segment !== sample.configuration_segment)
    ) {
      points.push({
        timestamp: (previous.checked_at + sample.checked_at) / 2,
        balance: null,
      })
    }
    let balance: number | null = null
    if (keyIndex === null) {
      if (sample.success && !sample.partial) {
        balance = getChannelDisplayBalance(sample.balance, multiplier)
      }
    } else {
      const row = accountReading(sample.key_balances, identity, keyIndex)
      if (row && !row.error && Number.isFinite(row.balance)) {
        balance = getChannelDisplayBalance(row.balance, multiplier)
      }
    }
    points.push({ timestamp: sample.checked_at, balance })
    previous = sample
  }
  return points
}

export function getKeyUsageTrend(
  data: ChannelKeyUsageMonitoring,
  identity: string
): { timestamp: number; tokens: number; cost: number | null }[] {
  const daily = data.window_end - data.window_start > 86400
  const buckets = new Map<
    number,
    { timestamp: number; tokens: number; cost: number | null }
  >()
  for (const point of data.series) {
    const key = point.keys.find((row) => row.key_identity === identity)
    if (!key) continue
    let timestamp = Math.floor(point.timestamp / 300) * 300
    if (daily) {
      const date = new Date(point.timestamp * 1000)
      date.setHours(0, 0, 0, 0)
      timestamp = date.getTime() / 1000
    }
    const bucket = buckets.get(timestamp) ?? {
      timestamp,
      tokens: 0,
      cost: null,
    }
    bucket.tokens += key.input_tokens + key.output_tokens
    if (key.cost_usd !== null && Number.isFinite(key.cost_usd)) {
      bucket.cost = (bucket.cost ?? 0) + key.cost_usd
    }
    buckets.set(timestamp, bucket)
  }
  return [...buckets.values()].sort((a, b) => a.timestamp - b.timestamp)
}

/** Account-level balance decline across consecutive valid observations only. */
export function getKeyDailyBalanceDecrease(
  history: ChannelBalanceSample[],
  keyIndex: number,
  multiplier?: number
): { amount: number | null; observedSeconds: number; estimated: boolean } {
  const latest = history.at(-1)
  const identity = latest?.key_balances.find(
    (key) => key.index === keyIndex
  )?.history_identity
  const segment = latest?.configuration_segment
  let previous: { timestamp: number; balance: number } | null = null
  let decrease = 0
  let seconds = 0
  for (const sample of history) {
    if (
      !identity &&
      (segment === undefined || sample.configuration_segment !== segment)
    ) {
      previous = null
      continue
    }
    const row = accountReading(sample.key_balances, identity, keyIndex)
    const balance =
      row && !row.error
        ? getChannelDisplayBalance(row.balance, multiplier)
        : null
    if (balance === null) {
      previous = null
      continue
    }
    // A rising balance marks a recharge; its interval cannot establish spending.
    if (
      previous &&
      sample.checked_at > previous.timestamp &&
      balance <= previous.balance
    ) {
      decrease += previous.balance - balance
      seconds += sample.checked_at - previous.timestamp
    }
    previous = { timestamp: sample.checked_at, balance }
  }
  const amount = seconds > 0 ? decrease / (seconds / 86400) : null
  return {
    amount: Number.isFinite(amount) ? amount : null,
    observedSeconds: seconds,
    estimated: seconds > 0 && seconds < 86400,
  }
}
