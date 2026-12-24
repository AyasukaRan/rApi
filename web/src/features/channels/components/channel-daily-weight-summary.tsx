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
import { useTranslation } from 'react-i18next'

import {
  StaticDataTable,
  type StaticDataTableColumn,
} from '@/components/data-table'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from '@/components/ui/tooltip'
import { toIntlLocale } from '@/i18n/languages'
import { formatNumber } from '@/lib/format'

import { formatChannelBalanceAmount } from '../lib/channel-balance'
import { formatKeyUsageUSD } from '../lib/channel-key-monitoring'
import type { ChannelMonitoring } from '../types'

export function ChannelDailyWeightSummary(props: { data: ChannelMonitoring }) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  if (!props.data.daily_balance_weighting?.enabled) return null
  const result = props.data.daily_balance_weights
  const historical = result?.source === 'history_24h'
  const rolling = result?.source === 'rolling_1h_6h_24h'
  const title =
    rolling || !result
      ? t('Rolling key weights')
      : t('Daily weight calculation')
  let status = historical
    ? t('Historical preallocation unavailable; previous weights retained.')
    : t('Daily calculation incomplete; previous weights retained.')
  let scope = historical
    ? t('All synchronized nodes · Historical 24h interval (Beijing time)')
    : t('All synchronized nodes · Beijing calendar day')
  if (rolling || !result) {
    scope = t('All synchronized nodes · Longest included window (Beijing time)')
  }
  if (!result || result.status === 'waiting_samples') {
    status = t(
      'Waiting for complete balance samples. Previous weights retained.'
    )
  } else if (result.status === 'waiting_boundaries') {
    status = t('Waiting for midnight balance snapshots')
  } else if (result.status === 'waiting_logs') {
    status = t('Waiting for model log synchronization')
  } else if (result.status === 'ready') {
    status = historical
      ? t('Historical preallocation')
      : t('Daily weights updated')
    if (rolling) status = t('Rolling weights updated')
  } else if (result.status === 'balance_increased') {
    status = t(
      'Balance increased, possibly from a top-up; previous weights retained.'
    )
  } else if (result.status === 'usage_incomplete') {
    status = t('Usage records incomplete; previous weights retained.')
  } else if (result.status === 'no_external_usage') {
    status =
      historical || rolling
        ? t('No external usage in this period; previous weights retained.')
        : t('No external usage yesterday; previous weights retained.')
  } else if (result.status === 'balance_mismatch') {
    status = t(
      'Balance change does not match usage at official prices; previous weights retained.'
    )
  }
  const timeFormatter = new Intl.DateTimeFormat(locale, {
    timeZone: 'Asia/Shanghai',
    year: 'numeric',
    month: '2-digit',
    day: '2-digit',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  })
  let period = ''
  if (
    result?.started_at &&
    result.ended_at &&
    result.ended_at > result.started_at
  ) {
    period = `${timeFormatter.format(result.started_at * 1000)} → ${timeFormatter.format(result.ended_at * 1000)}`
  }
  let appliedPeriod = ''
  if (
    result?.applied_started_at &&
    result.applied_ended_at &&
    result.applied_ended_at > result.applied_started_at
  ) {
    appliedPeriod = `${timeFormatter.format(result.applied_started_at * 1000)} → ${timeFormatter.format(result.applied_ended_at * 1000)}`
  }
  const keys = props.data.key_usage?.keys ?? []
  type Account = NonNullable<NonNullable<typeof result>['accounts']>[number]
  const rollingColumns: StaticDataTableColumn<Account>[] = []
  if (rolling) {
    for (const [index, window] of (result.windows ?? []).entries()) {
      rollingColumns.push({
        id: `window-${window.hours}`,
        header: t('{{hours}}h · {{weight}}%', {
          hours: formatNumber(window.hours, locale),
          weight: formatNumber(window.weight * 100, locale),
        }),
        cell: (account) => {
          const value = account.window_shares?.[index]
          return value === undefined ? '—' : `${formatNumber(value, locale)}%`
        },
      })
    }
    rollingColumns.push({
      id: 'target',
      header: t('Current target'),
      cell: (account) =>
        account.target_share === undefined ? (
          '—'
        ) : (
          <strong>{formatNumber(account.target_share, locale)}%</strong>
        ),
    })
  }
  const formatAmount = (amount: string, currency: string) => {
    const value = Number(amount)
    if (!amount || !Number.isFinite(value)) return '—'
    if (currency === 'USD') return formatKeyUsageUSD(value, locale)
    return formatChannelBalanceAmount(value, currency, {
      locale,
      digitsLarge: 4,
      digitsSmall: 8,
      abbreviate: false,
    })
  }
  return (
    <section className='space-y-3' aria-label={title}>
      <div className='flex flex-wrap items-baseline justify-between gap-2'>
        <h3 className='text-sm font-medium'>{title}</h3>
        <p className='text-muted-foreground text-xs' role='status'>
          {status}
        </p>
      </div>
      <p className='text-muted-foreground text-xs'>
        {scope}
        {!!period && <> · {period}</>}
        {!period && !historical && !rolling && result?.day && (
          <> · {result.day}</>
        )}
      </p>
      {rolling && (
        <p className='text-muted-foreground text-xs'>
          {t(
            'Window values show estimated external shares. Headers show the weight of each available window.'
          )}
          {!!result.applied_at && (
            <>
              {' '}
              ·{' '}
              {t('Applied at {{time}}', {
                time: timeFormatter.format(result.applied_at * 1000),
              })}
            </>
          )}
        </p>
      )}
      {result?.status !== 'ready' &&
        result?.applied_source === 'history_24h' && (
          <p className='text-muted-foreground text-xs'>
            {t('Using historical preallocation (Beijing time)')}
            {!!appliedPeriod && <> · {appliedPeriod}</>}
          </p>
        )}
      {result?.status !== 'ready' &&
        result?.applied_source !== 'history_24h' &&
        result?.applied_source !== 'rolling_1h_6h_24h' &&
        result?.applied_day && (
          <p className='text-muted-foreground text-xs'>
            {t('Using weights from {{day}}', { day: result.applied_day })}
            {!!appliedPeriod && <> · {appliedPeriod}</>}
          </p>
        )}
      {!!result?.accounts?.length && (
        <TooltipProvider>
          <StaticDataTable
            data={result.accounts}
            getRowKey={(account) => account.account}
            tableProps={{ 'aria-label': title }}
            columns={[
              {
                id: 'keys',
                header: t('Shared balance keys'),
                cell: (account) => (
                  <div className='max-w-56 space-y-1 break-words'>
                    <span>
                      {account.key_identities
                        .map((identity) => {
                          const key = keys.find(
                            (item) => item.key_identity === identity
                          )
                          return key && key.key_index >= 0
                            ? t('Key #{{index}}', {
                                index: formatNumber(key.key_index + 1, locale),
                              })
                            : t('Removed key')
                        })
                        .join(' · ')}
                    </span>
                    {account.evidence === 'retained_target_share' && (
                      <p className='text-muted-foreground text-xs'>
                        {t('Original target share retained')}
                      </p>
                    )}
                  </div>
                ),
              },
              {
                id: 'balance',
                header: t('Opening → closing balance'),
                cell: (account) => (
                  <div className='space-y-1'>
                    <span>{`${formatAmount(account.start_balance, account.currency)} → ${formatAmount(account.end_balance, account.currency)}`}</span>
                    {account.evidence === 'normalized_cny_history' && (
                      <p className='text-muted-foreground text-xs'>
                        {t('Historical CNY balance')}
                      </p>
                    )}
                  </div>
                ),
              },
              {
                id: 'gateway',
                header: t('Gateway usage at official prices'),
                cell: (account) => (
                  <div className='flex flex-col items-start gap-1'>
                    <span>
                      {formatAmount(account.gateway_usage, account.currency)}
                    </span>
                    {rolling && (
                      <span className='text-muted-foreground text-xs'>
                        {t(
                          'Estimated {{estimated}} · Unknown {{unknown}} · No charge {{free}}',
                          {
                            estimated: formatNumber(
                              account.estimated_requests ?? 0,
                              locale
                            ),
                            unknown: formatNumber(
                              Math.max(
                                0,
                                (account.unconfirmed_requests ?? 0) -
                                  (account.estimated_requests ?? 0)
                              ),
                              locale
                            ),
                            free: formatNumber(
                              account.confirmed_free_requests ?? 0,
                              locale
                            ),
                          }
                        )}
                      </span>
                    )}
                    {!rolling && !!account.estimated_requests && (
                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <Button
                              type='button'
                              variant='link'
                              size='sm'
                              className='text-muted-foreground h-auto p-0 text-xs font-normal'
                            />
                          }
                        >
                          {t('Estimated: {{requests}}', {
                            requests: formatNumber(
                              account.estimated_requests,
                              locale
                            ),
                          })}
                        </TooltipTrigger>
                        <TooltipContent role='tooltip'>
                          {t(
                            'Official-price usage is estimated from the tokens and cache usage recorded in these historical requests.'
                          )}
                        </TooltipContent>
                      </Tooltip>
                    )}
                  </div>
                ),
              },
              {
                id: 'external',
                header: t('Estimated external usage'),
                cell: (account) => (
                  <div className='flex flex-col items-start gap-1'>
                    <div className='flex flex-wrap items-center gap-1.5'>
                      <span className='tabular-nums'>
                        {formatAmount(account.external_usage, account.currency)}
                      </span>
                      {account.external_usage_upper_bound && (
                        <Badge variant='secondary'>{t('Upper bound')}</Badge>
                      )}
                    </div>
                    {!!account.unconfirmed_requests && (
                      <Tooltip>
                        <TooltipTrigger
                          render={
                            <Button
                              type='button'
                              variant='link'
                              size='sm'
                              className='text-muted-foreground h-auto p-0 text-xs font-normal'
                            />
                          }
                        >
                          {t('Unconfirmed: {{requests}}', {
                            requests: formatNumber(
                              account.unconfirmed_requests,
                              locale
                            ),
                          })}
                        </TooltipTrigger>
                        <TooltipContent role='tooltip'>
                          {t(
                            'These gateway requests have unconfirmed charges. Their unknown cost remains in the external usage upper bound.'
                          )}
                        </TooltipContent>
                      </Tooltip>
                    )}
                    {account.status !== 'ready' &&
                      account.evidence !== 'retained_target_share' && (
                        <p className='text-muted-foreground text-xs'>
                          {t('Not applied')}
                        </p>
                      )}
                  </div>
                ),
              },
              ...rollingColumns,
            ]}
          />
        </TooltipProvider>
      )}
    </section>
  )
}
