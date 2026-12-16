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
import { useQuery } from '@tanstack/react-query'
import { getRouteApi } from '@tanstack/react-router'
import { useMemo } from 'react'
import { useTranslation } from 'react-i18next'

import { Skeleton } from '@/components/ui/skeleton'
import {
  getDashboardMetricValue,
  hasDashboardFinanceValues,
} from '@/features/dashboard/lib/finance'
import { toIntlLocale } from '@/i18n/languages'
import { formatLogQuota, formatNumber } from '@/lib/format'
import { requireServerSuccess } from '@/lib/server-error-message'
import { cn } from '@/lib/utils'
import { useAuthStore } from '@/stores/auth-store'

import { getLogStats, getUserLogStats } from '../api'
import { getRelativeLogTimeRange, type LogTimePreset } from '../lib/time-range'
import { buildApiParams } from '../lib/utils'
import type { LogStatistics } from '../types'
import { useLogsViewScope, useUsageLogsContext } from './usage-logs-provider'

const route = getRouteApi('/_authenticated/usage-logs/$section')

function formatLogRate(value: number | undefined, locale?: string): string {
  if (value == null || !Number.isSafeInteger(value) || value < 0) return '—'
  return formatNumber(value, locale)
}

function LogStat(props: {
  label: string
  value: string | number
  accent: string
}) {
  return (
    <span
      role='group'
      aria-label={props.label}
      className='inline-flex items-center gap-1.5 text-xs whitespace-nowrap'
    >
      <span
        aria-hidden
        data-slot='log-stat-accent'
        className={cn('h-3 w-0.5 shrink-0 rounded-full', props.accent)}
      />
      <span className='text-muted-foreground'>{props.label}</span>
      <span className='text-foreground/85 font-mono font-semibold tabular-nums'>
        {props.value}
      </span>
    </span>
  )
}

export function CommonLogsStats({
  livePreset,
  onLiveTotal,
  streamConnected,
  liveStats,
}: {
  onLiveTotal?: (total: number) => void
  livePreset?: LogTimePreset
  streamConnected?: boolean
  liveStats?: LogStatistics
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const { isAdminView: isAdmin, logSource } = useLogsViewScope()
  const user = useAuthStore((state) => state.auth.user)
  const searchParams = route.useSearch()
  const { sensitiveVisible } = useUsageLogsContext()
  const showFinance = isAdmin && logSource === 'usage'
  const params = useMemo(() => {
    const filters = buildApiParams({
      source: logSource,
      page: 1,
      pageSize: 1,
      searchParams,
      columnFilters: [],
      isAdmin,
    })
    delete filters.p
    delete filters.page_size
    return filters
  }, [isAdmin, logSource, searchParams])

  const {
    data: stats,
    isLoading,
    isError,
  } = useQuery({
    queryKey: [
      'usage-logs-stats',
      user?.id,
      user?.role,
      isAdmin,
      logSource,
      livePreset,
      params,
    ],
    refetchInterval: livePreset && !streamConnected ? 30_000 : false,
    queryFn: async () => {
      const range = livePreset && getRelativeLogTimeRange(livePreset)
      const request = range
        ? {
            ...params,
            ...(onLiveTotal && { live_total: 1 as const }),
            start_timestamp: Math.floor(range.start.getTime() / 1000),
            end_timestamp: Math.floor(range.end.getTime() / 1000),
          }
        : params
      const result = isAdmin
        ? requireServerSuccess(await getLogStats(request))
        : requireServerSuccess(await getUserLogStats(request))

      if (range && typeof result.data?.live_total === 'number') {
        onLiveTotal?.(result.data.live_total)
      }
      return result.data ?? null
    },
  })

  const streamStats = streamConnected ? liveStats : undefined
  if (isLoading && !streamStats) {
    return (
      <div
        role='status'
        aria-label={t('Loading')}
        className='flex flex-wrap items-center gap-2'
      >
        <Skeleton className='h-7 w-[150px] rounded-md' />
        <Skeleton className='h-7 w-[100px] rounded-md' />
        <Skeleton className='h-7 w-[120px] rounded-md' />
        {logSource === 'usage' && (
          <>
            <Skeleton className='h-7 w-[120px] rounded-md' />
            <Skeleton className='h-7 w-[120px] rounded-md' />
            <Skeleton className='h-7 w-[120px] rounded-md' />
          </>
        )}
        {showFinance && (
          <>
            <Skeleton className='h-7 w-[120px] rounded-md' />
            <Skeleton className='h-7 w-[120px] rounded-md' />
          </>
        )}
      </div>
    )
  }

  const statsError = isError && !streamStats
  const currentStats = streamStats ?? (isError ? null : stats)
  const finance = currentStats?.finance
  let costValue = t('Not recorded')
  let profitValue = t('Not recorded')
  if (statsError) {
    costValue = t('Loading failed')
    profitValue = t('Loading failed')
  } else if (
    finance &&
    (hasDashboardFinanceValues(finance) ||
      (finance.recorded_count === 0 && finance.unrecorded_count === 0))
  ) {
    if (Number.isFinite(finance.cost_quota)) {
      costValue = formatLogQuota(finance.cost_quota)
    }
    if (Number.isFinite(finance.profit_quota)) {
      profitValue = formatLogQuota(finance.profit_quota)
    }
  }
  let amountValue = '—'
  if (currentStats && Number.isFinite(currentStats.quota)) {
    const amount = showFinance
      ? getDashboardMetricValue(currentStats, 'quota')
      : currentStats.quota
    if (amount != null && Number.isFinite(amount)) {
      amountValue = formatLogQuota(amount)
    }
  }

  return (
    <div
      className={cn(
        'flex min-w-0 flex-wrap items-center',
        logSource === 'test'
          ? 'gap-2 [&>[role=group]]:h-7 [&>[role=group]]:rounded-md [&>[role=group]]:border [&>[role=group]]:border-border/60 [&>[role=group]]:bg-muted/25 [&>[role=group]]:px-2.5'
          : 'gap-x-4 gap-y-1.5 py-1 [&_[data-slot=log-stat-accent]]:hidden'
      )}
    >
      {!showFinance && (
        <LogStat
          label={logSource === 'test' ? t('Estimated test cost') : t('Usage')}
          value={sensitiveVisible ? amountValue : '••••'}
          accent='bg-sky-500/70'
        />
      )}
      <LogStat
        label={t('RPM')}
        value={formatLogRate(currentStats?.rpm, locale)}
        accent='bg-rose-500/65'
      />
      <LogStat
        label={t('TPM')}
        value={formatLogRate(currentStats?.tpm, locale)}
        accent='bg-slate-400/70'
      />
      {logSource === 'usage' && (
        <>
          <LogStat
            label={t('Uncached input TPM')}
            value={formatLogRate(currentStats?.input_tpm, locale)}
            accent='bg-sky-500/70'
          />
          <LogStat
            label={t('Uncached output TPM')}
            value={formatLogRate(currentStats?.output_tpm, locale)}
            accent='bg-violet-500/70'
          />
          <LogStat
            label={t('Cache TPM')}
            value={formatLogRate(currentStats?.cache_tpm, locale)}
            accent='bg-teal-500/70'
          />
        </>
      )}
      {showFinance && (
        <>
          {finance?.free_quota != null && finance.free_quota > 0 && (
            <LogStat
              label={t('Free allowance deduction')}
              value={
                sensitiveVisible ? formatLogQuota(finance.free_quota) : '••••'
              }
              accent='bg-sky-500/70'
            />
          )}
          <LogStat
            label={t('Revenue')}
            value={sensitiveVisible ? amountValue : '••••'}
            accent='bg-emerald-500/70'
          />
          <LogStat
            label={t('Upstream cost')}
            value={sensitiveVisible ? costValue : '••••'}
            accent='bg-amber-500/70'
          />
          <LogStat
            label={t('Gross profit')}
            value={sensitiveVisible ? profitValue : '••••'}
            accent='bg-emerald-500/70'
          />
          {sensitiveVisible && finance && finance.unrecorded_count > 0 && (
            <p className='text-muted-foreground w-full text-xs'>
              {t('Cost and profit include only requests with recorded costs.')}
            </p>
          )}
        </>
      )}
    </div>
  )
}
