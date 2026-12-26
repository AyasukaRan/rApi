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

import { Progress } from '@/components/ui/progress'
import { toIntlLocale } from '@/i18n/languages'
import {
  formatBytes,
  formatCompactNumber,
  formatNumber,
  formatTimestampToDate,
} from '@/lib/format'
import { cn } from '@/lib/utils'

import type { SatelliteDailyQuotaProgress, SatelliteSyncLane } from '../types'

export function SatelliteLaneProgress(props: {
  lane?: SatelliteSyncLane
  title: string
  stale: boolean
  compact?: boolean
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const lane = props.lane
  const current = Boolean(lane) && !props.stale && !lane?.error_code
  const settled = current && lane?.pending_count === 0 && !lane.active
  let status = lane ? t('Pending') : t('Not reported')
  if (props.stale) status = t('Sync report is stale.')
  else if (lane?.error_code) status = t('Sync failed')
  else if (settled) status = t('Synced')
  else if (lane?.active) status = t('Updating')
  const rate = lane?.rate_per_second
  const bytes = lane?.bytes_per_second

  return (
    <div className='min-w-0 space-y-1.5 text-xs'>
      {props.compact && (
        <div className='flex items-baseline justify-between gap-3'>
          <span className='text-muted-foreground'>{props.title}</span>
          <span
            className={cn(
              'tabular-nums',
              !current && 'text-muted-foreground',
              current &&
                (lane?.pending_count ?? 0) > 0 &&
                'text-amber-600 dark:text-amber-400'
            )}
            title={t('Pending records')}
          >
            {lane?.pending_count === undefined
              ? t('Unknown')
              : formatCompactNumber(lane.pending_count, locale, {
                  notation: 'si',
                })}
          </span>
        </div>
      )}
      <Progress
        value={settled ? 100 : null}
        aria-label={t('Sync activity: {{lane}}', { lane: props.title })}
        aria-valuetext={status}
        title={t('Live queue activity; new records can arrive at any time.')}
        className={cn(
          'gap-0',
          settled && '[&_[data-slot=progress-indicator]]:bg-emerald-500',
          !settled && '[&_[data-slot=progress-indicator]]:w-1/3',
          (!current || (!lane?.active && !settled)) &&
            '[&_[data-slot=progress-indicator]]:opacity-0',
          current &&
            lane?.active &&
            'motion-safe:[&_[data-slot=progress-indicator]]:animate-pulse'
        )}
      />
      {!props.compact && (
        <div className='flex items-baseline justify-between gap-3'>
          <span className='text-muted-foreground'>
            {t('Confirmed since start')}
          </span>
          <span className='tabular-nums'>
            {lane?.acknowledged_count === undefined
              ? t('Unknown')
              : formatCompactNumber(lane.acknowledged_count, locale, {
                  notation: 'si',
                })}
          </span>
        </div>
      )}
      <div
        className='text-muted-foreground flex flex-wrap items-baseline justify-between gap-x-3 gap-y-1 tabular-nums'
        title={
          lane?.rate_window_seconds === undefined
            ? undefined
            : t('Confirmed throughput over the last {{seconds}} seconds', {
                seconds: formatNumber(lane.rate_window_seconds, locale),
              })
        }
      >
        <span>
          {current && rate !== undefined
            ? t('{{rate}} records/s', { rate: formatNumber(rate, locale) })
            : '—'}
        </span>
        {!props.compact && (
          <span title={t('Compressed transfer')}>
            {current && bytes !== undefined
              ? `${formatBytes(bytes, locale)}/s`
              : '—'}
          </span>
        )}
      </div>
    </div>
  )
}

export function SatelliteDailyQuotaProgressView(props: {
  progress?: SatelliteDailyQuotaProgress
  stale: boolean
  staleAfterSeconds: number
  compact?: boolean
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const progress = props.progress
  if (!progress) return null
  const stale =
    props.stale ||
    Date.now() / 1000 - progress.updated_at > props.staleAfterSeconds
  const total = progress.total_count
  const processed = progress.processed_count
  const known = total !== undefined && processed !== undefined
  let value: number | null = null
  if (progress.ready) value = 100
  else if (processed !== undefined && total !== undefined && total > 0) {
    value = Math.min(100, Math.max(0, (processed / total) * 100))
  }
  let status = t('Initializing')
  if (stale) status = t('Sync report is stale.')
  else if (progress.error_code) status = t('Unavailable')
  else if (progress.ready) status = t('Ready')
  let count = t('Unknown')
  if (known && !progress.error_code) {
    count = `${formatCompactNumber(progress.processed_count, locale, { notation: 'si' })} / ${formatCompactNumber(progress.total_count, locale, { notation: 'si' })}`
  }
  if (
    props.compact &&
    progress.ready &&
    progress.remaining_count === 0 &&
    !stale &&
    !progress.error_code
  ) {
    return (
      <section
        aria-label={t('Local usage initialization')}
        className='text-muted-foreground flex justify-between gap-3 text-xs'
      >
        <span>{t('Local usage initialization')}</span>
        <span className='text-emerald-600 dark:text-emerald-400'>
          {t('Ready')}
        </span>
      </section>
    )
  }
  return (
    <section
      aria-label={t('Local usage initialization')}
      className={cn(
        'min-w-0 space-y-2 text-xs',
        !props.compact && 'rounded-lg border p-3'
      )}
    >
      <div className='flex flex-wrap items-baseline justify-between gap-2'>
        <h3 className={cn('font-medium', !props.compact && 'text-sm')}>
          {t('Local usage initialization')}
        </h3>
        <span
          className={cn(
            'text-muted-foreground',
            !stale && progress.error_code && 'text-destructive'
          )}
        >
          {status}
        </span>
      </div>
      <div className='flex justify-between gap-3 tabular-nums'>
        <span
          title={
            progress.total_count_at && known && !progress.error_code
              ? `${t('Processed / total records')} · ${t('Last updated')} ${formatTimestampToDate(progress.total_count_at)}`
              : t('Processed / total records')
          }
        >
          {count}
        </span>
        <span>
          {stale || progress.error_code || value === null
            ? '—'
            : `${formatNumber(value, locale)}%`}
        </span>
      </div>
      <Progress
        value={stale || progress.error_code ? null : value}
        aria-label={t('Local usage initialization')}
        aria-valuetext={`${status} · ${count}`}
        className={cn(
          'gap-0',
          (stale || progress.error_code) &&
            '[&_[data-slot=progress-indicator]]:opacity-0'
        )}
      />
      {!props.compact && (
        <dl className='grid grid-cols-[minmax(0,1fr)_auto] gap-x-4 gap-y-2'>
          <dt className='text-muted-foreground'>{t('Remaining records')}</dt>
          <dd className='text-right tabular-nums'>
            {progress.error_code || progress.remaining_count === undefined
              ? t('Unknown')
              : formatCompactNumber(progress.remaining_count, locale, {
                  notation: 'si',
                })}
          </dd>
          <dt className='text-muted-foreground'>
            {t('Daily usage awaiting sync')}
          </dt>
          <dd className='text-right tabular-nums'>
            {progress.error_code || progress.pending_sync_count === undefined
              ? t('Unknown')
              : formatCompactNumber(progress.pending_sync_count, locale, {
                  notation: 'si',
                })}
          </dd>
          <dt className='text-muted-foreground'>{t('Last usage snapshot')}</dt>
          <dd className='text-right tabular-nums'>
            {progress.snapshot_at
              ? formatTimestampToDate(progress.snapshot_at)
              : '—'}
          </dd>
        </dl>
      )}
    </section>
  )
}
