import { RefreshCw } from 'lucide-react'
import { useTranslation } from 'react-i18next'

import { Button } from '@/components/ui/button'
import { toIntlLocale } from '@/i18n/languages'
import { formatNumber, formatTimestamp } from '@/lib/format'
import { cn } from '@/lib/utils'

import type { ActivityTotals } from '../lib/policy'

type ActivitySummaryProps = {
  totals?: ActivityTotals
  asOf?: number
  stale?: boolean
  failed: boolean
  refreshing: boolean
  refresh: () => void
}

export function ActivitySummary(props: ActivitySummaryProps) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const stats = props.totals
  return (
    <div className='text-muted-foreground space-y-1 text-xs'>
      <div className='flex items-center justify-between gap-2'>
        <div
          className='flex flex-wrap items-baseline gap-x-4 gap-y-1 tabular-nums'
          role='status'
        >
          {props.failed && (
            <span className='text-destructive'>
              {t('Failed to query statistics')}
            </span>
          )}
          {!props.failed && !stats && (
            <span>{t('Preparing the last 24 hours of statistics…')}</span>
          )}
          {stats && (
            <>
              <strong className='text-foreground font-medium'>
                {t('Last 24 hours')}
              </strong>
              <span>
                {t('{{logs}} logs · {{matched}} matched requests', {
                  logs: formatNumber(stats.scanned, locale),
                  matched: formatNumber(stats.matched, locale),
                })}
              </span>
              {stats.p95_us != null && (
                <span>
                  {t('Rectification time')} P95{' '}
                  <strong className='text-foreground'>
                    {formatNumber(stats.p95_us, locale)} µs
                  </strong>
                </span>
              )}
              {stats.execution_errors != null && (
                <span
                  className={cn(
                    stats.execution_errors > 0 && 'text-destructive'
                  )}
                >
                  {t('Execution errors · {{countText}}', {
                    countText: formatNumber(stats.execution_errors, locale),
                  })}
                </span>
              )}
              {props.asOf && (
                <span>
                  {t('Counted through {{time}}', {
                    time: formatTimestamp(props.asOf),
                  })}
                </span>
              )}
              {stats.last_log_at > 0 && (
                <span>
                  {t('Latest log {{time}}', {
                    time: formatTimestamp(stats.last_log_at),
                  })}
                </span>
              )}
              {props.stale && (
                <span className='text-amber-700 dark:text-amber-400'>
                  {t('Statistics are delayed')}
                </span>
              )}
            </>
          )}
        </div>
        <Button
          type='button'
          size='icon-sm'
          variant='ghost'
          aria-label={t('Refresh statistics')}
          disabled={props.refreshing}
          onClick={props.refresh}
        >
          <RefreshCw
            aria-hidden='true'
            className={cn(props.refreshing && 'animate-spin')}
          />
        </Button>
      </div>
      {stats && (
        <p>
          {t(
            'Acceptance counts confirmed upstream decisions. Final success excludes client cancellations and output limits. Each request counts once per rule.'
          )}
        </p>
      )}
    </div>
  )
}
