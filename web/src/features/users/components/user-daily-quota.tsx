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
import { RefreshCw } from 'lucide-react'
import { useTranslation } from 'react-i18next'

import { LoadingState } from '@/components/loading-state'
import { QuotaDetailsPopover } from '@/components/quota-details-popover'
import { Button } from '@/components/ui/button'
import { Progress } from '@/components/ui/progress'
import { formatQuota } from '@/lib/format'
import { cn } from '@/lib/utils'
import type { UserDailyQuota as DailyQuotaUsage } from '@/stores/auth-store'
import { useSystemConfigStore } from '@/stores/system-config-store'

type UserDailyQuotaProps = {
  daily?: Pick<
    DailyQuotaUsage,
    'ready' | 'limit' | 'used' | 'reserved' | 'remaining'
  > | null
  loading?: boolean
  onRetry: () => void
}

export function UserDailyQuota({
  daily,
  loading,
  onRetry,
}: UserDailyQuotaProps) {
  const { t } = useTranslation()
  useSystemConfigStore((state) => state.config.currency)

  if (loading) {
    return <LoadingState inline size='sm' message={t('Loading...')} />
  }
  if (!daily?.ready) {
    return (
      <div
        className='text-muted-foreground flex items-center gap-2 text-xs'
        role='group'
        aria-label={t('Daily billing limit is unavailable')}
      >
        <span>{t('Unavailable')}</span>
        <Button
          type='button'
          variant='ghost'
          size='icon-sm'
          onClick={onRetry}
          aria-label={t('Retry')}
        >
          <RefreshCw className='size-3.5' aria-hidden='true' />
        </Button>
      </div>
    )
  }

  const limited = daily.limit > 0
  const reached = limited && daily.used >= daily.limit
  const percentage = limited
    ? Math.min(100, Math.max(0, (daily.used / daily.limit) * 100))
    : 0
  const used = formatQuota(daily.used)
  const limit = limited ? formatQuota(daily.limit) : t('Unlimited')
  let remaining = t('Unlimited')
  if (limited) {
    remaining =
      daily.remaining == null ? t('Unavailable') : formatQuota(daily.remaining)
  }
  const label = `${t('Used today')} ${used} / ${t('Daily limit')} ${limit}`
  const description = [
    daily.reserved > 0 &&
      t('Reserved for in-flight requests: {{amount}}', {
        amount: formatQuota(daily.reserved),
      }),
    t('Resets daily at 00:00 (UTC+8)'),
  ]
    .filter(Boolean)
    .join(' ')

  return (
    <QuotaDetailsPopover
      title={t('Daily billing usage')}
      triggerLabel={label}
      className='space-y-1'
      details={[
        { label: t('Used today'), value: used },
        { label: t('Daily limit'), value: limit },
        { label: t('Remaining'), value: remaining },
      ]}
      description={description}
      afterTrigger={
        limited && (
          <Progress
            value={percentage}
            aria-label={t('Daily limit usage')}
            aria-valuetext={label}
            className={cn(
              'gap-0 [&_[data-slot=progress-track]]:h-1.5',
              reached
                ? '[&_[data-slot=progress-indicator]]:bg-destructive'
                : percentage >= 80 &&
                    '[&_[data-slot=progress-indicator]]:bg-warning'
            )}
          />
        )
      }
    >
      <span className='flex min-w-0 items-baseline gap-1.5 text-sm tabular-nums'>
        <span className={cn('font-medium', reached && 'text-destructive')}>
          {used}
        </span>
        <span className='text-muted-foreground text-xs'>/ {limit}</span>
      </span>
    </QuotaDetailsPopover>
  )
}
