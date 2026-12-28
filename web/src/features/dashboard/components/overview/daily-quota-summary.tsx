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
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { useTranslation } from 'react-i18next'

import { ErrorState } from '@/components/error-state'
import { LoadingState } from '@/components/loading-state'
import { Progress, ProgressValue } from '@/components/ui/progress'
import { setSelfMinuteBilling } from '@/features/dashboard/api'
import { SettingsSwitchField } from '@/features/system-settings/components/settings-form-layout'
import { getSelf } from '@/lib/api'
import { formatQuota } from '@/lib/format'
import { requireServerSuccess } from '@/lib/server-error-message'
import { cn } from '@/lib/utils'
import { useAuthStore, type AuthUser } from '@/stores/auth-store'
import { useSystemConfigStore } from '@/stores/system-config-store'

export function DailyQuotaSummary() {
  const { t } = useTranslation()
  const userId = useAuthStore((state) => state.auth.user?.id)
  const client = useQueryClient()
  const queryKey = ['dashboard', 'self', userId] as const
  useSystemConfigStore((state) => state.config.currency)
  const dailyQuery = useQuery({
    queryKey,
    queryFn: async () => {
      const response = requireServerSuccess(await getSelf())
      const user: AuthUser | undefined = response.data
      if (!user?.daily_quota || user.id !== userId) return null
      return {
        ...user.daily_quota,
        dynamic: user.minute_billing_dynamic,
      }
    },
    enabled: userId != null,
    staleTime: 30 * 1000,
    refetchInterval: 60 * 1000,
    refetchIntervalInBackground: false,
    gcTime: 0,
    placeholderData: undefined,
  })
  const daily = dailyQuery.data
  const pacing = useMutation({
    mutationKey: [...queryKey, 'minute-billing'],
    mutationFn: setSelfMinuteBilling,
    retry: false,
    onSuccess: (dynamic) => {
      client.setQueryData<typeof daily>(queryKey, (current) =>
        current && current.limit > 0 ? { ...current, dynamic } : current
      )
    },
    // A failed save can mean the administrator removed the daily budget.
    onSettled: () => client.invalidateQueries({ queryKey, exact: true }),
  })
  const limited = daily != null && daily.limit > 0
  const progress = limited
    ? Math.min(100, Math.max(0, (daily.used / daily.limit) * 100))
    : 0
  const limitReached = limited && daily.used >= daily.limit
  let remainingDisplay = t('Unlimited')
  if (limited) {
    remainingDisplay =
      daily.remaining == null ? t('Unavailable') : formatQuota(daily.remaining)
  }

  return (
    <div
      role='group'
      aria-label={t('Daily billing usage')}
      aria-busy={dailyQuery.isLoading}
      className='bg-card mt-3 rounded-xl border p-3 sm:px-4'
    >
      <div className='flex flex-wrap items-baseline justify-between gap-2'>
        <h4 className='text-sm font-semibold'>{t('Daily billing usage')}</h4>
        <span className='text-muted-foreground text-xs'>
          {t('Resets daily at 00:00 (UTC+8)')}
        </span>
      </div>
      {dailyQuery.isLoading && <LoadingState size='sm' className='min-h-20' />}
      {!dailyQuery.isLoading && (dailyQuery.isError || !daily?.ready) && (
        <ErrorState
          title={t('Daily billing limit is unavailable')}
          className='min-h-20'
          onRetry={() => void dailyQuery.refetch()}
        />
      )}
      {!dailyQuery.isLoading && !dailyQuery.isError && daily?.ready && (
        <>
          <dl className='mt-3 grid gap-3 sm:grid-cols-[minmax(0,1fr)_auto]'>
            <div className='min-w-0'>
              <dt className='text-muted-foreground text-xs'>
                {t('Billed today / Daily limit')}
              </dt>
              <dd className='mt-1 flex flex-wrap items-baseline gap-x-2 gap-y-1 break-all tabular-nums'>
                <span className='text-xl font-semibold'>
                  {formatQuota(daily.used)}
                </span>
                <span className='text-muted-foreground' aria-hidden='true'>
                  /
                </span>
                <span className='text-muted-foreground text-base font-medium'>
                  {limited ? formatQuota(daily.limit) : t('Unlimited')}
                </span>
              </dd>
            </div>
            <div className='min-w-0 sm:text-right'>
              <dt className='text-muted-foreground text-xs'>
                {t('Remaining')}
              </dt>
              <dd
                className={cn(
                  'mt-1 text-xl font-semibold break-all tabular-nums',
                  limitReached && 'text-destructive'
                )}
              >
                {remainingDisplay}
              </dd>
            </div>
          </dl>
          {limited && (
            <Progress
              value={progress}
              aria-label={t('Daily limit usage')}
              aria-valuetext={`${t('Used today')} ${formatQuota(daily.used)} / ${t('Daily limit')} ${formatQuota(daily.limit)}`}
              className={cn(
                'mt-3 gap-1.5 [&_[data-slot=progress-track]]:h-2',
                limitReached
                  ? '[&_[data-slot=progress-indicator]]:bg-destructive'
                  : progress >= 80 &&
                      '[&_[data-slot=progress-indicator]]:bg-warning'
              )}
            >
              <span
                className={cn(
                  'text-xs',
                  limitReached ? 'text-destructive' : 'text-muted-foreground'
                )}
              >
                {limitReached
                  ? t('Daily billing limit reached')
                  : t('Daily limit usage')}
              </span>
              <ProgressValue className='text-xs' />
            </Progress>
          )}
          {daily.reserved > 0 && (
            <p className='text-muted-foreground mt-2 text-xs'>
              {t('Reserved for in-flight requests: {{amount}}', {
                amount: formatQuota(daily.reserved),
              })}
            </p>
          )}
          {limited && typeof daily.dynamic === 'boolean' && (
            <SettingsSwitchField
              className='mt-2 border-t pb-0'
              label={t('Adjust the minute limit automatically')}
              description={t(
                'Pace spending against your remaining daily budget. The fixed minute limit is paused while this is on and restored when you turn it off.'
              )}
              checked={daily.dynamic}
              disabled={pacing.isPending}
              onCheckedChange={(checked) => pacing.mutate(checked)}
            />
          )}
        </>
      )}
    </div>
  )
}
