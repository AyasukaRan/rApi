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
import { useEffect, useState } from 'react'
import { useTranslation } from 'react-i18next'

import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import type { GatewayCalendarPeriod } from '@/features/performance-metrics/api'
import { getRelativeLogTimeRange } from '@/features/usage-logs/lib/time-range'
import { dateToUnixTimestamp } from '@/lib/time'

import { OverviewFinancialSummary } from '../models/financial-summary'
import {
  GatewayModelHotspotsPanel,
  PerformanceHealthPanel,
  ResponsePerformancePanel,
} from './performance-health-panel'

function gatewayPeriod(
  preset: GatewayCalendarPeriod['preset']
): GatewayCalendarPeriod {
  const { start, end } = getRelativeLogTimeRange(preset)
  return {
    preset,
    start_timestamp: dateToUnixTimestamp(start),
    end_timestamp: dateToUnixTimestamp(end),
  }
}

export default function GatewayDiagnostics(props: { overview?: boolean }) {
  const { t } = useTranslation()
  const [selected, setSelected] = useState(() => gatewayPeriod('today'))
  const period = props.overview ? selected : undefined
  const title = t('Gateway activity')

  useEffect(() => {
    if (!period) return
    const refresh = () => {
      if (document.hidden) return
      const next = gatewayPeriod(period.preset)
      if (
        next.start_timestamp !== period.start_timestamp ||
        next.end_timestamp - period.end_timestamp >= 60
      ) {
        setSelected(next)
      }
    }
    const midnight = new Date()
    midnight.setHours(24, 0, 0, 0)
    const timer = window.setTimeout(refresh, midnight.getTime() - Date.now())
    document.addEventListener('visibilitychange', refresh)
    return () => {
      window.clearTimeout(timer)
      document.removeEventListener('visibilitychange', refresh)
    }
  }, [period])

  return (
    <section className='space-y-2' aria-label={title}>
      {props.overview && (
        <div className='flex flex-wrap items-center justify-between gap-2'>
          <h3 className='text-sm font-semibold'>{title}</h3>
          <ToggleGroup
            size='sm'
            variant='outline'
            value={[selected.preset]}
            aria-label={t('Gateway monitoring period')}
            onValueChange={([value]) => {
              if (
                value === 'today' ||
                value === 'yesterday' ||
                value === '7d'
              ) {
                setSelected(gatewayPeriod(value))
              }
            }}
          >
            <ToggleGroupItem value='today'>{t('Today')}</ToggleGroupItem>
            <ToggleGroupItem value='yesterday'>
              {t('Yesterday')}
            </ToggleGroupItem>
            <ToggleGroupItem value='7d'>{t('Last 7 days')}</ToggleGroupItem>
          </ToggleGroup>
        </div>
      )}
      <div className='grid grid-cols-1 items-stretch gap-3 lg:grid-cols-2'>
        <PerformanceHealthPanel period={period} timelineOnly={props.overview} />
        {period && <GatewayModelHotspotsPanel period={period} />}
        <ResponsePerformancePanel period={period} />
        {period && <OverviewFinancialSummary period={period} />}
      </div>
    </section>
  )
}
