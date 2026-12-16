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

import { useModelAccessScope } from '@/hooks/use-model-access-scope'
import { requireServerSuccess } from '@/lib/server-error-message'

import {
  type GatewayCalendarPeriod,
  getPerfMetrics,
  getPerfMetricsSummary,
  getDashboardPerfMetricsSummary,
  perfMetricsQueryKeys,
} from './api'

const windowHours = 24
const refreshInterval = 60_000

export function usePerfMetricsSummary(options?: {
  enabled?: boolean
  poll?: boolean
  diagnostics?: boolean
  hours?: 24 | 168
  period?: GatewayCalendarPeriod
}) {
  const scope = useModelAccessScope()
  const hours = options?.hours ?? windowHours
  const period = options?.diagnostics && options.period ? options.period : hours
  return useQuery({
    queryKey: [
      ...perfMetricsQueryKeys.summaries,
      period,
      ...scope,
      ...(options?.diagnostics ? ['diagnostics'] : []),
    ],
    queryFn: async ({ signal }) =>
      requireServerSuccess(
        options?.diagnostics
          ? await getDashboardPerfMetricsSummary(period, signal)
          : await getPerfMetricsSummary(hours, undefined, signal)
      ),
    staleTime: refreshInterval,
    refetchInterval: options?.poll ? refreshInterval : false,
    enabled: options?.enabled,
    retry: false,
  })
}

export function useModelPerfMetrics(modelName: string) {
  const scope = useModelAccessScope()
  return useQuery({
    queryKey: [...perfMetricsQueryKeys.details, modelName, ...scope],
    queryFn: async ({ signal }) =>
      requireServerSuccess(
        await getPerfMetrics(modelName, windowHours, signal)
      ),
    staleTime: refreshInterval,
    refetchInterval: refreshInterval,
  })
}
