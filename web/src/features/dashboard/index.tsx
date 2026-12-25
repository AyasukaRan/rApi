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
import { useState, useCallback, useMemo, lazy, Suspense } from 'react'
import { useTranslation } from 'react-i18next'

import { SectionPageLayout } from '@/components/layout'
import { FadeIn } from '@/components/page-transition'
import { Button } from '@/components/ui/button'
import { Skeleton } from '@/components/ui/skeleton'
import { BillingReportState } from '@/features/dashboard/components/ui/billing-report-state'
import { toIntlLocale } from '@/i18n/languages'
import { ROLE } from '@/lib/roles'
import { requireServerSuccess } from '@/lib/server-error-message'
import { computeTimeRange } from '@/lib/time'
import { useAuthStore } from '@/stores/auth-store'

import { getUserQuotaDates } from './api'
import { DashboardMetricSelector } from './components/models/dashboard-metric-selector'
import { ModelsChartPreferences } from './components/models/models-chart-preferences'
import { ModelsFilter } from './components/models/models-filter-dialog'
import { ModelRequestShare } from './components/overview/model-request-share'
import { OverviewDashboard } from './components/overview/overview-dashboard'
import { PanelWrapper } from './components/ui/panel-wrapper'
import { DEFAULT_TIME_GRANULARITY, TRAFFIC_METRICS } from './constants'
import { summarizeUsageRows } from './hooks/use-personal-usage'
import {
  buildDefaultDashboardFilters,
  buildQueryParams,
  getDefaultDays,
  getSavedChartPreferences,
  saveChartPreferences,
} from './lib'
import { buildChartTimeDomain } from './lib/charts'
import type {
  DashboardChartPreferences,
  ModelDashboardMetric,
  DashboardFilters,
  ModelAnalyticsChartTab,
  QuotaDataItem,
} from './types'

const LazyCustomDashboardEditor = lazy(() =>
  import('./custom/editor').then((module) => ({
    default: module.CustomDashboardEditor,
  }))
)

const EMPTY_MODEL_DATA: QuotaDataItem[] = []

const LOG_STAT_CARD_FALLBACK_KEYS = [
  'count',
  'quota',
  'tokens',
  'cache-read',
  'cache-creation',
  'average-rpm',
  'average-tpm',
] as const
const LazyLogStatCards = lazy(() =>
  import('./components/models/log-stat-cards').then((m) => ({
    default: m.LogStatCards,
  }))
)

const LazyModelCharts = lazy(() =>
  import('./components/models/model-charts').then((m) => ({
    default: m.ModelCharts,
  }))
)

const LazyConsumptionDistributionChart = lazy(() =>
  import('./components/models/consumption-distribution-chart').then((m) => ({
    default: m.ConsumptionDistributionChart,
  }))
)

const LazyCallSources = lazy(() =>
  import('./components/models/call-sources').then((m) => ({
    default: m.CallSources,
  }))
)

const LazyRequestOriginMap = lazy(() =>
  import('./components/overview/request-origin-map').then((module) => ({
    default: module.RequestOriginMap,
  }))
)
const LazyUsageEfficiency = lazy(() =>
  import('./components/overview/usage-efficiency').then((m) => ({
    default: m.UsageEfficiency,
  }))
)

const LazyFlowCharts = lazy(() =>
  import('./components/flow/flow-charts').then((m) => ({
    default: m.FlowCharts,
  }))
)

function LogStatCardsFallback() {
  return (
    <div className='bg-card grid grid-cols-2 gap-px rounded-xl border sm:grid-cols-4 xl:grid-cols-7'>
      {LOG_STAT_CARD_FALLBACK_KEYS.map((key) => (
        <div key={key} className='min-w-0 space-y-2 px-3 py-3'>
          <Skeleton className='h-3 w-16' />
          <Skeleton className='h-5 w-20' />
        </div>
      ))}
    </div>
  )
}

function ModelChartsFallback() {
  return (
    <div className='overflow-hidden rounded-lg border'>
      <div className='flex items-center justify-between border-b px-4 py-3 sm:px-5'>
        <Skeleton className='h-5 w-32' />
        <Skeleton className='h-8 w-72' />
      </div>
      <div className='h-60 p-2'>
        <Skeleton className='h-full w-full' />
      </div>
    </div>
  )
}

export function Dashboard() {
  const { t, i18n } = useTranslation()
  const [custom, setCustom] = useState(false)
  const userId = useAuthStore((state) => state.auth.user?.id)
  const userRole = useAuthStore((state) => state.auth.user?.role)
  const isAdmin = Boolean(userRole && userRole >= ROLE.ADMIN)
  const showCustomDashboard = isAdmin && custom
  const showModelAnalytics = !isAdmin

  const [metric, setMetric] = useState<ModelDashboardMetric>('requests')
  const [chartPreferences, setChartPreferences] =
    useState<DashboardChartPreferences>(() => getSavedChartPreferences())
  const [analyticsTab, setAnalyticsTab] = useState<ModelAnalyticsChartTab>(
    () => chartPreferences.modelAnalyticsChart
  )
  const [modelFilters, setModelFilters] = useState<DashboardFilters>(() =>
    buildDefaultDashboardFilters(getSavedChartPreferences())
  )
  const timeGranularity =
    modelFilters.time_granularity || DEFAULT_TIME_GRANULARITY
  const modelRange = useMemo(
    () =>
      computeTimeRange(
        getDefaultDays(timeGranularity),
        modelFilters.start_timestamp,
        modelFilters.end_timestamp
      ),
    [timeGranularity, modelFilters.start_timestamp, modelFilters.end_timestamp]
  )
  const chartTimeDomain = useMemo(
    () => buildChartTimeDomain(modelRange, timeGranularity),
    [modelRange, timeGranularity]
  )
  const modelParams = buildQueryParams(modelRange, {
    time_granularity: timeGranularity,
  })
  const modelQuery = useQuery({
    queryKey: ['dashboard', 'model-analytics', userId, isAdmin, modelParams],
    enabled: !showCustomDashboard && showModelAnalytics && userId != null,
    staleTime: 60_000,
    queryFn: async () => {
      const response = requireServerSuccess(
        await getUserQuotaDates(modelParams, false)
      )
      if (response.data !== null && !Array.isArray(response.data)) {
        throw new Error('Invalid response')
      }
      return response.data ?? []
    },
  })
  const periodRows = modelQuery.data ?? EMPTY_MODEL_DATA
  const periodUsage = useMemo(
    () => chartTimeDomain && summarizeUsageRows(periodRows, chartTimeDomain),
    [periodRows, chartTimeDomain]
  )
  const modelData = periodUsage?.rows ?? periodRows
  const dataLoading = modelQuery.isPending
  const handleFilterChange = useCallback((filters: DashboardFilters) => {
    setModelFilters(filters)
  }, [])

  const handleResetFilters = useCallback(() => {
    setModelFilters(buildDefaultDashboardFilters(chartPreferences))
  }, [chartPreferences])

  const handleChartPreferencesChange = useCallback(
    (preferences: DashboardChartPreferences) => {
      setChartPreferences(preferences)
      setAnalyticsTab(preferences.modelAnalyticsChart)
      setModelFilters(buildDefaultDashboardFilters(preferences))
      saveChartPreferences(preferences)
    },
    []
  )

  const effectiveMetric = metric === 'tokens' ? metric : 'requests'
  const shareMetric =
    effectiveMetric === 'requests' || effectiveMetric === 'tokens'
      ? effectiveMetric
      : undefined
  const showRequestShare = shareMetric !== undefined && analyticsTab === 'trend'
  const rangeFormat = new Intl.DateTimeFormat(
    toIntlLocale(i18n.resolvedLanguage || i18n.language),
    {
      year: 'numeric',
      month: 'short',
      day: 'numeric',
      hour: '2-digit',
      minute: '2-digit',
    }
  )
  const modelActions = showModelAnalytics ? (
    <>
      <ModelsChartPreferences
        preferences={chartPreferences}
        onPreferencesChange={handleChartPreferencesChange}
      />
      <ModelsFilter
        preferences={chartPreferences}
        currentFilters={modelFilters}
        onFilterChange={handleFilterChange}
        onReset={handleResetFilters}
      />
    </>
  ) : null
  const modelContent = (
    <>
      <FadeIn>
        <Suspense fallback={<LogStatCardsFallback />}>
          <LazyLogStatCards
            data={modelData}
            loading={dataLoading}
            error={modelQuery.isError}
            timeRangeMinutes={
              (modelRange.end_timestamp - modelRange.start_timestamp) / 60
            }
          />
        </Suspense>
      </FadeIn>
      <div className='flex flex-wrap items-center justify-between gap-x-4 gap-y-2'>
        <DashboardMetricSelector
          value={effectiveMetric}
          onChange={setMetric}
          options={TRAFFIC_METRICS}
        />
        <div
          aria-label={t('Time range')}
          className='text-muted-foreground text-xs tabular-nums'
        >
          {rangeFormat.format(modelRange.start_timestamp * 1000)} –{' '}
          {rangeFormat.format(modelRange.end_timestamp * 1000)}
        </div>
      </div>
      <div className='grid min-w-0 grid-cols-1 items-stretch gap-3 lg:grid-cols-2'>
        {modelQuery.isError && (
          <PanelWrapper title={t('Model Call Analytics')}>
            <BillingReportState
              error={modelQuery.error}
              className='min-h-48'
              title={t('Failed to fetch usage')}
              onRetry={() => void modelQuery.refetch()}
            />
          </PanelWrapper>
        )}
        {!modelQuery.isError && (dataLoading || modelData.length === 0) && (
          <PanelWrapper
            title={t('Model Call Analytics')}
            loading={dataLoading}
            empty
          />
        )}
        {modelQuery.isSuccess && modelData.length > 0 && (
          <Suspense fallback={<ModelChartsFallback />}>
            <LazyModelCharts
              metric={effectiveMetric}
              data={modelData}
              timeDomain={chartTimeDomain}
              activeTab={analyticsTab}
              onActiveTabChange={setAnalyticsTab}
              timeGranularity={timeGranularity}
            />
          </Suspense>
        )}
        {showRequestShare && !modelQuery.isError && modelData.length > 0 && (
          <ModelRequestShare data={modelData} metric={shareMetric} />
        )}
        <Suspense fallback={<ModelChartsFallback />}>
          <LazyCallSources
            metric={effectiveMetric}
            filters={modelFilters}
            timeDomain={chartTimeDomain}
            activeTab={analyticsTab}
            onActiveTabChange={setAnalyticsTab}
          />
        </Suspense>
        {modelQuery.isSuccess && modelData.length > 0 && (
          <Suspense fallback={<ModelChartsFallback />}>
            <LazyConsumptionDistributionChart
              metric={effectiveMetric}
              data={modelData}
              timeDomain={chartTimeDomain}
              defaultChartType={chartPreferences.consumptionDistributionChart}
              timeGranularity={timeGranularity}
            />
          </Suspense>
        )}
        {modelQuery.isSuccess && periodUsage && periodUsage.rows.length > 0 && (
          <Suspense fallback={<ModelChartsFallback />}>
            <LazyUsageEfficiency
              data={periodUsage}
              granularity={timeGranularity}
            />
          </Suspense>
        )}
      </div>
      <Suspense fallback={<ModelChartsFallback />}>
        <LazyRequestOriginMap params={modelParams} />
      </Suspense>
    </>
  )

  if (showCustomDashboard && userId != null) {
    return (
      <SectionPageLayout className='dashboard-workbench'>
        <SectionPageLayout.Title>{t('My dashboards')}</SectionPageLayout.Title>
        <SectionPageLayout.Content>
          <Suspense fallback={<ModelChartsFallback />}>
            <LazyCustomDashboardEditor
              userId={userId}
              isAdmin={isAdmin}
              onExit={() => setCustom(false)}
            />
          </Suspense>
        </SectionPageLayout.Content>
      </SectionPageLayout>
    )
  }

  return (
    <OverviewDashboard
      actions={
        isAdmin && (
          <Button variant='outline' size='sm' onClick={() => setCustom(true)}>
            {t('My dashboards')}
          </Button>
        )
      }
      analytics={
        !isAdmin && (
          <div className='space-y-3 sm:space-y-4'>
            <div className='flex flex-wrap items-center justify-end gap-1.5 sm:gap-2'>
              {modelActions}
            </div>
            {modelContent}
            <PanelWrapper title={t('Flow')}>
              <Suspense fallback={<ModelChartsFallback />}>
                <LazyFlowCharts filters={modelFilters} />
              </Suspense>
            </PanelWrapper>
          </div>
        )
      }
    />
  )
}
