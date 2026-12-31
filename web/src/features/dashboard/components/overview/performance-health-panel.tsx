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
import { useState } from 'react'
import { useTranslation } from 'react-i18next'
import { Bar, CartesianGrid, ComposedChart, Line, XAxis, YAxis } from 'recharts'

import { EmptyState } from '@/components/empty-state'
import { ErrorState } from '@/components/error-state'
import {
  ChartContainer,
  ChartTooltip,
  ChartTooltipContent,
} from '@/components/ui/chart'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip'
import type { GatewayCalendarPeriod } from '@/features/performance-metrics/api'
import { usePerfMetricsSummary } from '@/features/performance-metrics/hooks'
import {
  formatLatency,
  formatThroughput,
  formatUptimePct,
  getSuccessRateTextClass,
  requestHealthCounts,
} from '@/features/performance-metrics/lib/format'
import { MonitoringScope } from '@/features/performance-metrics/monitoring-scope'
import { toIntlLocale } from '@/i18n/languages'
import { formatCompactNumber, formatNumber } from '@/lib/format'
import { cn } from '@/lib/utils'

import { MonitoredModelHotspots } from '../models/monitored-model-hotspots'
import { PanelWrapper } from '../ui/panel-wrapper'

type MonitorPeriod = { hours?: 24 | 168; period?: GatewayCalendarPeriod }
type PerformanceMetric = 'latency' | 'ttft' | 'throughput' | 'concurrency'

function durationLabel(value?: number | null) {
  return value === 0 ? '0ms' : formatLatency(value ?? Number.NaN)
}

function useMonitoringDescription(props: MonitorPeriod) {
  const { t } = useTranslation()
  if (props.period?.preset === 'today') {
    return t('Monitored gateway requests · today')
  }
  if (props.period?.preset === 'yesterday') {
    return t('Monitored gateway requests · yesterday')
  }
  return props.period?.preset === '7d' || props.hours === 168
    ? t('Monitored gateway requests · last 7 days')
    : t('Monitored gateway requests · last 24 hours')
}

export function PerformanceHealthPanel(
  props: MonitorPeriod & { timelineOnly?: boolean }
) {
  return (
    <GatewayMonitorPanel
      view='health'
      timelineOnly={props.timelineOnly}
      hours={props.hours}
      period={props.period}
    />
  )
}

export function ResponsePerformancePanel(props: MonitorPeriod) {
  return (
    <GatewayMonitorPanel
      view='performance'
      hours={props.hours}
      period={props.period}
    />
  )
}

export function GatewayModelHotspotsPanel(props: MonitorPeriod) {
  const { t } = useTranslation()
  const description = useMonitoringDescription(props)
  const query = usePerfMetricsSummary({
    diagnostics: true,
    hours: props.hours,
    period: props.period,
  })
  const rows = query.data?.data.diagnostics?.models
  const title = t('Monitored model hotspots')
  return (
    <section className='min-w-0' aria-label={title} aria-busy={query.isLoading}>
      <PanelWrapper
        title={title}
        description={
          <>
            {description}
            {query.data?.data.monitoring && (
              <>
                {' '}
                · <MonitoringScope monitoring={query.data.data.monitoring} />
              </>
            )}
          </>
        }
        className='h-full rounded-xl shadow-none'
        contentClassName='px-3 py-2 sm:px-4 sm:py-2'
        loading={query.isLoading}
        empty={!query.isError && !rows}
        emptyMessage={t('Unavailable')}
      >
        {query.isError && (
          <ErrorState
            onRetry={() => void query.refetch()}
            className='min-h-44'
          />
        )}
        {!query.isError && rows && <MonitoredModelHotspots models={rows} />}
      </PanelWrapper>
    </section>
  )
}

function GatewayMonitorPanel(
  props: MonitorPeriod & {
    view: 'health' | 'performance'
    timelineOnly?: boolean
  }
) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const description = useMonitoringDescription(props)
  const query = usePerfMetricsSummary({
    diagnostics: true,
    hours: props.hours,
    period: props.period,
  })
  const [metric, setMetric] = useState<PerformanceMetric>('latency')
  const [showModels, setShowModels] = useState(false)
  const health = props.view === 'health'
  const title = health ? t('Request health') : t('Response performance')
  const result = query.data?.data
  const diagnostics = result?.diagnostics
  const hours = diagnostics?.hours ?? []
  const points = hours.map((hour) => ({
    time: hour.ts,
    ttft: hour.avg_ttft_ms ?? null,
    ...requestHealthCounts(hour),
    latency:
      hour.request_count != null && hour.request_count > 0
        ? hour.avg_latency_ms
        : null,
    p95: hour.p95_latency_ms ?? null,
    concurrency: hour.peak_concurrency ?? null,
    throughput: hour.avg_tps != null && hour.avg_tps > 0 ? hour.avg_tps : null,
  }))
  const totals = diagnostics?.total
  const counts = requestHealthCounts(totals)
  const showFetch404 = counts.fetch404 != null && counts.fetch404 > 0
  const showLimited = counts.limited != null && counts.limited > 0
  const billingBusy = totals?.billing_queue_failure_count ?? 0
  const successRate =
    totals?.request_count != null &&
    totals.request_count > 0 &&
    totals.success_count != null
      ? (100 * totals.success_count) / totals.request_count
      : Number.NaN
  const config = {
    success: { label: t('Success'), color: 'var(--color-emerald-500)' },
    failed: { label: t('Failed'), color: 'var(--color-rose-500)' },
    fetch404: { label: t('Fetch 404'), color: 'var(--color-sky-500)' },
    limited: { label: t('Rate Limited'), color: 'var(--color-amber-500)' },
    ttft: { label: t('Average TTFT'), color: 'var(--color-violet-500)' },
    latency: { label: t('Average latency'), color: 'var(--color-blue-500)' },
    throughput: { label: t('Throughput'), color: 'var(--color-emerald-500)' },
    p95: { label: t('P95 latency'), color: 'var(--chart-4)' },
    concurrency: { label: t('Peak concurrency'), color: 'var(--chart-5)' },
  }
  const perfFormat = {
    latency: durationLabel,
    ttft: durationLabel,
    throughput: formatThroughput,
    concurrency: (value: number) => formatNumber(value, locale),
  }[metric]
  const perfTitle = {
    latency: t('Hourly average and P95 latency'),
    concurrency: t('Hourly peak concurrency'),
    ttft: t('Hourly time to first token'),
    throughput: t('Hourly generation speed'),
  }[metric]
  const chartTitle = health ? t('Hourly request outcomes') : perfTitle
  const formatPerfTick = (value: number) =>
    value === 0 ? '0' : perfFormat(value)
  const unavailable = t('Unavailable')
  const kpis = health
    ? [
        {
          label: t('Requests'),
          value:
            counts.requests != null
              ? formatNumber(counts.requests, locale)
              : unavailable,
        },
        {
          label: t('Success rate'),
          value: formatUptimePct(successRate),
          tone: getSuccessRateTextClass(successRate),
        },
        {
          label: config.success.label,
          value:
            totals?.success_count != null
              ? formatNumber(totals.success_count, locale)
              : unavailable,
          dot: config.success.color,
        },
        {
          label: config.failed.label,
          value:
            counts.failed != null
              ? formatNumber(counts.failed, locale)
              : unavailable,
          dot: config.failed.color,
        },
        ...(billingBusy > 0
          ? [
              {
                label: t('Billing queue busy'),
                value: formatNumber(billingBusy, locale),
                hint: t(
                  'Included in failures. The gateway could not start billing in time and returned 429.'
                ),
              },
            ]
          : []),
        ...(showLimited
          ? [
              {
                label: config.limited.label,
                value: formatNumber(counts.limited, locale),
                dot: config.limited.color,
                hint: t(
                  'Rate and spending limits are excluded from failures and the success rate. Requests rejected before model selection appear only in the total.'
                ),
              },
            ]
          : []),
        ...(showFetch404
          ? [
              {
                label: config.fetch404.label,
                value: formatNumber(counts.fetch404, locale),
                dot: config.fetch404.color,
                hint: t(
                  'DeepSeek could not fetch the target URL. These requests are excluded from failures and the success rate.'
                ),
              },
            ]
          : []),
      ]
    : [
        {
          label: config.latency.label,
          value: durationLabel(
            totals?.request_count ? totals.avg_latency_ms : null
          ),
          dot: config.latency.color,
        },
        {
          label: config.p95.label,
          value: durationLabel(totals?.p95_latency_ms),
          dot: config.p95.color,
        },
        {
          label: config.ttft.label,
          value: durationLabel(totals?.avg_ttft_ms),
          dot: config.ttft.color,
        },
        {
          label: config.throughput.label,
          value: formatThroughput(totals?.avg_tps ?? 0),
          dot: config.throughput.color,
        },
        {
          label: config.concurrency.label,
          value:
            totals?.peak_concurrency != null
              ? formatNumber(totals.peak_concurrency, locale)
              : '—',
          dot: config.concurrency.color,
        },
      ]
  const hasSeries = health
    ? (counts.requests ?? 0) > 0
    : points.some(
        (point) =>
          point[metric] !== null || (metric === 'latency' && point.p95 !== null)
      )
  const tickTime = new Intl.DateTimeFormat(locale, {
    ...(props.hours === 168 || props.period?.preset === '7d'
      ? ({ month: 'numeric', day: 'numeric' } as const)
      : {}),
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  })
  const hoverTime = new Intl.DateTimeFormat(locale, {
    month: 'short',
    day: 'numeric',
    hour: '2-digit',
    minute: '2-digit',
    hourCycle: 'h23',
  })

  return (
    <section className='min-w-0' aria-label={title} aria-busy={query.isLoading}>
      <PanelWrapper
        title={title}
        description={
          <>
            {description}
            {result?.monitoring && (
              <>
                {' '}
                · <MonitoringScope monitoring={result.monitoring} />
              </>
            )}
          </>
        }
        className='h-full rounded-xl shadow-none'
        contentClassName='space-y-4 px-3 pb-3 sm:px-4 sm:pb-4'
        loading={query.isLoading}
        headerActions={
          !query.isError &&
          !props.timelineOnly &&
          (health ? (
            <ToggleGroup
              aria-label={title}
              size='sm'
              value={[showModels ? 'models' : 'timeline']}
              onValueChange={([value]) => {
                if (value === 'models' || value === 'timeline') {
                  setShowModels(value === 'models')
                }
              }}
            >
              <ToggleGroupItem value='timeline'>
                {t('Timeline')}
              </ToggleGroupItem>
              <ToggleGroupItem value='models'>{t('Models')}</ToggleGroupItem>
            </ToggleGroup>
          ) : (
            <ToggleGroup
              aria-label={title}
              size='sm'
              className='max-w-full flex-wrap'
              value={[metric]}
              onValueChange={([value]) => {
                if (
                  value === 'latency' ||
                  value === 'ttft' ||
                  value === 'throughput' ||
                  value === 'concurrency'
                ) {
                  setMetric(value)
                }
              }}
            >
              <ToggleGroupItem value='latency'>{t('Latency')}</ToggleGroupItem>
              <ToggleGroupItem value='ttft'>{t('First token')}</ToggleGroupItem>
              <ToggleGroupItem value='throughput'>
                {t('Throughput')}
              </ToggleGroupItem>
              <ToggleGroupItem value='concurrency'>
                {t('Concurrency')}
              </ToggleGroupItem>
            </ToggleGroup>
          ))
        }
      >
        {query.isError ? (
          <ErrorState
            onRetry={() => void query.refetch()}
            className='min-h-44'
          />
        ) : (
          <>
            <dl
              className={cn(
                'bg-muted/55 grid gap-2 rounded-lg px-3 py-2.5',
                health && !showFetch404 && !showLimited
                  ? 'grid-cols-2 sm:grid-cols-4'
                  : 'grid-cols-[repeat(auto-fit,minmax(min(100%,5.5rem),1fr))]'
              )}
            >
              {kpis.map((kpi) => (
                <div key={kpi.label} className='min-w-0'>
                  <dt className='text-muted-foreground flex items-center gap-1.5 text-xs'>
                    {kpi.dot && (
                      <span
                        aria-hidden='true'
                        className='size-2 shrink-0 rounded-sm'
                        style={{ backgroundColor: kpi.dot }}
                      />
                    )}
                    {'hint' in kpi ? (
                      <Tooltip>
                        <TooltipTrigger className='cursor-help underline decoration-dotted underline-offset-4'>
                          {kpi.label}
                        </TooltipTrigger>
                        <TooltipContent className='max-w-64'>
                          {kpi.hint}
                        </TooltipContent>
                      </Tooltip>
                    ) : (
                      kpi.label
                    )}
                  </dt>
                  <dd
                    className={cn(
                      'mt-1 text-sm font-semibold tabular-nums',
                      'tone' in kpi && kpi.tone
                    )}
                  >
                    {kpi.value}
                  </dd>
                </div>
              ))}
            </dl>
            {health &&
              showModels &&
              (diagnostics ? (
                <MonitoredModelHotspots models={diagnostics.models} />
              ) : (
                <EmptyState title={unavailable} className='min-h-44' />
              ))}
            {(!health || !showModels) &&
              (hasSeries ? (
                <figure aria-label={chartTitle}>
                  <ChartContainer
                    config={config}
                    className='aspect-auto h-44 w-full sm:h-48'
                  >
                    <ComposedChart
                      data={points}
                      title={chartTitle}
                      margin={{ top: 6, right: 8, bottom: 0, left: 0 }}
                      accessibilityLayer
                    >
                      <CartesianGrid vertical={false} strokeDasharray='3 4' />
                      <XAxis
                        dataKey='time'
                        tickFormatter={(v: number) => tickTime.format(v * 1000)}
                        minTickGap={22}
                        tickMargin={7}
                        tick={{ fill: 'var(--muted-foreground)' }}
                        tickLine={false}
                        axisLine={false}
                      />
                      <YAxis
                        width='auto'
                        tickCount={4}
                        allowDecimals={!health && metric !== 'concurrency'}
                        tick={{ fill: 'var(--muted-foreground)' }}
                        tickLine={false}
                        axisLine={false}
                        tickMargin={7}
                        tickFormatter={(v: number) =>
                          health
                            ? formatCompactNumber(v, locale)
                            : formatPerfTick(v)
                        }
                      />
                      <ChartTooltip
                        content={
                          <ChartTooltipContent
                            labelFormatter={(_, payload) =>
                              hoverTime.format(
                                Number(payload[0]?.payload.time) * 1000
                              )
                            }
                            formatter={(value, name) => (
                              <>
                                {name}
                                <span className='ml-auto pl-3 font-semibold tabular-nums'>
                                  {health
                                    ? formatNumber(Number(value), locale)
                                    : perfFormat(Number(value))}
                                </span>
                              </>
                            )}
                          />
                        }
                      />
                      {health ? (
                        <>
                          <Bar
                            dataKey='success'
                            name={config.success.label}
                            stackId='outcomes'
                            fill='var(--color-success)'
                            maxBarSize={20}
                            isAnimationActive={false}
                          />
                          <Bar
                            dataKey='failed'
                            name={config.failed.label}
                            stackId='outcomes'
                            fill='var(--color-failed)'
                            maxBarSize={20}
                            isAnimationActive={false}
                          />
                          {showLimited && (
                            <Bar
                              dataKey='limited'
                              name={config.limited.label}
                              stackId='outcomes'
                              fill='var(--color-limited)'
                              maxBarSize={20}
                              isAnimationActive={false}
                            />
                          )}
                          {showFetch404 && (
                            <Bar
                              dataKey='fetch404'
                              name={config.fetch404.label}
                              stackId='outcomes'
                              fill='var(--color-fetch404)'
                              maxBarSize={20}
                              isAnimationActive={false}
                            />
                          )}
                        </>
                      ) : (
                        <Line
                          type={
                            metric === 'concurrency' ? 'stepAfter' : 'linear'
                          }
                          dataKey={metric}
                          name={config[metric].label}
                          stroke={config[metric].color}
                          strokeWidth={2}
                          dot={{
                            r: 2,
                            strokeWidth: 0,
                            fill: config[metric].color,
                          }}
                          isAnimationActive={false}
                        />
                      )}
                      {!health && metric === 'latency' && (
                        <Line
                          type='linear'
                          dataKey='p95'
                          name={config.p95.label}
                          stroke={config.p95.color}
                          strokeWidth={2}
                          strokeDasharray='4 3'
                          dot={{ r: 2, strokeWidth: 0, fill: config.p95.color }}
                          isAnimationActive={false}
                        />
                      )}
                    </ComposedChart>
                  </ChartContainer>
                </figure>
              ) : (
                <EmptyState
                  title={diagnostics ? t('No data available') : unavailable}
                  className='min-h-44'
                />
              ))}
            {!health && (metric === 'latency' || metric === 'concurrency') && (
              <div className='text-muted-foreground flex flex-wrap gap-x-3 gap-y-1 text-xs'>
                {metric === 'latency' &&
                  totals?.latency_sample_count != null && (
                    <span>
                      {t('P95 samples: {{samples}}', {
                        samples: `${result?.monitoring?.approximate ? '≈ ' : ''}${formatNumber(
                          totals.latency_sample_count,
                          locale
                        )}`,
                      })}
                    </span>
                  )}
                {!result?.monitoring && diagnostics?.observed_from != null && (
                  <span>
                    {t('Earliest observation: {{time}}', {
                      time: hoverTime.format(diagnostics.observed_from * 1000),
                    })}
                  </span>
                )}
                {metric === 'latency' && (
                  <span>
                    {result?.monitoring?.scope === 'global'
                      ? t(
                          'P95 is estimated from the combined latency histogram of all monitored nodes.'
                        )
                      : t(
                          '95% of measured relay requests finished within the P95 time.'
                        )}
                  </span>
                )}
                {metric === 'concurrency' && (
                  <span>
                    {result?.monitoring?.scope === 'global'
                      ? t(
                          'Peak concurrency is the highest sampled total across all monitored nodes.'
                        )
                      : t(
                          'Peak concurrency is the highest number of simultaneous requests on a single gateway instance.'
                        )}
                  </span>
                )}
              </div>
            )}
          </>
        )}
      </PanelWrapper>
    </section>
  )
}
