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
import { ArrowRight, CircleAlert } from 'lucide-react'
import { useId, type CSSProperties } from 'react'
import { useTranslation } from 'react-i18next'

import { Button } from '@/components/ui/button'
import {
  Tooltip,
  TooltipContent,
  TooltipTrigger,
} from '@/components/ui/tooltip'
import {
  SatelliteDailyQuotaProgressView,
  SatelliteLaneProgress,
} from '@/features/system-info/components/satellite-sync-progress'
import { toIntlLocale } from '@/i18n/languages'
import {
  formatCompactNumber,
  formatNumber,
  formatTimestampToDate,
} from '@/lib/format'
import { cn } from '@/lib/utils'

import type { RequestOriginSyncPulse } from '../../hooks/use-request-origins'
import {
  createRequestOriginRoute,
  findRequestOriginTopologyPath,
} from '../../lib/request-origin-layout'
import type { RequestOriginTopology } from '../../lib/request-origin-topology'
import type {
  RequestOriginSyncKind,
  RequestOriginSyncNode,
} from '../../lib/request-origins-api'

const syncKinds = ['config', 'logs', 'traces'] as const

export function RequestOriginSyncLayer(props: {
  topology: RequestOriginTopology
  primaryNodeId: string
  pulses: RequestOriginSyncPulse[]
  scale: number
  reducedMotion: boolean
}) {
  const arrowId = useId()
  const primary = props.topology.nodes.filter(
    (node) => node.nodeId === props.primaryNodeId
  )
  if (
    !props.primaryNodeId ||
    primary.length !== 1 ||
    primary[0].kind !== 'processor'
  ) {
    return null
  }

  return (
    <g aria-hidden='true'>
      <defs>
        {syncKinds.map((kind) => (
          <marker
            key={kind}
            id={`${arrowId}-${kind}`}
            viewBox='0 0 8 8'
            refX='7'
            refY='4'
            markerWidth='5'
            markerHeight='5'
            orient='auto'
            className={`origin-map-sync-${kind}`}
          >
            <path d='M0 0 L8 4 L0 8 Z' className='origin-map-flight-arrow' />
          </marker>
        ))}
      </defs>
      {props.pulses.map((pulse) => {
        if (pulse.expires_at <= Date.now()) return null
        const peers = props.topology.nodes.filter(
          (node) => node.nodeId === pulse.node_id
        )
        if (peers.length !== 1 || peers[0].kind !== 'processor') return null
        const config = pulse.kind === 'config'
        const source = config ? primary[0] : peers[0]
        const target = config ? peers[0] : primary[0]
        const route = findRequestOriginTopologyPath(
          props.topology,
          source.id,
          target.id,
          config ? 'config_sync' : 'usage_sync'
        )
        if (!route) return null
        let path = ''
        for (let index = 1; index < route.length; index++) {
          const from = route[index - 1]
          const to = route[index]
          if (
            from.locationMode === 'logical' ||
            to.locationMode === 'logical' ||
            !from.location ||
            !to.location
          ) {
            return null
          }
          const segment = createRequestOriginRoute(
            from.location,
            to.location,
            config ? 'above' : 'below',
            pulse.kind === 'traces' ? 24 * props.scale : 0
          )
          if (!segment) continue
          path += path ? segment.slice(segment.indexOf(' Q ')) : segment
        }
        if (!path) return null
        return (
          <g
            key={pulse.pulse_id}
            data-origin-sync-pulse={pulse.pulse_id}
            data-sync-kind={pulse.kind}
            data-sync-source={source.nodeId}
            data-sync-target={target.nodeId}
            className={cn(
              'origin-map-activity',
              `origin-map-sync-${pulse.kind}`,
              props.reducedMotion && 'origin-map-activity-reduced'
            )}
            style={
              {
                '--origin-flight-duration': `${pulse.expires_at - pulse.started_at}ms`,
                '--origin-flight-delay': `${pulse.animation_delay_ms}ms`,
              } as CSSProperties
            }
          >
            <path
              d={path}
              markerEnd={`url(#${arrowId}-${pulse.kind})`}
              strokeWidth={1.4 * props.scale}
              className='origin-map-flight-route'
            />
            {!props.reducedMotion && (
              <>
                <path
                  d={path}
                  pathLength='1'
                  strokeWidth={2.2 * props.scale}
                  className='origin-map-flight-trail'
                />
                <circle
                  r={2.6 * props.scale}
                  style={{ offsetPath: `path("${path}")` }}
                  className='origin-map-flight-head'
                />
              </>
            )}
          </g>
        )
      })}
    </g>
  )
}

export function RequestOriginSyncSummary(props: {
  topology: RequestOriginTopology
  primaryNodeId: string
  nodes: RequestOriginSyncNode[]
  emittedAt: number
  status: 'live' | 'stale' | 'paused' | 'history' | 'connecting'
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  if (!props.nodes.length) return null
  const labels: Record<RequestOriginSyncKind, string> = {
    config: t('Configuration sync'),
    logs: t('Model Logs'),
    traces: t('Request Trace'),
  }
  const names = new Map(
    props.topology.nodes
      .filter((node) => node.nodeId)
      .map((node) => [node.nodeId, node.name])
  )
  const primary = names.get(props.primaryNodeId) || props.primaryNodeId
  return (
    <section
      aria-label={t('Sync progress')}
      className='flex min-w-0 flex-wrap items-center gap-x-4 gap-y-1 xl:ml-auto'
    >
      {props.nodes.map((node) => {
        const peer = names.get(node.node_id) || node.node_id
        const nodeStale =
          props.status === 'stale' ||
          props.emittedAt - node.last_seen_at > node.stale_after_seconds
        const daily = node.progress.daily_quota
        let dailyStatus = t('Initializing')
        if (props.status === 'paused') {
          dailyStatus = t('Paused')
        } else if (props.status === 'history') {
          dailyStatus = t('Historical range')
        } else if (props.status === 'connecting') {
          dailyStatus = t('Connecting')
        } else if (
          nodeStale ||
          (daily &&
            props.emittedAt - daily.updated_at > node.stale_after_seconds)
        ) {
          dailyStatus = t('Sync report is stale.')
        } else if (daily?.error_code) {
          dailyStatus = t('Unavailable')
        } else if (daily?.ready) {
          dailyStatus = t('Ready')
        }
        return (
          <div
            key={node.node_id}
            className='flex min-w-0 flex-wrap items-center gap-1'
          >
            <span
              className='text-muted-foreground max-w-28 truncate'
              title={peer}
            >
              {peer}
            </span>
            {syncKinds.map((kind) => {
              const lane = node.progress[kind]
              const stale =
                nodeStale ||
                props.emittedAt -
                  (lane.updated_at ?? node.progress.updated_at) >
                  node.stale_after_seconds
              const transferAt =
                lane.last_transfer_at_ms ??
                (kind === 'config' ? 0 : lane.last_success_at * 1000)
              const failed = Boolean(lane.error_code)
              let status = t('Waiting')
              let statusClass = 'text-muted-foreground'
              if (props.status === 'paused') {
                status = t('Paused')
              } else if (props.status === 'history') {
                status = t('Historical range')
              } else if (props.status === 'connecting') {
                status = t('Connecting')
              } else if (stale) {
                status = t('Sync report is stale.')
                statusClass = 'text-amber-600 dark:text-amber-400'
              } else if (failed) {
                status =
                  lane.error_code === 'queue_unavailable'
                    ? t('Sync queue unavailable')
                    : t('Sync failed')
                statusClass = 'text-destructive'
              } else if (lane.active) {
                status = t('Updating')
              } else if ((lane.pending_count ?? 0) > 0) {
                status = t('Pending')
                statusClass = 'text-amber-600 dark:text-amber-400'
              } else if (
                kind !== 'config' &&
                lane.pending_count === undefined
              ) {
                status = t('Unknown')
              } else if (lane.last_success_at) {
                status = t('Synced')
              }
              const source = kind === 'config' ? primary : peer
              const target = kind === 'config' ? peer : primary
              return (
                <Tooltip key={kind}>
                  <TooltipTrigger
                    render={
                      <Button
                        variant='ghost'
                        size='sm'
                        className='h-6 gap-1.5 px-1.5 text-xs font-normal'
                        aria-label={`${labels[kind]} · ${source} → ${target} · ${status}`}
                      />
                    }
                  >
                    <span
                      aria-hidden='true'
                      className={cn(
                        'origin-map-sync-swatch size-1.5 shrink-0 rounded-full',
                        `origin-map-sync-${kind}`
                      )}
                    />
                    <span>{labels[kind]}</span>
                    {kind !== 'config' && (
                      <span className='tabular-nums'>
                        {lane.pending_count === undefined
                          ? '—'
                          : formatCompactNumber(lane.pending_count, locale, {
                              notation: 'si',
                            })}
                      </span>
                    )}
                    <span className={cn('text-[10px]', statusClass)}>
                      {status}
                    </span>
                    {transferAt > 0 && (
                      <span
                        className='text-muted-foreground text-[10px] tabular-nums'
                        title={`${t('Last data transfer')}: ${formatTimestampToDate(transferAt, 'milliseconds')}`}
                      >
                        {formatTimestampToDate(
                          transferAt,
                          'milliseconds'
                        ).slice(11)}
                      </span>
                    )}
                    {(stale || failed) && (
                      <CircleAlert
                        className={cn('size-3 shrink-0', statusClass)}
                        aria-hidden='true'
                      />
                    )}
                  </TooltipTrigger>
                  <TooltipContent className='block max-w-sm space-y-2 p-3'>
                    <p className='flex items-center gap-2 font-medium'>
                      <span className='break-all'>{source}</span>
                      <ArrowRight
                        className='size-3 shrink-0'
                        aria-hidden='true'
                      />
                      <span className='break-all'>{target}</span>
                    </p>
                    <p>
                      {labels[kind]} · {status}
                    </p>
                    {kind === 'traces' && (
                      <p>{t('Trace records and chunks')}</p>
                    )}
                    {kind !== 'config' && (
                      <SatelliteLaneProgress
                        lane={lane}
                        title={labels[kind]}
                        stale={stale || props.status !== 'live'}
                      />
                    )}
                    <dl className='grid grid-cols-[minmax(0,1fr)_auto] gap-x-4 gap-y-1 tabular-nums'>
                      {kind !== 'config' && (
                        <>
                          <dt>{t('Pending records')}</dt>
                          <dd className='text-right'>
                            {lane.pending_count === undefined
                              ? t('Unknown')
                              : formatNumber(lane.pending_count, locale)}
                          </dd>
                          <dt>{t('Last batch records')}</dt>
                          <dd className='text-right'>
                            {formatNumber(lane.last_ack_count, locale)}
                          </dd>
                          <dt>{t('Oldest pending record')}</dt>
                          <dd className='text-right'>
                            {formatTimestampToDate(lane.oldest_pending_at)}
                          </dd>
                        </>
                      )}
                      {lane.updated_at !== undefined && (
                        <>
                          <dt>{t('Last check time')}</dt>
                          <dd className='text-right'>
                            {formatTimestampToDate(lane.updated_at)}
                          </dd>
                        </>
                      )}
                      {lane.last_transfer_at_ms !== undefined && (
                        <>
                          <dt>{t('Last data transfer')}</dt>
                          <dd className='text-right'>
                            {formatTimestampToDate(
                              lane.last_transfer_at_ms,
                              'milliseconds'
                            )}
                          </dd>
                        </>
                      )}
                      <dt>{t('Last successful sync')}</dt>
                      <dd className='text-right'>
                        {formatTimestampToDate(lane.last_success_at)}
                      </dd>
                    </dl>
                  </TooltipContent>
                </Tooltip>
              )
            })}
            {node.progress.daily_quota && (
              <Tooltip>
                <TooltipTrigger
                  render={
                    <Button
                      variant='ghost'
                      size='sm'
                      className='h-6 gap-1.5 px-1.5 text-xs font-normal'
                    />
                  }
                >
                  {t('Local usage initialization')}
                  <span className='text-muted-foreground text-[10px]'>
                    {dailyStatus}
                  </span>
                </TooltipTrigger>
                <TooltipContent className='block max-w-sm min-w-64 p-3'>
                  <SatelliteDailyQuotaProgressView
                    progress={node.progress.daily_quota}
                    stale={nodeStale || props.status !== 'live'}
                    staleAfterSeconds={node.stale_after_seconds}
                  />
                </TooltipContent>
              </Tooltip>
            )}
          </div>
        )
      })}
    </section>
  )
}
