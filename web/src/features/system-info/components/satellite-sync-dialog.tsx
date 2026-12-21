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
import { ChevronRight } from 'lucide-react'
import { useTranslation } from 'react-i18next'

import { Dialog } from '@/components/dialog'
import { Badge } from '@/components/ui/badge'
import { Button } from '@/components/ui/button'
import { Progress } from '@/components/ui/progress'
import { Spinner } from '@/components/ui/spinner'
import { toIntlLocale } from '@/i18n/languages'
import {
  formatBytes,
  formatNumber,
  formatTimestampRelative,
  formatTimestampToDate,
} from '@/lib/format'
import { cn } from '@/lib/utils'

import type {
  SatelliteSyncLane,
  SystemInstance,
  TraceInboxStage,
  TraceInboxProgress,
} from '../types'
import {
  SatelliteDailyQuotaProgressView,
  SatelliteLaneProgress,
} from './satellite-sync-progress'

function SyncLaneDetails(props: {
  title: string
  lane?: SatelliteSyncLane
  configuration?: boolean
  stale: boolean
  staleAfterSeconds: number
  traces?: boolean
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const lane = props.lane
  const stale =
    props.stale ||
    (lane?.updated_at !== undefined &&
      Date.now() / 1000 - lane.updated_at > props.staleAfterSeconds)
  let status = t('Not reported')
  let statusClass = 'text-muted-foreground'
  if (stale) {
    status = t('Sync report is stale.')
    statusClass = 'text-amber-600 dark:text-amber-400'
  } else if (lane?.error_code) {
    status = t('Sync failed')
    statusClass = 'text-destructive'
  } else if (lane?.active) {
    status = t('Updating')
  } else if ((lane?.pending_count ?? 0) > 0) {
    status = t('Pending')
    statusClass = 'text-amber-600 dark:text-amber-400'
  } else if (lane && !props.configuration && lane.pending_count === undefined) {
    status = t('Unknown')
  } else if (lane?.last_success_at) {
    status = t('Synced')
    statusClass = 'text-emerald-600 dark:text-emerald-400'
  } else if (lane) {
    status = t('Waiting')
  }
  return (
    <section
      aria-label={props.title}
      className='min-w-0 space-y-3 rounded-lg border p-3'
    >
      <div className='flex flex-wrap items-center justify-between gap-2'>
        <h3 className='text-sm font-medium'>{props.title}</h3>
        <Badge variant='outline' className={cn('gap-1.5', statusClass)}>
          {lane?.active && !stale && (
            <Spinner className='size-3' aria-hidden='true' />
          )}
          {status}
        </Badge>
      </div>
      {props.traces && (
        <p className='text-muted-foreground text-xs'>
          {t('Trace records and chunks')}
        </p>
      )}
      {!props.configuration && (
        <SatelliteLaneProgress lane={lane} title={props.title} stale={stale} />
      )}
      <dl className='grid grid-cols-[minmax(0,1fr)_auto] gap-x-4 gap-y-2 text-xs'>
        {!props.configuration && (
          <>
            <dt className='text-muted-foreground'>{t('Pending records')}</dt>
            <dd
              className={cn(
                'text-right font-mono tabular-nums',
                (lane?.pending_count ?? 0) > 0 &&
                  'text-amber-600 dark:text-amber-400'
              )}
            >
              {lane?.pending_count === undefined
                ? t('Unknown')
                : formatNumber(lane.pending_count, locale)}
            </dd>
            <dt className='text-muted-foreground'>
              {t('Oldest pending record')}
            </dt>
            <dd
              className='text-right tabular-nums'
              title={formatTimestampToDate(lane?.oldest_pending_at)}
            >
              {lane?.oldest_pending_at
                ? formatTimestampRelative(
                    lane.oldest_pending_at,
                    'seconds',
                    locale
                  )
                : '-'}
            </dd>
          </>
        )}
        {lane?.updated_at !== undefined && (
          <>
            <dt className='text-muted-foreground'>{t('Last check time')}</dt>
            <dd className='text-right tabular-nums'>
              {formatTimestampToDate(lane.updated_at)}
            </dd>
          </>
        )}
        {lane?.last_transfer_at_ms !== undefined && (
          <>
            <dt className='text-muted-foreground'>{t('Last data transfer')}</dt>
            <dd className='text-right tabular-nums'>
              {formatTimestampToDate(lane.last_transfer_at_ms, 'milliseconds')}
            </dd>
          </>
        )}
        <dt className='text-muted-foreground'>{t('Last successful sync')}</dt>
        <dd className='text-right tabular-nums'>
          {formatTimestampToDate(lane?.last_success_at)}
        </dd>
        <dt className='text-muted-foreground'>{t('Last failed sync')}</dt>
        <dd className='text-right tabular-nums'>
          {formatTimestampToDate(lane?.last_failure_at)}
        </dd>
        <dt className='text-muted-foreground'>{t('Duration')}</dt>
        <dd className='text-right font-mono tabular-nums'>
          {lane ? `${formatNumber(lane.duration_ms, locale)} ms` : '-'}
        </dd>
        {!props.configuration && (
          <>
            <dt className='text-muted-foreground'>{t('Last batch records')}</dt>
            <dd className='text-right font-mono tabular-nums'>
              {lane ? formatNumber(lane.last_ack_count, locale) : '-'}
            </dd>
          </>
        )}
        {props.configuration && (
          <>
            <dt className='text-muted-foreground'>{t('Version')}</dt>
            <dd
              className='max-w-52 truncate text-right font-mono'
              title={lane?.digest}
            >
              {lane?.digest || '-'}
            </dd>
          </>
        )}
      </dl>
      {lane?.error_code && (
        <p role='alert' className='text-destructive text-xs'>
          {lane.error_code === 'queue_unavailable'
            ? t('Sync queue unavailable')
            : t('Sync failed')}
        </p>
      )}
    </section>
  )
}

export function SatelliteSyncDialog(props: { instance: SystemInstance }) {
  const { t } = useTranslation()
  const progress = props.instance.info?.satellite_sync
  const reported = Boolean(progress?.updated_at)
  const stale =
    reported &&
    (props.instance.status !== 'online' ||
      Date.now() / 1000 - (progress?.updated_at ?? 0) >
        props.instance.stale_after_seconds)
  const failed = [progress?.config, progress?.logs, progress?.traces].some(
    (lane) => Boolean(lane?.error_code)
  )
  return (
    <div className='w-64 space-y-2 whitespace-normal'>
      <Dialog
        title={t('Sync progress')}
        description={props.instance.node_name}
        trigger={
          <Button
            variant='ghost'
            size='sm'
            className='h-6 w-full justify-between px-0 text-xs font-normal'
            aria-label={t('Sync progress')}
          >
            {!reported && (
              <span className='text-muted-foreground'>{t('Not reported')}</span>
            )}
            {reported && stale && (
              <span className='text-amber-600 dark:text-amber-400'>
                {t('Sync report is stale.')}
              </span>
            )}
            {reported && !stale && (
              <span className={cn(failed && 'text-destructive')}>
                {failed ? t('Sync failed') : t('Sync progress')}
              </span>
            )}
            <ChevronRight className='size-3.5' aria-hidden='true' />
          </Button>
        }
        contentClassName='sm:max-w-2xl'
      >
        <div className='space-y-3'>
          {!reported && (
            <p className='text-muted-foreground text-xs'>{t('Not reported')}</p>
          )}
          <SyncLaneDetails
            title={t('Configuration sync')}
            lane={progress?.config}
            configuration
            stale={stale}
            staleAfterSeconds={props.instance.stale_after_seconds}
          />
          <SyncLaneDetails
            title={t('Model Logs')}
            lane={progress?.logs}
            stale={stale}
            staleAfterSeconds={props.instance.stale_after_seconds}
          />
          <SyncLaneDetails
            title={t('Request Trace')}
            lane={progress?.traces}
            stale={stale}
            staleAfterSeconds={props.instance.stale_after_seconds}
            traces
          />
          <SatelliteDailyQuotaProgressView
            progress={progress?.daily_quota}
            stale={stale}
            staleAfterSeconds={props.instance.stale_after_seconds}
          />
        </div>
      </Dialog>
      {reported && (
        <div className='grid grid-cols-2 gap-4'>
          {(['logs', 'traces'] as const).map((kind) => (
            <SatelliteLaneProgress
              key={kind}
              title={kind === 'logs' ? t('Model Logs') : t('Request Trace')}
              lane={progress?.[kind]}
              stale={
                stale ||
                Date.now() / 1000 -
                  (progress?.[kind].updated_at ?? progress?.updated_at ?? 0) >
                  props.instance.stale_after_seconds
              }
              compact
            />
          ))}
        </div>
      )}
      <SatelliteDailyQuotaProgressView
        progress={progress?.daily_quota}
        stale={stale}
        staleAfterSeconds={props.instance.stale_after_seconds}
        compact
      />
    </div>
  )
}

const TRACE_INBOX_STALE_SECONDS = 20

function stageIsStale(stage?: TraceInboxStage) {
  return Boolean(
    stage && Date.now() / 1000 - stage.updated_at > TRACE_INBOX_STALE_SECONDS
  )
}

export function PrimaryTraceProgress({
  progress,
  nodeName,
}: {
  progress: TraceInboxProgress
  nodeName: string
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const input = progress.receive
  const output = progress.import
  const queue = output?.queue
  const stale = stageIsStale(input) || stageIsStale(output)
  const missing = !input || !output || !queue
  const failed = input?.failed || output?.failed
  const pending = queue?.batches
  const stalled = Boolean(
    queue?.batches &&
    output &&
    Date.now() / 1000 -
      Math.max(queue.oldest_at, output.last_success_at || output.started_at) >
      60
  )
  let status = t('No pending batches')
  if (stale) status = t('Sync report is stale.')
  else if (failed) status = t('Sync failed')
  else if (missing) status = t('Not reported')
  else if (stalled) status = t('No recent imports')
  else if (pending) status = t('Awaiting import')
  function throughput(stage?: TraceInboxStage) {
    if (!stage?.window_seconds || stage.failed || stageIsStale(stage)) {
      return '—'
    }
    return t('{{rate}} batches/s', {
      rate: formatNumber(stage.window_batches / stage.window_seconds, locale),
    })
  }
  const usage = queue ? (queue.bytes / queue.max_bytes) * 100 : 0
  const stages = [
    {
      kind: 'receive',
      label: t('Trace reception'),
      compact: t('Receive rate'),
      stage: input,
    },
    {
      kind: 'import',
      label: t('Trace import'),
      compact: t('Import rate'),
      stage: output,
    },
  ]
  return (
    <Dialog
      title={t('Trace import progress')}
      description={nodeName}
      contentClassName='sm:max-w-xl'
      trigger={
        <Button
          variant='ghost'
          size='sm'
          className='h-auto w-full flex-col items-stretch gap-1 px-0 text-xs font-normal whitespace-normal'
          aria-label={t('Trace import progress')}
        >
          <span className='flex items-center justify-between gap-2'>
            <span>{t('Request Trace')}</span>
            <span
              className={cn(
                'ml-auto inline-flex items-center gap-1 tabular-nums',
                stale || missing || stalled || pending
                  ? 'text-amber-600 dark:text-amber-400'
                  : 'text-emerald-600 dark:text-emerald-400',
                failed && 'text-destructive dark:text-destructive'
              )}
            >
              {pending !== undefined && pending > 0 && !stageIsStale(output) ? (
                <>
                  {t('Pending batches')} {formatNumber(pending, locale)}
                </>
              ) : (
                status
              )}
              <ChevronRight className='size-3.5' aria-hidden='true' />
            </span>
          </span>
          {(stale || missing || stalled || failed) &&
            Boolean(pending) &&
            !stageIsStale(output) && (
              <span className='text-muted-foreground text-end'>{status}</span>
            )}
          <span className='grid grid-cols-2 gap-4 text-left tabular-nums'>
            {stages.map(({ label, compact, stage }) => (
              <span key={label} className='flex min-w-0 flex-col gap-0.5'>
                <span className='text-muted-foreground'>{compact}</span>
                <span>{throughput(stage)}</span>
              </span>
            ))}
          </span>
        </Button>
      }
    >
      <div className='space-y-4 text-sm'>
        <section className='space-y-2' aria-label={t('Trace queue')}>
          <div className='flex flex-wrap items-baseline justify-between gap-2'>
            <h3 className='font-medium'>{t('Trace queue')}</h3>
            <Badge variant={failed ? 'destructive' : 'secondary'}>
              {status}
            </Badge>
          </div>
          {queue ? (
            <>
              <dl className='grid grid-cols-2 gap-x-4 gap-y-1.5 text-xs tabular-nums'>
                <dt className='text-muted-foreground'>
                  {t('Pending batches')}
                </dt>
                <dd className='text-end'>
                  {formatNumber(queue.batches, locale)}
                </dd>
                <dt className='text-muted-foreground'>
                  {t('Oldest pending batch')}
                </dt>
                <dd
                  className='text-end'
                  title={formatTimestampToDate(queue.oldest_at)}
                >
                  {formatTimestampRelative(queue.oldest_at, 'seconds', locale)}
                </dd>
                <dt className='text-muted-foreground'>{t('Queue storage')}</dt>
                <dd className='text-end'>
                  {formatBytes(queue.bytes, locale)} /{' '}
                  {formatBytes(queue.max_bytes, locale)}
                </dd>
              </dl>
              <Progress
                aria-label={t('Queue storage')}
                value={Math.min(100, usage)}
                className={cn(
                  usage >= 80 &&
                    '[&_[data-slot=progress-indicator]]:bg-amber-500'
                )}
              />
            </>
          ) : (
            <p className='text-muted-foreground text-xs'>
              {t('Sync queue unavailable')}
            </p>
          )}
        </section>
        <div className='grid gap-3 sm:grid-cols-2'>
          {stages.map(({ kind, label, stage }) => (
            <section
              key={label}
              aria-label={label}
              className='min-w-0 space-y-2 rounded-lg border p-3 text-xs'
            >
              <h3 className='text-sm font-medium'>{label}</h3>
              {!stage ? (
                <p className='text-muted-foreground'>{t('Not reported')}</p>
              ) : (
                <>
                  <div className='text-base font-medium tabular-nums'>
                    {throughput(stage)}
                  </div>
                  {stageIsStale(stage) ? (
                    <div className='text-amber-600 dark:text-amber-400'>
                      {t('Sync report is stale.')}
                    </div>
                  ) : (
                    stage.failed && (
                      <div className='text-destructive'>{t('Sync failed')}</div>
                    )
                  )}
                  <dl className='space-y-2 tabular-nums'>
                    <div>
                      <dt className='text-muted-foreground'>
                        {t('Batches since start')}
                      </dt>
                      <dd>{formatNumber(stage.batches, locale)}</dd>
                    </div>
                    {kind === 'import' && (
                      <div>
                        <dt className='text-muted-foreground'>
                          {t('Imported events')}
                        </dt>
                        <dd>
                          {formatNumber(stage.events, locale)}
                          {stage.window_seconds > 0 &&
                            !stage.failed &&
                            !stageIsStale(stage) && (
                              <span className='text-muted-foreground'>
                                {' · '}
                                {t('{{rate}} events/s', {
                                  rate: formatNumber(
                                    stage.window_events / stage.window_seconds,
                                    locale
                                  ),
                                })}
                              </span>
                            )}
                        </dd>
                      </div>
                    )}
                    <div>
                      <dt className='text-muted-foreground'>
                        {kind === 'receive'
                          ? t('Last received')
                          : t('Last successful import')}
                      </dt>
                      <dd>{formatTimestampToDate(stage.last_success_at)}</dd>
                    </div>
                    {stage.last_failure_at > 0 && (
                      <div>
                        <dt className='text-muted-foreground'>
                          {t('Last failed sync')}
                        </dt>
                        <dd>{formatTimestampToDate(stage.last_failure_at)}</dd>
                      </div>
                    )}
                    <div>
                      <dt className='text-muted-foreground'>
                        {t('Last check time')}
                      </dt>
                      <dd>{formatTimestampToDate(stage.updated_at)}</dd>
                    </div>
                  </dl>
                </>
              )}
            </section>
          ))}
        </div>
        <p className='text-muted-foreground text-xs'>
          {t(
            'Received batches are saved to disk. Imports count only after the database confirms them.'
          )}
        </p>
      </div>
    </Dialog>
  )
}
