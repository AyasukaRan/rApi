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

import { StatusBadge, type StatusVariant } from '@/components/status-badge'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { toIntlLocale } from '@/i18n/languages'
import { formatNumber, formatTimestampToDate } from '@/lib/format'

import type { SystemComponent, SystemInstance, WebRelease } from '../types'

export function ComponentIdentity({
  component,
}: {
  component: SystemComponent
}) {
  return (
    <div className='font-mono text-xs'>
      <div>{[component.name, component.lane].filter(Boolean).join(' / ')}</div>
      {component.instance && (
        <span className='text-muted-foreground' title={component.instance}>
          {component.instance.slice(0, 12)}
        </span>
      )}
    </div>
  )
}

export function ComponentRequestCount(props: {
  component?: SystemComponent
  stale: boolean
}) {
  const { i18n } = useTranslation()
  const count = props.component?.active_requests
  if (
    props.stale ||
    props.component?.state === 'stopped' ||
    typeof count !== 'number' ||
    !Number.isSafeInteger(count) ||
    count < 0
  ) {
    return <>—</>
  }
  return (
    <>
      {formatNumber(
        count,
        toIntlLocale(i18n.resolvedLanguage || i18n.language)
      )}
    </>
  )
}

export function ComponentLifecycle(props: {
  component: SystemComponent
  stale: boolean
}) {
  const { t } = useTranslation()
  const process = props.component
  let label = t('Not reported')
  let variant: StatusVariant = 'neutral'
  let changedAt = process.state_changed_at
  if (process.state === 'stopped') {
    label = t('Stopped')
  } else if (props.stale) {
    label = t('stale')
    variant = 'warning'
    changedAt = undefined
  } else {
    switch (process.state) {
      case 'starting':
        label = t('Starting')
        variant = 'info'
        break
      case 'ready':
        label = t('Ready')
        variant = 'success'
        break
      case 'draining':
        label = t('Draining')
        variant = 'warning'
        break
      default:
        changedAt = undefined
    }
  }
  return (
    <div className='flex flex-col items-start gap-1'>
      <StatusBadge variant={variant} size='sm' label={label} copyable={false} />
      {typeof changedAt === 'number' && changedAt > 0 && (
        <span className='text-muted-foreground text-xs tabular-nums'>
          <span className='sr-only'>{t('State changed')} </span>
          {formatTimestampToDate(changedAt)}
        </span>
      )}
    </div>
  )
}

export function SatelliteComponents({
  instance,
}: {
  instance: SystemInstance
}) {
  const { t } = useTranslation()
  const reports = instance.info?.components ?? []
  const now = Math.floor(Date.now() / 1000)
  return (
    <Table
      aria-label={t('Components on {{node}}', {
        node: instance.info?.node?.name || instance.node_name,
      })}
    >
      <TableHeader>
        <TableRow>
          <TableHead>{t('Component')}</TableHead>
          <TableHead>{t('Version')}</TableHead>
          <TableHead>{t('Status')}</TableHead>
          <TableHead className='text-right'>{t('Active requests')}</TableHead>
          <TableHead>{t('Last Seen')}</TableHead>
        </TableRow>
      </TableHeader>
      <TableBody>
        {reports.map((report) => {
          const stale =
            instance.status === 'stale' ||
            !report.last_seen_at ||
            now - report.last_seen_at > instance.stale_after_seconds
          return (
            <TableRow
              key={JSON.stringify([
                report.component.name,
                report.component.lane,
                report.component.instance,
              ])}
            >
              <TableCell>
                <ComponentIdentity component={report.component} />
              </TableCell>
              <TableCell className='font-mono'>
                {report.runtime.version || '—'}
              </TableCell>
              <TableCell>
                <ComponentLifecycle
                  component={report.component}
                  stale={stale}
                />
              </TableCell>
              <TableCell className='text-right'>
                <ComponentRequestCount
                  component={report.component}
                  stale={stale}
                />
              </TableCell>
              <TableCell>
                {formatTimestampToDate(report.last_seen_at)}
              </TableCell>
            </TableRow>
          )
        })}
      </TableBody>
    </Table>
  )
}

export function WebReleaseInfo(props: {
  release?: WebRelease | null
  loading: boolean
}) {
  const { t } = useTranslation()
  const release = props.release
  const version = props.loading
    ? t('Loading...')
    : release?.version || t('Not reported')
  return (
    <dl
      aria-label={t('Web release for this site')}
      className='text-muted-foreground flex flex-wrap items-baseline gap-x-5 gap-y-1 px-4 pt-3 text-xs sm:px-5'
    >
      <div className='flex gap-2'>
        <dt>{t('Web release for this site')}</dt>
        <dd className='text-foreground font-mono break-all'>{version}</dd>
      </div>
      {release?.published_at && (
        <div className='flex gap-2'>
          <dt>{t('Published at')}</dt>
          <dd>{formatTimestampToDate(release.published_at)}</dd>
        </div>
      )}
      {release?.previous_version && (
        <div className='flex gap-2'>
          <dt>{t('Previous version')}</dt>
          <dd className='font-mono break-all'>{release.previous_version}</dd>
        </div>
      )}
    </dl>
  )
}
