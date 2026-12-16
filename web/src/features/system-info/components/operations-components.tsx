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
import { RefreshCw } from 'lucide-react'
import { useTranslation } from 'react-i18next'

import { EmptyState } from '@/components/empty-state'
import { ErrorState } from '@/components/error-state'
import { LoadingState } from '@/components/loading-state'
import { StatusBadge } from '@/components/status-badge'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardAction,
  CardContent,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { formatTimestampToDate } from '@/lib/format'
import {
  getServerErrorMessage,
  createServerError,
} from '@/lib/server-error-message'

import { getWebRelease, listSystemInstances } from '../api'
import type { SystemComponent } from '../types'
import {
  ComponentIdentity,
  ComponentLifecycle,
  ComponentRequestCount,
  WebReleaseInfo,
} from './component-release-status'

type ComponentRow = {
  component: SystemComponent
  version?: string
  lastSeen: number
  stale: boolean
  nodeSummary: boolean
}

export function OperationsComponents() {
  const { t } = useTranslation()
  const query = useQuery({
    queryKey: ['system-info', 'instances'],
    queryFn: async () => {
      const result = await listSystemInstances()
      if (!result.success || !Array.isArray(result.data)) {
        throw createServerError(result, t('We could not load instances.'))
      }
      return result.data
    },
    refetchInterval: 5_000,
    retry: false,
  })
  const webQuery = useQuery({
    queryKey: ['system-info', 'web-release'],
    queryFn: ({ signal }) => getWebRelease(signal),
    meta: { errorToast: false },
    refetchInterval: 5_000,
    retry: false,
  })
  const nodes = new Map<string, Map<string, ComponentRow>>()
  const now = Date.now() / 1000
  for (const instance of query.data ?? []) {
    const node = instance.info?.node?.name || instance.node_name
    const rows = nodes.get(node) ?? new Map<string, ComponentRow>()
    nodes.set(node, rows)
    const reports = [...(instance.info?.components ?? [])]
    const nodeSummary = !instance.info?.component && reports.length === 0
    if (instance.info?.component || reports.length === 0) {
      reports.push({
        component: instance.info?.component ?? {
          name: '—',
          instance: instance.node_name,
        },
        runtime: instance.info?.runtime ?? {},
        last_seen_at: instance.last_seen_at,
      })
    }
    for (const report of reports) {
      const key = JSON.stringify([
        report.component.name,
        report.component.lane,
        report.component.instance || instance.node_name,
      ])
      const previous = rows.get(key)
      if (previous && previous.lastSeen > report.last_seen_at) continue
      rows.set(key, {
        component: report.component,
        version: report.runtime?.version,
        lastSeen: report.last_seen_at,
        nodeSummary,
        stale:
          query.isError ||
          instance.status === 'stale' ||
          !report.last_seen_at ||
          now - report.last_seen_at > (instance.stale_after_seconds || 90),
      })
    }
  }
  return (
    <Card aria-label={t('Instances')}>
      <CardHeader>
        <CardTitle>{t('Instances')}</CardTitle>
        <CardAction>
          <Button
            variant='outline'
            size='sm'
            disabled={query.isFetching}
            onClick={() => {
              void query.refetch()
              void webQuery.refetch()
            }}
          >
            <RefreshCw className='size-3.5' aria-hidden='true' />
            {t('Refresh')}
          </Button>
        </CardAction>
      </CardHeader>
      <CardContent className='space-y-4'>
        <WebReleaseInfo
          release={webQuery.isError ? null : webQuery.data}
          loading={webQuery.isPending}
        />
        {query.isPending && <LoadingState />}
        {query.isError && (
          <ErrorState
            className='min-h-0 py-4'
            description={getServerErrorMessage(query.error)}
            onRetry={() => void query.refetch()}
          />
        )}
        {query.isSuccess && nodes.size === 0 && (
          <EmptyState
            className='min-h-0 py-4'
            title={t('No instances have reported yet.')}
          />
        )}
        {[...nodes].map(([node, rows]) => (
          <section
            key={node}
            aria-label={t('Components on {{node}}', { node })}
            className='overflow-hidden rounded-lg border'
          >
            <h3 className='bg-muted/40 border-b px-3 py-2 text-sm font-medium'>
              {node}
            </h3>
            <Table>
              <TableHeader>
                <TableRow>
                  <TableHead>{t('Component')}</TableHead>
                  <TableHead>{t('Version')}</TableHead>
                  <TableHead>{t('Status')}</TableHead>
                  <TableHead className='text-right'>
                    {t('Active requests')}
                  </TableHead>
                  <TableHead>{t('Last Seen')}</TableHead>
                </TableRow>
              </TableHeader>
              <TableBody>
                {[...rows].map(([key, row]) => (
                  <TableRow key={key}>
                    <TableCell>
                      <ComponentIdentity
                        component={
                          row.nodeSummary
                            ? { ...row.component, name: t('Node summary') }
                            : row.component
                        }
                      />
                    </TableCell>
                    <TableCell className='font-mono text-xs'>
                      {row.version || t('Not reported')}
                    </TableCell>
                    <TableCell>
                      {row.nodeSummary ? (
                        <div className='flex flex-col items-start gap-1'>
                          <StatusBadge
                            label={row.stale ? t('stale') : t('Online')}
                            variant={row.stale ? 'warning' : 'success'}
                            size='sm'
                            copyable={false}
                          />
                          <span className='text-muted-foreground text-xs'>
                            {t('Component lifecycle not reported')}
                          </span>
                        </div>
                      ) : (
                        <ComponentLifecycle
                          component={row.component}
                          stale={row.stale}
                        />
                      )}
                    </TableCell>
                    <TableCell className='text-right'>
                      <ComponentRequestCount
                        component={row.component}
                        stale={row.stale}
                      />
                    </TableCell>
                    <TableCell className='text-xs'>
                      {row.lastSeen
                        ? formatTimestampToDate(row.lastSeen)
                        : t('Not reported')}
                    </TableCell>
                  </TableRow>
                ))}
              </TableBody>
            </Table>
          </section>
        ))}
      </CardContent>
    </Card>
  )
}
