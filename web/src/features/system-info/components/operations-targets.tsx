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
import { Button } from '@/components/ui/button'
import {
  Table,
  TableBody,
  TableCell,
  TableHead,
  TableHeader,
  TableRow,
} from '@/components/ui/table'
import { formatTimestampToDate } from '@/lib/format'

import { operationsLabels } from '../lib/operations-labels'
import type { OperationRun, OperationTarget } from '../operations-api'
import {
  ComponentIdentity,
  ComponentLifecycle,
  ComponentRequestCount,
} from './component-release-status'

export function OperationsTargets({
  targets,
  runs,
  selected,
  disabled,
  onSelect,
}: {
  targets: OperationTarget[]
  runs: OperationRun[]
  selected: string
  disabled: boolean
  onSelect: (targetId: string) => void
}) {
  const { t } = useTranslation()
  const labels = operationsLabels(t)
  const nodes = [...new Set(targets.map((target) => target.node_name))]
  return (
    <div className='space-y-4'>
      {nodes.map((node) => (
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
                <TableHead>{t('Current version')}</TableHead>
                <TableHead>{t('Status')}</TableHead>
                <TableHead className='text-right'>
                  {t('Active requests')}
                </TableHead>
                <TableHead>{t('Release progress')}</TableHead>
                <TableHead>{t('Last Seen')}</TableHead>
                <TableHead>
                  <span className='sr-only'>{t('Actions')}</span>
                </TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {targets
                .filter((target) => target.node_name === node)
                .map((target) => {
                  const stale =
                    target.last_seen_at === null ||
                    Date.now() / 1000 - target.last_seen_at > 90
                  const component = {
                    name: target.component,
                    lane: target.lane,
                    instance: target.active_instance ?? undefined,
                    state: target.runtime_state ?? undefined,
                    active_requests: target.active_requests ?? undefined,
                  }
                  const staticWeb = target.adapter === 'static_web'
                  let staticLabel = t('Not reported')
                  let staticVariant: StatusVariant = 'neutral'
                  if (target.blocked_reason) {
                    staticLabel = t('Current release could not be verified.')
                    staticVariant = 'warning'
                  } else if (target.last_seen_at !== null && stale) {
                    staticLabel = t('stale')
                    staticVariant = 'warning'
                  } else if (
                    target.current_version &&
                    target.active_instance &&
                    target.last_seen_at !== null
                  ) {
                    staticLabel = t('Current release verified')
                    staticVariant = 'success'
                  }
                  const run = runs.find(
                    (item) => item.target_id === target.target_id
                  )
                  let variant: StatusVariant = 'neutral'
                  if (run?.status === 'failed') {
                    variant = 'danger'
                  } else if (
                    run?.status === 'running' ||
                    run?.status === 'reconciliation_required'
                  ) {
                    variant = 'warning'
                  }
                  return (
                    <TableRow
                      key={target.target_id}
                      data-state={
                        selected === target.target_id ? 'selected' : undefined
                      }
                    >
                      <TableCell>
                        <ComponentIdentity component={component} />
                      </TableCell>
                      <TableCell className='max-w-60 font-mono text-xs break-all'>
                        {target.current_version ?? t('Not reported')}
                      </TableCell>
                      <TableCell>
                        {staticWeb ? (
                          <StatusBadge
                            label={staticLabel}
                            variant={staticVariant}
                            size='sm'
                            copyable={false}
                          />
                        ) : (
                          <ComponentLifecycle
                            component={component}
                            stale={stale}
                          />
                        )}
                      </TableCell>
                      <TableCell className='text-right tabular-nums'>
                        {staticWeb ? (
                          '—'
                        ) : (
                          <ComponentRequestCount
                            component={component}
                            stale={stale}
                          />
                        )}
                      </TableCell>
                      <TableCell>
                        {run ? (
                          <div className='space-y-1'>
                            <StatusBadge
                              size='sm'
                              copyable={false}
                              label={labels[run.status] ?? run.status}
                              variant={variant}
                            />
                            <p className='text-muted-foreground text-xs'>
                              {labels[run.phase] ?? run.phase}
                            </p>
                          </div>
                        ) : (
                          '—'
                        )}
                      </TableCell>
                      <TableCell className='text-xs whitespace-nowrap'>
                        {staticWeb && (
                          <span className='text-muted-foreground mr-1'>
                            {t('Last checked')}
                          </span>
                        )}
                        {target.last_seen_at === null
                          ? t('Not reported')
                          : formatTimestampToDate(target.last_seen_at)}
                      </TableCell>
                      <TableCell>
                        <Button
                          variant={
                            selected === target.target_id
                              ? 'secondary'
                              : 'ghost'
                          }
                          size='sm'
                          disabled={disabled}
                          aria-label={t('Manage {{component}} on {{node}}', {
                            component: [target.component, target.lane]
                              .filter(Boolean)
                              .join(' / '),
                            node,
                          })}
                          aria-pressed={selected === target.target_id}
                          onClick={() => onSelect(target.target_id)}
                        >
                          {t('Manage')}
                        </Button>
                      </TableCell>
                    </TableRow>
                  )
                })}
            </TableBody>
          </Table>
        </section>
      ))}
    </div>
  )
}
