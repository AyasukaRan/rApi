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
import { toIntlLocale } from '@/i18n/languages'
import { formatNumber, formatTimestampToDate } from '@/lib/format'

import { operationsLabels } from '../lib/operations-labels'
import type { OperationAction, OperationRun } from '../operations-api'

export function OperationsRunDetail(props: {
  run: OperationRun
  disabled: boolean
  onAction: (run: OperationRun, action: OperationAction) => void
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const labels = operationsLabels(t)
  const run = props.run
  let variant: StatusVariant = 'info'
  if (run.status === 'failed') variant = 'danger'
  if (run.status === 'reconciliation_required' || run.status === 'paused') {
    variant = 'warning'
  }
  if (run.status === 'completed' || run.status === 'rolled_back') {
    variant = 'success'
  }
  const fromVersion =
    run.direction === 'rollback' ? run.to_version : run.from_version
  const toVersion =
    run.direction === 'rollback' ? run.from_version : run.to_version

  return (
    <div
      className='space-y-4 rounded-lg border p-4'
      aria-label={t('Release operation')}
    >
      <div className='flex flex-wrap items-center justify-between gap-3'>
        <div className='min-w-0 space-y-1'>
          <p className='font-mono text-sm break-all'>
            {fromVersion ?? t('Not reported')} →{' '}
            {toVersion ?? t('Not reported')}
          </p>
          <p className='text-muted-foreground text-xs'>
            {run.node_name} / {run.component} {run.lane}
          </p>
        </div>
        <StatusBadge
          label={labels[run.status] ?? t('Unknown')}
          variant={variant}
          copyable={false}
        />
      </div>
      <dl className='grid grid-cols-2 gap-x-6 gap-y-2 text-xs sm:grid-cols-4'>
        <div>
          <dt className='text-muted-foreground'>{t('Direction')}</dt>
          <dd>{labels[run.direction]}</dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Phase')}</dt>
          <dd>{labels[run.phase] ?? t('Unknown')}</dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Pending requests')}</dt>
          <dd>
            {run.pending_requests === null
              ? t('Not reported')
              : formatNumber(run.pending_requests, locale)}
          </dd>
        </div>
        <div>
          <dt className='text-muted-foreground'>{t('Pending connections')}</dt>
          <dd>
            {run.pending_connections === null
              ? t('Not reported')
              : formatNumber(run.pending_connections, locale)}
          </dd>
        </div>
      </dl>
      {run.gate_checks.length > 0 && (
        <ul className='space-y-1 text-sm' aria-label={t('Release preflight')}>
          {run.gate_checks.map((gate) => {
            let gateVariant: StatusVariant = gate.passed ? 'success' : 'danger'
            let gateLabel = gate.passed ? t('Passed') : t('Failed')
            if (!gate.passed && gate.code === 'canary_pause_required') {
              gateVariant = 'warning'
              gateLabel = t('Pending')
            }
            return (
              <li key={gate.name} className='flex flex-wrap items-center gap-2'>
                <StatusBadge
                  variant={gateVariant}
                  label={gateLabel}
                  copyable={false}
                  size='sm'
                />
                <span>
                  {t(gate.name)} · {labels[gate.code] ?? t('Unknown')}
                </span>
              </li>
            )
          })}
        </ul>
      )}
      {run.last_error_code && (
        <p role='alert' className='text-destructive text-sm'>
          {labels[run.last_error_code] ?? t('Release execution failed.')}
        </p>
      )}
      {run.allowed_actions.length > 0 && (
        <div className='flex flex-wrap gap-2'>
          {run.allowed_actions.map((action) => (
            <Button
              key={action}
              type='button'
              variant={action === 'rollback' ? 'destructive' : 'outline'}
              disabled={props.disabled}
              onClick={() => props.onAction(run, action)}
            >
              {labels[action]}
            </Button>
          ))}
        </div>
      )}
      <div className='max-h-64 overflow-auto'>
        <Table aria-label={t('Release events')}>
          <TableHeader>
            <TableRow>
              <TableHead>{t('Time')}</TableHead>
              <TableHead>{t('Action')}</TableHead>
              <TableHead>{t('Phase')}</TableHead>
              <TableHead>{t('Actor')}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {run.events.map((event, index) => (
              <TableRow
                // oxlint-disable-next-line react/no-array-index-key -- Each run journal is append-only, so existing event positions never change.
                key={`${run.run_id}-${index}`}
              >
                <TableCell className='whitespace-nowrap'>
                  {formatTimestampToDate(event.at)}
                </TableCell>
                <TableCell>{labels[event.action] ?? t('Unknown')}</TableCell>
                <TableCell>{labels[event.phase] ?? t('Unknown')}</TableCell>
                <TableCell>
                  {event.actor_id === null
                    ? t('System')
                    : formatNumber(event.actor_id, locale)}
                </TableCell>
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
    </div>
  )
}
