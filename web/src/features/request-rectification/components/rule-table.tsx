import { ChevronDown } from 'lucide-react'
import { useTranslation } from 'react-i18next'

import {
  StaticDataTable,
  type StaticDataTableColumn,
} from '@/components/data-table'
import { EmptyState } from '@/components/empty-state'
import { Badge } from '@/components/ui/badge'
import {
  Collapsible,
  CollapsibleContent,
  CollapsibleTrigger,
} from '@/components/ui/collapsible'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import { useMediaQuery } from '@/hooks/use-media-query'
import { toIntlLocale } from '@/i18n/languages'
import { formatNumber, formatTimestamp } from '@/lib/format'
import { cn } from '@/lib/utils'

import {
  ruleMode,
  type ActivityTotals,
  type Mode,
  type RuleActivity,
  type Settings,
} from '../lib/policy'
import { modeLabels, type Rule } from '../rules'

type RuleTableProps = {
  rows: Rule[]
  settings: Settings
  original: Settings
  busy: boolean
  activity?: ActivityTotals
  onChange: (rule: Rule, mode: Mode) => void
}

function RuleDescription(props: { rule: Rule; changed: boolean }) {
  const { t } = useTranslation()
  const { rule } = props
  return (
    <Collapsible className='max-w-3xl'>
      <CollapsibleTrigger className='group focus-visible:ring-ring inline-flex max-w-full items-center gap-1.5 rounded-sm text-left text-sm font-medium focus-visible:ring-2'>
        {t(rule.title)}
        <ChevronDown
          aria-hidden='true'
          className='text-muted-foreground size-3.5 shrink-0 transition-transform group-aria-expanded:rotate-180'
        />
      </CollapsibleTrigger>
      {props.changed && (
        <Badge variant='outline' className='text-primary ml-2'>
          {t('Unsaved')}
        </Badge>
      )}
      <p className='text-muted-foreground mt-1 text-xs leading-relaxed'>
        {t(rule.description)}
      </p>
      <CollapsibleContent>
        <dl className='bg-muted/50 mt-2 grid [grid-template-columns:auto_minmax(0,1fr)] gap-x-3 gap-y-1.5 rounded-md p-3 text-xs'>
          <dt className='text-muted-foreground'>{t('Before')}</dt>
          <dd>
            <code className='break-words whitespace-pre-wrap'>
              {rule.before}
            </code>
          </dd>
          <dt className='text-muted-foreground'>{t('After')}</dt>
          <dd>
            <code className='break-words whitespace-pre-wrap'>
              {rule.after}
            </code>
          </dd>
        </dl>
      </CollapsibleContent>
    </Collapsible>
  )
}

function RuleOutcome(props: {
  stats?: RuleActivity
  compact: boolean
  acceptance?: boolean
}) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const stats = props.stats
  const rate = props.acceptance ? stats?.acceptance_rate : stats?.success_rate
  const good = props.acceptance ? stats?.accepted : stats?.succeeded
  const bad = props.acceptance ? stats?.rejected : stats?.failed
  const label = props.acceptance ? t('Upstream acceptance') : t('Final success')
  // Avoid rounding a nonzero failure rate away on high-volume rules.
  let percentage = '—'
  if (rate != null) {
    percentage = `${formatNumber(rate, locale)}%`
    if (rate > 99.99 && rate < 100) {
      percentage = `>${formatNumber(99.99, locale)}%`
    }
    if (rate > 0 && rate < 0.01) percentage = `<${formatNumber(0.01, locale)}%`
  }
  return (
    <div
      className={cn(
        'flex flex-wrap items-baseline gap-x-2 gap-y-0.5 tabular-nums',
        !props.compact && 'flex-col items-end'
      )}
    >
      {props.compact && <span className='text-muted-foreground'>{label}</span>}
      {stats && rate != null && good != null && bad != null ? (
        <>
          <strong
            className={cn(
              'font-medium',
              bad > 0 && 'text-amber-700 dark:text-amber-400'
            )}
          >
            {percentage}
          </strong>
          <span className='text-muted-foreground text-xs'>
            {formatNumber(good, locale)} / {formatNumber(good + bad, locale)}
          </span>
        </>
      ) : (
        <span className='text-muted-foreground'>—</span>
      )}
      {props.acceptance && !!stats?.unconfirmed && (
        <span className='text-muted-foreground text-xs'>
          {t('{{countText}} unconfirmed', {
            countText: formatNumber(stats.unconfirmed, locale),
          })}
        </span>
      )}
      {!props.acceptance && !!stats?.limited && (
        <span className='text-info text-xs'>
          {t('{{countText}} capped', {
            countText: formatNumber(stats.limited, locale),
          })}
        </span>
      )}
      {!props.acceptance && stats && stats.canceled > 0 && (
        <span className='text-muted-foreground text-xs'>
          {t('{{countText}} canceled', {
            countText: formatNumber(stats.canceled, locale),
          })}
        </span>
      )}
    </div>
  )
}

export function RuleTable(props: RuleTableProps) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const compact = useMediaQuery('(max-width: 1279px)')
  const count = (rule: Rule, field: 'applied' | 'observed') =>
    props.activity
      ? formatNumber(props.activity.rules[rule.id]?.[field] ?? 0, locale)
      : '—'
  const execution = (rule: Rule) => {
    const stats = props.activity?.rules[rule.id]
    return (
      <div
        className={cn(
          'flex flex-wrap items-baseline gap-x-2 gap-y-0.5 tabular-nums',
          !compact && 'flex-col items-end'
        )}
      >
        {compact && (
          <span className='text-muted-foreground'>{t('Applied')}</span>
        )}
        <span>{count(rule, 'applied')}</span>
        {!!stats?.execution_failed && (
          <span className='text-destructive text-xs'>
            {t('Execution errors · {{countText}}', {
              countText: formatNumber(stats.execution_failed, locale),
            })}
          </span>
        )}
        {!!stats?.skipped && (
          <span className='text-muted-foreground text-xs'>
            {t('{{countText}} skipped', {
              countText: formatNumber(stats.skipped, locale),
            })}
          </span>
        )}
      </div>
    )
  }
  const last = (rule: Rule) => {
    const time = props.activity?.rules[rule.id]?.last_at
    return time ? formatTimestamp(time) : '—'
  }
  const modeCell = (rule: Rule) => (
    <ToggleGroup
      aria-label={t(rule.title)}
      value={[props.settings.modes[rule.id]]}
      onValueChange={(values) => {
        const next = ruleMode.safeParse(values[0])
        if (next.success) props.onChange(rule, next.data)
      }}
      disabled={props.busy || !props.settings.enabled}
      variant='outline'
      size='sm'
    >
      {ruleMode.options.map((mode) => (
        <ToggleGroupItem
          key={mode}
          value={mode}
          className={cn(
            'text-muted-foreground aria-pressed:text-foreground',
            mode === 'apply' &&
              'aria-pressed:bg-emerald-500/10 aria-pressed:text-emerald-700 dark:aria-pressed:text-emerald-400',
            mode === 'observe' &&
              'aria-pressed:bg-blue-500/10 aria-pressed:text-blue-700 dark:aria-pressed:text-blue-400'
          )}
        >
          {t(modeLabels[mode])}
        </ToggleGroupItem>
      ))}
    </ToggleGroup>
  )
  const protocols = (rule: Rule) => (
    <div className='flex flex-wrap gap-1'>
      {rule.protocols.map((name) => (
        <Badge key={name} variant='secondary' className='font-normal'>
          {name}
        </Badge>
      ))}
    </div>
  )
  const columns: StaticDataTableColumn<Rule>[] = [
    {
      id: 'rule',
      header: t('Rule'),
      cellClassName: 'whitespace-normal px-3 py-3',
      cell: (rule) => (
        <div className='space-y-2'>
          <RuleDescription
            rule={rule}
            changed={
              props.original.modes[rule.id] !== props.settings.modes[rule.id]
            }
          />
          {compact && (
            <>
              {protocols(rule)}
              <div className='text-muted-foreground flex flex-wrap gap-x-3 text-xs tabular-nums'>
                {execution(rule)}
                <span>
                  {t('Observed')} {count(rule, 'observed')}
                </span>
                <RuleOutcome
                  compact
                  acceptance
                  stats={props.activity?.rules[rule.id]}
                />
                <RuleOutcome compact stats={props.activity?.rules[rule.id]} />
                <span>
                  {t('Last match')} {last(rule)}
                </span>
              </div>
              <div className='overflow-x-auto'>{modeCell(rule)}</div>
            </>
          )}
        </div>
      ),
    },
  ]
  if (!compact) {
    columns.push(
      { id: 'protocols', header: t('API'), className: 'w-36', cell: protocols },
      {
        id: 'applied',
        header: t('Applied'),
        className: 'w-24 text-right',
        cellClassName: 'text-right whitespace-normal',
        cell: execution,
      },
      {
        id: 'accepted',
        header: t('Upstream acceptance'),
        className: 'w-32 text-right whitespace-normal',
        cellClassName: 'text-right whitespace-normal',
        cell: (rule) => (
          <RuleOutcome
            compact={false}
            acceptance
            stats={props.activity?.rules[rule.id]}
          />
        ),
      },
      {
        id: 'successRate',
        header: t('Final success'),
        className: 'w-32 text-right whitespace-normal',
        cell: (rule) => (
          <RuleOutcome compact={false} stats={props.activity?.rules[rule.id]} />
        ),
      },
      {
        id: 'observed',
        header: t('Observed'),
        className: 'w-20 text-right',
        cellClassName: 'text-right',
        cell: (rule) => count(rule, 'observed'),
      },
      {
        id: 'last',
        header: t('Last match'),
        className: 'w-36',
        cellClassName: 'text-xs text-muted-foreground',
        cell: last,
      },
      {
        id: 'mode',
        header: t('Mode'),
        className: 'w-px',
        cellClassName: 'pr-3',
        cell: modeCell,
      }
    )
  }
  return (
    <StaticDataTable
      columns={columns}
      data={props.rows}
      getRowKey={(r) => r.id}
      tableProps={{
        'aria-label': t('Rectification rules'),
        uniformCellText: false,
      }}
      headerRowClassName='bg-muted/40'
      getRowClassName={(rule) =>
        props.original.modes[rule.id] !== props.settings.modes[rule.id]
          ? 'bg-primary/5'
          : undefined
      }
      emptyContent={
        <EmptyState
          title={t('No matches')}
          bordered={false}
          className='min-h-24'
        />
      }
    />
  )
}
