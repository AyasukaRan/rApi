import { zodResolver } from '@hookform/resolvers/zod'
import { useQuery } from '@tanstack/react-query'
import { RefreshCw } from 'lucide-react'
import { useEffect, useState } from 'react'
import { useForm } from 'react-hook-form'
import { useTranslation } from 'react-i18next'

import { ConfirmDialog } from '@/components/confirm-dialog'
import { ErrorState } from '@/components/error-state'
import { SectionPageLayout } from '@/components/layout'
import { LoadingState } from '@/components/loading-state'
import { Button } from '@/components/ui/button'
import { Input } from '@/components/ui/input'
import { ToggleGroup, ToggleGroupItem } from '@/components/ui/toggle-group'
import { NodeSyncIndicator } from '@/features/system-info/components/node-sync-indicator'
import { FormNavigationGuard } from '@/features/system-settings/components/form-navigation-guard'
import { SettingsSwitchField } from '@/features/system-settings/components/settings-form-layout'
import { getPolicyConfig } from '@/features/system-settings/request-policies/api'
import { useSavePolicy } from '@/features/system-settings/request-policies/use-save-policy'
import { toIntlLocale } from '@/i18n/languages'
import { formatNumber } from '@/lib/format'
import { getServerErrorMessage } from '@/lib/server-error-message'
import { cn } from '@/lib/utils'

import { RuleTable } from './components/rule-table'
import {
  changes,
  getActivity,
  readSettings,
  settingsSchema,
  type Settings,
} from './lib/policy'
import { modeLabels, rules } from './rules'

export function RequestRectification() {
  const { t } = useTranslation()
  const query = useQuery({
    queryKey: ['request-policy'],
    queryFn: getPolicyConfig,
    select: readSettings,
    refetchOnWindowFocus: false,
    meta: { errorToast: false },
  })
  if (query.isPending) return <LoadingState />
  if (!query.data) {
    return (
      <ErrorState
        title={t('Could not load rectification rules')}
        description={
          query.error
            ? getServerErrorMessage(query.error)
            : t('This gateway version does not expose all rules.')
        }
        onRetry={() => void query.refetch()}
      />
    )
  }
  return <RectificationEditor initial={query.data} />
}

function RectificationEditor(props: { initial: Settings }) {
  const { t, i18n } = useTranslation()
  const locale = toIntlLocale(i18n.resolvedLanguage || i18n.language)
  const [filter, setFilter] = useState('all')
  const [search, setSearch] = useState('')
  const [confirm, setConfirm] = useState(false)
  const mutation = useSavePolicy()
  const activity = useQuery({
    queryKey: ['rectification-activity'],
    queryFn: ({ signal }) => getActivity(signal),
    staleTime: 30000,
    retry: false,
    meta: { errorToast: false },
  })
  const form = useForm<Settings>({
    resolver: zodResolver(settingsSchema),
    defaultValues: props.initial,
  })
  const busy = mutation.isPending
  const settings = form.watch()
  const original = props.initial
  const { dirtyFields } = form.formState
  useEffect(() => {
    form.reset(original, { keepDirtyValues: true })
  }, [form, original])
  const needle = search.trim().toLowerCase()
  const rows = rules.filter(
    (rule) =>
      (filter === 'all' || rule.protocols.some((p) => p === filter)) &&
      [t(rule.title), t(rule.description), rule.id].some((text) =>
        text.toLowerCase().includes(needle)
      )
  )
  const stats = activity.data
  const updatedRules = rules.filter(
    (r) => settings.modes[r.id] !== original.modes[r.id]
  )
  const dirty =
    Object.keys(dirtyFields).length > 0 &&
    (updatedRules.length > 0 || original.enabled !== settings.enabled)
  const submit = form.handleSubmit((next) => {
    if (!dirty || busy) return
    mutation.mutate(changes(original, next), {
      onSuccess: (data) => {
        const saved = readSettings(data)
        if (saved) form.reset(saved)
        setConfirm(false)
      },
      onError: () => setConfirm(false),
    })
  })
  return (
    <>
      <SectionPageLayout stackActionsOnMobile>
        <SectionPageLayout.Title>
          {t('Request rectification')}
        </SectionPageLayout.Title>
        <SectionPageLayout.Actions>
          <NodeSyncIndicator topics={['options']} />
          <Button
            variant='outline'
            disabled={!dirty || busy}
            onClick={() => form.reset(original)}
          >
            {t('Discard changes')}
          </Button>
          <Button
            type='submit'
            form='rectification-policy'
            disabled={!dirty || busy}
          >
            {t('Save changes')}
          </Button>
        </SectionPageLayout.Actions>
        <SectionPageLayout.Content>
          <form
            id='rectification-policy'
            className='space-y-4'
            onSubmit={(event) => {
              event.preventDefault()
              if (dirty && !busy) setConfirm(true)
            }}
          >
            <SettingsSwitchField
              className='bg-card rounded-lg border px-4 py-3'
              checked={settings.enabled}
              onCheckedChange={(checked) =>
                form.setValue('enabled', checked, { shouldDirty: true })
              }
              disabled={busy}
              label={t('DeepSeek request rectification')}
              description={
                settings.enabled
                  ? t(
                      'Only DeepSeek channels are affected. Observation records matches without changing or retrying requests.'
                    )
                  : t(
                      'Rectification is paused. Your rule settings are preserved.'
                    )
              }
            />
            <div className='flex flex-wrap items-center justify-between gap-x-3 gap-y-2'>
              <div className='flex min-w-0 flex-wrap items-center gap-2'>
                <ToggleGroup
                  className='max-w-full overflow-x-auto'
                  aria-label={t('API')}
                  variant='outline'
                  size='sm'
                  value={[filter]}
                  onValueChange={(next) => {
                    if (next[0]) setFilter(String(next[0]))
                  }}
                >
                  <ToggleGroupItem value='all'>{t('All')}</ToggleGroupItem>
                  {['Responses', 'Chat Completions', 'Messages'].map((p) => (
                    <ToggleGroupItem key={p} value={p}>
                      {p}
                    </ToggleGroupItem>
                  ))}
                </ToggleGroup>
                <Input
                  type='search'
                  aria-label={t('Search rules')}
                  placeholder={t('Search rules')}
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                  className='h-8 sm:w-48'
                />
              </div>
              <div
                className='text-muted-foreground flex flex-wrap items-center gap-x-3 gap-y-1 text-xs tabular-nums'
                role='status'
              >
                {activity.isError ? (
                  <span>{t('Failed to query statistics')}</span>
                ) : null}
                {stats && (
                  <>
                    <span>
                      {t(
                        'Matched {{matched}} of the latest {{total}} log entries in 24 hours',
                        {
                          matched: formatNumber(stats.matched, locale),
                          total: formatNumber(stats.scanned, locale),
                        }
                      )}
                    </span>
                    {stats.p95_us != null && (
                      <span>
                        {t('Rectification time')} P95{' '}
                        <strong className='text-foreground'>
                          {formatNumber(stats.p95_us, locale)} µs
                        </strong>
                      </span>
                    )}
                  </>
                )}
                <Button
                  type='button'
                  size='icon-sm'
                  variant='ghost'
                  aria-label={t('Refresh statistics')}
                  disabled={activity.isFetching}
                  onClick={() => void activity.refetch()}
                >
                  <RefreshCw
                    aria-hidden='true'
                    className={cn(activity.isFetching && 'animate-spin')}
                  />
                </Button>
              </div>
            </div>
            <RuleTable
              rows={rows}
              settings={settings}
              original={original}
              busy={busy}
              activity={stats}
              onChange={(rule, mode) =>
                form.setValue(`modes.${rule.id}`, mode, { shouldDirty: true })
              }
            />
          </form>
        </SectionPageLayout.Content>
      </SectionPageLayout>
      <FormNavigationGuard when={dirty} />
      <ConfirmDialog
        open={confirm}
        onOpenChange={(value) => {
          if (!busy) setConfirm(value)
        }}
        isLoading={busy}
        title={t('Apply rectification changes?')}
        desc={t(
          'New requests use these settings after each node syncs. Requests already in progress keep their original settings.'
        )}
        handleConfirm={() => void submit()}
        confirmText={t('Apply changes')}
      >
        <ul className='max-h-64 space-y-2 overflow-auto text-sm'>
          {original.enabled !== settings.enabled && (
            <li className='flex justify-between gap-4'>
              {t('DeepSeek request rectification')}
              <strong>{settings.enabled ? t('Enabled') : t('Disabled')}</strong>
            </li>
          )}
          {updatedRules.map((rule) => (
            <li key={rule.id} className='flex flex-wrap justify-between gap-2'>
              <span>{t(rule.title)}</span>
              <span className='text-muted-foreground'>
                {t(modeLabels[original.modes[rule.id]])} →{' '}
                <strong className='text-foreground'>
                  {t(modeLabels[settings.modes[rule.id]])}
                </strong>
              </span>
            </li>
          ))}
        </ul>
      </ConfirmDialog>
    </>
  )
}
