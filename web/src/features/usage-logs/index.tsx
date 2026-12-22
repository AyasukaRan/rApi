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
import { getRouteApi } from '@tanstack/react-router'
import { useCallback, useMemo } from 'react'
import { useTranslation } from 'react-i18next'

import { SectionPageLayout } from '@/components/layout'
import type { NavGroup } from '@/components/layout/types'
import { Tabs, TabsList, TabsTrigger } from '@/components/ui/tabs'
import { CacheStatsDialog } from '@/features/system-settings/general/channel-affinity/cache-stats-dialog'
import { useIsMobile } from '@/hooks/use-mobile'
import { useSidebarConfig } from '@/hooks/use-sidebar-config'
import { useAuthStore } from '@/stores/auth-store'

import { UserInfoDialog } from './components/dialogs/user-info-dialog'
import { LogMetricLegend } from './components/log-metric-legend'
import {
  type LogsViewScope,
  UsageLogsProvider,
  useLogsViewScope,
  useUsageLogsContext,
} from './components/usage-logs-provider'
import { UsageLogsTable } from './components/usage-logs-table'
import {
  isUsageLogsSectionId,
  USAGE_LOGS_DEFAULT_SECTION,
  type UsageLogsSectionId,
} from './section-registry'

const route = getRouteApi('/_authenticated/usage-logs/$section')
const TASK_LOG_SECTIONS = ['drawing', 'task'] as const

const SECTION_META: Record<UsageLogsSectionId, { titleKey: string }> = {
  test: { titleKey: 'Test Logs' },
  common: {
    titleKey: 'Model Logs',
  },
  drawing: {
    titleKey: 'Drawing Logs',
  },
  task: {
    titleKey: 'Task Logs',
  },
}

function UsageLogsContent() {
  const { t } = useTranslation()
  const isMobile = useIsMobile()
  const navigate = route.useNavigate()
  const params = route.useParams()
  const search = route.useSearch()
  const activeCategory: UsageLogsSectionId =
    params.section && isUsageLogsSectionId(params.section)
      ? params.section
      : USAGE_LOGS_DEFAULT_SECTION
  const {
    selectedUserId,
    userInfoDialogOpen,
    setUserInfoDialogOpen,
    affinityTarget,
    affinityDialogOpen,
    setAffinityDialogOpen,
  } = useUsageLogsContext()
  const { canManageScope, isAdminView, viewScope, setViewScope } =
    useLogsViewScope()
  const tabNavGroups = useMemo<NavGroup[]>(
    () => [
      {
        title: 'Task Logs',
        items: TASK_LOG_SECTIONS.map((section) => ({
          title: SECTION_META[section].titleKey,
          url: `/usage-logs/${section}`,
        })),
      },
    ],
    []
  )
  const filteredTabGroups = useSidebarConfig(tabNavGroups)
  const visibleSections = useMemo(
    () =>
      (filteredTabGroups[0]?.items ?? [])
        .map((item) => {
          if (!('url' in item) || typeof item.url !== 'string') return null
          return item.url.split('/').pop() ?? null
        })
        .filter((section): section is UsageLogsSectionId =>
          Boolean(section && isUsageLogsSectionId(section))
        ),
    [filteredTabGroups]
  )

  const handleSectionChange = useCallback(
    (section: string) => {
      void navigate({
        to: '/usage-logs/$section',
        params: { section: section as UsageLogsSectionId },
      })
    },
    [navigate]
  )

  const handleViewScopeChange = useCallback(
    (scope: string) => {
      if (scope === 'all' || scope === 'self') {
        setViewScope(scope as LogsViewScope)
      }
    },
    [setViewScope]
  )

  const isTest = activeCategory === 'test'
  const isModelLog = activeCategory === 'common'
  const result = search.result ?? 'all'
  const isTask = activeCategory === 'drawing' || activeCategory === 'task'
  const pageMeta = isTask ? SECTION_META.task : SECTION_META[activeCategory]
  const showTaskSwitcher = isTask && visibleSections.length > 1

  const compactModelLog = isModelLog && isMobile
  const pageActions = (
    <>
      {!isTask && (
        <LogMetricLegend isAdmin={isAdminView} compact={compactModelLog} />
      )}
      {canManageScope && !isModelLog && (
        <Tabs value={viewScope} onValueChange={handleViewScopeChange}>
          <TabsList>
            <TabsTrigger value='all'>{t('All')}</TabsTrigger>
            <TabsTrigger value='self'>{t('Only Mine')}</TabsTrigger>
          </TabsList>
        </Tabs>
      )}
      {isModelLog && (
        <Tabs
          value={result}
          onValueChange={(value) => {
            if (
              value !== 'all' &&
              value !== 'success' &&
              value !== 'limited' &&
              value !== 'failure'
            ) {
              return
            }
            void navigate({
              to: '/usage-logs/$section',
              params: { section: 'common' },
              search: (previous) => ({
                ...previous,
                result: value === 'all' ? undefined : value,
                type: undefined,
                page: 1,
              }),
              resetScroll: false,
            })
          }}
        >
          <TabsList
            aria-label={t('Request result')}
            className='max-w-full flex-wrap group-data-horizontal/tabs:h-auto'
          >
            <TabsTrigger value='all'>{t('All')}</TabsTrigger>
            <TabsTrigger value='success'>{t('Success')}</TabsTrigger>
            <TabsTrigger value='limited'>{t('Output limit')}</TabsTrigger>
            <TabsTrigger value='failure'>{t('Failed')}</TabsTrigger>
          </TabsList>
        </Tabs>
      )}
    </>
  )

  return (
    <>
      <SectionPageLayout fixedContent stackActionsOnMobile>
        {!compactModelLog && (
          <SectionPageLayout.Title>
            {t(pageMeta.titleKey)}
          </SectionPageLayout.Title>
        )}
        {!compactModelLog && (
          <SectionPageLayout.Actions className='max-sm:w-full'>
            {pageActions}
          </SectionPageLayout.Actions>
        )}
        <SectionPageLayout.Content>
          <div className='flex h-full min-h-0 flex-col gap-4'>
            {showTaskSwitcher && (
              <Tabs value={activeCategory} onValueChange={handleSectionChange}>
                <TabsList className='max-w-full flex-wrap justify-start group-data-horizontal/tabs:h-auto'>
                  {visibleSections.map((section) => (
                    <TabsTrigger key={section} value={section}>
                      {t(SECTION_META[section].titleKey)}
                    </TabsTrigger>
                  ))}
                </TabsList>
              </Tabs>
            )}
            <div className='flex min-h-0 flex-1 flex-col'>
              {compactModelLog && (
                <div
                  role='group'
                  aria-label={t(pageMeta.titleKey)}
                  className='bg-card/50 flex min-w-0 shrink-0 flex-wrap items-center gap-x-3 gap-y-1 rounded-t-lg border border-b-0 px-2 py-1'
                >
                  <h2 className='shrink-0 text-sm font-semibold'>
                    {t(pageMeta.titleKey)}
                  </h2>
                  <div className='ms-auto flex max-w-full flex-wrap items-center justify-end gap-1'>
                    {pageActions}
                  </div>
                </div>
              )}
              <div className='min-h-0 flex-1'>
                <UsageLogsTable
                  key={`${activeCategory}:${viewScope}:${isModelLog ? result : ''}`}
                  logCategory={isTest ? 'common' : activeCategory}
                />
              </div>
            </div>
          </div>
        </SectionPageLayout.Content>
      </SectionPageLayout>

      <UserInfoDialog
        userId={selectedUserId}
        open={userInfoDialogOpen}
        onOpenChange={setUserInfoDialogOpen}
      />

      <CacheStatsDialog
        open={affinityDialogOpen}
        onOpenChange={setAffinityDialogOpen}
        target={
          affinityTarget
            ? {
                rule_name: affinityTarget.rule_name || '',
                using_group:
                  affinityTarget.using_group ||
                  affinityTarget.selected_group ||
                  '',
                key_hint: affinityTarget.key_hint || '',
                key_fp: affinityTarget.key_fp || '',
              }
            : null
        }
      />
    </>
  )
}

export function UsageLogs() {
  const { section } = route.useParams()
  const source = section === 'test' ? 'test' : 'usage'
  const user = useAuthStore((state) => state.auth.user)
  return (
    <UsageLogsProvider
      key={`${section}:${user?.id}:${user?.role}`}
      source={source}
    >
      <UsageLogsContent />
    </UsageLogsProvider>
  )
}
