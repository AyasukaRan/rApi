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
import { useMutation, useQuery, useQueryClient } from '@tanstack/react-query'
import { RefreshCw } from 'lucide-react'
import { nanoid } from 'nanoid'
import { useId, useState } from 'react'
import { useTranslation } from 'react-i18next'

import { ConfirmDialog } from '@/components/confirm-dialog'
import { EmptyState } from '@/components/empty-state'
import { ErrorState } from '@/components/error-state'
import { LoadingState } from '@/components/loading-state'
import { Button } from '@/components/ui/button'
import {
  Card,
  CardAction,
  CardContent,
  CardDescription,
  CardHeader,
  CardTitle,
} from '@/components/ui/card'
import { Field, FieldLabel } from '@/components/ui/field'
import { NativeSelect, NativeSelectOption } from '@/components/ui/native-select'
import {
  SecureVerificationDialog,
  useSecureVerification,
} from '@/features/auth/secure-verification'
import { getServerErrorMessage } from '@/lib/server-error-message'

import { operationsLabels } from '../lib/operations-labels'
import {
  actOnOperationRun,
  createOperationRun,
  getOperationReleases,
  getOperationRuns,
  getOperationTargets,
  type OperationAction,
  type OperationContext,
  type OperationRun,
} from '../operations-api'
import {
  ComponentIdentity,
  ComponentLifecycle,
} from './component-release-status'
import { OperationsRunDetail } from './operations-run-detail'
import { OperationsTargets } from './operations-targets'

export function OperationsPanel() {
  const { t } = useTranslation()
  const id = useId()
  const queryClient = useQueryClient()
  const verification = useSecureVerification()
  const labels = operationsLabels(t)
  const [targetId, setTargetId] = useState('')
  const [releaseId, setReleaseId] = useState('')
  const [runId, setRunId] = useState('')
  const [confirmation, setConfirmation] = useState<{
    run: OperationRun
    action: OperationAction
  } | null>(null)
  const [verificationError, setVerificationError] = useState('')
  const targetsQuery = useQuery({
    queryKey: ['operations', 'targets'],
    queryFn: ({ signal }) => getOperationTargets(signal),
    refetchInterval: 5_000,
    retry: false,
  })
  const enabled = targetsQuery.isSuccess && targetsQuery.data.enabled !== false
  const targets = targetsQuery.data?.data ?? []
  const target =
    targets.find((item) => item.target_id === targetId) ?? targets[0]
  const releasesQuery = useQuery({
    queryKey: ['operations', 'releases', target?.target_id],
    queryFn: ({ signal }) =>
      getOperationReleases(target?.target_id ?? '', signal),
    enabled: enabled && Boolean(target),
    retry: false,
  })
  const runsQuery = useQuery({
    queryKey: ['operations', 'runs'],
    queryFn: ({ signal }) => getOperationRuns(signal),
    enabled,
    refetchInterval: 5_000,
    retry: false,
  })
  const runs = (runsQuery.data ?? []).filter(
    (run) => run.target_id === target?.target_id
  )
  const selectedRun = runs.find((run) => run.run_id === runId) ?? runs[0]
  const create = useMutation({
    mutationFn: createOperationRun,
    retry: false,
    onSuccess: (run) => {
      setRunId(run.run_id)
      queryClient.setQueryData<OperationRun[]>(
        ['operations', 'runs'],
        (previous) => [
          run,
          ...(previous ?? []).filter((item) => item.run_id !== run.run_id),
        ]
      )
      void queryClient.invalidateQueries({ queryKey: ['operations'] })
    },
    meta: { errorToast: false },
  })
  const action = useMutation({
    mutationFn: (input: { context: OperationContext; proofToken: string }) =>
      actOnOperationRun(input.context, input.proofToken),
    retry: false,
    onSuccess: (run) =>
      queryClient.setQueryData<OperationRun[]>(
        ['operations', 'runs'],
        (previous) => [
          run,
          ...(previous ?? []).filter((item) => item.run_id !== run.run_id),
        ]
      ),
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: ['operations'] })
    },
    meta: { errorToast: false },
  })
  const locked = create.isPending || action.isPending || verification.isActive
  const release = releasesQuery.data?.find(
    (item) => item.release_id === releaseId
  )
  const canCreate =
    enabled &&
    target?.capabilities.includes('publish') &&
    target.active_instance &&
    release?.compatible &&
    release.version !== target.current_version &&
    !releasesQuery.isError &&
    !targetsQuery.isError
  const rollingBack =
    confirmation?.action === 'rollback' ||
    confirmation?.run.direction === 'rollback'
  const confirmationFrom = rollingBack
    ? confirmation?.run.to_version
    : confirmation?.run.from_version
  const confirmationTo = rollingBack
    ? confirmation?.run.from_version
    : confirmation?.run.to_version
  const confirmationDescription = confirmation
    ? `${labels[confirmation.action]} · ${confirmation.run.node_name} / ${confirmation.run.component} · ${confirmationFrom ?? t('Not reported')} → ${confirmationTo ?? t('Not reported')}`
    : ''
  const confirmAction = async () => {
    const selected = confirmation
    if (!selected || locked) return
    setConfirmation(null)
    setVerificationError('')
    action.reset()
    const context: OperationContext = {
      run_id: selected.run.run_id,
      action: selected.action,
      expected_revision: selected.run.revision,
      request_id: `ops-${nanoid()}`,
    }
    try {
      const proof = await verification.requestVerification({
        scope: 'operations.release',
        context,
        title: labels[selected.action],
        description: confirmationDescription,
      })
      if (!proof) return
      await action.mutateAsync({ context, proofToken: proof.proof_token })
    } catch (error) {
      setVerificationError(getServerErrorMessage(error))
    }
  }

  return (
    <Card aria-label={t('Release operations')}>
      <CardHeader>
        <CardTitle>{t('Release operations')}</CardTitle>
        <CardDescription>
          {t(
            'Choose a registered release and review its preflight before publishing.'
          )}
        </CardDescription>
        <CardAction>
          <Button
            variant='outline'
            size='sm'
            disabled={locked || targetsQuery.isFetching}
            onClick={() =>
              void queryClient.invalidateQueries({ queryKey: ['operations'] })
            }
          >
            <RefreshCw className='size-3.5' aria-hidden='true' />
            {t('Refresh')}
          </Button>
        </CardAction>
      </CardHeader>
      <CardContent className='space-y-4'>
        {targetsQuery.isPending && <LoadingState />}
        {targetsQuery.isError && (
          <ErrorState
            className='min-h-0 py-4'
            description={getServerErrorMessage(targetsQuery.error)}
            onRetry={() => void targetsQuery.refetch()}
          />
        )}
        {targetsQuery.isSuccess && !enabled && (
          <EmptyState
            className='min-h-0 py-4'
            title={t('Operations executor is not connected.')}
          />
        )}
        {enabled && !target && (
          <EmptyState
            className='min-h-0 py-4'
            title={t('No release targets')}
          />
        )}
        {enabled && target && (
          <>
            <OperationsTargets
              targets={targets}
              runs={runsQuery.data ?? []}
              selected={target.target_id}
              disabled={locked}
              onSelect={(next) => {
                setTargetId(next)
                setReleaseId('')
                setRunId('')
                create.reset()
                action.reset()
                setVerificationError('')
              }}
            />
            <div className='grid gap-4 md:grid-cols-2'>
              <Field>
                <FieldLabel htmlFor={`${id}-target`}>{t('Target')}</FieldLabel>
                <NativeSelect
                  id={`${id}-target`}
                  className='w-full'
                  value={target.target_id}
                  disabled={locked}
                  onChange={(event) => {
                    setTargetId(event.target.value)
                    setReleaseId('')
                    setRunId('')
                    create.reset()
                    action.reset()
                    setVerificationError('')
                  }}
                >
                  {targets.map((item) => (
                    <NativeSelectOption
                      key={item.target_id}
                      value={item.target_id}
                    >
                      {item.node_name} / {item.component} {item.lane}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
              </Field>
              <div className='flex flex-wrap items-center justify-between gap-3 rounded-lg border p-3'>
                <ComponentIdentity
                  component={{
                    name: target.component,
                    lane: target.lane,
                    instance: target.active_instance ?? undefined,
                  }}
                />
                <div className='text-xs'>
                  <p className='text-muted-foreground'>
                    {t('Current version')}
                  </p>
                  <p className='font-mono break-all'>
                    {target.current_version ?? t('Not reported')}
                  </p>
                </div>
                <ComponentLifecycle
                  component={{
                    name: target.component,
                    state: target.runtime_state ?? undefined,
                  }}
                  stale={
                    target.last_seen_at !== null &&
                    Date.now() / 1000 - target.last_seen_at > 90
                  }
                />
              </div>
            </div>
            {target.blocked_reason && (
              <p className='text-muted-foreground text-sm'>
                {t(target.blocked_reason)}
              </p>
            )}
            {target.capabilities.includes('publish') && (
              <div className='flex flex-col gap-3 sm:flex-row sm:items-end'>
                <Field className='min-w-0 flex-1'>
                  <FieldLabel htmlFor={`${id}-release`}>
                    {t('Release version')}
                  </FieldLabel>
                  <NativeSelect
                    id={`${id}-release`}
                    className='w-full'
                    value={releaseId}
                    disabled={
                      locked || releasesQuery.isPending || releasesQuery.isError
                    }
                    onChange={(event) => setReleaseId(event.target.value)}
                  >
                    <NativeSelectOption value=''>
                      {t('Select a release')}
                    </NativeSelectOption>
                    {(releasesQuery.data ?? []).map((item) => (
                      <NativeSelectOption
                        key={item.release_id}
                        value={item.release_id}
                        disabled={
                          !item.compatible ||
                          item.version === target.current_version
                        }
                      >
                        {item.version}
                      </NativeSelectOption>
                    ))}
                  </NativeSelect>
                </Field>
                <Button
                  disabled={!canCreate || locked}
                  onClick={() => {
                    if (target.active_instance && release) {
                      create.mutate({
                        target_id: target.target_id,
                        release_id: release.release_id,
                        expected_instance: target.active_instance,
                        request_id: `ops-${nanoid()}`,
                      })
                    }
                  }}
                >
                  {t('Run preflight')}
                </Button>
              </div>
            )}
            {releasesQuery.isError && (
              <p role='alert' className='text-destructive text-sm'>
                {getServerErrorMessage(releasesQuery.error)}
              </p>
            )}
            {create.isError && (
              <p role='alert' className='text-destructive text-sm'>
                {getServerErrorMessage(create.error)}
              </p>
            )}
            {verificationError && (
              <p role='alert' className='text-destructive text-sm'>
                {verificationError}
              </p>
            )}
            {runs.length > 0 && (
              <Field>
                <FieldLabel htmlFor={`${id}-run`}>
                  {t('Release history')}
                </FieldLabel>
                <NativeSelect
                  id={`${id}-run`}
                  className='w-full'
                  value={selectedRun?.run_id ?? ''}
                  disabled={locked}
                  onChange={(event) => setRunId(event.target.value)}
                >
                  {runs.map((run) => (
                    <NativeSelectOption key={run.run_id} value={run.run_id}>
                      {run.from_version ?? t('Not reported')} → {run.to_version}{' '}
                      · {labels[run.status]}
                    </NativeSelectOption>
                  ))}
                </NativeSelect>
              </Field>
            )}
            {runsQuery.isPending && (
              <LoadingState inline message={t('Loading...')} />
            )}
            {runsQuery.isError && (
              <ErrorState
                className='min-h-0 py-4'
                description={getServerErrorMessage(runsQuery.error)}
                onRetry={() => void runsQuery.refetch()}
              />
            )}
            {selectedRun && (
              <OperationsRunDetail
                run={selectedRun}
                disabled={
                  locked ||
                  !enabled ||
                  runsQuery.isError ||
                  targetsQuery.isError ||
                  !target.capabilities.some(
                    (capability) =>
                      capability === 'publish' || capability === 'rollback'
                  )
                }
                onAction={(run, next) => setConfirmation({ run, action: next })}
              />
            )}
            {runsQuery.isSuccess && !runs.length && (
              <p className='text-muted-foreground text-sm'>
                {t('No release operations')}
              </p>
            )}
          </>
        )}
      </CardContent>
      <ConfirmDialog
        open={Boolean(confirmation)}
        onOpenChange={(open) => {
          if (!open) setConfirmation(null)
        }}
        title={t('Confirm release operation')}
        desc={confirmationDescription}
        confirmText={confirmation ? labels[confirmation.action] : t('Continue')}
        destructive={confirmation?.action === 'rollback'}
        disabled={locked}
        handleConfirm={() => void confirmAction()}
      />
      <SecureVerificationDialog {...verification.dialogProps} />
    </Card>
  )
}
