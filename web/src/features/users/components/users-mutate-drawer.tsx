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
import { zodResolver } from '@hookform/resolvers/zod'
import { useQuery, useQueryClient } from '@tanstack/react-query'
import { Pencil } from 'lucide-react'
import { useEffect, useRef, useState } from 'react'
import { useForm } from 'react-hook-form'
import { useTranslation } from 'react-i18next'
import { toast } from 'sonner'

import {
  SideDrawerSection,
  sideDrawerContentClassName,
  sideDrawerFooterClassName,
  sideDrawerFormClassName,
  sideDrawerHeaderClassName,
  sideDrawerSwitchItemClassName,
} from '@/components/drawer-layout'
import { MultiSelect } from '@/components/multi-select'
import { PasswordInput } from '@/components/password-input'
import { PasswordStrength } from '@/components/password-strength'
import { PermissionMatrix } from '@/components/permission-matrix'
import { Button } from '@/components/ui/button'
import { Combobox } from '@/components/ui/combobox'
import {
  FieldSet,
  FieldLegend,
  FieldDescription,
  FieldGroup,
} from '@/components/ui/field'
import {
  Form,
  FormControl,
  FormDescription,
  FormField,
  FormItem,
  FormLabel,
  FormMessage,
} from '@/components/ui/form'
import { Input } from '@/components/ui/input'
import { Label } from '@/components/ui/label'
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from '@/components/ui/select'
import {
  Sheet,
  SheetClose,
  SheetContent,
  SheetDescription,
  SheetFooter,
  SheetHeader,
  SheetTitle,
} from '@/components/ui/sheet'
import { Switch } from '@/components/ui/switch'
import { Textarea } from '@/components/ui/textarea'
import {
  ADMIN_PERMISSION_ACTIONS,
  ADMIN_PERMISSION_RESOURCES,
  EMPTY_PERMISSION_CATALOG,
  hasPermission,
  normalizeAdminPermissions,
  type AdminPermissionMatrix,
} from '@/lib/admin-permissions'
import { getCurrencyDisplay, getCurrencyLabel } from '@/lib/currency'
import { formatQuota, parseQuotaFromDollars } from '@/lib/format'
import { handleServerError } from '@/lib/handle-server-error'
import { accountPasswordSchema } from '@/lib/password-policy'
import { ROLE } from '@/lib/roles'
import { AuthOperationError } from '@/lib/secure-verification'
import { requireServerSuccess } from '@/lib/server-error-message'
import { useAuthStore } from '@/stores/auth-store'

import {
  createUser,
  updateUser,
  getUser,
  getGroups,
  getPermissionCatalog,
} from '../api'
import { BINDING_FIELDS, ERROR_MESSAGES, SUCCESS_MESSAGES } from '../constants'
import {
  userFormSchema,
  type UserFormValues,
  USER_FORM_DEFAULT_VALUES,
  transformFormDataToPayload,
  transformUserToFormDefaults,
} from '../lib'
import type { User, UserGroupAccess } from '../types'
import { UserChannelQuotas } from './user-channel-quotas'
import { UserDailyQuota } from './user-daily-quota'
import { UserQuotaDialog } from './user-quota-dialog'
import { useUsers } from './users-provider'

type UsersMutateDrawerProps = {
  open: boolean
  onOpenChange: (open: boolean) => void
  currentRow?: User
}

export function UsersMutateDrawer({
  open,
  onOpenChange,
  currentRow,
}: UsersMutateDrawerProps) {
  const { t } = useTranslation()
  const queryClient = useQueryClient()
  const isUpdate = !!currentRow
  const { triggerRefresh, requestVerification } = useUsers()
  const currentUser = useAuthStore((s) => s.auth.user)
  const [isSubmitting, setIsSubmitting] = useState(false)
  const [quotaDialogOpen, setQuotaDialogOpen] = useState(false)
  // Matrix as loaded from the server; an unchanged matrix is not resubmitted so
  // routine edits of an administrator do not require step-up verification.
  const loadedPermissions = useRef<AdminPermissionMatrix | undefined>(undefined)

  const loadedGroupAccess = useRef<UserGroupAccess | undefined>(undefined)
  const [loadedUserId, setLoadedUserId] = useState<number | undefined>(
    undefined
  )
  const [loadingDailyQuota, setLoadingDailyQuota] = useState(false)
  // The initial detail read seeds this cache. Retrying usage must not reset
  // unsaved edits elsewhere in the form or add a second request on opening.
  const dailyQuotaQuery = useQuery({
    queryKey: ['users', 'daily-quota', currentUser?.id, currentRow?.id],
    queryFn: async () => {
      if (!currentRow) return null
      const result = requireServerSuccess(await getUser(currentRow.id))
      return {
        daily: result.data?.daily_quota ?? null,
        channels: result.data?.channel_daily_quotas,
        minute: result.data?.minute_billing_usage,
      }
    },
    enabled:
      open &&
      isUpdate &&
      loadedUserId === currentRow?.id &&
      (currentUser?.role ?? 0) >= ROLE.ADMIN,
    staleTime: 60_000,
    refetchInterval: (query) => (query.state.data?.minute ? 15_000 : 60_000),
    refetchIntervalInBackground: false,
    gcTime: 0,
  })

  // Fetch groups
  const { data: groupsData } = useQuery({
    queryKey: ['groups'],
    queryFn: async () => requireServerSuccess(await getGroups()),
    staleTime: 5 * 60 * 1000,
  })

  const groups = groupsData?.data || []

  // Permission catalog is owned by the backend; fetched once and reused.
  const { data: permissionCatalog = EMPTY_PERMISSION_CATALOG } = useQuery({
    queryKey: ['admin-permission-catalog'],
    queryFn: async () => requireServerSuccess(await getPermissionCatalog()),
    staleTime: 5 * 60 * 1000,
  })

  const form = useForm<UserFormValues>({
    resolver: zodResolver(userFormSchema),
    defaultValues: USER_FORM_DEFAULT_VALUES,
  })

  // Load existing data when updating
  useEffect(() => {
    let cancelled = false
    if (open && isUpdate && currentRow) {
      setLoadedUserId(undefined)
      setLoadingDailyQuota(true)
      loadedGroupAccess.current = undefined
      // For update, fetch fresh data
      getUser(currentRow.id)
        .then((result) => {
          if (cancelled) {
            return
          }
          setLoadingDailyQuota(false)
          queryClient.setQueryData(
            ['users', 'daily-quota', currentUser?.id, currentRow.id],
            result.success
              ? {
                  daily: result.data?.daily_quota ?? null,
                  channels: result.data?.channel_daily_quotas,
                  minute: result.data?.minute_billing_usage,
                }
              : null
          )
          if (result.success && result.data) {
            loadedPermissions.current = result.data.admin_permissions
            loadedGroupAccess.current = result.data.group_access
            setLoadedUserId(result.data.id)
            form.reset(transformUserToFormDefaults(result.data))
          } else {
            handleServerError(result, t('Failed to load'))
          }
        })
        .catch((error) => {
          if (!cancelled) {
            setLoadingDailyQuota(false)
            queryClient.setQueryData(
              ['users', 'daily-quota', currentUser?.id, currentRow.id],
              null
            )
            handleServerError(error, t('Failed to load'))
          }
        })
    } else if (open && !isUpdate) {
      // For create, reset to defaults
      form.reset(USER_FORM_DEFAULT_VALUES)
    }
    return () => {
      cancelled = true
    }
  }, [open, isUpdate, currentRow, currentUser?.id, form, queryClient, t])

  const { meta: currencyMeta } = getCurrencyDisplay()
  const currencyLabel = getCurrencyLabel()
  const tokensOnly = currencyMeta.kind === 'tokens'

  const currentQuotaRaw = form.watch('quota_dollars') || 0
  const selectedRole = form.watch('role')
  const nodeLimits = form.watch('nodeLimits')
  const canEditAdminPermissions = currentUser?.role === ROLE.SUPER_ADMIN
  const canEditDailyLimit = isUpdate && (currentUser?.role ?? 0) >= ROLE.ADMIN
  const canEditChannelLimits =
    isUpdate &&
    canEditAdminPermissions &&
    loadedUserId === currentRow?.id &&
    !!form.formState.defaultValues?.channelLimits?.length
  const canEditTracePolicy =
    isUpdate &&
    canEditAdminPermissions &&
    loadedUserId === currentRow?.id &&
    form.formState.defaultValues?.request_trace_errors_only !== undefined
  const canEditMinuteLimit =
    isUpdate &&
    canEditAdminPermissions &&
    loadedUserId === currentRow?.id &&
    form.formState.defaultValues?.minute_billing_dollars !== undefined
  const canEditPacing =
    canEditMinuteLimit &&
    form.formState.defaultValues?.minute_billing_dynamic !== undefined
  const dynamic = form.watch('minute_billing_dynamic')
  const minuteUsage = dailyQuotaQuery.isError
    ? undefined
    : dailyQuotaQuery.data?.minute
  const targetIsAdmin = (selectedRole ?? currentRow?.role ?? 0) >= ROLE.ADMIN

  const onSubmit = async (data: UserFormValues) => {
    if (isUpdate && loadedUserId !== currentRow?.id) {
      return
    }
    if (
      canEditPacing &&
      data.minute_billing_dynamic &&
      !data.daily_quota_dollars
    ) {
      form.setError(
        'daily_quota_dollars',
        {
          type: 'manual',
          message: t('Set a positive daily billing limit first.'),
        },
        { shouldFocus: true }
      )
      return
    }
    if (!isUpdate || data.password) {
      if (!accountPasswordSchema.safeParse(data.password ?? '').success) {
        form.setError('password', {
          type: 'manual',
          message: t('Password must contain between 8 and 128 characters.'),
        })
        return
      }
    }

    setIsSubmitting(true)
    try {
      const payload = transformFormDataToPayload(
        data,
        currentRow?.id,
        permissionCatalog
      )
      if (
        canEditTracePolicy &&
        form.getFieldState('request_trace_errors_only').isDirty
      ) {
        payload.request_trace_errors_only = data.request_trace_errors_only
      }
      if (
        canEditPacing &&
        form.getFieldState('minute_billing_dynamic').isDirty
      ) {
        payload.minute_billing_dynamic = data.minute_billing_dynamic
      }
      if (
        canEditMinuteLimit &&
        !data.minute_billing_dynamic &&
        form.getFieldState('minute_billing_dollars').isDirty &&
        data.minute_billing_dollars !== undefined
      ) {
        payload.minute_billing_limit = parseQuotaFromDollars(
          data.minute_billing_dollars
        )
      }
      if (
        canEditDailyLimit &&
        form.getFieldState('daily_quota_dollars').isDirty &&
        data.daily_quota_dollars !== undefined
      ) {
        payload.daily_quota_limit = parseQuotaFromDollars(
          data.daily_quota_dollars
        )
      }
      if (
        isUpdate &&
        payload.admin_permissions &&
        JSON.stringify(payload.admin_permissions) ===
          JSON.stringify(
            normalizeAdminPermissions(
              loadedPermissions.current,
              permissionCatalog
            )
          )
      ) {
        delete payload.admin_permissions
      }
      if (
        !canEditAdminPermissions ||
        !loadedGroupAccess.current ||
        JSON.stringify(payload.group_access) ===
          JSON.stringify(loadedGroupAccess.current)
      ) {
        delete payload.group_access
      }
      if (isUpdate && canEditAdminPermissions && data.nodeLimits) {
        const changed = data.nodeLimits.filter(
          (_, i) => form.getFieldState(`nodeLimits.${i}.limit`).isDirty
        )
        if (changed.length) {
          payload.node_concurrency_limits = Object.fromEntries(
            changed.map(({ node, limit }) => [node, limit])
          )
        }
      }
      if (canEditChannelLimits && data.channelLimits) {
        const changed = data.channelLimits.filter(
          (_, i) => form.getFieldState(`channelLimits.${i}.amount`).isDirty
        )
        if (changed.length) {
          payload.channel_daily_limits = Object.fromEntries(
            changed.map(({ channelId, amount }) => [
              channelId,
              parseQuotaFromDollars(amount),
            ])
          )
        }
      }
      // Sensitive settings share a single proof bound to the target account.
      let proofToken: string | undefined
      if (isUpdate && currentRow) {
        const changesPolicy =
          payload.request_trace_errors_only !== undefined ||
          !!payload.channel_daily_limits ||
          payload.minute_billing_limit !== undefined ||
          payload.minute_billing_dynamic !== undefined ||
          (data.minute_billing_dynamic &&
            payload.daily_quota_limit !== undefined) ||
          !!payload.node_concurrency_limits
        if (
          payload.password ||
          payload.admin_permissions ||
          payload.group_access ||
          changesPolicy
        ) {
          const proof = await requestVerification({
            scope: 'admin.user.update',
            context: { user_id: currentRow.id },
            title: changesPolicy
              ? t('Verify user changes')
              : t('Verify to update user credentials'),
            description: t(
              'Confirm your identity before changing the account {{username}}.',
              { username: currentRow.username }
            ),
          })
          if (!proof) return
          proofToken = proof.proof_token
        }
      } else if ((payload.role ?? 0) >= ROLE.ADMIN) {
        const proof = await requestVerification({
          scope: 'admin.user.create',
          context: { role: payload.role ?? ROLE.ADMIN },
          title: t('Verify to create administrator'),
          description: t(
            'Confirm your identity before creating an administrator account.'
          ),
        })
        if (!proof) return
        proofToken = proof.proof_token
      }
      const result = isUpdate
        ? await updateUser(
            payload as typeof payload & { id: number },
            proofToken
          )
        : await createUser(payload, proofToken)

      if (result.success) {
        if (
          currentRow &&
          (currentRow.remark ?? '') !== (payload.remark ?? '')
        ) {
          void queryClient.invalidateQueries({
            queryKey: ['log-username-options'],
          })
          void queryClient.invalidateQueries({ queryKey: ['logs'] })
        }
        toast.success(
          isUpdate
            ? t(SUCCESS_MESSAGES.USER_UPDATED)
            : t(SUCCESS_MESSAGES.USER_CREATED)
        )
        onOpenChange(false)
        triggerRefresh()
      } else {
        handleServerError(result, t(ERROR_MESSAGES.CREATE_FAILED))
      }
    } catch (error) {
      handleServerError(
        AuthOperationError.from(error),
        t(ERROR_MESSAGES.UNEXPECTED)
      )
    } finally {
      setIsSubmitting(false)
    }
  }

  const refreshUserData = async () => {
    if (!currentRow) return
    try {
      const result = requireServerSuccess(await getUser(currentRow.id))
      if (result.success && result.data) {
        loadedPermissions.current = result.data.admin_permissions
        loadedGroupAccess.current = result.data.group_access
        form.reset(transformUserToFormDefaults(result.data))
      }
      triggerRefresh()
    } catch (error) {
      handleServerError(error, t('Failed to load'))
    }
  }

  return (
    <>
      <Sheet
        open={open}
        onOpenChange={(v) => {
          onOpenChange(v)
          if (!v) {
            form.reset()
          }
        }}
      >
        <SheetContent
          className={sideDrawerContentClassName('sm:max-w-[600px]')}
        >
          <SheetHeader className={sideDrawerHeaderClassName()}>
            <SheetTitle>
              {isUpdate ? t('Update') : t('Create')} {t('User')}
            </SheetTitle>
            <SheetDescription>
              {isUpdate
                ? t('Update the user by providing necessary info.')
                : t('Add a new user by providing necessary info.')}
            </SheetDescription>
          </SheetHeader>
          <Form {...form}>
            <form
              id='user-form'
              onSubmit={form.handleSubmit(onSubmit)}
              className={sideDrawerFormClassName()}
            >
              {/* Basic Information */}
              <SideDrawerSection>
                <h3 className='text-sm font-medium'>
                  {t('Basic Information')}
                </h3>

                <FormField
                  control={form.control}
                  name='username'
                  render={({ field }) => (
                    <FormItem>
                      <FormLabel>{t('Username')}</FormLabel>
                      <FormControl>
                        <Input
                          {...field}
                          placeholder={t('Enter username')}
                          disabled={isUpdate}
                        />
                      </FormControl>
                      <FormMessage />
                    </FormItem>
                  )}
                />

                {!isUpdate && (
                  <FormField
                    control={form.control}
                    name='role'
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>{t('Role')}</FormLabel>
                        <Select
                          items={[
                            { value: '1', label: t('Common User') },
                            { value: '10', label: t('Admin') },
                          ]}
                          onValueChange={(value) =>
                            value !== null &&
                            field.onChange(Number.parseInt(value))
                          }
                          value={String(field.value)}
                        >
                          <FormControl>
                            <SelectTrigger>
                              <SelectValue placeholder={t('Select a role')} />
                            </SelectTrigger>
                          </FormControl>
                          <SelectContent alignItemWithTrigger={false}>
                            <SelectGroup>
                              <SelectItem value='1'>
                                {t('Common User')}
                              </SelectItem>
                              <SelectItem value='10'>{t('Admin')}</SelectItem>
                            </SelectGroup>
                          </SelectContent>
                        </Select>
                        <FormDescription>
                          {t("Set the user's role (cannot be Root)")}
                        </FormDescription>
                        <FormMessage />
                      </FormItem>
                    )}
                  />
                )}

                <FormField
                  control={form.control}
                  name='display_name'
                  render={({ field }) => (
                    <FormItem>
                      <FormLabel>{t('Display Name')}</FormLabel>
                      <FormControl>
                        <Input
                          {...field}
                          placeholder={t('Enter display name')}
                        />
                      </FormControl>
                      <FormDescription>
                        {t('Leave empty to use username')}
                      </FormDescription>
                      <FormMessage />
                    </FormItem>
                  )}
                />

                <FormField
                  control={form.control}
                  name='password'
                  render={({ field }) => (
                    <FormItem>
                      <FormLabel>{t('Password')}</FormLabel>
                      <FormControl
                        describedBy={
                          !isUpdate || field.value
                            ? 'user-password-strength'
                            : undefined
                        }
                      >
                        <PasswordInput
                          {...field}
                          value={field.value ?? ''}
                          autoComplete='new-password'
                          placeholder={
                            isUpdate
                              ? t('Leave empty to keep unchanged')
                              : t('Enter password (8–128 characters)')
                          }
                        />
                      </FormControl>
                      <PasswordStrength
                        id='user-password-strength'
                        value={field.value ?? ''}
                        quietWhenEmpty={isUpdate}
                      />
                      <FormMessage />
                    </FormItem>
                  )}
                />
              </SideDrawerSection>

              {/* Group & Quota Settings (Update only) */}
              {isUpdate && (
                <SideDrawerSection>
                  <h3 className='text-sm font-medium'>{t('Group & Quota')}</h3>

                  <FormField
                    control={form.control}
                    name='group'
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>{t('Group')}</FormLabel>
                        <FormControl>
                          <Combobox
                            options={groups.map((group) => ({
                              value: group,
                              label: group,
                            }))}
                            onValueChange={field.onChange}
                            value={field.value}
                            className='w-full'
                            placeholder={t('Select a group')}
                          />
                        </FormControl>
                        <FormMessage />
                      </FormItem>
                    )}
                  />

                  {canEditAdminPermissions &&
                    loadedUserId === currentRow?.id &&
                    form.watch('group_access') && (
                      <FormField
                        control={form.control}
                        name='group_access'
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>{t('Group access')}</FormLabel>
                            <Select
                              value={field.value?.mode}
                              onValueChange={(mode) => {
                                if (
                                  mode === 'inherit' ||
                                  mode === 'restricted'
                                ) {
                                  field.onChange({
                                    mode,
                                    groups:
                                      mode === 'inherit'
                                        ? []
                                        : (field.value?.groups ?? []),
                                  })
                                }
                              }}
                            >
                              <FormControl>
                                <SelectTrigger className='w-full'>
                                  <SelectValue />
                                </SelectTrigger>
                              </FormControl>
                              <SelectContent>
                                <SelectItem value='inherit'>
                                  {t('Follow group settings')}
                                </SelectItem>
                                <SelectItem value='restricted'>
                                  {t('Only selected groups')}
                                </SelectItem>
                              </SelectContent>
                            </Select>
                            {field.value?.mode === 'restricted' && (
                              <div className='space-y-2'>
                                <Label htmlFor='user-allowed-groups'>
                                  {t('Allowed groups')}
                                </Label>
                                <MultiSelect
                                  id='user-allowed-groups'
                                  options={groups
                                    .filter((group) => group !== 'auto')
                                    .map((group) => ({
                                      value: group,
                                      label: group,
                                    }))}
                                  selected={field.value.groups}
                                  onChange={(selected) =>
                                    field.onChange({
                                      mode: 'restricted',
                                      groups: [...selected].sort(),
                                    })
                                  }
                                  placeholder={t('Select groups')}
                                  maxVisibleChips={6}
                                />
                              </div>
                            )}
                            <FormDescription>
                              {t(
                                'Limits model catalog and API access within existing group permissions. An empty selection blocks all groups.'
                              )}
                            </FormDescription>
                            <FormMessage />
                          </FormItem>
                        )}
                      />
                    )}

                  <FormField
                    control={form.control}
                    name='quota_dollars'
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>
                          {t('Remaining Quota ({{currency}})', {
                            currency: currencyLabel,
                          })}
                        </FormLabel>
                        <div className='flex gap-2'>
                          <FormControl>
                            <Input
                              value={
                                tokensOnly
                                  ? String(field.value || 0)
                                  : (field.value || 0).toFixed(6)
                              }
                              readOnly
                              className='flex-1'
                            />
                          </FormControl>
                          <Button
                            type='button'
                            variant='outline'
                            onClick={() => setQuotaDialogOpen(true)}
                          >
                            <Pencil className='mr-1 h-4 w-4' />
                            {t('Adjust Quota')}
                          </Button>
                        </div>
                        <FormDescription>
                          {formatQuota(parseQuotaFromDollars(field.value || 0))}
                        </FormDescription>
                        <FormMessage />
                      </FormItem>
                    )}
                  />

                  {(
                    [
                      'daily_quota_dollars',
                      'minute_billing_dynamic',
                      'minute_billing_dollars',
                    ] as const
                  ).map((name) => {
                    if (name === 'minute_billing_dynamic') {
                      if (!canEditPacing) return null
                      return (
                        <FormField
                          key={name}
                          control={form.control}
                          name={name}
                          render={({ field }) => (
                            <FormItem
                              className={sideDrawerSwitchItemClassName()}
                            >
                              <div className='flex flex-col gap-1'>
                                <FormLabel>
                                  {t('Adjust the minute limit automatically')}
                                </FormLabel>
                                <FormDescription>
                                  {t(
                                    'Use the remaining daily budget and hourly usage to pace spending. This pauses the fixed minute limit.'
                                  )}
                                </FormDescription>
                                {field.value && minuteUsage && (
                                  <span className='text-xs font-medium tabular-nums'>
                                    {t(
                                      'Last 60 seconds {{used}} / Target {{target}}',
                                      {
                                        used: formatQuota(minuteUsage.used),
                                        target: formatQuota(minuteUsage.target),
                                      }
                                    )}
                                  </span>
                                )}
                              </div>
                              <FormControl>
                                <Switch
                                  checked={!!field.value}
                                  onCheckedChange={(checked) => {
                                    if (checked) {
                                      form.resetField('minute_billing_dollars')
                                    } else {
                                      form.clearErrors('daily_quota_dollars')
                                    }
                                    field.onChange(checked)
                                  }}
                                />
                              </FormControl>
                            </FormItem>
                          )}
                        />
                      )
                    }
                    const minute = name === 'minute_billing_dollars'
                    if (
                      minute
                        ? !canEditMinuteLimit || dynamic
                        : !canEditDailyLimit
                    ) {
                      return null
                    }
                    const emptyValue = minute ? null : undefined
                    return (
                      <FormField
                        control={form.control}
                        key={name}
                        name={name}
                        render={({ field }) => (
                          <FormItem>
                            <FormLabel>
                              {minute
                                ? t(
                                    'Spending limit per minute ({{currency}})',
                                    { currency: currencyLabel }
                                  )
                                : t('Daily billing limit ({{currency}})', {
                                    currency: currencyLabel,
                                  })}
                            </FormLabel>
                            <FormControl>
                              <Input
                                type='number'
                                min={0}
                                step={tokensOnly ? 1 : 0.000001}
                                placeholder='0'
                                {...field}
                                value={field.value ?? ''}
                                onChange={(event) =>
                                  field.onChange(
                                    event.target.value === ''
                                      ? emptyValue
                                      : event.target.valueAsNumber
                                  )
                                }
                              />
                            </FormControl>
                            <FormDescription>
                              {minute
                                ? t(
                                    'All nodes and keys share the last 60 seconds of settled charges. New requests return 429 at the limit. Use 0 for unlimited.'
                                  )
                                : t(
                                    '0 = unlimited. Includes subscription and free-allowance usage. Resets at 00:00 Beijing time; in-flight requests may settle above the limit.'
                                  )}
                            </FormDescription>
                            <FormMessage />
                            {!minute && (
                              <UserDailyQuota
                                daily={
                                  dailyQuotaQuery.isError
                                    ? null
                                    : dailyQuotaQuery.data?.daily
                                }
                                loading={
                                  loadingDailyQuota ||
                                  (dailyQuotaQuery.isFetching &&
                                    !dailyQuotaQuery.data?.daily?.ready)
                                }
                                onRetry={() => void dailyQuotaQuery.refetch()}
                              />
                            )}
                          </FormItem>
                        )}
                      />
                    )
                  })}

                  {canEditChannelLimits && (
                    <UserChannelQuotas
                      key={loadedUserId}
                      control={form.control}
                      currency={currencyLabel}
                      tokensOnly={tokensOnly}
                      quotas={
                        dailyQuotaQuery.isError
                          ? undefined
                          : dailyQuotaQuery.data?.channels
                      }
                      ready={dailyQuotaQuery.data?.daily?.ready ?? false}
                      onRetry={() => void dailyQuotaQuery.refetch()}
                    />
                  )}
                  {isUpdate &&
                    canEditAdminPermissions &&
                    loadedUserId === currentRow?.id &&
                    nodeLimits &&
                    nodeLimits.length > 0 && (
                      <FieldSet className='@container gap-2'>
                        <FieldLegend variant='label'>
                          {t('Concurrent requests per node')}
                        </FieldLegend>
                        <FieldGroup className='grid grid-cols-1 gap-3 @xs:grid-cols-2 @md:grid-cols-3'>
                          {nodeLimits.map(({ node }, i) => (
                            <FormField
                              key={node}
                              control={form.control}
                              name={`nodeLimits.${i}.limit`}
                              render={({ field }) => (
                                <FormItem>
                                  <FormLabel className='break-all'>
                                    {node}
                                  </FormLabel>
                                  <FormControl>
                                    <Input
                                      type='number'
                                      inputMode='numeric'
                                      min={0}
                                      max={2147483647}
                                      step={1}
                                      {...field}
                                      value={field.value ?? ''}
                                      onChange={(event) =>
                                        field.onChange(
                                          event.target.value === ''
                                            ? null
                                            : event.target.valueAsNumber
                                        )
                                      }
                                    />
                                  </FormControl>
                                  <FormMessage />
                                </FormItem>
                              )}
                            />
                          ))}
                        </FieldGroup>
                        <FieldDescription>
                          {t(
                            'All keys share the limit on each node. Use 0 for unlimited. Excess requests return HTTP 429.'
                          )}
                        </FieldDescription>
                      </FieldSet>
                    )}

                  {canEditTracePolicy && (
                    <FormField
                      control={form.control}
                      name='request_trace_errors_only'
                      render={({ field }) => (
                        <FormItem className={sideDrawerSwitchItemClassName()}>
                          <div className='flex flex-col gap-1'>
                            <FormLabel>{t('Keep only error traces')}</FormLabel>
                            <FormDescription>
                              {t(
                                'Skip successful requests. Keep failures, interrupted streams and retries. Billing is unchanged.'
                              )}
                            </FormDescription>
                          </div>
                          <FormControl>
                            <Switch
                              checked={!!field.value}
                              onCheckedChange={field.onChange}
                            />
                          </FormControl>
                        </FormItem>
                      )}
                    />
                  )}

                  <FormField
                    control={form.control}
                    name='remark'
                    render={({ field }) => (
                      <FormItem>
                        <FormLabel>{t('Admin nickname')}</FormLabel>
                        <FormControl>
                          <Textarea {...field} maxLength={255} rows={3} />
                        </FormControl>
                        <FormDescription>
                          {t(
                            'The first nonempty line is the nickname. Only administrators can see these notes.'
                          )}
                        </FormDescription>
                        <FormMessage />
                      </FormItem>
                    )}
                  />
                </SideDrawerSection>
              )}

              {canEditAdminPermissions &&
                targetIsAdmin &&
                permissionCatalog.resources.length > 0 && (
                  <SideDrawerSection>
                    <h3 className='text-sm font-medium'>
                      {t('Admin Permissions')}
                    </h3>
                    <p className='text-muted-foreground text-xs'>
                      {t(
                        'Default administrator permissions can be overridden for this user.'
                      )}
                    </p>
                    <FormField
                      control={form.control}
                      name='admin_permissions'
                      render={({ field }) => {
                        const selected = normalizeAdminPermissions(
                          field.value,
                          permissionCatalog
                        )
                        return (
                          <FormItem>
                            <PermissionMatrix
                              resources={permissionCatalog.resources}
                              value={selected}
                              onChange={field.onChange}
                            />
                            <FormMessage />
                          </FormItem>
                        )
                      }}
                    />
                    {currentUser && (
                      <p className='text-muted-foreground text-xs'>
                        {hasPermission(
                          currentUser,
                          ADMIN_PERMISSION_RESOURCES.CHANNEL,
                          ADMIN_PERMISSION_ACTIONS.SENSITIVE_WRITE
                        )
                          ? t(
                              'Your account can edit sensitive channel settings.'
                            )
                          : t(
                              'Your account cannot edit sensitive channel settings.'
                            )}
                      </p>
                    )}
                  </SideDrawerSection>
                )}

              {/* Binding Information (Read-only) */}
              {isUpdate && (
                <SideDrawerSection>
                  <h3 className='text-sm font-medium'>
                    {t('Binding Information')}
                  </h3>
                  <p className='text-muted-foreground text-xs'>
                    {t(
                      'Third-party account bindings (read-only, managed by user in Security & Access)'
                    )}
                  </p>

                  <div className='flex flex-col gap-3'>
                    {BINDING_FIELDS.map(({ key, label }) => (
                      <div key={key}>
                        <Label className='text-muted-foreground text-xs'>
                          {t(label)}
                        </Label>
                        <Input
                          value={
                            (currentRow?.[key as keyof User] as string) || '-'
                          }
                          disabled
                          className='mt-1'
                        />
                      </div>
                    ))}
                  </div>
                </SideDrawerSection>
              )}
            </form>
          </Form>
          <SheetFooter className={sideDrawerFooterClassName()}>
            <SheetClose render={<Button variant='outline' />}>
              {t('Close')}
            </SheetClose>
            <Button
              form='user-form'
              type='submit'
              disabled={
                isSubmitting || (isUpdate && loadedUserId !== currentRow?.id)
              }
            >
              {isSubmitting ? t('Saving...') : t('Save changes')}
            </Button>
          </SheetFooter>
        </SheetContent>
      </Sheet>

      {/* Adjust Quota Dialog */}
      {currentRow && (
        <UserQuotaDialog
          open={quotaDialogOpen}
          onOpenChange={setQuotaDialogOpen}
          userId={currentRow.id}
          currentQuota={parseQuotaFromDollars(currentQuotaRaw || 0)}
          onSuccess={refreshUserData}
        />
      )}
    </>
  )
}
