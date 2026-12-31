import { useId, useState } from 'react'
import { type Control, useFieldArray, useFormState } from 'react-hook-form'
import { useTranslation } from 'react-i18next'

import {
  FieldSet,
  FieldLegend,
  FieldDescription,
  FieldGroup,
} from '@/components/ui/field'
import {
  FormField,
  FormItem,
  FormControl,
  FormLabel,
  FormMessage,
} from '@/components/ui/form'
import { Input } from '@/components/ui/input'

import type { UserFormValues } from '../lib/user-form'
import type { User } from '../types'
import { UserDailyQuota } from './user-daily-quota'

type UserChannelQuotasProps = {
  control: Control<UserFormValues>
  quotas?: User['channel_daily_quotas']
  ready: boolean
  currency: string
  tokensOnly: boolean
  onRetry: () => void
}

export function UserChannelQuotas(props: UserChannelQuotasProps) {
  const { t } = useTranslation()
  const hintId = useId()
  const [search, setSearch] = useState('')
  const { fields } = useFieldArray({
    control: props.control,
    name: 'channelLimits',
  })
  const { errors } = useFormState({
    control: props.control,
    name: 'channelLimits',
  })
  // Keep the initial IDs and input order during live usage refreshes.
  const usage = new Map(props.quotas?.map((item) => [item.channel_id, item]))
  const filter = search.trim().toLowerCase()
  const visible = fields
    .map((row, index) => ({ row, index }))
    .filter(
      ({ row, index }) =>
        errors.channelLimits?.[index] ||
        !filter ||
        row.name.toLowerCase().includes(filter) ||
        `#${row.channelId}`.includes(filter)
    )
  return (
    <FieldSet className='min-w-0 gap-2'>
      <FieldLegend variant='label'>
        {t('Daily limits by channel ({{currency}})', {
          currency: props.currency,
        })}
      </FieldLegend>
      <FieldDescription id={hintId}>
        {t(
          'Per user across all keys and nodes. The overall daily limit still applies. Use 0 for unlimited.'
        )}
      </FieldDescription>
      {fields.length > 6 && (
        <Input
          type='search'
          aria-label={t('Search channels')}
          placeholder={t('Search channels')}
          value={search}
          onChange={(event) => setSearch(event.target.value)}
        />
      )}
      <FieldGroup className='max-h-64 min-w-0 gap-2 overflow-y-auto pe-1'>
        {!visible.length && (
          <FieldDescription>{t('No matching channels')}</FieldDescription>
        )}
        {visible.map(({ row, index }) => {
          const value = usage.get(row.channelId)
          const daily = value && {
            ...value,
            ready: props.ready,
            remaining:
              value.limit > 0
                ? Math.max(0, value.limit - value.used - value.reserved)
                : null,
          }
          const label = `${row.name} #${row.channelId}`.trim()
          return (
            <FormField
              key={row.id}
              control={props.control}
              name={`channelLimits.${index}.amount`}
              render={({ field }) => (
                <FormItem className='grid min-w-0 grid-cols-[minmax(0,1fr)_minmax(6.5rem,36%)] items-center gap-x-3 gap-y-0.5'>
                  <div className='min-w-0'>
                    <FormLabel className='block truncate text-xs' title={label}>
                      {label}
                    </FormLabel>
                    <UserDailyQuota daily={daily} onRetry={props.onRetry} />
                  </div>
                  <FormControl describedBy={hintId}>
                    <Input
                      {...field}
                      type='number'
                      min={0}
                      step={props.tokensOnly ? 1 : 'any'}
                      placeholder='0'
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
                  <FormMessage className='col-span-full' />
                </FormItem>
              )}
            />
          )
        })}
      </FieldGroup>
    </FieldSet>
  )
}
