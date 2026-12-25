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
import type { ComponentProps } from 'react'
import { useTranslation } from 'react-i18next'

import { EmptyState } from '@/components/empty-state'
import { ErrorState } from '@/components/error-state'
import { Button } from '@/components/ui/button'
import { isBillingReportPending } from '@/lib/server-error-message'

type BillingReportStateProps = ComponentProps<typeof ErrorState> & {
  error: unknown
}

export function BillingReportState({
  error,
  ...props
}: BillingReportStateProps) {
  const { t } = useTranslation()
  if (!isBillingReportPending(error)) return <ErrorState {...props} />
  return (
    <EmptyState
      className={props.className}
      title={t('Billing reports are being prepared.')}
      action={
        props.onRetry && (
          <Button variant='outline' size='sm' onClick={props.onRetry}>
            {t('Retry')}
          </Button>
        )
      }
    />
  )
}
