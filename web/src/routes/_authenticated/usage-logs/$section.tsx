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
import { createFileRoute, redirect } from '@tanstack/react-router'
import z from 'zod'

import { UsageLogs } from '@/features/usage-logs'
import { LOG_RESPONSE_TRANSPORTS } from '@/features/usage-logs/constants'
import {
  getLogFilterValues,
  normalizeLogFilterValue,
} from '@/features/usage-logs/lib/filter'
import { LOG_TIME_PRESETS } from '@/features/usage-logs/lib/time-range'
import {
  isUsageLogsSectionId,
  USAGE_LOGS_DEFAULT_SECTION,
} from '@/features/usage-logs/section-registry'
import { ROLE } from '@/lib/roles'
import { useAuthStore } from '@/stores/auth-store'

const logTypeValues = ['0', '1', '2', '3', '4', '5', '6', '7'] as const
const logTypeSearchSchema = z
  .preprocess(
    (value) => {
      if (value == null || value === '') return undefined
      return Array.isArray(value) ? value : [value]
    },
    z.array(z.enum(logTypeValues)).optional()
  )
  .catch([])

// Raw query strings are decoded to numbers/booleans by the router. Preserve
// numeric usernames and channel IDs when opening shared repeated-key links.
const logFilterItemSchema = z.union([z.string(), z.number(), z.boolean()])
const logFilterSearchSchema = z
  .union([logFilterItemSchema, z.array(logFilterItemSchema)])
  .optional()
  .transform((value) =>
    normalizeLogFilterValue(
      value === undefined
        ? undefined
        : (Array.isArray(value) ? value : [value]).map(String)
    )
  )
  .catch(undefined)

const usageLogsSearchSchema = z.object({
  page: z.number().optional().catch(1),
  pageSize: z.number().optional().catch(undefined),
  type: logTypeSearchSchema.optional(),
  result: z
    .enum(['all', 'success', 'limited', 'failure'])
    .optional()
    .catch(undefined),
  filter: z.string().optional().catch(''),
  model: logFilterSearchSchema,
  token: logFilterSearchSchema,
  channel: logFilterSearchSchema,
  group: logFilterSearchSchema,
  username: logFilterSearchSchema,
  reasoningEffort: logFilterSearchSchema,
  clientTool: logFilterSearchSchema,
  responseTransport: logFilterSearchSchema
    .pipe(
      z
        .union([
          z.enum(LOG_RESPONSE_TRANSPORTS),
          z.array(z.enum(LOG_RESPONSE_TRANSPORTS)),
        ])
        .optional()
    )
    .transform(normalizeLogFilterValue)
    .catch(undefined),
  requestPath: logFilterSearchSchema.transform((value) =>
    normalizeLogFilterValue(
      getLogFilterValues(value).map((path) => path.split('?', 1)[0])
    )
  ),
  ip: logFilterSearchSchema,
  requestId: z.string().optional().catch(''),
  upstreamRequestId: z.string().optional().catch(''),
  startTime: z.number().optional(),
  endTime: z.number().optional(),
  timeRange: z.enum(LOG_TIME_PRESETS).optional().catch(undefined),
  autoRefresh: z.boolean().optional().catch(undefined),
})

export const Route = createFileRoute('/_authenticated/usage-logs/$section')({
  beforeLoad: ({ params, search }) => {
    if (params.section === 'test') {
      const user = useAuthStore.getState().auth.user
      if (!user || user.role < ROLE.ADMIN) {
        throw redirect({ to: '/403' })
      }
    }
    if (!isUsageLogsSectionId(params.section)) {
      throw redirect({
        to: '/usage-logs/$section',
        params: { section: USAGE_LOGS_DEFAULT_SECTION },
      })
    }
    // type 仅 common 使用，非 common 时清掉 URL 里的 type
    const hasTypeSearch = Array.isArray(search?.type)
      ? search.type.length > 0
      : search?.type != null && search.type !== ''
    if (params.section !== 'common' && hasTypeSearch) {
      throw redirect({
        to: '/usage-logs/$section',
        params: { section: params.section },
        search: { ...search, type: undefined },
        replace: true,
      })
    }
  },
  validateSearch: usageLogsSearchSchema,
  component: UsageLogs,
})
