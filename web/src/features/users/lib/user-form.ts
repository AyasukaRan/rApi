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
import { z } from 'zod'

import {
  type PermissionCatalog,
  type AdminPermissionMatrix,
  normalizeAdminPermissions,
} from '@/lib/admin-permissions'
import { parseQuotaFromDollars, quotaUnitsToDollars } from '@/lib/format'
import { ROLE } from '@/lib/roles'

import { DEFAULT_GROUP } from '../constants'
import { userGroupAccessSchema, type UserFormData, type User } from '../types'

// ============================================================================
// Form Schema
// ============================================================================

const invalidConcurrency = 'Enter a non-negative whole number.'

function billingLimit(message: string) {
  return z
    .number({ error: message })
    .min(0, message)
    .refine((amount) => {
      const quota = parseQuotaFromDollars(amount)
      return Number.isSafeInteger(quota) && (amount === 0 || quota > 0)
    }, message)
    .optional()
}

export const userFormSchema = z.object({
  channelLimits: z
    .array(
      z.object({
        channelId: z.number().int().positive(),
        name: z.string(),
        amount: billingLimit(
          'Enter a valid amount or 0 for unlimited.'
        ).unwrap(),
      })
    )
    .optional(),
  nodeLimits: z
    .array(
      z.object({
        node: z.string(),
        limit: z
          .number({ error: invalidConcurrency })
          .int(invalidConcurrency)
          .min(0, invalidConcurrency)
          .max(2147483647, invalidConcurrency),
      })
    )
    .optional(),
  username: z.string().min(1, 'Username is required'),
  display_name: z.string().optional(),
  password: z.string().optional(),
  role: z.number().optional(),
  quota_dollars: z.number().min(0).optional(),
  daily_quota_dollars: billingLimit(
    'Daily billing limit must be a non-negative quota'
  ),
  minute_billing_dollars: billingLimit(
    'Enter a valid amount or 0 for unlimited.'
  ),
  minute_billing_dynamic: z.boolean().optional(),
  request_trace_errors_only: z.boolean().optional(),
  group: z.string().optional(),
  remark: z.string().optional(),
  group_access: userGroupAccessSchema.optional(),
  admin_permissions: z
    .record(z.string(), z.record(z.string(), z.boolean()))
    .optional(),
})

export type UserFormValues = z.infer<typeof userFormSchema>

// ============================================================================
// Form Defaults
// ============================================================================

export const USER_FORM_DEFAULT_VALUES: UserFormValues = {
  username: '',
  display_name: '',
  password: '',
  role: 1, // Default to common user
  quota_dollars: 0,
  group: DEFAULT_GROUP,
  remark: '',
  // Filled against the backend catalog at render time; see UsersMutateDrawer.
  admin_permissions: {},
}

// ============================================================================
// Form Data Transformation
// ============================================================================

/**
 * Transform form data to API payload
 */
export function transformFormDataToPayload(
  data: UserFormValues,
  userId?: number,
  catalog?: PermissionCatalog
): UserFormData & { id?: number } {
  const payload: UserFormData & { id?: number } = {
    username: data.username,
    display_name: data.display_name || data.username,
    password: data.password || undefined,
  }

  const role = userId === undefined ? data.role || 1 : (data.role ?? 0)

  // Only send the permission matrix when the target is an admin and the catalog
  // is available; without the catalog we cannot build a full matrix, so we omit
  // the field (the backend then leaves existing permissions untouched).
  if (role >= ROLE.ADMIN && catalog) {
    payload.admin_permissions = normalizeAdminPermissions(
      data.admin_permissions as AdminPermissionMatrix | undefined,
      catalog
    )
  }

  // For create: only send required fields
  if (userId === undefined) {
    payload.role = role
  } else {
    // For update: quota is adjusted atomically via /api/user/manage, not sent here
    payload.group = data.group
    payload.group_access = data.group_access
    payload.remark = data.remark || undefined
    payload.id = userId
  }

  return payload
}

/**
 * Transform user data to form defaults. The admin permission matrix is passed
 * through as-is (the backend already returns a full matrix); it is filled against
 * the catalog at render time in UsersMutateDrawer.
 */
export function transformUserToFormDefaults(user: User): UserFormValues {
  return {
    username: user.username,
    display_name: user.display_name,
    password: '',
    role: user.role,
    quota_dollars: quotaUnitsToDollars(user.quota),
    daily_quota_dollars: quotaUnitsToDollars(user.daily_quota_limit ?? 0),
    channelLimits: user.channel_daily_quotas?.map((entry) => ({
      channelId: entry.channel_id,
      name: entry.name,
      amount: quotaUnitsToDollars(entry.limit),
    })),
    minute_billing_dynamic: user.minute_billing_dynamic,
    request_trace_errors_only: user.request_trace_errors_only,
    minute_billing_dollars:
      user.minute_billing_limit === undefined
        ? undefined
        : quotaUnitsToDollars(user.minute_billing_limit),
    group: user.group || DEFAULT_GROUP,
    remark: user.remark || '',
    group_access: user.group_access,
    // Keep node IDs as values. A dot in a hostname must not become a form path.
    nodeLimits: Object.entries(user.node_concurrency_limits ?? {}).map(
      ([node, limit]) => ({ node, limit })
    ),
    admin_permissions: user.admin_permissions ?? {},
  }
}
