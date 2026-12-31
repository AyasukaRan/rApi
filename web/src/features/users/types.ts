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

import type { AdminPermissionMatrix } from '@/lib/admin-permissions'

// ============================================================================
// User Schema & Types
// ============================================================================

/** User status: 1 = enabled, 2 = disabled, 3+ = other states */
export const userStatusSchema = z.number()
export type UserStatus = z.infer<typeof userStatusSchema>

/** User role: 1 = common user, 10 = admin, 100 = root */
export const userRoleSchema = z.number()
export type UserRole = z.infer<typeof userRoleSchema>

export const userSubscriptionSummarySchema = z.object({
  id: z.number(),
  plan_id: z.number(),
  plan_title: z.string(),
  free_allowance: z.boolean().optional(),
  applicable_models: z.string().optional(),
  amount_used: z.number(),
  amount_total: z.number(),
  next_reset_time: z.number(),
  last_reset_time: z.number(),
  end_time: z.number(),
})
export type UserSubscriptionSummary = z.infer<
  typeof userSubscriptionSummarySchema
>

export const userGroupAccessSchema = z.object({
  mode: z.enum(['inherit', 'restricted']),
  groups: z.array(z.string()),
})
export type UserGroupAccess = z.infer<typeof userGroupAccessSchema>

const userDailyQuotaSchema = z.object({
  day: z.number(),
  reset_at: z.number(),
  limit: z.number(),
  used: z.number(),
  reserved: z.number(),
  remaining: z.number().nullable(),
  ready: z.boolean(),
  synced_at: z.number().optional(),
})

export const userSchema = z.object({
  id: z.number(),
  username: z.string(),
  display_name: z.string(),
  password: z.string().optional(),
  github_id: z.string().optional(),
  oidc_id: z.string().optional(),
  wechat_id: z.string().optional(),
  telegram_id: z.string().optional(),
  email: z.string().optional(),
  quota: z.number(),
  used_quota: z.number(),
  daily_quota_limit: z.number().optional(),
  channel_daily_quotas: z
    .array(
      z.object({
        channel_id: z.number().int().positive(),
        name: z.string(),
        limit: z.number().int().nonnegative(),
        used: z.number().int(),
        reserved: z.number().int().nonnegative(),
      })
    )
    .optional(),
  minute_billing_limit: z.number().int().nonnegative().optional(),
  minute_billing_dynamic: z.boolean().optional(),
  request_trace_errors_only: z.boolean().optional(),
  minute_billing_usage: z
    .object({
      used: z.number().int().nonnegative(),
      target: z.number().int().nonnegative(),
      weighted: z.boolean(),
      observed_at: z.number().int(),
    })
    .optional(),
  daily_quota: userDailyQuotaSchema.nullable().optional(),
  subscriptions: z.array(userSubscriptionSummarySchema).optional(),
  request_count: z.number(),
  group: z.string(),
  linux_do_id: z.string().optional(),
  status: userStatusSchema,
  role: userRoleSchema,
  created_at: z.number().optional(),
  updated_at: z.number().optional(),
  last_login_at: z.number().optional(),
  DeletedAt: z.any().nullable().optional(),
  remark: z.string().optional(),
  group_access: userGroupAccessSchema.optional(),
  node_concurrency_limits: z
    .record(z.string(), z.number().int().nonnegative())
    .optional(),
  admin_permissions: z
    .record(z.string(), z.record(z.string(), z.boolean()))
    .optional(),
})
export type User = z.infer<typeof userSchema>

export const userListSchema = z.array(userSchema)

// ============================================================================
// API Request/Response Types
// ============================================================================

/** Generic API response */
export interface ApiResponse<T = unknown> {
  success: boolean
  message?: string
  data?: T
}

export type UserSortBy =
  | 'id'
  | 'username'
  | 'quota'
  | 'group'
  | 'created_at'
  | 'last_login_at'

export type UserSortOrder = 'asc' | 'desc'

export interface GetUsersParams {
  p?: number
  page_size?: number
  sort_by?: UserSortBy
  sort_order?: UserSortOrder
}

export interface GetUsersResponse {
  success: boolean
  message?: string
  data?: {
    items: User[]
    total: number
    page: number
    page_size: number
  }
}

export interface SearchUsersParams {
  keyword?: string
  group?: string
  role?: string
  status?: string
  p?: number
  page_size?: number
  sort_by?: UserSortBy
  sort_order?: UserSortOrder
}

export interface UserFormData {
  username: string
  display_name: string
  password?: string
  role?: number // Only used when creating user
  quota?: number // Only used when updating user
  daily_quota_limit?: number // Admin-only update; 0 disables the daily limit
  channel_daily_limits?: Record<string, number>
  minute_billing_limit?: number // Root only, quota units across all nodes
  minute_billing_dynamic?: boolean
  request_trace_errors_only?: boolean
  group?: string // Only used when updating user
  remark?: string // Only used when updating user
  group_access?: UserGroupAccess
  node_concurrency_limits?: Record<string, number>
  admin_permissions?: AdminPermissionMatrix
}

export type ManageUserAction =
  | 'promote'
  | 'demote'
  | 'enable'
  | 'disable'
  | 'delete'
  | 'add_quota'

export type QuotaAdjustMode = 'add' | 'subtract' | 'override'

export interface ManageUserQuotaPayload {
  id: number
  action: 'add_quota'
  mode: QuotaAdjustMode
  value: number
}

// ============================================================================
// Dialog Types
// ============================================================================

export type UsersDialogType = 'create' | 'update' | 'delete' | 'subscriptions'
