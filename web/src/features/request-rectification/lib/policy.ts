import { z } from 'zod'

import type { PolicyConfig } from '@/features/system-settings/request-policies/api'
import { api } from '@/lib/api'
import { requireServerSuccess } from '@/lib/server-error-message'

import { rules } from '../rules'

export const ruleMode = z.enum(['apply', 'observe', 'off'])
export const settingsSchema = z.object({
  enabled: z.boolean(),
  modes: z.record(z.string(), ruleMode),
})
export type Settings = z.infer<typeof settingsSchema>
export type Mode = z.infer<typeof ruleMode>
export type RuleActivity = {
  applied: number
  execution_failed?: number
  skipped?: number
  accepted?: number
  rejected?: number
  unconfirmed?: number
  acceptance_rate?: number | null
  limited?: number
  observed: number
  succeeded: number
  failed: number
  canceled: number
  success_rate: number | null
  last_at: number
}
export type ActivityTotals = {
  scanned: number
  execution_errors?: number
  matched: number
  last_log_at: number
  p95_us: number | null
  rules: Record<string, RuleActivity>
}
export type Activity = ActivityTotals & {
  ready: boolean
  as_of: number
  stale: boolean
  nodes: (ActivityTotals & { node: string })[]
}

export function readSettings(config: PolicyConfig): Settings | null {
  const enabled = config?.options?.['rectification.enabled']
  if (enabled !== 'true' && enabled !== 'false') return null
  const result = settingsSchema.safeParse({
    enabled: enabled === 'true',
    modes: Object.fromEntries(
      rules.map((rule) => [rule.id, config.options[`rectification.${rule.id}`]])
    ),
  })
  return result.success ? result.data : null
}

// Only persist edited options. Other administrators may be changing retry,
// affinity or health settings through the same API.
export function changes(
  before: Settings,
  after: Settings
): Record<string, string> {
  const patch: Record<string, string> = {}
  if (before.enabled !== after.enabled) {
    patch['rectification.enabled'] = String(after.enabled)
  }
  for (const rule of rules) {
    const mode = after.modes[rule.id]
    if (before.modes[rule.id] !== mode) patch[`rectification.${rule.id}`] = mode
  }
  return patch
}

export async function getActivity(signal: AbortSignal): Promise<Activity> {
  const response = await api.get<{
    success: boolean
    data: Activity
    message?: string
  }>('/api/option/request_policy/rectification_activity', { signal })
  return requireServerSuccess(response.data).data
}
