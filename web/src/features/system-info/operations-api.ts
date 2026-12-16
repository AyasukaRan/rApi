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

import type { VerificationOperation } from '@/features/auth/secure-verification/types'
import { api } from '@/lib/api'
import {
  createServerError,
  requireServerSuccess,
} from '@/lib/server-error-message'

const identifier = z.string().regex(/^[A-Za-z0-9][A-Za-z0-9_.-]{0,95}$/)
const count = z.number().int().nonnegative().max(Number.MAX_SAFE_INTEGER)
const actionSchema = z.enum(['apply', 'pause', 'resume', 'rollback'])

export const operationTargetSchema = z.object({
  target_id: identifier,
  node_name: z.string(),
  component: z.string(),
  lane: z.string(),
  adapter: z.enum(['static_web', 'observe', 'home_runtime']).optional(),
  current_version: z.string().nullable(),
  active_instance: z.string().nullable(),
  last_seen_at: count.nullable(),
  runtime_state: z
    .enum(['starting', 'ready', 'draining', 'stopped'])
    .nullable(),
  active_requests: count.nullable(),
  capabilities: z.array(z.string()),
  blocked_reason: z.string().nullable(),
})
const releaseSchema = z.object({
  release_id: identifier,
  version: z.string(),
  artifact_digest: z.string(),
  compatible: z.boolean(),
  blocked_reason: z.string().nullable(),
})
export const operationRunSchema = z.object({
  run_id: identifier,
  target_id: identifier,
  node_name: z.string(),
  component: z.string(),
  lane: z.string(),
  release_id: identifier,
  from_version: z.string().nullable(),
  to_version: z.string(),
  direction: z.enum(['apply', 'rollback']),
  status: z.enum([
    'ready',
    'paused',
    'running',
    'failed',
    'completed',
    'rolled_back',
    'reconciliation_required',
  ]),
  phase: z.string(),
  revision: count,
  actor_id: count,
  created_at: count,
  updated_at: count,
  gate_checks: z.array(
    z.object({ name: z.string(), passed: z.boolean(), code: z.string() })
  ),
  pending_requests: count.nullable(),
  pending_connections: count.nullable(),
  last_error_code: z.string().nullable(),
  allowed_actions: z.array(actionSchema),
  events: z.array(
    z.object({
      action: z.string(),
      actor_id: count.nullable(),
      at: count,
      phase: z.string(),
    })
  ),
})
export type OperationTarget = z.infer<typeof operationTargetSchema>
export type OperationRun = z.infer<typeof operationRunSchema>
export type OperationAction = z.infer<typeof actionSchema>
export type OperationContext = Extract<
  VerificationOperation,
  { scope: 'operations.release' }
>['context']

function operationsResponse<T>(data: unknown, schema: z.ZodType<T>) {
  const parsed = z
    .object({
      success: z.literal(true),
      enabled: z.boolean().optional(),
      data: schema,
    })
    .safeParse(requireServerSuccess(data))
  if (!parsed.success) {
    throw createServerError({
      message: 'Operations service returned an invalid response.',
    })
  }
  return parsed.data
}

export async function getOperationTargets(signal?: AbortSignal) {
  const response = await api.get('/api/operations/targets', {
    signal,
    disableDuplicate: true,
  })
  return operationsResponse(response.data, z.array(operationTargetSchema))
}

export async function getOperationReleases(
  targetId: string,
  signal?: AbortSignal
) {
  const response = await api.get('/api/operations/releases', {
    params: { target_id: identifier.parse(targetId) },
    signal,
    disableDuplicate: true,
  })
  return operationsResponse(response.data, z.array(releaseSchema)).data
}

export async function getOperationRuns(signal?: AbortSignal) {
  const response = await api.get('/api/operations/runs', {
    signal,
    disableDuplicate: true,
  })
  return operationsResponse(response.data, z.array(operationRunSchema)).data
}

export async function createOperationRun(input: {
  target_id: string
  release_id: string
  expected_instance: string
  request_id: string
}) {
  const response = await api.post('/api/operations/runs', input, {
    headers: {
      'X-Operations-Request': '1',
      'Content-Type': 'application/json',
    },
    singleUseAuthorization: true,
  })
  return operationsResponse(response.data, operationRunSchema).data
}

export async function actOnOperationRun(
  context: OperationContext,
  proofToken: string
) {
  const response = await api.post(
    `/api/operations/runs/${identifier.parse(context.run_id)}/actions`,
    {
      action: context.action,
      expected_revision: context.expected_revision,
      request_id: context.request_id,
    },
    {
      headers: {
        'X-Operations-Request': '1',
        'Content-Type': 'application/json',
        'X-Security-Proof': proofToken,
      },
      singleUseAuthorization: true,
    }
  )
  return operationsResponse(response.data, operationRunSchema).data
}
