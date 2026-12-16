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
import type { TFunction } from 'i18next'

export function operationsLabels(t: TFunction): Record<string, string> {
  return {
    apply: t('Publish release'),
    rollback: t('Roll back release'),
    pause: t('Pause'),
    resume: t('Resume'),
    ready: t('Ready'),
    paused: t('Paused'),
    running: t('Running'),
    failed: t('Failed'),
    completed: t('Completed'),
    rolled_back: t('Rolled back'),
    reconciliation_required: t('Reconciliation required'),
    preflight: t('Release preflight'),
    checking: t('Checking'),
    switching: t('Switching release'),
    draining: t('Draining'),
    rolling_back: t('Rolling back'),
    finished: t('Finished'),
    create: t('Release preflight'),
    activation_started: t('Switching release'),
    service_restarted: t('Operations service restarted.'),
    execution_failed: t('Release execution failed.'),
    preflight_passed: t('Passed'),
    canary_pause_required: t(
      'Canary sampling will be paused before the full release preflight.'
    ),
    preflight_unavailable: t('Release preflight is unavailable.'),
    unsafe_path: t('Operations configuration is not trusted.'),
    unsafe_permissions: t('Operations configuration is not trusted.'),
    invalid_artifact: t('Release artifact is invalid.'),
    artifact_changed: t('Release artifact changed.'),
    current_not_reported: t('Current release is not reported.'),
    current_not_registered: t('Current release is not registered.'),
    current_digest_mismatch: t('Current release artifact changed.'),
    target_read_only: t('Release execution is not available for this target.'),
    instance_changed: t('The active instance changed.'),
    already_active: t('Release is already active.'),
    configuration_changed: t('Operations target configuration changed.'),
    reconciliation_blocked: t(
      'Current release does not match the recorded operation.'
    ),
    activation_unconfirmed: t('Release activation could not be verified.'),
  }
}
