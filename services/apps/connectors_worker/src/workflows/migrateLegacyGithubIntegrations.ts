import { ApplicationFailure, log, proxyActivities, sleep } from '@temporalio/workflow'

import type * as activities from '../activities/legacyGithubMigrationActivities'
import type { LegacyGithubMigrationSkipReason } from '../activities/legacyGithubMigrationActivities'

const DEFAULT_DELAY_SECONDS = 60

const { listLegacyGithubIntegrationsToMigrate, prepareLegacyGithubMigration } = proxyActivities<
  typeof activities
>({
  startToCloseTimeout: '2 minutes',
  retry: {
    maximumAttempts: 3,
    backoffCoefficient: 2,
  },
})

const { disconnectLegacyGithubIntegration, connectGithubNangoIntegration } = proxyActivities<
  typeof activities
>({
  startToCloseTimeout: '15 minutes',
  // A retry must not overlap a backend request that outlived its client: the activities see only committed rows.
  retry: {
    initialInterval: '15 minutes',
    maximumAttempts: 3,
    backoffCoefficient: 1,
  },
})

export interface IMigrateLegacyGithubIntegrationsInput {
  limit: number
  delaySeconds?: number
  integrationIds?: string[]
}

export interface IMigrateLegacyGithubIntegrationsSummary {
  selected: number
  migrated: number
  skipped: Array<{ integrationId: string; reason: LegacyGithubMigrationSkipReason }>
}

function isWholeNumber(value: unknown, min: number): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= min
}

export async function migrateLegacyGithubIntegrations(
  input: IMigrateLegacyGithubIntegrationsInput,
): Promise<IMigrateLegacyGithubIntegrationsSummary> {
  const { limit, delaySeconds = DEFAULT_DELAY_SECONDS, integrationIds } = input
  if (!isWholeNumber(limit, 1) || !isWholeNumber(delaySeconds, 0)) {
    throw ApplicationFailure.nonRetryable(
      'limit must be a whole number of at least 1 and delaySeconds a whole number of at least 0',
    )
  }
  if (integrationIds !== undefined && integrationIds.length === 0) {
    throw ApplicationFailure.nonRetryable('integrationIds must not be empty when given')
  }

  const integrations = await listLegacyGithubIntegrationsToMigrate({ limit, integrationIds })
  const summary: IMigrateLegacyGithubIntegrationsSummary = {
    selected: integrations.length,
    migrated: 0,
    skipped: [],
  }

  let pauseBeforeNext = false
  for (const { id: integrationId } of integrations) {
    if (pauseBeforeNext) {
      await sleep(delaySeconds * 1000)
      pauseBeforeNext = false
    }

    const prepared = await prepareLegacyGithubMigration({ integrationId })
    if (prepared.status === 'skipped') {
      log.warn('legacy github integration skipped', { integrationId, reason: prepared.reason })
      summary.skipped.push({ integrationId, reason: prepared.reason })
      continue
    }

    const { segmentId, payload } = prepared
    await disconnectLegacyGithubIntegration({ integrationId, segmentId })
    await connectGithubNangoIntegration({ legacyIntegrationId: integrationId, segmentId, payload })
    summary.migrated += 1
    pauseBeforeNext = true
  }

  log.info('legacy github integrations migration complete', {
    selected: summary.selected,
    migrated: summary.migrated,
    skipped: summary.skipped.length,
  })
  return summary
}
