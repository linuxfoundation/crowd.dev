import { isCancellation, log, proxyActivities } from '@temporalio/workflow'

import type * as activities from '../activities/gerritTeardownActivities'

const activity = proxyActivities<typeof activities>({
  startToCloseTimeout: '10 minutes',
  retry: {
    maximumAttempts: 3,
    backoffCoefficient: 2,
  },
})

export interface IGerritTeardownSweepSummary {
  integrations: number
  tornDown: number
  failed: number
}

export async function gerritTeardownSweep(): Promise<IGerritTeardownSweepSummary> {
  const integrationIds = await activity.listDeletedGerritIntegrationsWithLiveUnits()
  const summary: IGerritTeardownSweepSummary = {
    integrations: integrationIds.length,
    tornDown: 0,
    failed: 0,
  }

  for (const integrationId of integrationIds) {
    summary[(await teardownIntegration(integrationId)) ? 'tornDown' : 'failed'] += 1
  }

  log.info('gerrit teardown sweep complete', { ...summary })
  return summary
}

async function teardownIntegration(integrationId: string): Promise<boolean> {
  try {
    await activity.teardownGerritIntegration(integrationId)
    return true
  } catch (err) {
    if (isCancellation(err)) {
      throw err
    }
    log.error('gerrit teardown sweep integration failed', {
      integrationId,
      error: err instanceof Error ? err.message : String(err),
    })
    return false
  }
}
