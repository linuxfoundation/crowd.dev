import { ApplicationFailure, log, patched, proxyActivities } from '@temporalio/workflow'

import type * as activities from '../activities/octolensDiscoveryActivities'
import type { IOctolensWorkspaceDiscoveryResult } from '../activities/octolensDiscoveryActivities'

// One retry only: a failed run (Octolens down, rate limited) is simply retried by the next hourly
// run, and every request here counts against that workspace key's 500/hour budget.
const activity = proxyActivities<typeof activities>({
  startToCloseTimeout: '5 minutes',
  retry: { maximumAttempts: 2, backoffCoefficient: 2 },
})

// Three config requests, each up to four 30-second attempts, fit in one attempt's deadline.
const workspaceActivity = proxyActivities<typeof activities>({
  startToCloseTimeout: '8 minutes',
  retry: {
    maximumAttempts: 2,
    backoffCoefficient: 2,
    nonRetryableErrorTypes: ['ProviderAuthError'],
  },
})

const HOUR_MS = 60 * 60 * 1000

export async function octolensDiscovery(): Promise<void> {
  // Runs started before per-workspace activities shipped replay their single activity.
  if (!patched('issue-1238-per-workspace-discovery')) {
    await workspaceActivity.runOctolensDiscovery()
    return
  }

  const { anchorId, workspaces } = await activity.prepareOctolensDiscovery()
  if (!anchorId || workspaces.length === 0) {
    return
  }

  // Starts at a different workspace each hour, so one that keeps hanging until the workflow's
  // deadline can't keep the ones after it from being discovered.
  const start = Math.floor(Date.now() / HOUR_MS) % workspaces.length
  const ordered = [...workspaces.slice(start), ...workspaces.slice(0, start)]

  const results: (IOctolensWorkspaceDiscoveryResult | { workspace: string; error: string })[] = []
  let reconciled = false
  let failures = 0
  for (const workspace of ordered) {
    try {
      const result = await workspaceActivity.discoverOctolensWorkspace(anchorId, workspace)
      reconciled ||= result.reconciled
      results.push(result)
    } catch (err) {
      failures += 1
      const error = (err as { cause?: Error }).cause?.message ?? (err as Error).message
      log.warn('octolens discovery: workspace failed, skipping it', { workspace, error })
      results.push({ workspace, error })
    }
  }

  if (reconciled) {
    await activity.finishOctolensDiscovery()
  }
  log.info('octolens discovery run complete', { workspaces: results })

  // Nothing worked at all: fail the run so Temporal shows it, as a single-workspace run always did.
  if (failures === workspaces.length) {
    throw ApplicationFailure.create({
      message: `octolens discovery failed for every workspace (${workspaces.join(', ')})`,
      nonRetryable: true,
    })
  }
}
