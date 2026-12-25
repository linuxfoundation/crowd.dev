import { proxyActivities } from '@temporalio/workflow'

import type * as activities from '../activities/staleGitLocksActivities'

const activity = proxyActivities<typeof activities>({
  startToCloseTimeout: '2 minutes',
  retry: {
    initialInterval: '10 seconds',
    backoffCoefficient: 2,
    maximumAttempts: 3,
  },
})

export async function staleGitLocksSweep(): Promise<void> {
  await activity.sweepStaleGitLocks()
}
