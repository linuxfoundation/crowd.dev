import { ScheduleAlreadyRunning, ScheduleOverlapPolicy } from '@temporalio/client'

import { svc } from '../main'
import { staleGitLocksSweep } from '../workflows/staleGitLocksSweep'

export async function scheduleStaleGitLocksSweep(): Promise<void> {
  try {
    await svc.temporal.schedule.create({
      scheduleId: 'connectors-stale-git-locks-sweep',
      spec: {
        intervals: [{ every: '1 hour' }],
      },
      policies: {
        overlap: ScheduleOverlapPolicy.SKIP,
        catchupWindow: '1 hour',
      },
      action: {
        type: 'startWorkflow',
        workflowType: staleGitLocksSweep,
        taskQueue: 'connectors',
        workflowExecutionTimeout: '30 minutes',
      },
    })
  } catch (err) {
    if (err instanceof ScheduleAlreadyRunning) {
      svc.log.info('Stale git locks sweep schedule already registered in Temporal.')
    } else {
      throw new Error(err)
    }
  }
}
