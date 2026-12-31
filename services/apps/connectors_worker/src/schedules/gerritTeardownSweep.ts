import { ScheduleAlreadyRunning, ScheduleOverlapPolicy } from '@temporalio/client'

import { svc } from '../main'
import { gerritTeardownSweep } from '../workflows/gerritTeardownSweep'

export async function scheduleGerritTeardownSweep(): Promise<void> {
  try {
    await svc.temporal.schedule.create({
      scheduleId: 'connectors-gerrit-teardown-sweep',
      spec: {
        calendars: [{ hour: 5, minute: 30 }],
      },
      policies: {
        overlap: ScheduleOverlapPolicy.SKIP,
        catchupWindow: '1 hour',
      },
      action: {
        type: 'startWorkflow',
        workflowType: gerritTeardownSweep,
        taskQueue: 'connectors',
        workflowExecutionTimeout: '4 hours',
      },
    })
  } catch (err) {
    if (err instanceof ScheduleAlreadyRunning) {
      svc.log.info('Gerrit teardown sweep schedule already registered in Temporal.')
    } else {
      throw new Error(err)
    }
  }
}
