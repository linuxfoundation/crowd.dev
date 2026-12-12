import { ScheduleAlreadyRunning, ScheduleOverlapPolicy } from '@temporalio/client'

import { ServiceWorker } from '@crowd/archetype-worker'

import { discoverScarfLfxRuns } from '../workflows'

const SCHEDULE_ID = 'scarf-lfx-discovery'

function scheduleAction() {
  return {
    type: 'startWorkflow' as const,
    workflowType: discoverScarfLfxRuns,
    taskQueue: 'scarf-lfx-import',
    // Discovery lists _SUCCESS markers and starts child workflows; it does not wait for
    // the imports. No workflow retry: the next pass runs 5 minutes later anyway.
    workflowExecutionTimeout: '15 minutes',
  }
}

// Registers the Scarf LFX discovery schedule, or reconciles its action if it already exists.
// Takes the scarf-lfx-import worker's own ServiceWorker (see bin/scarf-lfx-import.ts).
export async function scheduleScarfLfxDiscovery(svc: ServiceWorker): Promise<void> {
  const { temporal } = svc
  if (!temporal) throw new Error('Temporal client not initialized')

  try {
    await temporal.schedule.create({
      scheduleId: SCHEDULE_ID,
      spec: {
        cronExpressions: ['*/5 * * * *'],
      },
      policies: {
        // A slow S3 listing must not stack a second discovery pass on top of the first.
        overlap: ScheduleOverlapPolicy.SKIP,
        catchupWindow: '1 minute',
      },
      action: scheduleAction(),
    })
  } catch (err) {
    if (err instanceof ScheduleAlreadyRunning) {
      svc.log.info(`Schedule ${SCHEDULE_ID} already exists, reconciling action.`)
      const handle = temporal.schedule.getHandle(SCHEDULE_ID)
      await handle.update((prev) => ({
        ...prev,
        policies: {
          ...prev.policies,
          overlap: ScheduleOverlapPolicy.SKIP,
        },
        action: scheduleAction(),
      }))
    } else {
      throw err
    }
  }
}
