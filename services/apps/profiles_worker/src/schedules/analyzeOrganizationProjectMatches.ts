import { ScheduleAlreadyRunning, ScheduleOverlapPolicy } from '@temporalio/client'

import { svc } from '../main'
import { analyzeOrganizationProjectMatches } from '../workflows/organization/analyzeOrganizationProjectMatches'

export const scheduleAnalyzeOrganizationProjectMatches = async () => {
  try {
    await svc.temporal.schedule.create({
      scheduleId: 'analyze-organization-project-matches',
      spec: {
        cronExpressions: ['0 5 * * *'],
      },
      policies: {
        overlap: ScheduleOverlapPolicy.SKIP,
        catchupWindow: '1 minute',
      },
      action: {
        type: 'startWorkflow',
        workflowType: analyzeOrganizationProjectMatches,
        taskQueue: 'profiles',
        args: [{}],
      },
    })
  } catch (err) {
    if (err instanceof ScheduleAlreadyRunning) {
      svc.log.info('Schedule already registered in Temporal.')
      svc.log.info('Configuration may have changed since. Please make sure they are in sync.')
    } else {
      throw new Error(err)
    }
  }
}
