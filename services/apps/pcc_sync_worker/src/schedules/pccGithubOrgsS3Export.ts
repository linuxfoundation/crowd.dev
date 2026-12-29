import { ScheduleAlreadyRunning, ScheduleOverlapPolicy } from '@temporalio/client'

import { SlackChannel, SlackPersona, sendSlackNotification } from '@crowd/slack'

import { svc } from '../main'
import { pccGithubOrgsS3ExportScheduler } from '../workflows'

export const schedulePccGithubOrgsS3Export = async () => {
  try {
    await svc.temporal.schedule.create({
      scheduleId: 'pcc-github-orgs-s3-export',
      spec: {
        // Run at 02:00 every day, after the PCC project sync of 01:00 has created new projects
        cronExpressions: ['00 2 * * *'],
      },
      policies: {
        overlap: ScheduleOverlapPolicy.SKIP,
        catchupWindow: '1 minute',
      },
      action: {
        type: 'startWorkflow',
        workflowType: pccGithubOrgsS3ExportScheduler,
        taskQueue: 'pccSync',
        retry: {
          initialInterval: '15 seconds',
          backoffCoefficient: 2,
          maximumAttempts: 3,
        },
        args: [],
      },
    })
  } catch (err) {
    if (err instanceof ScheduleAlreadyRunning) {
      svc.log.info('PCC GitHub orgs export schedule already registered in Temporal.')
      svc.log.info('Configuration may have changed since. Please make sure they are in sync.')
    } else {
      svc.log.error({ err }, 'Failed to create pcc-github-orgs-s3-export schedule')
      sendSlackNotification(
        SlackChannel.CDP_INTEGRATIONS_ALERTS,
        SlackPersona.ERROR_REPORTER,
        'PCC GitHub Orgs S3 Export Schedule Failed',
        `Failed to create the \`pcc-github-orgs-s3-export\` Temporal schedule.\n\n*Error:* ${err instanceof Error ? err.message : String(err)}`,
      )
    }
  }
}
