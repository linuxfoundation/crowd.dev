import { proxyActivities } from '@temporalio/workflow'

import type * as activities from '../activities/githubOrgsExportActivity'

const { executeGithubOrgsExport } = proxyActivities<typeof activities>({
  startToCloseTimeout: '1 hour',
  retry: {
    initialInterval: '2s',
    backoffCoefficient: 2,
    maximumInterval: '60s',
    maximumAttempts: 3,
  },
})

export async function pccGithubOrgsS3ExportScheduler(): Promise<void> {
  await executeGithubOrgsExport()
}
