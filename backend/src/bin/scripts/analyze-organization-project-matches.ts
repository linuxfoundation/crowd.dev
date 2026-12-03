import commandLineArgs from 'command-line-args'

import { TEMPORAL_CONFIG } from '@/conf'
import { DEFAULT_TENANT_ID } from '@crowd/common'
import { getServiceLogger } from '@crowd/logging'
import { getTemporalClient } from '@crowd/temporal'
import { TemporalWorkflowId } from '@crowd/types'

const DEFAULT_LIMIT = 5

const log = getServiceLogger()

const options = [
  {
    name: 'limit',
    alias: 'l',
    type: Number,
    description: `How many pending matches to analyze, oldest first (default ${DEFAULT_LIMIT}).`,
  },
  {
    name: 'help',
    alias: 'h',
    type: Boolean,
    description: 'Print this usage guide.',
  },
]

const parameters = commandLineArgs(options, {
  argv: process.argv.slice(2).filter((argument) => argument !== '--'),
})

setImmediate(async () => {
  if (parameters.help) {
    log.info({ options }, 'Starts the analysis of pending organization project matches.')
    process.exit(0)
  }

  const limit = parameters.limit > 0 ? parameters.limit : DEFAULT_LIMIT
  const workflowId = `${TemporalWorkflowId.ORGANIZATION_PROJECT_MATCH_ANALYSIS_WITH_LLM}/manual/${new Date().toISOString()}`

  const temporal = await getTemporalClient(TEMPORAL_CONFIG)

  log.info({ limit, workflowId }, 'Starting the analysis of organization project matches!')

  try {
    await temporal.workflow.start('analyzeOrganizationProjectMatches', {
      taskQueue: 'profiles',
      workflowId,
      retry: {
        maximumAttempts: 1,
      },
      args: [{ limit }],
      searchAttributes: {
        TenantId: [DEFAULT_TENANT_ID],
      },
    })

    const analyzed = await temporal.workflow.result(workflowId)
    log.info({ analyzed, workflowId }, 'Analysis finished!')
  } catch (err) {
    log.error({ err, workflowId }, 'The analysis of organization project matches failed!')
    process.exit(1)
  }

  process.exit(0)
})
