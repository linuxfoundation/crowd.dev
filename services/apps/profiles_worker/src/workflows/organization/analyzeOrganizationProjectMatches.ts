import { executeChild, isCancellation, proxyActivities } from '@temporalio/workflow'

import { TemporalWorkflowId } from '@crowd/types'

import * as activities from '../../activities'
import { AnalyzeOrganizationProjectMatchesInput } from '../../types/organization'
import { organizationProjectMatchAnalysisWithLLM } from './organizationProjectMatchAnalysisWithLLM'

const DEFAULT_LIMIT = 20

const { getOrganizationProjectMatchesToAnalyze } = proxyActivities<typeof activities>({
  startToCloseTimeout: '5 minutes',
  retry: { maximumAttempts: 5 },
})

export async function analyzeOrganizationProjectMatches(
  args: AnalyzeOrganizationProjectMatchesInput = {},
): Promise<number> {
  const limit = args.limit && args.limit > 0 ? args.limit : DEFAULT_LIMIT
  const matches = await getOrganizationProjectMatchesToAnalyze(limit)

  for (const match of matches) {
    try {
      await executeChild(organizationProjectMatchAnalysisWithLLM, {
        workflowId: `${TemporalWorkflowId.ORGANIZATION_PROJECT_MATCH_ANALYSIS_WITH_LLM}/${match.id}`,
        args: [
          { matchId: match.id, organizationId: match.organizationId, segmentId: match.segmentId },
        ],
      })
    } catch (error) {
      // One match that fails must not hold back the ones after it: the child run keeps the failure.
      if (isCancellation(error)) {
        throw error
      }
    }
  }

  return matches.length
}
