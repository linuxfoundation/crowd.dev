import { proxyActivities } from '@temporalio/workflow'

import type { OrganizationProjectMatchRecommendationInput } from '@crowd/data-access-layer/src/organizations'
import { LlmQueryType } from '@crowd/types'

import * as activities from '../../activities'
import {
  buildProjectMatchAnalysisPrompt,
  toProjectMatchRecommendation,
} from '../../organization/projectMatchAnalysis'
import { OrganizationProjectMatchPreviewInput } from '../../types/organization'

const { getOrganizationProjectMatchEvidenceFromReplica } = proxyActivities<typeof activities>({
  startToCloseTimeout: '5 minutes',
  retry: { maximumAttempts: 3 },
})

const { getLLMResult } = proxyActivities<typeof activities>({
  startToCloseTimeout: '15 minutes',
  retry: { maximumAttempts: 3, nonRetryableErrorTypes: ['LlmResponseTruncatedError'] },
})

const DO_NOT_SAVE_PROMPT_HISTORY = false

export async function previewOrganizationProjectMatchAnalysis(
  pair: OrganizationProjectMatchPreviewInput,
): Promise<OrganizationProjectMatchRecommendationInput | null> {
  const evidence = await getOrganizationProjectMatchEvidenceFromReplica(pair)

  if (!evidence) {
    return null
  }

  const llm = await getLLMResult(
    LlmQueryType.ORGANIZATION_PROJECT_MATCH_ANALYSIS,
    buildProjectMatchAnalysisPrompt(evidence),
    pair.organizationId,
    DO_NOT_SAVE_PROMPT_HISTORY,
  )

  if (!llm) {
    return null
  }

  return toProjectMatchRecommendation(llm.answer, evidence)
}
