import { isCancellation, proxyActivities } from '@temporalio/workflow'

import type { OrganizationProjectMatchEvidence } from '@crowd/data-access-layer/src/organizations'
import { LlmQueryType } from '@crowd/types'

import * as activities from '../../activities'
import {
  buildProjectMatchAnalysisPrompt,
  toProjectMatchRecommendation,
  unsureProjectMatchRecommendation,
} from '../../organization/projectMatchAnalysis'
import { OrganizationProjectMatchAnalysisInput } from '../../types/organization'

const { getOrganizationProjectMatchEvidence, recordOrganizationProjectMatchRecommendation } =
  proxyActivities<typeof activities>({
    startToCloseTimeout: '5 minutes',
    retry: { maximumAttempts: 5 },
  })

const { getLLMResult } = proxyActivities<typeof activities>({
  startToCloseTimeout: '15 minutes',
  retry: { maximumAttempts: 3, nonRetryableErrorTypes: ['LlmResponseTruncatedError'] },
})

export async function organizationProjectMatchAnalysisWithLLM(
  match: OrganizationProjectMatchAnalysisInput,
): Promise<boolean> {
  let evidence: OrganizationProjectMatchEvidence | null
  try {
    evidence = await getOrganizationProjectMatchEvidence(match)
  } catch (error) {
    if (isCancellation(error)) {
      throw error
    }
    return recordOrganizationProjectMatchRecommendation(
      match.matchId,
      unsureProjectMatchRecommendation('The evidence could not be gathered.', null),
    )
  }

  if (!evidence) {
    return recordOrganizationProjectMatchRecommendation(
      match.matchId,
      unsureProjectMatchRecommendation('The organization or the project no longer exists.', null),
    )
  }

  let answer: string | undefined
  try {
    const llm = await getLLMResult(
      LlmQueryType.ORGANIZATION_PROJECT_MATCH_ANALYSIS,
      buildProjectMatchAnalysisPrompt(evidence),
      match.organizationId,
    )
    if (!llm) {
      return false
    }
    answer = llm.answer
  } catch (error) {
    if (isCancellation(error)) {
      throw error
    }
    // An analysis that keeps failing must still leave a recommendation, or the match stays first
    // in the queue and holds every later one back.
    return recordOrganizationProjectMatchRecommendation(
      match.matchId,
      unsureProjectMatchRecommendation('The analysis failed.', evidence),
    )
  }

  return recordOrganizationProjectMatchRecommendation(
    match.matchId,
    toProjectMatchRecommendation(answer, evidence),
  )
}
