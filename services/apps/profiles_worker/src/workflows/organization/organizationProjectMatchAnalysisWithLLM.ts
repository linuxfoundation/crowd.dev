import { isCancellation, proxyActivities } from '@temporalio/workflow'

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
  retry: { maximumAttempts: 3 },
})

export async function organizationProjectMatchAnalysisWithLLM(
  match: OrganizationProjectMatchAnalysisInput,
): Promise<void> {
  const evidence = await getOrganizationProjectMatchEvidence(match)

  if (!evidence) {
    await recordOrganizationProjectMatchRecommendation(
      match.matchId,
      unsureProjectMatchRecommendation('The organization or the project no longer exists.', null),
    )
    return
  }

  let answer: string | undefined
  try {
    const llm = await getLLMResult(
      LlmQueryType.ORGANIZATION_PROJECT_MATCH_ANALYSIS,
      buildProjectMatchAnalysisPrompt(evidence),
      match.organizationId,
    )
    if (!llm) {
      return
    }
    answer = llm.answer
  } catch (error) {
    if (isCancellation(error)) {
      throw error
    }
    // An analysis that keeps failing must still leave a recommendation, or the match stays first
    // in the queue and holds every later one back.
    await recordOrganizationProjectMatchRecommendation(
      match.matchId,
      unsureProjectMatchRecommendation('The analysis failed.', evidence),
    )
    return
  }

  await recordOrganizationProjectMatchRecommendation(
    match.matchId,
    toProjectMatchRecommendation(answer, evidence),
  )
}
