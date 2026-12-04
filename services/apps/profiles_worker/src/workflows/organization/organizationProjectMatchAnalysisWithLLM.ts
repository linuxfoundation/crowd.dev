import {
  ActivityFailure,
  ApplicationFailure,
  isCancellation,
  proxyActivities,
} from '@temporalio/workflow'

import type { OrganizationProjectMatchEvidence } from '@crowd/data-access-layer/src/organizations'
import { LlmQueryType } from '@crowd/types'

import * as activities from '../../activities'
import {
  buildProjectMatchAnalysisPrompt,
  toProjectMatchRecommendation,
  unsureProjectMatchRecommendation,
} from '../../organization/projectMatchAnalysis'
import { OrganizationProjectMatchAnalysisInput } from '../../types/organization'

const TRUNCATED_ANSWER_ERROR = 'LlmResponseTruncatedError'

const { getOrganizationProjectMatchEvidence, recordOrganizationProjectMatchRecommendation } =
  proxyActivities<typeof activities>({
    startToCloseTimeout: '5 minutes',
    retry: { maximumAttempts: 5 },
  })

const { getLLMResult } = proxyActivities<typeof activities>({
  startToCloseTimeout: '15 minutes',
  retry: { maximumAttempts: 3, nonRetryableErrorTypes: [TRUNCATED_ANSWER_ERROR] },
})

function isTruncatedAnswer(error: unknown): boolean {
  return (
    error instanceof ActivityFailure &&
    error.cause instanceof ApplicationFailure &&
    error.cause.type === TRUNCATED_ANSWER_ERROR
  )
}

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
    return false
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
    // A cut-off answer repeats on the same evidence, so it is recorded; any other failure stores
    // nothing and the next daily run picks the match up again.
    if (isTruncatedAnswer(error)) {
      return recordOrganizationProjectMatchRecommendation(
        match.matchId,
        unsureProjectMatchRecommendation('The analysis answer was cut off.', evidence),
      )
    }
    return false
  }

  return recordOrganizationProjectMatchRecommendation(
    match.matchId,
    toProjectMatchRecommendation(answer, evidence),
  )
}
