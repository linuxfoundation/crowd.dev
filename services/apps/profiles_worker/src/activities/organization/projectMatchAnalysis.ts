import { pgpQx } from '@crowd/data-access-layer'
import {
  OrganizationProjectMatchEvidence,
  OrganizationProjectMatchRecommendationInput,
  OrganizationProjectMatchToAnalyze,
  findOrganizationProjectMatchEvidence,
  findOrganizationProjectMatchesWithoutRecommendation,
  saveOrganizationProjectMatchRecommendation,
} from '@crowd/data-access-layer/src/organizations'

import { svc } from '../../main'

export async function getOrganizationProjectMatchesToAnalyze(
  limit: number,
): Promise<OrganizationProjectMatchToAnalyze[]> {
  const qx = pgpQx(svc.postgres.reader.connection())

  return findOrganizationProjectMatchesWithoutRecommendation(qx, limit)
}

export async function getOrganizationProjectMatchEvidence(
  match: Pick<OrganizationProjectMatchToAnalyze, 'organizationId' | 'segmentId'>,
): Promise<OrganizationProjectMatchEvidence | null> {
  const qx = pgpQx(svc.postgres.reader.connection())

  return findOrganizationProjectMatchEvidence(qx, match)
}

export async function recordOrganizationProjectMatchRecommendation(
  matchId: string,
  recommendation: OrganizationProjectMatchRecommendationInput,
): Promise<boolean> {
  const qx = pgpQx(svc.postgres.writer.connection())

  return saveOrganizationProjectMatchRecommendation(qx, matchId, recommendation)
}
