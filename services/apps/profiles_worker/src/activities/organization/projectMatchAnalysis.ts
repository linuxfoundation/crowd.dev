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
  // The writer, not a replica: a match recommended a moment ago must not be picked again.
  const qx = pgpQx(svc.postgres.writer.connection())

  return findOrganizationProjectMatchesWithoutRecommendation(qx, limit)
}

export async function getOrganizationProjectMatchEvidence(
  match: Pick<OrganizationProjectMatchToAnalyze, 'organizationId' | 'segmentId'> & {
    matchedSegmentName: string
  },
): Promise<OrganizationProjectMatchEvidence | null> {
  // The writer too: on a lagging replica a new organization looks missing, and that is stored.
  const qx = pgpQx(svc.postgres.writer.connection())

  return findOrganizationProjectMatchEvidence(qx, match)
}

export async function getOrganizationProjectMatchEvidenceFromReplica(
  match: Pick<OrganizationProjectMatchToAnalyze, 'organizationId' | 'segmentId'> & {
    matchedSegmentName: string
  },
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
