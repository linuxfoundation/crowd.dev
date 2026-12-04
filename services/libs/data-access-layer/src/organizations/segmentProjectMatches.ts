import { generateOrganizationNameVariants } from '@crowd/common'

import { QueryExecutor } from '../queryExecutor'
import { findManyOrganizationsByNames } from './base'
import { insertOrganizationProjectMatches } from './projectMatches'

export async function recordOrganizationProjectMatchesForSegment(
  qx: QueryExecutor,
  segment: { id: string; name: string },
): Promise<number> {
  const organizations = await findManyOrganizationsByNames(
    qx,
    generateOrganizationNameVariants(segment.name),
  )

  return insertOrganizationProjectMatches(qx, {
    pairs: organizations.map((organization) => ({
      organizationId: organization.id,
      segmentId: segment.id,
    })),
    detectedBy: 'segment-created',
  })
}
