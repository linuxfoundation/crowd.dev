import { DEFAULT_TENANT_ID, validateUUID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import { STATUSES_HIDDEN_ON_INSIGHTS } from './insightsVisibility'

export function readLfCollectionId(env: NodeJS.ProcessEnv = process.env): string | null {
  const id = env.PCC_LF_COLLECTION_ID?.trim()
  return id && validateUUID(id) ? id : null
}

const FORMATION_PROJECTS_IN_LF_COLLECTION = `
  FROM "collectionsInsightsProjects" cip
  JOIN "insightsProjects" ip ON ip.id = cip."insightsProjectId" AND ip."deletedAt" IS NULL
  JOIN segments s ON s.id = ip."segmentId"
  WHERE cip."collectionId" = $(lfCollectionId)
    AND cip."deletedAt" IS NULL
    AND s."tenantId" = $(tenantId)
    AND s."isLF"
    AND s.type = 'subproject'
    AND s.status::text = ANY($(statuses)::text[])
`

export async function countFormationProjectsInLfCollection(
  qx: QueryExecutor,
  lfCollectionId: string,
): Promise<number> {
  const { count }: { count: string } = await qx.selectOne(
    `SELECT COUNT(*) AS count ${FORMATION_PROJECTS_IN_LF_COLLECTION}`,
    { lfCollectionId, tenantId: DEFAULT_TENANT_ID, statuses: [...STATUSES_HIDDEN_ON_INSIGHTS] },
  )
  return parseInt(count, 10)
}

export async function removeNotLfFormationProjectsFromLfCollection(
  qx: QueryExecutor,
  lfCollectionId: string,
): Promise<string[]> {
  const removed: { insightsProjectId: string }[] = await qx.select(
    `
    UPDATE "collectionsInsightsProjects" link
    SET "deletedAt" = NOW(),
        "updatedAt" = NOW()
    WHERE link.id IN (
      SELECT cip.id
      ${FORMATION_PROJECTS_IN_LF_COLLECTION}
        AND NOT ip."isLF"
    )
    RETURNING link."insightsProjectId"
    `,
    { lfCollectionId, tenantId: DEFAULT_TENANT_ID, statuses: [...STATUSES_HIDDEN_ON_INSIGHTS] },
  )
  return removed.map(({ insightsProjectId }) => insightsProjectId)
}
