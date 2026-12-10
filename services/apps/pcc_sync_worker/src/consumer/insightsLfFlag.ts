import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import { STATUSES_HIDDEN_ON_INSIGHTS } from './insightsVisibility'
import { readSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

export function readInsightsLfFlagMode(env: NodeJS.ProcessEnv = process.env): SyncStepMode {
  return readSyncStepMode(env.PCC_INSIGHTS_LF_FLAG_SYNC)
}

export interface FormationProjectShownAsLf {
  insightsProjectId: string
  segmentId: string
  segmentName: string
  slug: string
  status: string
}

export async function loadFormationProjectsShownAsLf(
  qx: QueryExecutor,
): Promise<FormationProjectShownAsLf[]> {
  return qx.select(
    `
    SELECT
      ip.id AS "insightsProjectId",
      s.id AS "segmentId",
      s.name AS "segmentName",
      ip.slug,
      s.status::text AS status
    FROM segments s
    JOIN "insightsProjects" ip ON ip."segmentId" = s.id AND ip."deletedAt" IS NULL
    WHERE s."tenantId" = $(tenantId)
      AND s."isLF"
      AND s.type = 'subproject'
      AND s.status::text = ANY($(statuses)::text[])
      AND ip."isLF"
    ORDER BY ip.slug
    `,
    { tenantId: DEFAULT_TENANT_ID, statuses: [...STATUSES_HIDDEN_ON_INSIGHTS] },
  )
}

export async function markAsNotLfOnInsights(
  qx: QueryExecutor,
  insightsProjectIds: string[],
): Promise<string[]> {
  if (insightsProjectIds.length === 0) return []

  const marked: { id: string }[] = await qx.select(
    `
    UPDATE "insightsProjects" ip
    SET "isLF" = FALSE,
        "updatedAt" = NOW()
    FROM segments s
    WHERE ip.id = ANY($(insightsProjectIds)::uuid[])
      AND ip."deletedAt" IS NULL
      AND ip."isLF"
      AND s.id = ip."segmentId"
      AND s."isLF"
      AND s.status::text = ANY($(statuses)::text[])
    RETURNING ip.id
    `,
    { insightsProjectIds, statuses: [...STATUSES_HIDDEN_ON_INSIGHTS] },
  )
  return marked.map(({ id }) => id)
}

export async function restoreLfFlagOfSegment(
  qx: QueryExecutor,
  segmentId: string,
): Promise<boolean> {
  const restored = await qx.result(
    `
    UPDATE "insightsProjects" ip
    SET "isLF" = TRUE,
        "updatedAt" = NOW()
    FROM segments s
    WHERE ip."segmentId" = $(segmentId)
      AND ip."deletedAt" IS NULL
      AND NOT ip."isLF"
      AND s.id = ip."segmentId"
      AND s."isLF"
    `,
    { segmentId },
  )
  return restored > 0
}
