import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import { STATUSES_HIDDEN_ON_INSIGHTS } from './insightsVisibility'
import { readSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

export function readContributionVisibilityMode(env: NodeJS.ProcessEnv = process.env): SyncStepMode {
  return readSyncStepMode(env.PCC_CONTRIBUTION_VISIBILITY_SYNC)
}

export interface FormationProject {
  insightsProjectId: string
  segmentId: string
  name: string
  slug: string
  status: string
  enabled: boolean
  hasContributions: boolean
}

export interface VisibilityChange {
  insightsProjectId: string
  segmentId: string
  segmentName: string
  slug: string
  status: string
  action: 'show' | 'hide'
}

export function planContributionVisibility(projects: FormationProject[]): VisibilityChange[] {
  return projects
    .filter((project) => project.enabled !== project.hasContributions)
    .map((project) => ({
      insightsProjectId: project.insightsProjectId,
      segmentId: project.segmentId,
      segmentName: project.name,
      slug: project.slug,
      status: project.status,
      action: project.hasContributions ? 'show' : 'hide',
    }))
}

export async function countContributionActivityTypes(qx: QueryExecutor): Promise<number> {
  const { count }: { count: string } = await qx.selectOne(
    `
    SELECT COUNT(*) AS count
    FROM "activityTypes"
    WHERE "isCodeContribution" OR "isCollaboration"
    `,
  )
  return parseInt(count, 10)
}

export async function loadFormationProjects(qx: QueryExecutor): Promise<FormationProject[]> {
  return qx.select(
    `
    WITH contribution_types AS (
      SELECT COALESCE(array_agg(platform || ':' || "activityType"), ARRAY[]::text[]) AS types
      FROM "activityTypes"
      WHERE "isCodeContribution" OR "isCollaboration"
    )
    SELECT
      ip.id AS "insightsProjectId",
      s.id AS "segmentId",
      s.name,
      ip.slug,
      s.status::text AS status,
      ip.enabled,
      EXISTS (
        SELECT 1
        FROM "memberSegmentsAgg" msa, contribution_types ct
        WHERE msa."segmentId" = s.id
          AND msa."activityTypes" && ct.types
      ) AS "hasContributions"
    FROM segments s
    JOIN "insightsProjects" ip ON ip."segmentId" = s.id AND ip."deletedAt" IS NULL
    WHERE s."tenantId" = $(tenantId)
      AND s."isLF"
      AND s.type = 'subproject'
      AND s.status::text = ANY($(statuses)::text[])
    `,
    { tenantId: DEFAULT_TENANT_ID, statuses: [...STATUSES_HIDDEN_ON_INSIGHTS] },
  )
}

export async function applyContributionVisibility(
  qx: QueryExecutor,
  changes: VisibilityChange[],
): Promise<void> {
  const idsTo = (action: VisibilityChange['action']) =>
    changes.filter((change) => change.action === action).map((change) => change.insightsProjectId)

  await qx.tx(async (tx) => {
    for (const [enabled, ids] of [
      [true, idsTo('show')],
      [false, idsTo('hide')],
    ] as const) {
      if (ids.length === 0) continue
      await tx.result(
        `
        UPDATE "insightsProjects" ip
        SET enabled = $(enabled),
            "updatedAt" = NOW()
        FROM segments s
        WHERE ip.id = ANY($(ids)::uuid[])
          AND ip."deletedAt" IS NULL
          AND s.id = ip."segmentId"
          AND s."isLF"
          AND s.status::text = ANY($(statuses)::text[])
        `,
        { enabled, ids, statuses: [...STATUSES_HIDDEN_ON_INSIGHTS] },
      )
    }
  })
}
