import { PlatformType } from '@crowd/types'

import { QueryExecutor } from '../queryExecutor'
import { OWNS_NO_ACTIVE_SYNC_UNITS } from './index'

const OCTOLENS_SUBPROJECT_INTEGRATION = `
  i.platform = $(platform)
  AND i."segmentId" IS NOT NULL
  AND ${OWNS_NO_ACTIVE_SYNC_UNITS}
`

export interface IOctolensWorkspaceDiscoveryHealth {
  workspace: string
  activeMappings: number
  integrations: number
  lastDiscoveredAt: Date
}

export interface IOctolensMappingDiscoveryHealth {
  activeMappings: number
  integrations: number
  lastDiscoveredAt: Date
  checkedAt: Date
  // Each workspace is discovered with its own key, so one can go stale while others are fine.
  workspaces: IOctolensWorkspaceDiscoveryHealth[]
}

// Discovery stamps every mapping it keeps in one transaction per workspace, so a workspace's newest
// lastSeenAt is its last complete run; one with no mapping yet counts from its poll unit's creation.
export async function getOctolensMappingDiscoveryHealth(
  qx: QueryExecutor,
): Promise<IOctolensMappingDiscoveryHealth | null> {
  const rows: {
    workspace: string
    activeMappings: number
    integrations: number
    lastDiscoveredAt: string
    checkedAt: string
  }[] = await qx.select(
    `
      WITH maps AS (
        SELECT
          m.workspace,
          count(*)::int AS "activeMappings",
          count(DISTINCT m."integrationId")::int AS "integrations",
          max(m."lastSeenAt") AS "lastSeenAt"
        FROM integration."octolensKeywordMappings" m
        JOIN public.integrations i ON i.id = m."integrationId"
        WHERE m."deactivatedAt" IS NULL
          AND i."deletedAt" IS NULL
          AND ${OCTOLENS_SUBPROJECT_INTEGRATION}
        GROUP BY m.workspace
      ),
      units AS (
        SELECT
          su."channelId" AS workspace,
          bool_or(su.status IN ('active', 'dead_letter')) AS "polled",
          min(su."createdAt") AS "createdAt"
        FROM integration.sync_units su
        JOIN public.integrations i ON i.id = su."integrationId"
        WHERE su.platform = $(platform)
          AND su."syncName" = 'mentionPoll'
          AND i.platform = $(platform)
          AND i."segmentId" IS NULL
          AND i."deletedAt" IS NULL
        GROUP BY su."channelId"
      )
      SELECT
        COALESCE(u.workspace, m.workspace) AS workspace,
        COALESCE(m."activeMappings", 0) AS "activeMappings",
        COALESCE(m."integrations", 0) AS "integrations",
        COALESCE(m."lastSeenAt", u."createdAt") AS "lastDiscoveredAt",
        now() AS "checkedAt"
      FROM maps m
      FULL JOIN units u ON u.workspace = m.workspace
      WHERE u.workspace IS NULL OR u."polled"
      ORDER BY 1
    `,
    { platform: PlatformType.OCTOLENS },
  )
  if (rows.length === 0) {
    return null
  }

  const integrations: { integrations: number } = await qx.selectOne(
    `
      SELECT count(DISTINCT m."integrationId")::int AS "integrations"
      FROM integration."octolensKeywordMappings" m
      JOIN public.integrations i ON i.id = m."integrationId"
      WHERE m."deactivatedAt" IS NULL
        AND i."deletedAt" IS NULL
        AND ${OCTOLENS_SUBPROJECT_INTEGRATION}
    `,
    { platform: PlatformType.OCTOLENS },
  )
  const workspaces = rows.map((row) => ({
    workspace: row.workspace,
    activeMappings: row.activeMappings,
    integrations: row.integrations,
    lastDiscoveredAt: new Date(row.lastDiscoveredAt),
  }))
  return {
    activeMappings: workspaces.reduce((sum, w) => sum + w.activeMappings, 0),
    integrations: integrations.integrations,
    lastDiscoveredAt: new Date(Math.max(...workspaces.map((w) => w.lastDiscoveredAt.getTime()))),
    checkedAt: new Date(rows[0].checkedAt),
    workspaces,
  }
}

export interface IDeactivatedOctolensKeywordMapping {
  workspace: string
  integrationId: string
  keywordId: number
  keyword: string
  segmentId: string
  segmentName: string
  segmentSlug: string
  deactivatedAt: Date
  integrationDeleted: boolean
  nowMappedToSegmentName: string | null
}

// Soft-deleted integrations stay in: discovery soft-deletes a subproject in the same run that
// deactivates its last mapping, and that is the deactivation most worth reporting.
export async function listOctolensKeywordMappingsDeactivatedBetween(
  qx: QueryExecutor,
  since: Date,
  until: Date,
): Promise<IDeactivatedOctolensKeywordMapping[]> {
  const rows: (Omit<IDeactivatedOctolensKeywordMapping, 'deactivatedAt'> & {
    deactivatedAt: string
  })[] = await qx.select(
    `
      SELECT
        m.workspace,
        m."integrationId",
        m."keywordId",
        m.keyword,
        m."segmentId",
        s.name AS "segmentName",
        s.slug AS "segmentSlug",
        m."deactivatedAt",
        i."deletedAt" IS NOT NULL AS "integrationDeleted",
        moved.name AS "nowMappedToSegmentName"
      FROM integration."octolensKeywordMappings" m
      JOIN public.integrations i ON i.id = m."integrationId"
      JOIN public.segments s ON s.id = m."segmentId"
      LEFT JOIN LATERAL (
        SELECT ms.name
        FROM integration."octolensKeywordMappings" a
        JOIN public.integrations ai ON ai.id = a."integrationId"
        JOIN public.segments ms ON ms.id = a."segmentId"
        WHERE a.workspace = m.workspace
          AND a."keywordId" = m."keywordId"
          AND a."deactivatedAt" IS NULL
          AND ai."deletedAt" IS NULL
          AND ai.platform = $(platform)
          AND ai."segmentId" IS NOT NULL
          AND NOT EXISTS (
            SELECT 1
            FROM integration.sync_units asu
            WHERE asu."integrationId" = ai.id AND asu.status = 'active'
          )
        ORDER BY ms.name
        LIMIT 1
      ) moved ON true
      WHERE m."deactivatedAt" > $(since)
        AND m."deactivatedAt" <= $(until)
        AND ${OCTOLENS_SUBPROJECT_INTEGRATION}
      ORDER BY m."deactivatedAt", m.workspace, s.name, m.keyword, m."keywordId"
    `,
    { platform: PlatformType.OCTOLENS, since, until },
  )
  return rows.map((row) => ({ ...row, deactivatedAt: new Date(row.deactivatedAt) }))
}
