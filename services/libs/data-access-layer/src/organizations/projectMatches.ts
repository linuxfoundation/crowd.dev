import { generateOrganizationNameVariants } from '@crowd/common'
import { PageData, SegmentType } from '@crowd/types'

import { QueryExecutor } from '../queryExecutor'
import { findManyLfSegmentsByNames } from '../segments'

export type OrganizationProjectMatchStatus = 'pending' | 'approved' | 'rejected'

export type OrganizationProjectMatchSource = 'segment-created' | 'organization-created' | 'backfill'

export type OrganizationProjectMatchRecommendation = 'block' | 'keep' | 'unsure'

export interface OrganizationProjectMatch {
  id: string
  status: OrganizationProjectMatchStatus
  detectedBy: OrganizationProjectMatchSource
  createdAt: string
  organizationId: string
  displayName: string
  logo: string | null
  activityCount: number
  isAffiliationBlocked: boolean
  matchedOrganizationName: string
  segmentId: string
  segmentName: string
  segmentSlug: string
  segmentType: SegmentType
  matchedSegmentName: string
  recommendation: OrganizationProjectMatchRecommendation | null
  recommendationReason: string | null
  recommendationEvidence: Record<string, unknown> | null
  recommendedAt: string | null
}

export type PendingOrganizationProjectMatchCounts = Record<
  OrganizationProjectMatchRecommendation | 'notAnalyzed',
  number
>

export interface OrganizationProjectMatchToAnalyze {
  id: string
  organizationId: string
  segmentId: string
  organizationName: string
  segmentName: string
}

export interface OrganizationProjectMatchRecommendationInput {
  recommendation: OrganizationProjectMatchRecommendation
  reason: string
  evidence: Record<string, unknown>
}

export interface OrganizationProjectPair {
  organizationId: string
  segmentId: string
}

// A project often has a group, a project and a sub-project with one PCC id: the match is stored
// on the topmost of those levels, so one organization gets one row per project.
export async function insertOrganizationProjectMatches(
  qx: QueryExecutor,
  {
    pairs,
    detectedBy,
  }: {
    pairs: OrganizationProjectPair[]
    detectedBy: OrganizationProjectMatchSource
  },
): Promise<number> {
  if (pairs.length === 0) {
    return 0
  }

  return qx.result(
    `
    INSERT INTO "organizationProjectMatches"
      ("organizationId", "segmentId", "detectedBy", "organizationName", "segmentName")
    SELECT DISTINCT ON (o.id, project.id)
      o.id,
      project.id,
      $(detectedBy),
      o."displayName",
      s.name
    FROM unnest($(organizationIds)::uuid[], $(segmentIds)::uuid[])
      AS pair("organizationId", "segmentId")
    JOIN organizations o ON o.id = pair."organizationId"
    JOIN segments s ON s.id = pair."segmentId"
    LEFT JOIN segments p ON p.id = s."parentId"
    LEFT JOIN segments gp ON gp.id = s."grandparentId"
    CROSS JOIN LATERAL (
      SELECT COALESCE(
        p."isLF"
          AND (
            NULLIF(p."sourceId", '') = NULLIF(s."sourceId", '')
            OR trim(lower(p.name)) = trim(lower(s.name))
          ),
        FALSE
      ) AS parent
    ) parent_level
    CROSS JOIN LATERAL (
      SELECT parent_level.parent AND COALESCE(
        gp."isLF"
          AND (
            NULLIF(gp."sourceId", '') = NULLIF(p."sourceId", '')
            OR trim(lower(gp.name)) = trim(lower(p.name))
          ),
        FALSE
      ) AS grandparent
    ) grandparent_level
    CROSS JOIN LATERAL (
      SELECT CASE
        WHEN grandparent_level.grandparent THEN gp.id
        WHEN parent_level.parent THEN p.id
        ELSE s.id
      END AS id
    ) project
    WHERE s."isLF"
      AND o."deletedAt" IS NULL
      AND NOT o."isAffiliationBlocked"
    ORDER BY o.id, project.id, s.name, s.id
    ON CONFLICT ("organizationId", "segmentId") DO NOTHING
    `,
    {
      organizationIds: pairs.map((pair) => pair.organizationId),
      segmentIds: pairs.map((pair) => pair.segmentId),
      detectedBy,
    },
  )
}

export async function recordOrganizationProjectMatchesForOrganization(
  qx: QueryExecutor,
  organization: { id: string; displayName: string },
): Promise<number> {
  const segments = await findManyLfSegmentsByNames(
    qx,
    generateOrganizationNameVariants(organization.displayName),
  )

  return insertOrganizationProjectMatches(qx, {
    pairs: segments.map((segment) => ({
      organizationId: organization.id,
      segmentId: segment.id,
    })),
    detectedBy: 'organization-created',
  })
}

export async function findOrganizationProjectMatches(
  qx: QueryExecutor,
  {
    status = 'pending',
    limit,
    offset,
  }: { status?: OrganizationProjectMatchStatus; limit: number; offset: number },
): Promise<PageData<OrganizationProjectMatch> & { hasMore: boolean }> {
  const params = { status, limit, offset }

  const matches = `
    FROM "organizationProjectMatches" opm
    JOIN organizations o
      ON o.id = opm."organizationId"
     AND o."deletedAt" IS NULL
  `

  const listedMatches = `
    WHERE opm.status = $(status)
      AND NOT (opm.status = 'pending' AND o."isAffiliationBlocked")
  `

  const [rows, countRow] = await Promise.all([
    qx.select(
      `
      SELECT
        opm.id,
        opm.status,
        opm."detectedBy",
        opm."createdAt",
        opm."organizationId",
        o."displayName",
        o.logo,
        COALESCE(gac.total_count_estimate, 0) AS "activityCount",
        o."isAffiliationBlocked",
        opm."organizationName" AS "matchedOrganizationName",
        opm."segmentId",
        s.name AS "segmentName",
        s.slug AS "segmentSlug",
        s.type AS "segmentType",
        opm."segmentName" AS "matchedSegmentName",
        opm.recommendation,
        opm."recommendationReason",
        opm."recommendationEvidence",
        opm."recommendedAt"
      ${matches}
      JOIN segments s ON s.id = opm."segmentId"
      LEFT JOIN "organizationsGlobalActivityCount" gac
        ON gac."organizationId" = opm."organizationId"
      ${listedMatches}
      ORDER BY "activityCount" DESC, opm.id
      LIMIT $(limit) OFFSET $(offset)
      `,
      params,
    ),
    qx.selectOne(`SELECT COUNT(*) ${matches} ${listedMatches}`, params),
  ])

  const count = parseInt(countRow.count, 10)

  return {
    rows,
    count,
    limit,
    offset,
    hasMore: offset + rows.length < count,
  }
}

export async function countPendingOrganizationProjectMatchesByRecommendation(
  qx: QueryExecutor,
): Promise<PendingOrganizationProjectMatchCounts> {
  const rows: { recommendation: OrganizationProjectMatchRecommendation | null; count: string }[] =
    await qx.select(
      `
      SELECT opm.recommendation, COUNT(*) AS count
      FROM "organizationProjectMatches" opm
      JOIN organizations o
        ON o.id = opm."organizationId"
       AND o."deletedAt" IS NULL
       AND NOT o."isAffiliationBlocked"
      WHERE opm.status = 'pending'
      GROUP BY opm.recommendation
      `,
    )

  const counts: PendingOrganizationProjectMatchCounts = {
    block: 0,
    keep: 0,
    unsure: 0,
    notAnalyzed: 0,
  }
  for (const row of rows) {
    counts[row.recommendation ?? 'notAnalyzed'] = parseInt(row.count, 10)
  }
  return counts
}

export async function findOrganizationProjectMatchesWithoutRecommendation(
  qx: QueryExecutor,
  limit: number,
): Promise<OrganizationProjectMatchToAnalyze[]> {
  return qx.select(
    `
    SELECT
      opm.id,
      opm."organizationId",
      opm."segmentId",
      opm."organizationName",
      opm."segmentName"
    FROM "organizationProjectMatches" opm
    JOIN organizations o
      ON o.id = opm."organizationId"
     AND o."deletedAt" IS NULL
     AND NOT o."isAffiliationBlocked"
    WHERE opm.status = 'pending'
      AND opm."recommendedAt" IS NULL
    ORDER BY opm."createdAt", opm.id
    LIMIT $(limit)
    `,
    { limit },
  )
}

export async function saveOrganizationProjectMatchRecommendation(
  qx: QueryExecutor,
  id: string,
  { recommendation, reason, evidence }: OrganizationProjectMatchRecommendationInput,
): Promise<boolean> {
  const updated = await qx.result(
    `
    UPDATE "organizationProjectMatches"
    SET recommendation = $(recommendation),
        "recommendationReason" = $(reason),
        "recommendationEvidence" = $(evidence)::jsonb,
        "recommendedAt" = NOW(),
        "updatedAt" = NOW()
    WHERE id = $(id)
      AND status = 'pending'
      AND "recommendedAt" IS NULL
    `,
    { id, recommendation, reason, evidence: JSON.stringify(evidence) },
  )
  return updated > 0
}

export async function rejectOrganizationProjectMatch(
  qx: QueryExecutor,
  id: string,
  decidedById: string | null,
): Promise<boolean> {
  const updated = await qx.result(
    `
    UPDATE "organizationProjectMatches"
    SET status = 'rejected',
        "decidedById" = $(decidedById),
        "decidedAt" = NOW(),
        "updatedAt" = NOW()
    WHERE id = $(id)
      AND status = 'pending'
    `,
    { id, decidedById },
  )
  return updated > 0
}

export async function approvePendingOrganizationProjectMatches(
  qx: QueryExecutor,
  organizationId: string,
  decidedById: string | null,
): Promise<number> {
  return qx.result(
    `
    UPDATE "organizationProjectMatches"
    SET status = 'approved',
        "decidedById" = $(decidedById),
        "decidedAt" = NOW(),
        "updatedAt" = NOW()
    WHERE "organizationId" = $(organizationId)
      AND status = 'pending'
    `,
    { organizationId, decidedById },
  )
}
