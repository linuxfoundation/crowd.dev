import { OrganizationIdentityType, SegmentType } from '@crowd/types'

import { QueryExecutor } from '../queryExecutor'

const MAX_COMMON_TITLES = 5
const MAX_VERIFIED_DOMAINS = 20
const UNKNOWN_SOURCE = 'unknown'
const MAX_TITLE_LENGTH = 80
const MAX_DESCRIPTION_LENGTH = 1000

export type OrganizationProjectMatchEvidence = {
  organization: {
    displayName: string
    description: string | null
    headline: string | null
    industry: string | null
    type: string | null
    size: string | null
    location: string | null
    verifiedDomains: string[]
    people: number
    roles: number
    rolesBySource: Record<string, number>
    commonTitles: { title: string; roles: number }[]
    activities: number
  }
  project: {
    name: string
    matchedName: string
    level: SegmentType
    foundation: string | null
    hasPccId: boolean
    description: string | null
  }
}

interface OrganizationRow {
  displayName: string
  description: string | null
  headline: string | null
  industry: string | null
  type: string | null
  size: string | null
  location: string | null
  activities: string | number
}

interface RoleCountRow {
  source: string | null
  isTotal: boolean
  roles: string
  people: string
}

interface ProjectRow {
  name: string
  level: SegmentType
  foundation: string | null
  hasPccId: boolean
  description: string | null
}

function countRolesBySource(rows: RoleCountRow[]): Record<string, number> {
  const counts = new Map<string, number>()
  for (const { source, roles } of rows) {
    const key = source ?? UNKNOWN_SOURCE
    counts.set(key, (counts.get(key) ?? 0) + Number(roles))
  }
  return Object.fromEntries(counts)
}

// The evidence is stored on the match and returned by the review list: counts, domains and job
// titles only, never a member's name, email or identifier.
export async function findOrganizationProjectMatchEvidence(
  qx: QueryExecutor,
  {
    organizationId,
    segmentId,
    matchedSegmentName,
  }: { organizationId: string; segmentId: string; matchedSegmentName?: string },
): Promise<OrganizationProjectMatchEvidence | null> {
  const [organization, project, domains, roleCounts, commonTitles] = await Promise.all([
    qx.selectOneOrNone(
      `
        SELECT
          o."displayName",
          left(NULLIF(trim(o.description), ''), $(maxDescriptionLength)) AS description,
          left(NULLIF(trim(o.headline), ''), $(maxDescriptionLength)) AS headline,
          NULLIF(trim(o.industry::text), '') AS industry,
          NULLIF(trim(o.type::text), '') AS type,
          NULLIF(trim(o.size::text), '') AS size,
          NULLIF(trim(o.location::text), '') AS location,
          COALESCE(gac.total_count_estimate, 0) AS activities
        FROM organizations o
        LEFT JOIN "organizationsGlobalActivityCount" gac ON gac."organizationId" = o.id
        WHERE o.id = $(organizationId)
          AND o."deletedAt" IS NULL
        `,
      { organizationId, maxDescriptionLength: MAX_DESCRIPTION_LENGTH },
    ) as Promise<OrganizationRow | null>,
    qx.selectOneOrNone(
      `
        SELECT
          s.name,
          s.type AS level,
          COALESCE(s."grandparentName", s."parentName") AS foundation,
          NULLIF(s."sourceId", '') IS NOT NULL AS "hasPccId",
          left(NULLIF(trim(s.description), ''), $(maxDescriptionLength)) AS description
        FROM segments s
        WHERE s.id = $(segmentId)
        `,
      { segmentId, maxDescriptionLength: MAX_DESCRIPTION_LENGTH },
    ) as Promise<ProjectRow | null>,
    qx.select(
      `
        SELECT DISTINCT lower(oi.value) AS domain
        FROM "organizationIdentities" oi
        WHERE oi."organizationId" = $(organizationId)
          AND oi.type = $(primaryDomain)
          AND oi.verified
        ORDER BY domain
        LIMIT $(limit)
        `,
      {
        organizationId,
        primaryDomain: OrganizationIdentityType.PRIMARY_DOMAIN,
        limit: MAX_VERIFIED_DOMAINS,
      },
    ) as Promise<{ domain: string }[]>,
    qx.select(
      `
        SELECT
          mo.source,
          GROUPING(mo.source) = 1 AS "isTotal",
          COUNT(*) AS roles,
          COUNT(DISTINCT mo."memberId") AS people
        FROM "memberOrganizations" mo
        WHERE mo."organizationId" = $(organizationId)
          AND mo."deletedAt" IS NULL
        GROUP BY GROUPING SETS ((mo.source), ())
        `,
      { organizationId },
    ) as Promise<RoleCountRow[]>,
    qx.select(
      `
        SELECT left(min(trim(mo.title)), $(maxTitleLength)) AS title, COUNT(*) AS roles
        FROM "memberOrganizations" mo
        WHERE mo."organizationId" = $(organizationId)
          AND mo."deletedAt" IS NULL
          AND NULLIF(trim(mo.title), '') IS NOT NULL
        GROUP BY lower(trim(mo.title))
        ORDER BY roles DESC, title
        LIMIT $(limit)
        `,
      { organizationId, limit: MAX_COMMON_TITLES, maxTitleLength: MAX_TITLE_LENGTH },
    ) as Promise<{ title: string; roles: string }[]>,
  ])

  if (!organization || !project) {
    return null
  }

  const totals = roleCounts.find((row) => row.isTotal)
  const bySource = roleCounts.filter((row) => !row.isTotal)

  return {
    organization: {
      displayName: organization.displayName,
      description: organization.description,
      headline: organization.headline,
      industry: organization.industry,
      type: organization.type,
      size: organization.size,
      location: organization.location,
      verifiedDomains: domains.map(({ domain }) => domain),
      people: Number(totals?.people ?? 0),
      roles: Number(totals?.roles ?? 0),
      rolesBySource: countRolesBySource(bySource),
      commonTitles: commonTitles.map(({ title, roles }) => ({ title, roles: Number(roles) })),
      activities: Number(organization.activities),
    },
    project: { ...project, matchedName: matchedSegmentName?.trim() || project.name },
  }
}
