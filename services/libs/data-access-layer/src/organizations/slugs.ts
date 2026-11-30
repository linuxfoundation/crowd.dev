import { QueryExecutor } from '../queryExecutor'

export interface IOrganizationSlug {
  slug: string
  organizationId: string
  isCanonical: boolean
}

// Must stay identical to organizations_populate_slug.pipe, or existing Insights URLs change.
export function toBaseSlug(displayName: string | null | undefined, organizationId: string): string {
  const slug = (displayName ?? '')
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, '-')
    .replace(/^-/, '')
    .replace(/-$/, '')

  return slug.length > 0 ? slug : organizationId
}

export async function findCanonicalSlug(
  qx: QueryExecutor,
  organizationId: string,
): Promise<string | null> {
  const row = await qx.selectOneOrNone(
    `
    SELECT slug
    FROM "organizationSlugs"
    WHERE "organizationId" = $(organizationId)
      AND "isCanonical"
    `,
    { organizationId },
  )

  return row?.slug ?? null
}

export async function findSlug(qx: QueryExecutor, slug: string): Promise<IOrganizationSlug | null> {
  return qx.selectOneOrNone(
    `
    SELECT slug, "organizationId", "isCanonical"
    FROM "organizationSlugs"
    WHERE slug = $(slug)
    `,
    { slug },
  )
}

async function findNextFreeSlug(qx: QueryExecutor, baseSlug: string): Promise<string> {
  const row = await qx.selectOne(
    `
    SELECT
      bool_or(slug = $(baseSlug)) AS "baseTaken",
      max(substring(slug FROM '--([0-9]+)$')::int) AS "maxSuffix"
    FROM "organizationSlugs"
    WHERE slug = $(baseSlug)
       OR slug ~ $(suffixPattern)
    `,
    { baseSlug, suffixPattern: `^${baseSlug}--[0-9]+$` },
  )

  if (!row.baseTaken) {
    return baseSlug
  }

  return `${baseSlug}--${Math.max(row.maxSuffix ?? 1, 1) + 1}`
}

export async function assignCanonicalSlug(
  qx: QueryExecutor,
  organizationId: string,
  baseSlug: string,
  maxAttempts = 5,
): Promise<string> {
  if (!/^[a-z0-9]+(-[a-z0-9]+)*$/.test(baseSlug)) {
    throw new Error(`Invalid base slug "${baseSlug}"!`)
  }

  return qx.tx(async (tx) => {
    await lockOrganizationSlugs(tx, organizationId)

    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      const existing = await findCanonicalSlug(tx, organizationId)
      if (existing) {
        return existing
      }

      const slug = await findNextFreeSlug(tx, baseSlug)
      const inserted = await tx.selectOneOrNone(
        `
        INSERT INTO "organizationSlugs" (slug, "organizationId", "isCanonical")
        VALUES ($(slug), $(organizationId), TRUE)
        ON CONFLICT DO NOTHING
        RETURNING slug
        `,
        { slug, organizationId },
      )

      if (inserted) {
        return inserted.slug
      }
    }

    throw new Error(`No free slug for base "${baseSlug}" after ${maxAttempts} attempts!`)
  })
}

// Serializes assignment and unmerge restoration of one organization's canonical slug.
async function lockOrganizationSlugs(qx: QueryExecutor, organizationId: string): Promise<void> {
  await qx.select(`SELECT pg_advisory_xact_lock(hashtextextended($(lockKey), 0))`, {
    lockKey: `organizationSlugs:${organizationId}`,
  })
}

export async function demoteToAlias(qx: QueryExecutor, organizationId: string): Promise<number> {
  return qx.result(
    `
    UPDATE "organizationSlugs"
    SET "isCanonical" = FALSE, "updatedAt" = now()
    WHERE "organizationId" = $(organizationId)
      AND "isCanonical"
    `,
    { organizationId },
  )
}

export async function repointAliases(
  qx: QueryExecutor,
  fromOrganizationId: string,
  toOrganizationId: string,
): Promise<number> {
  if (fromOrganizationId === toOrganizationId) {
    throw new Error(`Cannot repoint slugs of organization ${fromOrganizationId} to itself!`)
  }

  return qx.result(
    `
    UPDATE "organizationSlugs"
    SET "organizationId" = $(toOrganizationId),
        "isCanonical" = FALSE,
        "mergedFromOrganizationId" = $(fromOrganizationId),
        "canonicalBeforeMerge" = "isCanonical",
        "updatedAt" = now()
    WHERE "organizationId" = $(fromOrganizationId)
    `,
    { fromOrganizationId, toOrganizationId },
  )
}

export async function restoreAfterUnmerge(
  qx: QueryExecutor,
  survivorOrganizationId: string,
  oldOrganizationId: string,
  restoredOrganizationId: string,
): Promise<number> {
  return qx.tx(async (tx) => {
    const params = { survivorOrganizationId, oldOrganizationId, restoredOrganizationId }
    await lockOrganizationSlugs(tx, restoredOrganizationId)

    // The assigner may already have given the restored organization a fresh canonical slug.
    await tx.result(
      `
      UPDATE "organizationSlugs"
      SET "isCanonical" = FALSE, "updatedAt" = now()
      WHERE "organizationId" = $(restoredOrganizationId)
        AND "isCanonical"
        AND EXISTS (
          SELECT 1
          FROM "organizationSlugs"
          WHERE "organizationId" = $(survivorOrganizationId)
            AND "mergedFromOrganizationId" = $(oldOrganizationId)
            AND "canonicalBeforeMerge"
        )
      `,
      params,
    )

    return tx.result(
      `
      UPDATE "organizationSlugs"
      SET "organizationId" = $(restoredOrganizationId),
          "isCanonical" = "canonicalBeforeMerge",
          "mergedFromOrganizationId" = NULL,
          "canonicalBeforeMerge" = FALSE,
          "updatedAt" = now()
      WHERE "organizationId" = $(survivorOrganizationId)
        AND "mergedFromOrganizationId" = $(oldOrganizationId)
      `,
      params,
    )
  })
}
