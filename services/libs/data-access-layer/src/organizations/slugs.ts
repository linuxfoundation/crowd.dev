import { QueryExecutor } from '../queryExecutor'

export interface IOrganizationSlug {
  slug: string
  organizationId: string
  isCanonical: boolean
}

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

      const owned = await promoteOwnSlug(tx, organizationId, baseSlug)
      if (owned) {
        return owned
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

// Serializes assignment, merge and unmerge restoration of one organization's slugs.
async function lockOrganizationSlugs(qx: QueryExecutor, organizationId: string): Promise<void> {
  await qx.select(`SELECT pg_advisory_xact_lock(hashtextextended($(lockKey), 0))`, {
    lockKey: `organizationSlugs:${organizationId}`,
  })
}

export async function renameCanonicalSlug(
  qx: QueryExecutor,
  organizationId: string,
  baseSlug: string,
): Promise<{ from: string | null; to: string }> {
  if (!/^[a-z0-9]+(-[a-z0-9]+)*$/.test(baseSlug)) {
    throw new Error(`Invalid base slug "${baseSlug}"!`)
  }

  return qx.tx(async (tx) => {
    await lockOrganizationSlugs(tx, organizationId)

    const current = await findCanonicalSlug(tx, organizationId)
    if (current && current.replace(/--[0-9]+$/, '') === baseSlug) {
      return { from: current, to: current }
    }

    await demoteToAlias(tx, organizationId)

    return { from: current, to: await assignCanonicalSlug(tx, organizationId, baseSlug) }
  })
}

// Only the organization's own earlier slugs: a merged organization's slugs stay restorable.
async function promoteOwnSlug(
  qx: QueryExecutor,
  organizationId: string,
  baseSlug: string,
): Promise<string | null> {
  const owned = await qx.selectOneOrNone(
    `
    UPDATE "organizationSlugs"
    SET "isCanonical" = TRUE, "updatedAt" = now()
    WHERE slug = (
      SELECT slug
      FROM "organizationSlugs"
      WHERE "organizationId" = $(organizationId)
        AND "mergedFromOrganizationId" IS NULL
        AND (slug = $(baseSlug) OR slug ~ $(suffixPattern))
      ORDER BY slug = $(baseSlug) DESC, length(slug), slug
      LIMIT 1
    )
    RETURNING slug
    `,
    { organizationId, baseSlug, suffixPattern: `^${baseSlug}--[0-9]+$` },
  )

  return owned?.slug ?? null
}

export async function findOrganizationsWithoutCanonicalSlug(
  qx: QueryExecutor,
  limit: number,
): Promise<{ id: string; displayName: string | null }[]> {
  return qx.select(
    `
    SELECT o.id, o."displayName"
    FROM organizations o
    WHERE o."deletedAt" IS NULL
      AND NOT EXISTS (
        SELECT 1 FROM "organizationSlugs" s
        WHERE s."organizationId" = o.id AND s."isCanonical"
      )
      AND EXISTS (
        SELECT 1 FROM "organizationSegmentsAgg" a
        WHERE a."organizationId" = o.id AND a."activityCount" > 0
      )
    ORDER BY o."createdAt", o.id
    LIMIT $(limit)
    `,
    { limit },
  )
}

export async function findRecentlyUpdatedOrganizationSlugs(
  qx: QueryExecutor,
  updatedSince: Date,
): Promise<{ id: string; displayName: string | null; slug: string; updatedAt: Date }[]> {
  return qx.select(
    `
    SELECT o.id, o."displayName", s.slug, o."updatedAt"
    FROM organizations o
    JOIN "organizationSlugs" s ON s."organizationId" = o.id AND s."isCanonical"
    WHERE o."updatedAt" > $(updatedSince)
      AND o."deletedAt" IS NULL
    `,
    { updatedSince },
  )
}

export async function findOldestOrganizationSlugCreatedAt(qx: QueryExecutor): Promise<Date | null> {
  const row = await qx.selectOne(`SELECT min("createdAt") AS "oldest" FROM "organizationSlugs"`)
  return row.oldest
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

  return qx.tx(async (tx) => {
    await lockOrganizationSlugs(tx, fromOrganizationId)

    return tx.result(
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
  })
}

// Tinybird keeps the row with the highest updatedAt, and now() is when the unmerge began: a merge
// hook that committed while the unmerge waited for the lock must not win.
const RESTORED_AT = `GREATEST(clock_timestamp(), "updatedAt" + INTERVAL '1 millisecond')`

export async function restoreAfterUnmerge(
  qx: QueryExecutor,
  survivorOrganizationId: string,
  oldOrganizationId: string,
  restoredOrganizationId: string,
  mergedAt: Date | string,
): Promise<number> {
  return qx.tx(async (tx) => {
    const params = { survivorOrganizationId, oldOrganizationId, restoredOrganizationId, mergedAt }
    // An unmerge can overlap the merge workflow moving the same slugs: one of them waits.
    await lockOrganizationSlugs(tx, oldOrganizationId)
    await lockOrganizationSlugs(tx, restoredOrganizationId)
    await lockOrganizationSlugs(tx, survivorOrganizationId)

    // The assigner may already have given the restored organization a fresh canonical slug.
    await tx.result(
      `
      UPDATE "organizationSlugs"
      SET "isCanonical" = FALSE, "updatedAt" = ${RESTORED_AT}
      WHERE "organizationId" = $(restoredOrganizationId)
        AND "isCanonical"
        AND EXISTS (
          SELECT 1
          FROM "organizationSlugs"
          WHERE ("organizationId" = $(survivorOrganizationId)
              AND "mergedFromOrganizationId" = $(oldOrganizationId)
              AND "canonicalBeforeMerge")
             OR ("organizationId" = $(oldOrganizationId) AND "isCanonical")
        )
      `,
      params,
    )

    const fromSurvivor = await tx.result(
      `
      UPDATE "organizationSlugs"
      SET "organizationId" = $(restoredOrganizationId),
          "isCanonical" = "canonicalBeforeMerge",
          "mergedFromOrganizationId" = NULL,
          "canonicalBeforeMerge" = FALSE,
          "updatedAt" = ${RESTORED_AT}
      WHERE "organizationId" = $(survivorOrganizationId)
        AND "mergedFromOrganizationId" = $(oldOrganizationId)
      `,
      params,
    )

    // Rows the merge never moved: merges before the hook, or an unmerge before the hook ran.
    const fromOldId = await tx.result(
      `
      UPDATE "organizationSlugs"
      SET "organizationId" = $(restoredOrganizationId),
          "isCanonical" = "isCanonical" AND NOT EXISTS (
            SELECT 1
            FROM "organizationSlugs"
            WHERE "organizationId" = $(restoredOrganizationId) AND "isCanonical"
          ),
          "updatedAt" = ${RESTORED_AT}
      WHERE "organizationId" = $(oldOrganizationId)
      `,
      params,
    )

    const fromName = fromSurvivor + fromOldId === 0 ? await handBackNameSlugs(tx, params) : 0

    return fromSurvivor + fromOldId + fromName
  })
}

// A merge before the hook where the survivor took the merged organization's name left the slugs of
// that name with the survivor: the seed or a later rename created them after the merge.
async function handBackNameSlugs(
  tx: QueryExecutor,
  params: {
    survivorOrganizationId: string
    restoredOrganizationId: string
    mergedAt: Date | string
  },
): Promise<number> {
  const names = await tx.select(
    `SELECT id, "displayName" FROM organizations WHERE id IN ($(survivorOrganizationId), $(restoredOrganizationId))`,
    params,
  )
  const nameOf = (id: string) => names.find((n) => n.id === id)?.displayName ?? null
  const baseSlug = toBaseSlug(nameOf(params.restoredOrganizationId), params.restoredOrganizationId)
  if (
    toBaseSlug(nameOf(params.survivorOrganizationId), params.survivorOrganizationId) === baseSlug
  ) {
    return 0
  }

  const nameParams = { ...params, baseSlug, suffixPattern: `^${baseSlug}--[0-9]+$` }
  const moved = await tx.result(
    `
    UPDATE "organizationSlugs"
    SET "organizationId" = $(restoredOrganizationId), "updatedAt" = ${RESTORED_AT}
    WHERE "organizationId" = $(survivorOrganizationId)
      AND "mergedFromOrganizationId" IS NULL
      AND "createdAt" > $(mergedAt)
      AND (slug = $(baseSlug) OR slug ~ $(suffixPattern))
      AND NOT EXISTS (
        SELECT 1 FROM "organizationSlugs" WHERE "organizationId" = $(restoredOrganizationId)
      )
    `,
    nameParams,
  )

  // Not promoteOwnSlug: its now() is older than RESTORED_AT, so Tinybird would keep the alias row.
  if (moved > 0) {
    await tx.result(
      `
      UPDATE "organizationSlugs"
      SET "isCanonical" = TRUE, "updatedAt" = ${RESTORED_AT}
      WHERE slug = (
        SELECT slug
        FROM "organizationSlugs"
        WHERE "organizationId" = $(restoredOrganizationId)
          AND (slug = $(baseSlug) OR slug ~ $(suffixPattern))
        ORDER BY slug = $(baseSlug) DESC, length(slug), slug
        LIMIT 1
      )
        AND NOT EXISTS (
          SELECT 1
          FROM "organizationSlugs"
          WHERE "organizationId" = $(restoredOrganizationId) AND "isCanonical"
        )
      `,
      nameParams,
    )
  }

  return moved
}
