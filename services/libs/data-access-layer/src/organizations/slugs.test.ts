import { test as base, describe, expect } from 'vitest'

import { generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createOrganizations, withOrganizationDefaults } from '@crowd/test-kit/factories'

import { restoreAfterUnmerge } from './slugs'

const test = withQx(base)

const MERGED_AT = '2025-11-10T09:34:36.000Z'
const SEEDED_AT = '2026-12-02T11:57:00.000Z'

async function insertSlug(
  qx: QueryExecutor,
  row: {
    slug: string
    organizationId: string
    isCanonical: boolean
    createdAt: string
    mergedFromOrganizationId?: string
  },
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "organizationSlugs"
      (slug, "organizationId", "isCanonical", "mergedFromOrganizationId", "createdAt", "updatedAt")
    VALUES ($(slug), $(organizationId), $(isCanonical), $(mergedFromOrganizationId), $(createdAt), $(createdAt))
    `,
    { mergedFromOrganizationId: null, ...row },
  )
}

async function slugsOf(qx: QueryExecutor, organizationId: string) {
  return qx.select(
    `
    SELECT slug, "isCanonical"
    FROM "organizationSlugs"
    WHERE "organizationId" = $(organizationId)
    ORDER BY slug
    `,
    { organizationId },
  )
}

async function createSurvivorAndRestored(qx: QueryExecutor, survivorName: string) {
  const [survivor, restored] = await createOrganizations(
    qx,
    withOrganizationDefaults([{ displayName: survivorName }, { displayName: 'Beyond Now' }]),
  )
  return { survivorId: survivor.id, restoredId: restored.id, mergedAwayId: generateUUIDv1() }
}

describe('restoreAfterUnmerge', () => {
  test('hands back the canonical slug the survivor got from the name it took in the merge', async ({
    qx,
  }) => {
    const { survivorId, restoredId, mergedAwayId } = await createSurvivorAndRestored(
      qx,
      'BearingPoint',
    )
    await insertSlug(qx, {
      slug: 'beyond-now',
      organizationId: survivorId,
      isCanonical: true,
      createdAt: SEEDED_AT,
    })
    await insertSlug(qx, {
      slug: 'bearingpoint',
      organizationId: survivorId,
      isCanonical: false,
      createdAt: SEEDED_AT,
      mergedFromOrganizationId: generateUUIDv1(),
    })

    const restoredCount = await restoreAfterUnmerge(
      qx,
      survivorId,
      mergedAwayId,
      restoredId,
      MERGED_AT,
    )

    expect(restoredCount).toBe(1)
    expect(await slugsOf(qx, restoredId)).toEqual([{ slug: 'beyond-now', isCanonical: true }])
    expect(await slugsOf(qx, survivorId)).toEqual([{ slug: 'bearingpoint', isCanonical: false }])
  })

  test('hands back name aliases and makes the bare name canonical', async ({ qx }) => {
    const { survivorId, restoredId, mergedAwayId } = await createSurvivorAndRestored(
      qx,
      'BearingPoint',
    )
    await insertSlug(qx, {
      slug: 'bearingpoint--2',
      organizationId: survivorId,
      isCanonical: true,
      createdAt: SEEDED_AT,
    })
    for (const slug of ['beyond-now', 'beyond-now--3', 'beyond-nowhere']) {
      await insertSlug(qx, {
        slug,
        organizationId: survivorId,
        isCanonical: false,
        createdAt: SEEDED_AT,
      })
    }

    await restoreAfterUnmerge(qx, survivorId, mergedAwayId, restoredId, MERGED_AT)

    expect(await slugsOf(qx, restoredId)).toEqual([
      { slug: 'beyond-now', isCanonical: true },
      { slug: 'beyond-now--3', isCanonical: false },
    ])
    expect(await slugsOf(qx, survivorId)).toEqual([
      { slug: 'bearingpoint--2', isCanonical: true },
      { slug: 'beyond-nowhere', isCanonical: false },
    ])
  })

  test('makes a numbered name alias canonical when another organization holds the bare name', async ({
    qx,
  }) => {
    const { survivorId, restoredId, mergedAwayId } = await createSurvivorAndRestored(
      qx,
      'BearingPoint',
    )
    await insertSlug(qx, {
      slug: 'beyond-now',
      organizationId: generateUUIDv1(),
      isCanonical: true,
      createdAt: SEEDED_AT,
    })
    await insertSlug(qx, {
      slug: 'beyond-now--2',
      organizationId: survivorId,
      isCanonical: false,
      createdAt: SEEDED_AT,
    })

    await restoreAfterUnmerge(qx, survivorId, mergedAwayId, restoredId, MERGED_AT)

    expect(await slugsOf(qx, restoredId)).toEqual([{ slug: 'beyond-now--2', isCanonical: true }])
  })

  test('keeps a name slug the survivor already had before the merge', async ({ qx }) => {
    const { survivorId, restoredId, mergedAwayId } = await createSurvivorAndRestored(
      qx,
      'BearingPoint',
    )
    await insertSlug(qx, {
      slug: 'beyond-now',
      organizationId: survivorId,
      isCanonical: false,
      createdAt: '2025-01-15T00:00:00.000Z',
    })

    const restoredCount = await restoreAfterUnmerge(
      qx,
      survivorId,
      mergedAwayId,
      restoredId,
      MERGED_AT,
    )

    expect(restoredCount).toBe(0)
    expect(await slugsOf(qx, survivorId)).toEqual([{ slug: 'beyond-now', isCanonical: false }])
  })

  test('keeps the name slug when the survivor still carries the same name', async ({ qx }) => {
    const { survivorId, restoredId, mergedAwayId } = await createSurvivorAndRestored(
      qx,
      'Beyond Now',
    )
    await insertSlug(qx, {
      slug: 'beyond-now',
      organizationId: survivorId,
      isCanonical: true,
      createdAt: SEEDED_AT,
    })

    const restoredCount = await restoreAfterUnmerge(
      qx,
      survivorId,
      mergedAwayId,
      restoredId,
      MERGED_AT,
    )

    expect(restoredCount).toBe(0)
    expect(await slugsOf(qx, survivorId)).toEqual([{ slug: 'beyond-now', isCanonical: true }])
  })
})
