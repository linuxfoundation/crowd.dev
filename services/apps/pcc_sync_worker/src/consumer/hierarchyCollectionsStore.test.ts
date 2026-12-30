import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { moveProjectToGroup } from './hierarchyApply'
import type { ProjectMove } from './hierarchyApply'
import { followGroupCollections, readHierarchyCollectionsEnabled } from './hierarchyCollections'

const test = withQx(base)

async function createCollection(qx: QueryExecutor, slug: string, ssoUserId: string | null = null) {
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO collections (name, slug, "ssoUserId")
    VALUES ($(slug), $(slug), $(ssoUserId))
    RETURNING id
    `,
    { slug, ssoUserId },
  )
  return id
}

async function createInsightsProject(qx: QueryExecutor, segmentId: string, slug: string) {
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ($(slug), $(slug), $(segmentId), TRUE, TRUE)
    RETURNING id
    `,
    { slug, segmentId },
  )
  return id
}

async function addToCollection(qx: QueryExecutor, collectionId: string, insightsProjectId: string) {
  await qx.result(
    `
    INSERT INTO "collectionsInsightsProjects" ("collectionId", "insightsProjectId", starred)
    VALUES ($(collectionId), $(insightsProjectId), FALSE)
    `,
    { collectionId, insightsProjectId },
  )
}

async function collectionsOf(qx: QueryExecutor, insightsProjectId: string): Promise<string[]> {
  const rows: { slug: string }[] = await qx.select(
    `
    SELECT c.slug
    FROM "collectionsInsightsProjects" link
    JOIN collections c ON c.id = link."collectionId"
    WHERE link."insightsProjectId" = $(insightsProjectId)
      AND link."deletedAt" IS NULL
    ORDER BY c.slug
    `,
    { insightsProjectId },
  )
  return rows.map(({ slug }) => slug)
}

async function createValkeyAndFoundations(qx: QueryExecutor) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'Valkey',
      slug: 'valkey',
      projects: [
        {
          name: 'Valkey',
          slug: 'valkey',
          sourceId: 'pcc-valkey',
          subprojects: [
            { name: 'Valkey', slug: 'valkey', sourceId: 'pcc-valkey' },
            { name: 'Valkey Search', slug: 'valkey-search', sourceId: 'pcc-valkey-search' },
          ],
        },
      ],
    },
    { name: 'LF Energy', slug: 'lfenergy', sourceId: 'pcc-lfenergy', projects: [] },
    { name: 'The Linux Foundation', slug: 'tlf', sourceId: 'pcc-tlf', projects: [] },
  ])
  const [valkeyGroup, lfEnergy, tlf] = projectGroups
  const [valkey] = valkeyGroup.projects
  const [valkeySubproject, search] = valkey.subprojects

  const lfCollectionId = await createCollection(qx, 'tlf')
  const valkeyCollectionId = await createCollection(qx, 'valkey')
  const lfEnergyCollectionId = await createCollection(qx, 'lfenergy')
  const valkeyInsights = await createInsightsProject(qx, valkeySubproject.id, 'valkey')
  const searchInsights = await createInsightsProject(qx, search.id, 'valkey-search')
  for (const insightsProjectId of [valkeyInsights, searchInsights]) {
    await addToCollection(qx, valkeyCollectionId, insightsProjectId)
    await addToCollection(qx, lfCollectionId, insightsProjectId)
  }

  return {
    valkeyGroup: valkeyGroup.row,
    valkey: valkey.row,
    search,
    lfEnergy: lfEnergy.row,
    tlf: tlf.row,
    lfCollectionId,
    lfEnergyCollectionId,
    valkeyInsights,
    searchInsights,
  }
}

function projectMoveOf(
  project: { id: string; name: string },
  from: { id: string; name: string },
  to: { id: string; name: string },
): ProjectMove {
  return {
    kind: 'move-project',
    segmentId: project.id,
    segmentName: project.name,
    fromGroup: { segmentId: from.id, name: from.name },
    toGroup: { segmentId: to.id, name: to.name },
    subprojects: 2,
    step: 'this-run',
    pccProjectIds: ['pcc-valkey'],
  }
}

describe('readHierarchyCollectionsEnabled', () => {
  base('is on only when the switch says on', () => {
    expect(readHierarchyCollectionsEnabled({ PCC_HIERARCHY_COLLECTIONS_SYNC: 'on' })).toBe(true)
    expect(readHierarchyCollectionsEnabled({ PCC_HIERARCHY_COLLECTIONS_SYNC: 'dry-run' })).toBe(
      false,
    )
    expect(readHierarchyCollectionsEnabled({})).toBe(false)
  })
})

describe('followGroupCollections', () => {
  test('takes the Insights projects of a project from the old group collection to the new one', async ({
    qx,
  }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, valkeyGroup, lfEnergy, lfCollectionId, valkeyInsights, searchInsights } =
      segments

    const change = await followGroupCollections(
      qx,
      { segmentId: valkey.id, fromGroupId: valkeyGroup.id, toGroupId: lfEnergy.id },
      { lfCollectionId },
    )

    expect(change).toEqual({ left: 2, joined: 2 })
    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['lfenergy', 'tlf'])
    expect(await collectionsOf(qx, searchInsights)).toEqual(['lfenergy', 'tlf'])
  })

  test('takes only the Insights project of a sub-project that moves alone', async ({ qx }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { search, valkeyGroup, lfEnergy, lfCollectionId, valkeyInsights, searchInsights } =
      segments

    await followGroupCollections(
      qx,
      { segmentId: search.id, fromGroupId: valkeyGroup.id, toGroupId: lfEnergy.id },
      { lfCollectionId },
    )

    expect(await collectionsOf(qx, searchInsights)).toEqual(['lfenergy', 'tlf'])
    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['tlf', 'valkey'])
  })

  test('never takes a project out of the Linux Foundation collection', async ({ qx }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, tlf, lfEnergy, lfCollectionId, valkeyInsights } = segments

    await followGroupCollections(
      qx,
      { segmentId: valkey.id, fromGroupId: tlf.id, toGroupId: lfEnergy.id },
      { lfCollectionId },
    )

    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['lfenergy', 'tlf', 'valkey'])
  })

  test('does not add a second link when the project is already in the new collection', async ({
    qx,
  }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, valkeyGroup, tlf, lfCollectionId, valkeyInsights } = segments

    const change = await followGroupCollections(
      qx,
      { segmentId: valkey.id, fromGroupId: valkeyGroup.id, toGroupId: tlf.id },
      { lfCollectionId },
    )

    expect(change).toEqual({ left: 2, joined: 0 })
    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['tlf'])
  })

  test('does not put a project that is not LF on Insights in the Linux Foundation collection', async ({
    qx,
  }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, valkeyGroup, tlf, lfCollectionId, valkeyInsights, searchInsights } = segments
    await qx.result(`UPDATE "insightsProjects" SET "isLF" = FALSE WHERE id = $(valkeyInsights)`, {
      valkeyInsights,
    })
    await qx.result(
      `
      UPDATE "collectionsInsightsProjects"
      SET "deletedAt" = NOW()
      WHERE "insightsProjectId" = $(valkeyInsights)
        AND "collectionId" = $(lfCollectionId)
      `,
      { valkeyInsights, lfCollectionId },
    )

    await followGroupCollections(
      qx,
      { segmentId: valkey.id, fromGroupId: valkeyGroup.id, toGroupId: tlf.id },
      { lfCollectionId },
    )

    expect(await collectionsOf(qx, valkeyInsights)).toEqual([])
    expect(await collectionsOf(qx, searchInsights)).toEqual(['tlf'])
  })

  test('leaves a community collection with the slug of the group as it is', async ({ qx }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, valkeyGroup, lfEnergy, lfCollectionId, valkeyInsights } = segments
    await qx.result(`UPDATE collections SET "ssoUserId" = 'auth0|someone' WHERE slug = 'valkey'`)

    await followGroupCollections(
      qx,
      { segmentId: valkey.id, fromGroupId: valkeyGroup.id, toGroupId: lfEnergy.id },
      { lfCollectionId },
    )

    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['lfenergy', 'tlf', 'valkey'])
  })
})

describe('moveProjectToGroup with collections', () => {
  test('moves the collections in the same change as the project', async ({ qx }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, valkeyGroup, lfEnergy, lfCollectionId, valkeyInsights } = segments

    await moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, lfEnergy), { lfCollectionId })

    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['lfenergy', 'tlf'])
  })

  test('leaves the collections as they are when the switch is off', async ({ qx }) => {
    const segments = await createValkeyAndFoundations(qx)
    const { valkey, valkeyGroup, lfEnergy, valkeyInsights } = segments

    await moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, lfEnergy))

    expect(await collectionsOf(qx, valkeyInsights)).toEqual(['tlf', 'valkey'])
  })
})
