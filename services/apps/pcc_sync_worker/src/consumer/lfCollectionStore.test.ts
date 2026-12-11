import { test as base, describe, expect } from 'vitest'

import { generateUUIDv4 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import { restoreLfFlagOfSegment } from './insightsLfFlag'
import {
  countFormationProjectsInLfCollection,
  removeNotLfFormationProjectsFromLfCollection,
} from './lfCollection'

const test = withQx(base)

interface ProjectOptions {
  status: SegmentStatus
  segmentIsLF?: boolean
  insightsIsLF?: boolean
}

async function createCollection(qx: QueryExecutor, slug: string): Promise<string> {
  const { id }: { id: string } = await qx.selectOne(
    `INSERT INTO collections (name, slug) VALUES ($(slug), $(slug)) RETURNING id`,
    { slug },
  )
  return id
}

async function createProject(
  qx: QueryExecutor,
  slug: string,
  { status, segmentIsLF = true, insightsIsLF = true }: ProjectOptions,
): Promise<{ segmentId: string; insightsProjectId: string }> {
  const isLF = segmentIsLF
  const { projectGroups } = await createSegments(qx, [
    {
      name: slug,
      slug,
      isLF,
      projects: [{ name: slug, slug, isLF, subprojects: [{ name: slug, slug, isLF, status }] }],
    },
  ])
  const segmentId = projectGroups[0].projects[0].subprojects[0].id
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ($(slug), $(slug), $(segmentId), $(insightsIsLF), TRUE)
    RETURNING id
    `,
    { slug, segmentId, insightsIsLF },
  )
  return { segmentId, insightsProjectId: id }
}

async function addToCollection(
  qx: QueryExecutor,
  collectionId: string,
  insightsProjectId: string,
  { starred = true, removed = false } = {},
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "collectionsInsightsProjects"
      ("collectionId", "insightsProjectId", starred, "deletedAt")
    VALUES ($(collectionId), $(insightsProjectId), $(starred), $(deletedAt))
    `,
    { collectionId, insightsProjectId, starred, deletedAt: removed ? new Date() : null },
  )
}

async function activeLinks(
  qx: QueryExecutor,
  collectionId: string,
  insightsProjectId: string,
): Promise<{ starred: boolean }[]> {
  return qx.select(
    `
    SELECT starred
    FROM "collectionsInsightsProjects"
    WHERE "collectionId" = $(collectionId)
      AND "insightsProjectId" = $(insightsProjectId)
      AND "deletedAt" IS NULL
    `,
    { collectionId, insightsProjectId },
  )
}

describe('countFormationProjectsInLfCollection', () => {
  test('counts the formation and prospect projects that are in the collection', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kmesh = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })
    const sermant = await createProject(qx, 'sermant', {
      status: SegmentStatus.PROSPECT,
      insightsIsLF: false,
    })
    await addToCollection(qx, lf, kmesh.insightsProjectId)
    await addToCollection(qx, lf, sermant.insightsProjectId)

    expect(await countFormationProjectsInLfCollection(qx, lf)).toBe(2)
  })

  test('leaves out active projects, other collections and removed links', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const cncf = await createCollection(qx, 'cncf')
    const active = await createProject(qx, 'kubernetes', { status: SegmentStatus.ACTIVE })
    const elsewhere = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })
    const removed = await createProject(qx, 'sermant', { status: SegmentStatus.FORMATION })
    await addToCollection(qx, lf, active.insightsProjectId)
    await addToCollection(qx, cncf, elsewhere.insightsProjectId)
    await addToCollection(qx, lf, removed.insightsProjectId, { removed: true })

    expect(await countFormationProjectsInLfCollection(qx, lf)).toBe(0)
  })
})

describe('removeNotLfFormationProjectsFromLfCollection', () => {
  test('removes a formation project that Insights shows as not LF', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      insightsIsLF: false,
    })
    await addToCollection(qx, lf, kmesh.insightsProjectId)

    expect(await removeNotLfFormationProjectsFromLfCollection(qx, lf)).toEqual([
      kmesh.insightsProjectId,
    ])
    expect(await activeLinks(qx, lf, kmesh.insightsProjectId)).toEqual([])
  })

  test('keeps the project in its other collections', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const cncf = await createCollection(qx, 'cncf')
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      insightsIsLF: false,
    })
    await addToCollection(qx, lf, kmesh.insightsProjectId)
    await addToCollection(qx, cncf, kmesh.insightsProjectId, { starred: false })

    await removeNotLfFormationProjectsFromLfCollection(qx, lf)

    expect(await activeLinks(qx, cncf, kmesh.insightsProjectId)).toEqual([{ starred: false }])
  })

  test('keeps a formation project that Insights still shows as LF', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kmesh = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })
    await addToCollection(qx, lf, kmesh.insightsProjectId)

    expect(await removeNotLfFormationProjectsFromLfCollection(qx, lf)).toEqual([])
    expect(await activeLinks(qx, lf, kmesh.insightsProjectId)).toHaveLength(1)
  })

  test('keeps an active project, even when Insights shows it as not LF', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kubernetes = await createProject(qx, 'kubernetes', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })
    await addToCollection(qx, lf, kubernetes.insightsProjectId)

    expect(await removeNotLfFormationProjectsFromLfCollection(qx, lf)).toEqual([])
    expect(await activeLinks(qx, lf, kubernetes.insightsProjectId)).toHaveLength(1)
  })
})

describe('restoreLfFlagOfSegment with the Linux Foundation collection', () => {
  test.for([true, false])(
    'puts the restored project back in the collection, featured as before (%s)',
    async (starred, { qx }) => {
      const lf = await createCollection(qx, 'linux-foundation')
      const kmesh = await createProject(qx, 'kmesh', {
        status: SegmentStatus.ACTIVE,
        insightsIsLF: false,
      })
      await addToCollection(qx, lf, kmesh.insightsProjectId, { starred, removed: true })

      expect(await restoreLfFlagOfSegment(qx, kmesh.segmentId, lf)).toBe(true)
      expect(await activeLinks(qx, lf, kmesh.insightsProjectId)).toEqual([{ starred }])
    },
  )

  test('adds a project that was never in the collection as not featured', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })

    expect(await restoreLfFlagOfSegment(qx, kmesh.segmentId, lf)).toBe(true)
    expect(await activeLinks(qx, lf, kmesh.insightsProjectId)).toEqual([{ starred: false }])
  })

  test('leaves the link alone when the project is already in the collection', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })
    await addToCollection(qx, lf, kmesh.insightsProjectId, { starred: false })

    expect(await restoreLfFlagOfSegment(qx, kmesh.segmentId, lf)).toBe(true)
    expect(await activeLinks(qx, lf, kmesh.insightsProjectId)).toEqual([{ starred: false }])
  })

  test('does not add a project that was already LF', async ({ qx }) => {
    const lf = await createCollection(qx, 'linux-foundation')
    const kmesh = await createProject(qx, 'kmesh', { status: SegmentStatus.ACTIVE })

    expect(await restoreLfFlagOfSegment(qx, kmesh.segmentId, lf)).toBe(false)
    expect(await activeLinks(qx, lf, kmesh.insightsProjectId)).toEqual([])
  })

  test('still restores the flag when the collection does not exist', async ({ qx }) => {
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })

    expect(await restoreLfFlagOfSegment(qx, kmesh.segmentId, generateUUIDv4())).toBe(true)
  })

  test('still restores the flag when no collection is configured', async ({ qx }) => {
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })

    expect(await restoreLfFlagOfSegment(qx, kmesh.segmentId, null)).toBe(true)
  })
})
