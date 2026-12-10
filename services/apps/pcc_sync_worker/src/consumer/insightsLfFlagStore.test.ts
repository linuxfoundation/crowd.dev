import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import {
  loadFormationProjectsShownAsLf,
  markAsNotLfOnInsights,
  restoreLfFlagOfSegment,
} from './insightsLfFlag'

const test = withQx(base)

interface ProjectOptions {
  status: SegmentStatus
  segmentIsLF?: boolean
  insightsIsLF?: boolean
  deleted?: boolean
}

async function createProject(
  qx: QueryExecutor,
  slug: string,
  { status, segmentIsLF = true, insightsIsLF = true, deleted = false }: ProjectOptions,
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
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled, "deletedAt")
    VALUES ($(slug), $(slug), $(segmentId), $(insightsIsLF), TRUE, $(deletedAt))
    RETURNING id
    `,
    { slug, segmentId, insightsIsLF, deletedAt: deleted ? new Date() : null },
  )
  return { segmentId, insightsProjectId: id }
}

async function insightsProjectOf(
  qx: QueryExecutor,
  insightsProjectId: string,
): Promise<{ isLF: boolean; touched: boolean }> {
  return qx.selectOne(
    `
    SELECT "isLF", "updatedAt" > "createdAt" AS touched
    FROM "insightsProjects"
    WHERE id = $(insightsProjectId)
    `,
    { insightsProjectId },
  )
}

describe('loadFormationProjectsShownAsLf', () => {
  test('lists the formation and prospect projects that Insights shows as LF', async ({ qx }) => {
    const kmesh = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })
    const sermant = await createProject(qx, 'sermant', { status: SegmentStatus.PROSPECT })

    expect(await loadFormationProjectsShownAsLf(qx)).toEqual([
      {
        insightsProjectId: kmesh.insightsProjectId,
        segmentId: kmesh.segmentId,
        segmentName: 'kmesh',
        slug: 'kmesh',
        status: SegmentStatus.FORMATION,
      },
      {
        insightsProjectId: sermant.insightsProjectId,
        segmentId: sermant.segmentId,
        segmentName: 'sermant',
        slug: 'sermant',
        status: SegmentStatus.PROSPECT,
      },
    ])
  })

  test('leaves out active and archived projects', async ({ qx }) => {
    await createProject(qx, 'kubernetes', { status: SegmentStatus.ACTIVE })
    await createProject(qx, 'rkt', { status: SegmentStatus.ARCHIVED })

    expect(await loadFormationProjectsShownAsLf(qx)).toEqual([])
  })

  test('leaves out a project that Insights already shows as not LF', async ({ qx }) => {
    await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION, insightsIsLF: false })

    expect(await loadFormationProjectsShownAsLf(qx)).toEqual([])
  })

  test('leaves out a project whose segment is not LF', async ({ qx }) => {
    await createProject(qx, 'nonlf_tone', {
      status: SegmentStatus.FORMATION,
      segmentIsLF: false,
    })

    expect(await loadFormationProjectsShownAsLf(qx)).toEqual([])
  })

  test('leaves out a deleted Insights project', async ({ qx }) => {
    await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION, deleted: true })

    expect(await loadFormationProjectsShownAsLf(qx)).toEqual([])
  })
})

describe('markAsNotLfOnInsights', () => {
  test('marks the given projects as not LF and leaves the others alone', async ({ qx }) => {
    const marked = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })
    const untouched = await createProject(qx, 'sermant', { status: SegmentStatus.FORMATION })

    const markedIds = await markAsNotLfOnInsights(qx, [marked.insightsProjectId])

    expect(markedIds).toEqual([marked.insightsProjectId])
    expect(await insightsProjectOf(qx, marked.insightsProjectId)).toEqual({
      isLF: false,
      touched: true,
    })
    expect(await insightsProjectOf(qx, untouched.insightsProjectId)).toEqual({
      isLF: true,
      touched: false,
    })
  })

  test('leaves alone a project that became active after it was listed', async ({ qx }) => {
    const promoted = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })
    await qx.result(`UPDATE segments SET status = 'active' WHERE id = $(segmentId)`, {
      segmentId: promoted.segmentId,
    })

    const markedIds = await markAsNotLfOnInsights(qx, [promoted.insightsProjectId])

    expect(markedIds).toEqual([])
    expect((await insightsProjectOf(qx, promoted.insightsProjectId)).isLF).toBe(true)
  })

  test('does nothing when no project is given', async ({ qx }) => {
    const project = await createProject(qx, 'kmesh', { status: SegmentStatus.FORMATION })

    expect(await markAsNotLfOnInsights(qx, [])).toEqual([])
    expect((await insightsProjectOf(qx, project.insightsProjectId)).isLF).toBe(true)
  })
})

describe('restoreLfFlagOfSegment', () => {
  test('makes the Insights project of an LF segment LF again', async ({ qx }) => {
    const project = await createProject(qx, 'kmesh', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })

    expect(await restoreLfFlagOfSegment(qx, project.segmentId)).toBe(true)
    expect(await insightsProjectOf(qx, project.insightsProjectId)).toEqual({
      isLF: true,
      touched: true,
    })
  })

  test('reports nothing to restore when Insights already shows the project as LF', async ({
    qx,
  }) => {
    const project = await createProject(qx, 'kmesh', { status: SegmentStatus.ACTIVE })

    expect(await restoreLfFlagOfSegment(qx, project.segmentId)).toBe(false)
    expect((await insightsProjectOf(qx, project.insightsProjectId)).touched).toBe(false)
  })

  test('leaves the Insights project of a segment that is not LF alone', async ({ qx }) => {
    const project = await createProject(qx, 'nonlf_tone', {
      status: SegmentStatus.ACTIVE,
      segmentIsLF: false,
      insightsIsLF: false,
    })

    expect(await restoreLfFlagOfSegment(qx, project.segmentId)).toBe(false)
    expect((await insightsProjectOf(qx, project.insightsProjectId)).isLF).toBe(false)
  })

  test('leaves the Insights project of another segment alone', async ({ qx }) => {
    const project = await createProject(qx, 'kmesh', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })
    const other = await createProject(qx, 'sermant', {
      status: SegmentStatus.ACTIVE,
      insightsIsLF: false,
    })

    await restoreLfFlagOfSegment(qx, project.segmentId)

    expect((await insightsProjectOf(qx, other.insightsProjectId)).isLF).toBe(false)
  })
})
