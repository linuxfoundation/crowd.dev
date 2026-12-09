import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import {
  applyParentMetadata,
  loadInsightsProjectsOfSegments,
  loadParentSegments,
} from './parentMetadata'

const test = withQx(base)

async function createCncf(qx: QueryExecutor) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'CNCF',
      slug: 'cncf',
      sourceId: 'pcc-cncf',
      projects: [
        {
          name: 'Kubernetes',
          slug: 'k8s',
          sourceId: 'pcc-kubernetes',
          subprojects: [{ name: 'Kubernetes', slug: 'k8s', sourceId: 'pcc-kubernetes' }],
        },
      ],
    },
  ])
  const [group] = projectGroups
  return { group: group.row, subproject: group.projects[0].subprojects[0] }
}

async function insertInsightsProject(
  qx: QueryExecutor,
  segmentId: string,
  enabled = true,
): Promise<string> {
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ('Kubernetes', 'k8s', $(segmentId), TRUE, $(enabled))
    RETURNING id
    `,
    { segmentId, enabled },
  )
  return id
}

async function isEnabled(qx: QueryExecutor, insightsProjectId: string): Promise<boolean> {
  const row = await qx.selectOne(`SELECT enabled FROM "insightsProjects" WHERE id = $(id)`, {
    id: insightsProjectId,
  })
  return row.enabled
}

describe('loadParentSegments', () => {
  test('returns the segments that carry one of the PCC ids', async ({ qx }) => {
    const { group } = await createCncf(qx)

    const segments = await loadParentSegments(qx, ['pcc-cncf'])

    expect(segments).toEqual([
      {
        id: group.id,
        type: 'projectGroup',
        name: 'CNCF',
        sourceId: 'pcc-cncf',
        status: SegmentStatus.ACTIVE,
        maturity: null,
        description: null,
      },
    ])
  })

  test('returns nothing when no PCC id is given', async ({ qx }) => {
    await createCncf(qx)

    expect(await loadParentSegments(qx, [])).toEqual([])
  })
})

describe('applyParentMetadata', () => {
  test('writes the planned fields and leaves the others as they are', async ({ qx }) => {
    const { group, subproject } = await createCncf(qx)
    const insightsProjectId = await insertInsightsProject(qx, subproject.id)

    await applyParentMetadata(qx, {
      segments: [
        {
          segmentId: group.id,
          segmentType: 'projectGroup',
          segmentName: 'CNCF',
          pccProjectId: 'pcc-cncf',
          description: { from: null, to: 'Cloud native computing' },
          showsOnInsights: false,
        },
      ],
      insightsProjects: [
        {
          insightsProjectId,
          segmentId: subproject.id,
          pccProjectId: 'pcc-kubernetes',
          logoUrl: { from: null, to: 'https://logos.test/k8s.svg' },
        },
      ],
    })

    expect(await loadParentSegments(qx, ['pcc-cncf'])).toMatchObject([
      { status: SegmentStatus.ACTIVE, maturity: null, description: 'Cloud native computing' },
    ])
    expect(await loadInsightsProjectsOfSegments(qx, [subproject.id])).toEqual([
      {
        id: insightsProjectId,
        segmentId: subproject.id,
        description: null,
        logoUrl: 'https://logos.test/k8s.svg',
      },
    ])
  })

  test('writes a new status and maturity on the segment', async ({ qx }) => {
    const { group } = await createCncf(qx)

    await applyParentMetadata(qx, {
      segments: [
        {
          segmentId: group.id,
          segmentType: 'projectGroup',
          segmentName: 'CNCF',
          pccProjectId: 'pcc-cncf',
          status: { from: SegmentStatus.ACTIVE, to: SegmentStatus.ARCHIVED },
          maturity: { from: null, to: 'Graduated' },
          showsOnInsights: false,
        },
      ],
      insightsProjects: [],
    })

    expect(await loadParentSegments(qx, ['pcc-cncf'])).toMatchObject([
      { status: SegmentStatus.ARCHIVED, maturity: 'Graduated', description: null },
    ])
  })

  test('shows the hidden Insights project of a parent that leaves formation', async ({ qx }) => {
    const { subproject } = await createCncf(qx)
    const insightsProjectId = await insertInsightsProject(qx, subproject.id, false)

    await applyParentMetadata(qx, {
      segments: [
        {
          segmentId: subproject.id,
          segmentType: 'subproject',
          segmentName: 'Kubernetes',
          pccProjectId: 'pcc-kubernetes',
          status: { from: SegmentStatus.FORMATION, to: SegmentStatus.ACTIVE },
          showsOnInsights: true,
        },
      ],
      insightsProjects: [],
    })

    expect(await isEnabled(qx, insightsProjectId)).toBe(true)
  })

  test.for([
    { restoreLfFlag: true, isLfAfter: true },
    { restoreLfFlag: false, isLfAfter: false },
  ])(
    'leaves the Insights project of a parent that leaves formation with isLF $isLfAfter when restoreLfFlag is $restoreLfFlag',
    async ({ restoreLfFlag, isLfAfter }, { qx }) => {
      const { subproject } = await createCncf(qx)
      const insightsProjectId = await insertInsightsProject(qx, subproject.id)
      await qx.result(`UPDATE "insightsProjects" SET "isLF" = FALSE WHERE id = $(id)`, {
        id: insightsProjectId,
      })

      await applyParentMetadata(
        qx,
        {
          segments: [
            {
              segmentId: subproject.id,
              segmentType: 'subproject',
              segmentName: 'Kubernetes',
              pccProjectId: 'pcc-kubernetes',
              status: { from: SegmentStatus.FORMATION, to: SegmentStatus.ACTIVE },
              showsOnInsights: true,
            },
          ],
          insightsProjects: [],
        },
        { restoreLfFlag },
      )

      const { isLF } = await qx.selectOne(
        `SELECT "isLF" FROM "insightsProjects" WHERE id = $(id)`,
        {
          id: insightsProjectId,
        },
      )
      expect(isLF).toBe(isLfAfter)
    },
  )

  test('leaves a hidden Insights project hidden when the status change does not show it', async ({
    qx,
  }) => {
    const { subproject } = await createCncf(qx)
    const insightsProjectId = await insertInsightsProject(qx, subproject.id, false)

    await applyParentMetadata(qx, {
      segments: [
        {
          segmentId: subproject.id,
          segmentType: 'subproject',
          segmentName: 'Kubernetes',
          pccProjectId: 'pcc-kubernetes',
          status: { from: SegmentStatus.ACTIVE, to: SegmentStatus.ARCHIVED },
          showsOnInsights: false,
        },
      ],
      insightsProjects: [],
    })

    expect(await isEnabled(qx, insightsProjectId)).toBe(false)
  })
})
