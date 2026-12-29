import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { HierarchyChangeNoLongerApplies, moveSubprojectInGroup } from './hierarchyApply'
import type { SubprojectMove } from './hierarchyApply'

const test = withQx(base)

async function createOpenssf(qx: QueryExecutor) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'OpenSSF',
      slug: 'openssf',
      sourceId: 'pcc-openssf',
      projects: [
        {
          name: 'Supply Chain Integrity Working Group',
          slug: 'supply-chain',
          sourceId: 'pcc-supply-chain',
          subprojects: [
            {
              name: 'Supply Chain Integrity Working Group',
              slug: 'supply-chain',
              sourceId: 'pcc-supply-chain',
            },
          ],
        },
        {
          name: 'SLSA',
          slug: 'slsa',
          sourceId: 'pcc-slsa',
          subprojects: [{ name: 'SLSA', slug: 'slsa', sourceId: 'pcc-slsa' }],
        },
      ],
    },
    {
      name: 'The Linux Foundation',
      slug: 'tlf',
      sourceId: 'pcc-tlf',
      projects: [{ name: 'Valkey', slug: 'valkey', sourceId: 'pcc-valkey' }],
    },
  ])
  const [openssf, tlf] = projectGroups
  const [workingGroup, slsa] = openssf.projects
  return {
    group: openssf.row,
    workingGroup: workingGroup.row,
    slsaProject: slsa.row,
    slsa: slsa.subprojects[0],
    projectInOtherGroup: tlf.projects[0].row,
  }
}

function moveOf(
  subproject: { id: string; name: string },
  from: { id: string; name: string },
  to: { id: string; name: string },
  group: { id: string; name: string },
): SubprojectMove {
  return {
    kind: 'move-subproject',
    segmentId: subproject.id,
    segmentName: subproject.name,
    fromProject: { segmentId: from.id, name: from.name },
    toProject: { segmentId: to.id, name: to.name },
    toGroup: { segmentId: group.id, name: group.name },
    changesGroup: false,
    leavesProjectEmpty: true,
    step: 'this-run',
    pccProjectIds: ['pcc-slsa'],
  }
}

async function placementOf(qx: QueryExecutor, segmentId: string) {
  return qx.selectOne(
    `
    SELECT "parentId", "parentName", "parentSlug", "grandparentId", "grandparentName",
           "grandparentSlug", slug, type
    FROM segments
    WHERE id = $(segmentId)
    `,
    { segmentId },
  )
}

describe('moveSubprojectInGroup', () => {
  test('puts the sub-project under the other project of its group', async ({ qx }) => {
    const { group, workingGroup, slsaProject, slsa } = await createOpenssf(qx)

    await moveSubprojectInGroup(qx, moveOf(slsa, slsaProject, workingGroup, group))

    expect(await placementOf(qx, slsa.id)).toEqual({
      parentId: workingGroup.id,
      parentName: 'Supply Chain Integrity Working Group',
      parentSlug: 'supply-chain',
      grandparentId: group.id,
      grandparentName: 'OpenSSF',
      grandparentSlug: 'openssf',
      slug: 'slsa',
      type: 'subproject',
    })
  })

  test('moves a sub-project whose copy of the group is out of date', async ({ qx }) => {
    const { group, workingGroup, slsaProject, slsa } = await createOpenssf(qx)
    await qx.result(`UPDATE segments SET "grandparentSlug" = 'old-openssf' WHERE id = $(id)`, {
      id: slsa.id,
    })

    await moveSubprojectInGroup(qx, moveOf(slsa, slsaProject, workingGroup, group))

    expect(await placementOf(qx, slsa.id)).toMatchObject({
      parentId: workingGroup.id,
      grandparentSlug: 'old-openssf',
    })
  })

  test('leaves the old project and the other sub-projects as they are', async ({ qx }) => {
    const { group, workingGroup, slsaProject, slsa } = await createOpenssf(qx)
    const before = await placementOf(qx, slsaProject.id)

    await moveSubprojectInGroup(qx, moveOf(slsa, slsaProject, workingGroup, group))

    expect(await placementOf(qx, slsaProject.id)).toEqual(before)
  })

  test('refuses when the sub-project is no longer under the project of the plan', async ({
    qx,
  }) => {
    const { group, workingGroup, slsa } = await createOpenssf(qx)
    const before = await placementOf(qx, slsa.id)

    await expect(
      moveSubprojectInGroup(qx, moveOf(slsa, workingGroup, workingGroup, group)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await placementOf(qx, slsa.id)).toEqual(before)
  })

  test('refuses a project of another group', async ({ qx }) => {
    const { group, slsaProject, slsa, projectInOtherGroup } = await createOpenssf(qx)

    await expect(
      moveSubprojectInGroup(qx, moveOf(slsa, slsaProject, projectInOtherGroup, group)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses when the project already has a sub-project with that slug', async ({ qx }) => {
    const { group, workingGroup, slsaProject, slsa } = await createOpenssf(qx)
    await qx.result(`UPDATE segments SET slug = 'supply-chain' WHERE id = $(id)`, { id: slsa.id })

    await expect(
      moveSubprojectInGroup(qx, moveOf(slsa, slsaProject, workingGroup, group)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a segment that is not a sub-project', async ({ qx }) => {
    const { group, workingGroup, slsaProject } = await createOpenssf(qx)

    await expect(
      moveSubprojectInGroup(qx, moveOf(slsaProject, group, workingGroup, group)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })
})
