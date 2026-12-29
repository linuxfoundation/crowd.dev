import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import {
  HierarchyChangeNoLongerApplies,
  moveProjectToGroup,
  moveSubprojectInGroup,
} from './hierarchyApply'
import type { ProjectMove, SubprojectMove } from './hierarchyApply'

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

async function createValkey(qx: QueryExecutor, tlfIsLF = true) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'Valkey',
      slug: 'valkey-group',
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
    {
      name: 'The Linux Foundation',
      slug: 'tlf',
      sourceId: 'pcc-tlf',
      isLF: tlfIsLF,
      projects: [{ name: 'Zephyr', slug: 'zephyr', sourceId: 'pcc-zephyr', isLF: tlfIsLF }],
    },
  ])
  const [valkeyGroup, tlf] = projectGroups
  const [valkey] = valkeyGroup.projects
  return {
    valkeyGroup: valkeyGroup.row,
    valkey: valkey.row,
    subprojects: valkey.subprojects,
    tlf: tlf.row,
    zephyr: tlf.projects[0].row,
  }
}

function projectMoveOf(
  project: { id: string; name: string },
  from: { id: string; name: string } | null,
  to: { id: string; name: string },
): ProjectMove {
  return {
    kind: 'move-project',
    segmentId: project.id,
    segmentName: project.name,
    fromGroup: from ? { segmentId: from.id, name: from.name } : null,
    toGroup: { segmentId: to.id, name: to.name },
    subprojects: 2,
    step: 'this-run',
    pccProjectIds: ['pcc-valkey'],
  }
}

describe('moveProjectToGroup', () => {
  test('puts the project under the other group', async ({ qx }) => {
    const { valkeyGroup, valkey, tlf } = await createValkey(qx)

    await moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, tlf))

    expect(await placementOf(qx, valkey.id)).toEqual({
      parentId: tlf.id,
      parentName: 'The Linux Foundation',
      parentSlug: 'tlf',
      grandparentId: null,
      grandparentName: null,
      grandparentSlug: null,
      slug: 'valkey',
      type: 'project',
    })
  })

  test('takes every sub-project of the project to the new group', async ({ qx }) => {
    const { valkeyGroup, valkey, subprojects, tlf } = await createValkey(qx)

    await moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, tlf))

    for (const subproject of subprojects) {
      expect(await placementOf(qx, subproject.id)).toMatchObject({
        parentId: valkey.id,
        parentName: 'Valkey',
        parentSlug: 'valkey',
        grandparentId: tlf.id,
        grandparentName: 'The Linux Foundation',
        grandparentSlug: 'tlf',
        type: 'subproject',
      })
    }
  })

  test('refuses a group whose LF flag differs from the project', async ({ qx }) => {
    const { valkeyGroup, valkey, subprojects, tlf } = await createValkey(qx, false)
    const before = await placementOf(qx, subprojects[0].id)

    await expect(
      moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, tlf)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await placementOf(qx, subprojects[0].id)).toEqual(before)
  })

  test('leaves the old group and the projects of the new group as they are', async ({ qx }) => {
    const { valkeyGroup, valkey, tlf, zephyr } = await createValkey(qx)
    const before = [await placementOf(qx, valkeyGroup.id), await placementOf(qx, zephyr.id)]

    await moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, tlf))

    expect([await placementOf(qx, valkeyGroup.id), await placementOf(qx, zephyr.id)]).toEqual(
      before,
    )
  })

  test('refuses when the project is no longer in the group of the plan', async ({ qx }) => {
    const { valkey, subprojects, tlf, zephyr } = await createValkey(qx)
    const before = await placementOf(qx, subprojects[0].id)

    await expect(moveProjectToGroup(qx, projectMoveOf(valkey, zephyr, tlf))).rejects.toBeInstanceOf(
      HierarchyChangeNoLongerApplies,
    )
    expect(await placementOf(qx, subprojects[0].id)).toEqual(before)
  })

  test('refuses when the group already has a project with that slug', async ({ qx }) => {
    const { valkeyGroup, valkey, tlf, zephyr } = await createValkey(qx)
    await qx.result(`UPDATE segments SET slug = 'valkey' WHERE id = $(id)`, { id: zephyr.id })

    await expect(
      moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, tlf)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a destination that is not a group', async ({ qx }) => {
    const { valkeyGroup, valkey, zephyr } = await createValkey(qx)

    await expect(
      moveProjectToGroup(qx, projectMoveOf(valkey, valkeyGroup, zephyr)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a segment that is not a project', async ({ qx }) => {
    const { valkey, subprojects, tlf } = await createValkey(qx)

    await expect(
      moveProjectToGroup(qx, projectMoveOf(subprojects[0], valkey, tlf)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })
})
