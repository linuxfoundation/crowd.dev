import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentType } from '@crowd/types'

import {
  HierarchyChangeNoLongerApplies,
  createMissingProject,
  moveProjectToGroup,
  moveSubprojectInGroup,
  moveSubprojectToOtherGroup,
  renameParent,
  retireEmptiedProject,
} from './hierarchyApply'
import type {
  ParentRename,
  ProjectCreation,
  ProjectMove,
  ProjectRetirement,
  SubprojectMove,
} from './hierarchyApply'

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

describe('moveSubprojectToOtherGroup', () => {
  async function createOpenssfAndOther(qx: QueryExecutor, tlfIsLF = true) {
    const openssf = await createOpenssf(qx)
    const { projectGroups } = await createSegments(qx, [
      {
        name: 'Other Foundation',
        slug: 'other',
        sourceId: 'pcc-other',
        isLF: tlfIsLF,
        projects: [
          {
            name: 'Zephyr',
            slug: 'zephyr',
            sourceId: 'pcc-zephyr',
            isLF: tlfIsLF,
            subprojects: [
              { name: 'Zephyr', slug: 'zephyr', sourceId: 'pcc-zephyr', isLF: tlfIsLF },
            ],
          },
        ],
      },
    ])
    const [other] = projectGroups
    return {
      ...openssf,
      otherGroup: other.row,
      zephyrProject: other.projects[0].row,
      zephyr: other.projects[0].subprojects[0],
    }
  }

  test('puts the sub-project under the project of the other group', async ({ qx }) => {
    const { slsaProject, slsa, otherGroup, zephyrProject } = await createOpenssfAndOther(qx)

    await moveSubprojectToOtherGroup(qx, moveOf(slsa, slsaProject, zephyrProject, otherGroup))

    expect(await placementOf(qx, slsa.id)).toEqual({
      parentId: zephyrProject.id,
      parentName: 'Zephyr',
      parentSlug: 'zephyr',
      grandparentId: otherGroup.id,
      grandparentName: 'Other Foundation',
      grandparentSlug: 'other',
      slug: 'slsa',
      type: 'subproject',
    })
  })

  test('leaves the sub-projects already under that project as they are', async ({ qx }) => {
    const { slsaProject, slsa, otherGroup, zephyrProject, zephyr } = await createOpenssfAndOther(qx)
    const before = await placementOf(qx, zephyr.id)

    await moveSubprojectToOtherGroup(qx, moveOf(slsa, slsaProject, zephyrProject, otherGroup))

    expect(await placementOf(qx, zephyr.id)).toEqual(before)
  })

  test('refuses when the sub-project is no longer under the project of the plan', async ({
    qx,
  }) => {
    const { workingGroup, slsa, otherGroup, zephyrProject } = await createOpenssfAndOther(qx)
    const before = await placementOf(qx, slsa.id)

    await expect(
      moveSubprojectToOtherGroup(qx, moveOf(slsa, workingGroup, zephyrProject, otherGroup)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await placementOf(qx, slsa.id)).toEqual(before)
  })

  test('refuses when the project is not in the group of the plan', async ({ qx }) => {
    const { group, slsaProject, slsa, zephyrProject } = await createOpenssfAndOther(qx)

    await expect(
      moveSubprojectToOtherGroup(qx, moveOf(slsa, slsaProject, zephyrProject, group)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a group whose LF flag differs from the sub-project', async ({ qx }) => {
    const { slsaProject, slsa, otherGroup, zephyrProject } = await createOpenssfAndOther(qx, false)

    await expect(
      moveSubprojectToOtherGroup(qx, moveOf(slsa, slsaProject, zephyrProject, otherGroup)),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses when the project already has a sub-project with that slug', async ({ qx }) => {
    const { slsaProject, slsa, otherGroup, zephyrProject } = await createOpenssfAndOther(qx)
    await qx.result(`UPDATE segments SET slug = 'zephyr' WHERE id = $(id)`, { id: slsa.id })

    await expect(
      moveSubprojectToOtherGroup(qx, moveOf(slsa, slsaProject, zephyrProject, otherGroup)),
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

function renameOf(
  segment: { id: string; name: string },
  segmentType: SegmentType,
  to: string,
): ParentRename {
  return {
    kind: 'rename',
    segmentId: segment.id,
    segmentType,
    from: segment.name,
    to,
    step: 'this-run',
    pccProjectIds: ['pcc-slsa'],
  }
}

async function namesOf(qx: QueryExecutor, segmentId: string) {
  return qx.selectOne(
    `
    SELECT name, slug, "parentName", "grandparentName"
    FROM segments
    WHERE id = $(segmentId)
    `,
    { segmentId },
  )
}

async function createInsightsProject(
  qx: QueryExecutor,
  segmentId: string,
  name: string,
  slug: string,
): Promise<string> {
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ($(name), $(slug), $(segmentId), TRUE, TRUE)
    RETURNING id
    `,
    { name, slug, segmentId },
  )
  return id
}

async function insightsProjectOf(qx: QueryExecutor, id: string) {
  return qx.selectOne(`SELECT name, slug FROM "insightsProjects" WHERE id = $(id)`, { id })
}

describe('renameParent', () => {
  test('renames a group and the copies of its name on projects and sub-projects', async ({
    qx,
  }) => {
    const { group, slsaProject, slsa } = await createOpenssf(qx)

    await renameParent(qx, renameOf(group, SegmentType.PROJECT_GROUP, 'OpenSSF Foundation'))

    expect(await namesOf(qx, group.id)).toMatchObject({
      name: 'OpenSSF Foundation',
      slug: 'openssf',
    })
    expect(await namesOf(qx, slsaProject.id)).toMatchObject({
      name: 'SLSA',
      parentName: 'OpenSSF Foundation',
    })
    expect(await namesOf(qx, slsa.id)).toMatchObject({
      name: 'SLSA',
      parentName: 'SLSA',
      grandparentName: 'OpenSSF Foundation',
    })
  })

  test('renames a project and the copy of its name on its sub-projects', async ({ qx }) => {
    const { slsaProject, slsa } = await createOpenssf(qx)

    await renameParent(qx, renameOf(slsaProject, SegmentType.PROJECT, 'SLSA Framework'))

    expect(await namesOf(qx, slsaProject.id)).toMatchObject({
      name: 'SLSA Framework',
      slug: 'slsa',
      parentName: 'OpenSSF',
    })
    expect(await namesOf(qx, slsa.id)).toEqual({
      name: 'SLSA',
      slug: 'slsa',
      parentName: 'SLSA Framework',
      grandparentName: 'OpenSSF',
    })
  })

  test('leaves the segments of other parents as they are', async ({ qx }) => {
    const { group, workingGroup, projectInOtherGroup } = await createOpenssf(qx)
    const before = await namesOf(qx, projectInOtherGroup.id)

    await renameParent(qx, renameOf(group, SegmentType.PROJECT_GROUP, 'OpenSSF Foundation'))

    expect(await namesOf(qx, projectInOtherGroup.id)).toEqual(before)
    expect(await namesOf(qx, workingGroup.id)).toMatchObject({
      name: 'Supply Chain Integrity Working Group',
    })
  })

  test('leaves an empty copy of the name empty', async ({ qx }) => {
    const { group, slsa } = await createOpenssf(qx)
    await qx.result(`UPDATE segments SET "grandparentName" = '' WHERE id = $(id)`, { id: slsa.id })

    await renameParent(qx, renameOf(group, SegmentType.PROJECT_GROUP, 'OpenSSF Foundation'))

    expect(await namesOf(qx, slsa.id)).toMatchObject({ grandparentName: '' })
  })

  test('refuses when the name is no longer the one of the plan', async ({ qx }) => {
    const { group, slsaProject } = await createOpenssf(qx)
    const stale = {
      ...renameOf(group, SegmentType.PROJECT_GROUP, 'OpenSSF Foundation'),
      from: 'Old',
    }

    await expect(renameParent(qx, stale)).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await namesOf(qx, slsaProject.id)).toMatchObject({ parentName: 'OpenSSF' })
  })

  test('refuses a name another segment of that level already has', async ({ qx }) => {
    const { group } = await createOpenssf(qx)

    await expect(
      renameParent(qx, renameOf(group, SegmentType.PROJECT_GROUP, 'The Linux Foundation')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await namesOf(qx, group.id)).toMatchObject({ name: 'OpenSSF' })
  })

  test('renames the Insights project of the parent', async ({ qx }) => {
    const { slsaProject } = await createOpenssf(qx)
    const insightsProjectId = await createInsightsProject(qx, slsaProject.id, 'SLSA', 'slsa')

    await renameParent(qx, renameOf(slsaProject, SegmentType.PROJECT, 'SLSA Framework'))

    expect(await insightsProjectOf(qx, insightsProjectId)).toEqual({
      name: 'SLSA Framework',
      slug: 'slsa',
    })
  })

  test('refuses when another Insights project already has the new name', async ({ qx }) => {
    const { slsaProject, workingGroup } = await createOpenssf(qx)
    const insightsProjectId = await createInsightsProject(qx, slsaProject.id, 'SLSA', 'slsa')
    await createInsightsProject(qx, workingGroup.id, 'SLSA Framework', 'slsa-framework')

    await expect(
      renameParent(qx, renameOf(slsaProject, SegmentType.PROJECT, 'SLSA Framework')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await namesOf(qx, slsaProject.id)).toMatchObject({ name: 'SLSA' })
    expect(await insightsProjectOf(qx, insightsProjectId)).toEqual({ name: 'SLSA', slug: 'slsa' })
  })

  test('renames the segment when its Insights project has a name of its own', async ({ qx }) => {
    const { slsaProject } = await createOpenssf(qx)
    const insightsProjectId = await createInsightsProject(qx, slsaProject.id, 'SLSA spec', 'slsa')

    await renameParent(qx, renameOf(slsaProject, SegmentType.PROJECT, 'SLSA Framework'))

    expect(await namesOf(qx, slsaProject.id)).toMatchObject({ name: 'SLSA Framework' })
    expect(await insightsProjectOf(qx, insightsProjectId)).toEqual({
      name: 'SLSA spec',
      slug: 'slsa',
    })
  })

  test('refuses a segment of another level', async ({ qx }) => {
    const { slsaProject } = await createOpenssf(qx)

    await expect(
      renameParent(qx, renameOf(slsaProject, SegmentType.PROJECT_GROUP, 'SLSA Framework')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })
})

function creationOf(
  group: { id: string; name: string },
  overrides: Partial<ProjectCreation> = {},
): ProjectCreation {
  return {
    kind: 'create-project',
    pccProjectId: 'pcc-scorecard',
    projectName: 'Scorecard',
    projectSlug: 'scorecard',
    group: { segmentId: group.id, name: group.name },
    step: 'this-run',
    pccProjectIds: ['pcc-scorecard'],
    ...overrides,
  }
}

async function projectsOfPccProject(qx: QueryExecutor, pccProjectId: string) {
  return qx.select(
    `
    SELECT name, slug, type, "isLF", "parentId", "parentName", "parentSlug", "grandparentId"
    FROM segments
    WHERE "sourceId" = $(pccProjectId)
    `,
    { pccProjectId },
  )
}

describe('createMissingProject', () => {
  test('creates the project under the group, linked to its PCC project', async ({ qx }) => {
    const { group } = await createOpenssf(qx)

    await createMissingProject(qx, creationOf(group))

    expect(await projectsOfPccProject(qx, 'pcc-scorecard')).toEqual([
      {
        name: 'Scorecard',
        slug: 'scorecard',
        type: 'project',
        isLF: true,
        parentId: group.id,
        parentName: 'OpenSSF',
        parentSlug: 'openssf',
        grandparentId: null,
      },
    ])
  })

  test('refuses when a project already carries that PCC id', async ({ qx }) => {
    const { group } = await createOpenssf(qx)

    await expect(
      createMissingProject(qx, creationOf(group, { pccProjectId: 'pcc-valkey' })),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses when the group already has a project with that slug', async ({ qx }) => {
    const { group } = await createOpenssf(qx)

    await expect(
      createMissingProject(qx, creationOf(group, { projectSlug: 'slsa' })),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await projectsOfPccProject(qx, 'pcc-scorecard')).toEqual([])
  })

  test('refuses when a project of another group has that slug', async ({ qx }) => {
    const { group } = await createOpenssf(qx)

    await expect(
      createMissingProject(qx, creationOf(group, { projectSlug: 'valkey' })),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses when another project already has that name in another case', async ({ qx }) => {
    const { group } = await createOpenssf(qx)

    await expect(
      createMissingProject(qx, creationOf(group, { projectName: 'valkey' })),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a group that is not LF', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      { name: 'Community', slug: 'nonlf_community', isLF: false },
    ])

    await expect(createMissingProject(qx, creationOf(projectGroups[0].row))).rejects.toBeInstanceOf(
      HierarchyChangeNoLongerApplies,
    )
    expect(await projectsOfPccProject(qx, 'pcc-scorecard')).toEqual([])
  })

  test('refuses a destination that is not a group', async ({ qx }) => {
    const { slsaProject } = await createOpenssf(qx)

    await expect(createMissingProject(qx, creationOf(slsaProject))).rejects.toBeInstanceOf(
      HierarchyChangeNoLongerApplies,
    )
  })
})

function retirementOf(
  project: { id: string; name: string; slug: string },
  pccProjectId: string,
): ProjectRetirement {
  return {
    kind: 'retire-project',
    segmentId: project.id,
    segmentName: project.name,
    segmentSlug: project.slug,
    pccProjectId,
    step: 'this-run',
    pccProjectIds: [pccProjectId],
  }
}

async function identityOf(qx: QueryExecutor, segmentId: string) {
  return qx.selectOne(`SELECT name, slug, "sourceId" FROM segments WHERE id = $(segmentId)`, {
    segmentId,
  })
}

async function createIntegration(qx: QueryExecutor, segmentId: string): Promise<string> {
  const integrationId = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO integrations (id, platform, status, "tenantId", "segmentId", "createdAt", "updatedAt")
    VALUES ($(integrationId), 'git', 'done', $(tenantId), $(segmentId), NOW(), NOW())
    `,
    { integrationId, tenantId: DEFAULT_TENANT_ID, segmentId },
  )
  return integrationId
}

async function createEmptiedSlsaProject(qx: QueryExecutor) {
  const segments = await createOpenssf(qx)
  const { group, workingGroup, slsaProject, slsa } = segments
  await moveSubprojectInGroup(qx, moveOf(slsa, slsaProject, workingGroup, group))
  return segments
}

describe('retireEmptiedProject', () => {
  test('renames the emptied project and frees its PCC id', async ({ qx }) => {
    const { slsaProject, slsa } = await createEmptiedSlsaProject(qx)

    await retireEmptiedProject(qx, retirementOf(slsaProject, 'pcc-slsa'))

    expect(await identityOf(qx, slsaProject.id)).toEqual({
      name: 'SLSA_delete',
      slug: 'slsa_delete',
      sourceId: null,
    })
    expect(await identityOf(qx, slsa.id)).toEqual({
      name: 'SLSA',
      slug: 'slsa',
      sourceId: 'pcc-slsa',
    })
  })

  test('refuses a project that still has a sub-project', async ({ qx }) => {
    const { slsaProject } = await createOpenssf(qx)

    await expect(
      retireEmptiedProject(qx, retirementOf(slsaProject, 'pcc-slsa')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await identityOf(qx, slsaProject.id)).toMatchObject({ name: 'SLSA', slug: 'slsa' })
  })

  test('refuses a project whose PCC project is not a sub-project anywhere', async ({ qx }) => {
    const { projectInOtherGroup } = await createOpenssf(qx)

    await expect(
      retireEmptiedProject(qx, retirementOf(projectInOtherGroup, 'pcc-valkey')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a project that has an Insights project', async ({ qx }) => {
    const { slsaProject } = await createEmptiedSlsaProject(qx)
    await createInsightsProject(qx, slsaProject.id, 'SLSA', 'slsa')

    await expect(
      retireEmptiedProject(qx, retirementOf(slsaProject, 'pcc-slsa')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await identityOf(qx, slsaProject.id)).toMatchObject({ sourceId: 'pcc-slsa' })
  })

  test('refuses a project that has a live integration', async ({ qx }) => {
    const { slsaProject } = await createEmptiedSlsaProject(qx)
    await createIntegration(qx, slsaProject.id)

    await expect(
      retireEmptiedProject(qx, retirementOf(slsaProject, 'pcc-slsa')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
    expect(await identityOf(qx, slsaProject.id)).toEqual({
      name: 'SLSA',
      slug: 'slsa',
      sourceId: 'pcc-slsa',
    })
  })

  test('retires a project whose integration is deleted', async ({ qx }) => {
    const { slsaProject } = await createEmptiedSlsaProject(qx)
    const integrationId = await createIntegration(qx, slsaProject.id)
    await qx.result(`UPDATE integrations SET "deletedAt" = NOW() WHERE id = $(integrationId)`, {
      integrationId,
    })

    await retireEmptiedProject(qx, retirementOf(slsaProject, 'pcc-slsa'))

    expect(await identityOf(qx, slsaProject.id)).toMatchObject({ slug: 'slsa_delete' })
  })

  test('refuses when the project no longer carries the PCC id of the plan', async ({ qx }) => {
    const { slsaProject } = await createEmptiedSlsaProject(qx)

    await expect(
      retireEmptiedProject(qx, retirementOf(slsaProject, 'pcc-supply-chain')),
    ).rejects.toBeInstanceOf(HierarchyChangeNoLongerApplies)
  })

  test('refuses a segment that is not a project', async ({ qx }) => {
    const { slsa } = await createOpenssf(qx)

    await expect(retireEmptiedProject(qx, retirementOf(slsa, 'pcc-slsa'))).rejects.toBeInstanceOf(
      HierarchyChangeNoLongerApplies,
    )
  })
})
