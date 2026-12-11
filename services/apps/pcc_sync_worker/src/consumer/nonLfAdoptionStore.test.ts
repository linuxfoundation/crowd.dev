import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import { AdoptionNoLongerApplies, applyNonLfAdoption, loadAdoptionFacts } from './nonLfAdoption'
import type { Adoption, PccProjectWithNonLfCandidates } from './nonLfAdoption'

const test = withQx(base)

async function createExternalProject(
  qx: QueryExecutor,
  slug: string,
  subprojectSlugs: string[] = [slug],
): Promise<{ projectId: string; subprojectIds: string[] }> {
  const { projectGroups } = await createSegments(qx, [
    {
      name: `group of ${slug}`,
      slug: `group-${slug}`,
      isLF: false,
      projects: [
        {
          name: slug,
          slug,
          isLF: false,
          subprojects: subprojectSlugs.map((s) => ({ name: s, slug: s, isLF: false })),
        },
      ],
    },
  ])
  const [project] = projectGroups[0].projects
  return {
    projectId: project.row.id,
    subprojectIds: project.subprojects.map((subproject) => subproject.id),
  }
}

async function createInsightsProject(
  qx: QueryExecutor,
  slug: string,
  segmentId: string | null,
  { deleted = false } = {},
): Promise<string> {
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled, "deletedAt")
    VALUES ($(slug), $(slug), $(segmentId), FALSE, TRUE, $(deletedAt))
    RETURNING id
    `,
    { slug, segmentId, deletedAt: deleted ? new Date() : null },
  )
  return id
}

function pccProject(pccSlug: string, candidateId: string): PccProjectWithNonLfCandidates {
  return {
    pccProjectId: `pcc-${pccSlug}`,
    pccSlug,
    name: pccSlug,
    status: SegmentStatus.ACTIVE,
    creationTarget: null,
    candidates: [
      {
        id: candidateId,
        slug: `nonlf_${pccSlug}`,
        name: pccSlug,
        sourceId: null,
        isLF: false,
        matchedOn: ['name'],
      },
    ],
  }
}

describe('loadAdoptionFacts', () => {
  test('describes the candidate, its project and its Insights project', async ({ qx }) => {
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const insightsProjectId = await createInsightsProject(
      qx,
      'vmware-tanzu-velero',
      velero.subprojectIds[0],
    )

    const facts = await loadAdoptionFacts(qx, [pccProject('velero', velero.subprojectIds[0])])

    expect(facts.byCandidateId.get(velero.subprojectIds[0])).toEqual({
      subprojectId: velero.subprojectIds[0],
      parentId: velero.projectId,
      parentSlug: 'nonlf_vmware-tanzu-velero',
      parentIsLF: false,
      parentSourceId: null,
      parentChildren: 1,
      insightsProjectId,
      insightsSlug: 'vmware-tanzu-velero',
    })
  })

  test('counts the other sub-projects of the candidate project', async ({ qx }) => {
    const cue = await createExternalProject(qx, 'nonlf_cue-lang', ['nonlf_cue-lang', 'nonlf_cue-2'])

    const facts = await loadAdoptionFacts(qx, [pccProject('cue', cue.subprojectIds[0])])

    expect(facts.byCandidateId.get(cue.subprojectIds[0])?.parentChildren).toBe(2)
  })

  test('has no Insights project for a candidate whose Insights project is deleted', async ({
    qx,
  }) => {
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    await createInsightsProject(qx, 'vmware-tanzu-velero', velero.subprojectIds[0], {
      deleted: true,
    })

    const facts = await loadAdoptionFacts(qx, [pccProject('velero', velero.subprojectIds[0])])

    expect(facts.byCandidateId.get(velero.subprojectIds[0])).toMatchObject({
      insightsProjectId: null,
      insightsSlug: null,
    })
  })

  test('says which Insights project already has a PCC slug, deleted ones included', async ({
    qx,
  }) => {
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const owner = await createInsightsProject(qx, 'velero', null)
    const deletedOwner = await createInsightsProject(qx, 'osquery', null, { deleted: true })
    await createInsightsProject(qx, 'cue', null)

    const facts = await loadAdoptionFacts(qx, [
      pccProject('velero', velero.subprojectIds[0]),
      pccProject('osquery', velero.subprojectIds[0]),
    ])

    expect(Object.fromEntries(facts.insightsProjectIdBySlug)).toEqual({
      velero: owner,
      osquery: deletedOwner,
    })
  })

  test('returns nothing when there is no candidate', async ({ qx }) => {
    const facts = await loadAdoptionFacts(qx, [])

    expect(facts.byCandidateId.size).toBe(0)
    expect(facts.insightsProjectIdBySlug.size).toBe(0)
  })
})

async function createLfGroup(
  qx: QueryExecutor,
  slug: string,
  projectSlug?: string,
): Promise<{ groupId: string; projectId: string | null }> {
  const { projectGroups } = await createSegments(qx, [
    {
      name: slug,
      slug,
      projects: projectSlug
        ? [
            {
              name: projectSlug,
              slug: projectSlug,
              subprojects: [{ name: projectSlug, slug: projectSlug }],
            },
          ]
        : [],
    },
  ])
  return {
    groupId: projectGroups[0].row.id,
    projectId: projectGroups[0].projects[0]?.row.id ?? null,
  }
}

async function createCollection(qx: QueryExecutor, slug: string): Promise<string> {
  const { id }: { id: string } = await qx.selectOne(
    `INSERT INTO collections (name, slug) VALUES ($(slug), $(slug)) RETURNING id`,
    { slug },
  )
  return id
}

async function segmentOf(qx: QueryExecutor, id: string) {
  return qx.selectOne(
    `
    SELECT slug, name, "isLF", "sourceId", "parentId", "parentSlug", "parentName",
           "grandparentId", "grandparentSlug", "grandparentName"
    FROM segments
    WHERE id = $(id)
    `,
    { id },
  )
}

async function collectionSlugsOf(qx: QueryExecutor, insightsProjectId: string): Promise<string[]> {
  const rows: { slug: string }[] = await qx.select(
    `
    SELECT c.slug
    FROM "collectionsInsightsProjects" cip
    JOIN collections c ON c.id = cip."collectionId"
    WHERE cip."insightsProjectId" = $(insightsProjectId)
      AND cip."deletedAt" IS NULL
    ORDER BY c.slug
    `,
    { insightsProjectId },
  )
  return rows.map((row) => row.slug)
}

describe('applyNonLfAdoption', () => {
  test('moves the project and its sub-project under the PCC group as LF, with the PCC slug', async ({
    qx,
  }) => {
    const cncf = await createLfGroup(qx, 'cncf')
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const [subprojectId] = velero.subprojectIds
    const insightsProjectId = await createInsightsProject(qx, 'vmware-tanzu-velero', subprojectId)
    const adoption: Adoption = {
      action: 'ADOPT',
      pccProjectId: 'pcc-velero',
      pccSlug: 'velero',
      pccName: 'Velero',
      group: { id: cncf.groupId, slug: 'cncf', name: 'cncf' },
      project: null,
      adoptedProject: {
        id: velero.projectId,
        slugFrom: 'nonlf_vmware-tanzu-velero',
        slugTo: 'velero',
      },
      subproject: { id: subprojectId, slugFrom: 'nonlf_vmware-tanzu-velero', slugTo: 'velero' },
      subprojectParentId: velero.projectId,
      insightsProject: { id: insightsProjectId, slugFrom: 'vmware-tanzu-velero', slugTo: 'velero' },
      insightsUrlChanges: true,
    }

    await applyNonLfAdoption(qx, adoption, null)

    expect(await segmentOf(qx, velero.projectId)).toEqual({
      slug: 'velero',
      name: 'Velero',
      isLF: true,
      sourceId: 'pcc-velero',
      parentId: cncf.groupId,
      parentSlug: 'cncf',
      parentName: 'cncf',
      grandparentId: null,
      grandparentSlug: null,
      grandparentName: null,
    })
    expect(await segmentOf(qx, subprojectId)).toEqual({
      slug: 'velero',
      name: 'Velero',
      isLF: true,
      sourceId: 'pcc-velero',
      parentId: velero.projectId,
      parentSlug: 'velero',
      parentName: 'Velero',
      grandparentId: cncf.groupId,
      grandparentSlug: 'cncf',
      grandparentName: 'cncf',
    })
    expect(
      await qx.selectOne(`SELECT slug, "isLF" FROM "insightsProjects" WHERE id = $(id)`, {
        id: insightsProjectId,
      }),
    ).toEqual({ slug: 'velero', isLF: true })
  })

  test('moves only the sub-project when PCC has it under an existing project', async ({ qx }) => {
    const react = await createLfGroup(qx, 'react-foundation', 'react')
    const web = await createExternalProject(qx, 'nonlf_necolas-react-native-web')
    const [subprojectId] = web.subprojectIds
    const insightsProjectId = await createInsightsProject(
      qx,
      'necolas-react-native-web',
      subprojectId,
    )

    await applyNonLfAdoption(
      qx,
      {
        action: 'ADOPT',
        pccProjectId: 'pcc-rnw',
        pccSlug: 'react-native-web',
        pccName: 'React Native Web',
        group: { id: react.groupId, slug: 'react-foundation', name: 'react-foundation' },
        project: { id: react.projectId as string, slug: 'react', name: 'react' },
        adoptedProject: null,
        subproject: {
          id: subprojectId,
          slugFrom: 'nonlf_necolas-react-native-web',
          slugTo: 'react-native-web',
        },
        subprojectParentId: web.projectId,
        insightsProject: {
          id: insightsProjectId,
          slugFrom: 'necolas-react-native-web',
          slugTo: 'react-native-web',
        },
        insightsUrlChanges: true,
      },
      null,
    )

    expect(await segmentOf(qx, subprojectId)).toMatchObject({
      slug: 'react-native-web',
      isLF: true,
      sourceId: 'pcc-rnw',
      parentId: react.projectId,
      parentSlug: 'react',
      grandparentId: react.groupId,
      grandparentSlug: 'react-foundation',
    })
    expect(await segmentOf(qx, web.projectId)).toMatchObject({
      slug: 'nonlf_necolas-react-native-web',
      isLF: false,
      sourceId: null,
    })
  })

  test('adds the collection of the group and the Linux Foundation one, and keeps the others', async ({
    qx,
  }) => {
    const cncf = await createLfGroup(qx, 'cncf')
    const cncfCollection = await createCollection(qx, 'cncf')
    const lfCollection = await createCollection(qx, 'linux-foundation')
    const backupTools = await createCollection(qx, 'backup-tools')
    await createCollection(qx, 'unrelated')
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const [subprojectId] = velero.subprojectIds
    const insightsProjectId = await createInsightsProject(qx, 'vmware-tanzu-velero', subprojectId)
    await qx.result(
      `
      INSERT INTO "collectionsInsightsProjects" ("collectionId", "insightsProjectId", starred)
      VALUES ($(backupTools), $(insightsProjectId), TRUE), ($(cncfCollection), $(insightsProjectId), TRUE)
      `,
      { backupTools, cncfCollection, insightsProjectId },
    )

    await applyNonLfAdoption(
      qx,
      {
        action: 'ADOPT',
        pccProjectId: 'pcc-velero',
        pccSlug: 'velero',
        pccName: 'Velero',
        group: { id: cncf.groupId, slug: 'cncf', name: 'cncf' },
        project: null,
        adoptedProject: {
          id: velero.projectId,
          slugFrom: 'nonlf_vmware-tanzu-velero',
          slugTo: 'velero',
        },
        subproject: { id: subprojectId, slugFrom: 'nonlf_vmware-tanzu-velero', slugTo: 'velero' },
        subprojectParentId: velero.projectId,
        insightsProject: {
          id: insightsProjectId,
          slugFrom: 'vmware-tanzu-velero',
          slugTo: 'velero',
        },
        insightsUrlChanges: true,
      },
      lfCollection,
    )

    expect(await collectionSlugsOf(qx, insightsProjectId)).toEqual([
      'backup-tools',
      'cncf',
      'linux-foundation',
    ])
  })

  test('changes nothing when the project is no longer as the plan saw it', async ({ qx }) => {
    const cncf = await createLfGroup(qx, 'cncf')
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const [subprojectId] = velero.subprojectIds
    await qx.result(`UPDATE segments SET "sourceId" = 'pcc-other' WHERE id = $(id)`, {
      id: subprojectId,
    })

    await expect(
      applyNonLfAdoption(
        qx,
        {
          action: 'ADOPT',
          pccProjectId: 'pcc-velero',
          pccSlug: 'velero',
          pccName: 'Velero',
          group: { id: cncf.groupId, slug: 'cncf', name: 'cncf' },
          project: null,
          adoptedProject: {
            id: velero.projectId,
            slugFrom: 'nonlf_vmware-tanzu-velero',
            slugTo: 'velero',
          },
          subproject: { id: subprojectId, slugFrom: 'nonlf_vmware-tanzu-velero', slugTo: 'velero' },
          subprojectParentId: velero.projectId,
          insightsProject: {
            id: await createInsightsProject(qx, 'vmware-tanzu-velero', subprojectId),
            slugFrom: 'vmware-tanzu-velero',
            slugTo: 'velero',
          },
          insightsUrlChanges: true,
        },
        null,
      ),
    ).rejects.toThrow(AdoptionNoLongerApplies)

    expect(await segmentOf(qx, velero.projectId)).toMatchObject({
      slug: 'nonlf_vmware-tanzu-velero',
      isLF: false,
      sourceId: null,
    })
  })

  test('changes nothing when the project got another sub-project since the plan', async ({
    qx,
  }) => {
    const cncf = await createLfGroup(qx, 'cncf')
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero', [
      'nonlf_vmware-tanzu-velero',
      'nonlf_velero-plugins',
    ])
    const [subprojectId, otherSubprojectId] = velero.subprojectIds

    await expect(
      applyNonLfAdoption(
        qx,
        {
          action: 'ADOPT',
          pccProjectId: 'pcc-velero',
          pccSlug: 'velero',
          pccName: 'Velero',
          group: { id: cncf.groupId, slug: 'cncf', name: 'cncf' },
          project: null,
          adoptedProject: {
            id: velero.projectId,
            slugFrom: 'nonlf_vmware-tanzu-velero',
            slugTo: 'velero',
          },
          subproject: { id: subprojectId, slugFrom: 'nonlf_vmware-tanzu-velero', slugTo: 'velero' },
          subprojectParentId: velero.projectId,
          insightsProject: {
            id: await createInsightsProject(qx, 'vmware-tanzu-velero', subprojectId),
            slugFrom: 'vmware-tanzu-velero',
            slugTo: 'velero',
          },
          insightsUrlChanges: true,
        },
        null,
      ),
    ).rejects.toThrow(AdoptionNoLongerApplies)

    expect(await segmentOf(qx, velero.projectId)).toMatchObject({
      slug: 'nonlf_vmware-tanzu-velero',
      isLF: false,
      sourceId: null,
    })
    expect(await segmentOf(qx, otherSubprojectId)).toMatchObject({
      isLF: false,
      parentId: velero.projectId,
      parentSlug: 'nonlf_vmware-tanzu-velero',
    })
  })

  test('leaves a community collection that has the slug of the group alone', async ({ qx }) => {
    const cncf = await createLfGroup(qx, 'cncf')
    await qx.result(`INSERT INTO "insightsSsoUsers" (id) VALUES ('auth0|someone')`)
    await qx.result(
      `INSERT INTO collections (name, slug, "ssoUserId") VALUES ('cncf', 'cncf', 'auth0|someone')`,
    )
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const [subprojectId] = velero.subprojectIds
    const insightsProjectId = await createInsightsProject(qx, 'vmware-tanzu-velero', subprojectId)

    await applyNonLfAdoption(
      qx,
      {
        action: 'ADOPT',
        pccProjectId: 'pcc-velero',
        pccSlug: 'velero',
        pccName: 'Velero',
        group: { id: cncf.groupId, slug: 'cncf', name: 'cncf' },
        project: null,
        adoptedProject: {
          id: velero.projectId,
          slugFrom: 'nonlf_vmware-tanzu-velero',
          slugTo: 'velero',
        },
        subproject: { id: subprojectId, slugFrom: 'nonlf_vmware-tanzu-velero', slugTo: 'velero' },
        subprojectParentId: velero.projectId,
        insightsProject: {
          id: insightsProjectId,
          slugFrom: 'vmware-tanzu-velero',
          slugTo: 'velero',
        },
        insightsUrlChanges: true,
      },
      null,
    )

    expect(await collectionSlugsOf(qx, insightsProjectId)).toEqual([])
  })

  async function veleroReadyToAdopt(qx: QueryExecutor) {
    const cncf = await createLfGroup(qx, 'cncf')
    const velero = await createExternalProject(qx, 'nonlf_vmware-tanzu-velero')
    const [subprojectId] = velero.subprojectIds
    const insightsProjectId = await createInsightsProject(qx, 'vmware-tanzu-velero', subprojectId)
    const adoption: Adoption = {
      action: 'ADOPT',
      pccProjectId: 'pcc-velero',
      pccSlug: 'velero',
      pccName: 'Velero',
      group: { id: cncf.groupId, slug: 'cncf', name: 'cncf' },
      project: null,
      adoptedProject: {
        id: velero.projectId,
        slugFrom: 'nonlf_vmware-tanzu-velero',
        slugTo: 'velero',
      },
      subproject: { id: subprojectId, slugFrom: 'nonlf_vmware-tanzu-velero', slugTo: 'velero' },
      subprojectParentId: velero.projectId,
      insightsProject: { id: insightsProjectId, slugFrom: 'vmware-tanzu-velero', slugTo: 'velero' },
      insightsUrlChanges: true,
    }
    return { velero, subprojectId, insightsProjectId, adoption }
  }

  async function expectStillNonLf(qx: QueryExecutor, segmentIds: string[]) {
    for (const id of segmentIds) {
      expect(await segmentOf(qx, id)).toMatchObject({
        slug: 'nonlf_vmware-tanzu-velero',
        isLF: false,
        sourceId: null,
      })
    }
  }

  test('changes nothing when the sub-project left the project since the plan', async ({ qx }) => {
    const { velero, subprojectId, adoption } = await veleroReadyToAdopt(qx)
    const other = await createExternalProject(qx, 'nonlf_other')
    await qx.result(`UPDATE segments SET "parentId" = $(parentId) WHERE id = $(id)`, {
      id: subprojectId,
      parentId: other.projectId,
    })

    await expect(applyNonLfAdoption(qx, adoption, null)).rejects.toThrow(AdoptionNoLongerApplies)

    await expectStillNonLf(qx, [velero.projectId, subprojectId])
  })

  test('undoes the segments when the Insights project is no longer as the plan saw it', async ({
    qx,
  }) => {
    const { velero, subprojectId, insightsProjectId, adoption } = await veleroReadyToAdopt(qx)
    await qx.result(`UPDATE "insightsProjects" SET slug = 'renamed-by-hand' WHERE id = $(id)`, {
      id: insightsProjectId,
    })

    await expect(applyNonLfAdoption(qx, adoption, null)).rejects.toThrow(AdoptionNoLongerApplies)

    await expectStillNonLf(qx, [velero.projectId, subprojectId])
  })

  test('undoes the segments when another Insights project took the PCC slug', async ({ qx }) => {
    const { velero, subprojectId, insightsProjectId, adoption } = await veleroReadyToAdopt(qx)
    await createInsightsProject(qx, 'velero', null)

    await expect(applyNonLfAdoption(qx, adoption, null)).rejects.toThrow()

    await expectStillNonLf(qx, [velero.projectId, subprojectId])
    expect(
      await qx.selectOne(`SELECT slug, "isLF" FROM "insightsProjects" WHERE id = $(id)`, {
        id: insightsProjectId,
      }),
    ).toEqual({ slug: 'vmware-tanzu-velero', isLF: false })
  })

  test('changes nothing when a sub-project adopted on its own moved to another project', async ({
    qx,
  }) => {
    const react = await createLfGroup(qx, 'react-foundation', 'react')
    const web = await createExternalProject(qx, 'nonlf_necolas-react-native-web')
    const [subprojectId] = web.subprojectIds
    const insightsProjectId = await createInsightsProject(
      qx,
      'necolas-react-native-web',
      subprojectId,
    )
    const other = await createExternalProject(qx, 'nonlf_other')
    await qx.result(`UPDATE segments SET "parentId" = $(parentId) WHERE id = $(id)`, {
      id: subprojectId,
      parentId: other.projectId,
    })

    await expect(
      applyNonLfAdoption(
        qx,
        {
          action: 'ADOPT',
          pccProjectId: 'pcc-rnw',
          pccSlug: 'react-native-web',
          pccName: 'React Native Web',
          group: { id: react.groupId, slug: 'react-foundation', name: 'react-foundation' },
          project: { id: react.projectId as string, slug: 'react', name: 'react' },
          adoptedProject: null,
          subproject: {
            id: subprojectId,
            slugFrom: 'nonlf_necolas-react-native-web',
            slugTo: 'react-native-web',
          },
          subprojectParentId: web.projectId,
          insightsProject: {
            id: insightsProjectId,
            slugFrom: 'necolas-react-native-web',
            slugTo: 'react-native-web',
          },
          insightsUrlChanges: true,
        },
        null,
      ),
    ).rejects.toThrow(AdoptionNoLongerApplies)

    expect(await segmentOf(qx, subprojectId)).toMatchObject({
      slug: 'nonlf_necolas-react-native-web',
      isLF: false,
      sourceId: null,
      parentId: other.projectId,
    })
  })
})
