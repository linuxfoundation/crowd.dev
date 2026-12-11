import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import { loadAdoptionFacts } from './nonLfAdoption'
import type { PccProjectWithNonLfCandidates } from './nonLfAdoption'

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
