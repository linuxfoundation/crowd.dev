import { describe, expect, it } from 'vitest'

import { SegmentStatus, SegmentType } from '@crowd/types'

import { buildCdpSegmentIndex } from './creationPlan'
import type { CdpSegment } from './creationPlan'
import {
  adoptionsInRunOrder,
  planNonLfAdoption,
  planNonLfAdoptions,
  readNonLfAdoptionSettings,
  runAdoptions,
} from './nonLfAdoption'
import type {
  Adoption,
  AdoptionFacts,
  NonLfCandidateFacts,
  PccProjectWithNonLfCandidates,
} from './nonLfAdoption'

const CNCF: CdpSegment = {
  id: 'group-cncf',
  type: SegmentType.PROJECT_GROUP,
  slug: 'cncf',
  name: 'Cloud Native Computing Foundation (CNCF)',
  sourceId: 'pcc-cncf',
  parentId: null,
}
const REACT_FOUNDATION: CdpSegment = {
  id: 'group-react',
  type: SegmentType.PROJECT_GROUP,
  slug: 'react-foundation',
  name: 'React Foundation',
  sourceId: 'pcc-react-foundation',
  parentId: null,
}
const REACT: CdpSegment = {
  id: 'project-react',
  type: SegmentType.PROJECT,
  slug: 'react',
  name: 'React',
  sourceId: 'pcc-react',
  parentId: 'group-react',
}
const EXTERNAL: CdpSegment = {
  id: 'group-external',
  type: SegmentType.PROJECT_GROUP,
  slug: 'lf-oss-index',
  name: 'LF OSS Index (External projects)',
  sourceId: null,
  parentId: null,
}
const VELERO_PROJECT: CdpSegment = {
  id: 'project-velero',
  type: SegmentType.PROJECT,
  slug: 'nonlf_vmware-tanzu-velero',
  name: 'Velero',
  sourceId: null,
  parentId: 'group-external',
}
const VELERO_SUBPROJECT: CdpSegment = {
  id: 'subproject-velero',
  type: SegmentType.SUB_PROJECT,
  slug: 'nonlf_vmware-tanzu-velero',
  name: 'Velero',
  sourceId: null,
  parentId: 'project-velero',
}

const SEGMENTS = [CNCF, REACT_FOUNDATION, REACT, EXTERNAL, VELERO_PROJECT, VELERO_SUBPROJECT]

function velero(
  overrides: Partial<PccProjectWithNonLfCandidates> = {},
): PccProjectWithNonLfCandidates {
  const node = { pccProjectId: 'pcc-velero', name: 'Velero', slug: 'velero' }
  return {
    pccProjectId: 'pcc-velero',
    pccSlug: 'velero',
    name: 'Velero',
    status: SegmentStatus.ACTIVE,
    creationTarget: {
      group: { pccProjectId: 'pcc-cncf', name: CNCF.name, slug: 'cncf' },
      project: node,
      subprojects: [node],
    },
    candidates: [
      {
        id: 'subproject-velero',
        slug: 'nonlf_vmware-tanzu-velero',
        name: 'Velero',
        sourceId: null,
        isLF: false,
        matchedOn: ['name'],
      },
    ],
    ...overrides,
  }
}

function veleroFacts(overrides: Partial<NonLfCandidateFacts> = {}): NonLfCandidateFacts {
  return {
    subprojectId: 'subproject-velero',
    parentId: 'project-velero',
    parentSlug: 'nonlf_vmware-tanzu-velero',
    parentIsLF: false,
    parentSourceId: null,
    parentChildren: 1,
    insightsProjectId: 'insights-velero',
    insightsSlug: 'vmware-tanzu-velero',
    ...overrides,
  }
}

function facts(
  candidate: NonLfCandidateFacts | null = veleroFacts(),
  insightsProjectIdBySlug: Record<string, string> = {},
): AdoptionFacts {
  return {
    byCandidateId: new Map(candidate ? [[candidate.subprojectId, candidate]] : []),
    insightsProjectIdBySlug: new Map(Object.entries(insightsProjectIdBySlug)),
  }
}

function plan(
  project: PccProjectWithNonLfCandidates = velero(),
  adoptionFacts: AdoptionFacts = facts(),
  segments: CdpSegment[] = SEGMENTS,
) {
  return planNonLfAdoption(project, buildCdpSegmentIndex(segments), adoptionFacts)
}

describe('readNonLfAdoptionSettings', () => {
  it('reads the mode and the cap from their own variables', () => {
    expect(
      readNonLfAdoptionSettings({
        PCC_NON_LF_ADOPTION: 'on',
        PCC_NON_LF_ADOPTION_MAX_PER_RUN: '1',
      }),
    ).toEqual({ mode: 'on', maxPerRun: 1 })
  })

  it('is off, with a small cap, when nothing is set', () => {
    expect(readNonLfAdoptionSettings({ PCC_INSIGHTS_LF_FLAG_SYNC: 'on' })).toEqual({
      mode: 'off',
      maxPerRun: 5,
    })
  })

  it.each(['0', '-3', '2.5', 'all', ''])('falls back to the small cap for %j', (raw) => {
    expect(readNonLfAdoptionSettings({ PCC_NON_LF_ADOPTION_MAX_PER_RUN: raw }).maxPerRun).toBe(5)
  })
})

describe('adoptionsInRunOrder', () => {
  const adoption = (pccSlug: string, insightsUrlChanges: boolean) =>
    ({ ...(plan() as Adoption), pccSlug, insightsUrlChanges }) satisfies Adoption
  const skipped = plan(velero({ status: SegmentStatus.FORMATION }))

  it('puts first the projects whose Insights URL stays, then orders by slug', () => {
    const plans = [
      adoption('velero', true),
      skipped,
      adoption('sqlmesh', false),
      adoption('apicurio-registry', true),
      adoption('cohdi', false),
    ]

    expect(adoptionsInRunOrder(plans).map((a) => a.pccSlug)).toEqual([
      'cohdi',
      'sqlmesh',
      'apicurio-registry',
      'velero',
    ])
  })

  it('takes nothing from plans that only skip', () => {
    expect(adoptionsInRunOrder([skipped])).toEqual([])
  })
})

describe('planNonLfAdoption', () => {
  it('adopts the project and its sub-project under the PCC group, with the PCC slug', () => {
    expect(plan()).toEqual({
      action: 'ADOPT',
      pccProjectId: 'pcc-velero',
      pccSlug: 'velero',
      pccName: 'Velero',
      group: { id: 'group-cncf', slug: 'cncf', name: CNCF.name },
      project: null,
      adoptedProject: {
        id: 'project-velero',
        slugFrom: 'nonlf_vmware-tanzu-velero',
        slugTo: 'velero',
      },
      subproject: {
        id: 'subproject-velero',
        slugFrom: 'nonlf_vmware-tanzu-velero',
        slugTo: 'velero',
      },
      subprojectParentId: 'project-velero',
      insightsProject: {
        id: 'insights-velero',
        slugFrom: 'vmware-tanzu-velero',
        slugTo: 'velero',
      },
      insightsUrlChanges: true,
    })
  })

  it('says the Insights URL stays when the slug is already the PCC one', () => {
    expect(plan(velero(), facts(veleroFacts({ insightsSlug: 'velero' })))).toMatchObject({
      action: 'ADOPT',
      insightsUrlChanges: false,
    })
  })

  it('adopts only the sub-project when PCC has it under an existing project', () => {
    const leaf = { pccProjectId: 'pcc-rnw', name: 'React Native Web', slug: 'react-native-web' }
    const reactNode = { pccProjectId: 'pcc-react', name: 'React', slug: 'react' }
    const project = velero({
      pccProjectId: 'pcc-rnw',
      pccSlug: 'react-native-web',
      name: 'React Native Web',
      creationTarget: {
        group: { pccProjectId: 'pcc-react-foundation', name: 'React Foundation', slug: 'react' },
        project: reactNode,
        subprojects: [reactNode, leaf],
      },
    })

    expect(plan(project)).toMatchObject({
      action: 'ADOPT',
      group: { id: 'group-react' },
      project: { id: 'project-react', slug: 'react' },
      adoptedProject: null,
      subproject: { id: 'subproject-velero', slugTo: 'react-native-web' },
    })
  })

  it.each([
    [SegmentStatus.FORMATION, 'NOT_ACTIVE_IN_PCC'],
    [SegmentStatus.PROSPECT, 'NOT_ACTIVE_IN_PCC'],
    [null, 'NOT_ACTIVE_IN_PCC'],
  ])('leaves a project with PCC status %s as it is', (status, reason) => {
    expect(plan(velero({ status }))).toEqual({
      action: 'SKIP',
      reason,
      pccProjectId: 'pcc-velero',
      pccSlug: 'velero',
      pccName: 'Velero',
    })
  })

  it('adopts an archived project', () => {
    expect(plan(velero({ status: SegmentStatus.ARCHIVED }))).toMatchObject({ action: 'ADOPT' })
  })

  it.each<[string, () => ReturnType<typeof plan>, string]>([
    ['PCC gives no hierarchy', () => plan(velero({ creationTarget: null })), 'INCOMPLETE_PCC_DATA'],
    ['PCC gives no slug', () => plan(velero({ pccSlug: null })), 'INCOMPLETE_PCC_DATA'],
    [
      'two projects in CDP could be it',
      () => {
        const [candidate] = velero().candidates
        return plan(velero({ candidates: [candidate, { ...candidate, id: 'subproject-other' }] }))
      },
      'SEVERAL_CANDIDATES',
    ],
    [
      'the candidate is already LF',
      () => plan(velero({ candidates: [{ ...velero().candidates[0], isLF: true }] })),
      'CANDIDATE_IS_LF',
    ],
    [
      'the candidate is linked to another id',
      () => plan(velero({ candidates: [{ ...velero().candidates[0], sourceId: 'git' }] })),
      'CANDIDATE_LINKED_TO_ANOTHER_ID',
    ],
    [
      'the candidate has the PCC slug but another name',
      () => plan(velero({ candidates: [{ ...velero().candidates[0], matchedOn: ['slug'] }] })),
      'CANDIDATE_NAME_DIFFERS',
    ],
    ['the candidate is gone', () => plan(velero(), facts(null)), 'CANDIDATE_NOT_FOUND'],
    [
      'the project would be its own group',
      () => {
        const node = { pccProjectId: 'pcc-velero', name: 'Velero', slug: 'velero' }
        return plan(velero({ creationTarget: { group: node, project: node, subprojects: [node] } }))
      },
      'NEEDS_A_NEW_GROUP',
    ],
    [
      'the PCC group is not in CDP',
      () =>
        plan(
          velero(),
          facts(),
          SEGMENTS.filter((segment) => segment.id !== 'group-cncf'),
        ),
      'PARENT_MISSING_IN_CDP',
    ],
    [
      'two groups carry the PCC id',
      () => plan(velero(), facts(), [...SEGMENTS, { ...CNCF, id: 'group-cncf-2', slug: 'cncf2' }]),
      'PARENT_AMBIGUOUS_IN_CDP',
    ],
    [
      'the PCC project above it is not in CDP',
      () => {
        const leaf = { pccProjectId: 'pcc-velero', name: 'Velero', slug: 'velero' }
        const parent = { pccProjectId: 'pcc-missing', name: 'Missing', slug: 'missing' }
        return plan(
          velero({
            creationTarget: {
              group: { pccProjectId: 'pcc-cncf', name: CNCF.name, slug: 'cncf' },
              project: parent,
              subprojects: [parent, leaf],
            },
          }),
        )
      },
      'PARENT_MISSING_IN_CDP',
    ],
    [
      'the PCC project above it sits under another group in CDP',
      () => {
        const leaf = { pccProjectId: 'pcc-velero', name: 'Velero', slug: 'velero' }
        const reactNode = { pccProjectId: 'pcc-react', name: 'React', slug: 'react' }
        return plan(
          velero({
            creationTarget: {
              group: { pccProjectId: 'pcc-cncf', name: CNCF.name, slug: 'cncf' },
              project: reactNode,
              subprojects: [reactNode, leaf],
            },
          }),
        )
      },
      'PARENT_UNDER_ANOTHER_GROUP',
    ],
    [
      'another sub-project already carries the PCC id',
      () =>
        plan(velero(), facts(), [
          ...SEGMENTS,
          {
            ...VELERO_SUBPROJECT,
            id: 'subproject-lf',
            slug: 'velero-lf',
            name: 'Velero LF',
            sourceId: 'pcc-velero',
          },
        ]),
      'PCC_ID_LINKED_ELSEWHERE',
    ],
    [
      'a segment at another level already carries the PCC id',
      () =>
        plan(velero(), facts(), [
          ...SEGMENTS,
          {
            ...CNCF,
            id: 'group-velero',
            slug: 'velero-group',
            name: 'Velero group',
            sourceId: 'pcc-velero',
          },
        ]),
      'PCC_ID_LINKED_ELSEWHERE',
    ],
    [
      'a project carries the PCC id of a sub-project',
      () => {
        const leaf = { pccProjectId: 'pcc-rnw', name: 'React Native Web', slug: 'react-native-web' }
        const reactNode = { pccProjectId: 'pcc-react', name: 'React', slug: 'react' }
        return plan(
          velero({
            pccProjectId: 'pcc-rnw',
            pccSlug: 'react-native-web',
            name: 'React Native Web',
            creationTarget: {
              group: {
                pccProjectId: 'pcc-react-foundation',
                name: 'React Foundation',
                slug: 'react',
              },
              project: reactNode,
              subprojects: [reactNode, leaf],
            },
          }),
          facts(),
          [
            ...SEGMENTS,
            { ...REACT, id: 'project-rnw', slug: 'rnw', name: 'RNW', sourceId: 'pcc-rnw' },
          ],
        )
      },
      'PCC_ID_LINKED_ELSEWHERE',
    ],
    [
      'another sub-project has the PCC slug',
      () =>
        plan(velero(), facts(), [
          ...SEGMENTS,
          { ...VELERO_SUBPROJECT, id: 'subproject-lf', slug: 'velero', name: 'Other' },
        ]),
      'SLUG_OR_NAME_TAKEN',
    ],
    [
      'another project has the same name',
      () =>
        plan(velero(), facts(), [
          ...SEGMENTS,
          { ...VELERO_PROJECT, id: 'project-lf', slug: 'velero-2', name: 'velero' },
        ]),
      'SLUG_OR_NAME_TAKEN',
    ],
    [
      'another Insights project has the PCC slug',
      () => plan(velero(), facts(veleroFacts(), { velero: 'insights-other' })),
      'INSIGHTS_SLUG_TAKEN',
    ],
    [
      'its project has other sub-projects',
      () => plan(velero(), facts(veleroFacts({ parentChildren: 2 }))),
      'PROJECT_HAS_OTHER_SUBPROJECTS',
    ],
    [
      'its project is already LF',
      () => plan(velero(), facts(veleroFacts({ parentIsLF: true }))),
      'PROJECT_IS_LF_OR_LINKED',
    ],
    [
      'its project is linked to an id',
      () => plan(velero(), facts(veleroFacts({ parentSourceId: 'pcc-other' }))),
      'PROJECT_IS_LF_OR_LINKED',
    ],
  ])('leaves the project as it is when %s', (_case, run, reason) => {
    expect(run()).toMatchObject({ action: 'SKIP', reason })
  })

  it('does not count its own Insights project as a slug conflict', () => {
    expect(
      plan(velero(), facts(veleroFacts({ insightsSlug: 'velero' }), { velero: 'insights-velero' })),
    ).toMatchObject({ action: 'ADOPT' })
  })

  it('leaves a project that has no Insights project as it is', () => {
    expect(
      plan(velero(), facts(veleroFacts({ insightsProjectId: null, insightsSlug: null }))),
    ).toMatchObject({ action: 'SKIP', reason: 'NO_INSIGHTS_PROJECT' })
  })
})

describe('planNonLfAdoptions', () => {
  const index = buildCdpSegmentIndex(SEGMENTS)

  it('plans each PCC project', () => {
    const unrelated = velero({
      pccProjectId: 'pcc-osquery',
      pccSlug: 'osquery',
      name: 'osquery',
      status: SegmentStatus.FORMATION,
      candidates: [{ ...velero().candidates[0], id: 'subproject-osquery' }],
    })

    expect(planNonLfAdoptions([velero(), unrelated], index, facts())).toMatchObject([
      { action: 'ADOPT' },
      { action: 'SKIP', reason: 'NOT_ACTIVE_IN_PCC' },
    ])
  })

  it('leaves a project as it is when a PCC project that is not active also matches it', () => {
    const inFormation = velero({
      pccProjectId: 'pcc-velero-2',
      pccSlug: 'velero-2',
      status: SegmentStatus.FORMATION,
    })

    expect(planNonLfAdoptions([velero(), inFormation], index, facts())).toMatchObject([
      { action: 'SKIP', reason: 'CANDIDATE_OF_SEVERAL_PCC_PROJECTS', pccProjectId: 'pcc-velero' },
      { action: 'SKIP', reason: 'NOT_ACTIVE_IN_PCC', pccProjectId: 'pcc-velero-2' },
    ])
  })

  it('leaves a project as it is when several PCC projects would adopt it', () => {
    const twinNode = { pccProjectId: 'pcc-velero-2', name: 'Velero', slug: 'velero-2' }
    const twin = velero({
      pccProjectId: 'pcc-velero-2',
      pccSlug: 'velero-2',
      creationTarget: {
        group: { pccProjectId: 'pcc-cncf', name: CNCF.name, slug: 'cncf' },
        project: twinNode,
        subprojects: [twinNode],
      },
    })

    expect(planNonLfAdoptions([velero(), twin], index, facts())).toEqual([
      {
        action: 'SKIP',
        reason: 'CANDIDATE_OF_SEVERAL_PCC_PROJECTS',
        pccProjectId: 'pcc-velero',
        pccSlug: 'velero',
        pccName: 'Velero',
      },
      {
        action: 'SKIP',
        reason: 'CANDIDATE_OF_SEVERAL_PCC_PROJECTS',
        pccProjectId: 'pcc-velero-2',
        pccSlug: 'velero-2',
        pccName: 'Velero',
      },
    ])
  })
})

describe('runAdoptions', () => {
  const adoption = (pccSlug: string) => ({ ...(plan() as Adoption), pccSlug }) satisfies Adoption
  const all = [adoption('cohdi'), adoption('fastlane'), adoption('nmstate')]

  it('stops once the cap of adoptions made is reached', async () => {
    const applied: string[] = []

    const result = await runAdoptions(all, 2, async (a) => {
      applied.push(a.pccSlug)
    })

    expect(applied).toEqual(['cohdi', 'fastlane'])
    expect(result.adopted.map((a) => a.pccSlug)).toEqual(['cohdi', 'fastlane'])
    expect(result.failed).toEqual([])
  })

  it('does not count a failed attempt towards the cap', async () => {
    const error = new Error('changed since the plan was made')

    const result = await runAdoptions(all, 2, async (a) => {
      if (a.pccSlug === 'cohdi') throw error
    })

    expect(result.adopted.map((a) => a.pccSlug)).toEqual(['fastlane', 'nmstate'])
    expect(result.failed).toEqual([{ adoption: all[0], err: error }])
  })

  it('tries every adoption when all of them fail', async () => {
    const result = await runAdoptions(all, 1, async () => {
      throw new Error('nope')
    })

    expect(result.adopted).toEqual([])
    expect(result.failed).toHaveLength(3)
  })
})
