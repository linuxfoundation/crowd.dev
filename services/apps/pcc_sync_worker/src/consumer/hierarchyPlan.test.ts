import { describe, expect, test } from 'vitest'

import { SegmentType } from '@crowd/types'

import type { PccHierarchyNode, PccPlacementTarget } from '../parser'
import { buildCdpHierarchy, checkHierarchyPlacements } from './hierarchyPlacement'
import type { HierarchySegment, SyncedPccProject } from './hierarchyPlacement'
import type { PlannedHierarchyChange } from './hierarchyPlan'
import {
  countByKindAndStep,
  planHierarchyChanges,
  readHierarchyMaxMovesPerRun,
} from './hierarchyPlan'

function node(slug: string, name = slug): PccHierarchyNode {
  return { pccProjectId: `pcc-${slug}`, name, slug }
}

function segment(
  type: SegmentType,
  linkedTo: PccHierarchyNode,
  parent: HierarchySegment | null = null,
  overrides: Partial<HierarchySegment> = {},
): HierarchySegment {
  return {
    id: `${type}-${linkedTo.slug}`,
    type,
    slug: linkedTo.slug,
    name: linkedTo.name,
    sourceId: linkedTo.pccProjectId,
    parentId: parent?.id ?? null,
    isLF: true,
    ...overrides,
  }
}

function ownProject(leaf: PccHierarchyNode, group: HierarchySegment) {
  const project = segment(SegmentType.PROJECT, leaf, group)
  return { project, subproject: segment(SegmentType.SUB_PROJECT, leaf, project) }
}

function synced(
  leaf: PccHierarchyNode,
  group: PccHierarchyNode,
  project: PccHierarchyNode,
): SyncedPccProject {
  const placementTarget: PccPlacementTarget = {
    group: { pccProjectId: group.pccProjectId, name: group.name, slug: group.slug },
    project: { pccProjectId: project.pccProjectId, name: project.name, slug: project.slug },
  }
  return {
    pccProjectId: leaf.pccProjectId,
    segmentId: `${SegmentType.SUB_PROJECT}-${leaf.slug}`,
    placementTarget,
  }
}

function plan(
  segments: HierarchySegment[],
  projects: SyncedPccProject[],
  maxMovesPerRun = 10,
  parentsOfSkippedRows: string[] | null = [],
  projectsInUse: string[] = [],
) {
  const hierarchy = buildCdpHierarchy(segments)
  return planHierarchyChanges(
    hierarchy,
    checkHierarchyPlacements(hierarchy, projects),
    maxMovesPerRun,
    parentsOfSkippedRows && {
      parentsOfEveryPccRow: new Set(parentsOfSkippedRows),
      projectsInUse: new Set(projectsInUse),
    },
  )
}

function stepsBySegment(changes: PlannedHierarchyChange[]) {
  return changes.map((change) => ['segmentId' in change ? change.segmentId : null, change.step])
}

const TLF = node('tlf', 'The Linux Foundation')
const ORAN = node('oran', 'O-RAN Software Community')
const RIC = node('ric', 'O-RAN RIC')
const SIM = node('sim', 'O-RAN Simulations')
const OPENSSF = node('openssf', 'OpenSSF')
const SUPPLY_CHAIN = node('supply-chain', 'Supply Chain Integrity Working Group')
const SLSA = node('slsa', 'SLSA')
const S2C2F = node('s2c2f', 'S2C2F')
const VALKEY = node('valkey', 'Valkey')

const tlfGroup = segment(SegmentType.PROJECT_GROUP, TLF)
const openssfGroup = segment(SegmentType.PROJECT_GROUP, OPENSSF)
const supplyChainProject = segment(SegmentType.PROJECT, SUPPLY_CHAIN, openssfGroup)
const slsa = ownProject(SLSA, openssfGroup)
const s2c2f = ownProject(S2C2F, openssfGroup)
const slsaUnderSupplyChain = segment(SegmentType.SUB_PROJECT, SLSA, supplyChainProject)

describe('readHierarchyMaxMovesPerRun', () => {
  test('reads a positive whole number', () => {
    expect(readHierarchyMaxMovesPerRun({ PCC_HIERARCHY_SYNC_MAX_PER_RUN: '3' })).toBe(3)
  })

  test.for(['', '0', '-1', '2.5', 'many'])('falls back to 10 for %s', (value) => {
    expect(readHierarchyMaxMovesPerRun({ PCC_HIERARCHY_SYNC_MAX_PER_RUN: value })).toBe(10)
  })
})

describe('planHierarchyChanges', () => {
  test('plans nothing when every project is in place', () => {
    const result = plan(
      [openssfGroup, slsa.project, slsa.subproject],
      [synced(SLSA, OPENSSF, SLSA)],
    )

    expect(result).toEqual({ changes: [], notPlanned: {} })
  })

  test('plans one rename for a group that several projects report', () => {
    const renamedGroup = { ...openssfGroup, name: 'Open Source Security Foundation' }

    const result = plan(
      [renamedGroup, slsa.project, slsa.subproject, s2c2f.project, s2c2f.subproject],
      [synced(SLSA, OPENSSF, SLSA), synced(S2C2F, OPENSSF, S2C2F)],
    )

    expect(result.changes).toEqual([
      {
        kind: 'rename',
        segmentId: openssfGroup.id,
        segmentType: SegmentType.PROJECT_GROUP,
        from: 'Open Source Security Foundation',
        to: 'OpenSSF',
        step: 'this-run',
        pccProjectIds: ['pcc-slsa', 'pcc-s2c2f'],
      },
    ])
  })

  test('moves a sub-project under the PCC project and says when its project is left empty', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsa.subproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result.changes).toEqual([
      {
        kind: 'move-subproject',
        segmentId: slsa.subproject.id,
        segmentName: 'SLSA',
        fromProject: { segmentId: slsa.project.id, name: 'SLSA' },
        toProject: { segmentId: supplyChainProject.id, name: SUPPLY_CHAIN.name },
        toGroup: { segmentId: openssfGroup.id, name: 'OpenSSF' },
        changesGroup: false,
        leavesProjectEmpty: true,
        step: 'this-run',
        pccProjectIds: ['pcc-slsa'],
      },
    ])
  })

  test('says the project keeps sub-projects when another one stays', () => {
    const other = segment(SegmentType.SUB_PROJECT, node('slsa-tools'), slsa.project)

    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsa.subproject, other],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result.changes).toMatchObject([{ kind: 'move-subproject', leavesProjectEmpty: false }])
  })

  test('moves a project with its sub-projects to the PCC group', () => {
    const valkeyGroup = segment(SegmentType.PROJECT_GROUP, node('valkey-group', 'Valkey'))
    const valkey = ownProject(VALKEY, valkeyGroup)

    const result = plan(
      [tlfGroup, valkeyGroup, valkey.project, valkey.subproject],
      [synced(VALKEY, TLF, VALKEY)],
    )

    expect(result.changes).toEqual([
      {
        kind: 'move-project',
        segmentId: valkey.project.id,
        segmentName: 'Valkey',
        fromGroup: { segmentId: valkeyGroup.id, name: 'Valkey' },
        toGroup: { segmentId: tlfGroup.id, name: 'The Linux Foundation' },
        subprojects: 1,
        step: 'this-run',
        pccProjectIds: ['pcc-valkey'],
      },
    ])
  })

  test('moves the umbrella project first and makes its sub-projects wait', () => {
    const oranGroup = segment(SegmentType.PROJECT_GROUP, node('oran-group', 'O-RAN'))
    const oranProject = segment(SegmentType.PROJECT, ORAN, oranGroup)
    const ric = ownProject(RIC, oranGroup)
    const sim = ownProject(SIM, oranGroup)

    const result = plan(
      [tlfGroup, oranGroup, oranProject, ric.project, ric.subproject, sim.project, sim.subproject],
      [synced(RIC, TLF, ORAN), synced(SIM, TLF, ORAN)],
    )

    expect(result.changes).toMatchObject([
      {
        kind: 'move-project',
        segmentId: oranProject.id,
        toGroup: { segmentId: tlfGroup.id },
        step: 'this-run',
        pccProjectIds: ['pcc-ric', 'pcc-sim'],
      },
      { kind: 'move-subproject', segmentName: 'O-RAN RIC', step: 'wait-for-project-move' },
      { kind: 'move-subproject', segmentName: 'O-RAN Simulations', step: 'wait-for-project-move' },
    ])
  })

  test('holds a project move when the group already has that slug', () => {
    const valkeyGroup = segment(SegmentType.PROJECT_GROUP, node('valkey-group', 'Valkey'))
    const valkey = ownProject(VALKEY, valkeyGroup)
    const sameSlug = segment(SegmentType.PROJECT, node('valkey-fork'), tlfGroup, { slug: 'valkey' })

    const result = plan(
      [tlfGroup, valkeyGroup, valkey.project, valkey.subproject, sameSlug],
      [synced(VALKEY, TLF, VALKEY)],
    )

    expect(result.changes).toMatchObject([{ kind: 'move-project', step: 'hold-slug-taken' }])
  })

  test('holds a sub-project move when the project already has that slug', () => {
    const sameSlug = segment(SegmentType.SUB_PROJECT, node('slsa-old'), supplyChainProject, {
      slug: 'slsa',
    })

    const result = plan(
      [openssfGroup, supplyChainProject, sameSlug, slsa.project, slsa.subproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result.changes).toMatchObject([{ kind: 'move-subproject', step: 'hold-slug-taken' }])
  })

  test('holds a project move when its sub-projects ask for different groups', () => {
    const oranGroup = segment(SegmentType.PROJECT_GROUP, node('oran-group', 'O-RAN'))
    const oranProject = segment(SegmentType.PROJECT, ORAN, oranGroup)
    const ric = ownProject(RIC, oranGroup)
    const sim = ownProject(SIM, oranGroup)

    const result = plan(
      [
        tlfGroup,
        openssfGroup,
        oranGroup,
        oranProject,
        ric.project,
        ric.subproject,
        sim.project,
        sim.subproject,
      ],
      [synced(RIC, TLF, ORAN), synced(SIM, OPENSSF, ORAN)],
    )

    expect(result.changes[0]).toMatchObject({ kind: 'move-project', step: 'hold-groups-disagree' })
  })

  test('holds a project move when a sub-project that stays asks for the current group', () => {
    const valkeyGroup = segment(SegmentType.PROJECT_GROUP, node('valkey-group', 'Valkey'))
    const valkey = ownProject(VALKEY, valkeyGroup)
    const search = segment(SegmentType.SUB_PROJECT, node('valkey-search'), valkey.project)

    const result = plan(
      [tlfGroup, valkeyGroup, valkey.project, valkey.subproject, search],
      [
        synced(VALKEY, TLF, VALKEY),
        {
          pccProjectId: 'pcc-valkey-search',
          segmentId: search.id,
          placementTarget: {
            group: { pccProjectId: 'pcc-valkey-group', name: 'Valkey', slug: 'valkey-group' },
            project: { pccProjectId: VALKEY.pccProjectId, name: VALKEY.name, slug: VALKEY.slug },
          },
        },
      ],
    )

    expect(result.changes).toMatchObject([
      { kind: 'move-project', step: 'hold-groups-disagree', pccProjectIds: ['pcc-valkey'] },
    ])
  })

  test('holds the second of two moves that bring the same slug under one project', () => {
    const otherGroup = segment(SegmentType.PROJECT_GROUP, node('other-group'))
    const twinProject = segment(SegmentType.PROJECT, node('slsa-twin', 'SLSA Twin'), otherGroup)
    const twin = segment(SegmentType.SUB_PROJECT, node('slsa-twin', 'SLSA Twin'), twinProject, {
      slug: 'slsa',
    })

    const result = plan(
      [
        openssfGroup,
        otherGroup,
        supplyChainProject,
        slsa.project,
        slsa.subproject,
        twinProject,
        twin,
      ],
      [
        synced(SLSA, OPENSSF, SUPPLY_CHAIN),
        { ...synced(node('slsa-twin'), OPENSSF, SUPPLY_CHAIN), segmentId: twin.id },
      ],
    )

    expect(stepsBySegment(result.changes)).toEqual([
      [slsa.subproject.id, 'this-run'],
      [twin.id, 'hold-slug-taken'],
    ])
  })

  test('gives a slug to the move inside the group before a move from another group', () => {
    const otherGroup = segment(SegmentType.PROJECT_GROUP, node('other-group'))
    const twinNode = node('a-twin', 'A Twin')
    const twinProject = segment(SegmentType.PROJECT, twinNode, otherGroup)
    const twin = segment(SegmentType.SUB_PROJECT, twinNode, twinProject, { slug: 'slsa' })

    const result = plan(
      [
        openssfGroup,
        otherGroup,
        supplyChainProject,
        slsa.project,
        slsa.subproject,
        twinProject,
        twin,
      ],
      [
        { ...synced(twinNode, OPENSSF, SUPPLY_CHAIN), segmentId: twin.id },
        synced(SLSA, OPENSSF, SUPPLY_CHAIN),
      ],
    )

    expect(stepsBySegment(result.changes)).toEqual([
      [slsa.subproject.id, 'this-run'],
      [twin.id, 'hold-slug-taken'],
    ])
  })

  test('holds the sub-projects of an umbrella project whose move is held', () => {
    const oranGroup = segment(SegmentType.PROJECT_GROUP, node('oran-group', 'O-RAN'))
    const oranProject = segment(SegmentType.PROJECT, ORAN, oranGroup)
    const ric = ownProject(RIC, oranGroup)
    const sameSlug = segment(SegmentType.PROJECT, node('oran-old'), tlfGroup, { slug: 'oran' })

    const result = plan(
      [tlfGroup, sameSlug, oranGroup, oranProject, ric.project, ric.subproject],
      [synced(RIC, TLF, ORAN)],
    )

    expect(result.changes).toMatchObject([
      { kind: 'move-project', step: 'hold-slug-taken' },
      { kind: 'move-subproject', step: 'hold-project-move-held' },
    ])
  })

  test('does not call a project empty when a held sub-project stays in it', () => {
    const tools = node('slsa-tools')
    const toolsSubproject = segment(SegmentType.SUB_PROJECT, tools, slsa.project)
    const sameSlug = segment(SegmentType.SUB_PROJECT, node('tools-old'), supplyChainProject, {
      slug: 'slsa-tools',
    })

    const result = plan(
      [openssfGroup, supplyChainProject, sameSlug, slsa.project, slsa.subproject, toolsSubproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN), synced(tools, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result.changes).toMatchObject([
      { segmentName: 'SLSA', step: 'this-run', leavesProjectEmpty: false },
      { segmentName: 'slsa-tools', step: 'hold-slug-taken', leavesProjectEmpty: false },
    ])
  })

  test('does not call a project empty when another sub-project moves into it', () => {
    const stray = node('stray')
    const straySubproject = segment(SegmentType.SUB_PROJECT, stray, supplyChainProject)

    const result = plan(
      [openssfGroup, supplyChainProject, straySubproject, slsa.project, slsa.subproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN), synced(stray, OPENSSF, SLSA)],
    )

    expect(result.changes).toMatchObject([
      { segmentName: 'SLSA', step: 'this-run', leavesProjectEmpty: false },
      { segmentName: 'stray', step: 'this-run', leavesProjectEmpty: false },
    ])
  })

  test('plans the moves when a moved segment has no name', () => {
    const unnamedSlsa = { ...slsa.subproject, name: null }

    const result = plan(
      [
        openssfGroup,
        supplyChainProject,
        slsa.project,
        unnamedSlsa,
        s2c2f.project,
        s2c2f.subproject,
      ],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN), synced(S2C2F, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(stepsBySegment(result.changes)).toEqual([
      [unnamedSlsa.id, 'this-run'],
      [s2c2f.subproject.id, 'this-run'],
    ])
  })

  test('holds a project move when a sub-project that stays in it asks for another group', () => {
    const valkeyGroup = segment(SegmentType.PROJECT_GROUP, node('valkey-group', 'Valkey'))
    const valkey = ownProject(VALKEY, valkeyGroup)
    const search = node('valkey-search')
    const searchSubproject = segment(SegmentType.SUB_PROJECT, search, valkey.project)

    const result = plan(
      [tlfGroup, openssfGroup, valkeyGroup, valkey.project, valkey.subproject, searchSubproject],
      [synced(VALKEY, TLF, VALKEY), synced(search, OPENSSF, node('not-in-cdp'))],
    )

    expect(result.changes).toMatchObject([
      { kind: 'create-project', pccProjectId: 'pcc-not-in-cdp' },
      { kind: 'move-project', step: 'hold-groups-disagree' },
    ])
  })

  test('renames a parent that carries the PCC id even when the project is still to create', () => {
    const renamedGroup = { ...openssfGroup, name: 'Open Source Security Foundation' }

    const result = plan(
      [renamedGroup, slsa.project, slsa.subproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result).toMatchObject({
      changes: [
        { kind: 'rename', segmentId: openssfGroup.id, to: 'OpenSSF' },
        { kind: 'create-project', pccProjectId: 'pcc-supply-chain' },
      ],
      notPlanned: {},
    })
  })

  test('leaves the moves over the cap for a later run, moves inside a group first', () => {
    const valkeyGroup = segment(SegmentType.PROJECT_GROUP, node('valkey-group', 'Valkey'))
    const valkey = ownProject(VALKEY, valkeyGroup)

    const result = plan(
      [
        tlfGroup,
        valkeyGroup,
        valkey.project,
        valkey.subproject,
        openssfGroup,
        supplyChainProject,
        slsa.project,
        slsa.subproject,
        s2c2f.project,
        s2c2f.subproject,
      ],
      [
        synced(SLSA, OPENSSF, SUPPLY_CHAIN),
        synced(S2C2F, OPENSSF, SUPPLY_CHAIN),
        synced(VALKEY, TLF, VALKEY),
      ],
      2,
    )

    expect(
      result.changes.map(({ kind, step, pccProjectIds }) => [kind, pccProjectIds[0], step]),
    ).toEqual([
      ['move-subproject', 'pcc-s2c2f', 'this-run'],
      ['move-subproject', 'pcc-slsa', 'this-run'],
      ['move-project', 'pcc-valkey', 'later-run'],
    ])
  })

  test('says when a sub-project move changes the group, and plans it after the projects', () => {
    const valkeyGroup = segment(SegmentType.PROJECT_GROUP, node('valkey-group', 'Valkey'))
    const valkey = ownProject(VALKEY, valkeyGroup)
    const ric = ownProject(RIC, tlfGroup)

    const result = plan(
      [
        tlfGroup,
        valkeyGroup,
        valkey.project,
        valkey.subproject,
        ric.project,
        ric.subproject,
        openssfGroup,
        supplyChainProject,
      ],
      [synced(RIC, OPENSSF, SUPPLY_CHAIN), synced(VALKEY, TLF, VALKEY)],
      1,
    )

    expect(result.changes).toMatchObject([
      { kind: 'move-project', step: 'this-run' },
      { kind: 'move-subproject', changesGroup: true, step: 'later-run' },
    ])
  })

  test('plans the project PCC has and CDP misses, under the group of PCC', () => {
    const result = plan(
      [tlfGroup, openssfGroup, supplyChainProject, slsaUnderSupplyChain],
      [{ ...synced(SLSA, TLF, SLSA), segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result).toEqual({
      changes: [
        {
          kind: 'create-project',
          pccProjectId: 'pcc-slsa',
          projectName: 'SLSA',
          projectSlug: 'slsa',
          group: { segmentId: tlfGroup.id, name: 'The Linux Foundation' },
          step: 'this-run',
          pccProjectIds: ['pcc-slsa'],
        },
      ],
      notPlanned: {},
    })
  })

  test('plans one creation for the sub-projects that miss the same project', () => {
    const tools = node('slsa-tools')
    const toolsSubproject = segment(SegmentType.SUB_PROJECT, tools, supplyChainProject)

    const result = plan(
      [openssfGroup, supplyChainProject, slsaUnderSupplyChain, toolsSubproject],
      [
        { ...synced(SLSA, OPENSSF, SLSA), segmentId: slsaUnderSupplyChain.id },
        synced(tools, OPENSSF, SLSA),
      ],
    )

    expect(result.changes).toMatchObject([
      { kind: 'create-project', step: 'this-run', pccProjectIds: ['pcc-slsa', 'pcc-slsa-tools'] },
    ])
  })

  test('holds the creation when the group already has a project with that slug', () => {
    const sameSlug = segment(SegmentType.PROJECT, node('slsa-old'), openssfGroup, { slug: 'slsa' })

    const result = plan(
      [openssfGroup, supplyChainProject, slsaUnderSupplyChain, sameSlug],
      [{ ...synced(SLSA, OPENSSF, SLSA), segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result.changes).toMatchObject([{ kind: 'create-project', step: 'hold-slug-taken' }])
  })

  test('holds the creation when a project of another group has that slug', () => {
    const sameSlug = segment(SegmentType.PROJECT, node('slsa-old'), tlfGroup, { slug: 'slsa' })

    const result = plan(
      [tlfGroup, openssfGroup, supplyChainProject, slsaUnderSupplyChain, sameSlug],
      [{ ...synced(SLSA, OPENSSF, SLSA), segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result.changes).toMatchObject([{ kind: 'create-project', step: 'hold-slug-taken' }])
  })

  test('holds the creation when another project already has that name', () => {
    const sameName = segment(SegmentType.PROJECT, node('slsa-old', 'slsa '), tlfGroup)

    const result = plan(
      [tlfGroup, openssfGroup, supplyChainProject, slsaUnderSupplyChain, sameName],
      [{ ...synced(SLSA, OPENSSF, SLSA), segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result.changes).toMatchObject([{ kind: 'create-project', step: 'hold-name-taken' }])
  })

  test('holds the second of two creations with the same name', () => {
    const twin = node('slsa-twin', 'SLSA')
    const twinSubproject = segment(SegmentType.SUB_PROJECT, twin, supplyChainProject)

    const result = plan(
      [openssfGroup, supplyChainProject, slsaUnderSupplyChain, twinSubproject],
      [
        { ...synced(SLSA, OPENSSF, SLSA), segmentId: slsaUnderSupplyChain.id },
        synced(twin, OPENSSF, twin),
      ],
    )

    expect(result.changes).toMatchObject([
      { kind: 'create-project', pccProjectId: 'pcc-slsa', step: 'this-run' },
      { kind: 'create-project', pccProjectId: 'pcc-slsa-twin', step: 'hold-name-taken' },
    ])
  })

  test('does not plan a creation when PCC gives no slug for the project', () => {
    const withoutSlug = synced(SLSA, OPENSSF, SLSA)
    if (withoutSlug.placementTarget) withoutSlug.placementTarget.project.slug = null

    const result = plan(
      [openssfGroup, supplyChainProject, slsaUnderSupplyChain],
      [{ ...withoutSlug, segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result).toEqual({ changes: [], notPlanned: { 'create-parent': 1 } })
  })

  test('does not plan a creation when the group is missing too', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsaUnderSupplyChain],
      [{ ...synced(SLSA, TLF, SLSA), segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result).toEqual({ changes: [], notPlanned: { 'create-parent': 1 } })
  })

  test('holds a project move between an LF group and a non-LF group', () => {
    const communityGroup = segment(SegmentType.PROJECT_GROUP, node('community'), null, {
      isLF: false,
    })
    const project = segment(SegmentType.PROJECT, VALKEY, communityGroup, { isLF: false })
    const subproject = segment(SegmentType.SUB_PROJECT, VALKEY, project, { isLF: false })

    const result = plan(
      [tlfGroup, communityGroup, project, subproject],
      [synced(VALKEY, TLF, VALKEY)],
    )

    expect(result.changes).toMatchObject([{ kind: 'move-project', step: 'hold-lf-flag-differs' }])
  })

  test('holds a sub-project move to a project of a group with another LF flag', () => {
    const communityGroup = segment(SegmentType.PROJECT_GROUP, node('community'), null, {
      isLF: false,
    })
    const umbrella = segment(SegmentType.PROJECT, node('umbrella'), communityGroup, { isLF: false })
    const subproject = segment(SegmentType.SUB_PROJECT, SLSA, umbrella, { isLF: false })

    const result = plan(
      [openssfGroup, communityGroup, umbrella, supplyChainProject, subproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result.changes).toMatchObject([
      { kind: 'move-subproject', changesGroup: true, step: 'hold-lf-flag-differs' },
    ])
  })

  test('holds the creation of a project under a non-LF group', () => {
    const communityGroup = segment(SegmentType.PROJECT_GROUP, node('community'), null, {
      isLF: false,
    })
    const umbrella = segment(SegmentType.PROJECT, node('umbrella'), communityGroup, { isLF: false })
    const subproject = segment(SegmentType.SUB_PROJECT, SLSA, umbrella, { isLF: false })

    const result = plan(
      [communityGroup, umbrella, subproject],
      [synced(SLSA, node('community'), SLSA)],
    )

    expect(result.changes).toMatchObject([{ kind: 'create-project', step: 'hold-lf-flag-differs' }])
  })

  test('holds the creation of a project that only non-LF sub-projects ask for', () => {
    const communityGroup = segment(SegmentType.PROJECT_GROUP, node('community'), null, {
      isLF: false,
    })
    const umbrella = segment(SegmentType.PROJECT, node('umbrella'), communityGroup, { isLF: false })
    const subproject = segment(SegmentType.SUB_PROJECT, SLSA, umbrella, { isLF: false })

    const result = plan(
      [openssfGroup, communityGroup, umbrella, subproject],
      [synced(SLSA, OPENSSF, SLSA)],
    )

    expect(result.changes).toMatchObject([{ kind: 'create-project', step: 'hold-lf-flag-differs' }])
  })

  test('counts the projects it does not plan', () => {
    const result = plan(
      [openssfGroup, slsa.project, slsa.subproject, s2c2f.project, s2c2f.subproject],
      [
        synced(SLSA, TLF, SUPPLY_CHAIN),
        synced(S2C2F, TLF, S2C2F),
        { pccProjectId: 'pcc-x', segmentId: 'missing', placementTarget: null },
      ],
    )

    expect(result).toEqual({
      changes: [],
      notPlanned: { 'create-parent': 2, 'hold-not-a-subproject': 1 },
    })
  })
})

describe('planHierarchyChanges, emptied projects', () => {
  const slsaInPlace = { ...synced(SLSA, OPENSSF, SUPPLY_CHAIN), segmentId: slsaUnderSupplyChain.id }

  test('retires a project without sub-projects whose PCC project is a sub-project elsewhere', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsaUnderSupplyChain],
      [slsaInPlace],
    )

    expect(result.changes).toEqual([
      {
        kind: 'retire-project',
        segmentId: slsa.project.id,
        segmentName: 'SLSA',
        segmentSlug: 'slsa',
        pccProjectId: 'pcc-slsa',
        step: 'this-run',
        pccProjectIds: ['pcc-slsa'],
      },
    ])
  })

  test('keeps the project on the run that plans the move of its last sub-project', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsa.subproject],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN)],
    )

    expect(result.changes.map(({ kind }) => kind)).toEqual(['move-subproject'])
  })

  test('keeps a project without sub-projects that PCC names as a parent', () => {
    const slsaProjectInTlf = segment(SegmentType.PROJECT, SLSA, tlfGroup)
    const result = plan(
      [tlfGroup, openssfGroup, supplyChainProject, slsaUnderSupplyChain, slsaProjectInTlf],
      [{ ...synced(SLSA, TLF, SLSA), segmentId: slsaUnderSupplyChain.id }],
    )

    expect(result.changes.map(({ kind }) => kind)).toEqual(['move-subproject'])
  })

  test('keeps a project while PCC does not say where its sub-project goes', () => {
    const segments = [openssfGroup, supplyChainProject, slsa.project, slsaUnderSupplyChain]

    expect(plan(segments, []).changes).toEqual([])
    expect(plan(segments, [{ ...slsaInPlace, placementTarget: null }]).changes).toEqual([])
  })

  test('keeps a project without sub-projects that a PCC row not synced names as a parent', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsaUnderSupplyChain],
      [slsaInPlace],
      10,
      [SLSA.pccProjectId],
    )

    expect(result.changes).toEqual([])
  })

  test('retires nothing on a run where some PCC rows could not be read', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsaUnderSupplyChain],
      [slsaInPlace],
      10,
      null,
    )

    expect(result.changes).toEqual([])
  })

  test('leaves the retirements over the cap for a later run', () => {
    const s2c2fUnderSupplyChain = segment(SegmentType.SUB_PROJECT, S2C2F, supplyChainProject)
    const result = plan(
      [
        openssfGroup,
        supplyChainProject,
        slsa.project,
        slsaUnderSupplyChain,
        s2c2f.project,
        s2c2fUnderSupplyChain,
      ],
      [
        slsaInPlace,
        { ...synced(S2C2F, OPENSSF, SUPPLY_CHAIN), segmentId: s2c2fUnderSupplyChain.id },
      ],
      1,
    )

    expect(stepsBySegment(result.changes)).toEqual([
      [s2c2f.project.id, 'this-run'],
      [slsa.project.id, 'later-run'],
    ])
  })

  test('holds a project still in use and gives its place in the cap to the next one', () => {
    const s2c2fUnderSupplyChain = segment(SegmentType.SUB_PROJECT, S2C2F, supplyChainProject)
    const result = plan(
      [
        openssfGroup,
        supplyChainProject,
        slsa.project,
        slsaUnderSupplyChain,
        s2c2f.project,
        s2c2fUnderSupplyChain,
      ],
      [
        slsaInPlace,
        { ...synced(S2C2F, OPENSSF, SUPPLY_CHAIN), segmentId: s2c2fUnderSupplyChain.id },
      ],
      1,
      [],
      [s2c2f.project.id],
    )

    expect(stepsBySegment(result.changes)).toEqual([
      [s2c2f.project.id, 'hold-project-in-use'],
      [slsa.project.id, 'this-run'],
    ])
  })

  test('holds a project whose retired slug is already taken in its group', () => {
    const retiredBefore = segment(SegmentType.PROJECT, SLSA, openssfGroup, {
      id: 'project-slsa-retired',
      slug: 'slsa_delete',
      sourceId: null,
    })
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsaUnderSupplyChain, retiredBefore],
      [slsaInPlace],
    )

    expect(stepsBySegment(result.changes)).toEqual([[slsa.project.id, 'hold-slug-taken']])
  })

  test('keeps a project without sub-projects whose PCC project is nowhere else', () => {
    const result = plan(
      [openssfGroup, supplyChainProject, slsa.project, slsaUnderSupplyChain, s2c2f.project],
      [slsaInPlace],
    )

    expect(result.changes.map((change) => 'segmentId' in change && change.segmentId)).toEqual([
      slsa.project.id,
    ])
  })
})

describe('countByKindAndStep', () => {
  test('counts the changes of each kind and step', () => {
    const result = plan(
      [
        openssfGroup,
        supplyChainProject,
        slsa.project,
        slsa.subproject,
        s2c2f.project,
        s2c2f.subproject,
      ],
      [synced(SLSA, OPENSSF, SUPPLY_CHAIN), synced(S2C2F, OPENSSF, SUPPLY_CHAIN)],
      1,
    )

    expect(countByKindAndStep(result.changes)).toEqual({
      'move-subproject:this-run': 1,
      'move-subproject:later-run': 1,
    })
  })
})
