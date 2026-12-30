import { describe, expect, test } from 'vitest'

import { SegmentType } from '@crowd/types'

import type { PccHierarchyNode, PccPlacementTarget } from '../parser'
import type { CdpSegment } from './creationPlan'
import {
  buildCdpHierarchy,
  checkHierarchyPlacement,
  checkHierarchyPlacements,
  countByAction,
  readHierarchySyncMode,
} from './hierarchyPlacement'
import type { SyncedPccProject } from './hierarchyPlacement'

function node(slug: string, name = slug): PccHierarchyNode {
  return { pccProjectId: `pcc-${slug}`, name, slug }
}

function segment(
  type: SegmentType,
  linkedTo: PccHierarchyNode,
  overrides: Partial<CdpSegment> = {},
): CdpSegment {
  return {
    id: `${type}-${linkedTo.slug}`,
    type,
    slug: linkedTo.slug,
    name: linkedTo.name,
    sourceId: linkedTo.pccProjectId,
    parentId: null,
    ...overrides,
  }
}

const TLF = node('tlf', 'The Linux Foundation')
const ORAN = node('oran', 'O-RAN Software Community')
const OPENSSF = node('openssf', 'OpenSSF')
const SUPPLY_CHAIN = node('supply-chain', 'Supply Chain Integrity Working Group')
const SLSA = node('slsa', 'SLSA')

const tlfGroup = segment(SegmentType.PROJECT_GROUP, TLF)
const openssfGroup = segment(SegmentType.PROJECT_GROUP, OPENSSF)
const supplyChainProject = segment(SegmentType.PROJECT, SUPPLY_CHAIN, { parentId: openssfGroup.id })
const slsaProject = segment(SegmentType.PROJECT, SLSA, { parentId: openssfGroup.id })
const slsaSubproject = segment(SegmentType.SUB_PROJECT, SLSA, { parentId: slsaProject.id })

function ref({ pccProjectId, name, slug }: PccHierarchyNode) {
  return { pccProjectId, name, slug }
}

function target(group: PccHierarchyNode, project: PccHierarchyNode): PccPlacementTarget {
  return { group: ref(group), project: ref(project) }
}

const SLSA_OWN_PROJECT = target(OPENSSF, SLSA)
const SLSA_UNDER_WORKING_GROUP = target(OPENSSF, SUPPLY_CHAIN)

function slsa(placementTarget: PccPlacementTarget | null): SyncedPccProject {
  return { pccProjectId: SLSA.pccProjectId, segmentId: slsaSubproject.id, placementTarget }
}

describe('readHierarchySyncMode', () => {
  test.for(['on', 'dry-run'] as const)('reads %s', (mode) => {
    expect(readHierarchySyncMode({ PCC_HIERARCHY_SYNC: mode })).toBe(mode)
  })

  test('is off when the variable is missing or has another value', () => {
    expect(readHierarchySyncMode({})).toBe('off')
    expect(readHierarchySyncMode({ PCC_HIERARCHY_SYNC: 'true' })).toBe('off')
  })
})

describe('checkHierarchyPlacement', () => {
  test('is in place when project and group carry the PCC ids and names', () => {
    const hierarchy = buildCdpHierarchy([openssfGroup, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement).toMatchObject({
      pccProjectId: 'pcc-slsa',
      segmentId: slsaSubproject.id,
      segmentName: 'SLSA',
      action: 'in-place',
      project: { verdict: 'same' },
      group: { verdict: 'same' },
    })
  })

  test('asks for a rename when the group has the PCC id and another name', () => {
    const renamedGroup = { ...openssfGroup, name: 'Open Source Security Foundation' }
    const hierarchy = buildCdpHierarchy([renamedGroup, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement.action).toBe('rename-parent')
    expect(placement.group).toEqual({
      verdict: 'renamed',
      current: {
        segmentId: openssfGroup.id,
        name: 'Open Source Security Foundation',
        pccProjectId: 'pcc-openssf',
      },
      target: ref(OPENSSF),
    })
  })

  test('moves the sub-project under the PCC project that exists in the same group', () => {
    const hierarchy = buildCdpHierarchy([
      openssfGroup,
      supplyChainProject,
      slsaProject,
      slsaSubproject,
    ])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_UNDER_WORKING_GROUP))

    expect(placement).toMatchObject({
      action: 'move-under-project',
      project: { verdict: 'other-existing', targetSegmentId: supplyChainProject.id },
      group: { verdict: 'same' },
      targetProjectIsInTargetGroup: true,
    })
  })

  test('says when the PCC project it moves under sits in another group', () => {
    const oranGroup = segment(SegmentType.PROJECT_GROUP, ORAN)
    const oranProject = segment(SegmentType.PROJECT, ORAN, { parentId: oranGroup.id })
    const ricProject = segment(SegmentType.PROJECT, SLSA, { parentId: oranGroup.id })
    const ricSubproject = { ...slsaSubproject, parentId: ricProject.id }
    const hierarchy = buildCdpHierarchy([
      tlfGroup,
      oranGroup,
      oranProject,
      ricProject,
      ricSubproject,
    ])

    const placement = checkHierarchyPlacement(hierarchy, slsa(target(TLF, ORAN)))

    expect(placement).toMatchObject({
      action: 'move-under-project',
      project: { verdict: 'other-existing', targetSegmentId: oranProject.id },
      group: { verdict: 'other-existing', targetSegmentId: tlfGroup.id },
      targetProjectIsInTargetGroup: false,
    })
  })

  test('moves the project to the PCC group that exists', () => {
    const hierarchy = buildCdpHierarchy([tlfGroup, openssfGroup, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(target(TLF, SLSA)))

    expect(placement).toMatchObject({
      action: 'move-project-to-group',
      project: { verdict: 'same' },
      group: { verdict: 'other-existing', targetSegmentId: tlfGroup.id },
    })
  })

  test('asks to create the parent when no segment carries its PCC id', () => {
    const hierarchy = buildCdpHierarchy([openssfGroup, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_UNDER_WORKING_GROUP))

    expect(placement).toMatchObject({
      action: 'create-parent',
      project: { verdict: 'other-missing' },
    })
  })

  test('looks for the parent only at its own level', () => {
    const groupWithProjectId = segment(SegmentType.PROJECT_GROUP, SUPPLY_CHAIN)
    const hierarchy = buildCdpHierarchy([
      openssfGroup,
      groupWithProjectId,
      slsaProject,
      slsaSubproject,
    ])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_UNDER_WORKING_GROUP))

    expect(placement.action).toBe('create-parent')
  })

  test('holds when the PCC parent is in CDP by name and has no PCC id', () => {
    const unlinked = {
      ...supplyChainProject,
      sourceId: null,
      name: 'supply chain integrity working group ',
    }
    const hierarchy = buildCdpHierarchy([openssfGroup, unlinked, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_UNDER_WORKING_GROUP))

    expect(placement).toMatchObject({
      action: 'hold-parent-without-pcc-id',
      project: { verdict: 'without-pcc-id', targetSegmentId: supplyChainProject.id },
    })
  })

  test('points at the current project when another one has the same name and no PCC id', () => {
    const unlinked = { ...slsaProject, sourceId: null }
    const namesake = { ...unlinked, id: 'project-slsa-elsewhere', parentId: tlfGroup.id }
    const hierarchy = buildCdpHierarchy([openssfGroup, namesake, unlinked, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement.project).toMatchObject({
      verdict: 'without-pcc-id',
      targetSegmentId: slsaProject.id,
    })
  })

  test('holds when the current project has the PCC name and no PCC id', () => {
    const unlinked = { ...slsaProject, sourceId: null }
    const hierarchy = buildCdpHierarchy([openssfGroup, unlinked, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement).toMatchObject({
      action: 'hold-parent-without-pcc-id',
      project: { verdict: 'without-pcc-id', targetSegmentId: slsaProject.id },
    })
  })

  test('holds when the synced segment is not a sub-project', () => {
    const hierarchy = buildCdpHierarchy([openssfGroup, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, {
      pccProjectId: SLSA.pccProjectId,
      segmentId: slsaProject.id,
      placementTarget: SLSA_OWN_PROJECT,
    })

    expect(placement.action).toBe('hold-not-a-subproject')
  })

  test('holds when two segments carry the PCC id of the parent', () => {
    const duplicate = { ...supplyChainProject, id: 'project-supply-chain-2' }
    const hierarchy = buildCdpHierarchy([
      openssfGroup,
      supplyChainProject,
      duplicate,
      slsaProject,
      slsaSubproject,
    ])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_UNDER_WORKING_GROUP))

    expect(placement.action).toBe('hold-ambiguous-pcc-id')
  })

  test('holds when the current project shares its PCC id with another project', () => {
    const duplicate = { ...slsaProject, id: 'project-slsa-2' }
    const hierarchy = buildCdpHierarchy([openssfGroup, slsaProject, duplicate, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement).toMatchObject({
      action: 'hold-ambiguous-pcc-id',
      project: { verdict: 'ambiguous' },
    })
  })

  test('holds when the current group shares its PCC id with another group', () => {
    const duplicate = { ...openssfGroup, id: 'projectGroup-openssf-2' }
    const hierarchy = buildCdpHierarchy([openssfGroup, duplicate, slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement.action).toBe('hold-ambiguous-pcc-id')
  })

  test('holds when the export gives no ids for the parents', () => {
    const hierarchy = buildCdpHierarchy([openssfGroup, slsaProject, slsaSubproject])

    expect(checkHierarchyPlacement(hierarchy, slsa(null))).toEqual({
      pccProjectId: 'pcc-slsa',
      segmentId: slsaSubproject.id,
      segmentName: 'SLSA',
      action: 'hold-incomplete-pcc-data',
    })
  })

  test('holds when the segment has no project or group in CDP', () => {
    const hierarchy = buildCdpHierarchy([slsaProject, slsaSubproject])

    const placement = checkHierarchyPlacement(hierarchy, slsa(SLSA_OWN_PROJECT))

    expect(placement.action).toBe('hold-no-parent-in-cdp')
  })
})

describe('countByAction', () => {
  test('counts the projects of each action', () => {
    const hierarchy = buildCdpHierarchy([openssfGroup, slsaProject, slsaSubproject])
    const placements = checkHierarchyPlacements(hierarchy, [
      slsa(SLSA_OWN_PROJECT),
      slsa(SLSA_OWN_PROJECT),
      slsa(null),
    ])

    expect(countByAction(placements)).toEqual({ 'in-place': 2, 'hold-incomplete-pcc-data': 1 })
  })
})
