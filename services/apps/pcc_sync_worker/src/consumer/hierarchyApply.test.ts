import { describe, expect, test, vi } from 'vitest'

import { SegmentType } from '@crowd/types'

import {
  applyHierarchyMoves,
  projectCreationsOfThisRun,
  projectMovesOfThisRun,
  renamesOfThisRun,
  subprojectMovesInGroupOfThisRun,
  subprojectMovesToOtherGroupOfThisRun,
} from './hierarchyApply'
import type { ParentRename, ProjectCreation, ProjectMove, SubprojectMove } from './hierarchyApply'
import type { PlannedHierarchyChange } from './hierarchyPlan'

function move(overrides: Partial<SubprojectMove> = {}): SubprojectMove {
  return {
    kind: 'move-subproject',
    segmentId: 'subproject-slsa',
    segmentName: 'SLSA',
    fromProject: { segmentId: 'project-slsa', name: 'SLSA' },
    toProject: { segmentId: 'project-supply-chain', name: 'Supply Chain Integrity Working Group' },
    toGroup: { segmentId: 'group-openssf', name: 'OpenSSF' },
    changesGroup: false,
    leavesProjectEmpty: true,
    step: 'this-run',
    pccProjectIds: ['pcc-slsa'],
    ...overrides,
  }
}

function projectMove(overrides: Partial<ProjectMove> = {}): ProjectMove {
  return {
    kind: 'move-project',
    segmentId: 'project-valkey',
    segmentName: 'Valkey',
    fromGroup: { segmentId: 'group-valkey', name: 'Valkey' },
    toGroup: { segmentId: 'group-tlf', name: 'The Linux Foundation' },
    subprojects: 1,
    step: 'this-run',
    pccProjectIds: ['pcc-valkey'],
    ...overrides,
  }
}

function rename(overrides: Partial<ParentRename> = {}): ParentRename {
  return {
    kind: 'rename',
    segmentId: 'group-openssf',
    segmentType: SegmentType.PROJECT_GROUP,
    from: 'Open Source Security Foundation',
    to: 'OpenSSF',
    step: 'this-run',
    pccProjectIds: ['pcc-slsa'],
    ...overrides,
  }
}

function creation(overrides: Partial<ProjectCreation> = {}): ProjectCreation {
  return {
    kind: 'create-project',
    pccProjectId: 'pcc-slsa',
    projectName: 'SLSA',
    projectSlug: 'slsa',
    group: { segmentId: 'group-openssf', name: 'OpenSSF' },
    step: 'this-run',
    pccProjectIds: ['pcc-slsa'],
    ...overrides,
  }
}

describe('projectCreationsOfThisRun', () => {
  test('keeps the project creations of this run', () => {
    const thisRun = creation()
    const changes: PlannedHierarchyChange[] = [
      move(),
      thisRun,
      creation({ pccProjectId: 'pcc-held', step: 'hold-slug-taken' }),
      creation({ pccProjectId: 'pcc-disagree', step: 'hold-groups-disagree' }),
    ]

    expect(projectCreationsOfThisRun(changes)).toEqual([thisRun])
  })
})

describe('renamesOfThisRun', () => {
  test('keeps the renames and leaves the moves', () => {
    const group = rename()
    const project = rename({ segmentId: 'project-slsa', segmentType: SegmentType.PROJECT })

    expect(renamesOfThisRun([move(), group, projectMove(), project])).toEqual([group, project])
  })
})

describe('subprojectMovesToOtherGroupOfThisRun', () => {
  test('keeps the sub-project moves of this run that change group', () => {
    const toOtherGroup = move({ segmentId: 'other-group', changesGroup: true })
    const changes: PlannedHierarchyChange[] = [
      move(),
      toOtherGroup,
      move({ segmentId: 'later', changesGroup: true, step: 'later-run' }),
      move({ segmentId: 'waiting', changesGroup: true, step: 'wait-for-project-move' }),
      move({ segmentId: 'held', changesGroup: true, step: 'hold-slug-taken' }),
      projectMove(),
    ]

    expect(subprojectMovesToOtherGroupOfThisRun(changes)).toEqual([toOtherGroup])
  })
})

describe('projectMovesOfThisRun', () => {
  test('keeps the project moves of this run', () => {
    const thisRun = projectMove()
    const changes: PlannedHierarchyChange[] = [
      move(),
      thisRun,
      projectMove({ segmentId: 'later', step: 'later-run' }),
      projectMove({ segmentId: 'held', step: 'hold-groups-disagree' }),
      projectMove({ segmentId: 'slug', step: 'hold-slug-taken' }),
    ]

    expect(projectMovesOfThisRun(changes)).toEqual([thisRun])
  })
})

describe('subprojectMovesInGroupOfThisRun', () => {
  test('keeps the sub-project moves of this run that stay in their group', () => {
    const inGroup = move()
    const changes: PlannedHierarchyChange[] = [
      inGroup,
      move({ segmentId: 'later', step: 'later-run' }),
      move({ segmentId: 'waiting', step: 'wait-for-project-move' }),
      move({ segmentId: 'held', step: 'hold-slug-taken' }),
      move({ segmentId: 'other-group', changesGroup: true }),
      {
        kind: 'move-project',
        segmentId: 'project-valkey',
        segmentName: 'Valkey',
        fromGroup: null,
        toGroup: { segmentId: 'group-tlf', name: 'The Linux Foundation' },
        subprojects: 1,
        step: 'this-run',
        pccProjectIds: ['pcc-valkey'],
      },
      {
        kind: 'rename',
        segmentId: 'group-openssf',
        segmentType: SegmentType.PROJECT_GROUP,
        from: 'Open Source Security Foundation',
        to: 'OpenSSF',
        step: 'this-run',
        pccProjectIds: ['pcc-slsa'],
      },
    ]

    expect(subprojectMovesInGroupOfThisRun(changes)).toEqual([inGroup])
  })
})

describe('applyHierarchyMoves', () => {
  test('moves every sub-project and reports them', async () => {
    const first = move()
    const second = move({ segmentId: 'subproject-s2c2f' })
    const moveSubproject = vi.fn().mockResolvedValue(undefined)

    const applied = await applyHierarchyMoves([first, second], moveSubproject)

    expect(moveSubproject.mock.calls).toEqual([[first], [second]])
    expect(applied).toEqual({ moved: [first, second], failed: [] })
  })

  test('goes on with the next sub-project when one fails', async () => {
    const first = move()
    const second = move({ segmentId: 'subproject-s2c2f' })
    const moveSubproject = vi
      .fn()
      .mockRejectedValueOnce(new Error('changed since the plan was made'))
      .mockResolvedValueOnce(undefined)

    const applied = await applyHierarchyMoves([first, second], moveSubproject)

    expect(applied).toEqual({
      moved: [second],
      failed: [{ move: first, error: 'changed since the plan was made' }],
    })
  })
})
