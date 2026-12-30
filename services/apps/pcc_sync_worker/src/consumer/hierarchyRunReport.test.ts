import { describe, expect, test } from 'vitest'

import { SlackPersona } from '@crowd/slack'
import { SegmentType } from '@crowd/types'

import type {
  AppliedHierarchyMoves,
  ParentRename,
  ProjectCreation,
  ProjectMove,
  ProjectRetirement,
  SubprojectMove,
} from './hierarchyApply'
import type { HierarchyPlan, PlannedHierarchyChange } from './hierarchyPlan'
import { buildHierarchyRunReport } from './hierarchyRunReport'
import type { AppliedHierarchyChanges } from './hierarchyRunReport'

const RENAME: ParentRename = {
  kind: 'rename',
  segmentId: 'group-openssf',
  segmentType: SegmentType.PROJECT_GROUP,
  from: 'Open Source Security Foundation',
  to: 'OpenSSF',
  step: 'this-run',
  pccProjectIds: ['pcc-slsa'],
}

const CREATION: ProjectCreation = {
  kind: 'create-project',
  pccProjectId: 'pcc-piacere',
  projectName: 'Piacere',
  projectSlug: 'piacere',
  group: { segmentId: 'group-lfeu', name: 'Linux Foundation Europe' },
  step: 'this-run',
  pccProjectIds: ['pcc-piacere'],
}

const PROJECT_MOVE: ProjectMove = {
  kind: 'move-project',
  segmentId: 'project-valkey',
  segmentName: 'Valkey',
  fromGroup: { segmentId: 'group-valkey', name: 'Valkey' },
  toGroup: { segmentId: 'group-tlf', name: 'The Linux Foundation' },
  subprojects: 2,
  step: 'this-run',
  pccProjectIds: ['pcc-valkey'],
}

const SUBPROJECT_MOVE: SubprojectMove = {
  kind: 'move-subproject',
  segmentId: 'subproject-slsa',
  segmentName: 'SLSA',
  fromProject: { segmentId: 'project-slsa', name: 'SLSA' },
  toProject: { segmentId: 'project-supply-chain', name: 'Supply Chain Integrity WG' },
  toGroup: { segmentId: 'group-openssf', name: 'OpenSSF' },
  changesGroup: false,
  leavesProjectEmpty: true,
  step: 'this-run',
  pccProjectIds: ['pcc-slsa'],
}

const RETIREMENT: ProjectRetirement = {
  kind: 'retire-project',
  segmentId: 'project-slsa',
  segmentName: 'SLSA',
  segmentSlug: 'slsa',
  pccProjectId: 'pcc-slsa',
  step: 'this-run',
  pccProjectIds: ['pcc-slsa'],
}

function none<Change>(): AppliedHierarchyMoves<Change> {
  return { moved: [], failed: [] }
}

function applied(overrides: Partial<AppliedHierarchyChanges> = {}): AppliedHierarchyChanges {
  return {
    renames: none(),
    creations: none(),
    projectMoves: none(),
    subprojectMoves: none(),
    retirements: none(),
    ...overrides,
  }
}

function planOf(
  changes: PlannedHierarchyChange[],
  notPlanned: Record<string, number> = {},
): HierarchyPlan {
  return { changes, notPlanned }
}

describe('buildHierarchyRunReport', () => {
  test('says nothing when the run changed nothing and nothing failed', () => {
    expect(
      buildHierarchyRunReport(applied(), planOf([{ ...PROJECT_MOVE, step: 'later-run' }])),
    ).toBeNull()
  })

  test('lists every change the run made', () => {
    const report = buildHierarchyRunReport(
      applied({
        renames: { moved: [RENAME], failed: [] },
        creations: { moved: [CREATION], failed: [] },
        projectMoves: { moved: [PROJECT_MOVE], failed: [] },
        subprojectMoves: {
          moved: [
            SUBPROJECT_MOVE,
            {
              ...SUBPROJECT_MOVE,
              segmentName: 'RIC',
              toGroup: { segmentId: 'group-tlf', name: 'The Linux Foundation' },
              changesGroup: true,
            },
          ],
          failed: [],
        },
        retirements: { moved: [RETIREMENT], failed: [] },
      }),
      planOf([]),
    )

    expect(report).toEqual({
      persona: SlackPersona.SUMMARY_REPORTER,
      title: 'PCC sync: hierarchy aligned',
      text: [
        '*Renamed:* 1 | *Projects created:* 1 | *Projects moved:* 1 | *Sub-projects moved:* 2 | *Emptied projects retired:* 1 | *Failed:* 0',
        'Left for the next runs: 0. Held, need a look: 0.',
        '',
        '*Renamed as in PCC*',
        '• `Open Source Security Foundation` → `OpenSSF`',
        '',
        '*Projects created*',
        '• `Piacere` under `Linux Foundation Europe`',
        '',
        '*Projects moved to their PCC group*',
        '• `Valkey`: `Valkey` → `The Linux Foundation` (2 sub-projects)',
        '',
        '*Sub-projects moved to their PCC project*',
        '• `SLSA`: `SLSA` → `Supply Chain Integrity WG`',
        '• `RIC`: `SLSA` → `Supply Chain Integrity WG` in `The Linux Foundation`',
        '',
        '*Emptied projects retired*',
        '• `SLSA` → `SLSA_delete`',
      ].join('\n'),
    })
  })

  test('counts what is left for the next runs and what is held', () => {
    const report = buildHierarchyRunReport(
      applied({ renames: { moved: [RENAME], failed: [] } }),
      planOf([
        RENAME,
        { ...PROJECT_MOVE, step: 'later-run' },
        { ...SUBPROJECT_MOVE, step: 'wait-for-project-move' },
        { ...SUBPROJECT_MOVE, step: 'hold-slug-taken' },
        { ...CREATION, step: 'hold-lf-flag-differs' },
      ]),
    )

    expect(report?.text).toContain('Left for the next runs: 2. Held, need a look: 2.')
    expect(report?.text).not.toContain('no place in CDP')
  })

  test('counts apart the PCC projects that have no place in CDP yet', () => {
    const report = buildHierarchyRunReport(
      applied({ renames: { moved: [RENAME], failed: [] } }),
      planOf([RENAME], { 'create-parent': 5, 'hold-ambiguous-pcc-id': 5 }),
    )

    expect(report?.text).toContain(
      'PCC projects with no place in CDP yet: 10. They are not in the counts above.',
    )
  })

  test('reports the failures as an error, with a shortened reason', () => {
    const report = buildHierarchyRunReport(
      applied({
        projectMoves: {
          moved: [],
          failed: [{ move: PROJECT_MOVE, error: `changed since\n the plan ${'x'.repeat(300)}` }],
        },
      }),
      planOf([]),
    )

    expect(report?.persona).toBe(SlackPersona.ERROR_REPORTER)
    expect(report?.title).toBe('PCC sync: hierarchy aligned with failures')
    expect(report?.text).toContain('*Failed:* 1')
    expect(report?.text).toContain(
      `• \`Valkey\`: \`Valkey\` → \`The Linux Foundation\` (2 sub-projects): changed since the plan ${'x'.repeat(177)}…`,
    )
  })

  test('shows a project without a group and cuts a long list', () => {
    const moves = Array.from({ length: 23 }, (_, index) => ({
      ...PROJECT_MOVE,
      segmentName: `Project ${index}`,
      fromGroup: null,
    }))

    const report = buildHierarchyRunReport(
      applied({ projectMoves: { moved: moves, failed: [] } }),
      planOf([]),
    )

    expect(report?.text).toContain('• `Project 0`: `(no name)` → `The Linux Foundation`')
    expect(report?.text).toContain('… and 3 more.')
    expect(report?.text).not.toContain('Project 20')
  })
})
