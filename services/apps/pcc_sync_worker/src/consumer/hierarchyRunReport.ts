import { SlackPersona, escapeSlackText } from '@crowd/slack'

import { RETIRED_SUFFIX } from './hierarchyApply'
import type {
  AppliedHierarchyMoves,
  ParentRename,
  ProjectCreation,
  ProjectMove,
  ProjectRetirement,
  SubprojectMove,
} from './hierarchyApply'
import type { HierarchyPlan, PlannedHierarchyChange } from './hierarchyPlan'

const MAX_LINES_PER_LIST = 20
const MAX_ERROR_LENGTH = 200

export interface HierarchyRunReport {
  persona: SlackPersona
  title: string
  text: string
}

export interface AppliedHierarchyChanges {
  renames: AppliedHierarchyMoves<ParentRename>
  creations: AppliedHierarchyMoves<ProjectCreation>
  projectMoves: AppliedHierarchyMoves<ProjectMove>
  subprojectMoves: AppliedHierarchyMoves<SubprojectMove>
  retirements: AppliedHierarchyMoves<ProjectRetirement>
}

function code(text: string | null | undefined): string {
  return `\`${escapeSlackText(text ?? '(no name)')}\``
}

function shortened(error: string): string {
  const line = error.replace(/\s+/g, ' ').trim()
  return line.length > MAX_ERROR_LENGTH ? `${line.slice(0, MAX_ERROR_LENGTH)}…` : line
}

function plural(count: number, one: string, many: string): string {
  return `${count} ${count === 1 ? one : many}`
}

function listed(heading: string, lines: string[]): string[] {
  if (lines.length === 0) return []
  const shown = lines.slice(0, MAX_LINES_PER_LIST)
  const more = lines.length > shown.length ? [`… and ${lines.length - shown.length} more.`] : []
  return ['', heading, ...shown, ...more]
}

function describe(change: PlannedHierarchyChange): string {
  switch (change.kind) {
    case 'rename':
      return `${code(change.from)} → ${code(change.to)}`
    case 'create-project':
      return `${code(change.projectName)} under ${code(change.group.name)}`
    case 'move-project':
      return `${code(change.segmentName)}: ${code(change.fromGroup?.name)} → ${code(change.toGroup.name)} (${plural(change.subprojects, 'sub-project', 'sub-projects')})`
    case 'move-subproject':
      return `${code(change.segmentName)}: ${code(change.fromProject.name)} → ${code(change.toProject.name)}${change.changesGroup ? ` in ${code(change.toGroup.name)}` : ''}`
    case 'retire-project':
      return `${code(change.segmentName)} → ${code(`${change.segmentName}${RETIRED_SUFFIX}`)}`
  }
}

function doneLines<Change extends PlannedHierarchyChange>({
  moved,
}: AppliedHierarchyMoves<Change>): string[] {
  return moved.map((change) => `• ${describe(change)}`)
}

function failedLines<Change extends PlannedHierarchyChange>({
  failed,
}: AppliedHierarchyMoves<Change>): string[] {
  return failed.map(
    ({ move, error }) => `• ${describe(move)}: ${escapeSlackText(shortened(error))}`,
  )
}

function countBySteps(
  planned: PlannedHierarchyChange[],
  matches: (step: PlannedHierarchyChange['step']) => boolean,
): number {
  return planned.filter(({ step }) => matches(step)).length
}

export function buildHierarchyRunReport(
  applied: AppliedHierarchyChanges,
  { changes: planned, notPlanned }: HierarchyPlan,
): HierarchyRunReport | null {
  const { renames, creations, projectMoves, subprojectMoves, retirements } = applied
  const failed = [
    ...failedLines(renames),
    ...failedLines(creations),
    ...failedLines(projectMoves),
    ...failedLines(subprojectMoves),
    ...failedLines(retirements),
  ]
  const done =
    renames.moved.length +
    creations.moved.length +
    projectMoves.moved.length +
    subprojectMoves.moved.length +
    retirements.moved.length
  if (done + failed.length === 0) return null

  const later = countBySteps(
    planned,
    (step) => step === 'later-run' || step === 'wait-for-project-move',
  )
  const held = countBySteps(planned, (step) => step.startsWith('hold-'))
  const withoutPlace = Object.values(notPlanned).reduce((total, count) => total + count, 0)
  const counts = [
    `*Renamed:* ${renames.moved.length}`,
    `*Projects created:* ${creations.moved.length}`,
    `*Projects moved:* ${projectMoves.moved.length}`,
    `*Sub-projects moved:* ${subprojectMoves.moved.length}`,
    `*Emptied projects retired:* ${retirements.moved.length}`,
    `*Failed:* ${failed.length}`,
  ]
  const lines = [
    counts.join(' | '),
    `Left for the next runs: ${later}. Held, need a look: ${held}.`,
    ...(withoutPlace > 0
      ? [
          `PCC projects with no place in CDP yet: ${withoutPlace}. They are not in the counts above.`,
        ]
      : []),
    ...listed('*Renamed as in PCC*', doneLines(renames)),
    ...listed('*Projects created*', doneLines(creations)),
    ...listed('*Projects moved to their PCC group*', doneLines(projectMoves)),
    ...listed('*Sub-projects moved to their PCC project*', doneLines(subprojectMoves)),
    ...listed('*Emptied projects retired*', doneLines(retirements)),
    ...listed('*Failed, tried again on the next run*', failed),
  ]

  const withProblems = failed.length > 0
  return {
    persona: withProblems ? SlackPersona.ERROR_REPORTER : SlackPersona.SUMMARY_REPORTER,
    title: withProblems
      ? 'PCC sync: hierarchy aligned with failures'
      : 'PCC sync: hierarchy aligned',
    text: lines.join('\n'),
  }
}
