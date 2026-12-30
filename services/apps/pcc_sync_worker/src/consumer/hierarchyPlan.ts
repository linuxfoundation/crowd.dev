import { SegmentType } from '@crowd/types'

import { slugKey } from './existingProjects'
import type {
  CdpHierarchy,
  HierarchyPlacement,
  HierarchySegment,
  LevelCheck,
} from './hierarchyPlacement'

export const DEFAULT_MAX_MOVES_PER_RUN = 10

export function readHierarchyMaxMovesPerRun(env: NodeJS.ProcessEnv = process.env): number {
  const max = Number(env.PCC_HIERARCHY_SYNC_MAX_PER_RUN)
  return Number.isInteger(max) && max > 0 ? max : DEFAULT_MAX_MOVES_PER_RUN
}

export interface SegmentRef {
  segmentId: string
  name: string
}

export type HierarchyChange =
  | {
      kind: 'rename'
      segmentId: string
      segmentType: SegmentType
      from: string
      to: string
    }
  | {
      kind: 'move-project'
      segmentId: string
      segmentName: string
      fromGroup: SegmentRef | null
      toGroup: SegmentRef
      subprojects: number
    }
  | {
      kind: 'move-subproject'
      segmentId: string
      segmentName: string
      fromProject: SegmentRef
      toProject: SegmentRef
      toGroup: SegmentRef
      changesGroup: boolean
      leavesProjectEmpty: boolean
    }
  | {
      kind: 'create-project'
      pccProjectId: string
      projectName: string
      projectSlug: string
      group: SegmentRef
    }
  | {
      kind: 'retire-project'
      segmentId: string
      segmentName: string
      segmentSlug: string
      pccProjectId: string
    }

export type HierarchyStep =
  | 'this-run'
  | 'later-run'
  | 'wait-for-project-move'
  | 'hold-slug-taken'
  | 'hold-name-taken'
  | 'hold-lf-flag-differs'
  | 'hold-groups-disagree'
  | 'hold-project-move-held'
  | 'hold-project-in-use'

export type PlannedHierarchyChange = HierarchyChange & {
  step: HierarchyStep
  pccProjectIds: string[]
}

type PlannedMove = Extract<PlannedHierarchyChange, { kind: 'move-project' | 'move-subproject' }>
type PlannedRename = Extract<PlannedHierarchyChange, { kind: 'rename' }>
type PlannedCreation = Extract<PlannedHierarchyChange, { kind: 'create-project' }>
type PlannedRetirement = Extract<PlannedHierarchyChange, { kind: 'retire-project' }>

export interface HierarchyPlan {
  changes: PlannedHierarchyChange[]
  notPlanned: Record<string, number>
}

function refOf(segment: HierarchySegment): SegmentRef {
  return { segmentId: segment.id, name: segment.name }
}

function targetGroupId(group: LevelCheck): string | undefined {
  return group.verdict === 'other-existing' ? group.targetSegmentId : group.current.segmentId
}

function resolvedSegmentId(check: LevelCheck): string | undefined {
  if (check.verdict === 'same' || check.verdict === 'renamed') return check.current.segmentId
  return check.verdict === 'other-existing' ? check.targetSegmentId : undefined
}

function slugIsTaken(
  hierarchy: CdpHierarchy,
  moved: HierarchySegment,
  newParentId: string,
): boolean {
  const siblings = hierarchy.childrenByParentId.get(newParentId) ?? []
  return siblings.some((sibling) => sibling.id !== moved.id && sibling.slug === moved.slug)
}

function planRenames(placements: HierarchyPlacement[]): PlannedRename[] {
  const renames = new Map<string, PlannedRename>()
  const levels = [
    { level: 'project', segmentType: SegmentType.PROJECT },
    { level: 'group', segmentType: SegmentType.PROJECT_GROUP },
  ] as const

  for (const placement of placements) {
    for (const { level, segmentType } of levels) {
      const check = placement[level]
      if (check?.verdict !== 'renamed') continue
      const planned = renames.get(check.current.segmentId)
      if (planned) {
        planned.pccProjectIds.push(placement.pccProjectId)
        continue
      }
      renames.set(check.current.segmentId, {
        kind: 'rename',
        segmentId: check.current.segmentId,
        segmentType,
        from: check.current.name,
        to: check.target.name,
        step: 'this-run',
        pccProjectIds: [placement.pccProjectId],
      })
    }
  }
  return [...renames.values()]
}

interface ProjectMoveRequest {
  projectId: string
  groupIds: Set<string>
  pccProjectIds: string[]
}

function projectMoveRequests(placements: HierarchyPlacement[]): ProjectMoveRequest[] {
  const requests = new Map<string, ProjectMoveRequest>()
  for (const { action, project, group, pccProjectId, targetProjectIsInTargetGroup } of placements) {
    if (!project || !group) continue
    const ownProjectMoves = action === 'move-project-to-group'
    const umbrellaMoves = action === 'move-under-project' && targetProjectIsInTargetGroup === false
    if (!ownProjectMoves && !umbrellaMoves) continue

    const projectId = ownProjectMoves ? project.current.segmentId : project.targetSegmentId
    const groupId = targetGroupId(group)
    if (!projectId || !groupId) continue

    const request = requests.get(projectId) ?? { projectId, groupIds: new Set(), pccProjectIds: [] }
    request.groupIds.add(groupId)
    request.pccProjectIds.push(pccProjectId)
    requests.set(projectId, request)
  }

  for (const { action, project, group } of placements) {
    if (!project || !group) continue
    const wantedGroup = resolvedSegmentId(group) ?? `pcc:${group.target.pccProjectId}`
    requests.get(resolvedSegmentId(project) ?? '')?.groupIds.add(wantedGroup)
    if (action !== 'move-under-project') {
      requests.get(project.current.segmentId)?.groupIds.add(wantedGroup)
    }
  }
  return [...requests.values()]
}

function planProjectMoves(
  hierarchy: CdpHierarchy,
  placements: HierarchyPlacement[],
): PlannedMove[] {
  const moves: PlannedMove[] = []
  for (const { projectId, groupIds, pccProjectIds } of projectMoveRequests(placements)) {
    const project = hierarchy.byId.get(projectId)
    const [groupId] = groupIds
    const toGroup = hierarchy.byId.get(groupId)
    if (!project || !toGroup) continue

    const fromGroup = project.parentId ? hierarchy.byId.get(project.parentId) : undefined
    let step: HierarchyStep = 'this-run'
    if (groupIds.size > 1) step = 'hold-groups-disagree'
    else if (project.isLF !== toGroup.isLF) step = 'hold-lf-flag-differs'
    else if (slugIsTaken(hierarchy, project, toGroup.id)) step = 'hold-slug-taken'

    moves.push({
      kind: 'move-project',
      segmentId: project.id,
      segmentName: project.name,
      fromGroup: fromGroup ? refOf(fromGroup) : null,
      toGroup: refOf(toGroup),
      subprojects: (hierarchy.childrenByParentId.get(project.id) ?? []).length,
      step,
      pccProjectIds,
    })
  }
  return moves
}

function planSubprojectMoves(
  hierarchy: CdpHierarchy,
  placements: HierarchyPlacement[],
  projectMoves: PlannedMove[],
): PlannedMove[] {
  const projectMoveSteps = new Map(projectMoves.map((move) => [move.segmentId, move.step]))

  const moves: PlannedMove[] = []
  for (const { action, segmentId, pccProjectId, project, group } of placements) {
    if (action !== 'move-under-project') continue
    if (!project || !group) continue
    const subproject = hierarchy.byId.get(segmentId)
    const toProject = hierarchy.byId.get(project.targetSegmentId ?? '')
    const toGroup = hierarchy.byId.get(targetGroupId(group) ?? '')
    if (!subproject || !toProject || !toGroup) continue

    const projectMoveStep = projectMoveSteps.get(toProject.id)
    let step: HierarchyStep = 'this-run'
    if (projectMoveStep?.startsWith('hold-')) step = 'hold-project-move-held'
    else if (subproject.isLF !== toGroup.isLF) step = 'hold-lf-flag-differs'
    else if (projectMoveStep) step = 'wait-for-project-move'
    else if (slugIsTaken(hierarchy, subproject, toProject.id)) step = 'hold-slug-taken'

    moves.push({
      kind: 'move-subproject',
      segmentId,
      segmentName: subproject.name,
      fromProject: { segmentId: project.current.segmentId, name: project.current.name },
      toProject: refOf(toProject),
      toGroup: refOf(toGroup),
      changesGroup: hierarchy.byId.get(project.current.segmentId)?.parentId !== toGroup.id,
      leavesProjectEmpty: false,
      step,
      pccProjectIds: [pccProjectId],
    })
  }
  return moves
}

function nameKey(name: string | null): string {
  return (name ?? '').trim().toLowerCase()
}

function planProjectCreations(
  hierarchy: CdpHierarchy,
  placements: HierarchyPlacement[],
): PlannedCreation[] {
  const creations = new Map<string, PlannedCreation>()
  const projectSlugsTaken = new Set<string>()
  const projectNamesTaken = new Set<string>()
  for (const segment of hierarchy.byId.values()) {
    if (segment.type !== SegmentType.PROJECT) continue
    projectSlugsTaken.add(slugKey(segment.slug))
    projectNamesTaken.add(nameKey(segment.name))
  }
  const requestedByLfSubproject = new Set<string>()
  for (const { action, project, group, pccProjectId, segmentId } of placements) {
    if (action !== 'create-parent' || project?.verdict !== 'other-missing' || !group) continue
    const toGroup = hierarchy.byId.get(resolvedSegmentId(group) ?? '')
    const { slug } = project.target
    if (!toGroup || !slug) continue

    if (hierarchy.byId.get(segmentId)?.isLF)
      requestedByLfSubproject.add(project.target.pccProjectId)

    const planned = creations.get(project.target.pccProjectId)
    if (planned) {
      planned.pccProjectIds.push(pccProjectId)
      if (planned.group.segmentId !== toGroup.id) planned.step = 'hold-groups-disagree'
      continue
    }
    const slugTaken = projectSlugsTaken.has(slugKey(slug))
    const nameTaken = projectNamesTaken.has(nameKey(project.target.name))
    projectSlugsTaken.add(slugKey(slug))
    projectNamesTaken.add(nameKey(project.target.name))
    let step: HierarchyStep = 'this-run'
    if (slugTaken) step = 'hold-slug-taken'
    else if (nameTaken) step = 'hold-name-taken'
    creations.set(project.target.pccProjectId, {
      kind: 'create-project',
      pccProjectId: project.target.pccProjectId,
      projectName: project.target.name,
      projectSlug: slug,
      group: refOf(toGroup),
      step,
      pccProjectIds: [pccProjectId],
    })
  }
  for (const creation of creations.values()) {
    const groupIsLf = hierarchy.byId.get(creation.group.segmentId)?.isLF === true
    if (
      creation.step === 'this-run' &&
      !(groupIsLf && requestedByLfSubproject.has(creation.pccProjectId))
    ) {
      creation.step = 'hold-lf-flag-differs'
    }
  }
  return [...creations.values()].sort((a, b) => a.pccProjectId.localeCompare(b.pccProjectId))
}

function byName(
  a: Pick<PlannedMove, 'segmentName' | 'segmentId'>,
  b: Pick<PlannedMove, 'segmentName' | 'segmentId'>,
): number {
  return (
    (a.segmentName ?? '').localeCompare(b.segmentName ?? '') ||
    a.segmentId.localeCompare(b.segmentId)
  )
}

function holdSlugClashesBetweenMoves(hierarchy: CdpHierarchy, moves: PlannedMove[]): void {
  const claimed = new Set<string>()
  for (const move of moves) {
    if (move.step !== 'this-run' && move.step !== 'wait-for-project-move') continue
    const destination = move.kind === 'move-project' ? move.toGroup : move.toProject
    const claim = `${destination.segmentId}:${hierarchy.byId.get(move.segmentId)?.slug}`
    if (claimed.has(claim)) move.step = 'hold-slug-taken'
    else claimed.add(claim)
  }
}

function markProjectsLeftEmpty(hierarchy: CdpHierarchy, moves: PlannedMove[]): void {
  const leaving = new Map<string, number>()
  const receiving = new Set<string>()
  for (const move of moves) {
    if (move.kind !== 'move-subproject' || move.step.startsWith('hold-')) continue
    leaving.set(move.fromProject.segmentId, (leaving.get(move.fromProject.segmentId) ?? 0) + 1)
    receiving.add(move.toProject.segmentId)
  }
  for (const move of moves) {
    if (move.kind !== 'move-subproject' || move.step.startsWith('hold-')) continue
    const subprojects = hierarchy.childrenByParentId.get(move.fromProject.segmentId) ?? []
    move.leavesProjectEmpty =
      subprojects.length === leaving.get(move.fromProject.segmentId) &&
      !receiving.has(move.fromProject.segmentId)
  }
}

export const RETIRED_SUFFIX = '_delete'

function retiredSlugIsTaken(hierarchy: CdpHierarchy, project: HierarchySegment): boolean {
  if (!project.parentId) return false
  const siblings = hierarchy.childrenByParentId.get(project.parentId) ?? []
  return siblings.some((sibling) => sibling.slug === `${project.slug}${RETIRED_SUFFIX}`)
}

export interface RetirementFacts {
  parentsOfEveryPccRow: ReadonlySet<string>
  projectsInUse: ReadonlySet<string>
}

function planProjectRetirements(
  hierarchy: CdpHierarchy,
  placements: HierarchyPlacement[],
  { parentsOfEveryPccRow, projectsInUse }: RetirementFacts,
  maxPerRun: number,
): PlannedRetirement[] {
  const parentsInPcc = new Set(parentsOfEveryPccRow)
  for (const { project, group } of placements) {
    if (project) parentsInPcc.add(project.target.pccProjectId)
    if (group) parentsInPcc.add(group.target.pccProjectId)
  }
  const segmentsWithKnownPccParent = new Set(
    placements.filter(({ project }) => project).map(({ segmentId }) => segmentId),
  )
  const retirements: PlannedRetirement[] = []
  for (const segment of hierarchy.byId.values()) {
    if (segment.type !== SegmentType.PROJECT || !segment.sourceId) continue
    if (parentsInPcc.has(segment.sourceId)) continue
    if (hierarchy.childrenByParentId.has(segment.id)) continue
    const subprojects =
      hierarchy.byTypeAndPccProjectId.get(`${SegmentType.SUB_PROJECT}:${segment.sourceId}`) ?? []
    const livesAsSubproject = subprojects.some(({ id }) => segmentsWithKnownPccParent.has(id))
    if (!livesAsSubproject) continue
    let step: HierarchyStep = 'this-run'
    if (projectsInUse.has(segment.id)) step = 'hold-project-in-use'
    else if (retiredSlugIsTaken(hierarchy, segment)) step = 'hold-slug-taken'
    retirements.push({
      kind: 'retire-project',
      segmentId: segment.id,
      segmentName: segment.name,
      segmentSlug: segment.slug,
      pccProjectId: segment.sourceId,
      step,
      pccProjectIds: [segment.sourceId],
    })
  }
  retirements.sort(byName)
  retirements
    .filter(({ step }) => step === 'this-run')
    .slice(maxPerRun)
    .forEach((retirement) => {
      retirement.step = 'later-run'
    })
  return retirements
}

function applyCap(moves: PlannedMove[], maxMovesPerRun: number): void {
  let planned = 0
  for (const move of moves) {
    if (move.step !== 'this-run') continue
    planned++
    if (planned > maxMovesPerRun) move.step = 'later-run'
  }
}

export function planHierarchyChanges(
  hierarchy: CdpHierarchy,
  placements: HierarchyPlacement[],
  maxMovesPerRun: number,
  retirementFacts: RetirementFacts | null,
): HierarchyPlan {
  const renames = planRenames(placements).sort((a, b) => a.segmentId.localeCompare(b.segmentId))
  const projectMoves = planProjectMoves(hierarchy, placements).sort(byName)
  holdSlugClashesBetweenMoves(hierarchy, projectMoves)
  const staysInGroup = (move: PlannedMove) => move.kind === 'move-subproject' && !move.changesGroup
  const planned = planSubprojectMoves(hierarchy, placements, projectMoves).sort(byName)
  const movesInGroup = planned.filter(staysInGroup)
  const movesToOtherGroup = planned.filter((move) => !staysInGroup(move))
  const subprojectMoves = [...movesInGroup, ...movesToOtherGroup]
  holdSlugClashesBetweenMoves(hierarchy, subprojectMoves)
  markProjectsLeftEmpty(hierarchy, subprojectMoves)

  const moves = [...movesInGroup, ...projectMoves, ...movesToOtherGroup]
  applyCap(moves, maxMovesPerRun)

  const creations = planProjectCreations(hierarchy, placements)
  const waitingForCreation = new Set(creations.flatMap((creation) => creation.pccProjectIds))

  const notPlanned: Record<string, number> = {}
  for (const { action, pccProjectId } of placements) {
    if (waitingForCreation.has(pccProjectId)) continue
    if (action === 'create-parent' || action.startsWith('hold-')) {
      notPlanned[action] = (notPlanned[action] ?? 0) + 1
    }
  }

  const retirements = retirementFacts
    ? planProjectRetirements(hierarchy, placements, retirementFacts, maxMovesPerRun)
    : []

  return { changes: [...renames, ...creations, ...moves, ...retirements], notPlanned }
}

export function countByKindAndStep(changes: PlannedHierarchyChange[]): Record<string, number> {
  const counts: Record<string, number> = {}
  for (const { kind, step } of changes) {
    const key = `${kind}:${step}`
    counts[key] = (counts[key] ?? 0) + 1
  }
  return counts
}
