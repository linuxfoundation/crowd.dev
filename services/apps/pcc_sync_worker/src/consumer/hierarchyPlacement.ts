import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { SegmentType } from '@crowd/types'
import type { SegmentDbRow } from '@crowd/types'

import type { PccParentRef, PccPlacementTarget } from '../parser'
import type { CdpSegment } from './creationPlan'
import { readSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

export function readHierarchySyncMode(env: NodeJS.ProcessEnv = process.env): SyncStepMode {
  return readSyncStepMode(env.PCC_HIERARCHY_SYNC)
}

export type HierarchySegment = CdpSegment & Pick<SegmentDbRow, 'isLF'>

export async function loadHierarchySegments(qx: QueryExecutor): Promise<HierarchySegment[]> {
  return qx.select(
    `
    SELECT id, type, slug, name, "sourceId", "parentId", "isLF"
    FROM segments
    WHERE "tenantId" = $(tenantId)
    `,
    { tenantId: DEFAULT_TENANT_ID },
  )
}

export async function loadProjectsInUse(qx: QueryExecutor): Promise<Set<string>> {
  const rows: { segmentId: string }[] = await qx.select(
    `
    SELECT s.id AS "segmentId"
    FROM segments s
    WHERE s."tenantId" = $(tenantId)
      AND s.type = 'project'
      AND (
        EXISTS (
          SELECT 1 FROM "insightsProjects" ip
          WHERE ip."segmentId" = s.id AND ip."deletedAt" IS NULL
        )
        OR EXISTS (
          SELECT 1 FROM integrations i
          WHERE i."segmentId" = s.id AND i."deletedAt" IS NULL
        )
      )
    `,
    { tenantId: DEFAULT_TENANT_ID },
  )
  return new Set(rows.map(({ segmentId }) => segmentId))
}

export interface SyncedPccProject {
  pccProjectId: string
  segmentId: string
  placementTarget: PccPlacementTarget | null
}

export type LevelVerdict =
  | 'same'
  | 'renamed'
  | 'without-pcc-id'
  | 'other-existing'
  | 'other-missing'
  | 'ambiguous'

export interface LevelCheck {
  verdict: LevelVerdict
  current: { segmentId: string; name: string; pccProjectId: string | null }
  target: PccParentRef
  targetSegmentId?: string
}

export type HierarchyAction =
  | 'in-place'
  | 'rename-parent'
  | 'move-project-to-group'
  | 'move-under-project'
  | 'create-parent'
  | 'hold-parent-without-pcc-id'
  | 'hold-ambiguous-pcc-id'
  | 'hold-incomplete-pcc-data'
  | 'hold-not-a-subproject'
  | 'hold-no-parent-in-cdp'

export interface HierarchyPlacement {
  pccProjectId: string
  segmentId: string
  segmentName: string | null
  action: HierarchyAction
  project?: LevelCheck
  group?: LevelCheck
  targetProjectIsInTargetGroup?: boolean
}

export interface CdpHierarchy {
  byId: Map<string, HierarchySegment>
  byTypeAndPccProjectId: Map<string, HierarchySegment[]>
  withoutPccIdByTypeAndName: Map<string, HierarchySegment[]>
  childrenByParentId: Map<string, HierarchySegment[]>
}

function typeAndPccProjectId(type: string, pccProjectId: string): string {
  return `${type}:${pccProjectId}`
}

function typeAndName(type: string, name: string): string {
  return `${type}:${name.trim().toLowerCase()}`
}

function addTo(
  index: Map<string, HierarchySegment[]>,
  key: string,
  segment: HierarchySegment,
): void {
  const segments = index.get(key)
  if (segments) segments.push(segment)
  else index.set(key, [segment])
}

export function buildCdpHierarchy(segments: HierarchySegment[]): CdpHierarchy {
  const hierarchy: CdpHierarchy = {
    byId: new Map(),
    byTypeAndPccProjectId: new Map(),
    withoutPccIdByTypeAndName: new Map(),
    childrenByParentId: new Map(),
  }
  for (const segment of segments) {
    hierarchy.byId.set(segment.id, segment)
    if (segment.parentId) addTo(hierarchy.childrenByParentId, segment.parentId, segment)
    if (segment.sourceId) {
      addTo(
        hierarchy.byTypeAndPccProjectId,
        typeAndPccProjectId(segment.type, segment.sourceId),
        segment,
      )
    } else if (segment.name) {
      addTo(hierarchy.withoutPccIdByTypeAndName, typeAndName(segment.type, segment.name), segment)
    }
  }
  return hierarchy
}

function checkLevel(
  hierarchy: CdpHierarchy,
  type: SegmentType,
  current: HierarchySegment,
  target: PccParentRef,
): LevelCheck {
  const check = {
    current: { segmentId: current.id, name: current.name, pccProjectId: current.sourceId },
    target,
  }
  const linked =
    hierarchy.byTypeAndPccProjectId.get(typeAndPccProjectId(type, target.pccProjectId)) ?? []
  if (linked.length > 1) return { ...check, verdict: 'ambiguous' }
  if (current.sourceId === target.pccProjectId) {
    return { ...check, verdict: current.name === target.name ? 'same' : 'renamed' }
  }
  if (linked.length === 1) {
    return { ...check, verdict: 'other-existing', targetSegmentId: linked[0].id }
  }

  const sameName = hierarchy.withoutPccIdByTypeAndName.get(typeAndName(type, target.name)) ?? []
  if (sameName.length === 0) return { ...check, verdict: 'other-missing' }
  const unlinked = sameName.find((segment) => segment.id === current.id) ?? sameName[0]
  return { ...check, verdict: 'without-pcc-id', targetSegmentId: unlinked.id }
}

function actionOf(project: LevelCheck, group: LevelCheck): HierarchyAction {
  const verdicts = [project.verdict, group.verdict]
  if (verdicts.includes('ambiguous')) return 'hold-ambiguous-pcc-id'
  if (verdicts.includes('without-pcc-id')) return 'hold-parent-without-pcc-id'
  if (verdicts.includes('other-missing')) return 'create-parent'
  if (project.verdict === 'other-existing') return 'move-under-project'
  if (group.verdict === 'other-existing') return 'move-project-to-group'
  if (verdicts.includes('renamed')) return 'rename-parent'
  return 'in-place'
}

export function checkHierarchyPlacement(
  hierarchy: CdpHierarchy,
  synced: SyncedPccProject,
): HierarchyPlacement {
  const segment = hierarchy.byId.get(synced.segmentId)
  const placement = {
    pccProjectId: synced.pccProjectId,
    segmentId: synced.segmentId,
    segmentName: segment?.name ?? null,
  }

  if (segment?.type !== SegmentType.SUB_PROJECT) {
    return { ...placement, action: 'hold-not-a-subproject' }
  }

  const { placementTarget } = synced
  if (!placementTarget) return { ...placement, action: 'hold-incomplete-pcc-data' }

  const currentProject = segment.parentId ? hierarchy.byId.get(segment.parentId) : undefined
  const currentGroup = currentProject?.parentId
    ? hierarchy.byId.get(currentProject.parentId)
    : undefined
  if (!currentProject || !currentGroup) return { ...placement, action: 'hold-no-parent-in-cdp' }

  const project = checkLevel(
    hierarchy,
    SegmentType.PROJECT,
    currentProject,
    placementTarget.project,
  )
  const group = checkLevel(
    hierarchy,
    SegmentType.PROJECT_GROUP,
    currentGroup,
    placementTarget.group,
  )
  const action = actionOf(project, group)
  if (action !== 'move-under-project') return { ...placement, action, project, group }

  const targetProject = hierarchy.byId.get(project.targetSegmentId ?? '')
  const targetGroupSegmentId =
    group.verdict === 'other-existing' ? group.targetSegmentId : currentGroup.id
  return {
    ...placement,
    action,
    project,
    group,
    targetProjectIsInTargetGroup: targetProject?.parentId === targetGroupSegmentId,
  }
}

export function checkHierarchyPlacements(
  hierarchy: CdpHierarchy,
  synced: SyncedPccProject[],
): HierarchyPlacement[] {
  return synced.map((project) => checkHierarchyPlacement(hierarchy, project))
}

export function countByAction(placements: HierarchyPlacement[]): Record<string, number> {
  const counts: Record<string, number> = {}
  for (const { action } of placements) {
    counts[action] = (counts[action] ?? 0) + 1
  }
  return counts
}
