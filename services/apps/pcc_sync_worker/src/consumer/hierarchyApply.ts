import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import type { PlannedHierarchyChange } from './hierarchyPlan'

export type SubprojectMove = Extract<PlannedHierarchyChange, { kind: 'move-subproject' }>

export function subprojectMovesInGroupOfThisRun(
  changes: PlannedHierarchyChange[],
): SubprojectMove[] {
  return changes.filter(
    (change): change is SubprojectMove =>
      change.kind === 'move-subproject' && change.step === 'this-run' && !change.changesGroup,
  )
}

export class HierarchyChangeNoLongerApplies extends Error {
  constructor(move: SubprojectMove) {
    super(
      `Sub-project ${move.segmentId} or project ${move.toProject.segmentId} changed since the plan was made`,
    )
    this.name = 'HierarchyChangeNoLongerApplies'
  }
}

export async function moveSubprojectInGroup(
  qx: QueryExecutor,
  move: SubprojectMove,
): Promise<void> {
  const moved = await qx.result(
    `
    UPDATE segments s
    SET "parentId"   = p.id,
        "parentName" = p.name,
        "parentSlug" = p.slug,
        "updatedAt"  = NOW()
    FROM segments p
    JOIN segments current_project ON current_project."parentId" = p."parentId"
    WHERE s.id = $(segmentId)
      AND s."tenantId" = $(tenantId)
      AND s.type = 'subproject'
      AND s."parentId" = $(fromProjectId)
      AND current_project.id = $(fromProjectId)
      AND p.id = $(toProjectId)
      AND p.type = 'project'
      AND NOT EXISTS (
        SELECT 1
        FROM segments sibling
        WHERE sibling."parentId" = p.id
          AND sibling.slug = s.slug
      )
    `,
    {
      segmentId: move.segmentId,
      fromProjectId: move.fromProject.segmentId,
      toProjectId: move.toProject.segmentId,
      tenantId: DEFAULT_TENANT_ID,
    },
  )
  if (moved !== 1) throw new HierarchyChangeNoLongerApplies(move)
}

export interface AppliedHierarchyChanges {
  moved: SubprojectMove[]
  failed: { move: SubprojectMove; error: string }[]
}

export async function applySubprojectMoves(
  moves: SubprojectMove[],
  moveSubproject: (move: SubprojectMove) => Promise<void>,
): Promise<AppliedHierarchyChanges> {
  const applied: AppliedHierarchyChanges = { moved: [], failed: [] }
  for (const move of moves) {
    try {
      await moveSubproject(move)
      applied.moved.push(move)
    } catch (err) {
      applied.failed.push({ move, error: err instanceof Error ? err.message : String(err) })
    }
  }
  return applied
}
