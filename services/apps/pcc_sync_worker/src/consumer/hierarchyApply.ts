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

export type ProjectMove = Extract<PlannedHierarchyChange, { kind: 'move-project' }>

export function projectMovesOfThisRun(changes: PlannedHierarchyChange[]): ProjectMove[] {
  return changes.filter(
    (change): change is ProjectMove => change.kind === 'move-project' && change.step === 'this-run',
  )
}

export class HierarchyChangeNoLongerApplies extends Error {
  constructor(move: SubprojectMove | ProjectMove) {
    const destination = move.kind === 'move-project' ? move.toGroup : move.toProject
    super(
      `Segment ${move.segmentId} or its destination ${destination.segmentId} changed since the plan was made`,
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

export async function moveProjectToGroup(qx: QueryExecutor, move: ProjectMove): Promise<void> {
  const params = {
    segmentId: move.segmentId,
    fromGroupId: move.fromGroup?.segmentId ?? null,
    toGroupId: move.toGroup.segmentId,
    tenantId: DEFAULT_TENANT_ID,
  }

  await qx.tx(async (tx) => {
    const moved = await tx.result(
      `
      UPDATE segments s
      SET "parentId"   = g.id,
          "parentName" = g.name,
          "parentSlug" = g.slug,
          "updatedAt"  = NOW()
      FROM segments g
      WHERE s.id = $(segmentId)
        AND s."tenantId" = $(tenantId)
        AND s.type = 'project'
        AND s."parentId" IS NOT DISTINCT FROM $(fromGroupId)
        AND g.id = $(toGroupId)
        AND g.type = 'projectGroup'
        AND g."isLF" = s."isLF"
        AND NOT EXISTS (
          SELECT 1
          FROM segments sibling
          WHERE sibling."parentId" = g.id
            AND sibling.slug = s.slug
        )
      `,
      params,
    )
    if (moved !== 1) throw new HierarchyChangeNoLongerApplies(move)

    await tx.result(
      `
      UPDATE segments s
      SET "grandparentId"   = g.id,
          "grandparentName" = g.name,
          "grandparentSlug" = g.slug,
          "updatedAt"       = NOW()
      FROM segments g
      WHERE s."parentId" = $(segmentId)
        AND s."tenantId" = $(tenantId)
        AND s.type = 'subproject'
        AND g.id = $(toGroupId)
      `,
      params,
    )
  })
}

export interface AppliedHierarchyMoves<Move> {
  moved: Move[]
  failed: { move: Move; error: string }[]
}

export async function applyHierarchyMoves<Move>(
  moves: Move[],
  applyMove: (move: Move) => Promise<void>,
): Promise<AppliedHierarchyMoves<Move>> {
  const applied: AppliedHierarchyMoves<Move> = { moved: [], failed: [] }
  for (const move of moves) {
    try {
      await applyMove(move)
      applied.moved.push(move)
    } catch (err) {
      applied.failed.push({ move, error: err instanceof Error ? err.message : String(err) })
    }
  }
  return applied
}
