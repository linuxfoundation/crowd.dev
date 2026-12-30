import { DEFAULT_TENANT_ID } from '@crowd/common'
import { recordOrganizationProjectMatchesForSegment } from '@crowd/data-access-layer/src/organizations'
import { insertSegments } from '@crowd/data-access-layer/src/segments'
import type { QueryExecutor } from '@crowd/database'

import { followGroupCollections } from './hierarchyCollections'
import type { GroupCollectionsSettings } from './hierarchyCollections'
import { RETIRED_SUFFIX } from './hierarchyPlan'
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

export function subprojectMovesToOtherGroupOfThisRun(
  changes: PlannedHierarchyChange[],
): SubprojectMove[] {
  return changes.filter(
    (change): change is SubprojectMove =>
      change.kind === 'move-subproject' && change.step === 'this-run' && change.changesGroup,
  )
}

export type ProjectMove = Extract<PlannedHierarchyChange, { kind: 'move-project' }>

export function projectMovesOfThisRun(changes: PlannedHierarchyChange[]): ProjectMove[] {
  return changes.filter(
    (change): change is ProjectMove => change.kind === 'move-project' && change.step === 'this-run',
  )
}

export type ParentRename = Extract<PlannedHierarchyChange, { kind: 'rename' }>

export function renamesOfThisRun(changes: PlannedHierarchyChange[]): ParentRename[] {
  return changes.filter(
    (change): change is ParentRename => change.kind === 'rename' && change.step === 'this-run',
  )
}

export type ProjectCreation = Extract<PlannedHierarchyChange, { kind: 'create-project' }>

export function projectCreationsOfThisRun(changes: PlannedHierarchyChange[]): ProjectCreation[] {
  return changes.filter(
    (change): change is ProjectCreation =>
      change.kind === 'create-project' && change.step === 'this-run',
  )
}

export type ProjectRetirement = Extract<PlannedHierarchyChange, { kind: 'retire-project' }>

export function projectRetirementsOfThisRun(
  changes: PlannedHierarchyChange[],
): ProjectRetirement[] {
  return changes.filter(
    (change): change is ProjectRetirement =>
      change.kind === 'retire-project' && change.step === 'this-run',
  )
}

function describeChange(change: PlannedHierarchyChange): string {
  if (change.kind === 'create-project') {
    return `Group ${change.group.segmentId} or the projects around PCC project ${change.pccProjectId}`
  }
  if (change.kind === 'rename' || change.kind === 'retire-project') {
    return `Segment ${change.segmentId}`
  }
  const destination = change.kind === 'move-project' ? change.toGroup : change.toProject
  return `Segment ${change.segmentId} or its destination ${destination.segmentId}`
}

export class HierarchyChangeNoLongerApplies extends Error {
  constructor(change: PlannedHierarchyChange) {
    super(`${describeChange(change)} changed since the plan was made`)
    this.name = 'HierarchyChangeNoLongerApplies'
  }
}

export async function createMissingProject(
  qx: QueryExecutor,
  creation: ProjectCreation,
): Promise<void> {
  await qx.tx(async (tx) => {
    const group: { id: string; name: string; slug: string } | null = await tx.selectOneOrNone(
      `
        SELECT g.id, g.name, g.slug
        FROM segments g
        WHERE g.id = $(groupId)
          AND g."tenantId" = $(tenantId)
          AND g.type = 'projectGroup'
          AND g."isLF"
          AND NOT EXISTS (
            SELECT 1
            FROM segments p
            WHERE p."tenantId" = $(tenantId)
              AND p.type = 'project'
              AND (
                p."sourceId" = $(pccProjectId)
                OR LOWER(TRIM(p.name)) = LOWER(TRIM($(name)))
                OR REGEXP_REPLACE(LOWER(p.slug), '^nonlf_', '') =
                   REGEXP_REPLACE(LOWER($(slug)), '^nonlf_', '')
              )
          )
        `,
      {
        groupId: creation.group.segmentId,
        pccProjectId: creation.pccProjectId,
        name: creation.projectName,
        slug: creation.projectSlug,
        tenantId: DEFAULT_TENANT_ID,
      },
    )
    if (!group) throw new HierarchyChangeNoLongerApplies(creation)

    const [project] = await insertSegments(
      tx,
      [
        {
          slug: creation.projectSlug,
          name: creation.projectName,
          sourceId: creation.pccProjectId,
          parentId: group.id,
          parentName: group.name,
          parentSlug: group.slug,
          isLF: true,
        },
      ],
      true,
      true,
    )
    await recordOrganizationProjectMatchesForSegment(tx, {
      id: project.id,
      name: creation.projectName,
    })
  })
}

export async function renameParent(qx: QueryExecutor, rename: ParentRename): Promise<void> {
  const params = {
    segmentId: rename.segmentId,
    segmentType: rename.segmentType,
    from: rename.from,
    to: rename.to,
    tenantId: DEFAULT_TENANT_ID,
  }

  await qx.tx(async (tx) => {
    const renamed = await tx.result(
      `
      UPDATE segments
      SET name = $(to),
          "updatedAt" = NOW()
      WHERE id = $(segmentId)
        AND "tenantId" = $(tenantId)
        AND type = $(segmentType)
        AND name = $(from)
        AND NOT EXISTS (
          SELECT 1
          FROM segments namesake
          WHERE namesake."tenantId" = $(tenantId)
            AND namesake.type = $(segmentType)
            AND namesake.name = $(to)
        )
        AND NOT EXISTS (
          SELECT 1
          FROM "insightsProjects" own
          JOIN "insightsProjects" namesake ON namesake.name = $(to)
           AND namesake."deletedAt" IS NULL
           AND namesake.id <> own.id
          WHERE own."segmentId" = $(segmentId)
            AND own."deletedAt" IS NULL
            AND own.name = $(from)
        )
      `,
      params,
    )
    if (renamed !== 1) throw new HierarchyChangeNoLongerApplies(rename)

    await tx.result(
      `
      UPDATE "insightsProjects" ip
      SET name = $(to),
          "updatedAt" = NOW()
      WHERE ip."segmentId" = $(segmentId)
        AND ip."deletedAt" IS NULL
        AND ip.name = $(from)
      `,
      params,
    )

    await tx.result(
      `
      UPDATE segments
      SET "parentName" = $(to),
          "updatedAt" = NOW()
      WHERE "parentId" = $(segmentId)
        AND "tenantId" = $(tenantId)
        AND NULLIF("parentName", '') IS NOT NULL
      `,
      params,
    )
    await tx.result(
      `
      UPDATE segments
      SET "grandparentName" = $(to),
          "updatedAt" = NOW()
      WHERE "grandparentId" = $(segmentId)
        AND "tenantId" = $(tenantId)
        AND NULLIF("grandparentName", '') IS NOT NULL
      `,
      params,
    )
  })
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

export async function moveSubprojectToOtherGroup(
  qx: QueryExecutor,
  move: SubprojectMove,
  collections: GroupCollectionsSettings | null = null,
): Promise<void> {
  await qx.tx(async (tx) => {
    const fromProject: { groupId: string | null } | null = await tx.selectOneOrNone(
      `SELECT "parentId" AS "groupId" FROM segments WHERE id = $(fromProjectId)`,
      { fromProjectId: move.fromProject.segmentId },
    )
    const moved = await tx.result(
      `
    UPDATE segments s
    SET "parentId"        = p.id,
        "parentName"      = p.name,
        "parentSlug"      = p.slug,
        "grandparentId"   = g.id,
        "grandparentName" = g.name,
        "grandparentSlug" = g.slug,
        "updatedAt"       = NOW()
    FROM segments p
    JOIN segments g ON g.id = p."parentId"
    WHERE s.id = $(segmentId)
      AND s."tenantId" = $(tenantId)
      AND s.type = 'subproject'
      AND s."parentId" = $(fromProjectId)
      AND p.id = $(toProjectId)
      AND p.type = 'project'
      AND g.id = $(toGroupId)
      AND g.type = 'projectGroup'
      AND g."isLF" = s."isLF"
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
        toGroupId: move.toGroup.segmentId,
        tenantId: DEFAULT_TENANT_ID,
      },
    )
    if (moved !== 1) throw new HierarchyChangeNoLongerApplies(move)

    if (collections) {
      await followGroupCollections(
        tx,
        {
          segmentId: move.segmentId,
          fromGroupId: fromProject?.groupId ?? null,
          toGroupId: move.toGroup.segmentId,
        },
        collections,
      )
    }
  })
}

export async function moveProjectToGroup(
  qx: QueryExecutor,
  move: ProjectMove,
  collections: GroupCollectionsSettings | null = null,
): Promise<void> {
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

    if (collections) await followGroupCollections(tx, params, collections)
  })
}

// Segments have no soft delete: an emptied project keeps its row, renamed, and frees its PCC id.
export async function retireEmptiedProject(
  qx: QueryExecutor,
  retirement: ProjectRetirement,
): Promise<void> {
  const retired = await qx.result(
    `
    UPDATE segments s
    SET name = s.name || $(suffix),
        slug = s.slug || $(suffix),
        "sourceId" = NULL,
        "updatedAt" = NOW()
    WHERE s.id = $(segmentId)
      AND s."tenantId" = $(tenantId)
      AND s.type = 'project'
      AND s."sourceId" = $(pccProjectId)
      AND EXISTS (
        SELECT 1
        FROM segments placed
        WHERE placed."tenantId" = $(tenantId)
          AND placed.type = 'subproject'
          AND placed."sourceId" = $(pccProjectId)
      )
      AND NOT EXISTS (SELECT 1 FROM segments child WHERE child."parentId" = s.id)
      AND NOT EXISTS (
        SELECT 1
        FROM segments namesake
        WHERE namesake."tenantId" = $(tenantId)
          AND namesake.type = 'project'
          AND namesake."parentSlug" IS NOT DISTINCT FROM s."parentSlug"
          AND namesake.slug = s.slug || $(suffix)
      )
      AND NOT EXISTS (
        SELECT 1
        FROM "insightsProjects" ip
        WHERE ip."segmentId" = s.id
          AND ip."deletedAt" IS NULL
      )
      AND NOT EXISTS (
        SELECT 1
        FROM integrations i
        WHERE i."segmentId" = s.id
          AND i."deletedAt" IS NULL
      )
    `,
    {
      segmentId: retirement.segmentId,
      pccProjectId: retirement.pccProjectId,
      suffix: RETIRED_SUFFIX,
      tenantId: DEFAULT_TENANT_ID,
    },
  )
  if (retired !== 1) throw new HierarchyChangeNoLongerApplies(retirement)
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
