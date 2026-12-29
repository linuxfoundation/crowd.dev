import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import { readSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

export function readParentNameCopiesMode(env: NodeJS.ProcessEnv = process.env): SyncStepMode {
  return readSyncStepMode(env.PCC_PARENT_NAME_COPIES_SYNC)
}

export interface StaleParentNameCopy {
  segmentId: string
  segmentName: string
  parentNameFrom: string | null
  parentNameTo: string
  grandparentNameFrom: string | null
  grandparentNameTo: string
}

// An empty copy stays empty: the hierarchy check skips it, and filling it would start new mismatches.
export async function loadStaleParentNameCopies(qx: QueryExecutor): Promise<StaleParentNameCopy[]> {
  return qx.select(
    `
    SELECT s.id                AS "segmentId",
           s.name              AS "segmentName",
           s."parentName"      AS "parentNameFrom",
           p.name              AS "parentNameTo",
           s."grandparentName" AS "grandparentNameFrom",
           g.name              AS "grandparentNameTo"
    FROM segments s
    JOIN segments p ON p.id = s."parentId"
    JOIN segments g ON g.id = s."grandparentId"
    WHERE s.type = 'subproject'
      AND s."tenantId" = $(tenantId)
      AND p."sourceId" IS NOT NULL
      AND (
        (NULLIF(s."parentName", '') IS NOT NULL AND s."parentName" <> p.name)
        OR (NULLIF(s."grandparentName", '') IS NOT NULL AND s."grandparentName" <> g.name)
      )
    ORDER BY s.id
    `,
    { tenantId: DEFAULT_TENANT_ID },
  )
}

export async function realignParentNameCopies(
  qx: QueryExecutor,
  segmentIds: string[],
): Promise<number> {
  if (segmentIds.length === 0) return 0
  return qx.result(
    `
    UPDATE segments s
    SET "parentName"      = CASE WHEN NULLIF(s."parentName", '') IS NOT NULL THEN p.name ELSE s."parentName" END,
        "grandparentName" = CASE WHEN NULLIF(s."grandparentName", '') IS NOT NULL THEN g.name ELSE s."grandparentName" END,
        "updatedAt"       = NOW()
    FROM segments p, segments g
    WHERE s.id = ANY($(segmentIds)::uuid[])
      AND s.type = 'subproject'
      AND p.id = s."parentId"
      AND g.id = s."grandparentId"
    `,
    { segmentIds },
  )
}
