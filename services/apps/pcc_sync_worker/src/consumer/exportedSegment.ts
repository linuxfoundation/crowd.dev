import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

export interface SegmentRow {
  id: string
  name: string
  slug: string | null
  status: string | null
  parentName: string | null
  grandparentName: string | null
}

export interface ExportedSegmentLookup {
  segment: SegmentRow | null
  stale: boolean
  cdpSourceId: string | null
}

export async function findSegmentOfExport(
  qx: QueryExecutor,
  segmentId: string,
  pccProjectId: string,
): Promise<ExportedSegmentLookup> {
  const row: (SegmentRow & { sourceId: string | null }) | null = await qx.selectOneOrNone(
    `SELECT id, name, slug, status, "parentName", "grandparentName", "sourceId"
     FROM segments
     WHERE id = $(segmentId) AND "tenantId" = $(tenantId)`,
    { segmentId, tenantId: DEFAULT_TENANT_ID },
  )
  if (!row) return { segment: null, stale: false, cdpSourceId: null }

  const { sourceId, ...segment } = row
  if (sourceId !== pccProjectId) return { segment: null, stale: true, cdpSourceId: sourceId }
  return { segment, stale: false, cdpSourceId: sourceId }
}
