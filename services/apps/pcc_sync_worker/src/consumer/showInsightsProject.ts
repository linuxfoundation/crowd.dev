import type { QueryExecutor } from '@crowd/database'

export async function showInsightsProjectOfSegment(
  qx: QueryExecutor,
  segmentId: string,
): Promise<boolean> {
  const shown = await qx.result(
    `
    UPDATE "insightsProjects"
    SET enabled = TRUE,
        "updatedAt" = NOW()
    WHERE "segmentId" = $(segmentId)
      AND "deletedAt" IS NULL
      AND NOT enabled
    `,
    { segmentId },
  )
  return shown > 0
}
