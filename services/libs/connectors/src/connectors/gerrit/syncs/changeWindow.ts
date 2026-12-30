import { ConnectorCodeError } from '../../../http/errors'
import type { SyncContext, SyncOutcome } from '../../../types'
import { listChangesUpdatedAfter } from '../changes'
import type { GerritDeps } from '../deps'
import type { GerritActivity } from '../mapper'
import type { GerritChangeInfo } from '../types'

const GERRIT_WATERMARK_OVERLAP_MS = 10 * 60 * 1000

export type GerritChangeMapper = (
  change: GerritChangeInfo,
  deps: GerritDeps,
) => Promise<GerritActivity[]>

export async function runChangeWindowSync(
  ctx: SyncContext<GerritDeps>,
  mapChange: GerritChangeMapper,
): Promise<SyncOutcome> {
  const updatedAfter = readUpdatedAfter(ctx.watermark)
  const startedAt = new Date()
  for await (const page of listChangesUpdatedAfter(ctx.deps, updatedAfter, ctx.log)) {
    if (!ctx.hasRunBudget()) {
      return { complete: false }
    }
    const records: GerritActivity[] = []
    for (const change of page) {
      records.push(...(await mapChange(change, ctx.deps)))
    }
    await ctx.emit(records)
  }
  await ctx.commitWatermark({
    updatedAfter: new Date(startedAt.getTime() - GERRIT_WATERMARK_OVERLAP_MS).toISOString(),
  })
  return { complete: true }
}

function readUpdatedAfter(watermark: Record<string, unknown> | null): Date {
  const raw = watermark?.updatedAfter
  const updatedAfter = typeof raw === 'string' ? new Date(raw) : null
  if (!updatedAfter || Number.isNaN(updatedAfter.getTime())) {
    throw new ConnectorCodeError(`gerrit unit has no valid updatedAfter watermark: ${raw}`)
  }
  return updatedAfter
}
