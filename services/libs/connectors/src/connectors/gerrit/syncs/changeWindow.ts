import { ConnectorCodeError } from '../../../http/errors'
import type { SyncContext, SyncOutcome } from '../../../types'
import { listChangesInWindow } from '../changes'
import { parseGerritTimestamp } from '../channel'
import type { GerritDeps } from '../deps'
import type { GerritActivity } from '../mapper'
import type { GerritChangeInfo } from '../types'

const GERRIT_WATERMARK_OVERLAP_MS = 10 * 60 * 1000

export type GerritChangeMapper = (
  change: GerritChangeInfo,
  deps: GerritDeps,
) => Promise<GerritActivity[]>

export type GerritChangeWatermark = {
  updatedAfter: string
  startedAt?: string
  updatedBefore?: string
}

export async function runChangeWindowSync(
  ctx: SyncContext<GerritDeps>,
  mapChange: GerritChangeMapper,
): Promise<SyncOutcome> {
  const { updatedAfter, startedAt, updatedBefore } = readWatermark(ctx.watermark)
  const walkStartedAt = startedAt ?? new Date()
  let oldestRead = updatedBefore
  const pages = listChangesInWindow(ctx.deps, { updatedAfter, updatedBefore }, ctx.log)
  for await (const page of pages) {
    if (!ctx.hasRunBudget()) {
      return { complete: false }
    }
    const records: GerritActivity[] = []
    for (const change of page) {
      records.push(...(await mapChange(change, ctx.deps)))
    }
    await ctx.emit(records)
    oldestRead = oldestUpdated(page, oldestRead)
    await ctx.commitWatermark({
      updatedAfter: updatedAfter.toISOString(),
      startedAt: walkStartedAt.toISOString(),
      updatedBefore: oldestRead.toISOString(),
    } satisfies GerritChangeWatermark)
  }
  await ctx.commitWatermark({
    updatedAfter: new Date(walkStartedAt.getTime() - GERRIT_WATERMARK_OVERLAP_MS).toISOString(),
  } satisfies GerritChangeWatermark)
  return { complete: true }
}

function oldestUpdated(page: GerritChangeInfo[], oldestSoFar: Date | undefined): Date {
  let oldest = oldestSoFar
  for (const change of page) {
    const updated = new Date(parseGerritTimestamp(change.updated))
    if (!oldest || updated.getTime() < oldest.getTime()) {
      oldest = updated
    }
  }
  if (!oldest) {
    throw new ConnectorCodeError('gerrit change page is empty')
  }
  return oldest
}

function readWatermark(watermark: Record<string, unknown> | null): {
  updatedAfter: Date
  startedAt?: Date
  updatedBefore?: Date
} {
  const updatedAfter = readDate(watermark, 'updatedAfter')
  if (!updatedAfter) {
    throw new ConnectorCodeError(`gerrit unit has no updatedAfter watermark`)
  }
  return {
    updatedAfter,
    startedAt: readDate(watermark, 'startedAt'),
    updatedBefore: readDate(watermark, 'updatedBefore'),
  }
}

function readDate(watermark: Record<string, unknown> | null, key: string): Date | undefined {
  const raw = watermark?.[key]
  if (raw === undefined || raw === null) {
    return undefined
  }
  const date = typeof raw === 'string' ? new Date(raw) : null
  if (!date || Number.isNaN(date.getTime())) {
    throw new ConnectorCodeError(`gerrit unit watermark has an invalid ${key}: ${String(raw)}`)
  }
  return date
}
