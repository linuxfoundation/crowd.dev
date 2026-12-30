import { ConnectorCodeError } from '../../../http/errors'
import type { SyncContext, SyncOutcome } from '../../../types'
import { type GerritChangeCursor, listChangesInWindow } from '../changes'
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
  second?: string
  readInSecond?: number[]
}

export async function runChangeWindowSync(
  ctx: SyncContext<GerritDeps>,
  mapChange: GerritChangeMapper,
): Promise<SyncOutcome> {
  const { updatedAfter, startedAt, cursor } = readWatermark(ctx.watermark)
  const walkStartedAt = startedAt ?? new Date()
  const commitCursor = (walked: GerritChangeCursor) =>
    ctx.commitWatermark({
      updatedAfter: updatedAfter.toISOString(),
      startedAt: walkStartedAt.toISOString(),
      second: walked.second.toISOString(),
      readInSecond: [...walked.readInSecond],
    } satisfies GerritChangeWatermark)

  for await (const page of listChangesInWindow(ctx.deps, { updatedAfter, cursor }, ctx.log)) {
    const records: GerritActivity[] = []
    let mapped: GerritChangeCursor | undefined
    for (const walked of page) {
      if (!ctx.hasRunBudget()) {
        if (mapped) {
          await ctx.emit(records)
          await commitCursor(mapped)
        }
        return finish(ctx, { complete: false })
      }
      records.push(...(await mapChange(walked.change, ctx.deps)))
      mapped = walked.cursor
    }
    await ctx.emit(records)
    await commitCursor(page[page.length - 1].cursor)
  }
  await ctx.commitWatermark({
    updatedAfter: new Date(walkStartedAt.getTime() - GERRIT_WATERMARK_OVERLAP_MS).toISOString(),
  } satisfies GerritChangeWatermark)
  return finish(ctx, { complete: true })
}

// sync_run_summary counts only ctx.http requests, and gerrit requests go through deps.http.
function finish(ctx: SyncContext<GerritDeps>, outcome: SyncOutcome): SyncOutcome {
  ctx.log.info({ requests: ctx.deps.http.requestCount() }, 'gerrit change walk requests')
  return outcome
}

function readWatermark(watermark: Record<string, unknown> | null): {
  updatedAfter: Date
  startedAt?: Date
  cursor?: GerritChangeCursor
} {
  const updatedAfter = readDate(watermark, 'updatedAfter')
  if (!updatedAfter) {
    throw new ConnectorCodeError(`gerrit unit has no updatedAfter watermark`)
  }
  return {
    updatedAfter,
    startedAt: readDate(watermark, 'startedAt'),
    cursor: readCursor(watermark),
  }
}

function readCursor(watermark: Record<string, unknown> | null): GerritChangeCursor | undefined {
  const second = readDate(watermark, 'second')
  const readInSecond = watermark?.readInSecond ?? undefined
  if (!second && readInSecond === undefined) {
    return undefined
  }
  if (!second || !isChangeNumberList(readInSecond)) {
    throw new ConnectorCodeError(
      `gerrit unit watermark has an invalid cursor: second ${String(watermark?.second)}, ` +
        `readInSecond ${JSON.stringify(readInSecond)}`,
    )
  }
  return { second, readInSecond }
}

function isChangeNumberList(value: unknown): value is number[] {
  return Array.isArray(value) && value.every((number) => Number.isInteger(number))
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
