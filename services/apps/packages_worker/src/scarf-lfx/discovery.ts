import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { getServiceChildLogger } from '@crowd/logging'

import {
  insertDiscoveredRuns,
  listKnownRuns,
  listRunsToImport,
  runId,
  supersedeOlderPendingRuns,
} from './ledger'
import { ObjectStore, toS3Uri } from './s3'
import { TABLE_TARGETS } from './tables'
import {
  DiscoveredRun,
  LFX_TABLES,
  LfxTable,
  RunKey,
  RunLocation,
  S3Location,
  successMarkerSchema,
} from './types'

const log = getServiceChildLogger('scarf-lfx-discovery')

const SUCCESS_KEY_RE = /^aggregation=([a-z_]+)\/date=(\d{4}-\d{2}-\d{2})\/run=([^/]+)\/_SUCCESS$/

export const DISCOVERY_BATCH_MARKERS = 100

// Below the 5-minute schedule interval, so a pass ends before the next one is due instead of
// making the schedule skip it.
export const DISCOVERY_READ_BUDGET_MS = 4 * 60 * 1000

export interface DiscoveryOptions {
  batchMarkers?: number
  readBudgetMs?: number
  now?: () => number
}

export interface DiscoveryResult {
  found: number
  inserted: number
  superseded: number
  invalid: number
  unread: string[]
}

export function tableDay(run: { table: LfxTable; day: string }): string {
  return `${run.table} ${run.day}`
}

function joinKey(prefix: string, rest: string): string {
  return prefix ? `${prefix}/${rest}` : rest
}

export function parseSuccessKey(prefix: string, key: string): RunLocation | null {
  const base = prefix ? `${prefix}/` : ''
  if (!key.startsWith(base)) return null
  const match = SUCCESS_KEY_RE.exec(key.slice(base.length))
  if (!match) return null
  const [, table, day, exportId] = match
  if (!(LFX_TABLES as readonly string[]).includes(table)) return null
  return { table: table as LfxTable, day, exportId, successKey: key }
}

export function parseSuccessMarker(
  location: S3Location,
  run: RunLocation,
  body: string,
): DiscoveredRun {
  const marker = successMarkerSchema.parse(JSON.parse(body))
  if (marker.table !== run.table || marker.date !== run.day || marker.export_id !== run.exportId) {
    throw new Error(
      `_SUCCESS does not match its path (table=${marker.table} date=${marker.date} ` +
        `export_id=${marker.export_id})`,
    )
  }
  if (marker.file.includes('/') || marker.file.includes('..')) {
    throw new Error(`_SUCCESS file must be a name inside the run prefix, got ${marker.file}`)
  }
  if (Number.isNaN(Date.parse(marker.created_at))) {
    throw new Error(`_SUCCESS created_at is not a timestamp: ${marker.created_at}`)
  }
  const { hasPackages, hasDownloadsCount } = TABLE_TARGETS[run.table]
  if (hasPackages && marker.packages === null) {
    throw new Error(`_SUCCESS of ${run.table} has no packages count`)
  }
  if (hasDownloadsCount && marker.downloads_count === null) {
    throw new Error(`_SUCCESS of ${run.table} has no downloads_count`)
  }
  const runPrefix = run.successKey.slice(0, -'_SUCCESS'.length)
  return {
    day: run.day,
    table: run.table,
    exportId: run.exportId,
    dataUri: toS3Uri(location.bucket, `${runPrefix}${marker.file}`),
    successUri: toS3Uri(location.bucket, run.successKey),
    rows: marker.rows,
    downloadsCount: marker.downloads_count,
    packages: marker.packages,
    format: marker.format,
    source: marker.source ?? null,
    job: marker.job ?? null,
    exportDurationMs: marker.duration_ms ?? null,
    exportedAt: marker.created_at,
  }
}

export async function listRunsWithSuccess(
  store: ObjectStore,
  location: S3Location,
): Promise<RunLocation[]> {
  const runs: RunLocation[] = []
  for (const table of LFX_TABLES) {
    const tablePrefix = joinKey(location.prefix, `aggregation=${table}/date=`)
    for await (const key of store.listKeys(location.bucket, tablePrefix)) {
      if (!key.endsWith('/_SUCCESS')) continue
      const run = parseSuccessKey(location.prefix, key)
      if (run) runs.push(run)
    }
  }
  return runs
}

function compareNewestDayFirst(a: RunLocation, b: RunLocation): number {
  if (a.day !== b.day) return a.day < b.day ? 1 : -1
  return LFX_TABLES.indexOf(a.table) - LFX_TABLES.indexOf(b.table)
}

// A batch never splits the runs of one table and day, so an older run is never queued while a
// newer run of its day is still unread.
export function planBatches(runs: RunLocation[], batchMarkers: number): RunLocation[][] {
  const groups = new Map<string, RunLocation[]>()
  for (const run of [...runs].sort(compareNewestDayFirst)) {
    const key = `${run.table}/${run.day}`
    const group = groups.get(key)
    if (group) group.push(run)
    else groups.set(key, [run])
  }
  const batches: RunLocation[][] = []
  let batch: RunLocation[] = []
  for (const group of groups.values()) {
    batch.push(...group)
    if (batch.length >= batchMarkers) {
      batches.push(batch)
      batch = []
    }
  }
  if (batch.length > 0) batches.push(batch)
  return batches
}

async function readMarkers(
  store: ObjectStore,
  location: S3Location,
  batch: RunLocation[],
): Promise<{ runs: DiscoveredRun[]; invalid: number; unread: RunLocation[] }> {
  const runs: DiscoveredRun[] = []
  const unread: RunLocation[] = []
  let invalid = 0
  for (const run of batch) {
    let body: string
    try {
      body = await store.getText(location.bucket, run.successKey)
    } catch (err) {
      unread.push(run)
      log.warn({ err, key: run.successKey }, 'Could not read a _SUCCESS marker, retrying next pass')
      continue
    }
    try {
      runs.push(parseSuccessMarker(location, run, body))
    } catch (err) {
      invalid++
      log.warn({ err, key: run.successKey }, 'Skipping run with an unreadable _SUCCESS marker')
    }
  }
  return { runs, invalid, unread }
}

async function saveBatch(
  qx: QueryExecutor,
  runs: DiscoveredRun[],
): Promise<{ inserted: number; superseded: number }> {
  const days = [...new Set(runs.map((r) => r.day))]
  return qx.tx(async (tx) => ({
    inserted: await insertDiscoveredRuns(tx, runs),
    superseded: await supersedeOlderPendingRuns(tx, days),
  }))
}

export async function discoverRuns(
  qx: QueryExecutor,
  store: ObjectStore,
  location: S3Location,
  options: DiscoveryOptions = {},
): Promise<DiscoveryResult> {
  const {
    batchMarkers = DISCOVERY_BATCH_MARKERS,
    readBudgetMs = DISCOVERY_READ_BUDGET_MS,
    now = Date.now,
  } = options
  const startedAt = now()
  const locations = await listRunsWithSuccess(store, location)
  const known = await listKnownRuns(qx)
  const batches = planBatches(
    locations.filter((run) => !known.has(runId(run))),
    batchMarkers,
  )

  const result: DiscoveryResult = {
    found: locations.length,
    inserted: 0,
    superseded: 0,
    invalid: 0,
    unread: [],
  }
  const unread: RunLocation[] = []
  for (const [i, batch] of batches.entries()) {
    if (now() - startedAt >= readBudgetMs) {
      unread.push(...batches.slice(i).flat())
      break
    }
    const read = await readMarkers(store, location, batch)
    const saved = await saveBatch(qx, read.runs)
    result.inserted += saved.inserted
    result.superseded += saved.superseded
    result.invalid += read.invalid
    unread.push(...read.unread)
  }
  result.unread = [...new Set(unread.map(tableDay))]
  return result
}

// A table and day with an unread run waits for the pass that reads it, so an older pending run never
// imports before the newer one. It keeps its slot, as it may still be importing.
export async function listRunsReadyToImport(
  qx: QueryExecutor,
  unread: string[],
  limit: number,
): Promise<RunKey[]> {
  const waiting = new Set(unread)
  const runs = await listRunsToImport(qx, limit)
  return runs.filter((run) => !waiting.has(tableDay(run)))
}
