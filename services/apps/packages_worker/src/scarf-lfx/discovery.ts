import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { getServiceChildLogger } from '@crowd/logging'

import { insertDiscoveredRuns, listKnownRuns, runId, supersedeOlderPendingRuns } from './ledger'
import { ObjectStore, toS3Uri } from './s3'
import { TABLE_TARGETS } from './tables'
import {
  DiscoveredRun,
  LFX_TABLES,
  LfxTable,
  RunLocation,
  S3Location,
  successMarkerSchema,
} from './types'

const log = getServiceChildLogger('scarf-lfx-discovery')

const SUCCESS_KEY_RE = /^aggregation=([a-z_]+)\/date=(\d{4}-\d{2}-\d{2})\/run=([^/]+)\/_SUCCESS$/

export interface DiscoveryResult {
  found: number
  inserted: number
  superseded: number
  invalid: number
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

// fromDay null lists every day.
export async function listRunsWithSuccess(
  store: ObjectStore,
  location: S3Location,
  fromDay: string | null,
): Promise<RunLocation[]> {
  const runs: RunLocation[] = []
  for (const table of LFX_TABLES) {
    const tablePrefix = joinKey(location.prefix, `aggregation=${table}/date=`)
    const startAfter = fromDay === null ? undefined : `${tablePrefix}${fromDay}`
    for await (const key of store.listKeys(location.bucket, tablePrefix, startAfter)) {
      if (!key.endsWith('/_SUCCESS')) continue
      const run = parseSuccessKey(location.prefix, key)
      if (run) runs.push(run)
    }
  }
  return runs
}

export async function discoverRuns(
  qx: QueryExecutor,
  store: ObjectStore,
  location: S3Location,
  fromDay: string | null,
): Promise<DiscoveryResult> {
  const locations = await listRunsWithSuccess(store, location, fromDay)
  const known = await listKnownRuns(qx, fromDay)

  const runs: DiscoveredRun[] = []
  let invalid = 0
  for (const run of locations) {
    if (known.has(runId(run))) continue
    try {
      const body = await store.getText(location.bucket, run.successKey)
      runs.push(parseSuccessMarker(location, run, body))
    } catch (err) {
      invalid++
      log.warn({ err, key: run.successKey }, 'Skipping run with an unreadable _SUCCESS marker')
    }
  }

  const days = [...new Set(runs.map((r) => r.day))]
  const inserted = await insertDiscoveredRuns(qx, runs)
  const superseded = await supersedeOlderPendingRuns(qx, days)

  return { found: locations.length, inserted, superseded, invalid }
}
