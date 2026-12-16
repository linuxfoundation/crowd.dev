import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { TinybirdClient, TinybirdJobStatus } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'

import { LostClaimError, VerificationError } from './errors'
import {
  listUnfinishedJobs,
  markImporting,
  markJobEnded,
  ownsClaim,
  recordTinybirdJob,
  withImportLock,
} from './ledger'
import { countPackages } from './purls'
import { ObjectStore, ParquetInfo, parseS3Uri } from './s3'
import {
  TABLE_TARGETS,
  cascadeSql,
  replaceCondition,
  requiredColumns,
  verificationSql,
} from './tables'
import { ImportedJob, LedgerRun, S3Location } from './types'

const log = getServiceChildLogger('scarf-lfx-importer')

export type TinybirdApi = Pick<
  TinybirdClient,
  'getJob' | 'importDatasourceFromUrl' | 'waitForJobCompletion'
>

export type TinybirdQueryApi = Pick<TinybirdClient, 'executeSql'>

export interface ImportDeps {
  qx: QueryExecutor
  store: ObjectStore
  tinybird: TinybirdApi
  // Has a timeout of its own: a count over a whole day can take longer than an API request.
  tinybirdQueries: TinybirdQueryApi
  presignTtlSec: number
  jobTimeoutSec: number
  jobPollMs: number
}

interface CountRow {
  rows: number | string
  downloadsCount: number | string | null
  purls: number | string | null
}

function expectEqual(
  what: string,
  actual: number | null,
  expected: number | null,
  source = 'Tinybird',
): void {
  if (expected === null) return
  if (actual !== expected) {
    throw new VerificationError(`${what}: ${source} has ${actual}, _SUCCESS says ${expected}`)
  }
}

function toNumber(value: number | string | null | undefined): number | null {
  return value === null || value === undefined ? null : Number(value)
}

// Without client retries, so both queries fit in the finish activity; the activity retries instead.
async function querySingleRow(tinybird: TinybirdQueryApi, sql: string): Promise<CountRow> {
  const result = await tinybird.executeSql<{ data: CountRow[] }>(sql, undefined, false)
  const row = result?.data?.[0]
  if (!row) throw new Error(`Tinybird returned no rows for: ${sql}`)
  return row
}

async function hasNulls(
  store: ObjectStore,
  { bucket, prefix: key }: S3Location,
  column: string,
): Promise<boolean> {
  for await (const columns of store.readParquetColumns(bucket, key, [column])) {
    if (columns[column].includes(null)) return true
  }
  return false
}

// Tinybird quarantines rows with a null in these columns, and only after it replaced the day.
async function checkRequiredColumns(
  store: ObjectStore,
  run: LedgerRun,
  nullCounts: ParquetInfo['nullCounts'],
): Promise<void> {
  const file = parseS3Uri(run.dataUri)
  for (const column of requiredColumns(run.table)) {
    const nulls = nullCounts[column] ?? (await hasNulls(store, file, column))
    if (nulls) throw new VerificationError(`Parquet column ${column} has empty values`)
  }
}

const MS_PER_DAY = 86_400_000

// Parquet DATE values come back as days since 1970-01-01.
function dayOf(value: unknown): string {
  if (typeof value === 'number' || typeof value === 'bigint') {
    const date = new Date(Number(value) * MS_PER_DAY)
    return Number.isNaN(date.getTime()) ? String(value) : date.toISOString().slice(0, 10)
  }
  if (value instanceof Date) return value.toISOString().slice(0, 10)
  return String(value).slice(0, 10)
}

// The replace condition keeps only rows of run.day, so rows of another day would be dropped.
async function checkDay(store: ObjectStore, run: LedgerRun): Promise<void> {
  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  for await (const columns of store.readParquetColumns(bucket, key, ['date'])) {
    const other = columns.date.find((value) => value !== null && dayOf(value) !== run.day)
    if (other !== undefined) {
      throw new VerificationError(`Parquet file has rows of ${dayOf(other)}, not of ${run.day}`)
    }
  }
}

// Runs before the replace, so a file that fails here never touches the loaded day.
export async function precheckParquet(store: ObjectStore, run: LedgerRun): Promise<void> {
  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  const parquet = await store.inspectParquet(bucket, key)
  const missing = TABLE_TARGETS[run.table].columns.filter((c) => !parquet.columns.includes(c))
  if (missing.length > 0) {
    throw new VerificationError(`Parquet file is missing columns: ${missing.join(', ')}`)
  }
  expectEqual('Parquet row count', parquet.rows, run.rows, 'the file')
  await checkRequiredColumns(store, run, parquet.nullCounts)
  if (TABLE_TARGETS[run.table].mode === 'replace') await checkDay(store, run)

  if (!TABLE_TARGETS[run.table].hasPackages) return
  const counts = await countPackages(store, run)
  expectEqual('Parquet distinct purls', counts.purls, run.packages, 'the file')
  expectEqual('Parquet downloadsCount', counts.downloadsCount, run.downloadsCount, 'the file')
}

export async function verifyImport(
  deps: ImportDeps,
  run: LedgerRun,
  job: ImportedJob,
): Promise<{ importedRows: number | null; importedDownloadsCount: number | null }> {
  if (job.quarantineRows > 0 || job.invalidLines > 0) {
    throw new VerificationError(
      `Tinybird quarantined ${job.quarantineRows} rows and rejected ${job.invalidLines} lines`,
    )
  }

  // An import job's statistics.row_count counts the whole datasource, not the appended rows.
  if (TABLE_TARGETS[run.table].mode === 'append') {
    return { importedRows: null, importedDownloadsCount: null }
  }

  const target = TABLE_TARGETS[run.table]
  const counts = await querySingleRow(deps.tinybirdQueries, verificationSql(run.table, run.day))
  const importedRows = Number(counts.rows)
  const importedDownloadsCount = toNumber(counts.downloadsCount)

  expectEqual(`${target.datasource} rows`, importedRows, run.rows)
  if (target.hasPackages) {
    expectEqual(`${target.datasource} distinct purls`, toNumber(counts.purls), run.packages)
  }
  if (target.hasDownloadsCount) {
    expectEqual(`${target.datasource} downloadsCount`, importedDownloadsCount, run.downloadsCount)
  }

  const cascade = cascadeSql(run.table, run.day)
  if (cascade && target.cascadeDatasource) {
    const uniques = await querySingleRow(deps.tinybirdQueries, cascade)
    expectEqual(`${target.cascadeDatasource} distinct purls`, toNumber(uniques.purls), run.packages)
  }

  return { importedRows, importedDownloadsCount }
}

const FINAL_JOB_STATUSES: TinybirdJobStatus[] = ['done', 'error', 'cancelled']

// A job of an earlier attempt can outlive it. If it ended after the new import, it would replace
// the day with its own file, so the new import starts only once every earlier job has ended. The
// list is read again on every poll, so a job another attempt started meanwhile is waited for too.
export async function waitForEarlierJobs(
  deps: ImportDeps,
  run: LedgerRun,
  shouldStop: () => boolean,
  deadline = Date.now() + deps.jobTimeoutSec * 1000,
): Promise<void> {
  for (;;) {
    const running: string[] = []
    for (const jobId of await listUnfinishedJobs(deps.qx, run)) {
      if (shouldStop()) throw new Error(`Stopped waiting for earlier job ${jobId}`)
      const job = await deps.tinybird.getJob(jobId)
      if (!job || FINAL_JOB_STATUSES.includes(job.status)) {
        await markJobEnded(deps.qx, jobId)
      } else {
        running.push(jobId)
      }
    }
    if (running.length === 0) return
    if (Date.now() >= deadline) {
      throw new Error(`Earlier Tinybird job ${running[0]} is still running`)
    }
    await new Promise((resolve) => setTimeout(resolve, deps.jobPollMs))
  }
}

// Returns null when a job of the day started since the last wait. Under the lock no other attempt
// can start a job, so the import starts only when none is running and its job row commits with it.
async function startImportIfIdle(
  deps: ImportDeps,
  run: LedgerRun,
): Promise<{ jobId: string; owned: boolean } | null> {
  const target = TABLE_TARGETS[run.table]
  return withImportLock(deps.qx, run, async (tx) => {
    if (!(await ownsClaim(tx, run))) throw new LostClaimError(run)
    if ((await listUnfinishedJobs(tx, run)).length > 0) return null

    const { bucket, prefix: key } = parseS3Uri(run.dataUri)
    const url = await deps.store.presignGet(bucket, key, deps.presignTtlSec)
    // Without client retries, so every request to Tinybird goes through waitForStart.
    const response = await deps.tinybird.importDatasourceFromUrl(
      target.importDatasource,
      url,
      {
        mode: target.mode,
        format: 'parquet',
        replaceCondition: replaceCondition(run.table, run.day),
      },
      false,
    )
    const jobId = response.job_id ?? response.id
    // The job row commits even when the claim was lost, so a later import waits for this job.
    return { jobId, owned: await recordTinybirdJob(tx, run, jobId) }
  })
}

// Starts the Tinybird import and waits for its job. waitForStart paces the import requests;
// shouldStop is polled with every status check, and when it returns true the wait stops.
export async function importToTinybird(
  deps: ImportDeps,
  run: LedgerRun,
  shouldStop: () => boolean,
  waitForStart: () => Promise<void> = async () => {},
): Promise<ImportedJob> {
  const target = TABLE_TARGETS[run.table]
  if (!(await markImporting(deps.qx, run, target.datasource))) {
    throw new LostClaimError(run)
  }

  const deadline = Date.now() + deps.jobTimeoutSec * 1000
  let started: { jobId: string; owned: boolean } | null = null
  while (!started) {
    await waitForEarlierJobs(deps, run, shouldStop, deadline)
    await waitForStart()
    if (shouldStop()) throw new Error(`Stopped before importing ${run.table} ${run.day}`)
    started = await startImportIfIdle(deps, run)
  }
  const { jobId } = started
  if (!started.owned) throw new LostClaimError(run)
  log.info(
    {
      table: run.table,
      day: run.day,
      exportId: run.exportId,
      datasource: target.datasource,
      jobId,
    },
    'Tinybird import started',
  )

  const job = await deps.tinybird.waitForJobCompletion(
    jobId,
    deps.jobPollMs,
    deps.jobTimeoutSec * 1000,
    shouldStop,
  )
  await markJobEnded(deps.qx, jobId)
  return {
    datasource: target.datasource,
    jobId,
    quarantineRows: job.quarantine_rows ?? 0,
    invalidLines: job.invalid_lines ?? 0,
  }
}
