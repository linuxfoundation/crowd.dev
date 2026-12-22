import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import {
  TINYBIRD_JOB_LIST_LIMIT,
  TinybirdClient,
  TinybirdJob,
  TinybirdJobError,
  TinybirdJobStatus,
} from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'

import { CountMismatchError, LostClaimError, VerificationError } from './errors'
import {
  listRecordedJobIds,
  listUnfinishedJobs,
  markImporting,
  markJobEnded,
  ownsClaim,
  recordJobId,
  reserveJobRequest,
} from './ledger'
import { countPackages } from './purls'
import { ObjectStore, ParquetInfo, parseS3Uri } from './s3'
import {
  FULL_COMPANY_ROWS_SQL,
  FULL_COMPANY_ROW_COLUMN,
  TABLE_TARGETS,
  cascadeSql,
  nonNullColumns,
  replaceCondition,
  verificationSql,
} from './tables'
import { ImportedJob, JobRow, LedgerRun, S3Location } from './types'

const log = getServiceChildLogger('scarf-lfx-importer')

export type TinybirdApi = Pick<
  TinybirdClient,
  'getJob' | 'listJobs' | 'importDatasourceFromUrl' | 'deleteDatasource' | 'waitForJobCompletion'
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
  // Time between two job requests of all workers, as Tinybird counts them per workspace.
  startIntervalMs: number
  requestTimeoutMs: number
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
  source: 'Tinybird' | 'the file' = 'Tinybird',
): void {
  if (expected === null || actual === expected) return
  const message = `${what}: ${source} has ${actual}, _SUCCESS says ${expected}`
  throw source === 'Tinybird' ? new CountMismatchError(message) : new VerificationError(message)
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
  parquet: ParquetInfo,
): Promise<void> {
  const file = parseS3Uri(run.dataUri)
  const { nullCounts } = parquet
  for (const column of nonNullColumns(run.table, parquet.columns)) {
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

// scarf_companies keeps the row appended last when updatedAt is equal, so an older company file
// would empty the later attributes of companies whose full rows are already loaded.
async function checkOlderCompanyFile(
  tinybird: TinybirdQueryApi,
  run: LedgerRun,
  parquet: ParquetInfo,
): Promise<void> {
  if (run.table !== 'company_attributes' || parquet.columns.includes(FULL_COMPANY_ROW_COLUMN)) {
    return
  }
  const { rows } = await querySingleRow(tinybird, FULL_COMPANY_ROWS_SQL)
  if (Number(rows) > 0) {
    throw new VerificationError(
      `Parquet file has no ${FULL_COMPANY_ROW_COLUMN} column, and ` +
        `${TABLE_TARGETS[run.table].datasource} already has rows with it; re-export the day`,
    )
  }
}

// Runs before the replace, so a file that fails here never touches the loaded day.
export async function precheckParquet(
  store: ObjectStore,
  tinybird: TinybirdQueryApi,
  run: LedgerRun,
): Promise<void> {
  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  const parquet = await store.inspectParquet(bucket, key)
  const missing = TABLE_TARGETS[run.table].columns.filter((c) => !parquet.columns.includes(c))
  if (missing.length > 0) {
    throw new VerificationError(`Parquet file is missing columns: ${missing.join(', ')}`)
  }
  expectEqual('Parquet row count', parquet.rows, run.rows, 'the file')
  await checkRequiredColumns(store, run, parquet)
  await checkOlderCompanyFile(tinybird, run, parquet)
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

const ACTIVE_JOB_STATUSES: TinybirdJobStatus[] = ['waiting', 'working', 'cancelling']
const FINAL_JOB_STATUSES: TinybirdJobStatus[] = ['done', 'error', 'cancelled']

// Tinybird can still create the job of a request a little after the client gave up on it.
const REQUEST_GRACE_MS = 60_000
const CLOCK_SKEW_MS = 5 * 60_000

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms))
}

// The job of a request whose answer never arrived is found by its datasource: a running job there
// that no row records.
async function hasUnrecordedJob(deps: ImportDeps, request: JobRow): Promise<boolean> {
  if (request.ageMs < deps.requestTimeoutMs + REQUEST_GRACE_MS) return true
  const createdAfter = new Date(request.startedAt.getTime() - CLOCK_SKEW_MS)
  const lists = await Promise.all(
    ACTIVE_JOB_STATUSES.map((status) => deps.tinybird.listJobs({ status, createdAfter })),
  )
  if (lists.some((jobs) => jobs.length >= TINYBIRD_JOB_LIST_LIMIT)) return true
  const ids = lists
    .flat()
    .filter((job) => job.datasource?.name === request.datasource)
    .map((job) => job.id)
  if (ids.length === 0) return false
  const recorded = await listRecordedJobIds(deps.qx, ids)
  return ids.some((id) => !recorded.has(id))
}

async function isRunning(deps: ImportDeps, row: JobRow): Promise<boolean> {
  if (row.jobId === null) return hasUnrecordedJob(deps, row)
  const job = await deps.tinybird.getJob(row.jobId)
  return job !== null && !FINAL_JOB_STATUSES.includes(job.status)
}

// A job of an earlier attempt that ended after the new one would replace the day with its own
// file. The list is read again on every poll, so a job started meanwhile is waited for too.
export async function waitForEarlierJobs(
  deps: ImportDeps,
  run: LedgerRun,
  shouldStop: () => boolean,
  deadline = Date.now() + deps.jobTimeoutSec * 1000,
): Promise<void> {
  for (;;) {
    const running: JobRow[] = []
    for (const row of await listUnfinishedJobs(deps.qx, run)) {
      if (shouldStop()) throw new Error(`Stopped waiting for earlier job ${row.jobId ?? row.id}`)
      if (await isRunning(deps, row)) {
        running.push(row)
      } else {
        await markJobEnded(deps.qx, row.id)
      }
    }
    if (running.length === 0) return
    if (Date.now() >= deadline) {
      throw new Error(`Earlier Tinybird job ${running[0].jobId ?? running[0].id} is still running`)
    }
    await sleep(deps.jobPollMs)
  }
}

async function sleepUnlessStopped(
  ms: number,
  shouldStop: () => boolean,
  pollMs: number,
): Promise<boolean> {
  const until = Date.now() + ms
  while (!shouldStop()) {
    const left = until - Date.now()
    if (left <= 0) return true
    await sleep(Math.min(left, pollMs))
  }
  return false
}

function wasRejected(err: unknown): boolean {
  const status = (err as { response?: { status?: unknown } } | null)?.response?.status
  return typeof status === 'number' && status < 500
}

type SendJob = () => Promise<{ id: string; job_id?: string }>

// Sends one request in the slot reserveJobRequest gave it. Its row stays open when the answer is
// lost, so later imports wait until Tinybird shows no job of it.
async function startJob(
  deps: ImportDeps,
  run: LedgerRun,
  datasource: string,
  send: SendJob,
  shouldStop: () => boolean,
): Promise<{ rowId: string; jobId: string }> {
  const deadline = Date.now() + deps.jobTimeoutSec * 1000
  let request = null
  while (!request) {
    await waitForEarlierJobs(deps, run, shouldStop, deadline)
    request = await reserveJobRequest(deps.qx, run, datasource, deps.startIntervalMs)
  }
  if (Date.now() + request.waitMs > deadline) {
    await markJobEnded(deps.qx, request.id)
    throw new Error(`No free Tinybird job slot for ${run.table} ${run.day} before the deadline`)
  }
  if (!(await sleepUnlessStopped(request.waitMs, shouldStop, deps.jobPollMs))) {
    await markJobEnded(deps.qx, request.id)
    throw new Error(`Stopped before importing ${run.table} ${run.day}`)
  }
  if (!(await ownsClaim(deps.qx, run))) {
    await markJobEnded(deps.qx, request.id)
    throw new LostClaimError(run)
  }

  let response: Awaited<ReturnType<SendJob>>
  try {
    response = await send()
  } catch (err) {
    if (wasRejected(err)) await markJobEnded(deps.qx, request.id)
    throw err
  }
  const jobId = response.job_id ?? response.id
  if (!(await recordJobId(deps.qx, run, request, jobId))) throw new LostClaimError(run)
  log.info(
    { table: run.table, day: run.day, exportId: run.exportId, datasource, jobId },
    'Tinybird job started',
  )
  return { rowId: request.id, jobId }
}

// A job error, such as a Parquet type Tinybird cannot read, comes back with every retry.
async function runJob(
  deps: ImportDeps,
  run: LedgerRun,
  datasource: string,
  send: SendJob,
  shouldStop: () => boolean,
): Promise<{ jobId: string; job: TinybirdJob }> {
  const { rowId, jobId } = await startJob(deps, run, datasource, send, shouldStop)
  try {
    const job = await deps.tinybird.waitForJobCompletion(
      jobId,
      deps.jobPollMs,
      deps.jobTimeoutSec * 1000,
      shouldStop,
    )
    await markJobEnded(deps.qx, rowId)
    return { jobId, job }
  } catch (err) {
    if (!(err instanceof TinybirdJobError)) throw err
    await markJobEnded(deps.qx, rowId)
    throw err.job.status === 'error' ? new VerificationError(err.message) : err
  }
}

// An empty file replaces no partition, so the rows of an empty day are deleted instead. Deletes
// do not reach materialized views, so each datasource that holds the day is cleared.
async function clearDay(
  deps: ImportDeps,
  run: LedgerRun,
  shouldStop: () => boolean,
): Promise<string | null> {
  const target = TABLE_TARGETS[run.table]
  const condition = replaceCondition(run.table, run.day)
  if (!condition) return null
  let lastJobId: string | null = null
  for (const datasource of [target.datasource, target.cascadeDatasource]) {
    if (!datasource) continue
    const send = () => deps.tinybird.deleteDatasource(datasource, condition, false)
    lastJobId = (await runJob(deps, run, datasource, send, shouldStop)).jobId
  }
  return lastJobId
}

// Starts the Tinybird import and waits for its job. shouldStop is polled during every wait, and
// when it returns true the wait stops.
export async function importToTinybird(
  deps: ImportDeps,
  run: LedgerRun,
  shouldStop: () => boolean,
): Promise<ImportedJob> {
  const target = TABLE_TARGETS[run.table]
  if (!(await markImporting(deps.qx, run, target.datasource))) {
    throw new LostClaimError(run)
  }

  if (run.rows === 0) {
    const jobId = await clearDay(deps, run, shouldStop)
    return { datasource: target.datasource, jobId, quarantineRows: 0, invalidLines: 0 }
  }

  const { bucket, prefix: key } = parseS3Uri(run.dataUri)
  const send = async () =>
    deps.tinybird.importDatasourceFromUrl(
      target.importDatasource,
      await deps.store.presignGet(bucket, key, deps.presignTtlSec),
      {
        mode: target.mode,
        format: 'parquet',
        replaceCondition: replaceCondition(run.table, run.day),
      },
      false,
    )
  const { jobId, job } = await runJob(deps, run, target.importDatasource, send, shouldStop)
  return {
    datasource: target.datasource,
    jobId,
    quarantineRows: job.quarantine_rows ?? 0,
    invalidLines: job.invalid_lines ?? 0,
  }
}
