import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import { LostClaimError } from './errors'
import { RUN_MAX_ATTEMPTS, RUN_RETRY_FIRST_DELAY_SEC, RUN_RETRY_MAX_DELAY_SEC } from './retryPolicy'
import {
  DiscoveredRun,
  ImportResult,
  JobRow,
  LedgerRun,
  LedgerStatus,
  LfxTable,
  RunKey,
} from './types'

export function runId({ table, day, exportId }: RunKey): string {
  return `${table}/${day}/${exportId}`
}

export async function listKnownRuns(qx: QueryExecutor): Promise<Set<string>> {
  const runs: RunKey[] = await qx.select(
    `SELECT day::text AS day, table_name AS "table", export_id AS "exportId"
     FROM scarf_lfx_import_ledger`,
  )
  return new Set(runs.map(runId))
}

export async function insertDiscoveredRuns(
  qx: QueryExecutor,
  runs: DiscoveredRun[],
): Promise<number> {
  let inserted = 0
  for (const run of runs) {
    inserted += await qx.result(
      `INSERT INTO scarf_lfx_import_ledger (
         day, table_name, export_id, status, data_uri, success_uri, rows, downloads_count,
         packages, format, source, job, export_duration_ms, exported_at
       ) VALUES (
         $(day), $(table), $(exportId), 'pending', $(dataUri), $(successUri), $(rows),
         $(downloadsCount), $(packages), $(format), $(source), $(job), $(exportDurationMs),
         $(exportedAt)
       )
       ON CONFLICT (day, table_name, export_id) DO NOTHING`,
      run,
    )
  }
  return inserted
}

export async function supersedeOlderPendingRuns(
  qx: QueryExecutor,
  days: string[],
): Promise<number> {
  if (days.length === 0) return 0
  return qx.result(
    `UPDATE scarf_lfx_import_ledger l
     SET status = 'superseded', superseded_by = newest.export_id, updated_at = NOW()
     FROM (
       SELECT DISTINCT ON (day, table_name) day, table_name, export_id, exported_at
       FROM scarf_lfx_import_ledger
       WHERE day = ANY($(days)::date[])
       ORDER BY day, table_name, exported_at DESC, export_id DESC
     ) newest
     WHERE l.day = newest.day
       AND l.table_name = newest.table_name
       AND (l.exported_at, l.export_id) < (newest.exported_at, newest.export_id)
       AND l.status IN ('pending', 'failed')`,
    { days },
  )
}

export function tableDay(run: { table: LfxTable; day: string }): string {
  return `${run.table} ${run.day}`
}

// In-flight runs are listed too, so a run whose workflow died is picked up again; the workflow ID
// (per table and day) stops a second start of a live one. Table/days with an in-flight run of any
// export come first, so at most limit imports are open at once.
export async function listRunsToImport(
  qx: QueryExecutor,
  limit: number,
  heldBackTableDays: string[] = [],
): Promise<RunKey[]> {
  const runs: RunKey[] = await qx.select(
    `SELECT c.day::text AS day, c.table_name AS "table", c.export_id AS "exportId"
     FROM scarf_lfx_import_ledger c
     WHERE c.status IN ('pending', 'claimed', 'importing')
       AND (c.retry_at IS NULL OR c.retry_at <= NOW())
       AND CASE WHEN c.table_name || ' ' || c.day::text = ANY($(heldBackTableDays)::text[])
         -- A held-back table/day takes a slot through its newest in-flight run, but nothing starts.
         THEN c.status IN ('claimed', 'importing') AND NOT EXISTS (
           SELECT 1 FROM scarf_lfx_import_ledger n
           WHERE n.day = c.day AND n.table_name = c.table_name
             AND n.status IN ('claimed', 'importing')
             AND (n.exported_at, n.export_id) > (c.exported_at, c.export_id)
         )
         ELSE NOT EXISTS (
           SELECT 1 FROM scarf_lfx_import_ledger n
           WHERE n.day = c.day AND n.table_name = c.table_name
             AND (n.exported_at, n.export_id) > (c.exported_at, c.export_id)
         )
       END
     ORDER BY NOT EXISTS (
         SELECT 1 FROM scarf_lfx_import_ledger a
         WHERE a.day = c.day AND a.table_name = c.table_name
           AND a.status IN ('claimed', 'importing')
       ), c.day DESC, c.table_name
     LIMIT $(limit)`,
    { limit, heldBackTableDays },
  )
  const heldBack = new Set(heldBackTableDays)
  return runs.filter((run) => !heldBack.has(tableDay(run)))
}

// Returns null when the run is done, superseded, failed, not due yet or not the newest of its day.
export async function claimRun(qx: QueryExecutor, key: RunKey): Promise<LedgerRun | null> {
  const row = await qx.selectOneOrNone(
    `UPDATE scarf_lfx_import_ledger l
     SET status = 'claimed',
         processing_started_at = date_trunc('milliseconds', NOW()),
         attempts = l.attempts + 1,
         retry_at = NULL,
         error = NULL,
         updated_at = NOW()
     WHERE l.day = $(day) AND l.table_name = $(table) AND l.export_id = $(exportId)
       AND l.status IN ('pending', 'claimed', 'importing')
       AND (l.retry_at IS NULL OR l.retry_at <= NOW())
       AND NOT EXISTS (
         SELECT 1 FROM scarf_lfx_import_ledger n
         WHERE n.day = l.day AND n.table_name = l.table_name
           AND (n.exported_at, n.export_id) > (l.exported_at, l.export_id)
       )
     RETURNING l.day::text AS day, l.table_name AS "table", l.export_id AS "exportId",
               l.status, l.data_uri AS "dataUri", l.rows, l.downloads_count AS "downloadsCount",
               l.packages, l.attempts, l.processing_started_at AS "processingStartedAt"`,
    key,
  )
  return row ? toLedgerRun(row) : null
}

function toNumberOrNull(value: unknown): number | null {
  return value === null || value === undefined ? null : Number(value)
}

function toLedgerRun(row: Record<string, unknown>): LedgerRun {
  return {
    day: row.day as string,
    table: row.table as LfxTable,
    exportId: row.exportId as string,
    status: row.status as LedgerRun['status'],
    dataUri: row.dataUri as string,
    rows: Number(row.rows),
    downloadsCount: toNumberOrNull(row.downloadsCount),
    packages: toNumberOrNull(row.packages),
    attempts: Number(row.attempts),
    processingStartedAt: new Date(row.processingStartedAt as string | Date).toISOString(),
  }
}

const OWNED_BY_CLAIM = `day = $(day) AND table_name = $(table) AND export_id = $(exportId)
  AND status IN ('claimed', 'importing')
  AND processing_started_at = $(processingStartedAt)::timestamptz`

function claimParams(run: LedgerRun) {
  return {
    day: run.day,
    table: run.table,
    exportId: run.exportId,
    processingStartedAt: run.processingStartedAt,
  }
}

export async function markImporting(
  qx: QueryExecutor,
  run: LedgerRun,
  datasource: string,
): Promise<boolean> {
  const updated = await qx.result(
    `UPDATE scarf_lfx_import_ledger
     SET status = 'importing', tinybird_datasource = $(datasource), tinybird_job_id = NULL,
         updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}`,
    { ...claimParams(run), datasource },
  )
  return updated === 1
}

export async function ownsClaim(qx: QueryExecutor, run: LedgerRun): Promise<boolean> {
  const row = await qx.selectOneOrNone(
    `SELECT 1 FROM scarf_lfx_import_ledger WHERE ${OWNED_BY_CLAIM}`,
    claimParams(run),
  )
  return row !== null
}

export interface JobRequest {
  id: string
  waitMs: number
}

// One lock for all tables and days, so each send time is at least intervalMs after the one before.
// Returns null while a job of the day may still be running.
export async function reserveJobRequest(
  qx: QueryExecutor,
  run: LedgerRun,
  datasource: string,
  intervalMs: number,
): Promise<JobRequest | null> {
  return qx.tx(async (tx) => {
    await tx.select(`SELECT pg_advisory_xact_lock(hashtext('scarf-lfx-import/job-requests'))`)
    if (!(await ownsClaim(tx, run))) throw new LostClaimError(run)
    if ((await listUnfinishedJobs(tx, run)).length > 0) return null
    const row = await tx.selectOne(
      `INSERT INTO scarf_lfx_import_jobs (day, table_name, export_id, datasource, started_at)
       SELECT $(day), $(table), $(exportId), $(datasource),
              GREATEST(clock_timestamp(), MAX(started_at) + make_interval(secs => $(intervalSec)))
       FROM scarf_lfx_import_jobs
       RETURNING id::text AS id,
                 GREATEST(0, EXTRACT(EPOCH FROM started_at - clock_timestamp()) * 1000) AS "waitMs"`,
      { ...claimParams(run), datasource, intervalSec: intervalMs / 1000 },
    )
    return { id: row.id, waitMs: Number(row.waitMs) }
  })
}

// The job is kept even when the claim was lost: a later import must still wait for it to end.
export async function recordJobId(
  qx: QueryExecutor,
  run: LedgerRun,
  request: JobRequest,
  jobId: string,
): Promise<boolean> {
  return qx.tx(async (tx) => {
    await tx.result(`UPDATE scarf_lfx_import_jobs SET job_id = $(jobId) WHERE id = $(id)::bigint`, {
      id: request.id,
      jobId,
    })
    const updated = await tx.result(
      `UPDATE scarf_lfx_import_ledger SET tinybird_job_id = $(jobId), updated_at = NOW()
       WHERE ${OWNED_BY_CLAIM}`,
      { ...claimParams(run), jobId },
    )
    return updated === 1
  })
}

export async function markJobEnded(qx: QueryExecutor, id: string): Promise<void> {
  await qx.result(
    `UPDATE scarf_lfx_import_jobs SET ended_at = NOW() WHERE id = $(id)::bigint AND ended_at IS NULL`,
    { id },
  )
}

// Jobs of this day whose end no attempt has seen, also of older runs: they may still be running.
export async function listUnfinishedJobs(qx: QueryExecutor, run: LedgerRun): Promise<JobRow[]> {
  const rows: (Omit<JobRow, 'startedAt' | 'ageMs'> & { startedAt: string; ageMs: string })[] =
    await qx.select(
      `SELECT id::text AS id, job_id AS "jobId", datasource, started_at AS "startedAt",
            EXTRACT(EPOCH FROM clock_timestamp() - started_at) * 1000 AS "ageMs"
     FROM scarf_lfx_import_jobs
     WHERE day = $(day) AND table_name = $(table) AND ended_at IS NULL
     ORDER BY started_at, id`,
      claimParams(run),
    )
  return rows.map((row) => ({
    ...row,
    startedAt: new Date(row.startedAt),
    ageMs: Number(row.ageMs),
  }))
}

export async function listRecordedJobIds(
  qx: QueryExecutor,
  jobIds: string[],
): Promise<Set<string>> {
  const rows: { jobId: string }[] = await qx.select(
    `SELECT job_id AS "jobId" FROM scarf_lfx_import_jobs WHERE job_id = ANY($(jobIds)::text[])`,
    { jobIds },
  )
  return new Set(rows.map(({ jobId }) => jobId))
}

// A retry can arrive after the first attempt committed; the row is then done by the same job.
async function isDoneByJob(
  qx: QueryExecutor,
  run: LedgerRun,
  jobId: string | null,
): Promise<boolean> {
  const row = await qx.selectOneOrNone(
    `SELECT 1 FROM scarf_lfx_import_ledger
     WHERE day = $(day) AND table_name = $(table) AND export_id = $(exportId)
       AND status = 'done' AND tinybird_job_id IS NOT DISTINCT FROM $(jobId)`,
    { ...claimParams(run), jobId },
  )
  return row !== null
}

export async function markDone(
  qx: QueryExecutor,
  run: LedgerRun,
  result: ImportResult,
): Promise<boolean> {
  return qx.tx(async (tx) => {
    const updated = await tx.result(
      `UPDATE scarf_lfx_import_ledger
       SET status = 'done', tinybird_datasource = $(datasource), tinybird_job_id = $(jobId),
           imported_rows = $(importedRows), imported_downloads_count = $(importedDownloadsCount),
           completed_at = NOW(), updated_at = NOW()
       WHERE ${OWNED_BY_CLAIM}`,
      { ...claimParams(run), ...result },
    )
    if (updated !== 1) return isDoneByJob(tx, run, result.jobId)

    await tx.result(
      `UPDATE scarf_lfx_import_ledger
       SET status = 'superseded', superseded_by = $(exportId), updated_at = NOW()
       WHERE day = $(day) AND table_name = $(table)
         AND (exported_at, export_id) < (
           SELECT exported_at, export_id FROM scarf_lfx_import_ledger
           WHERE day = $(day) AND table_name = $(table) AND export_id = $(exportId))
         AND status IN ('pending', 'done', 'failed')`,
      claimParams(run),
    )
    return true
  })
}

function serializeImportError(err: unknown): Record<string, unknown> {
  if (err instanceof Error) {
    return { name: err.name, message: err.message, stack: err.stack }
  }
  return { message: String(err) }
}

export async function markFailed(
  qx: QueryExecutor,
  run: LedgerRun,
  err: unknown,
): Promise<boolean> {
  const updated = await qx.result(
    `UPDATE scarf_lfx_import_ledger
     SET status = 'failed', error = $(error)::jsonb, updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}`,
    { ...claimParams(run), error: JSON.stringify(serializeImportError(err)) },
  )
  return updated === 1
}

// For errors that may pass: back to pending with a growing delay, or failed after the last attempt.
export async function retryLater(
  qx: QueryExecutor,
  run: LedgerRun,
  err: unknown,
): Promise<LedgerStatus | null> {
  const row = await qx.selectOneOrNone(
    `UPDATE scarf_lfx_import_ledger
     SET status = CASE WHEN attempts < $(maxAttempts) THEN 'pending' ELSE 'failed' END,
         retry_at = CASE WHEN attempts < $(maxAttempts)
           THEN NOW() + make_interval(
             secs => LEAST($(firstDelaySec) * 2.0 ^ (attempts - 1), $(maxDelaySec)))
         END,
         error = $(error)::jsonb, updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}
     RETURNING status`,
    {
      ...claimParams(run),
      maxAttempts: RUN_MAX_ATTEMPTS,
      firstDelaySec: RUN_RETRY_FIRST_DELAY_SEC,
      maxDelaySec: RUN_RETRY_MAX_DELAY_SEC,
      error: JSON.stringify(serializeImportError(err)),
    },
  )
  return row?.status ?? null
}

export async function releaseClaim(qx: QueryExecutor, run: LedgerRun): Promise<boolean> {
  const updated = await qx.result(
    `UPDATE scarf_lfx_import_ledger
     SET status = 'pending', processing_started_at = NULL, attempts = GREATEST(attempts - 1, 0),
         updated_at = NOW()
     WHERE ${OWNED_BY_CLAIM}`,
    claimParams(run),
  )
  return updated === 1
}
