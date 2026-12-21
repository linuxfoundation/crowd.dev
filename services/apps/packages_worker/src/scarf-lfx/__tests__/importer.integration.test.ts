import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'
import { TINYBIRD_JOB_LIST_LIMIT, TinybirdJob, TinybirdJobError } from '@crowd/database'

import { CountMismatchError, LostClaimError, VerificationError } from '../errors'
import {
  ImportDeps,
  importToTinybird,
  precheckParquet,
  verifyImport,
  waitForEarlierJobs,
} from '../importer'
import {
  claimRun,
  insertDiscoveredRuns,
  listRunsToImport,
  listUnfinishedJobs,
  markDone,
  markFailed,
  retryLater,
  supersedeOlderPendingRuns,
} from '../ledger'
import { ParquetColumns } from '../s3'
import {
  DOWNLOAD_SPLIT_COLUMNS,
  FULL_COMPANY_ROWS_SQL,
  FULL_COMPANY_ROW_COLUMN,
  TABLE_TARGETS,
} from '../tables'
import { DiscoveredRun, ImportedJob, LedgerRun, LfxTable } from '../types'
import { FakeObjectStore, FakeParquet, FakeTinybird, fakeObjectStore, fakeTinybird } from './fakes'
import { FIXTURE_FROM_DAY, discoveredRun, ledgerStatuses } from './fixtures'

// Integration test: hits the running packages-db. Skipped automatically when any of
// the DB env vars are missing, matching osv/__tests__/reconcileOsvRanges.integration.test.ts.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const RUN_1 = '20261211T030000Z-aaaa0001'
const RUN_2 = '20261211T090000Z-bbbb0002'

// 4 rows, 2 purls and 29 downloads, as in discoveredRun.
const PARQUET_DATA: ParquetColumns = {
  packageId: ['a', 'a', 'b', 'b'],
  lfxPurl: ['pkg:npm/a', 'pkg:npm/a', null, null],
  lfxRepoDocker: [null, null, 'acme/b', 'acme/b'],
  downloadsCount: [10, 9, 8, 2],
}

// Parquet DATE values, as days since 1970-01-01.
function dateValues(day: string, rows = 4): number[] {
  return Array(rows).fill(Date.parse(`${day}T00:00:00Z`) / 86_400_000)
}

async function cleanupFixtures(qx: QueryExecutor): Promise<void> {
  await qx.result(`DELETE FROM scarf_lfx_import_ledger WHERE day >= $(from)`, {
    from: FIXTURE_FROM_DAY,
  })
}

const FULL_COMPANY_COLUMNS = [
  ...TABLE_TARGETS.company_attributes.columns,
  'createdAt',
  'domainAliases',
  FULL_COMPANY_ROW_COLUMN,
  'fortuneRanking',
  'forbesRanking',
]

function matching(run: DiscoveredRun) {
  return (sql: string) => {
    if (sql === FULL_COMPANY_ROWS_SQL) return [{ rows: 0, downloadsCount: null, purls: null }]
    if (sql.includes('package_downloads_daily_uniques_ds'))
      return [{ rows: 2, purls: run.packages }]
    return [{ rows: run.rows, downloadsCount: run.downloadsCount, purls: run.packages }]
  }
}

describe.skipIf(!HAVE_DB)('scarf-lfx import steps', () => {
  let qx: QueryExecutor
  let store: FakeObjectStore
  let tinybird: FakeTinybird

  beforeAll(async () => {
    const conn = await getDbConnection({
      host: process.env.CROWD_PACKAGES_DB_WRITE_HOST ?? '',
      port: parseInt(process.env.CROWD_PACKAGES_DB_PORT ?? '0', 10),
      database: process.env.CROWD_PACKAGES_DB_DATABASE ?? '',
      user: process.env.CROWD_PACKAGES_DB_USERNAME ?? '',
      password: process.env.CROWD_PACKAGES_DB_PASSWORD ?? '',
    })
    qx = pgpQx(conn)
    await cleanupFixtures(qx)
  })

  afterAll(async () => {
    if (qx) await cleanupFixtures(qx)
  })

  beforeEach(async () => {
    await cleanupFixtures(qx)
    store = fakeObjectStore()
  })

  function deps(): ImportDeps {
    return {
      qx,
      store,
      tinybird,
      tinybirdQueries: tinybird,
      presignTtlSec: 7200,
      jobTimeoutSec: 60,
      jobPollMs: 5000,
      startIntervalMs: 0,
      requestTimeoutMs: 60_000,
    }
  }

  async function insertJobRow(
    run: LedgerRun,
    jobId: string | null,
    { ageSec = 0, ended = false, datasource = 'package_downloads_daily_totals_import' } = {},
  ): Promise<void> {
    await qx.result(
      `INSERT INTO scarf_lfx_import_jobs
         (day, table_name, export_id, job_id, datasource, started_at, ended_at)
       VALUES ($(day), $(table), $(exportId), $(jobId), $(datasource),
               NOW() - make_interval(secs => $(ageSec)), CASE WHEN $(ended) THEN NOW() END)`,
      { ...run, jobId, datasource, ageSec, ended },
    )
  }

  async function unfinishedJobIds(run: LedgerRun): Promise<(string | null)[]> {
    return (await listUnfinishedJobs(qx, run)).map((row) => row.jobId)
  }

  // A request of another table that was sent ms from now, so the next one waits for its slot.
  async function occupySlot(ms: number): Promise<void> {
    const other = await seedRun('countries', '2099-12-31')
    await insertJobRow(other, 'slot-job', { ageSec: -ms / 1000, ended: true })
  }

  async function seedRun(
    table: LfxTable,
    day: string,
    overrides: Partial<DiscoveredRun> = {},
    parquet: Partial<FakeParquet> = {},
    exportId = RUN_1,
  ): Promise<LedgerRun> {
    const run = discoveredRun(table, day, exportId, overrides)
    await insertDiscoveredRuns(qx, [run])
    const columns = parquet.columns ?? TABLE_TARGETS[table].columns
    store.parquet.set(run.dataUri.replace('s3://', ''), {
      rows: parquet.rows ?? run.rows,
      columns,
      nullCounts: {
        ...Object.fromEntries(columns.map((column) => [column, 0])),
        ...parquet.nullCounts,
      },
      data: { date: dateValues(day), ...(parquet.data ?? PARQUET_DATA) },
    })
    tinybird = fakeTinybird(matching(run))
    return (await claimRun(qx, { table, day, exportId })) as LedgerRun
  }

  // The steps importScarfLfxRun runs, one activity each, without the Temporal wrapper.
  async function importAndVerify(run: LedgerRun) {
    await precheckParquet(store, tinybird, run)
    const job = await importToTinybird(deps(), run, () => false)
    return verifyImport(deps(), run, job)
  }

  async function ledgerRow() {
    return qx.selectOne(
      `SELECT status, attempts, tinybird_datasource AS datasource, tinybird_job_id AS "jobId",
              imported_rows::int AS "importedRows",
              imported_downloads_count::int AS "importedDownloadsCount",
              error->>'message' AS error
       FROM scarf_lfx_import_ledger WHERE day >= $(from)`,
      { from: FIXTURE_FROM_DAY },
    )
  }

  it('replaces one day of a table and marks the run done after Tinybird confirms the counts', async () => {
    const run = await seedRun('totals', '2099-12-10')

    const job = await importToTinybird(deps(), run, () => false)
    const verified = await verifyImport(deps(), run, job)
    expect(
      await markDone(qx, run, { datasource: job.datasource, jobId: job.jobId, ...verified }),
    ).toBe(true)

    expect(tinybird.imports).toEqual([
      {
        name: 'package_downloads_daily_totals_import',
        url: `https://s3.test/lfx-test/lfx-aggregates/aggregation=totals/date=2099-12-10/run=${RUN_1}/data.parquet?X-Amz-Expires=7200`,
        options: {
          mode: 'replace',
          format: 'parquet',
          replaceCondition: 'toYYYYMMDD(date) = 20991210',
        },
        withRetry: false,
      },
    ])
    expect(await ledgerRow()).toEqual({
      status: 'done',
      attempts: 1,
      datasource: 'package_downloads_daily_totals',
      jobId: 'job-1',
      importedRows: 4,
      importedDownloadsCount: 29,
      error: null,
    })
  })

  it('waits for the Tinybird job with the configured poll interval and timeout', async () => {
    const run = await seedRun('versions', '2099-12-10')

    await importAndVerify(run)

    expect(tinybird.waits).toEqual([{ jobId: 'job-1', pollMs: 5000, timeoutMs: 60_000 }])
  })

  it('stops waiting when the activity is cancelled and leaves the job on the ledger row', async () => {
    const run = await seedRun('totals', '2099-12-10')
    tinybird.waitForJobCompletion = async (jobId, _pollMs, _timeoutMs, shouldStop) => {
      if (shouldStop?.()) throw new Error(`Stopped waiting for job ${jobId}`)
      throw new Error('shouldStop was not passed through')
    }

    const cancelledAfterStart = () => tinybird.imports.length > 0

    await expect(importToTinybird(deps(), run, cancelledAfterStart)).rejects.toThrow(
      'Stopped waiting for job job-1',
    )
    expect(await ledgerRow()).toMatchObject({ status: 'importing', jobId: 'job-1' })
  })

  describe('earlier jobs of the same day', () => {
    const day = '2099-12-10'

    async function newerRunAfter(older: LedgerRun): Promise<LedgerRun> {
      await insertJobRow(older, 'old-job')
      await retryLater(qx, older, 'Timeout waiting for job old-job')
      return seedRun('totals', day, {}, {}, RUN_2)
    }

    it('waits until the job of an older run has ended', async () => {
      const run = await newerRunAfter(await seedRun('totals', day))
      tinybird.earlierJobs['old-job'] = ['waiting', 'working', 'done', 'done']

      await waitForEarlierJobs({ ...deps(), jobPollMs: 1 }, run, () => false)

      expect(tinybird.earlierJobs['old-job']).toEqual(['done'])
    })

    it('waits for a job that another attempt starts while it polls', async () => {
      const run = await newerRunAfter(await seedRun('totals', day))
      tinybird.earlierJobs['old-job'] = ['working', 'done']
      const getJob = tinybird.getJob
      tinybird.getJob = async (jobId) => {
        if (!tinybird.earlierJobs['late-job']) {
          await insertJobRow(run, 'late-job')
          tinybird.earlierJobs['late-job'] = ['working', 'done']
        }
        return getJob(jobId)
      }

      await waitForEarlierJobs({ ...deps(), jobPollMs: 1 }, run, () => false)

      expect(tinybird.earlierJobs).toEqual({ 'old-job': [], 'late-job': [] })
    })

    it('starts its import only after the job of a stale attempt that was sending one', async () => {
      const stale = await seedRun('totals', day)
      await new Promise((resolve) => setTimeout(resolve, 5))
      const events: string[] = []
      const original = tinybird.importDatasourceFromUrl
      let newer: Promise<ImportedJob> | undefined
      tinybird.importDatasourceFromUrl = async (...args) => {
        if (newer) {
          events.push('newer import sent')
          return original(...args)
        }
        const current = (await claimRun(qx, { table: 'totals', day, exportId: RUN_1 }))!
        newer = importToTinybird({ ...deps(), jobPollMs: 1 }, current, () => false)
        await new Promise((resolve) => setTimeout(resolve, 50))
        tinybird.earlierJobs['stale-job'] = ['working', 'done']
        events.push('stale import sent')
        return { ...(await original(...args)), id: 'stale-job', job_id: 'stale-job' }
      }

      await expect(importToTinybird(deps(), stale, () => false)).rejects.toThrow(LostClaimError)
      expect(await newer).toMatchObject({ jobId: 'job-2' })

      expect(events).toEqual(['stale import sent', 'newer import sent'])
      expect(tinybird.earlierJobs['stale-job']).toEqual([])
      expect(await listUnfinishedJobs(qx, stale)).toEqual([])
    })

    it('waits for a request that is still being sent', async () => {
      const run = await seedRun('totals', day)
      await insertJobRow(run, null)

      await expect(
        waitForEarlierJobs({ ...deps(), jobTimeoutSec: 0 }, run, () => false),
      ).rejects.toThrow('is still running')
      expect(tinybird.listed).toEqual([])
    })

    it('finds the job of a request whose answer was lost by its datasource', async () => {
      const run = await seedRun('totals', day)
      await insertJobRow(run, null, { ageSec: 300 })
      const lost: TinybirdJob = {
        id: 'lost-job',
        status: 'working',
        datasource: { id: 't_1', name: 'package_downloads_daily_totals_import' },
      }
      let polls = 0
      tinybird.listJobs = async ({ status }) => {
        if (status === 'waiting') polls++
        return polls === 1 && status === 'working' ? [lost] : []
      }

      await waitForEarlierJobs({ ...deps(), jobPollMs: 1 }, run, () => false)

      expect(polls).toBe(2)
      expect(await listUnfinishedJobs(qx, run)).toEqual([])
    })

    it('ends a lost request when only recorded jobs or other datasources are running', async () => {
      const run = await seedRun('totals', day)
      await insertJobRow(run, null, { ageSec: 300 })
      await insertJobRow(run, 'known-job', { ended: true })
      tinybird.workspaceJobs = [
        {
          id: 'known-job',
          status: 'working',
          datasource: { id: 't_1', name: 'package_downloads_daily_totals_import' },
        },
        {
          id: 'other-job',
          status: 'waiting',
          datasource: { id: 't_2', name: 'package_downloads_daily_versions_import' },
        },
      ]

      await waitForEarlierJobs(deps(), run, () => false)

      expect(tinybird.listed.map(({ status }) => status)).toEqual([
        'waiting',
        'working',
        'cancelling',
      ])
      expect(await listUnfinishedJobs(qx, run)).toEqual([])
    })

    it('waits for a lost request while the job list is too long to rule its job out', async () => {
      const run = await seedRun('totals', day)
      await insertJobRow(run, null, { ageSec: 300 })
      tinybird.workspaceJobs = Array.from({ length: TINYBIRD_JOB_LIST_LIMIT }, (_, i) => ({
        id: `other-${i}`,
        status: 'waiting' as const,
        datasource: { id: `t_${i}`, name: 'package_downloads_daily_versions_import' },
      }))

      await expect(
        waitForEarlierJobs({ ...deps(), jobTimeoutSec: 0 }, run, () => false),
      ).rejects.toThrow('is still running')
      expect(await unfinishedJobIds(run)).toEqual([null])

      tinybird.workspaceJobs.pop()
      await waitForEarlierJobs(deps(), run, () => false)
      expect(await unfinishedJobIds(run)).toEqual([])
    })

    it('waits for the job of an earlier attempt of the same run', async () => {
      const run = await seedRun('totals', day)
      await insertJobRow(run, 'old-job')
      tinybird.earlierJobs['old-job'] = ['working', 'cancelled', 'cancelled']

      await waitForEarlierJobs({ ...deps(), jobPollMs: 1 }, run, () => false)

      expect(tinybird.earlierJobs['old-job']).toEqual(['cancelled'])
    })

    it('does not wait for a job that Tinybird no longer knows or a run that is done', async () => {
      const older = await seedRun('totals', day)
      await markDone(qx, older, {
        datasource: 'package_downloads_daily_totals',
        jobId: 'done-job',
        importedRows: 4,
        importedDownloadsCount: 29,
      })
      const run = await seedRun('totals', day, {}, {}, RUN_2)
      await insertJobRow(run, 'forgotten-job')
      tinybird.earlierJobs['done-job'] = ['working']

      await waitForEarlierJobs(deps(), run, () => false)

      expect(tinybird.earlierJobs['done-job']).toEqual(['working'])
      expect(await listUnfinishedJobs(qx, run)).toEqual([])
    })

    it('waits for every job an earlier attempt of the same claim started', async () => {
      const run = await seedRun('totals', day)
      await insertJobRow(run, 'retry-job')
      await insertJobRow(run, 'late-job')
      tinybird.earlierJobs['retry-job'] = ['working', 'done']
      tinybird.earlierJobs['late-job'] = ['working', 'done']

      await waitForEarlierJobs({ ...deps(), jobPollMs: 1 }, run, () => false)

      expect(tinybird.earlierJobs).toEqual({ 'retry-job': [], 'late-job': [] })
      expect(await listUnfinishedJobs(qx, run)).toEqual([])
    })

    it('does not wait again for a job its own attempt saw end', async () => {
      const run = await seedRun('totals', day)

      await importToTinybird(deps(), run, () => false)

      expect(await listUnfinishedJobs(qx, run)).toEqual([])
    })

    it('gives up when the earlier job outlives the timeout or the activity is cancelled', async () => {
      const run = await newerRunAfter(await seedRun('totals', day))
      tinybird.earlierJobs['old-job'] = ['working']

      await expect(
        waitForEarlierJobs({ ...deps(), jobTimeoutSec: 0 }, run, () => false),
      ).rejects.toThrow('Earlier Tinybird job old-job is still running')
      await expect(waitForEarlierJobs(deps(), run, () => true)).rejects.toThrow(
        'Stopped waiting for earlier job old-job',
      )
    })
  })

  it('does not start a Tinybird job once the claim was taken over', async () => {
    const stale = await seedRun('totals', '2099-12-10')
    await new Promise((resolve) => setTimeout(resolve, 5))
    await claimRun(qx, { table: 'totals', day: '2099-12-10', exportId: RUN_1 })

    await expect(importToTinybird(deps(), stale, () => false)).rejects.toThrow(LostClaimError)
    expect(tinybird.imports).toEqual([])
  })

  it('does not start a Tinybird job when the claim is taken over during the pacing wait', async () => {
    await occupySlot(300)
    const stale = await seedRun('totals', '2099-12-10')
    const takeOver = new Promise((resolve) => setTimeout(resolve, 50)).then(() =>
      claimRun(qx, { table: 'totals', day: '2099-12-10', exportId: RUN_1 }),
    )

    await expect(
      importToTinybird({ ...deps(), startIntervalMs: 0, jobPollMs: 10 }, stale, () => false),
    ).rejects.toThrow(LostClaimError)
    await takeOver
    expect(tinybird.imports).toEqual([])
    expect(await listUnfinishedJobs(qx, stale)).toEqual([])
  })

  it('keeps the job of a newer claim when a stale import returns late', async () => {
    const stale = await seedRun('totals', '2099-12-10')
    const original = tinybird.importDatasourceFromUrl
    let current: LedgerRun | undefined
    tinybird.importDatasourceFromUrl = async (...args) => {
      current = (await claimRun(qx, { table: 'totals', day: '2099-12-10', exportId: RUN_1 }))!
      await insertJobRow(current, 'job-2')
      return { ...(await original(...args)), id: 'stale-job', job_id: 'stale-job' }
    }
    await new Promise((resolve) => setTimeout(resolve, 5))

    await expect(importToTinybird(deps(), stale, () => false)).rejects.toThrow(LostClaimError)
    expect(await ledgerRow()).toMatchObject({ status: 'claimed', jobId: null })
    expect(await unfinishedJobIds(current as LedgerRun)).toEqual(['stale-job', 'job-2'])
  })

  it('spaces job requests of all workers by the start interval, presigning right before each', async () => {
    const first = await seedRun('totals', '2099-12-10')
    const second = await seedRun('versions', '2099-12-10')
    const sent: { url: string; at: number }[] = []
    const original = tinybird.importDatasourceFromUrl
    tinybird.importDatasourceFromUrl = async (name, url, ...rest) => {
      sent.push({ url, at: Date.now() })
      return original(name, url, ...rest)
    }
    const presigned: number[] = []
    const presign = store.presignGet
    store.presignGet = async (...args) => {
      presigned.push(Date.now())
      return presign(...args)
    }
    const paced = { ...deps(), startIntervalMs: 300 }

    await Promise.all([
      importToTinybird(paced, first, () => false),
      importToTinybird(paced, second, () => false),
    ])

    expect(sent).toHaveLength(2)
    expect(sent[1].at - sent[0].at).toBeGreaterThanOrEqual(250)
    expect(presigned[1]).toBeGreaterThanOrEqual(sent[0].at + 250)
  })

  it('does not send the import when the activity is cancelled during the pacing wait', async () => {
    await occupySlot(300)
    const run = await seedRun('totals', '2099-12-10')
    const stopAt = Date.now() + 50

    await expect(
      importToTinybird({ ...deps(), jobPollMs: 10 }, run, () => Date.now() >= stopAt),
    ).rejects.toThrow('Stopped before importing totals 2099-12-10')
    expect(tinybird.imports).toEqual([])
    expect(await listUnfinishedJobs(qx, run)).toEqual([])
  })

  it.each([
    ['keeps the request open when the answer was lost', { response: { status: 503 } }, [null]],
    ['ends the request when Tinybird refused it', { response: { status: 429 } }, []],
  ])('%s', async (_, error, unfinished) => {
    const run = await seedRun('totals', '2099-12-10')
    tinybird.requestError = error

    await expect(importToTinybird(deps(), run, () => false)).rejects.toBe(error)
    expect(await unfinishedJobIds(run)).toEqual(unfinished)
  })

  it('deletes an empty day from the datasource and the uniques rollup instead of importing', async () => {
    const run = await seedRun('downloaders', '2099-12-10', {
      rows: 0,
      downloadsCount: null,
      packages: 0,
    })
    tinybird.answer = () => [{ rows: 0, downloadsCount: null, purls: 0 }]

    const job = await importToTinybird(deps(), run, () => false)
    const verified = await verifyImport(deps(), run, job)
    await markDone(qx, run, { datasource: job.datasource, jobId: job.jobId, ...verified })

    expect(tinybird.imports).toEqual([])
    expect(tinybird.deletes).toEqual([
      {
        name: 'package_downloaders_daily_landing',
        condition: 'toYYYYMMDD(date) = 20991210',
        withRetry: false,
      },
      {
        name: 'package_downloads_daily_uniques_ds',
        condition: 'toYYYYMMDD(date) = 20991210',
        withRetry: false,
      },
    ])
    expect(tinybird.waits.map(({ jobId }) => jobId)).toEqual(['delete-1', 'delete-2'])
    expect(await ledgerRow()).toMatchObject({ status: 'done', jobId: 'delete-2', importedRows: 0 })
    expect(await listUnfinishedJobs(qx, run)).toEqual([])
  })

  it('gives the second delete of an empty day its own deadlines', async () => {
    const run = await seedRun('downloaders', '2099-12-10', {
      rows: 0,
      downloadsCount: null,
      packages: 0,
    })
    const wait = tinybird.waitForJobCompletion.bind(tinybird)
    tinybird.waitForJobCompletion = async (jobId, pollMs, timeoutMs, shouldStop) => {
      if (jobId === 'delete-1') await new Promise((resolve) => setTimeout(resolve, 300))
      return wait(jobId, pollMs, timeoutMs, shouldStop)
    }

    await importToTinybird({ ...deps(), jobTimeoutSec: 0.2 }, run, () => false)

    expect(tinybird.deletes).toHaveLength(2)
    expect(tinybird.waits.map(({ timeoutMs }) => timeoutMs)).toEqual([200, 200])
    expect(await listUnfinishedJobs(qx, run)).toEqual([])
  })

  it('sends nothing for an empty append', async () => {
    const run = await seedRun('company_attributes', '2099-12-10', {
      rows: 0,
      downloadsCount: null,
      packages: null,
    })

    const job = await importToTinybird(deps(), run, () => false)
    const verified = await verifyImport(deps(), run, job)
    await markDone(qx, run, { datasource: job.datasource, jobId: job.jobId, ...verified })

    expect(job.jobId).toBeNull()
    expect([...tinybird.imports, ...tinybird.deletes]).toEqual([])
    expect(await ledgerRow()).toMatchObject({ status: 'done', jobId: null })
  })

  it('runs the count queries on the query client and without client retries', async () => {
    const run = await seedRun('totals', '2099-12-10')
    const job = await importToTinybird(deps(), run, () => false)
    const queries = fakeTinybird(matching(discoveredRun('totals', '2099-12-10', RUN_1)))

    await verifyImport({ ...deps(), tinybirdQueries: queries }, run, job)

    expect(tinybird.sql).toEqual([])
    expect(queries.sql).toEqual([expect.objectContaining({ withRetry: false })])
  })

  it('reports a count mismatch in Tinybird apart from a failed check, so it can be retried', async () => {
    const run = await seedRun('countries', '2099-12-10')
    tinybird.answer = () => [{ rows: run.rows, downloadsCount: 28, purls: run.packages }]

    const error = await importAndVerify(run).catch((err) => err)

    expect(error).toBeInstanceOf(CountMismatchError)
    expect(error.message).toBe(
      'package_downloads_daily_countries downloadsCount: Tinybird has 28, _SUCCESS says 29',
    )
  })

  it('fails the check when Tinybird quarantined rows', async () => {
    const run = await seedRun('companies', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'done', quarantine_rows: 3, invalid_lines: 0 }

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Tinybird quarantined 3 rows and rejected 0 lines'),
    )
  })

  it('fails the check when the Tinybird job ends with an error', async () => {
    const run = await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'error', error: 'replace_condition is invalid' }

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Tinybird job job-1 failed: replace_condition is invalid'),
    )
    expect(await listUnfinishedJobs(qx, run)).toEqual([])
  })

  it('leaves a cancelled Tinybird job retryable', async () => {
    const run = await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'cancelled' }

    const error = await importAndVerify(run).catch((err) => err)

    expect(error).toBeInstanceOf(TinybirdJobError)
    expect(error).not.toBeInstanceOf(VerificationError)
    expect(await listUnfinishedJobs(qx, run)).toEqual([])
  })

  it('fails the import when the Tinybird job outlives the timeout', async () => {
    const run = await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'working' }

    await expect(importAndVerify(run)).rejects.toThrow(
      'Timeout waiting for job job-1 to complete after 60000ms',
    )
  })

  it('fails before calling Tinybird when the Parquet row count differs from _SUCCESS', async () => {
    const run = await seedRun('totals', '2099-12-10', {}, { rows: 5 })

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Parquet row count: the file has 5, _SUCCESS says 4'),
    )
    expect(tinybird.imports).toEqual([])
  })

  it('rejects a file with two packages for one purl and then imports a newer run of that day', async () => {
    const day = '2099-01-05'
    const shared = { ...PARQUET_DATA, lfxPurl: Array(4).fill('pkg:npm/a') }
    const rejected = await seedRun('versions', day, {}, { data: shared })

    const error = await importAndVerify(rejected).catch((err) => err)
    expect(error).toEqual(
      new VerificationError(
        'The file has more than one Scarf package for 1 purls, for example pkg:npm/a: a and b',
      ),
    )
    expect(tinybird.imports).toEqual([])
    await markFailed(qx, rejected, error.message)
    expect(await listRunsToImport(qx, 20)).toEqual([])

    const newer = await seedRun('versions', day, {}, {}, RUN_2)
    await supersedeOlderPendingRuns(qx, [day])
    const job = await importToTinybird(deps(), newer, () => false)
    const verified = await verifyImport(deps(), newer, job)
    await markDone(qx, newer, { datasource: job.datasource, jobId: job.jobId, ...verified })

    expect(tinybird.imports[0].options.replaceCondition).toBe('toYYYYMMDD(date) = 20990105')
    expect(await ledgerStatuses(qx)).toEqual({
      [`versions ${day} ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
      [`versions ${day} ${RUN_2}`]: { status: 'done', supersededBy: null },
    })
    expect(await listRunsToImport(qx, 20)).toEqual([])
  })

  it.each([
    ['distinct purls', { packages: 3 }, 'Parquet distinct purls: the file has 2, _SUCCESS says 3'],
    [
      'downloads',
      { downloadsCount: 30 },
      'Parquet downloadsCount: the file has 29, _SUCCESS says 30',
    ],
  ])('fails before calling Tinybird when the %s differ from _SUCCESS', async (_, counts, error) => {
    const run = await seedRun('totals', '2099-12-10', counts)

    await expect(importAndVerify(run)).rejects.toThrow(new VerificationError(error))
    expect(tinybird.imports).toEqual([])
  })

  it('fails before calling Tinybird when the Parquet file misses a column', async () => {
    const run = await seedRun(
      'companies',
      '2099-12-10',
      {},
      { columns: ['packageId', 'lfxPurl', 'lfxRepoDocker', 'date', 'downloadsCount'] },
    )

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Parquet file is missing columns: companyId, domain'),
    )
    expect(tinybird.imports).toEqual([])
  })

  describe.each(['totals', 'versions', 'countries', 'companies'] as const)(
    'download splits of %s',
    (table) => {
      it.each([
        ['an older file without the splits', TABLE_TARGETS[table].columns],
        ['a file with the splits', [...TABLE_TARGETS[table].columns, ...DOWNLOAD_SPLIT_COLUMNS]],
      ])('imports %s', async (_, columns) => {
        const run = await seedRun(table, '2099-12-10', {}, { columns })

        await importAndVerify(run)

        expect(tinybird.imports).toEqual([
          expect.objectContaining({
            name: TABLE_TARGETS[table].importDatasource,
            options: expect.objectContaining({ mode: 'replace', format: 'parquet' }),
          }),
        ])
      })

      it('fails before calling Tinybird when a split has empty values', async () => {
        const run = await seedRun(
          table,
          '2099-12-10',
          {},
          {
            columns: [...TABLE_TARGETS[table].columns, ...DOWNLOAD_SPLIT_COLUMNS],
            nullCounts: { downloadsDatacenter: 1 },
          },
        )

        await expect(importAndVerify(run)).rejects.toThrow(
          new VerificationError('Parquet column downloadsDatacenter has empty values'),
        )
        expect(tinybird.imports).toEqual([])
      })
    },
  )

  it.each([
    ['another day', dateValues('2099-12-09'), '2099-12-09'],
    ['two days', [...dateValues('2099-12-10', 3), ...dateValues('2099-12-11', 1)], '2099-12-11'],
  ])('fails before calling Tinybird when the file has rows of %s', async (_, date, other) => {
    const run = await seedRun('totals', '2099-12-10', {}, { data: { ...PARQUET_DATA, date } })

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError(`Parquet file has rows of ${other}, not of 2099-12-10`),
    )
    expect(tinybird.imports).toEqual([])
  })

  it.each([
    ['the footer counts empty values', { nullCounts: { date: 1 } }],
    [
      'the footer has no count and the column has empty values',
      { nullCounts: { date: null }, data: { ...PARQUET_DATA, date: [1, null, 1, 1] } },
    ],
  ])('fails before calling Tinybird when %s', async (_, parquet) => {
    const run = await seedRun('totals', '2099-12-10', {}, parquet)

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Parquet column date has empty values'),
    )
    expect(tinybird.imports).toEqual([])
  })

  it('imports a file without null counts when every required value is set', async () => {
    const run = await seedRun(
      'totals',
      '2099-12-10',
      {},
      { nullCounts: { date: null, lfxPurl: 2 } },
    )

    await importAndVerify(run)

    expect(tinybird.imports).toHaveLength(1)
  })

  it('checks the uniques rollup after replacing downloaders', async () => {
    const run = await seedRun('downloaders', '2099-12-10', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques_ds')
        ? [{ rows: 1, purls: 1 }]
        : [{ rows: run.rows, downloadsCount: null, purls: run.packages }]

    await expect(importAndVerify(run)).rejects.toThrow(
      new CountMismatchError(
        'package_downloads_daily_uniques_ds distinct purls: Tinybird has 1, _SUCCESS says 2',
      ),
    )
  })

  it.each([
    ['the row count of the whole datasource', { row_count: 1_000_003 }],
    ['no statistics', undefined],
  ])('appends company attributes when the Tinybird job reports %s', async (_, statistics) => {
    const run = await seedRun(
      'company_attributes',
      '2099-12-10',
      { rows: 3, downloadsCount: null, packages: null },
      { columns: FULL_COMPANY_COLUMNS },
    )
    tinybird.job = { id: 'job-1', status: 'done', statistics }

    const verified = await importAndVerify(run)
    await markDone(qx, run, { datasource: 'scarf_companies', jobId: 'job-1', ...verified })

    expect(verified).toEqual({ importedRows: null, importedDownloadsCount: null })
    expect(tinybird.imports[0].options).toEqual({
      mode: 'append',
      format: 'parquet',
      replaceCondition: undefined,
    })
    expect(tinybird.sql).toEqual([])
    expect(await ledgerRow()).toMatchObject({ status: 'done', importedRows: null })
  })

  it.each([
    ['an older company file with only the first columns', TABLE_TARGETS.company_attributes.columns],
    ['a company file with the later attributes', FULL_COMPANY_COLUMNS],
  ])('appends %s to scarf_companies', async (_, columns) => {
    const run = await seedRun(
      'company_attributes',
      '2099-12-10',
      { rows: 3, downloadsCount: null, packages: null },
      { columns },
    )

    await importAndVerify(run)

    expect(tinybird.imports).toEqual([
      expect.objectContaining({
        name: 'scarf_companies',
        options: { mode: 'append', format: 'parquet', replaceCondition: undefined },
      }),
    ])
  })

  it('asks Tinybird for full company rows only before an older company file', async () => {
    const older = await seedRun(
      'company_attributes',
      '2099-12-10',
      { rows: 3, downloadsCount: null, packages: null },
      { columns: TABLE_TARGETS.company_attributes.columns },
    )
    await precheckParquet(store, tinybird, older)
    expect(tinybird.sql.map((query) => query.sql)).toEqual([FULL_COMPANY_ROWS_SQL])

    await cleanupFixtures(qx)
    const full = await seedRun(
      'company_attributes',
      '2099-12-11',
      { rows: 3, downloadsCount: null, packages: null },
      { columns: FULL_COMPANY_COLUMNS },
    )
    await precheckParquet(store, tinybird, full)
    expect(tinybird.sql).toEqual([])
  })

  it('fails an older company file before calling Tinybird once full company rows exist', async () => {
    const run = await seedRun(
      'company_attributes',
      '2099-12-10',
      { rows: 3, downloadsCount: null, packages: null },
      { columns: TABLE_TARGETS.company_attributes.columns },
    )
    tinybird.answer = () => [{ rows: 2, downloadsCount: null, purls: null }]

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError(
        'Parquet file has no scarfTopCompany column, and scarf_companies already has rows ' +
          'with it; re-export the day',
      ),
    )
    expect(tinybird.imports).toEqual([])
  })

  it('fails an append when Tinybird rejected lines', async () => {
    const run = await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done', quarantine_rows: 0, invalid_lines: 1 }

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Tinybird quarantined 0 rows and rejected 1 lines'),
    )
  })
})
