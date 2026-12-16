import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import { LostClaimError, VerificationError } from '../errors'
import { ImportDeps, importToTinybird, precheckParquet, verifyImport } from '../importer'
import { claimRun, insertDiscoveredRuns, markDone } from '../ledger'
import { TABLE_TARGETS } from '../tables'
import { DiscoveredRun, LedgerRun, LfxTable } from '../types'
import { FakeObjectStore, FakeTinybird, fakeObjectStore, fakeTinybird } from './fakes'
import { FIXTURE_FROM_DAY, discoveredRun } from './fixtures'

// Integration test: hits the running packages-db. Skipped automatically when any of
// the DB env vars are missing, matching osv/__tests__/reconcileOsvRanges.integration.test.ts.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const RUN_1 = '20261211T030000Z-aaaa0001'
const NOW = new Date('2099-12-11T12:00:00Z')

async function cleanupFixtures(qx: QueryExecutor): Promise<void> {
  await qx.result(`DELETE FROM scarf_lfx_import_ledger WHERE day >= $(from)`, {
    from: FIXTURE_FROM_DAY,
  })
}

function matching(run: DiscoveredRun) {
  return (sql: string) => {
    if (sql.includes('package_downloads_daily_uniques_ds'))
      return [{ rows: 2, packages: run.packages }]
    return [{ rows: run.rows, downloadsCount: run.downloadsCount, packages: run.packages }]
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
      presignTtlSec: 7200,
      jobTimeoutSec: 60,
      jobPollMs: 5000,
      now: () => NOW,
    }
  }

  async function seedRun(
    table: LfxTable,
    day: string,
    overrides: Partial<DiscoveredRun> = {},
    parquet: { rows?: number; columns?: string[] } = {},
  ): Promise<LedgerRun> {
    const run = discoveredRun(table, day, RUN_1, overrides)
    await insertDiscoveredRuns(qx, [run])
    store.parquet.set(run.dataUri.replace('s3://', ''), {
      rows: parquet.rows ?? run.rows,
      columns: parquet.columns ?? TABLE_TARGETS[table].columns,
    })
    tinybird = fakeTinybird(matching(run))
    return (await claimRun(qx, { table, day, exportId: RUN_1 })) as LedgerRun
  }

  // The steps importScarfLfxRun runs, one activity each, without the Temporal wrapper.
  async function importAndVerify(run: LedgerRun) {
    await precheckParquet(store, run)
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
        name: 'package_downloads_daily_totals',
        url: `https://s3.test/lfx-test/lfx-aggregates/aggregation=totals/date=2099-12-10/run=${RUN_1}/data.parquet?X-Amz-Expires=7200`,
        options: {
          mode: 'replace',
          format: 'parquet',
          replaceCondition: 'toYYYYMMDD(date) = 20991210',
        },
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

    await expect(importToTinybird(deps(), run, () => true)).rejects.toThrow(
      'Stopped waiting for job job-1',
    )
    expect(await ledgerRow()).toMatchObject({ status: 'importing', jobId: 'job-1' })
  })

  it('does not start a Tinybird job once the claim was taken over', async () => {
    const stale = await seedRun('totals', '2099-12-10')
    await new Promise((resolve) => setTimeout(resolve, 5))
    await claimRun(qx, { table: 'totals', day: '2099-12-10', exportId: RUN_1 })

    await expect(importToTinybird(deps(), stale, () => false)).rejects.toThrow(LostClaimError)
    expect(tinybird.imports).toEqual([])
  })

  it('fails the check when Tinybird has fewer downloads than _SUCCESS', async () => {
    const run = await seedRun('countries', '2099-12-10')
    tinybird.answer = () => [{ rows: run.rows, downloadsCount: 28, packages: run.packages }]

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError(
        'package_downloads_daily_countries downloadsCount: Tinybird has 28, _SUCCESS says 29',
      ),
    )
  })

  it('fails the check when Tinybird quarantined rows', async () => {
    const run = await seedRun('companies', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'done', quarantine_rows: 3, invalid_lines: 0 }

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Tinybird quarantined 3 rows and rejected 0 lines'),
    )
  })

  it('fails the import when the Tinybird job errors', async () => {
    const run = await seedRun('totals', '2099-12-10')
    tinybird.job = { id: 'job-1', status: 'error', error: 'replace_condition is invalid' }

    await expect(importAndVerify(run)).rejects.toThrow(
      'Tinybird job job-1 failed: replace_condition is invalid',
    )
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

  it('fails before calling Tinybird when the Parquet file misses a column', async () => {
    const run = await seedRun(
      'companies',
      '2099-12-10',
      {},
      { columns: ['packageId', 'date', 'downloadsCount'] },
    )

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Parquet file is missing columns: companyId, domain'),
    )
    expect(tinybird.imports).toEqual([])
  })

  it('checks the uniques rollup after replacing downloaders', async () => {
    const run = await seedRun('downloaders', '2099-12-10', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques_ds')
        ? [{ rows: 1, packages: 1 }]
        : [{ rows: run.rows, downloadsCount: null, packages: run.packages }]

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError(
        'package_downloads_daily_uniques_ds packages: Tinybird has 1, _SUCCESS says 2',
      ),
    )
  })

  it('skips the landing row check for downloaders past the 7 day TTL', async () => {
    const run = await seedRun('downloaders', '2099-11-01', { downloadsCount: null })
    tinybird.answer = (sql) =>
      sql.includes('package_downloads_daily_uniques_ds')
        ? [{ rows: 2, packages: run.packages }]
        : [{ rows: 0, downloadsCount: null, packages: 0 }]

    await importAndVerify(run)

    expect(tinybird.imports[0].options.replaceCondition).toBe('toYYYYMMDD(date) = 20991101')
  })

  it('appends company attributes and confirms the row count from the Tinybird job', async () => {
    const run = await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done', statistics: { row_count: 3 } }

    expect(await importAndVerify(run)).toEqual({ importedRows: 3, importedDownloadsCount: null })
    expect(tinybird.imports[0].options).toEqual({
      mode: 'append',
      format: 'parquet',
      replaceCondition: undefined,
    })
    expect(tinybird.sql).toEqual([])
  })

  it('fails an append when Tinybird appended a different number of rows', async () => {
    const run = await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done', statistics: { row_count: 2 } }

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('scarf_companies appended rows: Tinybird has 2, _SUCCESS says 3'),
    )
  })

  it('fails an append when the Tinybird job reports no row count', async () => {
    const run = await seedRun('company_attributes', '2099-12-10', {
      rows: 3,
      downloadsCount: null,
      packages: null,
    })
    tinybird.job = { id: 'job-1', status: 'done' }

    await expect(importAndVerify(run)).rejects.toThrow(
      new VerificationError('Tinybird job has no statistics.row_count to confirm the append'),
    )
  })
})
