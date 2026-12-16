import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import {
  claimRun,
  insertDiscoveredRuns,
  listRunsToImport,
  markDone,
  markFailed,
  markImporting,
  releaseClaim,
  retryLater,
  supersedeOlderPendingRuns,
} from '../ledger'
import { RUN_MAX_ATTEMPTS } from '../retryPolicy'
import { LedgerRun, LfxTable, RunKey } from '../types'
import { FIXTURE_FROM_DAY, discoveredRun, ledgerStatuses } from './fixtures'

// Integration test: hits the running packages-db. Skipped automatically when any of
// the DB env vars are missing, matching osv/__tests__/reconcileOsvRanges.integration.test.ts.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const LIMIT = 20
const RUN_1 = '20261211T030000Z-aaaa0001'
const RUN_2 = '20261211T090000Z-bbbb0002'
const RUN_3 = '20261211T150000Z-cccc0003'

const importResult = {
  datasource: 'package_downloads_daily_totals',
  jobId: 'job-1',
  importedRows: 4,
  importedDownloadsCount: 29,
}

async function cleanupFixtures(qx: QueryExecutor): Promise<void> {
  await qx.result(`DELETE FROM scarf_lfx_import_ledger WHERE day >= $(from)`, {
    from: FIXTURE_FROM_DAY,
  })
}

function key(table: LfxTable, day: string, exportId: string): RunKey {
  return { table, day, exportId }
}

function keys(runs: RunKey[]): string[] {
  return runs.map((r) => `${r.table} ${r.day} ${r.exportId}`)
}

describe.skipIf(!HAVE_DB)('scarf_lfx_import_ledger', () => {
  let qx: QueryExecutor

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
  })

  describe('insertDiscoveredRuns', () => {
    it('records each table, day and run once', async () => {
      const run = discoveredRun('totals', '2099-12-10', RUN_1)
      await insertDiscoveredRuns(qx, [run])

      const insertedAgain = await insertDiscoveredRuns(qx, [run])

      expect(insertedAgain).toBe(0)
      expect(await ledgerStatuses(qx)).toEqual({
        [`totals 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      })
    })
  })

  describe('newest run wins', () => {
    it('supersedes older pending runs for the same table and day only', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-10', RUN_1),
        discoveredRun('totals', '2099-12-10', RUN_2),
        discoveredRun('versions', '2099-12-10', RUN_1),
        discoveredRun('totals', '2099-12-09', RUN_1),
      ])

      const superseded = await supersedeOlderPendingRuns(qx, ['2099-12-09', '2099-12-10'])

      expect(superseded).toBe(1)
      expect(await ledgerStatuses(qx)).toEqual({
        [`totals 2099-12-09 ${RUN_1}`]: { status: 'pending', supersededBy: null },
        [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
        [`totals 2099-12-10 ${RUN_2}`]: { status: 'pending', supersededBy: null },
        [`versions 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      })
    })

    it('lists and claims only the newest run of a table and day even before supersede ran', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-10', RUN_2),
        discoveredRun('totals', '2099-12-10', RUN_1),
      ])

      expect(keys(await listRunsToImport(qx, LIMIT))).toEqual([`totals 2099-12-10 ${RUN_2}`])
      expect(await claimRun(qx, key('totals', '2099-12-10', RUN_1))).toBeNull()
      expect((await claimRun(qx, key('totals', '2099-12-10', RUN_2)))?.exportId).toBe(RUN_2)
    })

    it('orders runs by the _SUCCESS created_at, not by the export_id text', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-12-10', 'run-b', { exportedAt: '2099-12-11T03:00:00Z' }),
        discoveredRun('totals', '2099-12-10', 'run-a', { exportedAt: '2099-12-11T09:00:00Z' }),
      ])

      await supersedeOlderPendingRuns(qx, ['2099-12-10'])

      expect(await ledgerStatuses(qx)).toEqual({
        'totals 2099-12-10 run-a': { status: 'pending', supersededBy: null },
        'totals 2099-12-10 run-b': { status: 'superseded', supersededBy: 'run-a' },
      })
      expect(keys(await listRunsToImport(qx, LIMIT))).toEqual(['totals 2099-12-10 run-a'])
    })

    it('does not re-import a done run', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await markDone(qx, run, importResult)

      expect(await listRunsToImport(qx, LIMIT)).toEqual([])
      expect(await claimRun(qx, key('totals', '2099-12-10', RUN_1))).toBeNull()
    })

    it('imports a newer run over a done run and then supersedes the done run', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const older = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await markDone(qx, older, importResult)

      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_2)])
      await supersedeOlderPendingRuns(qx, ['2099-12-10'])
      const newer = (await claimRun(qx, key('totals', '2099-12-10', RUN_2))) as LedgerRun

      expect(newer.exportId).toBe(RUN_2)
      expect((await ledgerStatuses(qx))[`totals 2099-12-10 ${RUN_1}`].status).toBe('done')

      await markDone(qx, newer, { ...importResult, jobId: 'job-2' })

      expect(await ledgerStatuses(qx)).toEqual({
        [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
        [`totals 2099-12-10 ${RUN_2}`]: { status: 'done', supersededBy: null },
      })
    })

    it('never claims an older failed run once a newer run exists', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const failed = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await markFailed(qx, failed, 'Tinybird down')
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_3)])
      await supersedeOlderPendingRuns(qx, ['2099-12-10'])

      expect(keys(await listRunsToImport(qx, LIMIT))).toEqual([`totals 2099-12-10 ${RUN_3}`])
      expect((await ledgerStatuses(qx))[`totals 2099-12-10 ${RUN_1}`]).toEqual({
        status: 'superseded',
        supersededBy: RUN_3,
      })
    })
  })

  describe('claims', () => {
    it('lists an in-flight run again and hands it to the next claim', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const abandoned = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await markImporting(qx, abandoned, 'package_downloads_daily_totals')
      await new Promise((resolve) => setTimeout(resolve, 5))

      expect(keys(await listRunsToImport(qx, LIMIT))).toEqual([`totals 2099-12-10 ${RUN_1}`])
      const reclaimed = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun

      expect(reclaimed.attempts).toBe(2)
      expect(await markDone(qx, abandoned, importResult)).toBe(false)
      expect(await markDone(qx, reclaimed, importResult)).toBe(true)
    })

    it('accepts a second markDone of the same job but not of another one', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await markDone(qx, run, importResult)

      expect(await markDone(qx, run, importResult)).toBe(true)
      expect(await markDone(qx, run, { ...importResult, jobId: 'job-2' })).toBe(false)
    })

    it('keeps ownership after the run passes through a Temporal payload', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      const fromPayload = JSON.parse(JSON.stringify(run)) as LedgerRun

      expect(typeof fromPayload.processingStartedAt).toBe('string')
      expect(await markImporting(qx, fromPayload, 'package_downloads_daily_totals')).toBe(true)
      expect(await markDone(qx, fromPayload, importResult)).toBe(true)
    })

    it('keeps a failed run out of the import list and records the error', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun

      expect(await markFailed(qx, run, 'rate limited')).toBe(true)

      expect(await listRunsToImport(qx, LIMIT)).toEqual([])
      expect(await claimRun(qx, key('totals', '2099-12-10', RUN_1))).toBeNull()
      const row = await qx.selectOne(
        `SELECT status, attempts, error->>'message' AS message FROM scarf_lfx_import_ledger
         WHERE day >= $(from)`,
        { from: FIXTURE_FROM_DAY },
      )
      expect(row).toEqual({ status: 'failed', attempts: 1, message: 'rate limited' })
    })

    it('tries a run again after a growing delay and fails it after the last attempt', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const runKey = key('totals', '2099-12-10', RUN_1)
      const delays: (number | null)[] = []
      const statuses: (string | null)[] = []

      for (let attempt = 1; attempt <= RUN_MAX_ATTEMPTS; attempt++) {
        const run = (await claimRun(qx, runKey)) as LedgerRun
        statuses.push(await retryLater(qx, run, 'Tinybird down'))
        const { delay } = await qx.selectOne(
          `SELECT round(extract(epoch FROM retry_at - NOW()) / 60)::int AS delay
           FROM scarf_lfx_import_ledger WHERE day >= $(from)`,
          { from: FIXTURE_FROM_DAY },
        )
        delays.push(delay)

        expect(await listRunsToImport(qx, LIMIT)).toEqual([])
        expect(await claimRun(qx, runKey)).toBeNull()
        await qx.result(
          `UPDATE scarf_lfx_import_ledger SET retry_at = NOW()
           WHERE day >= $(from) AND retry_at IS NOT NULL`,
          { from: FIXTURE_FROM_DAY },
        )
      }

      expect(delays).toEqual([5, 10, 20, 40, 80, 160, 320, 360, 360, null])
      expect(statuses).toEqual([...Array(RUN_MAX_ATTEMPTS - 1).fill('pending'), 'failed'])
      expect(await listRunsToImport(qx, LIMIT)).toEqual([])
    })

    it('does not touch a run that another claim took over', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const stale = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await new Promise((resolve) => setTimeout(resolve, 5))
      await claimRun(qx, key('totals', '2099-12-10', RUN_1))

      expect(await retryLater(qx, stale, 'Tinybird down')).toBeNull()
      expect((await ledgerStatuses(qx))[`totals 2099-12-10 ${RUN_1}`].status).toBe('claimed')
    })

    it('puts a cancelled run back to pending without counting the attempt', async () => {
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-12-10', RUN_1)])
      const run = (await claimRun(qx, key('totals', '2099-12-10', RUN_1))) as LedgerRun
      await markImporting(qx, run, 'package_downloads_daily_totals')

      expect(await releaseClaim(qx, run)).toBe(true)

      expect(keys(await listRunsToImport(qx, LIMIT))).toEqual([`totals 2099-12-10 ${RUN_1}`])
      const row = await qx.selectOne(
        `SELECT status, attempts FROM scarf_lfx_import_ledger WHERE day >= $(from)`,
        { from: FIXTURE_FROM_DAY },
      )
      expect(row).toEqual({ status: 'pending', attempts: 0 })
    })
  })

  describe('limit', () => {
    it('lists in-flight runs first, then the newest days', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-01-01', RUN_1),
        discoveredRun('totals', '2099-12-08', RUN_1),
        discoveredRun('totals', '2099-12-09', RUN_1),
        discoveredRun('totals', '2099-12-10', RUN_1),
        discoveredRun('versions', '2099-12-10', RUN_1),
      ])
      await claimRun(qx, key('totals', '2099-01-01', RUN_1))

      expect(keys(await listRunsToImport(qx, 4))).toEqual([
        `totals 2099-01-01 ${RUN_1}`,
        `totals 2099-12-10 ${RUN_1}`,
        `versions 2099-12-10 ${RUN_1}`,
        `totals 2099-12-09 ${RUN_1}`,
      ])
    })

    it('counts a table and day whose older run is still importing before newer days', async () => {
      await insertDiscoveredRuns(qx, [
        discoveredRun('totals', '2099-01-01', RUN_1),
        discoveredRun('totals', '2099-12-09', RUN_1),
        discoveredRun('totals', '2099-12-10', RUN_1),
      ])
      await claimRun(qx, key('totals', '2099-01-01', RUN_1))
      await insertDiscoveredRuns(qx, [discoveredRun('totals', '2099-01-01', RUN_2)])

      expect(keys(await listRunsToImport(qx, 2))).toEqual([
        `totals 2099-01-01 ${RUN_2}`,
        `totals 2099-12-10 ${RUN_1}`,
      ])
    })
  })
})
