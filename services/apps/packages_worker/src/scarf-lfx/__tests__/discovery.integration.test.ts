import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import { DiscoveryOptions, discoverRuns } from '../discovery'
import { claimRun, listRunsToImport, markDone } from '../ledger'
import { RunKey } from '../types'
import { FakeObjectStore, fakeObjectStore } from './fakes'
import { FIXTURE_FROM_DAY, LOCATION, ledgerStatuses, putRun } from './fixtures'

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
const RUN_3 = '20261211T150000Z-cccc0003'

function stopAfterMarkers(
  store: FakeObjectStore,
  markers: number,
  batchMarkers = 1,
): DiscoveryOptions {
  const read = countReads(store)
  return { batchMarkers, readBudgetMs: 1, now: () => (read.length >= markers ? 1 : 0) }
}

function failingSecondBatch(qx: QueryExecutor): QueryExecutor {
  let batches = 0
  const failing = Object.create(qx) as QueryExecutor
  failing.tx = (fn) => {
    batches++
    if (batches === 2) return Promise.reject(new Error('worker stopped'))
    return qx.tx(fn)
  }
  return failing
}

function keys(runs: RunKey[]): string[] {
  return runs.map((r) => `${r.table} ${r.day} ${r.exportId}`)
}

async function fixtureRunsToImport(qx: QueryExecutor): Promise<RunKey[]> {
  const runs = await listRunsToImport(qx, 1000)
  return runs.filter((run) => run.day >= FIXTURE_FROM_DAY)
}

async function importAll(qx: QueryExecutor): Promise<string[]> {
  const imported: string[] = []
  for (;;) {
    const runs = await fixtureRunsToImport(qx)
    if (runs.length === 0) return imported
    for (const key of runs) {
      const run = await claimRun(qx, key)
      if (!run) continue
      await markDone(qx, run, {
        datasource: 'package_downloads_daily_totals',
        jobId: `job ${keys([key])[0]}`,
        importedRows: 4,
        importedDownloadsCount: 29,
      })
      imported.push(...keys([key]))
    }
  }
}

function countReads(store: FakeObjectStore): string[] {
  const read: string[] = []
  const { getText } = store
  store.getText = (bucket, key) => {
    read.push(key)
    return getText(bucket, key)
  }
  return read
}

async function cleanupFixtures(qx: QueryExecutor): Promise<void> {
  await qx.result(`DELETE FROM scarf_lfx_import_ledger WHERE day >= $(from)`, {
    from: FIXTURE_FROM_DAY,
  })
}

describe.skipIf(!HAVE_DB)('discoverRuns', () => {
  let qx: QueryExecutor
  let store: FakeObjectStore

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

  it('records new runs once and skips unreadable markers', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'company_attributes', '2099-12-10', RUN_1, {
      marker: { downloads_count: null, packages: null },
    })
    putRun(store, 'versions', '2099-12-10', RUN_1, { marker: { export_id: RUN_2 } })

    const first = await discoverRuns(qx, store, LOCATION)
    const second = await discoverRuns(qx, store, LOCATION)

    expect(first).toEqual({ found: 3, inserted: 2, superseded: 0, invalid: 1, unread: [] })
    expect(second).toEqual({ found: 3, inserted: 0, superseded: 0, invalid: 1, unread: [] })
    expect(await ledgerStatuses(qx)).toEqual({
      [`company_attributes 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      [`totals 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
    })
  })

  it('skips a marker with an impossible date and records the other runs', async () => {
    putRun(store, 'totals', '2099-02-30', RUN_1)
    putRun(store, 'totals', '2099-12-10', RUN_1)

    expect(await discoverRuns(qx, store, LOCATION)).toEqual({
      found: 2,
      inserted: 1,
      superseded: 0,
      invalid: 1,
      unread: [],
    })
    expect(Object.keys(await ledgerStatuses(qx))).toEqual([`totals 2099-12-10 ${RUN_1}`])
  })

  it('supersedes the older pending run when a newer run of the same table and day appears', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    putRun(store, 'totals', '2099-12-10', RUN_2)

    const result = await discoverRuns(qx, store, LOCATION)

    expect(result).toEqual({ found: 2, inserted: 1, superseded: 1, invalid: 0, unread: [] })
    expect(await ledgerStatuses(qx)).toEqual({
      [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
      [`totals 2099-12-10 ${RUN_2}`]: { status: 'pending', supersededBy: null },
    })
  })
  it('reads a _SUCCESS marker only until its run is in the ledger', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    putRun(store, 'totals', '2099-12-10', RUN_2)
    const read = countReads(store)

    await discoverRuns(qx, store, LOCATION)
    await discoverRuns(qx, store, LOCATION)

    expect(read).toEqual([
      `lfx-aggregates/aggregation=totals/date=2099-12-10/run=${RUN_2}/_SUCCESS`,
    ])
  })

  it('finds a new run of a day 300 days before the newest one', async () => {
    putRun(store, 'totals', '2099-03-01', RUN_1)
    putRun(store, 'totals', '2099-12-26', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    expect(await importAll(qx)).toHaveLength(2)
    putRun(store, 'totals', '2099-03-01', RUN_2)

    const result = await discoverRuns(qx, store, LOCATION)

    expect(result).toEqual({ found: 3, inserted: 1, superseded: 0, invalid: 0, unread: [] })
    expect(await importAll(qx)).toEqual([`totals 2099-03-01 ${RUN_2}`])
    expect(await ledgerStatuses(qx)).toMatchObject({
      [`totals 2099-03-01 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
      [`totals 2099-03-01 ${RUN_2}`]: { status: 'done' },
    })
  })

  it('saves the newest days first and keeps them when the pass stops', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'totals', '2099-12-10', RUN_2)
    putRun(store, 'totals', '2099-12-10', RUN_3)
    putRun(store, 'totals', '2099-06-01', RUN_1)

    const first = await discoverRuns(qx, store, LOCATION, stopAfterMarkers(store, 3))

    expect(first).toEqual({
      found: 4,
      inserted: 3,
      superseded: 2,
      invalid: 0,
      unread: ['totals 2099-06-01'],
    })
    expect(await fixtureRunsToImport(qx)).toEqual([
      { table: 'totals', day: '2099-12-10', exportId: RUN_3 },
    ])
    const read = countReads(store)
    const second = await discoverRuns(qx, store, LOCATION)
    expect(second).toEqual({ found: 4, inserted: 1, superseded: 0, invalid: 0, unread: [] })
    expect(read).toEqual([
      `lfx-aggregates/aggregation=totals/date=2099-06-01/run=${RUN_1}/_SUCCESS`,
    ])
  })

  it('keeps the saved batches of a pass that fails, and never saves half a day', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'totals', '2099-12-09', RUN_1)
    putRun(store, 'totals', '2099-12-09', RUN_2)
    putRun(store, 'totals', '2099-12-08', RUN_1)

    await expect(
      discoverRuns(failingSecondBatch(qx), store, LOCATION, { batchMarkers: 1 }),
    ).rejects.toThrow('worker stopped')

    expect(Object.keys(await ledgerStatuses(qx))).toEqual([`totals 2099-12-10 ${RUN_1}`])
    const read = countReads(store)
    await discoverRuns(qx, store, LOCATION, { batchMarkers: 1 })
    expect(read).toHaveLength(3)
    expect(await importAll(qx)).toEqual([
      `totals 2099-12-10 ${RUN_1}`,
      `totals 2099-12-09 ${RUN_2}`,
      `totals 2099-12-08 ${RUN_1}`,
    ])
  })

  it('holds back an older pending run while a newer run of its day is unread', async () => {
    putRun(store, 'totals', '2099-06-01', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    putRun(store, 'totals', '2099-06-01', RUN_2)
    putRun(store, 'totals', '2099-12-10', RUN_1)

    const first = await discoverRuns(qx, store, LOCATION, stopAfterMarkers(store, 1))

    expect(first.unread).toEqual(['totals 2099-06-01'])
    expect(keys(await listRunsToImport(qx, 20, first.unread))).toEqual([
      `totals 2099-12-10 ${RUN_1}`,
    ])
    const second = await discoverRuns(qx, store, LOCATION)
    expect(keys(await listRunsToImport(qx, 20, second.unread))).toEqual([
      `totals 2099-12-10 ${RUN_1}`,
      `totals 2099-06-01 ${RUN_2}`,
    ])
  })

  it('holds back the day of a marker that could not be read', async () => {
    putRun(store, 'totals', '2099-06-01', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    putRun(store, 'totals', '2099-06-01', RUN_2)
    const { getText } = store
    store.getText = (bucket, key) =>
      key.includes(RUN_2) ? Promise.reject(new Error('read timed out')) : getText(bucket, key)

    const result = await discoverRuns(qx, store, LOCATION)

    expect(result).toEqual({
      found: 2,
      inserted: 0,
      superseded: 0,
      invalid: 0,
      unread: ['totals 2099-06-01'],
    })
    expect(await listRunsToImport(qx, 20, result.unread)).not.toContainEqual({
      table: 'totals',
      day: '2099-06-01',
      exportId: RUN_1,
    })
    store.getText = getText
    await discoverRuns(qx, store, LOCATION)
    expect(await importAll(qx)).toEqual([`totals 2099-06-01 ${RUN_2}`])
  })

  it('stops reading in the middle of a batch when the budget ends', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'totals', '2099-12-09', RUN_1)
    putRun(store, 'totals', '2099-12-08', RUN_1)

    const result = await discoverRuns(qx, store, LOCATION, stopAfterMarkers(store, 2, 100))

    expect(result).toEqual({
      found: 3,
      inserted: 2,
      superseded: 0,
      invalid: 0,
      unread: ['totals 2099-12-08'],
    })
  })

  it('leaves out held-back pending days before it applies the limit', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'totals', '2099-12-09', RUN_1)
    putRun(store, 'totals', '2099-12-08', RUN_1)
    await discoverRuns(qx, store, LOCATION)

    expect(keys(await listRunsToImport(qx, 2, ['totals 2099-12-10']))).toEqual([
      `totals 2099-12-09 ${RUN_1}`,
      `totals 2099-12-08 ${RUN_1}`,
    ])
  })

  it('counts a held-back import that is still running against the limit', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'totals', '2099-12-09', RUN_1)
    putRun(store, 'totals', '2099-12-08', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    await claimRun(qx, { table: 'totals', day: '2099-12-08', exportId: RUN_1 })

    expect(keys(await listRunsToImport(qx, 2, ['totals 2099-12-08']))).toEqual([
      `totals 2099-12-08 ${RUN_1}`,
      `totals 2099-12-10 ${RUN_1}`,
    ])
  })

  it('counts a running older import of a held-back day with a newer pending run', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'totals', '2099-12-09', RUN_1)
    putRun(store, 'totals', '2099-12-08', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    await claimRun(qx, { table: 'totals', day: '2099-12-08', exportId: RUN_1 })
    putRun(store, 'totals', '2099-12-08', RUN_2)
    await discoverRuns(qx, store, LOCATION)
    putRun(store, 'totals', '2099-12-08', RUN_3)
    putRun(store, 'versions', '2099-12-10', RUN_1)

    const result = await discoverRuns(qx, store, LOCATION, stopAfterMarkers(store, 1))

    expect(result.unread).toEqual(['totals 2099-12-08'])
    expect(keys(await listRunsToImport(qx, 2, result.unread))).toEqual([
      `totals 2099-12-08 ${RUN_1}`,
      `totals 2099-12-10 ${RUN_1}`,
    ])
  })

  it('imports only the newest of several runs of a day, once, across batches', async () => {
    for (const run of [RUN_1, RUN_2, RUN_3]) putRun(store, 'totals', '2099-12-10', run)
    putRun(store, 'versions', '2099-12-10', RUN_1)

    await discoverRuns(qx, store, LOCATION, stopAfterMarkers(store, 3))
    const firstImports = await importAll(qx)
    await discoverRuns(qx, store, LOCATION, { batchMarkers: 1 })
    const secondImports = await importAll(qx)

    expect([...firstImports, ...secondImports].sort()).toEqual([
      `totals 2099-12-10 ${RUN_3}`,
      `versions 2099-12-10 ${RUN_1}`,
    ])
  })

  it('never lets an older run found later replace a newer imported one', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_2)
    await discoverRuns(qx, store, LOCATION)
    expect(await importAll(qx)).toEqual([`totals 2099-12-10 ${RUN_2}`])
    putRun(store, 'totals', '2099-12-10', RUN_1)

    await discoverRuns(qx, store, LOCATION)

    expect(await fixtureRunsToImport(qx)).toEqual([])
    expect(await claimRun(qx, { table: 'totals', day: '2099-12-10', exportId: RUN_1 })).toBeNull()
    expect(await ledgerStatuses(qx)).toEqual({
      [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
      [`totals 2099-12-10 ${RUN_2}`]: { status: 'done', supersededBy: null },
    })
  })

  it('reads no markers and queues no imports on a pass with nothing new', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    putRun(store, 'downloaders', '2099-01-10', RUN_1)
    await discoverRuns(qx, store, LOCATION)
    await importAll(qx)
    const read = countReads(store)

    const result = await discoverRuns(qx, store, LOCATION)

    expect(result).toEqual({ found: 2, inserted: 0, superseded: 0, invalid: 0, unread: [] })
    expect(read).toEqual([])
    expect(await fixtureRunsToImport(qx)).toEqual([])
  })
})
