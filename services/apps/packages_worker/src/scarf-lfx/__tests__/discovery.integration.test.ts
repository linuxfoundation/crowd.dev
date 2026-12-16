import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import { discoverRuns } from '../discovery'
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

    const first = await discoverRuns(qx, store, LOCATION, null)
    const second = await discoverRuns(qx, store, LOCATION, null)

    expect(first).toEqual({ found: 3, inserted: 2, superseded: 0, invalid: 1 })
    expect(second).toEqual({ found: 3, inserted: 0, superseded: 0, invalid: 1 })
    expect(await ledgerStatuses(qx)).toEqual({
      [`company_attributes 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
      [`totals 2099-12-10 ${RUN_1}`]: { status: 'pending', supersededBy: null },
    })
  })

  it('skips a marker with an impossible date and records the other runs', async () => {
    putRun(store, 'totals', '2099-02-30', RUN_1)
    putRun(store, 'totals', '2099-12-10', RUN_1)

    expect(await discoverRuns(qx, store, LOCATION, null)).toEqual({
      found: 2,
      inserted: 1,
      superseded: 0,
      invalid: 1,
    })
    expect(Object.keys(await ledgerStatuses(qx))).toEqual([`totals 2099-12-10 ${RUN_1}`])
  })

  it('supersedes the older pending run when a newer run of the same table and day appears', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    await discoverRuns(qx, store, LOCATION, null)
    putRun(store, 'totals', '2099-12-10', RUN_2)

    const result = await discoverRuns(qx, store, LOCATION, null)

    expect(result).toEqual({ found: 2, inserted: 1, superseded: 1, invalid: 0 })
    expect(await ledgerStatuses(qx)).toEqual({
      [`totals 2099-12-10 ${RUN_1}`]: { status: 'superseded', supersededBy: RUN_2 },
      [`totals 2099-12-10 ${RUN_2}`]: { status: 'pending', supersededBy: null },
    })
  })
  it('reads a _SUCCESS marker only until its run is in the ledger', async () => {
    putRun(store, 'totals', '2099-12-10', RUN_1)
    await discoverRuns(qx, store, LOCATION, null)
    putRun(store, 'totals', '2099-12-10', RUN_2)
    const read: string[] = []
    const { getText } = store
    store.getText = (bucket, key) => {
      read.push(key)
      return getText(bucket, key)
    }

    await discoverRuns(qx, store, LOCATION, null)
    await discoverRuns(qx, store, LOCATION, null)

    expect(read).toEqual([
      `lfx-aggregates/aggregation=totals/date=2099-12-10/run=${RUN_2}/_SUCCESS`,
    ])
  })

  it('finds a run of an older day only with a full scan', async () => {
    putRun(store, 'totals', '2099-12-01', RUN_1)
    putRun(store, 'totals', '2099-12-10', RUN_1)

    const recent = await discoverRuns(qx, store, LOCATION, '2099-12-05')
    const full = await discoverRuns(qx, store, LOCATION, null)

    expect(recent).toEqual({ found: 1, inserted: 1, superseded: 0, invalid: 0 })
    expect(full).toEqual({ found: 2, inserted: 1, superseded: 0, invalid: 0 })
  })
})
