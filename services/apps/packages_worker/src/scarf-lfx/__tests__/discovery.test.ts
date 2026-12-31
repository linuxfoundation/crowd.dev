import { describe, expect, it } from 'vitest'

import { listRunsWithSuccess, parseSuccessKey, parseSuccessMarker, planBatches } from '../discovery'
import { parseS3Uri } from '../s3'
import { LfxTable, RunLocation } from '../types'
import { fakeObjectStore } from './fakes'
import { LOCATION, marker, putRun } from './fixtures'

const RUN_1 = '20261211T030000Z-aaaa0001'
const RUN_2 = '20261211T090000Z-bbbb0002'

function runAt(table: LfxTable, date: string, exportId: string): RunLocation {
  return {
    table,
    day: date,
    exportId,
    successKey: `lfx-aggregates/aggregation=${table}/date=${date}/run=${exportId}/_SUCCESS`,
  }
}

describe('parseSuccessKey', () => {
  it('reads table, day and export id from a _SUCCESS key', () => {
    expect(
      parseSuccessKey(
        'lfx-aggregates',
        `lfx-aggregates/aggregation=companies/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
      ),
    ).toEqual(runAt('companies', '2026-12-10', RUN_1))
  })

  it('works when the prefix is a bare bucket', () => {
    expect(parseSuccessKey('', `aggregation=totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`)).toEqual(
      {
        table: 'totals',
        day: '2026-12-10',
        exportId: RUN_1,
        successKey: `aggregation=totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
      },
    )
  })

  it.each([
    ['a data file', `lfx-aggregates/aggregation=totals/date=2026-12-10/run=${RUN_1}/data.parquet`],
    ['an unknown table', `lfx-aggregates/aggregation=users/date=2026-12-10/run=${RUN_1}/_SUCCESS`],
    ['another prefix', `other/aggregation=totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`],
    ['a nested run', `lfx-aggregates/aggregation=totals/date=2026-12-10/run=${RUN_1}/x/_SUCCESS`],
    [
      'the layout without aggregation=',
      `lfx-aggregates/totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
    ],
    ['a malformed date', `lfx-aggregates/aggregation=totals/date=2026-1-10/run=${RUN_1}/_SUCCESS`],
  ])('ignores %s', (_, key) => {
    expect(parseSuccessKey('lfx-aggregates', key)).toBeNull()
  })
})

describe('parseSuccessMarker', () => {
  const run = runAt('totals', '2026-12-10', RUN_1)

  it('maps the _SUCCESS fields to a ledger run next to its data file', () => {
    expect(
      parseSuccessMarker(LOCATION, run, JSON.stringify(marker('totals', '2026-12-10', RUN_1))),
    ).toEqual({
      day: '2026-12-10',
      table: 'totals',
      exportId: RUN_1,
      dataUri: `s3://lfx-test/lfx-aggregates/aggregation=totals/date=2026-12-10/run=${RUN_1}/data.parquet`,
      successUri: `s3://lfx-test/lfx-aggregates/aggregation=totals/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
      rows: 4,
      downloadsCount: 29,
      packages: 2,
      format: 'parquet',
      source: 'analytics.events_clean',
      job: 'data-utils lfx-aggregates-export',
      exportDurationMs: 1200,
      exportedAt: '2026-12-11T03:00:05Z',
    })
  })

  it('accepts null counts for tables without downloads', () => {
    const body = JSON.stringify(
      marker('company_attributes', '2026-12-10', RUN_1, { downloads_count: null, packages: null }),
    )
    const parsed = parseSuccessMarker(
      LOCATION,
      runAt('company_attributes', '2026-12-10', RUN_1),
      body,
    )
    expect([parsed.downloadsCount, parsed.packages]).toEqual([null, null])
  })

  it.each([
    ['a different export id', { export_id: RUN_2 }, /does not match its path/],
    ['a different day', { date: '2026-12-09' }, /does not match its path/],
    ['a different table', { table: 'versions' }, /does not match its path/],
    ['a file outside the run prefix', { file: '../other/data.parquet' }, /inside the run prefix/],
    ['a bad created_at', { created_at: 'yesterday' }, /not a timestamp/],
    ['a non-parquet format', { format: 'csv' }, /parquet/],
    ['negative rows', { rows: -1 }, /rows/],
    ['no packages count', { packages: null }, /totals has no packages count/],
    ['no downloads_count', { downloads_count: null }, /totals has no downloads_count/],
  ])('rejects %s', (_, overrides, error) => {
    const body = JSON.stringify(marker('totals', '2026-12-10', RUN_1, overrides))
    expect(() => parseSuccessMarker(LOCATION, run, body)).toThrow(error)
  })

  it.each(['2026-99-99', '2026-02-30', '2025-02-29'])('rejects the impossible date %s', (date) => {
    const body = JSON.stringify(marker('totals', date, RUN_1))
    expect(() => parseSuccessMarker(LOCATION, runAt('totals', date, RUN_1), body)).toThrow(/date/i)
  })

  it('accepts a leap day', () => {
    const body = JSON.stringify(marker('totals', '2028-02-29', RUN_1))
    expect(parseSuccessMarker(LOCATION, runAt('totals', '2028-02-29', RUN_1), body).day).toBe(
      '2028-02-29',
    )
  })

  it('accepts downloaders without downloads_count, but not without packages', () => {
    const at = runAt('downloaders', '2026-12-10', RUN_1)
    const without = (overrides: object) =>
      JSON.stringify(marker('downloaders', '2026-12-10', RUN_1, overrides))

    expect(parseSuccessMarker(LOCATION, at, without({ downloads_count: null })).packages).toBe(2)
    expect(() => parseSuccessMarker(LOCATION, at, without({ packages: null }))).toThrow(
      /downloaders has no packages count/,
    )
  })
})

describe('listRunsWithSuccess', () => {
  it('lists the runs of all days that have a _SUCCESS marker', async () => {
    const store = fakeObjectStore()
    putRun(store, 'totals', '2021-01-05', RUN_1)
    putRun(store, 'totals', '2026-12-09', RUN_1)
    putRun(store, 'totals', '2026-12-10', RUN_1)
    putRun(store, 'totals', '2026-12-10', RUN_2, { success: false })
    putRun(store, 'downloaders', '2026-12-10', RUN_2)
    store.objects.set(
      `lfx-test/lfx-aggregates/aggregation=users/date=2026-12-10/run=${RUN_1}/_SUCCESS`,
      '{}',
    )

    const runs = await listRunsWithSuccess(store, LOCATION)

    expect(runs).toEqual([
      runAt('totals', '2021-01-05', RUN_1),
      runAt('totals', '2026-12-09', RUN_1),
      runAt('totals', '2026-12-10', RUN_1),
      runAt('downloaders', '2026-12-10', RUN_2),
    ])
  })

  it.each([
    ['a bare bucket', 's3://lfx-test', 'lfx-test'],
    ['a sub-prefix', 's3://lfx-test/exports/v2/', 'lfx-test/exports/v2'],
  ])('finds runs under %s', async (_, uri, root) => {
    const store = fakeObjectStore()
    putRun(store, 'versions', '2026-12-10', RUN_1, { root })

    const location = parseS3Uri(uri)
    const [run] = await listRunsWithSuccess(store, location)

    const key = `aggregation=versions/date=2026-12-10/run=${RUN_1}`
    expect(
      parseSuccessMarker(location, run, JSON.stringify(marker('versions', '2026-12-10', RUN_1))),
    ).toMatchObject({
      table: 'versions',
      day: '2026-12-10',
      dataUri: `s3://${root}/${key}/data.parquet`,
      successUri: `s3://${root}/${key}/_SUCCESS`,
    })
  })
})

describe('planBatches', () => {
  const RUN_3 = '20261211T150000Z-cccc0003'
  const label = (batches: RunLocation[][]) =>
    batches.map((batch) => batch.map((r) => `${r.table} ${r.day} ${r.exportId.slice(-1)}`))

  it('puts the newest days first and keeps all runs of a table and day in one batch', () => {
    const runs = [
      runAt('totals', '2026-01-05', RUN_1),
      runAt('downloaders', '2026-12-10', RUN_1),
      runAt('totals', '2026-12-10', RUN_1),
      runAt('totals', '2026-12-10', RUN_3),
      runAt('totals', '2026-12-10', RUN_2),
      runAt('totals', '2026-12-09', RUN_1),
    ]

    expect(label(planBatches(runs, 2))).toEqual([
      ['totals 2026-12-10 1', 'totals 2026-12-10 3', 'totals 2026-12-10 2'],
      ['downloaders 2026-12-10 1', 'totals 2026-12-09 1'],
      ['totals 2026-01-05 1'],
    ])
  })

  it('plans nothing when there is nothing new', () => {
    expect(planBatches([], 100)).toEqual([])
  })
})
