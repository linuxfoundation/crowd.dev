import { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import { DiscoveredRun, LfxTable, S3Location } from '../types'
import { FakeObjectStore } from './fakes'

export const FIXTURE_FROM_DAY = '2099-01-01'
export const LOCATION: S3Location = { bucket: 'lfx-test', prefix: 'lfx-aggregates' }

function exportedAtOf(exportId: string): string {
  const match = /^(\d{4})(\d{2})(\d{2})T(\d{2})(\d{2})(\d{2})Z/.exec(exportId)
  if (!match) return '2099-12-11T03:00:00Z'
  const [, y, mo, d, h, mi, s] = match
  return `${y}-${mo}-${d}T${h}:${mi}:${s}Z`
}

export function discoveredRun(
  table: LfxTable,
  day: string,
  exportId: string,
  overrides: Partial<DiscoveredRun> = {},
): DiscoveredRun {
  const runPrefix = `s3://lfx-test/lfx-aggregates/aggregation=${table}/date=${day}/run=${exportId}`
  return {
    day,
    table,
    exportId,
    dataUri: `${runPrefix}/data.parquet`,
    successUri: `${runPrefix}/_SUCCESS`,
    rows: 4,
    downloadsCount: 29,
    packages: 2,
    format: 'parquet',
    source: 'analytics.events_clean',
    job: 'data-utils lfx-aggregates-export',
    exportDurationMs: 1200,
    exportedAt: exportedAtOf(exportId),
    ...overrides,
  }
}

export async function ledgerStatuses(
  qx: QueryExecutor,
): Promise<Record<string, { status: string; supersededBy: string | null }>> {
  const rows: { key: string; status: string; supersededBy: string | null }[] = await qx.select(
    `SELECT table_name || ' ' || day::text || ' ' || export_id AS key, status,
            superseded_by AS "supersededBy"
     FROM scarf_lfx_import_ledger WHERE day >= $(from) ORDER BY key`,
    { from: FIXTURE_FROM_DAY },
  )
  return Object.fromEntries(
    rows.map((r) => [r.key, { status: r.status, supersededBy: r.supersededBy }]),
  )
}

export function marker(table: string, date: string, exportId: string, overrides = {}) {
  return {
    table,
    date,
    export_id: exportId,
    file: 'data.parquet',
    rows: 4,
    downloads_count: 29,
    packages: 2,
    duration_ms: 1200,
    format: 'parquet',
    source: 'analytics.events_clean',
    job: 'data-utils lfx-aggregates-export',
    created_at: '2026-12-11T03:00:05Z',
    ...overrides,
  }
}

export function putRun(
  store: FakeObjectStore,
  table: string,
  date: string,
  exportId: string,
  opts: { success?: boolean; marker?: Record<string, unknown>; root?: string } = {},
) {
  const runPrefix = `${opts.root ?? 'lfx-test/lfx-aggregates'}/aggregation=${table}/date=${date}/run=${exportId}`
  store.objects.set(`${runPrefix}/data.parquet`, 'PAR1')
  if (opts.success !== false) {
    store.objects.set(
      `${runPrefix}/_SUCCESS`,
      JSON.stringify({ ...marker(table, date, exportId), ...opts.marker }),
    )
  }
}
