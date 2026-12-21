import { LfxTable } from './types'

// Scarf re-exports a day for up to this long after it. The landing TTL in Tinybird must be longer.
export const REEXPORT_WINDOW_DAYS = 7
export const LANDING_TTL_DAYS = REEXPORT_WINDOW_DAYS * 2
export const DISCOVERY_WINDOW_DAYS = REEXPORT_WINDOW_DAYS * 2

export const PACKAGE_COLUMNS = ['packageId', 'lfxPurl', 'lfxRepoDocker']

export interface TableTarget {
  // Receives the file. For the package tables, materialized views fill datasource from it.
  importDatasource: string
  datasource: string
  columns: string[]
  optionalColumns?: string[]
  mode: 'replace' | 'append'
  hasDownloadsCount: boolean
  hasPackages: boolean
  cascadeDatasource?: string
}

// Each pair adds up to downloadsCount. Tinybird stores 0 in all four for an older file without
// them, so all 0 means the day was not split.
export const DOWNLOAD_SPLIT_COLUMNS = [
  'downloadsBot',
  'downloadsNonBot',
  'downloadsDatacenter',
  'downloadsNonDatacenter',
]

export const TABLE_TARGETS: Record<LfxTable, TableTarget> = {
  totals: {
    importDatasource: 'package_downloads_daily_totals_import',
    datasource: 'package_downloads_daily_totals',
    columns: [...PACKAGE_COLUMNS, 'date', 'downloadsCount'],
    optionalColumns: DOWNLOAD_SPLIT_COLUMNS,
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  versions: {
    importDatasource: 'package_downloads_daily_versions_import',
    datasource: 'package_downloads_daily_versions',
    columns: [...PACKAGE_COLUMNS, 'date', 'version', 'downloadsCount'],
    optionalColumns: DOWNLOAD_SPLIT_COLUMNS,
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  countries: {
    importDatasource: 'package_downloads_daily_countries_import',
    datasource: 'package_downloads_daily_countries',
    columns: [...PACKAGE_COLUMNS, 'date', 'country', 'downloadsCount'],
    optionalColumns: DOWNLOAD_SPLIT_COLUMNS,
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  companies: {
    importDatasource: 'package_downloads_daily_companies_import',
    datasource: 'package_downloads_daily_companies',
    columns: [...PACKAGE_COLUMNS, 'date', 'companyId', 'domain', 'downloadsCount'],
    optionalColumns: DOWNLOAD_SPLIT_COLUMNS,
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  downloaders: {
    importDatasource: 'package_downloaders_daily_import',
    datasource: 'package_downloaders_daily_landing',
    columns: [...PACKAGE_COLUMNS, 'date', 'downloaderKey'],
    mode: 'replace',
    hasDownloadsCount: false,
    hasPackages: true,
    cascadeDatasource: 'package_downloads_daily_uniques_ds',
  },
  company_attributes: {
    importDatasource: 'scarf_companies',
    datasource: 'scarf_companies',
    columns: ['companyId', 'name', 'domain', 'updatedAt'],
    mode: 'append',
    hasDownloadsCount: false,
    hasPackages: false,
  },
}

export const FULL_COMPANY_ROW_COLUMN = 'scarfTopCompany'

export const FULL_COMPANY_ROWS_SQL =
  `SELECT count() AS rows, NULL AS downloadsCount, NULL AS purls ` +
  `FROM ${TABLE_TARGETS.company_attributes.datasource} ` +
  `WHERE isNotNull(${FULL_COMPANY_ROW_COLUMN}) FORMAT JSON`

// Every column but the package IDs, which have a default in Tinybird.
export function requiredColumns(table: LfxTable): string[] {
  return TABLE_TARGETS[table].columns.filter((column) => !PACKAGE_COLUMNS.includes(column))
}

export function nonNullColumns(table: LfxTable, fileColumns: string[]): string[] {
  const optional = (TABLE_TARGETS[table].optionalColumns ?? []).filter((column) =>
    fileColumns.includes(column),
  )
  return [...requiredColumns(table), ...optional]
}

export function dayKey(day: string): string {
  if (!/^\d{4}-\d{2}-\d{2}$/.test(day)) throw new Error(`Invalid day: ${day}`)
  return day.replace(/-/g, '')
}

export function replaceCondition(table: LfxTable, day: string): string | undefined {
  return TABLE_TARGETS[table].mode === 'replace' ? `toYYYYMMDD(date) = ${dayKey(day)}` : undefined
}

export function verificationSql(table: LfxTable, day: string): string {
  const target = TABLE_TARGETS[table]
  const downloads = target.hasDownloadsCount ? 'toUInt64(sum(downloadsCount))' : 'NULL'
  const purls = target.hasPackages ? 'uniqExact(purl)' : 'NULL'
  return (
    `SELECT count() AS rows, ${downloads} AS downloadsCount, ${purls} AS purls ` +
    `FROM ${target.datasource} WHERE toYYYYMMDD(date) = ${dayKey(day)} FORMAT JSON`
  )
}

export function cascadeSql(table: LfxTable, day: string): string | undefined {
  const target = TABLE_TARGETS[table]
  if (!target.cascadeDatasource) return undefined
  return (
    `SELECT count() AS rows, uniqExact(purl) AS purls ` +
    `FROM ${target.cascadeDatasource} WHERE toYYYYMMDD(date) = ${dayKey(day)} FORMAT JSON`
  )
}
