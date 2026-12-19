import { LfxTable } from './types'

// Scarf re-exports a day for up to this long after it. The landing TTL in Tinybird must be longer.
export const REEXPORT_WINDOW_DAYS = 7
export const LANDING_TTL_DAYS = REEXPORT_WINDOW_DAYS * 2
export const DISCOVERY_WINDOW_DAYS = REEXPORT_WINDOW_DAYS * 2

export const PACKAGE_COLUMNS = ['packageId', 'lfxPurl', 'lfxRepoDocker']

// The columns every company file has. Newer exports add the optional attributes of
// scarf_companies, which Tinybird leaves empty when an older file lacks them.
const COMPANY_COLUMNS = ['companyId', 'name', 'domain', 'updatedAt']

export interface TableTarget {
  // Receives the file. For the package tables, materialized views fill datasource from it.
  importDatasource: string
  datasource: string
  columns: string[]
  mode: 'replace' | 'append'
  hasDownloadsCount: boolean
  hasPackages: boolean
  cascadeDatasource?: string
}

export const TABLE_TARGETS: Record<LfxTable, TableTarget> = {
  totals: {
    importDatasource: 'package_downloads_daily_totals_import',
    datasource: 'package_downloads_daily_totals',
    columns: [...PACKAGE_COLUMNS, 'date', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  versions: {
    importDatasource: 'package_downloads_daily_versions_import',
    datasource: 'package_downloads_daily_versions',
    columns: [...PACKAGE_COLUMNS, 'date', 'version', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  countries: {
    importDatasource: 'package_downloads_daily_countries_import',
    datasource: 'package_downloads_daily_countries',
    columns: [...PACKAGE_COLUMNS, 'date', 'country', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  companies: {
    importDatasource: 'package_downloads_daily_companies_import',
    datasource: 'package_downloads_daily_companies',
    columns: [...PACKAGE_COLUMNS, 'date', 'companyId', 'domain', 'downloadsCount'],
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
    columns: COMPANY_COLUMNS,
    mode: 'append',
    hasDownloadsCount: false,
    hasPackages: false,
  },
  // The companies Scarf changed since its last snapshot; the newest version of a company wins.
  company_snapshot: {
    importDatasource: 'scarf_companies',
    datasource: 'scarf_companies',
    columns: COMPANY_COLUMNS,
    mode: 'append',
    hasDownloadsCount: false,
    hasPackages: false,
  },
  // Daily snapshots, one day each; the newest day is the current state.
  funnel_stages: {
    importDatasource: 'scarf_funnel_stages',
    datasource: 'scarf_funnel_stages',
    columns: ['date', 'entityId', 'companyId', 'funnelStage', 'scarfScore'],
    mode: 'replace',
    hasDownloadsCount: false,
    hasPackages: false,
  },
  // Packages that share a purl are all kept, so the file is not checked for one package per purl.
  package_owners: {
    importDatasource: 'scarf_package_owners',
    datasource: 'scarf_package_owners',
    columns: [...PACKAGE_COLUMNS, 'date', 'entityId'],
    mode: 'replace',
    hasDownloadsCount: false,
    hasPackages: false,
  },
}

// Every column but the package IDs, which have a default in Tinybird.
export function requiredColumns(table: LfxTable): string[] {
  return TABLE_TARGETS[table].columns.filter((column) => !PACKAGE_COLUMNS.includes(column))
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
