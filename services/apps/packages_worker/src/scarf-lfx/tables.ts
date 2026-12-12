import { LfxTable } from './types'

export interface TableTarget {
  datasource: string
  columns: string[]
  mode: 'replace' | 'append'
  hasDownloadsCount: boolean
  hasPackages: boolean
  ttlDays?: number
  cascadeDatasource?: string
}

export const TABLE_TARGETS: Record<LfxTable, TableTarget> = {
  totals: {
    datasource: 'package_downloads_daily_totals',
    columns: ['packageId', 'date', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  versions: {
    datasource: 'package_downloads_daily_versions',
    columns: ['packageId', 'date', 'version', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  countries: {
    datasource: 'package_downloads_daily_countries',
    columns: ['packageId', 'date', 'country', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  companies: {
    datasource: 'package_downloads_daily_companies',
    columns: ['packageId', 'date', 'companyId', 'domain', 'downloadsCount'],
    mode: 'replace',
    hasDownloadsCount: true,
    hasPackages: true,
  },
  downloaders: {
    datasource: 'package_downloaders_daily_landing',
    columns: ['packageId', 'date', 'downloaderKey'],
    mode: 'replace',
    hasDownloadsCount: false,
    hasPackages: true,
    ttlDays: 7,
    cascadeDatasource: 'package_downloads_daily_uniques_ds',
  },
  company_attributes: {
    datasource: 'scarf_companies',
    columns: ['companyId', 'name', 'domain', 'updatedAt'],
    mode: 'append',
    hasDownloadsCount: false,
    hasPackages: false,
  },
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
  const packages = target.hasPackages ? 'uniqExact(packageId)' : 'NULL'
  return (
    `SELECT count() AS rows, ${downloads} AS downloadsCount, ${packages} AS packages ` +
    `FROM ${target.datasource} WHERE toYYYYMMDD(date) = ${dayKey(day)} FORMAT JSON`
  )
}

export function cascadeSql(table: LfxTable, day: string): string | undefined {
  const target = TABLE_TARGETS[table]
  if (!target.cascadeDatasource) return undefined
  return (
    `SELECT count() AS rows, uniqExact(packageId) AS packages ` +
    `FROM ${target.cascadeDatasource} WHERE toYYYYMMDD(date) = ${dayKey(day)} FORMAT JSON`
  )
}

export function isWithinTtl(table: LfxTable, day: string, now: Date): boolean {
  const ttlDays = TABLE_TARGETS[table].ttlDays
  if (ttlDays === undefined) return true
  const expiresAt = new Date(`${day}T00:00:00Z`).getTime() + ttlDays * 24 * 3600 * 1000
  return now.getTime() < expiresAt
}
