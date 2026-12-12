import { describe, expect, it } from 'vitest'

import { cascadeSql, isWithinTtl, replaceCondition, verificationSql } from '../tables'

describe('replaceCondition', () => {
  it.each(['totals', 'versions', 'countries', 'companies', 'downloaders'] as const)(
    'replaces only the daily partition of %s',
    (table) => {
      expect(replaceCondition(table, '2026-12-10')).toBe('toYYYYMMDD(date) = 20261210')
    },
  )

  it('appends company attributes instead of replacing', () => {
    expect(replaceCondition('company_attributes', '2026-12-10')).toBeUndefined()
  })

  it('rejects a malformed day', () => {
    expect(() => replaceCondition('totals', "2026-12-10' OR 1=1")).toThrow('Invalid day')
  })
})

describe('verificationSql', () => {
  it('sums downloads for tables that have them', () => {
    expect(verificationSql('companies', '2026-12-10')).toBe(
      'SELECT count() AS rows, toUInt64(sum(downloadsCount)) AS downloadsCount, ' +
        'uniqExact(packageId) AS packages FROM package_downloads_daily_companies ' +
        'WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
  })

  it('counts rows and packages only for downloaders', () => {
    expect(verificationSql('downloaders', '2026-12-10')).toBe(
      'SELECT count() AS rows, NULL AS downloadsCount, uniqExact(packageId) AS packages ' +
        'FROM package_downloaders_daily_landing WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
  })
})

describe('cascadeSql', () => {
  it('checks the uniques rollup after a downloaders replace', () => {
    expect(cascadeSql('downloaders', '2026-12-10')).toBe(
      'SELECT count() AS rows, uniqExact(packageId) AS packages ' +
        'FROM package_downloads_daily_uniques_ds WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
    expect(cascadeSql('totals', '2026-12-10')).toBeUndefined()
  })
})

describe('isWithinTtl', () => {
  it('stops row checks once the 7 day landing TTL has passed', () => {
    expect(isWithinTtl('downloaders', '2026-12-05', new Date('2026-12-11T23:59:59Z'))).toBe(true)
    expect(isWithinTtl('downloaders', '2026-12-05', new Date('2026-12-12T00:00:00Z'))).toBe(false)
    expect(isWithinTtl('totals', '2020-01-01', new Date('2026-12-12T00:00:00Z'))).toBe(true)
  })
})
