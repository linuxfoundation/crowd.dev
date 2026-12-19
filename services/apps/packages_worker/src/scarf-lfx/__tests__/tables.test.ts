import { readFileSync } from 'fs'
import { resolve } from 'path'

import { describe, expect, it } from 'vitest'

import { MAX_JOBS_PER_IMPORT } from '../retryPolicy'
import {
  LANDING_TTL_DAYS,
  TABLE_TARGETS,
  REEXPORT_WINDOW_DAYS,
  cascadeSql,
  replaceCondition,
  verificationSql,
} from '../tables'

describe('replaceCondition', () => {
  it.each(['totals', 'versions', 'countries', 'companies', 'downloaders'] as const)(
    'replaces only the daily partition of %s',
    (table) => {
      expect(replaceCondition(table, '2026-12-10')).toBe('toYYYYMMDD(date) = 20261210')
    },
  )

  it.each(['funnel_stages', 'package_owners'] as const)(
    'replaces only the snapshot day of %s',
    (table) => {
      expect(replaceCondition(table, '2026-12-10')).toBe('toYYYYMMDD(date) = 20261210')
    },
  )

  it.each(['company_attributes', 'company_snapshot'] as const)(
    'appends %s to scarf_companies instead of replacing',
    (table) => {
      expect(replaceCondition(table, '2026-12-10')).toBeUndefined()
      expect(TABLE_TARGETS[table].importDatasource).toBe('scarf_companies')
    },
  )

  it('rejects a malformed day', () => {
    expect(() => replaceCondition('totals', "2026-12-10' OR 1=1")).toThrow('Invalid day')
  })
})

describe('verificationSql', () => {
  it('sums downloads for tables that have them', () => {
    expect(verificationSql('companies', '2026-12-10')).toBe(
      'SELECT count() AS rows, toUInt64(sum(downloadsCount)) AS downloadsCount, ' +
        'uniqExact(purl) AS purls FROM package_downloads_daily_companies ' +
        'WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
  })

  it('counts only rows for the snapshot tables', () => {
    expect(verificationSql('funnel_stages', '2026-12-10')).toBe(
      'SELECT count() AS rows, NULL AS downloadsCount, NULL AS purls ' +
        'FROM scarf_funnel_stages WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
    expect(verificationSql('package_owners', '2026-12-10')).toContain('FROM scarf_package_owners')
  })

  it('counts rows and purls only for downloaders', () => {
    expect(verificationSql('downloaders', '2026-12-10')).toBe(
      'SELECT count() AS rows, NULL AS downloadsCount, uniqExact(purl) AS purls ' +
        'FROM package_downloaders_daily_landing WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
  })
})

describe('company columns', () => {
  it('requires only the columns that older company files have too', () => {
    for (const table of ['company_attributes', 'company_snapshot'] as const) {
      expect(TABLE_TARGETS[table].columns).toEqual(['companyId', 'name', 'domain', 'updatedAt'])
    }
  })
})

describe('cascadeSql', () => {
  it('checks the uniques rollup after a downloaders replace', () => {
    expect(cascadeSql('downloaders', '2026-12-10')).toBe(
      'SELECT count() AS rows, uniqExact(purl) AS purls ' +
        'FROM package_downloads_daily_uniques_ds WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
    expect(cascadeSql('totals', '2026-12-10')).toBeUndefined()
  })
})

describe('jobs per import', () => {
  it.each(Object.keys(TABLE_TARGETS) as (keyof typeof TABLE_TARGETS)[])(
    'fits the jobs of %s into one import attempt',
    (table) => {
      const { datasource, cascadeDatasource } = TABLE_TARGETS[table]
      expect([datasource, cascadeDatasource].filter(Boolean).length).toBeLessThanOrEqual(
        MAX_JOBS_PER_IMPORT,
      )
    },
  )
})

describe('landing TTL', () => {
  it('keeps downloaders longer than Scarf may export a day again', () => {
    const datasource = readFileSync(
      resolve(
        __dirname,
        '../../../../../libs/tinybird/datasources/package_downloaders_daily_landing.datasource',
      ),
      'utf8',
    )
    expect(datasource).toContain(`toIntervalDay(${LANDING_TTL_DAYS})`)
    expect(LANDING_TTL_DAYS).toBeGreaterThan(REEXPORT_WINDOW_DAYS)
  })
})
