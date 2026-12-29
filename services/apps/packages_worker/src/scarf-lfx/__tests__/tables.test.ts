import { readFileSync } from 'fs'
import { resolve } from 'path'

import { ParquetReader } from '@dsnp/parquetjs'
import { describe, expect, it } from 'vitest'

import { MAX_JOBS_PER_IMPORT } from '../retryPolicy'
import { inspectFooter } from '../s3'
import {
  DOWNLOAD_SPLIT_COLUMNS,
  FULL_COMPANY_ROWS_SQL,
  FULL_COMPANY_ROW_COLUMN,
  LANDING_TTL_DAYS,
  TABLE_TARGETS,
  REEXPORT_WINDOW_DAYS,
  cascadeSql,
  nonNullColumns,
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
        'uniqExact(purl) AS purls FROM package_downloads_daily_companies ' +
        'WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
  })

  it('counts rows and purls only for downloaders', () => {
    expect(verificationSql('downloaders', '2026-12-10')).toBe(
      'SELECT count() AS rows, NULL AS downloadsCount, uniqExact(purl) AS purls ' +
        'FROM package_downloaders_daily_landing WHERE toYYYYMMDD(date) = 20261210 FORMAT JSON',
    )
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

describe('download split columns', () => {
  const tinybird = (file: string) =>
    readFileSync(resolve(__dirname, '../../../../../libs/tinybird', file), 'utf8')
  const SPLIT_TABLES = ['totals', 'versions', 'countries', 'companies'] as const

  it.each(SPLIT_TABLES)('imports the splits of %s without requiring them', (table) => {
    const target = TABLE_TARGETS[table]
    expect(target.optionalColumns).toEqual(DOWNLOAD_SPLIT_COLUMNS)
    for (const column of DOWNLOAD_SPLIT_COLUMNS) {
      expect(target.columns).not.toContain(column)
    }
  })

  it('checks the splits for nulls only when the file has them', () => {
    const oldFile = [...TABLE_TARGETS.totals.columns]
    expect(nonNullColumns('totals', oldFile)).toEqual(['date', 'downloadsCount'])
    expect(nonNullColumns('totals', [...oldFile, ...DOWNLOAD_SPLIT_COLUMNS])).toEqual([
      'date',
      'downloadsCount',
      ...DOWNLOAD_SPLIT_COLUMNS,
    ])
  })

  it.each(SPLIT_TABLES)('stores the splits of %s in Tinybird with 0 as default', (table) => {
    const name = `package_downloads_daily_${table}`
    const landing = tinybird(`datasources/${name}_import.datasource`)
    const stored = tinybird(`datasources/${name}.datasource`)
    const pipe = tinybird(`pipes/${name}_MV.pipe`)
    for (const column of DOWNLOAD_SPLIT_COLUMNS) {
      expect(landing).toContain(`\`${column}\` UInt64 \`json:$.${column}\` DEFAULT 0`)
      expect(stored).toContain(`\`${column}\` UInt64 DEFAULT 0`)
      expect(pipe).toMatch(new RegExp(`^\\s+${column},?$`, 'm'))
    }
  })
})

describe('company attributes', () => {
  const schema = readFileSync(
    resolve(__dirname, '../../../../../libs/tinybird/datasources/scarf_companies.datasource'),
    'utf8',
  )
  const columns = [...schema.matchAll(/^ {4}`(\w+)` (.+?) `json:[^`]+`(.*?),?$/gm)].map(
    ([, name, type, rest]) => ({ name, type, rest }),
  )
  const laterColumns = columns.filter(
    ({ name }) => !TABLE_TARGETS.company_attributes.columns.includes(name),
  )

  // Two made-up companies in the schema of a Scarf export file: one with every value, one with none.
  it('stores every column of a Scarf export file', async () => {
    const reader = await ParquetReader.openFile(resolve(__dirname, 'company_attributes.parquet'))
    const info = inspectFooter(reader)
    await reader.close()

    expect(info.rows).toBe(2)
    expect(info.columns).toEqual(columns.map(({ name }) => name))
    for (const column of nonNullColumns('company_attributes', info.columns)) {
      expect(info.nullCounts[column], column).toBe(0)
    }
  })

  it('requires only the columns that older company files have too', () => {
    expect(TABLE_TARGETS.company_attributes.columns).toEqual([
      'companyId',
      'name',
      'domain',
      'updatedAt',
    ])
    expect(columns.slice(0, 4).map(({ name }) => name)).toEqual(
      TABLE_TARGETS.company_attributes.columns,
    )
  })

  it('leaves the later columns null or [] in rows of an older file', () => {
    expect(laterColumns.length).toBeGreaterThan(0)
    for (const { name, type, rest } of laterColumns) {
      const empty = type.startsWith('Nullable(') || rest.trim() === 'DEFAULT []'
      expect(empty, name).toBe(true)
    }
  })

  it('keeps the Fortune 500 and Forbes Global 2000 ranks as nullable numbers', () => {
    const ranks = laterColumns.filter(({ name }) => name.endsWith('Ranking'))
    expect(ranks.map(({ name, type }) => [name, type])).toEqual([
      ['fortuneRanking', 'Nullable(UInt16)'],
      ['forbesRanking', 'Nullable(UInt16)'],
    ])
  })

  it('finds full rows by a later column that older files leave null', () => {
    expect(laterColumns.find(({ name }) => name === FULL_COMPANY_ROW_COLUMN)?.type).toBe(
      'Nullable(Bool)',
    )
    expect(FULL_COMPANY_ROWS_SQL).toBe(
      'SELECT count() AS rows, NULL AS downloadsCount, NULL AS purls ' +
        'FROM scarf_companies WHERE isNotNull(scarfTopCompany) FORMAT JSON',
    )
  })
})
