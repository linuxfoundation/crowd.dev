import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { ParquetReader, ParquetSchema, ParquetWriter } from '@dsnp/parquetjs'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { ParquetColumns, inspectFooter, readColumns } from '../s3'

// 300 rows of packages pkg-0 to pkg-2, 100 each, written by DuckDB with ZSTD and dictionaries, which
// parquetjs cannot write. pkg-1 has no lfxPurl.
const DICTIONARY_FILE = Buffer.from(
  'UEFSMRUEFTYVOEwVBhUAAAAotS/9IBudAABYBQAAAHBrZy0wMTICAIAIEuUIFQAVIhU0LBXYBBUEFQYVBgAAKLUv' +
    '/SARiQAAAwAAANgEAQLIAQDIAQHIAQIVBBU0FTpMFQQVAAAAKLUv/SAapQAAcAkAAABwa2c6bnBtLzAyAQDAzS8V' +
    'ABUoFTosFdgEFQQVBhUGAAAotS/9IBShAAAJAAAAyAEByAEAyAEBAsgBAMgBARVAHBwAABwcAAAcHAAAAAEAAAMA' +
    'AApAgAAQIAAlAAAACAAhAEAAKAIECAAAAQAiFUAcHAAAHBwAABwcAAAAAIAgAEIAAAACAAACBAABAAAAIBACAgAA' +
    'AYAAAAAACIAVAhk8NQAYDWR1Y2tkYl9zY2hlbWEVBAAVDCUCGAlwYWNrYWdlSWQlAAAVDCUCGAdsZnhQdXJsJQAA' +
    'FtgEGRwZLCYAHBUMGRUEGRgJcGFja2FnZUlkFQwW2AQWlgEWqgEmWiYIHBgFcGtnLTIYBXBrZy0wFgAWBhgFcGtn' +
    'LTIYBXBrZy0wEREAJuQCFV4AACYAHBUMGRUEGRgHbGZ4UHVybBUMFtgEFpoBFrIBJoYCJrIBHBgJcGtnOm5wbS8y' +
    'GAlwa2c6bnBtLzAWyAEWBBgJcGtnOm5wbS8yGAlwa2c6bnBtLzAREQAmwgMVXgAAFrACFtgEJggW3AIAKChEdWNr' +
    'REIgdmVyc2lvbiB2MS41LjUgKGJ1aWxkIGQ4Y2RhYTMzZmQpGSwcAAAcAAAALQEAAFBBUjE=',
  'base64',
)

const text = (value: unknown) => value && String(value)

describe('readColumns', () => {
  let dir: string

  beforeEach(async () => {
    dir = await mkdtemp(join(tmpdir(), 'scarf-lfx-'))
  })

  afterEach(async () => {
    await rm(dir, { recursive: true })
  })

  it('reads ZSTD columns one row group at a time and keeps nulls in their row', async () => {
    const file = join(dir, 'data.parquet')
    const schema = new ParquetSchema({
      packageId: { type: 'UTF8', compression: 'ZSTD' as 'GZIP' },
      lfxPurl: { type: 'UTF8', compression: 'ZSTD' as 'GZIP', optional: true },
      downloadsCount: { type: 'INT64', compression: 'ZSTD' as 'GZIP' },
    })
    const writer = await ParquetWriter.openFile(schema, file, { rowGroupSize: 3 })
    for (const [packageId, lfxPurl, downloadsCount] of [
      ['a', null, 1],
      ['b', 'pkg:npm/b', 2],
      ['c', null, 3],
      ['d', 'pkg:npm/d', 4],
    ] as const) {
      await writer.appendRow({ packageId, downloadsCount, ...(lfxPurl && { lfxPurl }) })
    }
    await writer.close()

    const reader = await ParquetReader.openFile(file)
    const batches: unknown[] = []
    for await (const { packageId, lfxPurl } of readColumns(reader, ['packageId', 'lfxPurl'])) {
      batches.push({
        packageId: packageId.map(String),
        lfxPurl: lfxPurl.map((v) => v && String(v)),
      })
    }
    await reader.close()

    expect(batches).toEqual([
      { packageId: ['a', 'b', 'c'], lfxPurl: [null, 'pkg:npm/b', null] },
      { packageId: ['d'], lfxPurl: ['pkg:npm/d'] },
    ])
  })

  it('reads dictionary columns with one exact read each', async () => {
    const reader = await ParquetReader.openBuffer(DICTIONARY_FILE)
    const read = vi.spyOn(
      reader.envelopeReader as NonNullable<typeof reader.envelopeReader>,
      'read',
    )

    const batches: ParquetColumns[] = []
    for await (const columns of readColumns(reader, ['packageId', 'lfxPurl'])) batches.push(columns)

    expect(batches).toHaveLength(1)
    const [batch] = batches
    expect(
      [0, 99, 100, 200, 299].map((i) => [batch.packageId[i], batch.lfxPurl[i]].map(text)),
    ).toEqual([
      ['pkg-0', 'pkg:npm/0'],
      ['pkg-0', 'pkg:npm/0'],
      ['pkg-1', null],
      ['pkg-2', 'pkg:npm/2'],
      ['pkg-2', 'pkg:npm/2'],
    ])
    expect(batch.packageId).toHaveLength(300)
    expect(read.mock.calls.map(([offset, length]) => [offset, length])).toEqual([
      [4, 85],
      [89, 89],
    ])
  })
})

describe('inspectFooter', () => {
  it('reads the rows, columns and null counts without reading the data', async () => {
    const reader = await ParquetReader.openBuffer(DICTIONARY_FILE)

    expect(inspectFooter(reader)).toEqual({
      rows: 300,
      columns: ['packageId', 'lfxPurl'],
      nullCounts: { packageId: 0, lfxPurl: 100 },
    })
  })

  it('reports an unknown null count only for columns that can hold nulls', async () => {
    const reader = await ParquetReader.openBuffer(DICTIONARY_FILE)
    for (const { meta_data: meta } of reader.metadata?.row_groups[0].columns ?? []) {
      if (meta) meta.statistics = undefined
    }
    reader.getSchema().findField('packageId').dLevelMax = 0

    expect(inspectFooter(reader).nullCounts).toEqual({ packageId: 0, lfxPurl: null })
  })
})
