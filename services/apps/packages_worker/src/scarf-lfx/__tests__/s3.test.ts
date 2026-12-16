import { mkdtemp, rm } from 'node:fs/promises'
import { tmpdir } from 'node:os'
import { join } from 'node:path'

import { ParquetReader, ParquetSchema, ParquetWriter } from '@dsnp/parquetjs'
import { afterEach, beforeEach, describe, expect, it } from 'vitest'

import { readColumns } from '../s3'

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
})
