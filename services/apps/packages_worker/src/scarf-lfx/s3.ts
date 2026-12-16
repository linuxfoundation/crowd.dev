import { zstdCompressSync, zstdDecompressSync } from 'node:zlib'

import { GetObjectCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { ParquetReader } from '@dsnp/parquetjs'
import { PARQUET_COMPRESSION_METHODS } from '@dsnp/parquetjs/dist/lib/compression'
import { ColumnChunkExt } from '@dsnp/parquetjs/dist/lib/declare'

import { S3Location, ScarfLfxS3Config } from './types'

// The export writes ZSTD, which parquetjs has no codec for.
PARQUET_COMPRESSION_METHODS.ZSTD = {
  deflate: (value) => zstdCompressSync(value),
  inflate: async (value) => zstdDecompressSync(value),
}

export type ParquetColumns = Record<string, unknown[]>

export interface ParquetInfo {
  rows: number
  columns: string[]
  // Null when the file has no null count for the column.
  nullCounts: Record<string, number | null>
}

export interface ObjectStore {
  // Keys come in lexicographic order; startAfter skips every key up to and including it.
  listKeys(bucket: string, prefix: string, startAfter?: string): AsyncGenerator<string>
  getText(bucket: string, key: string): Promise<string>
  presignGet(bucket: string, key: string, ttlSec: number): Promise<string>
  inspectParquet(bucket: string, key: string): Promise<ParquetInfo>
  // Yields the columns of one row group at a time, with null for missing values.
  readParquetColumns(bucket: string, key: string, columns: string[]): AsyncGenerator<ParquetColumns>
}

export function parseS3Uri(uri: string): S3Location {
  const match = /^s3:\/\/([^/]+)\/?(.*)$/.exec(uri)
  if (!match) throw new Error(`Invalid S3 URI: ${uri}`)
  return { bucket: match[1], prefix: match[2].replace(/\/+$/, '') }
}

export function toS3Uri(bucket: string, key: string): string {
  return `s3://${bucket}/${key}`
}

export function createS3Client(config: ScarfLfxS3Config): S3Client {
  return new S3Client({
    region: config.region,
    endpoint: config.endpoint,
    forcePathStyle: config.endpoint !== undefined,
    credentials: { accessKeyId: config.accessKeyId, secretAccessKey: config.secretAccessKey },
  })
}

// A column chunk starts with its dictionary. parquetjs reads that on its own and always asks for
// 10 MB, so the whole chunk is declared as data pages, which makes it one read of the exact size.
function withDictionaryInline(chunk: ColumnChunkExt): ColumnChunkExt {
  const meta = chunk.meta_data
  if (!meta || !Number(meta.dictionary_page_offset ?? 0)) return chunk
  return {
    ...chunk,
    meta_data: {
      ...meta,
      data_page_offset: meta.dictionary_page_offset,
      dictionary_page_offset: undefined,
    },
  } as ColumnChunkExt
}

export function inspectFooter(reader: ParquetReader): ParquetInfo {
  const schema = reader.getSchema()
  const columns = Object.keys(schema.fields)
  const rowGroups = reader.metadata?.row_groups ?? []
  const countNulls = (column: string): number | null => {
    if (schema.findField(column).dLevelMax === 0) return 0
    let nulls = 0
    for (const { columns: chunks } of rowGroups) {
      const meta = chunks.find((c) => c.meta_data?.path_in_schema.join('.') === column)?.meta_data
      const count = meta?.statistics?.null_count
      if (count === undefined || count === null) return null
      nulls += Number(count)
    }
    return nulls
  }
  return {
    rows: Number(reader.getRowCount()),
    columns,
    nullCounts: Object.fromEntries(columns.map((column) => [column, countNulls(column)])),
  }
}

// Parquet stores no value for a null, only a definition level below the column's maximum.
export async function* readColumns(
  reader: ParquetReader,
  columns: string[],
): AsyncGenerator<ParquetColumns> {
  const schema = reader.getSchema()
  const { envelopeReader, metadata } = reader
  if (!envelopeReader || !metadata) throw new Error('Parquet reader is not open')
  for (let rowGroup = 0; rowGroup < metadata.row_groups.length; rowGroup++) {
    const data = await Promise.all(
      columns.map((column) =>
        envelopeReader.readColumnChunk(
          schema,
          withDictionaryInline(envelopeReader.getColumn(column, rowGroup)),
        ),
      ),
    )
    yield Object.fromEntries(
      columns.map((column, i) => {
        const { values, dlevels } = data[i]
        if (!values || !dlevels) throw new Error(`Parquet column ${column} is missing`)
        const { dLevelMax } = schema.findField(column)
        let next = 0
        return [column, dlevels.map((level) => (level === dLevelMax ? values[next++] : null))]
      }),
    )
  }
}

export function createObjectStore(s3: S3Client): ObjectStore {
  return {
    async *listKeys(bucket, prefix, startAfter) {
      let continuationToken: string | undefined
      do {
        const page = await s3.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: prefix,
            StartAfter: startAfter,
            ContinuationToken: continuationToken,
          }),
        )
        for (const obj of page.Contents ?? []) {
          if (obj.Key) yield obj.Key
        }
        continuationToken = page.IsTruncated ? page.NextContinuationToken : undefined
      } while (continuationToken)
    },

    async getText(bucket, key) {
      const response = await s3.send(new GetObjectCommand({ Bucket: bucket, Key: key }))
      if (!response.Body) throw new Error(`Empty body for s3://${bucket}/${key}`)
      return response.Body.transformToString('utf-8')
    },

    async presignGet(bucket, key, ttlSec) {
      return getSignedUrl(s3, new GetObjectCommand({ Bucket: bucket, Key: key }), {
        expiresIn: ttlSec,
      })
    },

    async inspectParquet(bucket, key) {
      const reader = await ParquetReader.openS3(s3, { Bucket: bucket, Key: key })
      try {
        return inspectFooter(reader)
      } finally {
        await reader.close()
      }
    },

    async *readParquetColumns(bucket, key, columns) {
      const reader = await ParquetReader.openS3(s3, { Bucket: bucket, Key: key })
      try {
        yield* readColumns(reader, columns)
      } finally {
        await reader.close()
      }
    },
  }
}
