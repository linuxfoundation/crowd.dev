import { zstdCompressSync, zstdDecompressSync } from 'node:zlib'

import { GetObjectCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { ParquetReader } from '@dsnp/parquetjs'
import { PARQUET_COMPRESSION_METHODS } from '@dsnp/parquetjs/dist/lib/compression'

import { S3Location, ScarfLfxS3Config } from './types'

// The export writes ZSTD, which parquetjs has no codec for.
PARQUET_COMPRESSION_METHODS.ZSTD = {
  deflate: (value) => zstdCompressSync(value),
  inflate: async (value) => zstdDecompressSync(value),
}

export type ParquetColumns = Record<string, unknown[]>

export interface ObjectStore {
  listKeys(bucket: string, prefix: string): AsyncGenerator<string>
  getText(bucket: string, key: string): Promise<string>
  presignGet(bucket: string, key: string, ttlSec: number): Promise<string>
  inspectParquet(bucket: string, key: string): Promise<{ rows: number; columns: string[] }>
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

// Parquet stores no value for a null, only a definition level below the column's maximum.
export async function* readColumns(
  reader: ParquetReader,
  columns: string[],
): AsyncGenerator<ParquetColumns> {
  const schema = reader.getSchema()
  for (const rowGroup of reader.metadata?.row_groups ?? []) {
    const group = await reader.envelopeReader?.readRowGroup(
      schema,
      rowGroup,
      columns.map((column) => [column]),
    )
    yield Object.fromEntries(
      columns.map((column) => {
        const data = group?.columnData[column]
        if (!data?.values || !data.dlevels) throw new Error(`Parquet column ${column} is missing`)
        const { values, dlevels } = data
        const { dLevelMax } = schema.findField(column)
        let next = 0
        return [column, dlevels.map((level) => (level === dLevelMax ? values[next++] : null))]
      }),
    )
  }
}

export function createObjectStore(s3: S3Client): ObjectStore {
  return {
    async *listKeys(bucket, prefix) {
      let continuationToken: string | undefined
      do {
        const page = await s3.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: prefix,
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
        return {
          rows: Number(reader.getRowCount()),
          columns: Object.keys(reader.getSchema().fields),
        }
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
