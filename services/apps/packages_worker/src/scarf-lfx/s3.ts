import { GetObjectCommand, ListObjectsV2Command, S3Client } from '@aws-sdk/client-s3'
import { getSignedUrl } from '@aws-sdk/s3-request-presigner'
import { ParquetReader } from '@dsnp/parquetjs'

import { S3Location, ScarfLfxS3Config } from './types'

export interface ObjectStore {
  listKeys(bucket: string, prefix: string, startAfter?: string): AsyncGenerator<string>
  getText(bucket: string, key: string): Promise<string>
  presignGet(bucket: string, key: string, ttlSec: number): Promise<string>
  inspectParquet(bucket: string, key: string): Promise<{ rows: number; columns: string[] }>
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

export function createObjectStore(s3: S3Client): ObjectStore {
  return {
    async *listKeys(bucket, prefix, startAfter) {
      let continuationToken: string | undefined
      do {
        const page = await s3.send(
          new ListObjectsV2Command({
            Bucket: bucket,
            Prefix: prefix,
            StartAfter: continuationToken ? undefined : startAfter,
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
  }
}
