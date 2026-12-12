import { ObjectStore } from '../s3'

export interface FakeParquet {
  rows: number
  columns: string[]
}

export interface FakeObjectStore extends ObjectStore {
  objects: Map<string, string>
  parquet: Map<string, FakeParquet>
}

export function fakeObjectStore(): FakeObjectStore {
  const objects = new Map<string, string>()
  const parquet = new Map<string, FakeParquet>()
  return {
    objects,
    parquet,
    async *listKeys(bucket, prefix, startAfter) {
      const keys = [...objects.keys()]
        .filter((k) => k.startsWith(`${bucket}/`))
        .map((k) => k.slice(bucket.length + 1))
        .filter((k) => k.startsWith(prefix) && (!startAfter || k > startAfter))
        .sort()
      for (const key of keys) yield key
    },
    async getText(bucket, key) {
      const body = objects.get(`${bucket}/${key}`)
      if (body === undefined) throw new Error(`NoSuchKey: ${bucket}/${key}`)
      return body
    },
    async presignGet(bucket, key, ttlSec) {
      return `https://s3.test/${bucket}/${key}?X-Amz-Expires=${ttlSec}`
    },
    async inspectParquet(bucket, key) {
      const file = parquet.get(`${bucket}/${key}`)
      if (!file) throw new Error(`NoSuchKey: ${bucket}/${key}`)
      return { rows: file.rows, columns: file.columns }
    },
  }
}
