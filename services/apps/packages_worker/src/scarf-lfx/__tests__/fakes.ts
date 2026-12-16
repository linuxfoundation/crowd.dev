import { TinybirdJob, TinybirdJobResponse, TinybirdJobStatus } from '@crowd/database'

import { TinybirdApi, TinybirdQueryApi } from '../importer'
import { ObjectStore, ParquetColumns } from '../s3'

export interface FakeParquet {
  rows: number
  columns: string[]
  nullCounts: Record<string, number | null>
  data: ParquetColumns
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
    async *listKeys(bucket, prefix) {
      const keys = [...objects.keys()]
        .filter((k) => k.startsWith(`${bucket}/`))
        .map((k) => k.slice(bucket.length + 1))
        .filter((k) => k.startsWith(prefix))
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
      return { rows: file.rows, columns: file.columns, nullCounts: file.nullCounts }
    },
    async *readParquetColumns(bucket, key) {
      const file = parquet.get(`${bucket}/${key}`)
      if (!file) throw new Error(`NoSuchKey: ${bucket}/${key}`)
      yield file.data
    },
  }
}

export interface ImportCall {
  name: string
  url: string
  options: { mode: 'append' | 'replace'; format?: string; replaceCondition?: string }
  withRetry?: boolean
}

export interface WaitCall {
  jobId: string
  pollMs: number
  timeoutMs: number
}

export interface FakeTinybird extends TinybirdApi, TinybirdQueryApi {
  imports: ImportCall[]
  waits: WaitCall[]
  sql: { sql: string; withRetry?: boolean }[]
  job: TinybirdJob
  earlierJobs: Record<string, TinybirdJobStatus[]>
  answer: (sql: string) => Record<string, unknown>[]
}

export function fakeTinybird(answer: (sql: string) => Record<string, unknown>[]): FakeTinybird {
  const fake: FakeTinybird = {
    imports: [],
    waits: [],
    sql: [],
    job: {
      id: 'job-1',
      status: 'done',
      quarantine_rows: 0,
      invalid_lines: 0,
      statistics: { row_count: 4 },
    },
    earlierJobs: {},
    answer,
    async getJob(jobId) {
      const status = fake.earlierJobs[jobId]?.shift()
      return status ? { id: jobId, status } : null
    },
    async importDatasourceFromUrl(name, url, options, withRetry) {
      fake.imports.push({ name, url, options, withRetry })
      return {
        id: 'job-1',
        job_id: 'job-1',
        job_url: 'https://tb.test/v0/jobs/job-1',
        status: 'waiting',
      } as TinybirdJobResponse
    },
    async waitForJobCompletion(jobId, pollMs = 5000, timeoutMs = 300000) {
      fake.waits.push({ jobId, pollMs, timeoutMs })
      if (fake.job.status === 'error') {
        throw new Error(`Tinybird job ${jobId} failed: ${fake.job.error || 'Unknown error'}`)
      }
      if (fake.job.status !== 'done') {
        throw new Error(`Timeout waiting for job ${jobId} to complete after ${timeoutMs}ms`)
      }
      return fake.job
    },
    async executeSql<T>(
      sql: string,
      _params?: Record<string, unknown>,
      withRetry?: boolean,
    ): Promise<T> {
      fake.sql.push({ sql, withRetry })
      return { data: fake.answer(sql) } as T
    },
  }
  return fake
}
