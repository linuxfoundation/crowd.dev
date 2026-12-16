import {
  TINYBIRD_JOB_LIST_LIMIT,
  TinybirdJob,
  TinybirdJobError,
  TinybirdJobResponse,
  TinybirdJobStatus,
} from '@crowd/database'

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
    async *listKeys(bucket, prefix, startAfter = '') {
      const keys = [...objects.keys()]
        .filter((k) => k.startsWith(`${bucket}/`))
        .map((k) => k.slice(bucket.length + 1))
        .filter((k) => k.startsWith(prefix) && k > startAfter)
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

export interface DeleteCall {
  name: string
  condition: string
  withRetry?: boolean
}

export interface WaitCall {
  jobId: string
  pollMs: number
  timeoutMs: number
}

export interface FakeTinybird extends TinybirdApi, TinybirdQueryApi {
  imports: ImportCall[]
  deletes: DeleteCall[]
  waits: WaitCall[]
  sql: { sql: string; withRetry?: boolean }[]
  listed: { status?: TinybirdJobStatus; createdAfter?: Date }[]
  job: TinybirdJob
  earlierJobs: Record<string, TinybirdJobStatus[]>
  // What GET /v0/jobs returns, filtered by status and capped like Tinybird.
  workspaceJobs: TinybirdJob[]
  // Thrown by the next request that would start a job.
  requestError: unknown
  answer: (sql: string) => Record<string, unknown>[]
}

export function fakeTinybird(answer: (sql: string) => Record<string, unknown>[]): FakeTinybird {
  async function startJob(jobId: string) {
    const error = fake.requestError
    fake.requestError = undefined
    if (error) throw error
    return {
      id: jobId,
      job_id: jobId,
      job_url: `https://tb.test/v0/jobs/${jobId}`,
      status: 'waiting',
    }
  }
  const fake: FakeTinybird = {
    imports: [],
    deletes: [],
    waits: [],
    sql: [],
    listed: [],
    job: {
      id: 'job-1',
      status: 'done',
      quarantine_rows: 0,
      invalid_lines: 0,
      statistics: { row_count: 4 },
    },
    earlierJobs: {},
    workspaceJobs: [],
    requestError: undefined,
    answer,
    async getJob(jobId) {
      const status = fake.earlierJobs[jobId]?.shift()
      return status ? { id: jobId, status } : null
    },
    async listJobs(filters) {
      fake.listed.push(filters)
      return fake.workspaceJobs
        .filter((job) => !filters.status || job.status === filters.status)
        .slice(0, TINYBIRD_JOB_LIST_LIMIT)
    },
    async importDatasourceFromUrl(name, url, options, withRetry) {
      fake.imports.push({ name, url, options, withRetry })
      return startJob(`job-${fake.imports.length}`) as Promise<TinybirdJobResponse>
    },
    async deleteDatasource(name, condition, withRetry) {
      fake.deletes.push({ name, condition, withRetry })
      return startJob(`delete-${fake.deletes.length}`) as ReturnType<
        TinybirdApi['deleteDatasource']
      >
    },
    async waitForJobCompletion(jobId, pollMs = 5000, timeoutMs = 300000) {
      fake.waits.push({ jobId, pollMs, timeoutMs })
      if (fake.job.status === 'error' || fake.job.status === 'cancelled') {
        const reason = fake.job.status === 'error' ? `failed: ${fake.job.error}` : 'was cancelled'
        throw new TinybirdJobError(`Tinybird job ${jobId} ${reason}`, fake.job)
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
