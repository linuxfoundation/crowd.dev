import { afterEach, describe, expect, test, vi } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import type { SnowflakeExportJob } from '@crowd/snowflake'

import { processGithubOrgsJob } from './githubOrgsJob'

const SPDX = 'a0941000002wBz9AAE'

const JOB = {
  id: 42,
  platform: 'pcc-github',
  sourceName: 'itx-github-orgs',
  s3Path: 's3://bucket/pcc-github/itx-github-orgs/2026/12/21/batch_0.parquet',
  exportStartedAt: new Date('2026-12-21T02:00:00Z'),
} as SnowflakeExportJob

function exportOf(rows: Record<string, unknown>[]) {
  return {
    async *streamParquetRows() {
      yield* rows
    },
  }
}

function unreadableExport() {
  return {
    // eslint-disable-next-line require-yield
    async *streamParquetRows(): AsyncGenerator<Record<string, unknown>> {
      throw new Error('file not found')
    },
  }
}

function jobStore() {
  return {
    markCompleted: vi.fn().mockResolvedValue(undefined),
    markFailed: vi.fn().mockResolvedValue(undefined),
    releaseClaim: vi.fn().mockResolvedValue(undefined),
  }
}

function database(select = vi.fn().mockResolvedValue([]), exportFiles = 1) {
  const selectOne = vi.fn().mockResolvedValue({ files: exportFiles, lastFiles: 1 })
  return { select, selectOne } as unknown as QueryExecutor & { select: typeof select }
}

afterEach(() => {
  vi.unstubAllEnvs()
})

describe('processGithubOrgsJob', () => {
  test('completes the job with the rows it read and the ones it dropped', async () => {
    const metadataStore = jobStore()
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX },
      { GITHUB_ORG: 'elisa-tech', PROJECT_ID: 'a092M00001IfTnRQAV' },
      { GITHUB_ORG: null, PROJECT_ID: SPDX },
    ])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, qx: database(), dryRun: false })

    expect(metadataStore.markCompleted).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ transformedCount: 2, skippedCount: 1 }),
    )
    expect(metadataStore.releaseClaim).not.toHaveBeenCalled()
  })

  test('releases the job instead of completing it on a dry run of the sync', async () => {
    const metadataStore = jobStore()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, qx: database(), dryRun: true })

    expect(metadataStore.releaseClaim).toHaveBeenCalledWith(JOB.id)
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })

  test('marks the job as failed when the export cannot be read', async () => {
    const metadataStore = jobStore()

    await processGithubOrgsJob(JOB, {
      s3Service: unreadableExport(),
      metadataStore,
      qx: database(),
      dryRun: false,
    })

    expect(metadataStore.markFailed).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ message: 'file not found' }),
      expect.anything(),
    )
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })

  test('releases the job when the export cannot be read on a dry run of the sync', async () => {
    const metadataStore = jobStore()

    await processGithubOrgsJob(JOB, {
      s3Service: unreadableExport(),
      metadataStore,
      qx: database(),
      dryRun: true,
    })

    expect(metadataStore.releaseClaim).toHaveBeenCalledWith(JOB.id)
    expect(metadataStore.markFailed).not.toHaveBeenCalled()
  })

  test('checks the orgs against CDP when the step is switched on', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const qx = database()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, PROJECT_NAME: 'SPDX' }])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, qx, dryRun: false })

    expect(qx.select).toHaveBeenCalledWith(
      expect.stringContaining('FROM segments'),
      expect.objectContaining({ pccProjectIds: [SPDX] }),
    )
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('leaves CDP alone when the step is switched off', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'off')
    const metadataStore = jobStore()
    const qx = database()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, qx, dryRun: false })

    expect(qx.select).not.toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('leaves the checks out when the export came in several files', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const qx = database(undefined, 2)
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, qx, dryRun: false })

    expect(qx.select).not.toHaveBeenCalled()
    expect(metadataStore.markCompleted).toHaveBeenCalled()
  })

  test('marks the job as failed when CDP cannot be read', async () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')
    const metadataStore = jobStore()
    const qx = database(vi.fn().mockRejectedValue(new Error('connection lost')))
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, qx, dryRun: false })

    expect(metadataStore.markFailed).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ message: 'connection lost' }),
      expect.anything(),
    )
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })
})
