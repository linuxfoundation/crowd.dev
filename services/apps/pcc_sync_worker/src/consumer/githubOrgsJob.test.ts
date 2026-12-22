import { describe, expect, test, vi } from 'vitest'

import type { SnowflakeExportJob } from '@crowd/snowflake'

import { processGithubOrgsJob } from './githubOrgsJob'

const SPDX = 'a0941000002wBz9AAE'

const JOB = {
  id: 42,
  platform: 'pcc-github',
  sourceName: 'itx-github-orgs',
  s3Path: 's3://bucket/pcc-github/itx-github-orgs/2026/12/21/batch_0.parquet',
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

describe('processGithubOrgsJob', () => {
  test('completes the job with the rows it read and the ones it dropped', async () => {
    const metadataStore = jobStore()
    const s3Service = exportOf([
      { GITHUB_ORG: 'spdx', PROJECT_ID: SPDX },
      { GITHUB_ORG: 'elisa-tech', PROJECT_ID: 'a092M00001IfTnRQAV' },
      { GITHUB_ORG: null, PROJECT_ID: SPDX },
    ])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, dryRun: false })

    expect(metadataStore.markCompleted).toHaveBeenCalledWith(
      JOB.id,
      expect.objectContaining({ transformedCount: 2, skippedCount: 1 }),
    )
    expect(metadataStore.releaseClaim).not.toHaveBeenCalled()
  })

  test('releases the job instead of completing it on a dry run of the sync', async () => {
    const metadataStore = jobStore()
    const s3Service = exportOf([{ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX }])

    await processGithubOrgsJob(JOB, { s3Service, metadataStore, dryRun: true })

    expect(metadataStore.releaseClaim).toHaveBeenCalledWith(JOB.id)
    expect(metadataStore.markCompleted).not.toHaveBeenCalled()
  })

  test('marks the job as failed when the export cannot be read', async () => {
    const metadataStore = jobStore()

    await processGithubOrgsJob(JOB, {
      s3Service: unreadableExport(),
      metadataStore,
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
      dryRun: true,
    })

    expect(metadataStore.releaseClaim).toHaveBeenCalledWith(JOB.id)
    expect(metadataStore.markFailed).not.toHaveBeenCalled()
  })
})
