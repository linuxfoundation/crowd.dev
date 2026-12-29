import { describe, expect, test, vi } from 'vitest'

import type { PlatformFilter, SnowflakeExportJob } from '@crowd/snowflake'

import { claimNextJob } from './jobClaim'

const PLATFORMS = ['pcc', 'pcc-github']

function job(id: number, platform: string): SnowflakeExportJob {
  return { id, platform } as SnowflakeExportJob
}

function storeWithPending(pending: SnowflakeExportJob[]) {
  return {
    claimOldestPendingJob: vi.fn(async (filter?: PlatformFilter) => {
      const platforms = filter?.params.platforms as string[]
      return pending.find((candidate) => platforms.includes(candidate.platform)) ?? null
    }),
    releaseClaim: vi.fn().mockResolvedValue(undefined),
  }
}

describe('claimNextJob', () => {
  test('takes the PCC job before the GitHub orgs job', async () => {
    const store = storeWithPending([job(2, 'pcc-github'), job(1, 'pcc')])

    const claimed = await claimNextJob(store, PLATFORMS, new Set())

    expect(claimed?.id).toBe(1)
    expect(store.claimOldestPendingJob).toHaveBeenCalledTimes(1)
  })

  test('takes the GitHub orgs job when no PCC job is pending', async () => {
    const store = storeWithPending([job(2, 'pcc-github')])

    const claimed = await claimNextJob(store, PLATFORMS, new Set())

    expect(claimed?.id).toBe(2)
  })

  test('releases a job already read in this dry run and moves to the next platform', async () => {
    const store = storeWithPending([job(1, 'pcc'), job(2, 'pcc-github')])

    const claimed = await claimNextJob(store, PLATFORMS, new Set([1]))

    expect(claimed?.id).toBe(2)
    expect(store.releaseClaim).toHaveBeenCalledExactlyOnceWith(1)
  })

  test('finds nothing when every pending job was already read in this dry run', async () => {
    const store = storeWithPending([job(1, 'pcc'), job(2, 'pcc-github')])

    const claimed = await claimNextJob(store, PLATFORMS, new Set([1, 2]))

    expect(claimed).toBeNull()
    expect(store.releaseClaim).toHaveBeenCalledTimes(2)
  })

  test('still moves on when the release fails', async () => {
    const store = storeWithPending([job(1, 'pcc'), job(2, 'pcc-github')])
    store.releaseClaim.mockRejectedValue(new Error('connection lost'))

    const claimed = await claimNextJob(store, PLATFORMS, new Set([1]))

    expect(claimed?.id).toBe(2)
  })

  test('finds nothing when no job is pending', async () => {
    const store = storeWithPending([])

    expect(await claimNextJob(store, PLATFORMS, new Set())).toBeNull()
  })
})
