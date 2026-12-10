import { describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import { ProviderContractError, ProviderUnavailableError } from '../../http/errors'
import { GithubResourceLimitError } from './gql'
import { readWatermark, shrinkingPageFetcher } from './paging'

const log = { warn: vi.fn() } as unknown as Logger

describe('readWatermark', () => {
  it('reads processed as a string map and reads anything else as an empty map', () => {
    const base = { phase: 'incremental', since: '2026-10-21T00:00:00.000Z' }

    expect(
      readWatermark({ ...base, processed: { '1': '2026-10-20T10:00:00.000Z', '2': 5, '3': null } })
        .processed,
    ).toEqual({ '1': '2026-10-20T10:00:00.000Z' })
    expect(readWatermark(base).processed).toEqual({})
    expect(readWatermark({ ...base, processed: ['2026-10-20T10:00:00.000Z'] }).processed).toEqual(
      {},
    )
    expect(readWatermark({ ...base, processed: 'x' }).processed).toEqual({})
    expect(readWatermark(null).processed).toEqual({})
  })
})

describe('shrinkingPageFetcher', () => {
  const badGateway = () =>
    new ProviderUnavailableError('provider returned status 502', { status: 502 })

  it('halves a too heavy page with fewer attempts and keeps the smaller size for later pages', async () => {
    const calls: [number, number | undefined][] = []
    const fetchPage = async (first: number, maxAttempts?: number) => {
      calls.push([first, maxAttempts])
      if (first === 100) {
        throw badGateway()
      }
      if (first === 50) {
        throw new GithubResourceLimitError()
      }
      return first
    }
    const fetch = shrinkingPageFetcher(log)

    await expect(fetch(fetchPage)).resolves.toBe(25)
    await expect(fetch(fetchPage)).resolves.toBe(25)
    expect(calls).toEqual([
      [100, undefined],
      [50, 2],
      [25, 2],
      [25, 2],
    ])
  })

  it('stops at the smallest page and rethrows the last error', async () => {
    const sizes: number[] = []
    const limit = new GithubResourceLimitError()
    const alwaysTooHeavy = async (first: number) => {
      sizes.push(first)
      throw limit
    }

    await expect(shrinkingPageFetcher(log)(alwaysTooHeavy)).rejects.toBe(limit)
    expect(sizes).toEqual([100, 50, 25, 12, 6])
  })

  it('never shrinks on a timeout, on another error class, or once the page ran too long', async () => {
    const noResponse = new ProviderUnavailableError('no response from provider')
    const contract = new ProviderContractError()
    for (const err of [noResponse, contract]) {
      const fetchPage = vi.fn(async () => {
        throw err
      })
      await expect(shrinkingPageFetcher(log)(fetchPage)).rejects.toBe(err)
      expect(fetchPage).toHaveBeenCalledTimes(1)
    }

    vi.useFakeTimers()
    try {
      const slow = badGateway()
      const slowPage = vi.fn(async () => {
        vi.advanceTimersByTime(451_000)
        throw slow
      })
      await expect(shrinkingPageFetcher(log)(slowPage)).rejects.toBe(slow)
      expect(slowPage).toHaveBeenCalledTimes(1)
    } finally {
      vi.useRealTimers()
    }
  })
})
