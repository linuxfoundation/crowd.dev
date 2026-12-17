import { ApplicationFailure } from '@temporalio/activity'
import { describe, expect, it } from 'vitest'

import { discoveryStartDay, toActivityError } from '../activities'
import { CountMismatchError, LostClaimError, VerificationError } from '../errors'
import { LedgerRun } from '../types'

const RUN = {
  day: '2099-12-10',
  table: 'totals',
  exportId: '20261211T030000Z-aaaa0001',
} as LedgerRun

describe('toActivityError', () => {
  it('stops Temporal retries when a check against _SUCCESS fails', () => {
    const err = toActivityError(new VerificationError('Parquet row count: the file has 5'))

    expect(err).toBeInstanceOf(ApplicationFailure)
    expect(err).toMatchObject({
      nonRetryable: true,
      type: 'SCARF_LFX_VERIFICATION_FAILED',
      message: 'Parquet row count: the file has 5',
    })
  })

  it('stops Temporal retries when the claim was taken over', () => {
    expect(toActivityError(new LostClaimError(RUN))).toMatchObject({
      nonRetryable: true,
      type: 'SCARF_LFX_CLAIM_LOST',
    })
  })

  it('leaves other errors retryable', () => {
    const err = new Error('socket hang up')

    expect(toActivityError(err)).toBe(err)
  })

  it('retries a count mismatch until the last attempt', () => {
    const err = new CountMismatchError('package_downloads_daily_totals rows: Tinybird has 3')

    expect(toActivityError(err, 1)).toBe(err)
    expect(toActivityError(err, 2)).toBe(err)
    expect(toActivityError(err, 3)).toMatchObject({
      nonRetryable: true,
      type: 'SCARF_LFX_VERIFICATION_FAILED',
      message: err.message,
    })
  })
})

describe('discoveryStartDay', () => {
  it('starts discovery twice the re-export window before today', () => {
    expect(discoveryStartDay(new Date('2026-12-16T00:10:00Z'))).toBe('2026-12-02')
  })
})
