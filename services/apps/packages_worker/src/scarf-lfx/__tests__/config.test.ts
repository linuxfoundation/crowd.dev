import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { getScarfLfxImportConfig } from '../../config'

describe('getScarfLfxImportConfig', () => {
  beforeEach(() => {
    vi.stubEnv('CROWD_SCARF_S3_URI', 's3://lfx-test/lfx-aggregates')
    vi.stubEnv('CROWD_SCARF_S3_REGION', 'us-east-1')
    vi.stubEnv('CROWD_SCARF_S3_ACCESS_KEY_ID', 'key-id')
    vi.stubEnv('CROWD_SCARF_S3_SECRET_ACCESS_KEY', 'secret')
    vi.stubEnv('SCARF_LFX_PRESIGN_TTL_SEC', '7200')
    vi.stubEnv('SCARF_LFX_JOB_TIMEOUT_SEC', '3600')
    vi.stubEnv('SCARF_LFX_VERIFY_TIMEOUT_SEC', '180')
  })

  afterEach(() => {
    vi.unstubAllEnvs()
  })

  it('reads the timeouts', () => {
    expect(getScarfLfxImportConfig()).toMatchObject({
      s3: { presignTtlSec: 7200 },
      jobTimeoutSec: 3600,
      verifyTimeoutSec: 180,
    })
  })

  it.each([
    ['SCARF_LFX_JOB_TIMEOUT_SEC', '0'],
    ['SCARF_LFX_JOB_TIMEOUT_SEC', '-60'],
    ['SCARF_LFX_JOB_TIMEOUT_SEC', 'one hour'],
    ['SCARF_LFX_PRESIGN_TTL_SEC', '0'],
    ['SCARF_LFX_PRESIGN_TTL_SEC', 'two hours'],
    ['SCARF_LFX_VERIFY_TIMEOUT_SEC', '0'],
    ['SCARF_LFX_VERIFY_TIMEOUT_SEC', 'three minutes'],
  ])('rejects %s=%s', (name, value) => {
    vi.stubEnv(name, value)

    expect(() => getScarfLfxImportConfig()).toThrow(`${name} must be a positive number of seconds`)
  })

  it('rejects a verify timeout that does not fit twice into the finish activity', () => {
    vi.stubEnv('SCARF_LFX_VERIFY_TIMEOUT_SEC', '241')

    expect(() => getScarfLfxImportConfig()).toThrow(
      'SCARF_LFX_VERIFY_TIMEOUT_SEC must be at most 240',
    )
  })
})
