import { describe, expect, it } from 'vitest'

import { effectiveSyncStepMode, readSyncStepMode } from './syncStepMode'

describe('readSyncStepMode', () => {
  it('is off when nothing is set', () => {
    expect(readSyncStepMode(undefined)).toBe('off')
  })

  it.each(['on', 'dry-run'] as const)('reads %s', (mode) => {
    expect(readSyncStepMode(mode)).toBe(mode)
  })

  it('stays off on a value it does not know', () => {
    expect(readSyncStepMode('true')).toBe('off')
  })
})

describe('effectiveSyncStepMode', () => {
  it.each([
    { mode: 'off', syncIsDryRun: true, expected: 'off' },
    { mode: 'dry-run', syncIsDryRun: false, expected: 'dry-run' },
    { mode: 'on', syncIsDryRun: false, expected: 'on' },
    { mode: 'on', syncIsDryRun: true, expected: 'dry-run' },
  ] as const)(
    '$mode with sync dry run $syncIsDryRun is $expected',
    ({ mode, syncIsDryRun, expected }) => {
      expect(effectiveSyncStepMode(mode, syncIsDryRun)).toBe(expected)
    },
  )
})
