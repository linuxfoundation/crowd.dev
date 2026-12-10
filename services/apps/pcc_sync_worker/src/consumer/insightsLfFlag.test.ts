import { describe, expect, it } from 'vitest'

import { readInsightsLfFlagMode } from './insightsLfFlag'

describe('readInsightsLfFlagMode', () => {
  it('reads its own variable', () => {
    expect(readInsightsLfFlagMode({ PCC_INSIGHTS_LF_FLAG_SYNC: 'dry-run' })).toBe('dry-run')
  })

  it('is off when the variable is not set', () => {
    expect(readInsightsLfFlagMode({ PCC_CONTRIBUTION_VISIBILITY_SYNC: 'on' })).toBe('off')
  })
})
