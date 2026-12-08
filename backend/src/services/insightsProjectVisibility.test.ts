import { describe, expect, it } from 'vitest'

import { SegmentStatus } from '@crowd/types'

import { becomesVisibleOnIntegrationConnect } from './insightsProjectVisibility'

describe('becomesVisibleOnIntegrationConnect', () => {
  it.each([SegmentStatus.FORMATION, SegmentStatus.PROSPECT])(
    'shows a disabled project whose segment is in %s',
    (status) => {
      expect(becomesVisibleOnIntegrationConnect({ enabled: false }, { status })).toBe(true)
    },
  )

  it.each([SegmentStatus.ACTIVE, SegmentStatus.ARCHIVED])(
    'leaves a project disabled on purpose when its segment is %s',
    (status) => {
      expect(becomesVisibleOnIntegrationConnect({ enabled: false }, { status })).toBe(false)
    },
  )

  it('has nothing to do for a project that is already enabled', () => {
    expect(
      becomesVisibleOnIntegrationConnect({ enabled: true }, { status: SegmentStatus.FORMATION }),
    ).toBe(false)
  })

  it('leaves the project as it is when the segment is not found', () => {
    expect(becomesVisibleOnIntegrationConnect({ enabled: false }, null)).toBe(false)
  })
})
