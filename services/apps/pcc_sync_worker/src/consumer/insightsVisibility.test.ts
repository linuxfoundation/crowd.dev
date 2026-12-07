import { describe, expect, test } from 'vitest'

import { SegmentStatus } from '@crowd/types'

import { becomesVisibleOnStatusChange } from './insightsVisibility'

const { ACTIVE, ARCHIVED, FORMATION, PROSPECT } = SegmentStatus

describe('becomesVisibleOnStatusChange', () => {
  test.each([
    [FORMATION, ACTIVE],
    [FORMATION, ARCHIVED],
    [PROSPECT, ACTIVE],
    [PROSPECT, ARCHIVED],
  ])('shows a project that PCC moves from %s to %s', (statusInCdp, statusInPcc) => {
    expect(becomesVisibleOnStatusChange(statusInCdp, statusInPcc)).toBe(true)
  })

  test.each([
    [FORMATION, FORMATION],
    [FORMATION, PROSPECT],
    [PROSPECT, FORMATION],
  ])('keeps hidden a project that goes from %s to %s', (statusInCdp, statusInPcc) => {
    expect(becomesVisibleOnStatusChange(statusInCdp, statusInPcc)).toBe(false)
  })

  test.each([
    [ACTIVE, ACTIVE],
    [ACTIVE, ARCHIVED],
    [ARCHIVED, ACTIVE],
  ])('leaves alone a project that was already %s, even if disabled', (statusInCdp, statusInPcc) => {
    expect(becomesVisibleOnStatusChange(statusInCdp, statusInPcc)).toBe(false)
  })

  test('does nothing when PCC sends no status', () => {
    expect(becomesVisibleOnStatusChange(FORMATION, null)).toBe(false)
  })

  test('does nothing when the segment has no status', () => {
    expect(becomesVisibleOnStatusChange(null, ACTIVE)).toBe(false)
  })
})
