import { describe, expect, it } from 'vitest'

import { getIncrementalUpdatedAfter } from './generateStreams'

describe('getIncrementalUpdatedAfter', () => {
  it('fetches full history when no run has succeeded yet', () => {
    expect(getIncrementalUpdatedAfter(undefined)).toBeUndefined()
  })

  it('starts ten minutes before the last successful run started', () => {
    expect(getIncrementalUpdatedAfter('2026-12-08T10:00:00.000Z')).toBe('2026-12-08T09:50:00.000Z')
  })

  it('reaches back to a success days ago so failed runs in between leave no gap', () => {
    expect(getIncrementalUpdatedAfter('2026-12-05T10:00:00.000Z')).toBe('2026-12-05T09:50:00.000Z')
  })
})
