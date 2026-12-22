import { describe, expect, it, vi } from 'vitest'

import type { QueryExecutor } from '../queryExecutor'
import { updateSession } from './index'

describe('updateSession', () => {
  it('runs one fixed statement and binds the session, user and end time', async () => {
    const result = vi.fn<QueryExecutor['result']>().mockResolvedValue(1)
    const qx = { result } as unknown as QueryExecutor
    const sessions = [
      {
        id: '11111111-1111-4111-8111-111111111111',
        userId: '22222222-2222-4222-8222-222222222222',
        endTime: '2026-01-02T03:04:05.678Z',
      },
      {
        id: '33333333-3333-4333-8333-333333333333',
        userId: '44444444-4444-4444-8444-444444444444',
        endTime: '2026-02-03T04:05:06.789Z',
      },
    ]

    for (const { id, userId, endTime } of sessions) {
      await updateSession(qx, id, userId, endTime)
    }

    const [[firstQuery, firstParams], [secondQuery, secondParams]] = result.mock.calls
    expect(secondQuery).toBe(firstQuery)
    expect(firstQuery.replace(/\s+/g, ' ').trim()).toBe(
      'update "sessions" set "endTime" = $(endTime) where "id" = $(id) and "userId" = $(userId)',
    )
    expect([firstParams, secondParams]).toEqual(sessions)
  })
})
