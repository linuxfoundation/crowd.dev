import { describe, expect, it, vi } from 'vitest'

import { QueryExecutor } from '../queryExecutor'
import { queryAuditLogs } from './index'

describe('queryAuditLogs', () => {
  it.each([
    [20, 20],
    [5000, 100],
    ['5000', 100],
    [undefined, 100],
    [null, 100],
    ['abc', 100],
    [-5, 100],
  ])('binds a requested limit of %j as %i', async (limit, expected) => {
    const select = vi.fn().mockResolvedValue([])

    await queryAuditLogs({ select } as unknown as QueryExecutor, {
      limit,
      offset: 40,
      filter: undefined,
    })

    expect(select).toHaveBeenCalledWith(
      expect.stringContaining('LIMIT $(limit)'),
      expect.objectContaining({ limit: expected, offset: 40 }),
    )
  })
})
