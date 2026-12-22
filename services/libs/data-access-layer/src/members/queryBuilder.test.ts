import { describe, expect, it, vi } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import type { RedisClient } from '@crowd/redis'

import { queryMembersAdvanced } from './base'
import { buildQuery } from './queryBuilder'

const baseArgs = {
  fields: 'm.id AS "id"',
  withAggregates: true,
  includeMemberOrgs: false,
  searchConfig: { cte: '', join: '' },
  filterString: '1=1',
}

describe('buildQuery', () => {
  it.each([
    ['member id filter', { filterString: 'm.id = $(id_1)' }, 'JOIN members m\n'],
    ['activity count sort', { orderBy: 'activityCount_DESC' }, 'FROM top_members tm'],
    [
      'activity count sort with a member field filter',
      { orderBy: 'activityCount_DESC', filterString: 'm."score" > $(score_1) AND m.score > 1' },
      'FROM top_members tm',
    ],
    ['other sort', { orderBy: 'joinedAt_DESC' }, 'FROM members m\n'],
  ])('builds the same sql text for any page: %s', (_name, overrides, expectedShape) => {
    const firstPage = buildQuery({ ...baseArgs, ...overrides, limit: 20, offset: 0 })
    const laterPage = buildQuery({ ...baseArgs, ...overrides, limit: 37, offset: 74 })

    expect(firstPage).toContain(expectedShape)
    expect(laterPage).toBe(firstPage)
    expect(firstPage).toMatch(/LIMIT \$\(limit\)\s+OFFSET \$\(offset\)$/)
  })
})

describe('queryMembersAdvanced', () => {
  it.each([
    { limit: '20' as unknown as number },
    { limit: -1 },
    { offset: 1.5 },
    { offset: Number.NaN },
  ])('rejects a page that is not made of non-negative integers: %o', async (page) => {
    const select = vi.fn()
    const qx = { select, selectOne: select } as unknown as QueryExecutor

    await expect(queryMembersAdvanced(qx, qx, {} as RedisClient, page)).rejects.toMatchObject({
      status: 400,
    })
    expect(select).not.toHaveBeenCalled()
  })
})
