import { beforeEach, describe, expect, it, vi } from 'vitest'

import type { SyncContext, SyncDefinition } from '../../../types'
import { discussionsSync } from './discussions'
import { forksSync } from './forks'
import { issueCommentsSync } from './issueComments'
import { issuesSync } from './issues'

const mocks = vi.hoisted(() => ({ githubGraphql: vi.fn() }))

vi.mock('../gql', () => ({ githubGraphql: mocks.githubGraphql }))

vi.mock('@crowd/integrations', () => ({
  GithubActivityType: new Proxy({}, { get: (_target, key) => String(key) }),
  GITHUB_GRID: new Proxy({}, { get: () => ({ score: 1 }) }),
}))

const CHANNEL = { channelId: 'c1', channelName: 'https://github.com/example-org/example-repo' }

function emptyPage(connection: string, hasNextPage: boolean) {
  return {
    repository: {
      [connection]: {
        pageInfo: { hasNextPage, endCursor: hasNextPage ? 'next' : null },
        nodes: [],
      },
    },
  }
}

async function committedPhases(
  sync: SyncDefinition,
  watermark: Record<string, unknown> | null,
  pagesInBudget: number,
) {
  const phases: unknown[] = []
  let pagesLeft = pagesInBudget
  const ctx = {
    channel: CHANNEL,
    watermark,
    emit: async () => {},
    commitWatermark: async (committed: Record<string, unknown>) => {
      phases.push(committed.phase)
    },
    hasRunBudget: () => pagesLeft-- > 0,
  } as unknown as SyncContext

  const outcome = await sync.run(ctx)
  return { phases, complete: outcome.complete }
}

describe.each([
  [issuesSync, 'issues'],
  [issueCommentsSync, 'issues'],
  [forksSync, 'forks'],
])('watermark phase of the $name sync', (sync, connection) => {
  beforeEach(() => {
    mocks.githubGraphql.mockReset()
  })

  it('stays backfill while a first load has pages left and becomes incremental when it completes', async () => {
    mocks.githubGraphql.mockResolvedValue(emptyPage(connection, true))
    expect(await committedPhases(sync, null, 2)).toEqual({
      phases: ['backfill', 'backfill'],
      complete: false,
    })

    mocks.githubGraphql
      .mockResolvedValueOnce(emptyPage(connection, true))
      .mockResolvedValueOnce(emptyPage(connection, false))
    expect(await committedPhases(sync, { phase: 'backfill', since: null }, 5)).toEqual({
      phases: ['backfill', 'incremental'],
      complete: true,
    })
  })

  it('stays incremental when an incremental run is cut short', async () => {
    mocks.githubGraphql.mockResolvedValue(emptyPage(connection, true))

    expect(
      await committedPhases(sync, { phase: 'incremental', since: '2026-10-18T09:00:00Z' }, 2),
    ).toEqual({ phases: ['incremental', 'incremental'], complete: false })
  })
})

describe('watermark phase of the discussions sync', () => {
  it('marks a first load that is cut short after a page as a backfill and commits nothing for a run without a page or an incremental run', async () => {
    mocks.githubGraphql.mockReset()
    mocks.githubGraphql.mockResolvedValue(emptyPage('discussions', true))

    expect(await committedPhases(discussionsSync, null, 2)).toEqual({
      phases: ['backfill'],
      complete: false,
    })
    expect(await committedPhases(discussionsSync, null, 0)).toEqual({
      phases: [],
      complete: false,
    })
    expect(
      await committedPhases(
        discussionsSync,
        { phase: 'incremental', since: '2026-10-18T09:00:00Z' },
        2,
      ),
    ).toEqual({ phases: [], complete: false })
  })
})
