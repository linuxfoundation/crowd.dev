import { describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../../http/client'
import type { SyncContext } from '../../../types'
import { COMMENT_REPLIES_QUERY, DISCUSSION_COMMENTS_QUERY } from '../graphql/discussions'
import type { GithubActivity } from '../schemas'
import { discussionsSync } from './discussions'

vi.mock('@crowd/integrations', () => ({
  GithubActivityType: {
    DISCUSSION_STARTED: 'discussion-started',
    DISCUSSION_COMMENT: 'discussion-comment',
  },
  GITHUB_GRID: { 'discussion-started': { score: 8 }, 'discussion-comment': { score: 6 } },
}))

const CHANNEL = { channelId: 'c1', channelName: 'https://github.com/example-org/example-repo' }
const DISCUSSION_ID = 'discussion-1'
const CREATED_AT = '2026-10-18T09:00:00Z'

function user(login: string, databaseId: number) {
  return { __typename: 'User', login, databaseId }
}

function reply(id: string, author: Record<string, unknown> | null) {
  return {
    id,
    bodyText: 'a reply',
    url: `https://github.com/example-org/example-repo/discussions/1#discussioncomment-${id}`,
    createdAt: CREATED_AT,
    author,
  }
}

function makeHarness() {
  const queries: string[] = []
  const emitted: GithubActivity[] = []
  const inlineRepliesPageSizes: unknown[] = []

  const http = {
    request: async (config: { data: { query: string; variables: Record<string, unknown> } }) => {
      const { query, variables } = config.data
      queries.push(query)

      if (query.includes('discussions(')) {
        return {
          data: {
            repository: {
              url: CHANNEL.channelName,
              discussions: {
                pageInfo: { hasNextPage: false, endCursor: null },
                nodes: [
                  {
                    id: DISCUSSION_ID,
                    number: 1,
                    title: 'How do I configure this?',
                    bodyText: 'question',
                    url: 'https://github.com/example-org/example-repo/discussions/1',
                    createdAt: CREATED_AT,
                    updatedAt: CREATED_AT,
                    isAnswered: false,
                    author: user('discussion-opener', 1),
                    category: {
                      id: 'cat-1',
                      isAnswerable: true,
                      name: 'Q&A',
                      slug: 'q-a',
                      emoji: ':pray:',
                      description: null,
                    },
                    comments: { totalCount: 2 },
                  },
                ],
              },
            },
          },
        }
      }

      if (query === DISCUSSION_COMMENTS_QUERY) {
        inlineRepliesPageSizes.push(variables.repliesFirst)
        return {
          data: {
            node: {
              comments: {
                pageInfo: { hasNextPage: false, endCursor: null },
                nodes: [
                  {
                    ...reply('comment-by-user', user('commenter', 2)),
                    replyTo: null,
                    replies: {
                      pageInfo: { hasNextPage: true, endCursor: 'r2' },
                      nodes: [
                        reply('reply-by-bot', {
                          __typename: 'Bot',
                          login: 'helper-bot',
                          databaseId: 3,
                          url: 'https://github.com/apps/helper-bot',
                        }),
                      ],
                    },
                  },
                  {
                    ...reply('comment-by-deleted-user', null),
                    replyTo: null,
                    replies: { pageInfo: { hasNextPage: false, endCursor: null }, nodes: [] },
                  },
                ],
              },
            },
          },
        }
      }

      if (query === COMMENT_REPLIES_QUERY && variables.cursor === 'r2') {
        return {
          data: {
            node: {
              replies: {
                pageInfo: { hasNextPage: false, endCursor: null },
                nodes: [reply('paged-reply-by-user', user('replier', 4))],
              },
            },
          },
        }
      }

      throw new Error(`unexpected query: ${query}`)
    },
  } as unknown as ConnectorHttp

  const ctx: SyncContext = {
    channel: CHANNEL,
    integrationId: 'integration-1',
    watermark: null,
    emit: async (records) => {
      emitted.push(...(records as GithubActivity[]))
    },
    commitWatermark: async () => {},
    hasRunBudget: () => true,
    http,
    log: {
      child: () => ctx.log,
      info: () => {},
      warn: () => {},
      error: () => {},
    } as unknown as Logger,
    getCredential: () => {
      throw new Error('not implemented in test')
    },
    deps: undefined,
  }

  return { ctx, queries, emitted, inlineRepliesPageSizes }
}

describe('discussionsSync', () => {
  it('attributes each comment and reply to its own author, not to the discussion author', async () => {
    const { ctx, queries, emitted, inlineRepliesPageSizes } = makeHarness()

    const outcome = await discussionsSync.run(ctx)

    expect(outcome).toEqual({ complete: true })
    expect(
      emitted.map((activity) => [
        activity.type,
        activity.sourceId,
        activity.member.identities[0].value,
        activity.member.identities[0].sourceId,
      ]),
    ).toEqual([
      ['discussion-started', DISCUSSION_ID, 'discussion-opener', '1'],
      ['discussion-comment', 'comment-by-user', 'commenter', '2'],
      ['discussion-comment', 'reply-by-bot', 'helper-bot', '3'],
      ['discussion-comment', 'paged-reply-by-user', 'replier', '4'],
      ['discussion-comment', 'comment-by-deleted-user', 'ghost', '10137'],
    ])
    expect(emitted[2].member.attributes).toMatchObject({ isBot: { github: true } })
    expect(emitted.slice(1).every((activity) => activity.sourceParentId === DISCUSSION_ID)).toBe(
      true,
    )

    const commentQueries = queries.filter((query) => !query.includes('discussions('))
    expect(commentQueries).toEqual([DISCUSSION_COMMENTS_QUERY, COMMENT_REPLIES_QUERY])
    expect(inlineRepliesPageSizes).toEqual([10])
    expect(DISCUSSION_COMMENTS_QUERY.match(/author \{/g)).toHaveLength(2)
    expect(COMMENT_REPLIES_QUERY.match(/author \{/g)).toHaveLength(1)
  })
})
