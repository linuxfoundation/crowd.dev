import { describe, expect, it, vi } from 'vitest'

import { IProcessStreamContext } from '../../types'

import handler from './processStream'
import { DiscourseStreamType } from './types'

vi.mock('./api/getCategories', () => ({
  getDiscourseCategories: vi.fn().mockResolvedValue({
    category_list: {
      categories: [
        { id: 1, slug: 'general' },
        { id: 2, slug: 'dev' },
      ],
    },
  }),
}))

vi.mock('./api/getTopics', () => ({
  getDiscourseTopics: vi.fn().mockResolvedValue({
    topic_list: {
      topics: [
        { id: 10, slug: 'topic-a' },
        { id: 20, slug: 'topic-b' },
      ],
    },
  }),
}))

vi.mock('./api/getPostsFromTopic', () => ({
  getDiscoursePostsFromTopic: vi.fn().mockResolvedValue({
    id: 10,
    slug: 'topic-a',
    title: 'Topic A',
    post_stream: {
      stream: [101, 102],
    },
  }),
}))

const createCtx = (
  identifier: string,
  data: unknown,
): { ctx: IProcessStreamContext; getCompleted: () => number } => {
  let completed = 0
  const ctx = {
    integration: {
      settings: {
        forumHostname: 'forum.example.com',
        apiKey: 'key',
        apiUsername: 'user',
      },
    },
    stream: {
      identifier,
      data,
    },
    log: {
      info: vi.fn(),
      warn: vi.fn(),
      error: vi.fn(),
      debug: vi.fn(),
    },
    publishStream: vi.fn().mockImplementation(async () => {
      await new Promise((resolve) => setTimeout(resolve, 10))
      completed += 1
    }),
  } as unknown as IProcessStreamContext

  return { ctx, getCompleted: () => completed }
}

describe('discourse processStream', () => {
  it('awaits all publishStream calls in processCategoriesStream', async () => {
    const { ctx, getCompleted } = createCtx(DiscourseStreamType.CATEGORIES, {})
    await handler(ctx)
    expect(ctx.publishStream).toHaveBeenCalledTimes(2)
    expect(getCompleted()).toBe(2)
  })

  it('awaits all publishStream calls in processTopicsFromCategoryStream', async () => {
    const { ctx, getCompleted } = createCtx(`${DiscourseStreamType.TOPICS_FROM_CATEGORY}:1`, {
      category_id: 1,
      category_slug: 'general',
      page: 0,
    })
    await handler(ctx)
    expect(ctx.publishStream).toHaveBeenCalledTimes(3)
    expect(getCompleted()).toBe(3)
  })

  it('awaits all publishStream calls in processPostsFromTopicStream', async () => {
    const { ctx, getCompleted } = createCtx(`${DiscourseStreamType.POSTS_FROM_TOPIC}:10`, {
      topicId: 10,
      topic_slug: 'topic-a',
      page: 0,
    })
    await handler(ctx)
    expect(ctx.publishStream).toHaveBeenCalledTimes(1)
    expect(getCompleted()).toBe(1)
  })
})
