import { format } from 'util'

import { beforeEach, describe, expect, it, vi } from 'vitest'

import { handleDiscordError } from './discord/api/errorHandler'
import { getDiscourseCategories } from './discourse/api/getCategories'
import { getDiscoursePostsByIds } from './discourse/api/getPostsByIds'
import { getDiscoursePostsFromTopic } from './discourse/api/getPostsFromTopic'
import { getDiscourseTopics } from './discourse/api/getTopics'
import { getDiscourseUserByUsername } from './discourse/api/getUser'
import { handleLinkedinError } from './linkedin/api/handleError'
import { getNangoToken } from './nango'
import { handleRedditError } from './reddit/api/errorHandler'
import { handleSlackError } from './slack/api/errorHandler'
import { handleTwitterError } from './twitter/api/errorHandler'
import twitterGenerateStreams from './twitter/generateStreams'
import twitterProcessStream from './twitter/processStream'
import { getLoggableUrl, redactCredentials } from './utils'

const { axiosRequest, axiosGet, axiosPost } = vi.hoisted(() => ({
  axiosRequest: vi.fn(),
  axiosGet: vi.fn(),
  axiosPost: vi.fn(),
}))
vi.mock('axios', () => ({
  default: Object.assign(axiosRequest, { get: axiosGet, post: axiosPost }),
}))

const CREDENTIAL = 'cred-0123456789'

const buildLogger = () => ({
  trace: vi.fn(),
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
})

type MockLogger = ReturnType<typeof buildLogger>

const loggedFieldsAndFormattedMessages = (logger: MockLogger): string =>
  Object.values(logger)
    .flatMap((fn) => fn.mock.calls)
    .map((args) => JSON.stringify(args) + format(...(args as [unknown, ...unknown[]])))
    .join('\n')

const httpError = (status: number) =>
  Object.assign(new Error(`Request failed with status code ${status}`), {
    response: { status, headers: {} },
  }) as never

describe('redactCredentials', () => {
  it('replaces credential fields and keeps the rest', () => {
    expect(redactCredentials({ token: CREDENTIAL, channelId: 'C1', page: 'p2' })).toEqual({
      token: '[redacted]',
      channelId: 'C1',
      page: 'p2',
    })
  })

  it('replaces secret and secret key fields', () => {
    expect(
      redactCredentials({ secret: CREDENTIAL, clientSecret: CREDENTIAL, secret_key: CREDENTIAL }),
    ).toEqual({ secret: '[redacted]', clientSecret: '[redacted]', secret_key: '[redacted]' })
  })

  it('replaces credential fields in nested objects and arrays', () => {
    expect(
      redactCredentials({
        input: { token: CREDENTIAL, channelId: 'C1' },
        list: [{ token: CREDENTIAL }],
      }),
    ).toEqual({ input: { token: '[redacted]', channelId: 'C1' }, list: [{ token: '[redacted]' }] })
  })

  it('truncates objects nested past the depth limit', () => {
    const deep = { a: { a: { a: { a: { a: { a: { token: CREDENTIAL } } } } } }, b: { c: 'kept' } }

    const redacted = JSON.stringify(redactCredentials(deep))

    expect(redacted).not.toContain(CREDENTIAL)
    expect(redacted).toContain('[truncated]')
    expect(redacted).toContain('kept')
  })

  it('returns values that are not plain objects unchanged', () => {
    expect(redactCredentials(undefined)).toBeUndefined()
    expect(redactCredentials('text')).toBe('text')
  })
})

describe('getLoggableUrl', () => {
  it('hides credential query parameters', () => {
    const url = getLoggableUrl({
      url: 'https://api.linkedin.com/v2/posts',
      params: { oauth2_access_token: CREDENTIAL, start: 0 },
    })

    expect(url).toBe('https://api.linkedin.com/v2/posts?oauth2_access_token=%5Bredacted%5D&start=0')
  })

  it('hides credential parameters already in the url', () => {
    expect(
      getLoggableUrl({
        url: `https://api.linkedin.com/v2/posts?oauth2_access_token=${CREDENTIAL}`,
      }),
    ).toBe('https://api.linkedin.com/v2/posts?oauth2_access_token=%5Bredacted%5D')
  })

  it('hides credentials in both the url query and params', () => {
    const url = getLoggableUrl({
      url: `https://api.linkedin.com/v2/posts?access_token=${CREDENTIAL}&q=x`,
      params: { oauth2_access_token: CREDENTIAL, start: 0 },
    })

    expect(url).not.toContain(CREDENTIAL)
    expect(url).toBe(
      'https://api.linkedin.com/v2/posts?access_token=%5Bredacted%5D&q=x&oauth2_access_token=%5Bredacted%5D&start=0',
    )
  })

  it('returns a url without query or params unchanged', () => {
    expect(getLoggableUrl({ url: 'https://slack.com/api/team.info' })).toBe(
      'https://slack.com/api/team.info',
    )
    expect(getLoggableUrl(undefined)).toBeUndefined()
  })
})

describe('API error handlers', () => {
  let logger: MockLogger
  const ctx = () => ({ log: logger }) as never

  beforeEach(() => {
    logger = buildLogger()
  })

  it('slack logs the failed call without the token', () => {
    handleSlackError(
      httpError(500),
      { url: 'https://slack.com/api/conversations.list', params: { limit: 100 } },
      { token: CREDENTIAL } as never,
      logger as never,
    )

    expect(logger.error).toHaveBeenCalledTimes(1)
    expect(loggedFieldsAndFormattedMessages(logger)).not.toContain(CREDENTIAL)
  })

  it('discord logs failed and forbidden calls without the token', () => {
    const config = { url: 'https://discord.com/api/v10/channels/1/messages' }
    const input = { input: { channelId: '1', token: `Bot ${CREDENTIAL}` } }

    handleDiscordError(httpError(500), config, input, ctx())
    handleDiscordError(httpError(403), config, input, ctx())

    expect(logger.error).toHaveBeenCalledTimes(1)
    expect(logger.warn).toHaveBeenCalledTimes(1)
    expect(loggedFieldsAndFormattedMessages(logger)).not.toContain(CREDENTIAL)
  })

  it('twitter logs the failed call without the token', () => {
    expect(() =>
      handleTwitterError(
        httpError(500),
        { url: 'https://api.twitter.com/2/tweets/search/recent', params: { query: '#x' } },
        { token: CREDENTIAL, query: '#x' },
        logger as never,
      ),
    ).toThrow()

    expect(logger.error).toHaveBeenCalledTimes(1)
    expect(loggedFieldsAndFormattedMessages(logger)).not.toContain(CREDENTIAL)
  })

  it('linkedin keeps the access token out of the log and the rate limit error', () => {
    const config = {
      url: 'https://api.linkedin.com/v2/socialActions/1/comments',
      params: { oauth2_access_token: CREDENTIAL },
    }

    handleLinkedinError(httpError(500), config, { postId: '1' }, logger as never)
    const rateLimit = handleLinkedinError(httpError(429), config, { postId: '1' }, logger as never)

    expect(loggedFieldsAndFormattedMessages(logger)).not.toContain(CREDENTIAL)
    expect((rateLimit as Error).message).not.toContain(CREDENTIAL)
  })

  it('reddit logs the failed call in structured fields', () => {
    handleRedditError(
      httpError(500),
      { url: 'https://oauth.reddit.com/r/x/new.json' },
      { subreddit: 'x', nangoId: 'n1' },
      ctx(),
    )

    expect(logger.error).toHaveBeenCalledWith(
      expect.objectContaining({ input: { subreddit: 'x', nangoId: 'n1' } }),
      expect.stringContaining('Reddit API'),
    )
  })
})

describe('discourse client', () => {
  it('logs the forum hostname without the api key or username on success and failure', async () => {
    const logger = buildLogger()
    const ctx = { log: logger } as never
    const apiUsername = 'sync-bot-4821'
    const params = { apiKey: CREDENTIAL, apiUsername, forumHostname: 'https://forum.example.org' }
    const calls = [
      () => getDiscourseCategories(params, ctx),
      () => getDiscourseTopics(params, { category_id: 7, category_slug: 'general', page: 0 }, ctx),
      () =>
        getDiscoursePostsFromTopic(params, { topic_id: 11, topic_slug: 'welcome', page: 0 }, ctx),
      () => getDiscoursePostsByIds(params, { topic_id: 11, post_ids: [1, 2] }, ctx),
      () => getDiscourseUserByUsername(params, { username: 'jane' }, ctx),
    ]

    axiosRequest.mockResolvedValue({ data: {} })
    for (const call of calls) await call()

    axiosRequest.mockRejectedValue(httpError(500))
    for (const call of calls) await expect(call()).rejects.toThrow()

    expect(axiosRequest).toHaveBeenCalledTimes(calls.length * 2)
    for (const [config] of axiosRequest.mock.calls) {
      expect(config.redact).toEqual(Object.keys(config.headers))
    }
    expect(logger.info).toHaveBeenCalledTimes(calls.length * 2)
    expect(logger.error).toHaveBeenCalledTimes(calls.length)
    for (const [fields] of [...logger.info.mock.calls, ...logger.error.mock.calls]) {
      expect(fields).toMatchObject({ forumHostName: params.forumHostname })
    }
    const logged = loggedFieldsAndFormattedMessages(logger)
    expect(logged).not.toContain(CREDENTIAL)
    expect(logged).not.toContain(apiUsername)
  })
})

describe('nango token lookup', () => {
  it('does not log the secret key', async () => {
    const logger = buildLogger()
    axiosGet.mockResolvedValue({ data: { credentials: { access_token: 'tok' } } })

    await getNangoToken('conn', 'reddit', {
      log: logger,
      serviceSettings: { nangoUrl: 'https://nango', nangoSecretKey: CREDENTIAL },
    } as never)

    expect(loggedFieldsAndFormattedMessages(logger)).not.toContain(CREDENTIAL)
  })
})

describe('twitter streams', () => {
  it('does not log the integration when starting a reach update', async () => {
    const logger = buildLogger()

    await twitterProcessStream({
      log: logger,
      stream: { identifier: 'reach', data: {} },
      integration: { id: 'int-1', token: CREDENTIAL, refreshToken: CREDENTIAL },
      fetchIntegrationMembersPaginated: vi.fn(async () => []),
      publishStream: vi.fn(),
    } as never)

    expect(loggedFieldsAndFormattedMessages(logger)).not.toContain(CREDENTIAL)
  })

  it('keeps credentials out of the run error when the token refresh fails', async () => {
    const clientSecret = 'client-secret-987'
    axiosPost.mockRejectedValue(
      Object.assign(new Error('Request failed with status code 400'), {
        response: {
          status: 400,
          data: { error: 'invalid_request', access_token: CREDENTIAL, refresh_token: CREDENTIAL },
        },
        config: {
          headers: {
            Authorization: `Basic ${Buffer.from(`id:${clientSecret}`).toString('base64')}`,
          },
          params: { refresh_token: CREDENTIAL },
        },
        toJSON() {
          return { message: this.message, config: this.config }
        },
      }),
    )
    const abortRunWithError = vi.fn()

    await twitterGenerateStreams({
      log: buildLogger(),
      onboarding: true,
      integration: { id: 'int-1', refreshToken: CREDENTIAL, settings: { hashtags: [] } },
      platformSettings: { clientId: 'id', clientSecret },
      abortRunWithError,
      publishStream: vi.fn(),
      cache: { get: vi.fn(), set: vi.fn() },
    } as never)

    expect(abortRunWithError).toHaveBeenCalledTimes(1)
    const [message, metadata, error] = abortRunWithError.mock.calls[0]
    const stored = JSON.stringify({ message, metadata, error, errorMessage: error?.message })
    expect(stored).not.toContain(CREDENTIAL)
    expect(stored).not.toContain(clientSecret)
    expect(stored).not.toContain(Buffer.from(`id:${clientSecret}`).toString('base64'))
    expect(metadata).toEqual({ status: 400, error: 'invalid_request', errorDescription: undefined })
  })
})
