import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../http/client'
import {
  ProviderContractError,
  RepositoryNotFoundError,
  RepositoryRenamedError,
} from '../../http/errors'
import { GithubResourceLimitError, githubGraphql } from './gql'

const log = {
  warn: vi.fn(),
  error: vi.fn(),
  info: vi.fn(),
  debug: vi.fn(),
} as unknown as Logger

function httpReturning(responses: unknown[]): ConnectorHttp {
  let call = 0
  return {
    request: vi.fn(async () => responses[Math.min(call++, responses.length - 1)]),
    requestCount: () => call,
  } as unknown as ConnectorHttp
}

const notFound = {
  data: { repository: null },
  errors: [
    { type: 'NOT_FOUND', message: "Could not resolve to a Repository with the name 'o/r'." },
  ],
}
const ipAllowListRefusal = {
  type: 'FORBIDDEN',
  message:
    'Although you appear to have the correct authorization credentials, the `maximhq` organization has an IP allow list enabled, and your IP address is not permitted to access this resource.',
}
const resolved = { data: { repository: { issue: { comments: { nodes: [] } } } } }

describe('githubGraphql', () => {
  beforeEach(() => {
    vi.useFakeTimers()
  })

  afterEach(() => {
    vi.useRealTimers()
    vi.clearAllMocks()
  })

  it('retries when every root field is null alongside an error and returns the next good response', async () => {
    const http = httpReturning([notFound, resolved])

    const pending = githubGraphql(http, 'query', {}, log)
    await vi.runAllTimersAsync()

    await expect(pending).resolves.toEqual(resolved.data)
    expect(http.request).toHaveBeenCalledTimes(2)
  })

  it('throws once the null-root retries are exhausted: repository not found for a missing repo, contract otherwise', async () => {
    const outcomeOf = async (response: unknown) => {
      const http = httpReturning([response])
      const outcome = githubGraphql(http, 'query', {}, log).catch((err) => err)
      await vi.runAllTimersAsync()
      expect(http.request).toHaveBeenCalledTimes(5)
      return outcome
    }

    const missingRepo = await outcomeOf(notFound)
    expect(missingRepo).toBeInstanceOf(RepositoryNotFoundError)
    expect(missingRepo).toMatchObject({ errorClass: 'provider.repository_not_found' })

    const missingNode = { data: { node: null }, errors: notFound.errors }
    await expect(outcomeOf(missingNode)).resolves.toBeInstanceOf(ProviderContractError)
    const serverError = { data: { repository: null }, errors: [{ type: 'INTERNAL' }] }
    await expect(outcomeOf(serverError)).resolves.toBeInstanceOf(ProviderContractError)
  })

  it('returns partial data when at least one root field resolved', async () => {
    const partial = {
      data: { nodes: [null, { id: 'x' }] },
      errors: [{ type: 'NOT_FOUND', message: 'Could not resolve to a node' }],
    }
    const http = httpReturning([partial])

    await expect(githubGraphql(http, 'query', {}, log)).resolves.toEqual(partial.data)
    expect(http.request).toHaveBeenCalledTimes(1)
  })

  it('rejects a page cut short by resource limits only for a caller that asks for it', async () => {
    const truncated = {
      data: { repository: { issues: { nodes: [{ id: 'x', timelineItems: { nodes: null } }] } } },
      errors: [
        { type: 'RESOURCE_LIMITS_EXCEEDED', message: 'Resource limits for this query exceeded.' },
      ],
    }
    const http = httpReturning([truncated])

    const strict = githubGraphql(http, 'query', {}, log, undefined, { rejectResourceLimits: true })
    await expect(strict).rejects.toBeInstanceOf(GithubResourceLimitError)
    await expect(strict).rejects.toMatchObject({ errorClass: 'provider.contract' })
    await expect(githubGraphql(http, 'query', {}, log)).resolves.toEqual(truncated.data)
    expect(http.request).toHaveBeenCalledTimes(2)
  })

  it('fails fast on a forbidden error without retrying', async () => {
    const forbidden = {
      data: { repository: null },
      errors: [{ type: 'FORBIDDEN', message: 'Resource not accessible by integration' }],
    }
    const http = httpReturning([forbidden])

    await expect(githubGraphql(http, 'query', {}, log)).rejects.toBeInstanceOf(
      ProviderContractError,
    )
    expect(http.request).toHaveBeenCalledTimes(1)
  })

  it('returns partial data when a fork owned by an allow-listed org is refused', async () => {
    const partial = {
      data: { repository: { forks: { nodes: [null, { id: 'f' }] } } },
      errors: [ipAllowListRefusal],
    }
    const http = httpReturning([partial])

    await expect(githubGraphql(http, 'query', {}, log)).resolves.toEqual(partial.data)
    expect(http.request).toHaveBeenCalledTimes(1)
  })
  it('throws RepositoryRenamedError when the repository url names another repo', async () => {
    const http = httpReturning([
      { data: { repository: { url: 'https://github.com/react/create-react-app' } } },
    ])

    const pending = githubGraphql(
      http,
      'query',
      { owner: 'facebookincubator', repo: 'create-react-app' },
      log,
    )

    await expect(pending).rejects.toBeInstanceOf(RepositoryRenamedError)
    await expect(pending).rejects.toMatchObject({
      currentUrl: 'https://github.com/react/create-react-app',
      errorClass: 'provider.repository_renamed',
      message: 'repository renamed to https://github.com/react/create-react-app',
    })
  })

  it('ignores a case-only difference', async () => {
    const data = { repository: { url: 'https://github.com/Acme/Repo' } }
    const http = httpReturning([{ data }])

    await expect(
      githubGraphql(http, 'query', { owner: 'acme', repo: 'repo' }, log),
    ).resolves.toEqual(data)
  })

  it('ignores queries without owner/repo variables or without repository url', async () => {
    const withUrl = { repository: { url: 'https://github.com/react/create-react-app' } }
    const withoutUrl = { repository: { issues: { nodes: [] } } }

    await expect(
      githubGraphql(httpReturning([{ data: withUrl }]), 'query', {}, log),
    ).resolves.toEqual(withUrl)
    await expect(
      githubGraphql(httpReturning([{ data: withUrl }]), 'query', { owner: 'acme', repo: 7 }, log),
    ).resolves.toEqual(withUrl)
    await expect(
      githubGraphql(
        httpReturning([{ data: withoutUrl }]),
        'query',
        { owner: 'facebookincubator', repo: 'create-react-app' },
        log,
      ),
    ).resolves.toEqual(withoutUrl)
  })
})
