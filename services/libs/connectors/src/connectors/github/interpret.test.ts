import axios, { AxiosHeaders } from 'axios'
import type { AxiosRequestConfig } from 'axios'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import { createHttpClient } from '../../http/client'
import type { IPooledToken } from '../../http/client'
import { ProviderAccessDeniedError, ProviderContractError, RateLimitError } from '../../http/errors'
import { GITHUB_USER_INSTALLATION_GROUP } from './appToken'
import { interpretGithubResponse } from './interpret'

const IP_ALLOW_LIST_REFUSAL = {
  type: 'FORBIDDEN',
  path: ['repository'],
  message:
    'Although you appear to have the correct authorization credentials, the `example-org` organization has an IP allow list enabled, and your IP address is not permitted to access this resource.',
}

function forbidden(message: string) {
  return interpretGithubResponse({ status: 403, headers: {}, data: { message } })
}

describe('interpretGithubResponse 403', () => {
  it.each([
    'Although you appear to have the correct authorization credentials, the `maximhq` organization has an IP allow list enabled, and your IP address is not permitted to access this resource.',
    'Resource protected by organization SAML enforcement. You must grant your Personal Access token access to this organization.',
  ])('treats an org policy refusal as access denied: %s', (message) => {
    const err = forbidden(message)

    expect(err).toBeInstanceOf(ProviderAccessDeniedError)
    expect(err?.message).toContain(message)
    expect(err?.options).toEqual({
      status: 403,
      retryTokenGroup: message.includes('IP allow list')
        ? GITHUB_USER_INSTALLATION_GROUP
        : undefined,
    })
  })

  it('keeps a secondary rate limit as a rate limit', () => {
    expect(forbidden('You have exceeded a secondary rate limit')).toBeInstanceOf(RateLimitError)
  })

  it('keeps a missing app permission as a contract error', () => {
    expect(forbidden('Resource not accessible by integration')).toBeInstanceOf(
      ProviderContractError,
    )
  })
})

describe('interpretGithubResponse graphql org policy refusal', () => {
  const refused = {
    status: 200,
    headers: {},
    data: { data: { repository: null }, errors: [IP_ALLOW_LIST_REFUSAL] },
  }
  const resolved = { status: 200, headers: {}, data: { data: { repository: { id: 'r' } } } }
  const graphqlRequest = { method: 'post', url: 'https://api.github.com/graphql' }

  function githubHttp(userInstallationToken: () => Promise<IPooledToken>) {
    const acquireToken = vi.fn(async (group?: string) =>
      group ? userInstallationToken() : { id: '10000001', value: 'org-installation-token' },
    )
    const http = createHttpClient({
      acquireToken,
      parkToken: vi.fn(),
      invalidateToken: vi.fn(),
      interpretResponse: interpretGithubResponse,
      log: { info: vi.fn(), warn: vi.fn() } as unknown as Logger,
    })
    return { http, acquireToken }
  }
  const userInstallation = async () => ({ id: '20000002', value: 'user-installation-token' })
  const refusingOrgInstallations = async (config: AxiosRequestConfig) =>
    String(AxiosHeaders.from(config.headers).get('Authorization')).includes('org-installation')
      ? refused
      : resolved

  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('repeats every refused request with a user installation, also the ones in flight at the switch, and stays on that group', async () => {
    vi.spyOn(axios, 'request').mockImplementation(refusingOrgInstallations)
    const { http, acquireToken } = githubHttp(userInstallation)

    await expect(
      Promise.all([http.request(graphqlRequest), http.request(graphqlRequest)]),
    ).resolves.toEqual([resolved.data, resolved.data])
    await http.request(graphqlRequest)

    expect(acquireToken.mock.calls).toEqual([
      [undefined],
      [undefined],
      [GITHUB_USER_INSTALLATION_GROUP],
      [GITHUB_USER_INSTALLATION_GROUP],
      [GITHUB_USER_INSTALLATION_GROUP],
    ])
    expect(http.tokenGroupRefusal()).toMatchObject({ options: { tokenId: '10000001' } })
  })

  it('fails as access denied, naming the installation, when a user installation is refused too', async () => {
    vi.spyOn(axios, 'request').mockResolvedValue(refused)
    const { http } = githubHttp(userInstallation)

    await expect(http.request(graphqlRequest)).rejects.toMatchObject({
      errorClass: 'provider.access_denied',
      message: `github access denied: ${IP_ALLOW_LIST_REFUSAL.message}`,
      options: { tokenId: '20000002', response: { status: 200 } },
    })
    expect(axios.request).toHaveBeenCalledTimes(2)
  })

  it('keeps the org refusal on every request when the pool has no user installation to retry with', async () => {
    vi.spyOn(axios, 'request').mockResolvedValue(refused)
    const { http } = githubHttp(async () => {
      throw new ProviderAccessDeniedError('token pool has no usable user-installation entry')
    })

    const orgRefusal = {
      message: `github access denied: ${IP_ALLOW_LIST_REFUSAL.message}`,
      options: { tokenId: '10000001' },
    }

    await expect(http.request(graphqlRequest)).rejects.toMatchObject(orgRefusal)
    await expect(http.request(graphqlRequest)).rejects.toMatchObject(orgRefusal)
  })

  it('lets a response through when only a nested node was refused', () => {
    const partial = {
      data: { repository: { forks: { nodes: [null, { id: 'f' }] } } },
      errors: [{ ...IP_ALLOW_LIST_REFUSAL, path: ['repository', 'forks', 'nodes', 0] }],
    }

    expect(interpretGithubResponse({ status: 200, headers: {}, data: partial })).toBeNull()
  })
})
