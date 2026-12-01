import axios from 'axios'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import { createHttpClient } from '../../http/client'
import { ProviderAccessDeniedError, ProviderContractError, RateLimitError } from '../../http/errors'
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
    expect(err?.options?.status).toBe(403)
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
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('fails the request as access denied and names the installation that made it', async () => {
    vi.spyOn(axios, 'request').mockResolvedValue({
      status: 200,
      headers: {},
      data: { data: { repository: null }, errors: [IP_ALLOW_LIST_REFUSAL] },
    })
    const http = createHttpClient({
      acquireToken: async () => ({ id: '10000001', value: 'installation-token' }),
      parkToken: vi.fn(),
      invalidateToken: vi.fn(),
      interpretResponse: interpretGithubResponse,
      log: { info: vi.fn(), warn: vi.fn() } as unknown as Logger,
    })

    await expect(
      http.request({ method: 'post', url: 'https://api.github.com/graphql' }),
    ).rejects.toMatchObject({
      errorClass: 'provider.access_denied',
      message: `github access denied: ${IP_ALLOW_LIST_REFUSAL.message}`,
      options: { tokenId: '10000001', response: { status: 200 } },
    })
    expect(axios.request).toHaveBeenCalledTimes(1)
  })

  it('lets a response through when only a nested node was refused', () => {
    const partial = {
      data: { repository: { forks: { nodes: [null, { id: 'f' }] } } },
      errors: [{ ...IP_ALLOW_LIST_REFUSAL, path: ['repository', 'forks', 'nodes', 0] }],
    }

    expect(interpretGithubResponse({ status: 200, headers: {}, data: partial })).toBeNull()
  })
})
