import type { AxiosRequestConfig } from 'axios'
import { describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../http/client'
import { ConnectorError, ProviderContractError, ProviderUnavailableError } from '../../http/errors'
import { createGerritMemberResolver } from './members'

const log = {
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
} as unknown as Logger

const HOST = 'gerrit.example.org/r'

type Answer = unknown | ConnectorError

function fakeHttp(answers: Record<string, Answer>): ConnectorHttp & { paths: string[] } {
  const paths: string[] = []
  return {
    paths,
    request: vi.fn(async (config: AxiosRequestConfig) => {
      const path = (config.url ?? '').replace(`https://${HOST}`, '')
      paths.push(path)
      const answer = answers[path]
      if (answer instanceof ConnectorError) {
        throw answer
      }
      return `)]}'\n${JSON.stringify(answer)}`
    }),
    requestCount: () => paths.length,
    tokenGroupRefusal: () => null,
  } as unknown as ConnectorHttp & { paths: string[] }
}

function accountAnswers(account: Record<string, unknown>, groups: { name: string }[] = []) {
  return {
    '/accounts/42': { _account_id: 42, ...account },
    '/accounts/42/groups': groups,
  }
}

const notFound = () => new ProviderContractError('provider returned status 404', { status: 404 })

const deletedMember = {
  displayName: 'Deleted User',
  identities: [
    { platform: 'gerrit', type: 'username', value: '42', sourceId: '42', verified: true },
  ],
  attributes: { isBot: false },
}

describe('gerrit member resolver', () => {
  it('maps an account with username and email', async () => {
    const http = fakeHttp(
      accountAnswers({ name: 'Ada Example', username: 'ada', email: 'ada@example.org' }),
    )

    expect(await createGerritMemberResolver(http, HOST, log).member(42)).toEqual({
      displayName: 'Ada Example',
      identities: [
        { platform: 'gerrit', type: 'username', value: 'ada', sourceId: '42', verified: true },
        {
          platform: 'gerrit',
          type: 'email',
          value: 'ada@example.org',
          sourceId: '42',
          verified: true,
        },
      ],
      attributes: { isBot: false },
    })
  })

  it('uses the email as username when the account has no username', async () => {
    const http = fakeHttp(accountAnswers({ name: 'Ada Example', email: 'ada@example.org' }))

    const member = await createGerritMemberResolver(http, HOST, log).member(42)

    expect(member.identities.map(({ type, value }) => [type, value])).toEqual([
      ['email', 'ada@example.org'],
      ['username', 'ada@example.org'],
    ])
  })

  it('leaves the display name out when the account has no name', async () => {
    const http = fakeHttp(accountAnswers({ username: 'ada' }))

    expect(
      (await createGerritMemberResolver(http, HOST, log).member(42)).displayName,
    ).toBeUndefined()
  })

  it.each([
    ['the SERVICE_USER tag', { tags: ['SERVICE_USER'] }, [], true],
    ['the Service Users group', {}, [{ name: 'Service Users' }], true],
    ['neither', { tags: ['OTHER'] }, [{ name: 'Registered Users' }], false],
  ])('flags a bot by %s', async (_label, extra, groups, isBot) => {
    const http = fakeHttp(accountAnswers({ name: 'CI', username: 'ci', ...extra }, groups))

    expect((await createGerritMemberResolver(http, HOST, log).member(42)).attributes.isBot).toBe(
      isBot,
    )
  })

  it.each([
    ['answers 404', { '/accounts/42': notFound() }],
    ['has no username and no email', accountAnswers({ name: 'Gone' })],
  ])('maps an account that %s to a deleted user', async (_label, answers) => {
    const resolver = createGerritMemberResolver(fakeHttp(answers), HOST, log)

    expect(await resolver.member(42)).toEqual(deletedMember)
    expect(await resolver.reviewer(42)).toEqual({
      name: 'Deleted User',
      username: '42',
      email: '',
    })
  })

  it('fails instead of inventing a member when the lookup fails otherwise', async () => {
    const http = fakeHttp({ '/accounts/42': new ProviderUnavailableError() })

    await expect(createGerritMemberResolver(http, HOST, log).member(42)).rejects.toBeInstanceOf(
      ProviderUnavailableError,
    )
  })

  it('looks an account up once per resolver', async () => {
    const http = fakeHttp(
      accountAnswers({ name: 'Ada Example', username: 'ada', email: 'ada@example.org' }),
    )
    const resolver = createGerritMemberResolver(http, HOST, log)

    await resolver.member(42)
    expect(await resolver.reviewer(42)).toEqual({
      name: 'Ada Example',
      username: 'ada',
      email: 'ada@example.org',
    })
    expect(http.paths).toEqual(['/accounts/42', '/accounts/42/groups'])
  })
})
