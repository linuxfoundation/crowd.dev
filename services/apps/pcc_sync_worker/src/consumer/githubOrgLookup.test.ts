import { describe, expect, test, vi } from 'vitest'

import { GithubPublicClientError } from '@crowd/common'
import type { GithubPublicClientErrorKind } from '@crowd/common'

import { listGithubOrgRepos, lookUpGithubOrgs } from './githubOrgLookup'

function organization(publicRepos: number) {
  return { id: 1489953, login: 'any', isOrganization: true, publicRepos }
}

describe('lookUpGithubOrgs', () => {
  test('reports what GitHub says about each org', async () => {
    const fetchAccount = vi
      .fn()
      .mockResolvedValueOnce(organization(42))
      .mockResolvedValueOnce({ id: 7, login: 'Open-MV', isOrganization: false, publicRepos: 0 })
      .mockResolvedValueOnce(null)

    const lookups = await lookUpGithubOrgs(['spdx', 'open-mv', 'margo-project'], fetchAccount)

    expect([...lookups]).toEqual([
      ['spdx', { status: 'found', githubOrgId: 1489953, isOrganization: true, publicRepos: 42 }],
      ['open-mv', { status: 'found', githubOrgId: 7, isOrganization: false, publicRepos: 0 }],
      ['margo-project', { status: 'not-found' }],
    ])
  })

  test('goes on with the next org when one lookup fails', async () => {
    const fetchAccount = vi
      .fn()
      .mockRejectedValueOnce(new GithubPublicClientError('TRANSIENT', 'HTTP 502'))
      .mockRejectedValueOnce(new Error('socket hang up'))
      .mockResolvedValueOnce(organization(3))

    const lookups = await lookUpGithubOrgs(['spdx', 'zopen', 'elisa-tech'], fetchAccount)

    expect([...lookups.values()].map(({ status }) => status)).toEqual([
      'unavailable',
      'unavailable',
      'found',
    ])
  })

  test.each<GithubPublicClientErrorKind>(['RATE_LIMIT', 'CONFIG'])(
    'stops asking GitHub after a %s error and leaves the other orgs for a later run',
    async (kind) => {
      const fetchAccount = vi
        .fn()
        .mockResolvedValueOnce(organization(3))
        .mockRejectedValueOnce(new GithubPublicClientError(kind, 'no answer'))

      const lookups = await lookUpGithubOrgs(['spdx', 'zopen', 'elisa-tech'], fetchAccount)

      expect(fetchAccount).toHaveBeenCalledTimes(2)
      expect([...lookups.values()].map(({ status }) => status)).toEqual([
        'found',
        'unavailable',
        'unavailable',
      ])
    },
  )

  test('goes on with the next org when the policy of one org refuses our token', async () => {
    const refused = new GithubPublicClientError(
      'AUTH',
      '403 Forbidden looking up account linuxfoundation: the enterprise forbids access',
    )
    const fetchAccount = vi
      .fn()
      .mockResolvedValueOnce(organization(3))
      .mockRejectedValueOnce(refused)
      .mockResolvedValueOnce(organization(7))

    const lookups = await lookUpGithubOrgs(['kernelci', 'linuxfoundation', 'lttng'], fetchAccount)

    expect([...lookups.values()].map(({ status }) => status)).toEqual([
      'found',
      'unavailable',
      'found',
    ])
  })

  test('keeps asking GitHub when many orgs in a row refuse a token that works elsewhere', async () => {
    const refused = new GithubPublicClientError('AUTH', '403 Forbidden: the enterprise forbids')
    const fetchAccount = vi.fn(async (githubOrg: string) => {
      if (githubOrg.startsWith('lf-')) throw refused
      return organization(3)
    })
    const githubOrgs = ['kernelci', 'lf-a', 'lf-b', 'lf-c', 'lf-d', 'lf-e', 'lf-f', 'margo', 'spdx']

    const lookups = await lookUpGithubOrgs(githubOrgs, fetchAccount)

    expect(fetchAccount).toHaveBeenCalledTimes(githubOrgs.length)
    expect(lookups.get('spdx')).toMatchObject({ status: 'found' })
  })

  test('keeps asking GitHub when many orgs in a row refuse access for their own policy', async () => {
    const refused = new GithubPublicClientError('ACCESS_DENIED', '403 Forbidden: SAML enforcement')
    const fetchAccount = vi.fn(async (githubOrg: string) => {
      if (githubOrg.startsWith('lf-')) throw refused
      return organization(3)
    })
    const githubOrgs = ['kernelci', 'lf-a', 'lf-b', 'lf-c', 'lf-d', 'lf-e', 'lf-f', 'margo']

    await lookUpGithubOrgs(githubOrgs, fetchAccount)

    expect(fetchAccount).toHaveBeenCalledTimes(githubOrgs.length)
  })

  test('stops asking GitHub when a rejected token fails five lookups in a row', async () => {
    const fetchAccount = vi
      .fn()
      .mockRejectedValue(new GithubPublicClientError('AUTH', '401 Unauthorized'))
    const githubOrgs = ['a', 'b', 'c', 'd', 'e', 'f', 'g']

    await lookUpGithubOrgs(githubOrgs, fetchAccount)

    expect(fetchAccount).toHaveBeenCalledTimes(5)
  })

  test('stops asking GitHub when five lookups in a row fail', async () => {
    const fetchAccount = vi
      .fn()
      .mockRejectedValue(new GithubPublicClientError('TRANSIENT', 'Network error'))
    const githubOrgs = ['a', 'b', 'c', 'd', 'e', 'f', 'g']

    const lookups = await lookUpGithubOrgs(githubOrgs, fetchAccount)

    expect(fetchAccount).toHaveBeenCalledTimes(5)
    expect([...lookups.values()]).toEqual(githubOrgs.map(() => ({ status: 'unavailable' })))
  })

  test('keeps asking GitHub when the failed lookups are not in a row', async () => {
    const failure = new GithubPublicClientError('TRANSIENT', 'HTTP 502')
    const fetchAccount = vi.fn(async (githubOrg: string) => {
      if (githubOrg === 'answers') return organization(3)
      throw failure
    })
    const githubOrgs = ['a', 'b', 'c', 'd', 'answers', 'e', 'f', 'g', 'h']

    await lookUpGithubOrgs(githubOrgs, fetchAccount)

    expect(fetchAccount).toHaveBeenCalledTimes(githubOrgs.length)
  })

  test('asks nothing when there are no orgs to look up', async () => {
    const fetchAccount = vi.fn()

    expect((await lookUpGithubOrgs([], fetchAccount)).size).toBe(0)
    expect(fetchAccount).not.toHaveBeenCalled()
  })
})

describe('listGithubOrgRepos', () => {
  test('lists the repositories GitHub gives for each org', async () => {
    const fetchOrgRepos = vi
      .fn()
      .mockResolvedValueOnce({ repoUrls: ['https://github.com/spdx/tools'], exceededLimit: false })
      .mockResolvedValueOnce({ repoUrls: [], exceededLimit: false })

    const lists = await listGithubOrgRepos(['spdx', 'veltoracore'], fetchOrgRepos)

    expect([...lists]).toEqual([
      ['spdx', { status: 'listed', repoUrls: ['https://github.com/spdx/tools'] }],
      ['veltoracore', { status: 'listed', repoUrls: [] }],
    ])
  })

  test('leaves for a later run an org that grew past the limit or that GitHub does not list', async () => {
    const fetchOrgRepos = vi
      .fn()
      .mockResolvedValueOnce({ repoUrls: ['https://github.com/spdx/tools'], exceededLimit: true })
      .mockRejectedValueOnce(new GithubPublicClientError('NOT_FOUND', 'organization not found'))

    const lists = await listGithubOrgRepos(['spdx', 'gone'], fetchOrgRepos)

    expect([...lists.values()]).toEqual([{ status: 'unavailable' }, { status: 'unavailable' }])
  })
})
