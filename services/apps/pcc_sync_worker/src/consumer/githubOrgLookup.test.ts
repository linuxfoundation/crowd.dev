import { describe, expect, test, vi } from 'vitest'

import { GithubPublicClientError } from '@crowd/common'
import type { GithubPublicClientErrorKind } from '@crowd/common'

import { lookUpGithubOrgs } from './githubOrgLookup'

function organization(publicRepos: number) {
  return { login: 'any', isOrganization: true, publicRepos }
}

describe('lookUpGithubOrgs', () => {
  test('reports what GitHub says about each org', async () => {
    const fetchAccount = vi
      .fn()
      .mockResolvedValueOnce(organization(42))
      .mockResolvedValueOnce({ login: 'Open-MV', isOrganization: false, publicRepos: 0 })
      .mockResolvedValueOnce(null)

    const lookups = await lookUpGithubOrgs(['spdx', 'open-mv', 'margo-project'], fetchAccount)

    expect([...lookups]).toEqual([
      ['spdx', { status: 'found', isOrganization: true, publicRepos: 42 }],
      ['open-mv', { status: 'found', isOrganization: false, publicRepos: 0 }],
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

  test.each<GithubPublicClientErrorKind>(['RATE_LIMIT', 'AUTH', 'CONFIG'])(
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
