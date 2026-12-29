import {
  GithubPublicClientError,
  fetchGithubAccountProfile,
  fetchPublicOrgRepos,
  getGithubToken,
} from '@crowd/common'
import type {
  GithubPublicClientErrorKind,
  IGithubAccountProfile,
  IPublicOrgRepos,
} from '@crowd/common'
import { getServiceChildLogger } from '@crowd/logging'

import { GITHUB_ORG_REPO_LIMIT } from './githubOrgs'

const log = getServiceChildLogger('githubOrgLookup')

export type GithubOrgLookup =
  | { status: 'found'; githubOrgId: number; isOrganization: boolean; publicRepos: number }
  | { status: 'not-found' }
  | { status: 'unavailable' }

export type GithubOrgRepoList = { status: 'listed'; repoUrls: string[] } | { status: 'unavailable' }

export type FetchGithubAccount = (login: string) => Promise<IGithubAccountProfile | null>
export type FetchGithubOrgRepos = (githubOrg: string) => Promise<IPublicOrgRepos>

const LOOKUP_TIMEOUT_MS = 10_000
const MAX_FAILED_LOOKUPS_IN_A_ROW = 5

export const fetchGithubAccount: FetchGithubAccount = async (login) =>
  fetchGithubAccountProfile(login, getGithubToken(), AbortSignal.timeout(LOOKUP_TIMEOUT_MS))

export const fetchGithubOrgRepos: FetchGithubOrgRepos = async (githubOrg) =>
  fetchPublicOrgRepos(githubOrg, getGithubToken(), GITHUB_ORG_REPO_LIMIT, LOOKUP_TIMEOUT_MS, {
    includeArchived: true,
  })

const ERRORS_THAT_FAIL_EVERY_LOOKUP: GithubPublicClientErrorKind[] = ['CONFIG', 'RATE_LIMIT']
const REFUSALS: GithubPublicClientErrorKind[] = ['AUTH', 'ACCESS_DENIED']

function failsEveryLookup(err: unknown): boolean {
  return err instanceof GithubPublicClientError && ERRORS_THAT_FAIL_EVERY_LOOKUP.includes(err.kind)
}

function isRefusal(err: unknown): boolean {
  return err instanceof GithubPublicClientError && REFUSALS.includes(err.kind)
}

type GithubAnswer<T> = { answered: true; value: T } | { answered: false }

async function askGithubAboutEach<T>(
  githubOrgs: string[],
  ask: (githubOrg: string) => Promise<T>,
): Promise<Map<string, GithubAnswer<T>>> {
  const answers = new Map<string, GithubAnswer<T>>()
  let githubIsOut = false
  let githubAnswered = false
  let failedLookupsInARow = 0

  for (const githubOrg of githubOrgs) {
    if (githubIsOut) {
      answers.set(githubOrg, { answered: false })
      continue
    }
    try {
      answers.set(githubOrg, { answered: true, value: await ask(githubOrg) })
      githubAnswered = true
      failedLookupsInARow = 0
    } catch (err) {
      answers.set(githubOrg, { answered: false })
      // Once the token has worked in this run, a refusal is the policy of that org, not a dead
      // token: neighbouring orgs of one enterprise must not stop the lookups of the others.
      if (!(githubAnswered && isRefusal(err))) failedLookupsInARow++
      if (failsEveryLookup(err) || failedLookupsInARow === MAX_FAILED_LOOKUPS_IN_A_ROW) {
        githubIsOut = true
        log.error({ githubOrg, err }, 'Stopped the GitHub org lookups: GitHub is not answering')
      } else {
        log.warn({ githubOrg, err }, 'GitHub org lookup failed')
      }
    }
  }

  return answers
}

function toLookup(answer: GithubAnswer<IGithubAccountProfile | null>): GithubOrgLookup {
  if (!answer.answered) return { status: 'unavailable' }
  if (answer.value === null) return { status: 'not-found' }
  const { id, isOrganization, publicRepos } = answer.value
  return { status: 'found', githubOrgId: id, isOrganization, publicRepos }
}

export async function lookUpGithubOrgs(
  githubOrgs: string[],
  fetchAccount: FetchGithubAccount,
): Promise<Map<string, GithubOrgLookup>> {
  const answers = await askGithubAboutEach(githubOrgs, fetchAccount)
  return new Map([...answers].map(([githubOrg, answer]) => [githubOrg, toLookup(answer)]))
}

function toRepoList(answer: GithubAnswer<IPublicOrgRepos>): GithubOrgRepoList {
  if (!answer.answered || answer.value.exceededLimit) return { status: 'unavailable' }
  return { status: 'listed', repoUrls: answer.value.repoUrls }
}

export async function listGithubOrgRepos(
  githubOrgs: string[],
  fetchOrgRepos: FetchGithubOrgRepos,
): Promise<Map<string, GithubOrgRepoList>> {
  const answers = await askGithubAboutEach(githubOrgs, fetchOrgRepos)
  return new Map([...answers].map(([githubOrg, answer]) => [githubOrg, toRepoList(answer)]))
}
