import { GithubPublicClientError, fetchGithubAccountProfile, getGithubToken } from '@crowd/common'
import type { GithubPublicClientErrorKind, IGithubAccountProfile } from '@crowd/common'
import { getServiceChildLogger } from '@crowd/logging'

const log = getServiceChildLogger('githubOrgLookup')

export type GithubOrgLookup =
  | { status: 'found'; isOrganization: boolean; publicRepos: number }
  | { status: 'not-found' }
  | { status: 'unavailable' }

export type FetchGithubAccount = (login: string) => Promise<IGithubAccountProfile | null>

const LOOKUP_TIMEOUT_MS = 10_000
const MAX_FAILED_LOOKUPS_IN_A_ROW = 5

export const fetchGithubAccount: FetchGithubAccount = async (login) =>
  fetchGithubAccountProfile(login, getGithubToken(), AbortSignal.timeout(LOOKUP_TIMEOUT_MS))

const ERRORS_THAT_FAIL_EVERY_LOOKUP: GithubPublicClientErrorKind[] = [
  'CONFIG',
  'AUTH',
  'RATE_LIMIT',
]

function failsEveryLookup(err: unknown): boolean {
  return err instanceof GithubPublicClientError && ERRORS_THAT_FAIL_EVERY_LOOKUP.includes(err.kind)
}

export async function lookUpGithubOrgs(
  githubOrgs: string[],
  fetchAccount: FetchGithubAccount,
): Promise<Map<string, GithubOrgLookup>> {
  const lookups = new Map<string, GithubOrgLookup>()
  let githubIsOut = false
  let failedLookupsInARow = 0

  for (const githubOrg of githubOrgs) {
    if (githubIsOut) {
      lookups.set(githubOrg, { status: 'unavailable' })
      continue
    }
    try {
      const account = await fetchAccount(githubOrg)
      failedLookupsInARow = 0
      lookups.set(
        githubOrg,
        account
          ? {
              status: 'found',
              isOrganization: account.isOrganization,
              publicRepos: account.publicRepos,
            }
          : { status: 'not-found' },
      )
    } catch (err) {
      lookups.set(githubOrg, { status: 'unavailable' })
      failedLookupsInARow++
      if (failsEveryLookup(err) || failedLookupsInARow === MAX_FAILED_LOOKUPS_IN_A_ROW) {
        githubIsOut = true
        log.error({ githubOrg, err }, 'Stopped the GitHub org lookups: GitHub is not answering')
      } else {
        log.warn({ githubOrg, err }, 'GitHub org lookup failed')
      }
    }
  }

  return lookups
}
