import { githubRepoPath } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import { githubOrgKey } from './githubOrgChecks'
import type { GithubOrgCheck, GithubOrgStop } from './githubOrgChecks'
import type { GithubOrgConnection, GithubOrgConnectionStep } from './githubOrgConnectionPlan'
import { listGithubOrgRepos } from './githubOrgLookup'
import type { FetchGithubOrgRepos, GithubOrgRepoList } from './githubOrgLookup'

export interface GithubOrgConnectedBySync {
  githubOrg: string
  pccProjectId: string
  segmentId: string
}

type ConnectedGithubOrgCheck = GithubOrgCheck & {
  cdpSegmentId: string
  cdpProjectSlug: string
}

function connectionKey(githubOrg: string, pccProjectId: string, segmentId: string): string {
  return `${githubOrgKey(githubOrg)}|${pccProjectId}|${segmentId}`
}

function repoKey(repoUrl: string): string | null {
  return githubRepoPath(repoUrl)?.toLowerCase() ?? null
}

export function githubOrgsToRefresh(
  checks: GithubOrgCheck[],
  connectedBySync: GithubOrgConnectedBySync[],
): ConnectedGithubOrgCheck[] {
  const connected = new Set(
    connectedBySync.map((org) => connectionKey(org.githubOrg, org.pccProjectId, org.segmentId)),
  )
  return checks.filter(
    (check): check is ConnectedGithubOrgCheck =>
      check.outcome === 'already-in-cdp' &&
      check.cdpSegmentId !== null &&
      check.cdpProjectSlug !== null &&
      connected.has(connectionKey(check.githubOrg, check.pccProjectId, check.cdpSegmentId)),
  )
}

export function withoutStoppedGithubOrgs<
  T extends Pick<GithubOrgCheck, 'githubOrg' | 'pccProjectId'>,
>(orgs: T[], stops: GithubOrgStop[]): T[] {
  const stopped = new Set(
    stops.map((stop) => `${githubOrgKey(stop.githubOrg)}|${stop.pccProjectId}`),
  )
  return orgs.filter((org) => !stopped.has(`${githubOrgKey(org.githubOrg)}|${org.pccProjectId}`))
}

function fewestReposFirst(a: GithubOrgConnection, b: GithubOrgConnection): number {
  return a.repoUrls.length - b.repoUrls.length || a.githubOrg.localeCompare(b.githubOrg)
}

function orgsOfThisRun(withNewRepos: GithubOrgConnection[], maxReposPerRun: number): Set<string> {
  const thisRun = new Set<string>()
  let repos = 0
  for (const org of [...withNewRepos].sort(fewestReposFirst)) {
    if (thisRun.size > 0 && repos + org.repoUrls.length > maxReposPerRun) break
    thisRun.add(connectionKey(org.githubOrg, org.pccProjectId, org.cdpSegmentId))
    repos += org.repoUrls.length
  }
  return thisRun
}

// A GitHub login whose repositories are all unknown to CDP may belong to someone else by now:
// the org was renamed and the old login taken.
function stepOfListedOrg(listed: string[], newToCdp: string[]): GithubOrgConnectionStep {
  if (newToCdp.length === 0) return 'nothing-to-connect'
  return newToCdp.length === listed.length ? 'hold-org-changed-on-github' : 'connect-on-a-later-run'
}

// A repository CDP has ever had, on any project and removed or not, is never added: only
// repositories that are new to CDP are.
export function planGithubOrgNewRepos(
  orgs: ConnectedGithubOrgCheck[],
  repoLists: ReadonlyMap<string, GithubOrgRepoList>,
  repoUrlsInCdp: string[],
  maxReposPerRun: number,
): GithubOrgConnection[] {
  const inCdp = new Set(repoUrlsInCdp.map(repoKey))
  const plans = orgs.map((org): GithubOrgConnection => {
    const list = repoLists.get(githubOrgKey(org.githubOrg))
    const listed = list?.status === 'listed' ? list.repoUrls : []
    const repoUrls = listed.filter((url) => !inCdp.has(repoKey(url)))
    return {
      githubOrg: org.githubOrg,
      githubOrgId: org.githubOrgId,
      pccProjectId: org.pccProjectId,
      cdpSegmentId: org.cdpSegmentId,
      cdpProjectSlug: org.cdpProjectSlug,
      step: list?.status === 'listed' ? stepOfListedOrg(listed, repoUrls) : 'retry-repo-list',
      repoUrls,
    }
  })

  const thisRun = orgsOfThisRun(
    plans.filter(({ step }) => step === 'connect-on-a-later-run'),
    maxReposPerRun,
  )
  return plans.map((plan) =>
    plan.step === 'connect-on-a-later-run' &&
    thisRun.has(connectionKey(plan.githubOrg, plan.pccProjectId, plan.cdpSegmentId))
      ? { ...plan, step: 'connect-this-run' }
      : plan,
  )
}

export async function loadGithubOrgsConnectedBySync(
  qx: QueryExecutor,
): Promise<GithubOrgConnectedBySync[]> {
  return qx.select(
    `
    SELECT DISTINCT "githubOrg", "pccProjectId", "segmentId"
    FROM "pccGithubOrgConnections"
    `,
  )
}

// The patterns are wider than the orgs asked for, so that every spelling of a GitHub URL is read
// (scp form, explicit port); the owner is then checked on the canonical form.
export async function loadGithubRepoUrlsInCdp(
  qx: QueryExecutor,
  githubOrgs: string[],
): Promise<string[]> {
  if (githubOrgs.length === 0) return []

  const owners = new Set(githubOrgs.map(githubOrgKey))
  const rows: { url: string }[] = await qx.select(
    `
    SELECT r.url
    FROM repositories r
    WHERE lower(r.url) LIKE ANY($(patterns)::text[])
    `,
    { patterns: [...owners].map((owner) => `%github.com%${owner}/%`) },
  )
  return rows
    .map(({ url }) => url)
    .filter((url) => owners.has(githubRepoPath(url)?.split('/')[0].toLowerCase() ?? ''))
}

export interface GithubOrgNewReposDeps {
  qx: QueryExecutor
  fetchGithubOrgRepos: FetchGithubOrgRepos
}

export async function planNewReposOfConnectedGithubOrgs(
  checks: GithubOrgCheck[],
  stops: GithubOrgStop[],
  maxReposThisRun: number,
  { qx, fetchGithubOrgRepos }: GithubOrgNewReposDeps,
): Promise<GithubOrgConnection[]> {
  const orgs = withoutStoppedGithubOrgs(
    githubOrgsToRefresh(checks, await loadGithubOrgsConnectedBySync(qx)),
    stops,
  )
  if (orgs.length === 0) return []

  const githubOrgs = [...new Set(orgs.map(({ githubOrg }) => githubOrgKey(githubOrg)))]
  const [repoLists, repoUrlsInCdp] = await Promise.all([
    listGithubOrgRepos(githubOrgs, fetchGithubOrgRepos),
    loadGithubRepoUrlsInCdp(qx, githubOrgs),
  ])
  return planGithubOrgNewRepos(orgs, repoLists, repoUrlsInCdp, maxReposThisRun)
}
