import { githubRepoPath } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'

import { githubOrgKey } from './githubOrgChecks'
import type { GithubOrgCheck, GithubOrgStop } from './githubOrgChecks'
import type { GithubOrgConnection, GithubOrgConnectionStep } from './githubOrgConnectionPlan'
import { listGithubOrgRepos, lookUpGithubOrgs } from './githubOrgLookup'
import type {
  FetchGithubAccount,
  FetchGithubOrgRepos,
  GithubOrgLookup,
  GithubOrgRepoList,
} from './githubOrgLookup'

export interface GithubOrgConnectedBySync {
  githubOrg: string
  pccProjectId: string
  segmentId: string
  githubOrgId: string | null
}

type ConnectedGithubOrgCheck = GithubOrgCheck & {
  cdpSegmentId: string
  cdpProjectSlug: string
  recordedGithubOrgId: string | null
}

export type GithubOrgNewRepos = GithubOrgConnection & { githubOrgIdToRecord: number | null }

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
  const recordedIds = new Map(
    connectedBySync.map((org) => [
      connectionKey(org.githubOrg, org.pccProjectId, org.segmentId),
      org.githubOrgId,
    ]),
  )
  const orgs: ConnectedGithubOrgCheck[] = []
  for (const check of checks) {
    const { outcome, cdpSegmentId, cdpProjectSlug } = check
    if (outcome !== 'already-in-cdp' || cdpSegmentId === null || cdpProjectSlug === null) continue
    const key = connectionKey(check.githubOrg, check.pccProjectId, cdpSegmentId)
    if (!recordedIds.has(key)) continue
    const recordedGithubOrgId = recordedIds.get(key) ?? null
    orgs.push({ ...check, cdpSegmentId, cdpProjectSlug, recordedGithubOrgId })
  }
  return orgs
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

// The login is the same org only while GitHub still gives it the id recorded at connection.
function stepOfLookedUpOrg(
  lookup: GithubOrgLookup | undefined,
  recordedGithubOrgId: string | null,
): GithubOrgConnectionStep | null {
  if (lookup === undefined || lookup.status === 'unavailable') return 'retry-repo-list'
  if (lookup.status === 'not-found' || !lookup.isOrganization) return 'hold-org-changed-on-github'
  const changed = recordedGithubOrgId !== null && recordedGithubOrgId !== `${lookup.githubOrgId}`
  return changed ? 'hold-org-changed-on-github' : null
}

// A repository CDP has ever had, on any project and removed or not, is never added: only
// repositories that are new to CDP are.
export function planGithubOrgNewRepos(
  orgs: ConnectedGithubOrgCheck[],
  githubLookups: ReadonlyMap<string, GithubOrgLookup>,
  repoLists: ReadonlyMap<string, GithubOrgRepoList>,
  repoUrlsInCdp: string[],
  maxReposPerRun: number,
): GithubOrgNewRepos[] {
  const inCdp = new Set(repoUrlsInCdp.map(repoKey))
  const plans = orgs.map((org): GithubOrgNewRepos => {
    const lookup = githubLookups.get(githubOrgKey(org.githubOrg))
    const githubOrgId = lookup?.status === 'found' ? lookup.githubOrgId : null
    const connection = {
      githubOrg: org.githubOrg,
      githubOrgId,
      pccProjectId: org.pccProjectId,
      cdpSegmentId: org.cdpSegmentId,
      cdpProjectSlug: org.cdpProjectSlug,
    }
    const stopped = stepOfLookedUpOrg(lookup, org.recordedGithubOrgId)
    const list = repoLists.get(githubOrgKey(org.githubOrg))
    if (stopped !== null || list?.status !== 'listed') {
      const step = stopped ?? 'retry-repo-list'
      return { ...connection, step, repoUrls: [], githubOrgIdToRecord: null }
    }

    const repoUrls = list.repoUrls.filter((url) => !inCdp.has(repoKey(url)))
    const hasRepoKnownToCdp = repoUrls.length < list.repoUrls.length
    return {
      ...connection,
      step: stepOfListedOrg(list.repoUrls, repoUrls),
      repoUrls,
      githubOrgIdToRecord:
        org.recordedGithubOrgId === null && hasRepoKnownToCdp ? githubOrgId : null,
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
    SELECT "githubOrg", "pccProjectId", "segmentId", min("githubOrgId")::text AS "githubOrgId"
    FROM "pccGithubOrgConnections"
    GROUP BY "githubOrg", "pccProjectId", "segmentId"
    `,
  )
}

export async function recordGithubOrgIdsOfConnections(
  qx: QueryExecutor,
  orgs: GithubOrgNewRepos[],
): Promise<void> {
  const toRecord = orgs.filter(({ githubOrgIdToRecord }) => githubOrgIdToRecord !== null)
  if (toRecord.length === 0) return

  await qx.result(
    `
    UPDATE "pccGithubOrgConnections" c
    SET "githubOrgId" = found."githubOrgId"
    FROM unnest(
      $(githubOrgs)::text[], $(pccProjectIds)::text[], $(segmentIds)::uuid[], $(githubOrgIds)::bigint[]
    ) AS found("githubOrg", "pccProjectId", "segmentId", "githubOrgId")
    WHERE c."githubOrg" = found."githubOrg"
      AND c."pccProjectId" = found."pccProjectId"
      AND c."segmentId" = found."segmentId"
      AND c."githubOrgId" IS NULL
    `,
    {
      githubOrgs: toRecord.map(({ githubOrg }) => githubOrgKey(githubOrg)),
      pccProjectIds: toRecord.map(({ pccProjectId }) => pccProjectId),
      segmentIds: toRecord.map(({ cdpSegmentId }) => cdpSegmentId),
      githubOrgIds: toRecord.map(({ githubOrgIdToRecord }) => githubOrgIdToRecord),
    },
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
  fetchGithubAccount: FetchGithubAccount
  fetchGithubOrgRepos: FetchGithubOrgRepos
}

export async function planNewReposOfConnectedGithubOrgs(
  checks: GithubOrgCheck[],
  stops: GithubOrgStop[],
  maxReposThisRun: number,
  { qx, fetchGithubAccount, fetchGithubOrgRepos }: GithubOrgNewReposDeps,
): Promise<GithubOrgNewRepos[]> {
  const orgs = withoutStoppedGithubOrgs(
    githubOrgsToRefresh(checks, await loadGithubOrgsConnectedBySync(qx)),
    stops,
  )
  if (orgs.length === 0) return []

  const githubOrgs = [...new Set(orgs.map(({ githubOrg }) => githubOrgKey(githubOrg)))]
  const githubLookups = await lookUpGithubOrgs(githubOrgs, fetchGithubAccount)
  const stillOrgs = githubOrgs.filter((githubOrg) => {
    const lookup = githubLookups.get(githubOrg)
    return lookup?.status === 'found' && lookup.isOrganization
  })
  const [repoLists, repoUrlsInCdp] = await Promise.all([
    listGithubOrgRepos(stillOrgs, fetchGithubOrgRepos),
    loadGithubRepoUrlsInCdp(qx, stillOrgs),
  ])
  return planGithubOrgNewRepos(orgs, githubLookups, repoLists, repoUrlsInCdp, maxReposThisRun)
}
