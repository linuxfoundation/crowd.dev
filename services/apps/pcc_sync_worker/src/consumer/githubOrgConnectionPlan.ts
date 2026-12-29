import { githubOrgKey } from './githubOrgChecks'
import type { GithubOrgCheck } from './githubOrgChecks'
import type { GithubOrgRepoList } from './githubOrgLookup'
import type { GithubOrgConnectionLimits } from './githubOrgs'

export type GithubOrgConnectionStep =
  | 'connect-this-run'
  | 'connect-on-a-later-run'
  | 'nothing-to-connect'
  | 'wait-for-org-of-same-project'
  | 'retry-repo-list'
  | 'hold-org-changed-on-github'

export interface GithubOrgConnection {
  githubOrg: string
  githubOrgId: number | null
  pccProjectId: string
  cdpSegmentId: string
  cdpProjectSlug: string
  step: GithubOrgConnectionStep
  repoUrls: string[]
}

type ReadyGithubOrg = GithubOrgCheck & { cdpSegmentId: string; cdpProjectSlug: string }

function isReady(check: GithubOrgCheck): check is ReadyGithubOrg {
  return (
    check.outcome === 'ready-to-connect' &&
    check.cdpSegmentId !== null &&
    check.cdpProjectSlug !== null
  )
}

export function githubOrgsToList(checks: GithubOrgCheck[]): string[] {
  return [...new Set(checks.filter(isReady).map(({ githubOrg }) => githubOrgKey(githubOrg)))]
}

interface ProjectToConnect {
  cdpSegmentId: string
  cdpProjectSlug: string
  orgs: GithubOrgConnection[]
  repos: number
}

function groupByCdpProject(connections: GithubOrgConnection[]): ProjectToConnect[] {
  const projects = new Map<string, ProjectToConnect>()
  for (const connection of connections) {
    const { cdpSegmentId, cdpProjectSlug } = connection
    const project = projects.get(cdpSegmentId) ?? {
      cdpSegmentId,
      cdpProjectSlug,
      orgs: [],
      repos: 0,
    }
    project.orgs.push(connection)
    project.repos += connection.repoUrls.length
    projects.set(cdpSegmentId, project)
  }
  return [...projects.values()]
}

function smallestFirst(a: ProjectToConnect, b: ProjectToConnect): number {
  return a.repos - b.repos || a.cdpProjectSlug.localeCompare(b.cdpProjectSlug)
}

// The orgs of one CDP project are connected in the same run: after the first one the project has
// code, and the check on the code of the project would hold the others.
function projectsOfThisRun(
  projects: ProjectToConnect[],
  { maxOrgsPerRun, maxReposPerRun }: GithubOrgConnectionLimits,
): Set<string> {
  const segmentIds = new Set<string>()
  let orgs = 0
  let repos = 0
  for (const project of [...projects].sort(smallestFirst)) {
    const overTheLimits =
      orgs + project.orgs.length > maxOrgsPerRun || repos + project.repos > maxReposPerRun
    if (orgs > 0 && overTheLimits) break
    segmentIds.add(project.cdpSegmentId)
    orgs += project.orgs.length
    repos += project.repos
  }
  return segmentIds
}

function mayStillBeConnected(outcome: GithubOrgCheck['outcome']): boolean {
  return outcome === 'retry-github-lookup' || outcome.startsWith('hold-')
}

// A project connected without one of its orgs has code from then on, and that org is held for good.
function projectsWithAnOrgToWaitFor(checks: GithubOrgCheck[]): Set<string> {
  const segmentIds = new Set<string>()
  for (const { outcome, cdpSegmentId } of checks) {
    if (mayStillBeConnected(outcome) && cdpSegmentId !== null) segmentIds.add(cdpSegmentId)
  }
  return segmentIds
}

export function planGithubOrgConnections(
  checks: GithubOrgCheck[],
  repoLists: ReadonlyMap<string, GithubOrgRepoList>,
  limits: GithubOrgConnectionLimits,
): GithubOrgConnection[] {
  const ready = checks.filter(isReady)
  const listOf = (check: ReadyGithubOrg) => repoLists.get(githubOrgKey(check.githubOrg))
  const withAnOrgToWaitFor = projectsWithAnOrgToWaitFor(checks)
  const withoutEveryList = new Set(
    ready.filter((check) => listOf(check)?.status !== 'listed').map((check) => check.cdpSegmentId),
  )
  const stepOf = (cdpSegmentId: string, repoUrls: string[]): GithubOrgConnectionStep => {
    if (withAnOrgToWaitFor.has(cdpSegmentId)) return 'wait-for-org-of-same-project'
    if (withoutEveryList.has(cdpSegmentId)) return 'retry-repo-list'
    return repoUrls.length === 0 ? 'nothing-to-connect' : 'connect-on-a-later-run'
  }

  const connections = ready.map((check): GithubOrgConnection => {
    const list = listOf(check)
    const repoUrls = list?.status === 'listed' ? list.repoUrls : []
    return {
      githubOrg: check.githubOrg,
      githubOrgId: check.githubOrgId,
      pccProjectId: check.pccProjectId,
      cdpSegmentId: check.cdpSegmentId,
      cdpProjectSlug: check.cdpProjectSlug,
      step: stepOf(check.cdpSegmentId, repoUrls),
      repoUrls,
    }
  })

  const waiting = connections.filter(({ step }) => step === 'connect-on-a-later-run')
  const thisRun = projectsOfThisRun(groupByCdpProject(waiting), limits)
  return connections.map((connection) =>
    connection.step === 'connect-on-a-later-run' && thisRun.has(connection.cdpSegmentId)
      ? { ...connection, step: 'connect-this-run' }
      : connection,
  )
}

export interface GithubOrgConnectionsSummary extends Partial<
  Record<GithubOrgConnectionStep, number>
> {
  ready: number
  reposThisRun: number
}

export function summarizeGithubOrgConnections(
  connections: GithubOrgConnection[],
): GithubOrgConnectionsSummary {
  const summary: GithubOrgConnectionsSummary = { ready: connections.length, reposThisRun: 0 }
  for (const { step, repoUrls } of connections) {
    summary[step] = (summary[step] ?? 0) + 1
    if (step === 'connect-this-run') summary.reposThisRun += repoUrls.length
  }
  return summary
}
