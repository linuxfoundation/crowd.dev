import { lockProjectCatalogOnboardingTarget } from '@crowd/data-access-layer/src/project-catalog'
import type { QueryExecutor } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'

import type { GithubOrgConnection } from './githubOrgConnectionPlan'
import { recordGithubOrgConnection } from './githubOrgConnectionRecord'

const log = getServiceChildLogger('githubOrgConnect')

export interface ConnectReposResult {
  outcome: 'onboarded' | 'error'
  error: string | null
}

export type ConnectRepos = (input: {
  segmentId: string
  repoUrls: string[]
}) => Promise<ConnectReposResult>

export interface GithubOrgConnectDeps {
  qx: QueryExecutor
  connectRepos: ConnectRepos
}

export interface GithubOrgConnectSummary {
  projectsConnected: number
  projectsFailed: number
  orgsConnected: number
  reposConnected: number
  orgsNotRecorded: number
}

function orgsOfThisRunByCdpProject(
  connections: GithubOrgConnection[],
): Map<string, GithubOrgConnection[]> {
  const projects = new Map<string, GithubOrgConnection[]>()
  for (const connection of connections) {
    if (connection.step !== 'connect-this-run') continue
    projects.set(connection.cdpSegmentId, [
      ...(projects.get(connection.cdpSegmentId) ?? []),
      connection,
    ])
  }
  return projects
}

// The backend replaces the repository list of the integration on every connect: the lock is the
// one the onboarding bot takes on the PCC project, so the two never write the same project at once.
async function connectReposOfCdpProject(
  pccProjectId: string,
  segmentId: string,
  repoUrls: string[],
  { qx, connectRepos }: GithubOrgConnectDeps,
): Promise<string | null> {
  try {
    const { outcome, error } = await qx.tx(async (tx) => {
      await lockProjectCatalogOnboardingTarget(tx, pccProjectId)
      return connectRepos({ segmentId, repoUrls })
    })
    return outcome === 'onboarded' ? null : (error ?? 'unknown error')
  } catch (err) {
    return (err as Error).message
  }
}

export async function connectPlannedGithubOrgs(
  jobId: number,
  connections: GithubOrgConnection[],
  { qx, connectRepos }: GithubOrgConnectDeps,
): Promise<GithubOrgConnectSummary> {
  const summary: GithubOrgConnectSummary = {
    projectsConnected: 0,
    projectsFailed: 0,
    orgsConnected: 0,
    reposConnected: 0,
    orgsNotRecorded: 0,
  }

  for (const [cdpSegmentId, orgs] of orgsOfThisRunByCdpProject(connections)) {
    const repoUrls = [...new Set(orgs.flatMap((org) => org.repoUrls))]
    const project = {
      jobId,
      cdpSegmentId,
      cdpProjectSlug: orgs[0].cdpProjectSlug,
      githubOrgs: orgs.map(({ githubOrg }) => githubOrg),
      repos: repoUrls.length,
    }

    const error = await connectReposOfCdpProject(orgs[0].pccProjectId, cdpSegmentId, repoUrls, {
      qx,
      connectRepos,
    })
    if (error !== null) {
      summary.projectsFailed++
      log.error({ ...project, error }, 'PCC GitHub orgs not connected')
      continue
    }

    summary.projectsConnected++
    for (const org of orgs) {
      summary.orgsConnected++
      summary.reposConnected += org.repoUrls.length
      log.info(
        {
          jobId,
          githubOrg: org.githubOrg,
          pccProjectId: org.pccProjectId,
          cdpSegmentId,
          cdpProjectSlug: org.cdpProjectSlug,
          repos: org.repoUrls.length,
        },
        'PCC GitHub org connected',
      )
      try {
        await recordGithubOrgConnection(qx, org)
      } catch (err) {
        summary.orgsNotRecorded++
        log.error(
          { jobId, githubOrg: org.githubOrg, pccProjectId: org.pccProjectId, cdpSegmentId, err },
          'PCC GitHub org connected but not recorded',
        )
      }
    }
  }

  log.info({ jobId, ...summary }, 'PCC GitHub orgs connected')
  return summary
}
