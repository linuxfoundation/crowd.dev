import { DEFAULT_TENANT_ID } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { SegmentStatus } from '@crowd/types'

import type { PccGithubOrg } from './githubOrgs'

const PCC_ACTIVE_STATUS = 'Active'

export type GithubOrgOutcome =
  | 'skip-pcc-project-not-found'
  | 'skip-pcc-project-not-active'
  | 'wait-no-cdp-project'
  | 'hold-several-cdp-projects'
  | 'skip-cdp-project-not-active'
  | 'skip-cdp-project-not-lf'
  | 'already-in-cdp'
  | 'fix-in-pcc'
  | 'hold-decision'
  | 'hold-org-on-several-pcc-projects'
  | 'hold-marked-shared'
  | 'hold-project-has-code'
  | 'passes-data-checks'

export type GithubOrgStopDecision = 'hold' | 'fix-in-pcc'

export interface GithubOrgStop {
  githubOrg: string
  pccProjectId: string
  decision: GithubOrgStopDecision
  reason: string
}

export interface GithubOrgTarget {
  segmentId: string
  slug: string
  pccProjectId: string
  status: string
  isLF: boolean
  repos: number
  githubOrgsWithRepos: string[]
}

export interface GithubOrgFacts {
  targets: GithubOrgTarget[]
  stops: GithubOrgStop[]
}

export interface GithubOrgCheck {
  githubOrg: string
  pccProjectId: string
  pccProjectName: string | null
  outcome: GithubOrgOutcome
  cdpProjectSlug: string | null
  reposOnCdpProject: number
  reason: string | null
}

function orgKey(githubOrg: string): string {
  return githubOrg.trim().toLowerCase()
}

function stopKey(githubOrg: string, pccProjectId: string): string {
  return `${orgKey(githubOrg)}|${pccProjectId}`
}

function groupTargetsByPccProject(targets: GithubOrgTarget[]): Map<string, GithubOrgTarget[]> {
  const byPccProject = new Map<string, GithubOrgTarget[]>()
  for (const target of targets) {
    const sameProject = byPccProject.get(target.pccProjectId)
    if (sameProject) sameProject.push(target)
    else byPccProject.set(target.pccProjectId, [target])
  }
  return byPccProject
}

function countPccProjectsByOrg(orgs: PccGithubOrg[]): Map<string, number> {
  const pccProjectsByOrg = new Map<string, Set<string>>()
  for (const org of orgs) {
    const key = orgKey(org.githubOrg)
    const pccProjects = pccProjectsByOrg.get(key) ?? new Set<string>()
    pccProjects.add(org.pccProjectId)
    pccProjectsByOrg.set(key, pccProjects)
  }
  return new Map([...pccProjectsByOrg].map(([org, pccProjects]) => [org, pccProjects.size]))
}

interface Verdict {
  outcome: GithubOrgOutcome
  target?: GithubOrgTarget
  reason?: string
}

function stoppedByDecision(stop: GithubOrgStop, target: GithubOrgTarget): Verdict {
  return {
    outcome: stop.decision === 'fix-in-pcc' ? 'fix-in-pcc' : 'hold-decision',
    target,
    reason: stop.reason,
  }
}

export function checkGithubOrgs(orgs: PccGithubOrg[], facts: GithubOrgFacts): GithubOrgCheck[] {
  const targetsByPccProject = groupTargetsByPccProject(facts.targets)
  const stops = new Map(
    facts.stops.map((stop) => [stopKey(stop.githubOrg, stop.pccProjectId), stop]),
  )
  const pccProjectsByOrg = countPccProjectsByOrg(orgs)

  const judge = (org: PccGithubOrg): Verdict => {
    if (org.pccProjectName === null) return { outcome: 'skip-pcc-project-not-found' }
    if (org.pccProjectStatus !== PCC_ACTIVE_STATUS) {
      return { outcome: 'skip-pcc-project-not-active' }
    }

    const targets = targetsByPccProject.get(org.pccProjectId) ?? []
    if (targets.length === 0) return { outcome: 'wait-no-cdp-project' }
    if (targets.length > 1) return { outcome: 'hold-several-cdp-projects' }

    const [target] = targets
    if (target.status !== SegmentStatus.ACTIVE) {
      return { outcome: 'skip-cdp-project-not-active', target }
    }
    if (!target.isLF) return { outcome: 'skip-cdp-project-not-lf', target }
    if (target.githubOrgsWithRepos.includes(orgKey(org.githubOrg))) {
      return { outcome: 'already-in-cdp', target }
    }

    const stop = stops.get(stopKey(org.githubOrg, org.pccProjectId))
    if (stop) return stoppedByDecision(stop, target)
    if ((pccProjectsByOrg.get(orgKey(org.githubOrg)) ?? 0) > 1) {
      return { outcome: 'hold-org-on-several-pcc-projects', target }
    }
    if (org.markedShared) return { outcome: 'hold-marked-shared', target }
    if (target.repos > 0) return { outcome: 'hold-project-has-code', target }

    return { outcome: 'passes-data-checks', target }
  }

  return orgs.map((org) => {
    const { outcome, target, reason } = judge(org)
    return {
      githubOrg: org.githubOrg,
      pccProjectId: org.pccProjectId,
      pccProjectName: org.pccProjectName,
      outcome,
      cdpProjectSlug: target?.slug ?? null,
      reposOnCdpProject: target?.repos ?? 0,
      reason: reason ?? null,
    }
  })
}

export function countByOutcome(
  checks: GithubOrgCheck[],
): Partial<Record<GithubOrgOutcome, number>> {
  const counts: Partial<Record<GithubOrgOutcome, number>> = {}
  for (const { outcome } of checks) {
    counts[outcome] = (counts[outcome] ?? 0) + 1
  }
  return counts
}

interface TargetSegmentRow {
  segmentId: string
  slug: string
  pccProjectId: string
  status: string
  isLF: boolean
}

interface SegmentReposRow {
  segmentId: string
  githubOrg: string | null
  repos: string
}

export async function loadGithubOrgTargets(
  qx: QueryExecutor,
  pccProjectIds: string[],
): Promise<GithubOrgTarget[]> {
  if (pccProjectIds.length === 0) return []

  const segments: TargetSegmentRow[] = await qx.select(
    `
    SELECT id AS "segmentId", slug, "sourceId" AS "pccProjectId", status::text AS status, "isLF"
    FROM segments
    WHERE type = 'subproject'
      AND "sourceId" = ANY($(pccProjectIds)::text[])
      AND "tenantId" = $(tenantId)
    ORDER BY slug, id
    `,
    { pccProjectIds, tenantId: DEFAULT_TENANT_ID },
  )
  if (segments.length === 0) return []

  const repoCounts: SegmentReposRow[] = await qx.select(
    `
    SELECT
      r."segmentId",
      CASE
        WHEN LOWER(r.url) LIKE 'https://github.com/%' THEN LOWER(SPLIT_PART(r.url, '/', 4))
      END AS "githubOrg",
      COUNT(*) AS repos
    FROM repositories r
    WHERE r."segmentId" = ANY($(segmentIds)::uuid[])
      AND r."deletedAt" IS NULL
    GROUP BY 1, 2
    `,
    { segmentIds: segments.map(({ segmentId }) => segmentId) },
  )

  const targets = new Map<string, GithubOrgTarget>(
    segments.map((segment) => [
      segment.segmentId,
      { ...segment, repos: 0, githubOrgsWithRepos: [] },
    ]),
  )
  for (const { segmentId, githubOrg, repos } of repoCounts) {
    const target = targets.get(segmentId)
    if (!target) continue
    target.repos += parseInt(repos, 10)
    if (githubOrg) target.githubOrgsWithRepos.push(githubOrg)
  }
  return [...targets.values()]
}

export async function loadGithubOrgStops(qx: QueryExecutor): Promise<GithubOrgStop[]> {
  return qx.select(
    `
    SELECT "githubOrg", "pccProjectId", decision, reason
    FROM "pccGithubOrgDecisions"
    WHERE decision IN ('hold', 'fix-in-pcc')
    `,
  )
}

export async function loadGithubOrgFacts(
  qx: QueryExecutor,
  orgs: PccGithubOrg[],
): Promise<GithubOrgFacts> {
  const pccProjectIds = [...new Set(orgs.map(({ pccProjectId }) => pccProjectId))]
  const [targets, stops] = await Promise.all([
    loadGithubOrgTargets(qx, pccProjectIds),
    loadGithubOrgStops(qx),
  ])
  return { targets, stops }
}
