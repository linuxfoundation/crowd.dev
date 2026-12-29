import { DEFAULT_TENANT_ID, canonicalizeRepoUrl } from '@crowd/common'
import { findGithubOwnerRepoPlacements } from '@crowd/data-access-layer/src/repositories'
import type { IGithubOwnerRepoPlacement } from '@crowd/data-access-layer/src/repositories'
import type { QueryExecutor } from '@crowd/database'
import { SegmentStatus } from '@crowd/types'

import type { GithubOrgLookup } from './githubOrgLookup'
import { GITHUB_ORG_REPO_LIMIT } from './githubOrgs'
import type { PccGithubOrg } from './githubOrgs'

const PCC_ACTIVE_STATUS = 'Active'

export type GithubOrgOutcome =
  | 'skip-pcc-project-not-found'
  | 'skip-pcc-project-not-active'
  | 'wait-no-cdp-project'
  | 'hold-no-cdp-subproject'
  | 'hold-several-cdp-projects'
  | 'skip-cdp-project-not-active'
  | 'skip-cdp-project-not-lf'
  | 'already-in-cdp'
  | 'hold-cdp-project-has-no-insights-project'
  | 'fix-in-pcc-org-not-on-github'
  | 'fix-in-pcc-org-is-a-user'
  | 'fix-in-pcc'
  | 'hold-decision'
  | 'hold-org-on-several-pcc-projects'
  | 'hold-marked-shared'
  | 'hold-project-has-code'
  | 'hold-org-repos-on-other-cdp-projects'
  | 'hold-org-repos-removed-from-cdp'
  | 'retry-github-lookup'
  | 'wait-org-has-no-public-repos'
  | 'hold-org-too-big'
  | 'ready-to-connect'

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
  hasInsightsProject: boolean
  repos: number
  githubOrgsWithRepos: string[]
}

export interface GithubOrgFacts {
  targets: GithubOrgTarget[]
  pccProjectIdsOnOtherCdpLevels: string[]
  orgRepoPlacements: IGithubOwnerRepoPlacement[]
  stops: GithubOrgStop[]
}

export interface GithubOrgCheck {
  githubOrg: string
  pccProjectId: string
  pccProjectName: string | null
  outcome: GithubOrgOutcome
  cdpSegmentId: string | null
  cdpProjectSlug: string | null
  reposOnCdpProject: number
  orgReposOnOtherCdpProjects: number
  orgReposRemovedFromCdp: number
  orgPublicReposOnGithub: number | null
  githubOrgId: number | null
  reason: string | null
}

export function githubOrgKey(githubOrg: string): string {
  return githubOrg.trim().toLowerCase()
}

function stopKey(githubOrg: string, pccProjectId: string): string {
  return `${githubOrgKey(githubOrg)}|${pccProjectId}`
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
    const key = githubOrgKey(org.githubOrg)
    const pccProjects = pccProjectsByOrg.get(key) ?? new Set<string>()
    pccProjects.add(org.pccProjectId)
    pccProjectsByOrg.set(key, pccProjects)
  }
  return new Map([...pccProjectsByOrg].map(([org, pccProjects]) => [org, pccProjects.size]))
}

function groupPlacementsByOrg(
  placements: IGithubOwnerRepoPlacement[],
): Map<string, IGithubOwnerRepoPlacement[]> {
  const byOrg = new Map<string, IGithubOwnerRepoPlacement[]>()
  for (const placement of placements) {
    const sameOrg = byOrg.get(placement.owner)
    if (sameOrg) sameOrg.push(placement)
    else byOrg.set(placement.owner, [placement])
  }
  return byOrg
}

interface OrgReposInCdp {
  onOtherProjects: number
  removed: number
}

function countOrgReposInCdp(
  placements: IGithubOwnerRepoPlacement[],
  targetSegmentId: string | undefined,
): OrgReposInCdp {
  let onOtherProjects = 0
  let removed = 0
  for (const placement of placements) {
    if (placement.segmentId !== targetSegmentId) onOtherProjects += placement.repos
    removed += placement.removedRepos
  }
  return { onOtherProjects, removed }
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

type TargetResolution = { settled: Verdict } | { open: GithubOrgTarget }

function targetResolver(facts: GithubOrgFacts): (org: PccGithubOrg) => TargetResolution {
  const targetsByPccProject = groupTargetsByPccProject(facts.targets)
  const onOtherCdpLevels = new Set(facts.pccProjectIdsOnOtherCdpLevels)

  return (org) => {
    if (org.pccProjectName === null) return { settled: { outcome: 'skip-pcc-project-not-found' } }
    if (org.pccProjectStatus !== PCC_ACTIVE_STATUS) {
      return { settled: { outcome: 'skip-pcc-project-not-active' } }
    }

    const targets = targetsByPccProject.get(org.pccProjectId) ?? []
    if (targets.length === 0) {
      return onOtherCdpLevels.has(org.pccProjectId)
        ? { settled: { outcome: 'hold-no-cdp-subproject' } }
        : { settled: { outcome: 'wait-no-cdp-project' } }
    }
    if (targets.length > 1) return { settled: { outcome: 'hold-several-cdp-projects' } }

    const [target] = targets
    if (target.status !== SegmentStatus.ACTIVE) {
      return { settled: { outcome: 'skip-cdp-project-not-active', target } }
    }
    if (!target.isLF) return { settled: { outcome: 'skip-cdp-project-not-lf', target } }
    if (target.githubOrgsWithRepos.includes(githubOrgKey(org.githubOrg))) {
      return { settled: { outcome: 'already-in-cdp', target } }
    }
    if (!target.hasInsightsProject) {
      return { settled: { outcome: 'hold-cdp-project-has-no-insights-project', target } }
    }
    return { open: target }
  }
}

export function githubOrgsToLookUp(orgs: PccGithubOrg[], facts: GithubOrgFacts): string[] {
  const resolveTarget = targetResolver(facts)
  const open = orgs.filter((org) => 'open' in resolveTarget(org))
  return [...new Set(open.map(({ githubOrg }) => githubOrgKey(githubOrg)))]
}

function sizeVerdict(lookup: GithubOrgLookup | undefined, target: GithubOrgTarget): Verdict {
  if (lookup?.status !== 'found') return { outcome: 'retry-github-lookup', target }
  if (lookup.publicRepos === 0) return { outcome: 'wait-org-has-no-public-repos', target }
  if (lookup.publicRepos >= GITHUB_ORG_REPO_LIMIT) return { outcome: 'hold-org-too-big', target }
  return { outcome: 'ready-to-connect', target }
}

export function checkGithubOrgs(
  orgs: PccGithubOrg[],
  facts: GithubOrgFacts,
  githubLookups: ReadonlyMap<string, GithubOrgLookup>,
): GithubOrgCheck[] {
  const targetsByPccProject = groupTargetsByPccProject(facts.targets)
  const resolveTarget = targetResolver(facts)
  const stops = new Map(
    facts.stops.map((stop) => [stopKey(stop.githubOrg, stop.pccProjectId), stop]),
  )
  const pccProjectsByOrg = countPccProjectsByOrg(orgs)
  const placementsByOrg = groupPlacementsByOrg(facts.orgRepoPlacements)
  const orgReposInCdp = (org: PccGithubOrg, target: GithubOrgTarget | undefined): OrgReposInCdp =>
    countOrgReposInCdp(placementsByOrg.get(githubOrgKey(org.githubOrg)) ?? [], target?.segmentId)

  const judge = (org: PccGithubOrg): Verdict => {
    const resolution = resolveTarget(org)
    if ('settled' in resolution) return resolution.settled

    const target = resolution.open
    const lookup = githubLookups.get(githubOrgKey(org.githubOrg))
    if (lookup?.status === 'not-found') return { outcome: 'fix-in-pcc-org-not-on-github', target }
    if (lookup?.status === 'found' && !lookup.isOrganization) {
      return { outcome: 'fix-in-pcc-org-is-a-user', target }
    }

    const stop = stops.get(stopKey(org.githubOrg, org.pccProjectId))
    if (stop) return stoppedByDecision(stop, target)
    if ((pccProjectsByOrg.get(githubOrgKey(org.githubOrg)) ?? 0) > 1) {
      return { outcome: 'hold-org-on-several-pcc-projects', target }
    }
    if (org.markedShared) return { outcome: 'hold-marked-shared', target }
    if (target.repos > 0) return { outcome: 'hold-project-has-code', target }

    const { onOtherProjects, removed } = orgReposInCdp(org, target)
    if (onOtherProjects > 0) return { outcome: 'hold-org-repos-on-other-cdp-projects', target }
    if (removed > 0) return { outcome: 'hold-org-repos-removed-from-cdp', target }

    return sizeVerdict(lookup, target)
  }

  return orgs.map((org) => {
    const { outcome, target, reason } = judge(org)
    const candidates = targetsByPccProject.get(org.pccProjectId) ?? []
    const ownTarget = target ?? (candidates.length === 1 ? candidates[0] : undefined)
    const { onOtherProjects, removed } = orgReposInCdp(org, ownTarget)
    const lookup = githubLookups.get(githubOrgKey(org.githubOrg))
    return {
      githubOrg: org.githubOrg,
      pccProjectId: org.pccProjectId,
      pccProjectName: org.pccProjectName,
      outcome,
      cdpSegmentId: target?.segmentId ?? null,
      cdpProjectSlug: target?.slug ?? null,
      reposOnCdpProject: target?.repos ?? 0,
      orgReposOnOtherCdpProjects: onOtherProjects,
      orgReposRemovedFromCdp: removed,
      orgPublicReposOnGithub: lookup?.status === 'found' ? lookup.publicRepos : null,
      githubOrgId: lookup?.status === 'found' ? lookup.githubOrgId : null,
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
  hasInsightsProject: boolean
}

interface SegmentRepositoryRow {
  segmentId: string
  url: string
}

export async function loadGithubOrgTargets(
  qx: QueryExecutor,
  pccProjectIds: string[],
): Promise<GithubOrgTarget[]> {
  if (pccProjectIds.length === 0) return []

  const segments: TargetSegmentRow[] = await qx.select(
    `
    SELECT
      id AS "segmentId",
      slug,
      "sourceId" AS "pccProjectId",
      status::text AS status,
      "isLF",
      EXISTS (
        SELECT 1
        FROM "insightsProjects" ip
        WHERE ip."segmentId" = segments.id
          AND ip."deletedAt" IS NULL
      ) AS "hasInsightsProject"
    FROM segments
    WHERE type = 'subproject'
      AND "sourceId" = ANY($(pccProjectIds)::text[])
      AND "tenantId" = $(tenantId)
    ORDER BY slug, id
    `,
    { pccProjectIds, tenantId: DEFAULT_TENANT_ID },
  )
  if (segments.length === 0) return []

  const repositories: SegmentRepositoryRow[] = await qx.select(
    `
    SELECT r."segmentId", r.url
    FROM repositories r
    WHERE r."segmentId" = ANY($(segmentIds)::uuid[])
      AND r."deletedAt" IS NULL
    `,
    { segmentIds: segments.map(({ segmentId }) => segmentId) },
  )

  const githubOrgsBySegment = new Map<string, Set<string>>(
    segments.map(({ segmentId }) => [segmentId, new Set<string>()]),
  )
  const reposBySegment = new Map<string, number>()
  for (const { segmentId, url } of repositories) {
    reposBySegment.set(segmentId, (reposBySegment.get(segmentId) ?? 0) + 1)
    const githubOrg = canonicalizeRepoUrl(url)?.owner
    if (githubOrg) githubOrgsBySegment.get(segmentId)?.add(githubOrg)
  }

  return segments.map((segment) => ({
    ...segment,
    repos: reposBySegment.get(segment.segmentId) ?? 0,
    githubOrgsWithRepos: [...(githubOrgsBySegment.get(segment.segmentId) ?? [])].sort(),
  }))
}

export async function loadPccProjectIdsOnOtherCdpLevels(
  qx: QueryExecutor,
  pccProjectIds: string[],
): Promise<string[]> {
  if (pccProjectIds.length === 0) return []

  const rows: { pccProjectId: string }[] = await qx.select(
    `
    SELECT DISTINCT "sourceId" AS "pccProjectId"
    FROM segments
    WHERE type <> 'subproject'
      AND "sourceId" = ANY($(pccProjectIds)::text[])
      AND "tenantId" = $(tenantId)
    `,
    { pccProjectIds, tenantId: DEFAULT_TENANT_ID },
  )
  return rows.map(({ pccProjectId }) => pccProjectId)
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
  const githubOrgs = [...new Set(orgs.map(({ githubOrg }) => githubOrgKey(githubOrg)))]
  const [targets, pccProjectIdsOnOtherCdpLevels, orgRepoPlacements, stops] = await Promise.all([
    loadGithubOrgTargets(qx, pccProjectIds),
    loadPccProjectIdsOnOtherCdpLevels(qx, pccProjectIds),
    findGithubOwnerRepoPlacements(qx, githubOrgs),
    loadGithubOrgStops(qx),
  ])
  return { targets, pccProjectIdsOnOtherCdpLevels, orgRepoPlacements, stops }
}
