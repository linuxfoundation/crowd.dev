import { parseParquetInt } from '../parser/rowParser'
import { readSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

export const GITHUB_ORGS_PLATFORM = 'pcc-github'
export const GITHUB_ORGS_SOURCE_NAME = 'itx-github-orgs'

export const GITHUB_ORG_REPO_LIMIT = 100

const DEFAULT_MAX_ORGS_CONNECTED_PER_RUN = 10
const DEFAULT_MAX_REPOS_CONNECTED_PER_RUN = 200

export function readGithubOrgSyncMode(): SyncStepMode {
  return readSyncStepMode(process.env.PCC_GITHUB_ORG_SYNC)
}

export interface GithubOrgConnectionLimits {
  maxOrgsPerRun: number
  maxReposPerRun: number
}

function positiveInteger(value: string | undefined, fallback: number): number {
  const parsed = Number(value)
  return Number.isInteger(parsed) && parsed > 0 ? parsed : fallback
}

export function readGithubOrgConnectionLimits(
  env: NodeJS.ProcessEnv = process.env,
): GithubOrgConnectionLimits {
  return {
    maxOrgsPerRun: positiveInteger(
      env.PCC_GITHUB_ORG_SYNC_MAX_PER_RUN,
      DEFAULT_MAX_ORGS_CONNECTED_PER_RUN,
    ),
    maxReposPerRun: positiveInteger(
      env.PCC_GITHUB_ORG_SYNC_MAX_REPOS_PER_RUN,
      DEFAULT_MAX_REPOS_CONNECTED_PER_RUN,
    ),
  }
}

export interface PccGithubOrg {
  githubOrg: string
  pccProjectId: string
  markedShared: boolean
  pccProjectName: string | null
  pccProjectSlug: string | null
  pccProjectStatus: string | null
  pccChildProjects: number
}

function text(value: unknown): string | null {
  if (value == null) return null
  const trimmed = String(value).trim()
  return trimmed === '' ? null : trimmed
}

function count(value: unknown): number {
  const parsed = parseParquetInt(value)
  return Number.isFinite(parsed) && parsed > 0 ? Math.trunc(parsed) : 0
}

function isTrue(value: unknown): boolean {
  return value === true || (typeof value === 'string' && value.trim().toLowerCase() === 'true')
}

export function parseGithubOrgRow(raw: Record<string, unknown>): PccGithubOrg | null {
  const githubOrg = text(raw.GITHUB_ORG)
  const pccProjectId = text(raw.PROJECT_ID)
  if (!githubOrg || !pccProjectId) return null

  return {
    githubOrg,
    pccProjectId,
    markedShared: isTrue(raw.SHARED),
    pccProjectName: text(raw.PROJECT_NAME),
    pccProjectSlug: text(raw.PROJECT_SLUG),
    pccProjectStatus: text(raw.PROJECT_STATUS),
    pccChildProjects: count(raw.CHILD_PROJECTS),
  }
}

export interface GithubOrgsSummary {
  rows: number
  orgs: number
  orgsOnSeveralPccProjects: number
  rowsMarkedShared: number
  rowsOnPccProjectsWithChildren: number
  rowsWithoutPccProject: number
  byPccProjectStatus: Record<string, number>
}

const UNKNOWN_PCC_STATUS = 'unknown'

export function summarizeGithubOrgs(rows: PccGithubOrg[]): GithubOrgsSummary {
  const pccProjectsByOrg = new Map<string, Set<string>>()
  const byPccProjectStatus: Record<string, number> = {}

  for (const row of rows) {
    const org = row.githubOrg.toLowerCase()
    const pccProjects = pccProjectsByOrg.get(org) ?? new Set<string>()
    pccProjects.add(row.pccProjectId)
    pccProjectsByOrg.set(org, pccProjects)

    const status = row.pccProjectStatus ?? UNKNOWN_PCC_STATUS
    byPccProjectStatus[status] = (byPccProjectStatus[status] ?? 0) + 1
  }

  return {
    rows: rows.length,
    orgs: pccProjectsByOrg.size,
    orgsOnSeveralPccProjects: [...pccProjectsByOrg.values()].filter(
      (pccProjects) => pccProjects.size > 1,
    ).length,
    rowsMarkedShared: rows.filter((row) => row.markedShared).length,
    rowsOnPccProjectsWithChildren: rows.filter((row) => row.pccChildProjects > 0).length,
    rowsWithoutPccProject: rows.filter((row) => row.pccProjectName === null).length,
    byPccProjectStatus,
  }
}
