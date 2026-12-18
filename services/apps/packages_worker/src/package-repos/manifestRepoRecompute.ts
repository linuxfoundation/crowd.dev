import type { PackageRepoSignal } from '@crowd/data-access-layer/src/packages/repoConfidence'

import { normalizeScmUrl } from '../maven/extract'
import { parseRepoUrl } from '../maven/normalize'
import { canonicalizeRepoUrl } from '../utils/canonicalizeRepoUrl'
import { OwnershipEvidence, repoOwnerFromCanonical } from '../utils/ownershipMatch'
import { ResolvedManifestRepo, resolveManifestRepo } from '../utils/resolveManifestRepo'

export const MANIFEST_BACKFILL_ECOSYSTEMS = [
  'npm',
  'nuget',
  'maven',
  'rubygems',
  'pypi',
  'cargo',
] as const
export type ManifestBackfillEcosystem = (typeof MANIFEST_BACKFILL_ECOSYSTEMS)[number]

export type SignalFilter = PackageRepoSignal | 'all'

export interface StoredManifestUrls {
  declaredRepositoryUrl: string | null
  homepage: string | null
  repositoryUrl: string | null
}

export interface RecomputedRepo {
  url: string
  host: string
  owner: string | null
  signal: PackageRepoSignal
}

export type ManifestRepoPlan =
  | { action: 'link'; repo: RecomputedRepo }
  | {
      action: 'skip'
      reason: 'unresolved' | 'host_gate_rejected' | 'signal_filtered' | 'repository_url_mismatch'
      repo?: RecomputedRepo
    }

export interface StoredMaintainer {
  username: string
  role: string | null
}

// RubyGems authors are display names, not handles (ADR-0022). Maven stores an email or display
// name as username when a POM has no id, so only its namespace counts (as in V1789034800).
export function ownershipEvidenceFor(
  ecosystem: ManifestBackfillEcosystem,
  namespace: string | null,
  maintainers: StoredMaintainer[],
): Omit<OwnershipEvidence, 'repoOwner'> {
  const usernames = (roles?: string[]) =>
    maintainers.filter((m) => !roles || roles.includes(m.role ?? '')).map((m) => m.username)
  switch (ecosystem) {
    case 'npm':
      return { namespace, maintainers: usernames(['maintainer']) }
    case 'maven':
      return { namespace }
    case 'rubygems':
      return {}
    case 'nuget':
    case 'pypi':
    case 'cargo':
      return { maintainers: usernames() }
  }
}

function recomputeMaven(stored: StoredManifestUrls): RecomputedRepo | null {
  const scmUrl = normalizeScmUrl(stored.declaredRepositoryUrl)
  if (scmUrl) {
    const parsed = parseRepoUrl(scmUrl)
    if (!parsed) return null
    const owner = parsed.host === 'other' ? null : parsed.owner
    return { url: scmUrl, host: parsed.host, owner, signal: 'primary' }
  }
  const fallback = resolveManifestRepo([
    { field: 'url', url: stored.homepage, signal: 'secondary' },
  ])
  return fallback ? fromResolved(fallback) : null
}

function fromResolved(resolved: ResolvedManifestRepo): RecomputedRepo {
  return {
    url: resolved.repo.url,
    host: resolved.repo.host,
    owner: repoOwnerFromCanonical(resolved.repo),
    signal: resolved.signal,
  }
}

export function recomputeManifestRepo(
  ecosystem: ManifestBackfillEcosystem,
  stored: StoredManifestUrls,
): RecomputedRepo | null {
  if (ecosystem === 'maven') return recomputeMaven(stored)
  const resolved = resolveManifestRepo([
    { field: 'declared_repository_url', url: stored.declaredRepositoryUrl, signal: 'primary' },
    { field: 'homepage', url: stored.homepage, signal: 'secondary' },
  ])
  return resolved ? fromResolved(resolved) : null
}

function homepageFailsHostGate(stored: StoredManifestUrls): boolean {
  const homepage = stored.homepage?.trim()
  return !!homepage && canonicalizeRepoUrl(homepage)?.host === 'other'
}

export function planManifestRepoLink(
  ecosystem: ManifestBackfillEcosystem,
  stored: StoredManifestUrls,
  signalFilter: SignalFilter,
): ManifestRepoPlan {
  const repo = recomputeManifestRepo(ecosystem, stored)
  if (!repo) {
    return {
      action: 'skip',
      reason: homepageFailsHostGate(stored) ? 'host_gate_rejected' : 'unresolved',
    }
  }
  if (signalFilter !== 'all' && repo.signal !== signalFilter) {
    return { action: 'skip', reason: 'signal_filtered', repo }
  }
  if (stored.repositoryUrl !== null && stored.repositoryUrl !== repo.url) {
    return { action: 'skip', reason: 'repository_url_mismatch', repo }
  }
  return { action: 'link', repo }
}
