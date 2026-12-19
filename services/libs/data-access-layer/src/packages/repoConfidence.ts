export type PackageRepoSource = 'declared' | 'deps_dev' | 'heuristic' | 'manual'
export type PackageRepoSignal = 'primary' | 'secondary'
export type PackageRepoOwnershipMatch = 'matched' | 'unmatched' | 'no_evidence'
export type PackageRepoConfidenceLabel = 'high' | 'medium' | 'low'

export const CONFIDENCE_HIGH_THRESHOLD = 0.8
export const CONFIDENCE_MEDIUM_THRESHOLD = 0.5

export function packageRepoConfidenceLabel(confidence: number): PackageRepoConfidenceLabel {
  if (confidence >= CONFIDENCE_HIGH_THRESHOLD) return 'high'
  if (confidence >= CONFIDENCE_MEDIUM_THRESHOLD) return 'medium'
  return 'low'
}

export type PackageRepoLinkClaim = {
  source: PackageRepoSource
  signal?: PackageRepoSignal
  ownershipMatch?: PackageRepoOwnershipMatch
  provenance?: string | null
}

export function packageRepoLinkClaimParams(claim: PackageRepoLinkClaim): {
  source: PackageRepoSource
  signal: PackageRepoSignal
  ownershipMatch: PackageRepoOwnershipMatch
  provenance: string | null
} {
  return {
    source: claim.source,
    signal: claim.signal ?? 'primary',
    ownershipMatch: claim.ownershipMatch ?? 'no_evidence',
    provenance: claim.provenance ?? null,
  }
}

// A competing GitHub repo demotes a non-GitHub link (see package_repo_confidence).
// Only live, unblocked links compete, so removing or blocking a GitHub link lifts the penalty.
export function competingGithubRepoExpr(packageIdExpr: string, repoIdExpr: string): string {
  return `EXISTS (
        SELECT 1
          FROM package_repos competing
          JOIN repos competing_repo ON competing_repo.id = competing.repo_id
         WHERE competing.package_id = ${packageIdExpr}
           AND competing.repo_id <> ${repoIdExpr}
           AND competing.deleted_at IS NULL
           AND NOT competing.blocked
           AND competing_repo.host = 'github'
      )`
}

export function packageRepoBlockedExpr(repoAlias: string, provenanceExpr: string): string {
  return `package_repo_blocked(${repoAlias}.url, ${provenanceExpr})`
}

// Tinybird versions package_repos by verified_at, so every write, deletes included, must move it
// forward. clock_timestamp(), not NOW(), keeps a delete and a revive in one transaction ordered.
export function nextPackageRepoVersion(alias: string): string {
  return `GREATEST(clock_timestamp(), ${alias}.verified_at + interval '1 millisecond')`
}

// Hard deletes never reach Tinybird (ADR-0001): writers soft-delete package_repos through this.
// `predicate` uses unqualified columns.
export function softDeletePackageReposSql(predicate: string): string {
  return `UPDATE package_repos
      SET deleted_at  = NOW(),
          verified_at = ${nextPackageRepoVersion('package_repos')}
    WHERE deleted_at IS NULL
      AND (${predicate})`
}

export type PackageRepoClaimExprs = {
  source: string
  signal: string
  ownershipMatch: string
  provenance: string
}

// A new claim's fields arrive as bound parameters; a rescore of existing rows reads them
// back off the stored row instead.
export const CLAIM_FROM_PARAMS: PackageRepoClaimExprs = {
  source: '$(source)',
  signal: '$(signal)',
  ownershipMatch: '$(ownershipMatch)',
  provenance: '$(provenance)',
}

export function claimFromRow(alias: string): PackageRepoClaimExprs {
  return {
    source: `${alias}.source`,
    signal: `${alias}.signal`,
    ownershipMatch: `${alias}.ownership_match`,
    provenance: `${alias}.provenance`,
  }
}

// Keep-highest arbitrates between sources, not within one: a same-source write restates its
// own row and always replaces, downgrades included (ADR-0020). A deleted row is replaced wholesale.
export const KEEP_HIGHEST_CONFLICT_UPDATE = `source           = CASE WHEN package_repos.deleted_at IS NOT NULL
                                   OR EXCLUDED.confidence > package_repos.confidence
                                 THEN EXCLUDED.source ELSE package_repos.source END,
         signal           = CASE WHEN package_repos.deleted_at IS NOT NULL
                                   OR EXCLUDED.source = package_repos.source
                                   OR EXCLUDED.confidence > package_repos.confidence
                                 THEN EXCLUDED.signal ELSE package_repos.signal END,
         ownership_match  = CASE WHEN package_repos.deleted_at IS NOT NULL
                                   OR EXCLUDED.source = package_repos.source
                                   OR EXCLUDED.confidence > package_repos.confidence
                                 THEN EXCLUDED.ownership_match ELSE package_repos.ownership_match END,
         provenance       = CASE WHEN package_repos.deleted_at IS NOT NULL
                                   OR EXCLUDED.source = package_repos.source
                                   OR EXCLUDED.confidence > package_repos.confidence
                                 THEN EXCLUDED.provenance ELSE package_repos.provenance END,
         blocked          = CASE WHEN package_repos.deleted_at IS NOT NULL
                                   OR EXCLUDED.source = package_repos.source
                                   OR EXCLUDED.confidence > package_repos.confidence
                                 THEN EXCLUDED.blocked ELSE package_repos.blocked END,
         confidence       = CASE WHEN package_repos.deleted_at IS NOT NULL
                                   OR EXCLUDED.source = package_repos.source
                                 THEN EXCLUDED.confidence
                                 ELSE GREATEST(EXCLUDED.confidence, package_repos.confidence) END,
         deleted_at       = NULL,
         verified_at      = ${nextPackageRepoVersion('package_repos')}`

// The only path that may produce a package_repos confidence value (V1797466781). Needs the package
// and repo rows joined; a writer storing `blocked` must store the same expression it passes here.
export function packageRepoConfidenceCall(
  packageAlias: string,
  repoAlias: string,
  claim: PackageRepoClaimExprs = CLAIM_FROM_PARAMS,
  competingGithubExpr?: string,
  blockedExpr?: string,
): string {
  const competing =
    competingGithubExpr ?? competingGithubRepoExpr(`${packageAlias}.id`, `${repoAlias}.id`)
  const blocked = blockedExpr ?? packageRepoBlockedExpr(repoAlias, claim.provenance)
  return `package_repo_confidence(
        ${claim.source}, ${packageAlias}.ecosystem, ${claim.signal}, ${claim.ownershipMatch}, ${claim.provenance},
        ${repoAlias}.archived, ${repoAlias}.is_fork, ${repoAlias}.disabled, ${repoAlias}.host,
        ${competing},
        ${blocked},
        ${repoAlias}.id
      )`
}
