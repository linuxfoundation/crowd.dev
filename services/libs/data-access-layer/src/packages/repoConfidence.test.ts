import { describe, expect, it } from 'vitest'

import {
  CONFIDENCE_HIGH_THRESHOLD,
  CONFIDENCE_MEDIUM_THRESHOLD,
  competingGithubRepoExpr,
  packageRepoConfidenceCall,
  packageRepoConfidenceLabel,
  packageRepoLinkClaimParams,
} from './repoConfidence'

describe('packageRepoConfidenceLabel', () => {
  it('labels on the exported thresholds', () => {
    expect(packageRepoConfidenceLabel(CONFIDENCE_HIGH_THRESHOLD)).toBe('high')
    expect(packageRepoConfidenceLabel(0.99)).toBe('high')
    expect(packageRepoConfidenceLabel(CONFIDENCE_MEDIUM_THRESHOLD)).toBe('medium')
    expect(packageRepoConfidenceLabel(0.79)).toBe('medium')
    expect(packageRepoConfidenceLabel(0.49)).toBe('low')
  })

  it('keeps the uniqueness offset inside the label band', () => {
    expect(packageRepoConfidenceLabel(0.803999999)).toBe('high')
    expect(packageRepoConfidenceLabel(0.503999999)).toBe('medium')
  })
})

describe('packageRepoLinkClaimParams', () => {
  it('defaults missing claim fields (signal, ownershipMatch, provenance)', () => {
    expect(packageRepoLinkClaimParams({ source: 'declared' })).toEqual({
      source: 'declared',
      signal: 'primary',
      ownershipMatch: 'no_evidence',
      provenance: null,
    })
  })

  it('passes an explicit claim through untouched', () => {
    expect(
      packageRepoLinkClaimParams({
        source: 'deps_dev',
        signal: 'secondary',
        ownershipMatch: 'matched',
        provenance: 'SLSA_ATTESTATION',
      }),
    ).toEqual({
      source: 'deps_dev',
      signal: 'secondary',
      ownershipMatch: 'matched',
      provenance: 'SLSA_ATTESTATION',
    })
  })
})

describe('packageRepoConfidenceCall', () => {
  it('binds a new claim to parameters by default', () => {
    const sql = packageRepoConfidenceCall('p', 'r')
    expect(sql).toContain('$(source)')
    expect(sql).toContain('$(signal)')
    expect(sql).toContain('$(provenance)')
    expect(sql).toContain('$(ownershipMatch)')
    expect(sql).toContain('p.ecosystem')
    expect(sql).toContain('r.archived')
  })

  it('reads a rescored claim off the stored row', () => {
    const sql = packageRepoConfidenceCall('p', 'r', {
      source: 'pr.source',
      signal: 'pr.signal',
      ownershipMatch: 'pr.ownership_match',
      provenance: 'pr.provenance',
    })
    expect(sql).not.toContain('$(')
    expect(sql).toContain('pr.signal')
    expect(sql).toContain('pr.provenance')
    expect(sql).toContain('pr.ownership_match')
  })

  it('looks the block up with the claim provenance by default', () => {
    expect(packageRepoConfidenceCall('p', 'r')).toContain(
      'package_repo_blocked(r.url, $(provenance))',
    )
    expect(
      packageRepoConfidenceCall('p', 'r', {
        source: 'pr.source',
        signal: 'pr.signal',
        ownershipMatch: 'pr.ownership_match',
        provenance: 'pr.provenance',
      }),
    ).toContain('package_repo_blocked(r.url, pr.provenance)')
  })

  it('passes a precomputed blocked flag through instead of looking it up again', () => {
    const sql = packageRepoConfidenceCall('p', 'r', undefined, undefined, 'bl.blocked')
    expect(sql).toContain('bl.blocked')
    expect(sql).not.toContain('package_repo_blocked')
  })
})

describe('competingGithubRepoExpr', () => {
  it('counts only live, unblocked links as competing', () => {
    const sql = competingGithubRepoExpr('p.id', 'r.id')
    expect(sql).toContain('competing.deleted_at IS NULL')
    expect(sql).toContain('NOT competing.blocked')
  })
})
