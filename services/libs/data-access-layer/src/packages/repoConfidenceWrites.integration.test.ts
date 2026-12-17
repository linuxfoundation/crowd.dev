import { afterAll, beforeAll, beforeEach, describe, expect, it } from 'vitest'

import { getDbConnection } from '@crowd/database'

import { deleteMavenPackageRepoLinks } from '../osspckgs/repos'
import { BEST_REPO_LINK_JOIN } from '../osspckgs/sqlFragments'
import type { QueryExecutor } from '../queryExecutor'
import { pgpQx } from '../queryExecutor'
import {
  removeDeclaredPackageRepo,
  rescorePackageReposForRepos,
  upsertPackageRepo,
} from './repos'

// Integration test: hits the running packages-db, where V1788307300 defines
// package_repo_confidence and rescore_package_repo_confidence. Skipped when the DB env
// vars are missing so unit-test runs in CI stay green.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const FIXTURE = `cm1306-writes-${process.pid}`

type StoredLink = {
  source: string
  signal: string
  provenance: string | null
  confidence: number
}

describe.skipIf(!HAVE_DB)('package_repos write and rescore policy', () => {
  let qx: QueryExecutor
  let packageId: string
  let githubRepoId: string
  let gitlabRepoId: string

  async function storedLink(repoId: string): Promise<StoredLink> {
    return qx.selectOne(
      `SELECT source, signal, provenance, confidence::float8 AS confidence
         FROM package_repos
        WHERE package_id = $(packageId)::bigint AND repo_id = $(repoId)::bigint`,
      { packageId, repoId },
    )
  }

  beforeAll(async () => {
    const conn = await getDbConnection({
      host: process.env.CROWD_PACKAGES_DB_WRITE_HOST ?? '',
      port: parseInt(process.env.CROWD_PACKAGES_DB_PORT ?? '0', 10),
      database: process.env.CROWD_PACKAGES_DB_DATABASE ?? '',
      user: process.env.CROWD_PACKAGES_DB_USERNAME ?? '',
      password: process.env.CROWD_PACKAGES_DB_PASSWORD ?? '',
    })
    qx = pgpQx(conn)

    const pkg: { id: string } = await qx.selectOne(
      `INSERT INTO packages (purl, ecosystem, name) VALUES ($(purl), 'npm', $(name))
       RETURNING id::text AS id`,
      { purl: `pkg:npm/${FIXTURE}@1.0.0`, name: FIXTURE },
    )
    packageId = pkg.id

    const github: { id: string } = await qx.selectOne(
      `INSERT INTO repos (url, host) VALUES ($(url), 'github') RETURNING id::text AS id`,
      { url: `https://github.com/${FIXTURE}/a` },
    )
    githubRepoId = github.id

    const gitlab: { id: string } = await qx.selectOne(
      `INSERT INTO repos (url, host) VALUES ($(url), 'gitlab') RETURNING id::text AS id`,
      { url: `https://gitlab.com/${FIXTURE}/b` },
    )
    gitlabRepoId = gitlab.id
  })

  afterAll(async () => {
    await qx?.result(`DELETE FROM package_repo_blocks WHERE repo_url LIKE $(pattern)`, {
      pattern: `%/${FIXTURE}/%`,
    })
    if (!packageId) return
    await qx.result(`DELETE FROM package_repos WHERE package_id = $(packageId)::bigint`, {
      packageId,
    })
    await qx.result(`DELETE FROM packages WHERE id = $(packageId)::bigint`, { packageId })
    await qx.result(`DELETE FROM repos WHERE id = ANY($(repoIds)::bigint[])`, {
      repoIds: [githubRepoId, gitlabRepoId],
    })
  })

  beforeEach(async () => {
    await qx.result(`DELETE FROM package_repos WHERE package_id = $(packageId)::bigint`, {
      packageId,
    })
    await qx.result(`DELETE FROM package_repo_blocks WHERE repo_url LIKE $(pattern)`, {
      pattern: `%/${FIXTURE}/%`,
    })
    await qx.result(
      `UPDATE repos SET archived = NULL, is_fork = NULL, disabled = NULL
        WHERE id = ANY($(repoIds)::bigint[])`,
      { repoIds: [githubRepoId, gitlabRepoId] },
    )
  })

  describe('conflict policy', () => {
    it('keeps the stored row when a weaker source claims the same link', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'heuristic' })

      const link = await storedLink(githubRepoId)
      expect(link.source).toBe('declared')
      // 0.85 declared tier, minus 0.10 for no ownership evidence (V1788393601).
      expect(link.confidence).toBeCloseTo(0.75, 2)
    })

    it('hands the row to a stronger source', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'heuristic' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'manual' })

      const link = await storedLink(githubRepoId)
      expect(link.source).toBe('manual')
      expect(link.confidence).toBeCloseTo(0.99, 2)
    })

    it('is order-independent across sources', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'manual' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      const forward = await storedLink(githubRepoId)

      await qx.result(`DELETE FROM package_repos WHERE package_id = $(packageId)::bigint`, {
        packageId,
      })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'manual' })
      const reverse = await storedLink(githubRepoId)

      expect(reverse.source).toBe(forward.source)
      expect(reverse.confidence).toBeCloseTo(forward.confidence, 9)
    })

    it('replaces the row when the same source restates a weaker claim', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'deps_dev',
        provenance: 'SLSA_ATTESTATION',
      })
      expect((await storedLink(githubRepoId)).confidence).toBeCloseTo(0.99, 2)

      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'deps_dev',
        provenance: 'UNVERIFIED_METADATA',
      })

      const link = await storedLink(githubRepoId)
      expect(link.provenance).toBe('UNVERIFIED_METADATA')
      expect(link.confidence).toBeCloseTo(0.5, 2)
    })

    it('downgrades the stored signal when the same source restates a weaker signal', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'declared',
        signal: 'primary',
      })
      const before = await storedLink(githubRepoId)

      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'declared',
        signal: 'secondary',
      })

      const after = await storedLink(githubRepoId)
      expect(after.signal).toBe('secondary')
      expect(before.confidence - after.confidence).toBeCloseTo(0.1, 2)
    })

    it('keeps the winning signal when a weaker source claims the same link', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'declared',
        signal: 'primary',
      })
      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'heuristic',
        signal: 'secondary',
      })

      const link = await storedLink(githubRepoId)
      expect(link.source).toBe('declared')
      expect(link.signal).toBe('primary')
    })

    it('leaves the stored confidence consistent with the stored source', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'manual' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'heuristic' })

      const link = await storedLink(githubRepoId)
      const expected: { confidence: number } = await qx.selectOne(
        `SELECT package_repo_confidence(
           pr.source, p.ecosystem, pr.signal, pr.ownership_match, pr.provenance,
           r.archived, r.is_fork, r.disabled, r.host, false, false, pr.repo_id
         )::float8 AS confidence
           FROM package_repos pr
           JOIN packages p ON p.id = pr.package_id
           JOIN repos r ON r.id = pr.repo_id
          WHERE pr.package_id = $(packageId)::bigint AND pr.repo_id = $(repoId)::bigint`,
        { packageId, repoId: githubRepoId },
      )
      expect(link.confidence).toBeCloseTo(expected.confidence, 9)
    })
  })

  describe('rescore_package_repo_confidence', () => {
    async function rescore(repoIds: string[]): Promise<void> {
      await qx.result(`CALL rescore_package_repo_confidence($(repoIds)::bigint[], 1000)`, {
        repoIds,
      })
    }

    it('applies repo state that arrived after the link was written', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      const before = await storedLink(githubRepoId)

      await qx.result(`UPDATE repos SET archived = TRUE WHERE id = $(repoId)::bigint`, {
        repoId: githubRepoId,
      })
      await rescore([githubRepoId])

      const after = await storedLink(githubRepoId)
      expect(before.confidence - after.confidence).toBeCloseTo(0.2, 9)
    })

    it('is idempotent', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await qx.result(`UPDATE repos SET is_fork = TRUE WHERE id = $(repoId)::bigint`, {
        repoId: githubRepoId,
      })

      await rescore([githubRepoId])
      const first = await storedLink(githubRepoId)
      await rescore([githubRepoId])
      const second = await storedLink(githubRepoId)

      expect(second.confidence).toBeCloseTo(first.confidence, 9)
    })

    it('skips deps_dev links whose provenance predates the column', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'deps_dev',
        provenance: 'SLSA_ATTESTATION',
      })
      await qx.result(
        `UPDATE package_repos SET provenance = NULL
          WHERE package_id = $(packageId)::bigint AND repo_id = $(repoId)::bigint`,
        { packageId, repoId: githubRepoId },
      )
      const before = await storedLink(githubRepoId)

      await rescore([githubRepoId])

      const after = await storedLink(githubRepoId)
      expect(after.confidence).toBeCloseTo(before.confidence, 9)
    })

    it('rejects a non-positive chunk size', async () => {
      await expect(
        qx.result(`CALL rescore_package_repo_confidence(NULL::bigint[], 0)`, {}),
      ).rejects.toThrow(/chunk_size must be positive/)
    })
  })

  describe('soft delete', () => {
    // packages-db returns timestamptz as strings, so compare epoch milliseconds instead.
    type LinkState = { deleted: boolean; verifiedMs: number }

    async function linkState(repoId: string): Promise<LinkState> {
      return qx.selectOne(
        `SELECT deleted_at IS NOT NULL AS deleted,
                (EXTRACT(EPOCH FROM verified_at) * 1000)::float8 AS "verifiedMs"
           FROM package_repos
          WHERE package_id = $(packageId)::bigint AND repo_id = $(repoId)::bigint`,
        { packageId, repoId },
      )
    }

    it('keeps the removed row with deleted_at set and a newer verified_at', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      const before = await linkState(githubRepoId)

      const changed = await removeDeclaredPackageRepo(qx, packageId)

      const after = await linkState(githubRepoId)
      expect(changed).toEqual(['package_repos.repo_id'])
      expect(after.deleted).toBe(true)
      expect(after.verifiedMs).toBeGreaterThan(before.verifiedMs)
    })

    it('soft-deletes only the declared links of the Maven repository_url backfill', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'manual' })
      const declaredBefore = await linkState(githubRepoId)
      const manualBefore = await linkState(gitlabRepoId)

      await deleteMavenPackageRepoLinks(qx, [Number(packageId)])

      const declaredAfter = await linkState(githubRepoId)
      expect(declaredAfter.deleted).toBe(true)
      expect(declaredAfter.verifiedMs).toBeGreaterThan(declaredBefore.verifiedMs)
      expect(await linkState(gitlabRepoId)).toEqual(manualBefore)
    })

    it('does not touch a link that is already deleted', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await removeDeclaredPackageRepo(qx, packageId)
      const first = await linkState(githubRepoId)

      expect(await removeDeclaredPackageRepo(qx, packageId)).toEqual([])
      expect(await linkState(githubRepoId)).toEqual(first)
    })

    it('revives a re-declared link with the new claim, not the dead one', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await removeDeclaredPackageRepo(qx, packageId)
      const removed = await linkState(githubRepoId)

      const changed = await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'heuristic' })

      const link = await storedLink(githubRepoId)
      const state = await linkState(githubRepoId)
      expect(state.deleted).toBe(false)
      expect(state.verifiedMs).toBeGreaterThan(removed.verifiedMs)
      expect(link.source).toBe('heuristic')
      expect(link.confidence).toBeCloseTo(0.3, 2)
      expect(changed).toContain('package_repos.repo_id')
    })

    it('lifts the competing-GitHub penalty when the GitHub link is removed', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'declared' })
      const penalized = await storedLink(gitlabRepoId)

      await removeDeclaredPackageRepo(qx, packageId, gitlabRepoId)

      const lifted = await storedLink(gitlabRepoId)
      expect(lifted.confidence - penalized.confidence).toBeCloseTo(0.05, 9)
    })

    it('leaves a deleted link out of the best repo link', async () => {
      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'heuristic' })

      await removeDeclaredPackageRepo(qx, packageId)

      const row: { repo_id: string | null } = await qx.selectOne(
        `SELECT pr.repo_id::text AS repo_id
           FROM packages p
           ${BEST_REPO_LINK_JOIN}
          WHERE p.id = $(packageId)::bigint`,
        { packageId },
      )
      expect(row.repo_id).toBe(githubRepoId)
    })

    it('is skipped by rescore_package_repo_confidence', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await removeDeclaredPackageRepo(qx, packageId)
      const before = await storedLink(githubRepoId)
      const beforeState = await linkState(githubRepoId)

      await qx.result(`UPDATE repos SET archived = TRUE WHERE id = $(repoId)::bigint`, {
        repoId: githubRepoId,
      })
      await qx.result(`CALL rescore_package_repo_confidence($(repoIds)::bigint[], 1000)`, {
        repoIds: [githubRepoId],
      })

      expect((await storedLink(githubRepoId)).confidence).toBeCloseTo(before.confidence, 9)
      expect(await linkState(githubRepoId)).toEqual(beforeState)
    })
  })

  describe('best repo link ordering', () => {
    async function bestRepoId(): Promise<string | null> {
      const row: { repo_id: string | null } = await qx.selectOne(
        `SELECT pr.repo_id::text AS repo_id
           FROM packages p
           ${BEST_REPO_LINK_JOIN}
          WHERE p.id = $(packageId)::bigint`,
        { packageId },
      )
      return row.repo_id
    }

    it('picks the highest-confidence link', async () => {
      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'manual' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'heuristic' })

      expect(await bestRepoId()).toBe(gitlabRepoId)
    })

    it('breaks a confidence tie on the highest repo id', async () => {
      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await qx.result(
        `UPDATE package_repos SET confidence = 0.85
          WHERE package_id = $(packageId)::bigint`,
        { packageId },
      )

      const higher = BigInt(githubRepoId) > BigInt(gitlabRepoId) ? githubRepoId : gitlabRepoId
      expect(await bestRepoId()).toBe(higher)
    })
  })

  describe('blocked links', () => {
    async function block(repoId: string, provenance: string | null): Promise<void> {
      await qx.result(
        `INSERT INTO package_repo_blocks (repo_url, provenance, reason)
         SELECT url, $(provenance), 'test' FROM repos WHERE id = $(repoId)::bigint`,
        { repoId, provenance },
      )
    }

    async function isBlocked(repoId: string): Promise<boolean> {
      const row: { blocked: boolean } = await qx.selectOne(
        `SELECT blocked FROM package_repos
          WHERE package_id = $(packageId)::bigint AND repo_id = $(repoId)::bigint`,
        { packageId, repoId },
      )
      return row.blocked
    }

    async function bestRepoId(): Promise<string | null> {
      const row: { repo_id: string | null } = await qx.selectOne(
        `SELECT pr.repo_id::text AS repo_id
           FROM packages p
           ${BEST_REPO_LINK_JOIN}
          WHERE p.id = $(packageId)::bigint`,
        { packageId },
      )
      return row.repo_id
    }

    it('scores a link to a blocked repo at the floor and stores the flag', async () => {
      await block(githubRepoId, null)
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'manual' })

      expect(await isBlocked(githubRepoId)).toBe(true)
      expect((await storedLink(githubRepoId)).confidence).toBeLessThan(0.051)
    })

    it('blocks only the scoped provenance', async () => {
      await block(githubRepoId, 'GO_ORIGIN')
      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'deps_dev',
        provenance: 'UNVERIFIED_METADATA',
      })
      expect(await isBlocked(githubRepoId)).toBe(false)

      await upsertPackageRepo(qx, packageId, githubRepoId, {
        source: 'deps_dev',
        provenance: 'GO_ORIGIN',
      })
      expect(await isBlocked(githubRepoId)).toBe(true)
    })

    it('stays blocked after a re-ingest and a rescore', async () => {
      await block(githubRepoId, null)
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await qx.result(`CALL rescore_package_repo_confidence($(repoIds)::bigint[], 1000)`, {
        repoIds: [githubRepoId],
      })

      expect(await isBlocked(githubRepoId)).toBe(true)
      expect((await storedLink(githubRepoId)).confidence).toBeLessThan(0.051)
    })

    it('applies a block added after the link was written once the repo is rescored', async () => {
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await block(githubRepoId, null)
      await qx.result(`CALL rescore_package_repo_confidence($(repoIds)::bigint[], 1000)`, {
        repoIds: [githubRepoId],
      })

      expect(await isBlocked(githubRepoId)).toBe(true)
    })

    it('never picks a blocked link as the best repo', async () => {
      await block(githubRepoId, null)
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'manual' })
      expect(await bestRepoId()).toBeNull()

      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'heuristic' })
      expect(await bestRepoId()).toBe(gitlabRepoId)
    })

    it('does not let a blocked GitHub link demote a non-GitHub one', async () => {
      await block(githubRepoId, null)
      await upsertPackageRepo(qx, packageId, githubRepoId, { source: 'declared' })
      await upsertPackageRepo(qx, packageId, gitlabRepoId, { source: 'declared' })

      expect((await storedLink(gitlabRepoId)).confidence).toBeCloseTo(0.75, 2)
    })

    describe('unblocks a deps_dev link whose provenance predates the column once its block is removed', () => {
      beforeEach(async () => {
        await block(githubRepoId, null)
        await upsertPackageRepo(qx, packageId, githubRepoId, {
          source: 'deps_dev',
          provenance: 'SLSA_ATTESTATION',
        })
        await qx.result(
          `UPDATE package_repos SET provenance = NULL
            WHERE package_id = $(packageId)::bigint AND repo_id = $(repoId)::bigint`,
          { packageId, repoId: githubRepoId },
        )
        await qx.result(`DELETE FROM package_repo_blocks WHERE repo_url LIKE $(pattern)`, {
          pattern: `%/${FIXTURE}/%`,
        })
      })

      it('in rescore_package_repo_confidence', async () => {
        await qx.result(`CALL rescore_package_repo_confidence($(repoIds)::bigint[], 1000)`, {
          repoIds: [githubRepoId],
        })

        expect(await isBlocked(githubRepoId)).toBe(false)
        expect((await storedLink(githubRepoId)).confidence).toBeGreaterThan(0.051)
      })

      it('in rescorePackageReposForRepos', async () => {
        await rescorePackageReposForRepos(qx, [githubRepoId])

        expect(await isBlocked(githubRepoId)).toBe(false)
        expect((await storedLink(githubRepoId)).confidence).toBeGreaterThan(0.051)
      })
    })
  })
})
