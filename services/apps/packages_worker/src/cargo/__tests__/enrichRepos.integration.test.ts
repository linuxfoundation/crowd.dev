import { beforeAll, describe, expect, it, vi } from 'vitest'

import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getDbConnection } from '@crowd/database'

import { enrichRepos } from '../enrich'
import { STAGING_SCHEMA } from '../loadDump'

// enrichRepos reads its staging tables from STAGING_SCHEMA: point it at a schema this test owns,
// so the worker's real cargo_sync schema is never touched.
vi.mock('../loadDump', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../loadDump')>()),
  STAGING_SCHEMA: `cargo_sync_test_${process.pid}`,
}))

// Integration test: hits the running packages-db. Skipped automatically when
// any of the DB env vars are missing, matching deriveCriticalFlag.integration.test.ts.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

const FIXTURE = `cargo-enrich-repos-${process.pid}`

type LinkState = { deleted: boolean; verifiedMs: number }

describe.skipIf(!HAVE_DB)('cargo enrichRepos soft delete', () => {
  let db: QueryExecutor
  const urlA = `https://github.com/${FIXTURE}/a`
  const urlB = `https://github.com/${FIXTURE}/b`

  beforeAll(async () => {
    const conn = await getDbConnection({
      host: process.env.CROWD_PACKAGES_DB_WRITE_HOST ?? '',
      port: parseInt(process.env.CROWD_PACKAGES_DB_PORT ?? '0', 10),
      database: process.env.CROWD_PACKAGES_DB_DATABASE ?? '',
      user: process.env.CROWD_PACKAGES_DB_USERNAME ?? '',
      password: process.env.CROWD_PACKAGES_DB_PASSWORD ?? '',
    })
    db = pgpQx(conn)
  })

  it('soft-deletes the old declared link when the manifest moves, and revives it on return', async () => {
    // One transaction, rolled back at the end: the test schema and fixture rows leave nothing behind.
    const rollback = new Error('rollback')
    await expect(
      db.tx(async (qx) => {
        await qx.result(
          `CREATE SCHEMA ${STAGING_SCHEMA};
           CREATE TABLE ${STAGING_SCHEMA}.repo_choice (
             package_id bigint, repository_url text, host text, owner text, signal text
           );
           CREATE TABLE ${STAGING_SCHEMA}.enrich_maintainers (package_id bigint, github_login text);
           CREATE TABLE ${STAGING_SCHEMA}.audit_changes (package_id bigint, field text);`,
        )
        const pkg: { id: string } = await qx.selectOne(
          `INSERT INTO packages (purl, ecosystem, name) VALUES ($(purl), 'cargo', $(name))
           RETURNING id::text AS id`,
          { purl: `pkg:cargo/${FIXTURE}`, name: FIXTURE },
        )
        const packageId = pkg.id

        // packages-db returns timestamptz as strings, so compare epoch milliseconds instead.
        const linkState = (url: string): Promise<LinkState | null> =>
          qx.selectOneOrNone(
            `SELECT pr.deleted_at IS NOT NULL AS deleted,
                    (EXTRACT(EPOCH FROM pr.verified_at) * 1000)::float8 AS "verifiedMs"
               FROM package_repos pr
               JOIN repos r ON r.id = pr.repo_id
              WHERE pr.package_id = $(packageId)::bigint AND r.url = $(url)`,
            { packageId, url },
          )
        const declare = async (url: string): Promise<void> => {
          await qx.result(
            `TRUNCATE ${STAGING_SCHEMA}.repo_choice, ${STAGING_SCHEMA}.audit_changes;
             INSERT INTO ${STAGING_SCHEMA}.repo_choice (package_id, repository_url, host, owner, signal)
             VALUES ($(packageId)::bigint, $(url), 'github', $(owner), 'primary')`,
            { packageId, url, owner: FIXTURE },
          )
          await enrichRepos(qx)
        }

        await declare(urlA)
        const first = await linkState(urlA)
        expect(first?.deleted).toBe(false)

        await declare(urlB)
        const pruned = await linkState(urlA)
        expect(pruned?.deleted).toBe(true)
        expect(pruned?.verifiedMs).toBeGreaterThan(first?.verifiedMs ?? Infinity)
        expect((await linkState(urlB))?.deleted).toBe(false)

        await declare(urlA)
        const revived = await linkState(urlA)
        expect(revived?.deleted).toBe(false)
        expect(revived?.verifiedMs).toBeGreaterThan(pruned?.verifiedMs ?? Infinity)
        expect((await linkState(urlB))?.deleted).toBe(true)

        throw rollback
      }),
    ).rejects.toBe(rollback)
  })
})
