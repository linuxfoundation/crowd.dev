import { beforeAll, describe, expect, it } from 'vitest'

import { getDbConnection } from '@crowd/database'

import type { QueryExecutor } from '../queryExecutor'
import { pgpQx } from '../queryExecutor'
import { backfillRepublishedMavenPackages } from './packages'

// Needs packages-db with V1797314597; skipped without the DB env vars.
const HAVE_DB =
  !!process.env.CROWD_PACKAGES_DB_WRITE_HOST &&
  !!process.env.CROWD_PACKAGES_DB_PORT &&
  !!process.env.CROWD_PACKAGES_DB_USERNAME &&
  !!process.env.CROWD_PACKAGES_DB_DATABASE &&
  !!process.env.CROWD_PACKAGES_DB_PASSWORD

describe.skipIf(!HAVE_DB)('republished maven packages', () => {
  let qx: QueryExecutor

  beforeAll(async () => {
    const conn = await getDbConnection({
      host: process.env.CROWD_PACKAGES_DB_WRITE_HOST ?? '',
      port: parseInt(process.env.CROWD_PACKAGES_DB_PORT ?? '0', 10),
      database: process.env.CROWD_PACKAGES_DB_DATABASE ?? '',
      user: process.env.CROWD_PACKAGES_DB_USERNAME ?? '',
      password: process.env.CROWD_PACKAGES_DB_PASSWORD ?? '',
    })
    qx = pgpQx(conn)
  })

  async function classify(
    namespace: string | null,
    name: string,
    ecosystem = 'maven',
  ): Promise<[string | null, string | null]> {
    const row = await qx.selectOne(
      `SELECT package_republished_by($(ecosystem), $(namespace), $(name)) AS by,
              package_republished_from_purl($(ecosystem), $(namespace), $(name)) AS purl`,
      { ecosystem, namespace, name },
    )
    return [row.by, row.purl]
  }

  it('maps webjars npm copies to their npm purl', async () => {
    expect(await classify('org.webjars.npm', 'lodash')).toEqual(['webjars', 'pkg:npm/lodash'])
    expect(await classify('org.webjars.npm', 'angular__core')).toEqual([
      'webjars',
      'pkg:npm/%40angular/core',
    ])
    // packages-db stores mixed-case npm names lowercased (pkg:npm/jsonstream).
    expect(await classify('org.webjars.npm', 'JSONStream')).toEqual([
      'webjars',
      'pkg:npm/jsonstream',
    ])
    expect(await classify('org.webjars.npm', 'github-com-foo-bar')).toEqual(['webjars', null])
  })

  it('maps mvnpm copies to their npm purl', async () => {
    expect(await classify('org.mvnpm', 'lit')).toEqual(['mvnpm', 'pkg:npm/lit'])
    expect(await classify('org.mvnpm.at.vaadin', 'router')).toEqual([
      'mvnpm',
      'pkg:npm/%40vaadin/router',
    ])
    expect(await classify('org.mvnpm.locked', 'lit')).toEqual(['mvnpm', 'pkg:npm/lit'])
    expect(await classify('org.mvnpm.locked.at.vaadin', 'router')).toEqual([
      'mvnpm',
      'pkg:npm/%40vaadin/router',
    ])
  })

  it('flags webjars without an npm original', async () => {
    expect(await classify('org.webjars.bower', 'AngularJS')).toEqual(['webjars', null])
    expect(await classify('org.webjars.bowergithub.1000hz', 'bootstrap-validator')).toEqual([
      'webjars',
      null,
    ])
    expect(await classify('org.webjars', 'jquery')).toEqual(['webjars', null])
  })

  it('leaves everything else alone', async () => {
    expect(await classify('org.webjars', 'webjars-locator-core')).toEqual([null, null])
    expect(await classify('org.apache.commons', 'commons-lang3')).toEqual([null, null])
    expect(await classify('org.webjarsx', 'foo')).toEqual([null, null])
    expect(await classify('org.mvnpmx', 'foo')).toEqual([null, null])
    expect(await classify(null, 'lodash', 'npm')).toEqual([null, null])
    expect(await classify('org.webjars.npm', 'lodash', 'npm')).toEqual([null, null])
  })

  it('backfills in batches, skips flagged rows and leaves rows alone on dry run', async () => {
    const purls = [
      'pkg:maven/org.webjars.npm/test-1290-a',
      'pkg:maven/org.mvnpm/test-1290-b',
      'pkg:maven/org.webjars.bower/test-1290-c',
      'pkg:maven/org.apache.test1290/test-1290-d',
    ]
    await qx
      .tx(async (t: QueryExecutor) => {
        await t.result(
          `INSERT INTO packages (purl, ecosystem, namespace, name, last_synced_at, created_at)
         SELECT p, 'maven', split_part(substr(p, 11), '/', 1), split_part(substr(p, 11), '/', 2),
                NOW(), NOW()
           FROM unnest($(purls)::text[]) AS p`,
          { purls },
        )
        const ids = await t.select(
          `SELECT id FROM packages WHERE purl = ANY($(purls)::text[]) ORDER BY id`,
          { purls },
        )
        const afterId = Number(ids[0].id) - 1
        const flagged = async () =>
          t.select(
            `SELECT purl, republished_by FROM packages
            WHERE purl = ANY($(purls)::text[]) AND republished_by IS NOT NULL`,
            { purls },
          )

        const dry = await backfillRepublishedMavenPackages(t, { afterId, limit: 10, dryRun: true })
        expect(dry.updated).toBe(3)
        expect(await flagged()).toHaveLength(0)

        const first = await backfillRepublishedMavenPackages(t, { afterId, limit: 2 })
        expect(first.updated).toBe(2)
        const second = await backfillRepublishedMavenPackages(t, {
          afterId: first.lastId as number,
          limit: 2,
        })
        expect(second.updated).toBe(1)
        expect(await flagged()).toHaveLength(3)

        const rerun = await backfillRepublishedMavenPackages(t, { afterId, limit: 10 })
        expect(rerun).toEqual({ updated: 0, lastId: null })

        throw new Error('rollback')
      })
      .catch((err: Error) => {
        if (err.message !== 'rollback') throw err
      })
  })
})
