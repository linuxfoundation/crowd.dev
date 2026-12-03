import * as readline from 'readline'

import {
  TinybirdClient,
  WRITE_DB_CONFIG,
  getDbConnection,
} from '@crowd/data-access-layer/src/database'
import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { setSystemSettingValue } from '@crowd/data-access-layer/src/systemSettings'
import { getServiceChildLogger } from '@crowd/logging'

const log = getServiceChildLogger('seed-organization-slugs')

const USAGE = `Seed organizationSlugs from Tinybird (linuxfoundation/lfx-cdp-insights-ops#1211)

Copies every (organization id, slug) pair from the Tinybird datasource organizations_populated_slug
into Postgres "organizationSlugs" as canonical slugs, so the URLs Insights serves today stay as they
are once slugs come from the registry. Organizations that already have a canonical slug are skipped,
and so is a slug another organization already holds; both are counted. A second run (with --rerun)
only adds what the first one didn't.

It reads and validates all of organizations_populated_slug first and only then writes, one
transaction per 5,000 slugs. It refuses to start or read at :30-:40 UTC, because the datasource is
replaced at :35 every hour, and stops without writing if that happened during the read. A run that
stops partway can be resumed with --rerun.

Usage:
  pnpm run --silent seed-organization-slugs -- [--execute] [--rerun] [--yes] [--tb-token <token>]

Options:
  --execute    Write. Without it the run is a dry run: it reads Tinybird and reports, in a
               read-only Postgres transaction, what would be inserted and skipped.
  --rerun      Allow a run when organizationSlugs already has rows
  --yes, -y    Skip the confirmation prompt (needed when stdin isn't a terminal)
  --tb-token   Override CROWD_TINYBIRD_ACTIVITIES_TOKEN

Environment: CROWD_DB_WRITE_HOST, CROWD_DB_PORT, CROWD_DB_USERNAME, CROWD_DB_PASSWORD,
CROWD_DB_DATABASE, CROWD_TINYBIRD_BASE_URL, CROWD_TINYBIRD_ACTIVITIES_TOKEN

Exit codes: 0 done, 1 error or rows present without --rerun, 2 inside the refresh window or the
datasource was replaced during the read (nothing written), 64 usage.`

const PAGE_SIZE = 5000
const REFRESH_WINDOW_START_MINUTE = 30
const REFRESH_WINDOW_END_MINUTE = 40
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/
const SLUG_PATTERN = /^[a-z0-9]+(-[a-z0-9]+)*(--[0-9]+)?$/

interface ISlugRow {
  id: string
  slug: string
}

interface IPageResult {
  inserted: number
  orgHasCanonical: number
  slugTaken: number
  orgMissingInPostgres: number
}

async function readTinybirdPage(
  tinybird: TinybirdClient,
  afterId: string | null,
): Promise<ISlugRow[]> {
  if (afterId !== null && !UUID_PATTERN.test(afterId)) {
    throw new Error(`Unexpected organization id "${afterId}" in organizations_populated_slug!`)
  }

  const result = await tinybird.executeSql<{ data: ISlugRow[] }>(
    `
    SELECT id, slug
    FROM organizations_populated_slug
    WHERE slug != ''${afterId === null ? '' : ` AND id > '${afterId}'`}
    ORDER BY id
    LIMIT ${PAGE_SIZE}
    FORMAT JSON
    `,
  )

  return result.data
}

// Reads and validates everything before any write, so a bad row never leaves a partial seed.
async function readAllTinybirdRows(tinybird: TinybirdClient): Promise<ISlugRow[]> {
  const rows: ISlugRow[] = []
  const seenSlugs = new Set<string>()
  const seenIds = new Set<string>()
  let afterId: string | null = null

  for (;;) {
    const page = await readTinybirdPage(tinybird, afterId)
    if (page.length === 0) break

    for (const row of page) {
      if (!UUID_PATTERN.test(row.id) || !SLUG_PATTERN.test(row.slug)) {
        throw new Error(`Unexpected row in organizations_populated_slug: ${JSON.stringify(row)}`)
      }
      if (seenSlugs.has(row.slug)) {
        throw new Error(`Slug "${row.slug}" appears twice in organizations_populated_slug!`)
      }
      if (seenIds.has(row.id)) {
        throw new Error(`Organization ${row.id} appears twice in organizations_populated_slug!`)
      }
      seenSlugs.add(row.slug)
      seenIds.add(row.id)
      rows.push(row)
    }

    afterId = page[page.length - 1].id
  }

  return rows
}

async function processPage(
  qx: QueryExecutor,
  rows: ISlugRow[],
  execute: boolean,
): Promise<IPageResult> {
  const params = { slugs: rows.map((r) => r.slug), ids: rows.map((r) => r.id) }

  return qx.tx(async (tx) => {
    if (!execute) {
      await tx.selectNone('SET TRANSACTION READ ONLY')
    }

    const counts = await tx.selectOne(
      `
      WITH page AS (
        SELECT * FROM unnest($(slugs)::text[], $(ids)::uuid[]) AS p(slug, "organizationId")
      )
      SELECT
        count(*) FILTER (
          WHERE EXISTS (
            SELECT 1 FROM "organizationSlugs" s
            WHERE s."organizationId" = page."organizationId" AND s."isCanonical"
          )
        )::int AS "orgHasCanonical",
        count(*) FILTER (
          WHERE NOT EXISTS (
            SELECT 1 FROM "organizationSlugs" s
            WHERE s."organizationId" = page."organizationId" AND s."isCanonical"
          )
          AND EXISTS (SELECT 1 FROM "organizationSlugs" s WHERE s.slug = page.slug)
        )::int AS "slugTaken",
        count(*) FILTER (
          WHERE NOT EXISTS (SELECT 1 FROM organizations o WHERE o.id = page."organizationId")
        )::int AS "orgMissingInPostgres"
      FROM page
      `,
      params,
    )

    if (!execute) {
      return {
        ...counts,
        inserted: rows.length - counts.orgHasCanonical - counts.slugTaken,
      }
    }

    const inserted = await tx.result(
      `
      INSERT INTO "organizationSlugs" (slug, "organizationId", "isCanonical")
      SELECT p.slug, p."organizationId", TRUE
      FROM unnest($(slugs)::text[], $(ids)::uuid[]) AS p(slug, "organizationId")
      WHERE NOT EXISTS (
        SELECT 1 FROM "organizationSlugs" s
        WHERE s."organizationId" = p."organizationId" AND s."isCanonical"
      )
      ON CONFLICT DO NOTHING
      `,
      params,
    )

    return { ...counts, inserted }
  })
}

async function confirmOrAbort(message: string): Promise<void> {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout })
  return new Promise((resolve, reject) => {
    rl.question(`${message}\nType "yes" to proceed: `, (answer) => {
      rl.close()
      if (answer.trim().toLowerCase() === 'yes') {
        resolve()
      } else {
        reject(new Error('Aborted by user'))
      }
    })
  })
}

function getFlagValue(args: string[], name: string): string | undefined {
  const idx = args.indexOf(name)
  if (idx === -1) return undefined
  if (idx + 1 >= args.length) {
    log.error(`Error: ${name} requires a value`)
    process.exit(64)
  }
  return args[idx + 1]
}

function exitInsideRefreshWindow(): void {
  const minute = new Date().getUTCMinutes()
  if (minute >= REFRESH_WINDOW_START_MINUTE && minute < REFRESH_WINDOW_END_MINUTE) {
    log.error(
      `organizations_populated_slug is replaced at :35 every hour: start outside ` +
        `:${REFRESH_WINDOW_START_MINUTE}-:${REFRESH_WINDOW_END_MINUTE} UTC.`,
    )
    process.exit(2)
  }
}

async function main() {
  const args = process.argv.slice(2).filter((a) => a !== '--')
  const known = new Set(['--execute', '--rerun', '--yes', '-y', '--tb-token', '--help', '-h'])
  const unknown = args.filter(
    (a, i) => a.startsWith('-') && !known.has(a) && args[i - 1] !== '--tb-token',
  )

  if (args.includes('--help') || args.includes('-h') || unknown.length > 0) {
    if (unknown.length > 0) log.error(`Unknown option(s): ${unknown.join(', ')}`)
    process.stdout.write(`${USAGE}\n`)
    process.exit(unknown.length > 0 ? 64 : 0)
  }

  exitInsideRefreshWindow()

  const execute = args.includes('--execute')
  const rerun = args.includes('--rerun')
  const skipConfirm = args.includes('--yes') || args.includes('-y')
  const tinybird = new TinybirdClient(getFlagValue(args, '--tb-token'))
  const qx = pgpQx(await getDbConnection(WRITE_DB_CONFIG()))

  const existing = (await qx.selectOne('SELECT count(*)::int AS count FROM "organizationSlugs"'))
    .count
  if (existing > 0 && !rerun) {
    log.error(`organizationSlugs already has ${existing} rows: pass --rerun to add the rest.`)
    process.exit(1)
  }

  log.info(`${execute ? 'EXECUTE' : 'DRY RUN'}: organizationSlugs has ${existing} rows.`)
  if (execute && !skipConfirm) {
    if (!process.stdin.isTTY) {
      log.error('stdin is not a terminal: pass --yes to confirm.')
      process.exit(64)
    }
    await confirmOrAbort('Insert slugs from organizations_populated_slug into organizationSlugs.')
  }

  exitInsideRefreshWindow()
  const readStartedAt = new Date()
  const nextRefresh = new Date(readStartedAt)
  nextRefresh.setUTCMinutes(35, 0, 0)
  if (nextRefresh <= readStartedAt) nextRefresh.setUTCHours(nextRefresh.getUTCHours() + 1)

  const allRows = await readAllTinybirdRows(tinybird)
  if (new Date() >= nextRefresh) {
    log.error('organizations_populated_slug was replaced while it was read: start again.')
    process.exit(2)
  }
  log.info(`Read ${allRows.length} slugs from organizations_populated_slug, all valid and unique.`)

  const totals: IPageResult & { read: number } = {
    read: 0,
    inserted: 0,
    orgHasCanonical: 0,
    slugTaken: 0,
    orgMissingInPostgres: 0,
  }

  for (let start = 0; start < allRows.length; start += PAGE_SIZE) {
    const rows = allRows.slice(start, start + PAGE_SIZE)
    const page = await processPage(qx, rows, execute)

    totals.read += rows.length
    totals.inserted += page.inserted
    totals.orgHasCanonical += page.orgHasCanonical
    totals.slugTaken += page.slugTaken
    totals.orgMissingInPostgres += page.orgMissingInPostgres

    log.info(totals, `Progress (${execute ? 'inserted' : 'would insert'})`)
  }

  const after = execute
    ? (await qx.selectOne('SELECT count(*)::int AS count FROM "organizationSlugs"')).count
    : existing + totals.inserted

  // The slug assigner job starts only once this is set, so a partial seed never gets mixed in.
  if (execute) {
    await setSystemSettingValue(qx, 'organizationSlugsSeededAt', {
      timestamp: new Date().toISOString(),
    })
  }

  log.info(
    { ...totals, rowsBefore: existing, rowsAfter: after },
    `${execute ? 'Done' : 'Dry run done'}: ${totals.inserted} slugs ${
      execute ? 'inserted' : 'would be inserted'
    }, ${totals.orgHasCanonical} organizations already had one, ${
      totals.slugTaken
    } slugs held by another organization, ${
      totals.orgMissingInPostgres
    } organizations not in Postgres (seeded anyway, so their slugs stay reserved).`,
  )
  process.exit(0)
}

main().catch((error) => {
  log.error(error, 'Seed failed')
  process.exit(1)
})
