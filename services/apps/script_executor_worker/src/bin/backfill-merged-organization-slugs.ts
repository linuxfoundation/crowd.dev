import * as readline from 'readline'

import { toBaseSlug } from '@crowd/data-access-layer'
import {
  TinybirdClient,
  WRITE_DB_CONFIG,
  getDbConnection,
} from '@crowd/data-access-layer/src/database'
import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getSystemSettingValue } from '@crowd/data-access-layer/src/systemSettings'
import { getServiceChildLogger } from '@crowd/logging'

const log = getServiceChildLogger('backfill-merged-organization-slugs')

const USAGE = `Backfill slug aliases for organizations merged before the merge hook (linuxfoundation/lfx-cdp-insights-ops#1211)

For every organization merge in "mergeActions" (type org, state merged) it finds the merged-away
organization's final survivor, following chains of merges, and makes the merged-away organization's
slug an alias of the survivor, so its old URL redirects there:

  (a) the seed gave the merged-away organization a slug (Tinybird still listed it): its rows become
      aliases of the survivor, as the merge hook does for new merges;
  (b) its base slug (from the displayName in the merge's unmerge backup, else from Tinybird
      organizations) becomes an alias of the survivor too, only when no other row holds that slug
      and no other merged-away organization with the same base slug has a different survivor.

Neither happens when a live organization other than the survivor has the same base slug: an
unmerge brings the organization back under a new id, and its own name must not redirect away.
The insert checks that again when it writes.

It skips merged-away organizations that are live again, survivors that are deleted, and merges
already moved by the merge hook or an earlier run, so it can be run again. It never changes a
slug of a live organization. If it warns that slugs ended up on a survivor deleted during the
run (a merge ran at the same time), run it again.

Run it after the seed (seed-organization-slugs --execute): --execute refuses to start before.

Usage:
  pnpm run --silent backfill-merged-organization-slugs -- [--execute] [--yes] [--tb-token <token>]

Options:
  --execute    Write. Without it the run is a dry run: it reads everything in a read-only
               transaction and reports what it would change.
  --yes, -y    Skip the confirmation prompt (needed when stdin isn't a terminal)
  --tb-token   Override CROWD_TINYBIRD_ACTIVITIES_TOKEN

Environment: CROWD_DB_WRITE_HOST, CROWD_DB_PORT, CROWD_DB_USERNAME, CROWD_DB_PASSWORD,
CROWD_DB_DATABASE, CROWD_TINYBIRD_BASE_URL, CROWD_TINYBIRD_ACTIVITIES_TOKEN

Exit codes: 0 done, 1 error or not seeded yet, 64 usage.`

const PAGE_SIZE = 5000
const TINYBIRD_PAGE_SIZE = 500
const MAX_CHAIN_LENGTH = 100
const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/

interface IMerge {
  primaryId: string
  secondaryId: string
  displayName: string | null
}

interface IRepoint {
  secondaryId: string
  survivorId: string
  mergedFromId: string
}

interface IAlias extends IRepoint {
  slug: string
}

interface IPlan {
  repoint: IRepoint[]
  insert: IAlias[]
  skipped: Record<string, number>
}

function chunks<T>(items: T[], size: number): T[][] {
  const result: T[][] = []
  for (let start = 0; start < items.length; start += size) {
    result.push(items.slice(start, start + size))
  }
  return result
}

function addTo<K, V>(map: Map<K, V[]>, key: K, value: V): void {
  const values = map.get(key)
  if (values) {
    values.push(value)
  } else {
    map.set(key, [value])
  }
}

async function readMerges(qx: QueryExecutor): Promise<IMerge[]> {
  return qx.select(
    `
    SELECT
      "primaryId",
      "secondaryId",
      "unmergeBackup" -> 'secondary' ->> 'displayName' AS "displayName"
    FROM "mergeActions"
    WHERE type = 'org'
      AND state = 'merged'
    ORDER BY "createdAt", id
    `,
  )
}

async function selectLiveOrganizationIds(qx: QueryExecutor, ids: string[]): Promise<Set<string>> {
  const live = new Set<string>()
  for (const page of chunks(ids, PAGE_SIZE)) {
    const rows: { id: string }[] = await qx.select(
      `SELECT id FROM organizations WHERE id = ANY($(ids)::uuid[]) AND "deletedAt" IS NULL`,
      { ids: page },
    )
    rows.forEach((r) => live.add(r.id))
  }
  return live
}

async function selectSlugOwners(
  qx: QueryExecutor,
  ids: string[],
): Promise<{ owning: Set<string>; moved: Set<string> }> {
  const owning = new Set<string>()
  const moved = new Set<string>()
  for (const page of chunks(ids, PAGE_SIZE)) {
    const rows: { organizationId: string; mergedFromOrganizationId: string | null }[] =
      await qx.select(
        `
        SELECT DISTINCT "organizationId", "mergedFromOrganizationId"
        FROM "organizationSlugs"
        WHERE "organizationId" = ANY($(ids)::uuid[])
           OR "mergedFromOrganizationId" = ANY($(ids)::uuid[])
        `,
        { ids: page },
      )
    for (const row of rows) {
      owning.add(row.organizationId)
      if (row.mergedFromOrganizationId) moved.add(row.mergedFromOrganizationId)
    }
  }
  return { owning, moved }
}

async function selectSlugHolders(qx: QueryExecutor, slugs: string[]): Promise<Map<string, string>> {
  const holders = new Map<string, string>()
  for (const page of chunks(slugs, PAGE_SIZE)) {
    const rows: { slug: string; organizationId: string }[] = await qx.select(
      `SELECT slug, "organizationId" FROM "organizationSlugs" WHERE slug = ANY($(slugs)::text[])`,
      { slugs: page },
    )
    rows.forEach((r) => holders.set(r.slug, r.organizationId))
  }
  return holders
}

async function readTinybirdDisplayNames(
  tinybird: TinybirdClient,
  ids: string[],
): Promise<Map<string, string>> {
  const names = new Map<string, string>()
  for (const page of chunks(ids, TINYBIRD_PAGE_SIZE)) {
    if (page.some((id) => !UUID_PATTERN.test(id))) {
      throw new Error('Unexpected organization id in mergeActions!')
    }
    const result = await tinybird.executeSql<{ data: { id: string; displayName: string }[] }>(
      `
      SELECT id, displayName
      FROM organizations FINAL
      WHERE id IN (${page.map((id) => `'${id}'`).join(', ')})
      FORMAT JSON
      `,
    )
    result.data.forEach((r) => names.set(r.id, r.displayName))
  }
  return names
}

// mergedFromId is the organization merged into the survivor itself, as the merge hook would record it.
function followMergeChain(
  survivorOf: Map<string, string>,
  secondaryId: string,
): { survivorId: string; mergedFromId: string } | null {
  let mergedFromId = secondaryId
  let current = survivorOf.get(secondaryId)
  for (let step = 0; step < MAX_CHAIN_LENGTH; step++) {
    const next = survivorOf.get(current)
    if (next === undefined) return { survivorId: current, mergedFromId }
    if (next === secondaryId) return null
    mergedFromId = current
    current = next
  }
  return null
}

// Must stay identical to toBaseSlug, or a live organization's name goes unnoticed.
async function selectLiveOrganizationsByBaseSlug(
  qx: QueryExecutor,
  baseSlugs: string[],
): Promise<Map<string, string[]>> {
  const rows: { slug: string; id: string }[] = await qx.select(
    `
    SELECT slug, id
    FROM (
      SELECT id, trim(BOTH '-' FROM regexp_replace(lower("displayName"), '[^a-z0-9]+', '-', 'g')) AS slug
      FROM organizations
      WHERE "deletedAt" IS NULL
    ) o
    WHERE slug = ANY($(baseSlugs)::text[])
    `,
    { baseSlugs },
  )
  const result = new Map<string, string[]>()
  for (const row of rows) {
    addTo(result, row.slug, row.id)
  }
  return result
}

async function buildPlan(qx: QueryExecutor, tinybird: TinybirdClient): Promise<IPlan> {
  const merges = await readMerges(qx)
  log.info(`Read ${merges.length} organization merges.`)

  const survivorOf = new Map<string, string>()
  const nameOf = new Map<string, string | null>()
  for (const merge of merges) {
    survivorOf.set(merge.secondaryId, merge.primaryId)
    nameOf.set(merge.secondaryId, merge.displayName)
  }

  const secondaries = [...survivorOf.keys()]
  const chainEnds = new Map(secondaries.map((id) => [id, followMergeChain(survivorOf, id)]))
  const live = await selectLiveOrganizationIds(qx, [
    ...new Set([
      ...secondaries,
      ...[...chainEnds.values()].filter(Boolean).map((end) => end.survivorId),
    ]),
  ])
  const { owning, moved } = await selectSlugOwners(qx, secondaries)

  const skipped: Record<string, number> = {
    secondaryLive: 0,
    mergeChainLoops: 0,
    survivorDeleted: 0,
    alreadyMoved: 0,
    noDisplayName: 0,
    liveOrganizationWithBaseSlug: 0,
    ambiguousBaseSlug: 0,
    slugIsSurvivors: 0,
    slugHeldByOther: 0,
  }
  const repointCandidates: IRepoint[] = []
  const insertCandidates = new Map<string, IRepoint>()
  const contenders: string[] = []

  for (const secondaryId of secondaries) {
    const chainEnd = chainEnds.get(secondaryId)
    if (live.has(secondaryId)) {
      skipped.secondaryLive++
      continue
    }
    if (!owning.has(secondaryId) && moved.has(secondaryId)) {
      skipped.alreadyMoved++
      continue
    }
    contenders.push(secondaryId)

    if (chainEnd === null) {
      skipped.mergeChainLoops++
    } else if (!live.has(chainEnd.survivorId)) {
      skipped.survivorDeleted++
    } else {
      if (owning.has(secondaryId)) repointCandidates.push({ secondaryId, ...chainEnd })
      // Also planned for moved rows, so a re-run finds the slug already held by the survivor.
      insertCandidates.set(secondaryId, { secondaryId, ...chainEnd })
    }
  }

  const unnamed = contenders.filter((id) => !nameOf.get(id))
  const tinybirdNames = await readTinybirdDisplayNames(tinybird, unnamed)
  log.info(
    `${unnamed.length} merged-away organizations have no name in the unmerge backup, ` +
      `${tinybirdNames.size} found in Tinybird.`,
  )
  const baseSlugOf = (id: string): string | null => {
    const name = nameOf.get(id) || tinybirdNames.get(id)
    return name ? toBaseSlug(name, id) : null
  }

  const contendersByBaseSlug = new Map<string, string[]>()
  for (const secondaryId of contenders) {
    const slug = baseSlugOf(secondaryId)
    if (slug === null) {
      if (insertCandidates.has(secondaryId) && !owning.has(secondaryId)) skipped.noDisplayName++
      continue
    }
    addTo(contendersByBaseSlug, slug, secondaryId)
  }

  const repointBaseSlugs = repointCandidates.map((r) => baseSlugOf(r.secondaryId))
  const liveByBaseSlug = await selectLiveOrganizationsByBaseSlug(qx, [
    ...new Set([...contendersByBaseSlug.keys(), ...repointBaseSlugs.filter(Boolean)]),
  ])
  // An unmerge brings an organization back under a new id, and other live organizations may share
  // the name: a base slug that is a live organization's own name never redirects elsewhere.
  const liveOtherThan = (slug: string | null, survivorId: string): boolean =>
    slug !== null && (liveByBaseSlug.get(slug) ?? []).some((id) => id !== survivorId)

  const repoint: IRepoint[] = []
  repointCandidates.forEach((candidate, i) => {
    if (liveOtherThan(repointBaseSlugs[i], candidate.survivorId)) {
      skipped.liveOrganizationWithBaseSlug++
    } else {
      repoint.push(candidate)
    }
  })
  const repointedTo = new Map(repoint.map((r) => [r.secondaryId, r.survivorId]))

  const holders = await selectSlugHolders(qx, [...contendersByBaseSlug.keys()])
  const insert: IAlias[] = []
  for (const [slug, group] of contendersByBaseSlug) {
    const candidates = group.filter((id) => insertCandidates.has(id))
    if (candidates.length === 0) continue
    const first = insertCandidates.get(candidates[0])
    const survivorId = first.survivorId

    if (group.some((id) => insertCandidates.get(id)?.survivorId !== survivorId)) {
      skipped.ambiguousBaseSlug += candidates.length
      continue
    }
    if (liveOtherThan(slug, survivorId)) {
      skipped.liveOrganizationWithBaseSlug += candidates.length
      continue
    }
    // A holder this run moves to the same survivor counts as the survivor's.
    const holder = holders.get(slug)
    const effectiveHolder = holder === undefined ? undefined : (repointedTo.get(holder) ?? holder)
    if (effectiveHolder === survivorId) {
      skipped.slugIsSurvivors += candidates.length
    } else if (effectiveHolder !== undefined) {
      skipped.slugHeldByOther += candidates.length
    } else {
      insert.push({ ...first, slug })
    }
  }

  return { repoint, insert, skipped }
}

async function applyPlan(
  qx: QueryExecutor,
  plan: IPlan,
): Promise<{ moved: number; inserted: number }> {
  let moved = 0
  let inserted = 0

  for (const page of chunks(plan.repoint, PAGE_SIZE)) {
    moved += await qx.result(
      `
      UPDATE "organizationSlugs" s
      SET "organizationId" = p.survivor,
          "isCanonical" = FALSE,
          "mergedFromOrganizationId" = p.merged_from,
          "canonicalBeforeMerge" = s."isCanonical" AND p.secondary = p.merged_from,
          "updatedAt" = now()
      FROM unnest($(secondaries)::uuid[], $(survivors)::uuid[], $(mergedFrom)::uuid[])
        AS p(secondary, survivor, merged_from)
      WHERE s."organizationId" = p.secondary
        AND NOT EXISTS (
          SELECT 1 FROM organizations o WHERE o.id = p.secondary AND o."deletedAt" IS NULL
        )
        AND EXISTS (
          SELECT 1 FROM organizations o WHERE o.id = p.survivor AND o."deletedAt" IS NULL
        )
      `,
      {
        secondaries: page.map((r) => r.secondaryId),
        survivors: page.map((r) => r.survivorId),
        mergedFrom: page.map((r) => r.mergedFromId),
      },
    )
    log.info({ moved }, 'Progress (slugs of merged-away organizations moved)')
  }

  for (const page of chunks(plan.insert, PAGE_SIZE)) {
    inserted += await qx.result(
      `
      INSERT INTO "organizationSlugs" (slug, "organizationId", "isCanonical", "mergedFromOrganizationId")
      SELECT p.slug, p.survivor, FALSE, p.merged_from
      FROM unnest($(slugs)::text[], $(survivors)::uuid[], $(secondaries)::uuid[], $(mergedFrom)::uuid[])
        AS p(slug, survivor, secondary, merged_from)
      WHERE EXISTS (
          SELECT 1 FROM organizations o WHERE o.id = p.survivor AND o."deletedAt" IS NULL
        )
        AND NOT EXISTS (
          SELECT 1 FROM organizations o WHERE o.id = p.secondary AND o."deletedAt" IS NULL
        )
        AND NOT EXISTS (
          SELECT 1
          FROM organizations o
          WHERE o."deletedAt" IS NULL
            AND o.id <> p.survivor
            AND trim(BOTH '-' FROM regexp_replace(lower(o."displayName"), '[^a-z0-9]+', '-', 'g')) = p.slug
        )
      ON CONFLICT DO NOTHING
      `,
      {
        slugs: page.map((r) => r.slug),
        survivors: page.map((r) => r.survivorId),
        secondaries: page.map((r) => r.secondaryId),
        mergedFrom: page.map((r) => r.mergedFromId),
      },
    )
    log.info({ inserted }, 'Progress (aliases inserted)')
  }

  return { moved, inserted }
}

async function countSlugsOfDeletedSurvivors(qx: QueryExecutor, plan: IPlan): Promise<number> {
  const survivorIds = [...new Set([...plan.repoint, ...plan.insert].map((r) => r.survivorId))]
  const row = await qx.selectOne(
    `
    SELECT count(*)::int AS count
    FROM "organizationSlugs" s
    WHERE s."organizationId" = ANY($(survivorIds)::uuid[])
      AND NOT EXISTS (
        SELECT 1 FROM organizations o WHERE o.id = s."organizationId" AND o."deletedAt" IS NULL
      )
    `,
    { survivorIds },
  )
  return row.count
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

async function main() {
  const args = process.argv.slice(2).filter((a) => a !== '--')
  const known = new Set(['--execute', '--yes', '-y', '--tb-token', '--help', '-h'])
  const unknown = args.filter(
    (a, i) => a.startsWith('-') && !known.has(a) && args[i - 1] !== '--tb-token',
  )

  if (args.includes('--help') || args.includes('-h') || unknown.length > 0) {
    if (unknown.length > 0) log.error(`Unknown option(s): ${unknown.join(', ')}`)
    process.stdout.write(`${USAGE}\n`)
    process.exit(unknown.length > 0 ? 64 : 0)
  }

  const execute = args.includes('--execute')
  const skipConfirm = args.includes('--yes') || args.includes('-y')
  const tinybird = new TinybirdClient(getFlagValue(args, '--tb-token'))
  const qx = pgpQx(await getDbConnection(WRITE_DB_CONFIG()))

  // Before the seed, today's slugs aren't reserved yet and an alias could take one of them.
  if (!(await getSystemSettingValue(qx, 'organizationSlugsSeededAt'))) {
    if (execute) {
      log.error('organizationSlugs is not seeded yet: run seed-organization-slugs --execute first.')
      process.exit(1)
    }
    log.warn(
      'organizationSlugs is not seeded yet: slugs counted as free may belong to live organizations.',
    )
  }

  if (execute && !skipConfirm) {
    if (!process.stdin.isTTY) {
      log.error('stdin is not a terminal: pass --yes to confirm.')
      process.exit(64)
    }
    await confirmOrAbort('Move and insert slug aliases of merged-away organizations.')
  }

  const result = await qx.tx(async (tx) => {
    if (!execute) {
      await tx.selectNone('SET TRANSACTION READ ONLY')
    }
    const plan = await buildPlan(tx, tinybird)
    log.info(
      { repoint: plan.repoint.length, insert: plan.insert.length, skipped: plan.skipped },
      'Plan',
    )
    if (!execute) {
      log.info({ sample: plan.insert.slice(0, 20) }, 'Sample of the aliases it would insert')
      return { moved: 0, inserted: 0, plan }
    }
    return { ...(await applyPlan(tx, plan)), plan }
  })

  // A survivor merged away while this ran keeps the rows written here: a second run moves them on.
  const stranded = execute ? await countSlugsOfDeletedSurvivors(qx, result.plan) : 0
  if (stranded > 0) {
    log.warn(`${stranded} slugs now belong to survivors deleted during the run: run it again.`)
  }

  log.info(
    {
      organizationsToMove: result.plan.repoint.length,
      aliasesToInsert: result.plan.insert.length,
      slugRowsMoved: result.moved,
      aliasesInserted: result.inserted,
      skipped: result.plan.skipped,
    },
    execute
      ? `Done: ${result.moved} slugs of merged-away organizations moved to their survivor ` +
          `(planned for ${result.plan.repoint.length} organizations), ${result.inserted} of ` +
          `${result.plan.insert.length} planned aliases inserted.`
      : `Dry run done: would move the slugs of ${result.plan.repoint.length} merged-away ` +
          `organizations to their survivor and insert ${result.plan.insert.length} aliases.`,
  )
  process.exit(0)
}

main().catch((error) => {
  log.error(error, 'Backfill failed')
  process.exit(1)
})
