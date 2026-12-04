import CronTime from 'cron-time-generator'

import {
  OrganizationSlugRenameFailures,
  assignCanonicalSlug,
  findOrganizationsWithoutCanonicalSlug,
  findOldestOrganizationSlugCreatedAt,
  findRecentlyUpdatedOrganizationSlugs,
  getSystemSettingValue,
  renameCanonicalSlug,
  setSystemSettingValue,
  toBaseSlug,
} from '@crowd/data-access-layer'
import {
  READ_DB_CONFIG,
  WRITE_DB_CONFIG,
  getDbConnection,
} from '@crowd/data-access-layer/src/database'
import { QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'

import { IJobDefinition } from '../types'

const MAX_ASSIGNMENTS_PER_RUN = 20_000
// updateOrganization with throttleUpdatedAt leaves updatedAt up to 30 minutes behind a rename.
const RENAME_WATERMARK_OVERLAP_MS = 35 * 60 * 1000
type RenameAttempt = { updatedAt: string; baseSlug: string }

const RENAME_FAILURE_MAX_HOLD_MS = 7 * 24 * 60 * 60 * 1000
// organizations_populated_slug, which the seed copies, is refreshed hourly.
const SEED_SNAPSHOT_MAX_AGE_MS = 60 * 60 * 1000

const job: IJobDefinition = {
  name: 'organization-slug-assigner',
  cronTime: CronTime.every(15).minutes(),
  timeout: 14 * 60,
  process: async (ctx) => {
    const readQx = pgpQx(await getDbConnection(READ_DB_CONFIG()))
    const writeQx = pgpQx(await getDbConnection(WRITE_DB_CONFIG()))

    // Before the seed has finished every unseeded organization would get a fresh slug.
    if (!(await getSystemSettingValue(writeQx, 'organizationSlugsSeededAt'))) {
      ctx.log.info('organizationSlugs is not seeded yet, skipping.')
      return
    }
    const runStartedAt = Date.now()

    // One replica read per run: the replica lags, so a second read could return the same orgs.
    const organizations = await findOrganizationsWithoutCanonicalSlug(
      readQx,
      MAX_ASSIGNMENTS_PER_RUN,
    )
    let assignFailed = 0
    for (const organization of organizations) {
      try {
        const slug = await assignCanonicalSlug(
          writeQx,
          organization.id,
          toBaseSlug(organization.displayName, organization.id),
        )
        ctx.log.debug({ organizationId: organization.id, slug }, 'Assigned organization slug.')
      } catch (err) {
        assignFailed++
        ctx.log.error(
          err,
          { organizationId: organization.id },
          'Failed to assign organization slug.',
        )
      }
    }

    let renamed = 0
    const failedNow: Record<string, RenameAttempt> = {}
    const watermark = await getSystemSettingValue(writeQx, 'organizationSlugRenamesCheckedAt')
    const since = watermark
      ? new Date(watermark.timestamp).getTime()
      : await firstRenameCutoff(writeQx, runStartedAt)
    // The primary, not the replica: the watermark below must not pass renames the replica lacks.
    const updated = await findRecentlyUpdatedOrganizationSlugs(writeQx, new Date(since))

    for (const organization of updated) {
      const baseSlug = toBaseSlug(organization.displayName, organization.id)
      if (organization.slug.replace(/--[0-9]+$/, '') === baseSlug) continue

      const updatedAt = new Date(organization.updatedAt).toISOString()
      const marked = watermark?.failing?.[organization.id]
      if (marked?.gaveUp && marked.updatedAt === updatedAt && marked.baseSlug === baseSlug) {
        failedNow[organization.id] = { updatedAt, baseSlug }
        continue
      }

      try {
        const { from, to } = await renameCanonicalSlug(writeQx, organization.id, baseSlug)
        if (from !== to) {
          ctx.log.info({ organizationId: organization.id, from, to }, 'Renamed organization slug.')
          renamed++
        }
      } catch (err) {
        failedNow[organization.id] = { updatedAt, baseSlug }
        ctx.log.error(
          err,
          { organizationId: organization.id },
          'Failed to rename organization slug.',
        )
      }
    }

    const next = nextRenameWatermark(runStartedAt, failedNow, watermark?.failing ?? {})
    if (next.gaveUp.length > 0) {
      ctx.log.error(
        { organizationIds: next.gaveUp },
        'Organization slug renames have failed for over a week: no longer retrying them.',
      )
    }
    await setSystemSettingValue(writeQx, 'organizationSlugRenamesCheckedAt', next.value)

    ctx.log.info(
      {
        assigned: organizations.length - assignFailed,
        assignFailed,
        renamed,
        renameFailed: Object.keys(failedNow).length,
        checkedForRename: updated.length,
      },
      'Slug assignment done.',
    )
  },
}

// Renames since the seed's source snapshot, so a seed resumed days later misses none.
async function firstRenameCutoff(qx: QueryExecutor, runStartedAt: number): Promise<number> {
  const oldest = await findOldestOrganizationSlugCreatedAt(qx)
  const seededAt = oldest ? new Date(oldest).getTime() : runStartedAt
  return seededAt - SEED_SNAPSHOT_MAX_AGE_MS - RENAME_WATERMARK_OVERLAP_MS
}

// A given-up organization is skipped only for the same write and name; it stays marked until the watermark passes it.
export function nextRenameWatermark(
  runStartedAt: number,
  failedNow: Record<string, RenameAttempt>,
  failingBefore: OrganizationSlugRenameFailures,
): { value: { timestamp: string; failing?: OrganizationSlugRenameFailures }; gaveUp: string[] } {
  const failing: OrganizationSlugRenameFailures = {}
  const gaveUp: string[] = []
  let watermark = runStartedAt - RENAME_WATERMARK_OVERLAP_MS

  for (const [organizationId, { updatedAt, baseSlug }] of Object.entries(failedNow)) {
    const before = failingBefore[organizationId]
    if (before?.gaveUp && before.updatedAt === updatedAt && before.baseSlug === baseSlug) {
      failing[organizationId] = before
      continue
    }

    // A newer write after giving up is a new attempt with a fresh week.
    const firstFailedAt =
      before && !before.gaveUp ? before.firstFailedAt : new Date(runStartedAt).toISOString()

    if (runStartedAt - new Date(firstFailedAt).getTime() > RENAME_FAILURE_MAX_HOLD_MS) {
      gaveUp.push(organizationId)
      failing[organizationId] = { firstFailedAt, updatedAt, baseSlug, gaveUp: true }
      continue
    }

    failing[organizationId] = { firstFailedAt, updatedAt, baseSlug }
    watermark = Math.min(watermark, new Date(updatedAt).getTime() - 1)
  }

  for (const [organizationId, entry] of Object.entries(failing)) {
    if (entry.gaveUp && new Date(entry.updatedAt).getTime() <= watermark) {
      delete failing[organizationId]
    }
  }

  const timestamp = new Date(watermark).toISOString()
  return {
    value: Object.keys(failing).length > 0 ? { timestamp, failing } : { timestamp },
    gaveUp,
  }
}

export default job
