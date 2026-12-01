import CronTime from 'cron-time-generator'

import {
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
const RENAME_FAILURE_MAX_HOLD_MS = 7 * 24 * 60 * 60 * 1000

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
    let renameFailed = 0
    let oldestFailedUpdatedAt = Infinity
    const watermark = await getSystemSettingValue(writeQx, 'organizationSlugRenamesCheckedAt')
    const since = watermark
      ? new Date(watermark.timestamp).getTime()
      : await firstRenameCutoff(writeQx, runStartedAt)
    // The primary, not the replica: the watermark below must not pass renames the replica lacks.
    const updated = await findRecentlyUpdatedOrganizationSlugs(writeQx, new Date(since))

    for (const organization of updated) {
      const baseSlug = toBaseSlug(organization.displayName, organization.id)
      if (organization.slug.replace(/--[0-9]+$/, '') === baseSlug) continue

      try {
        const { from, to } = await renameCanonicalSlug(writeQx, organization.id, baseSlug)
        if (from !== to) {
          ctx.log.info({ organizationId: organization.id, from, to }, 'Renamed organization slug.')
          renamed++
        }
      } catch (err) {
        renameFailed++
        oldestFailedUpdatedAt = Math.min(
          oldestFailedUpdatedAt,
          new Date(organization.updatedAt).getTime(),
        )
        ctx.log.error(
          err,
          { organizationId: organization.id },
          'Failed to rename organization slug.',
        )
      }
    }

    const next = nextRenameWatermark(runStartedAt, oldestFailedUpdatedAt, watermark?.heldSince)
    if (next.gaveUp) {
      ctx.log.error(
        { heldSince: watermark?.heldSince },
        'Organization slug renames have failed for over a week: no longer retrying them.',
      )
    }
    await setSystemSettingValue(writeQx, 'organizationSlugRenamesCheckedAt', next.value)

    ctx.log.info(
      {
        assigned: organizations.length - assignFailed,
        assignFailed,
        renamed,
        renameFailed,
        checkedForRename: updated.length,
      },
      'Slug assignment done.',
    )
  },
}

// Renames since the oldest slug was written, so a seed resumed days later misses none.
async function firstRenameCutoff(qx: QueryExecutor, runStartedAt: number): Promise<number> {
  const oldest = await findOldestOrganizationSlugCreatedAt(qx)
  return (oldest ? new Date(oldest).getTime() : runStartedAt) - RENAME_WATERMARK_OVERLAP_MS
}

function nextRenameWatermark(
  runStartedAt: number,
  oldestFailedUpdatedAt: number,
  heldSince: string | undefined,
): { value: { timestamp: string; heldSince?: string }; gaveUp: boolean } {
  const caughtUp = new Date(runStartedAt - RENAME_WATERMARK_OVERLAP_MS).toISOString()
  if (oldestFailedUpdatedAt === Infinity) {
    return { value: { timestamp: caughtUp }, gaveUp: false }
  }

  const holdingSince = heldSince ?? new Date(runStartedAt).toISOString()
  if (runStartedAt - new Date(holdingSince).getTime() > RENAME_FAILURE_MAX_HOLD_MS) {
    return { value: { timestamp: caughtUp }, gaveUp: true }
  }

  const belowOldestFailure = Math.min(
    runStartedAt - RENAME_WATERMARK_OVERLAP_MS,
    oldestFailedUpdatedAt - 1,
  )
  return {
    value: { timestamp: new Date(belowOldestFailure).toISOString(), heldSince: holdingSince },
    gaveUp: false,
  }
}

export default job
