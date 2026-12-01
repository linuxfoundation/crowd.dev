import CronTime from 'cron-time-generator'

import {
  assignCanonicalSlug,
  findOrganizationsWithoutCanonicalSlug,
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
import { pgpQx } from '@crowd/data-access-layer/src/queryExecutor'

import { IJobDefinition } from '../types'

const MAX_ASSIGNMENTS_PER_RUN = 20_000
const RENAME_FALLBACK_LOOKBACK_MS = 24 * 60 * 60 * 1000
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
    // The primary, not the replica: the watermark below must not pass renames the replica lacks.
    const updated = await findRecentlyUpdatedOrganizationSlugs(
      writeQx,
      watermark
        ? new Date(watermark.timestamp)
        : new Date(runStartedAt - RENAME_FALLBACK_LOOKBACK_MS),
    )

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

    // Failed renames hold the watermark just below the oldest one, for at most a week.
    let nextWatermark = runStartedAt - RENAME_WATERMARK_OVERLAP_MS
    if (renameFailed > 0) {
      const holdLimit = runStartedAt - RENAME_FAILURE_MAX_HOLD_MS
      if (oldestFailedUpdatedAt < holdLimit) {
        ctx.log.error(
          { oldestFailedUpdatedAt: new Date(oldestFailedUpdatedAt).toISOString() },
          'Organization slug renames have failed for over a week: no longer retrying them.',
        )
      }
      nextWatermark = Math.min(nextWatermark, Math.max(oldestFailedUpdatedAt - 1, holdLimit))
    }
    await setSystemSettingValue(writeQx, 'organizationSlugRenamesCheckedAt', {
      timestamp: new Date(nextWatermark).toISOString(),
    })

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

export default job
