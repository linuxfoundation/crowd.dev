import CronTime from 'cron-time-generator'

import {
  assignCanonicalSlug,
  findOrganizationsWithoutCanonicalSlug,
  findRecentlyUpdatedOrganizationSlugs,
  hasOrganizationSlugs,
  renameCanonicalSlug,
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
const RENAME_LOOKBACK_MS = 24 * 60 * 60 * 1000

const job: IJobDefinition = {
  name: 'organization-slug-assigner',
  cronTime: CronTime.every(15).minutes(),
  timeout: 14 * 60,
  process: async (ctx) => {
    const readQx = pgpQx(await getDbConnection(READ_DB_CONFIG()))
    const writeQx = pgpQx(await getDbConnection(WRITE_DB_CONFIG()))

    // Before the seed every organization would get a fresh slug and today's URLs would move.
    if (!(await hasOrganizationSlugs(writeQx))) {
      ctx.log.info('organizationSlugs is empty (not seeded yet), skipping.')
      return
    }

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
    const updated = await findRecentlyUpdatedOrganizationSlugs(
      readQx,
      new Date(Date.now() - RENAME_LOOKBACK_MS),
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
        ctx.log.error(
          err,
          { organizationId: organization.id },
          'Failed to rename organization slug.',
        )
      }
    }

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
