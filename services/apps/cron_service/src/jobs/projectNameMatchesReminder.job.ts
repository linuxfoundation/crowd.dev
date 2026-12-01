import { IS_DEV_ENV, IS_PROD_ENV } from '@crowd/common'
import { READ_DB_CONFIG, getDbConnection } from '@crowd/data-access-layer/src/database'
import { findOrganizationProjectMatches } from '@crowd/data-access-layer/src/organizations'
import { pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { SlackChannel, SlackPersona, sendSlackNotificationAsync } from '@crowd/slack'

import { IJobDefinition } from '../types'
import { MAX_LISTED_MATCHES, buildProjectNameMatchesReminder } from './projectNameMatchesReminder'

const EVERY_MONDAY_AT_NINE_UTC = '0 9 * * 1'
const EVERY_FIFTEEN_MINUTES = '*/15 * * * *'

const job: IJobDefinition = {
  name: 'project-name-matches-reminder',
  cronTime: IS_DEV_ENV ? EVERY_FIFTEEN_MINUTES : EVERY_MONDAY_AT_NINE_UTC,
  timeout: 5 * 60,
  enabled: async () => IS_PROD_ENV,
  process: async (ctx) => {
    ctx.log.info('Running project-name-matches-reminder job...')

    const dbConnection = await getDbConnection(READ_DB_CONFIG(), 3, 0)

    const pending = await findOrganizationProjectMatches(pgpQx(dbConnection), {
      limit: MAX_LISTED_MATCHES,
      offset: 0,
    })

    const reminder = buildProjectNameMatchesReminder(pending, process.env.CROWD_API_FRONTEND_URL)

    if (!reminder) {
      ctx.log.info('No company is waiting for a project name match decision, nothing to send.')
      return
    }

    const sent = await sendSlackNotificationAsync(
      SlackChannel.CDP_DATA_QUALITY_ALERTS,
      SlackPersona.INFO_NOTIFIER,
      reminder.title,
      reminder.sections,
    )

    if (!sent) {
      ctx.log.error({ pending: pending.count }, 'Project name matches reminder was not delivered')
      return
    }

    ctx.log.info({ pending: pending.count }, 'Project name matches reminder sent')
  },
}

export default job
