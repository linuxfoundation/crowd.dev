import CronTime from 'cron-time-generator'

import { IS_DEV_ENV, IS_PROD_ENV } from '@crowd/common'
import { listDeadLetteredSyncUnits } from '@crowd/data-access-layer/src/connectors'
import { READ_DB_CONFIG, getDbConnection } from '@crowd/data-access-layer/src/database'
import { pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { REDIS_CONFIG, getRedisClient } from '@crowd/redis'
import { SlackChannel, sendSlackNotificationAsync } from '@crowd/slack'

import { IJobDefinition } from '../types'
import { runSyncUnitDeadLetterCheck } from './syncUnitDeadLetter'

const job: IJobDefinition = {
  name: 'sync-unit-dead-letter-check',
  cronTime: IS_DEV_ENV ? CronTime.every(15).minutes() : CronTime.everyHourAt(45),
  timeout: 5 * 60,
  enabled: async () => IS_PROD_ENV,
  process: async (ctx) => {
    ctx.log.info('Running sync-unit-dead-letter-check job...')

    const dbConnection = await getDbConnection(READ_DB_CONFIG(), 3, 0)
    const qx = pgpQx(dbConnection)
    const redis = await getRedisClient(REDIS_CONFIG())

    const result = await runSyncUnitDeadLetterCheck({
      log: ctx.log,
      listDeadLettered: () => listDeadLetteredSyncUnits(qx),
      getKey: (key) => redis.get(key),
      setKey: async (key, value, expireAfterSeconds) => {
        await redis.set(key, value, expireAfterSeconds ? { EX: expireAfterSeconds } : undefined)
      },
      sendAlert: (alert) =>
        sendSlackNotificationAsync(
          SlackChannel.CDP_INTEGRATIONS_ALERTS,
          alert.persona,
          alert.title,
          alert.sections,
        ),
    })

    ctx.log.info(result, 'Sync unit dead-letter check done')
  },
}

export default job
