import { DEFAULT_TENANT_ID } from '@crowd/common'
import { DbStore, RepositoryBase } from '@crowd/database'
import { DEFAULT_ACTIVITY_TYPE_SETTINGS } from '@crowd/integrations/src/integrations/activityTypes'
import { Logger } from '@crowd/logging'
import { PlatformType } from '@crowd/types'

const RESERVED_KEYS = new Set(['__proto__', 'constructor', 'prototype'])

export const isInvalidActivityTypeKey = (key: unknown): boolean =>
  typeof key !== 'string' || RESERVED_KEYS.has(key)

const hasOwnKey = (obj: object, key: string): boolean =>
  Object.prototype.hasOwnProperty.call(obj, key)

export default class SettingsRepository extends RepositoryBase<SettingsRepository> {
  constructor(store: DbStore, parentLog: Logger) {
    super(store, parentLog)
  }

  public async createActivityType(
    platform: PlatformType,
    type: string,
    segmentId: string,
  ): Promise<void> {
    if (isInvalidActivityTypeKey(platform) || isInvalidActivityTypeKey(type)) {
      throw new Error('Invalid activity type key.')
    }

    const defaultTypes = hasOwnKey(DEFAULT_ACTIVITY_TYPE_SETTINGS, platform)
      ? DEFAULT_ACTIVITY_TYPE_SETTINGS[platform]
      : undefined

    if (defaultTypes && hasOwnKey(defaultTypes, type)) {
      return
    }

    const results = await this.db().one(
      'select "customActivityTypes" from segments where id = $(segmentId)',
      {
        segmentId,
      },
    )

    const custom = results.customActivityTypes ?? {}

    const stored = hasOwnKey(custom, platform) ? custom[platform] : null
    const platformTypes = stored !== null && typeof stored === 'object' ? stored : {}

    if (hasOwnKey(platformTypes, type)) {
      return
    }

    platformTypes[type] = {
      display: {
        default: type,
        short: type,
        channel: '',
      },
    }
    custom[platform] = platformTypes

    const result = await this.db().result(
      `update segments set "customActivityTypes" = $(custom) where id = $(segmentId)`,
      {
        custom,
        segmentId,
      },
    )

    this.checkUpdateRowCount(result.rowCount, 1)
  }

  public async createActivityChannel(
    segmentId: string,
    platform: string,
    channel: string,
  ): Promise<void> {
    await this.db().result(
      `
      INSERT INTO "segmentActivityChannels" ("tenantId", "segmentId", "platform", "channel") VALUES
        ($(tenantId), $(segmentId), $(platform), $(channel))
      ON CONFLICT DO NOTHING;
      `,
      {
        tenantId: DEFAULT_TENANT_ID,
        segmentId,
        platform,
        channel,
      },
    )
  }
}
