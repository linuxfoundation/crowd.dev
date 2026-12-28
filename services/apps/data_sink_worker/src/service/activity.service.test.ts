import { describe, expect, it, vi } from 'vitest'

import { UnrepeatableError } from '@crowd/common'
import { DbStore } from '@crowd/data-access-layer/src/database'
import { getServiceLogger } from '@crowd/logging'
import { PlatformType } from '@crowd/types'

import ActivityService from './activity.service'

vi.mock('@crowd/integrations', () => ({
  DEFAULT_ACTIVITY_TYPE_SETTINGS: {},
  GithubActivityType: {},
}))

type ProcessPayload = Parameters<ActivityService['processActivities']>[0][number]

const storeWithoutQueries = {
  connection: () => ({ query: () => Promise.reject(new Error('database reached')) }),
  isTransaction: () => false,
  dbInstance: { helpers: { ColumnSet: class {} } },
} as unknown as DbStore

function payload(resultId: string, platform: unknown, type: unknown): ProcessPayload {
  return {
    resultId,
    integrationId: 'example-integration',
    onboarding: false,
    platform: platform as PlatformType,
    segmentId: 'example-segment',
    activity: {
      type,
      platform: platform as PlatformType,
      sourceId: `source-${resultId}`,
      timestamp: '2026-01-01T00:00:00.000Z',
      username: 'example-user',
      member: { identities: [] },
    },
  } as unknown as ProcessPayload
}

const newService = () =>
  new ActivityService(
    storeWithoutQueries,
    undefined,
    undefined,
    undefined,
    undefined,
    getServiceLogger(),
  )

describe('ActivityService.processActivities', () => {
  it('fails only the results whose platform or type is not a safe key, before any write', async () => {
    const results = await newService().processActivities(
      [
        payload('reserved-platform', '__proto__', 'example-type'),
        payload('reserved-type', PlatformType.GITHUB, 'constructor'),
        payload('reserved-prototype', PlatformType.GITHUB, 'prototype'),
        payload('array-type', PlatformType.GITHUB, ['__proto__']),
        { ...payload('missing-activity', PlatformType.GITHUB, 'fork'), activity: undefined },
      ],
      false,
    )

    for (const resultId of [
      'reserved-platform',
      'reserved-type',
      'reserved-prototype',
      'array-type',
    ]) {
      expect(results.get(resultId)?.success).toBe(false)
      expect(results.get(resultId)?.err).toBeInstanceOf(UnrepeatableError)
    }
    expect(results.get('missing-activity')).toEqual({ success: true })
  })

  it('passes an activity with safe keys on to the database steps', async () => {
    await expect(
      newService().processActivities([payload('healthy', PlatformType.GITHUB, 'fork')], false),
    ).rejects.toThrow('database reached')
  })
})
