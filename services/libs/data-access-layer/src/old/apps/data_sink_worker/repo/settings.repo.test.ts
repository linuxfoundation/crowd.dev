import { test as base, describe, expect, it } from 'vitest'

import { DbStore, type QueryExecutor } from '@crowd/database'
import { getServiceLogger } from '@crowd/logging'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { PlatformType } from '@crowd/types'

import SettingsRepository, { isInvalidActivityTypeKey } from './settings.repo'

const test = withQx(base)
const log = getServiceLogger()

async function createSegment(qx: QueryExecutor): Promise<string> {
  const { projectGroups } = await createSegments(qx, [
    { name: 'Example', slug: 'example', customActivityTypes: {} },
  ])
  return projectGroups[0].row.id
}

async function customActivityTypes(qx: QueryExecutor, segmentId: string) {
  return (
    await qx.selectOne(`SELECT "customActivityTypes" FROM segments WHERE id = $(segmentId)`, {
      segmentId,
    })
  ).customActivityTypes
}

describe('SettingsRepository.createActivityType', () => {
  test.for([null, { 'example-platform': null }])(
    'stores custom types by own keys and skips default ones, starting from %o',
    async (stored, { qx, _db }) => {
      const repo = new SettingsRepository(new DbStore(log, _db), log)
      const segmentId = await createSegment(qx)
      await qx.result(
        `UPDATE segments SET "customActivityTypes" = $(stored) WHERE id = $(segmentId)`,
        { stored, segmentId },
      )

      await repo.createActivityType(PlatformType.GITHUB, 'fork', segmentId)
      await repo.createActivityType(PlatformType.GITHUB, 'toString', segmentId)
      await repo.createActivityType('example-platform' as PlatformType, 'hasOwnProperty', segmentId)

      expect(await customActivityTypes(qx, segmentId)).toEqual({
        [PlatformType.GITHUB]: {
          toString: { display: { default: 'toString', short: 'toString', channel: '' } },
        },
        'example-platform': {
          hasOwnProperty: {
            display: { default: 'hasOwnProperty', short: 'hasOwnProperty', channel: '' },
          },
        },
      })
    },
  )

  test('rejects reserved keys and leaves Object untouched', async ({ qx, _db }) => {
    const repo = new SettingsRepository(new DbStore(log, _db), log)
    const segmentId = await createSegment(qx)
    const prototypeKeys = Object.getOwnPropertyNames(Object.prototype)
    const objectKeys = Object.getOwnPropertyNames(Object)

    for (const reserved of ['__proto__', 'constructor', 'prototype']) {
      await expect(
        repo.createActivityType(reserved as PlatformType, 'example-type', segmentId),
      ).rejects.toThrow('Invalid activity type key')
      await expect(
        repo.createActivityType(PlatformType.GITHUB, reserved, segmentId),
      ).rejects.toThrow('Invalid activity type key')
    }

    expect(Object.getOwnPropertyNames(Object.prototype)).toEqual(prototypeKeys)
    expect(Object.getOwnPropertyNames(Object)).toEqual(objectKeys)
    expect(await customActivityTypes(qx, segmentId)).toEqual({})
  })
})

describe('isInvalidActivityTypeKey', () => {
  it.each(['__proto__', 'constructor', 'prototype', ['__proto__'], 42, undefined, null])(
    'rejects %o',
    (key) => {
      expect(isInvalidActivityTypeKey(key)).toBe(true)
    },
  )

  it.each([PlatformType.GITHUB, 'fork', 'toString', 'custom-type'])('accepts %o', (key) => {
    expect(isInvalidActivityTypeKey(key)).toBe(false)
  })
})
