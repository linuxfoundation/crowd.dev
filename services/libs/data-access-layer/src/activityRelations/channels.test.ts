import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import {
  createActivityRelations,
  createMembers,
  withActivityRelationDefaults,
  withMemberDefaults,
} from '@crowd/test-kit/factories'

import { findActivityRelationChannels } from './index'

const test = withQx(base)

const TIMESTAMP = '2026-11-01T10:00:00.000Z'

async function createSegment(qx: QueryExecutor): Promise<string> {
  const id = generateUUIDv1()
  const slug = `segment-${id}`
  await qx.result(
    `
    INSERT INTO public.segments (id, slug, name, "tenantId", "createdAt", "updatedAt")
    VALUES ($(id), $(slug), $(slug), $(tenantId), NOW(), NOW())
    `,
    { id, slug, tenantId: DEFAULT_TENANT_ID },
  )
  return id
}

describe('findActivityRelationChannels', () => {
  test('returns the stored channels of the matching keys, in channel order', async ({ qx }) => {
    const segmentId = await createSegment(qx)
    const otherSegmentId = await createSegment(qx)
    const [member] = await createMembers(qx, withMemberDefaults([{}]))
    const base = {
      memberId: member.id,
      platform: 'reddit',
      type: 'post',
      sourceId: 'mention-1',
      timestamp: TIMESTAMP,
      username: 'someone',
    }
    await createActivityRelations(
      qx,
      withActivityRelationDefaults([
        { ...base, segmentId, channel: 'kubernetes' },
        { ...base, segmentId, channel: 'k8s' },
        { ...base, segmentId: otherSegmentId, channel: 'other-project' },
        { ...base, segmentId, sourceId: 'mention-2', channel: 'unrelated' },
      ]),
    )

    const rows = await findActivityRelationChannels(qx, [
      { segmentId, platform: 'reddit', type: 'post', sourceId: 'mention-1', timestamp: TIMESTAMP },
      { segmentId, platform: 'reddit', type: 'post', sourceId: 'missing', timestamp: TIMESTAMP },
    ])

    expect(rows.map((r) => r.channel)).toEqual(['k8s', 'kubernetes'])
    expect(rows[0]).toMatchObject({
      segmentId,
      platform: 'reddit',
      type: 'post',
      sourceId: 'mention-1',
      timestamp: TIMESTAMP,
    })
  })

  test('returns nothing for no keys', async ({ qx }) => {
    expect(await findActivityRelationChannels(qx, [])).toEqual([])
  })
})
