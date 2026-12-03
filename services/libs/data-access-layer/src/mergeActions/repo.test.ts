import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import {
  MemberIdentityType,
  MergeActionState,
  MergeActionStep,
  MergeActionType,
  PlatformType,
} from '@crowd/types'

import { findMergeBackup } from './repo'

const test = withQx(base)

const GITHUB_IDENTITY = {
  platform: PlatformType.GITHUB,
  type: MemberIdentityType.USERNAME,
  value: 'octocat',
  verified: true,
}

// firstMergedAt is createdAt; lastMergedAt is updatedAt, which a later merge of the same pair refreshes.
async function insertMemberMergeAction(
  qx: QueryExecutor,
  action: {
    primaryId: string
    secondaryId: string
    state: MergeActionState
    firstMergedAt: string
    lastMergedAt: string
  },
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "mergeActions"
      ("tenantId", type, "primaryId", "secondaryId", state, step, "unmergeBackup", "createdAt", "updatedAt")
    VALUES ($(tenantId), $(type), $(primaryId), $(secondaryId), $(state), $(step), $(backup),
      $(firstMergedAt), $(lastMergedAt))
    `,
    {
      ...action,
      tenantId: DEFAULT_TENANT_ID,
      type: MergeActionType.MEMBER,
      step: MergeActionStep.MERGE_DONE,
      backup: JSON.stringify({
        primary: { identities: [] },
        secondary: { identities: [GITHUB_IDENTITY] },
      }),
    },
  )
}

describe('findMergeBackup', () => {
  test('restores from the latest of two merges that hold the identity', async ({ qx }) => {
    const primaryId = generateUUIDv1()
    const latestMergedId = generateUUIDv1()
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: generateUUIDv1(),
      state: MergeActionState.MERGED,
      firstMergedAt: '2024-01-10T00:00:00.000Z',
      lastMergedAt: '2024-01-10T00:00:00.000Z',
    })
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: latestMergedId,
      state: MergeActionState.MERGED,
      firstMergedAt: '2024-03-10T00:00:00.000Z',
      lastMergedAt: '2024-03-10T00:00:00.000Z',
    })

    const action = await findMergeBackup(qx, primaryId, MergeActionType.MEMBER, GITHUB_IDENTITY)

    expect(action?.secondaryId).toBe(latestMergedId)
  })

  test('restores a pair merged again after an unmerge by its latest merge', async ({ qx }) => {
    const primaryId = generateUUIDv1()
    const remergedId = generateUUIDv1()
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: remergedId,
      state: MergeActionState.MERGED,
      firstMergedAt: '2024-01-10T00:00:00.000Z',
      lastMergedAt: '2024-05-10T00:00:00.000Z',
    })
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: generateUUIDv1(),
      state: MergeActionState.MERGED,
      firstMergedAt: '2024-03-10T00:00:00.000Z',
      lastMergedAt: '2024-03-10T00:00:00.000Z',
    })

    const action = await findMergeBackup(qx, primaryId, MergeActionType.MEMBER, GITHUB_IDENTITY)

    expect(action?.secondaryId).toBe(remergedId)
  })

  test('prefers a finished merge over a newer failed one', async ({ qx }) => {
    const primaryId = generateUUIDv1()
    const mergedId = generateUUIDv1()
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: mergedId,
      state: MergeActionState.MERGED,
      firstMergedAt: '2024-01-10T00:00:00.000Z',
      lastMergedAt: '2024-01-10T00:00:00.000Z',
    })
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: generateUUIDv1(),
      state: MergeActionState.ERROR,
      firstMergedAt: '2024-03-10T00:00:00.000Z',
      lastMergedAt: '2024-03-10T00:00:00.000Z',
    })

    const action = await findMergeBackup(qx, primaryId, MergeActionType.MEMBER, GITHUB_IDENTITY)

    expect(action?.secondaryId).toBe(mergedId)
  })

  test('falls back to a failed merge when none finished', async ({ qx }) => {
    const primaryId = generateUUIDv1()
    const failedId = generateUUIDv1()
    await insertMemberMergeAction(qx, {
      primaryId,
      secondaryId: failedId,
      state: MergeActionState.ERROR,
      firstMergedAt: '2024-01-10T00:00:00.000Z',
      lastMergedAt: '2024-01-10T00:00:00.000Z',
    })

    const action = await findMergeBackup(qx, primaryId, MergeActionType.MEMBER, GITHUB_IDENTITY)

    expect(action?.secondaryId).toBe(failedId)
  })
})
