import { test as base, describe, expect } from 'vitest'

import { withQx } from '@crowd/test-kit/db'
import {
  createMemberIdentities,
  createMembers,
  withMemberDefaults,
  withMemberIdentityDefaults,
} from '@crowd/test-kit/factories'
import { MemberIdentityType, PlatformType } from '@crowd/types'

import { deleteManyMemberIdentities } from './identities'

const test = withQx(base)

describe('deleteManyMemberIdentities', () => {
  test('deletes only the listed identity when its value contains quotes', async ({ qx }) => {
    const [member] = await createMembers(qx, withMemberDefaults([{ displayName: 'Ada Lovelace' }]))
    const listed = {
      platform: "ada's; forge",
      value: `ada "o'lovelace"; -- example`,
      type: MemberIdentityType.USERNAME,
    }
    const [listedIdentity, otherIdentity] = await createMemberIdentities(
      qx,
      withMemberIdentityDefaults([
        { memberId: member.id, ...listed, verified: true },
        {
          memberId: member.id,
          platform: PlatformType.GITHUB,
          value: 'ada-example',
          type: MemberIdentityType.USERNAME,
          verified: true,
        },
      ]),
    )

    const count = await deleteManyMemberIdentities(qx, {
      memberId: member.id,
      identities: [listed],
    })

    const rows = await qx.select(
      `SELECT id, "deletedAt" FROM "memberIdentities" WHERE "memberId" = $(memberId)`,
      { memberId: member.id },
    )
    expect(count).toBe(1)
    expect(rows).toHaveLength(2)
    expect(rows.find((r) => r.id === listedIdentity.id).deletedAt).not.toBeNull()
    expect(rows.find((r) => r.id === otherIdentity.id).deletedAt).toBeNull()
  })
})
