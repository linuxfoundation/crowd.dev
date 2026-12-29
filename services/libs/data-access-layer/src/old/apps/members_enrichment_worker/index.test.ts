import { test as base, describe, expect } from 'vitest'

import { generateUUIDv1 } from '@crowd/common'
import { DbStore } from '@crowd/database'
import { getServiceLogger } from '@crowd/logging'
import { withQx } from '@crowd/test-kit/db'
import {
  createMemberIdentities,
  createMembers,
  withMemberDefaults,
  withMemberIdentityDefaults,
} from '@crowd/test-kit/factories'
import { MemberIdentityType, PlatformType } from '@crowd/types'

import { getIdentitiesExistInOtherMembers } from './index'

const test = withQx(base)
const log = getServiceLogger()

describe('getIdentitiesExistInOtherMembers', () => {
  test('matches identity values exactly, ignoring case', async ({ qx, _db }) => {
    const [member] = await createMembers(qx, withMemberDefaults([{ displayName: 'John Example' }]))
    const platform = PlatformType.TWITTER
    const { USERNAME, EMAIL } = MemberIdentityType
    await createMemberIdentities(
      qx,
      withMemberIdentityDefaults([
        { memberId: member.id, platform, type: USERNAME, value: 'john', verified: true },
        { memberId: member.id, platform, type: EMAIL, value: 'john@example.com', verified: true },
      ]),
    )

    const store = new DbStore(log, _db)
    const findValues = async (type: MemberIdentityType, value: string) => {
      const found = await getIdentitiesExistInOtherMembers(store, generateUUIDv1(), [
        { platform, type, value, verified: true },
      ])
      return found.map((identity) => identity.value)
    }

    expect.soft(await findValues(USERNAME, 'j_hn')).toEqual([])
    expect.soft(await findValues(USERNAME, '____')).toEqual([])
    expect.soft(await findValues(USERNAME, 'John')).toEqual(['john'])
    expect.soft(await findValues(EMAIL, 'j_hn@example.com')).toEqual([])
    expect.soft(await findValues(EMAIL, '%')).toEqual([])
    expect.soft(await findValues(EMAIL, 'John@Example.com')).toEqual(['john@example.com'])
  })
})
