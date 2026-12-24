import { beforeEach, describe, expect, it, vi } from 'vitest'

import { IMember, MemberIdentityType, PlatformType } from '@crowd/types'

import { enrichMemberWithLFAuth0 } from './enrichMemberWithLFAuth0'

const mocks = vi.hoisted(() => ({
  getEnrichmentLFAuth0: vi.fn(),
  getIdentitiesExistInOtherMembers: vi.fn(),
  updateMemberWithEnrichmentData: vi.fn(),
  syncMembersToOpensearch: vi.fn(),
  mergeMembers: vi.fn(),
}))

vi.mock('@temporalio/workflow', () => ({
  proxyActivities: () => mocks,
}))

const githubIdentity = {
  type: MemberIdentityType.USERNAME,
  platform: PlatformType.GITHUB,
  value: 'jdoe-example',
  verified: true,
}

const twitterIdentity = {
  type: MemberIdentityType.USERNAME,
  platform: PlatformType.TWITTER,
  value: 'jdoe_example',
  verified: false,
}

const lfidIdentity = {
  type: MemberIdentityType.USERNAME,
  platform: PlatformType.LFID,
  value: 'jdoe-lfid',
  verified: true,
  verifiedBy: 'lf-auth0',
}

const member = {
  id: 'member-1',
  attributes: {},
  identities: [githubIdentity],
} as unknown as IMember

const githubProfile = {
  provider: PlatformType.GITHUB,
  profileData: { nickname: githubIdentity.value, twitter_username: twitterIdentity.value },
}

describe('enrichMemberWithLFAuth0 workflow', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.getIdentitiesExistInOtherMembers.mockImplementation(
      async (_memberId: string, identities: (typeof twitterIdentity)[]) =>
        identities.map((i) => ({ ...i, verified: true, memberId: `owner-of-${i.value}` })),
    )
  })

  it('stores an unverified twitter handle without looking it up or merging its owner', async () => {
    mocks.getEnrichmentLFAuth0.mockResolvedValue({ identities: [githubProfile] })

    await enrichMemberWithLFAuth0(member)

    expect(mocks.mergeMembers).not.toHaveBeenCalled()
    expect(mocks.getIdentitiesExistInOtherMembers).not.toHaveBeenCalled()
    expect(mocks.updateMemberWithEnrichmentData).toHaveBeenCalledWith(
      member.id,
      [twitterIdentity],
      undefined,
    )
  })

  it('looks up and merges on verified identities only', async () => {
    mocks.getEnrichmentLFAuth0.mockResolvedValue({
      username: lfidIdentity.value,
      identities: [githubProfile],
    })

    await enrichMemberWithLFAuth0(member)

    expect(mocks.getIdentitiesExistInOtherMembers).toHaveBeenCalledExactlyOnceWith(member.id, [
      lfidIdentity,
    ])
    expect(mocks.mergeMembers).toHaveBeenCalledExactlyOnceWith(
      member.id,
      `owner-of-${lfidIdentity.value}`,
    )
    expect(mocks.updateMemberWithEnrichmentData).toHaveBeenCalledWith(
      member.id,
      [twitterIdentity],
      undefined,
    )
  })
})
