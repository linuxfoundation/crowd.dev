import { describe, expect, it, vi } from 'vitest'

import { MemberIdentityType, PlatformType } from '@crowd/types'

import { CommitteesCommitteesTransformer, linkedinHandleNamesOwner } from './transformer'

vi.mock('@crowd/integrations', () => ({
  CommitteesActivityType: {
    ADDED_TO_COMMITTEE: 'added-to-committee',
    REMOVED_FROM_COMMITTEE: 'removed-from-committee',
  },
  COMMITTEES_GRID: {
    'added-to-committee': { score: 1 },
    'removed-from-committee': { score: 1 },
  },
}))

const transformer = new CommitteesCommitteesTransformer()

const baseRow = {
  SFID: 'a0Bseat000000001',
  FIVETRAN_DELETED: false,
  CONTACTEMAIL__C: 'jane.doe@acme.io',
  COLLABORATION_NAME__C: 'a0Ccommittee0001',
  ACCOUNT__C: '001account000001',
  ROLE__C: 'Chair',
  SEAT_TITLE: ' Chief Technology Officer ',
  CREATEDDATE: '2026-10-20 16:30:00.000',
  FIVETRAN_SYNCED: '2026-10-21 00:00:00.000',
  COMMITTEE_ID: 'a0Ccommittee0001',
  COMMITTEE_NAME: 'Governing Board',
  PROJECT_ID: 'a09project000001',
  PROJECT_NAME: 'Example Foundation',
  PROJECT_SLUG: 'example-foundation',
  LF_USERNAME: 'janedoe',
  PRIMARY_SOURCE_USER_ID: '003contact000001',
  SU_FIRST_NAME: 'Jane',
  SU_LAST_NAME: 'Doe',
  SU_FULL_NAME: 'Jane Doe',
  ACCOUNT_NAME: 'Acme',
  ORG_WEBSITE: 'acme.io',
  ORG_DOMAIN_ALIASES: null,
  CONTACT_TITLE: 'VP Engineering',
  PROFILE_TITLE: 'Engineer',
  LINKEDIN_ID: 'https://www.linkedin.com/in/jane-doe-1a2b3c/?locale=en_US',
  LINKEDIN_HANDLE: 'jane-doe-1a2b3c',
  LINKEDIN_NAME_COUNT: 1,
  LINKEDIN_VERIFIED_ON_OTHER_MEMBER: false,
  LINKEDIN_VERIFIED_ON_THIS_MEMBER: false,
}

const transform = (overrides: Record<string, unknown> = {}) => {
  const result = transformer.safeTransformRow({ ...baseRow, ...overrides })
  expect(result).toHaveLength(1)
  return result[0].activity.member
}

const linkedinIdentities = (member: ReturnType<typeof transform>) =>
  member.identities.filter((i) => i.platform === PlatformType.LINKEDIN)

describe('CommitteesCommitteesTransformer', () => {
  it('puts the seat title on the committees organization and the LinkedIn handle on the member', () => {
    const member = transform()

    expect(member.organizations).toEqual([
      expect.objectContaining({
        displayName: 'Acme',
        source: 'committees',
        title: 'Chief Technology Officer',
      }),
    ])
    expect(linkedinIdentities(member)).toEqual([
      {
        platform: PlatformType.LINKEDIN,
        value: 'jane-doe-1a2b3c',
        type: MemberIdentityType.USERNAME,
        verified: true,
        verifiedBy: PlatformType.COMMITTEES,
      },
    ])
  })

  it.each([
    ['the contact title when the seat has none', { SEAT_TITLE: '  ' }, 'VP Engineering'],
    [
      'the profile job title when seat and contact have none',
      { SEAT_TITLE: null, CONTACT_TITLE: ' ' },
      'Engineer',
    ],
    [
      'no title when no source has one',
      { SEAT_TITLE: null, CONTACT_TITLE: null, PROFILE_TITLE: null },
      undefined,
    ],
    ['no title when it does not fit the column', { SEAT_TITLE: 'x'.repeat(256) }, undefined],
    ['no title when the seat is removed', { FIVETRAN_DELETED: true }, undefined],
    [
      'the contact title when the seat title is a placeholder',
      { SEAT_TITLE: ' - ' },
      'VP Engineering',
    ],
    [
      'the profile job title when the others have no letters',
      { SEAT_TITLE: 'N/A', CONTACT_TITLE: '...' },
      'Engineer',
    ],
    [
      'no title when every source is a placeholder',
      { SEAT_TITLE: '-', CONTACT_TITLE: 'none', PROFILE_TITLE: '123' },
      undefined,
    ],
  ])('uses %s', (_name, overrides, title) => {
    expect(transform(overrides).organizations[0].title).toBe(title)
  })

  it.each([
    'https://www.linkedin.com/in/in/jane-doe',
    'https://www.linkedin.com/in/https://www.linkedin.com/in/jane-doe/',
    'linkedin.com/in/www.linkedin.com/in/jane-doe',
    'Profile: uk.linkedin.com/in/jane-doe?trk=x',
    'https://www.linkedin.com/in/jane-doe/?trk=https://www.linkedin.com/in/john-roe',
    'https://www.linkedin.com/in/jane-doe#https://www.linkedin.com/in/john-roe',
  ])('reads the handle from %j', (value) => {
    expect(
      linkedinIdentities(transform({ LINKEDIN_ID: value, LINKEDIN_HANDLE: 'jane-doe' }))[0].value,
    ).toBe('jane-doe')
  })

  it('stores a handle held by LF users with different names unverified', () => {
    expect(linkedinIdentities(transform({ LINKEDIN_NAME_COUNT: 2 }))).toEqual([
      {
        platform: PlatformType.LINKEDIN,
        value: 'jane-doe-1a2b3c',
        type: MemberIdentityType.USERNAME,
        verified: false,
      },
    ])
  })

  it('stores a handle that does not name the person unverified', () => {
    expect(
      linkedinIdentities(
        transform({
          LINKEDIN_ID: 'https://linkedin.com/in/rocketfan',
          LINKEDIN_HANDLE: 'rocketfan',
        }),
      ),
    ).toEqual([
      {
        platform: PlatformType.LINKEDIN,
        value: 'rocketfan',
        type: MemberIdentityType.USERNAME,
        verified: false,
      },
    ])
  })

  it.each([
    ['another CDP member holds it verified', { LINKEDIN_VERIFIED_ON_OTHER_MEMBER: true }],
    [
      'it is shared and another CDP member holds it verified',
      { LINKEDIN_NAME_COUNT: 2, LINKEDIN_VERIFIED_ON_OTHER_MEMBER: true },
    ],
    [
      'it is shared and the member holds it verified',
      { LINKEDIN_NAME_COUNT: 2, LINKEDIN_VERIFIED_ON_THIS_MEMBER: true },
    ],
    [
      'it does not name the person and the member holds it verified',
      {
        LINKEDIN_ID: 'https://linkedin.com/in/rocketfan',
        LINKEDIN_HANDLE: 'rocketfan',
        LINKEDIN_VERIFIED_ON_THIS_MEMBER: true,
      },
    ],
  ])('adds no LinkedIn identity when %s', (_case, overrides) => {
    expect(linkedinIdentities(transform(overrides))).toEqual([])
  })

  it('adds no LinkedIn identity when the source query checked another handle', () => {
    expect(
      linkedinIdentities(
        transform({
          LINKEDIN_ID: 'https://www.linkedin.com/in/jane-doe\rhttps://www.linkedin.com/in/other',
          LINKEDIN_HANDLE: 'other',
        }),
      ),
    ).toEqual([])
  })

  it('keeps the handle verified when the member itself already holds it', () => {
    expect(
      linkedinIdentities(transform({ LINKEDIN_VERIFIED_ON_THIS_MEMBER: true }))[0].verified,
    ).toBe(true)
  })

  it.each([
    ['https://www.linkedin.com/company/acme', null],
    ['https://acme.io/team/jane', null],
    ['https://notlinkedin.com/in/jane-doe', null],
    ['https://acme.io/?next=linkedin.com/in/jane-doe', null],
    ['https://acme.io/?next=https://www.linkedin.com/in/jane-doe', null],
    ['https://www.linkedin.com/in/linkedin.com/jane', 'linkedin.com'],
    ['https://www.linkedin.com/in/na', 'na'],
    ['https://www.linkedin.com/in/None', 'none'],
    ['https://www.linkedin.com/in/undefined/', 'undefined'],
    ['linkedin.com/in/jos%C3%A9-garcia/', 'jos%c3%a9-garcia'],
    ['jane-doe', null],
    ['N/A', null],
    [null, null],
  ])('adds no LinkedIn identity for %j', (value, checkedHandle) => {
    expect(
      linkedinIdentities(
        transform({ LINKEDIN_ID: value, LINKEDIN_HANDLE: checkedHandle, LINKEDIN_NAME_COUNT: 1 }),
      ),
    ).toEqual([])
  })
})

describe('linkedinHandleNamesOwner', () => {
  const owner = {
    firstName: 'José',
    lastName: 'García',
    fullName: 'José García',
    email: 'jgm@acme.io',
    lfUsername: 'pepe-dev',
  }

  it.each([
    ['the last name without accents', 'jgarcia'],
    ['a name part before the suffix LinkedIn adds', 'jose-3b4a5c6d'],
    ['the full name in the other order', 'garciajose'],
    ['the email name', 'jgm'],
    ['the LF username with digits added', 'pepedev42'],
  ])('accepts a handle with %s', (_case, handle) => {
    expect(linkedinHandleNamesOwner(handle, owner)).toBe(true)
  })

  it.each([
    ['an unrelated word', 'rocketfan'],
    ['digits only', '12345678'],
    ['another name before a generated suffix', 'john-roe-1a2b3c4d'],
  ])('rejects a handle with %s', (_case, handle) => {
    expect(linkedinHandleNamesOwner(handle, owner)).toBe(false)
  })

  it('accepts two short name parts only when they appear together', () => {
    const shortNamed = { ...owner, firstName: 'Li', lastName: 'Wu', fullName: 'Li Wu' }

    expect(linkedinHandleNamesOwner('liwu-88', shortNamed)).toBe(true)
    expect(linkedinHandleNamesOwner('oliver-wu', shortNamed)).toBe(false)
  })
})
