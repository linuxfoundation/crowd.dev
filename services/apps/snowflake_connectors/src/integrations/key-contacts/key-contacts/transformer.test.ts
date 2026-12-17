import { describe, expect, it, vi } from 'vitest'

import { MemberIdentityType, PlatformType } from '@crowd/types'

import { KeyContactsKeyContactsTransformer } from './transformer'

vi.mock('@crowd/integrations', () => ({
  KeyContactsActivityType: {
    ADDED_TO_KEY_CONTACT_ROLE: 'added-to-key-contact-role',
    REMOVED_FROM_KEY_CONTACT_ROLE: 'removed-from-key-contact-role',
  },
  KEY_CONTACTS_GRID: {
    'added-to-key-contact-role': { score: 1 },
    'removed-from-key-contact-role': { score: 1 },
  },
}))

const transformer = new KeyContactsKeyContactsTransformer()

const baseRow = {
  ID: 'a1Mrole0000000001',
  ROLE_DELETED: false,
  ROLE_C: 'Technical Contact',
  STATUS_C: 'Active',
  PRIMARY_CONTACT_C: true,
  START_DATE_C: new Date('2026-01-01T00:00:00.000Z'),
  END_DATE_C: new Date('2026-12-31T00:00:00.000Z'),
  CONTACT_C: '003contact000001',
  ACCOUNT_C: '001account000001',
  ASSET_C: '02iasset00000001',
  CREATED_DATE: '2026-01-05 10:00:00.000',
  LAST_MODIFIED_DATE: '2026-06-01 09:30:00.000',
  FIVETRAN_SYNCED: '2026-06-02 00:00:00.000',
  EMAIL: 'jane.doe@acme.io',
  CONTACT_NAME: 'Jane Doe',
  CONTACT_TITLE: ' Chief Technology Officer ',
  PROJECT_ID: 'a09project000001',
  PROJECT_NAME: 'Example Foundation',
  PROJECT_SLUG: 'example-foundation',
  LF_USERNAME: 'janedoe',
  ACCOUNT_NAME: 'Acme',
  ORG_WEBSITE: 'acme.io',
  ORG_DOMAIN_ALIASES: 'acme.com, acme.dev',
}

const transform = (overrides: Record<string, unknown> = {}) =>
  transformer.safeTransformRow({ ...baseRow, ...overrides })

describe('KeyContactsKeyContactsTransformer', () => {
  it('emits one added activity for a live role, keyed by the Salesforce role id', () => {
    const result = transform()

    expect(result).toHaveLength(1)
    const [{ activity, segment }] = result
    expect(segment).toEqual({ slug: 'example-foundation', sourceId: 'a09project000001' })
    expect(activity).toMatchObject({
      type: 'added-to-key-contact-role',
      platform: PlatformType.KEY_CONTACTS,
      sourceId: 'a1Mrole0000000001',
      timestamp: '2026-01-05T10:00:00.000Z',
      score: 1,
      attributes: {
        role: 'Technical Contact',
        status: 'Active',
        isPrimaryContact: true,
        startDate: '2026-01-01',
        endDate: '2026-12-31',
        membershipId: '02iasset00000001',
        projectId: 'a09project000001',
        organizationId: '001account000001',
      },
    })
    expect(activity.member.displayName).toBe('Jane Doe')
    expect(activity.member.identities).toEqual([
      expect.objectContaining({
        platform: PlatformType.KEY_CONTACTS,
        type: MemberIdentityType.EMAIL,
        value: 'jane.doe@acme.io',
        verified: true,
        sourceId: '003contact000001',
      }),
      expect.objectContaining({
        platform: PlatformType.LFID,
        type: MemberIdentityType.USERNAME,
        value: 'janedoe',
      }),
      expect.objectContaining({
        platform: PlatformType.KEY_CONTACTS,
        type: MemberIdentityType.USERNAME,
        value: 'janedoe',
      }),
    ])
    expect(activity.member.organizations).toEqual([
      {
        displayName: 'Acme',
        source: 'key-contacts',
        title: 'Chief Technology Officer',
        identities: [
          expect.objectContaining({ value: 'acme.io', type: 'primary-domain' }),
          expect.objectContaining({ value: 'acme.com', type: 'alternative-domain' }),
          expect.objectContaining({ value: 'acme.dev', type: 'alternative-domain' }),
        ],
      },
    ])
  })

  it.each([
    [
      'an inactive role, dated by its last edit',
      { STATUS_C: 'INACTIVE' },
      '2026-06-01T09:30:00.000Z',
    ],
    ['a deleted role, dated by its sync time', { ROLE_DELETED: true }, '2026-06-02T00:00:00.000Z'],
  ])('emits added and removed without a title for %s', (_name, overrides, removedAt) => {
    const result = transform(overrides)

    expect(
      result.map(({ activity }) => [activity.type, activity.sourceId, activity.timestamp]),
    ).toEqual([
      ['added-to-key-contact-role', 'a1Mrole0000000001', '2026-01-05T10:00:00.000Z'],
      ['removed-from-key-contact-role', 'a1Mrole0000000001', removedAt],
    ])
    for (const { activity } of result) {
      expect(activity.member.organizations).toEqual([
        expect.not.objectContaining({ title: expect.anything() }),
      ])
    }
  })

  it.each([
    ['a placeholder email', { EMAIL: 'n/a' }],
    ['a missing contact name', { CONTACT_NAME: ' ' }],
    ['a missing role id', { ID: null }],
    ['a missing created date', { CREATED_DATE: null }],
    ['a missing project slug', { PROJECT_SLUG: null }],
    ['a deleted role without a sync time', { ROLE_DELETED: true, FIVETRAN_SYNCED: null }],
  ])('skips a row with %s', (_name, overrides) => {
    expect(transform(overrides)).toBeNull()
  })

  it('falls back to the email as username and drops a title without letters', () => {
    const [{ activity }] = transform({
      LF_USERNAME: null,
      CONTACT_TITLE: '12345',
      ORG_WEBSITE: null,
      ORG_DOMAIN_ALIASES: null,
    })

    expect(activity.member.identities.map((i) => [i.platform, i.type, i.value])).toEqual([
      [PlatformType.KEY_CONTACTS, MemberIdentityType.EMAIL, 'jane.doe@acme.io'],
      [PlatformType.KEY_CONTACTS, MemberIdentityType.USERNAME, 'jane.doe@acme.io'],
    ])
    expect(activity.member.organizations).toBeUndefined()
  })
})
