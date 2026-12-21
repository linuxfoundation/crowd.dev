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
  START_DATE_C: new Date('2025-01-01T00:00:00.000Z'),
  END_DATE_C: new Date('2025-12-31T00:00:00.000Z'),
  CONTACT_C: '003contact000001',
  ACCOUNT_C: '001account000001',
  ASSET_C: '02iasset00000001',
  LAST_MODIFIED_DATE: '2025-06-01 09:30:00.000',
  EMAIL: 'jane.doe@acme.io',
  CONTACT_NAME: ' Jane Doe @ Acme ',
  CONTACT_TITLE: ' Chief Technology Officer ',
  CONTACT_IN_ROLE_ACCOUNT: true,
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
      timestamp: '2025-01-01T00:00:00.000Z',
      score: 1,
      attributes: {
        role: 'Technical Contact',
        status: 'Active',
        isPrimaryContact: true,
        isRenewal: false,
        startDate: '2025-01-01',
        endDate: '2025-12-31',
        membershipId: '02iasset00000001',
        projectId: 'a09project000001',
        organizationId: '001account000001',
      },
    })
    expect(transform({ IS_RENEWAL: true })[0].activity.attributes.isRenewal).toBe(true)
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
          expect.objectContaining({ value: 'acme.io', type: 'primary-domain', verified: true }),
          expect.objectContaining({
            value: 'acme.com',
            type: 'alternative-domain',
            verified: false,
          }),
          expect.objectContaining({
            value: 'acme.dev',
            type: 'alternative-domain',
            verified: false,
          }),
        ],
      },
    ])
  })

  it.each([
    [
      'an inactive role, dated by its term end',
      { STATUS_C: 'INACTIVE' },
      '2025-12-31T00:00:00.000Z',
    ],
    [
      'an inactive role that was edited later, with the same date',
      { STATUS_C: 'Inactive', LAST_MODIFIED_DATE: '2026-03-01 08:00:00.000' },
      '2025-12-31T00:00:00.000Z',
    ],
    [
      'a deleted role with a text end date',
      { ROLE_DELETED: true, END_DATE_C: '2025-05-31' },
      '2025-05-31T00:00:00.000Z',
    ],
    [
      'an inactive role that was deleted after its term end, with the same date',
      { STATUS_C: 'Inactive', ROLE_DELETED: true, LAST_MODIFIED_DATE: '2026-03-01 08:00:00.000' },
      '2025-12-31T00:00:00.000Z',
    ],
    [
      'a role deleted before its term end, dated by the deletion',
      { ROLE_DELETED: true, END_DATE_C: '2999-12-31' },
      '2025-06-01T09:30:00.000Z',
    ],
    [
      'a term that ends on its start day',
      { STATUS_C: 'Inactive', END_DATE_C: '2025-01-01' },
      '2025-01-01T00:00:00.000Z',
    ],
    [
      'a deleted role without an end date, dated by its last edit',
      { ROLE_DELETED: true, END_DATE_C: null },
      '2025-06-01T09:30:00.000Z',
    ],
  ])('emits added and removed without a title for %s', (_name, overrides, removedAt) => {
    const result = transform(overrides)

    expect(
      result.map(({ activity }) => [activity.type, activity.sourceId, activity.timestamp]),
    ).toEqual([
      ['added-to-key-contact-role', 'a1Mrole0000000001', '2025-01-01T00:00:00.000Z'],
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
    ['a shared mailbox email', { EMAIL: 'Accounts.Payable@acme.io' }],
    ['a department as contact name', { CONTACT_NAME: 'Accounts Payable Team @ Acme' }],
    ['a placeholder contact name', { CONTACT_NAME: '[Unknown] [Unknown]' }],
    ['a mailbox word beside other words in the name', { CONTACT_NAME: 'Acme Billing (EMEA)' }],
    ['a test email domain', { EMAIL: 'jane.doe@teststage.com' }],
    ['a reserved email domain', { EMAIL: 'jane.doe@student.invalid' }],
    ['a tagged Linux Foundation test address', { EMAIL: 'jane.doe+rv10@linuxfoundation.org' }],
    ['a department name split by odd whitespace', { CONTACT_NAME: 'Billing\t Department\u00a0' }],
    ['a shared mailbox email padded with whitespace', { EMAIL: '\t\u00a0billing@acme.io ' }],
    ['a missing role id', { ID: null }],
    ['a name that ends in a team word', { CONTACT_NAME: 'Acme China Team' }],
    ['a missing start date', { START_DATE_C: null }],
    ['a term that has not started', { START_DATE_C: '2999-01-01', END_DATE_C: '2999-12-31' }],
    [
      'a cancelled term that ends before it starts',
      { STATUS_C: 'Inactive', END_DATE_C: '2024-12-31' },
    ],
    ['a role deleted before its term started', { ROLE_DELETED: true, START_DATE_C: '2025-07-01' }],
    ['a missing project slug', { PROJECT_SLUG: null }],
  ])('skips a row with %s', (_name, overrides) => {
    expect(transform(overrides)).toBeNull()
  })

  it.each([
    ['without an end date', null, false],
    ['with an end date in the future', '2999-12-31'],
  ])('emits only the added activity for an inactive role %s', (_name, endDate) => {
    const result = transform({ STATUS_C: 'Inactive', END_DATE_C: endDate })

    expect(result.map(({ activity }) => activity.type)).toEqual(['added-to-key-contact-role'])
  })

  it.each([
    ['a title without letters', { CONTACT_TITLE: '12345' }],
    ['a salutation as title', { CONTACT_TITLE: 'Mr.' }],
    ['a placeholder title', { CONTACT_TITLE: 'TBD' }],
    ['a role name as title', { CONTACT_TITLE: 'LF Membership Billing Contact 2' }],
    ['a title that repeats the contact name', { CONTACT_TITLE: 'jane doe' }],
    ['a title that repeats the company', { CONTACT_TITLE: 'ACME' }],
    ['an email as title', { CONTACT_TITLE: 'jane.doe@acme.io' }],
  ])('keeps the organization but sets no title for %s', (_name, overrides) => {
    const [{ activity }] = transform(overrides)

    expect(activity.member.organizations).toEqual([
      expect.not.objectContaining({ title: expect.anything() }),
    ])
  })

  it.each([
    ['a contact of another company', { CONTACT_IN_ROLE_ACCOUNT: false }],
    ['a contact without a company', { CONTACT_IN_ROLE_ACCOUNT: null }],
    ['a contact marked as no longer employed', { CONTACT_TITLE: 'NLE as Director' }],
    ['a test account', { ACCOUNT_NAME: 'Test RV10 Org' }],
    ['a retired account', { ACCOUNT_NAME: 'Acme DO NOT USE' }],
    ['a placeholder website', { ORG_WEBSITE: 'joinNow_acme.io' }],
    ['a placeholder website with a query string', { ORG_WEBSITE: 'https://test.org?utm=acme' }],
    ['a reserved example domain', { ORG_WEBSITE: 'https://www.example.org/' }],
    ['a subdomain of a placeholder domain', { ORG_WEBSITE: 'portal.test.org' }],
    ['a generic account name', { ACCOUNT_NAME: 'Consultant' }],
    ['markup in the account name', { ACCOUNT_NAME: '<img src=x>' }],
    ['a free-mail website', { ORG_WEBSITE: 'https://www.gmail.com/' }],
    ['a hosted site as website', { ORG_WEBSITE: 'acme.wordpress.com' }],
    ['a profile page as website', { ORG_WEBSITE: 'linkedin.com/company/acme' }],
    ['a profile page on a subdomain', { ORG_WEBSITE: 'https://uk.linkedin.com/company/acme' }],
    ['a profile site with a query string', { ORG_WEBSITE: 'linkedin.com?trk=acme' }],
    ['a page on a bare hosting site', { ORG_WEBSITE: 'wordpress.com/acme' }],
    ['a Google Sites page', { ORG_WEBSITE: 'https://sites.google.com/view/acme' }],
    [
      'a bare shared subdomain that a word of the account name matches',
      { ACCOUNT_NAME: 'Acme Sites', ORG_WEBSITE: 'sites.google.com' },
    ],
    ['only a free-mail alias', { ORG_WEBSITE: null, ORG_DOMAIN_ALIASES: 'gmail.com' }],
    [
      'only aliases without a hostname',
      { ORG_WEBSITE: 'Acme Corp', ORG_DOMAIN_ALIASES: 'tbd, acme.com; acme.io' },
    ],
    [
      'a profile page on a site that a word of the account name matches',
      { ACCOUNT_NAME: 'Studio X', ORG_WEBSITE: 'https://x.com/studiox' },
    ],
  ])('emits the activity without an organization for %s', (_name, overrides) => {
    const result = transform(overrides)

    expect(result).toHaveLength(1)
    expect(result[0].activity.member.organizations).toBeUndefined()
  })

  it.each([
    ['a function word in a person name', { CONTACT_NAME: 'Jane Sales' }],
    ['a name that only looks like function words joined', { CONTACT_NAME: 'Nana Arna' }],
    ['a mailbox word inside the email', { EMAIL: 'jane.billing@acme.io' }],
    ['a mailbox word inside a longer name word', { CONTACT_NAME: 'Jane Billingsley' }],
    ['a team word inside a longer name word', { CONTACT_NAME: 'Jane Officer' }],
    ['a tagged address on another domain', { EMAIL: 'jane.doe+lf@acme.io' }],
    ['a company whose name starts with test', { ACCOUNT_NAME: 'Testlab' }],
  ])('keeps a contact with %s', (_name, overrides) => {
    expect(transform(overrides)).toHaveLength(1)
  })

  it('uses the email as username without an LF username and sends no organization without a domain', () => {
    const [{ activity }] = transform({
      LF_USERNAME: null,
      ORG_WEBSITE: null,
      ORG_DOMAIN_ALIASES: null,
    })

    expect(activity.member.identities.map((i) => [i.platform, i.type, i.value])).toEqual([
      [PlatformType.KEY_CONTACTS, MemberIdentityType.EMAIL, 'jane.doe@acme.io'],
      [PlatformType.KEY_CONTACTS, MemberIdentityType.USERNAME, 'jane.doe@acme.io'],
    ])
    expect(activity.member.organizations).toBeUndefined()
  })

  it('keeps a company known only by alias domains, but not an individual without account', () => {
    const aliasOnly = { ORG_WEBSITE: null, ORG_DOMAIN_ALIASES: 'acme.com' }
    const [{ activity }] = transform(aliasOnly)
    const [{ activity: invalidWebsite }] = transform({ ...aliasOnly, ORG_WEBSITE: 'Acme Corp' })
    const [{ activity: individual }] = transform({
      ...aliasOnly,
      ACCOUNT_NAME: 'Individual - No Account',
    })

    expect(activity.member.organizations).toEqual([
      expect.objectContaining({
        displayName: 'Acme',
        identities: [
          expect.objectContaining({
            value: 'acme.com',
            type: 'alternative-domain',
            verified: true,
          }),
        ],
      }),
    ])
    expect(invalidWebsite.member.organizations).toEqual(activity.member.organizations)
    expect(individual.member.organizations).toBeUndefined()
    expect(
      transform({ ACCOUNT_NAME: 'LinkedIn Corporation', ORG_WEBSITE: 'linkedin.com' })[0].activity
        .member.organizations,
    ).toEqual([expect.objectContaining({ displayName: 'LinkedIn Corporation' })])
  })
})
