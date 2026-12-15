import { describe, expect, it } from 'vitest'

import { IMemberOrganization } from '@crowd/types'

import {
  isTitleExcludedFromAffiliation,
  memberOrganizationToRetitle,
  titleRejectionReason,
  uniqueOrganizationsKeepingTitle,
} from './organizationLinking'

const row = (overrides: Partial<IMemberOrganization> = {}): IMemberOrganization => ({
  id: 'member-organization-1',
  memberId: 'member-1',
  organizationId: 'organization-1',
  dateStart: null,
  dateEnd: null,
  source: 'committees',
  title: 'Engineer',
  verified: false,
  ...overrides,
})

const incoming = { id: 'organization-1', source: 'committees', title: 'Director' }

describe('memberOrganizationToRetitle', () => {
  it.each([
    ['has another title', row()],
    ['has no title', row({ title: null })],
  ])('picks the row of the same source that %s', (_name, existing) => {
    expect(
      memberOrganizationToRetitle([row({ source: 'enrichment-crustdata' }), existing], incoming),
    ).toBe(existing)
  })

  it.each([
    ['comes from another source', row({ source: 'enrichment-crustdata' }), incoming],
    ['is verified', row({ verified: true }), incoming],
    ['is deleted', row({ deletedAt: '2026-10-20T00:00:00.000Z' }), incoming],
    ['already has the title', row({ title: 'Director' }), incoming],
    ['gets no title', row(), { id: 'organization-1', source: 'committees' }],
  ])('leaves a row that %s', (_name, existing, payload) => {
    expect(memberOrganizationToRetitle([existing], payload)).toBeUndefined()
  })
})

describe('isTitleExcludedFromAffiliation', () => {
  it.each(['Governing Board Member', 'Investor Relations Lead', 'Technical MENTOR'])(
    'excludes %j',
    (title) => {
      expect(isTitleExcludedFromAffiliation(title)).toBe(true)
    },
  )

  it.each(['Chief Technology Officer', 'Chair of the Board', undefined])('keeps %j', (title) => {
    expect(isTitleExcludedFromAffiliation(title)).toBe(false)
  })
})

describe('titleRejectionReason', () => {
  it.each([
    [
      'Governing Board Member',
      'Not storing a title that would exclude the organization from affiliation',
    ],
    ['x'.repeat(256), 'Not storing a title that does not fit the column'],
    ['x'.repeat(255), undefined],
    [undefined, undefined],
  ])('for %j', (title, reason) => {
    expect(titleRejectionReason(title)).toBe(reason)
  })
})

describe('uniqueOrganizationsKeepingTitle', () => {
  const untitled = { id: 'organization-1', source: 'committees' }
  const engineer = { ...untitled, title: 'Engineer' }
  const director = { ...untitled, title: 'Director' }
  const otherSource = { id: 'organization-1', source: 'email-domain' }
  const otherOrganization = { id: 'organization-2', source: 'committees' }

  it.each([
    ['the newest title of the same source', [untitled, engineer, director, untitled], [director]],
    ['the first entry when another source has the title', [otherSource, director], [otherSource]],
    ['one entry per organization', [untitled, otherOrganization], [untitled, otherOrganization]],
  ])('keeps %s', (_name, organizations, expected) => {
    expect(uniqueOrganizationsKeepingTitle(organizations)).toEqual(expected)
  })
})
