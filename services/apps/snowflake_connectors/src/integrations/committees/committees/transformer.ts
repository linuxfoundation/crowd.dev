import { COMMITTEES_GRID, CommitteesActivityType } from '@crowd/integrations'
import { getServiceChildLogger } from '@crowd/logging'
import {
  IActivityData,
  IMemberIdentity,
  IOrganizationIdentity,
  MemberIdentityType,
  OrganizationIdentityType,
  OrganizationSource,
  PlatformType,
} from '@crowd/types'

import { cleanPersonalEmail } from '../../../core/personalEmail'
import {
  TransformedActivity,
  TransformerBase,
  cleanIdentityValue,
} from '../../../core/transformerBase'

const log = getServiceChildLogger('committeesCommitteesTransformer')

const MAX_TITLE_LENGTH = 255
const TITLE_LETTER_RE = /\p{L}/u
const LINKEDIN_PROFILE_URL_RE = /^(?:.*[/.\s])?linkedin\.com\/(?:in\/)+([^/?#\s]+)/i
const LINKEDIN_HANDLE_RE = /^[\p{L}\p{N}%-]{3,}$/u
const LINKEDIN_GENERATED_SUFFIX_RE = /-[0-9a-f]{5,}$/i
const MIN_NAME_PART_LENGTH = 3

interface ILinkedinHandleOwner {
  firstName: string | null
  lastName: string | null
  fullName: string | null
  email: string
  lfUsername: string | null
}

const foldForComparison = (value: string | null): string =>
  (value ?? '').normalize('NFKD').replace(/\p{M}/gu, '').toLowerCase()

const comparableText = (value: string | null): string =>
  foldForComparison(value)
    .replace(/[^\p{L}\p{N}]/gu, '')
    .replace(/\p{Nd}+$/u, '')

const nameParts = (value: string | null): string[] =>
  foldForComparison(value)
    .split(/[^\p{L}\p{N}]+/u)
    .filter((part) => part.length >= MIN_NAME_PART_LENGTH)

export function linkedinHandleNamesOwner(handle: string, owner: ILinkedinHandleOwner): boolean {
  const comparableHandle = comparableText(handle.replace(LINKEDIN_GENERATED_SUFFIX_RE, ''))
  if (!comparableHandle) {
    return false
  }

  const parts = [owner.firstName, owner.lastName, owner.fullName].flatMap(nameParts)
  if (parts.some((part) => comparableHandle.includes(part))) {
    return true
  }

  const firstName = comparableText(owner.firstName)
  const lastName = comparableText(owner.lastName)
  if (
    firstName &&
    lastName &&
    (comparableHandle.includes(firstName + lastName) ||
      comparableHandle.includes(lastName + firstName))
  ) {
    return true
  }

  return [owner.email.split('@')[0], owner.lfUsername]
    .map(comparableText)
    .some(
      (account) =>
        account.length >= MIN_NAME_PART_LENGTH &&
        comparableHandle.length >= MIN_NAME_PART_LENGTH &&
        (comparableHandle.includes(account) || account.includes(comparableHandle)),
    )
}

export class CommitteesCommitteesTransformer extends TransformerBase {
  readonly platform = PlatformType.COMMITTEES

  transformRow(row: Record<string, unknown>): TransformedActivity | null {
    const email = cleanPersonalEmail(row.CONTACTEMAIL__C)
    if (!email) {
      log.warn(
        { sfid: row.SFID, committeeId: row.COMMITTEE_ID, rawEmail: row.CONTACTEMAIL__C },
        'Skipping row: missing email',
      )
      return null
    }

    const committeeId = (row.COMMITTEE_ID as string).trim()
    const fivetranDeleted = row.FIVETRAN_DELETED as boolean
    const lfUsername = cleanIdentityValue(row.LF_USERNAME)
    const suFullName = (row.SU_FULL_NAME as string | null)?.trim() || null
    const suFirstName = (row.SU_FIRST_NAME as string | null)?.trim() || null
    const suLastName = (row.SU_LAST_NAME as string | null)?.trim() || null

    const displayName =
      suFullName ||
      (suFirstName && suLastName ? `${suFirstName} ${suLastName}` : suFirstName || suLastName) ||
      email.split('@')[0]

    const type = fivetranDeleted
      ? CommitteesActivityType.REMOVED_FROM_COMMITTEE
      : CommitteesActivityType.ADDED_TO_COMMITTEE

    const sourceId = cleanIdentityValue(row.PRIMARY_SOURCE_USER_ID) ?? undefined
    const identities = this.buildMemberIdentities({
      email,
      platformUsername: null,
      sourceId,
      lfUsername,
    })
    const linkedinIdentity = this.buildLinkedinIdentity(row, {
      firstName: suFirstName,
      lastName: suLastName,
      fullName: suFullName,
      email,
      lfUsername,
    })
    if (linkedinIdentity) {
      identities.push(linkedinIdentity)
    }

    const activityTimestamp =
      type === CommitteesActivityType.ADDED_TO_COMMITTEE
        ? (row.CREATEDDATE as string | null) || null
        : (row.FIVETRAN_SYNCED as string | null) || null

    const committeeName = (row.COMMITTEE_NAME as string | null) || null

    const activity: IActivityData = {
      type,
      platform: PlatformType.COMMITTEES,
      timestamp: activityTimestamp,
      score: COMMITTEES_GRID[type].score,
      sourceId: `${committeeId}-${row.SFID}`,
      sourceParentId: null,
      channel: committeeName,
      member: {
        displayName,
        identities,
        organizations: this.withTitle(this.buildOrganizations(row), row),
      },
      attributes: {
        committeeId: (row.COLLABORATION_NAME__C as string | null) || null,
        committeeName,
        role: (row.ROLE__C as string | null) || null,
        projectId: (row.PROJECT_ID as string | null) || null,
        projectName: (row.PROJECT_NAME as string | null) || null,
        organizationId: (row.ACCOUNT__C as string | null) || null,
        organizationName: (row.ACCOUNT_NAME as string | null) || null,
      },
    }

    const segmentSlug = (row.PROJECT_SLUG as string | null)?.trim() || null
    const segmentSourceId = (row.PROJECT_ID as string | null)?.trim() || null

    if (!segmentSlug || !segmentSourceId) {
      log.warn(
        { sfid: row.SFID, committeeId, segmentSlug, segmentSourceId },
        'Skipping row: missing segment slug or sourceId',
      )
      return null
    }

    return { activity, segment: { slug: segmentSlug, sourceId: segmentSourceId } }
  }

  private buildLinkedinIdentity(
    row: Record<string, unknown>,
    owner: ILinkedinHandleOwner,
  ): IMemberIdentity | null {
    const raw = cleanIdentityValue(row.LINKEDIN_ID)
    if (!raw) {
      return null
    }

    const urlPath = raw.split(/[?#]/)[0]
    const handle = cleanIdentityValue(urlPath.match(LINKEDIN_PROFILE_URL_RE)?.[1])
    if (!handle || !LINKEDIN_HANDLE_RE.test(handle)) {
      log.warn({ sfid: row.SFID }, 'Skipping LinkedIn value: not a profile URL')
      return null
    }

    // The shared-handle count in the source query compares handles as written, so a
    // percent-encoded handle could pass it next to its decoded spelling
    if (handle.includes('%')) {
      log.warn({ sfid: row.SFID }, 'Skipping LinkedIn value: percent-encoded handle')
      return null
    }

    // The source query checked its own reading of the handle, so the two readings must agree
    if (handle.toLowerCase() !== row.LINKEDIN_HANDLE) {
      log.warn({ sfid: row.SFID }, 'Skipping LinkedIn value: handle differs from the checked one')
      return null
    }

    const sharedInLfProfiles = Number(row.LINKEDIN_NAME_COUNT) > 1
    const verifiedOnOtherMember = row.LINKEDIN_VERIFIED_ON_OTHER_MEMBER === true
    const namesOwner = linkedinHandleNamesOwner(handle, owner)
    if (!sharedInLfProfiles && !verifiedOnOtherMember && namesOwner) {
      return this.linkedinIdentity(handle, true)
    }

    // The data sink writes the verified flag of the payload onto a handle the matched member
    // already holds, and it can match the member the query took for another one
    if (verifiedOnOtherMember || row.LINKEDIN_VERIFIED_ON_THIS_MEMBER === true) {
      log.warn({ sfid: row.SFID }, 'Skipping LinkedIn value: already verified on a CDP member')
      return null
    }

    log.warn(
      { sfid: row.SFID, sharedInLfProfiles, namesOwner },
      'LinkedIn handle is not proven to belong to this person: storing it unverified',
    )
    return this.linkedinIdentity(handle, false)
  }

  private linkedinIdentity(handle: string, verified: boolean): IMemberIdentity {
    return {
      platform: PlatformType.LINKEDIN,
      value: handle,
      type: MemberIdentityType.USERNAME,
      verified,
      ...(verified && { verifiedBy: this.platform }),
    }
  }

  private buildTitle(row: Record<string, unknown>): string | null {
    // A removed seat must not change the stored title: its own title is not exported
    if (row.FIVETRAN_DELETED === true) {
      return null
    }
    const title = [row.SEAT_TITLE, row.CONTACT_TITLE, row.PROFILE_TITLE]
      .map((value) => cleanIdentityValue(value))
      .find((value) => value && TITLE_LETTER_RE.test(value))
    if (!title) {
      return null
    }
    if (title.length > MAX_TITLE_LENGTH) {
      log.warn({ sfid: row.SFID, length: title.length }, 'Skipping title: too long to store')
      return null
    }
    return title
  }

  private withTitle(
    organizations: IActivityData['member']['organizations'],
    row: Record<string, unknown>,
  ): IActivityData['member']['organizations'] {
    const title = this.buildTitle(row)
    if (!organizations || !title) {
      return organizations
    }
    return organizations.map((organization) => ({ ...organization, title }))
  }

  private buildOrganizations(
    row: Record<string, unknown>,
  ): IActivityData['member']['organizations'] {
    const website = (row.ORG_WEBSITE as string | null)?.trim() || null
    const domainAliases = (row.ORG_DOMAIN_ALIASES as string | null)?.trim() || null

    if (!website && !domainAliases) {
      return undefined
    }

    const displayName = (row.ACCOUNT_NAME as string | null)?.trim() || website

    if (this.isIndividualNoAccount(displayName)) {
      return [
        {
          displayName,
          source: OrganizationSource.COMMITTEES,
          identities: [
            {
              platform: PlatformType.COMMITTEES,
              value: website,
              type: OrganizationIdentityType.PRIMARY_DOMAIN,
              verified: true,
            },
          ],
        },
      ]
    }

    const identities: IOrganizationIdentity[] = []

    if (website) {
      identities.push({
        platform: PlatformType.COMMITTEES,
        value: website,
        type: OrganizationIdentityType.PRIMARY_DOMAIN,
        verified: true,
      })
    }

    if (domainAliases) {
      for (const alias of domainAliases.split(',')) {
        const trimmed = alias.trim()
        if (trimmed) {
          identities.push({
            platform: PlatformType.COMMITTEES,
            value: trimmed,
            type: OrganizationIdentityType.ALTERNATIVE_DOMAIN,
            verified: true,
          })
        }
      }
    }

    return [
      {
        displayName,
        source: OrganizationSource.COMMITTEES,
        identities,
      },
    ]
  }
}
