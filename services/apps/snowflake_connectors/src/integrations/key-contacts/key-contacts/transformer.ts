import { cleanURL, isDomainExcluded, normalizeHostname, registrableDomain } from '@crowd/common'
import { KEY_CONTACTS_GRID, KeyContactsActivityType } from '@crowd/integrations'
import { getServiceChildLogger } from '@crowd/logging'
import {
  IActivityData,
  IOrganizationIdentity,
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
import { isSharedContact } from './sharedContact'

const log = getServiceChildLogger('keyContactsKeyContactsTransformer')

const INACTIVE_STATUS = 'inactive'
const MAX_TITLE_LENGTH = 255
const TITLE_LETTER_RE = /\p{L}/u
const TIMEZONE_SUFFIX_RE = /(Z|[+-]\d{2}:?\d{2})$/i
const DATE_ONLY_RE = /^\d{4}-\d{2}-\d{2}$/
const NAME_COMPANY_SUFFIX_RE = /\s+@.*$/
const PLACEHOLDER_TITLE_RE =
  /^(mr|mrs|ms|miss|mme|mx|sir|dr|prof|herr|frau|sr|sra|tbd|tba|non|none|n\/a|na|nil|null|unknown|test|other|yes|ok|self|me|my|the|其他|未知|a+|x+)\.?$/i
const ROLE_AS_TITLE_RE = /\bcontact(\s*\d+)?$/i
const NO_LONGER_EMPLOYED_TITLE_RE = /^n\.?l\.?e\b/i
const TEST_ACCOUNT_NAME_RE = /^(test|test account|test .* org|tester)$|\bdo not use\b/i
const NOT_A_COMPANY_NAME_RE = /^(consultant|foundation|individual\b.*)$|[<>]/i
const BARE_HOST_RE = /^\s*(https?:\/\/)?[^/?#\s]+\/?\s*$/i
const SHARED_SITE_HOSTS = [
  'bizapedia.com',
  'blogspot.com',
  'facebook.com',
  'github.com',
  'github.io',
  'instagram.com',
  'linkedin.com',
  'netlify.app',
  'sites.google.com',
  'square.site',
  'twitter.com',
  'vercel.app',
  'weebly.com',
  'wixsite.com',
  'wordpress.com',
  'x.com',
  'youtube.com',
]
const PLACEHOLDER_WEBSITE_RE =
  /^(joinnow_.*|none\.io|na\.com|domain\.com|test\.org|abcdef\.com|examle\.com|(.*\.)?example\.(com|org|net))$/i

function toDate(raw: unknown): Date | null {
  const date =
    raw instanceof Date
      ? raw
      : typeof raw === 'string' && raw.trim()
        ? new Date(
            TIMEZONE_SUFFIX_RE.test(raw.trim()) || DATE_ONLY_RE.test(raw.trim())
              ? raw.trim()
              : `${raw.trim()}Z`,
          )
        : null
  return date && !isNaN(date.getTime()) ? date : null
}

function toIsoTimestamp(raw: unknown): string | null {
  return toDate(raw)?.toISOString() ?? null
}

function toIsoDate(raw: unknown): string | null {
  return toDate(raw)?.toISOString().slice(0, 10) ?? null
}

export class KeyContactsKeyContactsTransformer extends TransformerBase {
  readonly platform = PlatformType.KEY_CONTACTS

  transformRow(row: Record<string, unknown>): TransformedActivity[] | null {
    const segmentSlug = cleanIdentityValue(row.PROJECT_SLUG)
    const segmentSourceId = cleanIdentityValue(row.PROJECT_ID)
    if (!segmentSlug || !segmentSourceId) {
      log.warn({ segmentSlug }, 'Skipping row: missing segment slug or sourceId')
      return null
    }

    const roleId = cleanIdentityValue(row.ID)
    const email = cleanPersonalEmail(row.EMAIL)
    const displayName = cleanIdentityValue(
      cleanIdentityValue(row.CONTACT_NAME)?.replace(NAME_COMPANY_SUFFIX_RE, ''),
    )
    const addedAt = toIsoTimestamp(row.START_DATE_C)
    if (!roleId || !email || !displayName || !addedAt) {
      log.warn(
        {
          segmentSlug,
          hasRoleId: !!roleId,
          hasEmail: !!email,
          hasName: !!displayName,
          hasStartDate: !!addedAt,
        },
        'Skipping row: missing role id, email, contact name or start date',
      )
      return null
    }

    if (isSharedContact(String(row.EMAIL), String(row.CONTACT_NAME))) {
      log.warn({ segmentSlug }, 'Skipping row: shared mailbox or test contact')
      return null
    }

    const deleted = row.ROLE_DELETED === true
    const inactive = cleanIdentityValue(row.STATUS_C)?.toLowerCase() === INACTIVE_STATUS
    const removed = deleted || inactive
    const removedAt = removed ? this.buildRemovedAt(row, deleted) : null
    const now = new Date().toISOString()

    if (addedAt > now || (removedAt && removedAt < addedAt.slice(0, 10))) {
      log.warn({ segmentSlug, removed }, 'Skipping row: the term has not started or never ran')
      return null
    }

    const worksAtRoleCompany =
      row.CONTACT_IN_ROLE_ACCOUNT === true &&
      !NO_LONGER_EMPLOYED_TITLE_RE.test(cleanIdentityValue(row.CONTACT_TITLE) ?? '')

    const member: IActivityData['member'] = {
      displayName,
      identities: this.buildMemberIdentities({
        email,
        sourceId: cleanIdentityValue(row.CONTACT_C) ?? undefined,
        platformUsername: null,
        lfUsername: cleanIdentityValue(row.LF_USERNAME),
      }),
      organizations: worksAtRoleCompany
        ? this.withTitle(
            this.buildOrganizations(row),
            removed ? null : this.buildTitle(row, displayName),
          )
        : undefined,
    }

    const attributes = {
      role: cleanIdentityValue(row.ROLE_C),
      status: cleanIdentityValue(row.STATUS_C),
      isPrimaryContact: row.PRIMARY_CONTACT_C === true,
      isRenewal: row.IS_RENEWAL === true,
      startDate: toIsoDate(row.START_DATE_C),
      endDate: toIsoDate(row.END_DATE_C),
      membershipId: cleanIdentityValue(row.ASSET_C),
      projectId: segmentSourceId,
      projectName: cleanIdentityValue(row.PROJECT_NAME),
      organizationId: cleanIdentityValue(row.ACCOUNT_C),
      organizationName: cleanIdentityValue(row.ACCOUNT_NAME),
    }

    const buildActivity = (type: KeyContactsActivityType, timestamp: string): IActivityData => ({
      type,
      platform: PlatformType.KEY_CONTACTS,
      timestamp,
      score: KEY_CONTACTS_GRID[type].score,
      sourceId: roleId,
      sourceParentId: null,
      member,
      attributes,
    })

    const segment = { slug: segmentSlug, sourceId: segmentSourceId }
    const activities: TransformedActivity[] = [
      {
        activity: buildActivity(KeyContactsActivityType.ADDED_TO_KEY_CONTACT_ROLE, addedAt),
        segment,
      },
    ]

    if (removed) {
      if (removedAt && removedAt <= now) {
        activities.push({
          activity: buildActivity(KeyContactsActivityType.REMOVED_FROM_KEY_CONTACT_ROLE, removedAt),
          segment,
        })
      }
      if (!removedAt || removedAt > now) {
        log.warn(
          { segmentSlug, deleted },
          'Removed role without a past, stable removal date: emitting the added activity only',
        )
      }
    }

    return activities
  }

  // The sink matches an activity by timestamp. A deleted row no longer changes, so its last edit is
  // the deletion; the earlier of that and the term end keeps a removal stored before the deletion
  private buildRemovedAt(row: Record<string, unknown>, deleted: boolean): string | null {
    const termEnd = toIsoTimestamp(row.END_DATE_C)
    const deletedAt = deleted ? toIsoTimestamp(row.LAST_MODIFIED_DATE) : null
    if (termEnd && deletedAt) {
      return deletedAt < termEnd ? deletedAt : termEnd
    }
    return termEnd ?? deletedAt
  }

  // Checks the hostname the data sink stores, so a subdomain or a query string cannot pass. A site
  // that hosts pages of many companies is a company website only for the company it is named after
  private isCompanyWebsite(website: string, accountName: string | null): boolean {
    if (PLACEHOLDER_WEBSITE_RE.test(cleanURL(website))) {
      return false
    }
    const host = normalizeHostname(website, false)
    if (!host) {
      return true
    }
    const domain = registrableDomain(host) ?? host
    if (
      PLACEHOLDER_WEBSITE_RE.test(host) ||
      PLACEHOLDER_WEBSITE_RE.test(domain) ||
      isDomainExcluded(host) ||
      isDomainExcluded(domain)
    ) {
      return false
    }
    const sharedSite = SHARED_SITE_HOSTS.find((site) => host === site || host.endsWith(`.${site}`))
    return (
      !sharedSite ||
      (BARE_HOST_RE.test(website) &&
        host === sharedSite &&
        host === domain &&
        (accountName ?? '')
          .toLowerCase()
          .split(/[^\p{L}\p{N}]+/u)
          .includes(sharedSite.split('.')[0]))
    )
  }

  private buildTitle(row: Record<string, unknown>, displayName: string): string | null {
    const title = cleanIdentityValue(row.CONTACT_TITLE)
    if (
      !title ||
      !TITLE_LETTER_RE.test(title) ||
      this.isPlaceholderTitle(title, row, displayName)
    ) {
      return null
    }
    if (title.length > MAX_TITLE_LENGTH) {
      log.warn({ length: title.length }, 'Skipping title: too long to store')
      return null
    }
    return title
  }

  private isPlaceholderTitle(
    title: string,
    row: Record<string, unknown>,
    displayName: string,
  ): boolean {
    const lowered = title.toLowerCase()
    return (
      PLACEHOLDER_TITLE_RE.test(title) ||
      ROLE_AS_TITLE_RE.test(title) ||
      title.includes('@') ||
      lowered === displayName.toLowerCase() ||
      lowered === cleanIdentityValue(row.CONTACT_NAME)?.toLowerCase() ||
      lowered === cleanIdentityValue(row.ACCOUNT_NAME)?.toLowerCase()
    )
  }

  private withTitle(
    organizations: IActivityData['member']['organizations'],
    title: string | null,
  ): IActivityData['member']['organizations'] {
    if (!organizations || !title) {
      return organizations
    }
    return organizations.map((organization) => ({ ...organization, title }))
  }

  private buildOrganizations(
    row: Record<string, unknown>,
  ): IActivityData['member']['organizations'] {
    const website = cleanIdentityValue(row.ORG_WEBSITE)
    const domainAliases = cleanIdentityValue(row.ORG_DOMAIN_ALIASES)

    const accountName = cleanIdentityValue(row.ACCOUNT_NAME)

    if (
      (!website && !domainAliases) ||
      (accountName &&
        (TEST_ACCOUNT_NAME_RE.test(accountName) || NOT_A_COMPANY_NAME_RE.test(accountName))) ||
      (website && !this.isCompanyWebsite(website, accountName))
    ) {
      return undefined
    }

    const displayName = accountName ?? website
    const validWebsite = website && normalizeHostname(website, false) ? website : null

    const identities: IOrganizationIdentity[] = []

    if (validWebsite) {
      identities.push({
        platform: PlatformType.KEY_CONTACTS,
        value: validWebsite,
        type: OrganizationIdentityType.PRIMARY_DOMAIN,
        verified: true,
      })
    }

    if (domainAliases) {
      for (const alias of domainAliases.split(',')) {
        const trimmed = alias.trim()
        if (
          trimmed &&
          normalizeHostname(trimmed, false) &&
          this.isCompanyWebsite(trimmed, accountName)
        ) {
          identities.push({
            platform: PlatformType.KEY_CONTACTS,
            value: trimmed,
            type: OrganizationIdentityType.ALTERNATIVE_DOMAIN,
            verified: !validWebsite,
          })
        }
      }
    }

    if (identities.length === 0) {
      return undefined
    }

    return [
      {
        displayName,
        source: OrganizationSource.KEY_CONTACTS,
        identities,
      },
    ]
  }
}
