import {
  IAttributes,
  IMemberContribution,
  IMemberIdentity,
  IMemberOriginalData,
  IMemberReach,
  IOrganizationIdentity,
  MemberAttributeName,
  MemberEnrichmentSource,
  NewMemberIdentity,
  OrganizationSource,
  PlatformType,
} from '@crowd/types'

import { IMemberEnrichmentDataClearbit } from './sources/clearbit/types'
import { IMemberEnrichmentDataCrustdata } from './sources/crustdata/types'
import { IMemberEnrichmentDataProgAILinkedinScraper } from './sources/progai-linkedin-scraper/types'
import { IMemberEnrichmentDataProgAI } from './sources/progai/types'
import { IMemberEnrichmentDataSerp } from './sources/serp/types'

/* eslint-disable @typescript-eslint/no-explicit-any */

export interface IEnrichmentSourceInput {
  memberId: string
  github?: IMemberIdentity
  linkedin: IMemberIdentity[]
  emails: IMemberIdentity[]
  website?: string
  location?: string
  displayName?: string
  activityCount?: number
  isGovernanceContact?: boolean
}

export type IMemberEnrichmentData =
  | IMemberEnrichmentDataProgAI
  | IMemberEnrichmentDataClearbit
  | IMemberEnrichmentDataSerp
  | IMemberEnrichmentDataProgAILinkedinScraper[]
  | IMemberEnrichmentDataCrustdata
  | IMemberEnrichmentDataCrustdata[]

export interface IEnrichmentService {
  source: MemberEnrichmentSource

  // cache rows with older updatedAt than this will be considered obsolete and will be re-enriched
  // not required when neverReenrich is true
  cacheObsoleteAfterSeconds?: number

  // when true, members are enriched only once and cached data is never refreshed
  neverReenrich?: boolean

  // max concurrent requests that can be made to the source
  maxConcurrentRequests: number

  // can the source enrich using this input
  isEnrichableBySource(input: IEnrichmentSourceInput): Promise<boolean>

  // does the source have credits to enrich members, if returned false the source will be skipped
  // response will be saved to redis for 60 seconds and will be used for subsequent calls
  hasRemainingCredits(): Promise<boolean>

  // SQL condition on a single member that matches when this source can be called for them.
  // Join on "membersGlobalActivityCount"."memberId", not members.id, to keep the selection query fast.
  enrichableBySql: string

  // only enrich members with activity more than this number
  enrichMembersWithActivityMoreThan?: number

  // should either return the data or null if it's a miss
  getData(input: IEnrichmentSourceInput): Promise<IMemberEnrichmentData | null>
  normalize(
    data: IMemberEnrichmentData,
  ): IMemberEnrichmentDataNormalized | IMemberEnrichmentDataNormalized[]
}

export type IMemberEnrichmentMetadataNormalized = IMemberEnrichmentLinkedinScraperMetadata

export interface IMemberEnrichmentDataNormalized {
  identities?: Omit<NewMemberIdentity, 'memberId'>[]
  contributions?: IMemberContribution[]
  attributes?: IAttributes
  reach?: IMemberReach
  memberOrganizations?: IMemberEnrichmentDataNormalizedOrganization[]
  displayName?: string
  metadata?: IMemberEnrichmentMetadataNormalized
}

export interface IMemberEnrichmentDataNormalizedOrganization {
  id?: string
  organizationId?: string
  name: string
  identities?: IOrganizationIdentity[]
  title?: string
  organizationDescription?: string
  startDate?: string | null
  endDate?: string | null
  source: OrganizationSource
}

export interface IMemberEnrichmentLinkedinScraperMetadata {
  repeatedTimesInDifferentSources: number
  isFromVerifiedSource: boolean
}

export interface IMemberEnrichmentSocialData {
  platform: PlatformType
  handle: string
}

export type IMemberEnrichmentAttributeSettings = {
  [key in MemberAttributeName]?: {
    fields: string[]
    transform?: (data: unknown) => unknown
  }
}

export interface ITriggerMembersEnrichmentArgs {
  enrichGovernanceContacts?: boolean
}

export interface IProcessMemberSourcesArgs {
  memberId: string
  activityCount: number
  sources: MemberEnrichmentSource[]
  isGovernanceContact?: boolean
}

export interface ISquashedMemberSources {
  existingMemberData: IMemberOriginalData
  payload: IMemberEnrichmentDataNormalized
  hasContributions: boolean
  isHighConfidenceSourceSelectedForWorkExperiences: boolean
}

type MemberIdentityConsumableBase = Omit<
  IMemberIdentity,
  'id' | 'memberId' | 'createdAt' | 'updatedAt' | 'deletedAt'
>

export type ConsumableIdentity = MemberIdentityConsumableBase & {
  repeatedTimesInDifferentSources: number
  isFromVerifiedSource: boolean
}
