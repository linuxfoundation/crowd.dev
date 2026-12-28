import vader from 'crowd-sentiment'
import isEqual from 'lodash.isequal'
import mergeWith from 'lodash.mergewith'

import {
  ApplicationError,
  UnrepeatableError,
  distinctBy,
  escapeNullByte,
  generateUUIDv1,
  isDomainExcluded,
  isValidEmail,
  mapWithConcurrency,
  normalizeMemberIdentities,
  normalizeMemberIdentityValue,
  omitUrlValues,
  parseGitHubNoreplyEmail,
  single,
  singleOrDefault,
  trimUtf8ToMaxByteLength,
} from '@crowd/common'
import {
  CommonMemberService,
  IAffiliationRequest,
  SearchSyncWorkerEmitter,
  getEarliestMemberJoinedAt,
} from '@crowd/common_services'
import {
  IFindOrCreateOrganizationResult,
  createOrUpdateRelations,
  findActivityRelationsByDedupKeys,
  findIdentitiesForMembers,
  findMembersByIdentities,
  findMembersByVerifiedEmails,
  findMembersByVerifiedUsernames,
  findSegmentsForRepos,
  insertActivities,
} from '@crowd/data-access-layer'
import { IDbActivityRelation } from '@crowd/data-access-layer/src/activityRelations/types'
import { DbStore, arePrimitivesDbEqual } from '@crowd/data-access-layer/src/database'
import { getMemberAttributeSettings } from '@crowd/data-access-layer/src/members/attributeSettings'
import { IDbMemberAttributeSetting } from '@crowd/data-access-layer/src/members/types'
import {
  IActivityRelationCreateOrUpdateData,
  IDbActivity,
  IDbActivityCreateData,
  IDbActivityUpdateData,
} from '@crowd/data-access-layer/src/old/apps/data_sink_worker/repo/activity.data'
import { IDbMember } from '@crowd/data-access-layer/src/old/apps/data_sink_worker/repo/member.data'
import MemberRepository from '@crowd/data-access-layer/src/old/apps/data_sink_worker/repo/member.repo'
import RequestedForErasureMemberIdentitiesRepository from '@crowd/data-access-layer/src/old/apps/data_sink_worker/repo/requestedForErasureMemberIdentities.repo'
import SettingsRepository, {
  isReservedActivityTypeKey,
} from '@crowd/data-access-layer/src/old/apps/data_sink_worker/repo/settings.repo'
import { QueryExecutor, dbStoreQx } from '@crowd/data-access-layer/src/queryExecutor'
import { DEFAULT_ACTIVITY_TYPE_SETTINGS, GithubActivityType } from '@crowd/integrations'
import { Logger, LoggerBase, logExecutionTimeV2 } from '@crowd/logging'
import { IQueue } from '@crowd/queue'
import { RedisClient } from '@crowd/redis'
import { Client as TemporalClient } from '@crowd/temporal'
import {
  IActivityData,
  IMemberData,
  IMemberIdentity,
  ISentimentAnalysisResult,
  MemberAttributeName,
  MemberIdentityType,
  PlatformType,
} from '@crowd/types'

import { IActivityUpdateData, ISentimentActivityInput } from './activity.data'
import { ActivityTimestampsByEmailDomain, IMemberUpdateData } from './member.data'
import MemberService, { mergeIfAllowed } from './member.service'
import MemberAttributeService, { isEmptyAttributeValue } from './memberAttribute.service'
import { applyNewestOrgPayloads, registerOrgPayloadActivities } from './organizationLinking'
import { IProcessActivityResult } from './types'

/* eslint-disable @typescript-eslint/no-explicit-any */

// How many groups of linked members a batch updates at once; matches the worker's DB pool size
const MEMBER_UPDATE_CONCURRENCY = Number(process.env.MEMBER_UPDATE_CONCURRENCY || 5)

function toLineCount(value: unknown): number | undefined {
  if (typeof value === 'number') {
    return Number.isInteger(value) ? value : undefined
  }

  if (typeof value === 'string') {
    const parsed = parseInt(value, 10)
    return isNaN(parsed) ? undefined : parsed
  }

  return undefined
}

// The GitHub connector sends 0/0 when the counts are unavailable, so 0/0 counts as no line counts.
function lineCountsFromAttributes(attributes: Record<string, unknown> | undefined): {
  insertions?: number
  deletions?: number
} {
  const insertions = toLineCount(attributes?.insertions ?? attributes?.additions)
  const deletions = toLineCount(attributes?.deletions)

  if (!insertions && !deletions) {
    return {}
  }

  return { insertions, deletions }
}

function isSameActor(payload: IActivityProcessData): boolean {
  return (
    !!payload.dbMember &&
    !!payload.dbObjectMember &&
    payload.activity.username === payload.activity.objectMemberUsername
  )
}

type MemberRole = 'member' | 'objectMember'

interface ITimedMemberUpdate {
  member: IMemberData
  timestamp: string
}

interface IPayloadMemberUpdate extends ITimedMemberUpdate {
  payload: IActivityProcessData
  role: MemberRole
  dbMember: IDbMember
}

interface IMemberUpdateGroup {
  dbMember: IDbMember
  updates: IPayloadMemberUpdate[]
}

interface IMemberUpdateFailure {
  err: Error
  metadata?: Record<string, unknown>
}

interface IMemberUpdateResults {
  memberIds: Record<MemberRole, Map<IActivityProcessData, string>>
  failures: Record<MemberRole, Map<IActivityProcessData, IMemberUpdateFailure>>
  membersAfterUpdates: Map<string, IDbMember>
}

function timestampMs(timestamp: string): number {
  const ms = new Date(timestamp).getTime()
  return Number.isNaN(ms) ? 0 : ms
}

function updateRunKey(payload: IActivityProcessData): string {
  return `${payload.segmentId}:${payload.integrationId}:${payload.platform}`
}

function groupUpdatesByMember(payloads: IActivityProcessData[]): Map<string, IMemberUpdateGroup> {
  const updatesByMember = new Map<string, IMemberUpdateGroup>()
  const addUpdate = (
    payload: IActivityProcessData,
    role: MemberRole,
    dbMember: IDbMember,
    member: IMemberData,
  ) => {
    const entry = updatesByMember.get(dbMember.id) ?? { dbMember, updates: [] }
    entry.updates.push({ payload, role, dbMember, member, timestamp: payload.activity.timestamp })
    updatesByMember.set(dbMember.id, entry)
  }

  for (const payload of payloads) {
    if (payload.dbMember) {
      addUpdate(payload, 'member', payload.dbMember, payload.activity.member)
    }

    if (payload.dbObjectMember && !isSameActor(payload)) {
      addUpdate(payload, 'objectMember', payload.dbObjectMember, payload.activity.objectMember)
    }
  }

  return updatesByMember
}

function identityKey(identity: IMemberIdentity): string {
  return `${identity.platform}:${identity.type}:${normalizeMemberIdentityValue(identity.value)}`.toLowerCase()
}

// Members whose updates in this batch depend on each other: they send an identity another one sends,
// or a verified one another owns. Their activities have to be applied in timestamp order.
function linkedMembers(
  updatesByMember: Map<string, IMemberUpdateGroup>,
  dbMemberIdentities: Map<string, IMemberIdentity[]>,
  identityOwners: Map<string, string>,
): string[][] {
  const parent = new Map<string, string>()
  const root = (memberId: string): string => {
    let id = memberId
    while (parent.get(id) !== id) {
      id = parent.get(id)
    }
    return id
  }

  const memberByIdentity = new Map<string, string>()
  const link = (identity: IMemberIdentity, memberId: string) => {
    if (!identity.value) {
      return
    }
    const key = identityKey(identity)
    const other = memberByIdentity.get(key)
    if (other === undefined) {
      memberByIdentity.set(key, memberId)
    } else {
      parent.set(root(other), root(memberId))
    }
  }

  for (const memberId of updatesByMember.keys()) {
    parent.set(memberId, memberId)
  }
  for (const memberId of updatesByMember.keys()) {
    for (const identity of dbMemberIdentities.get(memberId) ?? []) {
      if (identity.verified) {
        link(identity, memberId)
      }
    }
  }
  for (const [memberId, { updates }] of updatesByMember) {
    for (const { member } of updates) {
      for (const identity of member.identities ?? []) {
        link(identity, memberId)

        const owner =
          identity.verified && identity.value && identityOwners.get(identityKey(identity))
        if (owner && owner !== memberId) {
          if (!parent.has(owner)) {
            parent.set(owner, owner)
          }
          parent.set(root(owner), root(memberId))
        }
      }
    }
  }

  const groups = new Map<string, string[]>()
  for (const memberId of updatesByMember.keys()) {
    const group = groups.get(root(memberId)) ?? []
    group.push(memberId)
    groups.set(root(memberId), group)
  }
  return Array.from(groups.values())
}

// Members that send a verified identity owned by another member, or sent by another member of
// the batch, can be merged by their update.
function membersThatCanMerge(
  updatesByMember: Map<string, IMemberUpdateGroup>,
  identityOwners: Map<string, string>,
): Set<string> {
  const sendersByIdentity = new Map<string, Set<string>>()
  for (const [memberId, { updates }] of updatesByMember) {
    for (const identity of updates.flatMap((u) => u.member.identities ?? [])) {
      if (identity.verified && identity.value) {
        const key = identityKey(identity)
        sendersByIdentity.set(key, (sendersByIdentity.get(key) ?? new Set<string>()).add(memberId))
      }
    }
  }

  const memberIds = new Set<string>()
  for (const [key, senders] of sendersByIdentity) {
    const owner = identityOwners.get(key)
    for (const memberId of senders) {
      if (senders.size > 1 || (owner && owner !== memberId)) {
        memberIds.add(memberId)
      }
    }
  }
  return memberIds
}

function oldestFirstUpdateRuns(updates: IPayloadMemberUpdate[]): IPayloadMemberUpdate[][] {
  const runs: IPayloadMemberUpdate[][] = []
  const sorted = [...updates].sort((a, b) => timestampMs(a.timestamp) - timestampMs(b.timestamp))
  for (const update of sorted) {
    const run = runs[runs.length - 1]
    if (
      run &&
      run[0].dbMember.id === update.dbMember.id &&
      updateRunKey(run[0].payload) === updateRunKey(update.payload)
    ) {
      run.push(update)
    } else {
      runs.push([update])
    }
  }
  return runs
}

function followRedirects(redirects: Map<string, string>, memberId: string): string {
  const seen = new Set<string>()
  let id = memberId
  while (redirects.has(id) && !seen.has(id)) {
    seen.add(id)
    id = redirects.get(id)
  }
  return id
}

// Takes attributes in validateAttributes' { [platform]: value } form, as mergeData checks them
function hasGithubBotFlag(attributes: Record<string, unknown> | undefined): boolean {
  const isBot = attributes?.[MemberAttributeName.IS_BOT]
  return (
    !!isBot &&
    typeof isBot === 'object' &&
    !!(isBot as Record<string, unknown>)[PlatformType.GITHUB]
  )
}

function combineMemberUpdates(
  updatesOldestFirst: ITimedMemberUpdate[],
  dbMember: IDbMember,
  platform: PlatformType,
): IMemberUpdateData {
  // mergeData drops a bot-flagged activity's attributes after validating them. A combined update
  // must do it per activity (each is validated before combining); a single one is left to mergeData.
  const dropBotFlagged =
    updatesOldestFirst.length > 1 &&
    !hasGithubBotFlag(dbMember.attributes as Record<string, unknown>)

  const joinedAt = updatesOldestFirst
    .map((u) => (u.member.joinedAt ? new Date(u.member.joinedAt) : new Date(u.timestamp)))
    .reduce(getEarliestMemberJoinedAt)

  // Like validateAttributes, per activity: drop empty values and wrap plain ones as
  // { [platform]: value }, so a newer empty or plain value never replaces an older value.
  const asPlatformValues = (attributes: Record<string, unknown>) =>
    Object.fromEntries(
      Object.entries(attributes)
        .filter(([, value]) => !isEmptyAttributeValue(value))
        .map(([name, value]): [string, unknown] => {
          if (typeof value !== 'object') {
            return [name, { [platform]: value }]
          }
          if (Array.isArray(value)) {
            return [name, value]
          }
          const byPlatform = Object.entries(value).filter(([, v]) => !isEmptyAttributeValue(v))
          return [name, byPlatform.length > 0 ? Object.fromEntries(byPlatform) : undefined]
        })
        .filter(([, value]) => value !== undefined),
    )

  // update() drops URL locations after merging; dropping them per activity keeps an older valid one
  const withoutUrlLocation = (attributes: Record<string, unknown>) => {
    const location = attributes[MemberAttributeName.LOCATION]
    if (location === undefined || location === null) {
      return attributes
    }
    return { ...attributes, [MemberAttributeName.LOCATION]: omitUrlValues(location) }
  }

  const attributes = updatesOldestFirst
    .filter((u) => u.member.attributes)
    .map((u) => asPlatformValues(u.member.attributes))
    .filter((attributes) => !(dropBotFlagged && hasGithubBotFlag(attributes)))
    .map(withoutUrlLocation)
  const reach = updatesOldestFirst.filter((u) => u.member.reach).map((u) => u.member.reach)
  const organizations = updatesOldestFirst.flatMap((u) => u.member.organizations ?? [])

  return {
    attributes: attributes.length > 0 ? mergeWith({}, ...attributes) : undefined,
    joinedAt,
    identities: updatesOldestFirst.flatMap((u) => u.member.identities ?? []),
    organizations: organizations.length > 0 ? organizations : undefined,
    reach: reach.length > 0 ? Object.assign({}, ...reach) : undefined,
  }
}

function emailDomainTimestamps(updates: ITimedMemberUpdate[]): ActivityTimestampsByEmailDomain {
  const timestamps: ActivityTimestampsByEmailDomain = new Map()
  for (const { member, timestamp } of updates) {
    for (const identity of member.identities ?? []) {
      if (identity.verified && identity.type === MemberIdentityType.EMAIL && identity.value) {
        // update() drops invalid emails, so they must not add dates to a domain either
        const email = normalizeMemberIdentityValue(identity.value)
        const domain = isValidEmail(email) ? email.split('@')[1] : undefined
        if (domain) {
          const domainTimestamps = timestamps.get(domain) ?? []
          domainTimestamps.push(timestamp)
          timestamps.set(domain, domainTimestamps)
        }
      }
    }
  }
  return timestamps
}

export default class ActivityService extends LoggerBase {
  private readonly settingsRepo: SettingsRepository
  private readonly memberRepo: MemberRepository
  private readonly commonMemberService: CommonMemberService
  private readonly requestedForErasureMemberIdentitiesRepo: RequestedForErasureMemberIdentitiesRepository

  private readonly pgQx: QueryExecutor

  constructor(
    private readonly pgStore: DbStore,
    private readonly searchSyncWorkerEmitter: SearchSyncWorkerEmitter,
    private readonly redisClient: RedisClient,
    private readonly temporal: TemporalClient,
    private readonly client: IQueue,
    parentLog: Logger,
  ) {
    super(parentLog)

    this.settingsRepo = new SettingsRepository(this.pgStore, this.log)
    this.memberRepo = new MemberRepository(this.pgStore, this.log)
    this.requestedForErasureMemberIdentitiesRepo =
      new RequestedForErasureMemberIdentitiesRepository(this.pgStore, this.log)

    this.pgQx = dbStoreQx(this.pgStore)

    this.commonMemberService = new CommonMemberService(this.pgQx, temporal, this.log)
  }

  public async prepareForUpsert(
    resultId: string,
    segmentId: string,
    timestamp: Date,
    activity: IActivityUpdateData,
    memberInfo: { isBot: boolean; isTeamMember: boolean },
    existingActivityId?: string,
  ): Promise<IActivityPrepareForUpsertResult> {
    // Use the existing activity ID if found, otherwise generate a new one.
    // when existing activityId is passed, tinybird will handle the deduplication
    const id = existingActivityId || generateUUIDv1()

    const sentimentPromise = this.getActivitySentiment({
      body: activity.body,
      title: activity.title,
      type: activity.type,
      platform: activity.platform,
    })

    const payload: IDbActivityCreateData = {
      id,
      timestamp: timestamp.toISOString(),
      platform: activity.platform,
      type: activity.type,
      score: activity.score,
      sourceId: activity.sourceId,
      sourceParentId: activity.sourceParentId,
      memberId: activity.memberId,
      attributes: activity.attributes,
      sentiment: await sentimentPromise,
      title: activity.title,
      body: escapeNullByte(activity.body),
      channel: activity.channel,
      url: activity.url,
      username: activity.username,
      objectMemberId: activity.objectMemberId,
      objectMemberUsername: activity.objectMemberUsername,
      segmentId,
      // if the member is bot, we don't want to affiliate the activity with an organization
      organizationId: memberInfo.isBot ? null : activity.organizationId,
      isBotActivity: memberInfo.isBot,
      isTeamMemberActivity: memberInfo.isTeamMember,
    }

    return {
      resultId,
      activityId: id,
      typeToCreate: activity.type,
      channelToCreate: activity.channel,
      payload,
    }
  }

  private async mergeActivityData(
    data: IActivityUpdateData,
    original: IDbActivity,
  ): Promise<IDbActivityUpdateData> {
    let calcSentiment = false

    let body: string | undefined
    if (!arePrimitivesDbEqual(original.body, data.body)) {
      body = data.body
      calcSentiment = true
    }

    let title: string | undefined
    if (!arePrimitivesDbEqual(original.title, data.title)) {
      title = data.title
      calcSentiment = true
    }

    let sentiment: Promise<ISentimentAnalysisResult | undefined>
    if (calcSentiment) {
      sentiment = this.getActivitySentiment({
        body: body,
        title: title,
        type: original.type,
        platform: original.platform,
      })
    } else {
      sentiment = Promise.resolve(undefined)
    }

    let type: string | undefined
    if (!arePrimitivesDbEqual(original.type, data.type)) {
      type = data.type
    }

    let score: number | undefined
    if (!arePrimitivesDbEqual(original.score, data.score)) {
      score = data.score
    }

    let sourceId: string | undefined
    if (!arePrimitivesDbEqual(original.sourceId, data.sourceId)) {
      sourceId = data.sourceId
    }

    let sourceParentId: string | undefined
    if (!arePrimitivesDbEqual(original.sourceParentId, data.sourceParentId)) {
      sourceParentId = data.sourceParentId
    }

    let memberId: string | undefined
    if (!arePrimitivesDbEqual(original.memberId, data.memberId)) {
      memberId = data.memberId
    }

    let username: string | undefined
    if (!arePrimitivesDbEqual(original.username, data.username)) {
      username = data.username
    }

    let objectMemberId: string | undefined
    if (!arePrimitivesDbEqual(original.objectMemberId, data.objectMemberId)) {
      objectMemberId = data.objectMemberId
    }

    let objectMemberUsername: string | undefined
    if (!arePrimitivesDbEqual(original.objectMemberUsername, data.objectMemberUsername)) {
      objectMemberUsername = data.objectMemberUsername
    }

    let attributes: Record<string, unknown> | undefined
    if (data.attributes && Object.keys(data.attributes).length > 0) {
      const temp = mergeWith({}, original.attributes, data.attributes)

      if (!isEqual(temp, original.attributes)) {
        attributes = temp
      }
    }

    let channel: string | undefined
    if (!arePrimitivesDbEqual(original.channel, data.channel)) {
      channel = data.channel
    }

    let url: string | undefined
    if (!arePrimitivesDbEqual(original.url, data.url)) {
      url = data.url
    }

    let organizationId: string | undefined
    if (!arePrimitivesDbEqual(original.organizationId, data.organizationId)) {
      organizationId = data.organizationId
    }

    let platform: PlatformType | undefined
    if (!arePrimitivesDbEqual(original.platform, data.platform)) {
      platform = data.platform
    }

    return {
      type,
      score,
      sourceId,
      sourceParentId,
      memberId,
      username,
      objectMemberId,
      objectMemberUsername,
      sentiment: await sentiment,
      attributes,
      body,
      title,
      channel,
      url,
      organizationId,
      platform,
    }
  }

  private prepareMemberData(
    data: { resultId: string; activity: IActivityData; platform: PlatformType }[],
  ): Map<string, { success: boolean; err?: Error }> {
    const results = new Map<string, { success: boolean; err?: Error }>()

    for (const { resultId, activity, platform } of data) {
      // Guard against results whose data.data is missing or not an activity object.
      // Without the !activity check, accessing activity.username throws a TypeError that
      // propagates out of prepareMemberData and crashes the entire batch, marking all other
      // results in the batch with the same error even though they are valid.
      if (!activity) {
        this.log.warn({ platform }, 'Activity data is missing, skipping and marking as processed.')
        results.set(resultId, { success: true })
        continue
      }

      if (!activity.username && !activity.member) {
        this.log.error({ platform, activity }, 'Activity does not have a username or member.')
        results.set(resultId, {
          success: false,
          err: new UnrepeatableError('Activity does not have a username or member.'),
        })
        continue
      }

      if (Number.isNaN(new Date(activity.timestamp).getTime())) {
        this.log.error(
          { platform, timestamp: activity.timestamp },
          'Activity has an invalid timestamp.',
        )
        results.set(resultId, {
          success: false,
          err: new UnrepeatableError('Activity has an invalid timestamp.'),
        })
        continue
      }

      if (isReservedActivityTypeKey(platform) || isReservedActivityTypeKey(activity.type)) {
        this.log.error(
          { platform, type: activity.type },
          'Activity has a reserved platform or type.',
        )
        results.set(resultId, {
          success: false,
          err: new UnrepeatableError('Activity has a reserved platform or type.'),
        })
        continue
      }

      let member = activity.member
      if (member?.identities) {
        member.identities = normalizeMemberIdentities(member.identities)
      }

      const username = activity.username
        ? normalizeMemberIdentityValue(activity.username)
        : undefined
      if (username) {
        activity.username = username
      }
      if (!member && username) {
        member = {
          identities: [
            {
              platform,
              value: username,
              type: MemberIdentityType.USERNAME,
              verified: true,
              source: 'integration',
            } as IMemberIdentity,
          ],
        }
      }

      // When activity.username is set but differs from the member's platform identity value,
      // override it so the member lookup and the identity insert use the same key.
      // Example: git activities set activity.username to the author display name (e.g. "John Doe")
      // while the identity stores the email (e.g. "john.doe@example.com"). Without this correction
      // the lookup misses the existing member, creating an unnecessary orphan member.
      if (username && member) {
        const platformIdentity = member.identities.find(
          (i) =>
            i.platform === platform &&
            i.type === MemberIdentityType.USERNAME &&
            i.value &&
            i.verified,
        )
        if (platformIdentity && platformIdentity.value !== username) {
          this.log.debug(
            {
              platform,
              originalUsername: username,
              correctedUsername: platformIdentity.value,
            },
            'Overriding activity.username with member platform identity value',
          )
          activity.username = platformIdentity.value
        }
      }

      if (!activity.username) {
        const identities = (member?.identities ?? []).filter(
          (i) => i.platform === platform && i.type === MemberIdentityType.USERNAME,
        )

        if (identities.length === 1) {
          activity.username = identities[0].value
        } else if (identities.length === 0) {
          // Fall back to same-platform email identity — handles old gerrit records where
          // only a type:email identity was stored (before the gerrit integration
          // gained the email-as-username fallback).
          const emailFallback = (member?.identities ?? []).find(
            (i) => i.platform === platform && i.type === MemberIdentityType.EMAIL && i.value,
          )
          if (emailFallback && emailFallback.verified) {
            activity.username = emailFallback.value
            member.identities.push({
              platform,
              type: MemberIdentityType.USERNAME,
              value: emailFallback.value,
              verified: true,
              source: emailFallback.source,
            })
          } else if (emailFallback) {
            // Email identity exists but is unverified — cannot safely use as username key.
            results.set(resultId, {
              success: false,
              err: new UnrepeatableError(
                `Activity's member has no verified username or email identity for platform: ${platform}!`,
              ),
            })
            continue
          } else {
            // No usable identity at all (e.g. git commit with empty author email).
            // Nothing to attribute — skip silently rather than error.
            this.log.warn(
              { platform, resultId },
              `Activity's member has no usable identity for the platform, skipping.`,
            )
            results.set(resultId, { success: true })
            continue
          }
        } else {
          this.log.error(
            { platform, activity },
            `Activity's member has multiple usernames for the same platform platform!`,
          )
          results.set(resultId, {
            success: false,
            err: new UnrepeatableError(
              `Activity's member has multiple usernames for the same platform: ${platform}!`,
            ),
          })
          continue
        }
      }

      if (!member.attributes) {
        member.attributes = {}
      }

      const objectMemberUsername = activity.objectMemberUsername
        ? normalizeMemberIdentityValue(activity.objectMemberUsername)
        : undefined
      if (objectMemberUsername) {
        activity.objectMemberUsername = objectMemberUsername
      }
      let objectMember = activity.objectMember

      if (objectMember?.identities) {
        objectMember.identities = normalizeMemberIdentities(objectMember.identities)
      }

      if (objectMember && !objectMemberUsername) {
        const identities = objectMember.identities.filter(
          (i) => i.platform === platform && i.type === MemberIdentityType.USERNAME,
        )

        if (identities.length === 1) {
          activity.objectMemberUsername = identities[0].value
        } else if (identities.length === 0) {
          this.log.error(
            { platform, activity },
            `Activity's  object member does not have an identity for the platform!`,
          )
          results.set(resultId, {
            success: false,
            err: new UnrepeatableError(
              `Activity's object member does not have an identity for the platform: ${platform}!`,
            ),
          })

          continue
        } else {
          this.log.error(
            { platform, activity },
            `Activity's object member has multiple usernames for the same platform platform!`,
          )
          results.set(resultId, {
            success: false,
            err: new UnrepeatableError(
              `Activity's object member has multiple usernames for the same platform: ${platform}!`,
            ),
          })
          continue
        }
      } else if (objectMemberUsername && !objectMember) {
        objectMember = {
          identities: [
            {
              platform,
              value: objectMemberUsername,
              type: MemberIdentityType.USERNAME,
              verified: true,
              source: 'integration',
            } as IMemberIdentity,
          ],
        }
      }

      activity.member = member
      if (objectMember) {
        activity.objectMember = objectMember
      }

      results.set(resultId, { success: true })
    }

    return results
  }

  public async processActivities(
    payloads: IActivityProcessData[],
    onboarding: boolean,
  ): Promise<Map<string, IProcessActivityResult>> {
    const resultMap = new Map<string, IProcessActivityResult>()

    let relevantPayloads: IActivityProcessData[] = []
    for (const payload of payloads) {
      if (!payload.activity) {
        this.log.warn(
          {
            resultId: payload.resultId,
            integrationId: payload.integrationId,
            segmentId: payload.segmentId,
            platform: payload.platform,
          },
          'Activity data is missing, skipping and marking as processed.',
        )
        resultMap.set(payload.resultId, { success: true })
        continue
      }
      relevantPayloads.push(payload)
    }
    this.log.trace(`[ACTIVITY] Processing ${relevantPayloads.length} activities!`)

    const prepareMemberResults = this.prepareMemberData(relevantPayloads)

    relevantPayloads = []
    for (const [resultId, { success, err }] of prepareMemberResults) {
      if (!success) {
        resultMap.set(resultId, { success: false, err })
      } else {
        const payload = single(payloads, (a) => a.resultId === resultId)
        if (!payload.activity.username?.trim()) {
          // prepareMemberData found no usable identity — mark as processed and skip.
          resultMap.set(resultId, { success: true })
        } else {
          relevantPayloads.push(payload)
        }
      }
    }

    if (relevantPayloads.length === 0) {
      return resultMap
    }

    this.log.trace(
      `[ACTIVITY] We still have ${relevantPayloads.length} activities left to process after member preparation!`,
    )

    const allMemberIdentities = relevantPayloads
      .flatMap((a) => a.activity.member.identities)
      .concat(
        relevantPayloads
          .filter((a) => a.activity.objectMember)
          .flatMap((a) => a.activity.objectMember.identities),
      )

    // handle identities that were requested to be erased by the user
    const toErase = await logExecutionTimeV2(
      async () =>
        this.requestedForErasureMemberIdentitiesRepo.someIdentitiesWereErasedByUserRequest(
          allMemberIdentities,
        ),
      this.log,
      'activityService -> processActivities -> requestedForErasureMemberIdentitiesRepo.someIdentitiesWereErasedByUserRequest',
    )

    const handleErasure = (member: IMemberData, resultId: string): boolean => {
      const toEraseMemberIdentities = toErase.filter((e) =>
        member.identities.some((i) => {
          if (i.type === MemberIdentityType.EMAIL) {
            return (
              e.type === i.type && e.value.trim().toLowerCase() === i.value.trim().toLowerCase()
            )
          }

          return (
            e.type === i.type &&
            e.value.trim().toLowerCase() === i.value.trim().toLowerCase() &&
            e.platform === i.platform
          )
        }),
      )

      if (toEraseMemberIdentities.length > 0) {
        if (toEraseMemberIdentities.some((i) => i.verified)) {
          this.log.warn(
            {
              memberIdentities: member.identities,
            },
            'Member has identities that were requested to be erased by the user! Skipping activity processing!',
          )
          // set result to true cuz it was processed and we don't need to store error
          resultMap.set(resultId, { success: true })
          // remove activity from relevant activities because it's not valid anymore
          relevantPayloads = relevantPayloads.filter((a) => a.resultId !== resultId)

          return false
        } else {
          // remove unverified identities that were marked to be erased so they are not created
          member.identities = member.identities.filter((i) => {
            if (i.verified) return true

            const maybeToErase = toEraseMemberIdentities.find(
              (e) =>
                e.type === i.type &&
                e.value.trim().toLowerCase() === i.value.trim().toLowerCase() &&
                (e.type === MemberIdentityType.EMAIL || e.platform === i.platform),
            )

            if (maybeToErase) return false
            return true
          })

          if (member.identities.filter((i) => i.value).length === 0) {
            this.log.warn(
              'Member had at least one unverified identity removed as it was requested to be removed! Now there is no identities left - skipping processing!',
            )

            // set result map to true cuz it was processed and we don't need to store error
            resultMap.set(resultId, { success: true })
            // remove activity from relevant activities because it's not valid anymore
            relevantPayloads = relevantPayloads.filter((a) => a.resultId !== resultId)

            return false
          }
        }
      }

      return true
    }

    let promises = []

    const repoPayloads: IActivityProcessData[] = []
    for (const payload of relevantPayloads) {
      if (!handleErasure(payload.activity.member, payload.resultId)) {
        continue
      }

      if (
        payload.activity.objectMember &&
        !handleErasure(payload.activity.objectMember, payload.resultId)
      ) {
        continue
      }

      if (
        !payload.skipRepositorySegmentLookup &&
        (payload.platform === PlatformType.GITLAB || payload.platform === PlatformType.GITHUB)
      ) {
        repoPayloads.push(payload)
      } else if (!payload.segmentId) {
        resultMap.set(payload.resultId, {
          success: false,
          err: new UnrepeatableError(
            'No segmentId provided! Something went wrong - it should be set in the result data or taken from integrations.segmentId column!',
          ),
        })
        relevantPayloads = relevantPayloads.filter((a) => a.resultId !== payload.resultId)
      }
    }

    // determine segmentIds from public.repositories
    const distinctChannels = distinctBy(
      repoPayloads,
      (a) => `${a.integrationId}-${a.activity.channel}`,
    )

    if (distinctChannels.length > 0) {
      this.log.info(
        { repoPayloads: repoPayloads.length, distinctChannels: distinctChannels.length },
        '[ACTIVITY] Looking up segments from public.repositories',
      )

      promises.push(
        logExecutionTimeV2(
          async () =>
            findSegmentsForRepos(
              this.pgQx,
              this.redisClient,
              this.log,
              distinctChannels.map((c) => ({
                integrationId: c.integrationId,
                url: c.activity.channel,
              })),
            ),
          this.log,
          'activityService -> processActivities -> findSegmentsForRepos',
        ).then((results) => {
          for (const result of results) {
            if (result.segmentId) {
              for (const payload of repoPayloads.filter(
                (p) =>
                  p.integrationId === result.integrationId && p.activity.channel === result.url,
              )) {
                payload.segmentId = result.segmentId
              }
            }
          }
        }),
      )
    }

    await Promise.all(promises)

    this.log.trace(
      `[ACTIVITY] We still have ${relevantPayloads.length} activities left to process after finding segments!`,
    )

    if (relevantPayloads.length === 0) {
      return resultMap
    }

    // Check activityRelations to find existence
    // If found, we reuse the activityId and let tinybird handle the upsert via DEDUP keys.
    // This avoids querying tinybird and merging data, simplifying the logic and making it
    // more resilient to data replication delays.
    const existingActivityRelations = await logExecutionTimeV2(
      async () =>
        findActivityRelationsByDedupKeys(
          this.pgQx,
          relevantPayloads.map((r) => ({
            timestamp: r.activity.timestamp,
            // activity.platform is optional and most integrations leave it unset
            platform: r.platform,
            type: r.activity.type,
            sourceId: r.activity.sourceId,
            channel: r.activity.channel ?? null,
            segmentId: r.segmentId,
          })),
        ),
      this.log,
      'activityService -> processActivities -> findActivityRelationsByDedupKeys',
    )
    const existingActivityIds = new Set(existingActivityRelations.map((r) => r.activityId))

    // map existing activities to payloads for further processing
    const payloadsNotInDb: IActivityProcessData[] = []
    for (const payload of relevantPayloads) {
      const existingRelation = singleOrDefault(existingActivityRelations, (a) => {
        if (a.segmentId !== payload.segmentId) {
          return false
        }

        if (a.platform !== payload.platform) {
          return false
        }

        if (a.type !== payload.activity.type) {
          return false
        }

        if (a.sourceId !== payload.activity.sourceId) {
          return false
        }

        if ((a.channel ?? null) !== (payload.activity.channel ?? null)) {
          return false
        }

        const aTimestamp = new Date(a.timestamp).toISOString()
        const pTimestamp = new Date(payload.activity.timestamp).toISOString()
        return aTimestamp === pTimestamp
      })

      if (existingRelation) {
        payload.activityId = existingRelation.activityId
        payload.dbActivityRelation = existingRelation
      }

      // Regardless of whether the activity already exists, we always resolve the
      // owning member from identities (username/email/etc.) instead of trusting
      // the existing relation.memberId. This ensures activities always follow
      // the current owner of the identity.
      payloadsNotInDb.push(payload)
    }

    if (payloadsNotInDb.length > 0) {
      // map DB results to payloads by matching platform + value
      const mapResultsToPayloads = (
        results: Map<string | { platform: string; value: string }, any>,
        matchFn: (p: any, value: string, platform?: string) => boolean,
        setMemberFn: (p: any, member: any) => void,
      ) => {
        for (const [key, dbMember] of results) {
          const value = typeof key === 'string' ? key : key.value
          const platform = typeof key === 'string' ? undefined : key.platform

          payloadsNotInDb
            .filter((p) => matchFn(p, value, platform))
            .forEach((p) => setMemberFn(p, dbMember))
        }
      }

      // Look up members using verified usernames (same platform)
      const usernameFilter = payloadsNotInDb
        .filter((p) => !p.dbMember)
        .map((p) => ({
          platform: p.platform,
          username: p.activity.username,
          segmentId: p.segmentId,
        }))
        .concat(
          payloadsNotInDb
            .filter((p) => !p.dbObjectMember && p.activity.objectMemberUsername)
            .map((p) => ({
              platform: p.platform,
              username: p.activity.objectMemberUsername,
              segmentId: p.segmentId,
            })),
        )

      if (usernameFilter.length > 0) {
        const dbMembersByUsername = await logExecutionTimeV2(
          async () => findMembersByVerifiedUsernames(this.pgQx, usernameFilter),
          this.log,
          'activityService -> processActivities -> findMembersByVerifiedUsernames',
        )

        mapResultsToPayloads(
          dbMembersByUsername,
          (p, value, platform) =>
            !p.dbMember &&
            p.platform === platform &&
            p.activity.username?.toLowerCase() === value.toLowerCase(),
          (p, member) => {
            p.dbMember = member
            p.dbMemberSource = 'username'
          },
        )

        mapResultsToPayloads(
          dbMembersByUsername,
          (p, value, platform) =>
            !p.dbObjectMember &&
            p.platform === platform &&
            p.activity.objectMemberUsername?.toLowerCase() === value.toLowerCase(),
          (p, member) => {
            p.dbObjectMember = member
            p.dbObjectMemberSource = 'username'
          },
        )
      }

      // Look up members using verified emails (same platform)
      const emails = new Set<string>()
      for (const payload of payloadsNotInDb.filter((p) => !p.dbMember)) {
        for (const identity of payload.activity.member.identities.filter(
          (i) => i.verified && i.type === MemberIdentityType.EMAIL,
        )) {
          emails.add(identity.value)
        }
      }
      for (const payload of payloadsNotInDb.filter(
        (p) => !p.dbObjectMember && p.activity.objectMember,
      )) {
        for (const identity of payload.activity.objectMember.identities.filter(
          (i) => i.verified && i.type === MemberIdentityType.EMAIL,
        )) {
          emails.add(identity.value)
        }
      }

      if (emails.size > 0) {
        const dbMembersByEmail = await logExecutionTimeV2(
          () => findMembersByVerifiedEmails(this.pgQx, Array.from(emails)),
          this.log,
          'activityService -> processActivities -> findMembersByVerifiedEmails',
        )

        mapResultsToPayloads(
          dbMembersByEmail,
          (p, value) =>
            !p.dbMember &&
            p.activity.member.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.EMAIL &&
                i.value.toLowerCase() === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbMember = member
            p.dbMemberSource = 'email'
          },
        )

        mapResultsToPayloads(
          dbMembersByEmail,
          (p, value) =>
            !p.dbObjectMember &&
            p.activity.objectMember?.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.EMAIL &&
                i.value.toLowerCase() === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbObjectMember = member
            p.dbObjectMemberSource = 'email'
          },
        )
      }

      // Look up members by parsing noreply emails to extract platform usernames
      // e.g. "123+john@users.noreply.github.com" -> GitHub username "john"
      const noreplyEmailFilterMap = new Map<
        string,
        { platform: PlatformType; username: string; segmentId: string }
      >()

      for (const payload of payloadsNotInDb.filter((p) => !p.dbMember)) {
        for (const identity of payload.activity.member.identities.filter(
          (i) => i.verified && i.type === MemberIdentityType.EMAIL,
        )) {
          const ghUsername = parseGitHubNoreplyEmail(identity.value)
          if (ghUsername) {
            const key = `${PlatformType.GITHUB}:${ghUsername}:${payload.segmentId}`
            if (!noreplyEmailFilterMap.has(key)) {
              noreplyEmailFilterMap.set(key, {
                platform: PlatformType.GITHUB,
                username: ghUsername,
                segmentId: payload.segmentId,
              })
            }
          }
        }
      }

      for (const payload of payloadsNotInDb.filter(
        (p) => !p.dbObjectMember && p.activity.objectMember,
      )) {
        for (const identity of payload.activity.objectMember.identities.filter(
          (i) => i.verified && i.type === MemberIdentityType.EMAIL,
        )) {
          const ghUsername = parseGitHubNoreplyEmail(identity.value)
          if (ghUsername) {
            const key = `${PlatformType.GITHUB}:${ghUsername}:${payload.segmentId}`
            if (!noreplyEmailFilterMap.has(key)) {
              noreplyEmailFilterMap.set(key, {
                platform: PlatformType.GITHUB,
                username: ghUsername,
                segmentId: payload.segmentId,
              })
            }
          }
        }
      }

      if (noreplyEmailFilterMap.size > 0) {
        const dbMembersByNoreplyEmail = await logExecutionTimeV2(
          async () =>
            findMembersByVerifiedUsernames(this.pgQx, Array.from(noreplyEmailFilterMap.values())),
          this.log,
          'activityService -> processActivities -> findMembersByVerifiedUsernames (noreply-email)',
        )

        mapResultsToPayloads(
          dbMembersByNoreplyEmail,
          (p, value) =>
            !p.dbMember &&
            p.activity.member.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.EMAIL &&
                parseGitHubNoreplyEmail(i.value) === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbMember = member
            p.dbMemberSource = 'email'
          },
        )

        mapResultsToPayloads(
          dbMembersByNoreplyEmail,
          (p, value) =>
            !p.dbObjectMember &&
            p.activity.objectMember?.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.EMAIL &&
                parseGitHubNoreplyEmail(i.value) === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbObjectMember = member
            p.dbObjectMemberSource = 'email'
          },
        )
      }

      // Look up members using cross-identity matching (different platforms)
      // we will check only on platforms that store email identities as usernames

      // only these platforms are considered for emails-as-usernames
      const EMAIL_AS_USERNAME_PLATFORMS: PlatformType[] = [
        PlatformType.GERRIT,
        PlatformType.JIRA,
        PlatformType.CONFLUENCE,
      ]

      // Verified email identities -> match to verified usernames
      const emailAsUsernameFilter = payloadsNotInDb
        .filter(
          (p) =>
            !p.dbMember &&
            p.activity.username &&
            p.activity.member.identities.some(
              (i) => i.verified && i.type === MemberIdentityType.EMAIL,
            ),
        )
        .flatMap((p) =>
          EMAIL_AS_USERNAME_PLATFORMS.map((platform) => ({
            platform,
            username: p.activity.username,
            segmentId: p.segmentId,
          })),
        )
        .concat(
          payloadsNotInDb
            .filter(
              (p) =>
                !p.dbObjectMember &&
                p.activity.objectMember &&
                p.activity.objectMemberUsername &&
                p.activity.objectMember.identities.some(
                  (i) => i.verified && i.type === MemberIdentityType.EMAIL,
                ),
            )
            .flatMap((p) =>
              EMAIL_AS_USERNAME_PLATFORMS.map((platform) => ({
                platform,
                username: p.activity.objectMemberUsername,
                segmentId: p.segmentId,
              })),
            ),
        )

      if (emailAsUsernameFilter.length > 0) {
        const dbMembersByEmailAsUsername = await logExecutionTimeV2(
          async () => findMembersByVerifiedUsernames(this.pgQx, emailAsUsernameFilter),
          this.log,
          'activityService -> processActivities -> findMembersByVerifiedUsernames (email-as-username)',
        )

        mapResultsToPayloads(
          dbMembersByEmailAsUsername,
          (p, value) =>
            !p.dbMember &&
            p.activity.member.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.EMAIL &&
                i.value.toLowerCase() === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbMember = member
            p.dbMemberSource = 'username'
          },
        )

        mapResultsToPayloads(
          dbMembersByEmailAsUsername,
          (p, value) =>
            !p.dbObjectMember &&
            p.activity.objectMember?.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.EMAIL &&
                i.value.toLowerCase() === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbObjectMember = member
            p.dbObjectMemberSource = 'username'
          },
        )
      }

      // Verified email-like usernames -> match to verified email identities
      const emailLikeUsernames = new Set<string>()
      for (const payload of payloadsNotInDb.filter((p) => !p.dbMember)) {
        for (const identity of payload.activity.member.identities.filter(
          (i) => i.verified && i.type === MemberIdentityType.USERNAME && isValidEmail(i.value),
        )) {
          emailLikeUsernames.add(identity.value)
        }
      }

      for (const payload of payloadsNotInDb.filter(
        (p) => !p.dbObjectMember && p.activity.objectMember,
      )) {
        for (const identity of payload.activity.objectMember.identities.filter(
          (i) => i.verified && i.type === MemberIdentityType.USERNAME && isValidEmail(i.value),
        )) {
          emailLikeUsernames.add(identity.value)
        }
      }

      if (emailLikeUsernames.size > 0) {
        const dbMembersByEmailLikeUsername = await logExecutionTimeV2(
          async () => findMembersByVerifiedEmails(this.pgQx, Array.from(emailLikeUsernames)),
          this.log,
          'activityService -> processActivities -> findMembersByVerifiedEmails (email-like username)',
        )

        mapResultsToPayloads(
          dbMembersByEmailLikeUsername,
          (p, value) =>
            !p.dbMember &&
            p.activity.member.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.USERNAME &&
                isValidEmail(i.value) &&
                i.value.toLowerCase() === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbMember = member
            p.dbMemberSource = 'email'
          },
        )

        mapResultsToPayloads(
          dbMembersByEmailLikeUsername,
          (p, value) =>
            !p.dbObjectMember &&
            p.activity.objectMember?.identities.some(
              (i) =>
                i.verified &&
                i.type === MemberIdentityType.USERNAME &&
                isValidEmail(i.value) &&
                i.value.toLowerCase() === value.toLowerCase(),
            ),
          (p, member) => {
            p.dbObjectMember = member
            p.dbObjectMemberSource = 'email'
          },
        )
      }
    }

    // we should have now all relevant dbActivity, dbMember and dbObjectMember set
    // we can now upsert activities and members
    this.log.trace(
      `[ACTIVITY] We still have ${relevantPayloads.length} activities left after mapping db activities and members!`,
    )
    const preparedActivities: IActivityPrepareForUpsertResult[] = []

    const memberService = new MemberService(this.pgStore, this.redisClient, this.temporal, this.log)
    // One findOrCreateOrganization per distinct organization payload per batch: members that carry
    // the same payload await the same promise
    const orgPromiseCache = new Map<string, Promise<IFindOrCreateOrganizationResult | undefined>>()
    registerOrgPayloadActivities(
      orgPromiseCache,
      relevantPayloads.map((p) => ({
        source: p.platform,
        timestamp: p.activity.timestamp,
        organizations: [p.activity.member, p.activity.objectMember].flatMap((member) =>
          Array.isArray(member?.organizations) ? member.organizations : [],
        ),
      })),
    )

    // find distinct members to create
    const payloadsWithoutDbMembers: IActivityProcessData[] = relevantPayloads.filter(
      (p) => !p.dbMember,
    )
    const payloadsWithoutDbObjectMembers: IActivityProcessData[] = relevantPayloads.filter(
      (p) => p.activity.objectMember && !p.dbObjectMember,
    )

    // gather all the data we need to create members
    // key: platform:username
    const membersToCreateMap = new Map<
      string,
      {
        member: IMemberData
        segmentIds: Set<string>
        resultIds: Set<string>
        integrationId: string
        platform: PlatformType
        username: string
        timestamp: string
        joinedAt: Date
      }
    >()
    const joinedAtOf = (member: IMemberData | undefined, timestamp: string) =>
      member?.joinedAt ? new Date(member.joinedAt) : new Date(timestamp)
    const keepEarliestJoinedAt = (key: string, joinedAt: Date) => {
      const value = membersToCreateMap.get(key)
      value.joinedAt = getEarliestMemberJoinedAt(value.joinedAt, joinedAt)
    }

    // find members to create
    for (const payload of payloadsWithoutDbMembers) {
      const key = `${payload.platform}:${payload.activity.username}`
      if (!membersToCreateMap.has(key)) {
        const segmentIds = new Set<string>()
        segmentIds.add(payload.segmentId)

        const resultIds = new Set<string>()
        resultIds.add(payload.resultId)

        membersToCreateMap.set(key, {
          member: payload.activity.member,
          integrationId: payload.integrationId,
          platform: payload.platform,
          username: payload.activity.username,
          timestamp: payload.activity.timestamp,
          joinedAt: joinedAtOf(payload.activity.member, payload.activity.timestamp),
          segmentIds,
          resultIds,
        })
      } else {
        const value = membersToCreateMap.get(key)
        value.segmentIds.add(payload.segmentId)
        value.resultIds.add(payload.resultId)
        keepEarliestJoinedAt(key, joinedAtOf(payload.activity.member, payload.activity.timestamp))
      }
    }

    // find object members to create
    for (const payload of payloadsWithoutDbObjectMembers) {
      const key = `${payload.platform}:${payload.activity.objectMemberUsername}`
      if (!membersToCreateMap.has(key)) {
        const segmentIds = new Set<string>()
        segmentIds.add(payload.segmentId)

        const resultIds = new Set<string>()
        resultIds.add(payload.resultId)

        membersToCreateMap.set(key, {
          member: payload.activity.objectMember,
          integrationId: payload.integrationId,
          platform: payload.platform,
          username: payload.activity.objectMemberUsername,
          timestamp: payload.activity.timestamp,
          joinedAt: joinedAtOf(payload.activity.objectMember, payload.activity.timestamp),
          segmentIds,
          resultIds,
        })
      } else {
        const value = membersToCreateMap.get(key)
        value.segmentIds.add(payload.segmentId)
        value.resultIds.add(payload.resultId)
        keepEarliestJoinedAt(
          key,
          joinedAtOf(payload.activity.objectMember, payload.activity.timestamp),
        )
      }
    }

    // clear the promises array - should be all completed by now
    promises = []
    const createdMemberIds = new Set<string>()
    for (const value of membersToCreateMap.values()) {
      promises.push(
        memberService
          .create(
            Array.from(value.segmentIds),
            value.integrationId,
            {
              displayName: value.member.displayName || value.username,
              attributes: value.member.attributes,
              joinedAt: value.joinedAt,
              identities: value.member.identities,
              organizations: value.member.organizations,
              reach: value.member.reach,
            },
            value.platform,
            orgPromiseCache,
            value.timestamp,
          )
          .then((memberId) => {
            createdMemberIds.add(memberId)

            // map ids for members
            for (const payload of relevantPayloads.filter(
              (p) =>
                !p.dbMember &&
                p.platform === value.platform &&
                p.activity.username === value.username,
            )) {
              payload.memberId = memberId
            }

            // map ids for object members
            for (const payload of relevantPayloads.filter(
              (p) =>
                p.activity.objectMember &&
                !p.dbObjectMember &&
                p.platform === value.platform &&
                p.activity.objectMemberUsername === value.username,
            )) {
              payload.objectMemberId = memberId
            }
          })
          .catch(async (err) => {
            // to have all the merged members in one place
            const memberMap = new Map<string, string>()
            for (const resultId of value.resultIds) {
              const payload = single(relevantPayloads, (p) => p.resultId === resultId)

              if (
                payload.platform === value.platform &&
                payload.activity.username === value.username
              ) {
                const key = `${payload.platform}:${payload.activity.username}`
                if (memberMap.has(key)) {
                  payload.memberId = memberMap.get(key)
                } else {
                  const result = await this.handleMemberIdentityError(err, payload, 'member')
                  if (result) {
                    if (typeof result === 'string') {
                      // we have a merged member id
                      payload.memberId = result
                      memberMap.set(key, result)
                    } else {
                      resultMap.set(resultId, {
                        success: false,
                        err: new ApplicationError('Error while creating member!', err),
                        metadata: result,
                      })
                    }
                  } else {
                    resultMap.set(resultId, {
                      success: false,
                      err: new ApplicationError('Error while creating member!', err),
                    })
                  }
                }
              } else if (
                payload.platform === value.platform &&
                payload.activity.objectMemberUsername == value.username
              ) {
                const key = `${payload.platform}:${payload.activity.objectMemberUsername}`
                if (memberMap.has(key)) {
                  payload.objectMemberId = memberMap.get(key)
                } else {
                  const result = await this.handleMemberIdentityError(err, payload, 'objectMember')

                  if (result) {
                    if (typeof result === 'string') {
                      // we have a merged member id
                      payload.objectMemberId = result
                      memberMap.set(key, result)
                    } else {
                      resultMap.set(resultId, {
                        success: false,
                        err: new ApplicationError('Error while creating object member!', err),
                        metadata: result,
                      })
                    }
                  } else {
                    resultMap.set(resultId, {
                      success: false,
                      err: new ApplicationError('Error while creating object member!', err),
                    })
                  }
                }
              } else {
                resultMap.set(resultId, {
                  success: false,
                  err: new ApplicationError('Error while creating unknown member!', err),
                })
              }
            }
          }),
      )
    }
    await logExecutionTimeV2(
      async () => Promise.all(promises),
      this.log,
      'activityService -> processActivities -> Promise.all (memberService.create)',
    )

    // create() can return an existing member without applying its payload (identity owned by another
    // member), so every payload of a created or resolved member also goes through update() below
    if (createdMemberIds.size > 0) {
      const createdDbMembers = new Map(
        (await this.memberRepo.findByIds(Array.from(createdMemberIds))).map((m) => [m.id, m]),
      )

      for (const payload of relevantPayloads) {
        if (!payload.dbMember && createdDbMembers.has(payload.memberId)) {
          payload.dbMember = createdDbMembers.get(payload.memberId)
          payload.dbMemberSource = 'created'
        }
        if (
          payload.activity.objectMember &&
          !payload.dbObjectMember &&
          createdDbMembers.has(payload.objectMemberId)
        ) {
          payload.dbObjectMember = createdDbMembers.get(payload.objectMemberId)
          payload.dbObjectMemberSource = 'created'
        }
      }
    }

    const memberIds = new Set<string>()
    for (const payload of relevantPayloads) {
      if (payload.dbMember) {
        memberIds.add(payload.dbMember.id)
      }

      if (payload.dbObjectMember) {
        memberIds.add(payload.dbObjectMember.id)
      }
    }

    let dbMemberIdentities: Map<string, IMemberIdentity[]> = new Map()
    if (memberIds.size > 0) {
      dbMemberIdentities = await logExecutionTimeV2(
        async () => findIdentitiesForMembers(this.pgQx, Array.from(memberIds)),
        this.log,
        'activityService -> processActivities -> findIdentitiesForMembers',
      )
    }

    const memberUpdates = await logExecutionTimeV2(
      async () =>
        this.updateMembers(relevantPayloads, memberService, dbMemberIdentities, orgPromiseCache),
      this.log,
      'activityService -> processActivities -> updateMembers',
    )

    // Only decides which organization values are the defaults, so a failure here doesn't fail the
    // activities whose members were already updated
    try {
      await logExecutionTimeV2(
        async () => applyNewestOrgPayloads(orgPromiseCache, this.log),
        this.log,
        'activityService -> processActivities -> applyNewestOrgPayloads',
      )
    } catch (err) {
      this.log.error(err, 'Failed to apply the newest organization payloads of the batch!')
    }

    // Bot and team-member status describe the member, not one activity, so every activity follows
    // the member it ends up under (a merge survivor) as it is after the batch's updates.
    const memberAfterBatch = (payload: (typeof relevantPayloads)[number]) =>
      memberUpdates.membersAfterUpdates.get(payload.memberId) ?? payload.dbMember

    const isBotOf = new Map<(typeof relevantPayloads)[number], boolean>()
    const affiliationRequests: {
      payload: (typeof relevantPayloads)[number]
      request: IAffiliationRequest
    }[] = []
    for (const payload of relevantPayloads) {
      const memberFailure = memberUpdates.failures.member.get(payload)
      if (memberFailure) {
        resultMap.set(payload.resultId, {
          success: false,
          err: new ApplicationError('Error while updating member!', memberFailure.err),
          metadata: memberFailure.metadata,
        })
      }

      const objectMemberFailure = memberUpdates.failures.objectMember.get(payload)
      if (objectMemberFailure) {
        resultMap.set(payload.resultId, {
          success: false,
          err: new ApplicationError('Error while updating object member!', objectMemberFailure.err),
          metadata: objectMemberFailure.metadata,
        })
      }

      const memberId = memberUpdates.memberIds.member.get(payload)
      if (memberId) {
        payload.memberId = memberId
      }

      const objectMemberId = memberUpdates.memberIds.objectMember.get(payload)
      if (objectMemberId) {
        payload.objectMemberId = objectMemberId
      }

      if (isSameActor(payload)) {
        payload.objectMemberId = payload.memberId
      }

      if (resultMap.has(payload.resultId)) {
        continue
      }

      const isBot = this.memberAttValue(
        MemberAttributeName.IS_BOT,
        payload.activity.member,
        payload.platform,
        memberAfterBatch(payload),
      ) as boolean
      isBotOf.set(payload, isBot)

      if (!isBot) {
        // Trust the email the activity arrived with (username only).
        // Public inbox domains (gmail, etc.) don't identify an org, so they're skipped.
        const domain = isValidEmail(payload.activity.username)
          ? payload.activity.username.split('@')[1]?.toLowerCase()
          : undefined

        affiliationRequests.push({
          payload,
          request: {
            memberId: payload.memberId,
            segmentId: payload.segmentId,
            timestamp: payload.activity.timestamp,
            affiliationEmailDomain: domain && !isDomainExcluded(domain) ? domain : undefined,
          },
        })
      } else {
        // for bot members, we don't want to affiliate the activity with an organization
        payload.organizationId = null
        this.log.trace(
          { memberId: payload.memberId },
          'Skipping organization affiliation for bot member!',
        )
      }
    }

    // associate activities with organizations, after updateMembers added any new ones
    const organizationIds = await logExecutionTimeV2(
      async () =>
        this.commonMemberService.findAffiliations(affiliationRequests.map((a) => a.request)),
      this.log,
      'activityService -> processActivities -> commonMemberService.findAffiliations',
    )
    affiliationRequests.forEach(({ payload }, i) => {
      payload.organizationId = organizationIds[i]
    })

    for (const payload of relevantPayloads) {
      if (resultMap.has(payload.resultId)) {
        continue
      }
      const isBot = isBotOf.get(payload)

      if (!payload.memberId) {
        this.log.error(`Member id not set - can't continue!`)
        throw new Error(`Member id not set - can't continue!`)
      }

      if (payload.activity.objectMember && !payload.objectMemberId) {
        this.log.error(`Object member id not set - can't continue!`)
        throw new Error(`Object member id not set - can't continue!`)
      }

      preparedActivities.push({
        ...(await logExecutionTimeV2(
          async () =>
            this.prepareForUpsert(
              payload.resultId,
              payload.segmentId,
              new Date(payload.activity.timestamp),
              {
                type: payload.activity.type,
                platform: payload.platform,
                sourceId: payload.activity.sourceId,
                score: payload.activity.score,
                sourceParentId:
                  payload.platform === PlatformType.GITHUB &&
                  payload.activity.type === GithubActivityType.AUTHORED_COMMIT &&
                  payload.activity.sourceParentId
                    ? undefined
                    : payload.activity.sourceParentId,
                memberId: payload.memberId,
                username: payload.activity.username,
                objectMemberId: payload.objectMemberId,
                objectMemberUsername: payload.activity.objectMemberUsername,
                attributes: payload.activity.attributes || {},
                body: payload.activity.body,
                title: payload.activity.title,
                channel: payload.activity.channel,
                url: payload.activity.url,
                organizationId: payload.organizationId,
              },
              {
                isBot,
                isTeamMember: this.memberAttValue(
                  MemberAttributeName.IS_TEAM_MEMBER,
                  payload.activity.member,
                  payload.platform,
                  memberAfterBatch(payload),
                ) as boolean,
              },
              payload.activityId,
            ),
          this.log,
          'activityService -> processActivities -> prepareForUpsert',
        )),
        dbActivityRelation: payload.dbActivityRelation,
      })
    }

    this.log.trace(`[ACTIVITY] We have ${preparedActivities.length} intermediate results!`)

    const activitiesWithPayload = preparedActivities.filter((a) => a.payload)

    const uniqueConstraintKeys = new Set<string>()
    const preparedForUpsert: IActivityPrepareForUpsertResult[] = []

    for (const item of activitiesWithPayload) {
      // deduplication key with placeholders for empty values
      const key = [
        item.payload.timestamp,
        item.payload.platform,
        item.payload.type,
        item.payload.sourceId,
        item.payload.channel,
        item.payload.segmentId,
      ]
        .map((v) => (v !== undefined && v !== null && v !== '' ? v : '<empty>'))
        .join('|')

      if (!uniqueConstraintKeys.has(key)) {
        uniqueConstraintKeys.add(key)
        preparedForUpsert.push(item)
      }
    }

    // Filter out relations that don't need updates to avoid unnecessary database writes
    let skippedCount = 0
    const relationsToUpsert = preparedForUpsert
      .map((a) => {
        const lineCounts = lineCountsFromAttributes(a.payload.attributes)
        const relationData: IActivityRelationCreateOrUpdateData = {
          activityId: a.payload.id,
          segmentId: a.payload.segmentId,
          memberId: a.payload.memberId,
          objectMemberId: a.payload.objectMemberId,
          organizationId: a.payload.organizationId,
          platform: a.payload.platform,
          username: a.payload.username,
          objectMemberUsername: a.payload.objectMemberUsername,
          parentId: a.payload.parentId,
          sourceId: a.payload.sourceId,
          sourceParentId: a.payload.sourceParentId,
          type: a.payload.type,
          timestamp: a.payload.timestamp,
          channel: a.payload.channel,
          sentimentScore: a.payload.sentimentScore,
          gitInsertions: a.payload.gitInsertions ?? lineCounts.insertions,
          gitDeletions: a.payload.gitDeletions ?? lineCounts.deletions,
          score: a.payload.score,
          pullRequestReviewState: a.payload.attributes?.reviewState as string,
        }

        return {
          relation: relationData,
          activity: a,
        }
      })
      .filter((data) => {
        // If we have an existing relation, check if it actually needs updating
        if (data.activity.dbActivityRelation) {
          if (!this.needsActivityRelationUpdate(data.activity.dbActivityRelation, data.relation)) {
            skippedCount++
            return false
          }
        }

        return true
      })
      .map((d) => d.relation)

    let storedActivityIds = new Map<string, string>()
    if (relationsToUpsert.length > 0) {
      this.log.trace(
        `[ACTIVITY] Upserting ${relationsToUpsert.length} activity relations (filtered from ${preparedForUpsert.length}, skipped ${skippedCount})`,
      )
      await logExecutionTimeV2(
        async () =>
          createOrUpdateRelations(
            this.pgQx,
            relationsToUpsert.filter((r) => existingActivityIds.has(r.activityId)),
            true,
            'activityId',
          ),
        this.log,
        'activityService -> processActivities -> createOrUpdateRelations (existing)',
      )
      storedActivityIds = await logExecutionTimeV2(
        async () =>
          createOrUpdateRelations(
            this.pgQx,
            relationsToUpsert.filter((r) => !existingActivityIds.has(r.activityId)),
            true,
          ),
        this.log,
        'activityService -> processActivities -> createOrUpdateRelations (new)',
      )
    } else {
      this.log.trace(
        `[ACTIVITY] No activity relations need updating (all ${preparedForUpsert.length} would only update updatedAt)`,
      )
    }

    // Relations are written first so a racing duplicate's content lands under the stored id,
    // and a failed send is retried under the same id instead of leaving an orphaned activity.
    for (const prepared of preparedForUpsert) {
      const storedId = storedActivityIds.get(prepared.payload.id)
      if (storedId) {
        prepared.payload.id = storedId
      }
    }
    if (storedActivityIds.size > 0) {
      this.log.info(
        { count: storedActivityIds.size },
        'New activities matched relations written concurrently, sending them under the stored ids',
      )
    }

    const toUpsert = preparedForUpsert.map((a) => a.payload)
    if (toUpsert.length > 0) {
      this.log.trace(`[ACTIVITY] Upserting ${toUpsert.length} activities!`)
      await logExecutionTimeV2(
        async () => insertActivities(this.client, toUpsert),
        this.log,
        'activityService -> processActivities -> insertActivities',
      )
    }

    const createdTypes = new Set<string>()
    const createdChannels = new Set<string>()
    for (const prepared of preparedForUpsert) {
      if (
        prepared.typeToCreate &&
        !createdTypes.has(
          `${prepared.typeToCreate}:${prepared.payload.platform}:${prepared.payload.segmentId}`,
        )
      ) {
        await logExecutionTimeV2(
          async () =>
            this.settingsRepo.createActivityType(
              prepared.payload.platform as PlatformType,
              prepared.typeToCreate,
              prepared.payload.segmentId,
            ),
          this.log,
          'activityService -> processActivities -> settingsRepo.createActivityType',
        )

        createdTypes.add(
          `${prepared.typeToCreate}:${prepared.payload.platform}:${prepared.payload.segmentId}`,
        )
      }
      if (
        prepared.channelToCreate &&
        !createdChannels.has(
          `${prepared.payload.platform}:${prepared.payload.channel}:${prepared.payload.segmentId}`,
        )
      ) {
        await logExecutionTimeV2(
          async () =>
            this.settingsRepo.createActivityChannel(
              prepared.payload.segmentId,
              prepared.payload.platform,
              prepared.channelToCreate,
            ),
          this.log,
          'activityService -> processActivities -> settingsRepo.createActivityChannel',
        )

        createdChannels.add(
          `${prepared.payload.platform}:${prepared.payload.channel}:${prepared.payload.segmentId}`,
        )
      }
    }

    const orgIds = preparedForUpsert
      .map((p) => p.payload.organizationId)
      .filter((id): id is string => !!id)
    if (orgIds.length > 0) {
      await logExecutionTimeV2(
        async () => this.redisClient.sAdd('organizationIdsForAggComputation', orgIds),
        this.log,
        'activityService -> processActivities -> redisClient.sAdd (organizationIdsForAggComputation)',
      )
    }

    // Deduplicate member sync triggers — a member may appear in many activities in the
    // same batch. Emit once per unique (memberId, segmentId) pair.
    const memberSyncKeys = new Set<string>()
    const membersToSync: { memberId: string; segmentId: string }[] = []
    for (const prepared of preparedForUpsert) {
      for (const memberId of [prepared.payload.memberId, prepared.payload.objectMemberId]) {
        if (!memberId) continue
        const key = `${memberId}:${prepared.payload.segmentId}`
        if (!memberSyncKeys.has(key)) {
          memberSyncKeys.add(key)
          membersToSync.push({ memberId, segmentId: prepared.payload.segmentId })
        }
      }
    }
    if (membersToSync.length > 0) {
      await logExecutionTimeV2(
        async () => this.searchSyncWorkerEmitter.triggerMembersSync(membersToSync, onboarding),
        this.log,
        'activityService -> processActivities -> searchSyncWorkerEmitter.triggerMembersSync',
      )
    }

    for (const prepared of preparedActivities) {
      resultMap.set(prepared.resultId, { success: true })
    }

    this.log.trace(`[ACTIVITY] We have ${resultMap.size} results to return!`)
    return resultMap
  }

  private async updateMembers(
    payloads: IActivityProcessData[],
    memberService: MemberService,
    dbMemberIdentities: Map<string, IMemberIdentity[]>,
    orgPromiseCache: Map<string, Promise<IFindOrCreateOrganizationResult | undefined>>,
  ): Promise<IMemberUpdateResults> {
    const staleMemberIds = new Set<string>()
    const freshMembers = new Map<string, IDbMember>()
    const refreshMembers = async (memberIds: string[]) => {
      const [identities, members] = await logExecutionTimeV2(
        () =>
          Promise.all([
            findIdentitiesForMembers(this.pgQx, memberIds),
            this.memberRepo.findByIds(memberIds),
          ]),
        this.log,
        'activityService -> updateMembers -> refreshMembers',
      )
      for (const memberId of memberIds) {
        dbMemberIdentities.set(memberId, identities.get(memberId) ?? [])
      }
      for (const member of members) {
        freshMembers.set(member.id, member)
      }
    }

    const redirects = new Map<string, string>()
    const redirect = (memberId: string, redirectId: string) => {
      if (redirectId !== memberId) {
        redirects.set(memberId, redirectId)
        staleMemberIds.add(redirectId)
      }
    }

    const currentRow = (dbMember: IDbMember): IDbMember | undefined => {
      const memberId = followRedirects(redirects, dbMember.id)
      return freshMembers.get(memberId) ?? (memberId === dbMember.id ? dbMember : undefined)
    }

    const updateMember = async (
      dbMember: IDbMember,
      updates: IPayloadMemberUpdate[],
    ): Promise<string> => {
      const memberId = followRedirects(redirects, dbMember.id)
      if (staleMemberIds.has(memberId)) {
        await refreshMembers([memberId])
      }
      staleMemberIds.add(memberId)

      const original = currentRow(dbMember)
      if (!original) {
        throw new Error(`Member ${memberId} not found!`)
      }

      const { payload } = updates[0]
      const redirectId = await memberService.update(
        memberId,
        payload.segmentId,
        payload.integrationId,
        combineMemberUpdates(updates, original, payload.platform),
        original,
        dbMemberIdentities.get(memberId),
        payload.platform,
        orgPromiseCache,
        emailDomainTimestamps(updates),
      )
      if (redirectId) {
        redirect(memberId, redirectId)
      }
      return redirectId || memberId
    }

    const results: IMemberUpdateResults = {
      memberIds: { member: new Map(), objectMember: new Map() },
      failures: { member: new Map(), objectMember: new Map() },
      membersAfterUpdates: new Map(),
    }
    const setMemberId = (updates: IPayloadMemberUpdate[], memberId: string) => {
      for (const update of updates) {
        results.memberIds[update.role].set(update.payload, memberId)
      }
    }

    const redirectToSurvivor = (dbMember: IDbMember, err: unknown) => {
      const survivingId = err instanceof ApplicationError ? err.metadata?.survivingId : undefined
      if (typeof survivingId === 'string') {
        redirect(followRedirects(redirects, dbMember.id), survivingId)
      }
    }

    // A failed activity is not retried by the per-activity updates: they run after newer
    // activities and would write its older data over theirs.
    const updateSingleActivity = async (dbMember: IDbMember, update: IPayloadMemberUpdate) => {
      try {
        setMemberId([update], await updateMember(dbMember, [update]))
      } catch (err) {
        redirectToSurvivor(dbMember, err)
        const target = currentRow(dbMember) ?? dbMember
        const result = await this.handleMemberIdentityError(
          err,
          update.payload,
          update.role,
          target,
        )
        if (typeof result === 'string') {
          redirect(followRedirects(redirects, target.id), result)
          setMemberId([update], result)
        } else {
          results.failures[update.role].set(update.payload, { err, metadata: result })
        }
      }
    }

    const updatesByMember = groupUpdatesByMember(payloads)
    const sentIdentities = distinctBy(
      Array.from(updatesByMember.values())
        .flatMap(({ updates }) => updates.flatMap((u) => u.member.identities ?? []))
        .filter((identity) => identity.verified && identity.value),
      identityKey,
    )
    const owners =
      sentIdentities.length > 0
        ? await logExecutionTimeV2(
            () => findMembersByIdentities(this.pgQx, sentIdentities, undefined, true),
            this.log,
            'activityService -> updateMembers -> findMembersByIdentities',
          )
        : new Map<string, string>()
    const identityOwners = new Map(
      Array.from(owners, ([key, memberId]) => [key.toLowerCase(), memberId]),
    )

    // A combined update that merges its member halfway can't be undone before its activities are
    // retried, so a member that can merge in this batch gets its activities applied one by one.
    const mergeableMemberIds = membersThatCanMerge(updatesByMember, identityOwners)

    // Linked members' runs never overlap in time, so ordering runs by their newest activity applies
    // their activities in timestamp order. Members that can't merge don't affect each other, so
    // each group of linked members is updated in order and the groups are updated concurrently.
    const groups = linkedMembers(updatesByMember, dbMemberIdentities, identityOwners).map(
      (memberIds) =>
        oldestFirstUpdateRuns(memberIds.flatMap((id) => updatesByMember.get(id).updates))
          .map((run) => {
            const memberId = run[0].dbMember.id
            return {
              dbMember: run[0].dbMember,
              run,
              combine:
                updatesByMember.get(memberId).updates.length > 1 &&
                !mergeableMemberIds.has(memberId),
            }
          })
          .sort(
            (a, b) =>
              timestampMs(a.run[a.run.length - 1].timestamp) -
              timestampMs(b.run[b.run.length - 1].timestamp),
          ),
    )

    const memberAttributeService = new MemberAttributeService(
      this.redisClient,
      this.pgStore,
      this.log,
    )
    // read once per batch, outside the try: a failed read must fail the batch, not mark activities
    // as invalid
    let attributeSettings: Promise<IDbMemberAttributeSetting[]> | undefined
    const hasValidAttributes = async ({ member, payload }: IPayloadMemberUpdate) => {
      if (!member.attributes) {
        return true
      }
      attributeSettings ??= logExecutionTimeV2(
        () => getMemberAttributeSettings(this.pgQx, this.redisClient),
        this.log,
        'activityService -> updateMembers -> getMemberAttributeSettings',
      )
      const settings = await attributeSettings
      try {
        await logExecutionTimeV2(
          () =>
            memberAttributeService.validateAttributes(
              payload.platform,
              structuredClone(member.attributes),
              settings,
            ),
          this.log,
          'activityService -> updateMembers -> validateAttributes',
        )
        return true
      } catch {
        return false
      }
    }

    const updateCombined = async (dbMember: IDbMember, updates: IPayloadMemberUpdate[]) => {
      if (updates.length <= 1) {
        for (const update of updates) {
          await updateSingleActivity(dbMember, update)
        }
        return
      }

      try {
        setMemberId(updates, await updateMember(dbMember, updates))
      } catch (runErr) {
        this.log.warn(
          { err: runErr, memberId: dbMember.id, activities: updates.length },
          'Member update failed, retrying per activity!',
        )
        redirectToSurvivor(dbMember, runErr)
        for (const update of updates) {
          await updateSingleActivity(dbMember, update)
        }
      }
    }

    // A failure stops the other groups between runs, but the batch only fails once their
    // in-flight updates are done, so a retry of the batch can't overlap them.
    let failure: { err: unknown } | undefined
    const updateGroup = async (runs: (typeof groups)[number]) => {
      for (const { dbMember, run, combine } of runs) {
        if (failure) {
          return
        }

        if (!combine) {
          for (const update of run) {
            await updateSingleActivity(dbMember, update)
          }
          continue
        }

        // An activity that fails validation is updated alone, in its place in timestamp order, so
        // it fails on its own as without combining and a wrong verdict can't reorder the updates.
        let combinable: IPayloadMemberUpdate[] = []
        for (const update of run) {
          if (await hasValidAttributes(update)) {
            combinable.push(update)
          } else {
            await updateCombined(dbMember, combinable)
            combinable = []
            await updateSingleActivity(dbMember, update)
          }
        }
        await updateCombined(dbMember, combinable)
      }
    }

    await mapWithConcurrency(groups, MEMBER_UPDATE_CONCURRENCY, async (runs) => {
      try {
        await updateGroup(runs)
      } catch (err) {
        failure ??= { err }
      }
    })
    if (failure) {
      throw failure.err
    }

    // Updates that ran before a later one merged their member away must follow that redirect too.
    for (const memberIds of Object.values(results.memberIds)) {
      for (const [payload, memberId] of memberIds) {
        memberIds.set(payload, followRedirects(redirects, memberId))
      }
    }

    const finalMemberIds = Array.from(new Set(results.memberIds.member.values()))
    if (finalMemberIds.length > 0) {
      const members = await logExecutionTimeV2(
        () => this.memberRepo.findByIds(finalMemberIds),
        this.log,
        'activityService -> updateMembers -> memberRepo.findByIds',
      )
      for (const member of members) {
        results.membersAfterUpdates.set(member.id, member)
      }
      if (members.length < finalMemberIds.length) {
        this.log.warn(
          { missing: finalMemberIds.filter((id) => !results.membersAfterUpdates.has(id)) },
          'Members disappeared after their update, their activities keep the flags from before the batch!',
        )
      }
    }

    return results
  }

  private async handleMemberIdentityError(
    error: any,
    payload: IActivityProcessData,
    memberType: MemberRole,
    dbMember?: IDbMember,
  ): Promise<string | Record<string, unknown> | undefined> {
    const checkForIdentityConstraint = (error: any): boolean => {
      if (
        error.constructor &&
        error.constructor.name === 'DatabaseError' &&
        error.constraint &&
        (error.constraint === 'uix_memberIdentities_platform_value_type_verified' ||
          error.constraint === 'uix_memberIdentities_platform_type_lower_value_verified')
      ) {
        return true
      }

      return false
    }

    const extractMetadata = async (): Promise<string | Record<string, unknown> | undefined> => {
      const metadata: Record<string, unknown> = {}

      const incomingIdentities =
        memberType === 'member'
          ? payload.activity.member.identities
          : payload.activity.objectMember.identities
      const verifiedIncoming = incomingIdentities.filter((i) => i.verified)

      metadata.verifiedIdentities = verifiedIncoming

      if (verifiedIncoming.length === 0) {
        return undefined
      }

      // Use the structured identities array to find the owner — avoids fragile Postgres
      // Detail text parsing (format not stable; breaks if value contains a comma).
      const owners = await findMembersByIdentities(this.pgQx, verifiedIncoming, undefined, true)

      // Map keys are `${platform}:${type}:${value}` (from db rows). Match case-insensitively.
      let conflictIdentity: IMemberIdentity | undefined
      let ownerId: string | undefined

      // Pass 1: find an identity owned by a different member (real conflict).
      outer: for (const id of verifiedIncoming) {
        for (const [key, oid] of owners) {
          const sep1 = key.indexOf(':')
          const sep2 = key.indexOf(':', sep1 + 1)
          if (sep1 < 0 || sep2 < 0) continue
          if (
            key.slice(0, sep1) === id.platform &&
            key.slice(sep1 + 1, sep2) === id.type &&
            key
              .slice(sep2 + 1)
              .trim()
              .toLowerCase() === id.value.trim().toLowerCase() &&
            oid !== dbMember?.id
          ) {
            conflictIdentity = id
            ownerId = oid
            break outer
          }
        }
      }

      // Pass 2: if no external conflict, check whether this member already owns the
      // identity (stale-prefetch race). Re-uses the owners map — no extra DB query.
      if (!ownerId && dbMember) {
        selfCheck: for (const id of verifiedIncoming) {
          for (const [key, oid] of owners) {
            const sep1 = key.indexOf(':')
            const sep2 = key.indexOf(':', sep1 + 1)
            if (sep1 < 0 || sep2 < 0) continue
            if (
              key.slice(0, sep1) === id.platform &&
              key.slice(sep1 + 1, sep2) === id.type &&
              key
                .slice(sep2 + 1)
                .trim()
                .toLowerCase() === id.value.trim().toLowerCase() &&
              oid === dbMember.id
            ) {
              conflictIdentity = id
              ownerId = oid
              break selfCheck
            }
          }
        }
      }

      if (conflictIdentity) {
        metadata.erroredVerifiedIdentity = {
          platform: conflictIdentity.platform,
          value: conflictIdentity.value,
          type: conflictIdentity.type,
        }
      }

      if (ownerId) {
        metadata.memberWithIdentity = ownerId
      }

      if (dbMember) {
        metadata.memberIdToUpdate = dbMember.id
        metadata.memberType = memberType

        if (memberType === 'member') {
          metadata.memberSource = payload.dbMemberSource
        } else {
          metadata.memberSource = payload.dbObjectMemberSource
        }
      }

      if (
        metadata.memberWithIdentity &&
        metadata.memberIdToUpdate &&
        metadata.memberWithIdentity === metadata.memberIdToUpdate
      ) {
        // The member already owns the conflicting identity — stale prefetch race.
        // The identity is already present so treat this as a no-op success.
        this.log.warn(
          { memberId: metadata.memberIdToUpdate, identity: metadata.erroredVerifiedIdentity },
          'Verified identity already belongs to this member (stale prefetch) — treating as success',
        )
        return metadata.memberIdToUpdate as string
      }

      if (
        metadata.memberWithIdentity &&
        metadata.memberIdToUpdate &&
        metadata.memberWithIdentity !== metadata.memberIdToUpdate
      ) {
        // lets just merge the members
        const originalId = metadata.memberWithIdentity as string
        const targetId = metadata.memberIdToUpdate as string

        try {
          const merged = await mergeIfAllowed(
            this.pgQx,
            this.temporal,
            this.log,
            originalId,
            targetId,
          )
          if (merged) {
            return originalId
          } else {
            metadata.noMerge = true
            metadata.errorMessage = 'noMerge blocked — verified identity conflict'
          }
        } catch (err) {
          metadata.mergeError = {
            errorMessage: err?.message ?? '<no error message>',
            errorStack: err?.stack,
            err,
          }
          metadata.errorMessage = 'merge failed — auto-merge threw an error'
        }
      }

      if (!metadata.errorMessage) {
        metadata.errorMessage = 'verified identity conflict — identity owner not found'
      }

      return metadata
    }

    if (error instanceof ApplicationError && error.metadata?.mergeCount !== undefined) {
      return {
        ...error.metadata,
        errorMessage: error.message,
        memberType,
        memberIdToUpdate: dbMember?.id,
        memberSource:
          memberType === 'member' ? payload.dbMemberSource : payload.dbObjectMemberSource,
      }
    }

    // syncIdentitiesAfterRedirect wraps constraint errors with the current survivingId when the
    // original member has already been absorbed by a prior merge. Unwrap and re-handle using a
    // synthetic dbMember with the surviving ID so mergeIfAllowed targets the right member.
    if (
      error instanceof ApplicationError &&
      error.metadata?.survivingId !== undefined &&
      error.originalError
    ) {
      const survivingDbMember = dbMember
        ? { ...dbMember, id: error.metadata.survivingId as string }
        : undefined
      return this.handleMemberIdentityError(
        error.originalError,
        payload,
        memberType,
        survivingDbMember,
      )
    }

    if (error instanceof ApplicationError) {
      let nextError: any = error.originalError

      while (nextError) {
        if (checkForIdentityConstraint(nextError)) {
          return extractMetadata()
        } else if (nextError instanceof ApplicationError) {
          nextError = nextError.originalError
        } else {
          nextError = undefined
        }
      }
    } else if (checkForIdentityConstraint(error)) {
      return extractMetadata()
    }

    return undefined
  }

  private needsActivityRelationUpdate(
    existing: IDbActivityRelation,
    newData: IActivityRelationCreateOrUpdateData,
  ): boolean {
    // Must cover every column in createOrUpdateRelations' ON CONFLICT SET list, compared as stored.
    const differs = (a: unknown, b: unknown) => (a ?? null) !== (b ?? null)
    // The upsert keeps stored line counts when the new data has none.
    const differsWhenSet = (a: unknown, b: unknown) =>
      b !== undefined && b !== null && differs(a, b)
    const username = (value: string | null | undefined) =>
      value === undefined || value === null ? null : normalizeMemberIdentityValue(value)

    return (
      differs(existing.memberId, newData.memberId) ||
      differs(existing.objectMemberId, newData.objectMemberId) ||
      differs(existing.organizationId, newData.organizationId) ||
      differs(existing.platform, newData.platform) ||
      differs(existing.username, username(newData.username)) ||
      differs(existing.objectMemberUsername, username(newData.objectMemberUsername)) ||
      differs(existing.sourceId, newData.sourceId) ||
      differs(existing.sourceParentId, newData.sourceParentId) ||
      differs(existing.type, newData.type) ||
      new Date(existing.timestamp).getTime() !== new Date(newData.timestamp).getTime() ||
      differs(existing.channel, newData.channel) ||
      differs(existing.sentimentScore, newData.sentimentScore) ||
      differsWhenSet(existing.gitInsertions, newData.gitInsertions) ||
      differsWhenSet(existing.gitDeletions, newData.gitDeletions) ||
      differs(existing.score, newData.score) ||
      differs(existing.pullRequestReviewState, newData.pullRequestReviewState)
    )
  }

  private areTheSameMember(
    platform: PlatformType,
    member1: IMemberData,
    member2: IMemberData,
  ): boolean {
    const m1Identities = (member1.identities || []).filter(
      (i) => i.verified && i.platform === platform,
    )
    const m2Identities = (member2.identities || []).filter(
      (i) => i.verified && i.platform === platform,
    )

    for (const i1 of m1Identities) {
      for (const i2 of m2Identities) {
        if (
          i1.type === i2.type &&
          i1.value.trim().toLowerCase() === i2.value.trim().toLowerCase()
        ) {
          return true
        }
      }
    }

    return false
  }

  private memberAttValue(
    attName: MemberAttributeName,
    member: IMemberData,
    platform: PlatformType,
    dbMember?: IDbMember,
  ): unknown {
    // validateAttributes stores a plain value as { [platform]: value } and drops empty values
    const incoming = member.attributes[attName]
    const platformValue =
      incoming && typeof incoming === 'object'
        ? (incoming as Record<string, unknown>)[platform]
        : incoming
    const incomingValue = isEmptyAttributeValue(platformValue) ? undefined : platformValue

    let result: unknown
    if (dbMember && dbMember.attributes[attName]) {
      // db member already has this attribute
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      const att = dbMember.attributes[attName] as any
      // if it's manually set we use that
      if (att.custom) {
        // manually set
        result = att.custom
      } else if (att.system) {
        // system set (e.g., BotDetectionService or LLM service)
        result = att.system
      } else {
        // if it's not manually set we check if incoming member data has the attribute set for the platform
        if (incomingValue) {
          result = incomingValue
        } else {
          // if none of those work we just use db member attribute default value
          result = att.default
        }
      }
    } else if (incomingValue) {
      result = incomingValue
    }

    return result
  }

  public async getActivitySentiment(
    activity: ISentimentActivityInput,
  ): Promise<ISentimentAnalysisResult | undefined> {
    const settings = DEFAULT_ACTIVITY_TYPE_SETTINGS[activity.platform]?.[activity.type]

    if (settings && settings.calculateSentiment === true) {
      const ALLOWED_MAX_BYTE_LENGTH = 5000

      const prepareText = (text: string): string => {
        // https://docs.aws.amazon.com/comprehend/latest/APIReference/API_DetectSentiment.html
        // needs to be utf-8 encoded
        let prepared = Buffer.from(text).toString('utf8')
        // from docs - AWS performs analysis on the first 500 characters and ignores the rest

        // Remove Non-ASCII characters
        // eslint-disable-next-line no-control-regex
        prepared = prepared.replace(/[^\x00-\x7F]/g, '')

        prepared = prepared.slice(0, 500)
        // trim down to max allowed byte length
        prepared = trimUtf8ToMaxByteLength(prepared, ALLOWED_MAX_BYTE_LENGTH)

        return prepared.trim()
      }

      const text = `${activity.body || ''} ${activity.title || ''}`.trim()

      const preparedText = prepareText(text)

      if (preparedText.length === 0) {
        return undefined
      }

      const sentiment = vader.SentimentIntensityAnalyzer.polarity_scores(preparedText)
      const compound = Math.round(((sentiment.compound + 1) / 2) * 100)
      // Some activities are inherently different, we might want to dampen their sentiment

      let label = 'neutral'
      if (compound < 33) {
        label = 'negative'
      } else if (compound > 66) {
        label = 'positive'
      }

      return {
        positive: Math.round(sentiment.pos * 100),
        negative: Math.round(sentiment.neg * 100),
        neutral: Math.round(sentiment.neu * 100),
        mixed: Math.round(sentiment.neu * 100),
        sentiment: compound,
        label,
      }
    }

    return null
  }
}

interface IActivityProcessData {
  resultId: string
  integrationId: string
  onboarding: boolean
  platform: PlatformType
  activity: IActivityData
  segmentId: string
  skipRepositorySegmentLookup?: boolean

  dbMember?: IDbMember
  dbObjectMember?: IDbMember
  dbActivityRelation?: IDbActivityRelation
  dbMemberSource?: 'activity' | 'username' | 'email' | 'created'
  dbObjectMemberSource?: 'activity' | 'username' | 'email' | 'created'

  organizationId?: string
  memberId?: string
  objectMemberId?: string
  activityId?: string
}

interface IActivityPrepareForUpsertResult {
  resultId: string
  activityId: string
  typeToCreate?: string
  channelToCreate?: string

  payload?: IDbActivityCreateData
  dbActivityRelation?: IDbActivityRelation
}
