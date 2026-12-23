import { uniq } from 'lodash'

import {
  BadRequestError,
  DEFAULT_TENANT_ID,
  Error400,
  RawQueryParser,
  TimeoutError,
  generateUUIDv1,
  generateUUIDv4,
  groupBy,
  normalizeDisplayName,
} from '@crowd/common'
import { formatSql, getDbInstance, prepareForModification } from '@crowd/database'
import { getServiceLogger } from '@crowd/logging'
import { RedisClient, acquireLock, releaseLock, withSingleFlight } from '@crowd/redis'
import {
  ALL_PLATFORM_TYPES,
  IMemberBaseForMergeSuggestions,
  IMemberContribution,
  MemberAttributeType,
  MemberDbInsert,
  MemberDbRow,
  MemberRow,
  PageData,
  SegmentType,
} from '@crowd/types'

import { fetchManyMemberIdentities, fetchManyMemberOrgs, fetchManyMemberSegments } from '.'
import { findMaintainerRoles } from '../maintainers'
import { QueryExecutor } from '../queryExecutor'
import { fetchManySegments } from '../segments'
import { QueryOptions, QueryResult, queryTable, queryTableById } from '../utils'
import { getMemberAttributeSettings } from './attributeSettings'
import { fetchOrganizationData, fetchSegmentData, sortActiveOrganizations } from './dataProcessor'
import { buildCountQuery, buildQuery, buildSearchCTE } from './queryBuilder'
import { MemberQueryCache } from './queryCache'
import { IDbMemberAttributeSetting, IDbMemberData } from './types'

const log = getServiceLogger()

// How long a compute lock covers a legitimately slow query. Also used as the wait
// timeout for requests single-flighting behind it — the two must not drift apart:
// a shorter wait timeout lets waiters give up and run the query themselves while the
// original holder is still legitimately within its TTL, reproducing the stampede this
// lock exists to prevent. See services/libs/redis/src/singleFlight.ts for the mechanics.
const COMPUTE_LOCK_TTL_SECONDS = 90

const toCountPage = (count: number, limit: number, offset: number): PageData<IDbMemberData> => ({
  rows: [],
  count,
  limit,
  offset,
})

interface IQueryMembersAdvancedParams {
  filter?: Record<string, unknown>
  search?: string | null
  limit?: number
  offset?: number
  orderBy?: string
  segmentId?: string
  countOnly?: boolean
  fields?: string[]
  includeAllAttributes?: boolean
  include?: {
    identities?: boolean
    segments?: boolean
    lfxMemberships?: boolean
    memberOrganizations?: boolean
    onlySubProjects?: boolean
    maintainers?: boolean
  }
  attributeSettings?: IDbMemberAttributeSetting[]
}

export enum MemberField {
  ATTRIBUTES = 'attributes',
  CONTRIBUTIONS = 'contributions',
  CREATED_AT = 'createdAt',
  CREATED_BY_ID = 'createdById',
  DELETED_AT = 'deletedAt',
  DISPLAY_NAME = 'displayName',
  ID = 'id',
  IMPORT_HASH = 'importHash',
  JOINED_AT = 'joinedAt',
  MANUALLY_CHANGED_FIELDS = 'manuallyChangedFields',
  MANUALLY_CREATED = 'manuallyCreated',
  REACH = 'reach',
  SCORE = 'score',
  TENANT_ID = 'tenantId',
  UPDATED_AT = 'updatedAt',
  UPDATED_BY_ID = 'updatedById',
}

/** @deprecated Prefer `MemberDbInsert` from `@crowd/types`. */
export type MemberCreateInput = MemberDbInsert

export interface MemberUpdateInput {
  joinedAt?: string
  attributes?: Record<string, unknown>
  displayName?: string
  reach?: Partial<Record<string, number>>
  contributions?: IMemberContribution[] | string
  manuallyChangedFields?: string[]
  manuallyCreated?: boolean
}

export const BLACKLISTED_MEMBER_TITLES = ['investor', 'mentor', 'board member']

export const MEMBER_MERGE_FIELDS = [
  'affiliations',
  'attributes',
  'contributions',
  'displayName',
  'id',
  'joinedAt',
  'manuallyChangedFields',
  'manuallyCreated',
  'reach',
]

export const MEMBER_UPDATE_COLUMNS = [
  MemberField.ATTRIBUTES,
  MemberField.CONTRIBUTIONS,
  MemberField.DISPLAY_NAME,
  MemberField.IMPORT_HASH,
  MemberField.REACH,
  MemberField.SCORE,
]

export const MEMBER_SELECT_COLUMNS = [
  'attributes',
  'displayName',
  'id',
  'joinedAt',
  'manuallyChangedFields',
  'reach',
  'score',
]

export const MEMBER_INSERT_COLUMNS = [
  'attributes',
  'contributions',
  'createdAt',
  'createdById',
  'displayName',
  'enrichedBy',
  'id',
  'importHash',
  'joinedAt',
  'manuallyChangedFields',
  'manuallyCreated',
  'reach',
  'score',
  'tenantId',
  'updatedAt',
  'updatedById',
]

const QUERY_FILTER_COLUMN_MAP: Map<string, { name: string; queryable?: boolean }> = new Map([
  ['activityCount', { name: 'msa."activityCount"' }],
  ['attributes', { name: 'm.attributes' }],
  ['averageSentiment', { name: 'coalesce(msa."averageSentiment", 0)::decimal' }],
  ['displayName', { name: 'm."displayName"' }],
  ['id', { name: 'm.id' }],
  ['identityPlatforms', { name: 'coalesce(msa."activeOn", \'{}\'::text[])' }],
  ['isBot', { name: `COALESCE((m.attributes -> 'isBot' ->> 'default')::BOOLEAN, FALSE)` }],
  [
    'isOrganization',
    { name: `COALESCE((m.attributes -> 'isOrganization' ->> 'default')::BOOLEAN, FALSE)` },
  ],
  ['joinedAt', { name: 'm."joinedAt"' }],
  ['lastEnrichedAt', { name: 'me."lastUpdatedAt"' }],
  ['organizations', { name: 'mo."organizationId"', queryable: false }],
  ['score', { name: 'm.score' }],
  ['segmentId', { name: 'msa."segmentId"' }],
])

export async function queryMembersAdvanced(
  qx: QueryExecutor,
  bgQx: QueryExecutor,
  redis: RedisClient,
  {
    filter = {},
    search = null,
    limit = 20,
    offset = 0,
    orderBy = 'activityCount_DESC',
    segmentId = undefined,
    countOnly = false,
    fields = [...QUERY_FILTER_COLUMN_MAP.keys()],
    includeAllAttributes = false,
    include = {
      identities: true,
      segments: false,
      lfxMemberships: false,
      memberOrganizations: false,
      onlySubProjects: false,
      maintainers: true,
    } as {
      identities?: boolean
      segments?: boolean
      lfxMemberships?: boolean
      memberOrganizations?: boolean
      onlySubProjects?: boolean
      maintainers?: boolean
    },
    attributeSettings = [] as IDbMemberAttributeSetting[],
  },
): Promise<PageData<IDbMemberData>> {
  if (![limit, offset].every((value) => Number.isSafeInteger(value) && value >= 0)) {
    throw new BadRequestError('Invalid limit or offset')
  }

  // Initialize cache
  const cache = new MemberQueryCache(redis)

  // Normalize search once: trim whitespace, lowercase (buildSearchCTE lowercases anyway),
  // convert empty string to null so "" and null hash identically.
  const normalizedSearch = search?.trim().toLowerCase() || null

  // Full result key — includes pagination and projection so page 1 and page 2 are separate entries.
  const cacheKey = cache.buildCacheKey({
    fields,
    filter,
    include,
    includeAllAttributes,
    limit,
    offset,
    orderBy,
    search: normalizedSearch,
    segmentId,
  })

  // Count key — excludes pagination/projection and include flags since the count query
  // only depends on filter, search, and segmentId (buildCountQuery hardcodes includeMemberOrgs=false).
  const countCacheKey = cache.buildCountCacheKey({
    filter,
    search: normalizedSearch,
    segmentId,
  })

  // Try to get from cache first
  const cachedResult = countOnly ? null : await cache.get(cacheKey)
  const cachedCount = countOnly ? await cache.getCount(countCacheKey) : null

  if (cachedResult) {
    log.info(
      { cacheKey, segmentId, search: normalizedSearch, limit, offset, orderBy },
      'Members advanced query cache hit — returning cached result, scheduling background refresh',
    )
    refreshCacheInBackground(bgQx, redis, cacheKey, {
      filter,
      search: normalizedSearch,
      limit,
      offset,
      orderBy,
      segmentId,
      countOnly: false,
      fields,
      include,
      includeAllAttributes,
      attributeSettings,
    })
    return cachedResult
  }

  if (countOnly && cachedCount !== null) {
    log.info(
      { countCacheKey, segmentId, search: normalizedSearch },
      'Members advanced count cache hit — returning cached count',
    )
    // No background refresh for count hits: the count is a single integer with a 6h TTL,
    // refreshing it on every hit would fire a COUNT(*) query per request, defeating the cache.
    // The count is kept fresh by: (1) full-result refreshes that also write countCacheKey,
    // (2) natural TTL expiry, (3) explicit cache invalidation on member updates.
    return toCountPage(cachedCount, limit, offset)
  }

  // Single-flight: only the request that wins the lock hits the DB. Everyone else
  // piling onto the same cold key waits on the lock instead of firing the same
  // heavy query in parallel (this is what turns one slow query into a stampede).
  const computeLockKey = countOnly ? countCacheKey : cacheKey

  const readComputeCache = async (): Promise<PageData<IDbMemberData> | null> => {
    if (countOnly) {
      const count = await cache.getCount(countCacheKey)
      return count !== null ? toCountPage(count, limit, offset) : null
    }
    return cache.get(cacheKey)
  }

  try {
    return await withSingleFlight(
      redis,
      computeLockKey,
      {
        lockTtlSeconds: COMPUTE_LOCK_TTL_SECONDS,
        waitTimeoutSeconds: COMPUTE_LOCK_TTL_SECONDS,
      },
      readComputeCache,
      () => {
        log.info(
          {
            cacheKey,
            countCacheKey,
            segmentId,
            search: normalizedSearch,
            limit,
            offset,
            orderBy,
            countOnly,
          },
          'Members advanced query cache miss — executing query synchronously',
        )
        return executeQuery(qx, redis, cacheKey, {
          filter,
          search: normalizedSearch,
          limit,
          offset,
          orderBy,
          segmentId,
          countOnly,
          fields,
          include,
          includeAllAttributes,
          attributeSettings,
        })
      },
    )
  } catch (error) {
    log.warn(
      { cacheKey, countCacheKey, segmentId, search: normalizedSearch, countOnly, err: error },
      'Members advanced query failed on cache miss — scheduling background refresh for next retry',
    )
    if (countOnly) {
      refreshCountCacheInBackground(bgQx, redis, countCacheKey, {
        filter,
        search: normalizedSearch,
        segmentId,
        include,
        includeAllAttributes,
        attributeSettings,
      })
    } else {
      refreshCacheInBackground(bgQx, redis, cacheKey, {
        filter,
        search: normalizedSearch,
        limit,
        offset,
        orderBy,
        segmentId,
        countOnly: false,
        fields,
        include,
        includeAllAttributes,
        attributeSettings,
      })
    }
    throw error
  }
}

export async function executeQuery(
  qx: QueryExecutor,
  redis: RedisClient,
  cacheKey: string,
  {
    filter = {},
    search = null,
    limit = 20,
    offset = 0,
    orderBy = 'activityCount_DESC',
    segmentId = undefined,
    countOnly = false,
    fields = [...QUERY_FILTER_COLUMN_MAP.keys()],
    includeAllAttributes = false,
    include = {
      identities: true,
      segments: false,
      lfxMemberships: false,
      memberOrganizations: false,
      onlySubProjects: false,
      maintainers: true,
    } as {
      identities?: boolean
      segments?: boolean
      lfxMemberships?: boolean
      memberOrganizations?: boolean
      onlySubProjects?: boolean
      maintainers?: boolean
    },
    attributeSettings = [] as IDbMemberAttributeSetting[],
  }: IQueryMembersAdvancedParams,
): Promise<PageData<IDbMemberData>> {
  const cache = new MemberQueryCache(redis)
  const countCacheKey = cache.buildCountCacheKey({
    filter,
    search: search ?? null,
    segmentId,
  })
  const withAggregates = !!segmentId
  const searchConfig = buildSearchCTE(search)

  const params = {
    limit,
    offset,
    segmentId,
    ...searchConfig.params,
  }

  const filterString = RawQueryParser.parseFilters(
    filter,
    new Map([...QUERY_FILTER_COLUMN_MAP.entries()].map(([key, { name }]) => [key, name])),
    [
      {
        property: 'attributes',
        column: 'm.attributes',
        attributeInfos: [
          ...(attributeSettings?.length > 0
            ? attributeSettings
            : await getMemberAttributeSettings(qx, redis)),
          {
            name: 'jobTitle',
            type: MemberAttributeType.STRING,
          },
        ],
      },
      {
        property: 'username',
        column: 'aggs.username',
        attributeInfos: ALL_PLATFORM_TYPES.map((name) => ({
          name,
          type: MemberAttributeType.STRING,
        })),
      },
    ],
    params,
    { pgPromiseFormat: true },
  )

  const countQuery = buildCountQuery({
    withAggregates,
    searchConfig,
    filterString,
    // Count never needs org data in SELECT — filterHasMo inside buildCountQuery already
    // handles the case where the filter itself references mo.* columns.
    includeMemberOrgs: false,
  })

  if (countOnly) {
    const result = await qx.selectOne(countQuery, params)
    const count = parseInt(result.count, 10)

    await cache.setCount(countCacheKey, count, 21600)

    return toCountPage(count, limit, offset)
  }

  // Prepare fields for main query
  const preparedFields = fields
    .map((f) => {
      const mappedField = QUERY_FILTER_COLUMN_MAP.get(f)
      if (!mappedField) {
        throw new Error400('en', `Invalid field: ${f}`)
      }
      return { alias: f, ...mappedField }
    })
    .filter((mappedField) => mappedField.queryable !== false)
    // Exclude fields from SELECT if their source table isn't joined:
    // - skip msa.* when aggregates aren't included (no join with memberSegmentsAgg)
    // - skip mo.* when member organizations aren't included (no join with member_orgs)
    .filter((mappedField) => {
      if (!withAggregates && mappedField.name.includes('msa.')) return false
      if (!include.memberOrganizations && mappedField.name.includes('mo.')) return false
      return true
    })
    .map((mappedField) => `${mappedField.name} AS "${mappedField.alias}"`)
    .join(',\n')

  const mainQuery = buildQuery({
    fields: preparedFields,
    withAggregates,
    // Org data for the returned page is always fetched separately via fetchManyMemberOrgs
    // below — the 'organizations' field is queryable: false, so it's never selected here.
    // The mo join is only needed when the filter itself references mo.*, which filterHasMo
    // (computed inside buildQuery) already covers — mirrors the same fix already applied
    // to buildCountQuery above.
    includeMemberOrgs: false,
    searchConfig,
    filterString,
    orderBy,
    limit,
    offset,
  })

  // Skip the count sub-query if the count is already cached — saves a full table scan
  // on every page navigation after the first (page 2, 3, ... all share the same countCacheKey).
  const cachedCount = await cache.getCount(countCacheKey)
  const [rows, countResult] = await Promise.all([
    qx.select(mainQuery, params),
    cachedCount === null ? qx.selectOne(countQuery, params) : Promise.resolve(null),
  ])

  const count = cachedCount !== null ? cachedCount : parseInt(countResult?.count ?? '0', 10)
  const memberIds = rows.map((org) => org.id)

  if (memberIds.length === 0) {
    const emptyResult = { rows: [], count, limit, offset }
    await Promise.all([
      cache.set(cacheKey, emptyResult, 21600),
      cachedCount === null ? cache.setCount(countCacheKey, count, 21600) : Promise.resolve(),
    ])
    return emptyResult
  }

  const [memberOrganizations, identities, memberSegments, maintainerRoles] = await Promise.all([
    include.memberOrganizations ? fetchManyMemberOrgs(qx, memberIds) : Promise.resolve([]),
    include.identities ? fetchManyMemberIdentities(qx, memberIds) : Promise.resolve([]),
    include.segments ? fetchManyMemberSegments(qx, memberIds) : Promise.resolve([]),
    include.maintainers ? findMaintainerRoles(qx, memberIds) : Promise.resolve([]),
  ])

  const [orgExtra, segmentsInfo, maintainerSegmentsInfo] = await Promise.all([
    include.memberOrganizations
      ? fetchOrganizationData(qx, memberOrganizations)
      : Promise.resolve({ orgs: [], lfx: [] }),
    include.segments ? fetchSegmentData(qx, memberSegments) : Promise.resolve([]),
    include.maintainers && maintainerRoles.length > 0
      ? fetchManySegments(qx, uniq(maintainerRoles.map((m) => m.segmentId)))
      : Promise.resolve([]),
  ])

  if (include.memberOrganizations) {
    const { orgs = [], lfx = [] } = orgExtra

    for (const member of rows) {
      member.organizations = []

      const memberOrgs =
        memberOrganizations.find((o) => o.memberId === member.id)?.organizations || []

      const activeOrgs = memberOrgs.filter((org) => !org.dateEnd)

      const sortedActiveOrgs = sortActiveOrganizations(activeOrgs, orgs)

      const activeOrg = sortedActiveOrgs[0]

      if (activeOrg) {
        const orgInfo = orgs.find((odn) => odn.id === activeOrg.organizationId)

        if (orgInfo) {
          const lfxMembership = lfx.find((m) => m.organizationId === activeOrg.organizationId)
          member.organizations = [
            {
              id: activeOrg.organizationId,
              displayName: orgInfo.displayName || '',
              logo: orgInfo.logo || '',
              lfxMembership: !!lfxMembership,
            },
          ]
        }
      }
    }
  }

  if (include.segments) {
    const segments = segmentsInfo || []

    rows.forEach((member) => {
      member.segments = (memberSegments.find((i) => i.memberId === member.id)?.segments || [])
        .map((segment) => {
          const segmentInfo = segments.find((s) => s.id === segment.segmentId)

          if (include.onlySubProjects && segmentInfo?.type !== SegmentType.SUB_PROJECT) {
            return null
          }

          return {
            id: segment.segmentId,
            name: segmentInfo?.name,
            activityCount: segment.activityCount,
          }
        })
        .filter(Boolean)
    })
  }

  if (include.maintainers) {
    const groupedMaintainers = groupBy(maintainerRoles, (m) => m.memberId)
    rows.forEach((member) => {
      member.maintainerRoles = (groupedMaintainers.get(member.id) || []).map((role) => {
        const segmentInfo = maintainerSegmentsInfo.find((s) => s.id === role.segmentId)
        return {
          ...role,
          segmentName: segmentInfo?.name,
        }
      })
    })
  }

  if (include.identities) {
    rows.forEach((member) => {
      const memberIdentities = identities.find((i) => i.memberId === member.id)?.identities || []

      member.identities = memberIdentities.map((identity) => ({
        type: identity.type,
        value: identity.value,
        platform: identity.platform,
        verified: identity.verified,
      }))
    })
  }

  for (const member of rows) {
    if (member.attributes) {
      // Always include default attributes for optimization
      const { isBot, jobTitle, avatarUrl, isTeamMember } = member.attributes

      const defaultAttributes = {
        ...(isBot !== undefined && { isBot }),
        ...(jobTitle !== undefined && { jobTitle }),
        ...(avatarUrl !== undefined && { avatarUrl }),
        ...(isTeamMember !== undefined && { isTeamMember }),
      }

      if (includeAllAttributes) {
        // When includeAllAttributes is true, add additional attributes to prevent data loss during updates
        const { bio, url, company, location, isHireable, websiteUrl } = member.attributes

        member.attributes = {
          ...defaultAttributes,
          ...(bio !== undefined && { bio }),
          ...(url !== undefined && { url }),
          ...(company !== undefined && { company }),
          ...(location !== undefined && { location }),
          ...(isHireable !== undefined && { isHireable }),
          ...(websiteUrl !== undefined && { websiteUrl }),
        }
      } else {
        // Default behavior: only commonly used attributes for list views
        member.attributes = defaultAttributes
      }
    }
  }

  const result = { rows, count, limit, offset }

  await Promise.all([
    cache.set(cacheKey, result, 21600),
    cache.setCount(countCacheKey, count, 21600),
  ])

  return result
}

async function refreshCacheInBackground(
  qx: QueryExecutor,
  redis: RedisClient,
  cacheKey: string,
  params: IQueryMembersAdvancedParams,
  countOnly = false,
): Promise<void> {
  const label = countOnly ? 'count cache' : 'query cache'

  // Same lock (same key, same acquireLock/releaseLock primitive) that the synchronous
  // cache-miss path takes via withSingleFlight — a single non-blocking attempt (0s wait)
  // since this is best-effort background work: if the miss path (or another background
  // refresh) already holds it, just skip rather than duplicate the query. Sharing the
  // lock is what stops a hit-triggered refresh and a miss-triggered compute from ever
  // running the same heavy query concurrently for the same cache key.
  const token = generateUUIDv4()
  try {
    await acquireLock(redis, cacheKey, token, COMPUTE_LOCK_TTL_SECONDS, 0)
  } catch (error) {
    if (error instanceof TimeoutError) {
      log.debug(
        { cacheKey },
        `Members advanced ${label} refresh already in progress — skipping duplicate`,
      )
    } else {
      log.warn({ cacheKey, err: error }, `Members advanced ${label} refresh lock unavailable`)
    }
    return
  }

  try {
    log.info({ cacheKey }, `Members advanced ${label} background refresh started`)
    await executeQuery(qx, redis, cacheKey, countOnly ? { ...params, countOnly: true } : params)
    log.info({ cacheKey }, `Members advanced ${label} background refresh completed`)
  } catch (error) {
    log.warn({ cacheKey, err: error }, `Members advanced ${label} background refresh failed`)
  } finally {
    await releaseLock(redis, cacheKey, token)
  }
}

function refreshCountCacheInBackground(
  qx: QueryExecutor,
  redis: RedisClient,
  cacheKey: string,
  params: IQueryMembersAdvancedParams,
): Promise<void> {
  return refreshCacheInBackground(qx, redis, cacheKey, params, true)
}

export interface IMemberSearchResult {
  id: string
  displayName: string
  attributes: { avatarUrl?: Record<string, string> }
}

export async function searchMembersByNameOrIdentity(
  qx: QueryExecutor,
  search: string,
  limit: number,
): Promise<IMemberSearchResult[]> {
  const term = search?.trim().toLowerCase() ?? ''

  // Without 3 consecutive letters/digits the trigram index on lower("displayName") can't be used,
  // so the search falls back to a full scan.
  if (!/[\p{L}\p{N}]{3}/u.test(term)) {
    return []
  }

  return qx.select(
    `
      WITH matches AS (
        (
          SELECT m.id
          FROM members m
          WHERE LOWER(m."displayName") LIKE $(pattern)
            AND m."deletedAt" IS NULL
            AND COALESCE((m.attributes -> 'isBot' ->> 'default')::BOOLEAN, FALSE) IS NOT TRUE
            AND COALESCE((m.attributes -> 'isOrganization' ->> 'default')::BOOLEAN, FALSE) IS NOT TRUE
          LIMIT $(limit)
        )
        UNION
        SELECT mi."memberId"
        FROM "memberIdentities" mi
        WHERE LOWER(mi.value) = $(term)
          AND mi."deletedAt" IS NULL
      )
      SELECT
        m.id,
        m."displayName",
        jsonb_build_object('avatarUrl', m.attributes -> 'avatarUrl') AS attributes
      FROM matches
      JOIN members m ON m.id = matches.id
      WHERE m."deletedAt" IS NULL
        AND COALESCE((m.attributes -> 'isBot' ->> 'default')::BOOLEAN, FALSE) IS NOT TRUE
        AND COALESCE((m.attributes -> 'isOrganization' ->> 'default')::BOOLEAN, FALSE) IS NOT TRUE
    `,
    { pattern: `%${term.replace(/[\\%_]/g, '\\$&')}%`, term, limit },
  )
}

export async function queryMembers<T extends MemberField>(
  qx: QueryExecutor,
  opts: QueryOptions<T>,
): Promise<QueryResult<T>[]> {
  return queryTable(qx, 'members', Object.values(MemberField), opts)
}

export async function findMemberById<T extends MemberField>(
  qx: QueryExecutor,
  memberId: string,
  fields: T[],
): Promise<QueryResult<T>> {
  return queryTableById(qx, 'members', Object.values(MemberField), memberId, fields)
}

export async function fetchMembersForSearchSync(
  qx: QueryExecutor,
  limit: number,
  afterId?: string,
): Promise<IMemberBaseForMergeSuggestions[]> {
  return qx.select(
    `
      SELECT m.id, m."displayName", m.attributes
      FROM members m
      WHERE m."deletedAt" IS NULL
        ${afterId ? 'AND m.id > $(afterId)' : ''}
        AND EXISTS (
          SELECT 1 FROM "memberIdentities" mi
          WHERE mi."memberId" = m.id AND mi."deletedAt" IS NULL
        )
        AND (
          m."manuallyCreated"
          OR EXISTS (SELECT 1 FROM "activityRelations" ar WHERE ar."memberId" = m.id)
        )
      ORDER BY m.id
      LIMIT $(limit)
    `,
    { limit, afterId },
  )
}

export async function moveAffiliationsBetweenMembers(
  qx: QueryExecutor,
  fromMemberId: string,
  toMemberId: string,
): Promise<void> {
  await qx.result(
    `
      update "memberSegmentAffiliations"
      set "memberId" = $(toMemberId)
      where
        "memberId" = $(fromMemberId)
    `,
    {
      fromMemberId,
      toMemberId,
    },
  )
}

export async function updateMember(
  qx: QueryExecutor,
  id: string,
  data: MemberUpdateInput,
): Promise<MemberRow | undefined> {
  // Only allow updating columns that actually exist in the `members` table.
  // This prevents runtime SQL errors when higher-level code passes extra fields
  // (e.g. `affiliations`, `tags`, `tasks`, etc.) that are not actually columns.
  const memberColumns = new Set<string>(Object.values(MemberField))

  const dbData: Record<string, unknown> = {}
  for (const [key, value] of Object.entries(data)) {
    // we shouldn't update id
    if (key === 'id') {
      continue
    }

    if (memberColumns.has(key)) {
      dbData[key] = value
    }
  }

  const keys = Object.keys(dbData)
  if (keys.length === 0) {
    return undefined
  }

  if (typeof dbData.displayName === 'string' && dbData.displayName) {
    dbData.displayName = normalizeDisplayName(dbData.displayName)
  }

  if (Array.isArray(dbData.contributions)) {
    // Stringify array for JSONB column (pg-promise treats JS arrays as text[] by default)
    dbData.contributions = JSON.stringify(dbData.contributions)
  }

  const dbInstance = getDbInstance()

  const changed = keys.map((key) => `"${key}" is distinct from $(${key})`).join(' or ')

  keys.push('updatedAt')
  // construct custom column set
  const dynamicColumnSet = new dbInstance.helpers.ColumnSet(keys, {
    table: {
      table: 'members',
    },
  })

  const updatedAt = new Date()

  const prepared = prepareForModification(
    {
      ...dbData,
      updatedAt,
    },
    dynamicColumnSet,
  )
  const query = dbInstance.helpers.update(prepared, dynamicColumnSet)

  const params = { ...prepared, id }
  const condition = formatSql(
    `where id = $(id) and "updatedAt" < $(updatedAt) and (${changed})`,
    params,
  )
  const unchanged = formatSql(`select * from members where id = $(id) and not (${changed})`, params)

  return qx.selectOneOrNone(
    `with updated as (${query} ${condition} returning *) select * from updated union all ${unchanged}`,
  )
}

export async function createMember(qx: QueryExecutor, data: MemberDbInsert): Promise<MemberDbRow> {
  const id = data.id ?? generateUUIDv1()
  const ts = new Date()
  const dbInstance = getDbInstance()

  const dbData: Record<string, unknown> = {
    ...data,
    id,
    manuallyCreated: data.manuallyCreated ?? false,
    tenantId: DEFAULT_TENANT_ID,
    createdAt: ts,
    updatedAt: ts,
  }

  // Omit unset columns so Postgres DEFAULT applies (listing a column with
  // undefined/null bypasses DEFAULT and inserts NULL instead).
  const columns = MEMBER_INSERT_COLUMNS.filter((column) => dbData[column] !== undefined)

  const columnSet = new dbInstance.helpers.ColumnSet(columns, {
    table: {
      table: 'members',
    },
  })

  if (Array.isArray(dbData.contributions)) {
    dbData.contributions = JSON.stringify(dbData.contributions)
  }

  const prepared = prepareForModification(dbData, columnSet)

  const query = dbInstance.helpers.insert(prepared, columnSet)
  return qx.selectOne(`${query} returning *`)
}
