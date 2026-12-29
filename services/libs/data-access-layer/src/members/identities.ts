import { DEFAULT_TENANT_ID, generateUUIDv1, normalizeMemberIdentityValue } from '@crowd/common'
import {
  IMemberIdentity,
  MemberIdentityDbInsert,
  MemberIdentityDbRow,
  MemberIdentityType,
  PlatformType,
  UpdateMemberIdentity,
} from '@crowd/types'

import { MEMBER_SELECT_COLUMNS } from '../members/base'
import { IDbMember } from '../old/apps/data_sink_worker/repo/member.data'
import { QueryExecutor } from '../queryExecutor'
import { SQL_NOW, prepareBulkInsert } from '../utils'
import { touchMembersUpdatedAt } from './others'

export async function fetchMemberIdentities(
  qx: QueryExecutor,
  memberId: string,
): Promise<IMemberIdentity[]> {
  return qx.select(
    `
      SELECT *
      FROM "memberIdentities"
      WHERE "memberId" = $(memberId)
        AND "deletedAt" is null
    `,
    {
      memberId,
    },
  )
}

export async function fetchManyMemberIdentities(
  qx: QueryExecutor,
  memberIds: string[],
): Promise<{ memberId: string; identities: IMemberIdentity[] }[]> {
  return qx.select(
    `
      SELECT
          mi."memberId",
          JSONB_AGG(mi ORDER BY mi."createdAt") AS "identities"
      FROM "memberIdentities" mi
      WHERE mi."memberId" IN ($(memberIds:csv))
        AND mi."deletedAt" is null
      GROUP BY mi."memberId"
    `,
    {
      memberIds,
    },
  )
}

interface FindMemberIdentityConflictParams {
  value: IMemberIdentity['value']
  platform: IMemberIdentity['platform']
  type: IMemberIdentity['type']
  excludeMemberId?: string
}

export async function findMemberIdentityConflict(
  qx: QueryExecutor,
  params: FindMemberIdentityConflictParams,
): Promise<{ id: string; memberId: string } | null> {
  return qx.selectOneOrNone(
    `
      select id, "memberId"
      from "memberIdentities"
      where platform = $(platform)
        and type = $(type)
        and lower(value) = lower($(value))
        and "deletedAt" is null
        ${params.excludeMemberId ? 'and "memberId" <> $(excludeMemberId)' : ''}
      limit 1;
    `,
    params,
  )
}

export async function findMemberIdentityById(
  qx: QueryExecutor,
  memberId: string,
  id: string,
): Promise<IMemberIdentity | null> {
  const res: IMemberIdentity[] = await qx.select(
    `
        SELECT *
        FROM "memberIdentities"
        WHERE "id" = $(id) 
          AND "memberId" = $(memberId)
          AND "deletedAt" is null;
    `,
    {
      id,
      memberId,
    },
  )

  return res.length > 0 ? res[0] : null
}

export async function findMemberIdentitiesByValue(
  qx: QueryExecutor,
  memberId: string,
  value: string,
  filter: { type?: MemberIdentityType },
): Promise<IMemberIdentity[]> {
  return qx.select(
    `
        select *
        from "memberIdentities"
        where lower(value) = lower($(value))
          and "memberId" = $(memberId)
          and "deletedAt" is null
        ${filter.type ? 'and type = $(type)' : ''}
    `,
    { value, memberId, type: filter.type },
  )
}

const UPDATABLE_IDENTITY_FIELDS: ReadonlyArray<keyof UpdateMemberIdentity> = [
  'platform',
  'value',
  'type',
  'verified',
  'verifiedBy',
  'source',
  'sourceId',
  'integrationId',
]

export async function updateMemberIdentity(
  qx: QueryExecutor,
  memberId: string,
  id: string,
  data: Partial<UpdateMemberIdentity>,
  options: { stampVerifiedAt?: boolean } = {},
): Promise<IMemberIdentity | null> {
  const filtered = Object.fromEntries(
    Object.entries(data).filter(
      ([k, v]) => (UPDATABLE_IDENTITY_FIELDS as readonly string[]).includes(k) && v !== undefined,
    ),
  )

  if (Object.keys(filtered).length === 0) return null

  if (typeof filtered.value === 'string') {
    filtered.value = normalizeMemberIdentityValue(filtered.value)
  }

  const setClause = Object.keys(filtered).map((key) => `"${key}" = $(${key})`)
  setClause.push('"updatedAt" = now()')

  if (filtered.verified === false) {
    setClause.push('"verifiedAt" = NULL')
  } else if (options.stampVerifiedAt && filtered.verified === true) {
    setClause.push('"verifiedAt" = now()')
  }

  const params = { memberId, id, ...filtered }

  const query = `
    UPDATE "memberIdentities"
    SET ${setClause.join(', ')}
    WHERE "memberId" = $(memberId)
      AND "id" = $(id)
      AND "deletedAt" IS NULL
    RETURNING *;
  `

  const row = await qx.selectOneOrNone(query, params)
  if (row) {
    await touchMembersUpdatedAt(qx, [memberId])
  }

  return row
}

export async function deleteMemberIdentity(
  qx: QueryExecutor,
  memberId: string,
  id: string,
): Promise<number> {
  const count = await qx.result(
    `
        UPDATE "memberIdentities" SET "deletedAt" = now()
        WHERE "memberId" = $(memberId) AND "id" = $(id) AND "deletedAt" is null;
    `,
    {
      memberId,
      id,
    },
  )
  if (count > 0) {
    await touchMembersUpdatedAt(qx, [memberId])
  }

  return count
}

export async function moveIdentitiesBetweenMembers(
  qx: QueryExecutor,
  fromMemberId: string,
  toMemberId: string,
  identitiesToMove: IMemberIdentity[],
  identitiesToUpdate: IMemberIdentity[],
): Promise<void> {
  for (const i of identitiesToMove) {
    await moveToNewMember(qx, {
      oldMemberId: fromMemberId,
      newMemberId: toMemberId,
      platform: i.platform,
      value: i.value,
      type: i.type,
    })
  }

  if (identitiesToUpdate.length > 0) {
    for (const i of identitiesToUpdate) {
      // first we remove them from the old member (we can't update and delete at the same time because of a unique index where only one identity can have a verified type:value combination for a tenant, member and platform)
      await deleteMemberIdentities(qx, {
        memberId: fromMemberId,
        platform: i.platform,
        value: i.value,
        type: i.type,
      })

      // then we update verified flag for the identities in the new member
      await updateVerifiedFlag(qx, {
        memberId: toMemberId,
        platform: i.platform,
        value: i.value,
        type: i.type,
        verified: true,
      })
    }
  }
}

export async function findMemberIdByVerifiedIdentity(
  qx: QueryExecutor,
  platform: string,
  value: string,
  type: MemberIdentityType,
): Promise<string | null> {
  const result = await qx.selectOneOrNone(
    `select "memberId" from "memberIdentities"
     where platform = $(platform)
       and lower(value) = lower($(value))
       and type = $(type)
       and verified = true
       and "deletedAt" is null
     limit 1`,
    { platform, value, type },
  )
  return result?.memberId ?? null
}

export async function insertMemberIdentities(
  qx: QueryExecutor,
  identities: MemberIdentityDbInsert[],
  failOnConflict: boolean,
  returnRows: true,
): Promise<MemberIdentityDbRow[]>
export async function insertMemberIdentities(
  qx: QueryExecutor,
  identities: MemberIdentityDbInsert[],
  failOnConflict?: boolean,
  returnRows?: false,
): Promise<number>
export async function insertMemberIdentities(
  qx: QueryExecutor,
  identities: MemberIdentityDbInsert[],
  failOnConflict = false,
  returnRows = false,
): Promise<MemberIdentityDbRow[] | number> {
  if (identities.length === 0) {
    return returnRows ? [] : 0
  }

  const query = prepareBulkInsert(
    'memberIdentities',
    [
      'id',
      'memberId',
      'tenantId',
      'integrationId',
      'platform',
      'source',
      'sourceId',
      'value',
      'type',
      'verified',
      'verifiedBy',
      'verifiedAt',
    ],
    identities.map((i) => ({
      ...i,
      id: i.id || generateUUIDv1(),
      tenantId: DEFAULT_TENANT_ID,
      value: normalizeMemberIdentityValue(i.value),
      verifiedAt: i.stampVerifiedAt ? SQL_NOW : null,
    })),
    failOnConflict ? undefined : 'DO NOTHING',
    returnRows,
  )

  let memberIds: string[] = []
  let rows: MemberIdentityDbRow[] = []
  let count = 0

  if (returnRows) {
    rows = await qx.select(query)
    memberIds = rows.map((row) => row.memberId)
  } else {
    count = await qx.result(query)
    if (count > 0) {
      memberIds = identities.map((identity) => identity.memberId)
    }
  }

  await touchMembersUpdatedAt(qx, memberIds)

  return returnRows ? rows : count
}

export async function moveToNewMember(
  qx: QueryExecutor,
  p: {
    oldMemberId: string
    newMemberId: string
    platform: string
    value: string
    type: MemberIdentityType
  },
) {
  const rowCount = await qx.result(
    `
      update "memberIdentities"
      set
        "memberId" = $(newMemberId)
      where
        "memberId" = $(oldMemberId) and
        platform = $(platform) and
        value = $(value) and
        type = $(type) and
        "deletedAt" is null;
    `,
    p,
  )

  if (rowCount !== 1) {
    throw new Error(
      `Expected 1 row to be updated, but got ${rowCount} when moving identity from ${p.oldMemberId} to ${p.newMemberId}!`,
    )
  }

  await touchMembersUpdatedAt(qx, [p.oldMemberId, p.newMemberId])

  return rowCount
}

export async function deleteMemberIdentitiesByCombinations(
  qx: QueryExecutor,
  p: {
    memberId: string
    platforms: string[]
    values: string[]
    types: MemberIdentityType[]
  },
) {
  const count = await qx.result(
    `
      update "memberIdentities" set "deletedAt" = now()
      where ("memberId", platform, value, type) in
            (select mi."memberId", mi.platform, mi.value, mi.type
            from "memberIdentities" mi
                      join (select $(memberId)::uuid            as memberid,
                                  unnest($(platforms)::text[]) as platform,
                                  unnest($(values)::text[]) as value,
                                  unnest($(types)::text[]) as type) as combinations
                          on mi."memberId" = combinations.memberid
                              and mi.platform = combinations.platform
                              and mi.value = combinations.value
                              and mi.type = combinations.type
                              and mi."deletedAt" is null);
    `,
    {
      memberId: p.memberId,
      platforms: `{${p.platforms.join(',')}}`,
      values: `{${p.values.join(',')}}`,
      types: `{${p.types.join(',')}}`,
    },
  )
  if (count > 0) {
    await touchMembersUpdatedAt(qx, [p.memberId])
  }

  return count
}

export async function updateVerifiedFlag(
  qx: QueryExecutor,
  p: {
    memberId: string
    platform: string
    value: string
    type: MemberIdentityType
    verified: boolean
  },
) {
  const count = await qx.result(
    `
      update "memberIdentities"
      set verified = $(verified),
        "verifiedAt" = case when $(verified) then "verifiedAt" else null end
      where
        "memberId" = $(memberId) and
        platform = $(platform) and
        lower(value) = lower($(value)) and
        type = $(type) and
        verified is distinct from $(verified) and
        "deletedAt" is null
    `,
    p,
  )
  if (count > 0) {
    await touchMembersUpdatedAt(qx, [p.memberId])
  }

  return count
}

export async function deleteMemberIdentities(
  qx: QueryExecutor,
  p: { memberId: string; value: string; type: MemberIdentityType; platform: string },
) {
  const count = await qx.result(
    `
      update "memberIdentities" set "deletedAt" = now()
      where "memberId" = $(memberId)
        and platform = $(platform)
        and lower(value) = lower($(value))
        and type = $(type)
        and "deletedAt" is null;
    `,
    p,
  )
  if (count > 0) {
    await touchMembersUpdatedAt(qx, [p.memberId])
  }

  return count
}

export async function deleteManyMemberIdentities(
  qx: QueryExecutor,
  {
    memberId,
    identities,
  }: {
    memberId: string
    identities: {
      platform: string
      value: string
      type: MemberIdentityType
    }[]
  },
) {
  const identityTuples = identities
    .map((_, i) => `($(platform_${i}), $(value_${i}), $(type_${i}))`)
    .join(', ')

  const data: Record<string, string> = { memberId }
  identities.forEach((identity, i) => {
    data[`platform_${i}`] = identity.platform
    data[`value_${i}`] = identity.value
    data[`type_${i}`] = identity.type
  })

  const count = await qx.result(
    `
      update "memberIdentities" set "deletedAt" = now()
      where "memberId" = $(memberId) and
      (platform, value, type) in (${identityTuples}) and "deletedAt" is null;
    `,
    data,
  )
  if (count > 0) {
    await touchMembersUpdatedAt(qx, [memberId])
  }

  return count
}

export async function findAlreadyExistingVerifiedIdentities(
  qx: QueryExecutor,
  p: { identities: IMemberIdentity[] },
): Promise<IMemberIdentity[]> {
  if (p.identities.length === 0) {
    return []
  }

  const valuesClause = p.identities
    .map((_, i) => `($(platform_${i}), $(type_${i}), $(value_${i}))`)
    .join(', ')

  const data: Record<string, string> = {}
  p.identities.forEach((identity, i) => {
    data[`platform_${i}`] = identity.platform
    data[`type_${i}`] = identity.type
    data[`value_${i}`] = identity.value.toLowerCase()
  })

  return qx.select(
    `
    with input_identities (platform, type, value_lower) as (
      values ${valuesClause}
    )
    select mi.*
    from "memberIdentities" mi
    inner join input_identities i
      on mi.platform = i.platform
      and mi.type = i.type
      and lower(mi.value) = i.value_lower
    where mi."deletedAt" is null
    `,
    data,
  )
}

export async function findMembersByVerifiedEmails(
  qx: QueryExecutor,
  emails: string[],
): Promise<Map<string, IDbMember>> {
  if (emails.length === 0) {
    return new Map()
  }

  const emailsArray = emails.map((_, i) => `$(email_${i})`).join(', ')

  const data: Record<string, string> = {
    type: MemberIdentityType.EMAIL,
  }

  emails.forEach((email, i) => {
    data[`email_${i}`] = email.toLowerCase()
  })

  const results = await qx.select(
    `
    select distinct on (lower(mi.value))
      lower(mi.value) as "identityValue", ${MEMBER_SELECT_COLUMNS.map((c) => `m."${c}"`).join(', ')}
    from "memberIdentities" mi
    inner join "members" m on m.id = mi."memberId"
    where mi.verified = true
      and mi.type = $(type)
      and mi."deletedAt" is null
      and lower(mi.value) = any(array[${emailsArray}])
    order by lower(mi.value), m."createdAt"
  `,
    data,
  )

  const resultMap = new Map<string, IDbMember>()

  for (const result of results) {
    resultMap.set(result.identityValue, result)
  }

  return resultMap
}

export interface IVerifiedIdentityMemberRow {
  memberId: string
  displayName: string | null
  type: MemberIdentityType
  value: string
}

export async function findVerifiedMembersByIdentities(
  qx: QueryExecutor,
  identities: { githubLogins: string[]; emails: string[] },
): Promise<IVerifiedIdentityMemberRow[]> {
  const githubLogins = identities.githubLogins.map((v) => v.toLowerCase())
  const emails = identities.emails.map((v) => v.toLowerCase())

  const selects: string[] = []
  if (githubLogins.length > 0) {
    selects.push(`
      SELECT DISTINCT mi."memberId", m."displayName", mi.type, lower(mi.value) AS value
      FROM "memberIdentities" mi
      JOIN members m ON m.id = mi."memberId" AND m."deletedAt" IS NULL
      WHERE mi.platform = $(githubPlatform)
        AND mi.type = $(usernameType)
        AND mi.verified = true
        AND mi."deletedAt" IS NULL
        AND lower(mi.value) IN ($(githubLogins:csv))
    `)
  }
  if (emails.length > 0) {
    selects.push(`
      SELECT DISTINCT mi."memberId", m."displayName", mi.type, lower(mi.value) AS value
      FROM "memberIdentities" mi
      JOIN members m ON m.id = mi."memberId" AND m."deletedAt" IS NULL
      WHERE mi.type = $(emailType)
        AND mi.verified = true
        AND mi."deletedAt" IS NULL
        AND lower(mi.value) IN ($(emails:csv))
    `)
  }
  if (selects.length === 0) return []

  return qx.select(selects.join(' UNION ALL '), {
    githubPlatform: PlatformType.GITHUB,
    usernameType: MemberIdentityType.USERNAME,
    emailType: MemberIdentityType.EMAIL,
    githubLogins,
    emails,
  })
}

export async function findMembersByVerifiedUsernames(
  qx: QueryExecutor,
  params: { segmentId: string; platform: string; username: string }[],
): Promise<Map<{ platform: string; value: string }, IDbMember>> {
  if (params.length === 0) {
    return new Map()
  }

  const valuesClause = params.map((_, i) => `($(platform_${i}), $(username_${i}))`).join(', ')

  const data: Record<string, string> = {
    type: MemberIdentityType.USERNAME,
  }

  params.forEach((param, i) => {
    data[`platform_${i}`] = param.platform
    data[`username_${i}`] = param.username.toLowerCase()
  })

  const results = await qx.select(
    `
      with input_identities (platform, value_lower) as (
        values ${valuesClause}
      )
      select mi.platform as "identityPlatform", mi.value as "identityValue", ${MEMBER_SELECT_COLUMNS.map((c) => `m."${c}"`).join(', ')}
      from "memberIdentities" mi
      inner join input_identities i
        on mi.platform = i.platform
        and lower(mi.value) = i.value_lower
      inner join "members" m on m.id = mi."memberId"
      where mi.verified = true
        and mi.type = $(type)
        and mi."deletedAt" is null
      limit ${params.length}
    `,
    data,
  )

  const resultMap = new Map<{ platform: string; value: string }, IDbMember>()

  for (const result of results) {
    resultMap.set({ platform: result.identityPlatform, value: result.identityValue }, result)
  }

  return resultMap
}

export async function findMembersByIdentities(
  qx: QueryExecutor,
  identities: IMemberIdentity[],
  memberIdToIgnore?: string,
  onlyVerified = false,
): Promise<Map<string, string>> {
  // eslint-disable-next-line @typescript-eslint/no-explicit-any
  const params: any = {}

  const conditions: string[] = []
  if (memberIdToIgnore) {
    conditions.push('mi."memberId" <> $(memberIdToIgnore)')
    params.memberIdToIgnore = memberIdToIgnore
  }

  if (onlyVerified) {
    conditions.push('mi.verified = true')
  }

  if (identities.length === 0) {
    return new Map()
  }

  const identityTuples = identities.map((identity, i) => {
    params[`ip${i}`] = identity.platform
    params[`iv${i}`] = identity.value.trim()
    params[`it${i}`] = identity.type
    return `($(ip${i}), $(iv${i}), $(it${i}))`
  })
  const identityParams = identityTuples.join(', ')

  const result: { memberId: string; platform: string; value: string; type: string }[] =
    await qx.select(
      `
    with input_identities (platform, value, type) as (
      values ${identityParams}
    )
    select "memberId", i.platform, i.value, i.type
    from "memberIdentities" mi
      inner join input_identities i
        on mi.platform = i.platform
        and lower(mi.value) = lower(i.value)
        and mi.type = i.type
        and mi."deletedAt" is null
    ${conditions.length > 0 ? `where ${conditions.join(' and ')}` : ''}
  `,
      params,
    )

  const resultMap = new Map<string, string>()
  result.forEach((row) => {
    resultMap.set(`${row.platform}:${row.type}:${row.value}`, row.memberId)
  })

  return resultMap
}

export async function findIdentitiesForMembers(
  qx: QueryExecutor,
  memberIds: string[],
): Promise<Map<string, IMemberIdentity[]>> {
  const resultMap = new Map<string, IMemberIdentity[]>()

  const results: IMemberIdentity[] = await qx.select(
    `
      select * from "memberIdentities"
      where "memberId" in ($(memberIds:csv))
        and "deletedAt" is null
    `,
    {
      memberIds,
    },
  )

  for (const memberId of memberIds) {
    const identities = results.filter((r) => r.memberId === memberId)
    resultMap.set(memberId, identities)
  }

  return resultMap
}

/**
 * Retrieve member IDs matching any of the given identities.
 */
export async function findMemberIdsByIdentities(
  qx: QueryExecutor,
  identities: Partial<IMemberIdentity>[],
): Promise<string[]> {
  if (!identities.length) return []

  const conditions: string[] = []
  const params: Record<string, string> = {}

  identities.forEach((identity, i) => {
    const parts: string[] = []

    Object.entries(identity).forEach(([key, value]) => {
      if (value == null) return

      const paramName = `${key}_${i}`

      // Special handling: lowercase 'value' for case-insensitive match
      if (key === 'value') {
        parts.push(`lower(mi.${key}) = $(${paramName})`)
        params[paramName] = (value as string).toLowerCase()
      } else {
        parts.push(`mi.${key} = $(${paramName})`)
        params[paramName] = value as string
      }
    })

    if (parts.length > 0) {
      conditions.push(`(${parts.join(' AND ')})`)
    }
  })

  if (!conditions.length) return []

  const result: { memberId: string }[] = await qx.select(
    `
      SELECT DISTINCT mi."memberId"
      FROM "memberIdentities" mi
      WHERE mi."deletedAt" IS NULL
        AND (${conditions.join(' OR ')})
  `,
    params,
  )

  return result.map((r) => r.memberId)
}

export interface IDevStatsMemberRow {
  githubHandle: string
  memberId: string
  displayName: string | null
}

export async function findMembersByGithubHandles(
  qx: QueryExecutor,
  lowercasedHandles: string[],
): Promise<IDevStatsMemberRow[]> {
  return qx.select(
    `
      SELECT
        mi.value       AS "githubHandle",
        mi."memberId",
        m."displayName"
      FROM "memberIdentities" mi
      JOIN members m ON m.id = mi."memberId"
      WHERE mi.platform = $(platform)
        AND mi.type     = $(type)
        AND mi.verified = true
        AND lower(mi.value) IN ($(lowercasedHandles:csv))
        AND mi."deletedAt" IS NULL
        AND m."deletedAt"  IS NULL
    `,
    {
      platform: PlatformType.GITHUB,
      type: MemberIdentityType.USERNAME,
      lowercasedHandles,
    },
  )
}

export interface IGithubProfileCompanyRow {
  githubHandle: string
  company: string
}

export async function findGithubProfileCompaniesByHandles(
  qx: QueryExecutor,
  lowercasedHandles: string[],
): Promise<IGithubProfileCompanyRow[]> {
  if (lowercasedHandles.length === 0) return []
  return qx.select(
    `
      SELECT
        lower(mi.value)                     AS "githubHandle",
        m.attributes->'company'->>'github'  AS company
      FROM "memberIdentities" mi
      JOIN members m ON m.id = mi."memberId"
      WHERE mi.platform = $(platform)
        AND mi.type     = $(type)
        AND mi.verified = true
        AND lower(mi.value) IN ($(lowercasedHandles:csv))
        AND mi."deletedAt" IS NULL
        AND m."deletedAt"  IS NULL
        AND nullif(trim(m.attributes->'company'->>'github'), '') IS NOT NULL
    `,
    {
      platform: PlatformType.GITHUB,
      type: MemberIdentityType.USERNAME,
      lowercasedHandles,
    },
  )
}

export async function findResolvableEmailsForMembers(
  qx: QueryExecutor,
  memberIds: string[],
): Promise<{ memberId: string; email: string; verified: boolean }[]> {
  if (memberIds.length === 0) return []
  return qx.select(
    `
      WITH emails AS (
        SELECT "memberId", lower(value) AS email, bool_or(verified) AS verified
        FROM "memberIdentities"
        WHERE "memberId" IN ($(memberIds:csv))
          AND type = $(emailType)
          AND value NOT ILIKE '%@users.noreply.github.com'
          AND "deletedAt" IS NULL
        GROUP BY "memberId", lower(value)
      ),
      "usernameTwins" AS (
        SELECT "memberId", lower(value) AS email
        FROM "memberIdentities"
        WHERE "memberId" IN ($(memberIds:csv))
          AND type = $(usernameType)
          AND verified = true
          AND "deletedAt" IS NULL
      )
      SELECT
        e."memberId",
        e.email,
        (e.verified OR t.email IS NOT NULL) AS verified
      FROM emails e
      LEFT JOIN "usernameTwins" t ON t."memberId" = e."memberId" AND t.email = e.email
    `,
    {
      memberIds,
      emailType: MemberIdentityType.EMAIL,
      usernameType: MemberIdentityType.USERNAME,
    },
  )
}

export async function findVerifiedEmailsByMemberIds(
  qx: QueryExecutor,
  memberIds: string[],
): Promise<{ memberId: string; email: string }[]> {
  return qx.select(
    `
      SELECT "memberId", value AS email
      FROM "memberIdentities"
      WHERE "memberId" IN ($(memberIds:csv))
        AND type       = $(type)
        AND verified   = true
        AND "deletedAt" IS NULL
    `,
    {
      memberIds,
      type: MemberIdentityType.EMAIL,
    },
  )
}
