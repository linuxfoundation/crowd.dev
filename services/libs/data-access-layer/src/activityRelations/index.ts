import { RawQueryParser } from '@crowd/common'
import { getServiceChildLogger } from '@crowd/logging'
import { IEnrichableMemberIdentityActivityAggregate, PageData } from '@crowd/types'

import { QueryExecutor } from '../queryExecutor'
import {
  IActivityRelationColumn,
  IActivityRelationDedupKey,
  IDbActivityRelation,
  IQueryActivityRelationsParameters,
} from './types'

const ALL_ACTIVITY_RELATION_COLUMNS: IActivityRelationColumn[] = [
  'activityId',
  'memberId',
  'objectMemberId',
  'organizationId',
  'conversationId',
  'parentId',
  'segmentId',
  'platform',
  'username',
  'objectMemberUsername',
  'sourceId',
  'sourceParentId',
  'type',
  'timestamp',
  'channel',
  'sentimentScore',
  'gitInsertions',
  'gitDeletions',
  'score',
  'pullRequestReviewState',
]

const logger = getServiceChildLogger('activityRelations')

export async function queryActivityRelations(
  qx: QueryExecutor,
  arg: IQueryActivityRelationsParameters,
  columns: IActivityRelationColumn[] = ALL_ACTIVITY_RELATION_COLUMNS,
): Promise<PageData<IDbActivityRelation>> {
  // Set defaults
  arg.filter = arg.filter || {}
  arg.orderBy =
    arg.orderBy && arg.orderBy.length > 0 ? arg.orderBy.filter((o) => o.trim().length > 0) : []
  arg.orderBy = arg.orderBy.length > 0 ? arg.orderBy : ['timestamp_DESC']
  arg.offset = arg.offset || 0
  arg.limit = arg.limit || 20
  arg.countOnly = arg.countOnly || false

  // Clean up empty conversationId arrays
  if (arg.filter.and) {
    for (const f of arg.filter.and) {
      if (f.conversationId && f.conversationId.in && f.conversationId.in.length === 0) {
        delete f.conversationId
      }
    }
  }

  // Parse orderBy entries
  const parsedOrderBys = arg.orderBy.map((orderByPart) => {
    const [column, dir] = orderByPart.split('_')
    const direction = dir?.toLowerCase()

    if (!columns.includes(column as IActivityRelationColumn)) {
      throw new Error(`Cannot order by column '${column}' that is not selected`)
    }

    if (!['asc', 'desc'].includes(direction)) {
      throw new Error(`Invalid sort direction: ${direction} for column: ${column}`)
    }

    return { column, direction }
  })

  const orderByString = parsedOrderBys.map((o) => `ar."${o.column}" ${o.direction}`).join(', ')

  const params: Record<string, unknown> = {
    segmentIds: arg.segmentIds,
  }

  const ACTIVITY_RELATIONS_QUERY_FILTER_COLUMN_MAP = new Map(
    ALL_ACTIVITY_RELATION_COLUMNS.map((col) => [col, `ar."${col}"`]),
  )

  let whereClause = RawQueryParser.parseFilters(
    arg.filter,
    ACTIVITY_RELATIONS_QUERY_FILTER_COLUMN_MAP,
    [],
    params,
    { pgPromiseFormat: true },
  )

  if (whereClause.trim().length === 0) {
    whereClause = '1=1'
  }

  if (arg.segmentIds && arg.segmentIds.length > 0) {
    whereClause += ` and ar."segmentId" in ($(segmentIds:csv))`
  } else {
    logger.warn('No segmentIds filter provided, querying all segments!')
  }

  let baseQuery = `
    from "activityRelations" ar
    where ${whereClause}
  `

  if (arg.groupBy) {
    baseQuery += ` group by ar."${arg.groupBy}"`
  }

  const countQuery = `
    select count(*) as count ${baseQuery}
  `

  if (arg.countOnly) {
    const countResults = await qx.select(countQuery, params)

    return {
      rows: [],
      count: Number(countResults[0]?.count || 0),
      limit: arg.limit,
      offset: arg.offset,
    }
  }

  const columnString = columns.map((c) => `ar."${c}"`).join(', ')

  let query = `
    select ${columnString}
    ${baseQuery}
    order by ${orderByString}
  `

  if (!arg.noLimit || arg.limit > 0) {
    query += ` limit $(limit) offset $(offset)`

    params.limit = arg.limit
    params.offset = arg.offset
  }

  // Execute both queries in parallel
  const [results, countResults] = await Promise.all([
    qx.select(query, params),
    arg.noCount ? Promise.resolve([{ count: 0 }]) : qx.select(countQuery, params),
  ])

  return {
    rows: results,
    count: Number(countResults[0]?.count || 0),
    limit: arg.limit,
    offset: arg.offset,
  }
}

export async function findActivityRelationsByDedupKeys(
  qx: QueryExecutor,
  keys: IActivityRelationDedupKey[],
): Promise<IDbActivityRelation[]> {
  if (keys.length === 0) {
    return []
  }

  const columns = ALL_ACTIVITY_RELATION_COLUMNS.map((c) => `ar."${c}"`).join(', ')

  // A NULL channel is matched with "is not distinct from". The partial unique index on NULL-channel
  // keys keeps one row per key; distinct on still returns the latest copy if two ever exist.
  return qx.select(
    `
      select distinct on (k.ts, k.platform, k.type, k."sourceId", k.channel, k."segmentId") ${columns}
      from unnest(
        $(timestamps)::timestamptz[],
        $(platforms)::text[],
        $(types)::text[],
        $(sourceIds)::text[],
        $(channels)::text[],
        $(segmentIds)::uuid[]
      ) as k(ts, platform, type, "sourceId", channel, "segmentId")
      join "activityRelations" ar
        on ar."timestamp" = k.ts
        and ar.platform = k.platform
        and ar.type = k.type
        and ar."sourceId" = k."sourceId"
        and ar."segmentId" = k."segmentId"
        and ar.channel is not distinct from k.channel
      order by
        k.ts, k.platform, k.type, k."sourceId", k.channel, k."segmentId",
        ar."updatedAt" desc,
        ar."createdAt" desc,
        ar."activityId" desc
    `,
    {
      timestamps: keys.map((k) => k.timestamp),
      platforms: keys.map((k) => k.platform),
      types: keys.map((k) => k.type),
      sourceIds: keys.map((k) => k.sourceId),
      channels: keys.map((k) => k.channel),
      segmentIds: keys.map((k) => k.segmentId),
    },
  )
}

export type IActivityRelationChannelKey = Omit<IActivityRelationDedupKey, 'channel'>

export interface IActivityRelationChannel extends IActivityRelationChannelKey {
  channel: string | null
}

// The dedup key without the channel, for callers whose channel may differ from the stored one.
// Its columns lead the unique dedup index, so this stays an index lookup; oldest row first.
export async function findActivityRelationChannels(
  qx: QueryExecutor,
  keys: IActivityRelationChannelKey[],
): Promise<IActivityRelationChannel[]> {
  if (keys.length === 0) {
    return []
  }

  const rows: (Omit<IActivityRelationChannel, 'timestamp'> & { timestamp: Date })[] =
    await qx.select(
      `
        select ar."timestamp", ar.platform, ar.type, ar."sourceId", ar."segmentId", ar.channel
        from unnest(
          $(timestamps)::timestamptz[],
          $(platforms)::text[],
          $(types)::text[],
          $(sourceIds)::text[],
          $(segmentIds)::uuid[]
        ) as k(ts, platform, type, "sourceId", "segmentId")
        join "activityRelations" ar
          on ar."timestamp" = k.ts
          and ar.platform = k.platform
          and ar.type = k.type
          and ar."sourceId" = k."sourceId"
          and ar."segmentId" = k."segmentId"
        order by ar."createdAt", ar."activityId"
      `,
      {
        timestamps: keys.map((k) => k.timestamp),
        platforms: keys.map((k) => k.platform),
        types: keys.map((k) => k.type),
        sourceIds: keys.map((k) => k.sourceId),
        segmentIds: keys.map((k) => k.segmentId),
      },
    )
  return rows.map((row) => ({ ...row, timestamp: new Date(row.timestamp).toISOString() }))
}

// A concurrent delete shortens the UPDATE but not the selection, so a full selection is what
// says more rows may follow; the UPDATE re-checks the filter on rows that changed meanwhile.
async function updateActivityRelationsInBatches(
  qe: QueryExecutor,
  set: string,
  filter: string,
  params: Record<string, unknown>,
  batchSize: number,
): Promise<void> {
  let selected: number
  do {
    const result: { selected: number } = await qe.selectOne(
      `
        WITH batch AS (
          SELECT "activityId" FROM "activityRelations" WHERE ${filter} LIMIT $(batchSize)
        ),
        updated AS (
          UPDATE "activityRelations" ar
          SET ${set}, "updatedAt" = now()
          FROM batch
          WHERE ar."activityId" = batch."activityId" AND ${filter}
          RETURNING 1
        )
        SELECT (SELECT count(*) FROM batch)::int AS selected,
          (SELECT count(*) FROM updated)::int AS updated
      `,
      { ...params, batchSize },
    )
    selected = result.selected
  } while (selected === batchSize)
}

export async function moveActivityRelationsToAnotherMember(
  qe: QueryExecutor,
  fromId: string,
  toId: string,
  batchSize = 5000,
) {
  if (fromId === toId) {
    return
  }

  await updateActivityRelationsInBatches(
    qe,
    `"memberId" = $(toId)`,
    `"memberId" = $(fromId)`,
    { fromId, toId },
    batchSize,
  )
  await updateActivityRelationsInBatches(
    qe,
    `"objectMemberId" = $(toId)`,
    `"objectMemberId" = $(fromId)`,
    { fromId, toId },
    batchSize,
  )
}

export async function moveActivityRelationsWithIdentityToAnotherMember(
  qe: QueryExecutor,
  fromId: string,
  toId: string,
  username: string,
  platform: string,
  batchSize = 5000,
) {
  if (fromId === toId) {
    return
  }

  await updateActivityRelationsInBatches(
    qe,
    `"memberId" = $(toId)`,
    `"memberId" = $(fromId) AND "username" = $(username) AND "platform" = $(platform)`,
    { fromId, toId, username, platform },
    batchSize,
  )
  await updateActivityRelationsInBatches(
    qe,
    `"objectMemberId" = $(toId)`,
    `"objectMemberId" = $(fromId) AND "objectMemberUsername" = $(username) AND "platform" = $(platform)`,
    { fromId, toId, username, platform },
    batchSize,
  )
}

export async function moveActivityRelationsToAnotherOrganization(
  qe: QueryExecutor,
  fromId: string,
  toId: string,
  batchSize = 5000,
) {
  if (fromId === toId) {
    return
  }

  await updateActivityRelationsInBatches(
    qe,
    `"organizationId" = $(toId)`,
    `"organizationId" = $(fromId)`,
    { fromId, toId },
    batchSize,
  )
}

export async function findMemberIdentityWithTheMostActivityInPlatform(
  qx: QueryExecutor,
  memberId: string,
  platform: string,
): Promise<IEnrichableMemberIdentityActivityAggregate> {
  return await qx.selectOneOrNone(
    `
    SELECT count(a.id) AS "activityCount", a.platform, a.username
      FROM "activityRelations" a
      WHERE a."memberId" = $(memberId)
        AND a.platform = $(platform)
      GROUP BY a.platform, a.username
      ORDER BY "activityCount" DESC
    LIMIT 1;
    `,
    { memberId, platform },
  )
}

export async function filterMembersWithActivityRelations(
  qx: QueryExecutor,
  memberIds: string[],
): Promise<string[]> {
  const results = await qx.select(
    `select distinct "memberId" from "activityRelations" where "memberId" in ($(memberIds:csv))`,
    { memberIds },
  )

  return results.map((r) => r.memberId)
}

export async function getLatestMemberActivityRelations(
  qx: QueryExecutor,
  memberIds: string[],
): Promise<{ activityId: string; timestamp: string }[]> {
  return qx.select(
    `
    select distinct on ("memberId") "activityId", timestamp
    from "activityRelations"
    where "memberId" in ($(memberIds:csv))
    order by "memberId", "timestamp" desc;
  `,
    { memberIds },
  )
}

export interface IActivityRelationDuplicateGroup extends IActivityRelationDedupKey {
  activityIds: string[]
}

export async function fetchActivityRelationsDuplicateGroups(
  qx: QueryExecutor,
  limit: number,
  cursor?: Omit<IActivityRelationDuplicateGroup, 'activityIds'>,
): Promise<IActivityRelationDuplicateGroup[]> {
  return qx.select(
    `
    WITH grouped_activity_relations AS (
      SELECT
        "timestamp", "platform", "type", "sourceId", "channel", "segmentId",
        array_agg("activityId" ORDER BY "updatedAt" DESC) AS "activityIds"
      FROM "activityRelations"
      WHERE
        "timestamp" IS NOT NULL AND "platform" IS NOT NULL AND 
        "type" IS NOT NULL AND "sourceId" IS NOT NULL AND 
        "channel" IS NOT NULL AND "segmentId" IS NOT NULL
        ${
          cursor
            ? `AND ("timestamp", "platform", "type", "sourceId", "channel", "segmentId") >
                 ($(timestamp), $(platform), $(type), $(sourceId), $(channel), $(segmentId))`
            : ''
        }
      GROUP BY
        "timestamp", "platform", "type", "sourceId", "channel", "segmentId"
      HAVING COUNT(*) > 1
      ORDER BY "timestamp", "platform", "type", "sourceId", "channel", "segmentId"
    )
    SELECT * FROM grouped_activity_relations LIMIT $(limit);
    `,
    { limit, ...cursor },
  )
}

export async function deleteActivityRelationsById(
  qx: QueryExecutor,
  activityIds: string[],
): Promise<void> {
  await qx.result(
    `
    DELETE FROM "activityRelations" WHERE "activityId" IN ($(activityIds:csv));
    `,
    { activityIds },
  )
}
