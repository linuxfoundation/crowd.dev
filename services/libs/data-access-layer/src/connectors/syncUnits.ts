import type { QueryExecutor } from '../queryExecutor'
import { truncateErrorMessage } from '../utils'
import type {
  IClaimedUnit,
  ILifecycleChannel,
  ISyncRunProgress,
  ISyncRunSuccess,
  ISyncUnit,
  ISyncUnitKey,
  SyncUnitUpsert,
} from './types'

const MIN_INITIAL_DELAY_SECONDS = 10
const MAX_INITIAL_DELAY_SECONDS = 900
const CLAIM_LEASE_MINUTES = 5

export async function upsertSyncUnits(qx: QueryExecutor, units: SyncUnitUpsert[]): Promise<number> {
  if (units.length === 0) {
    return 0
  }

  const row = await qx.selectOne(
    `WITH up AS (
     INSERT INTO integration.sync_units AS su
       ("integrationId", platform, "channelId", "channelName", "syncName", watermark, "emitEnabled", "nextRunAt")
     SELECT u."integrationId", u.platform, u."channelId", u."channelName", u."syncName", u.watermark,
            COALESCE(u."emitEnabled", false),
            now() + COALESCE(
              u."initialDelaySeconds",
              $(minDelaySeconds) + random() * $(delaySpanSeconds)
            ) * interval '1 second'
     FROM unnest(
       $(integrationIds)::uuid[],
       $(platforms)::text[],
       $(channelIds)::text[],
       $(channelNames)::text[],
       $(syncNames)::text[],
       $(watermarks)::jsonb[],
       $(emitEnabled)::boolean[],
       $(initialDelaySeconds)::float8[]
     ) AS u("integrationId", platform, "channelId", "channelName", "syncName", watermark, "emitEnabled", "initialDelaySeconds")
     ON CONFLICT ("integrationId", "channelId", "syncName")
     DO UPDATE SET "channelName" = EXCLUDED."channelName",
                   watermark = COALESCE(EXCLUDED.watermark, su.watermark),
                   "updatedAt" = now()
     RETURNING (xmax = 0) AS inserted
     )
     SELECT count(*) FILTER (WHERE inserted)::int AS inserted FROM up`,
    {
      integrationIds: units.map((u) => u.integrationId),
      platforms: units.map((u) => u.platform),
      channelIds: units.map((u) => u.channelId),
      channelNames: units.map((u) => u.channelName),
      syncNames: units.map((u) => u.syncName),
      watermarks: units.map((u) => (u.watermark != null ? JSON.stringify(u.watermark) : null)),
      emitEnabled: units.map((u) => u.emitEnabled ?? null),
      initialDelaySeconds: units.map((u) => u.initialDelaySeconds ?? null),
      minDelaySeconds: MIN_INITIAL_DELAY_SECONDS,
      delaySpanSeconds: MAX_INITIAL_DELAY_SECONDS - MIN_INITIAL_DELAY_SECONDS,
    },
  )
  return row.inserted
}

export type ClaimKind = 'any' | 'lapsed' | 'incremental' | 'backfill'

export interface IRunningUnitCounts {
  incremental: number
  backfill: number
}

const isBackfill = (unit: string): string =>
  `COALESCE(${unit}.watermark->>'phase' = 'backfill', ${unit}."lastSuccessAt" IS NULL)`

const CLAIM_KIND_FILTER: Record<ClaimKind, string> = {
  any: 'TRUE',
  lapsed: 'su2."lockedAt" IS NOT NULL',
  incremental: `su2."lockedAt" IS NULL AND NOT ${isBackfill('su2')}`,
  backfill: `su2."lockedAt" IS NULL AND ${isBackfill('su2')}`,
}

export async function claimDueUnits(
  qx: QueryExecutor,
  limit: number,
  kind: ClaimKind = 'any',
  platform?: string,
): Promise<IClaimedUnit[]> {
  if (limit <= 0) return []

  return qx.select(
    `UPDATE integration.sync_units su
     SET "lockedAt" = now(), "updatedAt" = now()
     FROM (
       SELECT su2.id, su2."lockedAt" IS NOT NULL AS "leaseLapsed"
       FROM integration.sync_units su2
       WHERE su2.status = 'active'
         AND su2."nextRunAt" <= now()
         AND (su2."lockedAt" IS NULL OR su2."lockedAt" < now() - $(leaseMinutes) * interval '1 minute')
         AND ${CLAIM_KIND_FILTER[kind]}
         ${platform === undefined ? '' : 'AND su2.platform = $(platform)'}
         AND EXISTS (
           SELECT 1
           FROM public.integrations i
           WHERE i.id = su2."integrationId" AND i."deletedAt" IS NULL
         )
       ORDER BY su2."nextRunAt"
       LIMIT $(limit)
       FOR UPDATE SKIP LOCKED
     ) due
     WHERE su.id = due.id
     RETURNING su.id, su."integrationId", su.platform, su."syncName", su."channelId", su."channelName",
               due."leaseLapsed"`,
    { limit, leaseMinutes: CLAIM_LEASE_MINUTES, platform },
  )
}

export async function countRunningUnitsByKind(
  qx: QueryExecutor,
  maxRunMinutes: number,
): Promise<IRunningUnitCounts> {
  return qx.selectOne(
    `SELECT (count(*) FILTER (WHERE NOT ${isBackfill('su')}))::int AS incremental,
            (count(*) FILTER (WHERE ${isBackfill('su')}))::int AS backfill
     FROM integration.sync_units su
     WHERE su."lockedAt" IS NOT NULL
       AND su."lockedAt" >= now() - $(maxRunMinutes) * interval '1 minute'`,
    { maxRunMinutes },
  )
}

export async function countRunningUnits(
  qx: QueryExecutor,
  platforms: string[],
  excludeUnitIds: string[],
  maxRunMinutes: number,
): Promise<Record<string, number>> {
  if (platforms.length === 0) return {}

  const rows: { platform: string; running: number }[] = await qx.select(
    `SELECT platform, count(*)::int AS running
     FROM integration.sync_units
     WHERE platform = ANY($(platforms)::text[])
       AND "lockedAt" IS NOT NULL
       AND "lockedAt" >= now() - $(maxRunMinutes) * interval '1 minute'
       AND id <> ALL($(excludeUnitIds)::uuid[])
     GROUP BY platform`,
    { platforms, excludeUnitIds, maxRunMinutes },
  )
  return Object.fromEntries(rows.map((row) => [row.platform, row.running]))
}

// A NULL lockedAt means a run recorded its end after this claim, so its own nextRunAt is kept.
export async function rescheduleUnit(
  qx: QueryExecutor,
  id: string,
  nextRunAt: Date,
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET "nextRunAt" = $(nextRunAt), "lockedAt" = NULL, "updatedAt" = now()
     WHERE id = $(id) AND "lockedAt" IS NOT NULL`,
    { id, nextRunAt },
  )
}

// Keeps a still-running unit claimed so lockedAt stays set for the whole run. A NULL lockedAt
// means the run already recorded its end after this claim, so its own nextRunAt is kept.
export async function renewRunningUnitLease(qx: QueryExecutor, id: string): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET "lockedAt" = now(),
         "nextRunAt" = now() + $(leaseMinutes) * interval '1 minute',
         "updatedAt" = now()
     WHERE id = $(id) AND "lockedAt" IS NOT NULL`,
    { id, leaseMinutes: CLAIM_LEASE_MINUTES },
  )
}

// A previous run's end write can clear the lock between this run's claim and its start, so
// every run re-locks before reading its unit and stays locked until its own end write.
export async function reassertUnitClaim(qx: QueryExecutor, id: string): Promise<boolean> {
  const row = await qx.selectOneOrNone(
    `UPDATE integration.sync_units
     SET "lockedAt" = CASE WHEN status = 'active' THEN now() END, "updatedAt" = now()
     WHERE id = $(id)
     RETURNING status = 'active' AS claimed`,
    { id },
  )
  return row?.claimed === true
}

export async function recordRunSuccess(
  qx: QueryExecutor,
  id: string,
  data: ISyncRunSuccess,
  nextRunAt: Date,
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET watermark = $(watermark)::jsonb,
         "emittedCount" = $(emittedCount),
         "nextRunAt" = $(nextRunAt),
         "lastRunAt" = now(),
         "lastSuccessAt" = now(),
         "consecutiveFailures" = 0,
         "lastErrorClass" = NULL,
         "lastErrorMessage" = NULL,
         "lastRunComplete" = $(complete),
         "lockedAt" = NULL,
         "updatedAt" = now()
     WHERE id = $(id)`,
    {
      id,
      watermark: JSON.stringify(data.watermark),
      emittedCount: data.emittedCount,
      complete: data.complete,
      nextRunAt,
    },
  )
}

export async function recordRunFinished(
  qx: QueryExecutor,
  id: string,
  data: ISyncRunSuccess,
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET watermark = $(watermark)::jsonb,
         "emittedCount" = $(emittedCount),
         status = CASE WHEN status = 'active' THEN 'paused' ELSE status END,
         "lastRunAt" = now(),
         "lastSuccessAt" = now(),
         "consecutiveFailures" = 0,
         "lastErrorClass" = NULL,
         "lastErrorMessage" = NULL,
         "lastRunComplete" = true,
         "lockedAt" = NULL,
         "updatedAt" = now()
     WHERE id = $(id)`,
    {
      id,
      watermark: JSON.stringify(data.watermark),
      emittedCount: data.emittedCount,
    },
  )
}

export async function recordRunPartial(
  qx: QueryExecutor,
  id: string,
  progress: ISyncRunProgress,
  resumeAt: Date,
  errorClass: string,
  errorMessage: string | null,
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET watermark = $(watermark)::jsonb,
         "emittedCount" = $(emittedCount),
         "nextRunAt" = $(resumeAt),
         "lastRunAt" = now(),
         "lastErrorClass" = $(errorClass),
         "lastErrorMessage" = $(errorMessage),
         "lastRunComplete" = false,
         "lockedAt" = NULL,
         "updatedAt" = now()
     WHERE id = $(id)`,
    {
      id,
      watermark: JSON.stringify(progress.watermark),
      emittedCount: progress.emittedCount,
      resumeAt,
      errorClass,
      errorMessage: truncateErrorMessage(errorMessage),
    },
  )
}

export async function parkUnit(
  qx: QueryExecutor,
  id: string,
  resumeAt: Date,
  errorClass: string,
  errorMessage: string | null,
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET "nextRunAt" = $(resumeAt),
         "lastRunAt" = now(),
         "lastErrorClass" = $(errorClass),
         "lastErrorMessage" = $(errorMessage),
         "lastRunComplete" = false,
         "lockedAt" = NULL,
         "updatedAt" = now()
     WHERE id = $(id)`,
    { id, resumeAt, errorClass, errorMessage: truncateErrorMessage(errorMessage) },
  )
}

export async function recordRunFailure(
  qx: QueryExecutor,
  id: string,
  errorClass: string,
  errorMessage: string | null,
  deadLetterAfter: number | null,
  nextRunAt: Date,
  watermark: Record<string, unknown> | null = null,
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET "consecutiveFailures" = "consecutiveFailures" + 1,
         watermark = COALESCE($(watermark)::jsonb, watermark),
         "lastErrorClass" = $(errorClass),
         "lastErrorMessage" = $(errorMessage),
         "lastRunComplete" = false,
         "lastRunAt" = now(),
         "nextRunAt" = $(nextRunAt),
         "lockedAt" = NULL,
         status = CASE WHEN status = 'active'
                        AND $(deadLetterAfter)::int IS NOT NULL
                        AND "consecutiveFailures" + 1 >= $(deadLetterAfter)
                       THEN 'dead_letter' ELSE status END,
         "updatedAt" = now()
     WHERE id = $(id)`,
    {
      id,
      errorClass,
      errorMessage: truncateErrorMessage(errorMessage),
      deadLetterAfter,
      nextRunAt,
      watermark: watermark != null ? JSON.stringify(watermark) : null,
    },
  )
}

export async function recordRunTimeout(
  qx: QueryExecutor,
  id: string,
  errorMessage: string,
  attemptStartedAt: Date,
): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET "consecutiveFailures" = "consecutiveFailures" + 1,
         "lastErrorClass" = 'worker.timeout',
         "lastErrorMessage" = $(errorMessage),
         "lastRunComplete" = false,
         "lastRunAt" = now(),
         "updatedAt" = now()
     WHERE id = $(id)
       AND ("lastRunAt" IS NULL OR "lastRunAt" < $(attemptStartedAt))`,
    { id, errorMessage: truncateErrorMessage(errorMessage), attemptStartedAt },
  )
}

// channelId narrows it to one unit, for integrations whose channels hold different credentials.
export async function reviveDeadLetteredSyncUnits(
  qx: QueryExecutor,
  integrationId: string,
  syncName: string,
  channelId?: string,
): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET status = 'active',
         "consecutiveFailures" = 0,
         "lastErrorClass" = NULL,
         "lastErrorMessage" = NULL,
         "nextRunAt" = now(),
         "lockedAt" = NULL,
         "updatedAt" = now()
     WHERE "integrationId" = $(integrationId)
       AND "syncName" = $(syncName)
       AND ($(channelId)::text IS NULL OR "channelId" = $(channelId))
       AND status = 'dead_letter'
       AND "lastErrorClass" = 'provider.auth'`,
    { integrationId, syncName, channelId: channelId ?? null },
  )
}

// Pauses an integration's running or dead-lettered units of one sync whose channel is no longer
// configured (an Octolens workspace whose key was removed), keeping their watermark for a re-add.
export async function pauseSyncUnitsOutsideChannels(
  qx: QueryExecutor,
  integrationId: string,
  syncName: string,
  channelIds: string[],
): Promise<string[]> {
  const rows: { channelId: string }[] = await qx.select(
    `UPDATE integration.sync_units
     SET status = 'paused', "updatedAt" = now()
     WHERE "integrationId" = $(integrationId)
       AND "syncName" = $(syncName)
       AND status IN ('active', 'dead_letter')
       AND "channelId" <> ALL($(channelIds)::text[])
     RETURNING "channelId"`,
    { integrationId, syncName, channelIds },
  )
  return rows.map((r) => r.channelId)
}

// Keeps lockedAt: a run started before the pause may still hold the watermark it will write back.
// Clears failures: the channel's credential was just configured again, so old errors are stale.
export async function resumePausedSyncUnitsInChannels(
  qx: QueryExecutor,
  integrationId: string,
  syncName: string,
  channelIds: string[],
): Promise<string[]> {
  const rows: { channelId: string }[] = await qx.select(
    `UPDATE integration.sync_units
     SET status = 'active',
         "consecutiveFailures" = 0,
         "lastErrorClass" = NULL,
         "lastErrorMessage" = NULL,
         "nextRunAt" = now(),
         "updatedAt" = now()
     WHERE "integrationId" = $(integrationId)
       AND "syncName" = $(syncName)
       AND status = 'paused'
       AND "channelId" = ANY($(channelIds)::text[])
     RETURNING "channelId"`,
    { integrationId, syncName, channelIds },
  )
  return rows.map((r) => r.channelId)
}

export async function getUnitById(qx: QueryExecutor, id: string): Promise<ISyncUnit | null> {
  return qx.selectOneOrNone(
    `SELECT *
     FROM integration.sync_units
     WHERE id = $(id)`,
    { id },
  )
}

export async function findSyncUnitByChannelId(
  qx: QueryExecutor,
  integrationId: string,
  platform: string,
  channelId: string,
  syncName: string,
): Promise<ISyncUnit | null> {
  return qx.selectOneOrNone(
    `SELECT *
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND platform = $(platform)
       AND "channelId" = $(channelId)
       AND "syncName" = $(syncName)`,
    { integrationId, platform, channelId, syncName },
  )
}

// Keys already in the watermark are left alone and a running unit is skipped: the run holds the
// watermark it read at start and would commit over the patch.
export async function mergeSyncUnitWatermark(
  qx: QueryExecutor,
  id: string,
  patch: Record<string, unknown>,
): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET watermark = COALESCE(watermark, '{}'::jsonb) || $(patch)::jsonb,
         "updatedAt" = now()
     WHERE id = $(id)
       AND "lockedAt" IS NULL
       AND NOT (COALESCE(watermark, '{}'::jsonb) ?| $(keys)::text[])`,
    { id, patch: JSON.stringify(patch), keys: Object.keys(patch) },
  )
}

export async function reviveDecommissionedSyncUnit(qx: QueryExecutor, id: string): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET status = 'active', "nextRunAt" = now(), "updatedAt" = now()
     WHERE id = $(id) AND status = 'decommissioned'`,
    { id },
  )
}

export async function listSyncUnitChannelNames(
  qx: QueryExecutor,
  integrationId: string,
  channelId: string,
): Promise<string[]> {
  const rows = await qx.select(
    `SELECT DISTINCT "channelName"
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND "channelId" = $(channelId)`,
    { integrationId, channelId },
  )
  return rows.map((row: { channelName: string }) => row.channelName)
}

export async function lockSyncUnitChannel(qx: QueryExecutor, channelId: string): Promise<void> {
  await qx.selectOne(
    `SELECT pg_advisory_xact_lock(hashtextextended('syncUnitChannel:' || $(channelId), 0))`,
    { channelId },
  )
}

export async function lockGerritReconcile(qx: QueryExecutor, integrationId: string): Promise<void> {
  await qx.selectOne(
    `SELECT pg_advisory_xact_lock(hashtextextended('gerritReconcile:' || $(integrationId), 0))`,
    { integrationId },
  )
}

export async function alignSyncUnitChannelName(
  qx: QueryExecutor,
  integrationId: string,
  channelId: string,
  channelName: string,
): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET "channelName" = $(channelName)
     WHERE "integrationId" = $(integrationId)
       AND "channelId" = $(channelId)
       AND "channelName" <> $(channelName)
       AND "lockedAt" IS NULL`,
    { integrationId, channelId, channelName },
  )
}

export async function listSyncUnitChannelsForIntegration(
  qx: QueryExecutor,
  integrationId: string,
): Promise<ILifecycleChannel[]> {
  return qx.select(
    `SELECT min("channelName") AS "channelName",
            bool_or(status = 'decommissioned') AS "hasDecommissioned",
            bool_or("emitEnabled" AND status <> 'decommissioned') AS "hasEmitting"
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
     GROUP BY lower("channelName")
     ORDER BY 1`,
    { integrationId },
  )
}

export async function listSyncUnitKeysForIntegration(
  qx: QueryExecutor,
  integrationId: string,
  platform: string,
): Promise<ISyncUnitKey[]> {
  return qx.select(
    `SELECT id, "channelId", "syncName", status, "createdAt"
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND platform = $(platform)`,
    { integrationId, platform },
  )
}

export async function listDeletedIntegrationIdsWithLiveUnits(
  qx: QueryExecutor,
  platform: string,
): Promise<string[]> {
  const rows: { id: string }[] = await qx.select(
    `SELECT DISTINCT su."integrationId" AS id
     FROM integration.sync_units su
     JOIN public.integrations i ON i.id = su."integrationId"
     WHERE su.platform = $(platform)
       AND su.status <> 'decommissioned'
       AND i.platform = $(platform)
       AND i."deletedAt" IS NOT NULL
     ORDER BY su."integrationId"`,
    { platform },
  )
  return rows.map((row) => row.id)
}

export async function listSyncUnitChannelNamesByErrorClass(
  qx: QueryExecutor,
  integrationId: string,
  errorClass: string,
): Promise<string[]> {
  const rows: { channelName: string }[] = await qx.select(
    `SELECT DISTINCT "channelName"
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND "lastErrorClass" = $(errorClass)
       AND status <> 'decommissioned'
     ORDER BY 1`,
    { integrationId, errorClass },
  )
  return rows.map((row) => row.channelName)
}

export async function getEmittingChannelNamesForIntegrations(
  qx: QueryExecutor,
  integrationIds: string[],
): Promise<Record<string, string[]>> {
  if (integrationIds.length === 0) return {}

  const rows: { integrationId: string; channelName: string }[] = await qx.select(
    `SELECT "integrationId", min("channelName") AS "channelName"
     FROM integration.sync_units
     WHERE "integrationId" IN ($(integrationIds:csv))
       AND "emitEnabled"
       AND status = 'active'
     GROUP BY "integrationId", lower("channelName")`,
    { integrationIds },
  )

  const result: Record<string, string[]> = {}
  for (const { integrationId, channelName } of rows) {
    const channelNames = result[integrationId] ?? []
    channelNames.push(channelName)
    result[integrationId] = channelNames
  }
  return result
}

export async function decommissionSyncUnitsForChannels(
  qx: QueryExecutor,
  integrationId: string,
  channelKeys: string[],
): Promise<number> {
  if (channelKeys.length === 0) {
    return 0
  }

  return qx.result(
    `UPDATE integration.sync_units
     SET status = 'decommissioned', "updatedAt" = now()
     WHERE "integrationId" = $(integrationId)
       AND status <> 'decommissioned'
       AND lower("channelName") = ANY($(channelKeys)::text[])`,
    { integrationId, channelKeys },
  )
}

// Credly's channelName is a renamable display title (see alignSyncUnitChannelName), unlike
// GitHub's stable repo-slug channelName, so a removed template is matched by channelId here.
export async function decommissionSyncUnitsForChannelIds(
  qx: QueryExecutor,
  integrationId: string,
  channelIds: string[],
): Promise<number> {
  if (channelIds.length === 0) {
    return 0
  }

  return qx.result(
    `UPDATE integration.sync_units
     SET status = 'decommissioned', "updatedAt" = now()
     WHERE "integrationId" = $(integrationId)
       AND status <> 'decommissioned'
       AND "channelId" = ANY($(channelIds)::text[])`,
    { integrationId, channelIds },
  )
}

export async function decommissionAllSyncUnits(
  qx: QueryExecutor,
  integrationId: string,
): Promise<number> {
  return qx.result(
    `UPDATE integration.sync_units
     SET status = 'decommissioned', "updatedAt" = now()
     WHERE "integrationId" = $(integrationId)
       AND status <> 'decommissioned'`,
    { integrationId },
  )
}

export async function countUndrainedDecommissionedSyncUnits(
  qx: QueryExecutor,
  integrationId: string,
  staleLockBefore: Date,
): Promise<number> {
  const row = await qx.selectOne(
    `SELECT count(*)::int AS count
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND status = 'decommissioned'
       AND "lockedAt" IS NOT NULL
       AND "lockedAt" >= $(staleLockBefore)`,
    { integrationId, staleLockBefore },
  )
  return row.count
}

export async function deleteDrainedSyncUnits(
  qx: QueryExecutor,
  integrationId: string,
  staleLockBefore: Date,
): Promise<number> {
  return qx.result(
    `DELETE FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND status = 'decommissioned'
       AND ("lockedAt" IS NULL OR "lockedAt" < $(staleLockBefore))`,
    { integrationId, staleLockBefore },
  )
}

export async function listDecommissionedSyncUnitChannels(
  qx: QueryExecutor,
  integrationId: string,
): Promise<string[]> {
  const rows = await qx.select(
    `SELECT DISTINCT lower("channelName") AS "channelKey"
     FROM integration.sync_units
     WHERE "integrationId" = $(integrationId)
       AND status = 'decommissioned'
     ORDER BY 1`,
    { integrationId },
  )
  return rows.map((row: { channelKey: string }) => row.channelKey)
}

export async function hasActiveSyncUnitsForChannelElsewhere(
  qx: QueryExecutor,
  integrationId: string,
  channelId: string,
  staleLockBefore: Date,
  platform: string,
): Promise<boolean> {
  const row = await qx.selectOne(
    `SELECT EXISTS (
       SELECT 1
       FROM integration.sync_units su
       JOIN public.integrations i ON i.id = su."integrationId"
       WHERE su."channelId" = $(channelId)
         AND su."integrationId" <> $(integrationId)
         AND i.platform = $(platform)
         AND (
           (su.status <> 'decommissioned' AND i."deletedAt" IS NULL)
           OR su."lockedAt" >= $(staleLockBefore)
         )
     ) AS exists`,
    { integrationId, channelId, platform, staleLockBefore },
  )
  return row.exists === true
}

export interface IDeadLetteredSyncUnit {
  id: string
  platform: string
  integrationId: string
  channelId: string
  channelName: string
  syncName: string
  lastErrorClass: string | null
  lastErrorMessage: string | null
  consecutiveFailures: number
  // The failed run that dead-lettered the unit: nothing runs it afterwards, so it marks the episode.
  lastRunAt: Date | null
  segmentName: string | null
  segmentSlug: string | null
}

export async function listDeadLetteredSyncUnits(
  qx: QueryExecutor,
): Promise<IDeadLetteredSyncUnit[]> {
  const rows: (Omit<IDeadLetteredSyncUnit, 'lastRunAt'> & { lastRunAt: string | null })[] =
    await qx.select(
      `SELECT su.id, su.platform, su."integrationId", su."channelId", su."channelName", su."syncName",
              su."lastErrorClass", su."lastErrorMessage", su."consecutiveFailures", su."lastRunAt",
              s.name AS "segmentName", s.slug AS "segmentSlug"
       FROM integration.sync_units su
       JOIN public.integrations i ON i.id = su."integrationId" AND i."deletedAt" IS NULL
       LEFT JOIN public.segments s ON s.id = i."segmentId"
       WHERE su.status = 'dead_letter'
       ORDER BY su."lastRunAt" DESC NULLS LAST, su.id`,
    )
  return rows.map((row) => ({
    ...row,
    lastRunAt: row.lastRunAt === null ? null : new Date(row.lastRunAt),
  }))
}
