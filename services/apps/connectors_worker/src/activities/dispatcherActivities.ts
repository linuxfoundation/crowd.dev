import { createTokenPool, findManifest, listPlatforms, mapWithConcurrency } from '@crowd/connectors'
import {
  claimDueUnits,
  countRunningUnits,
  countRunningUnitsByKind,
  renewRunningUnitLease,
  rescheduleUnit,
} from '@crowd/data-access-layer/src/connectors'
import type { IClaimedUnit } from '@crowd/data-access-layer/src/connectors'
import { dbStoreQx } from '@crowd/data-access-layer/src/queryExecutor'
import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { RedisCache } from '@crowd/redis'
import {
  WorkflowIdConflictPolicy,
  WorkflowIdReusePolicy,
  WorkflowNotFoundError,
} from '@crowd/temporal'
import type { WorkflowExecutionStatusName } from '@crowd/temporal'

import { svc } from '../main'
import { applyRunCaps, releaseOrphan } from '../runCap'
import {
  INCREMENTAL_SLOTS_PER_PLATFORM,
  MAX_CONCURRENT_BACKFILL_RUNS,
  MAX_CONCURRENT_INCREMENTAL_RUNS,
  RUNNING_LOCK_MAX_AGE_MINUTES,
} from '../runLimits'
import { shortDeferRunAt } from '../scheduling'
import type { IAdmissionResult, IDispatchCounts, StartRunResult } from '../types'

const TASK_QUEUE = 'connectors'
const HEARTBEAT_TTL_SECONDS = 300
const DEFAULT_RUN_ESTIMATE = 50
const BUDGET_PROBE_CONCURRENCY = 10
const CHANNEL_LABEL_MAX_LENGTH = 80
const LIVE_RUN_STATUSES: WorkflowExecutionStatusName[] = ['RUNNING', 'PAUSED']

// Lapsed leases are claimed before the count, so the runs they belong to hold their slots.
export async function claimDue(limit: number): Promise<IClaimedUnit[]> {
  const qx = dbStoreQx(svc.postgres.writer)

  const lapsed = await claimDueUnits(qx, limit, 'lapsed')
  const running = await countRunningUnitsByKind(qx, RUNNING_LOCK_MAX_AGE_MINUTES)
  const incremental = await claimIncremental(
    qx,
    Math.min(MAX_CONCURRENT_INCREMENTAL_RUNS - running.incremental, limit - lapsed.length),
  )
  const backfill = await claimDueUnits(
    qx,
    Math.min(
      MAX_CONCURRENT_BACKFILL_RUNS - running.backfill,
      limit - lapsed.length - incremental.length,
    ),
    'backfill',
  )

  return [...lapsed, ...incremental, ...backfill]
}

async function claimIncremental(qx: QueryExecutor, freeSlots: number): Promise<IClaimedUnit[]> {
  const claimed: IClaimedUnit[] = []
  for (const platform of shuffled(listPlatforms())) {
    const ownSlots = Math.min(INCREMENTAL_SLOTS_PER_PLATFORM, freeSlots - claimed.length)
    claimed.push(...(await claimDueUnits(qx, ownSlots, 'incremental', platform)))
  }
  claimed.push(...(await claimDueUnits(qx, freeSlots - claimed.length, 'incremental')))
  return claimed
}

function shuffled<T>(items: T[]): T[] {
  const result = [...items]
  for (let last = result.length - 1; last > 0; last -= 1) {
    const pick = Math.floor(Math.random() * (last + 1))
    ;[result[last], result[pick]] = [result[pick], result[last]]
  }
  return result
}

export async function admitByBudget(units: IClaimedUnit[]): Promise<IAdmissionResult> {
  const headrooms = await mapWithConcurrency(units, BUDGET_PROBE_CONCURRENCY, (unit) => {
    const manifest = findManifest(unit.platform)
    const pool = createTokenPool(svc.redis, unit.platform, {
      probeBudget: manifest?.probeBudget,
    })
    return pool.hasHeadroom(manifest?.runCostEstimate ?? DEFAULT_RUN_ESTIMATE)
  })
  const byHeadroom = {
    admitted: units.filter((_, index) => headrooms[index]),
    deferred: units.filter((_, index) => !headrooms[index]),
  }
  if (byHeadroom.deferred.length > 0) {
    svc.log.info(
      { unitIds: byHeadroom.deferred.map((unit) => unit.id) },
      'units deferred: no token headroom',
    )
  }

  const caps = runCapsOf(units)
  const liveUnitIds = await findLiveLapsedUnitIds(
    units.filter(
      (unit, index) => unit.leaseLapsed && (caps[unit.platform] !== undefined || !headrooms[index]),
    ),
  )
  const withoutHeadroom = byHeadroom.deferred.map((unit) => releaseOrphan(unit, liveUnitIds))
  const cappedPlatforms = Object.keys(caps)
  if (cappedPlatforms.length === 0) {
    return { admitted: byHeadroom.admitted, deferred: withoutHeadroom }
  }

  const running = await countRunningUnits(
    dbStoreQx(svc.postgres.writer),
    cappedPlatforms,
    units.map((unit) => unit.id),
    RUNNING_LOCK_MAX_AGE_MINUTES,
  )
  const byRunCap = applyRunCaps(byHeadroom.admitted, units, caps, running, liveUnitIds)
  if (byRunCap.deferred.length > 0) {
    svc.log.info(
      { unitIds: byRunCap.deferred.map((unit) => unit.id) },
      'units deferred: platform run cap',
    )
  }
  return {
    admitted: byRunCap.admitted,
    deferred: [...withoutHeadroom, ...byRunCap.deferred],
  }
}

async function findLiveLapsedUnitIds(lapsedUnits: IClaimedUnit[]): Promise<Set<string>> {
  const live = await mapWithConcurrency(lapsedUnits, BUDGET_PROBE_CONCURRENCY, isRunLive)
  return new Set(lapsedUnits.filter((_, index) => live[index]).map((unit) => unit.id))
}

async function isRunLive(unit: IClaimedUnit): Promise<boolean> {
  try {
    const { status } = await svc.temporal.workflow.getHandle(syncRunWorkflowId(unit)).describe()
    return LIVE_RUN_STATUSES.includes(status.name)
  } catch (err) {
    if (err instanceof WorkflowNotFoundError) {
      return false
    }
    throw err
  }
}

function runCapsOf(units: IClaimedUnit[]): Record<string, number> {
  const caps: Record<string, number> = {}
  for (const platform of new Set(units.map((unit) => unit.platform))) {
    const cap = findManifest(platform)?.maxConcurrentRuns
    if (cap !== undefined) {
      caps[platform] = cap
    }
  }
  return caps
}

// A lapsed lease may belong to a run still in flight, so that claim is kept instead of released.
export async function deferUnit(unitId: string, leaseLapsed = false): Promise<void> {
  const qx = dbStoreQx(svc.postgres.writer)
  if (leaseLapsed) {
    await renewRunningUnitLease(qx, unitId)
  } else {
    await rescheduleUnit(qx, unitId, shortDeferRunAt())
  }
}

function channelLabel(channelName: string): string {
  const label = channelName
    .replace(/^[a-z][a-z0-9+.-]*:\/\/[^/]+\//i, '')
    .replace(/^\/+|\/+$/g, '')
    .replace(/\s+/g, '-')
    .slice(0, CHANNEL_LABEL_MAX_LENGTH)

  return label || 'unknown-channel'
}

export function syncRunWorkflowId(unit: IClaimedUnit): string {
  return `sync-run/${unit.platform}/${unit.syncName}/${channelLabel(unit.channelName)}/${unit.id}`
}

export async function startRun(unit: IClaimedUnit): Promise<StartRunResult> {
  try {
    await svc.temporal.workflow.start('syncRun', {
      taskQueue: TASK_QUEUE,
      workflowId: syncRunWorkflowId(unit),
      workflowIdReusePolicy: WorkflowIdReusePolicy.ALLOW_DUPLICATE,
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.FAIL,
      args: [unit.id],
      memo: {
        unitId: unit.id,
        integrationId: unit.integrationId,
        platform: unit.platform,
        syncName: unit.syncName,
        channelId: unit.channelId,
        channelName: unit.channelName,
      },
    })
    return 'started'
  } catch (err) {
    if (err instanceof Error && err.name === 'WorkflowExecutionAlreadyStartedError') {
      await backOffRunningUnit(unit)
      return 'alreadyRunning'
    }
    throw err
  }
}

async function backOffRunningUnit(unit: IClaimedUnit): Promise<void> {
  const renewed = await renewRunningUnitLease(dbStoreQx(svc.postgres.writer), unit.id)
  svc.log.info(
    { unitId: unit.id, renewed: renewed > 0 },
    'unit already running, lease renewed until it lapses',
  )
}

export async function logDispatchSummary(counts: IDispatchCounts): Promise<void> {
  svc.log.info({ event: 'dispatcher_tick', ...counts }, 'dispatch summary')
}

export async function touchHeartbeat(): Promise<void> {
  const cache = new RedisCache('connectors', svc.redis, svc.log)
  await cache.set('dispatcherHeartbeat', new Date().toISOString(), HEARTBEAT_TTL_SECONDS)
}
