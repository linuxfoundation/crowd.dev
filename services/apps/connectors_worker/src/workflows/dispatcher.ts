import { log, proxyActivities, sleep } from '@temporalio/workflow'

import type { IClaimedUnit } from '@crowd/data-access-layer/src/connectors'

import type * as activities from '../activities/dispatcherActivities'
import { chunk } from '../chunk'
import type { IDispatchCounts, StartRunResult } from '../types'

const activity = proxyActivities<typeof activities>({
  startToCloseTimeout: '1 minute',
  retry: { maximumAttempts: 3, backoffCoefficient: 2 },
})

const CLAIM_LIMIT = 300
const START_CONCURRENCY = 25
const REFILL_ROUNDS = 10
const REFILL_INTERVAL_MS = 2_000
const LAST_REFILL_START_MS = 20_000

type StartOutcome = StartRunResult | 'failed'

export async function dispatcher(): Promise<void> {
  const startedAt = Date.now()
  const counts = { claimed: 0, admitted: 0, deferred: 0, started: 0, alreadyRunning: 0, failed: 0 }

  await activity.touchHeartbeat()

  for (let round = 1; round <= REFILL_ROUNDS; round += 1) {
    await dispatchRound(counts)
    const nextRoundStartMs = Date.now() - startedAt + REFILL_INTERVAL_MS
    if (round === REFILL_ROUNDS || nextRoundStartMs > LAST_REFILL_START_MS) {
      break
    }
    await sleep(REFILL_INTERVAL_MS)
  }

  await activity.logDispatchSummary({ ...counts, durationMs: Date.now() - startedAt })
}

async function dispatchRound(counts: Omit<IDispatchCounts, 'durationMs'>): Promise<void> {
  const units = await activity.claimDue(CLAIM_LIMIT)
  if (units.length === 0) {
    return
  }

  const { admitted, deferred } = await activity.admitByBudget(units)
  counts.claimed += units.length
  counts.admitted += admitted.length
  counts.deferred += deferred.length

  for (const batch of chunk(admitted, START_CONCURRENCY)) {
    for (const outcome of await Promise.all(batch.map(startUnit))) {
      counts[outcome] += 1
    }
  }

  for (const unit of deferred) {
    await activity.deferUnit(unit.id, unit.leaseLapsed)
  }
}

async function startUnit(unit: IClaimedUnit): Promise<StartOutcome> {
  try {
    return await activity.startRun(unit)
  } catch (err) {
    log.error('failed to dispatch sync unit', { unitId: unit.id, err })
    return 'failed'
  }
}
