import {
  ActivityCancellationType,
  ApplicationFailure,
  CancellationScope,
  ParentClosePolicy,
  isCancellation,
  log,
  proxyActivities,
  proxyLocalActivities,
  rootCause,
  startChild,
} from '@temporalio/workflow'

import type * as activities from './activities'
import { ACTIVITY_MAX_ATTEMPTS, IMPORT_ACTIVITY_TIMEOUT_SEC } from './retryPolicy'
import type { RunKey } from './types'

// Local activities have slots of their own. As normal activities these short steps would wait
// behind the file checks and imports, which can hold every slot of the worker for many minutes.
const {
  scarfLfxDiscoverRuns,
  scarfLfxClaimRun,
  scarfLfxFinishImport,
  scarfLfxMarkFailed,
  scarfLfxReleaseClaim,
} = proxyLocalActivities<typeof activities>({
  // S3 listing, ledger updates and two Tinybird count queries.
  startToCloseTimeout: '10 minutes',
  retry: {
    initialInterval: '30 seconds',
    backoffCoefficient: 2,
    maximumAttempts: ACTIVITY_MAX_ATTEMPTS,
  },
})

// These activities heartbeat all the time, so one missed minute means the worker is gone and
// Temporal retries them elsewhere. Each import retry starts a new Tinybird job; the replace
// condition makes that safe. On cancellation the workflow waits until the activity has stopped
// before it releases the claim.
const { scarfLfxCheckParquet, scarfLfxImportToTinybird } = proxyActivities<typeof activities>({
  startToCloseTimeout: IMPORT_ACTIVITY_TIMEOUT_SEC * 1000,
  heartbeatTimeout: '1 minute',
  cancellationType: ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
  retry: {
    initialInterval: '1 minute',
    backoffCoefficient: 2,
    maximumAttempts: ACTIVITY_MAX_ATTEMPTS,
  },
})

// The schedule (see schedule.ts) fires this every 5 minutes. It records new export runs in
// the ledger and starts one import per runnable run. The workflow ID is per table and day,
// so while one export run of a day is importing, a newer one waits for the next pass.
export async function discoverScarfLfxRuns(): Promise<void> {
  const runs = await scarfLfxDiscoverRuns()
  let started = 0
  for (const run of runs) {
    try {
      await startChild(importScarfLfxRun, {
        workflowId: `scarf-lfx-import-${run.table}-${run.day}`,
        args: [run],
        parentClosePolicy: ParentClosePolicy.ABANDON,
      })
      started++
    } catch (err) {
      if (err instanceof Error && err.name === 'WorkflowExecutionAlreadyStartedError') {
        continue
      }
      throw err
    }
  }
  log.info('discoverScarfLfxRuns finished', { runs: runs.length, started })
}

// Imports one export run of one table and day. The ledger stays the source of truth: the
// claim is refused when the run is no longer the newest, and markDone supersedes older runs.
export async function importScarfLfxRun(key: RunKey): Promise<'done' | 'skipped'> {
  const run = await scarfLfxClaimRun(key)
  if (!run) {
    log.info('importScarfLfxRun skipped; run is no longer importable', { ...key })
    return 'skipped'
  }

  try {
    await scarfLfxCheckParquet(run)
    const job = await scarfLfxImportToTinybird(run)
    const result = await scarfLfxFinishImport(run, job)
    log.info('importScarfLfxRun done', { ...key, ...result })
    return 'done'
  } catch (err) {
    if (isCancellation(err)) {
      // Back to pending, so the next discovery pass imports it again.
      await CancellationScope.nonCancellable(() => scarfLfxReleaseClaim(run))
      throw err
    }
    // rootCause unwraps Temporal's ActivityFailure down to the error that broke the import.
    const errorMessage = rootCause(err) ?? (err instanceof Error ? err.message : String(err))
    await scarfLfxMarkFailed(run, errorMessage)
    throw ApplicationFailure.nonRetryable(errorMessage, 'SCARF_LFX_IMPORT_FAILED')
  }
}
