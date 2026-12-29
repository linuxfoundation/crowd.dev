import { ApplicationFailure, Context, heartbeat } from '@temporalio/activity'

import { TinybirdClient } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'

import { getPackagesTinybirdToken, getScarfLfxImportConfig, getScarfTinybirdToken } from '../config'
import { getPackagesDb } from '../db'
import { discoverRuns } from './discovery'
import {
  CountMismatchError,
  LostClaimError,
  VERIFICATION_FAILED,
  VerificationError,
} from './errors'
import { ImportDeps, importToTinybird, precheckParquet, verifyImport } from './importer'
import {
  claimRun,
  listRunsToImport,
  markDone,
  markFailed,
  releaseClaim,
  retryLater,
} from './ledger'
import { ACTIVITY_MAX_ATTEMPTS } from './retryPolicy'
import { createObjectStore, createS3Client, parseS3Uri } from './s3'
import { DISCOVERY_WINDOW_DAYS } from './tables'
import { DiscoveryOptions, ImportResult, ImportedJob, LedgerRun, RunKey, S3Location } from './types'

const log = getServiceChildLogger('scarf-lfx-import')

const JOB_POLL_MS = 5000

const MS_PER_DAY = 86_400_000

const HEARTBEAT_INTERVAL_MS = 10_000

const TINYBIRD_REQUEST_TIMEOUT_MS = 60_000

// Imports open at once. The first scan of a full export finds about 2,000; each discovery pass
// tops the open ones up to this number.
const MAX_OPEN_IMPORTS = 20

// Tinybird accepts 5 imports, appends and replaces a minute per workspace.
const JOB_START_INTERVAL_MS = 15_000

async function withHeartbeats<T>(fn: () => Promise<T>): Promise<T> {
  heartbeat()
  const timer = setInterval(() => heartbeat(), HEARTBEAT_INTERVAL_MS)
  try {
    return await fn()
  } finally {
    clearInterval(timer)
  }
}

interface ActivityDeps extends ImportDeps {
  location: S3Location
}

let depsPromise: Promise<ActivityDeps> | undefined

// Every packages_worker process loads these activities, so the env is read on first use
// rather than at import time. A failed build is not cached, so a retry can succeed.
function getDeps(): Promise<ActivityDeps> {
  if (!depsPromise) {
    depsPromise = (async () => {
      const config = getScarfLfxImportConfig()
      return {
        qx: await getPackagesDb(),
        store: createObjectStore(createS3Client(config.s3)),
        tinybird: new TinybirdClient(getScarfTinybirdToken(), {
          timeoutMs: TINYBIRD_REQUEST_TIMEOUT_MS,
        }),
        tinybirdQueries: new TinybirdClient(getPackagesTinybirdToken(), {
          timeoutMs: config.verifyTimeoutSec * 1000,
        }),
        location: parseS3Uri(config.s3.uri),
        presignTtlSec: config.s3.presignTtlSec,
        jobTimeoutSec: config.jobTimeoutSec,
        jobPollMs: JOB_POLL_MS,
        startIntervalMs: JOB_START_INTERVAL_MS,
        requestTimeoutMs: TINYBIRD_REQUEST_TIMEOUT_MS,
      }
    })()
    depsPromise.catch(() => {
      depsPromise = undefined
    })
  }
  return depsPromise
}

// Retrying a failed check or a lost claim gives the same answer, so Temporal stops at once. A
// count mismatch gets the activity's retries first.
export function toActivityError(err: unknown, attempt = ACTIVITY_MAX_ATTEMPTS): unknown {
  if (err instanceof CountMismatchError && attempt >= ACTIVITY_MAX_ATTEMPTS) {
    return ApplicationFailure.nonRetryable(err.message, VERIFICATION_FAILED)
  }
  if (err instanceof VerificationError) {
    return ApplicationFailure.nonRetryable(err.message, VERIFICATION_FAILED)
  }
  if (err instanceof LostClaimError) {
    return ApplicationFailure.nonRetryable(err.message, 'SCARF_LFX_CLAIM_LOST')
  }
  return err
}

export function discoveryStartDay(now: Date): string {
  return new Date(now.getTime() - DISCOVERY_WINDOW_DAYS * MS_PER_DAY).toISOString().slice(0, 10)
}

// Activity: list the _SUCCESS markers of recent days, or of all days with fullScan, record new runs
// in the ledger and return the runs to import next: at most one per table and day, newest first.
export async function scarfLfxDiscoverRuns(options: DiscoveryOptions = {}): Promise<RunKey[]> {
  const deps = await getDeps()
  const fromDay = options.fullScan ? null : discoveryStartDay(new Date())
  const result = await discoverRuns(deps.qx, deps.store, deps.location, fromDay)
  const runs = await listRunsToImport(deps.qx, MAX_OPEN_IMPORTS)
  log.info({ ...result, fromDay, runsToImport: runs.length }, 'Discovery pass finished')
  return runs
}

export async function scarfLfxClaimRun(key: RunKey): Promise<LedgerRun | null> {
  const deps = await getDeps()
  return claimRun(deps.qx, key)
}

// Activity: check the Parquet file against the _SUCCESS marker before Tinybird sees it.
export async function scarfLfxCheckParquet(run: LedgerRun): Promise<void> {
  const deps = await getDeps()
  try {
    await withHeartbeats(() => precheckParquet(deps.store, deps.tinybirdQueries, run))
  } catch (err) {
    throw toActivityError(err)
  }
}

// Activity: wait for earlier jobs of the day, start the Tinybird replace and wait for its job. A
// cancelled workflow or a stopping worker ends the wait with the next status check.
export async function scarfLfxImportToTinybird(run: LedgerRun): Promise<ImportedJob> {
  const deps = await getDeps()
  const { cancellationSignal } = Context.current()
  try {
    return await withHeartbeats(() => importToTinybird(deps, run, () => cancellationSignal.aborted))
  } catch (err) {
    if (cancellationSignal.aborted) throw cancellationSignal.reason
    throw toActivityError(err)
  }
}

// Activity: compare Tinybird with the _SUCCESS marker, then mark the run done.
export async function scarfLfxFinishImport(
  run: LedgerRun,
  job: ImportedJob,
): Promise<ImportResult> {
  const deps = await getDeps()
  try {
    const verified = await verifyImport(deps, run, job)
    const result = { datasource: job.datasource, jobId: job.jobId, ...verified }
    if (!(await markDone(deps.qx, run, result))) {
      throw new LostClaimError(run)
    }
    return result
  } catch (err) {
    throw toActivityError(err, Context.current().info.attempt)
  }
}

export async function scarfLfxMarkFailed(run: LedgerRun, error: string): Promise<void> {
  const deps = await getDeps()
  await markFailed(deps.qx, run, error)
}

export async function scarfLfxRetryLater(run: LedgerRun, error: string): Promise<void> {
  const deps = await getDeps()
  const status = await retryLater(deps.qx, run, error)
  log.warn({ ...run, status, error }, 'Import did not finish')
}

export async function scarfLfxReleaseClaim(run: LedgerRun): Promise<void> {
  const deps = await getDeps()
  await releaseClaim(deps.qx, run)
}
