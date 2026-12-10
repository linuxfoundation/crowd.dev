import { ApplicationFailure } from '@temporalio/activity'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import {
  ProviderAccessDeniedError,
  ProviderAuthError,
  ProviderContractError,
  RepositoryNotFoundError,
  RepositoryRenamedError,
} from '@crowd/connectors'
import type { ConnectorError, SyncContext, SyncOutcome } from '@crowd/connectors'
import { WorkflowIdConflictPolicy, WorkflowIdReusePolicy } from '@crowd/temporal'

import { SYNC_RUN_FAILURE_RECORDED } from '../syncRunFailure'
import { executeSync, recordSyncRunTimeout } from './syncRunActivities'

const CADENCE_RUN_AT = new Date('2026-10-16T12:05:00.000Z')
const SHORT_DEFER_RUN_AT = new Date('2026-10-16T12:01:00.000Z')
const REQUESTED_NEXT_RUN_AT = new Date('2026-10-17T12:00:00.000Z')
const BOUNDED_REQUESTED_RUN_AT = new Date('2026-10-17T12:00:30.000Z')

const mocks = vi.hoisted(() => ({
  run: vi.fn(),
  tokenGroupRefusal: vi.fn((): unknown => null),
  getUnitById: vi.fn(),
  reassertUnitClaim: vi.fn(),
  recordRunSuccess: vi.fn(),
  recordRunFinished: vi.fn(),
  requestedRunAt: vi.fn(),
  recordRunFailure: vi.fn(),
  recordRunTimeout: vi.fn(),
  deferClaimedRun: vi.fn(),
  recordRunPartial: vi.fn(),
  parkUnit: vi.fn(),
  startWorkflow: vi.fn(),
  emittedCount: vi.fn(),
  liveEmittedCount: vi.fn(),
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
}))

const activityCancellation = vi.hoisted(() => ({ controller: new AbortController() }))

vi.mock('@temporalio/activity', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@temporalio/activity')>()),
  Context: {
    current: () => ({
      info: { workflowExecution: { workflowId: 'wf', runId: 'run' } },
      heartbeat: vi.fn(),
      cancellationSignal: activityCancellation.controller.signal,
    }),
  },
}))

vi.mock('../main', () => ({
  svc: {
    postgres: { writer: {} },
    redis: {},
    dataSinkWorkerEmitter: {},
    temporal: { workflow: { start: mocks.startWorkflow } },
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() },
  },
}))

vi.mock('@crowd/logging', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/logging')>()),
  getChildLogger: () => mocks.log,
}))

vi.mock('@crowd/connectors', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/connectors')>()),
  getManifest: () => ({}),
  getSync: () => ({ cadenceMinutes: 5, schema: {}, run: mocks.run }),
  findSync: () => ({ cadenceMinutes: 5 }),
  createTokenPool: () => ({ acquire: vi.fn(), park: vi.fn(), invalidate: vi.fn() }),
  createHttpClient: () => ({ requestCount: () => 0, tokenGroupRefusal: mocks.tokenGroupRefusal }),
  createEmit: () => ({
    emit: vi.fn(),
    emittedCount: mocks.emittedCount,
    liveEmittedCount: mocks.liveEmittedCount,
  }),
}))

vi.mock('@crowd/data-access-layer/src/connectors', () => ({
  getUnitById: mocks.getUnitById,
  reassertUnitClaim: mocks.reassertUnitClaim,
  recordRunSuccess: mocks.recordRunSuccess,
  recordRunFinished: mocks.recordRunFinished,
  deferClaimedRun: mocks.deferClaimedRun,
  recordRunPartial: mocks.recordRunPartial,
  recordRunFailure: mocks.recordRunFailure,
  recordRunTimeout: mocks.recordRunTimeout,
  parkUnit: mocks.parkUnit,
  recordShadowRecords: vi.fn(),
}))

vi.mock('@crowd/data-access-layer/src/integrations', () => ({
  fetchIntegrationById: async () => ({ segmentId: 'segment-1' }),
}))

vi.mock(
  '@crowd/data-access-layer/src/old/apps/integration_stream_worker/integrationStream.repo',
  () => ({
    default: class {
      publishExternalResult = vi.fn()
    },
  }),
)

vi.mock('@crowd/data-access-layer/src/queryExecutor', () => ({
  dbStoreQx: vi.fn(() => ({})),
}))

vi.mock('../scheduling', () => ({
  cadenceRunAt: () => CADENCE_RUN_AT,
  shortDeferRunAt: () => SHORT_DEFER_RUN_AT,
  failureRunAt: () => SHORT_DEFER_RUN_AT,
  requestedRunAt: mocks.requestedRunAt,
}))

const UNIT = {
  id: 'unit-1',
  integrationId: 'integration-1',
  platform: 'octolens',
  syncName: 'mentionPoll',
  channelId: 'channel',
  channelName: 'channel',
  watermark: { cursor: 'before' },
  emitEnabled: true,
  consecutiveFailures: 0,
}

function runReturning(outcome: SyncOutcome) {
  mocks.run.mockImplementation(async (ctx: SyncContext<unknown>) => {
    await ctx.commitWatermark({ cursor: 'after' })
    return outcome
  })
}

beforeEach(() => {
  vi.clearAllMocks()
  activityCancellation.controller = new AbortController()
  mocks.emittedCount.mockReturnValue(3)
  mocks.liveEmittedCount.mockReturnValue(2)
  mocks.getUnitById.mockResolvedValue(UNIT)
  mocks.reassertUnitClaim.mockResolvedValue(true)
  for (const write of [
    mocks.recordRunSuccess,
    mocks.recordRunFinished,
    mocks.recordRunPartial,
    mocks.parkUnit,
    mocks.recordRunFailure,
    mocks.deferClaimedRun,
  ]) {
    write.mockResolvedValue(1)
  }
  mocks.requestedRunAt.mockReturnValue(BOUNDED_REQUESTED_RUN_AT)
})

describe('executeSync worker shutdown', () => {
  it('stops at the next budget check once the worker asks for cancellation and keeps its progress', async () => {
    const budgetChecks: boolean[] = []
    mocks.run.mockImplementation(async (ctx: SyncContext<unknown>) => {
      budgetChecks.push(ctx.hasRunBudget())
      await ctx.commitWatermark({ cursor: 'after' })
      activityCancellation.controller.abort(new Error('WORKER_SHUTDOWN'))
      budgetChecks.push(ctx.hasRunBudget())
      return { complete: budgetChecks[1] }
    })

    await executeSync(UNIT.id)

    expect(budgetChecks).toEqual([true, false])
    expect(mocks.recordRunSuccess).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      { watermark: { cursor: 'after' }, emittedCount: 3, complete: false },
      SHORT_DEFER_RUN_AT,
    )
    expect(mocks.log.info).toHaveBeenCalledWith(
      expect.objectContaining({
        event: 'sync_run_summary',
        cancellationReason: 'WORKER_SHUTDOWN',
        emittedCount: 3,
        liveEmittedCount: 2,
      }),
      'sync run summary',
    )
  })

  it('only defers a run cancelled before it made any progress, leaving the unit state untouched', async () => {
    mocks.emittedCount.mockReturnValue(0)
    mocks.run.mockImplementation(async () => {
      activityCancellation.controller.abort(new Error('WORKER_SHUTDOWN'))
      return { complete: false }
    })

    await executeSync(UNIT.id)

    expect(mocks.deferClaimedRun).toHaveBeenCalledWith({}, UNIT.id, 'run', SHORT_DEFER_RUN_AT)
    expect(mocks.recordRunSuccess).not.toHaveBeenCalled()
  })
})

describe('executeSync claim', () => {
  it('claims the unit for its workflow run and logs when a newer run took the claim', async () => {
    runReturning({ complete: true })
    mocks.recordRunSuccess.mockResolvedValueOnce(0)

    await executeSync(UNIT.id)

    expect(mocks.reassertUnitClaim).toHaveBeenCalledWith({}, UNIT.id, 'run')
    expect(mocks.log.warn).toHaveBeenCalledWith(
      { event: 'sync_run_claim_lost' },
      'sync run lost its claim to a newer run, its end state was not recorded',
    )
  })
})

describe('executeSync outcome scheduling', () => {
  it.each<[SyncOutcome, boolean, Date]>([
    [{ complete: true }, true, CADENCE_RUN_AT],
    [{ complete: false }, false, SHORT_DEFER_RUN_AT],
    [{ complete: false, resumeAtCadence: true }, false, CADENCE_RUN_AT],
    [{ complete: false, nextRunAt: REQUESTED_NEXT_RUN_AT }, false, SHORT_DEFER_RUN_AT],
    [{ complete: false, finished: true }, false, SHORT_DEFER_RUN_AT],
    [{ complete: true, nextRunAt: REQUESTED_NEXT_RUN_AT }, true, BOUNDED_REQUESTED_RUN_AT],
  ])('records %j as complete=%s, next run at %s', async (outcome, complete, nextRunAt) => {
    runReturning(outcome)

    await executeSync(UNIT.id)

    expect(mocks.recordRunSuccess).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      { watermark: { cursor: 'after' }, emittedCount: 3, complete },
      nextRunAt,
    )
    expect(mocks.recordRunFinished).not.toHaveBeenCalled()
  })

  it('bounds a requested next run of a complete outcome instead of using the cadence', async () => {
    runReturning({ complete: true, nextRunAt: REQUESTED_NEXT_RUN_AT })

    await executeSync(UNIT.id)

    expect(mocks.requestedRunAt).toHaveBeenCalledWith(REQUESTED_NEXT_RUN_AT)
    expect(mocks.log.info).toHaveBeenCalledWith(
      expect.objectContaining({ outcome: 'success', nextRunAt: BOUNDED_REQUESTED_RUN_AT }),
      'sync run summary',
    )
  })

  it('ignores a requested next run of an incomplete outcome', async () => {
    runReturning({ complete: false, nextRunAt: REQUESTED_NEXT_RUN_AT })

    await executeSync(UNIT.id)

    expect(mocks.requestedRunAt).not.toHaveBeenCalled()
  })

  it('stops the unit when a complete outcome says the sync is finished', async () => {
    runReturning({ complete: true, finished: true, nextRunAt: REQUESTED_NEXT_RUN_AT })

    await executeSync(UNIT.id)

    expect(mocks.recordRunFinished).toHaveBeenCalledWith({}, UNIT.id, 'run', {
      watermark: { cursor: 'after' },
      emittedCount: 3,
      complete: true,
    })
    expect(mocks.recordRunSuccess).not.toHaveBeenCalled()
    expect(mocks.log.info).toHaveBeenCalledWith(
      expect.objectContaining({ event: 'sync_run_summary', outcome: 'finished', complete: true }),
      'sync run summary',
    )
  })
})

describe('executeSync claim', () => {
  it('re-locks the unit before reading it, so the whole run is covered by lockedAt', async () => {
    runReturning({ complete: true })

    await executeSync(UNIT.id)

    expect(mocks.reassertUnitClaim).toHaveBeenCalledWith({}, UNIT.id, 'run')
    expect(mocks.reassertUnitClaim.mock.invocationCallOrder[0]).toBeLessThan(
      mocks.getUnitById.mock.invocationCallOrder[0],
    )
  })

  it('does not run at all when the unit is no longer active', async () => {
    mocks.reassertUnitClaim.mockResolvedValueOnce(false)

    await executeSync(UNIT.id)

    expect(mocks.getUnitById).not.toHaveBeenCalled()
  })
})

describe('executeSync failure', () => {
  it.each<[number | null, ConnectorError]>([
    [3, new ProviderAccessDeniedError('github access denied: ip allow list')],
    [5, new ProviderAuthError('github unauthorized')],
    [null, new ProviderContractError('github forbidden: Resource not accessible by integration')],
  ])('dead-letters after %s failures for %s', async (deadLetterAfter, error) => {
    mocks.run.mockRejectedValue(error)

    const thrown = await executeSync(UNIT.id).catch((e: ApplicationFailure) => e)

    expect(thrown).toBeInstanceOf(ApplicationFailure)
    expect(thrown).toMatchObject({
      type: SYNC_RUN_FAILURE_RECORDED,
      message: error.message,
      cause: error,
    })

    expect(mocks.recordRunFailure).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      error.errorClass,
      error.message,
      deadLetterAfter,
      SHORT_DEFER_RUN_AT,
      null,
    )
  })

  it('records the org refusal when the run ends as repository not found after the token group switch', async () => {
    const refusal = new ProviderAccessDeniedError('github access denied: ip allow list')
    mocks.tokenGroupRefusal.mockReturnValueOnce(refusal)
    mocks.run.mockRejectedValue(new RepositoryNotFoundError('github repository not found'))

    await expect(executeSync(UNIT.id)).rejects.toMatchObject({ cause: refusal })

    expect(mocks.recordRunFailure).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      'provider.access_denied',
      refusal.message,
      3,
      SHORT_DEFER_RUN_AT,
      null,
    )
  })
})

describe('executeSync rename', () => {
  const GITHUB_UNIT = {
    ...UNIT,
    platform: 'github-nango',
    syncName: 'issues',
    channelId: '123456',
    channelName: 'https://github.com/facebookincubator/create-react-app',
  }
  const CURRENT_URL = 'https://github.com/react/create-react-app'
  const renamed = () => new RepositoryRenamedError(CURRENT_URL)

  beforeEach(() => {
    mocks.getUnitById.mockResolvedValue(GITHUB_UNIT)
  })

  it('a rename keeps committed progress, reschedules at cadence and starts the rename workflow once', async () => {
    mocks.run.mockImplementation(async (ctx: SyncContext<unknown>) => {
      await ctx.commitWatermark({ cursor: 'after' })
      throw renamed()
    })

    await expect(executeSync(UNIT.id)).resolves.toBeUndefined()

    expect(mocks.recordRunPartial).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      { watermark: { cursor: 'after' }, emittedCount: 3 },
      CADENCE_RUN_AT,
      'provider.repository_renamed',
      `repository renamed to ${CURRENT_URL}`,
    )
    expect(mocks.parkUnit).not.toHaveBeenCalled()
    expect(mocks.recordRunFailure).not.toHaveBeenCalled()
    expect(mocks.startWorkflow).toHaveBeenCalledTimes(1)
    expect(mocks.startWorkflow).toHaveBeenCalledWith('applyGithubRename', {
      taskQueue: 'connectors',
      workflowId: 'connectors-github-rename/integration-1/123456',
      workflowIdReusePolicy: WorkflowIdReusePolicy.ALLOW_DUPLICATE,
      workflowIdConflictPolicy: WorkflowIdConflictPolicy.USE_EXISTING,
      workflowExecutionTimeout: '1 hour',
      args: [
        {
          integrationId: 'integration-1',
          from: GITHUB_UNIT.channelName,
          to: CURRENT_URL,
        },
      ],
    })
    expect(mocks.log.info).toHaveBeenCalledWith(
      expect.objectContaining({ event: 'sync_run_summary', outcome: 'renamed' }),
      'sync run summary',
    )
  })

  it('a rename without progress parks the unit at cadence', async () => {
    mocks.getUnitById.mockResolvedValue({ ...GITHUB_UNIT, watermark: null })
    mocks.run.mockRejectedValue(renamed())

    await executeSync(UNIT.id)

    expect(mocks.parkUnit).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      CADENCE_RUN_AT,
      'provider.repository_renamed',
      `repository renamed to ${CURRENT_URL}`,
    )
    expect(mocks.recordRunPartial).not.toHaveBeenCalled()
    expect(mocks.recordRunFailure).not.toHaveBeenCalled()
    expect(mocks.startWorkflow).toHaveBeenCalledTimes(1)
  })

  it('a failed rename workflow start does not fail the run', async () => {
    mocks.getUnitById.mockResolvedValue({ ...GITHUB_UNIT, watermark: null })
    mocks.run.mockRejectedValue(renamed())
    mocks.startWorkflow.mockRejectedValue(new Error('temporal unavailable'))

    await expect(executeSync(UNIT.id)).resolves.toBeUndefined()

    expect(mocks.parkUnit).toHaveBeenCalledTimes(1)
    expect(mocks.recordRunFailure).not.toHaveBeenCalled()
    expect(mocks.log.error).toHaveBeenCalledWith(
      expect.objectContaining({ event: 'github_rename_start_failed', to: CURRENT_URL }),
      expect.any(String),
    )
  })
})

describe('recordSyncRunTimeout', () => {
  const ATTEMPT_STARTED_AT = '2026-10-26T03:03:11.000Z'

  it('logs a failed run summary with the timeout class when the timeout is recorded', async () => {
    mocks.recordRunTimeout.mockResolvedValue(1)

    await recordSyncRunTimeout(UNIT.id, 'HEARTBEAT', ATTEMPT_STARTED_AT)

    expect(mocks.recordRunTimeout).toHaveBeenCalledWith(
      {},
      UNIT.id,
      'run',
      'sync run timed out (HEARTBEAT)',
      new Date(ATTEMPT_STARTED_AT),
    )
    expect(mocks.log.error).toHaveBeenCalledWith(
      expect.objectContaining({
        event: 'sync_run_summary',
        outcome: 'failed',
        errorClass: 'worker.timeout',
        errorMessage: 'sync run timed out (HEARTBEAT)',
        consecutiveFailures: 1,
      }),
      'sync run summary',
    )
  })

  it('logs that the attempt already finished when nothing was recorded', async () => {
    mocks.recordRunTimeout.mockResolvedValue(0)

    await recordSyncRunTimeout(UNIT.id, 'HEARTBEAT', ATTEMPT_STARTED_AT)

    expect(mocks.log.error).not.toHaveBeenCalled()
    expect(mocks.log.info).toHaveBeenCalledWith(
      expect.objectContaining({ event: 'sync_run_timeout_ignored', timeoutType: 'HEARTBEAT' }),
      expect.any(String),
    )
  })

  it('still logs the failed summary when a retried recorder finds its own timeout already written', async () => {
    mocks.recordRunTimeout.mockResolvedValue(0)
    mocks.getUnitById
      .mockResolvedValueOnce(UNIT)
      .mockResolvedValueOnce({ ...UNIT, consecutiveFailures: 1, lastErrorClass: 'worker.timeout' })

    await recordSyncRunTimeout(UNIT.id, 'HEARTBEAT', ATTEMPT_STARTED_AT)

    expect(mocks.recordRunTimeout).toHaveBeenCalledTimes(1)
    expect(mocks.log.error).toHaveBeenCalledWith(
      expect.objectContaining({
        event: 'sync_run_summary',
        outcome: 'failed',
        errorClass: 'worker.timeout',
        consecutiveFailures: 1,
      }),
      'sync run summary',
    )
  })

  it('does nothing when the unit no longer exists', async () => {
    mocks.getUnitById.mockResolvedValue(null)

    await recordSyncRunTimeout(UNIT.id, 'HEARTBEAT', ATTEMPT_STARTED_AT)

    expect(mocks.recordRunTimeout).not.toHaveBeenCalled()
  })
})
