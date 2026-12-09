import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import { DbStore, type QueryExecutor } from '@crowd/database'
import { getServiceLogger } from '@crowd/logging'
import { withQx } from '@crowd/test-kit/db'
import { IntegrationRunState, IntegrationStreamState } from '@crowd/types'

import IntegrationStreamRepository from '../integration_stream_worker/integrationStream.repo'
import IntegrationRunRepository from './integrationRun.repo'

const test = withQx(base)
const log = getServiceLogger()

async function createRun(
  qx: QueryExecutor,
  integrationId: string,
  state: string,
  createdAt: string,
) {
  const id = generateUUIDv1()
  await qx.result(
    `INSERT INTO integration.runs (id, onboarding, state, "createdAt", "updatedAt", "tenantId", "integrationId")
     VALUES ($(id), false, $(state), $(createdAt), $(createdAt), $(tenantId), $(integrationId))`,
    { id, state, createdAt, tenantId: DEFAULT_TENANT_ID, integrationId },
  )
  return id
}

async function createStream(qx: QueryExecutor, runId: string, state: string, retries: number) {
  const id = generateUUIDv1()
  await qx.result(
    `INSERT INTO integration.streams (id, state, identifier, retries, "runId", "tenantId")
     VALUES ($(id), $(state), $(id), $(retries), $(runId), $(tenantId))`,
    { id, state, retries, runId, tenantId: DEFAULT_TENANT_ID },
  )
  return id
}

async function runState(qx: QueryExecutor, runId: string): Promise<string> {
  return (await qx.selectOne(`SELECT state FROM integration.runs WHERE id = $(runId)`, { runId }))
    .state
}

describe('integration run and stream repositories', () => {
  test('counts error streams pending retry as a number', async ({ qx, _db }) => {
    const repo = new IntegrationRunRepository(new DbStore(log, _db), log)
    const runId = await createRun(qx, generateUUIDv1(), 'processing', '2026-12-08T10:00:00Z')
    await createStream(qx, runId, IntegrationStreamState.ERROR, 10)

    expect(await repo.getErrorStreamsPendingRetry(runId, 5)).toBe(0)

    await createStream(qx, runId, IntegrationStreamState.ERROR, 1)

    expect(await repo.getErrorStreamsPendingRetry(runId, 5)).toBe(1)
  })

  test('reads the previous runs of the same integration, newest first', async ({ qx, _db }) => {
    const repo = new IntegrationRunRepository(new DbStore(log, _db), log)
    const integrationId = generateUUIDv1()
    await createRun(qx, integrationId, 'processed', '2026-12-06T10:00:00Z')
    await createRun(qx, integrationId, 'error', '2026-12-07T10:00:00Z')
    await createRun(qx, generateUUIDv1(), 'error', '2026-12-07T11:00:00Z')
    const current = await createRun(qx, integrationId, 'error', '2026-12-08T10:00:00Z')

    expect(await repo.getLastRuns(current, 3)).toEqual([
      IntegrationRunState.ERROR,
      IntegrationRunState.PROCESSED,
    ])
  })

  test('a later error keeps the error that stopped the run', async ({ qx, _db }) => {
    const repo = new IntegrationRunRepository(new DbStore(log, _db), log)
    const runId = await createRun(qx, generateUUIDv1(), 'processing', '2026-12-08T10:00:00Z')

    await repo.markRunError(runId, { location: 'stream-run-stop', message: 'Stream failed: gone' })
    await repo.markRunError(runId, { location: 'all-streams-processed' }, true)

    const { error } = await qx.selectOne(`SELECT error FROM integration.runs WHERE id = $(runId)`, {
      runId,
    })
    expect(error.location).toBe('stream-run-stop')
    expect(await runState(qx, runId)).toBe('error')
  })

  test('a rate limit does not delay a run that already failed', async ({ qx, _db }) => {
    const repo = new IntegrationStreamRepository(new DbStore(log, _db), log)
    const errored = await createRun(qx, generateUUIDv1(), 'error', '2026-12-08T10:00:00Z')
    const processing = await createRun(qx, generateUUIDv1(), 'processing', '2026-12-08T10:00:00Z')

    expect(await repo.delayRun(errored, new Date('2026-12-08T11:00:00Z'))).toBe(false)
    expect(await repo.delayRun(processing, new Date('2026-12-08T11:00:00Z'))).toBe(true)

    expect(await runState(qx, errored)).toBe('error')
    expect(await runState(qx, processing)).toBe('delayed')
  })

  test('a stream error can be recorded as out of retries', async ({ qx, _db }) => {
    const repo = new IntegrationStreamRepository(new DbStore(log, _db), log)
    const runId = await createRun(qx, generateUUIDv1(), 'processing', '2026-12-08T10:00:00Z')
    const retried = await createStream(qx, runId, IntegrationStreamState.PENDING, 0)
    const final = await createStream(qx, runId, IntegrationStreamState.PENDING, 0)

    await repo.markStreamError(retried, { message: 'blip' })
    await repo.markStreamError(final, { message: 'project gone' }, 10)

    const retries = async (id: string) =>
      (await qx.selectOne(`SELECT retries FROM integration.streams WHERE id = $(id)`, { id }))
        .retries
    expect(await retries(retried)).toBe(1)
    expect(await retries(final)).toBe(10)
  })
})
