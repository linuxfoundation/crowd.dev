import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'

import { findLastProcessedRunStartedAt } from './index'

const test = withQx(base)

async function createRun(
  qx: QueryExecutor,
  integrationId: string,
  state: string,
  createdAt: string,
): Promise<string> {
  const id = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO integration.runs (id, onboarding, state, "createdAt", "updatedAt", "tenantId", "integrationId")
    VALUES ($(id), false, $(state), $(createdAt), $(createdAt), $(tenantId), $(integrationId))
    `,
    { id, state, createdAt, tenantId: DEFAULT_TENANT_ID, integrationId },
  )
  return id
}

describe('findLastProcessedRunStartedAt', () => {
  test('returns the start of the latest processed run of the same integration', async ({ qx }) => {
    const integrationId = generateUUIDv1()
    const otherIntegrationId = generateUUIDv1()

    await createRun(qx, integrationId, 'processed', '2026-12-01T10:00:00.000Z')
    await createRun(qx, integrationId, 'processed', '2026-12-05T10:00:00.000Z')
    await createRun(qx, integrationId, 'error', '2026-12-06T10:00:00.000Z')
    await createRun(qx, otherIntegrationId, 'processed', '2026-12-07T10:00:00.000Z')
    const current = await createRun(qx, integrationId, 'processing', '2026-12-08T10:00:00.000Z')

    expect(await findLastProcessedRunStartedAt(qx, current)).toBe('2026-12-05T10:00:00.000Z')
  })

  test('ignores the current run even when it is processed', async ({ qx }) => {
    const integrationId = generateUUIDv1()

    await createRun(qx, integrationId, 'processed', '2026-12-01T10:00:00.000Z')
    const current = await createRun(qx, integrationId, 'processed', '2026-12-08T10:00:00.000Z')

    expect(await findLastProcessedRunStartedAt(qx, current)).toBe('2026-12-01T10:00:00.000Z')
  })

  test('returns null when the integration has no processed run', async ({ qx }) => {
    const integrationId = generateUUIDv1()

    await createRun(qx, integrationId, 'error', '2026-12-01T10:00:00.000Z')
    const current = await createRun(qx, integrationId, 'pending', '2026-12-08T10:00:00.000Z')

    expect(await findLastProcessedRunStartedAt(qx, current)).toBeNull()
  })
})
