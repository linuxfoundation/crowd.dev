import { beforeEach, describe, expect, it, vi } from 'vitest'

import { gerritTeardownSweep } from './gerritTeardownSweep'

const mocks = vi.hoisted(() => ({
  listDeletedGerritIntegrationsWithLiveUnits: vi.fn(),
  teardownGerritIntegration: vi.fn(),
  isCancellation: vi.fn(),
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() },
}))

vi.mock('@temporalio/workflow', () => ({
  proxyActivities: () => ({
    listDeletedGerritIntegrationsWithLiveUnits: mocks.listDeletedGerritIntegrationsWithLiveUnits,
    teardownGerritIntegration: mocks.teardownGerritIntegration,
  }),
  isCancellation: mocks.isCancellation,
  log: mocks.log,
}))

describe('gerritTeardownSweep', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.isCancellation.mockReturnValue(false)
  })

  it('tears down each integration in turn and counts a failure without stopping', async () => {
    mocks.listDeletedGerritIntegrationsWithLiveUnits.mockResolvedValue(['g1', 'g2', 'g3'])
    let running = 0
    mocks.teardownGerritIntegration.mockImplementation(async (integrationId: string) => {
      running += 1
      expect(running).toBe(1)
      await new Promise((resolve) => setTimeout(resolve, 0))
      running -= 1
      if (integrationId === 'g2') {
        throw new Error('connection reset')
      }
      return 4
    })

    await expect(gerritTeardownSweep()).resolves.toEqual({
      integrations: 3,
      tornDown: 2,
      failed: 1,
    })
    expect(mocks.teardownGerritIntegration.mock.calls).toEqual([['g1'], ['g2'], ['g3']])
    expect(mocks.log.error).toHaveBeenCalledWith(
      expect.any(String),
      expect.objectContaining({ integrationId: 'g2', error: 'connection reset' }),
    )

    vi.clearAllMocks()
    mocks.listDeletedGerritIntegrationsWithLiveUnits.mockResolvedValue(['g1', 'g2'])
    const cancelled = new Error('cancelled')
    mocks.isCancellation.mockImplementation((err) => err === cancelled)
    mocks.teardownGerritIntegration.mockRejectedValue(cancelled)
    await expect(gerritTeardownSweep()).rejects.toBe(cancelled)
    expect(mocks.teardownGerritIntegration).toHaveBeenCalledTimes(1)
  })
})
