import { beforeEach, describe, expect, it, vi } from 'vitest'

import { migrateLegacyGithubIntegrations } from './migrateLegacyGithubIntegrations'

const mocks = vi.hoisted(() => ({
  calls: [] as string[],
  listLegacyGithubIntegrationsToMigrate: vi.fn(),
  prepareLegacyGithubMigration: vi.fn(),
  disconnectLegacyGithubIntegration: vi.fn(),
  connectGithubNangoIntegration: vi.fn(),
  sleep: vi.fn(),
  log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() },
}))

vi.mock('@temporalio/workflow', () => ({
  proxyActivities: () => ({
    listLegacyGithubIntegrationsToMigrate: mocks.listLegacyGithubIntegrationsToMigrate,
    prepareLegacyGithubMigration: mocks.prepareLegacyGithubMigration,
    disconnectLegacyGithubIntegration: mocks.disconnectLegacyGithubIntegration,
    connectGithubNangoIntegration: mocks.connectGithubNangoIntegration,
  }),
  sleep: mocks.sleep,
  log: mocks.log,
  ApplicationFailure: { nonRetryable: (message: string) => new Error(message) },
}))

const ready = (segmentId: string) => ({
  status: 'ready',
  segmentId,
  payload: { mapping: { [`https://github.com/dummy-org/${segmentId}`]: segmentId } },
})

describe('migrateLegacyGithubIntegrations', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.calls.length = 0
    mocks.sleep.mockImplementation(async (ms: number) => void mocks.calls.push(`sleep ${ms}`))
    mocks.disconnectLegacyGithubIntegration.mockImplementation(
      async ({ integrationId }) => void mocks.calls.push(`disconnect ${integrationId}`),
    )
    mocks.connectGithubNangoIntegration.mockImplementation(
      async ({ legacyIntegrationId }) => void mocks.calls.push(`connect ${legacyIntegrationId}`),
    )
  })

  it('checks each integration right before it disconnects and reconnects it, pausing after a migration and leaving skipped ones connected', async () => {
    mocks.listLegacyGithubIntegrationsToMigrate.mockResolvedValue([
      { id: 'i1', segmentId: 's1' },
      { id: 'i2', segmentId: 's2' },
      { id: 'i3', segmentId: 's3' },
    ])
    const prepared: Record<string, unknown> = {
      i1: ready('s1'),
      i2: { status: 'skipped', reason: 'no_repos' },
      i3: ready('s3'),
    }
    mocks.prepareLegacyGithubMigration.mockImplementation(async ({ integrationId }) => {
      mocks.calls.push(`prepare ${integrationId}`)
      return prepared[integrationId]
    })

    await expect(
      migrateLegacyGithubIntegrations({ limit: 3, delaySeconds: 30, integrationIds: ['i1'] }),
    ).resolves.toEqual({
      selected: 3,
      migrated: 2,
      skipped: [{ integrationId: 'i2', reason: 'no_repos' }],
    })

    expect(mocks.listLegacyGithubIntegrationsToMigrate).toHaveBeenCalledWith({
      limit: 3,
      integrationIds: ['i1'],
    })
    expect(mocks.calls).toEqual([
      'prepare i1',
      'disconnect i1',
      'connect i1',
      'sleep 30000',
      'prepare i2',
      'prepare i3',
      'disconnect i3',
      'connect i3',
    ])
    expect(mocks.connectGithubNangoIntegration).toHaveBeenLastCalledWith({
      legacyIntegrationId: 'i3',
      segmentId: 's3',
      payload: ready('s3').payload,
    })
  })

  it('stops at the first integration that cannot be reconnected', async () => {
    mocks.listLegacyGithubIntegrationsToMigrate.mockResolvedValue([
      { id: 'i1', segmentId: 's1' },
      { id: 'i2', segmentId: 's2' },
    ])
    mocks.prepareLegacyGithubMigration.mockResolvedValue(ready('s1'))
    mocks.connectGithubNangoIntegration.mockRejectedValue(new Error('backend down'))

    await expect(migrateLegacyGithubIntegrations({ limit: 2 })).rejects.toThrow('backend down')

    expect(mocks.prepareLegacyGithubMigration).toHaveBeenCalledTimes(1)
    expect(mocks.calls).toEqual(['disconnect i1'])
  })

  it.each([
    { limit: 0 },
    { limit: 1.5 },
    { limit: 1, delaySeconds: -1 },
    { limit: 1, integrationIds: [] },
  ])('refuses the input %j before reading any integration', async (input) => {
    await expect(migrateLegacyGithubIntegrations(input)).rejects.toThrow()

    expect(mocks.listLegacyGithubIntegrationsToMigrate).not.toHaveBeenCalled()
  })
})
