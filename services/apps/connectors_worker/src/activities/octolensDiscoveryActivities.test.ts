import { beforeEach, describe, expect, it, vi } from 'vitest'

import {
  discoverOctolensWorkspace,
  finishOctolensDiscovery,
  prepareOctolensDiscovery,
  runOctolensDiscovery,
} from './octolensDiscoveryActivities'

const calls: string[] = []
const record =
  <T>(name: string, value: T) =>
  async (...args: unknown[]) => {
    calls.push(`${name}${args.length > 1 ? ` ${JSON.stringify(args.slice(1))}` : ''}`)
    return value
  }

const mocks = vi.hoisted(() => ({
  findOrCreateOctolensAnchorIntegration: vi.fn(),
  reconcileOctolensKeywordMappings: vi.fn(),
  softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings: vi.fn(),
  listOctolensMentionPollUnits: vi.fn(),
  listOctolensKeywordsAwaitingBackfill: vi.fn(),
  restartOctolensKeywordBackfills: vi.fn(),
  markOctolensKeywordsBackfillQueued: vi.fn(),
  lockOctolensKeywordBackfillQueue: vi.fn(),
  upsertSyncUnits: vi.fn(),
  reviveDeadLetteredSyncUnits: vi.fn(),
  pauseSyncUnitsOutsideChannels: vi.fn(),
  resumePausedSyncUnitsInChannels: vi.fn(),
  getCredential: vi.fn(),
  discover: vi.fn(),
  runMappingDiscovery: vi.fn(),
  isOctolensCredentialConfigured: vi.fn(),
  listOctolensWorkspaces: vi.fn(),
}))

vi.mock('../main', () => ({
  svc: {
    postgres: { writer: {} },
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), child: vi.fn(() => ({})) },
  },
}))

vi.mock('@crowd/data-access-layer/src/queryExecutor', () => ({
  dbStoreQx: vi.fn(() => {
    const qx: { tx: (fn: (tx: unknown) => Promise<unknown>) => Promise<unknown> } = {
      tx: async (fn) => fn(qx),
    }
    return qx
  }),
}))

vi.mock('@crowd/data-access-layer/src/octolens', () => ({
  DEFAULT_OCTOLENS_WORKSPACE: 'octolens-global',
  findOrCreateOctolensAnchorIntegration: mocks.findOrCreateOctolensAnchorIntegration,
  reconcileOctolensKeywordMappings: mocks.reconcileOctolensKeywordMappings,
  softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings:
    mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
  listOctolensMentionPollUnits: mocks.listOctolensMentionPollUnits,
  listOctolensKeywordsAwaitingBackfill: mocks.listOctolensKeywordsAwaitingBackfill,
  restartOctolensKeywordBackfills: mocks.restartOctolensKeywordBackfills,
  markOctolensKeywordsBackfillQueued: mocks.markOctolensKeywordsBackfillQueued,
  lockOctolensKeywordBackfillQueue: mocks.lockOctolensKeywordBackfillQueue,
}))

vi.mock('@crowd/data-access-layer/src/connectors', () => ({
  upsertSyncUnits: mocks.upsertSyncUnits,
  reviveDeadLetteredSyncUnits: mocks.reviveDeadLetteredSyncUnits,
  pauseSyncUnitsOutsideChannels: mocks.pauseSyncUnitsOutsideChannels,
  resumePausedSyncUnitsInChannels: mocks.resumePausedSyncUnitsInChannels,
}))

vi.mock('@crowd/connectors', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/connectors')>()),
  getCredential: mocks.getCredential,
  getManifest: () => ({ discover: mocks.discover }),
  isOctolensCredentialConfigured: mocks.isOctolensCredentialConfigured,
  listOctolensWorkspaces: mocks.listOctolensWorkspaces,
}))

vi.mock('@crowd/connectors/src/connectors/octolens/deps', () => ({
  resolveOctolensProjectSegmentId: vi.fn(),
}))

vi.mock('@crowd/connectors/src/connectors/octolens/mappingDiscovery', () => ({
  runMappingDiscovery: mocks.runMappingDiscovery,
}))

const MAPPINGS = [
  { keywordId: 1, keyword: 'ebpf', segmentId: 'segment-ebpf' },
  { keywordId: 3, keyword: 'valkey', segmentId: 'segment-valkey' },
]

function useWorkspaces(...workspaces: string[]) {
  mocks.listOctolensWorkspaces.mockReturnValue(workspaces)
  mocks.discover.mockResolvedValue(workspaces.map((w) => ({ channelId: w, channelName: w })))
}

beforeEach(() => {
  vi.clearAllMocks()
  calls.length = 0
  mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([])
  mocks.restartOctolensKeywordBackfills.mockResolvedValue({ outcome: 'applied', watermark: {} })
  mocks.markOctolensKeywordsBackfillQueued.mockResolvedValue(1)
  mocks.isOctolensCredentialConfigured.mockReturnValue(true)
  useWorkspaces('octolens-global')
  mocks.findOrCreateOctolensAnchorIntegration.mockImplementation(
    record('anchor', { id: 'anchor', created: false, restored: false }),
  )
  mocks.getCredential.mockImplementation(async (_qx, _id, workspace: string) => ({
    platform: 'octolens',
    kind: 'octolens-token',
    data: { token: `token-${workspace}` },
  }))
  mocks.upsertSyncUnits.mockImplementation(record('upsertSyncUnits', 1))
  mocks.resumePausedSyncUnitsInChannels.mockImplementation(record('resume', []))
  mocks.pauseSyncUnitsOutsideChannels.mockImplementation(record('pause', []))
  mocks.reviveDeadLetteredSyncUnits.mockImplementation(record('revive', 0))
  mocks.reconcileOctolensKeywordMappings.mockImplementation(
    record('reconcile', { deactivated: 4, created: [], restored: [] }),
  )
  mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings.mockImplementation(
    record('softDelete', []),
  )
  mocks.runMappingDiscovery.mockImplementation(
    async ({
      token,
      reconcileMappings,
    }: {
      token: string
      reconcileMappings: (m: typeof MAPPINGS) => Promise<number>
    }) => {
      calls.push(`discover ${token}`)
      const deactivated = await reconcileMappings(MAPPINGS)
      return { complete: true, mappings: MAPPINGS.length, deactivated }
    },
  )
})

describe('prepareOctolensDiscovery', () => {
  it('ensures one mention poll unit per workspace on the anchor, with emitEnabled', async () => {
    useWorkspaces('cncf', 'octolens-global')

    expect(await prepareOctolensDiscovery()).toEqual({
      anchorId: 'anchor',
      workspaces: ['cncf', 'octolens-global'],
    })
    expect(mocks.upsertSyncUnits).toHaveBeenCalledWith(
      expect.anything(),
      ['cncf', 'octolens-global'].map((channel) => ({
        integrationId: 'anchor',
        platform: 'octolens',
        channelId: channel,
        channelName: channel,
        syncName: 'mentionPoll',
        emitEnabled: true,
      })),
    )
    expect(mocks.resumePausedSyncUnitsInChannels).toHaveBeenCalledWith(
      expect.anything(),
      'anchor',
      'mentionPoll',
      ['cncf', 'octolens-global'],
    )
    expect(mocks.pauseSyncUnitsOutsideChannels).toHaveBeenCalledWith(
      expect.anything(),
      'anchor',
      'mentionPoll',
      ['cncf', 'octolens-global'],
    )
  })

  it('creates nothing when no Octolens key is configured', async () => {
    mocks.isOctolensCredentialConfigured.mockReturnValue(false)
    mocks.listOctolensMentionPollUnits.mockResolvedValue([])

    expect(await prepareOctolensDiscovery()).toEqual({ anchorId: null, workspaces: [] })
    expect(mocks.pauseSyncUnitsOutsideChannels).not.toHaveBeenCalled()
    expect(mocks.findOrCreateOctolensAnchorIntegration).not.toHaveBeenCalled()
    expect(mocks.upsertSyncUnits).not.toHaveBeenCalled()
  })

  it('pauses every existing mention poll when the last key is removed', async () => {
    mocks.isOctolensCredentialConfigured.mockReturnValue(false)
    mocks.listOctolensMentionPollUnits.mockResolvedValue([
      { id: 'unit-lf', integrationId: 'anchor', channelId: 'octolens-global' },
      { id: 'unit-cncf', integrationId: 'anchor', channelId: 'cncf' },
    ])

    await prepareOctolensDiscovery()

    expect(mocks.pauseSyncUnitsOutsideChannels).toHaveBeenCalledTimes(1)
    expect(mocks.pauseSyncUnitsOutsideChannels).toHaveBeenCalledWith(
      expect.anything(),
      'anchor',
      'mentionPoll',
      [],
    )
    expect(mocks.findOrCreateOctolensAnchorIntegration).not.toHaveBeenCalled()
  })
})

describe('discoverOctolensWorkspace', () => {
  const UNITS = [
    { id: 'unit-lf', integrationId: 'anchor', channelId: 'octolens-global' },
    { id: 'unit-cncf', integrationId: 'anchor', channelId: 'cncf' },
  ]

  it("queues newly mapped keywords on its workspace's unit and marks them queued", async () => {
    mocks.listOctolensMentionPollUnits.mockResolvedValue(UNITS)
    mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11, 12])

    await discoverOctolensWorkspace('anchor', 'cncf')

    expect(mocks.listOctolensKeywordsAwaitingBackfill).toHaveBeenCalledWith(
      expect.anything(),
      'cncf',
    )
    expect(mocks.restartOctolensKeywordBackfills).toHaveBeenCalledWith(
      expect.anything(),
      'unit-cncf',
      [11, 12],
    )
    expect(mocks.markOctolensKeywordsBackfillQueued).toHaveBeenCalledWith(
      expect.anything(),
      'cncf',
      [11, 12],
    )
  })

  it.each(['locked', 'changed', 'inactive', 'missing'])(
    'leaves keywords awaiting backfill when the queue write is %s',
    async (outcome) => {
      mocks.listOctolensMentionPollUnits.mockResolvedValue(UNITS)
      mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11])
      mocks.restartOctolensKeywordBackfills.mockResolvedValue({ outcome, watermark: null })

      await discoverOctolensWorkspace('anchor', 'octolens-global')

      expect(mocks.restartOctolensKeywordBackfills).toHaveBeenCalledWith(
        expect.anything(),
        'unit-lf',
        [11],
      )
      expect(mocks.markOctolensKeywordsBackfillQueued).not.toHaveBeenCalled()
    },
  )

  it('queues only keywords still pending under the lock, so a stale attempt restarts nothing', async () => {
    mocks.listOctolensMentionPollUnits.mockResolvedValue(UNITS)
    mocks.listOctolensKeywordsAwaitingBackfill
      .mockResolvedValueOnce([11, 12])
      .mockResolvedValueOnce([])

    await discoverOctolensWorkspace('anchor', 'cncf')

    expect(mocks.lockOctolensKeywordBackfillQueue).toHaveBeenCalledWith(expect.anything(), 'cncf')
    expect(mocks.lockOctolensKeywordBackfillQueue.mock.invocationCallOrder[0]).toBeLessThan(
      mocks.listOctolensKeywordsAwaitingBackfill.mock.invocationCallOrder[1],
    )
    expect(mocks.restartOctolensKeywordBackfills).not.toHaveBeenCalled()
    expect(mocks.markOctolensKeywordsBackfillQueued).not.toHaveBeenCalled()
  })

  it('still reports the reconcile when queueing fails, so the run cleanup goes ahead', async () => {
    mocks.listOctolensMentionPollUnits.mockResolvedValue(UNITS)
    mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11])
    mocks.restartOctolensKeywordBackfills.mockRejectedValue(new Error('db down'))

    const result = await discoverOctolensWorkspace('anchor', 'cncf')

    expect(result.reconciled).toBe(true)
    expect(mocks.markOctolensKeywordsBackfillQueued).not.toHaveBeenCalled()
  })

  it('queues nothing after an incomplete snapshot, whose routing may be stale', async () => {
    mocks.listOctolensMentionPollUnits.mockResolvedValue(UNITS)
    mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11])
    mocks.runMappingDiscovery.mockResolvedValue({ complete: false, mappings: 0, deactivated: 0 })

    await discoverOctolensWorkspace('anchor', 'cncf')

    expect(mocks.restartOctolensKeywordBackfills).not.toHaveBeenCalled()
    expect(mocks.markOctolensKeywordsBackfillQueued).not.toHaveBeenCalled()
  })

  it('queues nothing when discovery fails', async () => {
    mocks.runMappingDiscovery.mockRejectedValue(new Error('down'))
    mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11])

    await expect(discoverOctolensWorkspace('anchor', 'cncf')).rejects.toThrow('down')
    expect(mocks.restartOctolensKeywordBackfills).not.toHaveBeenCalled()
  })

  it('discovers with the workspace key, reconciles that workspace, then revives its unit', async () => {
    const result = await discoverOctolensWorkspace('anchor', 'cncf')

    expect(calls).toEqual([
      'discover token-cncf',
      `reconcile ["cncf",${JSON.stringify(MAPPINGS)}]`,
      'revive ["anchor","mentionPoll","cncf"]',
    ])
    expect(result).toEqual({
      workspace: 'cncf',
      complete: true,
      mappings: 2,
      deactivated: 4,
      reconciled: true,
    })
    expect(
      mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
    ).not.toHaveBeenCalled()
  })

  it('throws without reviving when Octolens rejects the key', async () => {
    mocks.runMappingDiscovery.mockRejectedValue(new Error('provider authentication failed'))

    await expect(discoverOctolensWorkspace('anchor', 'cncf')).rejects.toThrow(
      'provider authentication failed',
    )
    expect(mocks.reviveDeadLetteredSyncUnits).not.toHaveBeenCalled()
  })

  it('reports no reconcile when the snapshot is incomplete', async () => {
    mocks.runMappingDiscovery.mockResolvedValue({ complete: false, mappings: 0, deactivated: 0 })

    expect(await discoverOctolensWorkspace('anchor', 'cncf')).toMatchObject({ reconciled: false })
    expect(mocks.reconcileOctolensKeywordMappings).not.toHaveBeenCalled()
  })
})

describe('finishOctolensDiscovery', () => {
  it('soft-deletes empty subproject integrations once', async () => {
    await finishOctolensDiscovery()

    expect(
      mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
    ).toHaveBeenCalledTimes(1)
  })
})

describe('runOctolensDiscovery (legacy single activity)', () => {
  it('discovers every workspace even after one reconciled, then soft-deletes once', async () => {
    useWorkspaces('cncf', 'lfai', 'octolens-global')

    await runOctolensDiscovery()

    expect(mocks.runMappingDiscovery).toHaveBeenCalledTimes(3)
    expect(
      mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
    ).toHaveBeenCalledTimes(1)
  })

  it('throws when every workspace failed', async () => {
    useWorkspaces('cncf', 'octolens-global')
    mocks.runMappingDiscovery.mockRejectedValue(new Error('down'))

    await expect(runOctolensDiscovery()).rejects.toThrow('down')
  })
})
