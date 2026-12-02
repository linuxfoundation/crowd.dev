import { beforeEach, describe, expect, it, vi } from 'vitest'

import { runOctolensDiscovery } from './octolensDiscoveryActivities'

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
  listOctolensKeywordsAwaitingBackfill: vi.fn(),
  listOctolensMentionPollUnits: vi.fn(),
  queueOctolensKeywordBackfills: vi.fn(),
  markOctolensKeywordsBackfillQueued: vi.fn(),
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
  dbStoreQx: vi.fn(() => ({})),
}))

vi.mock('@crowd/data-access-layer/src/octolens', () => ({
  findOrCreateOctolensAnchorIntegration: mocks.findOrCreateOctolensAnchorIntegration,
  reconcileOctolensKeywordMappings: mocks.reconcileOctolensKeywordMappings,
  softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings:
    mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
  listOctolensKeywordsAwaitingBackfill: mocks.listOctolensKeywordsAwaitingBackfill,
  listOctolensMentionPollUnits: mocks.listOctolensMentionPollUnits,
  queueOctolensKeywordBackfills: mocks.queueOctolensKeywordBackfills,
  markOctolensKeywordsBackfillQueued: mocks.markOctolensKeywordsBackfillQueued,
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
  mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([])
  mocks.listOctolensMentionPollUnits.mockResolvedValue([
    { id: 'unit-lf', integrationId: 'anchor', channelId: 'octolens-global' },
    { id: 'unit-cncf', integrationId: 'anchor', channelId: 'cncf' },
  ])
  mocks.queueOctolensKeywordBackfills.mockResolvedValue({ outcome: 'applied', watermark: {} })
  mocks.markOctolensKeywordsBackfillQueued.mockResolvedValue(1)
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

describe('runOctolensDiscovery', () => {
  it('ensures one mention poll unit per workspace on the anchor, with emitEnabled', async () => {
    useWorkspaces('cncf', 'octolens-global')

    await runOctolensDiscovery()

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
    expect(mocks.pauseSyncUnitsOutsideChannels).toHaveBeenCalledWith(
      expect.anything(),
      'anchor',
      'mentionPoll',
      ['cncf', 'octolens-global'],
    )
  })

  it('discovers each workspace with its own key, soft-deletes once, revives per workspace', async () => {
    useWorkspaces('cncf', 'octolens-global')

    const result = await runOctolensDiscovery()

    expect(calls.filter((c) => !c.startsWith('upsertSyncUnits'))).toEqual([
      'anchor',
      'resume ["anchor","mentionPoll",["cncf","octolens-global"]]',
      'pause ["anchor","mentionPoll",["cncf","octolens-global"]]',
      'discover token-cncf',
      `reconcile ["cncf",${JSON.stringify(MAPPINGS)}]`,
      'revive ["anchor","mentionPoll","cncf"]',
      'discover token-octolens-global',
      `reconcile ["octolens-global",${JSON.stringify(MAPPINGS)}]`,
      'revive ["anchor","mentionPoll","octolens-global"]',
      'softDelete',
    ])
    expect(result.workspaces).toEqual([
      { workspace: 'cncf', complete: true, mappings: 2, deactivated: 4 },
      { workspace: 'octolens-global', complete: true, mappings: 2, deactivated: 4 },
    ])
  })

  it('skips a failing workspace and keeps going, without reviving its unit', async () => {
    useWorkspaces('cncf', 'octolens-global')
    mocks.runMappingDiscovery.mockImplementationOnce(async () => {
      throw new Error('provider authentication failed')
    })

    const result = await runOctolensDiscovery()

    expect(result.workspaces[0]).toEqual({
      workspace: 'cncf',
      complete: false,
      mappings: 0,
      deactivated: 0,
      error: 'provider authentication failed',
    })
    expect(result.workspaces[1]).toMatchObject({ workspace: 'octolens-global', complete: true })
    expect(mocks.reconcileOctolensKeywordMappings).toHaveBeenCalledTimes(1)
    expect(mocks.reviveDeadLetteredSyncUnits).toHaveBeenCalledTimes(1)
    expect(mocks.reviveDeadLetteredSyncUnits).toHaveBeenCalledWith(
      expect.anything(),
      'anchor',
      'mentionPoll',
      'octolens-global',
    )
    expect(
      mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
    ).toHaveBeenCalledTimes(1)
  })

  it('fails the run when every workspace fails', async () => {
    mocks.runMappingDiscovery.mockRejectedValue(new Error('provider authentication failed'))

    await expect(runOctolensDiscovery()).rejects.toThrow('provider authentication failed')
    expect(mocks.reviveDeadLetteredSyncUnits).not.toHaveBeenCalled()
    expect(
      mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
    ).not.toHaveBeenCalled()
  })

  it('does nothing at all when no Octolens key is configured', async () => {
    mocks.isOctolensCredentialConfigured.mockReturnValue(false)

    const result = await runOctolensDiscovery()

    expect(result).toEqual({ workspaces: [] })
    expect(mocks.findOrCreateOctolensAnchorIntegration).not.toHaveBeenCalled()
    expect(mocks.upsertSyncUnits).not.toHaveBeenCalled()
    expect(mocks.runMappingDiscovery).not.toHaveBeenCalled()
  })

  it('makes no mapping writes when discovery does not reconcile (incomplete snapshot)', async () => {
    mocks.runMappingDiscovery.mockResolvedValue({ complete: false, mappings: 0, deactivated: 0 })

    await runOctolensDiscovery()

    expect(mocks.reconcileOctolensKeywordMappings).not.toHaveBeenCalled()
    expect(
      mocks.softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
    ).not.toHaveBeenCalled()
  })

  it("queues newly mapped keywords on their workspace's unit and marks them queued", async () => {
    useWorkspaces('cncf', 'octolens-global')
    mocks.listOctolensKeywordsAwaitingBackfill.mockImplementation(async (_qx, workspace) =>
      workspace === 'cncf' ? [11, 12] : [],
    )

    await runOctolensDiscovery()

    expect(mocks.queueOctolensKeywordBackfills).toHaveBeenCalledTimes(1)
    expect(mocks.queueOctolensKeywordBackfills).toHaveBeenCalledWith(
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
      mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11])
      mocks.queueOctolensKeywordBackfills.mockResolvedValue({ outcome, watermark: null })

      await runOctolensDiscovery()

      expect(mocks.queueOctolensKeywordBackfills).toHaveBeenCalledWith(
        expect.anything(),
        'unit-lf',
        [11],
      )
      expect(mocks.markOctolensKeywordsBackfillQueued).not.toHaveBeenCalled()
    },
  )

  it('does not queue backfills for a workspace whose discovery failed', async () => {
    mocks.listOctolensKeywordsAwaitingBackfill.mockResolvedValue([11])
    useWorkspaces('cncf', 'octolens-global')
    mocks.runMappingDiscovery.mockImplementationOnce(async () => {
      throw new Error('boom')
    })

    await runOctolensDiscovery()

    expect(mocks.listOctolensKeywordsAwaitingBackfill).toHaveBeenCalledTimes(1)
    expect(mocks.listOctolensKeywordsAwaitingBackfill).toHaveBeenCalledWith(
      expect.anything(),
      'octolens-global',
    )
  })
})
