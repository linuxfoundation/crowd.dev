import { beforeEach, describe, expect, it, vi } from 'vitest'

import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import { LIFECYCLE_STALE_LOCK_MS } from './githubLifecycle'
import { reconcileGerritIntegration } from './reconcileGerritIntegration'

const mocks = vi.hoisted(() => ({
  fetchIntegrationById: vi.fn(),
  listSyncUnitKeysForIntegration: vi.fn(),
  lockSyncUnitChannel: vi.fn(),
  findSyncUnitByChannelId: vi.fn(),
  hasActiveSyncUnitsForChannelElsewhere: vi.fn(),
  upsertSyncUnits: vi.fn(),
  reviveDecommissionedSyncUnit: vi.fn(),
  decommissionSyncUnitsForChannelIds: vi.fn(),
  decommissionAllSyncUnits: vi.fn(),
}))

vi.mock('@crowd/data-access-layer/src/integrations', () => ({
  fetchIntegrationById: mocks.fetchIntegrationById,
}))

vi.mock('@crowd/data-access-layer/src/connectors', () => ({
  listSyncUnitKeysForIntegration: mocks.listSyncUnitKeysForIntegration,
  lockSyncUnitChannel: mocks.lockSyncUnitChannel,
  findSyncUnitByChannelId: mocks.findSyncUnitByChannelId,
  hasActiveSyncUnitsForChannelElsewhere: mocks.hasActiveSyncUnitsForChannelElsewhere,
  upsertSyncUnits: mocks.upsertSyncUnits,
  reviveDecommissionedSyncUnit: mocks.reviveDecommissionedSyncUnit,
  decommissionSyncUnitsForChannelIds: mocks.decommissionSyncUnitsForChannelIds,
  decommissionAllSyncUnits: mocks.decommissionAllSyncUnits,
}))

const txQx = { name: 'tx' } as unknown as QueryExecutor
const tx = vi.fn(async (fn: (inner: QueryExecutor) => Promise<unknown>) => fn(txQx))
const qx = { tx } as unknown as QueryExecutor
const now = new Date('2026-12-30T12:00:00Z')
const channel = (project: string) => `https://gerrit.example.org/q/project:${project}`
const unit = (id: string, project: string, syncName: string, status = 'active') => ({
  id,
  channelId: channel(project),
  syncName,
  status,
  createdAt: new Date('2026-12-01T00:00:00Z'),
})

describe('reconcileGerritIntegration', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.fetchIntegrationById.mockResolvedValue({
      id: 'int-gerrit',
      platform: 'gerrit',
      settings: {
        remote: {
          orgURL: 'https://gerrit.example.org/',
          repoNames: ['kept', 'fresh', 'owned', 'back', 'fresh'],
        },
      },
    })
    mocks.listSyncUnitKeysForIntegration.mockResolvedValue([
      unit('u1', 'kept', 'changesets'),
      unit('u2', 'kept', 'changeset-comments'),
      unit('u3', 'back', 'changesets', 'decommissioned'),
      unit('u4', 'back', 'changeset-comments', 'decommissioned'),
      unit('u5', 'gone', 'changesets'),
      unit('u6', 'gone', 'changeset-comments'),
    ])
    mocks.hasActiveSyncUnitsForChannelElsewhere.mockImplementation(
      async (_qx, _id, channelId: string) => channelId === channel('owned'),
    )
    mocks.findSyncUnitByChannelId.mockImplementation(
      async (_qx, _id, _platform, channelId: string, syncName: string) =>
        channelId === channel('fresh') && syncName === 'changeset-comments'
          ? { id: 'u-raced' }
          : null,
    )
    mocks.upsertSyncUnits.mockImplementation(async (_qx, units: unknown[]) => units.length)
    mocks.reviveDecommissionedSyncUnit.mockResolvedValue(1)
    mocks.decommissionSyncUnitsForChannelIds.mockResolvedValue(2)
  })

  it('creates shadow units for new channels only, revives, decommissions and skips owned channels', async () => {
    await expect(reconcileGerritIntegration(qx, 'int-gerrit', now, () => 0.5)).resolves.toEqual({
      created: 1,
      revived: 2,
      decommissioned: 2,
      kept: 1,
      skipped: [{ channelId: channel('owned'), reason: 'owned_by_other_integration' }],
    })

    expect(mocks.listSyncUnitKeysForIntegration).toHaveBeenCalledWith(qx, 'int-gerrit', 'gerrit')
    expect(mocks.decommissionSyncUnitsForChannelIds).toHaveBeenCalledWith(qx, 'int-gerrit', [
      channel('gone'),
    ])
    expect(mocks.lockSyncUnitChannel.mock.calls).toEqual([
      [txQx, channel('fresh')],
      [txQx, channel('owned')],
      [txQx, channel('back')],
    ])
    const staleLockBefore: Date = mocks.hasActiveSyncUnitsForChannelElsewhere.mock.calls[0][3]
    expect(Date.now() - staleLockBefore.getTime()).toBeGreaterThanOrEqual(LIFECYCLE_STALE_LOCK_MS)
    expect(mocks.hasActiveSyncUnitsForChannelElsewhere.mock.calls.map((call) => call[4])).toEqual([
      'gerrit',
      'gerrit',
      'gerrit',
    ])
    expect(mocks.upsertSyncUnits).toHaveBeenCalledTimes(1)
    expect(mocks.upsertSyncUnits).toHaveBeenCalledWith(txQx, [
      {
        integrationId: 'int-gerrit',
        platform: 'gerrit',
        channelId: channel('fresh'),
        channelName: channel('fresh'),
        syncName: 'changesets',
        emitEnabled: false,
        watermark: { updatedAfter: '2026-12-28T12:00:00.000Z' },
        initialDelaySeconds: 43200,
      },
    ])
    expect(mocks.findSyncUnitByChannelId).toHaveBeenCalledWith(
      txQx,
      'int-gerrit',
      'gerrit',
      channel('fresh'),
      'changeset-comments',
    )
    expect(mocks.reviveDecommissionedSyncUnit.mock.calls).toEqual([
      [txQx, 'u3'],
      [txQx, 'u4'],
    ])
    expect(mocks.decommissionAllSyncUnits).not.toHaveBeenCalled()
  })

  it('decommissions every unit of a soft-deleted integration and plans nothing else', async () => {
    mocks.fetchIntegrationById.mockResolvedValue(null)
    mocks.decommissionAllSyncUnits.mockResolvedValue(6)

    await expect(reconcileGerritIntegration(qx, 'int-gerrit', now)).resolves.toEqual({
      created: 0,
      revived: 0,
      decommissioned: 6,
      kept: 0,
      skipped: [],
    })
    expect(mocks.decommissionAllSyncUnits).toHaveBeenCalledWith(qx, 'int-gerrit')
    expect(mocks.listSyncUnitKeysForIntegration).not.toHaveBeenCalled()
    expect(tx).not.toHaveBeenCalled()
  })

  it('refuses an integration of another platform', async () => {
    mocks.fetchIntegrationById.mockResolvedValue({
      id: 'int-gerrit',
      platform: 'github',
      settings: {},
    })

    await expect(reconcileGerritIntegration(qx, 'int-gerrit', now)).rejects.toThrow('not gerrit')
    expect(mocks.decommissionAllSyncUnits).not.toHaveBeenCalled()
    expect(mocks.decommissionSyncUnitsForChannelIds).not.toHaveBeenCalled()
  })
})
