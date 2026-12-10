import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'

import { recordShadowRecords } from './shadowRecords'
import {
  claimDueUnits,
  countRunningUnitsByKind,
  countRunningUnits,
  countUndrainedDecommissionedSyncUnits,
  decommissionAllSyncUnits,
  decommissionSyncUnitsForChannelIds,
  decommissionSyncUnitsForChannels,
  deleteDrainedSyncUnits,
  findSyncUnitByChannelId,
  getEmittingChannelNamesForIntegrations,
  hasActiveSyncUnitsForChannelElsewhere,
  listSyncUnitChannelNames,
  listDecommissionedSyncUnitChannels,
  listSyncUnitChannelNamesByErrorClass,
  listSyncUnitChannelsForIntegration,
  alignSyncUnitChannelName,
  deferClaimedRun,
  lockSyncUnitChannel,
  mergeSyncUnitWatermark,
  parkUnit,
  reassertUnitClaim,
  recordRunFailure,
  recordRunFinished,
  recordRunPartial,
  recordRunSuccess,
  recordRunTimeout,
  renewRunningUnitLease,
  rescheduleUnit,
  listDeadLetteredSyncUnits,
  pauseSyncUnitsOutsideChannels,
  resumePausedSyncUnitsInChannels,
  reviveDeadLetteredSyncUnits,
  upsertSyncUnits,
} from './syncUnits'

const test = withQx(base)

const RUN_ID = 'run-1'

async function createIntegration(
  qx: QueryExecutor,
  overrides: { deletedAt?: string; platform?: string } = {},
): Promise<string> {
  const id = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO public.integrations (id, platform, status, "tenantId", "createdAt", "updatedAt", "deletedAt")
    VALUES ($(id), $(platform), 'done', $(tenantId), NOW(), NOW(), $(deletedAt)::timestamptz)
    `,
    {
      id,
      tenantId: DEFAULT_TENANT_ID,
      deletedAt: overrides.deletedAt ?? null,
      platform: overrides.platform ?? 'github',
    },
  )
  return id
}

async function createSyncUnit(
  qx: QueryExecutor,
  integrationId: string,
  overrides: {
    channelName: string
    channelId?: string
    syncName: string
    status?: string
    emitEnabled?: boolean
    watermark?: Record<string, unknown> | null
    platform?: string
    lockedAt?: string
    claimRunId?: string
  },
): Promise<string> {
  const id = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO integration.sync_units
      (id, "integrationId", platform, "channelId", "channelName", "syncName", status, "emitEnabled", watermark, "lockedAt", "claimRunId")
    VALUES
      ($(id), $(integrationId), $(platform), $(channelId), $(channelName), $(syncName), $(status), $(emitEnabled), $(watermark)::jsonb, $(lockedAt)::timestamptz, $(claimRunId))
    `,
    {
      id,
      integrationId,
      platform: overrides.platform ?? 'github',
      channelId: overrides.channelId ?? overrides.channelName,
      channelName: overrides.channelName,
      syncName: overrides.syncName,
      status: overrides.status ?? 'active',
      emitEnabled: overrides.emitEnabled ?? false,
      watermark: overrides.watermark === undefined ? null : JSON.stringify(overrides.watermark),
      lockedAt: overrides.lockedAt ?? null,
      claimRunId: overrides.claimRunId ?? null,
    },
  )
  return id
}

async function readUnitById(
  qx: QueryExecutor,
  id: string,
): Promise<{ watermark: Record<string, unknown> | null }> {
  return qx.selectOne(`SELECT watermark FROM integration.sync_units WHERE id = $(id)`, { id })
}

async function readUnit(
  qx: QueryExecutor,
  integrationId: string,
  syncName: string,
): Promise<{
  emitEnabled: boolean
  nextRunAt: Date
  watermark: Record<string, unknown> | null
  consecutiveFailures: number
  channelName: string
  delaySeconds: number
}> {
  return qx.selectOne(
    `
    SELECT "emitEnabled", "nextRunAt", watermark, "consecutiveFailures", "channelName",
           EXTRACT(EPOCH FROM ("nextRunAt" - now()))::float8 AS "delaySeconds"
    FROM integration.sync_units
    WHERE "integrationId" = $(integrationId) AND "syncName" = $(syncName)
    `,
    { integrationId, syncName },
  )
}

describe('upsertSyncUnits', () => {
  const base = { platform: 'github', channelId: 'repo-1', channelName: 'org/repo' }

  test('defaults to shadow mode and a 10-900s random start when new fields are omitted', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)

    await upsertSyncUnits(qx, [{ ...base, integrationId, syncName: 'issues' }])

    const unit = await readUnit(qx, integrationId, 'issues')
    expect(unit.emitEnabled).toBe(false)
    expect(unit.delaySeconds).toBeGreaterThanOrEqual(9)
    expect(unit.delaySeconds).toBeLessThanOrEqual(900)
  })

  test('applies emitEnabled and initialDelaySeconds on insert', async ({ qx }) => {
    const integrationId = await createIntegration(qx)

    await upsertSyncUnits(qx, [
      { ...base, integrationId, syncName: 'issues', emitEnabled: true, initialDelaySeconds: 0 },
      { ...base, integrationId, syncName: 'forks' },
    ])

    const issues = await readUnit(qx, integrationId, 'issues')
    expect(issues.emitEnabled).toBe(true)
    expect(Math.abs(issues.delaySeconds)).toBeLessThan(5)
    const forks = await readUnit(qx, integrationId, 'forks')
    expect(forks.emitEnabled).toBe(false)
    expect(forks.delaySeconds).toBeGreaterThanOrEqual(9)
  })

  test('re-running without a watermark leaves emitEnabled, nextRunAt, watermark and failures untouched', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    await upsertSyncUnits(qx, [{ ...base, integrationId, syncName: 'issues' }])
    await qx.result(
      `
      UPDATE integration.sync_units
      SET "emitEnabled" = true, "nextRunAt" = '2030-01-01T00:00:00Z',
          watermark = '{"phase":"incremental"}'::jsonb, "consecutiveFailures" = 3
      WHERE "integrationId" = $(integrationId)
      `,
      { integrationId },
    )

    await upsertSyncUnits(qx, [
      {
        ...base,
        integrationId,
        syncName: 'issues',
        channelName: 'org/renamed',
        emitEnabled: false,
        initialDelaySeconds: 0,
      },
    ])

    const unit = await readUnit(qx, integrationId, 'issues')
    expect(unit).toMatchObject({
      emitEnabled: true,
      watermark: { phase: 'incremental' },
      consecutiveFailures: 3,
      channelName: 'org/renamed',
    })
    expect(new Date(unit.nextRunAt).toISOString()).toBe('2030-01-01T00:00:00.000Z')
  })

  test('returns only the rows actually inserted', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const units = [
      { ...base, integrationId, syncName: 'issues' },
      { ...base, integrationId, syncName: 'forks' },
    ]

    expect(await upsertSyncUnits(qx, units)).toBe(2)
    expect(await upsertSyncUnits(qx, units)).toBe(0)
    expect(await upsertSyncUnits(qx, [...units, { ...base, integrationId, syncName: 'x' }])).toBe(1)
  })

  test('re-running with a watermark replaces the stored watermark', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    await upsertSyncUnits(qx, [
      { ...base, integrationId, syncName: 'issues', watermark: { phase: 'backfill' } },
    ])

    await upsertSyncUnits(qx, [
      { ...base, integrationId, syncName: 'issues', watermark: { phase: 'incremental' } },
    ])

    expect((await readUnit(qx, integrationId, 'issues')).watermark).toEqual({
      phase: 'incremental',
    })
  })
})

describe('mergeSyncUnitWatermark', () => {
  test('adds the patch next to the existing keys', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'org',
      syncName: 'badgePoll',
      watermark: { since: '2026-10-27T00:00:00.000Z' },
    })

    expect(await mergeSyncUnitWatermark(qx, id, { backfill: { floor: '2019-03-01' } })).toBe(1)
    expect((await readUnitById(qx, id)).watermark).toEqual({
      since: '2026-10-27T00:00:00.000Z',
      backfill: { floor: '2019-03-01' },
    })
  })

  test('starts from an empty watermark', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'org',
      syncName: 'badgePoll',
    })

    expect(await mergeSyncUnitWatermark(qx, id, { backfill: { floor: '2019-03-01' } })).toBe(1)
    expect((await readUnitById(qx, id)).watermark).toEqual({ backfill: { floor: '2019-03-01' } })
  })

  test('skips a unit that already has the key or is running', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const armed = await createSyncUnit(qx, integrationId, {
      channelName: 'armed',
      syncName: 'badgePoll',
      watermark: { backfill: { floor: '2020-01-01' } },
    })
    const running = await createSyncUnit(qx, integrationId, {
      channelName: 'running',
      syncName: 'badgePoll',
      lockedAt: new Date().toISOString(),
    })

    expect(await mergeSyncUnitWatermark(qx, armed, { backfill: { floor: '2019-03-01' } })).toBe(0)
    expect(await mergeSyncUnitWatermark(qx, running, { backfill: { floor: '2019-03-01' } })).toBe(0)
    expect((await readUnitById(qx, armed)).watermark).toEqual({ backfill: { floor: '2020-01-01' } })
  })
})

describe('findSyncUnitByChannelId', () => {
  test('finds the unit of that channel and sync, scoped to the integration, platform and sync name', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const other = await createIntegration(qx)
    const unitId = await createSyncUnit(qx, integrationId, {
      channelId: 'tpl-cka',
      channelName: 'CKA',
      syncName: 'badgePoll',
    })
    await createSyncUnit(qx, integrationId, {
      channelId: 'tpl-cka',
      channelName: 'CKA',
      syncName: 'expirySync',
    })
    await createSyncUnit(qx, other, {
      channelId: 'tpl-cka',
      channelName: 'CKA',
      syncName: 'badgePoll',
    })

    const found = await findSyncUnitByChannelId(qx, integrationId, 'github', 'tpl-cka', 'badgePoll')

    expect(found?.id).toBe(unitId)
    expect(
      await findSyncUnitByChannelId(qx, integrationId, 'github', 'tpl-missing', 'badgePoll'),
    ).toBeNull()
    // Only the platform differs from unitId: the unique index on sync_units doesn't cover it,
    // so this is the only way to prove the filter without a row the schema could never produce.
    expect(
      await findSyncUnitByChannelId(qx, integrationId, 'credly', 'tpl-cka', 'badgePoll'),
    ).toBeNull()
  })
})

describe('listSyncUnitChannelNames', () => {
  test('returns distinct names of one channel', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    await createSyncUnit(qx, integrationId, {
      channelId: 'R_1',
      channelName: 'https://github.com/org/old',
      syncName: 'issues',
    })
    await createSyncUnit(qx, integrationId, {
      channelId: 'R_1',
      channelName: 'https://github.com/org/old',
      syncName: 'forks',
    })
    await createSyncUnit(qx, integrationId, {
      channelId: 'R_1',
      channelName: 'https://github.com/org/New',
      syncName: 'discussions',
    })
    await createSyncUnit(qx, integrationId, {
      channelId: 'R_2',
      channelName: 'https://github.com/org/other',
      syncName: 'issues',
    })

    const names = await listSyncUnitChannelNames(qx, integrationId, 'R_1')
    expect([...names].sort()).toEqual(['https://github.com/org/New', 'https://github.com/org/old'])
  })
})

describe('listSyncUnitChannelNamesByErrorClass', () => {
  test('returns each channel of the integration whose live units last failed with that class', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const otherId = await createIntegration(qx)
    const failing = async (
      owner: string,
      channelName: string,
      syncName: string,
      errorClass: string,
      status = 'active',
    ) => {
      const id = await createSyncUnit(qx, owner, { channelName, syncName, status })
      await qx.result(
        `UPDATE integration.sync_units SET "lastErrorClass" = $(errorClass) WHERE id = $(id)`,
        { id, errorClass },
      )
    }
    const notFound = 'provider.repository_not_found'
    await failing(integrationId, 'https://github.com/org/Gone', 'issues', notFound)
    await failing(integrationId, 'https://github.com/org/Gone', 'forks', notFound)
    await failing(integrationId, 'https://github.com/org/also-gone', 'issues', notFound)
    await failing(integrationId, 'https://github.com/org/broken', 'issues', 'provider.contract')
    await failing(
      integrationId,
      'https://github.com/org/leaving',
      'issues',
      notFound,
      'decommissioned',
    )
    await failing(otherId, 'https://github.com/org/elsewhere', 'issues', notFound)
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/org/healthy',
      syncName: 'issues',
    })

    await expect(
      listSyncUnitChannelNamesByErrorClass(qx, integrationId, notFound),
    ).resolves.toEqual(['https://github.com/org/Gone', 'https://github.com/org/also-gone'])
  })
})

describe('hasActiveSyncUnitsForChannelElsewhere', () => {
  const staleLockBefore = new Date(Date.now() - 65 * 60_000)
  const freshLock = new Date(Date.now() - 10 * 60_000).toISOString()
  const staleLock = new Date(Date.now() - 120 * 60_000).toISOString()

  test('sees live or still-running units of another integration of the same platform only', async ({
    qx,
  }) => {
    const owner = await createIntegration(qx, { platform: 'github-nango' })
    const other = await createIntegration(qx, { platform: 'github-nango' })
    const unitId = await createSyncUnit(qx, owner, { channelName: 'R_1', syncName: 'issues' })
    const elsewhere = (integrationId: string, channelId: string) =>
      hasActiveSyncUnitsForChannelElsewhere(
        qx,
        integrationId,
        channelId,
        staleLockBefore,
        'github-nango',
      )

    expect(await elsewhere(other, 'R_1')).toBe(true)
    expect(await elsewhere(owner, 'R_1')).toBe(false)

    await qx.result(
      `UPDATE integration.sync_units SET status = 'decommissioned' WHERE id = $(unitId)`,
      { unitId },
    )
    expect(await elsewhere(other, 'R_1')).toBe(false)

    await qx.result(
      `UPDATE integration.sync_units SET "lockedAt" = $(freshLock) WHERE id = $(unitId)`,
      {
        unitId,
        freshLock,
      },
    )
    expect(await elsewhere(other, 'R_1')).toBe(true)

    const deletedOwner = await createIntegration(qx, {
      platform: 'github-nango',
      deletedAt: '2026-09-01T00:00:00.000Z',
    })
    await createSyncUnit(qx, deletedOwner, { channelName: 'R_2', syncName: 'issues' })
    expect(await elsewhere(other, 'R_2')).toBe(false)

    await createSyncUnit(qx, deletedOwner, {
      channelName: 'R_3',
      syncName: 'issues',
      lockedAt: freshLock,
    })
    expect(await elsewhere(other, 'R_3')).toBe(true)

    await createSyncUnit(qx, deletedOwner, {
      channelName: 'R_4',
      syncName: 'issues',
      lockedAt: staleLock,
    })
    expect(await elsewhere(other, 'R_4')).toBe(false)
  })
})

describe('reviveDeadLetteredSyncUnits', () => {
  async function readUnit(qx: QueryExecutor, id: string) {
    return qx.selectOne(
      `SELECT status, "consecutiveFailures", "lastErrorClass", watermark FROM integration.sync_units WHERE id = $(id)`,
      { id },
    )
  }

  test('reactivates only the dead-lettered unit of that integration and sync, keeping its watermark', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const otherIntegrationId = await createIntegration(qx)
    const dead = await createSyncUnit(qx, integrationId, {
      channelName: 'octolens-global',
      syncName: 'mentionPoll',
      status: 'dead_letter',
      watermark: { startDate: '2026-10-01T00:00:00.000Z' },
    })
    const otherSync = await createSyncUnit(qx, integrationId, {
      channelName: 'octolens-global',
      syncName: 'otherSync',
      status: 'dead_letter',
    })
    const otherIntegration = await createSyncUnit(qx, otherIntegrationId, {
      channelName: 'octolens-global',
      syncName: 'mentionPoll',
      status: 'dead_letter',
    })
    await qx.result(
      `UPDATE integration.sync_units SET "consecutiveFailures" = 5, "lastErrorClass" = 'provider.auth' WHERE id = $(dead)`,
      { dead },
    )

    expect(await reviveDeadLetteredSyncUnits(qx, integrationId, 'mentionPoll')).toBe(1)

    expect(await readUnit(qx, dead)).toEqual({
      status: 'active',
      consecutiveFailures: 0,
      lastErrorClass: null,
      watermark: { startDate: '2026-10-01T00:00:00.000Z' },
    })
    expect((await readUnit(qx, otherSync)).status).toBe('dead_letter')
    expect((await readUnit(qx, otherIntegration)).status).toBe('dead_letter')
  })

  test('leaves an active unit untouched', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    await createSyncUnit(qx, integrationId, {
      channelName: 'octolens-global',
      syncName: 'mentionPoll',
    })

    expect(await reviveDeadLetteredSyncUnits(qx, integrationId, 'mentionPoll')).toBe(0)
  })

  test('does not revive a unit stopped because the provider refused access', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const refused = await createSyncUnit(qx, integrationId, {
      channelName: 'octolens-global',
      syncName: 'mentionPoll',
      status: 'dead_letter',
    })
    await qx.result(
      `UPDATE integration.sync_units SET "lastErrorClass" = 'provider.access_denied' WHERE id = $(refused)`,
      { refused },
    )

    expect(await reviveDeadLetteredSyncUnits(qx, integrationId, 'mentionPoll')).toBe(0)
    expect((await readUnit(qx, refused)).status).toBe('dead_letter')
  })
  test('revives only the given channel when one is passed', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const units = {} as Record<string, string>
    for (const channel of ['octolens-global', 'cncf']) {
      units[channel] = await createSyncUnit(qx, integrationId, {
        channelId: channel,
        channelName: channel,
        syncName: 'mentionPoll',
        status: 'dead_letter',
      })
    }
    await qx.result(
      `UPDATE integration.sync_units SET "lastErrorClass" = 'provider.auth' WHERE "integrationId" = $(integrationId)`,
      { integrationId },
    )

    expect(await reviveDeadLetteredSyncUnits(qx, integrationId, 'mentionPoll', 'cncf')).toBe(1)

    expect((await readUnit(qx, units.cncf)).status).toBe('active')
    expect((await readUnit(qx, units['octolens-global'])).status).toBe('dead_letter')
  })
})

describe('pauseSyncUnitsOutsideChannels / resumePausedSyncUnitsInChannels', () => {
  async function statusOf(qx: QueryExecutor, id: string): Promise<string> {
    return (
      await qx.selectOne(`SELECT status FROM integration.sync_units WHERE id = $(id)`, { id })
    ).status
  }

  test('pauses active units of removed channels and resumes them when configured again', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const lf = await createSyncUnit(qx, integrationId, {
      channelId: 'octolens-global',
      channelName: 'octolens-global',
      syncName: 'mentionPoll',
    })
    const cncf = await createSyncUnit(qx, integrationId, {
      channelId: 'cncf',
      channelName: 'cncf',
      syncName: 'mentionPoll',
    })
    const dead = await createSyncUnit(qx, integrationId, {
      channelId: 'lfai',
      channelName: 'lfai',
      syncName: 'mentionPoll',
      status: 'dead_letter',
    })
    const otherSync = await createSyncUnit(qx, integrationId, {
      channelId: 'cncf',
      channelName: 'cncf',
      syncName: 'otherSync',
    })

    expect(
      await pauseSyncUnitsOutsideChannels(qx, integrationId, 'mentionPoll', ['octolens-global']),
    ).toEqual(expect.arrayContaining(['cncf', 'lfai']))
    expect(await statusOf(qx, lf)).toBe('active')
    expect(await statusOf(qx, cncf)).toBe('paused')
    expect(await statusOf(qx, dead)).toBe('paused')
    expect(await statusOf(qx, otherSync)).toBe('active')

    expect(
      await resumePausedSyncUnitsInChannels(qx, integrationId, 'mentionPoll', [
        'octolens-global',
        'cncf',
      ]),
    ).toEqual(['cncf'])
    expect(await statusOf(qx, cncf)).toBe('active')
  })

  test('resuming keeps the lock of a run still in flight', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const unit = await createSyncUnit(qx, integrationId, {
      channelId: 'cncf',
      channelName: 'cncf',
      syncName: 'mentionPoll',
      status: 'paused',
      lockedAt: '2026-12-03T09:00:00Z',
    })

    await qx.result(
      `UPDATE integration.sync_units SET "consecutiveFailures" = 5, "lastErrorClass" = 'provider.auth' WHERE id = $(unit)`,
      { unit },
    )
    await resumePausedSyncUnitsInChannels(qx, integrationId, 'mentionPoll', ['cncf'])

    const row = await qx.selectOne(
      `SELECT status, "lockedAt", "consecutiveFailures", "lastErrorClass" FROM integration.sync_units WHERE id = $(unit)`,
      { unit },
    )
    expect(row.status).toBe('active')
    expect(new Date(row.lockedAt).toISOString()).toBe('2026-12-03T09:00:00.000Z')
    expect(row.consecutiveFailures).toBe(0)
    expect(row.lastErrorClass).toBeNull()
  })
})

async function setClaimState(
  qx: QueryExecutor,
  id: string,
  state: { lockedAgo: string | null; nextRunAgo: string },
): Promise<void> {
  await qx.result(
    `UPDATE integration.sync_units
     SET "lockedAt" = now() - $(lockedAgo)::interval,
         "nextRunAt" = now() - $(nextRunAgo)::interval
     WHERE id = $(id)`,
    { id, ...state },
  )
}

async function claimRunIdOf(qx: QueryExecutor, id: string): Promise<string | null> {
  const row: { claimRunId: string | null } = await qx.selectOne(
    `SELECT "claimRunId" FROM integration.sync_units WHERE id = $(id)`,
    { id },
  )
  return row.claimRunId
}

async function readClaimState(
  qx: QueryExecutor,
  id: string,
): Promise<{ lockedAgoSeconds: number | null; nextRunAt: string }> {
  return qx.selectOne(
    `SELECT EXTRACT(EPOCH FROM (now() - "lockedAt"))::float8 AS "lockedAgoSeconds", "nextRunAt"
     FROM integration.sync_units WHERE id = $(id)`,
    { id },
  )
}

describe('renewRunningUnitLease', () => {
  test('renews the claim and moves the next run to the end of the new lease', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, { channelName: 'repo', syncName: 'issues' })
    await setClaimState(qx, id, { lockedAgo: '6 minutes', nextRunAgo: '10 minutes' })

    expect(await renewRunningUnitLease(qx, id)).toBe(1)

    const lease: { lockedAgoSeconds: number; leaseSeconds: number } = await qx.selectOne(
      `SELECT EXTRACT(EPOCH FROM (now() - "lockedAt"))::float8 AS "lockedAgoSeconds",
              EXTRACT(EPOCH FROM ("nextRunAt" - "lockedAt"))::float8 AS "leaseSeconds"
       FROM integration.sync_units WHERE id = $(id)`,
      { id },
    )
    expect(lease.lockedAgoSeconds).toBeLessThan(5)
    expect(lease.leaseSeconds).toBe(300)
  })

  test('leaves a unit alone once its run has recorded its end', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, { channelName: 'repo', syncName: 'issues' })
    await setClaimState(qx, id, { lockedAgo: null, nextRunAgo: '-5 minutes' })
    const before = await readClaimState(qx, id)

    expect(await renewRunningUnitLease(qx, id)).toBe(0)

    expect(await readClaimState(qx, id)).toEqual(before)
  })
})

describe('rescheduleUnit', () => {
  const DEFERRED_RUN_AT = new Date(Date.now() + 60_000)
  const CADENCE_RUN_AT = new Date(Date.now() + 3_600_000)

  test.for([
    [false, DEFERRED_RUN_AT],
    [true, CADENCE_RUN_AT],
  ] as const)(
    'defers a re-claimed lapsed unit only while no run has recorded its end (run finished: %s)',
    async ([runFinishedAfterClaim, expectedNextRunAt], { qx }) => {
      const integrationId = await createIntegration(qx)
      const id = await createSyncUnit(qx, integrationId, {
        channelName: 'repo',
        syncName: 'issues',
        watermark: { cursor: 'before' },
        claimRunId: RUN_ID,
      })
      await setClaimState(qx, id, { lockedAgo: '6 minutes', nextRunAgo: '1 minute' })
      expect((await claimDueUnits(qx, 100)).find((unit) => unit.id === id)?.leaseLapsed).toBe(true)
      if (runFinishedAfterClaim) {
        await recordRunSuccess(
          qx,
          id,
          RUN_ID,
          { watermark: { cursor: 'after' }, emittedCount: 3, complete: true },
          CADENCE_RUN_AT,
        )
      }

      await rescheduleUnit(qx, id, DEFERRED_RUN_AT)

      const state = await readClaimState(qx, id)
      expect([state.lockedAgoSeconds, new Date(state.nextRunAt).toISOString()]).toEqual([
        null,
        expectedNextRunAt.toISOString(),
      ])
      expect((await readUnitById(qx, id)).watermark).toEqual({
        cursor: runFinishedAfterClaim ? 'after' : 'before',
      })
    },
  )
})

describe('claimDueUnits', () => {
  test('reports whether the claim took over a lapsed lease', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const freeId = await createSyncUnit(qx, integrationId, { channelName: 'a', syncName: 'issues' })
    const lapsedId = await createSyncUnit(qx, integrationId, {
      channelName: 'b',
      syncName: 'issues',
    })
    await setClaimState(qx, freeId, { lockedAgo: null, nextRunAgo: '1 minute' })
    await setClaimState(qx, lapsedId, { lockedAgo: '6 minutes', nextRunAgo: '1 minute' })

    const claimed = await claimDueUnits(qx, 100)

    expect(claimed.find((u) => u.id === freeId)?.leaseLapsed).toBe(false)
    expect(claimed.find((u) => u.id === lapsedId)?.leaseLapsed).toBe(true)
    expect((await readClaimState(qx, lapsedId)).lockedAgoSeconds).toBeLessThan(5)
  })

  test('skips a due unit whose running lease was renewed, and reclaims it once the lease lapses', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, { channelName: 'repo', syncName: 'issues' })
    await setClaimState(qx, id, { lockedAgo: '6 minutes', nextRunAgo: '1 minute' })
    await renewRunningUnitLease(qx, id)
    await setClaimState(qx, id, { lockedAgo: '0 minutes', nextRunAgo: '1 minute' })

    expect((await claimDueUnits(qx, 100)).map((u) => u.id)).not.toContain(id)

    await setClaimState(qx, id, { lockedAgo: '6 minutes', nextRunAgo: '1 minute' })
    expect((await claimDueUnits(qx, 100)).map((u) => u.id)).toContain(id)
  })
})

describe('claiming by kind', () => {
  test('claims lapsed, incremental and backfill units apart, oldest first and up to the limit, and counts the runs in flight per kind', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const due = async (
      channelName: string,
      nextRunAgo: string,
      state: {
        phase?: string
        succeeded?: boolean
        complete?: boolean
        lockedAgo?: string
        platform?: string
      },
    ) => {
      const id = await createSyncUnit(qx, integrationId, {
        channelName,
        syncName: 'issues',
        platform: state.platform ?? 'github',
      })
      await setClaimState(qx, id, { lockedAgo: state.lockedAgo ?? null, nextRunAgo })
      await qx.result(
        `UPDATE integration.sync_units
         SET watermark = $(watermark)::jsonb,
             "lastSuccessAt" = CASE WHEN $(succeeded) THEN now() END,
             "lastRunComplete" = $(complete)
         WHERE id = $(id)`,
        {
          id,
          watermark: state.phase ? JSON.stringify({ phase: state.phase }) : null,
          succeeded: state.succeeded ?? false,
          complete: state.complete ?? null,
        },
      )
      return id
    }
    const older = await due('older', '3 minutes', { phase: 'incremental', succeeded: true })
    const interrupted = await due('interrupted', '9 minutes', {
      phase: 'incremental',
      succeeded: true,
      complete: false,
    })
    const noPhase = await due('no-phase', '1 minute', { succeeded: true, complete: true })
    const otherPlatform = await due('other-platform', '30 seconds', {
      succeeded: true,
      platform: 'octolens',
    })
    const otherPlatformNeverRun = await due('other-platform-never-run', '7 minutes', {
      platform: 'octolens',
    })
    const neverRun = await due('never-run', '8 minutes', {})
    const resuming = await due('resuming', '4 minutes', { phase: 'backfill', succeeded: true })
    const lapsed = await due('lapsed', '2 minutes', { phase: 'backfill', lockedAgo: '6 minutes' })
    await due('stale', '-10 minutes', { lockedAgo: '70 minutes' })
    const claimedIds = (units: { id: string; leaseLapsed: boolean }[]) =>
      units.map((u) => `${u.id}:${u.leaseLapsed}`).sort()

    expect(await countRunningUnitsByKind(qx, 65)).toEqual({ incremental: 0, backfill: 1 })
    expect(claimedIds(await claimDueUnits(qx, 100, 'lapsed'))).toEqual([`${lapsed}:true`])
    expect(await claimDueUnits(qx, 0, 'incremental')).toEqual([])
    expect(await claimDueUnits(qx, -3, 'backfill')).toEqual([])
    expect(claimedIds(await claimDueUnits(qx, 5, 'incremental', 'octolens'))).toEqual([
      `${otherPlatform}:false`,
    ])
    expect(await claimDueUnits(qx, 5, 'incremental', 'sessionize')).toEqual([])
    expect(claimedIds(await claimDueUnits(qx, 2, 'incremental'))).toEqual(
      [`${interrupted}:false`, `${older}:false`].sort(),
    )
    expect(claimedIds(await claimDueUnits(qx, 1, 'backfill'))).toEqual([`${neverRun}:false`])
    expect(await countRunningUnitsByKind(qx, 65)).toEqual({ incremental: 3, backfill: 2 })
    expect(claimedIds(await claimDueUnits(qx, 5, 'incremental'))).toEqual([`${noPhase}:false`])
    expect(claimedIds(await claimDueUnits(qx, 5, 'backfill'))).toEqual(
      [`${otherPlatformNeverRun}:false`, `${resuming}:false`].sort(),
    )
  })
})

describe('reassertUnitClaim', () => {
  test('locks a unit whose lock a previous run cleared', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, { channelName: 'repo', syncName: 'issues' })
    await setClaimState(qx, id, { lockedAgo: null, nextRunAgo: '1 minute' })

    expect(await reassertUnitClaim(qx, id, RUN_ID)).toBe(true)

    expect((await readClaimState(qx, id)).lockedAgoSeconds).toBeLessThan(5)
    expect(await claimRunIdOf(qx, id)).toBe(RUN_ID)
    expect((await claimDueUnits(qx, 100)).map((u) => u.id)).not.toContain(id)
  })

  test('rejects a unit that is no longer active and releases the claim that got it started', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, { channelName: 'repo', syncName: 'issues' })
    await setClaimState(qx, id, { lockedAgo: '10 seconds', nextRunAgo: '1 minute' })
    await qx.result(`UPDATE integration.sync_units SET status = 'paused' WHERE id = $(id)`, { id })

    expect(await reassertUnitClaim(qx, id, RUN_ID)).toBe(false)
    expect((await readClaimState(qx, id)).lockedAgoSeconds).toBeNull()
    expect(await claimRunIdOf(qx, id)).toBeNull()
  })
})

describe('run-end writes', () => {
  const STALE_RUN_ID = 'run-stale'
  const NEXT_RUN_AT = new Date(Date.now() + 3_600_000)
  const RESULT = { watermark: { cursor: 'stale' }, emittedCount: 3, complete: true }

  async function claimedByNewerRun(qx: QueryExecutor): Promise<string> {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'repo',
      syncName: 'issues',
      watermark: { cursor: 'newer' },
    })
    await reassertUnitClaim(qx, id, STALE_RUN_ID)
    await reassertUnitClaim(qx, id, RUN_ID)
    return id
  }

  async function readEndState(qx: QueryExecutor, id: string) {
    return qx.selectOne(
      `SELECT status, watermark, "nextRunAt", "lockedAt" IS NOT NULL AS locked, "consecutiveFailures",
              "lastErrorClass", "lastRunAt"
       FROM integration.sync_units WHERE id = $(id)`,
      { id },
    )
  }

  const writes: [string, (qx: QueryExecutor, id: string, runId: string) => Promise<number>][] = [
    ['recordRunSuccess', (qx, id, runId) => recordRunSuccess(qx, id, runId, RESULT, NEXT_RUN_AT)],
    ['recordRunFinished', (qx, id, runId) => recordRunFinished(qx, id, runId, RESULT)],
    [
      'recordRunPartial',
      (qx, id, runId) =>
        recordRunPartial(qx, id, runId, RESULT, NEXT_RUN_AT, 'provider.rate_limit', null),
    ],
    [
      'parkUnit',
      (qx, id, runId) => parkUnit(qx, id, runId, NEXT_RUN_AT, 'provider.unavailable', null),
    ],
    [
      'recordRunFailure',
      (qx, id, runId) =>
        recordRunFailure(
          qx,
          id,
          runId,
          'provider.auth',
          'rejected',
          1,
          NEXT_RUN_AT,
          RESULT.watermark,
        ),
    ],
    ['deferClaimedRun', (qx, id, runId) => deferClaimedRun(qx, id, runId, NEXT_RUN_AT)],
  ]

  test.for(writes)(
    '%s from a run whose unit a newer run claimed writes nothing',
    async ([, write], { qx }) => {
      const id = await claimedByNewerRun(qx)
      const before = await readEndState(qx, id)

      expect(await write(qx, id, STALE_RUN_ID)).toBe(0)

      expect(await readEndState(qx, id)).toEqual(before)
      expect(await claimRunIdOf(qx, id)).toBe(RUN_ID)
    },
  )

  test.for(writes)('%s from the run holding the claim releases it', async ([, write], { qx }) => {
    const id = await claimedByNewerRun(qx)

    expect(await write(qx, id, RUN_ID)).toBe(1)

    expect((await readEndState(qx, id)).locked).toBe(false)
  })

  test('a timeout of a run whose unit a newer run claimed records nothing', async ({ qx }) => {
    const id = await claimedByNewerRun(qx)
    const before = await readEndState(qx, id)

    expect(
      await recordRunTimeout(
        qx,
        id,
        STALE_RUN_ID,
        'sync run timed out (HEARTBEAT)',
        new Date(Date.now() - 60_000),
      ),
    ).toBe(0)

    expect(await readEndState(qx, id)).toEqual(before)
  })
})

describe('sync unit lifecycle', () => {
  test('decommissions units per channel or whole integration, counts fresh locks as undrained, deletes drained units and cascades shadow records and diff summaries', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const active = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/acme/a',
      syncName: 'issues',
    })
    const freshLock = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/acme/a',
      syncName: 'forks',
      emitEnabled: true,
      lockedAt: new Date().toISOString(),
    })
    const staleLock = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/Acme/A',
      syncName: 'discussions',
      lockedAt: new Date(Date.now() - 2 * 3_600_000).toISOString(),
    })
    const deadLetter = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/acme/a',
      syncName: 'pull-requests',
      status: 'dead_letter',
    })
    const switchPaused = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/acme/p',
      syncName: 'releases',
      status: 'paused',
    })
    const untouched = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/acme/b',
      syncName: 'issues',
      emitEnabled: true,
    })
    await recordShadowRecords(qx, active, [
      {
        type: 'issues-opened',
        sourceId: 's1',
        occurredAt: '2026-10-19T09:30:00Z',
        data: {},
        segmentId: generateUUIDv1(),
        integrationId,
      },
    ])
    await qx.result(
      `INSERT INTO integration.sync_diff_summary ("unitId", day, "integrationId", "channelName")
       VALUES ($(id), '2026-10-20', $(integrationId), 'https://github.com/acme/a')`,
      { id: active, integrationId },
    )
    const staleLockBefore = new Date(Date.now() - 3_600_000)
    const channelA = 'https://github.com/acme/a'
    const stranger = await createIntegration(qx)

    const countChildren = async (table: string): Promise<{ n: number }> =>
      qx.selectOne(`SELECT count(*)::int AS n FROM integration.${table} WHERE "unitId" = $(id)`, {
        id: active,
      })
    const statusOf = async (id: string): Promise<string> =>
      (await qx.selectOne(`SELECT status FROM integration.sync_units WHERE id = $(id)`, { id }))
        .status
    expect(await countChildren('sync_shadow_records')).toEqual({ n: 1 })
    expect(await countChildren('sync_diff_summary')).toEqual({ n: 1 })

    expect(await deleteDrainedSyncUnits(qx, integrationId, staleLockBefore)).toBe(0)
    expect(await decommissionSyncUnitsForChannels(qx, integrationId, [])).toBe(0)
    expect(await decommissionSyncUnitsForChannels(qx, stranger, [channelA])).toBe(0)
    expect(await decommissionSyncUnitsForChannels(qx, integrationId, [channelA])).toBe(4)
    expect(await decommissionSyncUnitsForChannels(qx, integrationId, [channelA])).toBe(0)
    expect(await statusOf(switchPaused)).toBe('paused')
    expect(await statusOf(untouched)).toBe('active')

    expect(await countUndrainedDecommissionedSyncUnits(qx, integrationId, staleLockBefore)).toBe(1)
    expect(await countUndrainedDecommissionedSyncUnits(qx, stranger, staleLockBefore)).toBe(0)
    expect(await deleteDrainedSyncUnits(qx, stranger, staleLockBefore)).toBe(0)
    expect(await deleteDrainedSyncUnits(qx, integrationId, staleLockBefore)).toBe(3)
    expect(await listDecommissionedSyncUnitChannels(qx, integrationId)).toEqual([channelA])
    expect(await listDecommissionedSyncUnitChannels(qx, stranger)).toEqual([])

    const channels = await listSyncUnitChannelsForIntegration(qx, integrationId)
    expect(channels.map((c) => ({ ...c, channelName: c.channelName.toLowerCase() }))).toEqual([
      { channelName: channelA, hasDecommissioned: true, hasEmitting: false },
      { channelName: 'https://github.com/acme/b', hasDecommissioned: false, hasEmitting: true },
      { channelName: 'https://github.com/acme/p', hasDecommissioned: false, hasEmitting: false },
    ])
    expect(await statusOf(freshLock)).toBe('decommissioned')
    for (const id of [active, staleLock, deadLetter]) {
      expect(
        await qx.selectOne(
          `SELECT count(*)::int AS n FROM integration.sync_units WHERE id = $(id)`,
          { id },
        ),
      ).toEqual({ n: 0 })
    }
    expect(await countChildren('sync_shadow_records')).toEqual({ n: 0 })
    expect(await countChildren('sync_diff_summary')).toEqual({ n: 0 })

    expect(await decommissionAllSyncUnits(qx, integrationId)).toBe(2)
    expect(await decommissionAllSyncUnits(qx, stranger)).toBe(0)
    expect(await statusOf(switchPaused)).toBe('decommissioned')
    expect(await statusOf(untouched)).toBe('decommissioned')

    await qx.result(
      `UPDATE integration.sync_units
       SET "consecutiveFailures" = 4, "lockedAt" = now(), "claimRunId" = $(runId)
       WHERE id = $(id)`,
      { id: untouched, runId: RUN_ID },
    )
    await recordRunFailure(qx, untouched, RUN_ID, 'provider.auth', null, 5, new Date())
    expect(
      await qx.selectOne(`SELECT status, "lockedAt" FROM integration.sync_units WHERE id = $(id)`, {
        id: untouched,
      }),
    ).toEqual({ status: 'decommissioned', lockedAt: null })
  })
})

describe('decommissionSyncUnitsForChannelIds', () => {
  test('matches by channelId, ignoring a channelName shared with another channel', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const stranger = await createIntegration(qx)
    const removed = await createSyncUnit(qx, integrationId, {
      channelId: 'template-a',
      channelName: 'Renamed Template A',
      syncName: 'badgePoll',
      platform: 'credly',
    })
    const renamedButSameId = await createSyncUnit(qx, integrationId, {
      channelId: 'template-b',
      channelName: 'template-a',
      syncName: 'badgePoll',
      platform: 'credly',
    })
    const statusOf = async (id: string): Promise<string> =>
      (await qx.selectOne(`SELECT status FROM integration.sync_units WHERE id = $(id)`, { id }))
        .status

    expect(await decommissionSyncUnitsForChannelIds(qx, integrationId, [])).toBe(0)
    expect(await decommissionSyncUnitsForChannelIds(qx, stranger, ['template-a'])).toBe(0)
    expect(await decommissionSyncUnitsForChannelIds(qx, integrationId, ['template-a'])).toBe(1)
    expect(await decommissionSyncUnitsForChannelIds(qx, integrationId, ['template-a'])).toBe(0)
    expect(await statusOf(removed)).toBe('decommissioned')
    expect(await statusOf(renamedButSameId)).toBe('active')
  })
})

describe('lockSyncUnitChannel', () => {
  test('takes a transaction-scoped advisory lock keyed by the channel', async ({ qx }) => {
    const advisoryLocks = async (inner: QueryExecutor): Promise<number> =>
      (
        await inner.selectOne(
          `SELECT count(*)::int AS n FROM pg_locks WHERE locktype = 'advisory' AND pid = pg_backend_pid()`,
        )
      ).n
    const before = await advisoryLocks(qx)
    await qx.tx(async (tx) => {
      await lockSyncUnitChannel(tx, 'R_lock')
      expect(await advisoryLocks(tx)).toBe(before + 1)
    })
  })
})

describe('alignSyncUnitChannelName', () => {
  test('rewrites only the units of the channel whose spelling differs', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const other = await createIntegration(qx)
    const stale = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/org/tag-security',
      syncName: 'issues',
    })
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/org/TAG-security',
      syncName: 'forks',
    })
    const elsewhere = await createSyncUnit(qx, other, {
      channelName: 'https://github.com/org/tag-security',
      syncName: 'issues',
    })
    const nameOf = async (id: string): Promise<string> =>
      (
        await qx.selectOne(`SELECT "channelName" FROM integration.sync_units WHERE id = $(id)`, {
          id,
        })
      ).channelName

    await qx.result(`UPDATE integration.sync_units SET "lockedAt" = now() WHERE id = $(id)`, {
      id: stale,
    })
    await expect(
      alignSyncUnitChannelName(
        qx,
        integrationId,
        'https://github.com/org/tag-security',
        'https://github.com/org/TAG-security',
      ),
    ).resolves.toBe(0)
    expect(await nameOf(stale)).toBe('https://github.com/org/tag-security')
    await qx.result(`UPDATE integration.sync_units SET "lockedAt" = NULL WHERE id = $(id)`, {
      id: stale,
    })
    await expect(
      alignSyncUnitChannelName(
        qx,
        integrationId,
        'https://github.com/org/tag-security',
        'https://github.com/org/TAG-security',
      ),
    ).resolves.toBe(1)
    expect(await nameOf(stale)).toBe('https://github.com/org/TAG-security')
    expect(await nameOf(elsewhere)).toBe('https://github.com/org/tag-security')
    await expect(
      alignSyncUnitChannelName(
        qx,
        integrationId,
        'https://github.com/org/tag-security',
        'https://github.com/org/TAG-security',
      ),
    ).resolves.toBe(0)
  })
})

describe('recordRunTimeout', () => {
  async function setRunState(
    qx: QueryExecutor,
    id: string,
    state: { lastRunAt: string; consecutiveFailures: number; nextRunAt: string },
  ) {
    await qx.result(
      `UPDATE integration.sync_units
       SET "lastRunAt" = $(lastRunAt)::timestamptz,
           "consecutiveFailures" = $(consecutiveFailures),
           "nextRunAt" = $(nextRunAt)::timestamptz
       WHERE id = $(id)`,
      { id, ...state },
    )
  }

  async function readRun(qx: QueryExecutor, id: string) {
    return qx.selectOne(
      `SELECT status, "lockedAt", "nextRunAt", "consecutiveFailures", "lastErrorClass",
              "lastErrorMessage", "lastRunComplete", "lastRunAt"
       FROM integration.sync_units WHERE id = $(id)`,
      { id },
    )
  }

  const NEXT_RUN_AT = '2026-10-26T12:00:00.000Z'
  const LOCKED_AT = '2026-10-26T10:00:00.000Z'
  const minutesAgo = (minutes: number) => new Date(Date.now() - minutes * 60_000)

  test('records the timeout as a failure without releasing the claim', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/o/r',
      syncName: 'issues',
      lockedAt: LOCKED_AT,
    })
    await setRunState(qx, id, {
      lastRunAt: minutesAgo(60).toISOString(),
      consecutiveFailures: 2,
      nextRunAt: NEXT_RUN_AT,
    })

    expect(
      await recordRunTimeout(qx, id, RUN_ID, 'sync run timed out (HEARTBEAT)', minutesAgo(10)),
    ).toBe(1)

    const run = await readRun(qx, id)
    expect(new Date(run.lockedAt).toISOString()).toBe(LOCKED_AT)
    expect(new Date(run.nextRunAt).toISOString()).toBe(NEXT_RUN_AT)
    expect(run).toMatchObject({
      status: 'active',
      consecutiveFailures: 3,
      lastErrorClass: 'worker.timeout',
      lastErrorMessage: 'sync run timed out (HEARTBEAT)',
      lastRunComplete: false,
    })
  })

  test('leaves a unit whose attempt already recorded its own outcome', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/o/r',
      syncName: 'issues',
    })
    await setRunState(qx, id, {
      lastRunAt: new Date().toISOString(),
      consecutiveFailures: 0,
      nextRunAt: NEXT_RUN_AT,
    })
    const before = await readRun(qx, id)

    expect(
      await recordRunTimeout(qx, id, RUN_ID, 'sync run timed out (HEARTBEAT)', minutesAgo(10)),
    ).toBe(0)

    expect(await readRun(qx, id)).toEqual(before)
  })

  test('never dead-letters a unit', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/o/r',
      syncName: 'issues',
    })
    await setRunState(qx, id, {
      lastRunAt: minutesAgo(60).toISOString(),
      consecutiveFailures: 50,
      nextRunAt: NEXT_RUN_AT,
    })

    await recordRunTimeout(qx, id, RUN_ID, 'sync run timed out (START_TO_CLOSE)', minutesAgo(10))

    expect((await readRun(qx, id)).status).toBe('active')
  })
})

describe('recordRunFinished', () => {
  const NEXT_RUN_AT = '2026-12-01T08:00:00.000Z'
  const LOCKED_AT = '2026-11-25T09:00:00.000Z'

  async function createRunningUnit(qx: QueryExecutor, status: string): Promise<string> {
    const integrationId = await createIntegration(qx, { platform: 'sessionize' })
    const id = await createSyncUnit(qx, integrationId, {
      channelName: 'event-1001',
      syncName: 'eventExport',
      platform: 'sessionize',
      status,
      watermark: { cursor: 'before' },
      lockedAt: LOCKED_AT,
      claimRunId: RUN_ID,
    })
    await qx.result(
      `UPDATE integration.sync_units
       SET "nextRunAt" = $(nextRunAt)::timestamptz,
           "consecutiveFailures" = 2,
           "lastErrorClass" = 'provider.unavailable',
           "lastErrorMessage" = 'sessionize unavailable'
       WHERE id = $(id)`,
      { id, nextRunAt: NEXT_RUN_AT },
    )
    return id
  }

  async function readRun(qx: QueryExecutor, id: string) {
    return qx.selectOne(
      `SELECT status, watermark, "emittedCount", "nextRunAt", "lockedAt", "consecutiveFailures",
              "lastErrorClass", "lastErrorMessage", "lastRunComplete",
              "lastRunAt" IS NOT NULL AS "ran", "lastSuccessAt" IS NOT NULL AS "succeeded"
       FROM integration.sync_units WHERE id = $(id)`,
      { id },
    )
  }

  test('records the run as a complete success, pauses the unit and keeps nextRunAt', async ({
    qx,
  }) => {
    const id = await createRunningUnit(qx, 'active')

    await recordRunFinished(qx, id, RUN_ID, {
      watermark: { cursor: 'after' },
      emittedCount: 7,
      complete: true,
    })

    const run = await readRun(qx, id)
    expect(new Date(run.nextRunAt).toISOString()).toBe(NEXT_RUN_AT)
    expect(run).toMatchObject({
      status: 'paused',
      watermark: { cursor: 'after' },
      emittedCount: 7,
      lockedAt: null,
      consecutiveFailures: 0,
      lastErrorClass: null,
      lastErrorMessage: null,
      lastRunComplete: true,
      ran: true,
      succeeded: true,
    })
  })

  test('leaves a decommissioned unit decommissioned', async ({ qx }) => {
    const id = await createRunningUnit(qx, 'decommissioned')

    await recordRunFinished(qx, id, RUN_ID, {
      watermark: { cursor: 'after' },
      emittedCount: 7,
      complete: true,
    })

    expect(await readRun(qx, id)).toMatchObject({
      status: 'decommissioned',
      lastRunComplete: true,
    })
  })
})

describe('getEmittingChannelNamesForIntegrations', () => {
  test('returns emitting, active channels once per repo, per integration', async ({ qx }) => {
    const integrationId = await createIntegration(qx, { platform: 'github-nango' })
    const otherIntegrationId = await createIntegration(qx, { platform: 'github-nango' })

    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/argoproj/argo-cd',
      syncName: 'issues',
      emitEnabled: true,
    })
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/argoproj/argo-cd',
      syncName: 'pull-requests',
      emitEnabled: true,
    })
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/argoproj/argo-ui',
      syncName: 'issues',
      emitEnabled: false,
    })
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/argoproj/argo-helm',
      syncName: 'issues',
      emitEnabled: true,
      status: 'decommissioned',
    })
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/argoproj/argo-rollouts',
      syncName: 'issues',
      emitEnabled: true,
      status: 'paused',
    })
    await createSyncUnit(qx, integrationId, {
      channelName: 'https://github.com/argoproj/argo-events',
      syncName: 'issues',
      emitEnabled: true,
      status: 'dead_letter',
    })
    await createSyncUnit(qx, otherIntegrationId, {
      channelName: 'https://github.com/argoproj/argo-workflows',
      syncName: 'issues',
      emitEnabled: true,
    })
    await createSyncUnit(qx, otherIntegrationId, {
      channelName: 'https://github.com/argoproj/argo-workflows',
      syncName: 'pull-requests',
      emitEnabled: true,
      status: 'dead_letter',
    })

    const result = await getEmittingChannelNamesForIntegrations(qx, [
      integrationId,
      otherIntegrationId,
    ])

    expect(result).toEqual({
      [integrationId]: ['https://github.com/argoproj/argo-cd'],
      [otherIntegrationId]: ['https://github.com/argoproj/argo-workflows'],
    })
  })

  test('returns an empty object without querying when no integration ids are given', async ({
    qx,
  }) => {
    expect(await getEmittingChannelNamesForIntegrations(qx, [])).toEqual({})
  })
})

describe('countRunningUnits', () => {
  test('counts units per platform locked within the longest run, whatever their status, leaving out the given units', async ({
    qx,
  }) => {
    const integrationId = await createIntegration(qx)
    const running = await createSyncUnit(qx, integrationId, {
      channelName: 'event-a',
      syncName: 'sessions',
      platform: 'sessionize',
    })
    const lapsed = await createSyncUnit(qx, integrationId, {
      channelName: 'event-b',
      syncName: 'sessions',
      platform: 'sessionize',
    })
    const idle = await createSyncUnit(qx, integrationId, {
      channelName: 'event-c',
      syncName: 'sessions',
      platform: 'sessionize',
    })
    const excluded = await createSyncUnit(qx, integrationId, {
      channelName: 'event-d',
      syncName: 'sessions',
      platform: 'sessionize',
    })
    const stale = await createSyncUnit(qx, integrationId, {
      channelName: 'event-e',
      syncName: 'sessions',
      platform: 'sessionize',
    })
    const decommissioned = await createSyncUnit(qx, integrationId, {
      channelName: 'event-f',
      syncName: 'sessions',
      platform: 'sessionize',
      status: 'decommissioned',
    })
    const otherPlatform = await createSyncUnit(qx, integrationId, {
      channelName: 'repo',
      syncName: 'issues',
      platform: 'github',
    })
    const notAsked = await createSyncUnit(qx, integrationId, {
      channelName: 'badge',
      syncName: 'badges',
      platform: 'credly',
    })
    await setClaimState(qx, running, { lockedAgo: '4 minutes', nextRunAgo: '0 minutes' })
    await setClaimState(qx, lapsed, { lockedAgo: '6 minutes', nextRunAgo: '0 minutes' })
    await setClaimState(qx, idle, { lockedAgo: null, nextRunAgo: '0 minutes' })
    await setClaimState(qx, excluded, { lockedAgo: '0 minutes', nextRunAgo: '0 minutes' })
    await setClaimState(qx, stale, { lockedAgo: '66 minutes', nextRunAgo: '0 minutes' })
    await setClaimState(qx, decommissioned, { lockedAgo: '1 minute', nextRunAgo: '0 minutes' })
    await setClaimState(qx, otherPlatform, { lockedAgo: '1 minute', nextRunAgo: '0 minutes' })
    await setClaimState(qx, notAsked, { lockedAgo: '1 minute', nextRunAgo: '0 minutes' })

    expect(await countRunningUnits(qx, ['sessionize', 'github'], [excluded], 65)).toEqual({
      sessionize: 3,
      github: 1,
    })
  })

  test('returns nothing for no platforms without querying', async () => {
    const qx = {
      select: () => {
        throw new Error('queried')
      },
    } as unknown as QueryExecutor

    expect(await countRunningUnits(qx, [], [], 65)).toEqual({})
  })
})

describe('listDeadLetteredSyncUnits', () => {
  test('lists dead-lettered units of live integrations only', async ({ qx }) => {
    const integrationId = await createIntegration(qx)
    const dead = await createSyncUnit(qx, integrationId, {
      channelName: 'dead-channel',
      syncName: 'mentionPoll',
      status: 'dead_letter',
      platform: 'octolens',
    })
    await createSyncUnit(qx, integrationId, { channelName: 'alive', syncName: 'mentionPoll' })
    await qx.result(
      `UPDATE integration.sync_units
       SET "lastErrorClass" = 'provider.auth', "consecutiveFailures" = 5,
           "lastRunAt" = '2026-12-01T10:00:00Z'
       WHERE id = $(dead)`,
      { dead },
    )
    const deletedIntegration = await createIntegration(qx)
    const hidden = await createSyncUnit(qx, deletedIntegration, {
      channelName: 'gone',
      syncName: 'mentionPoll',
      status: 'dead_letter',
    })
    await qx.result(`UPDATE public.integrations SET "deletedAt" = now() WHERE id = $(id)`, {
      id: deletedIntegration,
    })

    const units = await listDeadLetteredSyncUnits(qx)
    const ids = units.map((u) => u.id)

    expect(ids).toContain(dead)
    expect(ids).not.toContain(hidden)
    expect(units.find((u) => u.id === dead)).toMatchObject({
      platform: 'octolens',
      channelName: 'dead-channel',
      syncName: 'mentionPoll',
      lastErrorClass: 'provider.auth',
      consecutiveFailures: 5,
      lastRunAt: new Date('2026-12-01T10:00:00Z'),
    })
  })
})
