import {
  decommissionAllSyncUnits,
  decommissionSyncUnitsForChannelIds,
  hasActiveSyncUnitsForChannelElsewhere,
  listSyncUnitKeysForIntegration,
  lockGerritReconcile,
  lockSyncUnitChannel,
  reviveDecommissionedSyncUnit,
  upsertSyncUnits,
} from '@crowd/data-access-layer/src/connectors'
import { fetchIntegrationById } from '@crowd/data-access-layer/src/integrations'
import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { PlatformType } from '@crowd/types'

import {
  type GerritSettings,
  type GerritUnitKey,
  type GerritUnitPlan,
  gerritInitialWatermark,
  gerritWantedChannels,
  planGerritUnits,
} from './gerritLifecycle'
import { LIFECYCLE_STALE_LOCK_MS } from './githubLifecycle'

const FIRST_RUN_SPREAD_SECONDS = 24 * 60 * 60

export interface GerritReconcileResult {
  created: number
  revived: number
  decommissioned: number
  kept: number
  skipped: { channelId: string; reason: 'owned_by_other_integration' }[]
}

interface ChannelChanges {
  create: string[]
  revive: string[]
}

type ChannelOutcome = { kind: 'applied'; created: number; revived: number } | { kind: 'owned' }

export type GerritExpectedSettings = Required<NonNullable<GerritSettings['remote']>>

export class GerritSettingsChangedError extends Error {
  constructor(integrationId: string) {
    super(`gerrit integration ${integrationId} changed since its settings were checked`)
  }
}

export async function reconcileGerritIntegration(
  qx: QueryExecutor,
  integrationId: string,
  now: Date,
  expected?: GerritExpectedSettings,
  random: () => number = Math.random,
): Promise<GerritReconcileResult> {
  return qx.tx(async (txQx) => {
    await lockGerritReconcile(txQx, integrationId)
    const integration = await fetchIntegrationById(txQx, integrationId)
    if (expected && !matchesExpected(integration?.settings, expected)) {
      throw new GerritSettingsChangedError(integrationId)
    }
    if (!integration) {
      const decommissioned = await decommissionAllSyncUnits(txQx, integrationId)
      return { created: 0, revived: 0, decommissioned, kept: 0, skipped: [] }
    }
    if (integration.platform !== PlatformType.GERRIT) {
      throw new Error(`integration ${integrationId} is ${integration.platform}, not gerrit`)
    }

    const wanted = gerritWantedChannels(integration.settings)
    const existing = await listSyncUnitKeysForIntegration(txQx, integrationId, PlatformType.GERRIT)
    const plan = planGerritUnits(wanted, existing)
    const changesByChannel = groupChangesByChannel(plan, existing)

    const decommissioned = await decommissionSyncUnitsForChannelIds(
      txQx,
      integrationId,
      plan.decommission,
    )

    const result: GerritReconcileResult = {
      created: 0,
      revived: 0,
      decommissioned,
      kept: wanted.filter((channelId) => !changesByChannel.has(channelId)).length,
      skipped: [],
    }
    for (const [channelId, changes] of [...changesByChannel].sort(byChannelId)) {
      const outcome = await applyChannelChanges(
        txQx,
        integrationId,
        channelId,
        changes,
        now,
        random,
      )
      if (outcome.kind === 'owned') {
        result.skipped.push({ channelId, reason: 'owned_by_other_integration' })
      } else {
        result.created += outcome.created
        result.revived += outcome.revived
      }
    }
    return result
  })
}

function matchesExpected(settings: GerritSettings | undefined, expected: GerritExpectedSettings) {
  const remote = settings?.remote
  return (
    remote?.orgURL === expected.orgURL &&
    JSON.stringify(remote.repoNames) === JSON.stringify(expected.repoNames)
  )
}

function groupChangesByChannel(
  plan: GerritUnitPlan,
  existing: GerritUnitKey[],
): Map<string, ChannelChanges> {
  const reviveIds = new Set(plan.revive)
  const changesByChannel = new Map<string, ChannelChanges>()
  const changesOf = (channelId: string): ChannelChanges => {
    const changes = changesByChannel.get(channelId) ?? { create: [], revive: [] }
    changesByChannel.set(channelId, changes)
    return changes
  }
  for (const { channelId, syncName } of plan.create) {
    changesOf(channelId).create.push(syncName)
  }
  for (const unit of existing.filter(({ id }) => reviveIds.has(id))) {
    changesOf(unit.channelId).revive.push(unit.id)
  }
  return changesByChannel
}

async function applyChannelChanges(
  qx: QueryExecutor,
  integrationId: string,
  channelId: string,
  changes: ChannelChanges,
  now: Date,
  random: () => number,
): Promise<ChannelOutcome> {
  await lockSyncUnitChannel(qx, channelId)
  const staleLockBefore = new Date(Date.now() - LIFECYCLE_STALE_LOCK_MS)
  if (
    await hasActiveSyncUnitsForChannelElsewhere(
      qx,
      integrationId,
      channelId,
      staleLockBefore,
      PlatformType.GERRIT,
    )
  ) {
    return { kind: 'owned' }
  }

  const watermark = gerritInitialWatermark(now)
  const created =
    changes.create.length === 0
      ? 0
      : await upsertSyncUnits(
          qx,
          changes.create.map((syncName) => ({
            integrationId,
            platform: PlatformType.GERRIT,
            channelId,
            channelName: channelId,
            syncName,
            emitEnabled: false,
            watermark,
            initialDelaySeconds: random() * FIRST_RUN_SPREAD_SECONDS,
          })),
        )
  let revived = 0
  for (const unitId of changes.revive) {
    revived += await reviveDecommissionedSyncUnit(qx, unitId)
  }
  return { kind: 'applied', created, revived }
}

function byChannelId([a]: [string, unknown], [b]: [string, unknown]): number {
  return a < b ? -1 : a > b ? 1 : 0
}
