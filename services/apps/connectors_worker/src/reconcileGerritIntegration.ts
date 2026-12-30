import {
  decommissionAllSyncUnits,
  decommissionSyncUnitsForChannelIds,
  findSyncUnitByChannelId,
  hasActiveSyncUnitsForChannelElsewhere,
  listSyncUnitKeysForIntegration,
  lockSyncUnitChannel,
  reviveDecommissionedSyncUnit,
  upsertSyncUnits,
} from '@crowd/data-access-layer/src/connectors'
import { fetchIntegrationById } from '@crowd/data-access-layer/src/integrations'
import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { PlatformType } from '@crowd/types'

import {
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

export async function reconcileGerritIntegration(
  qx: QueryExecutor,
  integrationId: string,
  now: Date,
  random: () => number = Math.random,
): Promise<GerritReconcileResult> {
  const integration = await fetchIntegrationById(qx, integrationId)
  if (!integration) {
    const decommissioned = await decommissionAllSyncUnits(qx, integrationId)
    return { created: 0, revived: 0, decommissioned, kept: 0, skipped: [] }
  }
  if (integration.platform !== PlatformType.GERRIT) {
    throw new Error(`integration ${integrationId} is ${integration.platform}, not gerrit`)
  }

  const wanted = gerritWantedChannels(integration.settings)
  const existing = await listSyncUnitKeysForIntegration(qx, integrationId, PlatformType.GERRIT)
  const plan = planGerritUnits(wanted, existing)
  const changesByChannel = groupChangesByChannel(plan, existing)

  const decommissioned = await decommissionSyncUnitsForChannelIds(
    qx,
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
  for (const [channelId, changes] of changesByChannel) {
    const outcome = await applyChannelChanges(qx, integrationId, channelId, changes, now, random)
    if (outcome.kind === 'owned') {
      result.skipped.push({ channelId, reason: 'owned_by_other_integration' })
    } else {
      result.created += outcome.created
      result.revived += outcome.revived
    }
  }
  return result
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
  return qx.tx(async (txQx) => {
    await lockSyncUnitChannel(txQx, channelId)
    const staleLockBefore = new Date(Date.now() - LIFECYCLE_STALE_LOCK_MS)
    if (
      await hasActiveSyncUnitsForChannelElsewhere(
        txQx,
        integrationId,
        channelId,
        staleLockBefore,
        PlatformType.GERRIT,
      )
    ) {
      return { kind: 'owned' }
    }

    const missingSyncNames = await stillMissingSyncNames(
      txQx,
      integrationId,
      channelId,
      changes.create,
    )
    const watermark = gerritInitialWatermark(now)
    const created =
      missingSyncNames.length === 0
        ? 0
        : await upsertSyncUnits(
            txQx,
            missingSyncNames.map((syncName) => ({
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
      revived += await reviveDecommissionedSyncUnit(txQx, unitId)
    }
    return { kind: 'applied', created, revived }
  })
}

async function stillMissingSyncNames(
  qx: QueryExecutor,
  integrationId: string,
  channelId: string,
  syncNames: string[],
): Promise<string[]> {
  const missing: string[] = []
  for (const syncName of syncNames) {
    if (
      !(await findSyncUnitByChannelId(qx, integrationId, PlatformType.GERRIT, channelId, syncName))
    ) {
      missing.push(syncName)
    }
  }
  return missing
}
