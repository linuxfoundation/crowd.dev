import {
  assertCredentialKind,
  getCredential,
  getManifest,
  isOctolensCredentialConfigured,
  listOctolensWorkspaces,
} from '@crowd/connectors'
import { resolveOctolensProjectSegmentId } from '@crowd/connectors/src/connectors/octolens/deps'
import { runMappingDiscovery } from '@crowd/connectors/src/connectors/octolens/mappingDiscovery'
import type {
  OctolensKeywordMappingInput,
  OctolensMappingDiscoveryResult,
} from '@crowd/connectors/src/connectors/octolens/mappingDiscovery'
import {
  pauseSyncUnitsOutsideChannels,
  resumePausedSyncUnitsInChannels,
  reviveDeadLetteredSyncUnits,
  upsertSyncUnits,
} from '@crowd/data-access-layer/src/connectors'
import {
  findOrCreateOctolensAnchorIntegration,
  listOctolensKeywordsAwaitingBackfill,
  listOctolensMentionPollUnits,
  markOctolensKeywordsBackfillQueued,
  queueOctolensKeywordBackfills,
  reconcileOctolensKeywordMappings,
  softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings,
} from '@crowd/data-access-layer/src/octolens'
import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { dbStoreQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getChildLogger } from '@crowd/logging'
import { PlatformType } from '@crowd/types'

import { svc } from '../main'

const MENTION_POLL_SYNC_NAME = 'mentionPoll'

export interface IOctolensWorkspaceDiscoveryResult extends OctolensMappingDiscoveryResult {
  workspace: string
  error?: string
}

export interface IOctolensDiscoveryRunResult {
  workspaces: IOctolensWorkspaceDiscoveryResult[]
}

async function reconcileOctolensMappings(
  qx: QueryExecutor,
  workspace: string,
  mappings: OctolensKeywordMappingInput[],
): Promise<number> {
  const outcome = await reconcileOctolensKeywordMappings(qx, workspace, mappings)

  if (outcome.created.length > 0 || outcome.restored.length > 0) {
    svc.log.info(
      { workspace, created: outcome.created, restored: outcome.restored },
      'octolens discovery: subproject integrations created or restored',
    )
  }

  return outcome.deactivated
}

// Once per run, after every workspace reconciled: a project may be mapped from several workspaces.
async function softDeleteEmptyOctolensSubprojects(qx: QueryExecutor): Promise<void> {
  const softDeleted = await softDeleteOctolensSubprojectIntegrationsWithoutActiveMappings(qx)
  if (softDeleted.length > 0) {
    svc.log.info(
      { integrationIds: softDeleted },
      'octolens discovery: soft-deleted subproject integrations with no active keywords',
    )
  }
}

// One mentionPoll unit per configured workspace; a workspace whose key was removed is paused
// (keeping its watermark) and resumes when its key comes back.
async function ensureWorkspaceSyncUnits(
  qx: QueryExecutor,
  anchorId: string,
  workspaces: string[],
): Promise<void> {
  const credential = await getCredential(qx, anchorId, workspaces[0])
  assertCredentialKind(credential, 'octolens-token')
  const channels = await getManifest(PlatformType.OCTOLENS).discover(credential)

  // emitEnabled is insert-only and must be true: false is shadow mode, which writes no activities.
  const syncUnitsInserted = await upsertSyncUnits(
    qx,
    channels.map((channel) => ({
      integrationId: anchorId,
      platform: PlatformType.OCTOLENS,
      channelId: channel.channelId,
      channelName: channel.channelName,
      syncName: MENTION_POLL_SYNC_NAME,
      emitEnabled: true,
    })),
  )
  const channelIds = channels.map((channel) => channel.channelId)
  const resumed = await resumePausedSyncUnitsInChannels(
    qx,
    anchorId,
    MENTION_POLL_SYNC_NAME,
    channelIds,
  )
  const paused = await pauseSyncUnitsOutsideChannels(
    qx,
    anchorId,
    MENTION_POLL_SYNC_NAME,
    channelIds,
  )

  svc.log.info(
    { anchorIntegrationId: anchorId, workspaces, syncUnitsInserted, resumed, paused },
    'octolens discovery: ensured one mention poll sync unit per workspace (emitEnabled on insert)',
  )
  if (paused.length > 0) {
    svc.log.warn(
      { workspaces: paused },
      'octolens discovery: paused the mention poll of workspaces no longer in CROWD_OCTOLENS_API_KEYS',
    )
  }
}

// Newly mapped, reactivated and moved keywords get their history fetched by the workspace's own
// mention poll. The watermark is only written while no poll run holds the unit, so a busy unit
// leaves the keywords waiting for the next hourly run.
async function queueKeywordBackfills(
  qx: QueryExecutor,
  anchorId: string,
  workspace: string,
): Promise<void> {
  const keywordIds = await listOctolensKeywordsAwaitingBackfill(qx, workspace)
  if (keywordIds.length === 0) {
    return
  }

  const unit = (await listOctolensMentionPollUnits(qx)).find(
    (u) => u.integrationId === anchorId && u.channelId === workspace,
  )
  if (!unit) {
    svc.log.warn(
      { workspace, keywordIds },
      'octolens discovery: no mention poll unit to backfill on',
    )
    return
  }

  const { outcome } = await queueOctolensKeywordBackfills(qx, unit.id, keywordIds)
  if (outcome === 'applied') {
    await markOctolensKeywordsBackfillQueued(qx, workspace, keywordIds)
    svc.log.info({ workspace, keywordIds }, 'octolens discovery: queued keyword history backfills')
  } else if (outcome === 'locked' || outcome === 'changed') {
    svc.log.info(
      { workspace, keywordIds, outcome },
      'octolens discovery: mention poll busy, keyword backfills wait for the next run',
    )
  } else {
    svc.log.warn(
      { workspace, keywordIds, outcome, unitId: unit.id },
      'octolens discovery: could not queue keyword backfills, the mention poll unit is not active',
    )
  }
}

async function discoverWorkspace(
  qx: QueryExecutor,
  anchorId: string,
  workspace: string,
  onReconciled: () => void,
): Promise<IOctolensWorkspaceDiscoveryResult> {
  const credential = await getCredential(qx, anchorId, workspace)
  assertCredentialKind(credential, 'octolens-token')

  const result = await runMappingDiscovery({
    token: credential.data.token,
    log: getChildLogger('octolensDiscovery', svc.log, { workspace }),
    resolveProjectSegmentId: (slug) => resolveOctolensProjectSegmentId(qx, slug),
    reconcileMappings: async (mappings) => {
      const deactivated = await reconcileOctolensMappings(qx, workspace, mappings)
      onReconciled()
      return deactivated
    },
  })

  // Discovery's own Octolens calls just succeeded with this key, so an auth dead-letter is stale.
  const revived = await reviveDeadLetteredSyncUnits(qx, anchorId, MENTION_POLL_SYNC_NAME, workspace)
  if (revived > 0) {
    svc.log.info(
      { anchorIntegrationId: anchorId, workspace },
      'octolens discovery: revived the dead-lettered mention poll sync unit',
    )
  }

  await queueKeywordBackfills(qx, anchorId, workspace)

  return { workspace, ...result }
}

// Each workspace is discovered with its own key and reconciled on its own: one failing (bad key,
// Octolens down, incomplete snapshot) leaves every other workspace's mappings as they are.
export async function runOctolensDiscovery(): Promise<IOctolensDiscoveryRunResult> {
  if (!isOctolensCredentialConfigured()) {
    svc.log.info('octolens discovery skipped: CROWD_OCTOLENS_API_KEYS is not set')
    return { workspaces: [] }
  }

  const qx = dbStoreQx(svc.postgres.writer)
  const workspaces = listOctolensWorkspaces()

  // The anchor owns every workspace's mention poll; subproject integrations own none.
  const anchor = await findOrCreateOctolensAnchorIntegration(qx)
  if (anchor.created) {
    svc.log.info({ anchorIntegrationId: anchor.id }, 'octolens discovery: created the anchor')
  }
  await ensureWorkspaceSyncUnits(qx, anchor.id, workspaces)

  let reconciled = false
  const results: IOctolensWorkspaceDiscoveryResult[] = []
  const failures: unknown[] = []
  for (const workspace of workspaces) {
    try {
      results.push(
        await discoverWorkspace(qx, anchor.id, workspace, () => {
          reconciled = true
        }),
      )
    } catch (err) {
      failures.push(err)
      svc.log.error({ err, workspace }, 'octolens discovery: workspace failed, skipping it')
      results.push({
        workspace,
        complete: false,
        mappings: 0,
        deactivated: 0,
        error: err instanceof Error ? err.message : String(err),
      })
    }
  }

  if (reconciled) {
    await softDeleteEmptyOctolensSubprojects(qx)
  }

  // Nothing worked at all: fail the run so Temporal shows it, as a single-workspace run always did.
  if (failures.length === workspaces.length) {
    throw failures[0]
  }

  return { workspaces: results }
}
