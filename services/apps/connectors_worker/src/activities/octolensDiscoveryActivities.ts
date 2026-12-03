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
  listOctolensMentionPollUnits,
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
  // Whether this workspace's mappings were written, so the run's soft-delete has something to do.
  reconciled: boolean
}

export interface IOctolensDiscoveryPlan {
  anchorId: string | null
  workspaces: string[]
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

// With no key left, every existing poll would fail on each run; pausing keeps their watermarks.
// Looks units up instead of the anchor, so an environment that never had Octolens gets no anchor.
async function pauseAllMentionPolls(qx: QueryExecutor): Promise<void> {
  const anchorIds = new Set((await listOctolensMentionPollUnits(qx)).map((u) => u.integrationId))
  for (const anchorId of anchorIds) {
    const paused = await pauseSyncUnitsOutsideChannels(qx, anchorId, MENTION_POLL_SYNC_NAME, [])
    if (paused.length > 0) {
      svc.log.warn(
        { workspaces: paused },
        'octolens discovery: paused every mention poll, CROWD_OCTOLENS_API_KEYS has no workspace',
      )
    }
  }
}

// One activity per workspace, so one hanging or failing workspace never holds up the others.
export async function discoverOctolensWorkspace(
  anchorId: string,
  workspace: string,
): Promise<IOctolensWorkspaceDiscoveryResult> {
  const qx = dbStoreQx(svc.postgres.writer)
  let reconciled = false
  const credential = await getCredential(qx, anchorId, workspace)
  assertCredentialKind(credential, 'octolens-token')

  const result = await runMappingDiscovery({
    token: credential.data.token,
    log: getChildLogger('octolensDiscovery', svc.log, { workspace }),
    resolveProjectSegmentId: (slug) => resolveOctolensProjectSegmentId(qx, slug),
    reconcileMappings: async (mappings) => {
      const deactivated = await reconcileOctolensMappings(qx, workspace, mappings)
      reconciled = true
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

  return { workspace, ...result, reconciled }
}

export async function prepareOctolensDiscovery(): Promise<IOctolensDiscoveryPlan> {
  const qx = dbStoreQx(svc.postgres.writer)
  if (!isOctolensCredentialConfigured()) {
    await pauseAllMentionPolls(qx)
    svc.log.info('octolens discovery skipped: CROWD_OCTOLENS_API_KEYS is not set')
    return { anchorId: null, workspaces: [] }
  }

  const workspaces = listOctolensWorkspaces()
  const anchor = await findOrCreateOctolensAnchorIntegration(qx)
  if (anchor.created) {
    svc.log.info({ anchorIntegrationId: anchor.id }, 'octolens discovery: created the anchor')
  }
  await ensureWorkspaceSyncUnits(qx, anchor.id, workspaces)
  return { anchorId: anchor.id, workspaces }
}

export async function finishOctolensDiscovery(): Promise<void> {
  await softDeleteEmptyOctolensSubprojects(dbStoreQx(svc.postgres.writer))
}

// The single-activity form, kept registered for discovery runs started before the per-workspace
// activities shipped (their history replays it); remove once no such run can be in flight.
export async function runOctolensDiscovery(): Promise<void> {
  const { anchorId, workspaces } = await prepareOctolensDiscovery()
  if (!anchorId) {
    return
  }
  let reconciled = false
  const failures: unknown[] = []
  for (const workspace of workspaces) {
    try {
      const result = await discoverOctolensWorkspace(anchorId, workspace)
      reconciled ||= result.reconciled
    } catch (err) {
      failures.push(err)
      svc.log.error({ err, workspace }, 'octolens discovery: workspace failed, skipping it')
    }
  }
  if (reconciled) {
    await finishOctolensDiscovery()
  }
  if (failures.length === workspaces.length) {
    throw failures[0]
  }
}
