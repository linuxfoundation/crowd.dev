import { githubConnector } from '@crowd/connectors/src/connectors/github'
import { resolveRepo } from '@crowd/connectors/src/connectors/github/discover'
import { parseRepoChannel } from '@crowd/connectors/src/connectors/github/paging'
import type { Channel } from '@crowd/connectors/src/types'
import {
  alignSyncUnitChannelName,
  hasActiveSyncUnitsForChannelElsewhere,
  insertBackfillCheck,
  listSyncUnitChannelNames,
  lockSyncUnitChannel,
  upsertSyncUnits,
} from '@crowd/data-access-layer/src/connectors'
import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { GITHUB_INTEGRATION_PLATFORMS } from '@crowd/types'

import { LIFECYCLE_STALE_LOCK_MS, type LifecycleSkipReason, isRenamedRepo } from './githubLifecycle'
import { isGoneError, lifecycleSkipReasonFor, rateLimitResetAt } from './githubSkipReasons'

export type OnboardRepoResult =
  | { outcome: 'created'; unitsInserted: number }
  | { outcome: 'renamed'; to: string }
  | { outcome: 'skipped'; reason: LifecycleSkipReason; message?: string; resetAt?: string }

function resolveSkip(err: unknown): OnboardRepoResult {
  const reason = isGoneError(err) ? 'repo_not_found' : lifecycleSkipReasonFor('resolve', err)
  const resetAt = reason === 'rate_limited' ? rateLimitResetAt(err) : null
  return {
    outcome: 'skipped',
    reason,
    ...(err instanceof Error ? { message: err.message } : {}),
    ...(resetAt ? { resetAt: resetAt.toISOString() } : {}),
  }
}

export interface IOnboardRepoOptions {
  storedUrl: string
  initialDelaySeconds?: number
  resolved?: Channel
}

export async function onboardGithubRepo(
  qx: QueryExecutor,
  token: string,
  integrationId: string,
  key: string,
  { storedUrl, initialDelaySeconds, resolved }: IOnboardRepoOptions,
): Promise<OnboardRepoResult> {
  let channel: Channel
  if (resolved) {
    channel = resolved
  } else {
    const { owner, repo } = parseRepoChannel(key)
    try {
      channel = await resolveRepo(token, owner, repo)
    } catch (err) {
      return resolveSkip(err)
    }
  }

  if (isRenamedRepo(key, channel.channelName)) {
    return { outcome: 'renamed', to: channel.channelName }
  }
  const channelName = storedUrl
  return qx.tx(async (txQx) => {
    await lockSyncUnitChannel(txQx, channel.channelId)
    const staleLockBefore = new Date(Date.now() - LIFECYCLE_STALE_LOCK_MS)
    if (
      await hasActiveSyncUnitsForChannelElsewhere(
        txQx,
        integrationId,
        channel.channelId,
        staleLockBefore,
        GITHUB_INTEGRATION_PLATFORMS,
      )
    ) {
      return {
        outcome: 'skipped',
        reason: 'owned_by_other_integration',
        message: `units exist for ${channelName} under another integration`,
      }
    }
    const existingNames = await listSyncUnitChannelNames(txQx, integrationId, channel.channelId)
    const staleName = existingNames.find((name) => name.toLowerCase() !== channelName.toLowerCase())
    if (staleName !== undefined) {
      return {
        outcome: 'skipped',
        reason: 'awaiting_old_units_drain',
        message: `units of ${staleName} still exist`,
      }
    }
    if (existingNames.length > 0) {
      await alignSyncUnitChannelName(txQx, integrationId, channel.channelId, channelName)
      return {
        outcome: 'skipped',
        reason: 'already_present',
        message: `units exist for ${channelName}`,
      }
    }

    const unitsInserted = await upsertSyncUnits(
      txQx,
      githubConnector.syncs.map(({ name }) => ({
        integrationId,
        platform: githubConnector.platform,
        channelId: channel.channelId,
        channelName,
        syncName: name,
        emitEnabled: true,
        ...(initialDelaySeconds === undefined ? {} : { initialDelaySeconds }),
      })),
    )
    if (unitsInserted < githubConnector.syncs.length) {
      await alignSyncUnitChannelName(txQx, integrationId, channel.channelId, channelName)
      return {
        outcome: 'skipped',
        reason: 'already_present',
        message: `inserted ${unitsInserted} of ${githubConnector.syncs.length}`,
      }
    }
    await insertBackfillCheck(txQx, integrationId, channel.channelId)
    return { outcome: 'created', unitsInserted }
  })
}
