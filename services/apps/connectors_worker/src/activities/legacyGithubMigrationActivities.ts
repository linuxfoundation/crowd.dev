import { ApplicationFailure } from '@temporalio/activity'

import {
  type IPausedLegacyGithubIntegration,
  fetchGithubLifecycleIntegration,
  findLegacyGithubMigrationBlockers,
  findSegmentIntegrationId,
  listPausedLegacyGithubIntegrations,
} from '@crowd/data-access-layer/src/integrations'
import { type QueryExecutor, dbStoreQx } from '@crowd/data-access-layer/src/queryExecutor'
import {
  BackendRequestError,
  type IBackendApiConfig,
  buildGithubIntegrationPayload,
  deleteIntegration,
  fetchGithubIntegration,
  fetchGithubIntegrationMapping,
  postGithubNangoConnect,
  readBackendApiConfig,
} from '@crowd/project-onboarding'
import { PlatformType } from '@crowd/types'

import { hydratedReposMatch } from '../githubRenames'
import { svc } from '../main'

const BACKEND_WRITE_TIMEOUT_MS = 10 * 60_000
const MISSING_CONFIG = 'MissingBackendApiConfig'
const BACKEND_REFUSED = 'BackendRefused'
const HTTP_NOT_FOUND = 404
const RETRYABLE_CLIENT_STATUSES = [408, 429]

export type LegacyGithubMigrationSkipReason =
  | 'not_a_live_legacy_integration'
  | 'github_nango_already_connected'
  | 'no_repos'
  | 'repos_do_not_match_mapping'
  | 'maps_repos_to_another_segment'
  | 'has_repos_disabled_on_insights'
  | 'segment_without_lf_insights_project'

export type IPreparedLegacyGithubMigration =
  | { status: 'ready'; segmentId: string; payload: Record<string, unknown> }
  | { status: 'skipped'; reason: LegacyGithubMigrationSkipReason }

function writerQx(): QueryExecutor {
  return dbStoreQx(svc.postgres.writer)
}

function backendApiConfig(): IBackendApiConfig {
  const config = readBackendApiConfig()
  if (!config) {
    throw ApplicationFailure.nonRetryable(
      'CROWD_API_SERVICE_URL or CROWD_LF_AGENT_USER_TOKEN is not set',
      MISSING_CONFIG,
    )
  }
  return config
}

function isRefusal(err: unknown): err is BackendRequestError {
  return (
    err instanceof BackendRequestError &&
    err.status >= 400 &&
    err.status < 500 &&
    !RETRYABLE_CLIENT_STATUSES.includes(err.status)
  )
}

async function isDeleted(qx: QueryExecutor, integrationId: string): Promise<boolean> {
  const integration = await fetchGithubLifecycleIntegration(qx, integrationId)
  return !integration || integration.deletedAt !== null
}

async function failFastWhenRefused<T>(request: () => Promise<T>): Promise<T> {
  try {
    return await request()
  } catch (err) {
    if (isRefusal(err)) {
      throw ApplicationFailure.nonRetryable(err.message, BACKEND_REFUSED)
    }
    throw err
  }
}

export async function listLegacyGithubIntegrationsToMigrate({
  limit,
  integrationIds,
}: {
  limit: number
  integrationIds?: string[]
}): Promise<IPausedLegacyGithubIntegration[]> {
  return listPausedLegacyGithubIntegrations(writerQx(), limit, integrationIds)
}

export async function prepareLegacyGithubMigration({
  integrationId,
}: {
  integrationId: string
}): Promise<IPreparedLegacyGithubMigration> {
  const qx = writerQx()
  const config = backendApiConfig()

  const integration = await fetchGithubLifecycleIntegration(qx, integrationId)
  if (
    !integration ||
    integration.platform !== PlatformType.GITHUB ||
    integration.deletedAt !== null ||
    !integration.segmentId
  ) {
    return { status: 'skipped', reason: 'not_a_live_legacy_integration' }
  }
  const { segmentId } = integration

  if (await findSegmentIntegrationId(qx, segmentId, PlatformType.GITHUB_NANGO)) {
    return { status: 'skipped', reason: 'github_nango_already_connected' }
  }

  const [{ orgs }, mapping] = await Promise.all([
    fetchGithubIntegration(integrationId, segmentId, config),
    fetchGithubIntegrationMapping(integrationId, segmentId, config.apiUrl, config.apiToken),
  ])

  if (Object.keys(mapping).length === 0) {
    return { status: 'skipped', reason: 'no_repos' }
  }
  if (!hydratedReposMatch(orgs, mapping)) {
    return { status: 'skipped', reason: 'repos_do_not_match_mapping' }
  }

  if (Object.values(mapping).some((mappedSegmentId) => mappedSegmentId !== segmentId)) {
    return { status: 'skipped', reason: 'maps_repos_to_another_segment' }
  }

  const blockers = await findLegacyGithubMigrationBlockers(qx, integrationId, [segmentId])
  if (blockers.disabledRepos > 0) {
    return { status: 'skipped', reason: 'has_repos_disabled_on_insights' }
  }
  if (blockers.segmentsWithoutLfProject > 0) {
    return { status: 'skipped', reason: 'segment_without_lf_insights_project' }
  }

  return {
    status: 'ready',
    segmentId,
    payload: {
      ...buildGithubIntegrationPayload({
        orgs: orgs.map((org) => ({ ...org, fullSync: false })),
        segmentId,
        existingMapping: mapping,
      }),
      skipInsightsEnrichment: true,
    },
  }
}

export async function disconnectLegacyGithubIntegration({
  integrationId,
  segmentId,
}: {
  integrationId: string
  segmentId: string
}): Promise<void> {
  const qx = writerQx()
  const config = backendApiConfig()

  if (await isDeleted(qx, integrationId)) {
    return
  }

  await failFastWhenRefused(async () => {
    try {
      await deleteIntegration(integrationId, segmentId, config, BACKEND_WRITE_TIMEOUT_MS)
    } catch (err) {
      if (!(err instanceof BackendRequestError) || err.status !== HTTP_NOT_FOUND) {
        throw err
      }
      if (!(await isDeleted(qx, integrationId))) {
        throw new Error(
          `Backend answered 404 for live integration ${integrationId}: ${err.message}`,
        )
      }
    }
  })
  svc.log.info({ integrationId, segmentId }, 'legacy github integration disconnected')
}

export async function connectGithubNangoIntegration({
  legacyIntegrationId,
  segmentId,
  payload,
}: {
  legacyIntegrationId: string
  segmentId: string
  payload: Record<string, unknown>
}): Promise<string> {
  const qx = writerQx()
  const config = backendApiConfig()

  const existing = await findSegmentIntegrationId(qx, segmentId, PlatformType.GITHUB_NANGO)
  if (existing) {
    return existing
  }

  await failFastWhenRefused(() =>
    postGithubNangoConnect(payload, config.apiUrl, config.apiToken, BACKEND_WRITE_TIMEOUT_MS),
  )

  const integrationId = await findSegmentIntegrationId(qx, segmentId, PlatformType.GITHUB_NANGO)
  if (!integrationId) {
    throw new Error(`No github-nango integration in segment ${segmentId} after the connect`)
  }
  svc.log.info(
    { legacyIntegrationId, integrationId, segmentId },
    'legacy github integration reconnected as github-nango',
  )
  return integrationId
}
