import {
  gerritChannel,
  gerritHostFromOrgUrl,
} from '@crowd/connectors/src/connectors/gerrit/channel'
import { WRITE_DB_CONFIG, getDbConnection } from '@crowd/data-access-layer/src/database'
import { fetchIntegrationById } from '@crowd/data-access-layer/src/integrations'
import { type QueryExecutor, pgpQx } from '@crowd/data-access-layer/src/queryExecutor'
import { getServiceLogger } from '@crowd/logging'
import {
  NangoIntegration,
  getNangoCloudRecords,
  getNangoConnectionData,
  initNangoCloudClient,
} from '@crowd/nango'
import { PlatformType } from '@crowd/types'

import { type GerritSettings, diffGerritRepoNames, gerritWantedChannels } from '../gerritLifecycle'
import {
  type GerritExpectedSettings,
  GerritSettingsChangedError,
  previewGerritReconcile,
  reconcileGerritIntegration,
} from '../reconcileGerritIntegration'

const log = getServiceLogger()

const NANGO_PAYLOAD_LOOKBACK_MS = 30 * 24 * 60 * 60 * 1000

const USAGE =
  'Usage: onboard-gerrit-integrations --integration <id> [--integration <id> ...] [--dry-run]'

interface Args {
  integrationIds: string[]
  dryRun: boolean
}

type Check =
  | { kind: 'passed'; wanted: string[]; expected: GerritExpectedSettings }
  | { kind: 'refused'; reason: string; details?: Record<string, unknown> }

function parseArgs(rawArgv: string[]): Args {
  const argv = rawArgv.filter((arg) => arg !== '--')
  const integrationIds: string[] = []
  let dryRun = false
  for (let i = 0; i < argv.length; i++) {
    if (argv[i] === '--dry-run') {
      dryRun = true
    } else if (argv[i] === '--integration' && argv[i + 1] && !argv[i + 1].startsWith('--')) {
      integrationIds.push(argv[++i])
    } else {
      throw new Error(`unexpected argument: ${argv[i]}`)
    }
  }
  if (integrationIds.length === 0) {
    throw new Error('at least one --integration is required')
  }
  return { integrationIds, dryRun }
}

function isStringArray(value: unknown): value is string[] {
  return Array.isArray(value) && value.every((item) => typeof item === 'string')
}

async function findRecentNangoChangesetChannel(integrationId: string): Promise<string | undefined> {
  const modifiedAfter = new Date(Date.now() - NANGO_PAYLOAD_LOOKBACK_MS).toISOString()
  let cursor: string | undefined
  do {
    const page = await getNangoCloudRecords(
      NangoIntegration.GERRIT,
      integrationId,
      'Changeset',
      cursor,
      undefined,
      modifiedAfter,
    )
    const channel = page.records
      .map((record): unknown => record.activity?.channel)
      .find((value): value is string => typeof value === 'string')
    if (channel !== undefined) {
      return channel
    }
    cursor = page.nextCursor
  } while (cursor)
  return undefined
}

async function checkIntegration(qx: QueryExecutor, integrationId: string): Promise<Check> {
  const integration = await fetchIntegrationById(qx, integrationId)
  if (!integration || integration.platform !== PlatformType.GERRIT) {
    return { kind: 'refused', reason: 'not_a_live_gerrit_integration' }
  }
  const remote = (integration.settings as GerritSettings).remote
  let wanted: string[]
  try {
    wanted = gerritWantedChannels({ remote })
  } catch {
    return { kind: 'refused', reason: 'invalid_settings' }
  }

  const connection = await getNangoConnectionData(NangoIntegration.GERRIT, integrationId)
  const nangoRepos = connection.metadata?.repos
  if (!isStringArray(nangoRepos)) {
    return { kind: 'refused', reason: 'nango_repos_missing' }
  }
  const repoDiff = diffGerritRepoNames(remote.repoNames, nangoRepos)
  if (repoDiff.onlyInSettings.length > 0 || repoDiff.onlyInNango.length > 0) {
    return { kind: 'refused', reason: 'nango_repos_differ', details: repoDiff }
  }

  const nangoChannel = await findRecentNangoChangesetChannel(integrationId)
  const expectedPrefix = gerritChannel(gerritHostFromOrgUrl(remote.orgURL), '')
  if (nangoChannel === undefined) {
    return { kind: 'refused', reason: 'no_recent_nango_changeset_channel' }
  }
  if (!nangoChannel.startsWith(expectedPrefix)) {
    return {
      kind: 'refused',
      reason: 'channel_host_mismatch',
      details: { expectedPrefix, nangoChannel },
    }
  }

  return {
    kind: 'passed',
    wanted,
    expected: { orgURL: remote.orgURL, repoNames: remote.repoNames },
  }
}

async function onboardIntegration(
  qx: QueryExecutor,
  integrationId: string,
  dryRun: boolean,
): Promise<Record<string, unknown>> {
  const check = await checkIntegration(qx, integrationId)
  if (check.kind === 'refused') {
    return { integrationId, outcome: 'refused', reason: check.reason, ...check.details }
  }
  if (dryRun) {
    const preview = await previewGerritReconcile(qx, integrationId, check.wanted)
    return {
      integrationId,
      outcome: 'planned',
      wantedChannels: check.wanted.length,
      ...preview,
    }
  }
  try {
    const result = await reconcileGerritIntegration(qx, integrationId, new Date(), check.expected)
    return { integrationId, outcome: 'reconciled', ...result }
  } catch (err) {
    if (err instanceof GerritSettingsChangedError) {
      return { integrationId, outcome: 'refused', reason: 'settings_changed' }
    }
    throw err
  }
}

async function main(): Promise<void> {
  let args: Args
  try {
    args = parseArgs(process.argv.slice(2))
  } catch (err) {
    log.error((err as Error).message)
    log.error(USAGE)
    process.exit(1)
  }

  await initNangoCloudClient()
  const qx = pgpQx(await getDbConnection(WRITE_DB_CONFIG()))

  for (const integrationId of args.integrationIds) {
    let line: Record<string, unknown>
    try {
      line = await onboardIntegration(qx, integrationId, args.dryRun)
    } catch (err) {
      line = { integrationId, outcome: 'failed', error: (err as Error).message }
    }
    if (line.outcome === 'refused' || line.outcome === 'failed') {
      process.exitCode = 1
    }
    process.stdout.write(`${JSON.stringify(line)}\n`)
  }
}

main()
  .then(() => process.exit(process.exitCode ?? 0))
  .catch((err) => {
    log.error({ err }, 'gerrit onboarding failed')
    process.exit(1)
  })
