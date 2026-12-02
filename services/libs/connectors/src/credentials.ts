import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import type { Credential } from './types'

// channelId picks the credential when one platform holds several provider accounts (an Octolens
// workspace per sync unit channel); every other platform ignores it.
export async function getCredential(
  qx: QueryExecutor,
  integrationId: string,
  channelId?: string,
): Promise<Credential> {
  const integration: { platform: string } | null = await qx.selectOneOrNone(
    `SELECT platform
     FROM integrations
     WHERE id = $(integrationId) AND "deletedAt" IS NULL`,
    { integrationId },
  )

  if (!integration) {
    throw new Error(`integration ${integrationId} not found`)
  }

  return getPlatformCredential(integration.platform, channelId)
}

export function getPlatformCredential(platform: string, channelId?: string): Credential {
  switch (platform) {
    case 'github':
    case 'github-nango':
      return githubAppCredential()
    case 'octolens':
      return octolensTokenCredential(channelId)
    case 'credly':
      return credlyOAuthClientCredential()
    case 'sessionize':
      return sessionizeOrganizerAccountCredential()
    default:
      throw new Error(`unsupported platform ${platform}`)
  }
}

// POC only: secrets come from env; secret-manager adoption (OCI Vault) swaps this
// body without touching callers — getCredential stays the single entry point
function githubAppCredential(): Credential {
  const appId = process.env.CROWD_GITHUB_APP_ID
  const rawPrivateKey = process.env.CROWD_GITHUB_PRIVATE_KEY

  if (!appId || !rawPrivateKey) {
    throw new Error('missing CROWD_GITHUB_APP_ID or CROWD_GITHUB_PRIVATE_KEY environment variables')
  }

  const privateKey = rawPrivateKey.startsWith('-----')
    ? rawPrivateKey
    : Buffer.from(rawPrivateKey, 'base64').toString('ascii')

  return {
    platform: 'github',
    kind: 'github-app',
    data: { appId, privateKey },
  }
}

const OCTOLENS_API_KEYS_ENV = 'CROWD_OCTOLENS_API_KEYS'
// A workspace name is its mention poll sync unit's channelId, so it must be a stable, plain id.
const OCTOLENS_WORKSPACE_NAME = /^[a-z0-9][a-z0-9-]{0,62}$/

// One API key per Octolens workspace, as an unquoted JSON object of workspace name to key, e.g.
// {"octolens-global":"...","cncf":"..."}. Errors never include a key, only names.
function octolensApiKeys(): Record<string, string> {
  const raw = process.env[OCTOLENS_API_KEYS_ENV]?.trim()
  if (!raw) {
    return {}
  }

  let parsed: unknown
  try {
    parsed = JSON.parse(raw)
  } catch {
    // kubectl create configmap --from-env-file keeps quotes around a value as part of it.
    const quoted = /^['"]/.test(raw) ? ': write the JSON unquoted' : ''
    throw new Error(
      `${OCTOLENS_API_KEYS_ENV} must be a JSON object of workspace name to API key${quoted}`,
    )
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new Error(`${OCTOLENS_API_KEYS_ENV} must be a JSON object of workspace name to API key`)
  }

  for (const [workspace, key] of Object.entries(parsed)) {
    if (!OCTOLENS_WORKSPACE_NAME.test(workspace)) {
      throw new Error(
        `${OCTOLENS_API_KEYS_ENV}: invalid workspace name "${workspace}" (lowercase letters, digits and dashes)`,
      )
    }
    if (typeof key !== 'string' || key.trim().length === 0) {
      throw new Error(`${OCTOLENS_API_KEYS_ENV}: workspace "${workspace}" has no API key`)
    }
  }
  return parsed as Record<string, string>
}

// Every configured Octolens workspace; adding one is adding its key, with no code change.
export function listOctolensWorkspaces(): string[] {
  return Object.keys(octolensApiKeys()).sort()
}

// Lets scheduled Octolens work skip environments that never got a key, instead of failing hourly.
export function isOctolensCredentialConfigured(): boolean {
  return listOctolensWorkspaces().length > 0
}

// An Octolens API key reads one workspace, so the key follows the sync unit's channel (the
// workspace), not the integration: one anchor integration polls every workspace.
function octolensTokenCredential(workspace: string | undefined): Credential {
  if (!workspace) {
    throw new Error('octolens credentials need the workspace (the sync unit channel)')
  }
  const token = octolensApiKeys()[workspace]
  if (!token) {
    throw new Error(`no ${OCTOLENS_API_KEYS_ENV} entry for octolens workspace "${workspace}"`)
  }

  return {
    platform: 'octolens',
    kind: 'octolens-token',
    data: { token },
  }
}

// One OAuth client for the whole Linux Foundation organization, not per-integration like GitHub.
function credlyOAuthClientCredential(): Credential {
  const clientId = process.env.CROWD_CREDLY_CLIENT_ID
  const clientSecret = process.env.CROWD_CREDLY_CLIENT_SECRET
  const organizationId = process.env.CROWD_CREDLY_ORGANIZATION_ID

  if (!clientId || !clientSecret || !organizationId) {
    throw new Error(
      'missing CROWD_CREDLY_CLIENT_ID, CROWD_CREDLY_CLIENT_SECRET or CROWD_CREDLY_ORGANIZATION_ID environment variables',
    )
  }

  return {
    platform: 'credly',
    kind: 'credly-oauth-client',
    data: { clientId, clientSecret, organizationId },
  }
}

export function isSessionizeCredentialConfigured(): boolean {
  return Boolean(process.env.CROWD_SESSIONIZE_USERNAME && process.env.CROWD_SESSIONIZE_PASSWORD)
}

function sessionizeOrganizerAccountCredential(): Credential {
  const username = process.env.CROWD_SESSIONIZE_USERNAME
  const password = process.env.CROWD_SESSIONIZE_PASSWORD

  if (!username || !password) {
    throw new Error(
      'missing CROWD_SESSIONIZE_USERNAME or CROWD_SESSIONIZE_PASSWORD environment variables',
    )
  }

  return {
    platform: 'sessionize',
    kind: 'sessionize-organizer-account',
    data: { username, password },
  }
}
