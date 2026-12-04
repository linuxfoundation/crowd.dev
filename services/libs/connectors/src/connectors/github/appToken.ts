import axios from 'axios'
import * as jwt from 'jsonwebtoken'

import { summarizeBody } from '../../http/client'
import {
  ConnectorError,
  ProviderAuthError,
  ProviderContractError,
  ProviderUnavailableError,
} from '../../http/errors'
import type { TokenMinter, TokenPool } from '../../pool/tokenPool'
import { assertCredentialKind } from '../../types'
import type { Credential, PoolPreparation } from '../../types'

const GITHUB_API_VERSION = '2022-11-28'

export const GITHUB_REQUEST_TIMEOUT_MS = 30_000

function mintAppJwt(credential: Credential): string {
  assertCredentialKind(credential, 'github-app')
  const now = Math.floor(Date.now() / 1000)
  return jwt.sign(
    { iat: now - 60, exp: now + 600, iss: credential.data.appId },
    credential.data.privateKey,
    { algorithm: 'RS256' },
  )
}

function classifyAppApiError(err: unknown, operation: string): ConnectorError | null {
  if (!axios.isAxiosError(err)) {
    return null
  }
  const status = err.response?.status
  const body = err.response?.data as { message?: string } | undefined
  const detail = body?.message ?? err.message
  const options = { status, cause: err }
  const context = {
    request: {
      method: (err.config?.method ?? 'get').toUpperCase(),
      url: err.config?.url ?? '',
    },
    response:
      status === undefined ? undefined : { status, body: summarizeBody(err.response?.data) },
  }
  if (status === 401) {
    return new ProviderAuthError(
      `github app ${operation} unauthorized: ${detail}`,
      options,
    ).withContext(context)
  }
  if (status === undefined || status >= 500) {
    return new ProviderUnavailableError(
      `github app ${operation} failed: ${detail}`,
      options,
    ).withContext(context)
  }
  return new ProviderContractError(
    `github app ${operation} returned status ${status}: ${detail}`,
    options,
  ).withContext(context)
}

export async function mintInstallationToken(
  credential: Credential,
  installationId: string,
): Promise<{ token: string; expiresAt: string }> {
  try {
    // POC only: minting cannot go through ConnectorHttp — it feeds the pool the client draws from
    const response = await axios.post(
      `https://api.github.com/app/installations/${installationId}/access_tokens`,
      {},
      {
        headers: {
          Authorization: `Bearer ${mintAppJwt(credential)}`,
          Accept: 'application/vnd.github+json',
          'X-GitHub-Api-Version': GITHUB_API_VERSION,
        },
        timeout: GITHUB_REQUEST_TIMEOUT_MS,
      },
    )
    return { token: response.data.token, expiresAt: response.data.expires_at }
  } catch (err) {
    throw classifyAppApiError(err, 'installation token minting') ?? err
  }
}

const INSTALLATIONS_PER_PAGE = 100
const MAX_INSTALLATION_PAGES = 100

export interface InstallationSummary {
  id: string
  accountLogin: string | null
  accountType: string | null
  repositorySelection: string | null
  suspendedAt: string | null
}

interface InstallationPayload {
  id: number
  account: { login?: string; type?: string } | null
  repository_selection?: string
  suspended_at?: string | null
}

function toInstallationSummary(installation: InstallationPayload): InstallationSummary {
  return {
    id: String(installation.id),
    accountLogin: installation.account?.login ?? null,
    accountType: installation.account?.type ?? null,
    repositorySelection: installation.repository_selection ?? null,
    suspendedAt: installation.suspended_at ?? null,
  }
}

export async function listInstallations(credential: Credential): Promise<InstallationSummary[]> {
  const appJwt = mintAppJwt(credential)
  const summaries: InstallationSummary[] = []
  try {
    for (let page = 1; page <= MAX_INSTALLATION_PAGES; page++) {
      const response = await axios.get('https://api.github.com/app/installations', {
        headers: {
          Authorization: `Bearer ${appJwt}`,
          Accept: 'application/vnd.github+json',
          'X-GitHub-Api-Version': GITHUB_API_VERSION,
        },
        params: { per_page: INSTALLATIONS_PER_PAGE, page },
        timeout: GITHUB_REQUEST_TIMEOUT_MS,
      })
      const installations = response.data as InstallationPayload[]
      summaries.push(...installations.map(toInstallationSummary))
      if (installations.length < INSTALLATIONS_PER_PAGE) {
        return summaries
      }
    }
  } catch (err) {
    throw classifyAppApiError(err, 'installation listing') ?? err
  }
  // truncating would silently shrink the pool, so refuse instead
  throw new Error(
    `github app has more than ${MAX_INSTALLATION_PAGES * INSTALLATIONS_PER_PAGE} installations`,
  )
}

export async function listInstallationIds(credential: Credential): Promise<string[]> {
  const installations = await listInstallations(credential)
  return installations.map((installation) => installation.id)
}

// TODO(CM-1372): POC-only resolution; store the installation id per integration after the POC
export async function resolveInstallationId(credential: Credential): Promise<string> {
  const fromEnv = process.env.CROWD_GITHUB_INSTALLATION_ID
  if (fromEnv) {
    return fromEnv
  }

  const installationIds = await listInstallationIds(credential)
  if (installationIds.length === 0) {
    throw new Error('github app has no installations')
  }
  return installationIds[0]
}

const POOL_RESEED_INTERVAL_MS = 3_600_000

// GitHub exempts installations on user accounts from org IP allow lists:
// https://docs.github.com/en/enterprise-cloud@latest/organizations/keeping-your-organization-secure/managing-security-settings-for-your-organization/managing-allowed-ip-addresses-for-your-organization
export const GITHUB_USER_INSTALLATION_GROUP = 'user-installation'

function poolInstallationAllowlist(): Set<string> | null {
  const raw = process.env.CROWD_GITHUB_POOL_INSTALLATION_IDS
  if (!raw) {
    return null
  }
  const ids = raw
    .split(',')
    .map((id) => id.trim())
    .filter(Boolean)
  return ids.length > 0 ? new Set(ids) : null
}

export async function prepareGithubPool(
  credential: Credential,
  pool: TokenPool,
): Promise<PoolPreparation> {
  const preferredEntryId = process.env.CROWD_GITHUB_INSTALLATION_ID
  if (!(await pool.needsSeed(POOL_RESEED_INTERVAL_MS, GITHUB_USER_INSTALLATION_GROUP))) {
    return { preferredEntryId }
  }
  const allowlist = poolInstallationAllowlist()
  const installations = (await listInstallations(credential)).filter(
    (installation) => !allowlist || allowlist.has(installation.id),
  )
  const installationIds = installations.map((installation) => installation.id)
  if (installationIds.length === 0) {
    throw new Error(
      allowlist
        ? 'none of CROWD_GITHUB_POOL_INSTALLATION_IDS match an installation of this github app'
        : 'github app has no installations',
    )
  }
  await pool.seed(installationIds, {
    [GITHUB_USER_INSTALLATION_GROUP]: installations
      .filter((installation) => installation.accountType === 'User')
      .map((installation) => installation.id),
  })
  return { preferredEntryId: preferredEntryId ?? installationIds[0] }
}

export function createGithubTokenMinter(credential: Credential): TokenMinter {
  return (installationId) => mintInstallationToken(credential, installationId)
}
