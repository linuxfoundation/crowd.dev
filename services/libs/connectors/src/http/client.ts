import axios, { AxiosHeaders, AxiosRequestConfig, AxiosResponse } from 'axios'

import { timeout } from '@crowd/common'
import type { Logger } from '@crowd/logging'

import {
  ConnectorError,
  ProviderUnavailableError,
  RateLimitError,
  errorFromHttpStatus,
} from './errors'

export interface IPooledToken {
  id: string
  value: string
}

export interface HttpResponse {
  status: number
  headers: Record<string, string>
  data: unknown
  url?: string
}

export type TokenApplier = (config: AxiosRequestConfig, token: IPooledToken) => AxiosRequestConfig

export type ResponseInterpreter = (response: HttpResponse) => ConnectorError | null

export interface HttpClientDeps {
  acquireToken: (group?: string) => Promise<IPooledToken>
  parkToken: (tokenId: string, resumeAt: Date) => Promise<void>
  invalidateToken: (tokenId: string) => Promise<void>
  log: Logger
  applyToken?: TokenApplier
  interpretResponse?: ResponseInterpreter
}

export interface ConnectorHttp {
  request<T>(config: AxiosRequestConfig, log?: Logger, maxAttempts?: number): Promise<T>
  requestCount(): number
  tokenGroupRefusal(): ConnectorError | null
}

type CountingHttpClientDeps = HttpClientDeps & {
  countRequest: () => void
  tokenGroup: () => string | undefined
  tokenGroupRefusal: () => ConnectorError | null
  useTokenGroup: (group: string, refusal: ConnectorError) => void
}

// 8 attempts keeps the worst case (8 x 60s timeouts + 91s backoff = 571s) inside
// the 600s the run reserves before the activity start-to-close timeout (runLimits.ts)
const MAX_ATTEMPTS = 8
const BACKOFF_BASE_MS = 1000
const BACKOFF_CAP_MS = 30_000
const RATE_LIMIT_FALLBACK_MS = 60_000
const DEFAULT_TIMEOUT_MS = 60_000

export function createHttpClient(deps: HttpClientDeps): ConnectorHttp {
  let requests = 0
  let tokenGroup: string | undefined
  let tokenGroupRefusal: ConnectorError | null = null
  const countingDeps: CountingHttpClientDeps = {
    ...deps,
    countRequest: () => {
      requests += 1
    },
    tokenGroup: () => tokenGroup,
    tokenGroupRefusal: () => tokenGroupRefusal,
    useTokenGroup: (group, refusal) => {
      tokenGroup = group
      tokenGroupRefusal = refusal
    },
  }
  return {
    request: <T>(config: AxiosRequestConfig, log?: Logger, maxAttempts?: number) =>
      requestWithRetry<T>(log ? { ...countingDeps, log } : countingDeps, config, maxAttempts),
    requestCount: () => requests,
    tokenGroupRefusal: () => tokenGroupRefusal,
  }
}

async function requestWithRetry<T>(
  deps: CountingHttpClientDeps,
  config: AxiosRequestConfig,
  maxAttempts: number = MAX_ATTEMPTS,
): Promise<T> {
  let lastError: ConnectorError = new ProviderUnavailableError()
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await attemptRequest<T>(deps, config)
    } catch (err) {
      if (!(err instanceof ConnectorError) || err.errorClass !== 'provider.unavailable') {
        throw err
      }
      lastError = err
      if (attempt < maxAttempts) {
        const delay = Math.min(BACKOFF_BASE_MS * 2 ** (attempt - 1), BACKOFF_CAP_MS)
        deps.log.warn({ attempt, delay, reason: err.message }, 'provider unavailable, backing off')
        await timeout(delay)
      }
    }
  }
  throw lastError
}

async function attemptRequest<T>(
  deps: CountingHttpClientDeps,
  config: AxiosRequestConfig,
  authRetried = false,
): Promise<T> {
  const attemptGroup = deps.tokenGroup()
  const token = await acquireToken(deps, attemptGroup)
  const response = await send<T>(deps, config, token)
  const headers = normalizeHeaders(response.headers)
  const error = classifyResponse(deps, {
    status: response.status,
    headers,
    data: response.data,
    url: config.url,
  })

  if (!error) {
    return response.data
  }

  error.withContext({
    request: requestContext(config),
    response: { status: response.status, body: summarizeBody(response.data) },
    tokenId: token.id,
  })

  if (error.errorClass === 'provider.rate_limit') {
    const resumeAt = error.options?.resumeAt ?? computeResumeAt(headers)
    // parking makes acquire() skip this entry, so rotation ends when the pool
    // itself reports exhaustion rather than after a fixed number of tries
    await deps.parkToken(token.id, resumeAt)
    // TODO(CM-1372): temporary — drop once the staging secondary-limit parks are explained
    deps.log.info(
      {
        event: 'pool_rate_limit_detail',
        tokenId: token.id,
        resumeAt,
        resumeSource: error.options?.resumeAt ? 'error' : 'headers',
        status: response.status,
        reason: error.message,
        resource: headers['x-ratelimit-resource'],
        limit: headers['x-ratelimit-limit'],
        remaining: headers['x-ratelimit-remaining'],
        used: headers['x-ratelimit-used'],
        reset: headers['x-ratelimit-reset'],
        retryAfter: headers['retry-after'],
        body: rateLimitBodySummary(response.data),
      },
      'token rate limited, retrying with fresh token',
    )
    return attemptRequest<T>(deps, config, authRetried)
  }

  if (error.errorClass === 'provider.auth') {
    await deps.invalidateToken(token.id)
    deps.log.warn(
      { tokenId: token.id, status: response.status },
      'token invalidated on auth failure',
    )
    if (!authRetried) {
      return attemptRequest<T>(deps, config, true)
    }
  }

  const retryTokenGroup = error.options?.retryTokenGroup
  if (retryTokenGroup && attemptGroup !== retryTokenGroup) {
    if (deps.tokenGroup() !== retryTokenGroup) {
      deps.useTokenGroup(retryTokenGroup, error)
      deps.log.warn(
        {
          event: 'pool_token_group_switched',
          tokenId: token.id,
          tokenGroup: retryTokenGroup,
          reason: error.message,
        },
        'request refused, using only this token group for the rest of the run',
      )
    }
    return attemptRequest<T>(deps, config, authRetried)
  }

  throw error
}

async function acquireToken(
  deps: CountingHttpClientDeps,
  group: string | undefined,
): Promise<IPooledToken> {
  try {
    return await deps.acquireToken(group)
  } catch (err) {
    throw (isRefusedWithoutRequest(err) && deps.tokenGroupRefusal()) || err
  }
}

function isRefusedWithoutRequest(err: unknown): boolean {
  return (
    err instanceof ConnectorError &&
    err.errorClass === 'provider.access_denied' &&
    err.options?.response === undefined
  )
}

const BODY_SUMMARY_MAX_LENGTH = 200

function rateLimitBodySummary(data: unknown): string | undefined {
  if (!data || typeof data !== 'object') {
    return undefined
  }
  const body = data as { message?: string; errors?: { type?: string; message?: string }[] }
  if (body.message) {
    return body.message.slice(0, BODY_SUMMARY_MAX_LENGTH)
  }
  const first = body.errors?.[0]
  if (!first) {
    return undefined
  }
  return `${first.type ?? 'ERROR'}: ${first.message ?? ''}`.slice(0, BODY_SUMMARY_MAX_LENGTH)
}

async function send<T>(
  deps: CountingHttpClientDeps,
  config: AxiosRequestConfig,
  token: IPooledToken,
): Promise<AxiosResponse<T>> {
  const applyToken = deps.applyToken ?? applyBearerToken
  const authenticatedConfig = {
    timeout: DEFAULT_TIMEOUT_MS,
    ...applyToken(config, token),
    validateStatus: () => true,
  }
  deps.countRequest()
  try {
    return await axios.request<T>(authenticatedConfig)
  } catch (err) {
    const cause = axios.isAxiosError(err) ? { code: err.code, message: err.message } : err
    throw new ProviderUnavailableError('no response from provider', { cause }).withContext({
      request: requestContext(config),
    })
  }
}

const CONTEXT_BODY_MAX_LENGTH = 500

function requestContext(config: AxiosRequestConfig): {
  method: string
  url: string
  body?: unknown
} {
  return {
    method: (config.method ?? 'get').toUpperCase(),
    url: config.url ?? '',
    body: summarizeBody(config.data),
  }
}

export function summarizeBody(data: unknown): string | undefined {
  if (data === undefined || data === null) {
    return undefined
  }
  let text: string | undefined
  try {
    text = typeof data === 'string' ? data : JSON.stringify(data)
  } catch {
    return '[unserializable body]'
  }
  if (text === undefined) {
    return '[unserializable body]'
  }
  return text.length > CONTEXT_BODY_MAX_LENGTH ? `${text.slice(0, CONTEXT_BODY_MAX_LENGTH)}…` : text
}

function applyBearerToken(config: AxiosRequestConfig, token: IPooledToken): AxiosRequestConfig {
  const headers = AxiosHeaders.from(config.headers)
  headers.set('Authorization', `Bearer ${token.value}`)
  return { ...config, headers }
}

function classifyResponse(deps: HttpClientDeps, response: HttpResponse): ConnectorError | null {
  const custom = deps.interpretResponse?.(response)
  if (custom) {
    return custom
  }
  const { status, headers } = response
  if (isRateLimited(status, headers)) {
    return new RateLimitError(`provider rate limited (status ${status})`, {
      status,
      resumeAt: computeResumeAt(headers),
    })
  }
  if (status >= 300) {
    return errorFromHttpStatus(status)
  }
  return null
}

function isRateLimited(status: number, headers: Record<string, string>): boolean {
  if (status === 429) {
    return true
  }
  return (
    status === 403 &&
    (headers['x-ratelimit-remaining'] === '0' || headers['retry-after'] !== undefined)
  )
}

function computeResumeAt(headers: Record<string, string>): Date {
  const retryAfter = headers['retry-after']
  const retryAfterSeconds = Number(retryAfter)
  if (Number.isFinite(retryAfterSeconds) && retryAfterSeconds > 0) {
    return new Date(Date.now() + retryAfterSeconds * 1000)
  }
  const retryAfterDateMs = Date.parse(retryAfter ?? '')
  if (Number.isFinite(retryAfterDateMs) && retryAfterDateMs > Date.now()) {
    return new Date(retryAfterDateMs)
  }
  // x-ratelimit-reset describes the primary bucket only. Honouring it on a
  // secondary/abuse block parks the token for the rest of the hour instead of
  // the minute or so the block actually lasts.
  if (headers['x-ratelimit-remaining'] === '0') {
    const resetEpochSeconds = Number(headers['x-ratelimit-reset'])
    if (Number.isFinite(resetEpochSeconds) && resetEpochSeconds * 1000 > Date.now()) {
      return new Date(resetEpochSeconds * 1000)
    }
  }
  return new Date(Date.now() + RATE_LIMIT_FALLBACK_MS)
}

function normalizeHeaders(raw: AxiosResponse['headers']): Record<string, string> {
  const headers: Record<string, string> = {}
  for (const [key, value] of Object.entries(raw)) {
    if (value !== undefined && value !== null) {
      headers[key.toLowerCase()] = Array.isArray(value) ? value.join(', ') : String(value)
    }
  }
  return headers
}
