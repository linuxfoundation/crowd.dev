import type { Logger } from '@crowd/logging'

import { createHttpClient } from '../../http/client'
import type { ConnectorHttp, IPooledToken } from '../../http/client'
import { ProviderContractError, RateLimitError } from '../../http/errors'

const GERRIT_ANONYMOUS_TOKEN: IPooledToken = { id: 'gerrit-anonymous', value: '' }
const XSSI_PREFIX = ")]}'"

export type GerritParams = Record<string, string | number | string[]>

export function createGerritHttp(log: Logger): ConnectorHttp {
  let parkedUntil: Date | null = null
  return createHttpClient({
    acquireToken: async () => {
      if (parkedUntil && parkedUntil.getTime() > Date.now()) {
        throw new RateLimitError('gerrit rate limited anonymous requests', {
          resumeAt: parkedUntil,
        })
      }
      return GERRIT_ANONYMOUS_TOKEN
    },
    parkToken: async (_tokenId, resumeAt) => {
      parkedUntil = resumeAt
    },
    invalidateToken: async () => undefined,
    applyToken: (config) => config,
    log,
  })
}

export async function gerritGet<T>(
  http: ConnectorHttp,
  host: string,
  path: string,
  params: GerritParams,
  log: Logger,
): Promise<T> {
  const body = await http.request<unknown>(
    {
      method: 'GET',
      url: `https://${host}${path}`,
      params,
      paramsSerializer: { indexes: null },
      responseType: 'text',
    },
    log,
  )
  return parseGerritBody<T>(body, path)
}

function parseGerritBody<T>(body: unknown, path: string): T {
  if (typeof body !== 'string') {
    throw new ProviderContractError(`gerrit ${path} did not answer with text`)
  }
  const json = body.startsWith(XSSI_PREFIX) ? body.slice(XSSI_PREFIX.length) : body
  try {
    return JSON.parse(json) as T
  } catch (cause) {
    throw new ProviderContractError(`gerrit ${path} did not answer with JSON`, { cause })
  }
}
