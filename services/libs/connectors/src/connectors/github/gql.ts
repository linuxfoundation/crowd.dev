import { timeout } from '@crowd/common'
import type { Logger } from '@crowd/logging'

import { summarizeBody } from '../../http/client'
import type { ConnectorHttp } from '../../http/client'
import {
  ProviderContractError,
  RepositoryNotFoundError,
  RepositoryRenamedError,
} from '../../http/errors'
import { hasResolvedRootField } from './interpret'

interface GraphqlEnvelope<T> {
  data?: T
  errors?: { type?: string; message?: string }[]
}

export class GithubResourceLimitError extends ProviderContractError {
  constructor() {
    super('github graphql resource limits exceeded')
    this.name = 'GithubResourceLimitError'
  }
}

export interface GithubGraphqlOptions {
  rejectResourceLimits?: boolean
}

const NO_DATA_MAX_ATTEMPTS = 5
const NO_DATA_BACKOFF_MS = 2000

function renamedRepositoryUrl(variables: Record<string, unknown>, data: unknown): string | null {
  const { owner, repo } = variables
  const url = (data as { repository?: { url?: unknown } | null }).repository?.url
  if (typeof owner !== 'string' || typeof repo !== 'string' || typeof url !== 'string') {
    return null
  }
  const queried = `https://github.com/${owner}/${repo}`.toLowerCase()
  return url.toLowerCase() === queried ? null : url
}

function isRepositoryNotFound({ data, errors }: GraphqlEnvelope<unknown>): boolean {
  const repository = (data as { repository?: unknown } | null | undefined)?.repository
  return repository === null && (errors?.some((e) => e.type === 'NOT_FOUND') ?? false)
}

export async function githubGraphql<T>(
  http: ConnectorHttp,
  query: string,
  variables: Record<string, unknown>,
  log: Logger,
  maxAttempts?: number,
  options?: GithubGraphqlOptions,
): Promise<T> {
  for (let attempt = 1; ; attempt++) {
    const body = await http.request<GraphqlEnvelope<T>>(
      {
        method: 'post',
        url: 'https://api.github.com/graphql',
        data: { query, variables },
      },
      log,
      maxAttempts,
    )
    const isForbidden = body.errors?.some((e) => e.type?.includes('FORBIDDEN')) ?? false
    if (body.errors?.length) {
      const details = body.errors.map((e) => `${e.type ?? 'ERROR'}: ${e.message ?? ''}`).join('; ')
      if (isForbidden) {
        log.warn({ errors: body.errors }, `github graphql errors: ${details}`)
      } else {
        log.error({ errors: body.errors }, `github graphql errors: ${details}`)
      }
    }
    const context = {
      request: {
        method: 'POST',
        url: 'https://api.github.com/graphql',
        body: summarizeBody(variables),
      },
      response: { status: 200, body: summarizeBody(body.errors) },
    }
    // GitHub nulls arbitrary fields of the page it could not finish, so the data is unusable
    // https://docs.github.com/en/graphql/overview/rate-limits-and-query-limits-for-the-graphql-api
    if (
      options?.rejectResourceLimits &&
      body.errors?.some((e) => e.type === 'RESOURCE_LIMITS_EXCEEDED')
    ) {
      throw new GithubResourceLimitError().withContext(context)
    }
    if (body.data && (!body.errors?.length || hasResolvedRootField(body.data))) {
      const renamedTo = renamedRepositoryUrl(variables, body.data)
      if (renamedTo) {
        throw new RepositoryRenamedError(renamedTo)
      }
      return body.data
    }
    if (!isForbidden && attempt >= NO_DATA_MAX_ATTEMPTS && isRepositoryNotFound(body)) {
      throw new RepositoryNotFoundError('github repository not found').withContext(context)
    }
    if (isForbidden || attempt >= NO_DATA_MAX_ATTEMPTS) {
      throw new ProviderContractError('github graphql response has no data').withContext(context)
    }
    log.warn({ attempt }, 'github graphql empty data response, retrying')
    await timeout(NO_DATA_BACKOFF_MS)
  }
}
