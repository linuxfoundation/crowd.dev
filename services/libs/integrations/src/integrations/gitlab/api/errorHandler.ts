import { Logger } from '@crowd/logging'
import { RateLimitError } from '@crowd/types'

type HeaderSource = Record<string, string> | { get(name: string): string | null } | undefined

const getHeader = (headers: HeaderSource, name: string): string | undefined => {
  if (!headers) return undefined

  if (typeof (headers as { get?: unknown }).get === 'function') {
    return (headers as { get(name: string): string | null }).get(name) ?? undefined
  }

  const record = headers as Record<string, string>
  if (record[name]) return record[name]

  const lowerName = name.toLowerCase()
  if (record[lowerName]) return record[lowerName]

  const headerKey = Object.keys(record).find((key) => key.toLowerCase() === lowerName)
  return headerKey ? record[headerKey] : undefined
}

// @gitbeaker/rest puts the fetch Response and the body's message on error.cause:
// https://github.com/jdalrymple/gitbeaker/blob/main/packages/rest/src/Requester.ts
// eslint-disable-next-line @typescript-eslint/no-explicit-any
const getErrorResponse = (err: any) => err?.cause?.response ?? err?.response

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export const getGitlabErrorStatus = (err: any): number | undefined => getErrorResponse(err)?.status

// eslint-disable-next-line @typescript-eslint/no-explicit-any
const getErrorMessage = (err: any): string =>
  err?.cause?.description || getErrorResponse(err)?.data?.message || err?.message || ''

// gitbeaker retries 429s itself and then throws without the response.
// eslint-disable-next-line @typescript-eslint/no-explicit-any
const isRetriedOut429 = (err: any): boolean =>
  /Error 429|last status code: 429/.test(err?.message ?? '')

// GitLab throttles with a 429, or a 403 whose message mentions the rate limit:
// https://docs.gitlab.com/administration/settings/user_and_ip_rate_limits/
// eslint-disable-next-line @typescript-eslint/no-explicit-any
export const isGitlabRateLimitError = (err: any): boolean => {
  if (!err) return false
  if (isRetriedOut429(err)) return true

  const status = getGitlabErrorStatus(err)
  if (status === 429) return true
  return status === 403 && getErrorMessage(err).toLowerCase().includes('rate limit')
}

const getRateLimitResetSeconds = (headers: HeaderSource): number => {
  const retryAfter = getHeader(headers, 'retry-after')
  if (retryAfter) {
    return parseInt(retryAfter, 10)
  }

  const rateLimitReset = getHeader(headers, 'ratelimit-reset')
  if (rateLimitReset) {
    const now = Math.floor(Date.now() / 1000)
    return Math.max(parseInt(rateLimitReset, 10) - now, 0) + 5
  }

  return 60
}

// eslint-disable-next-line @typescript-eslint/no-explicit-any
export const handleGitlabError = (err: any, endpoint: string, logger: Logger) => {
  if (isRetriedOut429(err)) {
    return new RateLimitError(Math.floor(Math.random() * 540) + 60, endpoint, err)
  }

  if (isGitlabRateLimitError(err)) {
    const headers = getErrorResponse(err)?.headers
    const rateLimitResetSeconds = getRateLimitResetSeconds(headers)

    logger.warn(
      {
        rateLimitResetSeconds,
        endpoint,
        status: getErrorResponse(err)?.status,
        remainingRequests: getHeader(headers, 'ratelimit-remaining'),
        resetTime: getHeader(headers, 'ratelimit-reset'),
      },
      'GitLab API rate limit exceeded',
    )

    return new RateLimitError(rateLimitResetSeconds, endpoint, err)
  }

  logger.error(err, `Error while calling GitLab API endpoint: ${endpoint}`)
  return err
}

export const isApproachingRateLimit = (
  headers: Record<string, string> | undefined,
  threshold = 10,
): boolean => {
  if (!headers) return false

  const remaining = getHeader(headers, 'ratelimit-remaining')
  if (remaining) {
    const remainingCount = parseInt(remaining, 10)
    return remainingCount <= threshold
  }

  return false
}

export const getRateLimitInfo = (headers: Record<string, string> | undefined) => {
  if (!headers) return null

  const limit = getHeader(headers, 'ratelimit-limit')
  const remaining = getHeader(headers, 'ratelimit-remaining')
  const reset = getHeader(headers, 'ratelimit-reset')

  return {
    limit: limit ? parseInt(limit, 10) : null,
    remaining: remaining ? parseInt(remaining, 10) : null,
    reset: reset ? parseInt(reset, 10) : null,
    resetDate: reset ? new Date(parseInt(reset, 10) * 1000) : null,
  }
}
