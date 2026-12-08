import { describe, expect, it, vi } from 'vitest'

import { RateLimitError } from '@crowd/types'

import { handleGitlabError, isGitlabRateLimitError } from './errorHandler'

// Shaped like @gitbeaker/rest's GitbeakerRequestError: the fetch Response sits on error.cause.
function requestError(status: number, description: string, headers: Record<string, string> = {}) {
  const error = Object.assign(new Error(description), {
    cause: { description, response: new Response(null, { status, headers }) },
  })
  error.name = 'GitbeakerRequestError'
  return error
}

const logger = { warn: vi.fn(), error: vi.fn() } as never

describe('isGitlabRateLimitError', () => {
  it('treats a 429 response as a rate limit', () => {
    expect(isGitlabRateLimitError(requestError(429, 'Retry later'))).toBe(true)
  })

  it('treats a 429 that gitbeaker already retried as a rate limit', () => {
    expect(
      isGitlabRateLimitError(
        new Error(
          'Could not successfully complete this request after 10 retries, last status code: 429. Check the applicable rate limits for this endpoint.',
        ),
      ),
    ).toBe(true)
  })

  it('treats a 403 that mentions the rate limit as a rate limit', () => {
    expect(isGitlabRateLimitError(requestError(403, 'Rate limit exceeded'))).toBe(true)
  })

  it('does not treat a plain 403 or 404 as a rate limit', () => {
    expect(isGitlabRateLimitError(requestError(403, '403 Forbidden'))).toBe(false)
    expect(isGitlabRateLimitError(requestError(404, '404 Project Not Found'))).toBe(false)
  })

  it('still reads the legacy error.response shape', () => {
    expect(
      isGitlabRateLimitError({
        message: '403 Forbidden',
        response: { status: 403, data: { message: 'Rate limit exceeded' } },
      }),
    ).toBe(true)
  })
})

describe('handleGitlabError', () => {
  it('returns a RateLimitError that waits as long as Retry-After says', () => {
    const handled = handleGitlabError(
      requestError(429, 'Retry later', { 'Retry-After': '120' }),
      'getIssues:1',
      logger,
    )

    expect(handled).toBeInstanceOf(RateLimitError)
    expect((handled as RateLimitError).rateLimitResetSeconds).toBe(120)
  })

  it('returns other errors unchanged', () => {
    const error = requestError(500, 'Internal Server Error')

    expect(handleGitlabError(error, 'getIssues:1', logger)).toBe(error)
  })
})
