import { describe, expect, it } from 'vitest'

import { isGitlabRateLimitError } from './errorHandler'

describe('isGitlabRateLimitError', () => {
  it('treats a 429 response as a rate limit', () => {
    expect(isGitlabRateLimitError({ message: '429', response: { status: 429 } })).toBe(true)
  })

  it('treats the header-less 429 message as a rate limit', () => {
    expect(
      isGitlabRateLimitError({
        message:
          'Could not successfully complete this request due to Error 429. Check the applicable rate limits for this endpoint.',
      }),
    ).toBe(true)
  })

  it('treats a 403 that mentions the rate limit as a rate limit', () => {
    expect(
      isGitlabRateLimitError({
        message: '403 Forbidden',
        response: { status: 403, data: { message: 'Rate limit exceeded' } },
      }),
    ).toBe(true)
  })

  it('does not treat a plain 403 or 404 as a rate limit', () => {
    expect(
      isGitlabRateLimitError({
        message: '403 Forbidden',
        response: { status: 403, data: { message: '403 Forbidden' } },
      }),
    ).toBe(false)
    expect(
      isGitlabRateLimitError({ message: '404 Project Not Found', response: { status: 404 } }),
    ).toBe(false)
  })
})
