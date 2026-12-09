import { beforeEach, describe, expect, it, vi } from 'vitest'

import { authMiddleware } from './authMiddleware'

const mocks = vi.hoisted(() => ({
  findByToken: vi.fn(),
}))

vi.mock('../services/auth/authService', () => ({
  default: { findByToken: mocks.findByToken },
}))

function requestTo(path: string) {
  return {
    path,
    headers: { authorization: 'Bearer token-signed-with-a-previous-secret' },
    log: { error: vi.fn() },
    responseHandler: { error: vi.fn() },
  }
}

describe('authMiddleware', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    mocks.findByToken.mockRejectedValue(new Error('invalid signature'))
  })

  it('lets the SSO callback through without reading the session token', async () => {
    const req = requestTo('/auth/sso/callback')
    const next = vi.fn()

    await authMiddleware(req, {}, next)

    expect(mocks.findByToken).not.toHaveBeenCalled()
    expect(req.responseHandler.error).not.toHaveBeenCalled()
    expect(next).toHaveBeenCalledOnce()
  })

  it('rejects an invalid session token on other routes', async () => {
    const req = requestTo('/auth/me')
    const next = vi.fn()

    await authMiddleware(req, {}, next)

    expect(next).not.toHaveBeenCalled()
    expect(req.responseHandler.error).toHaveBeenCalledOnce()
  })
})
