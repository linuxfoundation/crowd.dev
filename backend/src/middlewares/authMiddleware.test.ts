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

  it.each(['/auth/sso/callback', '/auth/sso/callback/', '/Auth/SSO/Callback'])(
    'lets the SSO callback at %s through without reading the session token',
    async (path) => {
      const req = requestTo(path)
      const next = vi.fn()

      await authMiddleware(req, {}, next)

      expect(mocks.findByToken).not.toHaveBeenCalled()
      expect(req.responseHandler.error).not.toHaveBeenCalled()
      expect(next).toHaveBeenCalledOnce()
    },
  )

  it.each(['/auth/me', '/auth/sso/callback/extra', '/x/auth/sso/callback'])(
    'rejects an invalid session token on %s',
    async (path) => {
      const req = requestTo(path)
      const next = vi.fn()

      await authMiddleware(req, {}, next)

      expect(next).not.toHaveBeenCalled()
      expect(req.responseHandler.error).toHaveBeenCalledOnce()
    },
  )
})
