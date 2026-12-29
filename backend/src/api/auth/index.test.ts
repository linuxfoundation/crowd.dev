import express from 'express'
import { describe, expect, it, vi } from 'vitest'

import mountAuthRoutes from './index'

vi.mock('./authMe', () => ({ default: vi.fn() }))
vi.mock('./authSignOut', () => ({ default: vi.fn() }))
vi.mock('./authUpdateProfile', () => ({ default: vi.fn() }))
vi.mock('./ssoCallback', () => ({ default: vi.fn() }))

function mountedRoutes(): string[] {
  const router = express.Router()
  mountAuthRoutes(router)

  return router.stack
    .filter((layer) => layer.route)
    .flatMap((layer) =>
      Object.keys(layer.route.methods).map(
        (method) => `${method.toUpperCase()} ${layer.route.path}`,
      ),
    )
    .sort()
}

describe('auth routes', () => {
  it('mounts only the profile, current user, SSO callback and sign-out endpoints', () => {
    expect(mountedRoutes()).toEqual([
      'GET /auth/me',
      'POST /auth/sign-out',
      'POST /auth/sso/callback',
      'PUT /auth/profile',
    ])
  })
})
