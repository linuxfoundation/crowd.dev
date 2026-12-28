import jwt from 'jsonwebtoken'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { Error401 } from '@crowd/common'

const store = vi.hoisted(() => ({ jwtTokenInvalidBefore: null as Date | null }))

vi.mock('../../conf', () => ({
  API_CONFIG: { jwtSecret: 'test-secret', jwtExpiresIn: '1h' },
  SSO_CONFIG: {},
}))
vi.mock('../../database/repositories/sequelizeRepository', () => ({
  default: {
    createTransaction: vi.fn().mockResolvedValue({}),
    commitTransaction: vi.fn(),
    rollbackTransaction: vi.fn(),
  },
}))
vi.mock('../../database/repositories/tenantUserRepository', () => ({
  default: { replaceRoles: vi.fn() },
}))
vi.mock('@crowd/data-access-layer/src/users', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/data-access-layer/src/users')>()),
  findUserById: async () => ({ jwtTokenInvalidBefore: store.jwtTokenInvalidBefore }),
}))
vi.mock('../../database/sequelizeQueryExecutor', () => ({ optionsQx: vi.fn() }))
vi.mock('../../database/repositories/userRepository', () => ({
  default: {
    findByProviderId: vi.fn().mockResolvedValue(null),
    findByEmail: vi.fn(),
    findById: vi.fn(),
    update: vi.fn(async (_id, data) => {
      if (data.jwtTokenInvalidBefore) {
        store.jwtTokenInvalidBefore = data.jwtTokenInvalidBefore
      }
    }),
  },
}))
vi.mock('../../segment/identify', () => ({ default: vi.fn() }))
vi.mock('../../segment/track', () => ({ default: vi.fn() }))
vi.mock('../tenantService', () => ({ default: class {} }))

import UserRepository from '../../database/repositories/userRepository'
import AuthService from './authService'

const USER = {
  id: 'user-1',
  email: 'jane@example.com',
  provider: 'auth0',
  providerId: 'auth0|111',
  tenants: [{ dataValues: { id: 'tenant-user-1', tenantId: 'tenant-1' } }],
}

const signInWithNewIdentity = () =>
  AuthService.signinFromSSO(
    'auth0',
    'auth0|222',
    USER.email,
    true,
    'Jane',
    'Doe',
    'Jane Doe',
    undefined,
    undefined,
    ['viewer'],
  )

describe('AuthService sign-in identity change', () => {
  beforeEach(() => {
    store.jwtTokenInvalidBefore = null
    vi.mocked(UserRepository.findByEmail).mockResolvedValue(USER)
    vi.mocked(UserRepository.findById).mockResolvedValue({ id: USER.id })
    vi.useFakeTimers({ toFake: ['Date'] })
    vi.setSystemTime(new Date('2026-12-28T10:00:00.900Z'))
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('rejects tokens issued before the identity change and accepts the token of the new sign-in', async () => {
    const earlierToken = jwt.sign(
      { id: USER.id, iat: Math.floor(Date.now() / 1000) - 60 },
      'test-secret',
    )
    expect(await AuthService.findByToken(earlierToken, {})).toEqual({
      id: USER.id,
      emailVerified: true,
    })

    const newToken = await signInWithNewIdentity()

    await expect(AuthService.findByToken(earlierToken, {})).rejects.toBeInstanceOf(Error401)
    expect(await AuthService.findByToken(newToken, {})).toEqual({
      id: USER.id,
      emailVerified: true,
    })
  })
})
