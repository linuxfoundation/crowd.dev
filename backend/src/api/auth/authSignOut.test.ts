import jwt from 'jsonwebtoken'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import { Error401, Error403 } from '@crowd/common'

import AuthService from '../../services/auth/authService'
import authSignOut from './authSignOut'

const USER_ID = '00000000-0000-0000-0000-000000000001'

const mocks = vi.hoisted(() => ({
  invalidBefore: null as Date | null,
  findById: vi.fn(),
}))

vi.mock('../../conf', () => ({ API_CONFIG: { jwtSecret: 'test-secret' }, SSO_CONFIG: {} }))
vi.mock('@crowd/data-access-layer/src/users', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/data-access-layer/src/users')>()),
  setUserJwtTokenInvalidBefore: async (_qx: unknown, _userId: string, invalidBefore: Date) => {
    mocks.invalidBefore = invalidBefore
  },
  findUserById: async () => ({ jwtTokenInvalidBefore: mocks.invalidBefore }),
}))
vi.mock('../../database/sequelizeQueryExecutor', () => ({
  optionsQx: vi.fn(),
  optionsPrimaryQx: vi.fn(),
}))
vi.mock('../../database/repositories/sequelizeRepository', () => ({ default: {} }))
vi.mock('../../database/repositories/tenantUserRepository', () => ({ default: {} }))
vi.mock('../../database/repositories/userRepository', () => ({
  default: { findById: mocks.findById },
}))
vi.mock('../../segment/identify', () => ({ default: vi.fn() }))
vi.mock('../../segment/track', () => ({ default: vi.fn() }))
vi.mock('../../services/tenantService', () => ({ default: vi.fn() }))

const signTokenAt = (issuedAtSeconds: number) =>
  jwt.sign({ id: USER_ID, iat: issuedAtSeconds }, 'test-secret')

describe('sign-out', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    mocks.invalidBefore = null
    mocks.findById.mockResolvedValue({ id: USER_ID })
  })

  afterEach(() => {
    vi.useRealTimers()
  })

  it('rejects tokens issued up to the sign-out and accepts one issued in the next second', async () => {
    vi.setSystemTime(new Date('2026-01-15T10:00:00.000Z'))
    const tokenBeforeSignOut = signTokenAt(Date.now() / 1000)
    const response = { success: vi.fn() }

    await authSignOut({ currentUser: { id: USER_ID }, responseHandler: response }, {})

    const signOutSecond = Date.parse('2026-01-15T10:00:00Z') / 1000
    await expect(AuthService.findByToken(tokenBeforeSignOut, {})).rejects.toBeInstanceOf(Error401)
    await expect(
      AuthService.findByToken(signTokenAt(signOutSecond - 3600), {}),
    ).rejects.toBeInstanceOf(Error401)
    await expect(AuthService.findByToken(signTokenAt(signOutSecond + 1), {})).resolves.toEqual({
      id: USER_ID,
      emailVerified: true,
    })
  })

  it.each([undefined, {}])(
    'rejects a sign-out without a signed-in user (%o)',
    async (currentUser) => {
      await expect(
        authSignOut({ currentUser, responseHandler: { success: vi.fn() } }, {}),
      ).rejects.toBeInstanceOf(Error403)
      expect(mocks.invalidBefore).toBeNull()
    },
  )
})
