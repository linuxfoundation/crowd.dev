import { beforeEach, describe, expect, it, vi } from 'vitest'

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
  default: { acceptInvitation: vi.fn(), replaceRoles: vi.fn() },
}))
vi.mock('../../database/repositories/userRepository', () => ({
  default: { findByProviderId: vi.fn() },
}))
vi.mock('../../segment/identify', () => ({ default: vi.fn() }))
vi.mock('../../segment/track', () => ({ default: vi.fn() }))
vi.mock('../tenantService', () => ({
  default: class {
    joinWithDefaultRolesOrAskApproval = vi.fn()
  },
}))

import TenantUserRepository from '../../database/repositories/tenantUserRepository'
import UserRepository from '../../database/repositories/userRepository'
import AuthService from './authService'

const EXISTING_USER = {
  id: 'user-1',
  email: 'jane@example.com',
  provider: 'auth0',
  providerId: 'auth0|111',
  tenants: [{ dataValues: { id: 'tenant-user-1', tenantId: 'tenant-1' } }],
}

describe('AuthService.signinFromSSO', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    vi.mocked(UserRepository.findByProviderId).mockResolvedValue(EXISTING_USER)
  })

  it('replaces the stored roles of an existing user with the claimed roles when an invitation token is passed', async () => {
    await AuthService.signinFromSSO(
      'auth0',
      EXISTING_USER.providerId,
      EXISTING_USER.email,
      true,
      'Jane',
      'Doe',
      'Jane Doe',
      'any-invitation-token',
      'tenant-1',
      ['viewer'],
    )

    expect(TenantUserRepository.acceptInvitation).not.toHaveBeenCalled()
    expect(TenantUserRepository.replaceRoles).toHaveBeenCalledExactlyOnceWith(
      'tenant-user-1',
      ['readonly'],
      expect.objectContaining({ currentTenant: { id: 'tenant-1' } }),
    )
  })
})
