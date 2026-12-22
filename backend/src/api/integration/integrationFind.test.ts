import { expect, it, vi } from 'vitest'

import integrationFind from './integrationFind'

const mocks = vi.hoisted(() => ({
  validateHas: vi.fn(),
  findById: vi.fn(),
}))

vi.mock('../../services/user/permissionChecker', () => ({
  default: class {
    validateHas = mocks.validateHas
  },
}))

vi.mock('../../services/integrationService', () => ({
  default: class {
    findById = mocks.findById
  },
}))

const INTEGRATION_ID = '11111111-1111-4111-8111-111111111111'
const PUBLIC_FIELDS = { id: INTEGRATION_ID, settings: { channels: ['general'] } }

it('responds with the integration without its token fields', async () => {
  mocks.findById.mockResolvedValue({
    ...PUBLIC_FIELDS,
    token: 'dummy-token',
    refreshToken: 'dummy-refresh-token',
  })
  const req = { params: { id: INTEGRATION_ID }, responseHandler: { success: vi.fn() } }
  const res = {}

  await integrationFind(req, res)

  expect(mocks.findById).toHaveBeenCalledWith(INTEGRATION_ID)
  expect(req.responseHandler.success).toHaveBeenCalledWith(req, res, PUBLIC_FIELDS)
})
