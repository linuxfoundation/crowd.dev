import { beforeEach, describe, expect, it, vi } from 'vitest'

import { BadRequestError, NotFoundError } from '@crowd/common'

const findOrganizationProjectMatches = vi.hoisted(() => vi.fn())
const rejectOrganizationProjectMatch = vi.hoisted(() => vi.fn())
const validateHas = vi.hoisted(() => vi.fn())
const qx = vi.hoisted(() => ({}))

vi.mock('../../services/user/permissionChecker', () => ({
  default: class {
    validateHas = validateHas
  },
}))

vi.mock('@/database/repositories/sequelizeRepository', () => ({
  default: { getQueryExecutor: vi.fn(() => qx) },
}))

vi.mock('@crowd/data-access-layer/src/organizations', () => ({
  findOrganizationProjectMatches,
  rejectOrganizationProjectMatch,
}))

import Permissions from '../../security/permissions'
import organizationProjectMatchesList from './organizationProjectMatchesList'
import organizationProjectMatchReject from './organizationProjectMatchReject'

const MATCH_ID = '6f1c2a5e-8f4b-4d3a-9b2c-1a2b3c4d5e6f'
const REVIEWER_ID = '0c9d8e7f-6a5b-4c3d-8e2f-9a8b7c6d5e4f'

async function call(
  handler: (req: unknown, res: unknown) => Promise<void>,
  req: Record<string, unknown>,
) {
  const success = vi.fn()
  const res = {}
  await handler({ responseHandler: { success }, query: {}, params: {}, ...req }, res)
  return success
}

beforeEach(() => {
  vi.clearAllMocks()
})

describe('GET /organization/project-matches', () => {
  it('lists the first twenty pending matches by default', async () => {
    const page = { rows: [], count: 0, limit: 20, offset: 0, hasMore: false }
    findOrganizationProjectMatches.mockResolvedValue(page)

    const success = await call(organizationProjectMatchesList, {})

    expect(validateHas).toHaveBeenCalledWith(Permissions.values.organizationRead)
    expect(findOrganizationProjectMatches).toHaveBeenCalledWith(qx, { limit: 20, offset: 0 })
    expect(success.mock.calls[0][2]).toBe(page)
  })

  it('reads the page from the query string', async () => {
    await call(organizationProjectMatchesList, { query: { limit: '50', offset: '100' } })

    expect(findOrganizationProjectMatches).toHaveBeenCalledWith(qx, { limit: 50, offset: 100 })
  })

  it.each([
    ['a limit above one hundred', { limit: '101' }],
    ['a limit of zero', { limit: '0' }],
    ['a negative offset', { offset: '-1' }],
    ['a limit that is not a number', { limit: 'all' }],
  ])('refuses %s', async (_name, query) => {
    await expect(call(organizationProjectMatchesList, { query })).rejects.toThrow(BadRequestError)
    expect(findOrganizationProjectMatches).not.toHaveBeenCalled()
  })
})

describe('POST /organization/project-matches/:matchId/reject', () => {
  it('rejects the match on behalf of the current user', async () => {
    rejectOrganizationProjectMatch.mockResolvedValue(true)

    const success = await call(organizationProjectMatchReject, {
      params: { matchId: MATCH_ID },
      currentUser: { id: REVIEWER_ID },
    })

    expect(validateHas).toHaveBeenCalledWith(Permissions.values.organizationEdit)
    expect(rejectOrganizationProjectMatch).toHaveBeenCalledWith(qx, MATCH_ID, REVIEWER_ID)
    expect(success.mock.calls[0][2]).toBe(true)
  })

  it('answers not found when the match is not pending', async () => {
    rejectOrganizationProjectMatch.mockResolvedValue(false)

    await expect(
      call(organizationProjectMatchReject, {
        params: { matchId: MATCH_ID },
        currentUser: { id: REVIEWER_ID },
      }),
    ).rejects.toThrow(NotFoundError)
  })

  it('refuses an id that is not a uuid', async () => {
    await expect(
      call(organizationProjectMatchReject, { params: { matchId: 'not-a-uuid' } }),
    ).rejects.toThrow(BadRequestError)
    expect(rejectOrganizationProjectMatch).not.toHaveBeenCalled()
  })
})
