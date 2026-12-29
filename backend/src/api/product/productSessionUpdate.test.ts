import { beforeEach, describe, expect, it, vi } from 'vitest'

import { BadRequestError } from '@crowd/common'

import productSessionUpdate from './productSessionUpdate'

const { updateSession } = vi.hoisted(() => ({ updateSession: vi.fn() }))

vi.mock('@/services/productAnalyticsService', () => ({
  default: class {
    updateSession = updateSession
  },
}))

const id = '11111111-1111-4111-8111-111111111111'
const currentUserId = '22222222-2222-4222-8222-222222222222'
const otherUserId = '33333333-3333-4333-8333-333333333333'
const endTime = '2026-01-02T03:04:05.678Z'

const buildRequest = (params: object, body: object) => ({
  currentUser: { id: currentUserId },
  params,
  body,
  responseHandler: { success: vi.fn() },
})

describe('productSessionUpdate', () => {
  beforeEach(() => {
    updateSession.mockReset()
  })

  it.each([
    ['session id', { id: 'not-a-uuid' }, { endTime }],
    ['end time', { id }, { endTime: 'not-a-date' }],
  ])('rejects an invalid %s before calling the service', async (_field, params, body) => {
    await expect(productSessionUpdate(buildRequest(params, body), {})).rejects.toThrow(
      BadRequestError,
    )

    expect(updateSession).not.toHaveBeenCalled()
  })

  it('uses the current user and ignores a userId in the body', async () => {
    await productSessionUpdate(buildRequest({ id }, { endTime, userId: otherUserId }), {})

    expect(updateSession).toHaveBeenCalledExactlyOnceWith(id, currentUserId, endTime)
  })
})
