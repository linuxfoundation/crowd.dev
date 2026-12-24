import { afterEach, describe, expect, it, vi } from 'vitest'

import { captureApiChange } from '@crowd/audit-logs'

import IntegrationRepository from './integrationRepository'

vi.mock('@/conf', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('../../conf/index', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('@crowd/audit-logs', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/audit-logs')>()),
  captureApiChange: vi.fn(),
}))

describe('IntegrationRepository.create', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('stores tokens and settings on the integration but not in its audit log entry', async () => {
    const stored = {
      platform: 'discourse',
      status: 'done',
      token: 'dummy-token',
      refreshToken: 'dummy-refresh-token',
      settings: { apiKey: 'dummy-api-key', webhookSecret: 'dummy-webhook-secret' },
      integrationIdentifier: 'forum-1',
    }
    const create = vi.fn().mockResolvedValue({ id: 'integration-1' })
    vi.spyOn(IntegrationRepository, 'findById').mockResolvedValue({} as never)

    await IntegrationRepository.create(stored, {
      currentUser: { id: 'user-1' },
      currentSegments: [{ id: 'segment-1' }],
      database: { integration: { create } },
    } as never)

    expect(create).toHaveBeenCalledWith(expect.objectContaining(stored), expect.anything())

    const { auditLog } = await vi.mocked(captureApiChange).mock.calls[0][1]()
    expect(auditLog.newState).toMatchObject({
      platform: 'discourse',
      status: 'done',
      integrationIdentifier: 'forum-1',
    })
    for (const state of [auditLog.oldState, auditLog.newState, auditLog.diff]) {
      expect(state).not.toHaveProperty('token')
      expect(state).not.toHaveProperty('refreshToken')
      expect(state).not.toHaveProperty('settings')
    }
  })
})
