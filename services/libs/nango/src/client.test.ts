import { beforeAll, beforeEach, describe, expect, it, vi } from 'vitest'

import { connectNangoIntegration, createNangoConnection, initNangoCloudClient } from './client'
import { NangoIntegration } from './types'

const { log, auth, create } = vi.hoisted(() => ({
  log: { info: vi.fn(), debug: vi.fn(), warn: vi.fn(), error: vi.fn() },
  auth: vi.fn(),
  create: vi.fn(),
}))

vi.mock('@crowd/logging', () => ({ getServiceChildLogger: () => log }))

vi.mock('@nangohq/node', () => ({
  Nango: class {
    createConnectSession = async () => ({ data: { token: 'session-token', expires_at: '' } })
  },
}))

vi.mock('@nangohq/frontend', () => ({
  default: class {
    auth = auth
    create = create
  },
}))

const payload = {
  params: { subdomain: 'example-team' },
  credentials: { username: 'jane', password: 'marker-value' },
}

describe('nango connection logging', () => {
  beforeAll(async () => {
    vi.stubEnv('NANGO_CLOUD_SECRET_KEY', 'test-key')
    vi.stubEnv('NANGO_CLOUD_INTEGRATIONS', NangoIntegration.JIRA_CLOUD_BASIC)
    await initNangoCloudClient()
  })

  beforeEach(() => {
    vi.clearAllMocks()
    auth.mockResolvedValue({ connectionId: 'connection-1' })
    create.mockResolvedValue({ connectionId: 'connection-1' })
  })

  it.each([
    { name: 'connectNangoIntegration', connect: connectNangoIntegration, send: auth },
    { name: 'createNangoConnection', connect: createNangoConnection, send: create },
  ])('$name logs the connection params without the credentials', async ({ connect, send }) => {
    await connect(NangoIntegration.JIRA_CLOUD_BASIC, payload)

    expect(send).toHaveBeenCalledWith(NangoIntegration.JIRA_CLOUD_BASIC, payload)
    expect(log.info).toHaveBeenCalledWith(
      expect.objectContaining({ params: payload.params }),
      expect.any(String),
    )

    const logged = JSON.stringify(Object.values(log).flatMap((method) => method.mock.calls))
    expect(logged).not.toContain('marker-value')
  })
})
