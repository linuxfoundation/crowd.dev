import { beforeEach, describe, expect, it, vi } from 'vitest'

import integrationFind from './integrationFind'
import integrationGlobal from './integrationGlobal'
import integrationList from './integrationList'
import integrationQuery from './integrationQuery'

const service = vi.hoisted(() => ({
  findById: vi.fn(),
  findAndCountAll: vi.fn(),
  query: vi.fn(),
  findGlobalIntegrations: vi.fn(),
}))

vi.mock('../../segment/track', () => ({ default: vi.fn() }))

vi.mock('../../services/integrationService', () => ({
  default: class {
    findById = service.findById

    findAndCountAll = service.findAndCountAll

    query = service.query

    findGlobalIntegrations = service.findGlobalIntegrations
  },
}))

const TENANT = { id: '22222222-2222-4222-8222-222222222222' }
const SETTINGS = { forumHostname: 'https://forum.example.com', apiKey: 'dummy-key' }
const PUBLIC_FIELDS = {
  id: '11111111-1111-4111-8111-111111111111',
  segmentId: '33333333-3333-4333-8333-333333333333',
}
const ROW = {
  ...PUBLIC_FIELDS,
  settings: SETTINGS,
  token: 'dummy-token',
  refreshToken: 'dummy-refresh-token',
}

const requestAs = (role: string) => ({
  params: { id: PUBLIC_FIELDS.id },
  query: {},
  body: {},
  language: 'en',
  currentTenant: TENANT,
  currentSegments: [{ id: PUBLIC_FIELDS.segmentId }],
  currentUser: {
    emailVerified: true,
    tenants: [
      { tenantId: TENANT.id, tenant: TENANT, status: 'active', roles: [role], adminSegments: [] },
    ],
  },
  responseHandler: { success: vi.fn() },
})

const asPage = (row: object) => ({ rows: [row], count: 1 })
const asRow = (row: object) => row

describe.each([
  ['find', integrationFind, service.findById, asRow],
  ['list', integrationList, service.findAndCountAll, asPage],
  ['query', integrationQuery, service.query, asPage],
  ['global', integrationGlobal, service.findGlobalIntegrations, asPage],
])('integration %s handler', (_name, handler, serviceMethod, asPayload) => {
  beforeEach(() => {
    serviceMethod.mockResolvedValue(asPayload(ROW))
  })

  it.each([
    ['admin', SETTINGS],
    ['readonly', { forumHostname: SETTINGS.forumHostname }],
  ])('responds to %s with settings %j', async (role, settings) => {
    const req = requestAs(role)
    const res = {}

    await handler(req, res)

    expect(req.responseHandler.success).toHaveBeenCalledWith(
      req,
      res,
      asPayload({ ...PUBLIC_FIELDS, settings }),
    )
  })
})
