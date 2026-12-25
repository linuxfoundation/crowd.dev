import { beforeEach, describe, expect, it, vi } from 'vitest'

import gitlabAuthenticate from './gitlabAuthenticate'

const mocks = vi.hoisted(() => ({
  validateHas: vi.fn(),
}))

vi.mock('../../../conf', () => ({
  GITLAB_CONFIG: {
    clientId: 'dummy-client-id',
    callbackUrl: 'https://cdp.example.com/gitlab-callback',
  },
}))

vi.mock('../../../services/user/permissionChecker', () => ({
  default: class {
    validateHas = mocks.validateHas
  },
}))

const SESSION_TOKEN = 'dummy-session-token'
const TENANT_ID = '11111111-1111-4111-8111-111111111111'

describe('gitlabAuthenticate handler', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('redirects to GitLab with a state that holds only the tenant and the handle', async () => {
    const req = { query: { crowdToken: SESSION_TOKEN }, params: { tenantId: TENANT_ID } }
    const redirect = vi.fn()

    await gitlabAuthenticate(req, { redirect } as never)

    const url = new URL(redirect.mock.calls[0][0])
    const state = Buffer.from(url.searchParams.get('state'), 'base64url').toString()

    expect(url.origin).toBe('https://gitlab.com')
    expect(state).not.toContain(SESSION_TOKEN)
    expect(JSON.parse(state)).toEqual({ tenantId: TENANT_ID, handle: expect.any(String) })
  })
})
