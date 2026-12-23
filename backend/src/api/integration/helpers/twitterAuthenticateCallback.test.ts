import { beforeEach, describe, expect, it, vi } from 'vitest'

import twitterAuthenticateCallback from './twitterAuthenticateCallback'

const mocks = vi.hoisted(() => ({
  cacheGet: vi.fn(),
  post: vi.fn(),
}))

vi.mock('axios', () => ({ default: { post: mocks.post } }))

vi.mock('@crowd/redis', () => ({
  RedisCache: class {
    get = mocks.cacheGet
    delete = vi.fn()
  },
}))

vi.mock('../../../conf', () => ({
  API_CONFIG: { frontendUrl: 'https://cdp.example.com' },
  TWITTER_CONFIG: {},
}))

vi.mock('../../../database/repositories/segmentRepository', () => ({
  default: class {
    findInIds = vi.fn()
  },
}))

vi.mock('../../../services/integrationService', () => ({ default: class {} }))

vi.mock('../../../services/user/permissionChecker', () => ({
  default: class {
    validateHas = vi.fn()
  },
}))

const ERROR_URL = 'https://cdp.example.com/integrations?twitter-error=true'

describe('twitterAuthenticateCallback handler', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it.each([
    ['is missing', null],
    ['has a different handle', JSON.stringify({ handle: 'other-handle' })],
  ])('redirects once to the error page when the stored state %s', async (_case, storedState) => {
    mocks.cacheGet.mockResolvedValue(storedState)
    const req = {
      currentUser: { id: '11111111-1111-4111-8111-111111111111' },
      query: { state: btoa(JSON.stringify({ handle: 'dummy-handle' })) },
    }
    const res = { redirect: vi.fn() }

    await expect(twitterAuthenticateCallback(req, res)).resolves.toBeUndefined()

    expect(res.redirect.mock.calls).toEqual([[ERROR_URL]])
    expect(mocks.post).not.toHaveBeenCalled()
  })
})
