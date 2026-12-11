import { beforeEach, describe, expect, it, vi } from 'vitest'

import githubConnect from './githubConnect'

const mocks = vi.hoisted(() => ({
  validateHas: vi.fn(),
  githubConnect: vi.fn(),
}))

vi.mock('../../../services/user/permissionChecker', () => ({
  default: class {
    validateHas = mocks.validateHas
  },
}))

vi.mock('../../../services/integrationService', () => ({
  default: class {
    githubConnect = mocks.githubConnect
  },
}))

const SETTINGS = { orgs: [] }
const MAPPING = {
  'https://github.com/dummy-org/dummy-repo': '11111111-1111-4111-8111-111111111111',
}

describe('githubConnect handler', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it.each([
    [true, true],
    [undefined, false],
    ['true', false],
  ])(
    'with skipInsightsEnrichment %j skips the first-connect enrichment: %j',
    async (sent, skips) => {
      const req = {
        body: { settings: SETTINGS, mapping: MAPPING, skipInsightsEnrichment: sent },
        responseHandler: { success: vi.fn() },
      }

      await githubConnect(req, {})

      expect(mocks.githubConnect).toHaveBeenCalledWith(SETTINGS, MAPPING, undefined, skips)
    },
  )
})
