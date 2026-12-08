import { beforeEach, describe, expect, it, vi } from 'vitest'

import githubNangoConnect from './githubNangoConnect'

const mocks = vi.hoisted(() => ({
  validateHas: vi.fn(),
  githubNangoConnect: vi.fn(),
}))

vi.mock('../../../services/user/permissionChecker', () => ({
  default: class {
    validateHas = mocks.validateHas
  },
}))

vi.mock('../../../services/integrationService', () => ({
  default: class {
    githubNangoConnect = mocks.githubNangoConnect
  },
}))

const SETTINGS = { orgs: [] }
const MAPPING = {
  'https://github.com/dummy-org/dummy-repo': '11111111-1111-4111-8111-111111111111',
}

describe('githubNangoConnect handler', () => {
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

      await githubNangoConnect(req, {})

      expect(mocks.githubNangoConnect).toHaveBeenCalledWith(SETTINGS, MAPPING, undefined, skips)
    },
  )
})
