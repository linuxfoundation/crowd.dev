import { afterEach, describe, expect, it, vi } from 'vitest'

import SequelizeRepository from '../database/repositories/sequelizeRepository'
import IntegrationService from './integrationService'

vi.mock('@/conf', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('../conf/index', () => new Proxy({}, { get: () => ({}), has: () => true }))

function serviceWithSpies() {
  const options = {
    language: 'en',
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
    currentSegments: [{ id: 'segment-1' }],
  }
  const service = new IntegrationService(options as never)
  const createOrUpdate = vi.spyOn(service, 'createOrUpdate').mockResolvedValue({} as never)
  const createTransaction = vi.spyOn(SequelizeRepository, 'createTransaction')

  return { service, createOrUpdate, createTransaction }
}

describe('IntegrationService.gitConnectOrUpdate', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it.each(['--option=value', 'git@github.com:linuxfoundation/crowd.dev', 'https:example.org/repo'])(
    'responds 400 without writing anything when a remote is %j',
    async (unsupported) => {
      const { service, createOrUpdate, createTransaction } = serviceWithSpies()

      await expect(
        service.gitConnectOrUpdate({
          remotes: [{ url: 'https://github.com/linuxfoundation/crowd.dev' }, { url: unsupported }],
        }),
      ).rejects.toMatchObject({ code: 400 })

      expect(createTransaction).not.toHaveBeenCalled()
      expect(createOrUpdate).not.toHaveBeenCalled()
    },
  )
})
