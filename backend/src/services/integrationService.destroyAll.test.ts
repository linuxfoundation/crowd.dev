import { afterEach, describe, expect, it, vi } from 'vitest'

import { softDeleteMailingListsByIntegrationId } from '@crowd/data-access-layer/src/mailinglist'
import {
  findRepositorySegmentIdsBySourceIntegrations,
  softDeleteRepositories,
} from '@crowd/data-access-layer/src/repositories'
import { PlatformType } from '@crowd/types'

import IntegrationRepository from '../database/repositories/integrationRepository'
import SequelizeRepository from '../database/repositories/sequelizeRepository'
import { CollectionService } from './collectionService'
import IntegrationService from './integrationService'

vi.mock('@/conf', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('../conf/index', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('@crowd/data-access-layer/src/mailinglist', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  softDeleteMailingListsByIntegrationId: vi.fn(),
}))
vi.mock('@crowd/data-access-layer/src/repositories', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  findRepositorySegmentIdsBySourceIntegrations: vi.fn(),
  softDeleteRepositories: vi.fn(),
}))

const integrations = {
  'integration-a': {
    id: 'integration-a',
    segmentId: 'segment-a',
    platform: PlatformType.MAILINGLIST,
    settings: {},
  },
  'integration-b': {
    id: 'integration-b',
    segmentId: 'segment-b',
    platform: PlatformType.MAILINGLIST,
    settings: {},
  },
}

function serviceFor(
  user: { roles: string[]; adminSegments: string[] },
  repositorySegmentIds: string[] = [],
) {
  const options = {
    language: 'en',
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
    currentTenant: { id: 'tenant-1' },
    currentSegments: [{ id: 'segment-a' }],
    currentUser: {
      emailVerified: true,
      tenants: [{ tenantId: 'tenant-1', tenant: { id: 'tenant-1' }, status: 'active', ...user }],
    },
  }
  const service = new IntegrationService(options as never)
  const findIntegration = async (id: string) => integrations[id]

  vi.mocked(findRepositorySegmentIdsBySourceIntegrations).mockResolvedValue(repositorySegmentIds)
  vi.spyOn(service, 'findById').mockImplementation(findIntegration)
  vi.spyOn(IntegrationRepository, 'findById').mockImplementation(findIntegration)
  vi.spyOn(SequelizeRepository, 'getQueryExecutor').mockReturnValue({} as never)
  vi.spyOn(SequelizeRepository, 'commitTransaction').mockResolvedValue(undefined)
  vi.spyOn(SequelizeRepository, 'rollbackTransaction').mockResolvedValue(undefined)
  vi.spyOn(CollectionService.prototype, 'findInsightsProjectsBySegmentId').mockResolvedValue([])
  vi.spyOn(CollectionService.prototype, 'findSegmentsWidgetsById').mockResolvedValue({
    widgets: [],
  } as never)

  return {
    service,
    createTransaction: vi
      .spyOn(SequelizeRepository, 'createTransaction')
      .mockResolvedValue({} as never),
    destroy: vi.spyOn(IntegrationRepository, 'destroy').mockResolvedValue(undefined),
  }
}

describe('IntegrationService.destroyAll', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    vi.clearAllMocks()
  })

  it.each<[string, string[], string[]]>([
    ['one integration', ['integration-a', 'integration-b'], []],
    ['a mapped repository', ['integration-a'], ['segment-a', 'segment-b']],
  ])(
    'responds 403 without deleting anything when %s is outside the admin segments',
    async (_, ids, repositorySegmentIds) => {
      const { service, createTransaction, destroy } = serviceFor(
        { roles: ['projectAdmin'], adminSegments: ['segment-a'] },
        repositorySegmentIds,
      )

      await expect(service.destroyAll(ids)).rejects.toMatchObject({
        code: 403,
      })

      expect(findRepositorySegmentIdsBySourceIntegrations).toHaveBeenCalledWith(
        expect.anything(),
        ids,
      )
      expect(createTransaction).not.toHaveBeenCalled()
      expect(destroy).not.toHaveBeenCalled()
      expect(softDeleteMailingListsByIntegrationId).not.toHaveBeenCalled()
      expect(softDeleteRepositories).not.toHaveBeenCalled()
    },
  )

  it('responds 404 without deleting anything when an integration lookup fails', async () => {
    const { service, createTransaction, destroy } = serviceFor({
      roles: ['admin'],
      adminSegments: [],
    })
    vi.spyOn(IntegrationRepository, 'findById').mockRejectedValue(new Error('lookup failed'))

    await expect(service.destroyAll(['not-an-id'])).rejects.toMatchObject({ code: 404 })

    expect(createTransaction).not.toHaveBeenCalled()
    expect(destroy).not.toHaveBeenCalled()
  })

  it.each([
    ['a global admin', { roles: ['admin'], adminSegments: [] }, 'integration-b'],
    [
      'a project admin of its segment',
      { roles: ['projectAdmin'], adminSegments: ['segment-a'] },
      'integration-a',
    ],
  ])('deletes the integration for %s', async (_, user, id) => {
    const { service, destroy } = serviceFor(user)

    await service.destroyAll([id])

    expect(destroy).toHaveBeenCalledWith(id, expect.anything())
  })
})
