import { afterEach, describe, expect, it, vi } from 'vitest'

import { setupGitlabWebhooks } from '@/serverless/integrations/usecases/gitlab/setupWebhooks'
import { findRepositorySegmentIdsBySourceIntegrations } from '@crowd/data-access-layer/src/repositories'
import { connectNangoIntegration } from '@crowd/nango'

import IntegrationRepository from '../database/repositories/integrationRepository'
import SequelizeRepository from '../database/repositories/sequelizeRepository'
import IntegrationService from './integrationService'

vi.mock('@/conf', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('../conf/index', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('@/serverless/integrations/usecases/gitlab/setupWebhooks', () => ({
  setupGitlabWebhooks: vi.fn().mockResolvedValue([{ success: false }]),
}))
vi.mock('@crowd/data-access-layer/src/repositories', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  findRepositorySegmentIdsBySourceIntegrations: vi.fn(),
}))
vi.mock('@crowd/nango', async (importOriginal) => ({
  ...(await importOriginal<object>()),
  connectNangoIntegration: vi.fn().mockResolvedValue('connection-1'),
}))

const integrations = {
  'integration-a': { id: 'integration-a', segmentId: 'segment-a', settings: {} },
  'integration-b': { id: 'integration-b', segmentId: 'segment-b', settings: {} },
}

const repoUrl = 'https://example.com/group/repo'

function projectAdminServiceForSegmentA(repositorySegmentIds: string[] = []) {
  const options = {
    language: 'en',
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
    currentTenant: { id: 'tenant-1' },
    currentSegments: [{ id: 'segment-a' }],
    currentUser: {
      emailVerified: true,
      tenants: [
        {
          tenantId: 'tenant-1',
          tenant: { id: 'tenant-1' },
          status: 'active',
          roles: ['projectAdmin'],
          adminSegments: ['segment-a'],
        },
      ],
    },
  }
  const service = new IntegrationService(options as never)
  const findIntegration = async (id: string) => integrations[id]

  vi.mocked(findRepositorySegmentIdsBySourceIntegrations).mockResolvedValue(repositorySegmentIds)
  vi.spyOn(SequelizeRepository, 'getQueryExecutor').mockReturnValue({} as never)
  vi.spyOn(service, 'findById').mockImplementation(findIntegration)
  vi.spyOn(IntegrationRepository, 'findById').mockImplementation(findIntegration)
  vi.spyOn(IntegrationRepository, 'findByPlatform').mockRejectedValue(new Error('not found'))
  vi.spyOn(SequelizeRepository, 'createTransaction').mockResolvedValue({} as never)
  vi.spyOn(SequelizeRepository, 'rollbackTransaction').mockResolvedValue(undefined)

  return {
    service,
    destroy: vi.spyOn(IntegrationRepository, 'destroy').mockResolvedValue(undefined),
    gitConnectOrUpdate: vi.spyOn(service, 'gitConnectOrUpdate').mockResolvedValue({} as never),
  }
}

describe('IntegrationService segment check on update', () => {
  afterEach(() => {
    vi.restoreAllMocks()
    vi.clearAllMocks()
  })

  it.each<[string, (service: IntegrationService) => Promise<unknown>]>([
    [
      'updateJiraIntegration on an integration',
      (service) =>
        service.updateJiraIntegration({
          id: 'integration-b',
          url: 'https://jira.example.com',
          username: 'user',
          apiToken: 'token',
          projects: ['ABC'],
        } as never),
    ],
    [
      'updateConfluenceIntegration on an integration',
      (service) =>
        service.updateConfluenceIntegration({
          id: 'integration-b',
          settings: {
            url: 'https://example.atlassian.net',
            username: 'user',
            apiToken: 'token',
            orgAdminApiToken: 'token',
            orgAdminId: 'org-1',
            spaces: ['ABC'],
          },
        } as never),
    ],
    [
      'mapGitlabRepos on an integration',
      (service) => service.mapGitlabRepos('integration-b', { [repoUrl]: 'segment-a' }, [1]),
    ],
    [
      'mapGitlabRepos with a mapping',
      (service) => service.mapGitlabRepos('integration-a', { [repoUrl]: 'segment-b' }, [1]),
    ],
    [
      'mapGithubRepos on an integration',
      (service) =>
        service.mapGithubRepos('integration-b', { [repoUrl]: 'segment-a' }, false, new Map()),
    ],
    [
      'mapGithubRepos with a mapping',
      (service) =>
        service.mapGithubRepos('integration-a', { [repoUrl]: 'segment-b' }, false, new Map()),
    ],
  ])('responds 403 to %s outside the admin segments', async (_, update) => {
    const { service, destroy, gitConnectOrUpdate } = projectAdminServiceForSegmentA()

    await expect(update(service)).rejects.toMatchObject({ code: 403 })

    expect(connectNangoIntegration).not.toHaveBeenCalled()
    expect(setupGitlabWebhooks).not.toHaveBeenCalled()
    expect(gitConnectOrUpdate).not.toHaveBeenCalled()
    expect(destroy).not.toHaveBeenCalled()
  })

  describe.each([
    ['an empty mapping', {}],
    ['a mapping that moves the repository into the admin segments', { [repoUrl]: 'segment-a' }],
  ])('with a repository mapped outside the admin segments and %s', (_, mapping) => {
    it.each<[string, (service: IntegrationService) => Promise<unknown>]>([
      ['mapGitlabRepos', (service) => service.mapGitlabRepos('integration-a', mapping, [1])],
      [
        'mapGithubRepos',
        (service) => service.mapGithubRepos('integration-a', mapping, false, new Map()),
      ],
    ])('responds 403 to %s', async (__, update) => {
      const { service, gitConnectOrUpdate } = projectAdminServiceForSegmentA(['segment-b'])
      const mapUnifiedRepositories = vi
        .spyOn(IntegrationService.prototype, 'mapUnifiedRepositories')
        .mockResolvedValue(undefined)

      await expect(update(service)).rejects.toMatchObject({ code: 403 })

      expect(findRepositorySegmentIdsBySourceIntegrations).toHaveBeenCalledWith(expect.anything(), [
        'integration-a',
      ])
      expect(setupGitlabWebhooks).not.toHaveBeenCalled()
      expect(gitConnectOrUpdate).not.toHaveBeenCalled()
      expect(mapUnifiedRepositories).not.toHaveBeenCalled()
    })
  })

  it('maps repositories when the integration and the mapping are inside the admin segments', async () => {
    const { service } = projectAdminServiceForSegmentA(['segment-a'])

    await expect(
      service.mapGitlabRepos('integration-a', { [repoUrl]: 'segment-a' }, [1]),
    ).rejects.toThrow('Failed to setup webhooks')

    expect(setupGitlabWebhooks).toHaveBeenCalledOnce()
  })
})
