import { afterEach, describe, expect, it, vi } from 'vitest'

import { setupGitlabWebhooks } from '@/serverless/integrations/usecases/gitlab/setupWebhooks'
import { connectNangoIntegration } from '@crowd/nango'

import IntegrationRepository from '../database/repositories/integrationRepository'
import SequelizeRepository from '../database/repositories/sequelizeRepository'
import IntegrationService from './integrationService'

vi.mock('@/conf', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('../conf/index', () => new Proxy({}, { get: () => ({}), has: () => true }))
vi.mock('@/serverless/integrations/usecases/gitlab/setupWebhooks', () => ({
  setupGitlabWebhooks: vi.fn().mockResolvedValue([{ success: false }]),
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

function projectAdminServiceForSegmentA() {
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

  it('maps repositories when the integration and the mapping are inside the admin segments', async () => {
    const { service } = projectAdminServiceForSegmentA()

    await expect(
      service.mapGitlabRepos('integration-a', { [repoUrl]: 'segment-a' }, [1]),
    ).rejects.toThrow('Failed to setup webhooks')

    expect(setupGitlabWebhooks).toHaveBeenCalledOnce()
  })
})
