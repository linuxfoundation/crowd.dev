import { beforeEach, describe, expect, it, vi } from 'vitest'

import {
  connectGithubNangoIntegration,
  disconnectLegacyGithubIntegration,
  prepareLegacyGithubMigration,
} from './legacyGithubMigrationActivities'

const mocks = vi.hoisted(() => {
  class BackendRequestError extends Error {
    constructor(
      message: string,
      readonly status: number,
    ) {
      super(message)
    }
  }
  return {
    BackendRequestError,
    fetchGithubLifecycleIntegration: vi.fn(),
    findSegmentIntegrationId: vi.fn(),
    findLegacyGithubMigrationBlockers: vi.fn(),
    listPausedLegacyGithubIntegrations: vi.fn(),
    readBackendApiConfig: vi.fn(),
    fetchGithubIntegration: vi.fn(),
    fetchGithubIntegrationMapping: vi.fn(),
    deleteIntegration: vi.fn(),
    postGithubNangoConnect: vi.fn(),
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn() },
  }
})

vi.mock('../main', () => ({ svc: { postgres: { writer: {} }, log: mocks.log } }))
vi.mock('../githubRenames', async () => {
  const urls = (orgs: Array<{ repos: Array<{ url: string }> }>) =>
    orgs.flatMap((org) => org.repos.map((repo) => repo.url.toLowerCase())).sort()
  return {
    hydratedReposMatch: (
      orgs: Array<{ repos: Array<{ url: string }> }>,
      mapping: Record<string, string>,
    ) =>
      JSON.stringify(urls(orgs)) ===
      JSON.stringify(
        Object.keys(mapping)
          .map((url) => url.toLowerCase())
          .sort(),
      ),
  }
})
vi.mock('@crowd/data-access-layer/src/queryExecutor', () => ({ dbStoreQx: vi.fn(() => ({})) }))
vi.mock('@crowd/data-access-layer/src/integrations', () => ({
  fetchGithubLifecycleIntegration: mocks.fetchGithubLifecycleIntegration,
  findSegmentIntegrationId: mocks.findSegmentIntegrationId,
  findLegacyGithubMigrationBlockers: mocks.findLegacyGithubMigrationBlockers,
  listPausedLegacyGithubIntegrations: mocks.listPausedLegacyGithubIntegrations,
}))
vi.mock('@crowd/project-onboarding', () => ({
  BackendRequestError: mocks.BackendRequestError,
  readBackendApiConfig: mocks.readBackendApiConfig,
  fetchGithubIntegration: mocks.fetchGithubIntegration,
  fetchGithubIntegrationMapping: mocks.fetchGithubIntegrationMapping,
  deleteIntegration: mocks.deleteIntegration,
  postGithubNangoConnect: mocks.postGithubNangoConnect,
  buildGithubIntegrationPayload: (params: Record<string, unknown>) => ({ built: params }),
}))

const CONFIG = { apiUrl: 'http://backend.test', apiToken: 'dummy-token' }
const SEGMENT = '11111111-1111-4111-8111-111111111111'
const LEGACY = {
  id: 'legacy-1',
  platform: 'github',
  segmentId: SEGMENT,
  settings: {},
  deletedAt: null,
}
const REPO_URL = 'https://github.com/dummy-org/dummy-repo'
const ORGS = [{ name: 'dummy-org', fullSync: true, repos: [{ name: 'dummy-repo', url: REPO_URL }] }]

describe('legacy github migration activities', () => {
  beforeEach(() => {
    vi.resetAllMocks()
    mocks.readBackendApiConfig.mockReturnValue(CONFIG)
    mocks.fetchGithubLifecycleIntegration.mockResolvedValue(LEGACY)
    mocks.findSegmentIntegrationId.mockResolvedValue(null)
    mocks.findLegacyGithubMigrationBlockers.mockResolvedValue({
      disabledRepos: 0,
      segmentsWithoutLfProject: 0,
    })
    mocks.fetchGithubIntegration.mockResolvedValue({ id: LEGACY.id, orgs: ORGS })
    mocks.fetchGithubIntegrationMapping.mockResolvedValue({ [REPO_URL]: SEGMENT })
  })

  describe('prepareLegacyGithubMigration', () => {
    it('returns the connect payload for the legacy repos and their segments, without following the whole org', async () => {
      await expect(prepareLegacyGithubMigration({ integrationId: LEGACY.id })).resolves.toEqual({
        status: 'ready',
        segmentId: SEGMENT,
        payload: {
          built: {
            orgs: [{ ...ORGS[0], fullSync: false }],
            segmentId: SEGMENT,
            existingMapping: { [REPO_URL]: SEGMENT },
          },
          skipInsightsEnrichment: true,
        },
      })
    })

    it.each([
      [
        'not_a_live_legacy_integration',
        () => mocks.fetchGithubLifecycleIntegration.mockResolvedValue(null),
      ],
      [
        'not_a_live_legacy_integration',
        () =>
          mocks.fetchGithubLifecycleIntegration.mockResolvedValue({
            ...LEGACY,
            platform: 'github-nango',
          }),
      ],
      [
        'not_a_live_legacy_integration',
        () =>
          mocks.fetchGithubLifecycleIntegration.mockResolvedValue({
            ...LEGACY,
            deletedAt: '2026-01-01T00:00:00Z',
          }),
      ],
      [
        'github_nango_already_connected',
        () => mocks.findSegmentIntegrationId.mockResolvedValue('nango-1'),
      ],
      ['no_repos', () => mocks.fetchGithubIntegrationMapping.mockResolvedValue({})],
      [
        'repos_do_not_match_mapping',
        () =>
          mocks.fetchGithubIntegrationMapping.mockResolvedValue({
            'https://github.com/dummy-org/other-repo': SEGMENT,
          }),
      ],
      [
        'maps_repos_to_another_segment',
        () =>
          mocks.fetchGithubIntegrationMapping.mockResolvedValue({
            [REPO_URL]: '22222222-2222-4222-8222-222222222222',
          }),
      ],
      [
        'has_repos_disabled_on_insights',
        () =>
          mocks.findLegacyGithubMigrationBlockers.mockResolvedValue({
            disabledRepos: 1,
            segmentsWithoutLfProject: 0,
          }),
      ],
      [
        'segment_without_lf_insights_project',
        () =>
          mocks.findLegacyGithubMigrationBlockers.mockResolvedValue({
            disabledRepos: 0,
            segmentsWithoutLfProject: 1,
          }),
      ],
    ])('skips with %s', async (reason, arrange) => {
      arrange()

      await expect(prepareLegacyGithubMigration({ integrationId: LEGACY.id })).resolves.toEqual({
        status: 'skipped',
        reason,
      })
    })

    it('fails without retry when the backend API is not configured', async () => {
      mocks.readBackendApiConfig.mockReturnValue(null)

      await expect(
        prepareLegacyGithubMigration({ integrationId: LEGACY.id }),
      ).rejects.toMatchObject({ nonRetryable: true })
    })
  })

  describe('disconnectLegacyGithubIntegration', () => {
    const input = { integrationId: LEGACY.id, segmentId: SEGMENT }

    it('deletes a live integration and does nothing when it is already deleted', async () => {
      await disconnectLegacyGithubIntegration(input)
      expect(mocks.deleteIntegration).toHaveBeenCalledWith(LEGACY.id, SEGMENT, CONFIG, 600_000)

      mocks.deleteIntegration.mockClear()
      mocks.fetchGithubLifecycleIntegration.mockResolvedValue({
        ...LEGACY,
        deletedAt: '2026-01-01T00:00:00Z',
      })
      await disconnectLegacyGithubIntegration(input)
      expect(mocks.deleteIntegration).not.toHaveBeenCalled()
    })

    it('succeeds when the delete answers 404 because an earlier attempt already deleted it', async () => {
      mocks.fetchGithubLifecycleIntegration
        .mockResolvedValueOnce(LEGACY)
        .mockResolvedValueOnce({ ...LEGACY, deletedAt: '2026-01-01T00:00:00Z' })
      mocks.deleteIntegration.mockRejectedValueOnce(new mocks.BackendRequestError('gone', 404))

      await expect(disconnectLegacyGithubIntegration(input)).resolves.toBeUndefined()
    })

    it('retries a backend failure, a rate limit or a 404 for a live integration, but not a refusal', async () => {
      for (const status of [503, 429]) {
        mocks.deleteIntegration.mockRejectedValueOnce(
          new mocks.BackendRequestError('later', status),
        )
        await expect(disconnectLegacyGithubIntegration(input)).rejects.not.toMatchObject({
          nonRetryable: true,
        })
      }

      mocks.deleteIntegration.mockRejectedValueOnce(new mocks.BackendRequestError('gone', 404))
      await expect(disconnectLegacyGithubIntegration(input)).rejects.not.toMatchObject({
        nonRetryable: true,
      })

      mocks.deleteIntegration.mockRejectedValueOnce(new mocks.BackendRequestError('refused', 400))
      await expect(disconnectLegacyGithubIntegration(input)).rejects.toMatchObject({
        nonRetryable: true,
      })
    })
  })

  describe('connectGithubNangoIntegration', () => {
    const input = { legacyIntegrationId: LEGACY.id, segmentId: SEGMENT, payload: { mapping: {} } }

    it('posts the payload and returns the new integration id', async () => {
      mocks.findSegmentIntegrationId.mockResolvedValueOnce(null).mockResolvedValueOnce('nango-1')

      await expect(connectGithubNangoIntegration(input)).resolves.toBe('nango-1')

      expect(mocks.postGithubNangoConnect).toHaveBeenCalledWith(
        input.payload,
        CONFIG.apiUrl,
        CONFIG.apiToken,
        600_000,
      )
    })

    it('does not post again when an earlier attempt already connected the segment', async () => {
      mocks.findSegmentIntegrationId.mockResolvedValue('nango-1')

      await expect(connectGithubNangoIntegration(input)).resolves.toBe('nango-1')

      expect(mocks.postGithubNangoConnect).not.toHaveBeenCalled()
    })

    it('fails when the backend accepted the connect but no integration exists', async () => {
      await expect(connectGithubNangoIntegration(input)).rejects.toThrow(
        'No github-nango integration',
      )
    })
  })
})
