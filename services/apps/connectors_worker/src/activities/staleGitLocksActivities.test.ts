import { beforeEach, describe, expect, it, vi } from 'vitest'

import { sweepStaleGitLocks } from './staleGitLocksActivities'

const mocks = vi.hoisted(() => ({
  release: vi.fn(),
  listStale: vi.fn(),
  markStuck: vi.fn(),
  sendSlack: vi.fn(),
}))

vi.mock('../main', () => ({
  svc: { postgres: { writer: {} }, log: { info: vi.fn(), warn: vi.fn() } },
}))
vi.mock('@crowd/data-access-layer/src/queryExecutor', () => ({
  dbStoreQx: () => ({}),
}))
vi.mock('@crowd/data-access-layer/src/repositories/gitStaleLocks', () => ({
  MAX_STALE_GIT_LOCK_RELEASES: 5,
  STALE_GIT_LOCK_HOURS: 24,
  releaseStaleGitLocks: mocks.release,
  listRepeatedlyStaleGitRepos: mocks.listStale,
  markStaleGitReposStuck: mocks.markStuck,
}))
vi.mock('@crowd/slack', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/slack')>()),
  sendSlackNotificationAsync: mocks.sendSlack,
}))

const STUCK_URL = 'https://github.com/acme/stuck'
const STUCK_REPO = { id: 'repo-1', url: STUCK_URL }

describe('sweepStaleGitLocks', () => {
  beforeEach(() => {
    vi.resetAllMocks()
    mocks.release.mockResolvedValue(['https://github.com/acme/released'])
    mocks.listStale.mockResolvedValue([])
    mocks.sendSlack.mockResolvedValue(true)
  })

  it('stays quiet when locks were only released', async () => {
    await sweepStaleGitLocks()

    expect(mocks.release).toHaveBeenCalledOnce()
    expect(mocks.sendSlack).not.toHaveBeenCalled()
  })

  it('names each stuck repository in the alert', async () => {
    mocks.listStale.mockResolvedValue([STUCK_REPO])

    await sweepStaleGitLocks()

    expect(mocks.sendSlack).toHaveBeenCalledExactlyOnceWith(
      'CDP_INTEGRATIONS_ALERTS',
      'WARNING_PROPAGATOR',
      '1 git repository stuck',
      expect.stringContaining(STUCK_URL),
    )
    expect(mocks.sendSlack.mock.calls[0][3]).toContain("url = '&lt;url&gt;'")
    expect(mocks.markStuck).toHaveBeenCalledExactlyOnceWith({}, ['repo-1'])
  })

  it('leaves the repository unmarked when the alert fails', async () => {
    mocks.listStale.mockResolvedValue([STUCK_REPO])
    mocks.sendSlack.mockResolvedValue(false)

    await expect(sweepStaleGitLocks()).rejects.toThrow(STUCK_URL)
    expect(mocks.release).toHaveBeenCalledOnce()
    expect(mocks.markStuck).not.toHaveBeenCalled()
  })
})
