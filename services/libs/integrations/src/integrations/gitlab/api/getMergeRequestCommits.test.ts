import { beforeEach, describe, expect, it, vi } from 'vitest'

import { IProcessStreamContext } from '../../../types'
import { getMergeRequestCommits } from './getMergeRequestCommits'

vi.mock('@crowd/common', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/common')>()),
  timeout: vi.fn(async () => undefined),
}))

function requestError(status: number, description: string) {
  return Object.assign(new Error(description), {
    cause: { description, response: new Response(null, { status }) },
  })
}

function buildContext() {
  const store = new Map<string, string>()
  return {
    integration: { id: 'integration-1' },
    log: { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() },
    cache: {
      get: vi.fn(async (key: string) => store.get(key) ?? null),
      set: vi.fn(async (key: string, value: string) => void store.set(key, value)),
      delete: vi.fn(async (key: string) => void store.delete(key)),
    },
  } as unknown as IProcessStreamContext
}

const showCommit = vi.fn()
const api = {
  MergeRequests: {
    allCommits: vi.fn(async () => ({
      data: [{ id: 'sha-1' }],
      paginationInfo: { next: null },
    })),
  },
  Commits: { show: showCommit },
} as never

const fetchCommits = () =>
  getMergeRequestCommits({ api, projectId: '42', mergeRequestIId: 7, page: 1, ctx: buildContext() })

describe('getMergeRequestCommits', () => {
  beforeEach(() => {
    showCommit.mockReset()
  })

  it('skips a commit that no longer exists', async () => {
    showCommit.mockRejectedValue(requestError(404, '404 Commit Not Found'))

    const result = await fetchCommits()

    expect(result.data).toEqual([])
    expect(showCommit).toHaveBeenCalledTimes(1)
  })

  it('ingests the commit without stats when GitLab fails to compute them', async () => {
    const commit = { id: 'sha-1', title: 'big change' }
    showCommit
      .mockRejectedValueOnce(requestError(500, '500 Internal Server Error'))
      .mockResolvedValueOnce(commit)

    const result = await fetchCommits()

    expect(showCommit).toHaveBeenNthCalledWith(1, '42', 'sha-1', { stats: true })
    expect(showCommit).toHaveBeenNthCalledWith(2, '42', 'sha-1', { stats: false })
    expect(result.data).toEqual([{ data: commit, user: null }])
  })

  it('fails the stream when the commit cannot be read without stats either', async () => {
    const outage = requestError(503, '503 Service Unavailable')
    showCommit
      .mockRejectedValueOnce(requestError(500, '500 Internal Server Error'))
      .mockRejectedValueOnce(outage)

    await expect(fetchCommits()).rejects.toBe(outage)
  })

  it('skips the commit when it disappears between the two attempts', async () => {
    showCommit
      .mockRejectedValueOnce(requestError(500, '500 Internal Server Error'))
      .mockRejectedValueOnce(requestError(404, '404 Commit Not Found'))

    const result = await fetchCommits()

    expect(result.data).toEqual([])
    expect(showCommit).toHaveBeenCalledTimes(2)
  })

  it('retries without stats when gitbeaker already retried a 502', async () => {
    const commit = { id: 'sha-1' }
    showCommit
      .mockRejectedValueOnce(
        new Error(
          'Could not successfully complete this request after 10 retries, last status code: 502. Verify the status of the endpoint.',
        ),
      )
      .mockResolvedValueOnce(commit)

    const result = await fetchCommits()

    expect(result.data).toEqual([{ data: commit, user: null }])
  })

  it('fails when the retry without stats is refused for permissions', async () => {
    const refused = requestError(403, '403 Forbidden')
    showCommit
      .mockRejectedValueOnce(requestError(500, '500 Internal Server Error'))
      .mockRejectedValueOnce(refused)

    await expect(fetchCommits()).rejects.toBe(refused)
  })

  it('fails on a token or permission error instead of skipping the commit', async () => {
    const error = requestError(403, '403 Forbidden')
    showCommit.mockRejectedValue(error)

    await expect(fetchCommits()).rejects.toBe(error)
    expect(showCommit).toHaveBeenCalledTimes(1)
  })
})
