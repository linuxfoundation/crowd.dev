import { describe, expect, it, vi } from 'vitest'

import { IProcessStreamContext } from '../../types'
import { GitlabProjectNotReadableError } from './api/projectAccess'
import handler from './processStream'
import { GitlabStreamType } from './types'

const { listIssues, showProject } = vi.hoisted(() => ({
  listIssues: vi.fn(),
  showProject: vi.fn(),
}))

vi.mock('@gitbeaker/rest', () => ({
  Gitlab: class {
    Issues = { all: listIssues }
    Projects = { show: showProject }
  },
}))

function requestError(status: number, description: string) {
  return Object.assign(new Error(description), {
    cause: { description, response: new Response(null, { status }) },
  })
}

function buildContext() {
  const store = new Map<string, string>()
  const processData = vi.fn(async () => undefined)
  const ctx = {
    integration: { id: 'integration-1', token: 'oauth-token' },
    log: { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() },
    cache: {
      get: vi.fn(async (key: string) => store.get(key) ?? null),
      set: vi.fn(async (key: string, value: string) => void store.set(key, value)),
      delete: vi.fn(async (key: string) => void store.delete(key)),
    },
    stream: {
      identifier: `${GitlabStreamType.ISSUES}:42:firstPage`,
      data: { projectId: '42', pathWithNamespace: 'group/project', page: 1 },
    },
    processData,
    publishStream: vi.fn(async () => undefined),
  } as unknown as IProcessStreamContext

  return { ctx, processData }
}

describe('GitLab stream handler', () => {
  it('skips a project that no longer exists', async () => {
    listIssues.mockRejectedValue(requestError(404, '404 Project Not Found'))
    showProject.mockRejectedValue(requestError(404, '404 Project Not Found'))
    const { ctx, processData } = buildContext()

    await expect(handler(ctx)).resolves.toBeUndefined()
    expect(processData).not.toHaveBeenCalled()
  })

  it('fails the stream without retries when the token can no longer read the project', async () => {
    listIssues.mockRejectedValue(requestError(404, '404 Project Not Found'))
    showProject.mockRejectedValue(requestError(403, '403 Forbidden'))
    const { ctx } = buildContext()

    const failure = handler(ctx)

    await expect(failure).rejects.toBeInstanceOf(GitlabProjectNotReadableError)
    await expect(failure).rejects.toMatchObject({ retryable: false })
  })

  it('treats a listing as empty when the feature is switched off', async () => {
    listIssues.mockRejectedValue(requestError(403, '403 Forbidden'))
    showProject.mockResolvedValue({ issues_access_level: 'disabled' })
    const { ctx, processData } = buildContext()

    await expect(handler(ctx)).resolves.toBeUndefined()
    expect(processData).not.toHaveBeenCalled()
  })

  it('rethrows other errors so the stream is retried', async () => {
    const error = requestError(500, '500 Internal Server Error')
    listIssues.mockRejectedValue(error)
    const { ctx } = buildContext()

    await expect(handler(ctx)).rejects.toBe(error)
  })
})
