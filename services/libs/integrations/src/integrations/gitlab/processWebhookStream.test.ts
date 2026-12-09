import { beforeEach, describe, expect, it, vi } from 'vitest'

import { RateLimitError } from '@crowd/types'

import { IProcessWebhookStreamContext } from '../../types'
import handler from './processWebhookStream'
import { GitlabActivityType } from './types'

const { showMergeRequest } = vi.hoisted(() => ({ showMergeRequest: vi.fn() }))

vi.mock('@gitbeaker/rest', () => ({
  Gitlab: class {
    MergeRequests = { show: showMergeRequest }
  },
}))

vi.mock('@crowd/common', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/common')>()),
  timeout: vi.fn(async () => undefined),
}))

const WEBHOOK_TOKEN = 'webhook-token'

function requestError(status: number, description: string) {
  return Object.assign(new Error(description), {
    cause: { description, response: new Response(null, { status }) },
  })
}
const merger = { id: 5, username: 'merger' }

function buildContext(action: string) {
  const processData = vi.fn(async () => undefined)
  const publishStream = vi.fn(async () => undefined)
  const ctx = {
    integration: { id: 'integration-1', token: 'oauth-token' },
    log: { info: vi.fn(), warn: vi.fn(), error: vi.fn(), debug: vi.fn() },
    cache: {
      get: vi.fn(async (key: string) =>
        key.startsWith('gitlab:user:') ? JSON.stringify(merger) : null,
      ),
      set: vi.fn(async () => undefined),
    },
    platformSettings: { webhookToken: WEBHOOK_TOKEN },
    stream: {
      identifier: 'webhook-stream',
      data: {
        headers: { 'x-gitlab-token': WEBHOOK_TOKEN },
        data: {
          object_kind: 'merge_request',
          object_attributes: { action, iid: 7, id: 700 },
          project: { id: 42, path_with_namespace: 'group/project' },
          user: { id: 5 },
        },
      },
    },
    processData,
    publishStream,
  } as unknown as IProcessWebhookStreamContext

  return { ctx, processData, publishStream }
}

describe('GitLab merge request webhook', () => {
  beforeEach(() => {
    showMergeRequest.mockReset()
  })

  it('emits a merge from the API merge request, the way polling does', async () => {
    const mergeRequest = {
      id: 700,
      iid: 7,
      merged_at: '2026-12-08T10:00:00.000Z',
      closed_at: null,
      merged_by: { id: 5 },
    }
    showMergeRequest.mockResolvedValue(mergeRequest)
    const { ctx, processData, publishStream } = buildContext('merge')

    await handler(ctx)

    expect(showMergeRequest).toHaveBeenCalledWith('42', 7)
    expect(processData).toHaveBeenCalledTimes(1)
    expect(processData).toHaveBeenCalledWith({
      data: { data: mergeRequest, user: merger },
      type: GitlabActivityType.MERGE_REQUEST_MERGED,
      projectId: '42',
      pathWithNamespace: 'group/project',
    })
    expect(publishStream).toHaveBeenCalledTimes(2)
  })

  it.each([
    ['403 Forbidden', 403],
    ['404 Not Found', 404],
  ])('skips a merge request the token cannot read (%s)', async (message, status) => {
    showMergeRequest.mockRejectedValue(requestError(status, message))
    const { ctx, processData, publishStream } = buildContext('close')

    await expect(handler(ctx)).resolves.toBeUndefined()

    expect(processData).not.toHaveBeenCalled()
    expect(publishStream).not.toHaveBeenCalled()
  })

  it('rethrows a rate limit that GitLab reports as a 403', async () => {
    showMergeRequest.mockRejectedValue(requestError(403, 'Rate limit exceeded'))
    const { ctx, processData } = buildContext('merge')

    await expect(handler(ctx)).rejects.toBeInstanceOf(RateLimitError)
    expect(processData).not.toHaveBeenCalled()
  })

  it('rethrows any other error', async () => {
    showMergeRequest.mockRejectedValue(requestError(500, '500 Internal Server Error'))
    const { ctx, processData } = buildContext('close')

    await expect(handler(ctx)).rejects.toMatchObject({ message: '500 Internal Server Error' })
    expect(processData).not.toHaveBeenCalled()
  })
})
