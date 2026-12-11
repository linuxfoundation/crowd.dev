import { describe, expect, it, vi } from 'vitest'

import { IntegrationRunState, RateLimitError } from '@crowd/types'

import IntegrationStreamService from './integrationStreamService'

vi.mock('@crowd/integrations', () => ({ INTEGRATION_SERVICES: [] }))
vi.mock('../conf', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../conf')>()),
  WORKER_SETTINGS: () => ({ maxStreamRetries: 10 }),
}))

function buildService() {
  const log = { debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() }
  const repo = {
    markStreamError: vi.fn(async () => undefined),
    delayStream: vi.fn(async () => undefined),
    markRunError: vi.fn(async () => undefined),
    resetStream: vi.fn(async () => undefined),
    delayRun: vi.fn(async () => true),
  }
  const service = Object.assign(Object.create(IntegrationStreamService.prototype), {
    log,
    repo,
    webhookRepo: { markWebhookError: vi.fn(async () => undefined) },
  }) as IntegrationStreamService

  return { service, repo }
}

const stream = { id: 'stream-1', runId: 'run-1', webhookId: null, retries: 0 }

const triggerStreamError = (service: IntegrationStreamService, err: Error) =>
  (
    service as unknown as {
      triggerStreamError: (s: unknown, l: string, m: string, md: unknown, e: Error) => Promise<void>
    }
  ).triggerStreamError(stream, 'stream-process', 'Error while processing stream!', undefined, err)

describe('triggerStreamError', () => {
  it('retries an ordinary error later', async () => {
    const { service, repo } = buildService()

    await triggerStreamError(service, new Error('500 Internal Server Error'))

    expect(repo.markStreamError).toHaveBeenCalledWith('stream-1', expect.anything(), undefined)
    expect(repo.delayStream).toHaveBeenCalledTimes(1)
    expect(repo.markRunError).not.toHaveBeenCalled()
  })

  it('fails the run at once for an error that is not retryable', async () => {
    const { service, repo } = buildService()

    await triggerStreamError(
      service,
      Object.assign(new Error('project gone'), { retryable: false }),
    )

    expect(repo.markStreamError).toHaveBeenCalledWith('stream-1', expect.anything(), 10)
    expect(repo.delayStream).not.toHaveBeenCalled()
    expect(repo.markRunError).toHaveBeenCalledWith(
      'run-1',
      expect.objectContaining({
        location: 'stream-run-stop',
        message: 'Stream failed: project gone',
        errorMessage: 'project gone',
      }),
    )
  })

  it('delays the stream itself when a rate limit hits a run that already failed', async () => {
    const { service, repo } = buildService()
    repo.delayRun.mockResolvedValue(false)

    await triggerStreamError(service, new RateLimitError(60, 'getIssues:42'))

    expect(repo.resetStream).toHaveBeenCalledWith('stream-1')
    expect(repo.delayStream).toHaveBeenCalledWith('stream-1', expect.any(Date), false)
    expect(repo.markStreamError).not.toHaveBeenCalled()
  })
})

describe('processStream', () => {
  it('leaves the stream of a failed run pending without processing it', async () => {
    const { service } = buildService()
    const getStreamData = vi.fn(async () => ({
      ...stream,
      integrationType: 'gitlab',
      runState: IntegrationRunState.ERROR,
    }))
    const deleteStream = vi.fn(async () => undefined)
    const streamProcessed = vi.fn(async () => undefined)
    Object.assign(service, {
      repo: { getStreamData, deleteStream },
      runWorkerEmitter: { streamProcessed },
    })

    await expect(service.processStream('stream-1')).resolves.toBe(false)

    expect(deleteStream).not.toHaveBeenCalled()
    expect(streamProcessed).not.toHaveBeenCalled()
  })
})
