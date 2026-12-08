import { describe, expect, it, vi } from 'vitest'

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
      expect.objectContaining({ location: 'stream-run-stop' }),
    )
  })
})
