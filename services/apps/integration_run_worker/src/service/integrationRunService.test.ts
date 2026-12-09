import { describe, expect, it, vi } from 'vitest'

import { IntegrationRunState, IntegrationStreamState } from '@crowd/types'

import IntegrationRunService from './integrationRunService'

vi.mock('@crowd/integrations', () => ({ INTEGRATION_SERVICES: [{ type: 'gitlab' }] }))
vi.mock('../conf', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../conf')>()),
  WORKER_CONFIG: () => ({ maxRetries: 5 }),
}))

function buildService({
  onboarding,
  streams,
  pendingRetry = 0,
  previousRuns = [],
}: {
  onboarding: boolean
  streams: Array<[IntegrationStreamState, number]>
  pendingRetry?: number
  previousRuns?: IntegrationRunState[]
}) {
  const repo = {
    getStreamCountsByState: vi.fn(async () => new Map(streams)),
    getGenerateStreamData: vi.fn(async () => ({
      runId: 'run-1',
      integrationId: 'integration-1',
      integrationType: 'gitlab',
      integrationSettings: {},
      onboarding,
      runState: IntegrationRunState.PROCESSING,
    })),
    getErrorStreamsPendingRetry: vi.fn(async () => pendingRetry),
    getLastRuns: vi.fn(async () => previousRuns),
    markRunError: vi.fn(async () => undefined),
    markRunProcessed: vi.fn(async () => undefined),
    markIntegration: vi.fn(async () => undefined),
  }
  const apiPubSubEmitter = { emitIntegrationCompleted: vi.fn() }
  const log = { child: () => log, debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() }

  const service = new IntegrationRunService(
    {} as never,
    {} as never,
    {} as never,
    {} as never,
    apiPubSubEmitter as never,
    { connection: () => ({}), isTransaction: () => false } as never,
    log as never,
  )
  Object.assign(service, { repo })

  return { service, repo, apiPubSubEmitter }
}

const failedRun: Array<[IntegrationStreamState, number]> = [
  [IntegrationStreamState.PROCESSED, 2],
  [IntegrationStreamState.ERROR, 1],
]

describe('handleStreamProcessed', () => {
  it('ends a failed onboarding run as an integration error, keeping the stream error', async () => {
    const { service, repo, apiPubSubEmitter } = buildService({
      onboarding: true,
      streams: failedRun,
    })

    await service.handleStreamProcessed('run-1')

    expect(repo.markRunError).toHaveBeenCalledWith('run-1', expect.anything(), true)
    expect(repo.markIntegration).toHaveBeenCalledWith('run-1', 'error')
    expect(apiPubSubEmitter.emitIntegrationCompleted).toHaveBeenCalledWith('integration-1', 'error')
    expect(repo.markRunProcessed).not.toHaveBeenCalled()
  })

  it('only reports a regular run whose previous runs all failed', async () => {
    const { service, repo, apiPubSubEmitter } = buildService({
      onboarding: false,
      streams: failedRun,
      previousRuns: [
        IntegrationRunState.ERROR,
        IntegrationRunState.ERROR,
        IntegrationRunState.ERROR,
      ],
    })

    await service.handleStreamProcessed('run-1')

    expect(repo.markRunError).toHaveBeenCalledWith('run-1', expect.anything(), true)
    expect(repo.getLastRuns).toHaveBeenCalledWith('run-1', 3)
    expect(repo.markIntegration).not.toHaveBeenCalled()
    expect(apiPubSubEmitter.emitIntegrationCompleted).not.toHaveBeenCalled()
  })

  it('waits while a failed stream still has retries left', async () => {
    const { service, repo } = buildService({
      onboarding: true,
      streams: failedRun,
      pendingRetry: 1,
    })

    await service.handleStreamProcessed('run-1')

    expect(repo.markRunError).not.toHaveBeenCalled()
    expect(repo.markIntegration).not.toHaveBeenCalled()
  })

  it('marks a run without failed streams processed', async () => {
    const { service, repo } = buildService({
      onboarding: false,
      streams: [[IntegrationStreamState.PROCESSED, 3]],
    })

    await service.handleStreamProcessed('run-1')

    expect(repo.markRunProcessed).toHaveBeenCalledWith('run-1')
    expect(repo.markIntegration).toHaveBeenCalledWith('run-1', 'done')
    expect(repo.markRunError).not.toHaveBeenCalled()
  })
})
