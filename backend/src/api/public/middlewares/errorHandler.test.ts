import { expect, it, vi } from 'vitest'

const sendSlackNotification = vi.hoisted(() => vi.fn())

vi.mock('@crowd/slack', () => ({
  SlackChannel: {},
  SlackPersona: {},
  sendSlackNotification,
}))

vi.mock('@crowd/redis', () => ({
  RedisCache: class {
    setIfNotExistsOrGet = async (_key: string, value: string) => value
  },
}))

import { errorHandler } from './errorHandler'

it('reports an unhandled error with the request path and no request fields', async () => {
  const marker = 'request-marker-value'
  const url = `/v1/members?value=${marker}`
  const req = {
    url,
    originalUrl: url,
    method: 'POST',
    body: { value: marker },
    query: { value: marker },
    log: { error: vi.fn(), info: vi.fn(), warn: vi.fn() },
  }
  const json = vi.fn()
  const res = { status: vi.fn(() => ({ json })) }

  errorHandler(new Error('Unexpected failure'), req as never, res as never, vi.fn())
  await vi.waitFor(() => expect(sendSlackNotification).toHaveBeenCalledTimes(1))

  expect(res.status).toHaveBeenCalledWith(500)
  for (const report of [req.log.error, sendSlackNotification]) {
    const reported = JSON.stringify(report.mock.calls)
    expect(reported).toContain('/v1/members')
    expect(reported).not.toContain(marker)
  }
})
