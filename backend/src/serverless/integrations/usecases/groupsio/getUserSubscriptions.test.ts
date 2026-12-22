import { format } from 'util'

import { beforeEach, describe, expect, it, vi } from 'vitest'

import { getUserSubscriptions } from './getUserSubscriptions'

const { axiosGet, logger } = vi.hoisted(() => ({
  axiosGet: vi.fn(),
  logger: { trace: vi.fn(), debug: vi.fn(), info: vi.fn(), warn: vi.fn(), error: vi.fn() },
}))
vi.mock('axios', () => ({ default: { get: axiosGet } }))
vi.mock('@crowd/logging', () => ({ getServiceChildLogger: () => logger }))

const COOKIE = 'groupsio=cookie-0123456789'

const loggedFieldsAndFormattedMessages = (): string =>
  Object.values(logger)
    .flatMap((fn) => fn.mock.calls)
    .map((args) => JSON.stringify(args) + format(...(args as [unknown, ...unknown[]])))
    .join('\n')

describe('getUserSubscriptions', () => {
  beforeEach(() => {
    vi.clearAllMocks()
  })

  it('logs the status, type and message of a failed request without its headers', async () => {
    const error = Object.assign(new Error('Request failed with status code 401'), {
      config: { headers: { Cookie: COOKIE } },
      request: { _header: `GET /api/v1/getsubs HTTP/1.1\r\nCookie: ${COOKIE}\r\n` },
      response: { status: 401, data: { type: 'unauthorized' } },
    })
    axiosGet.mockRejectedValue(error)

    await expect(getUserSubscriptions(COOKIE)).rejects.toBe(error)

    expect(loggedFieldsAndFormattedMessages()).not.toContain(COOKIE)
    expect(logger.error).toHaveBeenCalledExactlyOnceWith(
      { status: 401, errorType: 'unauthorized', message: 'Request failed with status code 401' },
      'Error fetching groups.io subscriptions:',
    )
  })
})
