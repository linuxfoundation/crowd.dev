import axios, { AxiosRequestConfig } from 'axios'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import { ProviderContractError, RateLimitError } from '../../http/errors'
import { createGerritHttp, gerritGet } from './http'

vi.mock('@crowd/common', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/common')>()),
  timeout: vi.fn().mockResolvedValue(undefined),
}))

const log = {
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
} as unknown as Logger

const mockedRequest = vi.spyOn(axios, 'request')

function reply(status: number, data: string, headers: Record<string, string> = {}) {
  return { status, data, headers, statusText: '', config: {} as never }
}

function sentConfig(): AxiosRequestConfig {
  return mockedRequest.mock.calls[0][0]
}

beforeEach(() => {
  mockedRequest.mockReset()
  vi.useFakeTimers()
  vi.setSystemTime(new Date('2026-12-01T10:00:00.000Z'))
})

afterEach(() => {
  vi.useRealTimers()
})

describe('gerritGet', () => {
  it('strips the XSSI prefix, parses the body and sends no credentials', async () => {
    mockedRequest.mockResolvedValue(reply(200, ')]}\'\n{"_account_id":42}'))

    const account = await gerritGet(
      createGerritHttp(log),
      'gerrit.example.org/r',
      '/accounts/42',
      {},
      log,
    )

    expect(account).toEqual({ _account_id: 42 })
    const config = sentConfig()
    expect(config.url).toBe('https://gerrit.example.org/r/accounts/42')
    expect(config.responseType).toBe('text')
    expect(JSON.stringify(config.headers ?? {})).not.toContain('Authorization')
  })

  it('repeats an array parameter once per value', async () => {
    mockedRequest.mockResolvedValue(reply(200, ")]}'\n[]"))

    await gerritGet(
      createGerritHttp(log),
      'gerrit.example.org',
      '/changes/',
      { q: 'project:releng/builder', n: 2, o: ['A', 'B'] },
      log,
    )

    expect(axios.getUri(sentConfig())).toBe(
      'https://gerrit.example.org/changes/?q=project:releng%2Fbuilder&n=2&o=A&o=B',
    )
  })

  it('throws a contract error on a body that is not JSON', async () => {
    mockedRequest.mockResolvedValue(reply(200, '<html>maintenance</html>'))

    await expect(
      gerritGet(createGerritHttp(log), 'gerrit.example.org', '/accounts/42', {}, log),
    ).rejects.toBeInstanceOf(ProviderContractError)
  })

  it('parks on a rate limit and refuses further requests until it resumes', async () => {
    mockedRequest.mockResolvedValue(reply(429, 'too many requests', { 'retry-after': '60' }))
    const http = createGerritHttp(log)

    for (const path of ['/accounts/42', '/accounts/43']) {
      const err = await gerritGet<never>(http, 'gerrit.example.org', path, {}, log).catch(
        (rejection: RateLimitError) => rejection,
      )
      expect(err).toBeInstanceOf(RateLimitError)
      expect(err.options?.resumeAt).toEqual(new Date('2026-12-01T10:01:00.000Z'))
    }
    expect(mockedRequest).toHaveBeenCalledTimes(1)
  })
})
