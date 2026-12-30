import type { AxiosRequestConfig } from 'axios'
import { describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../http/client'
import { ProviderContractError, ProviderUnavailableError } from '../../http/errors'
import { GERRIT_CHANGE_OPTIONS, listChangesInWindow } from './changes'
import type { GerritDeps } from './deps'
import type { GerritMemberResolver } from './members'
import type { GerritChangeInfo } from './types'

const log = {
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
} as unknown as Logger

const HOST = 'gerrit.example.org/r'
const PROJECT = 'releng/builder'
const UPDATED_AFTER = new Date('2026-12-01T10:00:00.000Z')

function change(number: number, extra: Partial<GerritChangeInfo> = {}): GerritChangeInfo {
  return {
    id: `releng%2Fbuilder~master~I${number}`,
    change_id: `I${number}`,
    project: PROJECT,
    branch: 'master',
    subject: `change ${number}`,
    status: 'NEW',
    created: '2026-12-01 10:00:00.000000000',
    updated: '2026-12-01 11:00:00.000000000',
    _number: number,
    owner: { _account_id: 42 },
    ...extra,
  }
}

function fakeHttp(pages: (unknown[] | Record<string, unknown> | Error)[]): ConnectorHttp & {
  configs: AxiosRequestConfig[]
} {
  const configs: AxiosRequestConfig[] = []
  return {
    configs,
    request: vi.fn(async (config: AxiosRequestConfig) => {
      const answer = pages[configs.length]
      configs.push(config)
      if (answer instanceof Error) {
        throw answer
      }
      return `)]}'\n${JSON.stringify(answer)}`
    }),
    requestCount: () => configs.length,
    tokenGroupRefusal: () => null,
  } as unknown as ConnectorHttp & { configs: AxiosRequestConfig[] }
}

function deps(http: ConnectorHttp): GerritDeps {
  return {
    host: HOST,
    project: PROJECT,
    http,
    members: {} as GerritMemberResolver,
    log,
  }
}

async function collect(gen: AsyncGenerator<GerritChangeInfo[]>): Promise<GerritChangeInfo[][]> {
  const pages: GerritChangeInfo[][] = []
  for await (const page of gen) {
    pages.push(page)
  }
  return pages
}

describe('listChangesInWindow', () => {
  it('pages by the oldest update time of each page, from the first page on', async () => {
    const updatedAt = (time: string) => ({ updated: `2026-12-02 ${time}` })
    const http = fakeHttp([
      [
        change(5, updatedAt('12:00:00.000000000')),
        change(4, { ...updatedAt('11:30:00.700000000'), _more_changes: true }),
      ],
      [
        change(4, updatedAt('11:30:00.700000000')),
        change(3, { ...updatedAt('09:15:00.000000000'), _more_changes: true }),
      ],
      [change(2, updatedAt('08:00:00.000000000'))],
    ])

    const pages = await collect(
      listChangesInWindow(deps(http), { updatedAfter: UPDATED_AFTER }, log),
    )

    expect(pages.map((page) => page.map(({ _number }) => _number))).toEqual([[5, 4], [4, 3], [2]])
    expect(http.configs.map((config) => config.url)).toEqual(
      Array(3).fill(`https://${HOST}/changes/`),
    )
    const after = 'project:releng/builder after:"2026-12-01 10:00:00 +0000"'
    expect(http.configs.map((config) => config.params)).toEqual(
      [
        after,
        `${after} before:"2026-12-02 11:30:01 +0000"`,
        `${after} before:"2026-12-02 09:15:01 +0000"`,
      ].map((q) => ({ q, o: [...GERRIT_CHANGE_OPTIONS], n: 100, start: 0 })),
    )
  })

  it('moves by offset while a whole page shares the boundary second', async () => {
    const sameSecond = { updated: '2026-12-02 11:30:00.000000000' }
    const http = fakeHttp([
      [change(6, sameSecond), change(5, { ...sameSecond, _more_changes: true })],
      [change(4, sameSecond), change(3, { ...sameSecond, _more_changes: true })],
      [change(2, { updated: '2026-12-02 10:00:00.000000000', _more_changes: true })],
      [change(1, { updated: '2026-12-02 09:00:00.000000000' })],
    ])

    await collect(
      listChangesInWindow(
        deps(http),
        { updatedAfter: UPDATED_AFTER, updatedBefore: new Date('2026-12-02T11:30:00.000Z') },
        log,
      ),
    )

    expect(
      http.configs.map(({ params }) => [params.q.replace(/^.* before:/, 'before:'), params.start]),
    ).toEqual([
      ['before:"2026-12-02 11:30:01 +0000"', 0],
      ['before:"2026-12-02 11:30:01 +0000"', 2],
      ['before:"2026-12-02 11:30:01 +0000"', 4],
      ['before:"2026-12-02 10:00:01 +0000"', 0],
    ])
  })

  it.each([
    ['inside a second', '2026-12-02T08:00:00.250Z'],
    ['on a whole second', '2026-12-02T08:00:00.000Z'],
  ])('bounds the window past the second of an upper date %s', async (_label, updatedBefore) => {
    const http = fakeHttp([[change(1)]])

    await collect(
      listChangesInWindow(
        deps(http),
        { updatedAfter: UPDATED_AFTER, updatedBefore: new Date(updatedBefore) },
        log,
      ),
    )

    expect(http.configs[0].params.q).toBe(
      'project:releng/builder after:"2026-12-01 10:00:00 +0000" before:"2026-12-02 08:00:01 +0000"',
    )
  })

  it('refuses an answer that is not a list', async () => {
    const http = fakeHttp([{ message: 'not a list' }])

    await expect(
      collect(listChangesInWindow(deps(http), { updatedAfter: UPDATED_AFTER }, log)),
    ).rejects.toBeInstanceOf(ProviderContractError)
  })

  it('refuses a change of another project', async () => {
    const http = fakeHttp([[change(1), change(2, { project: 'other' })]])

    await expect(
      collect(listChangesInWindow(deps(http), { updatedAfter: UPDATED_AFTER }, log)),
    ).rejects.toBeInstanceOf(ProviderContractError)
  })

  it('lets a provider failure through', async () => {
    const http = fakeHttp([new ProviderUnavailableError()])

    await expect(
      collect(listChangesInWindow(deps(http), { updatedAfter: UPDATED_AFTER }, log)),
    ).rejects.toBeInstanceOf(ProviderUnavailableError)
  })
})
