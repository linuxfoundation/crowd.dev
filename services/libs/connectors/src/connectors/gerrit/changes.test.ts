import type { AxiosRequestConfig } from 'axios'
import { describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../http/client'
import { ProviderContractError, ProviderUnavailableError } from '../../http/errors'
import {
  GERRIT_CHANGE_OPTIONS,
  type GerritChangeCursor,
  type GerritWalkedChange,
  listChangesInWindow,
} from './changes'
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

async function collect(gen: AsyncGenerator<GerritWalkedChange[]>): Promise<GerritWalkedChange[][]> {
  const pages: GerritWalkedChange[][] = []
  for await (const page of gen) {
    pages.push(page)
  }
  return pages
}

const QUERY_TERM = /(after|before):"(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}) \+0000"|-change:(\d+)/g

function fakeGerritServer(changes: Map<number, string>, afterRequest: () => void) {
  const configs: AxiosRequestConfig[] = []
  const http = {
    configs,
    request: vi.fn(async (config: AxiosRequestConfig) => {
      configs.push(config)
      const { q, n, start } = config.params
      let after = -Infinity
      let beforeSecond = Infinity
      const excluded = new Set<number>()
      for (const [, name, day, time, number] of q.matchAll(QUERY_TERM)) {
        if (number) {
          excluded.add(Number(number))
        } else if (name === 'after') {
          after = Date.parse(`${day}T${time}Z`)
        } else {
          beforeSecond = Date.parse(`${day}T${time}Z`)
        }
      }
      const result = [...changes]
        .map(([number, updated]) => ({ number, updated, at: Date.parse(`${updated}Z`) }))
        .filter(({ number, at }) => !excluded.has(number) && at > after)
        .filter(({ at }) => Math.floor(at / 1000) * 1000 <= beforeSecond)
        .sort((a, b) => b.at - a.at || b.number - a.number)
      const page = result.slice(start, start + n)
      afterRequest()
      return `)]}'\n${JSON.stringify(
        page.map(({ number, updated }, i) =>
          change(number, {
            updated: updated.replace('T', ' '),
            ...(start + n < result.length && i === page.length - 1 && { _more_changes: true }),
          }),
        ),
      )}`
    }),
    requestCount: () => configs.length,
    tokenGroupRefusal: () => null,
  }
  return http as unknown as ConnectorHttp & { configs: AxiosRequestConfig[] }
}

const AFTER = 'project:releng/builder after:"2026-12-01 10:00:00 +0000"'

describe('listChangesInWindow', () => {
  it('moves below the second of the last change read, excluding the ones of that second', async () => {
    const updatedAt = (time: string) => ({ updated: `2026-12-02 ${time}` })
    const http = fakeHttp([
      [
        change(5, updatedAt('12:00:00.000000000')),
        change(4, { ...updatedAt('11:30:00.700000000'), _more_changes: true }),
      ],
      [
        change(3, updatedAt('11:30:00.100000000')),
        change(2, { ...updatedAt('09:15:00.000000000'), _more_changes: true }),
      ],
      [change(1, updatedAt('08:00:00.000000000'))],
    ])

    const pages = await collect(
      listChangesInWindow(deps(http), { updatedAfter: UPDATED_AFTER }, log),
    )

    expect(
      pages.map((page) =>
        page.map(({ change: { _number }, cursor }) => [
          _number,
          cursor.second.toISOString(),
          cursor.readInSecond,
        ]),
      ),
    ).toEqual([
      [
        [5, '2026-12-02T12:00:00.000Z', [5]],
        [4, '2026-12-02T11:30:00.000Z', [4]],
      ],
      [
        [3, '2026-12-02T11:30:00.000Z', [4, 3]],
        [2, '2026-12-02T09:15:00.000Z', [2]],
      ],
      [[1, '2026-12-02T08:00:00.000Z', [1]]],
    ])
    expect(http.configs.map((config) => config.url)).toEqual(
      Array(3).fill(`https://${HOST}/changes/`),
    )
    expect(http.configs.map((config) => config.params)).toEqual(
      [
        AFTER,
        `${AFTER} before:"2026-12-02 11:30:00.999 +0000" -change:4`,
        `${AFTER} before:"2026-12-02 09:15:00.999 +0000" -change:2`,
      ].map((q) => ({ q, o: [...GERRIT_CHANGE_OPTIONS], n: 100, start: 0 })),
    )
  })

  it('walks past a second holding more than a page without skipping a change', async () => {
    const sameSecond = (ms: number) => `2026-12-02T11:30:00.${String(ms).padStart(3, '0')}`
    const changes = new Map<number, string>()
    for (let number = 1; number <= 150; number++) {
      changes.set(number, sameSecond(number % 7))
    }
    changes.set(200, '2026-12-02T10:00:00.000')
    let requests = 0
    const firstRead = [...changes]
      .filter(([number]) => number !== 200)
      .sort(([a, x], [b, y]) => Date.parse(y) - Date.parse(x) || b - a)[0][0]
    const http = fakeGerritServer(changes, () => {
      if (requests++ === 0) {
        changes.set(firstRead, '2026-12-03T00:00:00.000')
      }
    })

    const pages = await collect(
      listChangesInWindow(
        deps(http),
        {
          updatedAfter: UPDATED_AFTER,
          cursor: { second: new Date('2026-12-02T12:00:00.000Z'), readInSecond: [999] },
        },
        log,
      ),
    )

    const read = pages.flat().map(({ change: { _number } }) => _number)
    expect(read).toHaveLength(151)
    expect(new Set(read)).toEqual(new Set(changes.keys()))
    expect(http.configs.map(({ params }) => params.start)).toEqual([0, 0])
    const secondQuery: string = http.configs[1].params.q
    expect(secondQuery.startsWith(`${AFTER} before:"2026-12-02 11:30:00.999 +0000" -change:`)).toBe(
      true,
    )
    expect(secondQuery.match(/-change:\d+/g)?.sort()).toEqual(
      pages[0].map(({ change: { _number } }) => `-change:${_number}`).sort(),
    )
    expect(pages.flat().pop()?.cursor).toEqual({
      second: new Date('2026-12-02T10:00:00.000Z'),
      readInSecond: [200],
    })
  })

  it.each([
    [
      'a change newer than the cursor second',
      { second: new Date('2026-12-02T11:30:00.000Z'), readInSecond: [9] },
    ],
    [
      'more than 500 changes in one second',
      {
        second: new Date('2026-12-02T11:30:01.000Z'),
        readInSecond: Array.from({ length: 500 }, (_, i) => 1000 + i),
      },
    ],
  ])('refuses %s', async (_label, cursor: GerritChangeCursor) => {
    const http = fakeHttp([[change(1, { updated: '2026-12-02 11:30:01.250000000' })]])

    await expect(
      collect(listChangesInWindow(deps(http), { updatedAfter: UPDATED_AFTER, cursor }, log)),
    ).rejects.toBeInstanceOf(ProviderContractError)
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
