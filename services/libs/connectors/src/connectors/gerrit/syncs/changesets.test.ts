import type { AxiosRequestConfig } from 'axios'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../../http/client'
import { ConnectorCodeError, ProviderUnavailableError } from '../../../http/errors'
import type { SyncContext } from '../../../types'
import type { GerritDeps } from '../deps'
import type { GerritActivity } from '../mapper'
import type { GerritMemberResolver } from '../members'
import type { GerritChangeInfo } from '../types'
import { runChangeWindowSync } from './changeWindow'

const log = {
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
} as unknown as Logger

const PROJECT = 'releng/builder'
const RUN_START = '2026-12-05T12:00:00.000Z'
const RUN_START_MINUS_OVERLAP = '2026-12-05T11:50:00.000Z'
const EARLIER_RUN_START = '2026-12-04T12:00:00.000Z'
const EARLIER_RUN_START_MINUS_OVERLAP = '2026-12-04T11:50:00.000Z'
const UPDATED_AFTER = '2026-12-03T12:00:00.000Z'

function change(number: number, updated: string, more = false): GerritChangeInfo {
  return {
    project: PROJECT,
    _number: number,
    updated,
    ...(more && { _more_changes: true }),
  } as GerritChangeInfo
}

const PAGE_1 = [
  change(3, '2026-12-04 10:00:00.000000000'),
  change(2, '2026-12-04 09:30:15.400000000', true),
]
const PAGE_2 = [change(1, '2026-12-04 08:00:00.000000000')]

function fakeDeps(answers: (GerritChangeInfo[] | Error)[]): GerritDeps & { queries: string[] } {
  const queries: string[] = []
  const http = {
    request: vi.fn(async (config: AxiosRequestConfig) => {
      const answer = answers[queries.length]
      queries.push(config.params.q)
      if (answer instanceof Error) {
        throw answer
      }
      return `)]}'\n${JSON.stringify(answer)}`
    }),
    requestCount: () => queries.length,
    tokenGroupRefusal: () => null,
  } as unknown as ConnectorHttp
  return {
    queries,
    host: 'gerrit.example.org/r',
    project: PROJECT,
    http,
    members: {} as GerritMemberResolver,
    log,
  }
}

const QUERY_DATE = /(after|before):"(\d{4}-\d{2}-\d{2}) (\d{2}:\d{2}:\d{2}) \+0000"/g

function queryBounds(q: string): { after: number; before: number } {
  const bounds = { after: -Infinity, before: Infinity }
  for (const [, name, day, time] of q.matchAll(QUERY_DATE)) {
    bounds[name as 'after' | 'before'] = Date.parse(`${day}T${time}Z`)
  }
  return bounds
}

function fakeGerritServer(
  changes: Map<number, string>,
  pageSize: number,
  afterRequest: (requestIndex: number) => void,
): GerritDeps {
  let requests = 0
  const http = {
    request: vi.fn(async ({ params }: AxiosRequestConfig) => {
      const { after, before } = queryBounds(params.q)
      const inWindow = [...changes]
        .map(([number, updated]) => ({
          number,
          updated,
          at: Date.parse(updated.replace(' ', 'T') + 'Z'),
        }))
        .filter(({ at }) => at > after && at < before)
        .sort((a, b) => b.at - a.at)
      const page = inWindow.slice(params.start, params.start + pageSize)
      const more = params.start + pageSize < inWindow.length
      afterRequest(requests++)
      return `)]}'\n${JSON.stringify(
        page.map(({ number, updated }, i) =>
          change(number, updated, more && i === page.length - 1),
        ),
      )}`
    }),
    requestCount: () => requests,
    tokenGroupRefusal: () => null,
  } as unknown as ConnectorHttp
  return {
    host: 'gerrit.example.org/r',
    project: PROJECT,
    http,
    members: {} as GerritMemberResolver,
    log,
  }
}

async function mapChange(source: GerritChangeInfo): Promise<GerritActivity[]> {
  return [{ sourceId: String(source._number) } as GerritActivity]
}

function context(
  deps: GerritDeps,
  watermark: Record<string, unknown> | null,
  hasRunBudget: () => boolean = () => true,
): SyncContext<GerritDeps> {
  return {
    channel: { channelId: 'c', channelName: 'c' },
    integrationId: 'integration-1',
    watermark,
    emitEnabled: false,
    emit: vi.fn(async () => undefined),
    commitWatermark: vi.fn(async () => undefined),
    hasRunBudget: vi.fn(hasRunBudget),
    http: {} as ConnectorHttp,
    log,
    getCredential: vi.fn(),
    deps,
  }
}

beforeEach(() => {
  vi.useFakeTimers()
  vi.setSystemTime(new Date(RUN_START))
})

afterEach(() => {
  vi.useRealTimers()
})

describe('runChangeWindowSync', () => {
  it('emits every page and ends the walk ten minutes before its start', async () => {
    const deps = fakeDeps([PAGE_1, PAGE_2])
    const ctx = context(deps, { updatedAfter: UPDATED_AFTER })

    expect(await runChangeWindowSync(ctx, mapChange)).toEqual({ complete: true })

    expect(deps.queries).toEqual([
      'project:releng/builder after:"2026-12-03 12:00:00 +0000"',
      'project:releng/builder after:"2026-12-03 12:00:00 +0000" before:"2026-12-04 09:30:16 +0000"',
    ])
    expect(vi.mocked(ctx.emit).mock.calls).toEqual([
      [[{ sourceId: '3' }, { sourceId: '2' }]],
      [[{ sourceId: '1' }]],
    ])
    expect(vi.mocked(ctx.commitWatermark).mock.calls).toEqual([
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: RUN_START,
          updatedBefore: '2026-12-04T09:30:15.400Z',
        },
      ],
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: RUN_START,
          updatedBefore: '2026-12-04T08:00:00.000Z',
        },
      ],
      [{ updatedAfter: RUN_START_MINUS_OVERLAP }],
    ])
  })

  it('keeps the cursor of the pages it emitted when the run budget is spent', async () => {
    const deps = fakeDeps([PAGE_1, PAGE_2])
    let budgetChecks = 0
    const ctx = context(deps, { updatedAfter: UPDATED_AFTER }, () => budgetChecks++ === 0)

    expect(await runChangeWindowSync(ctx, mapChange)).toEqual({ complete: false })

    expect(vi.mocked(ctx.emit).mock.calls).toEqual([[[{ sourceId: '3' }, { sourceId: '2' }]]])
    expect(vi.mocked(ctx.commitWatermark).mock.calls).toEqual([
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: RUN_START,
          updatedBefore: '2026-12-04T09:30:15.400Z',
        },
      ],
    ])
  })

  it('resumes a walk below its cursor and ends it ten minutes before the walk start', async () => {
    const deps = fakeDeps([PAGE_2])
    const ctx = context(deps, {
      updatedAfter: UPDATED_AFTER,
      startedAt: EARLIER_RUN_START,
      updatedBefore: '2026-12-04T09:30:15.400Z',
    })

    expect(await runChangeWindowSync(ctx, mapChange)).toEqual({ complete: true })

    expect(deps.queries).toEqual([
      'project:releng/builder after:"2026-12-03 12:00:00 +0000" before:"2026-12-04 09:30:16 +0000"',
    ])
    expect(vi.mocked(ctx.commitWatermark).mock.calls).toEqual([
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: EARLIER_RUN_START,
          updatedBefore: '2026-12-04T08:00:00.000Z',
        },
      ],
      [{ updatedAfter: EARLIER_RUN_START_MINUS_OVERLAP }],
    ])
  })

  it('reads every change of a resumed walk when one leaves the window while it pages', async () => {
    const changes = new Map(
      [1, 2, 3, 4, 5, 6].map((number) => [
        number,
        `2026-12-04 ${String(5 + number).padStart(2, '0')}:00:00.000000000`,
      ]),
    )
    const deps = fakeGerritServer(changes, 2, (requestIndex) => {
      if (requestIndex === 0) {
        changes.set(6, '2026-12-05 11:59:00.000000000')
      }
    })
    const ctx = context(deps, {
      updatedAfter: UPDATED_AFTER,
      startedAt: EARLIER_RUN_START,
      updatedBefore: '2026-12-04T12:00:00.000Z',
    })

    expect(await runChangeWindowSync(ctx, mapChange)).toEqual({ complete: true })

    const emitted = new Set(
      vi
        .mocked(ctx.emit)
        .mock.calls.flatMap(([records]) =>
          (records as GerritActivity[]).map(({ sourceId }) => sourceId),
        ),
    )
    expect([...emitted].sort()).toEqual(['1', '2', '3', '4', '5', '6'])
  })

  it('fails without ending the walk when listing fails', async () => {
    const deps = fakeDeps([PAGE_1, new ProviderUnavailableError()])
    const ctx = context(deps, { updatedAfter: UPDATED_AFTER })

    await expect(runChangeWindowSync(ctx, mapChange)).rejects.toBeInstanceOf(
      ProviderUnavailableError,
    )
    expect(vi.mocked(ctx.commitWatermark).mock.calls).toEqual([
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: RUN_START,
          updatedBefore: '2026-12-04T09:30:15.400Z',
        },
      ],
    ])
  })

  it.each([
    ['no watermark', null],
    ['no updatedAfter', { since: UPDATED_AFTER }],
    ['an updatedAfter that is not a date', { updatedAfter: 'soon' }],
    ['a cursor that is not a date', { updatedAfter: UPDATED_AFTER, updatedBefore: 'soon' }],
  ])('refuses a unit with %s', async (_label, watermark) => {
    const deps = fakeDeps([])
    const ctx = context(deps, watermark)

    await expect(runChangeWindowSync(ctx, mapChange)).rejects.toBeInstanceOf(ConnectorCodeError)
    expect(deps.queries).toEqual([])
  })
})
