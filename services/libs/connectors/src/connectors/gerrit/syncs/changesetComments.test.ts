import type { AxiosRequestConfig } from 'axios'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../../http/client'
import type { SyncContext } from '../../../types'
import type { GerritDeps } from '../deps'
import type { GerritActivity } from '../mapper'
import { createGerritMemberResolver } from '../members'
import type { GerritChangeInfo, GerritChangeMessageInfo } from '../types'
import { runChangesetCommentsSync } from './changesetComments'

const log = {
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
} as unknown as Logger

const HOST = 'gerrit.example.org/r'
const PROJECT = 'releng/builder'
const RUN_START = '2026-12-05T12:00:00.000Z'
const UPDATED_AFTER = '2026-12-03T12:00:00.000Z'

const ACCOUNTS: Readonly<Record<string, unknown>> = {
  '/accounts/42': { _account_id: 42, name: 'Ada Example', username: 'ada' },
  '/accounts/42/groups': [],
}

function authored(id: string): GerritChangeMessageInfo {
  return { id, date: '2026-12-04 07:00:00.000000000', message: id, author: { _account_id: 42 } }
}

function change(
  number: number,
  updated: string,
  messages: GerritChangeMessageInfo[],
  more = false,
): GerritChangeInfo {
  return {
    project: PROJECT,
    _number: number,
    updated,
    messages,
    ...(more && { _more_changes: true }),
  } as GerritChangeInfo
}

const PAGES = [
  [
    change(3, '2026-12-04 10:00:00.000000000', [
      authored('m31'),
      { id: 'm32', date: '2026-12-04 07:30:00.000000000', message: 'Build started' },
      authored('m33'),
    ]),
    change(2, '2026-12-04 09:30:00.000000000', [], true),
  ],
  [change(1, '2026-12-04 08:00:00.000000000', [authored('m11')])],
]

function fakeDeps(): GerritDeps {
  let listCalls = 0
  const http = {
    request: vi.fn(async (config: AxiosRequestConfig) => {
      const path = (config.url ?? '').replace(`https://${HOST}`, '')
      const answer = path === '/changes/' ? PAGES[listCalls++] : ACCOUNTS[path]
      return `)]}'\n${JSON.stringify(answer)}`
    }),
    requestCount: () => listCalls,
    tokenGroupRefusal: () => null,
  } as unknown as ConnectorHttp
  return {
    host: HOST,
    project: PROJECT,
    http,
    members: createGerritMemberResolver(http, HOST, log),
    log,
  }
}

function context(deps: GerritDeps): SyncContext<GerritDeps> {
  return {
    channel: { channelId: 'c', channelName: 'c' },
    integrationId: 'integration-1',
    watermark: { updatedAfter: UPDATED_AFTER },
    emitEnabled: false,
    emit: vi.fn(async () => undefined),
    commitWatermark: vi.fn(async () => undefined),
    hasRunBudget: vi.fn(() => true),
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

describe('runChangesetCommentsSync', () => {
  it('emits one comment per authored message of every page and commits after each page', async () => {
    const ctx = context(fakeDeps())

    expect(await runChangesetCommentsSync(ctx)).toEqual({ complete: true })

    expect(
      vi
        .mocked(ctx.emit)
        .mock.calls.map(([records]) =>
          (records as GerritActivity[]).map(({ type, sourceId, sourceParentId }) => [
            type,
            sourceId,
            sourceParentId,
          ]),
        ),
    ).toEqual([
      [
        ['changeset_comment-created', 'm31', '3'],
        ['changeset_comment-created', 'm33', '3'],
      ],
      [['changeset_comment-created', 'm11', '1']],
    ])
    expect(vi.mocked(ctx.commitWatermark).mock.calls).toEqual([
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: RUN_START,
          second: '2026-12-04T09:30:00.000Z',
          readInSecond: [2],
        },
      ],
      [
        {
          updatedAfter: UPDATED_AFTER,
          startedAt: RUN_START,
          second: '2026-12-04T08:00:00.000Z',
          readInSecond: [1],
        },
      ],
      [{ updatedAfter: '2026-12-05T11:50:00.000Z' }],
    ])
  })
})
