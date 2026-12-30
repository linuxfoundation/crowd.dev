import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { Logger } from '@crowd/logging'

import type { ConnectorHttp } from '../../../http/client'
import { ConnectorCodeError, ProviderUnavailableError } from '../../../http/errors'
import type { SyncContext } from '../../../types'
import { listChangesUpdatedAfter } from '../changes'
import type { GerritDeps } from '../deps'
import type { GerritActivity } from '../mapper'
import type { GerritMemberResolver } from '../members'
import type { GerritChangeInfo } from '../types'
import { runChangeWindowSync } from './changeWindow'

vi.mock('../changes', async (importOriginal) => ({
  ...(await importOriginal<typeof import('../changes')>()),
  listChangesUpdatedAfter: vi.fn(),
}))

const mockedList = vi.mocked(listChangesUpdatedAfter)

const log = {
  debug: vi.fn(),
  info: vi.fn(),
  warn: vi.fn(),
  error: vi.fn(),
} as unknown as Logger

const RUN_START = '2026-12-05T12:00:00.000Z'
const RUN_START_MINUS_OVERLAP = '2026-12-05T11:50:00.000Z'
const UPDATED_AFTER = '2026-12-03T12:00:00.000Z'

const deps: GerritDeps = {
  host: 'gerrit.example.org/r',
  project: 'releng/builder',
  http: {} as ConnectorHttp,
  members: {} as GerritMemberResolver,
  log,
}

function change(number: number): GerritChangeInfo {
  return { _number: number } as GerritChangeInfo
}

function pages(...items: (GerritChangeInfo[] | Error)[]): AsyncGenerator<GerritChangeInfo[]> {
  return (async function* () {
    for (const item of items) {
      if (item instanceof Error) {
        throw item
      }
      yield item
    }
  })()
}

async function mapChange(source: GerritChangeInfo): Promise<GerritActivity[]> {
  return [{ sourceId: String(source._number) } as GerritActivity]
}

function context(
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
  mockedList.mockReset()
  vi.useFakeTimers()
  vi.setSystemTime(new Date(RUN_START))
})

afterEach(() => {
  vi.useRealTimers()
})

describe('runChangeWindowSync', () => {
  it('emits every page and moves the watermark to ten minutes before the run start', async () => {
    mockedList.mockReturnValue(pages([change(1), change(2)], [change(3)]))
    const ctx = context({ updatedAfter: UPDATED_AFTER })

    expect(await runChangeWindowSync(ctx, mapChange)).toEqual({ complete: true })

    expect(mockedList).toHaveBeenCalledWith(deps, new Date(UPDATED_AFTER), log)
    expect(vi.mocked(ctx.emit).mock.calls).toEqual([
      [[{ sourceId: '1' }, { sourceId: '2' }]],
      [[{ sourceId: '3' }]],
    ])
    expect(ctx.commitWatermark).toHaveBeenCalledWith({ updatedAfter: RUN_START_MINUS_OVERLAP })
  })

  it('stops without moving the watermark when the run budget is spent', async () => {
    mockedList.mockReturnValue(pages([change(1)], [change(2)]))
    let budgetChecks = 0
    const ctx = context({ updatedAfter: UPDATED_AFTER }, () => budgetChecks++ === 0)

    expect(await runChangeWindowSync(ctx, mapChange)).toEqual({ complete: false })

    expect(vi.mocked(ctx.emit).mock.calls).toEqual([[[{ sourceId: '1' }]]])
    expect(ctx.commitWatermark).not.toHaveBeenCalled()
  })

  it('fails without moving the watermark when listing fails', async () => {
    mockedList.mockReturnValue(pages([change(1)], new ProviderUnavailableError()))
    const ctx = context({ updatedAfter: UPDATED_AFTER })

    await expect(runChangeWindowSync(ctx, mapChange)).rejects.toBeInstanceOf(
      ProviderUnavailableError,
    )
    expect(ctx.commitWatermark).not.toHaveBeenCalled()
  })

  it.each([
    ['no watermark', null],
    ['no updatedAfter', { since: UPDATED_AFTER }],
    ['an updatedAfter that is not a date', { updatedAfter: 'soon' }],
  ])('refuses a unit with %s', async (_label, watermark) => {
    const ctx = context(watermark)

    await expect(runChangeWindowSync(ctx, mapChange)).rejects.toBeInstanceOf(ConnectorCodeError)
    expect(mockedList).not.toHaveBeenCalled()
  })
})
