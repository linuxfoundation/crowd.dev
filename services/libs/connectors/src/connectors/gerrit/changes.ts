import type { Logger } from '@crowd/logging'

import { ProviderContractError } from '../../http/errors'
import { formatGerritQueryDate, parseGerritTimestamp } from './channel'
import type { GerritDeps } from './deps'
import { gerritGet } from './http'
import type { GerritChangeInfo } from './types'

export const GERRIT_CHANGE_OPTIONS = [
  'ALL_REVISIONS',
  'ALL_COMMITS',
  'DETAILED_LABELS',
  'MESSAGES',
] as const

const PAGE_SIZE = 100
const SECOND_MS = 1000
const MAX_CHANGES_READ_IN_SECOND = 500

export interface GerritChangeCursor {
  second: Date
  readInSecond: number[]
}

export interface GerritChangeWindow {
  updatedAfter: Date
  cursor?: GerritChangeCursor
}

export interface GerritWalkedChange {
  change: GerritChangeInfo
  cursor: GerritChangeCursor
}

// Offsets would skip a row whenever a change already read leaves the result mid-walk, so each query
// starts at 0 below the cursor second and excludes the changes of that second already read.
export async function* listChangesInWindow(
  deps: GerritDeps,
  window: GerritChangeWindow,
  log: Logger,
): AsyncGenerator<GerritWalkedChange[]> {
  let cursor = window.cursor
  for (;;) {
    const page = await gerritGet<GerritChangeInfo[]>(
      deps.http,
      deps.host,
      '/changes/',
      {
        q: changeQuery(deps.project, window.updatedAfter, cursor),
        o: [...GERRIT_CHANGE_OPTIONS],
        n: PAGE_SIZE,
        start: 0,
      },
      log,
    )
    assertChangesOfProject(page, deps.project)
    if (page.length === 0) {
      return
    }
    const walked = page.map((change) => {
      cursor = cursorAfter(cursor, change, deps.project)
      return { change, cursor }
    })
    yield walked
    if (!page[page.length - 1]._more_changes) {
      return
    }
  }
}

// Gerrit timestamps are whole seconds but before: compares milliseconds: the bound is the last
// millisecond of the cursor second, so every change of that second stays in the result.
function changeQuery(
  project: string,
  updatedAfter: Date,
  cursor: GerritChangeCursor | undefined,
): string {
  const after = `project:${project} after:"${formatGerritQueryDate(updatedAfter)}"`
  if (!cursor) {
    return after
  }
  const excluded = cursor.readInSecond.map((number) => ` -change:${number}`).join('')
  return `${after} before:"${formatEndOfSecond(cursor.second)}"${excluded}`
}

function formatEndOfSecond(second: Date): string {
  return formatGerritQueryDate(second).replace(' +0000', '.999 +0000')
}

function cursorAfter(
  cursor: GerritChangeCursor | undefined,
  change: GerritChangeInfo,
  project: string,
): GerritChangeCursor {
  const second = wholeSecondOf(change)
  if (!cursor || second.getTime() < cursor.second.getTime()) {
    return { second, readInSecond: [change._number] }
  }
  if (second.getTime() > cursor.second.getTime()) {
    throw new ProviderContractError(
      `gerrit returned change ${change._number} of ${project} updated at ${change.updated}, ` +
        `after the bound ${cursor.second.toISOString()}`,
    )
  }
  const readInSecond = [...cursor.readInSecond, change._number]
  if (readInSecond.length > MAX_CHANGES_READ_IN_SECOND) {
    throw new ProviderContractError(
      `gerrit project ${project} has ${readInSecond.length} changes updated in the second ` +
        `${second.toISOString()}, more than the ${MAX_CHANGES_READ_IN_SECOND} the walk can exclude`,
    )
  }
  return { second, readInSecond }
}

function wholeSecondOf(change: GerritChangeInfo): Date {
  const updated = Date.parse(parseGerritTimestamp(change.updated))
  return new Date(Math.floor(updated / SECOND_MS) * SECOND_MS)
}

function assertChangesOfProject(
  page: unknown,
  project: string,
): asserts page is GerritChangeInfo[] {
  if (!Array.isArray(page)) {
    throw new ProviderContractError(`gerrit change list of ${project} is not an array`)
  }
  const strangerIndex = page.findIndex((change: GerritChangeInfo) => change?.project !== project)
  if (strangerIndex >= 0) {
    const stranger: GerritChangeInfo | null = page[strangerIndex]
    throw new ProviderContractError(
      `gerrit returned change ${stranger?._number} of ${stranger?.project} for project ${project}`,
    )
  }
}
