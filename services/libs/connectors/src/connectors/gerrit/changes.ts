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

export interface GerritChangeWindow {
  updatedAfter: Date
  updatedBefore?: Date
}

// Pages by the update time cursor, with an offset only while a whole page shares one second:
// offset paging over a window that shrinks mid-walk would skip the row at a page boundary.
export async function* listChangesInWindow(
  deps: GerritDeps,
  window: GerritChangeWindow,
  log: Logger,
): AsyncGenerator<GerritChangeInfo[]> {
  let before = window.updatedBefore && nextWholeSecond(window.updatedBefore)
  let start = 0
  for (;;) {
    const page = await gerritGet<GerritChangeInfo[]>(
      deps.http,
      deps.host,
      '/changes/',
      {
        q: changeQuery(deps.project, window.updatedAfter, before),
        o: [...GERRIT_CHANGE_OPTIONS],
        n: PAGE_SIZE,
        start,
      },
      log,
    )
    assertChangesOfProject(page, deps.project)
    if (page.length === 0) {
      return
    }
    yield page
    if (!page[page.length - 1]._more_changes) {
      return
    }
    const nextBefore = nextWholeSecond(oldestUpdated(page))
    if (before && nextBefore.getTime() >= before.getTime()) {
      start += page.length
    } else {
      before = nextBefore
      start = 0
    }
  }
}

function changeQuery(project: string, updatedAfter: Date, before: Date | undefined): string {
  const after = `project:${project} after:"${formatGerritQueryDate(updatedAfter)}"`
  return before ? `${after} before:"${formatGerritQueryDate(before)}"` : after
}

function oldestUpdated(page: GerritChangeInfo[]): Date {
  return new Date(
    Math.min(...page.map((change) => Date.parse(parseGerritTimestamp(change.updated)))),
  )
}

// Gerrit compares before: at second precision, so the bound sits past the whole second of the
// oldest change already read: changes of that same second are read again, never skipped.
function nextWholeSecond(date: Date): Date {
  return new Date(Math.floor(date.getTime() / SECOND_MS) * SECOND_MS + SECOND_MS)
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
