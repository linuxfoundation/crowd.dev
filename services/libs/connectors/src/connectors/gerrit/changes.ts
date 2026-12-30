import type { Logger } from '@crowd/logging'

import { ProviderContractError } from '../../http/errors'
import { formatGerritQueryDate } from './channel'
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

export async function* listChangesInWindow(
  deps: GerritDeps,
  window: GerritChangeWindow,
  log: Logger,
): AsyncGenerator<GerritChangeInfo[]> {
  const q = changeQuery(deps.project, window)
  let start = 0
  for (;;) {
    const page = await gerritGet<GerritChangeInfo[]>(
      deps.http,
      deps.host,
      '/changes/',
      { q, o: [...GERRIT_CHANGE_OPTIONS], n: PAGE_SIZE, start },
      log,
    )
    assertChangesOfProject(page, deps.project)
    if (page.length > 0) {
      yield page
    }
    if (!page[page.length - 1]?._more_changes) {
      return
    }
    start += page.length
  }
}

function changeQuery(project: string, { updatedAfter, updatedBefore }: GerritChangeWindow): string {
  const after = `project:${project} after:"${formatGerritQueryDate(updatedAfter)}"`
  return updatedBefore
    ? `${after} before:"${formatGerritQueryDate(nextWholeSecond(updatedBefore))}"`
    : after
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
