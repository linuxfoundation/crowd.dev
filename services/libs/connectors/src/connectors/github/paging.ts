import type { Logger } from '@crowd/logging'

import type { ConnectorError } from '../../http/errors'
import { ProviderUnavailableError } from '../../http/errors'
import { GithubResourceLimitError } from './gql'

export interface CoveredWindow {
  confirmedThrough: string
  coveredUntil: string
}

export interface GithubWatermark {
  phase: 'backfill' | 'incremental'
  since: string | null
  cursor: string | null
  coveredWindows: CoveredWindow[]
  processed: Record<string, string>
}

export const PAGE_SIZE = 100
// GitHub GraphQL silently omits timeline/connection items from heavy nodes(ids:) batches
// (no error, pageInfo claims completeness) — fetch per item, bounded by this concurrency.
export const ITEM_FETCH_CONCURRENCY = 5

const MIN_PAGE_SIZE = 5
const SHRUNK_PAGE_MAX_ATTEMPTS = 2
// One request may take 571s in the worst case (http/client.ts). A shrunk fetch takes up
// to 121s, so shrinking stops 450s into a page to keep the page inside that same bound.
const SHRINK_WINDOW_MS = 450_000

export type PageFetcher = <T>(
  fetchPage: (first: number, maxAttempts?: number) => Promise<T>,
) => Promise<T>

function isTooHeavyPage(err: unknown): err is ConnectorError {
  return (
    err instanceof GithubResourceLimitError ||
    (err instanceof ProviderUnavailableError && (err.options?.status ?? 0) >= 500)
  )
}

// A page GitHub answers with a 5xx or a resource-limit error fails again at the same size.
export function shrinkingPageFetcher(log: Logger): PageFetcher {
  let first = PAGE_SIZE
  let maxAttempts: number | undefined
  return async (fetchPage) => {
    const startedAt = Date.now()
    for (;;) {
      try {
        return await fetchPage(first, maxAttempts)
      } catch (err) {
        const smaller = Math.floor(first / 2)
        const canShrink = smaller >= MIN_PAGE_SIZE && Date.now() - startedAt <= SHRINK_WINDOW_MS
        if (!isTooHeavyPage(err) || !canShrink) {
          throw err
        }
        log.warn(
          { first, smaller, reason: err.message },
          'github page too heavy, retrying with a smaller page',
        )
        first = smaller
        maxAttempts = SHRUNK_PAGE_MAX_ATTEMPTS
      }
    }
  }
}

function readCoveredWindows(raw: Record<string, unknown>): CoveredWindow[] {
  if (Array.isArray(raw.coveredWindows)) {
    return raw.coveredWindows.filter(
      (w): w is CoveredWindow =>
        typeof w === 'object' &&
        w !== null &&
        typeof (w as CoveredWindow).confirmedThrough === 'string' &&
        typeof (w as CoveredWindow).coveredUntil === 'string',
    )
  }
  // legacy single-window watermark, carried over so existing units keep their progress
  if (typeof raw.confirmedThrough === 'string' && typeof raw.coveredUntil === 'string') {
    return [{ confirmedThrough: raw.confirmedThrough, coveredUntil: raw.coveredUntil }]
  }
  return []
}

function readProcessed(raw: Record<string, unknown>): Record<string, string> {
  if (typeof raw.processed !== 'object' || raw.processed === null || Array.isArray(raw.processed)) {
    return {}
  }
  return Object.fromEntries(
    Object.entries(raw.processed).filter(
      (entry): entry is [string, string] => typeof entry[1] === 'string',
    ),
  )
}

export function readWatermark(raw: Record<string, unknown> | null): GithubWatermark {
  if (raw && (raw.phase === 'backfill' || raw.phase === 'incremental')) {
    return {
      phase: raw.phase,
      since: typeof raw.since === 'string' ? raw.since : null,
      cursor: typeof raw.cursor === 'string' ? raw.cursor : null,
      coveredWindows: readCoveredWindows(raw),
      processed: readProcessed(raw),
    }
  }
  return {
    phase: 'backfill',
    since: null,
    cursor: null,
    coveredWindows: [],
    processed: {},
  }
}

export function parseRepoChannel(channelName: string): { owner: string; repo: string } {
  const path = channelName.replace(/^https:\/\/github\.com\//, '').replace(/\/+$/, '')
  const parts = path.split('/')
  if (parts.length !== 2 || !parts[0] || !parts[1]) {
    throw new Error(`invalid github repo channel name: ${channelName}`)
  }
  return { owner: parts[0], repo: parts[1] }
}
