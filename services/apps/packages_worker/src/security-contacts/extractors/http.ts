import { getServiceChildLogger } from '@crowd/logging'

const log = getServiceChildLogger('security-contacts:http')

// crates.io rejects requests without a descriptive User-Agent (HTTP 403); harmless elsewhere.
// https://crates.io/policies#crawlers
export function registryHeaders(userAgent: string): Record<string, string> {
  return { 'User-Agent': userAgent }
}

// Genuinely-absent/not-determinable → null body; every other non-200 throws so the pipeline
// preserves existing data instead of wiping it. 422 covers GitHub's PVR "can't determine".
const ABSENT_STATUSES = new Set([404, 410, 422, 451])

// Retried in-process (honoring Retry-After) so a brief throttle doesn't cost a whole cadence.
const RATE_LIMIT_STATUSES = new Set([429, 503])
const MAX_RATE_LIMIT_RETRIES = 3

// A registry throttling event hits every in-flight request at once (batch concurrency is ~100),
// so waits are logged at most once per host per interval to keep visibility without the burst.
const RATE_LIMIT_LOG_INTERVAL_MS = 10_000
const lastRateLimitLogAt = new Map<string, number>()

function logRateLimitWait(url: string, status: number, attempt: number, waitMs: number): void {
  let host: string
  try {
    host = new URL(url).hostname
  } catch {
    host = url
  }
  const now = Date.now()
  if ((lastRateLimitLogAt.get(host) ?? 0) > now - RATE_LIMIT_LOG_INTERVAL_MS) return
  lastRateLimitLogAt.set(host, now)
  log.warn({ host, status, attempt: attempt + 1, waitMs }, 'Registry rate limited — backing off')
}

async function fetchWithRetry(
  url: string,
  timeoutMs: number,
  headers: Record<string, string>,
): Promise<Response> {
  for (let attempt = 0; ; attempt++) {
    const controller = new AbortController()
    const timeoutId = setTimeout(() => controller.abort(), timeoutMs)
    let res: Response
    try {
      res = await fetch(url, { headers, signal: controller.signal })
    } finally {
      clearTimeout(timeoutId)
    }
    if (!RATE_LIMIT_STATUSES.has(res.status) || attempt >= MAX_RATE_LIMIT_RETRIES) return res
    const retryAfterSec = parseInt(res.headers.get('retry-after') ?? '0', 10)
    const waitMs = retryAfterSec ? retryAfterSec * 1000 : Math.min(30_000, 1_000 * 2 ** attempt)
    logRateLimitWait(url, res.status, attempt, waitMs)
    await new Promise((r) => setTimeout(r, waitMs))
  }
}

export const MAX_TEXT_BYTES = 1_000_000
export const MAX_LINE_LENGTH = 2_000

export async function readBodyCapped(res: Response, maxBytes: number): Promise<string> {
  const reader = res.body?.getReader()
  if (!reader) {
    return (await res.text()).slice(0, maxBytes)
  }
  const chunks: Uint8Array[] = []
  let received = 0
  for (;;) {
    const { done, value } = await reader.read()
    if (done) break
    if (value) {
      chunks.push(value)
      received += value.byteLength
      if (received >= maxBytes) {
        await reader.cancel()
        break
      }
    }
  }
  const merged = new Uint8Array(Math.min(received, maxBytes))
  let offset = 0
  for (const chunk of chunks) {
    const take = Math.min(chunk.byteLength, merged.byteLength - offset)
    if (take <= 0) break
    merged.set(chunk.subarray(0, take), offset)
    offset += take
  }
  return new TextDecoder().decode(merged)
}

export interface FetchTextResult {
  status: number
  text: string | null
}

export async function fetchText(
  url: string,
  timeoutMs: number,
  headers: Record<string, string> = {},
): Promise<FetchTextResult> {
  const res = await fetchWithRetry(url, timeoutMs, headers)
  if (res.status === 200) return { status: 200, text: await readBodyCapped(res, MAX_TEXT_BYTES) }
  if (ABSENT_STATUSES.has(res.status)) return { status: res.status, text: null }
  throw new Error(`fetchText ${url} failed: HTTP ${res.status}`)
}

export interface FetchJsonResult {
  status: number
  json: unknown | null
}

export async function fetchJson(
  url: string,
  timeoutMs: number,
  headers: Record<string, string> = {},
): Promise<FetchJsonResult> {
  const res = await fetchWithRetry(url, timeoutMs, headers)
  if (res.status === 200) return { status: 200, json: await res.json() }
  if (ABSENT_STATUSES.has(res.status)) return { status: res.status, json: null }
  throw new Error(`fetchJson ${url} failed: HTTP ${res.status}`)
}

const EMAIL_RE = /^[^@\s]+@([^@\s]+)$/
const EMAIL_GLOBAL_RE = /(?<![A-Za-z0-9._%+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}/g

export function isEmail(value: string): boolean {
  const domain = EMAIL_RE.exec(value.trim())?.[1]
  if (!domain) return false
  const dot = domain.indexOf('.', 1)
  return dot !== -1 && dot < domain.length - 1
}

// Pulls all email addresses out of free-form strings like "Name <a@b.com>, Name2 <c@d.com>".
export function extractEmails(value: string): string[] {
  return value.match(EMAIL_GLOBAL_RE) ?? []
}

/** Returns the login if the URL is a bare github profile (github.com/<login>), else null. */
export function githubHandleFromUrl(value: string): string | null {
  const m = value.trim().match(/^https?:\/\/github\.com\/([^/\s]+)\/?$/i)
  return m ? m[1] : null
}
