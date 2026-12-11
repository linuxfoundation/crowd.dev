import type { Logger } from '@crowd/logging'
import type { RedisClient } from '@crowd/redis'

import type { IPooledToken } from '../http/client'
import {
  ConnectorError,
  ProviderAccessDeniedError,
  ProviderAuthError,
  RateLimitError,
} from '../http/errors'

export const PROBE_STALENESS_MS = 90_000
const TOKEN_EXPIRY_MARGIN_MS = 120_000
export const MINT_RETRY_DELAY_MS = 300_000
const TRANSIENT_MINT_ERROR_CLASSES = new Set(['provider.unavailable', 'provider.rate_limit'])

export interface BudgetSnapshot {
  limit: number
  remaining: number
  resetAt: Date
}

export type BudgetProbe = (platform: string, token: IPooledToken) => Promise<BudgetSnapshot | null>

export type TokenMinter = (entryId: string) => Promise<{ token: string; expiresAt: string }>

// POC only: the probe is the single source of truth for budgets (github /rate_limit is free and
// limits are per installation, surviving token re-mints); other platforms are a later decision.
export interface TokenPoolOptions {
  probeBudget?: BudgetProbe
  mintToken?: TokenMinter
  log?: Logger
}

export interface ITokenPoolUsage {
  tokenIds: string[]
  borrowedToken: boolean
  mintedTokenCount: number
}

export interface TokenPool {
  usage(): ITokenPoolUsage
  acquire(preferredEntryId?: string, group?: string): Promise<IPooledToken>
  hasHeadroom(estimate: number): Promise<boolean>
  park(entryId: string, resumeAt: Date): Promise<void>
  invalidate(entryId: string): Promise<void>
  quarantine(entryId: string): Promise<void>
  seed(entryIds: string[], groups?: Record<string, string[]>): Promise<void>
  needsSeed(maxAgeMs: number, group?: string): Promise<boolean>
  earliestResumeAt(): Promise<Date | null>
}

interface IEntryState {
  token?: string
  tokenExpiresAtMs?: number
  parkedUntil?: string
  quarantined?: boolean
}

type EntryStateUpdate = { [K in keyof IEntryState]?: IEntryState[K] | null }

interface ITokenResolution {
  token: string | null
  mintRetryAt?: Date
}

// atomic get-merge-set per entry; JSON null in the update deletes the field
const MERGE_ENTRY_STATE_SCRIPT = `
local json = redis.call('HGET', KEYS[1], ARGV[1])
if not json then
  return 0
end
local state = cjson.decode(json)
local update = cjson.decode(ARGV[2])
for field, value in pairs(update) do
  if value == cjson.null then
    state[field] = nil
  else
    state[field] = value
  end
end
redis.call('HSET', KEYS[1], ARGV[1], cjson.encode(state))
return 1
`

interface IBucket {
  limit: number
  remaining: number
  resetAtMs: number
  probedAtMs: number
}

export function createTokenPool(
  redis: RedisClient,
  platform: string,
  options?: TokenPoolOptions,
): TokenPool {
  const entriesKey = `connectors:pool:${platform}:entries`
  const lruKey = `connectors:pool:${platform}:lru`
  const seededAtKey = `connectors:pool:${platform}:seededAt`
  const groupsKey = `connectors:pool:${platform}:groups`
  const log = options?.log

  const loggedSkips = new Set<string>()
  let lastAcquiredEntryId: string | null = null
  const acquiredEntryIds = new Set<string>()
  let borrowedToken = false
  let mintedTokenCount = 0

  function logSkip(entryId: string, reason: string, fields: Record<string, unknown> = {}): void {
    const key = `${entryId}:${reason}`
    if (!log || loggedSkips.has(key)) {
      return
    }
    loggedSkips.add(key)
    const skip = { event: 'pool_entry_skipped', entryId, reason, ...fields }
    if (reason === 'quarantined') {
      log.debug(skip, 'pool entry skipped')
    } else {
      log.info(skip, 'pool entry skipped')
    }
  }

  function recordAcquired(entryId: string, preferredEntryId?: string): void {
    const borrowed = preferredEntryId ? entryId !== preferredEntryId : false
    acquiredEntryIds.add(entryId)
    borrowedToken = borrowedToken || borrowed
    if (!log || lastAcquiredEntryId === entryId) {
      return
    }
    lastAcquiredEntryId = entryId
    log.debug(
      {
        event: 'pool_token_acquired',
        entryId,
        preferredEntryId,
        borrowed,
      },
      'pool token acquired',
    )
  }
  const bucketKey = (entryId: string) => `connectors:pool:${platform}:budget:${entryId}`

  async function readStates(): Promise<Map<string, IEntryState>> {
    const raw = await redis.hGetAll(entriesKey)
    const states = new Map<string, IEntryState>()
    for (const [id, json] of Object.entries(raw)) {
      states.set(id, JSON.parse(json) as IEntryState)
    }
    return states
  }

  async function readGroup(group: string): Promise<Set<string> | null> {
    const json = await redis.hGet(groupsKey, group)
    return json ? new Set(JSON.parse(json) as string[]) : null
  }

  function isHealthy(state: IEntryState, nowMs: number): boolean {
    if (state.quarantined) {
      return false
    }
    if (state.parkedUntil && new Date(state.parkedUntil).getTime() > nowMs) {
      return false
    }
    return true
  }

  function usableToken(state: IEntryState, nowMs: number): string | null {
    if (!state.token || !state.tokenExpiresAtMs) {
      return null
    }
    if (state.tokenExpiresAtMs - TOKEN_EXPIRY_MARGIN_MS <= nowMs) {
      return null
    }
    return state.token
  }

  function earliestParkedUntil(states: Map<string, IEntryState>, nowMs: number): Date | null {
    let earliest: Date | null = null
    for (const state of states.values()) {
      if (state.quarantined || !state.parkedUntil) {
        continue
      }
      const parkedUntil = new Date(state.parkedUntil)
      if (parkedUntil.getTime() <= nowMs) {
        continue
      }
      if (!earliest || parkedUntil < earliest) {
        earliest = parkedUntil
      }
    }
    return earliest
  }

  async function updateState(entryId: string, update: EntryStateUpdate): Promise<void> {
    await redis.eval(MERGE_ENTRY_STATE_SCRIPT, {
      keys: [entriesKey],
      arguments: [entryId, JSON.stringify(update)],
    })
  }

  async function ensureUsableToken(
    entryId: string,
    state: IEntryState,
    nowMs: number,
  ): Promise<ITokenResolution> {
    const cached = usableToken(state, nowMs)
    if (cached) {
      return { token: cached }
    }
    const mint = options?.mintToken
    if (!mint) {
      return { token: null }
    }
    try {
      const { token, expiresAt } = await mint(entryId)
      await updateState(entryId, { token, tokenExpiresAtMs: new Date(expiresAt).getTime() })
      mintedTokenCount += 1
      log?.debug({ event: 'pool_token_minted', entryId, expiresAt }, 'pool token minted')
      return { token }
    } catch (err) {
      if (err instanceof ConnectorError) {
        if (err.errorClass === 'provider.auth' || err.errorClass === 'provider.contract') {
          await updateState(entryId, { quarantined: true })
          log?.warn(
            {
              event: 'pool_entry_quarantined',
              entryId,
              errorClass: err.errorClass,
              errMsg: err.message,
            },
            'pool entry quarantined on mint failure',
          )
          return { token: null }
        }
        log?.warn(
          { event: 'pool_mint_failed', entryId, errorClass: err.errorClass, errMsg: err.message },
          'token mint failed, skipping entry',
        )
        if (!TRANSIENT_MINT_ERROR_CLASSES.has(err.errorClass)) {
          return { token: null }
        }
        return {
          token: null,
          mintRetryAt: new Date(
            Math.max(err.options?.resumeAt?.getTime() ?? 0, Date.now() + MINT_RETRY_DELAY_MS),
          ),
        }
      }
      throw err
    }
  }

  async function readBucket(entryId: string): Promise<IBucket | null> {
    const raw = await redis.hGetAll(bucketKey(entryId))
    if (!raw.probedAt) {
      return null
    }
    return {
      limit: Number(raw.limit),
      remaining: Number(raw.remaining),
      resetAtMs: Number(raw.resetAt),
      probedAtMs: Number(raw.probedAt),
    }
  }

  function needsProbe(bucket: IBucket | null, nowMs: number): boolean {
    return !bucket || nowMs - bucket.probedAtMs > PROBE_STALENESS_MS || nowMs >= bucket.resetAtMs
  }

  async function loadBucket(
    probe: BudgetProbe,
    entryId: string,
    token: string | null,
    nowMs: number,
  ): Promise<IBucket | null> {
    const bucket = await readBucket(entryId)
    if (!needsProbe(bucket, nowMs)) {
      return bucket
    }
    if (!token) {
      return null
    }
    const snapshot = await probe(platform, { id: entryId, value: token })
    if (!snapshot) {
      return null
    }
    const probed = {
      limit: snapshot.limit,
      remaining: snapshot.remaining,
      resetAtMs: snapshot.resetAt.getTime(),
      probedAtMs: nowMs,
    }
    await redis.hSet(bucketKey(entryId), {
      limit: String(probed.limit),
      remaining: String(probed.remaining),
      resetAt: String(probed.resetAtMs),
      probedAt: String(probed.probedAtMs),
    })
    return probed
  }

  return {
    usage(): ITokenPoolUsage {
      return { tokenIds: [...acquiredEntryIds], borrowedToken, mintedTokenCount }
    },

    async acquire(preferredEntryId?: string, group?: string): Promise<IPooledToken> {
      const nowMs = Date.now()
      const members = group ? ((await readGroup(group)) ?? new Set<string>()) : null
      const states = new Map(
        [...(await readStates())].filter(([id]) => !members || members.has(id)),
      )
      const lruOrder = await redis.zRange(lruKey, 0, -1)
      const ordered =
        preferredEntryId && states.has(preferredEntryId)
          ? [preferredEntryId, ...lruOrder.filter((id) => id !== preferredEntryId)]
          : lruOrder
      const probe = options?.probeBudget
      let earliestBudgetResetAt: Date | null = null
      let earliestMintRetryAt: Date | null = null
      for (const id of ordered) {
        const state = states.get(id)
        if (!state) {
          continue
        }
        if (state.quarantined) {
          logSkip(id, 'quarantined')
          continue
        }
        if (state.parkedUntil && new Date(state.parkedUntil).getTime() > nowMs) {
          logSkip(id, 'parked', { parkedUntil: state.parkedUntil })
          continue
        }
        const resolution = await ensureUsableToken(id, state, nowMs)
        if (!resolution.token) {
          earliestMintRetryAt = earliestDate([earliestMintRetryAt, resolution.mintRetryAt ?? null])
          continue
        }
        const token = resolution.token
        if (probe) {
          const bucket = await loadBucket(probe, id, token, nowMs)
          if (bucket && bucket.remaining <= 0) {
            const resetAt = new Date(bucket.resetAtMs)
            if (!earliestBudgetResetAt || resetAt < earliestBudgetResetAt) {
              earliestBudgetResetAt = resetAt
            }
            logSkip(id, 'budget_exhausted', { resetAt })
            continue
          }
          if (bucket) {
            await redis.hIncrBy(bucketKey(id), 'remaining', -1)
          }
        }
        await redis.zAdd(lruKey, { score: nowMs, value: id })
        recordAcquired(id, preferredEntryId)
        return { id, value: token }
      }
      const resumeAt = earliestDate([earliestParkedUntil(states, nowMs), earliestBudgetResetAt])
      if (resumeAt) {
        throw new RateLimitError(
          group ? `token pool exhausted for group ${group}` : 'token pool exhausted',
          { resumeAt },
        )
      }
      if (earliestMintRetryAt) {
        throw new RateLimitError('token pool has no usable token, waiting to retry a failed mint', {
          resumeAt: earliestMintRetryAt,
        })
      }
      if (group) {
        throw new ProviderAccessDeniedError(`token pool has no usable ${group} entry`)
      }
      throw new ProviderAuthError('token pool empty')
    },

    async hasHeadroom(estimate: number): Promise<boolean> {
      const probe = options?.probeBudget
      if (!probe) {
        return true
      }
      const nowMs = Date.now()
      const states = await readStates()
      const healthy = [...states.entries()].filter(([, state]) => isHealthy(state, nowMs))
      if (healthy.length === 0) {
        return states.size === 0
      }
      let pooledRemaining = 0
      for (const [id, state] of healthy) {
        const bucket = await loadBucket(probe, id, usableToken(state, nowMs), nowMs)
        if (!bucket) {
          return true
        }
        pooledRemaining += bucket.remaining
        if (pooledRemaining >= estimate) {
          return true
        }
      }
      return false
    },

    async park(entryId: string, resumeAt: Date): Promise<void> {
      await updateState(entryId, { parkedUntil: resumeAt.toISOString() })
    },

    async invalidate(entryId: string): Promise<void> {
      await updateState(entryId, { token: null, tokenExpiresAtMs: null })
    },

    // POC only: quarantined entries are kept for inspection and never revived automatically
    async quarantine(entryId: string): Promise<void> {
      await updateState(entryId, { quarantined: true })
    },

    async seed(entryIds: string[], groups: Record<string, string[]> = {}): Promise<void> {
      if (entryIds.length === 0) {
        return
      }
      const multi = redis.multi()
      for (const id of entryIds) {
        multi.hSetNX(entriesKey, id, '{}')
        multi.zAdd(lruKey, { score: 0, value: id }, { NX: true })
      }
      for (const [group, memberIds] of Object.entries(groups)) {
        multi.hSet(groupsKey, group, JSON.stringify(memberIds))
      }
      multi.set(seededAtKey, String(Date.now()))
      await multi.exec()
    },

    async needsSeed(maxAgeMs: number, group?: string): Promise<boolean> {
      const seededAt = await redis.get(seededAtKey)
      if (!seededAt || Date.now() - Number(seededAt) > maxAgeMs) {
        return true
      }
      return group ? (await readGroup(group)) === null : false
    },

    async earliestResumeAt(): Promise<Date | null> {
      const states = await readStates()
      return earliestParkedUntil(states, Date.now())
    },
  }
}

function earliestDate(dates: (Date | null)[]): Date | null {
  return dates.reduce<Date | null>(
    (earliest, date) => (date && (!earliest || date < earliest) ? date : earliest),
    null,
  )
}
