import { describe, expect, it, vi } from 'vitest'

import type { IDeadLetteredSyncUnit } from '@crowd/data-access-layer/src/connectors'
import type { Logger } from '@crowd/logging'
import { SlackPersona } from '@crowd/slack'

import {
  ALERTED_KEY_PREFIX,
  ISyncUnitDeadLetterAlert,
  runSyncUnitDeadLetterCheck,
} from './syncUnitDeadLetter'

const DEAD_AT = new Date('2026-12-01T10:00:00.000Z')

function unit(id: string, overrides: Partial<IDeadLetteredSyncUnit> = {}): IDeadLetteredSyncUnit {
  return {
    id,
    platform: 'octolens',
    integrationId: 'anchor',
    channelId: 'cncf',
    channelName: 'cncf',
    syncName: 'mentionPoll',
    lastErrorClass: 'provider.auth',
    lastErrorMessage: 'octolens mentions request failed',
    consecutiveFailures: 5,
    lastRunAt: DEAD_AT,
    segmentName: null,
    segmentSlug: null,
    ...overrides,
  }
}

function setup(
  units: IDeadLetteredSyncUnit[],
  options: { store?: Record<string, string>; sendSucceeds?: boolean } = {},
) {
  const store = new Map(Object.entries(options.store ?? {}))
  const ttls = new Map<string, number | undefined>()
  const sent: ISyncUnitDeadLetterAlert[] = []
  const log = { warn: vi.fn() }
  const deps = {
    log: log as unknown as Logger,
    listDeadLettered: async () => units,
    getKey: async (key: string) => store.get(key) ?? null,
    setKey: async (key: string, value: string, expireAfterSeconds?: number) => {
      store.set(key, value)
      ttls.set(key, expireAfterSeconds)
    },
    sendAlert: async (alert: ISyncUnitDeadLetterAlert) => {
      sent.push(alert)
      return options.sendSucceeds ?? true
    },
  }
  return { deps, store, ttls, sent, log }
}

const text = (alert: ISyncUnitDeadLetterAlert) =>
  alert.sections.map((s) => `${s.title}\n${s.text}`).join('\n')

describe('runSyncUnitDeadLetterCheck', () => {
  it('stays quiet without dead-lettered units', async () => {
    const { deps, sent } = setup([])

    expect(await runSyncUnitDeadLetterCheck(deps)).toEqual({
      deadLettered: 0,
      alerted: 0,
      failed: false,
    })
    expect(sent).toEqual([])
  })

  it('alerts once per episode and remembers it for a week', async () => {
    const { deps, sent, store, ttls } = setup([unit('u1')])

    expect(await runSyncUnitDeadLetterCheck(deps)).toMatchObject({ alerted: 1 })
    expect(sent).toHaveLength(1)
    expect(sent[0].persona).toBe(SlackPersona.WARNING_PROPAGATOR)
    expect(sent[0].title).toBe('1 connector sync unit dead-lettered')
    expect(text(sent[0])).toContain(
      '• `octolens` `mentionPoll` on `cncf` (`u1`), no segment, 5 failures, provider.auth: `octolens mentions request failed`',
    )
    expect(text(sent[0])).toContain('"consecutiveFailures" = 0')
    expect(store.get(`${ALERTED_KEY_PREFIX}u1`)).toBe(DEAD_AT.toISOString())
    expect(ttls.get(`${ALERTED_KEY_PREFIX}u1`)).toBe(7 * 24 * 60 * 60)

    await runSyncUnitDeadLetterCheck(deps)
    expect(sent).toHaveLength(1)
  })

  it('alerts again when a revived unit dead-letters again, listing only new episodes', async () => {
    const { deps, sent } = setup(
      [
        unit('u1', { lastRunAt: new Date('2026-12-02T10:00:00.000Z') }),
        unit('u2', { platform: 'github', segmentName: 'Kubernetes', segmentSlug: 'k8s' }),
      ],
      {
        store: {
          [`${ALERTED_KEY_PREFIX}u1`]: DEAD_AT.toISOString(),
          [`${ALERTED_KEY_PREFIX}u2`]: DEAD_AT.toISOString(),
        },
      },
    )

    await runSyncUnitDeadLetterCheck(deps)

    expect(sent).toHaveLength(1)
    expect(text(sent[0])).toContain('(2 dead-lettered in total)')
    expect(text(sent[0])).toContain('`octolens`')
    expect(text(sent[0])).not.toContain('`Kubernetes`')
  })

  it('marks only the listed units, so units past the cap are named on the next run', async () => {
    const units = Array.from({ length: 22 }, (_, i) => unit(`u${i}`))
    const { deps, sent, store } = setup(units)

    expect(await runSyncUnitDeadLetterCheck(deps)).toMatchObject({ deadLettered: 22, alerted: 20 })
    expect(text(sent[0])).toContain('… and 2 more')
    expect(store.has(`${ALERTED_KEY_PREFIX}u19`)).toBe(true)
    expect(store.has(`${ALERTED_KEY_PREFIX}u20`)).toBe(false)

    expect(await runSyncUnitDeadLetterCheck(deps)).toMatchObject({ alerted: 2 })
    expect(text(sent[1])).toContain('(`u20`)')
    expect(text(sent[1])).toContain('(`u21`)')
  })

  it('marks only the units that fit the size cap, so the rest are named on the next run', async () => {
    const units = Array.from({ length: 10 }, (_, i) =>
      unit(`u${i}`, { channelName: `${'c'.repeat(400)}${i}`, lastErrorMessage: 'e'.repeat(300) }),
    )
    const { deps, sent, store } = setup(units)

    const first = await runSyncUnitDeadLetterCheck(deps)
    expect(first.alerted).toBeGreaterThan(0)
    expect(first.alerted).toBeLessThan(10)
    expect(text(sent[0])).toContain(`… and ${10 - first.alerted} more`)
    units.forEach((u, i) =>
      expect(store.has(`${ALERTED_KEY_PREFIX}${u.id}`)).toBe(i < first.alerted),
    )

    const second = await runSyncUnitDeadLetterCheck(deps)
    expect(second.alerted).toBeGreaterThan(0)
    expect(text(sent[1])).toContain(`(\`u${first.alerted}\`)`)
  })

  it('keeps no state when the alert fails to send', async () => {
    const { deps, store, log } = setup([unit('u1')], { sendSucceeds: false })

    expect(await runSyncUnitDeadLetterCheck(deps)).toMatchObject({ alerted: 0, failed: true })
    expect(store.size).toBe(0)
    expect(log.warn).toHaveBeenCalledOnce()
  })
})
