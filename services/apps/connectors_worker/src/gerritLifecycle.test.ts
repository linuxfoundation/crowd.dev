import { describe, expect, it } from 'vitest'

import {
  GERRIT_SYNC_NAMES,
  type GerritUnitKey,
  diffGerritRepoNames,
  gerritInitialWatermark,
  gerritWantedChannels,
  planGerritUnits,
} from './gerritLifecycle'

const ORG_URL = 'https://gerrit.example.org/r'
const alpha = 'https://gerrit.example.org/r/q/project:alpha'
const beta = 'https://gerrit.example.org/r/q/project:beta'
const gamma = 'https://gerrit.example.org/r/q/project:gamma'

const unitsOf = (channelId: string, status = 'active'): GerritUnitKey[] =>
  GERRIT_SYNC_NAMES.map((syncName) => ({
    id: `${channelId}#${syncName}`,
    channelId,
    syncName,
    status,
  }))

describe('gerritWantedChannels', () => {
  it('builds one channel per distinct repo name, in list order', () => {
    expect(
      gerritWantedChannels({ remote: { orgURL: ORG_URL, repoNames: ['a', 'b', 'a'] } }),
    ).toEqual([
      'https://gerrit.example.org/r/q/project:a',
      'https://gerrit.example.org/r/q/project:b',
    ])
  })

  it.each([
    [{}],
    [{ remote: { orgURL: ORG_URL } }],
    [{ remote: { repoNames: ['a'] } }],
    [{ remote: { orgURL: ORG_URL, repoNames: [] } }],
    [{ remote: { orgURL: ORG_URL, repoNames: ['a', ''] } }],
  ])('refuses settings without an org url and a non-empty repo list: %j', (settings) => {
    expect(() => gerritWantedChannels(settings)).toThrow(Error)
  })
})

describe('planGerritUnits', () => {
  it('creates, revives, keeps and decommissions per channel, and plans nothing once applied', () => {
    const existing: GerritUnitKey[] = [
      ...unitsOf(alpha),
      ...unitsOf(beta, 'decommissioned'),
      ...unitsOf(gamma, 'paused'),
    ]
    const plan = planGerritUnits(
      [alpha, beta, 'https://gerrit.example.org/r/q/project:delta'],
      existing,
    )

    expect(plan).toEqual({
      create: [
        { channelId: 'https://gerrit.example.org/r/q/project:delta', syncName: 'changesets' },
        {
          channelId: 'https://gerrit.example.org/r/q/project:delta',
          syncName: 'changeset-comments',
        },
      ],
      revive: [`${beta}#changesets`, `${beta}#changeset-comments`],
      decommission: [gamma],
    })

    const applied: GerritUnitKey[] = [
      ...existing.map((unit) => ({
        ...unit,
        status: plan.revive.includes(unit.id)
          ? 'active'
          : plan.decommission.includes(unit.channelId)
            ? 'decommissioned'
            : unit.status,
      })),
      ...plan.create.map((unit) => ({
        ...unit,
        id: `${unit.channelId}#${unit.syncName}`,
        status: 'active',
      })),
    ]
    expect(
      planGerritUnits([alpha, beta, 'https://gerrit.example.org/r/q/project:delta'], applied),
    ).toEqual({ create: [], revive: [], decommission: [] })
  })

  it('fills in a missing sync of a channel that already has the other one', () => {
    const [changesets] = unitsOf(alpha)
    expect(planGerritUnits([alpha], [changesets])).toEqual({
      create: [{ channelId: alpha, syncName: 'changeset-comments' }],
      revive: [],
      decommission: [],
    })
  })
})

describe('gerritInitialWatermark', () => {
  it('starts two days before now', () => {
    expect(gerritInitialWatermark(new Date('2026-12-30T12:00:00Z'))).toEqual({
      updatedAfter: '2026-12-28T12:00:00.000Z',
    })
  })
})

describe('diffGerritRepoNames', () => {
  it('compares the lists as sets, ignoring order and duplicates', () => {
    expect(diffGerritRepoNames(['a', 'b', 'a'], ['b', 'a'])).toEqual({
      onlyInSettings: [],
      onlyInNango: [],
    })
    expect(diffGerritRepoNames(['a', 'b'], ['b', 'c', 'C'])).toEqual({
      onlyInSettings: ['a'],
      onlyInNango: ['c', 'C'],
    })
  })
})
