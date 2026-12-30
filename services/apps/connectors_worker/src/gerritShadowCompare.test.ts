import { beforeEach, describe, expect, it, vi } from 'vitest'

import { type INangoRecord, type INangoRecordMetadata, NangoMetadataLastAction } from '@crowd/nango'

import {
  earliestComparableWindowStart,
  fetchNangoGerritRecords,
  keepPairsInWindow,
  mergeUnitShadowRecords,
  stripGerritSnapshotFields,
  summarizeGerritComparison,
  summarizeGerritComparisonByType,
} from './gerritShadowCompare'
import { IDiffableRecord, diffShadowAgainstNango } from './shadowDiff'

const mocks = vi.hoisted(() => ({ getNangoCloudRecords: vi.fn() }))

vi.mock('@crowd/nango', async (importOriginal) => ({
  ...(await importOriginal<typeof import('@crowd/nango')>()),
  getNangoCloudRecords: mocks.getNangoCloudRecords,
}))

const CHANNEL = 'https://gerrit.example.org/q/project:demo/WidgetKit'

function changeset(
  type: string,
  overrides: Record<string, unknown> = {},
  attributeOverrides: Record<string, unknown> = {},
): IDiffableRecord {
  const data: Record<string, unknown> = {
    type,
    platform: 'gerrit',
    timestamp: '2027-01-05T10:00:00.000Z',
    sourceId: '4821',
    channel: CHANNEL,
    title: 'Add retry to widget fetcher',
    body: 'Add retry to widget fetcher\n\nChange-Id: I0a1b2c3d',
    url: 'https://gerrit.example.org/c/demo/WidgetKit/+/4821',
    isContribution: true,
    attributes: {
      id: 'I0a1b2c3d',
      number: '4821',
      project: 'demo/WidgetKit',
      branch: 'main',
      topic: 'retries',
      hashtags: ['reliability'],
      open: false,
      status: 'merged',
      createdOn: Date.parse('2027-01-05T10:00:00.000Z'),
      updatedOn: Date.parse('2027-01-07T08:30:00.000Z'),
      patchsetsCount: 3,
      submitRecords: [{ status: 'CLOSED', labels: [] }],
      allReviewers: [],
      dependsOn: [],
      ...attributeOverrides,
    },
    member: { displayName: 'Jane Doe', identities: [], attributes: { isBot: false } },
    ...overrides,
  }
  return { sourceId: String(data.sourceId), type, data }
}

function comment(overrides: Record<string, unknown> = {}): IDiffableRecord {
  const data: Record<string, unknown> = {
    type: 'changeset_comment-created',
    platform: 'gerrit',
    timestamp: '2027-01-06T12:00:00.000Z',
    sourceId: 'f00dfeed01',
    sourceParentId: '4821',
    channel: CHANNEL,
    title: 'Patch Set 2: Code-Review+1',
    body: 'Patch Set 2: Code-Review+1',
    url: 'https://gerrit.example.org/c/demo/WidgetKit/+/4821',
    isContribution: false,
    attributes: { changesetNumber: '4821', timestamp: Date.parse('2027-01-06T12:00:00.000Z') },
    ...overrides,
  }
  return { sourceId: String(data.sourceId), type: String(data.type), data }
}

function compare(shadow: IDiffableRecord[], nango: IDiffableRecord[]) {
  const mismatches = diffShadowAgainstNango(
    shadow.map(stripGerritSnapshotFields),
    nango.map(stripGerritSnapshotFields),
  )
  return {
    ...summarizeGerritComparison(mismatches, shadow, nango),
    byType: summarizeGerritComparisonByType(mismatches, shadow, nango),
  }
}

function nangoRecord(
  activity: Record<string, unknown>,
  metadata: Partial<INangoRecordMetadata> = {},
): INangoRecord {
  return {
    id: `${activity.sourceId}:${activity.type}`,
    timestamp: Date.parse(String(activity.timestamp)),
    integrationId: 'b7e1a0c2-0000-4000-8000-000000000001',
    activity,
    metadata: {
      deletedAt: null,
      lastAction: NangoMetadataLastAction.UPDATED,
      firstSeenAt: '2027-01-05T11:00:00.000Z',
      cursor: 'c1',
      lastModifiedAt: '2027-01-08T00:00:00.000Z',
      ...metadata,
    },
    rawPayload: {},
  }
}

describe('stripGerritSnapshotFields', () => {
  it('removes the title and the nine snapshot attributes from a changeset record', () => {
    const stripped = stripGerritSnapshotFields(changeset('changeset-merged'))

    expect(stripped.data).not.toHaveProperty('title')
    expect(stripped.data.attributes).toEqual({
      id: 'I0a1b2c3d',
      number: '4821',
      project: 'demo/WidgetKit',
      branch: 'main',
      createdOn: Date.parse('2027-01-05T10:00:00.000Z'),
    })
    expect(stripped.data.body).toBe('Add retry to widget fetcher\n\nChange-Id: I0a1b2c3d')
    expect(stripped.data.url).toBe('https://gerrit.example.org/c/demo/WidgetKit/+/4821')
    expect(stripped.data.channel).toBe(CHANNEL)
    expect(stripped.data.timestamp).toBe('2027-01-05T10:00:00.000Z')
  })

  it('leaves a comment record unchanged', () => {
    const record = comment()

    expect(stripGerritSnapshotFields(record)).toEqual(record)
  })
})

describe('summarizeGerritComparison', () => {
  it('passes when records differ only in snapshot fields', () => {
    const shadow = changeset('changeset-created', { title: 'Old subject' }, { status: 'new' })
    const nango = changeset('changeset-created')

    const summary = compare([shadow], [nango])

    expect(summary.otherFieldMismatch).toEqual({})
    expect(summary.pass).toBe(true)
  })

  it('fails on a channel that differs only in case, and splits the result per type', () => {
    const shadow = [changeset('changeset-created'), changeset('changeset-merged')]
    const nango = [
      changeset('changeset-created', { channel: CHANNEL.toLowerCase() }),
      changeset('changeset-merged'),
    ]

    const summary = compare(shadow, nango)

    expect(summary.channelMismatch).toBe(1)
    expect(summary.samples.channelMismatch).toEqual(['changeset-created::4821'])
    expect(summary.pass).toBe(false)
    expect(Object.keys(summary.byType)).toEqual(['changeset-created', 'changeset-merged'])
    expect(summary.byType['changeset-created'].channelMismatch).toBe(1)
    expect(summary.byType['changeset-created'].pass).toBe(false)
    expect(summary.byType['changeset-merged'].channelMismatch).toBe(0)
    expect(summary.byType['changeset-merged'].pass).toBe(true)
  })

  it('fails on a changeset-created timestamp one second off', () => {
    const shadow = changeset('changeset-created')
    const nango = changeset('changeset-created', { timestamp: '2027-01-05T10:00:01.000Z' })

    const summary = compare([shadow], [nango])

    expect(summary.timestampMismatch).toBe(1)
    expect(summary.abandonedFallbackTimestampMismatch).toBe(0)
    expect(summary.pass).toBe(false)
  })

  it('excuses an abandoned timestamp only when both sides sit on their own updated time', () => {
    const shadowFallback = changeset(
      'changeset-abandoned',
      { timestamp: '2027-01-06T09:00:00.000Z' },
      { updatedOn: Date.parse('2027-01-06T09:00:00.000Z') },
    )
    const shadowFirstAbandon = changeset('changeset-abandoned', {
      timestamp: '2027-01-06T09:00:00.000Z',
    })
    const nango = changeset('changeset-abandoned', { timestamp: '2027-01-07T08:30:00.000Z' })

    const excused = compare([shadowFallback], [nango])
    const blocked = compare([shadowFirstAbandon], [nango])

    expect(excused.abandonedFallbackTimestampMismatch).toBe(1)
    expect(excused.samples.abandonedFallbackTimestampMismatch).toEqual([
      'changeset-abandoned::4821',
    ])
    expect(excused.timestampMismatch).toBe(0)
    expect(excused.pass).toBe(true)
    expect(blocked.abandonedFallbackTimestampMismatch).toBe(0)
    expect(blocked.timestampMismatch).toBe(1)
    expect(blocked.pass).toBe(false)
  })

  it('fails when a nango record is missing in shadow, and only reports shadow-only records', () => {
    const nangoOnly = comment({ sourceId: 'abc123' })
    const shadowOnly = comment({ sourceId: 'def456' })

    const summary = compare([shadowOnly], [nangoOnly])

    expect(summary.missingInShadow).toBe(1)
    expect(summary.missingInNango).toBe(1)
    expect(summary.pass).toBe(false)
    expect(compare([shadowOnly, nangoOnly], [nangoOnly]).pass).toBe(true)
    expect(compare([shadowOnly], [])).toMatchObject({
      missingInNango: 1,
      nothingToCompare: true,
      pass: false,
      byType: { 'changeset_comment-created': { nothingToCompare: true, pass: false } },
    })
  })

  it('counts other field mismatches by field and caps samples at five keys', () => {
    const shadow = Array.from({ length: 6 }, (_, i) => comment({ sourceId: `m${i}`, body: 'a' }))
    const nango = Array.from({ length: 6 }, (_, i) => comment({ sourceId: `m${i}`, body: 'b' }))

    const summary = compare(shadow, nango)

    expect(summary.otherFieldMismatch).toEqual({ body: 6 })
    expect(summary.samples.otherFieldMismatch.body).toHaveLength(5)
    expect(summary.pass).toBe(true)
  })
})

describe('fetchNangoGerritRecords', () => {
  const windowStart = new Date('2027-01-04T00:00:00.000Z')

  beforeEach(() => {
    mocks.getNangoCloudRecords.mockReset()
  })

  it('reads every page modified since the start, keeps every live record and drops deleted ones', async () => {
    const lateModified = nangoRecord(changeset('changeset-created').data, {
      lastModifiedAt: '2027-01-30T00:00:00.000Z',
    })
    const beforeWindow = nangoRecord(comment({ timestamp: '2027-01-03T23:59:59.999Z' }).data)
    const inWindow = nangoRecord(comment({ sourceId: 'beef02' }).data)
    const deleted = nangoRecord(comment({ sourceId: 'dead03' }).data, {
      deletedAt: '2027-01-08T00:00:00.000Z',
      lastAction: NangoMetadataLastAction.DELETED,
    })
    const atWindowEnd = nangoRecord(comment({ timestamp: '2027-01-10T00:00:00.000Z' }).data)
    mocks.getNangoCloudRecords
      .mockResolvedValueOnce({ records: [lateModified, beforeWindow], nextCursor: 'page-2' })
      .mockResolvedValueOnce({ records: [inWindow, deleted, atWindowEnd] })

    const records = await fetchNangoGerritRecords('conn-1', 'Changeset', windowStart)

    expect(records.map((r) => `${r.type}::${r.sourceId}`)).toEqual([
      'changeset-created::4821',
      'changeset_comment-created::f00dfeed01',
      'changeset_comment-created::beef02',
      'changeset_comment-created::f00dfeed01',
    ])
    expect(records[0].data).toEqual(lateModified.activity)
    expect(mocks.getNangoCloudRecords).toHaveBeenNthCalledWith(
      1,
      'gerrit',
      'conn-1',
      'Changeset',
      undefined,
      undefined,
      '2027-01-04T00:00:00.000Z',
    )
    expect(mocks.getNangoCloudRecords).toHaveBeenNthCalledWith(
      2,
      'gerrit',
      'conn-1',
      'Changeset',
      'page-2',
      undefined,
      '2027-01-04T00:00:00.000Z',
    )
  })

  it('fails on a record without an activity key', async () => {
    mocks.getNangoCloudRecords.mockResolvedValueOnce({
      records: [nangoRecord({ timestamp: '2027-01-05T10:00:00.000Z', type: 'changeset-created' })],
    })

    await expect(fetchNangoGerritRecords('conn-1', 'Changeset', windowStart)).rejects.toThrow(
      /without type or sourceId/,
    )
  })
})

describe('keepPairsInWindow', () => {
  it('keeps both sides of a pair when one timestamp is in the window, so an edge drift fails', () => {
    const shadowInside = changeset('changeset-created', { timestamp: '2027-01-09T23:59:59.000Z' })
    const nangoOutside = changeset('changeset-created', { timestamp: '2027-01-10T00:00:01.000Z' })
    const bothOutside = comment({ timestamp: '2027-01-10T06:00:00.000Z' })

    const kept = keepPairsInWindow(
      { shadow: [shadowInside, bothOutside], nango: [nangoOutside, bothOutside] },
      new Date('2027-01-04T00:00:00.000Z'),
      new Date('2027-01-10T00:00:00.000Z'),
    )

    expect(kept).toEqual({ shadow: [shadowInside], nango: [nangoOutside] })
    expect(compare(kept.shadow, kept.nango)).toMatchObject({
      timestampMismatch: 1,
      missingInNango: 0,
      pass: false,
    })
  })
})

describe('mergeUnitShadowRecords', () => {
  it('refuses a key that two units both hold, naming the key and both units', () => {
    const record = comment()

    expect(
      mergeUnitShadowRecords([
        { unitId: 'unit-a', records: [record] },
        { unitId: 'unit-b', records: [comment({ sourceId: 'other' })] },
      ]),
    ).toHaveLength(2)
    expect(() =>
      mergeUnitShadowRecords([
        { unitId: 'unit-a', records: [record] },
        { unitId: 'unit-b', records: [record] },
      ]),
    ).toThrow('shadow record changeset_comment-created::f00dfeed01 is in units unit-a and unit-b')
  })
})

describe('earliestComparableWindowStart', () => {
  it('is the initial updatedAfter of the newest unit, and refuses no units or a bad date', () => {
    const start = earliestComparableWindowStart([
      { createdAt: '2027-01-03 12:00:00+00' },
      { createdAt: '2027-01-05T06:00:00.000Z' },
    ])

    expect(start.toISOString()).toBe('2027-01-03T06:00:00.000Z')
    expect(() => earliestComparableWindowStart([])).toThrow(/no sync units/)
    expect(() => earliestComparableWindowStart([{ createdAt: 'not a date' }])).toThrow(
      'sync unit createdAt is not a date: not a date',
    )
  })
})
