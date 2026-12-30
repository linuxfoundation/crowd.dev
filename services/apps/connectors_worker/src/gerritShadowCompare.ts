import type { ISyncUnitKey } from '@crowd/data-access-layer/src/connectors'
import { GerritActivityType } from '@crowd/integrations/src/integrations/gerrit/types'
import { type INangoRecord, NangoIntegration, getNangoCloudRecords } from '@crowd/nango'

import { gerritInitialWatermark } from './gerritLifecycle'
import { type IDiffableRecord, type IShadowDiffMismatch, diffKey } from './shadowDiff'

export type GerritNangoModel = 'Changeset' | 'ChangeComment'

export const GERRIT_SNAPSHOT_FIELDS = [
  'title',
  'attributes.open',
  'attributes.status',
  'attributes.updatedOn',
  'attributes.patchsetsCount',
  'attributes.submitRecords',
  'attributes.allReviewers',
  'attributes.hashtags',
  'attributes.topic',
  'attributes.dependsOn',
] as const

const ATTRIBUTE_PREFIX = 'attributes.'
const MAX_SAMPLES = 5
export const COMPARISON_EDGE_MARGIN_MS = 24 * 60 * 60 * 1000

const CHANGESET_TYPES = new Set<string>([
  GerritActivityType.CHANGESET_CREATED,
  GerritActivityType.CHANGESET_MERGED,
  GerritActivityType.CHANGESET_ABANDONED,
])

const SNAPSHOT_TOP_LEVEL_FIELDS: string[] = GERRIT_SNAPSHOT_FIELDS.filter(
  (field) => !field.startsWith(ATTRIBUTE_PREFIX),
)
const SNAPSHOT_ATTRIBUTE_FIELDS: string[] = GERRIT_SNAPSHOT_FIELDS.filter((field) =>
  field.startsWith(ATTRIBUTE_PREFIX),
).map((field) => field.slice(ATTRIBUTE_PREFIX.length))

export interface GerritComparisonSamples {
  missingInShadow: string[]
  missingInNango: string[]
  channelMismatch: string[]
  timestampMismatch: string[]
  abandonedFallbackTimestampMismatch: string[]
  otherFieldMismatch: Record<string, string[]>
}

export interface GerritComparisonSummary {
  missingInShadow: number
  missingInNango: number
  channelMismatch: number
  timestampMismatch: number
  abandonedFallbackTimestampMismatch: number
  otherFieldMismatch: Record<string, number>
  samples: GerritComparisonSamples
  nothingToCompare: boolean
  pass: boolean
}

type CountedKind = Exclude<keyof GerritComparisonSamples, 'otherFieldMismatch'>

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
}

function withoutKeys(source: Record<string, unknown>, keys: string[]): Record<string, unknown> {
  return Object.fromEntries(Object.entries(source).filter(([key]) => !keys.includes(key)))
}

export function stripGerritSnapshotFields(record: IDiffableRecord): IDiffableRecord {
  if (!CHANGESET_TYPES.has(record.type)) {
    return record
  }
  const data = withoutKeys(record.data, SNAPSHOT_TOP_LEVEL_FIELDS)
  if (isPlainObject(data.attributes)) {
    data.attributes = withoutKeys(data.attributes, SNAPSHOT_ATTRIBUTE_FIELDS)
  }
  return { ...record, data }
}

function toDiffableNangoRecord(record: INangoRecord): IDiffableRecord {
  const activity: unknown = record.activity
  if (
    !isPlainObject(activity) ||
    typeof activity.type !== 'string' ||
    typeof activity.sourceId !== 'string'
  ) {
    throw new Error(`nango record ${record.id} has an activity without type or sourceId`)
  }
  return { sourceId: activity.sourceId, type: activity.type, data: activity }
}

function activityTimeMs(record: IDiffableRecord): number {
  const timeMs = Date.parse(String(record.data.timestamp))
  if (Number.isNaN(timeMs)) {
    throw new Error(`record ${diffKey(record)} has no valid timestamp`)
  }
  return timeMs
}

export interface ComparedRecords {
  shadow: IDiffableRecord[]
  nango: IDiffableRecord[]
}

export function keepPairsInWindow(
  records: ComparedRecords,
  windowStart: Date,
  windowEnd: Date,
): ComparedRecords {
  const isInWindow = (record: IDiffableRecord) => {
    const timeMs = activityTimeMs(record)
    return timeMs >= windowStart.getTime() && timeMs < windowEnd.getTime()
  }
  const keys = new Set(
    [...records.shadow, ...records.nango].filter(isInWindow).map((record) => diffKey(record)),
  )
  const keep = (side: IDiffableRecord[]) => side.filter((record) => keys.has(diffKey(record)))
  return { shadow: keep(records.shadow), nango: keep(records.nango) }
}

export async function fetchNangoGerritRecords(
  connectionId: string,
  model: GerritNangoModel,
  modifiedSince: Date,
): Promise<IDiffableRecord[]> {
  const modifiedAfter = modifiedSince.toISOString()
  const records: IDiffableRecord[] = []
  let cursor: string | undefined
  do {
    const page = await getNangoCloudRecords(
      NangoIntegration.GERRIT,
      connectionId,
      model,
      cursor,
      undefined,
      modifiedAfter,
    )
    for (const nangoRecord of page.records) {
      if (nangoRecord.metadata.deletedAt) {
        continue
      }
      records.push(toDiffableNangoRecord(nangoRecord))
    }
    cursor = page.nextCursor
  } while (cursor)
  return records
}

function isOnUpdatedTime(record: IDiffableRecord | undefined): boolean {
  if (record?.type !== GerritActivityType.CHANGESET_ABANDONED) {
    return false
  }
  const { attributes, timestamp } = record.data
  return isPlainObject(attributes) && Date.parse(String(timestamp)) === attributes.updatedOn
}

interface RecordPair {
  shadow: IDiffableRecord | undefined
  nango: IDiffableRecord | undefined
}

function bothTookAbandonedFallback({ shadow, nango }: RecordPair): boolean {
  return isOnUpdatedTime(shadow) && isOnUpdatedTime(nango)
}

function emptySummary(): GerritComparisonSummary {
  return {
    missingInShadow: 0,
    missingInNango: 0,
    channelMismatch: 0,
    timestampMismatch: 0,
    abandonedFallbackTimestampMismatch: 0,
    otherFieldMismatch: {},
    samples: {
      missingInShadow: [],
      missingInNango: [],
      channelMismatch: [],
      timestampMismatch: [],
      abandonedFallbackTimestampMismatch: [],
      otherFieldMismatch: {},
    },
    nothingToCompare: false,
    pass: false,
  }
}

function addSample(samples: string[], key: string): void {
  if (samples.length < MAX_SAMPLES) {
    samples.push(key)
  }
}

function count(summary: GerritComparisonSummary, kind: CountedKind, key: string): void {
  summary[kind] += 1
  addSample(summary.samples[kind], key)
}

function countOtherField(summary: GerritComparisonSummary, field: string, key: string): void {
  summary.otherFieldMismatch[field] = (summary.otherFieldMismatch[field] ?? 0) + 1
  summary.samples.otherFieldMismatch[field] ??= []
  addSample(summary.samples.otherFieldMismatch[field], key)
}

function countFieldMismatch(
  summary: GerritComparisonSummary,
  mismatch: IShadowDiffMismatch,
  pair: RecordPair,
): void {
  const key = diffKey(mismatch)
  for (const { field } of mismatch.fields ?? []) {
    if (field === 'channel') {
      count(summary, 'channelMismatch', key)
    } else if (field === 'timestamp') {
      const kind = bothTookAbandonedFallback(pair)
        ? 'abandonedFallbackTimestampMismatch'
        : 'timestampMismatch'
      count(summary, kind, key)
    } else {
      countOtherField(summary, field, key)
    }
  }
}

function byKey(records: IDiffableRecord[]): Map<string, IDiffableRecord> {
  return new Map(records.map((record) => [diffKey(record), record]))
}

export function summarizeGerritComparison(
  mismatches: IShadowDiffMismatch[],
  shadowRecords: IDiffableRecord[],
  nangoRecords: IDiffableRecord[],
): GerritComparisonSummary {
  const shadowByKey = byKey(shadowRecords)
  const nangoByKey = byKey(nangoRecords)
  const summary = emptySummary()
  for (const mismatch of mismatches) {
    switch (mismatch.kind) {
      case 'missing_in_shadow':
        count(summary, 'missingInShadow', diffKey(mismatch))
        break
      case 'missing_in_nango':
        count(summary, 'missingInNango', diffKey(mismatch))
        break
      case 'field_mismatch':
        countFieldMismatch(summary, mismatch, {
          shadow: shadowByKey.get(diffKey(mismatch)),
          nango: nangoByKey.get(diffKey(mismatch)),
        })
        break
      default:
        throw new Error(`unexpected shadow diff mismatch kind: ${mismatch.kind}`)
    }
  }
  summary.nothingToCompare = nangoRecords.length === 0
  summary.pass =
    !summary.nothingToCompare &&
    summary.missingInShadow === 0 &&
    summary.channelMismatch === 0 &&
    summary.timestampMismatch === 0
  return summary
}

export function summarizeGerritComparisonByType(
  mismatches: IShadowDiffMismatch[],
  shadowRecords: IDiffableRecord[],
  nangoRecords: IDiffableRecord[],
): Record<string, GerritComparisonSummary> {
  const types = new Set([...shadowRecords, ...nangoRecords].map((record) => record.type))
  return Object.fromEntries(
    [...types].sort().map((type) => [
      type,
      summarizeGerritComparison(
        mismatches.filter((mismatch) => mismatch.type === type),
        shadowRecords.filter((record) => record.type === type),
        nangoRecords.filter((record) => record.type === type),
      ),
    ]),
  )
}

export interface UnitShadowRecords {
  unitId: string
  records: IDiffableRecord[]
}

export function mergeUnitShadowRecords(units: UnitShadowRecords[]): IDiffableRecord[] {
  const unitIdByKey = new Map<string, string>()
  const merged: IDiffableRecord[] = []
  for (const { unitId, records } of units) {
    for (const record of records) {
      const key = diffKey(record)
      const firstUnitId = unitIdByKey.get(key)
      if (firstUnitId !== undefined) {
        throw new Error(`shadow record ${key} is in units ${firstUnitId} and ${unitId}`)
      }
      unitIdByKey.set(key, unitId)
      merged.push(record)
    }
  }
  return merged
}

function parseUnitCreatedAt(createdAt: string): Date {
  const date = new Date(createdAt)
  if (Number.isNaN(date.getTime())) {
    throw new Error(`sync unit createdAt is not a date: ${createdAt}`)
  }
  return date
}

export function earliestComparableWindowStart(units: Pick<ISyncUnitKey, 'createdAt'>[]): Date {
  if (units.length === 0) {
    throw new Error('no sync units to compare')
  }
  const initialUpdatedAfterMs = units.map((unit) =>
    Date.parse(gerritInitialWatermark(parseUnitCreatedAt(unit.createdAt)).updatedAfter),
  )
  return new Date(Math.max(...initialUpdatedAfterMs))
}
