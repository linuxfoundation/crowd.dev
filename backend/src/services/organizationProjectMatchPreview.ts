import { SegmentData, SegmentType } from '@crowd/types'

const TOPMOST_FIRST: SegmentType[] = [
  SegmentType.PROJECT_GROUP,
  SegmentType.PROJECT,
  SegmentType.SUB_PROJECT,
]

function levelRank(type: SegmentType): number {
  const rank = TOPMOST_FIRST.indexOf(type)
  return rank === -1 ? TOPMOST_FIRST.length : rank
}

export function topmostSegment<T extends Pick<SegmentData, 'type'>>(segments: T[]): T | undefined {
  return [...segments].sort((first, second) => levelRank(first.type) - levelRank(second.type))[0]
}

function toCsvCell(value: string): string {
  const text = value.replace(/\s+/g, ' ').trim()
  const safeInASpreadsheet = /^[=+\-@]/.test(text) ? `'${text}` : text
  return `"${safeInASpreadsheet.replace(/"/g, '""')}"`
}

export function toCsvLine(values: string[]): string {
  return values.map(toCsvCell).join(',')
}
