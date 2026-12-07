import { SegmentStatus } from '@crowd/types'

export const STATUSES_HIDDEN_ON_INSIGHTS = new Set<string>([
  SegmentStatus.FORMATION,
  SegmentStatus.PROSPECT,
])

const STATUSES_SHOWN_ON_INSIGHTS = new Set<string>([SegmentStatus.ACTIVE, SegmentStatus.ARCHIVED])

export function becomesVisibleOnStatusChange(
  statusInCdp: string | null,
  statusInPcc: string | null,
): boolean {
  return (
    !!statusInCdp &&
    !!statusInPcc &&
    STATUSES_HIDDEN_ON_INSIGHTS.has(statusInCdp) &&
    STATUSES_SHOWN_ON_INSIGHTS.has(statusInPcc)
  )
}
