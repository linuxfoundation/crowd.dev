import { SegmentStatus } from '@crowd/types'

const STATUSES_HIDDEN_UNTIL_CONNECTED = new Set<SegmentStatus>([
  SegmentStatus.FORMATION,
  SegmentStatus.PROSPECT,
])

export function becomesVisibleOnIntegrationConnect(
  insightsProject: { enabled: boolean },
  segment: { status: SegmentStatus } | null,
): boolean {
  return (
    !insightsProject.enabled && !!segment && STATUSES_HIDDEN_UNTIL_CONNECTED.has(segment.status)
  )
}
