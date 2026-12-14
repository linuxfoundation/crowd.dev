import CronTime from 'cron-time-generator'

import { IS_DEV_ENV, IS_PROD_ENV } from '@crowd/common'
import { TinybirdClient } from '@crowd/database'
import {
  SlackChannel,
  SlackMessageSection,
  SlackPersona,
  sendSlackNotificationAsync,
} from '@crowd/slack'

import { IJobDefinition } from '../types'

interface TinybirdResponse<T> {
  data: T[]
}

interface CopyPipeStatusRow {
  value: number
  labels: { pipe_name: string; status: string }
}

interface BucketFreshnessRow {
  bucket: number
  snapshotId: string | null
  snapshotAgeDays: number | null
  hasYesterdayRows: number | null
  mvOldestSnapshotId: string | null
  mvNewestSnapshotId: string | null
}

const SAMPLE_SIZE = 20

const EXPECTED_BUCKETS = 3

const SERVED_LAYER_DOWNSTREAM =
  'served activityRelations buckets -> v2 member/organization aggregates -> Postgres memberSegmentsAgg/organizationSegmentsAgg (06:00 UTC sinks), member activity feed, segment metrics'
const POSTGRES_AGGREGATES_DOWNSTREAM =
  'Postgres memberSegmentsAgg/organizationSegmentsAgg (06:00/06:05 UTC sinks)'

const DOWNSTREAM: Record<string, string> = {
  activityRelations_snapshot_merger_copy_0: SERVED_LAYER_DOWNSTREAM,
  activityRelations_snapshot_merger_copy_1: SERVED_LAYER_DOWNSTREAM,
  activityRelations_snapshot_merger_copy_2: SERVED_LAYER_DOWNSTREAM,
  cdp_member_segment_aggregates_v2_copy: 'Postgres memberSegmentsAgg (06:00 UTC sink)',
  cdp_organization_segment_aggregates_v2_copy: 'Postgres organizationSegmentsAgg (06:05 UTC sink)',
  activityRelations_by_member_copy: 'member activity feed',
  cdp_segment_aggregates_changes_copy: POSTGRES_AGGREGATES_DOWNSTREAM,
  cdp_segment_aggregates_rollup_copy: POSTGRES_AGGREGATES_DOWNSTREAM,
  cdp_segment_aggregates_sent_copy: `the next day's ${POSTGRES_AGGREGATES_DOWNSTREAM} change set`,
  cdp_segment_metrics_copy_pipe: 'segment metrics sinks (09:30-09:40 UTC)',
  pull_request_analysis_incremental_copy:
    'pull_requests_analyzed -> Insights pull request metrics, health scores, leaderboards',
  issue_analysis_copy_pipe:
    'issues_analyzed -> Insights issue metrics, health scores, leaderboards',
}

function toDay(value: string | null): string | null {
  return value ? value.slice(0, 10) : null
}

function withDownstream(pipeName: string): string {
  const downstream = DOWNSTREAM[pipeName]
  return downstream ? `• \`${pipeName}\` - feeds ${downstream}` : `• \`${pipeName}\``
}

function listSection(title: string, items: string[]): SlackMessageSection {
  const shown = items.slice(0, SAMPLE_SIZE)
  const suffix = items.length > shown.length ? ` (top ${shown.length} of ${items.length})` : ''
  return { title: `${title}${suffix}`, text: shown.join('\n') }
}

const job: IJobDefinition = {
  name: 'tinybird-health-reporting',
  // Berlin time (main.ts): 18:00 trails the last daily copy (12:44 UTC, up to 2 h) year-round, and
  // monitoring_copy_pipe_executions only sees runs started since 00:00 UTC.
  cronTime: IS_DEV_ENV ? CronTime.every(15).minutes() : CronTime.everyDayAt(18, 0),
  timeout: 5 * 60,
  enabled: async () => IS_PROD_ENV && Boolean(process.env.CROWD_TINYBIRD_ACTIVITIES_TOKEN),
  process: async (ctx) => {
    ctx.log.info('Running tinybird-health-reporting job...')

    const tinybird = new TinybirdClient()
    let copyStatus: TinybirdResponse<CopyPipeStatusRow>
    let freshness: TinybirdResponse<BucketFreshnessRow>
    try {
      ;[copyStatus, freshness] = await Promise.all([
        tinybird.pipe<TinybirdResponse<CopyPipeStatusRow>>('monitoring_copy_pipe_executions'),
        tinybird.pipe<TinybirdResponse<BucketFreshnessRow>>('monitoring_served_layer_freshness'),
      ])
    } catch (err) {
      await sendSlackNotificationAsync(
        SlackChannel.CDP_CRITICAL_ALERTS,
        SlackPersona.ERROR_REPORTER,
        'Tinybird Health Report Failed',
        `Could not read the Tinybird monitoring endpoints: ${err instanceof Error ? err.message : String(err)}`,
      )
      throw err
    }

    const latestStatus = copyStatus.data.filter((row) => row.value === 1)
    const pipesWithStatus = (status: string) =>
      latestStatus
        .filter((row) => row.labels.status === status)
        .map((row) => row.labels.pipe_name)
        .sort()
    const failedPipes = pipesWithStatus('error')
    const rejectedPipes = pipesWithStatus('queued')
    const cancelledPipes = pipesWithStatus('cancelled')
    const workingPipes = pipesWithStatus('working')
    const noCopyRuns = latestStatus.length === 0

    const staleBuckets = freshness.data.filter(
      (row) =>
        row.snapshotAgeDays === null || row.snapshotAgeDays >= 1 || row.hasYesterdayRows !== 1,
    )
    const mvWindow = freshness.data[0]
      ? `${toDay(freshness.data[0].mvOldestSnapshotId) ?? 'empty'} to ${toDay(freshness.data[0].mvNewestSnapshotId) ?? 'empty'}`
      : 'unknown'
    const missingBuckets = freshness.data.length !== EXPECTED_BUCKETS

    const unhealthy =
      failedPipes.length > 0 ||
      rejectedPipes.length > 0 ||
      cancelledPipes.length > 0 ||
      staleBuckets.length > 0 ||
      missingBuckets ||
      noCopyRuns

    const sections: SlackMessageSection[] = [
      {
        title: unhealthy ? 'Tinybird Health Summary' : 'Tinybird Health Summary - all healthy',
        text: [
          `🔁 Copy pipes run today (UTC): *${latestStatus.length}*`,
          ...(noCopyRuns
            ? [
                '⚠️ No copy pipe runs since 00:00 UTC: copies stalled or the monitoring endpoint is broken',
              ]
            : []),
          `❌ Latest run failed: *${failedPipes.length}*`,
          `⏳ Latest run rejected by the copy job limit: *${rejectedPipes.length}*`,
          `🛑 Latest run cancelled: *${cancelledPipes.length}*`,
          `🏃 Still running at report time: *${workingPipes.length}*`,
          `🪣 Stale served buckets: *${staleBuckets.length}* of ${freshness.data.length}`,
          ...(missingBuckets
            ? [`⚠️ Expected ${EXPECTED_BUCKETS} served buckets, got *${freshness.data.length}*`]
            : []),
          `🗂️ Snapshot MV holds delta days ${mvWindow}`,
        ].join('\n'),
      },
    ]

    if (failedPipes.length > 0) {
      sections.push(
        listSection('Copy Pipes Whose Latest Run Failed', failedPipes.map(withDownstream)),
      )
    }
    if (rejectedPipes.length > 0) {
      sections.push(
        listSection('Copy Pipes Rejected by the Copy Job Limit', rejectedPipes.map(withDownstream)),
      )
    }
    if (cancelledPipes.length > 0) {
      sections.push(
        listSection(
          'Copy Pipes Whose Latest Run Was Cancelled',
          cancelledPipes.map(withDownstream),
        ),
      )
    }
    if (staleBuckets.length > 0) {
      sections.push({
        title: 'Stale Served Buckets',
        text: [
          ...staleBuckets.map(
            (row) =>
              `• bucket ${row.bucket}: last merge ${toDay(row.snapshotId) ?? 'none (empty bucket)'}, ${row.snapshotAgeDays ?? '?'} day(s) ago, yesterday's updates ${row.hasYesterdayRows === 1 ? 'present' : 'missing'}`,
          ),
          `Feeds ${SERVED_LAYER_DOWNSTREAM}.`,
        ].join('\n'),
      })
    }

    const sent = await sendSlackNotificationAsync(
      unhealthy ? SlackChannel.CDP_CRITICAL_ALERTS : SlackChannel.CDP_ALERTS,
      unhealthy ? SlackPersona.WARNING_PROPAGATOR : SlackPersona.INFO_NOTIFIER,
      'Tinybird Health Report',
      sections,
    )
    if (!sent) {
      ctx.log.warn('Tinybird health report failed to send')
    }

    ctx.log.info(
      `Tinybird health report done (sent=${sent}): copyPipes=${latestStatus.length}, failed=${failedPipes.length}, rejected=${rejectedPipes.length}, cancelled=${cancelledPipes.length}, staleBuckets=${staleBuckets.length}`,
    )
  },
}

export default job
