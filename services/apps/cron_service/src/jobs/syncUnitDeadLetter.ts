import type { IDeadLetteredSyncUnit } from '@crowd/data-access-layer/src/connectors'
import { Logger } from '@crowd/logging'
import { SlackMessageSection, SlackPersona } from '@crowd/slack'

import { MAX_SECTION_CHARS, capLines, countFittingLines, formatName } from './octolensMappingHealth'

const MAX_LISTED_UNITS = 20
const REMINDER_DAYS = 7
const MAX_ERROR_LENGTH = 160

export const ALERTED_KEY_PREFIX = 'sync-unit-dead-letter:alerted:'

export interface ISyncUnitDeadLetterAlert {
  persona: SlackPersona
  title: string
  sections: SlackMessageSection[]
}

export interface ISyncUnitDeadLetterDeps {
  log: Logger
  listDeadLettered: () => Promise<IDeadLetteredSyncUnit[]>
  getKey: (key: string) => Promise<string | null>
  setKey: (key: string, value: string, expireAfterSeconds?: number) => Promise<void>
  sendAlert: (alert: ISyncUnitDeadLetterAlert) => Promise<boolean>
}

export interface ISyncUnitDeadLetterResult {
  deadLettered: number
  alerted: number
  failed: boolean
}

// The run that dead-lettered a unit is its last one until someone revives it, so its time
// identifies the episode: a unit revived and dead-lettered again alerts again.
function episodeOf(unit: IDeadLetteredSyncUnit): string {
  return unit.lastRunAt?.toISOString() ?? 'unknown'
}

function formatUnit(unit: IDeadLetteredSyncUnit): string {
  const where = unit.segmentName
    ? `${formatName(unit.segmentName)} (${formatName(unit.segmentSlug ?? '')})`
    : 'no segment'
  const error = unit.lastErrorMessage
    ? `: ${formatName(unit.lastErrorMessage.slice(0, MAX_ERROR_LENGTH))}`
    : ''
  return (
    `• ${formatName(unit.platform)} ${formatName(unit.syncName)} on ${formatName(unit.channelName)} ` +
    `(\`${unit.id}\`), ` +
    `${where}, ${unit.consecutiveFailures} failures, ${unit.lastErrorClass ?? 'unknown'}${error}`
  )
}

const REVIVE_SQL =
  `UPDATE integration.sync_units SET status = 'active', "consecutiveFailures" = 0, ` +
  `"lastErrorClass" = NULL, "lastErrorMessage" = NULL, "nextRunAt" = now(), "lockedAt" = NULL, ` +
  `"updatedAt" = now() WHERE id = '<unit id>' AND status = 'dead_letter'`

// Only the listed units count as alerted, so units cut by the line or size cap are named next run.
function buildAlert(
  fresh: IDeadLetteredSyncUnit[],
  total: number,
): { alert: ISyncUnitDeadLetterAlert; listed: number } {
  const lines = fresh.map(formatUnit)
  const listed = countFittingLines(lines, MAX_LISTED_UNITS, MAX_SECTION_CHARS)
  const alert: ISyncUnitDeadLetterAlert = {
    persona: SlackPersona.WARNING_PROPAGATOR,
    title: `${fresh.length} connector sync unit${fresh.length === 1 ? '' : 's'} dead-lettered`,
    sections: [
      {
        title: '',
        text: [
          'These sync units failed too often in a row and stopped running; nothing retries them ' +
            `until someone acts (${total} dead-lettered in total).`,
          'Fix the cause (usually a rejected or missing credential), then revive the unit with its ' +
            'failure count reset, or the next failure dead-letters it again:',
          `\`${REVIVE_SQL}\``,
          'Octolens discovery revives its own units by itself once the workspace key works again.',
        ].join('\n'),
      },
      {
        title: 'Units',
        text: capLines(lines, MAX_LISTED_UNITS, MAX_SECTION_CHARS),
      },
    ],
  }
  return { alert, listed }
}

export async function runSyncUnitDeadLetterCheck(
  deps: ISyncUnitDeadLetterDeps,
): Promise<ISyncUnitDeadLetterResult> {
  const units = await deps.listDeadLettered()
  const fresh: IDeadLetteredSyncUnit[] = []
  for (const unit of units) {
    if ((await deps.getKey(`${ALERTED_KEY_PREFIX}${unit.id}`)) !== episodeOf(unit)) {
      fresh.push(unit)
    }
  }

  const result = { deadLettered: units.length, alerted: 0, failed: false }
  if (fresh.length === 0) {
    return result
  }

  const { alert, listed } = buildAlert(fresh, units.length)
  if (!(await deps.sendAlert(alert))) {
    deps.log.warn(
      { units: fresh.length },
      'sync unit dead-letter alert failed to send, retrying next run',
    )
    return { ...result, failed: true }
  }
  for (const unit of fresh.slice(0, listed)) {
    await deps.setKey(
      `${ALERTED_KEY_PREFIX}${unit.id}`,
      episodeOf(unit),
      REMINDER_DAYS * 24 * 60 * 60,
    )
  }
  return { ...result, alerted: listed }
}
