import type { OrganizationProjectMatch } from '@crowd/data-access-layer/src/organizations'
import { SlackMessageSection, escapeSlackText } from '@crowd/slack'

export const MAX_LISTED_MATCHES = 10

const REVIEW_PATH = '/data-quality-assistant?issueType=project-matches#organization'
const WHERE_TO_REVIEW = 'Data Quality Copilot → Companies → Issue type → Project name matches'

export interface IProjectNameMatchesReminder {
  title: string
  sections: SlackMessageSection[]
}

export interface IPendingProjectNameMatches {
  count: number
  rows: Pick<OrganizationProjectMatch, 'displayName' | 'matchedSegmentName' | 'activityCount'>[]
}

function reviewLocation(frontendUrl?: string): string {
  const baseUrl = frontendUrl?.trim().replace(/\/+$/, '')
  return baseUrl ? `<${baseUrl}${REVIEW_PATH}|${WHERE_TO_REVIEW}>` : WHERE_TO_REVIEW
}

function matchLine(row: IPendingProjectNameMatches['rows'][number]): string {
  const company = escapeSlackText(row.displayName)
  const project = escapeSlackText(row.matchedSegmentName)
  const activities =
    Number(row.activityCount) === 1 ? '1 activity' : `${row.activityCount} activities`
  return `• *${company}* has the name of the LF project *${project}* (${activities})`
}

export function buildProjectNameMatchesReminder(
  pending: IPendingProjectNameMatches,
  frontendUrl?: string,
): IProjectNameMatchesReminder | null {
  if (pending.count === 0) {
    return null
  }

  const listed = pending.rows.slice(0, MAX_LISTED_MATCHES)
  const notListed = pending.count - listed.length
  const lines = listed.map(matchLine)
  if (notListed > 0) {
    lines.push(`… and ${notListed} more`)
  }

  const waiting =
    pending.count === 1
      ? '1 name match is waiting for a decision.'
      : `${pending.count} name matches are waiting for a decision.`

  return {
    title: 'Companies with the name of an LF project',
    sections: [
      {
        title: '',
        text: [
          waiting,
          'For each one, choose *Block affiliations* if the company is the project itself, or *Keep affiliations* if it is a real company.',
          `Review them in ${reviewLocation(frontendUrl)}.`,
        ].join('\n'),
      },
      ...(listed.length > 0 ? [{ title: 'Most active first', text: lines.join('\n') }] : []),
    ],
  }
}
