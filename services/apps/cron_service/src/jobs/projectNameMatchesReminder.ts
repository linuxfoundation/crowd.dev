import type {
  OrganizationProjectMatch,
  PendingOrganizationProjectMatchCounts,
} from '@crowd/data-access-layer/src/organizations'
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
  rows: Pick<
    OrganizationProjectMatch,
    'displayName' | 'matchedSegmentName' | 'activityCount' | 'recommendation'
  >[]
  recommendations: PendingOrganizationProjectMatchCounts
}

const NOT_ANALYZED = 'not analyzed yet'

const RECOMMENDATION_LABELS: Record<
  NonNullable<OrganizationProjectMatch['recommendation']>,
  string
> = {
  block: 'AI suggests: block affiliations',
  keep: 'AI suggests: keep affiliations',
  unsure: 'AI is unsure',
}

function recommendationLines(recommendations: PendingOrganizationProjectMatchCounts): string[] {
  const lines = [
    {
      count: recommendations.block,
      text: `• *Block affiliations* suggested: ${recommendations.block}. Nothing is blocked until someone confirms.`,
    },
    {
      count: recommendations.keep,
      text: `• *Keep affiliations* suggested: ${recommendations.keep}.`,
    },
    {
      count: recommendations.unsure,
      text: `• AI is unsure: ${recommendations.unsure}. Affiliations stay until someone decides.`,
    },
    {
      count: recommendations.notAnalyzed,
      text: `• Not analyzed yet: ${recommendations.notAnalyzed}.`,
    },
  ]
  return lines.filter((line) => line.count > 0).map((line) => line.text)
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
  const recommendation = row.recommendation
    ? RECOMMENDATION_LABELS[row.recommendation]
    : NOT_ANALYZED
  return `• *${company}* has the name of the LF project *${project}* (${activities}) · ${recommendation}`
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
  const suggestions = recommendationLines(pending.recommendations)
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
      ...(suggestions.length > 0
        ? [{ title: 'What the AI suggests', text: suggestions.join('\n') }]
        : []),
      ...(listed.length > 0 ? [{ title: 'Most active first', text: lines.join('\n') }] : []),
    ],
  }
}
