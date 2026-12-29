import { SlackPersona, escapeSlackText } from '@crowd/slack'

import type { GithubOrgConnectSummary } from './githubOrgConnect'

const MAX_LINES_PER_LIST = 20
const MAX_ERROR_LENGTH = 200

const NOTHING_CONNECTED: GithubOrgConnectSummary = {
  projectsConnected: 0,
  projectsFailed: 0,
  orgsConnected: 0,
  reposConnected: 0,
  orgsNotRecorded: 0,
  connected: [],
  failures: [],
}

export interface GithubOrgRunReport {
  persona: SlackPersona
  title: string
  text: string
}

function shortened(error: string): string {
  const line = error.replace(/\s+/g, ' ').trim()
  return line.length > MAX_ERROR_LENGTH ? `${line.slice(0, MAX_ERROR_LENGTH)}…` : line
}

function plural(count: number, one: string, many: string): string {
  return `${count} ${count === 1 ? one : many}`
}

function listed(heading: string, lines: string[]): string[] {
  if (lines.length === 0) return []
  const shown = lines.slice(0, MAX_LINES_PER_LIST)
  const more = lines.length > shown.length ? [`… and ${lines.length - shown.length} more.`] : []
  return ['', heading, ...shown, ...more]
}

function connectedLines({ connected }: GithubOrgConnectSummary): string[] {
  return connected.map(
    ({ githubOrg, cdpProjectSlug, repos }) =>
      `• \`${escapeSlackText(githubOrg)}\` → \`${escapeSlackText(cdpProjectSlug)}\` (${plural(repos, 'repository', 'repositories')})`,
  )
}

function failureLines({ failures }: GithubOrgConnectSummary): string[] {
  return failures.map(
    ({ githubOrgs, cdpProjectSlug, error }) =>
      `• \`${escapeSlackText(githubOrgs.join(', '))}\` → \`${escapeSlackText(cdpProjectSlug)}\`: ${escapeSlackText(shortened(error))}`,
  )
}

export function buildGithubOrgRunReport(
  newOrgs: GithubOrgConnectSummary,
  newReposOrNone: GithubOrgConnectSummary | null,
): GithubOrgRunReport | null {
  const newRepos = newReposOrNone ?? NOTHING_CONNECTED
  const failed = newOrgs.projectsFailed + newRepos.projectsFailed
  const notRecorded = newOrgs.orgsNotRecorded + newRepos.orgsNotRecorded
  if (newOrgs.orgsConnected + newRepos.orgsConnected + failed === 0) return null

  const newReposNotChecked = newReposOrNone === null
  const counts = [
    `*Orgs connected:* ${newOrgs.orgsConnected} (${plural(newOrgs.reposConnected, 'repository', 'repositories')})`,
    newReposNotChecked
      ? '*Orgs with new repositories:* not checked'
      : `*Orgs with new repositories:* ${newRepos.orgsConnected} (${plural(newRepos.reposConnected, 'repository', 'repositories')})`,
    `*Projects failed:* ${failed}`,
  ]
  const lines = [
    counts.join(' | '),
    ...listed('*Connected*', connectedLines(newOrgs)),
    ...listed('*New repositories added*', connectedLines(newRepos)),
    ...listed('*Failed, tried again on the next run*', [
      ...failureLines(newOrgs),
      ...failureLines(newRepos),
    ]),
  ]
  if (notRecorded > 0) {
    lines.push(
      '',
      `${plural(notRecorded, 'org was', 'orgs were')} connected but not written to \`pccGithubOrgConnections\`: see the worker logs.`,
    )
  }

  if (newReposNotChecked) {
    lines.push(
      '',
      'The new repositories of the orgs connected earlier were not checked, the step failed: see the worker logs.',
    )
  }

  const withProblems = failed > 0 || notRecorded > 0 || newReposNotChecked
  return {
    persona: withProblems ? SlackPersona.ERROR_REPORTER : SlackPersona.SUMMARY_REPORTER,
    title: withProblems
      ? 'PCC sync: GitHub orgs connected with failures'
      : 'PCC sync: GitHub orgs connected',
    text: lines.join('\n'),
  }
}
