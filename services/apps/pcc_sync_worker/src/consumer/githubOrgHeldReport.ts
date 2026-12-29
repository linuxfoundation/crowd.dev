import { SlackPersona, escapeSlackText } from '@crowd/slack'

import type { GithubOrgCheck, GithubOrgOutcome } from './githubOrgChecks'
import type { GithubOrgRunReport } from './githubOrgRunReport'

const MAX_ORGS_PER_REASON = 10
const MONDAY = 1

const HELD_REASONS: Partial<Record<GithubOrgOutcome, string>> = {
  'hold-project-has-code': 'The CDP project already has code from other sources',
  'hold-org-repos-on-other-cdp-projects': 'Repositories of the org are on another CDP project',
  'hold-org-repos-removed-from-cdp': 'Repositories of the org were removed from CDP',
  'hold-marked-shared': 'The org is marked as shared in PCC',
  'hold-org-on-several-pcc-projects': 'The org is on more than one PCC project',
  'hold-org-too-big': 'The org has too many repositories to connect automatically',
  'hold-cdp-project-has-no-insights-project': 'The CDP project has no Insights project',
  'hold-no-cdp-subproject': 'The PCC project is in CDP, but not as a sub-project',
  'hold-several-cdp-projects': 'The PCC project is on more than one CDP project',
  'hold-decision': 'A person decided to hold the org',
  'fix-in-pcc': 'A person decided the org must be fixed in PCC',
  'fix-in-pcc-org-not-on-github': 'To fix in PCC: the org does not exist on GitHub',
  'fix-in-pcc-org-is-a-user': 'To fix in PCC: the name is a GitHub user, not an org',
}

export function isGithubOrgHeldReportDay(now: Date): boolean {
  return now.getUTCDay() === MONDAY
}

function orgLine({ githubOrg, cdpProjectSlug, pccProjectName }: GithubOrgCheck): string {
  const project = cdpProjectSlug ?? pccProjectName
  return project
    ? `• \`${escapeSlackText(githubOrg)}\` → \`${escapeSlackText(project)}\``
    : `• \`${escapeSlackText(githubOrg)}\``
}

function reasonLines(reason: string, checks: GithubOrgCheck[]): string[] {
  const shown = checks.slice(0, MAX_ORGS_PER_REASON)
  const more = checks.length > shown.length ? [`… and ${checks.length - shown.length} more.`] : []
  return ['', `*${reason}:* ${checks.length}`, ...shown.map(orgLine), ...more]
}

export function buildGithubOrgHeldReport(checks: GithubOrgCheck[]): GithubOrgRunReport | null {
  const held = new Map<string, GithubOrgCheck[]>()
  for (const check of checks) {
    const reason = HELD_REASONS[check.outcome]
    if (reason) held.set(reason, [...(held.get(reason) ?? []), check])
  }
  if (held.size === 0) return null

  const byMostOrgs = [...held].sort(([, a], [, b]) => b.length - a.length)
  const total = byMostOrgs.reduce((count, [, group]) => count + group.length, 0)
  return {
    persona: SlackPersona.SUMMARY_REPORTER,
    title: 'PCC sync: GitHub orgs waiting for a person',
    text: [
      `*Orgs not connected until a person acts:* ${total}`,
      ...byMostOrgs.flatMap(([reason, group]) => reasonLines(reason, group)),
      '',
      'The full list is in the worker logs (`PCC GitHub org checked`).',
    ].join('\n'),
  }
}
