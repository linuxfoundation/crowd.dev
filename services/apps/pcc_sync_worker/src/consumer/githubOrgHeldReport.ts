import { SlackPersona, escapeSlackText } from '@crowd/slack'

import { githubOrgKey } from './githubOrgChecks'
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

function byOrg(checks: GithubOrgCheck[]): GithubOrgCheck[][] {
  const orgs = new Map<string, GithubOrgCheck[]>()
  for (const check of checks) {
    const key = githubOrgKey(check.githubOrg)
    orgs.set(key, [...(orgs.get(key) ?? []), check])
  }
  return [...orgs.values()]
}

function orgLine(checksOfOrg: GithubOrgCheck[]): string {
  const projects = checksOfOrg
    .map(({ cdpProjectSlug, pccProjectName }) => cdpProjectSlug ?? pccProjectName)
    .filter((project): project is string => project !== null)
    .map((project) => `\`${escapeSlackText(project)}\``)
  const org = `• \`${escapeSlackText(checksOfOrg[0].githubOrg)}\``
  return projects.length > 0 ? `${org} → ${[...new Set(projects)].join(', ')}` : org
}

function reasonLines(reason: string, orgs: GithubOrgCheck[][]): string[] {
  const shown = orgs.slice(0, MAX_ORGS_PER_REASON)
  const more = orgs.length > shown.length ? [`… and ${orgs.length - shown.length} more.`] : []
  return ['', `*${reason}:* ${orgs.length}`, ...shown.map(orgLine), ...more]
}

export function buildGithubOrgHeldReport(checks: GithubOrgCheck[]): GithubOrgRunReport | null {
  const held = new Map<string, GithubOrgCheck[]>()
  for (const check of checks) {
    const reason = HELD_REASONS[check.outcome]
    if (reason) held.set(reason, [...(held.get(reason) ?? []), check])
  }
  if (held.size === 0) return null

  const byMostOrgs = [...held]
    .map(([reason, group]): [string, GithubOrgCheck[][]] => [reason, byOrg(group)])
    .sort(([, a], [, b]) => b.length - a.length)
  const total = byOrg([...held.values()].flat()).length
  return {
    persona: SlackPersona.SUMMARY_REPORTER,
    title: 'PCC sync: GitHub orgs waiting for a person',
    text: [
      `*Orgs not connected until a person acts:* ${total}`,
      ...byMostOrgs.flatMap(([reason, orgs]) => reasonLines(reason, orgs)),
      '',
      'The full list is in the worker logs (`PCC GitHub org checked`).',
    ].join('\n'),
  }
}
