import { describe, expect, test } from 'vitest'

import { SlackPersona } from '@crowd/slack'

import type { GithubOrgConnectSummary } from './githubOrgConnect'
import { buildGithubOrgRunReport } from './githubOrgRunReport'

function summary(overrides: Partial<GithubOrgConnectSummary> = {}): GithubOrgConnectSummary {
  return {
    projectsConnected: 0,
    projectsFailed: 0,
    orgsConnected: 0,
    reposConnected: 0,
    orgsNotRecorded: 0,
    connected: [],
    failures: [],
    ...overrides,
  }
}

function connectedOrgs(...orgs: [string, string, number][]): GithubOrgConnectSummary {
  return summary({
    projectsConnected: orgs.length,
    orgsConnected: orgs.length,
    reposConnected: orgs.reduce((total, [, , repos]) => total + repos, 0),
    connected: orgs.map(([githubOrg, cdpProjectSlug, repos]) => ({
      githubOrg,
      cdpProjectSlug,
      repos,
    })),
  })
}

describe('buildGithubOrgRunReport', () => {
  test('says nothing when the run connected nothing and nothing failed', () => {
    expect(buildGithubOrgRunReport(summary(), summary())).toBeNull()
    expect(buildGithubOrgRunReport(summary(), null)).toBeNull()
  })

  test('lists the orgs the run connected with their project and repositories', () => {
    const report = buildGithubOrgRunReport(
      connectedOrgs(['LinuxA11y', 'a11y', 1], ['uptane', 'uptane', 12]),
      summary(),
    )

    expect(report).toEqual({
      persona: SlackPersona.SUMMARY_REPORTER,
      title: 'PCC sync: GitHub orgs connected',
      text: [
        '*Orgs connected:* 2 (13 repositories) | *Orgs with new repositories:* 0 (0 repositories) | *Projects failed:* 0',
        '',
        '*Connected*',
        '• `LinuxA11y` → `a11y` (1 repository)',
        '• `uptane` → `uptane` (12 repositories)',
      ].join('\n'),
    })
  })

  test('lists the new repositories added to orgs connected earlier', () => {
    const report = buildGithubOrgRunReport(summary(), connectedOrgs(['spdx', 'spdx', 2]))

    expect(report?.text).toContain('*Orgs with new repositories:* 1 (2 repositories)')
    expect(report?.text).toContain('*New repositories added*\n• `spdx` → `spdx` (2 repositories)')
  })

  test('reports as an error a run where the backend refused a project', () => {
    const report = buildGithubOrgRunReport(
      summary({
        projectsFailed: 1,
        failures: [
          {
            cdpProjectSlug: 'uptane',
            githubOrgs: ['uptane', 'uptane-labs'],
            error: 'Cannot remap repositories\nfrom different integration',
          },
        ],
      }),
      null,
    )

    expect(report).toMatchObject({
      persona: SlackPersona.ERROR_REPORTER,
      title: 'PCC sync: GitHub orgs connected with failures',
    })
    expect(report?.text).toContain(
      '• `uptane, uptane-labs` → `uptane`: Cannot remap repositories from different integration',
    )
  })

  test('shows at most twenty orgs and counts the others', () => {
    const orgs = Array.from({ length: 23 }, (_, i): [string, string, number] => [
      `org-${i}`,
      `project-${i}`,
      1,
    ])

    const report = buildGithubOrgRunReport(connectedOrgs(...orgs), summary())

    expect(report?.text).toContain('• `org-19` → `project-19` (1 repository)')
    expect(report?.text).not.toContain('org-20')
    expect(report?.text).toContain('… and 3 more.')
  })

  test('says when a connected org could not be written to the registry', () => {
    const report = buildGithubOrgRunReport(
      { ...connectedOrgs(['spdx', 'spdx', 2]), orgsNotRecorded: 1 },
      summary(),
    )

    expect(report?.persona).toBe(SlackPersona.ERROR_REPORTER)
    expect(report?.text).toContain(
      '1 org was connected but not written to `pccGithubOrgConnections`: see the worker logs.',
    )
  })

  test('reports as an error a run where the new repositories could not be checked', () => {
    const report = buildGithubOrgRunReport(connectedOrgs(['spdx', 'spdx', 2]), null)

    expect(report).toMatchObject({
      persona: SlackPersona.ERROR_REPORTER,
      title: 'PCC sync: GitHub orgs connected with failures',
    })
    expect(report?.text).toContain('*Orgs with new repositories:* not checked')
    expect(report?.text).toContain(
      'The new repositories of the orgs connected earlier were not checked, the step failed: see the worker logs.',
    )
  })

  test('escapes the text that comes from the backend', () => {
    const report = buildGithubOrgRunReport(
      summary({
        projectsFailed: 1,
        failures: [{ cdpProjectSlug: 'spdx', githubOrgs: ['spdx'], error: '<!channel> boom' }],
      }),
      null,
    )

    expect(report?.text).not.toContain('<!channel>')
  })
})
