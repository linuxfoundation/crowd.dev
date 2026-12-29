import { describe, expect, test } from 'vitest'

import { SlackPersona } from '@crowd/slack'

import type { GithubOrgCheck, GithubOrgOutcome } from './githubOrgChecks'
import { buildGithubOrgHeldReport, isGithubOrgHeldReportDay } from './githubOrgHeldReport'

function check(
  githubOrg: string,
  outcome: GithubOrgOutcome,
  overrides: Partial<GithubOrgCheck> = {},
): GithubOrgCheck {
  return {
    githubOrg,
    pccProjectId: 'a0941000002wBz9AAE',
    pccProjectName: 'SPDX',
    outcome,
    cdpSegmentId: '6f5c3c0e-5f0b-4d53-9f0e-2f0c1c1f7a01',
    cdpProjectSlug: 'spdx',
    reposOnCdpProject: 0,
    orgReposOnOtherCdpProjects: 0,
    orgReposRemovedFromCdp: 0,
    orgPublicReposOnGithub: 3,
    githubOrgId: 1489953,
    reason: null,
    ...overrides,
  }
}

describe('isGithubOrgHeldReportDay', () => {
  test('is true on Monday in UTC only', () => {
    expect(isGithubOrgHeldReportDay(new Date('2026-12-28T02:00:00Z'))).toBe(true)
    expect(isGithubOrgHeldReportDay(new Date('2026-12-28T23:59:59Z'))).toBe(true)
    expect(isGithubOrgHeldReportDay(new Date('2026-12-29T00:00:00Z'))).toBe(false)
    expect(isGithubOrgHeldReportDay(new Date('2026-12-27T23:59:59Z'))).toBe(false)
  })
})

describe('buildGithubOrgHeldReport', () => {
  test('says nothing when no org waits for a person', () => {
    const checks = [
      check('spdx', 'ready-to-connect'),
      check('uptane', 'already-in-cdp'),
      check('lfai', 'skip-pcc-project-not-active'),
      check('lfdata', 'wait-org-has-no-public-repos'),
      check('lttng', 'wait-no-cdp-project'),
      check('sel4proj', 'retry-github-lookup'),
    ]

    expect(buildGithubOrgHeldReport(checks)).toBeNull()
  })

  test('groups the waiting orgs by reason, the biggest group first', () => {
    const report = buildGithubOrgHeldReport([
      check('ghost', 'fix-in-pcc-org-not-on-github', { cdpProjectSlug: 'elisa' }),
      check('spdx', 'hold-marked-shared'),
      check('uptane', 'hold-marked-shared', { cdpProjectSlug: 'uptane' }),
      check('lfai', 'ready-to-connect'),
    ])

    expect(report).toEqual({
      persona: SlackPersona.SUMMARY_REPORTER,
      title: 'PCC sync: GitHub orgs waiting for a person',
      text: [
        '*Orgs not connected until a person acts:* 3',
        '',
        '*The org is marked as shared in PCC:* 2',
        '• `spdx` → `spdx`',
        '• `uptane` → `uptane`',
        '',
        '*To fix in PCC: the org does not exist on GitHub:* 1',
        '• `ghost` → `elisa`',
        '',
        'The full list is in the worker logs (`PCC GitHub org checked`).',
      ].join('\n'),
    })
  })

  test('counts once an org that is on two PCC projects and names both projects', () => {
    const text =
      buildGithubOrgHeldReport([
        check('lfai', 'hold-org-on-several-pcc-projects', { cdpProjectSlug: 'lfai' }),
        check('LFAI', 'hold-org-on-several-pcc-projects', { cdpProjectSlug: 'lfdata' }),
        check('lfai', 'hold-marked-shared', { cdpProjectSlug: 'lfai' }),
      ])?.text ?? ''

    expect(text).toContain('*Orgs not connected until a person acts:* 1')
    expect(text).toContain(
      '*The org is on more than one PCC project:* 1\n• `lfai` → `lfai`, `lfdata`',
    )
    expect(text).toContain('*The org is marked as shared in PCC:* 1\n• `lfai` → `lfai`')
  })

  test('shows the first ten orgs of a reason and counts the rest', () => {
    const checks = Array.from({ length: 13 }, (_, index) =>
      check(`org-${index + 1}`, 'hold-project-has-code'),
    )

    const text = buildGithubOrgHeldReport(checks)?.text ?? ''

    expect(text).toContain('*The CDP project already has code from other sources:* 13')
    expect(text).toContain('• `org-10` → `spdx`')
    expect(text).not.toContain('org-11')
    expect(text).toContain('… and 3 more.')
  })

  test('names the PCC project when the org has no CDP project, and escapes the names', () => {
    const text =
      buildGithubOrgHeldReport([
        check('a<b', 'hold-org-on-several-pcc-projects', {
          cdpProjectSlug: null,
          pccProjectName: 'R&D',
        }),
        check('alone', 'hold-org-on-several-pcc-projects', {
          cdpProjectSlug: null,
          pccProjectName: null,
        }),
      ])?.text ?? ''

    expect(text).toContain('• `a&lt;b` → `R&amp;D`')
    expect(text).toContain('• `alone`\n')
  })
})
