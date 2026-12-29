import { describe, expect, test } from 'vitest'

import type { GithubOrgCheck } from './githubOrgChecks'
import {
  githubOrgsToList,
  planGithubOrgConnections,
  summarizeGithubOrgConnections,
} from './githubOrgConnectionPlan'
import type { GithubOrgRepoList } from './githubOrgLookup'
import type { GithubOrgConnectionLimits } from './githubOrgs'

function ready(githubOrg: string, cdpProjectSlug = githubOrg.toLowerCase()): GithubOrgCheck {
  return {
    githubOrg,
    pccProjectId: `pcc-${cdpProjectSlug}`,
    pccProjectName: cdpProjectSlug,
    outcome: 'ready-to-connect',
    cdpSegmentId: `segment-${cdpProjectSlug}`,
    cdpProjectSlug,
    reposOnCdpProject: 0,
    orgReposOnOtherCdpProjects: 0,
    orgReposRemovedFromCdp: 0,
    orgPublicReposOnGithub: 5,
    githubOrgId: 1489953,
    reason: null,
  }
}

function held(githubOrg: string): GithubOrgCheck {
  return { ...ready(githubOrg), outcome: 'hold-marked-shared' }
}

function notLookedUp(githubOrg: string, cdpProjectSlug: string): GithubOrgCheck {
  return { ...ready(githubOrg, cdpProjectSlug), outcome: 'retry-github-lookup' }
}

function repos(githubOrg: string, count: number): [string, GithubOrgRepoList] {
  const repoUrls = Array.from({ length: count }, (_, i) => `https://github.com/${githubOrg}/r${i}`)
  return [githubOrg, { status: 'listed', repoUrls }]
}

function limits(maxOrgsPerRun = 10, maxReposPerRun = 200): GithubOrgConnectionLimits {
  return { maxOrgsPerRun, maxReposPerRun }
}

function stepsOf(
  checks: GithubOrgCheck[],
  repoLists: [string, GithubOrgRepoList][],
  maxOrgsPerRun = 10,
  maxReposPerRun = 200,
): Record<string, string> {
  const connections = planGithubOrgConnections(
    checks,
    new Map(repoLists),
    limits(maxOrgsPerRun, maxReposPerRun),
  )
  return Object.fromEntries(connections.map(({ githubOrg, step }) => [githubOrg, step]))
}

describe('githubOrgsToList', () => {
  test('lists once the orgs that are ready to connect, whatever their case in PCC', () => {
    const checks = [ready('SPDX'), held('finos'), ready('spdx', 'spdx-tools'), ready('zopen')]

    expect(githubOrgsToList(checks)).toEqual(['spdx', 'zopen'])
  })
})

describe('planGithubOrgConnections', () => {
  test('plans an org that is ready with the repositories GitHub lists for it', () => {
    const connections = planGithubOrgConnections(
      [ready('SPDX'), held('finos')],
      new Map([repos('spdx', 2)]),
      limits(),
    )

    expect(connections).toEqual([
      {
        githubOrg: 'SPDX',
        githubOrgId: 1489953,
        pccProjectId: 'pcc-spdx',
        cdpSegmentId: 'segment-spdx',
        cdpProjectSlug: 'spdx',
        step: 'connect-this-run',
        repoUrls: ['https://github.com/spdx/r0', 'https://github.com/spdx/r1'],
      },
    ])
  })

  test('connects the smallest orgs first, up to the number of orgs allowed in a run', () => {
    const checks = [ready('big'), ready('small'), ready('medium'), ready('tiny')]
    const repoLists = [repos('big', 40), repos('small', 2), repos('medium', 9), repos('tiny', 1)]

    expect(stepsOf(checks, repoLists, 2)).toEqual({
      tiny: 'connect-this-run',
      small: 'connect-this-run',
      medium: 'connect-on-a-later-run',
      big: 'connect-on-a-later-run',
    })
  })

  test('stops at the number of repositories allowed in a run', () => {
    const checks = [ready('tiny'), ready('small'), ready('medium'), ready('big')]
    const repoLists = [repos('tiny', 5), repos('small', 20), repos('medium', 30), repos('big', 60)]

    expect(stepsOf(checks, repoLists, 10, 50)).toEqual({
      tiny: 'connect-this-run',
      small: 'connect-this-run',
      medium: 'connect-on-a-later-run',
      big: 'connect-on-a-later-run',
    })
  })

  test('connects an org with more repositories than a run allows when it comes first', () => {
    const checks = [ready('big'), ready('bigger')]

    expect(stepsOf(checks, [repos('big', 60), repos('bigger', 80)], 10, 50)).toEqual({
      big: 'connect-this-run',
      bigger: 'connect-on-a-later-run',
    })
  })

  test('connects the orgs of one CDP project in the same run', () => {
    const checks = [ready('aaif', 'agentic-ai'), ready('agenticai', 'agentic-ai'), ready('tiny')]
    const repoLists = [repos('aaif', 1), repos('agenticai', 30), repos('tiny', 5)]

    expect(stepsOf(checks, repoLists, 2)).toEqual({
      tiny: 'connect-this-run',
      aaif: 'connect-on-a-later-run',
      agenticai: 'connect-on-a-later-run',
    })
  })

  test('connects a CDP project with more orgs than a run allows when it comes first', () => {
    const checks = [ready('a', 'trust'), ready('b', 'trust'), ready('c', 'trust'), ready('big')]
    const repoLists = [repos('a', 1), repos('b', 1), repos('c', 1), repos('big', 50)]

    expect(stepsOf(checks, repoLists, 2)).toEqual({
      a: 'connect-this-run',
      b: 'connect-this-run',
      c: 'connect-this-run',
      big: 'connect-on-a-later-run',
    })
  })

  test('has nothing to connect for an org with only forks and leaves it out of the count', () => {
    const checks = [ready('veltoracore'), ready('tiny'), ready('small')]
    const repoLists = [repos('veltoracore', 0), repos('tiny', 1), repos('small', 2)]

    expect(stepsOf(checks, repoLists, 2)).toEqual({
      veltoracore: 'nothing-to-connect',
      tiny: 'connect-this-run',
      small: 'connect-this-run',
    })
  })

  test('retries on a later run every org of a CDP project when one list is missing', () => {
    const checks = [ready('aaif', 'agentic-ai'), ready('agenticai', 'agentic-ai'), ready('tiny')]
    const repoLists: [string, GithubOrgRepoList][] = [
      repos('aaif', 3),
      ['agenticai', { status: 'unavailable' }],
    ]

    expect(stepsOf(checks, repoLists)).toEqual({
      aaif: 'retry-repo-list',
      agenticai: 'retry-repo-list',
      tiny: 'retry-repo-list',
    })
  })

  test('waits to connect a CDP project while GitHub has not answered about one of its orgs', () => {
    const checks = [
      ready('aaif', 'agentic-ai'),
      notLookedUp('agenticai', 'agentic-ai'),
      ready('tiny'),
    ]
    const repoLists = [repos('aaif', 3), repos('tiny', 1)]

    expect(stepsOf(checks, repoLists)).toEqual({
      aaif: 'wait-for-org-of-same-project',
      tiny: 'connect-this-run',
    })
  })

  test.each([
    'hold-org-too-big',
    'hold-marked-shared',
    'hold-org-repos-on-other-cdp-projects',
    'hold-org-on-several-pcc-projects',
    'hold-decision',
  ] as const)('waits to connect a CDP project while one of its orgs is in %s', (outcome) => {
    const checks = [
      ready('laminas-api-tools', 'laminas'),
      { ...ready('laminas', 'laminas'), outcome },
      ready('tiny'),
    ]
    const repoLists = [repos('laminas-api-tools', 3), repos('tiny', 1)]

    expect(stepsOf(checks, repoLists)).toEqual({
      'laminas-api-tools': 'wait-for-org-of-same-project',
      tiny: 'connect-this-run',
    })
  })

  test.each([
    'wait-org-has-no-public-repos',
    'fix-in-pcc-org-not-on-github',
    'fix-in-pcc-org-is-a-user',
  ] as const)('connects a CDP project even when one of its orgs is in %s', (outcome) => {
    const checks = [ready('cip', 'cip'), { ...ready('cip-project', 'cip'), outcome }]

    expect(stepsOf(checks, [repos('cip', 1)])).toEqual({ cip: 'connect-this-run' })
  })

  test('does not wait for a held org of another CDP project', () => {
    const checks = [ready('tiny'), held('finos')]

    expect(stepsOf(checks, [repos('tiny', 1)])).toEqual({ tiny: 'connect-this-run' })
  })

  test('plans nothing when no org is ready', () => {
    expect(planGithubOrgConnections([held('finos')], new Map(), limits())).toEqual([])
  })
})

describe('summarizeGithubOrgConnections', () => {
  test('counts the orgs of each step and the repositories of this run', () => {
    const checks = [ready('tiny'), ready('small'), ready('big'), ready('veltoracore')]
    const repoLists = new Map([
      repos('tiny', 1),
      repos('small', 4),
      repos('big', 40),
      repos('veltoracore', 0),
    ])

    expect(
      summarizeGithubOrgConnections(planGithubOrgConnections(checks, repoLists, limits(2))),
    ).toEqual({
      ready: 4,
      reposThisRun: 5,
      'connect-this-run': 2,
      'connect-on-a-later-run': 1,
      'nothing-to-connect': 1,
    })
  })
})
