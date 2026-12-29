import { describe, expect, test } from 'vitest'

import type { GithubOrgCheck, GithubOrgOutcome } from './githubOrgChecks'
import type { GithubOrgRepoList } from './githubOrgLookup'
import {
  githubOrgsToRefresh,
  planGithubOrgNewRepos,
  withoutStoppedGithubOrgs,
} from './githubOrgNewRepos'
import type { GithubOrgConnectedBySync } from './githubOrgNewRepos'

function check(githubOrg: string, outcome: GithubOrgOutcome = 'already-in-cdp'): GithubOrgCheck {
  const slug = githubOrg.toLowerCase()
  return {
    githubOrg,
    pccProjectId: `pcc-${slug}`,
    pccProjectName: slug,
    outcome,
    cdpSegmentId: `segment-${slug}`,
    cdpProjectSlug: slug,
    reposOnCdpProject: 2,
    orgReposOnOtherCdpProjects: 0,
    orgReposRemovedFromCdp: 0,
    orgPublicReposOnGithub: null,
    githubOrgId: null,
    reason: null,
  }
}

function connectedBySync(githubOrg: string): GithubOrgConnectedBySync {
  return {
    githubOrg,
    pccProjectId: `pcc-${githubOrg}`,
    segmentId: `segment-${githubOrg}`,
  }
}

function connected(githubOrg: string) {
  const [org] = githubOrgsToRefresh([check(githubOrg)], [connectedBySync(githubOrg.toLowerCase())])
  return org
}

function listed(githubOrg: string, ...repos: string[]): [string, GithubOrgRepoList] {
  return [
    githubOrg,
    {
      status: 'listed',
      repoUrls: repos.map((repo) => `https://github.com/${githubOrg}/${repo}`),
    },
  ]
}

function listedWithKnown(githubOrg: string, ...newRepos: string[]): [string, GithubOrgRepoList] {
  return listed(githubOrg, 'known', ...newRepos)
}

function knownRepos(...githubOrgs: string[]): string[] {
  return githubOrgs.map((githubOrg) => `https://github.com/${githubOrg}/known`)
}

function stepsOf(plans: ReturnType<typeof planGithubOrgNewRepos>): Record<string, string> {
  return Object.fromEntries(plans.map(({ githubOrg, step }) => [githubOrg, step]))
}

describe('githubOrgsToRefresh', () => {
  test('keeps the orgs the sync connected to the project they are still on', () => {
    const checks = [check('SPDX'), check('finos')]

    const orgs = githubOrgsToRefresh(checks, [connectedBySync('spdx')])

    expect(orgs.map(({ githubOrg }) => githubOrg)).toEqual(['SPDX'])
  })

  test('leaves out an org a person connected', () => {
    expect(githubOrgsToRefresh([check('spdx')], [])).toEqual([])
  })

  test('leaves out an org the sync connected to another CDP project', () => {
    const elsewhere = { ...connectedBySync('spdx'), segmentId: 'segment-old' }

    expect(githubOrgsToRefresh([check('spdx')], [elsewhere])).toEqual([])
  })

  test('leaves out an org the sync connected for another PCC project', () => {
    const otherPccProject = {
      ...connectedBySync('spdx'),
      pccProjectId: 'pcc-other',
    }

    expect(githubOrgsToRefresh([check('spdx')], [otherPccProject])).toEqual([])
  })

  test.each(['hold-project-has-code', 'skip-cdp-project-not-active', 'ready-to-connect'] as const)(
    'leaves out an org the checks put in %s',
    (outcome) => {
      expect(githubOrgsToRefresh([check('spdx', outcome)], [connectedBySync('spdx')])).toEqual([])
    },
  )
})

describe('withoutStoppedGithubOrgs', () => {
  test.each(['hold', 'fix-in-pcc'] as const)(
    'leaves out an org a person stopped with %s for that PCC project',
    (decision) => {
      const stops = [
        {
          githubOrg: 'SPDX',
          pccProjectId: 'pcc-spdx',
          decision,
          reason: 'shared',
        },
      ]

      const orgs = withoutStoppedGithubOrgs([check('spdx'), check('finos')], stops)

      expect(orgs.map(({ githubOrg }) => githubOrg)).toEqual(['finos'])
    },
  )

  test('keeps an org stopped for another PCC project', () => {
    const stops = [
      {
        githubOrg: 'spdx',
        pccProjectId: 'pcc-other',
        decision: 'hold' as const,
        reason: 'x',
      },
    ]

    expect(withoutStoppedGithubOrgs([check('spdx')], stops)).toHaveLength(1)
  })
})

describe('planGithubOrgNewRepos', () => {
  test('plans the repositories of the org that CDP does not have', () => {
    const plans = planGithubOrgNewRepos(
      [connected('spdx')],
      new Map([listed('spdx', 'tools-java', 'spdx-spec', 'new-tool')]),
      ['https://github.com/spdx/tools-java', 'https://github.com/SPDX/spdx-spec.git'],
      200,
    )

    expect(plans).toEqual([
      {
        githubOrg: 'spdx',
        githubOrgId: null,
        pccProjectId: 'pcc-spdx',
        cdpSegmentId: 'segment-spdx',
        cdpProjectSlug: 'spdx',
        step: 'connect-this-run',
        repoUrls: ['https://github.com/spdx/new-tool'],
      },
    ])
  })

  test('plans nothing for an org without new repositories', () => {
    const plans = planGithubOrgNewRepos(
      [connected('spdx')],
      new Map([listed('spdx', 'tools-java')]),
      ['https://github.com/spdx/tools-java'],
      200,
    )

    expect(plans).toMatchObject([{ step: 'nothing-to-connect', repoUrls: [] }])
  })

  test('retries on a later run an org GitHub did not list', () => {
    const plans = planGithubOrgNewRepos(
      [connected('spdx'), connected('finos')],
      new Map<string, GithubOrgRepoList>([
        ['spdx', { status: 'unavailable' }],
        listedWithKnown('finos', 'new-tool'),
      ]),
      knownRepos('finos'),
      200,
    )

    expect(stepsOf(plans)).toEqual({
      spdx: 'retry-repo-list',
      finos: 'connect-this-run',
    })
  })

  test('takes the orgs with fewer new repositories first, up to the limit of the run', () => {
    const plans = planGithubOrgNewRepos(
      [connected('big'), connected('small'), connected('medium')],
      new Map([
        listedWithKnown('big', 'a', 'b', 'c'),
        listedWithKnown('small', 'a'),
        listedWithKnown('medium', 'a', 'b'),
      ]),
      knownRepos('big', 'small', 'medium'),
      3,
    )

    expect(stepsOf(plans)).toEqual({
      big: 'connect-on-a-later-run',
      small: 'connect-this-run',
      medium: 'connect-this-run',
    })
  })

  test('holds an org when none of the repositories GitHub lists is known to CDP', () => {
    const plans = planGithubOrgNewRepos(
      [connected('spdx')],
      new Map([listed('spdx', 'someone-elses-repo')]),
      ['https://github.com/spdx/tools-java'],
      200,
    )

    expect(stepsOf(plans)).toEqual({ spdx: 'hold-org-changed-on-github' })
  })

  test('still plans the new repositories when CDP repositories of the org left GitHub', () => {
    const plans = planGithubOrgNewRepos(
      [connected('spdx')],
      new Map([listed('spdx', 'tools-java', 'new-tool')]),
      ['https://github.com/spdx/tools-java', 'https://github.com/spdx/deleted-on-github'],
      200,
    )

    expect(stepsOf(plans)).toEqual({ spdx: 'connect-this-run' })
  })

  test('takes the first org even when it is over the limit of the run', () => {
    const plans = planGithubOrgNewRepos(
      [connected('big')],
      new Map([listedWithKnown('big', 'a', 'b', 'c')]),
      knownRepos('big'),
      2,
    )

    expect(stepsOf(plans)).toEqual({ big: 'connect-this-run' })
  })
})
