import { describe, expect, test } from 'vitest'

import { SegmentStatus } from '@crowd/types'

import { checkGithubOrgs, countByOutcome, githubOrgsToLookUp } from './githubOrgChecks'
import type { GithubOrgFacts, GithubOrgStop, GithubOrgTarget } from './githubOrgChecks'
import type { GithubOrgLookup } from './githubOrgLookup'
import type { PccGithubOrg } from './githubOrgs'

const SPDX = 'a0941000002wBz9AAE'
const ZOPEN = 'a09410000182dD2AAI'
const SPDX_SEGMENT = '6f5c3c0e-5f0b-4d53-9f0e-2f0c1c1f7a01'
const OTHER_SEGMENT = 'b1b9d0a4-7d55-4c58-8d0e-0a2f6c2b9c02'

function org(overrides: Partial<PccGithubOrg> = {}): PccGithubOrg {
  return {
    githubOrg: 'spdx',
    pccProjectId: SPDX,
    markedShared: false,
    pccProjectName: 'SPDX',
    pccProjectSlug: 'spdx',
    pccProjectStatus: 'Active',
    pccChildProjects: 0,
    ...overrides,
  }
}

function target(overrides: Partial<GithubOrgTarget> = {}): GithubOrgTarget {
  return {
    segmentId: SPDX_SEGMENT,
    slug: 'spdx',
    pccProjectId: SPDX,
    status: SegmentStatus.ACTIVE,
    isLF: true,
    hasInsightsProject: true,
    repos: 0,
    githubOrgsWithRepos: [],
    ...overrides,
  }
}

function stop(overrides: Partial<GithubOrgStop> = {}): GithubOrgStop {
  return {
    githubOrg: 'spdx',
    pccProjectId: SPDX,
    decision: 'hold',
    reason: 'not project code: landscape org',
    ...overrides,
  }
}

function facts(overrides: Partial<GithubOrgFacts> = {}): GithubOrgFacts {
  return {
    targets: [target()],
    pccProjectIdsOnOtherCdpLevels: [],
    orgRepoPlacements: [],
    stops: [],
    ...overrides,
  }
}

type GithubLookups = Map<string, GithubOrgLookup>

function onGithub(lookup: GithubOrgLookup, githubOrg = 'spdx'): GithubLookups {
  return new Map([[githubOrg, lookup]])
}

function organization(publicRepos = 12): GithubOrgLookup {
  return { status: 'found', githubOrgId: 1489953, isOrganization: true, publicRepos }
}

const SPDX_ON_GITHUB = onGithub(organization())

function outcomeOf(
  row: PccGithubOrg,
  given: GithubOrgFacts = facts(),
  githubLookups: GithubLookups = SPDX_ON_GITHUB,
): string {
  return checkGithubOrgs([row], given, githubLookups)[0].outcome
}

describe('checkGithubOrgs', () => {
  test('is ready to connect an org that passes every check', () => {
    expect(checkGithubOrgs([org()], facts(), SPDX_ON_GITHUB)).toEqual([
      {
        githubOrg: 'spdx',
        pccProjectId: SPDX,
        pccProjectName: 'SPDX',
        outcome: 'ready-to-connect',
        cdpSegmentId: SPDX_SEGMENT,
        cdpProjectSlug: 'spdx',
        reposOnCdpProject: 0,
        orgReposOnOtherCdpProjects: 0,
        orgReposRemovedFromCdp: 0,
        orgPublicReposOnGithub: 12,
        githubOrgId: 1489953,
        reason: null,
      },
    ])
  })

  test('sends an org back to PCC when GitHub does not know it', () => {
    expect(checkGithubOrgs([org()], facts(), onGithub({ status: 'not-found' }))[0]).toMatchObject({
      outcome: 'fix-in-pcc-org-not-on-github',
      orgPublicReposOnGithub: null,
    })
  })

  test('sends an org back to PCC when the name belongs to a personal account', () => {
    const personalAccount = onGithub({
      status: 'found',
      githubOrgId: 7,
      isOrganization: false,
      publicRepos: 3,
    })

    expect(outcomeOf(org(), facts(), personalAccount)).toBe('fix-in-pcc-org-is-a-user')
  })

  test('sends an org back to PCC before holding it for any other reason', () => {
    const given = facts({ targets: [target({ repos: 5 })], stops: [stop()] })

    expect(outcomeOf(org({ markedShared: true }), given, onGithub({ status: 'not-found' }))).toBe(
      'fix-in-pcc-org-not-on-github',
    )
  })

  test('matches the answer of GitHub whatever the case of the org name in PCC', () => {
    expect(
      outcomeOf(org({ githubOrg: ' SPDX ' }), facts(), onGithub({ status: 'not-found' })),
    ).toBe('fix-in-pcc-org-not-on-github')
  })

  test.each([
    [99, 'ready-to-connect'],
    [100, 'hold-org-too-big'],
    [268, 'hold-org-too-big'],
  ])('with %i public repositories on GitHub the org gets %s', (publicRepos, outcome) => {
    expect(outcomeOf(org(), facts(), onGithub(organization(publicRepos)))).toBe(outcome)
  })

  test('waits for an org that has no public repositories on GitHub', () => {
    expect(outcomeOf(org(), facts(), onGithub(organization(0)))).toBe(
      'wait-org-has-no-public-repos',
    )
  })

  test.each([
    ['GitHub did not answer', onGithub({ status: 'unavailable' })],
    ['GitHub was not asked', new Map()],
  ])('retries on a later run an org that passes the other checks when %s', (_, githubLookups) => {
    expect(outcomeOf(org(), facts(), githubLookups)).toBe('retry-github-lookup')
  })

  test('holds an org for what CDP knows even when GitHub did not answer', () => {
    expect(
      outcomeOf(org({ markedShared: true }), facts(), onGithub({ status: 'unavailable' })),
    ).toBe('hold-marked-shared')
  })

  test('holds an org with repositories elsewhere in CDP before looking at its size', () => {
    const orgRepoPlacements = [
      { owner: 'spdx', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 0 },
    ]

    expect(outcomeOf(org(), facts({ orgRepoPlacements }), onGithub(organization(268)))).toBe(
      'hold-org-repos-on-other-cdp-projects',
    )
  })

  test('skips an org whose PCC project is not found', () => {
    expect(outcomeOf(org({ pccProjectName: null, pccProjectStatus: null }))).toBe(
      'skip-pcc-project-not-found',
    )
  })

  test.each(['Archived', 'Formation - Engaged', 'Prospect', null])(
    'skips an org whose PCC project has status %s',
    (pccProjectStatus) => {
      expect(outcomeOf(org({ pccProjectStatus }))).toBe('skip-pcc-project-not-active')
    },
  )

  test('waits when CDP has no sub-project with the PCC project id', () => {
    expect(outcomeOf(org(), facts({ targets: [target({ pccProjectId: ZOPEN })] }))).toBe(
      'wait-no-cdp-project',
    )
  })

  test('holds when CDP has the PCC project only as a project group or project', () => {
    const given = facts({ targets: [], pccProjectIdsOnOtherCdpLevels: [SPDX] })

    expect(outcomeOf(org(), given)).toBe('hold-no-cdp-subproject')
  })

  test('looks at the sub-project when the PCC project id is on other levels too', () => {
    expect(outcomeOf(org(), facts({ pccProjectIdsOnOtherCdpLevels: [SPDX] }))).toBe(
      'ready-to-connect',
    )
  })

  test('holds when several CDP sub-projects carry the same PCC project id', () => {
    const targets = [target(), target({ segmentId: OTHER_SEGMENT })]

    expect(outcomeOf(org(), facts({ targets }))).toBe('hold-several-cdp-projects')
  })

  test.each([SegmentStatus.ARCHIVED, SegmentStatus.FORMATION, SegmentStatus.PROSPECT])(
    'skips an org whose CDP project has status %s',
    (status) => {
      expect(outcomeOf(org(), facts({ targets: [target({ status })] }))).toBe(
        'skip-cdp-project-not-active',
      )
    },
  )

  test('skips an org whose CDP project is not an LF project', () => {
    expect(outcomeOf(org(), facts({ targets: [target({ isLF: false })] }))).toBe(
      'skip-cdp-project-not-lf',
    )
  })

  test('holds an org whose CDP project has no Insights project to attach repositories to', () => {
    const targets = [target({ hasInsightsProject: false })]

    expect(outcomeOf(org(), facts({ targets }))).toBe('hold-cdp-project-has-no-insights-project')
    expect(githubOrgsToLookUp([org()], facts({ targets }))).toEqual([])
  })

  test('reports an org as already in CDP when the project has repositories of that org', () => {
    const targets = [target({ repos: 12, githubOrgsWithRepos: ['spdx'] })]

    expect(
      checkGithubOrgs([org({ githubOrg: 'SPDX' })], facts({ targets }), SPDX_ON_GITHUB)[0],
    ).toMatchObject({
      outcome: 'already-in-cdp',
      reposOnCdpProject: 12,
    })
  })

  test('holds an org when the project already has code from somewhere else', () => {
    const targets = [target({ repos: 3, githubOrgsWithRepos: ['spdx-archive'] })]

    expect(outcomeOf(org(), facts({ targets }))).toBe('hold-project-has-code')
  })

  test('holds an org when the project has code that is not on GitHub', () => {
    expect(outcomeOf(org(), facts({ targets: [target({ repos: 40 })] }))).toBe(
      'hold-project-has-code',
    )
  })

  test('holds an org whose repositories sit on another CDP project', () => {
    const orgRepoPlacements = [
      { owner: 'spdx', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 0 },
    ]

    expect(
      checkGithubOrgs(
        [org({ githubOrg: 'SPDX' })],
        facts({ orgRepoPlacements }),
        SPDX_ON_GITHUB,
      )[0],
    ).toMatchObject({
      outcome: 'hold-org-repos-on-other-cdp-projects',
      orgReposOnOtherCdpProjects: 4,
      orgReposRemovedFromCdp: 0,
    })
  })

  test('holds an org whose repositories were removed from CDP before', () => {
    const orgRepoPlacements = [
      { owner: 'spdx', segmentId: SPDX_SEGMENT, repos: 0, removedRepos: 2 },
      { owner: 'spdx', segmentId: OTHER_SEGMENT, repos: 0, removedRepos: 1 },
    ]

    expect(checkGithubOrgs([org()], facts({ orgRepoPlacements }), SPDX_ON_GITHUB)[0]).toMatchObject(
      {
        outcome: 'hold-org-repos-removed-from-cdp',
        orgReposOnOtherCdpProjects: 0,
        orgReposRemovedFromCdp: 3,
      },
    )
  })

  test('ignores the repositories that other orgs have in CDP', () => {
    const orgRepoPlacements = [
      { owner: 'spdx-archive', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 2 },
    ]

    expect(outcomeOf(org(), facts({ orgRepoPlacements }))).toBe('ready-to-connect')
  })

  test('holds for the code of the project before looking at the org elsewhere in CDP', () => {
    const given = facts({
      targets: [target({ repos: 3, githubOrgsWithRepos: ['spdx-archive'] })],
      orgRepoPlacements: [{ owner: 'spdx', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 0 }],
    })

    expect(outcomeOf(org(), given)).toBe('hold-project-has-code')
  })

  test('reports where else the org has repositories when it is already on the project', () => {
    const given = facts({
      targets: [target({ repos: 12, githubOrgsWithRepos: ['spdx'] })],
      orgRepoPlacements: [
        { owner: 'spdx', segmentId: SPDX_SEGMENT, repos: 12, removedRepos: 1 },
        { owner: 'spdx', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 0 },
      ],
    })

    expect(checkGithubOrgs([org()], given, SPDX_ON_GITHUB)[0]).toMatchObject({
      outcome: 'already-in-cdp',
      orgReposOnOtherCdpProjects: 4,
      orgReposRemovedFromCdp: 1,
    })
  })

  test('leaves the own project out of the count for an org skipped for its PCC status', () => {
    const given = facts({
      targets: [target({ repos: 12, githubOrgsWithRepos: ['spdx'] })],
      orgRepoPlacements: [
        { owner: 'spdx', segmentId: SPDX_SEGMENT, repos: 12, removedRepos: 0 },
        { owner: 'spdx', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 0 },
      ],
    })

    expect(
      checkGithubOrgs([org({ pccProjectStatus: 'Archived' })], given, SPDX_ON_GITHUB)[0],
    ).toMatchObject({
      outcome: 'skip-pcc-project-not-active',
      orgReposOnOtherCdpProjects: 4,
    })
  })

  test('holds an org that PCC marks as shared', () => {
    expect(outcomeOf(org({ markedShared: true }))).toBe('hold-marked-shared')
  })

  test('holds every row of an org linked to several PCC projects', () => {
    const rows = [
      org({ githubOrg: 'zopen-community' }),
      org({ githubOrg: 'Zopen-Community', pccProjectId: ZOPEN, pccProjectName: 'Zopen' }),
    ]
    const targets = [target(), target({ pccProjectId: ZOPEN, slug: 'zopen' })]

    expect(
      checkGithubOrgs(rows, facts({ targets }), new Map()).map(({ outcome }) => outcome),
    ).toEqual(['hold-org-on-several-pcc-projects', 'hold-org-on-several-pcc-projects'])
  })

  test('holds an org a person decided to hold, with the reason they gave', () => {
    expect(checkGithubOrgs([org()], facts({ stops: [stop()] }), SPDX_ON_GITHUB)[0]).toMatchObject({
      outcome: 'hold-decision',
      reason: 'not project code: landscape org',
    })
  })

  test('sends an org back to PCC when a person recorded that PCC has it wrong', () => {
    const stops = [stop({ decision: 'fix-in-pcc', reason: 'renamed to spdx-new' })]

    expect(checkGithubOrgs([org()], facts({ stops }), SPDX_ON_GITHUB)[0]).toMatchObject({
      outcome: 'fix-in-pcc',
      reason: 'renamed to spdx-new',
    })
  })

  test('matches the decision of a person whatever the case of the org name in PCC', () => {
    expect(outcomeOf(org({ githubOrg: 'SPDX' }), facts({ stops: [stop()] }))).toBe('hold-decision')
  })

  test('ignores the decision taken for the same org on another PCC project', () => {
    expect(outcomeOf(org(), facts({ stops: [stop({ pccProjectId: ZOPEN })] }))).toBe(
      'ready-to-connect',
    )
  })

  test('gives the decision of a person before the shared mark and the code already in CDP', () => {
    const given = facts({ targets: [target({ repos: 5 })], stops: [stop()] })

    expect(outcomeOf(org({ markedShared: true }), given)).toBe('hold-decision')
  })

  test('reports an org already in CDP as such even when a person held it', () => {
    const given = facts({
      targets: [target({ repos: 5, githubOrgsWithRepos: ['spdx'] })],
      stops: [stop()],
    })

    expect(outcomeOf(org({ markedShared: true }), given)).toBe('already-in-cdp')
  })

  test('skips a closed project before looking at anything else', () => {
    const given = facts({
      targets: [
        target({ status: SegmentStatus.ARCHIVED, repos: 5, githubOrgsWithRepos: ['spdx'] }),
      ],
      stops: [stop()],
    })

    expect(outcomeOf(org(), given)).toBe('skip-cdp-project-not-active')
  })
})

describe('githubOrgsToLookUp', () => {
  test('asks GitHub once about each org that CDP data does not settle', () => {
    const rows = [
      org({ githubOrg: 'SPDX' }),
      org({ githubOrg: 'spdx', markedShared: true }),
      org({ githubOrg: 'zopen-community', pccProjectId: ZOPEN, pccProjectName: 'Zopen' }),
    ]
    const targets = [target(), target({ pccProjectId: ZOPEN, slug: 'zopen', repos: 3 })]

    expect(githubOrgsToLookUp(rows, facts({ targets }))).toEqual(['spdx', 'zopen-community'])
  })

  test('leaves out the orgs that are skipped, waiting or already in CDP', () => {
    const rows = [
      org({ githubOrg: 'archived', pccProjectStatus: 'Archived' }),
      org({ githubOrg: 'not-in-cdp', pccProjectId: 'a09410000182dD3AAI' }),
      org({ githubOrg: 'zopen-community', pccProjectId: ZOPEN, pccProjectName: 'Zopen' }),
    ]
    const targets = [
      target(),
      target({ pccProjectId: ZOPEN, repos: 9, githubOrgsWithRepos: ['zopen-community'] }),
    ]

    expect(githubOrgsToLookUp(rows, facts({ targets }))).toEqual([])
  })
})

describe('countByOutcome', () => {
  test('counts the rows of each outcome and leaves out the outcomes nobody got', () => {
    const rows = [
      org(),
      org({ githubOrg: 'spdx-tools', markedShared: true }),
      org({ githubOrg: 'spdx-spec', markedShared: true }),
    ]

    expect(countByOutcome(checkGithubOrgs(rows, facts(), SPDX_ON_GITHUB))).toEqual({
      'ready-to-connect': 1,
      'hold-marked-shared': 2,
    })
  })
})
