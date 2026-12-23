import { describe, expect, test } from 'vitest'

import { SegmentStatus } from '@crowd/types'

import { checkGithubOrgs, countByOutcome } from './githubOrgChecks'
import type { GithubOrgFacts, GithubOrgStop, GithubOrgTarget } from './githubOrgChecks'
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

function outcomeOf(row: PccGithubOrg, given: GithubOrgFacts = facts()): string {
  return checkGithubOrgs([row], given)[0].outcome
}

describe('checkGithubOrgs', () => {
  test('passes an org whose project is active, LF and without code in CDP', () => {
    expect(checkGithubOrgs([org()], facts())).toEqual([
      {
        githubOrg: 'spdx',
        pccProjectId: SPDX,
        pccProjectName: 'SPDX',
        outcome: 'passes-data-checks',
        cdpProjectSlug: 'spdx',
        reposOnCdpProject: 0,
        orgReposOnOtherCdpProjects: 0,
        orgReposRemovedFromCdp: 0,
        reason: null,
      },
    ])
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
      'passes-data-checks',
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

  test('reports an org as already in CDP when the project has repositories of that org', () => {
    const targets = [target({ repos: 12, githubOrgsWithRepos: ['spdx'] })]

    expect(checkGithubOrgs([org({ githubOrg: 'SPDX' })], facts({ targets }))[0]).toMatchObject({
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
      checkGithubOrgs([org({ githubOrg: 'SPDX' })], facts({ orgRepoPlacements }))[0],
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

    expect(checkGithubOrgs([org()], facts({ orgRepoPlacements }))[0]).toMatchObject({
      outcome: 'hold-org-repos-removed-from-cdp',
      orgReposOnOtherCdpProjects: 0,
      orgReposRemovedFromCdp: 3,
    })
  })

  test('ignores the repositories that other orgs have in CDP', () => {
    const orgRepoPlacements = [
      { owner: 'spdx-archive', segmentId: OTHER_SEGMENT, repos: 4, removedRepos: 2 },
    ]

    expect(outcomeOf(org(), facts({ orgRepoPlacements }))).toBe('passes-data-checks')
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

    expect(checkGithubOrgs([org()], given)[0]).toMatchObject({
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

    expect(checkGithubOrgs([org({ pccProjectStatus: 'Archived' })], given)[0]).toMatchObject({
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

    expect(checkGithubOrgs(rows, facts({ targets })).map(({ outcome }) => outcome)).toEqual([
      'hold-org-on-several-pcc-projects',
      'hold-org-on-several-pcc-projects',
    ])
  })

  test('holds an org a person decided to hold, with the reason they gave', () => {
    expect(checkGithubOrgs([org()], facts({ stops: [stop()] }))[0]).toMatchObject({
      outcome: 'hold-decision',
      reason: 'not project code: landscape org',
    })
  })

  test('sends an org back to PCC when a person recorded that PCC has it wrong', () => {
    const stops = [stop({ decision: 'fix-in-pcc', reason: 'renamed to spdx-new' })]

    expect(checkGithubOrgs([org()], facts({ stops }))[0]).toMatchObject({
      outcome: 'fix-in-pcc',
      reason: 'renamed to spdx-new',
    })
  })

  test('matches the decision of a person whatever the case of the org name in PCC', () => {
    expect(outcomeOf(org({ githubOrg: 'SPDX' }), facts({ stops: [stop()] }))).toBe('hold-decision')
  })

  test('ignores the decision taken for the same org on another PCC project', () => {
    expect(outcomeOf(org(), facts({ stops: [stop({ pccProjectId: ZOPEN })] }))).toBe(
      'passes-data-checks',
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

describe('countByOutcome', () => {
  test('counts the rows of each outcome and leaves out the outcomes nobody got', () => {
    const rows = [
      org(),
      org({ githubOrg: 'spdx-tools', markedShared: true }),
      org({ githubOrg: 'spdx-spec', markedShared: true }),
    ]

    expect(countByOutcome(checkGithubOrgs(rows, facts()))).toEqual({
      'passes-data-checks': 1,
      'hold-marked-shared': 2,
    })
  })
})
