import { afterEach, describe, expect, test, vi } from 'vitest'

import {
  parseGithubOrgRow,
  readGithubOrgConnectionLimits,
  readGithubOrgSyncMode,
  summarizeGithubOrgs,
} from './githubOrgs'
import type { PccGithubOrg } from './githubOrgs'

const SPDX = 'a0941000002wBz9AAE'
const ASWF = 'a092M00001IfTjGQAV'
const RAWTOACES = 'a092M00001KWjDZQA1'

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

describe('readGithubOrgSyncMode', () => {
  afterEach(() => {
    vi.unstubAllEnvs()
  })

  test('is off when the switch is not set', () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', '')

    expect(readGithubOrgSyncMode()).toBe('off')
  })

  test('reads the dry run', () => {
    vi.stubEnv('PCC_GITHUB_ORG_SYNC', 'dry-run')

    expect(readGithubOrgSyncMode()).toBe('dry-run')
  })
})

describe('readGithubOrgConnectionLimits', () => {
  test('connects ten orgs and two hundred repositories a run unless told otherwise', () => {
    expect(readGithubOrgConnectionLimits({})).toEqual({ maxOrgsPerRun: 10, maxReposPerRun: 200 })
  })

  test('reads both limits from the environment', () => {
    const env = {
      PCC_GITHUB_ORG_SYNC_MAX_PER_RUN: '3',
      PCC_GITHUB_ORG_SYNC_MAX_REPOS_PER_RUN: '50',
    }

    expect(readGithubOrgConnectionLimits(env)).toEqual({ maxOrgsPerRun: 3, maxReposPerRun: 50 })
  })

  test.each(['0', '-2', '2.5', 'many', ''])('falls back to the usual limits for %j', (value) => {
    const env = {
      PCC_GITHUB_ORG_SYNC_MAX_PER_RUN: value,
      PCC_GITHUB_ORG_SYNC_MAX_REPOS_PER_RUN: value,
    }

    expect(readGithubOrgConnectionLimits(env)).toEqual({ maxOrgsPerRun: 10, maxReposPerRun: 200 })
  })
})

describe('parseGithubOrgRow', () => {
  test('reads an org with its PCC project', () => {
    const parsed = parseGithubOrgRow({
      GITHUB_ORG: 'AcademySoftwareFoundation',
      PROJECT_ID: ASWF,
      SHARED: true,
      PROJECT_NAME: 'Academy Software Foundation (ASWF)',
      PROJECT_SLUG: 'aswf',
      PROJECT_STATUS: 'Active',
      CHILD_PROJECTS: 19,
    })

    expect(parsed).toEqual({
      githubOrg: 'AcademySoftwareFoundation',
      pccProjectId: ASWF,
      markedShared: true,
      pccProjectName: 'Academy Software Foundation (ASWF)',
      pccProjectSlug: 'aswf',
      pccProjectStatus: 'Active',
      pccChildProjects: 19,
    })
  })

  test('trims the org and the project id', () => {
    const parsed = parseGithubOrgRow({ GITHUB_ORG: ' spdx ', PROJECT_ID: ` ${SPDX} ` })

    expect(parsed).toMatchObject({ githubOrg: 'spdx', pccProjectId: SPDX })
  })

  test('keeps an org whose project PCC no longer has', () => {
    const parsed = parseGithubOrgRow({
      GITHUB_ORG: 'spdx',
      PROJECT_ID: SPDX,
      SHARED: null,
      PROJECT_NAME: null,
      PROJECT_SLUG: null,
      PROJECT_STATUS: null,
      CHILD_PROJECTS: 0,
    })

    expect(parsed).toEqual(
      org({ pccProjectName: null, pccProjectSlug: null, pccProjectStatus: null }),
    )
  })

  test('reads a child count exported as a big integer', () => {
    const parsed = parseGithubOrgRow({
      GITHUB_ORG: 'spdx',
      PROJECT_ID: SPDX,
      CHILD_PROJECTS: BigInt(3),
    })

    expect(parsed?.pccChildProjects).toBe(3)
  })

  test('reads a child count exported as fixed-width bytes', () => {
    const parsed = parseGithubOrgRow({
      GITHUB_ORG: 'spdx',
      PROJECT_ID: SPDX,
      CHILD_PROJECTS: Buffer.from([0, 0, 0, 19]),
    })

    expect(parsed?.pccChildProjects).toBe(19)
  })

  test.each([
    { shared: true, expected: true },
    { shared: 'TRUE', expected: true },
    { shared: false, expected: false },
    { shared: 'false', expected: false },
    { shared: null, expected: false },
  ])('reads shared $shared as $expected', ({ shared, expected }) => {
    const parsed = parseGithubOrgRow({ GITHUB_ORG: 'spdx', PROJECT_ID: SPDX, SHARED: shared })

    expect(parsed?.markedShared).toBe(expected)
  })

  test.each([
    { name: 'the org', raw: { GITHUB_ORG: '  ', PROJECT_ID: SPDX } },
    { name: 'the project id', raw: { GITHUB_ORG: 'spdx', PROJECT_ID: null } },
  ])('rejects a row without $name', ({ raw }) => {
    expect(parseGithubOrgRow(raw)).toBeNull()
  })
})

describe('summarizeGithubOrgs', () => {
  test('counts an org linked to two PCC projects once', () => {
    const summary = summarizeGithubOrgs([
      org({ githubOrg: 'AcademySoftwareFoundation', pccProjectId: ASWF }),
      org({ githubOrg: 'academysoftwarefoundation', pccProjectId: RAWTOACES }),
      org(),
    ])

    expect(summary).toMatchObject({ rows: 3, orgs: 2, orgsOnSeveralPccProjects: 1 })
  })

  test('counts shared orgs, parent projects and projects missing in PCC', () => {
    const summary = summarizeGithubOrgs([
      org({ githubOrg: 'aswf', pccProjectId: ASWF, markedShared: true, pccChildProjects: 19 }),
      org({ githubOrg: 'gone', pccProjectName: null, pccProjectStatus: null }),
      org(),
    ])

    expect(summary).toMatchObject({
      rowsMarkedShared: 1,
      rowsOnPccProjectsWithChildren: 1,
      rowsWithoutPccProject: 1,
    })
  })

  test('groups the rows by PCC project status', () => {
    const summary = summarizeGithubOrgs([
      org(),
      org({ githubOrg: 'fidopower', pccProjectStatus: 'Archived' }),
      org({ githubOrg: 'gone', pccProjectStatus: null }),
    ])

    expect(summary.byPccProjectStatus).toEqual({ Active: 1, Archived: 1, unknown: 1 })
  })

  test('is empty for an empty export', () => {
    expect(summarizeGithubOrgs([])).toEqual({
      rows: 0,
      orgs: 0,
      orgsOnSeveralPccProjects: 0,
      rowsMarkedShared: 0,
      rowsOnPccProjectsWithChildren: 0,
      rowsWithoutPccProject: 0,
      byPccProjectStatus: {},
    })
  })
})
