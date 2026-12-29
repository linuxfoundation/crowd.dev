import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import {
  loadGithubOrgStops,
  loadGithubOrgTargets,
  loadPccProjectIdsOnOtherCdpLevels,
} from './githubOrgChecks'

const test = withQx(base)

const SPDX = 'pcc-spdx'
const AGL = 'pcc-agl'

interface Project {
  segmentId: string
  insightsProjectId: string
  integrationId: string
}

interface ProjectOptions {
  pccProjectId: string | null
  status?: SegmentStatus
  isLF?: boolean
  groupPccProjectId?: string | null
}

async function createProject(
  qx: QueryExecutor,
  slug: string,
  {
    pccProjectId,
    status = SegmentStatus.ACTIVE,
    isLF = true,
    groupPccProjectId = null,
  }: ProjectOptions,
): Promise<Project> {
  const { projectGroups } = await createSegments(qx, [
    {
      name: slug,
      slug,
      isLF,
      sourceId: groupPccProjectId,
      projects: [
        {
          name: slug,
          slug,
          isLF,
          subprojects: [{ name: slug, slug, isLF, status, sourceId: pccProjectId }],
        },
      ],
    },
  ])
  const segmentId = projectGroups[0].projects[0].subprojects[0].id
  const { id: insightsProjectId }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ($(slug), $(slug), $(segmentId), $(isLF), TRUE)
    RETURNING id
    `,
    { slug, segmentId, isLF },
  )
  const integrationId = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO integrations (id, platform, status, "tenantId", "segmentId", "createdAt", "updatedAt")
    VALUES ($(integrationId), 'git', 'done', $(tenantId), $(segmentId), NOW(), NOW())
    `,
    { integrationId, tenantId: DEFAULT_TENANT_ID, segmentId },
  )
  return { segmentId, insightsProjectId, integrationId }
}

async function addRepository(
  qx: QueryExecutor,
  project: Project,
  url: string,
  { deleted = false }: { deleted?: boolean } = {},
): Promise<void> {
  await qx.result(
    `
    INSERT INTO repositories
      (url, "segmentId", "gitIntegrationId", "sourceIntegrationId", "insightsProjectId", "deletedAt")
    VALUES
      ($(url), $(segmentId), $(integrationId), $(integrationId), $(insightsProjectId), $(deletedAt))
    `,
    { ...project, url, deletedAt: deleted ? new Date() : null },
  )
}

async function decide(
  qx: QueryExecutor,
  githubOrg: string,
  pccProjectId: string,
  decision: string,
  reason: string,
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "pccGithubOrgDecisions" ("githubOrg", "pccProjectId", decision, reason, "decidedBy")
    VALUES ($(githubOrg), $(pccProjectId), $(decision), $(reason), 'joana')
    `,
    { githubOrg, pccProjectId, decision, reason },
  )
}

describe('loadGithubOrgTargets', () => {
  test('returns the sub-project of each PCC project with its status and LF flag', async ({
    qx,
  }) => {
    const spdx = await createProject(qx, 'spdx', { pccProjectId: SPDX })
    const fidopower = await createProject(qx, 'fidopower', {
      pccProjectId: 'pcc-fidopower',
      status: SegmentStatus.ARCHIVED,
      isLF: false,
    })

    expect(await loadGithubOrgTargets(qx, [SPDX, 'pcc-fidopower'])).toEqual([
      {
        segmentId: fidopower.segmentId,
        slug: 'fidopower',
        pccProjectId: 'pcc-fidopower',
        status: SegmentStatus.ARCHIVED,
        isLF: false,
        hasInsightsProject: true,
        repos: 0,
        githubOrgsWithRepos: [],
      },
      {
        segmentId: spdx.segmentId,
        slug: 'spdx',
        pccProjectId: SPDX,
        status: SegmentStatus.ACTIVE,
        isLF: true,
        hasInsightsProject: true,
        repos: 0,
        githubOrgsWithRepos: [],
      },
    ])
  })

  test('tells when the sub-project has no Insights project, or only a deleted one', async ({
    qx,
  }) => {
    const spdx = await createProject(qx, 'spdx', { pccProjectId: SPDX })
    await qx.result(`UPDATE "insightsProjects" SET "deletedAt" = NOW() WHERE id = $(id)`, {
      id: spdx.insightsProjectId,
    })

    expect(await loadGithubOrgTargets(qx, [SPDX])).toMatchObject([{ hasInsightsProject: false }])
  })

  test('counts the live repositories of the sub-project and names their GitHub orgs', async ({
    qx,
  }) => {
    const spdx = await createProject(qx, 'spdx', { pccProjectId: SPDX })
    await addRepository(qx, spdx, 'https://github.com/SPDX/tools-java')
    await addRepository(qx, spdx, 'https://github.com/spdx/spdx-spec')
    await addRepository(qx, spdx, 'https://github.com/spdx-archive/old-tools')
    await addRepository(qx, spdx, 'https://github.com/spdx/removed', { deleted: true })

    const [target] = await loadGithubOrgTargets(qx, [SPDX])

    expect(target.repos).toBe(3)
    expect(target.githubOrgsWithRepos).toEqual(['spdx', 'spdx-archive'])
  })

  test.for([
    'http://github.com/spdx/tools-java',
    'https://www.github.com/spdx/tools-java',
    'git@github.com:spdx/tools-java.git',
    'ssh://git@github.com/spdx/tools-java.git',
    'github.com/spdx/tools-java',
  ])('names the GitHub org of a repository stored as %s', async (url, { qx }) => {
    const spdx = await createProject(qx, 'spdx', { pccProjectId: SPDX })
    await addRepository(qx, spdx, url)

    const [target] = await loadGithubOrgTargets(qx, [SPDX])

    expect(target).toMatchObject({ repos: 1, githubOrgsWithRepos: ['spdx'] })
  })

  test('counts repositories that are not on GitHub without naming an org for them', async ({
    qx,
  }) => {
    const agl = await createProject(qx, 'agl', { pccProjectId: AGL })
    await addRepository(qx, agl, 'https://gerrit.automotivelinux.org/gerrit/AGL/meta-agl')
    await addRepository(qx, agl, 'https://gitlab.com/agl/agl-demo')

    const [target] = await loadGithubOrgTargets(qx, [AGL])

    expect(target).toMatchObject({ repos: 2, githubOrgsWithRepos: [] })
  })

  test('leaves out the repositories of other sub-projects', async ({ qx }) => {
    await createProject(qx, 'spdx', { pccProjectId: SPDX })
    const other = await createProject(qx, 'spdx-tools', { pccProjectId: 'pcc-spdx-tools' })
    await addRepository(qx, other, 'https://github.com/spdx/tools-python')

    const [target] = await loadGithubOrgTargets(qx, [SPDX])

    expect(target).toMatchObject({ slug: 'spdx', repos: 0, githubOrgsWithRepos: [] })
  })

  test('returns every sub-project that carries the same PCC project id', async ({ qx }) => {
    await createProject(qx, 'spdx', { pccProjectId: SPDX })
    await createProject(qx, 'spdx-copy', { pccProjectId: SPDX })

    const targets = await loadGithubOrgTargets(qx, [SPDX])

    expect(targets.map(({ slug }) => slug)).toEqual(['spdx', 'spdx-copy'])
  })

  test('ignores project groups and projects that carry the PCC project id', async ({ qx }) => {
    await createProject(qx, 'openjs', { pccProjectId: null, groupPccProjectId: 'pcc-openjs' })

    expect(await loadGithubOrgTargets(qx, ['pcc-openjs'])).toEqual([])
  })

  test('returns nothing for PCC projects that CDP does not have', async ({ qx }) => {
    await createProject(qx, 'spdx', { pccProjectId: SPDX })

    expect(await loadGithubOrgTargets(qx, ['pcc-unknown'])).toEqual([])
    expect(await loadGithubOrgTargets(qx, [])).toEqual([])
  })
})

describe('loadPccProjectIdsOnOtherCdpLevels', () => {
  test('returns the PCC projects that a project group or project carries', async ({ qx }) => {
    await createProject(qx, 'openjs', { pccProjectId: 'pcc-node', groupPccProjectId: 'pcc-openjs' })

    expect(await loadPccProjectIdsOnOtherCdpLevels(qx, ['pcc-openjs', 'pcc-node'])).toEqual([
      'pcc-openjs',
    ])
  })

  test('returns nothing for PCC projects that CDP does not have', async ({ qx }) => {
    await createProject(qx, 'openjs', { pccProjectId: 'pcc-node', groupPccProjectId: 'pcc-openjs' })

    expect(await loadPccProjectIdsOnOtherCdpLevels(qx, ['pcc-unknown'])).toEqual([])
    expect(await loadPccProjectIdsOnOtherCdpLevels(qx, [])).toEqual([])
  })
})

describe('loadGithubOrgStops', () => {
  test('returns the orgs a person held or sent back to PCC', async ({ qx }) => {
    await decide(qx, 'hpc', 'pcc-charliecloud', 'hold', 'not project code: broad org')
    await decide(qx, 'zosopentools', 'pcc-zopen', 'fix-in-pcc', 'renamed to zopencommunity')

    const stops = await loadGithubOrgStops(qx)

    expect(stops.sort((a, b) => a.githubOrg.localeCompare(b.githubOrg))).toEqual([
      {
        githubOrg: 'hpc',
        pccProjectId: 'pcc-charliecloud',
        decision: 'hold',
        reason: 'not project code: broad org',
      },
      {
        githubOrg: 'zosopentools',
        pccProjectId: 'pcc-zopen',
        decision: 'fix-in-pcc',
        reason: 'renamed to zopencommunity',
      },
    ])
  })

  test('leaves out the orgs a person decided to connect', async ({ qx }) => {
    await decide(qx, 'gruntjs', 'pcc-grunt', 'connect', 'shared only by name')

    expect(await loadGithubOrgStops(qx)).toEqual([])
  })

  test('refuses an org name that is not lower case', async ({ qx }) => {
    await expect(decide(qx, 'HPC', 'pcc-charliecloud', 'hold', 'broad org')).rejects.toThrow(
      /check/i,
    )
  })

  test('refuses a second decision on the same org and PCC project', async ({ qx }) => {
    await decide(qx, 'hpc', 'pcc-charliecloud', 'hold', 'broad org')

    await expect(decide(qx, 'hpc', 'pcc-charliecloud', 'connect', 'checked')).rejects.toThrow(
      /unique|duplicate/i,
    )
  })
})
