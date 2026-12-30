import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { recordGithubOrgConnection } from './githubOrgConnectionRecord'
import {
  loadGithubOrgsConnectedBySync,
  loadGithubRepoUrlsInCdp,
  recordGithubOrgIdsOfConnections,
} from './githubOrgNewRepos'
import type { GithubOrgNewRepos } from './githubOrgNewRepos'

const test = withQx(base)

interface Project {
  segmentId: string
  insightsProjectId: string
  integrationId: string
}

async function createProject(qx: QueryExecutor, slug: string): Promise<Project> {
  const { projectGroups } = await createSegments(qx, [
    {
      name: slug,
      slug,
      projects: [{ name: slug, slug, subprojects: [{ name: slug, slug }] }],
    },
  ])
  const segmentId = projectGroups[0].projects[0].subprojects[0].id
  const { id: insightsProjectId }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ($(slug), $(slug), $(segmentId), TRUE, TRUE)
    RETURNING id
    `,
    { slug, segmentId },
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

describe('loadGithubOrgsConnectedBySync', () => {
  test('returns an org once however many times its repositories were connected', async ({ qx }) => {
    const cdpSegmentId = generateUUIDv1()
    const org = { githubOrg: 'SPDX', githubOrgId: 1489953, pccProjectId: 'pcc-spdx', cdpSegmentId }
    await recordGithubOrgConnection(qx, { ...org, repoUrls: ['https://github.com/spdx/one'] })
    await recordGithubOrgConnection(qx, { ...org, repoUrls: ['https://github.com/spdx/two'] })

    expect(await loadGithubOrgsConnectedBySync(qx)).toEqual([
      {
        githubOrg: 'spdx',
        pccProjectId: 'pcc-spdx',
        segmentId: cdpSegmentId,
        githubOrgId: '1489953',
      },
    ])
  })

  test('returns no id for an org connected before ids were kept', async ({ qx }) => {
    const cdpSegmentId = generateUUIDv1()
    await recordGithubOrgConnection(qx, {
      githubOrg: 'spdx',
      githubOrgId: null,
      pccProjectId: 'pcc-spdx',
      cdpSegmentId,
      repoUrls: ['https://github.com/spdx/one'],
    })

    expect(await loadGithubOrgsConnectedBySync(qx)).toEqual([
      { githubOrg: 'spdx', pccProjectId: 'pcc-spdx', segmentId: cdpSegmentId, githubOrgId: null },
    ])
  })
})

describe('recordGithubOrgIdsOfConnections', () => {
  function newRepos(
    githubOrg: string,
    cdpSegmentId: string,
    githubOrgIdToRecord: number | null,
  ): GithubOrgNewRepos {
    return {
      githubOrg,
      githubOrgId: githubOrgIdToRecord,
      pccProjectId: `pcc-${githubOrg.toLowerCase()}`,
      cdpSegmentId,
      cdpProjectSlug: githubOrg.toLowerCase(),
      step: 'nothing-to-connect',
      repoUrls: [],
      githubOrgIdToRecord,
    }
  }

  test('fills the missing id of the orgs asked for and leaves the others alone', async ({ qx }) => {
    const spdx = generateUUIDv1()
    const finos = generateUUIDv1()
    const lfai = generateUUIDv1()
    const row = (githubOrg: string, cdpSegmentId: string, githubOrgId: number | null) =>
      recordGithubOrgConnection(qx, {
        githubOrg,
        githubOrgId,
        pccProjectId: `pcc-${githubOrg}`,
        cdpSegmentId,
        repoUrls: [`https://github.com/${githubOrg}/one`],
      })
    await row('spdx', spdx, null)
    await row('spdx', spdx, null)
    await row('finos', finos, 42)
    await row('lfai', lfai, null)

    await recordGithubOrgIdsOfConnections(qx, [
      newRepos('SPDX', spdx, 1489953),
      newRepos('finos', finos, 7),
      newRepos('lfai', lfai, null),
    ])

    expect(
      await qx.select(
        `
        SELECT "githubOrg", "githubOrgId"::text AS "githubOrgId"
        FROM "pccGithubOrgConnections"
        ORDER BY "githubOrg"
        `,
      ),
    ).toEqual([
      { githubOrg: 'finos', githubOrgId: '42' },
      { githubOrg: 'lfai', githubOrgId: null },
      { githubOrg: 'spdx', githubOrgId: '1489953' },
      { githubOrg: 'spdx', githubOrgId: '1489953' },
    ])
  })
})

describe('loadGithubRepoUrlsInCdp', () => {
  test('returns the repositories of the orgs on any project, removed ones included', async ({
    qx,
  }) => {
    const spdx = await createProject(qx, 'spdx')
    const other = await createProject(qx, 'other')
    await addRepository(qx, spdx, 'https://github.com/SPDX/tools-java')
    await addRepository(qx, other, 'https://github.com/spdx/moved')
    await addRepository(qx, spdx, 'https://github.com/spdx/removed', { deleted: true })
    await addRepository(qx, other, 'git@github.com:spdx/scp-form.git')
    await addRepository(qx, other, 'ssh://git@github.com:2222/spdx/with-port.git')
    await addRepository(qx, other, 'https://github.com/spdx-labs/not-ours')
    await addRepository(qx, other, 'https://github.com/other/spdx/not-the-owner')
    await addRepository(qx, other, 'https://gitlab.com/spdx/not-github')

    expect((await loadGithubRepoUrlsInCdp(qx, ['spdx'])).sort()).toEqual([
      'git@github.com:spdx/scp-form.git',
      'https://github.com/SPDX/tools-java',
      'https://github.com/spdx/moved',
      'https://github.com/spdx/removed',
      'ssh://git@github.com:2222/spdx/with-port.git',
    ])
  })

  test('returns nothing when no org is asked for', async ({ qx }) => {
    expect(await loadGithubRepoUrlsInCdp(qx, [])).toEqual([])
  })
})
