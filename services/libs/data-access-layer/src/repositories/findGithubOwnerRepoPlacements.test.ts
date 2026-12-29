import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { createInsightsProject } from '../collections'
import { findGithubOwnerRepoPlacements, insertRepositories } from './index'

const test = withQx(base)

interface Project {
  segmentId: string
  insightsProjectId: string
  integrationId: string
}

async function createProject(qx: QueryExecutor): Promise<Project> {
  const [group] = (await createSegments(qx, [{ name: generateUUIDv1(), slug: generateUUIDv1() }]))
    .projectGroups
  const insightsProject = await createInsightsProject(qx, {
    name: generateUUIDv1(),
    slug: generateUUIDv1(),
    isLF: true,
  })
  const integrationId = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO public.integrations (id, platform, status, "tenantId", "createdAt", "updatedAt")
    VALUES ($(integrationId), 'github', 'done', $(tenantId), NOW(), NOW())
    `,
    { integrationId, tenantId: DEFAULT_TENANT_ID },
  )
  return { segmentId: group.row.id, insightsProjectId: insightsProject.id, integrationId }
}

async function addRepository(
  qx: QueryExecutor,
  project: Project,
  url: string,
  { removed = false }: { removed?: boolean } = {},
): Promise<void> {
  await insertRepositories(qx, [
    {
      id: generateUUIDv1(),
      url,
      segmentId: project.segmentId,
      gitIntegrationId: project.integrationId,
      sourceIntegrationId: project.integrationId,
      insightsProjectId: project.insightsProjectId,
    },
  ])
  if (removed) {
    await qx.result(`UPDATE public.repositories SET "deletedAt" = NOW() WHERE url = $(url)`, {
      url,
    })
  }
}

describe('findGithubOwnerRepoPlacements', () => {
  test('returns nothing for an empty input', async ({ qx }) => {
    expect(await findGithubOwnerRepoPlacements(qx, [])).toEqual([])
  })

  test('counts the live and the removed repositories of an owner on each segment', async ({
    qx,
  }) => {
    const zopen = await createProject(qx)
    const other = await createProject(qx)
    await addRepository(qx, zopen, 'https://github.com/zopencommunity/meta')
    await addRepository(qx, zopen, 'https://github.com/zopencommunity/gitport')
    await addRepository(qx, zopen, 'https://github.com/zopencommunity/old', { removed: true })
    await addRepository(qx, other, 'https://github.com/zopencommunity/moved')

    const placements = await findGithubOwnerRepoPlacements(qx, ['zopencommunity'])

    expect(placements).toHaveLength(2)
    expect(placements).toContainEqual({
      owner: 'zopencommunity',
      segmentId: zopen.segmentId,
      repos: 2,
      removedRepos: 1,
    })
    expect(placements).toContainEqual({
      owner: 'zopencommunity',
      segmentId: other.segmentId,
      repos: 1,
      removedRepos: 0,
    })
  })

  test('reports a segment that only has removed repositories of the owner', async ({ qx }) => {
    const warpx = await createProject(qx)
    await addRepository(qx, warpx, 'https://github.com/ecp-warpx/warpx', { removed: true })

    expect(await findGithubOwnerRepoPlacements(qx, ['ecp-warpx'])).toEqual([
      { owner: 'ecp-warpx', segmentId: warpx.segmentId, repos: 0, removedRepos: 1 },
    ])
  })

  test('matches owners whatever their case and returns them in lower case', async ({ qx }) => {
    const spdx = await createProject(qx)
    await addRepository(qx, spdx, 'https://github.com/SPDX/tools-java')

    expect(await findGithubOwnerRepoPlacements(qx, ['Spdx'])).toEqual([
      { owner: 'spdx', segmentId: spdx.segmentId, repos: 1, removedRepos: 0 },
    ])
  })

  test.for([
    'http://github.com/spdx/tools-java',
    'https://www.github.com/spdx/tools-java',
    'git@github.com:spdx/tools-java.git',
    'ssh://git@github.com/spdx/tools-java.git',
    'github.com/spdx/tools-java',
  ])('reads the owner of a repository stored as %s', async (url, { qx }) => {
    const spdx = await createProject(qx)
    await addRepository(qx, spdx, url)

    expect(await findGithubOwnerRepoPlacements(qx, ['spdx'])).toEqual([
      { owner: 'spdx', segmentId: spdx.segmentId, repos: 1, removedRepos: 0 },
    ])
  })

  test('leaves out other owners and repositories that are not on GitHub', async ({ qx }) => {
    const project = await createProject(qx)
    await addRepository(qx, project, 'https://github.com/spdx-archive/old-tools')
    await addRepository(qx, project, 'https://gitlab.com/spdx/tools')

    expect(await findGithubOwnerRepoPlacements(qx, ['spdx'])).toEqual([])
  })
})
