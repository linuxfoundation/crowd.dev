import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { createInsightsProject } from '../collections'
import {
  findRepositorySegmentIdsBySourceIntegrations,
  insertRepositories,
  softDeleteRepositories,
} from './index'

const test = withQx(base)

async function createIntegration(qx: QueryExecutor): Promise<string> {
  const id = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO public.integrations (id, platform, status, "tenantId", "createdAt", "updatedAt")
    VALUES ($(id), 'github', 'done', $(tenantId), NOW(), NOW())
    `,
    { id, tenantId: DEFAULT_TENANT_ID },
  )
  return id
}

async function createSegment(qx: QueryExecutor): Promise<string> {
  const { projectGroups } = await createSegments(qx, [
    { name: generateUUIDv1(), slug: generateUUIDv1() },
  ])
  return projectGroups[0].row.id
}

describe('findRepositorySegmentIdsBySourceIntegrations', () => {
  test('returns each segment of the active repositories of the given integrations once', async ({
    qx,
  }) => {
    const [first, second, other, git] = [
      await createIntegration(qx),
      await createIntegration(qx),
      await createIntegration(qx),
      await createIntegration(qx),
    ]
    const [segmentA, segmentB, segmentC, segmentD] = [
      await createSegment(qx),
      await createSegment(qx),
      await createSegment(qx),
      await createSegment(qx),
    ]
    const insightsProject = await createInsightsProject(qx, {
      name: generateUUIDv1(),
      slug: generateUUIDv1(),
      isLF: false,
    })
    const repository = (name: string, sourceIntegrationId: string, segmentId: string) => ({
      id: generateUUIDv1(),
      url: `https://example.com/group/${name}`,
      segmentId,
      gitIntegrationId: git,
      sourceIntegrationId,
      insightsProjectId: insightsProject.id,
    })
    const removed = repository('removed', first, segmentD)
    await insertRepositories(qx, [
      repository('one', first, segmentA),
      repository('two', first, segmentA),
      repository('three', second, segmentB),
      repository('four', other, segmentC),
      removed,
    ])
    await softDeleteRepositories(qx, [removed.url], first)

    const segmentIds = await findRepositorySegmentIdsBySourceIntegrations(qx, [first, second])

    expect(segmentIds.sort()).toEqual([segmentA, segmentB].sort())
  })
})
