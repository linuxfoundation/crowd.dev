import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { showInsightsProjectOfSegment } from './showInsightsProject'

const test = withQx(base)

async function createSubproject(qx: QueryExecutor, slug: string): Promise<string> {
  const { projectGroups } = await createSegments(qx, [
    { name: slug, slug, projects: [{ name: slug, slug, subprojects: [{ name: slug, slug }] }] },
  ])
  return projectGroups[0].projects[0].subprojects[0].id
}

async function createInsightsProject(
  qx: QueryExecutor,
  segmentId: string,
  slug: string,
  { enabled, deleted = false }: { enabled: boolean; deleted?: boolean },
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled, "deletedAt")
    VALUES ($(slug), $(slug), $(segmentId), TRUE, $(enabled), $(deletedAt))
    `,
    { slug, segmentId, enabled, deletedAt: deleted ? new Date() : null },
  )
}

async function enabledBySlug(qx: QueryExecutor, slug: string): Promise<boolean> {
  const row = await qx.selectOne(`SELECT enabled FROM "insightsProjects" WHERE slug = $(slug)`, {
    slug,
  })
  return row.enabled
}

describe('showInsightsProjectOfSegment', () => {
  test('enables the hidden Insights project of the segment', async ({ qx }) => {
    const segmentId = await createSubproject(qx, 'ai-readiness')
    await createInsightsProject(qx, segmentId, 'ai-readiness', { enabled: false })

    const shown = await showInsightsProjectOfSegment(qx, segmentId)

    expect(shown).toBe(true)
    expect(await enabledBySlug(qx, 'ai-readiness')).toBe(true)
  })

  test('reports nothing to show when the Insights project is already enabled', async ({ qx }) => {
    const segmentId = await createSubproject(qx, 'ai-readiness')
    await createInsightsProject(qx, segmentId, 'ai-readiness', { enabled: true })

    expect(await showInsightsProjectOfSegment(qx, segmentId)).toBe(false)
  })

  test('leaves the hidden Insights project of another segment alone', async ({ qx }) => {
    const segmentId = await createSubproject(qx, 'ai-readiness')
    const otherSegmentId = await createSubproject(qx, 'ai-governance')
    await createInsightsProject(qx, segmentId, 'ai-readiness', { enabled: false })
    await createInsightsProject(qx, otherSegmentId, 'ai-governance', { enabled: false })

    await showInsightsProjectOfSegment(qx, segmentId)

    expect(await enabledBySlug(qx, 'ai-governance')).toBe(false)
  })

  test('does not bring back a deleted Insights project', async ({ qx }) => {
    const segmentId = await createSubproject(qx, 'ai-readiness')
    await createInsightsProject(qx, segmentId, 'ai-readiness', { enabled: false, deleted: true })

    expect(await showInsightsProjectOfSegment(qx, segmentId)).toBe(false)
    expect(await enabledBySlug(qx, 'ai-readiness')).toBe(false)
  })
})
