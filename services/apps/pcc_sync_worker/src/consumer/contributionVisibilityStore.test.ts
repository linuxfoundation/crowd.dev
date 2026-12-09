import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import {
  applyContributionVisibility,
  countContributionActivityTypes,
  loadFormationProjects,
} from './contributionVisibility'

const test = withQx(base)

async function createProject(
  qx: QueryExecutor,
  slug: string,
  { status, enabled, isLF = true }: { status: SegmentStatus; enabled: boolean; isLF?: boolean },
): Promise<{ segmentId: string; insightsProjectId: string }> {
  const { projectGroups } = await createSegments(qx, [
    {
      name: slug,
      slug,
      isLF,
      projects: [{ name: slug, slug, isLF, subprojects: [{ name: slug, slug, isLF, status }] }],
    },
  ])
  const segmentId = projectGroups[0].projects[0].subprojects[0].id
  const { id }: { id: string } = await qx.selectOne(
    `
    INSERT INTO "insightsProjects" (name, slug, "segmentId", "isLF", enabled)
    VALUES ($(slug), $(slug), $(segmentId), $(isLF), $(enabled))
    RETURNING id
    `,
    { slug, segmentId, isLF, enabled },
  )
  return { segmentId, insightsProjectId: id }
}

async function addActivityType(
  qx: QueryExecutor,
  platform: string,
  activityType: string,
  { isCodeContribution = false, isCollaboration = false } = {},
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "activityTypes"
      ("activityType", platform, "isCodeContribution", "isCollaboration", description)
    VALUES
      ($(activityType), $(platform), $(isCodeContribution), $(isCollaboration), $(activityType))
    `,
    { activityType, platform, isCodeContribution, isCollaboration },
  )
}

async function addMemberActivity(
  qx: QueryExecutor,
  segmentId: string,
  activityTypes: string[],
): Promise<void> {
  await qx.result(
    `
    INSERT INTO "memberSegmentsAgg"
      ("memberId", "segmentId", "tenantId", "activityCount", "lastActive", "activityTypes", "activeOn")
    VALUES
      ($(memberId), $(segmentId), $(tenantId), 1, NOW(), $(activityTypes)::text[], ARRAY[]::text[])
    `,
    { memberId: generateUUIDv1(), segmentId, tenantId: DEFAULT_TENANT_ID, activityTypes },
  )
}

async function enabledOf(qx: QueryExecutor, insightsProjectId: string): Promise<boolean> {
  const row = await qx.selectOne(`SELECT enabled FROM "insightsProjects" WHERE id = $(id)`, {
    id: insightsProjectId,
  })
  return row.enabled
}

describe('countContributionActivityTypes', () => {
  test('counts the activity types flagged as code contribution or collaboration', async ({
    qx,
  }) => {
    await addActivityType(qx, 'github', 'pull_request-opened', { isCodeContribution: true })
    await addActivityType(qx, 'github', 'issues-opened', { isCollaboration: true })
    await addActivityType(qx, 'hackernews', 'post')

    expect(await countContributionActivityTypes(qx)).toBe(2)
  })

  test('is zero when no activity type is flagged', async ({ qx }) => {
    await addActivityType(qx, 'hackernews', 'post')

    expect(await countContributionActivityTypes(qx)).toBe(0)
  })
})

describe('loadFormationProjects', () => {
  test('says a project has contributions when a member has a code contribution there', async ({
    qx,
  }) => {
    await addActivityType(qx, 'github', 'pull_request-opened', { isCodeContribution: true })
    const { segmentId, insightsProjectId } = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      enabled: false,
    })
    await addMemberActivity(qx, segmentId, ['github:pull_request-opened'])

    expect(await loadFormationProjects(qx)).toEqual([
      {
        insightsProjectId,
        segmentId,
        name: 'kmesh',
        slug: 'kmesh',
        status: SegmentStatus.FORMATION,
        enabled: false,
        hasContributions: true,
      },
    ])
  })

  test('counts a collaboration as a contribution', async ({ qx }) => {
    await addActivityType(qx, 'github', 'issues-opened', { isCollaboration: true })
    const { segmentId } = await createProject(qx, 'kmesh', {
      status: SegmentStatus.PROSPECT,
      enabled: false,
    })
    await addMemberActivity(qx, segmentId, ['github:issues-opened'])

    expect(await loadFormationProjects(qx)).toMatchObject([{ hasContributions: true }])
  })

  test('does not count an activity that is neither code nor collaboration', async ({ qx }) => {
    await addActivityType(qx, 'github', 'pull_request-opened', { isCodeContribution: true })
    await addActivityType(qx, 'hackernews', 'post')
    const { segmentId } = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      enabled: true,
    })
    await addMemberActivity(qx, segmentId, ['hackernews:post'])

    expect(await loadFormationProjects(qx)).toMatchObject([
      { enabled: true, hasContributions: false },
    ])
  })

  test('does not count the contributions of another project', async ({ qx }) => {
    await addActivityType(qx, 'github', 'pull_request-opened', { isCodeContribution: true })
    const kmesh = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      enabled: false,
    })
    const other = await createProject(qx, 'sermant', {
      status: SegmentStatus.FORMATION,
      enabled: false,
    })
    await addMemberActivity(qx, other.segmentId, ['github:pull_request-opened'])

    const projects = await loadFormationProjects(qx)

    expect(projects.find((p) => p.segmentId === kmesh.segmentId)?.hasContributions).toBe(false)
    expect(projects.find((p) => p.segmentId === other.segmentId)?.hasContributions).toBe(true)
  })

  test('leaves out active projects and projects that are not LF', async ({ qx }) => {
    await createProject(qx, 'kubernetes', { status: SegmentStatus.ACTIVE, enabled: false })
    await createProject(qx, 'nonlf_tone', {
      status: SegmentStatus.FORMATION,
      enabled: false,
      isLF: false,
    })

    expect(await loadFormationProjects(qx)).toEqual([])
  })
})

describe('applyContributionVisibility', () => {
  test('shows and hides the planned projects and leaves the others alone', async ({ qx }) => {
    const toShow = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      enabled: false,
    })
    const toHide = await createProject(qx, 'sermant', {
      status: SegmentStatus.FORMATION,
      enabled: true,
    })
    const untouched = await createProject(qx, 'ksctl', {
      status: SegmentStatus.FORMATION,
      enabled: true,
    })
    const change = (project: typeof toShow, action: 'show' | 'hide') => ({
      ...project,
      segmentName: 'n',
      slug: 's',
      status: SegmentStatus.FORMATION,
      action,
    })

    await applyContributionVisibility(qx, [change(toShow, 'show'), change(toHide, 'hide')])

    expect(await enabledOf(qx, toShow.insightsProjectId)).toBe(true)
    expect(await enabledOf(qx, toHide.insightsProjectId)).toBe(false)
    expect(await enabledOf(qx, untouched.insightsProjectId)).toBe(true)
  })

  test('leaves alone a project that became active after the plan was made', async ({ qx }) => {
    const promoted = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      enabled: true,
    })
    await qx.result(`UPDATE segments SET status = 'active' WHERE id = $(segmentId)`, {
      segmentId: promoted.segmentId,
    })

    await applyContributionVisibility(qx, [
      { ...promoted, segmentName: 'n', slug: 's', status: SegmentStatus.FORMATION, action: 'hide' },
    ])

    expect(await enabledOf(qx, promoted.insightsProjectId)).toBe(true)
  })

  test('does nothing when no change is planned', async ({ qx }) => {
    const project = await createProject(qx, 'kmesh', {
      status: SegmentStatus.FORMATION,
      enabled: true,
    })

    await applyContributionVisibility(qx, [])

    expect(await enabledOf(qx, project.insightsProjectId)).toBe(true)
  })
})
