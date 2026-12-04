import { test as base, describe, expect } from 'vitest'

import { generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createOrganizations, createSegments } from '@crowd/test-kit/factories'
import { OrganizationIdentityType } from '@crowd/types'

import { findOrCreateOrganization } from './base'
import {
  approvePendingOrganizationProjectMatches,
  countPendingOrganizationProjectMatchesByRecommendation,
  findOrganizationProjectMatches,
  findOrganizationProjectMatchesWithoutRecommendation,
  insertOrganizationProjectMatches,
  recordOrganizationProjectMatchesForOrganization,
  rejectOrganizationProjectMatch,
  saveOrganizationProjectMatchRecommendation,
} from './projectMatches'
import { recordOrganizationProjectMatchesForSegment } from './segmentProjectMatches'

const test = withQx(base)

async function createChaossProject(qx: QueryExecutor) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'CHAOSS',
      slug: 'chaoss',
      sourceId: 'pcc-chaoss',
      projects: [
        {
          name: 'CHAOSS',
          slug: 'chaoss',
          sourceId: 'pcc-chaoss',
          subprojects: [{ name: 'CHAOSS', slug: 'chaoss', sourceId: 'pcc-chaoss' }],
        },
      ],
    },
  ])
  const [group] = projectGroups
  const [project] = group.projects
  return { group: group.row, project: project.row, subproject: project.subprojects[0] }
}

async function createOrganization(
  qx: QueryExecutor,
  displayName: string,
  isAffiliationBlocked = false,
): Promise<string> {
  const [organization] = await createOrganizations(qx, [{ displayName, isAffiliationBlocked }])
  return organization.id
}

function pairsOf(organizationIds: string[], segmentIds: string[]) {
  return organizationIds.flatMap((organizationId) =>
    segmentIds.map((segmentId) => ({ organizationId, segmentId })),
  )
}

async function createReviewer(qx: QueryExecutor): Promise<string> {
  const id = generateUUIDv1()
  await qx.result(
    `
    INSERT INTO users (id, email, "createdAt", "updatedAt")
    VALUES ($(id), $(email), NOW(), NOW())
    `,
    { id, email: `${id}@reviewers.test` },
  )
  return id
}

async function pendingMatches(qx: QueryExecutor) {
  const { rows } = await findOrganizationProjectMatches(qx, { limit: 10, offset: 0 })
  return rows
}

describe('insertOrganizationProjectMatches', () => {
  test('records one match for a project whose three levels share the PCC id', async ({ qx }) => {
    const { group, project, subproject } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id, project.id, subproject.id]),
      detectedBy: 'organization-created',
    })

    expect(inserted).toBe(1)
    expect(await pendingMatches(qx)).toMatchObject([
      {
        organizationId,
        segmentId: group.id,
        segmentType: 'projectGroup',
        status: 'pending',
        detectedBy: 'organization-created',
        matchedOrganizationName: 'CHAOSS',
        matchedSegmentName: 'CHAOSS',
        isAffiliationBlocked: false,
      },
    ])
  })

  test('keeps the match on the project when its group is another project', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      {
        name: 'CNCF',
        slug: 'cncf',
        sourceId: 'pcc-cncf',
        projects: [
          {
            name: 'Kubernetes',
            slug: 'k8s',
            sourceId: 'pcc-kubernetes',
            subprojects: [{ name: 'Kubernetes', slug: 'k8s', sourceId: 'pcc-kubernetes' }],
          },
        ],
      },
    ])
    const [project] = projectGroups[0].projects
    const organizationId = await createOrganization(qx, 'Kubernetes')

    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [project.subprojects[0].id]),
      detectedBy: 'segment-created',
    })

    expect(await pendingMatches(qx)).toMatchObject([
      { segmentId: project.row.id, segmentType: 'project' },
    ])
  })

  test('groups the levels by name when the segments have no PCC id', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      {
        name: 'Zephyr',
        slug: 'zephyr',
        projects: [{ name: 'zephyr ', slug: 'zephyr', subprojects: [] }],
      },
    ])
    const [group] = projectGroups
    const organizationId = await createOrganization(qx, 'Zephyr')

    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.projects[0].row.id]),
      detectedBy: 'segment-created',
    })

    expect(await pendingMatches(qx)).toMatchObject([{ segmentId: group.row.id }])
  })

  test('does not record the same pair twice', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    const pair = {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created' as const,
    }

    await insertOrganizationProjectMatches(qx, pair)
    const insertedAgain = await insertOrganizationProjectMatches(qx, pair)

    expect(insertedAgain).toBe(0)
    expect(await pendingMatches(qx)).toHaveLength(1)
  })

  test('does not raise a rejected pair again', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    const pair = {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created' as const,
    }
    await insertOrganizationProjectMatches(qx, pair)
    const [match] = await pendingMatches(qx)
    await rejectOrganizationProjectMatch(qx, match.id, null)

    await insertOrganizationProjectMatches(qx, pair)

    expect(await pendingMatches(qx)).toEqual([])
  })

  test('skips an organization that is already blocked', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const blockedOrganizationId = await createOrganization(qx, 'CHAOSS', true)

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([blockedOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })

    expect(inserted).toBe(0)
  })

  test('skips an organization that is deleted', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    await qx.result(`UPDATE organizations SET "deletedAt" = NOW() WHERE id = $(organizationId)`, {
      organizationId,
    })

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })

    expect(inserted).toBe(0)
  })

  test('does not climb to a group that has the name when the project in between is another one', async ({
    qx,
  }) => {
    const { projectGroups } = await createSegments(qx, [
      {
        name: 'Zephyr',
        slug: 'zephyr',
        sourceId: 'pcc-zephyr',
        projects: [
          {
            name: 'Tools',
            slug: 'tools',
            sourceId: 'pcc-tools',
            subprojects: [{ name: 'zephyr', slug: 'zephyr-cli', sourceId: 'pcc-zephyr-cli' }],
          },
        ],
      },
    ])
    const [subproject] = projectGroups[0].projects[0].subprojects
    const organizationId = await createOrganization(qx, 'Zephyr')

    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [subproject.id]),
      detectedBy: 'segment-created',
    })

    expect(await pendingMatches(qx)).toMatchObject([
      { segmentId: subproject.id, segmentType: 'subproject' },
    ])
  })

  test('records one match when a level without a PCC id sits under two that share one', async ({
    qx,
  }) => {
    const { projectGroups } = await createSegments(qx, [
      {
        name: 'Hashgraph Foundation',
        slug: 'hashgraph-foundation',
        sourceId: 'pcc-hashgraph',
        projects: [
          {
            name: 'Hashgraph',
            slug: 'hashgraph',
            sourceId: 'pcc-hashgraph',
            subprojects: [{ name: 'Hashgraph', slug: 'hashgraph' }],
          },
        ],
      },
    ])
    const [group] = projectGroups
    const [project] = group.projects
    const organizationId = await createOrganization(qx, 'Hashgraph')

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.row.id, project.row.id, project.subprojects[0].id]),
      detectedBy: 'segment-created',
    })

    expect(inserted).toBe(1)
    expect(await pendingMatches(qx)).toMatchObject([{ segmentId: group.row.id }])
  })

  test('stores the same row whether the project or its sub-project is detected', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      {
        name: 'Zephyr',
        slug: 'zephyr',
        projects: [
          {
            name: 'Tools',
            slug: 'tools',
            sourceId: 'pcc-tools',
            subprojects: [{ name: 'Zephyr', slug: 'zephyr-tools', sourceId: 'pcc-tools' }],
          },
        ],
      },
    ])
    const [project] = projectGroups[0].projects
    const organizationId = await createOrganization(qx, 'Zephyr')

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [project.row.id, project.subprojects[0].id]),
      detectedBy: 'segment-created',
    })

    expect(inserted).toBe(1)
    expect(await pendingMatches(qx)).toMatchObject([{ segmentId: project.row.id }])
  })

  test('records only the pairs it is given', async ({ qx }) => {
    const { group: chaoss } = await createChaossProject(qx)
    const { projectGroups } = await createSegments(qx, [{ name: 'Zephyr', slug: 'zephyr' }])
    const zephyr = projectGroups[0].row
    const chaossOrganizationId = await createOrganization(qx, 'CHAOSS')
    const zephyrOrganizationId = await createOrganization(qx, 'Zephyr')

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: [
        { organizationId: chaossOrganizationId, segmentId: chaoss.id },
        { organizationId: zephyrOrganizationId, segmentId: zephyr.id },
      ],
      detectedBy: 'backfill',
    })

    expect(inserted).toBe(2)
  })

  test('skips a segment that is not an LF one', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      { name: 'Zephyr', slug: 'nonlf_zephyr', isLF: false },
    ])
    const organizationId = await createOrganization(qx, 'Zephyr')

    const inserted = await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [projectGroups[0].row.id]),
      detectedBy: 'segment-created',
    })

    expect(inserted).toBe(0)
  })

  test('records nothing when no pair is given', async ({ qx }) => {
    expect(
      await insertOrganizationProjectMatches(qx, { pairs: [], detectedBy: 'segment-created' }),
    ).toBe(0)
  })
})

describe('recordOrganizationProjectMatchesForSegment', () => {
  test('records the organizations that have the name of the new project', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'chaoss')
    await createOrganization(qx, 'Zephyr')

    const recorded = await recordOrganizationProjectMatchesForSegment(qx, group)

    expect(recorded).toBe(1)
    expect(await pendingMatches(qx)).toMatchObject([
      { organizationId, segmentId: group.id, detectedBy: 'segment-created' },
    ])
  })

  test('records an organization named like the project without its suffix', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      { name: 'Hashgraph Foundation', slug: 'hashgraph-foundation', sourceId: 'pcc-hashgraph' },
    ])
    const organizationId = await createOrganization(qx, 'Hashgraph')

    await recordOrganizationProjectMatchesForSegment(qx, projectGroups[0].row)

    expect(await pendingMatches(qx)).toMatchObject([
      { organizationId, matchedSegmentName: 'Hashgraph Foundation' },
    ])
  })

  test('leaves the organization unblocked', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    await createOrganization(qx, 'CHAOSS')

    await recordOrganizationProjectMatchesForSegment(qx, group)

    expect(await pendingMatches(qx)).toMatchObject([{ isAffiliationBlocked: false }])
  })

  test('records nothing when no organization has the name', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    await createOrganization(qx, 'Zephyr')

    expect(await recordOrganizationProjectMatchesForSegment(qx, group)).toBe(0)
  })

  test('records nothing for an organization that is already blocked', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    await createOrganization(qx, 'CHAOSS', true)

    expect(await recordOrganizationProjectMatchesForSegment(qx, group)).toBe(0)
  })
})

describe('recordOrganizationProjectMatchesForOrganization', () => {
  test('records one match for a new organization named like an LF project', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'chaoss')

    const recorded = await recordOrganizationProjectMatchesForOrganization(qx, {
      id: organizationId,
      displayName: 'chaoss',
    })

    expect(recorded).toBe(1)
    expect(await pendingMatches(qx)).toMatchObject([
      {
        organizationId,
        segmentId: group.id,
        detectedBy: 'organization-created',
        isAffiliationBlocked: false,
      },
    ])
  })

  test('records an organization named like the project without its suffix', async ({ qx }) => {
    const { projectGroups } = await createSegments(qx, [
      { name: 'Hashgraph Foundation', slug: 'hashgraph-foundation', sourceId: 'pcc-hashgraph' },
    ])
    const organizationId = await createOrganization(qx, 'Hashgraph')

    await recordOrganizationProjectMatchesForOrganization(qx, {
      id: organizationId,
      displayName: 'Hashgraph',
    })

    expect(await pendingMatches(qx)).toMatchObject([
      { organizationId, segmentId: projectGroups[0].row.id },
    ])
  })

  test('queues an ingested organization for review and leaves it unblocked', async ({ qx }) => {
    const { group } = await createChaossProject(qx)

    const created = await findOrCreateOrganization(qx, 'github', {
      displayName: 'CHAOSS',
      identities: [
        {
          platform: 'github',
          type: OrganizationIdentityType.USERNAME,
          value: 'chaoss',
          verified: true,
        },
      ],
    })

    expect(created?.created).toBe(true)
    expect(await pendingMatches(qx)).toMatchObject([
      {
        organizationId: created?.id,
        segmentId: group.id,
        detectedBy: 'organization-created',
        isAffiliationBlocked: false,
      },
    ])
  })

  test('records nothing when only a non-LF project has the name', async ({ qx }) => {
    await createSegments(qx, [{ name: 'Zephyr', slug: 'nonlf_zephyr', isLF: false }])
    const organizationId = await createOrganization(qx, 'Zephyr')

    const recorded = await recordOrganizationProjectMatchesForOrganization(qx, {
      id: organizationId,
      displayName: 'Zephyr',
    })

    expect(recorded).toBe(0)
  })

  test('records nothing when no project has the name', async ({ qx }) => {
    await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'Zephyr')

    const recorded = await recordOrganizationProjectMatchesForOrganization(qx, {
      id: organizationId,
      displayName: 'Zephyr',
    })

    expect(recorded).toBe(0)
  })
})

describe('rejectOrganizationProjectMatch', () => {
  test('closes a pending match and records who decided', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    const reviewerId = await createReviewer(qx)
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const [match] = await pendingMatches(qx)

    const rejected = await rejectOrganizationProjectMatch(qx, match.id, reviewerId)

    expect(rejected).toBe(true)
    const decided = await qx.selectOne(
      `SELECT status, "decidedById", "decidedAt" IS NOT NULL AS "hasDecisionTime"
       FROM "organizationProjectMatches" WHERE id = $(id)`,
      { id: match.id },
    )
    expect(decided).toEqual({
      status: 'rejected',
      decidedById: reviewerId,
      hasDecisionTime: true,
    })
  })

  test('leaves a match that was already decided', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const [match] = await pendingMatches(qx)
    await approvePendingOrganizationProjectMatches(qx, organizationId, null)

    const rejected = await rejectOrganizationProjectMatch(qx, match.id, null)

    expect(rejected).toBe(false)
    const { rows } = await findOrganizationProjectMatches(qx, {
      status: 'approved',
      limit: 10,
      offset: 0,
    })
    expect(rows).toHaveLength(1)
  })
})

describe('approvePendingOrganizationProjectMatches', () => {
  test('closes every pending match of the organization and leaves the others', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const approvedOrganizationId = await createOrganization(qx, 'CHAOSS')
    const otherOrganizationId = await createOrganization(qx, 'Chaoss Project')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([approvedOrganizationId, otherOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })

    const approved = await approvePendingOrganizationProjectMatches(
      qx,
      approvedOrganizationId,
      null,
    )

    expect(approved).toBe(1)
    expect(await pendingMatches(qx)).toMatchObject([{ organizationId: otherOrganizationId }])
  })
})

describe('findOrganizationProjectMatches', () => {
  test('pages through the pending matches and counts them', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationIds = [
      await createOrganization(qx, 'CHAOSS'),
      await createOrganization(qx, 'Chaoss Project'),
      await createOrganization(qx, 'chaoss'),
    ]
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf(organizationIds, [group.id]),
      detectedBy: 'segment-created',
    })

    const firstPage = await findOrganizationProjectMatches(qx, { limit: 2, offset: 0 })
    const secondPage = await findOrganizationProjectMatches(qx, { limit: 2, offset: 2 })

    expect(firstPage).toMatchObject({ count: 3, limit: 2, offset: 0, hasMore: true })
    expect(firstPage.rows).toHaveLength(2)
    expect(secondPage).toMatchObject({ count: 3, hasMore: false })
    expect(secondPage.rows).toHaveLength(1)
  })

  test('leaves out a pending match of an organization blocked some other way', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const blockedOrganizationId = await createOrganization(qx, 'CHAOSS')
    const waitingOrganizationId = await createOrganization(qx, 'chaoss')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([blockedOrganizationId, waitingOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    await qx.result(
      `UPDATE organizations SET "isAffiliationBlocked" = TRUE WHERE id = $(blockedOrganizationId)`,
      { blockedOrganizationId },
    )

    const page = await findOrganizationProjectMatches(qx, { limit: 10, offset: 0 })

    expect(page.count).toBe(1)
    expect(page.rows).toMatchObject([{ organizationId: waitingOrganizationId }])
  })

  test('still lists the approved match of a blocked organization', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    await approvePendingOrganizationProjectMatches(qx, organizationId, null)
    await qx.result(
      `UPDATE organizations SET "isAffiliationBlocked" = TRUE WHERE id = $(organizationId)`,
      { organizationId },
    )

    const page = await findOrganizationProjectMatches(qx, {
      status: 'approved',
      limit: 10,
      offset: 0,
    })

    expect(page.rows).toMatchObject([{ organizationId, status: 'approved' }])
  })
})

describe('saveOrganizationProjectMatchRecommendation', () => {
  const recommendation = {
    recommendation: 'keep' as const,
    reason: 'The members have job titles and emails on the company domain.',
    evidence: { verifiedDomains: ['chaoss.example'], rolesFromCompanyEmail: 12 },
  }

  test('stores the recommendation, its reason and its evidence on a pending match', async ({
    qx,
  }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const [match] = await pendingMatches(qx)

    const saved = await saveOrganizationProjectMatchRecommendation(qx, match.id, recommendation)

    expect(saved).toBe(true)
    const [stored] = await pendingMatches(qx)
    expect(stored).toMatchObject({
      status: 'pending',
      recommendation: 'keep',
      recommendationReason: recommendation.reason,
      recommendationEvidence: recommendation.evidence,
    })
    expect(stored.recommendedAt).not.toBeNull()
  })

  test('does not overwrite a recommendation that is already there', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const [match] = await pendingMatches(qx)
    await saveOrganizationProjectMatchRecommendation(qx, match.id, recommendation)

    const savedAgain = await saveOrganizationProjectMatchRecommendation(qx, match.id, {
      ...recommendation,
      recommendation: 'block',
    })

    expect(savedAgain).toBe(false)
    expect(await pendingMatches(qx)).toMatchObject([{ recommendation: 'keep' }])
  })

  test('leaves a match that is already decided as it is', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const organizationId = await createOrganization(qx, 'CHAOSS')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([organizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const [match] = await pendingMatches(qx)
    await rejectOrganizationProjectMatch(qx, match.id, null)

    const saved = await saveOrganizationProjectMatchRecommendation(qx, match.id, recommendation)

    expect(saved).toBe(false)
  })
})

describe('countPendingOrganizationProjectMatchesByRecommendation', () => {
  test('counts the pending matches by what the analysis recommended', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const blockOrganizationId = await createOrganization(qx, 'CHAOSS')
    const unsureOrganizationId = await createOrganization(qx, 'chaoss')
    const waitingOrganizationId = await createOrganization(qx, 'Chaoss Project')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf(
        [blockOrganizationId, unsureOrganizationId, waitingOrganizationId],
        [group.id],
      ),
      detectedBy: 'segment-created',
    })
    const matches = await pendingMatches(qx)
    const matchIdOf = (organizationId: string) =>
      matches.find((match) => match.organizationId === organizationId)?.id ?? ''
    await saveOrganizationProjectMatchRecommendation(qx, matchIdOf(blockOrganizationId), {
      recommendation: 'block',
      reason: 'Same domain as the project.',
      evidence: {},
    })
    await saveOrganizationProjectMatchRecommendation(qx, matchIdOf(unsureOrganizationId), {
      recommendation: 'unsure',
      reason: 'One person only.',
      evidence: {},
    })

    expect(await countPendingOrganizationProjectMatchesByRecommendation(qx)).toEqual({
      block: 1,
      keep: 0,
      unsure: 1,
      notAnalyzed: 1,
    })
  })

  test('leaves out decided matches and organizations that are already blocked', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const rejectedOrganizationId = await createOrganization(qx, 'CHAOSS')
    const blockedOrganizationId = await createOrganization(qx, 'chaoss')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([rejectedOrganizationId, blockedOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const rejected = (await pendingMatches(qx)).find(
      (match) => match.organizationId === rejectedOrganizationId,
    )
    await rejectOrganizationProjectMatch(qx, rejected?.id ?? '', null)
    await qx.result(
      `UPDATE organizations SET "isAffiliationBlocked" = TRUE WHERE id = $(blockedOrganizationId)`,
      { blockedOrganizationId },
    )

    expect(await countPendingOrganizationProjectMatchesByRecommendation(qx)).toEqual({
      block: 0,
      keep: 0,
      unsure: 0,
      notAnalyzed: 0,
    })
  })
})

describe('findOrganizationProjectMatchesWithoutRecommendation', () => {
  test('returns the pending matches that have no recommendation yet, oldest first', async ({
    qx,
  }) => {
    const { group } = await createChaossProject(qx)
    const analyzedOrganizationId = await createOrganization(qx, 'CHAOSS')
    const waitingOrganizationId = await createOrganization(qx, 'chaoss')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([analyzedOrganizationId, waitingOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const analyzed = (await pendingMatches(qx)).find(
      (match) => match.organizationId === analyzedOrganizationId,
    )
    await saveOrganizationProjectMatchRecommendation(qx, analyzed?.id ?? '', {
      recommendation: 'block',
      reason: 'Same domain as the project.',
      evidence: {},
    })

    const toAnalyze = await findOrganizationProjectMatchesWithoutRecommendation(qx, 10)

    expect(toAnalyze).toMatchObject([
      { organizationId: waitingOrganizationId, segmentId: group.id, segmentName: 'CHAOSS' },
    ])
  })

  test('skips decided matches and organizations that are already blocked', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const rejectedOrganizationId = await createOrganization(qx, 'CHAOSS')
    const blockedOrganizationId = await createOrganization(qx, 'chaoss')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([rejectedOrganizationId, blockedOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    const rejected = (await pendingMatches(qx)).find(
      (match) => match.organizationId === rejectedOrganizationId,
    )
    await rejectOrganizationProjectMatch(qx, rejected?.id ?? '', null)
    await qx.result(
      `UPDATE organizations SET "isAffiliationBlocked" = TRUE WHERE id = $(blockedOrganizationId)`,
      { blockedOrganizationId },
    )

    expect(await findOrganizationProjectMatchesWithoutRecommendation(qx, 10)).toEqual([])
  })

  test('returns no more matches than asked for, starting from the oldest', async ({ qx }) => {
    const { group } = await createChaossProject(qx)
    const newerOrganizationId = await createOrganization(qx, 'CHAOSS')
    const olderOrganizationId = await createOrganization(qx, 'chaoss')
    await insertOrganizationProjectMatches(qx, {
      pairs: pairsOf([newerOrganizationId, olderOrganizationId], [group.id]),
      detectedBy: 'segment-created',
    })
    await qx.result(
      `
      UPDATE "organizationProjectMatches"
      SET "createdAt" = NOW() - INTERVAL '1 day'
      WHERE "organizationId" = $(olderOrganizationId)
      `,
      { olderOrganizationId },
    )

    const toAnalyze = await findOrganizationProjectMatchesWithoutRecommendation(qx, 1)

    expect(toAnalyze).toHaveLength(1)
    expect(toAnalyze).toMatchObject([{ organizationId: olderOrganizationId }])
  })
})
