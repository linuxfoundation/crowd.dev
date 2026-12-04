import { test as base, describe, expect } from 'vitest'

import { generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import {
  createMemberOrganizations,
  createMembers,
  createOrganizationIdentities,
  createOrganizations,
  createSegments,
  withMemberDefaults,
  withOrganizationDefaults,
} from '@crowd/test-kit/factories'
import { OrganizationIdentityType, OrganizationSource } from '@crowd/types'

import { findOrganizationProjectMatchEvidence } from './projectMatchEvidence'

const test = withQx(base)

async function createHashgraphProject(qx: QueryExecutor) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'Hashgraph Foundation',
      slug: 'hashgraph-foundation',
      sourceId: 'pcc-hashgraph-foundation',
      projects: [
        {
          name: 'Hashgraph',
          slug: 'hashgraph',
          sourceId: 'pcc-hashgraph',
          subprojects: [],
        },
      ],
    },
  ])
  const [group] = projectGroups
  return { group: group.row, project: group.projects[0].row }
}

async function createOrganization(qx: QueryExecutor, displayName: string): Promise<string> {
  const [organization] = await createOrganizations(qx, withOrganizationDefaults([{ displayName }]))
  return organization.id
}

async function addRoles(
  qx: QueryExecutor,
  organizationId: string,
  roles: { title?: string; source?: string | null }[],
) {
  const members = await createMembers(qx, withMemberDefaults(roles.map(() => ({}))))
  await createMemberOrganizations(
    qx,
    roles.map((role, index) => ({
      memberId: members[index].id,
      organizationId,
      title: role.title ?? null,
      source: role.source === undefined ? OrganizationSource.UI : role.source,
    })),
  )
  return members.map((member) => member.id)
}

describe('findOrganizationProjectMatchEvidence', () => {
  test('describes the project the match is stored on', async ({ qx }) => {
    const { group, project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')

    const onProject = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })
    const onGroup = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: group.id,
    })

    expect(onProject?.project).toMatchObject({
      name: 'Hashgraph',
      level: 'project',
      foundation: 'Hashgraph Foundation',
      hasPccId: true,
    })
    expect(onGroup?.project).toMatchObject({
      name: 'Hashgraph Foundation',
      level: 'projectGroup',
      foundation: null,
    })
  })

  test('keeps the name that raised the match next to the level it is stored on', async ({ qx }) => {
    const { group } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')

    const stored = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: group.id,
      matchedSegmentName: 'Hashgraph',
    })
    const sameLevel = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: group.id,
    })

    expect(stored?.project).toMatchObject({
      name: 'Hashgraph Foundation',
      matchedName: 'Hashgraph',
    })
    expect(sameLevel?.project.matchedName).toBe('Hashgraph Foundation')
  })

  test('lists the verified primary domains, lowercased and without duplicates', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    await createOrganizationIdentities(qx, [
      {
        organizationId,
        platform: 'custom',
        type: OrganizationIdentityType.PRIMARY_DOMAIN,
        value: 'Hashgraph.com',
        verified: true,
      },
      {
        organizationId,
        platform: 'enrichment',
        type: OrganizationIdentityType.PRIMARY_DOMAIN,
        value: 'hashgraph.com',
        verified: true,
      },
      {
        organizationId,
        platform: 'custom',
        type: OrganizationIdentityType.PRIMARY_DOMAIN,
        value: 'unverified.example',
        verified: false,
      },
      {
        organizationId,
        platform: 'github',
        type: OrganizationIdentityType.USERNAME,
        value: 'hashgraph',
        verified: true,
      },
    ])

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization.verifiedDomains).toEqual(['hashgraph.com'])
  })

  test('counts people, roles by source and the most common titles', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    await addRoles(qx, organizationId, [
      { title: 'Senior Software Engineer', source: OrganizationSource.EMAIL_DOMAIN },
      { title: 'senior software engineer ', source: OrganizationSource.EMAIL_DOMAIN },
      { title: 'Staff Software Engineer', source: OrganizationSource.UI },
      { source: OrganizationSource.UI },
    ])

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization).toMatchObject({
      people: 4,
      roles: 4,
      rolesBySource: {
        [OrganizationSource.EMAIL_DOMAIN]: 2,
        [OrganizationSource.UI]: 2,
      },
    })
    expect(
      evidence?.organization.commonTitles.map(({ title, roles }) => ({
        title: title.toLowerCase(),
        roles,
      })),
    ).toEqual([
      { title: 'senior software engineer', roles: 2 },
      { title: 'staff software engineer', roles: 1 },
    ])
  })

  test('adds roles without a source to the ones whose source is called unknown', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    await addRoles(qx, organizationId, [{ source: null }, { source: null }, { source: 'unknown' }])

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization).toMatchObject({ roles: 3, rolesBySource: { unknown: 3 } })
  })

  test('counts a source named like a built-in object property', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    await addRoles(qx, organizationId, [{ source: 'constructor' }, { source: 'constructor' }])

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization.rolesBySource).toEqual({ constructor: 2 })
  })

  test('leaves deleted roles out of every count', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    const [, deletedMemberId] = await addRoles(qx, organizationId, [
      { title: 'Engineer' },
      { title: 'Former Engineer' },
    ])
    await qx.result(
      `
      UPDATE "memberOrganizations"
      SET "deletedAt" = NOW()
      WHERE "organizationId" = $(organizationId) AND "memberId" = $(deletedMemberId)
      `,
      { organizationId, deletedMemberId },
    )

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization).toMatchObject({
      people: 1,
      roles: 1,
      commonTitles: [{ title: 'Engineer', roles: 1 }],
    })
  })

  test('caps long text and treats blank text as missing', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    await qx.result(
      `
      UPDATE organizations
      SET description = $(description), headline = '   '
      WHERE id = $(organizationId)
      `,
      { organizationId, description: 'a'.repeat(1200) },
    )
    await addRoles(qx, organizationId, [{ title: 'b'.repeat(120) }])

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization.description).toHaveLength(1000)
    expect(evidence?.organization.headline).toBeNull()
    expect(evidence?.organization.commonTitles[0].title).toHaveLength(80)
  })

  test('returns nothing for a deleted organization', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')
    await qx.result(`UPDATE organizations SET "deletedAt" = NOW() WHERE id = $(organizationId)`, {
      organizationId,
    })

    expect(
      await findOrganizationProjectMatchEvidence(qx, { organizationId, segmentId: project.id }),
    ).toBeNull()
  })

  test('reports an organization nobody works for', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')

    const evidence = await findOrganizationProjectMatchEvidence(qx, {
      organizationId,
      segmentId: project.id,
    })

    expect(evidence?.organization).toMatchObject({
      displayName: 'Hashgraph',
      verifiedDomains: [],
      people: 0,
      roles: 0,
      rolesBySource: {},
      commonTitles: [],
      activities: 0,
    })
  })

  test('returns nothing when the organization or the project is missing', async ({ qx }) => {
    const { project } = await createHashgraphProject(qx)
    const organizationId = await createOrganization(qx, 'Hashgraph')

    expect(
      await findOrganizationProjectMatchEvidence(qx, {
        organizationId: generateUUIDv1(),
        segmentId: project.id,
      }),
    ).toBeNull()
    expect(
      await findOrganizationProjectMatchEvidence(qx, {
        organizationId,
        segmentId: generateUUIDv1(),
      }),
    ).toBeNull()
  })
})
