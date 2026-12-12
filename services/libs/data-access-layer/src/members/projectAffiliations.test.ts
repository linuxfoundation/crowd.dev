import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID } from '@crowd/common'
import { withQx } from '@crowd/test-kit/db'
import {
  createMembers,
  createSegments,
  withMemberDefaults,
  withSegmentDefaults,
} from '@crowd/test-kit/factories'

import { fetchMemberProjectSegments } from './projectAffiliations'

const test = withQx(base)

describe('fetchMemberProjectSegments', () => {
  test('returns each project with the slug of its project group', async ({ qx }) => {
    const [member] = await createMembers(qx, withMemberDefaults([{}]))
    const { projectGroups } = await createSegments(
      qx,
      withSegmentDefaults([
        {
          name: 'Cloud Native Computing Foundation',
          slug: 'cncf',
          projects: [{ name: 'Helm', slug: 'helm', subprojects: [{ name: 'Helm', slug: 'helm' }] }],
        },
        {
          name: 'LF Networking',
          slug: 'lfn',
          projects: [{ name: 'ONAP', slug: 'onap', subprojects: [{ name: 'ONAP', slug: 'onap' }] }],
        },
      ]),
    )
    const [helm] = projectGroups[0].projects[0].subprojects
    const [onap] = projectGroups[1].projects[0].subprojects
    await qx.result(
      `
      INSERT INTO public."memberSegmentsAgg"
        ("memberId", "segmentId", "tenantId", "activityCount", "lastActive", "activityTypes", "activeOn")
      VALUES
        ($(memberId), $(helmId), $(tenantId), 12, NOW(), '{}', '{}'),
        ($(memberId), $(onapId), $(tenantId), 3, NOW(), '{}', '{}')
      `,
      { memberId: member.id, helmId: helm.id, onapId: onap.id, tenantId: DEFAULT_TENANT_ID },
    )

    const segments = await fetchMemberProjectSegments(qx, member.id)

    expect(segments.map((segment) => [segment.slug, segment.grandparentSlug])).toEqual([
      ['helm', 'cncf'],
      ['onap', 'lfn'],
    ])
  })
})
