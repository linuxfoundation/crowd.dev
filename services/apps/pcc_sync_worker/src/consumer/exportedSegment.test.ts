import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'
import { SegmentStatus } from '@crowd/types'

import { findSegmentOfExport } from './exportedSegment'

const test = withQx(base)

async function createSubproject(qx: QueryExecutor, sourceId: string | null) {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'Xen Project',
      slug: 'xen',
      sourceId: 'pcc-xen',
      projects: [
        {
          name: 'Mirage OS',
          slug: 'mirage-os',
          sourceId,
          subprojects: [{ name: 'Mirage OS', slug: 'mirage-os', sourceId }],
        },
      ],
    },
  ])
  return projectGroups[0].projects[0].subprojects[0]
}

describe('findSegmentOfExport', () => {
  test('returns the segment when CDP still links it to the PCC project', async ({ qx }) => {
    const subproject = await createSubproject(qx, 'pcc-mirage-os')

    const lookup = await findSegmentOfExport(qx, subproject.id, 'pcc-mirage-os')

    expect(lookup).toEqual({
      segment: {
        id: subproject.id,
        name: 'Mirage OS',
        slug: 'mirage-os',
        status: SegmentStatus.ACTIVE,
        parentName: 'Mirage OS',
        grandparentName: 'Xen Project',
      },
      stale: false,
      cdpSourceId: 'pcc-mirage-os',
    })
  })

  test('ignores a segment whose PCC id was cleared in CDP', async ({ qx }) => {
    const subproject = await createSubproject(qx, null)

    const lookup = await findSegmentOfExport(qx, subproject.id, 'pcc-mirage-os')

    expect(lookup).toEqual({ segment: null, stale: true, cdpSourceId: null })
  })

  test('ignores a segment that CDP links to another PCC project', async ({ qx }) => {
    const subproject = await createSubproject(qx, 'pcc-other')

    const lookup = await findSegmentOfExport(qx, subproject.id, 'pcc-mirage-os')

    expect(lookup).toEqual({ segment: null, stale: true, cdpSourceId: 'pcc-other' })
  })

  test('reports no segment, and nothing stale, when the id is not in CDP', async ({ qx }) => {
    const lookup = await findSegmentOfExport(
      qx,
      '00000000-0000-4000-8000-000000000000',
      'pcc-mirage-os',
    )

    expect(lookup).toEqual({ segment: null, stale: false, cdpSourceId: null })
  })
})
