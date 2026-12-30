import { test as base, describe, expect } from 'vitest'

import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import {
  loadStaleParentNameCopies,
  readParentNameCopiesMode,
  realignParentNameCopies,
} from './parentNameCopies'

const test = withQx(base)

async function createBeeAi(qx: QueryExecutor, projectSourceId: string | null = 'pcc-beeai') {
  const { projectGroups } = await createSegments(qx, [
    {
      name: 'LF AI & Data',
      slug: 'lfai',
      sourceId: 'pcc-lfai',
      projects: [
        {
          name: 'Bee-AI',
          slug: 'beeai',
          sourceId: projectSourceId,
          subprojects: [{ name: 'Bee-AI', slug: 'beeai', sourceId: 'pcc-beeai' }],
        },
      ],
    },
  ])
  const [group] = projectGroups
  const [project] = group.projects
  return { group: group.row, project: project.row, subproject: project.subprojects[0] }
}

async function rename(qx: QueryExecutor, segmentId: string, name: string): Promise<void> {
  await qx.result(`UPDATE segments SET name = $(name) WHERE id = $(segmentId)`, { segmentId, name })
}

async function copiedNames(qx: QueryExecutor, segmentId: string) {
  return qx.selectOne(
    `SELECT "parentName", "grandparentName" FROM segments WHERE id = $(segmentId)`,
    { segmentId },
  )
}

describe('readParentNameCopiesMode', () => {
  test.for(['on', 'dry-run'] as const)('reads %s', (mode) => {
    expect(readParentNameCopiesMode({ PCC_PARENT_NAME_COPIES_SYNC: mode })).toBe(mode)
  })

  test('is off when the variable is missing or has another value', () => {
    expect(readParentNameCopiesMode({})).toBe('off')
    expect(readParentNameCopiesMode({ PCC_PARENT_NAME_COPIES_SYNC: 'true' })).toBe('off')
  })
})

describe('loadStaleParentNameCopies', () => {
  test('returns nothing when the copies match the parents', async ({ qx }) => {
    await createBeeAi(qx)

    expect(await loadStaleParentNameCopies(qx)).toEqual([])
  })

  test('returns the sub-project whose project was renamed', async ({ qx }) => {
    const { project, subproject } = await createBeeAi(qx)
    await rename(qx, project.id, 'BeeAI')

    expect(await loadStaleParentNameCopies(qx)).toEqual([
      {
        segmentId: subproject.id,
        segmentName: 'Bee-AI',
        parentNameFrom: 'Bee-AI',
        parentNameTo: 'BeeAI',
        grandparentNameFrom: 'LF AI & Data',
        grandparentNameTo: 'LF AI & Data',
      },
    ])
  })

  test('returns the sub-project whose group was renamed', async ({ qx }) => {
    const { group, subproject } = await createBeeAi(qx)
    await rename(qx, group.id, 'LF AI & Data Foundation')

    const stale = await loadStaleParentNameCopies(qx)

    expect(stale.map((copy) => copy.segmentId)).toEqual([subproject.id])
    expect(stale[0].grandparentNameTo).toBe('LF AI & Data Foundation')
  })

  test('skips a sub-project whose copy is empty', async ({ qx }) => {
    const { project, subproject } = await createBeeAi(qx)
    await rename(qx, project.id, 'BeeAI')
    await qx.result(`UPDATE segments SET "parentName" = NULL WHERE id = $(id)`, {
      id: subproject.id,
    })

    expect(await loadStaleParentNameCopies(qx)).toEqual([])
  })

  test('skips a sub-project whose copy is an empty string', async ({ qx }) => {
    const { group, subproject } = await createBeeAi(qx)
    await rename(qx, group.id, 'LF AI & Data Foundation')
    await qx.result(`UPDATE segments SET "grandparentName" = '' WHERE id = $(id)`, {
      id: subproject.id,
    })

    expect(await loadStaleParentNameCopies(qx)).toEqual([])
  })

  test('skips a sub-project whose project is not a PCC project', async ({ qx }) => {
    const { project } = await createBeeAi(qx, null)
    await rename(qx, project.id, 'BeeAI')

    expect(await loadStaleParentNameCopies(qx)).toEqual([])
  })
})

describe('realignParentNameCopies', () => {
  test('writes the names of the parents on the sub-project', async ({ qx }) => {
    const { group, project, subproject } = await createBeeAi(qx)
    await rename(qx, project.id, 'BeeAI')
    await rename(qx, group.id, 'LF AI & Data Foundation')

    const updated = await realignParentNameCopies(qx, [subproject.id])

    expect(updated).toBe(1)
    expect(await copiedNames(qx, subproject.id)).toEqual({
      parentName: 'BeeAI',
      grandparentName: 'LF AI & Data Foundation',
    })
    expect(await loadStaleParentNameCopies(qx)).toEqual([])
  })

  test('leaves an empty copy empty', async ({ qx }) => {
    const { project, subproject } = await createBeeAi(qx)
    await rename(qx, project.id, 'BeeAI')
    await qx.result(`UPDATE segments SET "grandparentName" = NULL WHERE id = $(id)`, {
      id: subproject.id,
    })

    await realignParentNameCopies(qx, [subproject.id])

    expect(await copiedNames(qx, subproject.id)).toEqual({
      parentName: 'BeeAI',
      grandparentName: null,
    })
  })

  test('leaves an empty string copy as it is', async ({ qx }) => {
    const { project, subproject } = await createBeeAi(qx)
    await rename(qx, project.id, 'BeeAI')
    await qx.result(`UPDATE segments SET "grandparentName" = '' WHERE id = $(id)`, {
      id: subproject.id,
    })

    await realignParentNameCopies(qx, [subproject.id])

    expect(await copiedNames(qx, subproject.id)).toEqual({
      parentName: 'BeeAI',
      grandparentName: '',
    })
  })

  test('leaves the project and the group as they are', async ({ qx }) => {
    const { group, project } = await createBeeAi(qx)

    expect(await realignParentNameCopies(qx, [group.id, project.id])).toBe(0)
  })

  test('writes nothing when no sub-project is given', async ({ qx }) => {
    await createBeeAi(qx)

    expect(await realignParentNameCopies(qx, [])).toBe(0)
  })
})
