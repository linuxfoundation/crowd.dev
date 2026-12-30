import { test as base, describe, expect } from 'vitest'

import { generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'

import { UserField, findUserById, setUserJwtTokenInvalidBefore } from './index'

const test = withQx(base)

const EARLIER = new Date('2026-01-15T10:00:00.000Z')
const LATER = new Date('2026-01-15T10:00:05.000Z')

async function insertUser(qx: QueryExecutor): Promise<string> {
  const id = generateUUIDv1()
  await qx.result(
    `INSERT INTO users (id, email, "createdAt", "updatedAt") VALUES ($(id), $(email), now(), now())`,
    { id, email: `${id}@example.com` },
  )
  return id
}

describe('setUserJwtTokenInvalidBefore', () => {
  test('keeps the later cutoff when an earlier one is written after it', async ({ qx }) => {
    const userId = await insertUser(qx)

    await setUserJwtTokenInvalidBefore(qx, userId, LATER)
    await setUserJwtTokenInvalidBefore(qx, userId, EARLIER)

    const user = await findUserById(qx, userId, [UserField.JWT_TOKEN_INVALID_BEFORE])
    expect(new Date(user.jwtTokenInvalidBefore as string)).toEqual(LATER)
  })
})
