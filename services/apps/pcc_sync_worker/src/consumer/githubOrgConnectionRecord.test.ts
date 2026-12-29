import { test as base, describe, expect } from 'vitest'

import { generateUUIDv1 } from '@crowd/common'
import { withQx } from '@crowd/test-kit/db'

import { recordGithubOrgConnection } from './githubOrgConnectionRecord'

const test = withQx(base)

const SPDX = 'a0941000002wBz9AAE'

describe('recordGithubOrgConnection', () => {
  test('keeps the org in lower case with its GitHub id and the repositories connected', async ({
    qx,
  }) => {
    const cdpSegmentId = generateUUIDv1()
    const repoUrls = ['https://github.com/spdx/tools-java', 'https://github.com/spdx/spdx-spec']

    await recordGithubOrgConnection(qx, {
      githubOrg: 'SPDX',
      githubOrgId: 1489953,
      pccProjectId: SPDX,
      cdpSegmentId,
      repoUrls,
    })

    expect(
      await qx.select(
        `
        SELECT "githubOrg", "githubOrgId"::int AS "githubOrgId", "pccProjectId", "segmentId", "repoUrls"
        FROM "pccGithubOrgConnections"
        `,
      ),
    ).toEqual([
      {
        githubOrg: 'spdx',
        githubOrgId: 1489953,
        pccProjectId: SPDX,
        segmentId: cdpSegmentId,
        repoUrls,
      },
    ])
  })

  test('keeps one row for every time repositories of the org were connected', async ({ qx }) => {
    const connected = {
      githubOrg: 'spdx',
      githubOrgId: null,
      pccProjectId: SPDX,
      cdpSegmentId: generateUUIDv1(),
    }

    await recordGithubOrgConnection(qx, { ...connected, repoUrls: ['https://github.com/spdx/a'] })
    await recordGithubOrgConnection(qx, { ...connected, repoUrls: ['https://github.com/spdx/b'] })

    const rows = await qx.select(
      `SELECT "repoUrls" FROM "pccGithubOrgConnections" ORDER BY "repoUrls"`,
    )
    expect(rows).toEqual([
      { repoUrls: ['https://github.com/spdx/a'] },
      { repoUrls: ['https://github.com/spdx/b'] },
    ])
  })
})
