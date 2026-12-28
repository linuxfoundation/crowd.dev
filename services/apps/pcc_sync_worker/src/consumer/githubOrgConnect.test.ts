import { describe, expect, test, vi } from 'vitest'

import type { QueryExecutor } from '@crowd/database'

import { connectPlannedGithubOrgs } from './githubOrgConnect'
import type { GithubOrgConnection, GithubOrgConnectionStep } from './githubOrgConnectionPlan'

const JOB_ID = 42

function planned(
  githubOrg: string,
  cdpSegmentId: string,
  step: GithubOrgConnectionStep = 'connect-this-run',
): GithubOrgConnection {
  return {
    githubOrg,
    pccProjectId: `pcc-${cdpSegmentId}`,
    cdpSegmentId,
    cdpProjectSlug: `slug-${cdpSegmentId}`,
    step,
    repoUrls: [`https://github.com/${githubOrg}/one`, `https://github.com/${githubOrg}/two`],
  }
}

function database(result = vi.fn().mockResolvedValue(undefined)) {
  return { result } as unknown as QueryExecutor & { result: typeof result }
}

function recordedOrgs(qx: ReturnType<typeof database>): string[] {
  return qx.result.mock.calls.map(([, params]) => (params as { githubOrg: string }).githubOrg)
}

function connected() {
  return vi.fn().mockResolvedValue({ outcome: 'onboarded', error: null })
}

describe('connectPlannedGithubOrgs', () => {
  test('connects the orgs of one CDP project in a single call', async () => {
    const connectRepos = connected()
    const qx = database()

    const summary = await connectPlannedGithubOrgs(
      JOB_ID,
      [planned('uptane', 's1'), planned('uptane-labs', 's1'), planned('spdx', 's2')],
      { qx, connectRepos },
    )

    expect(connectRepos.mock.calls).toEqual([
      [
        {
          segmentId: 's1',
          repoUrls: [
            'https://github.com/uptane/one',
            'https://github.com/uptane/two',
            'https://github.com/uptane-labs/one',
            'https://github.com/uptane-labs/two',
          ],
        },
      ],
      [
        {
          segmentId: 's2',
          repoUrls: ['https://github.com/spdx/one', 'https://github.com/spdx/two'],
        },
      ],
    ])
    expect(recordedOrgs(qx)).toEqual(['uptane', 'uptane-labs', 'spdx'])
    expect(summary).toEqual({
      projectsConnected: 2,
      projectsFailed: 0,
      orgsConnected: 3,
      reposConnected: 6,
      orgsNotRecorded: 0,
    })
  })

  test('leaves alone the orgs the plan did not put in this run', async () => {
    const connectRepos = connected()
    const qx = database()

    await connectPlannedGithubOrgs(
      JOB_ID,
      [
        planned('later', 's1', 'connect-on-a-later-run'),
        planned('forks-only', 's2', 'nothing-to-connect'),
        planned('waiting', 's3', 'wait-for-org-of-same-project'),
        planned('unlisted', 's4', 'retry-repo-list'),
      ],
      { qx, connectRepos },
    )

    expect(connectRepos).not.toHaveBeenCalled()
    expect(qx.result).not.toHaveBeenCalled()
  })

  test('goes on with the next project when the backend refuses one', async () => {
    const connectRepos = vi
      .fn()
      .mockResolvedValueOnce({ outcome: 'error', error: 'repoAlreadyMapped' })
      .mockResolvedValueOnce({ outcome: 'onboarded', error: null })
    const qx = database()

    const summary = await connectPlannedGithubOrgs(
      JOB_ID,
      [planned('refused', 's1'), planned('spdx', 's2')],
      { qx, connectRepos },
    )

    expect(recordedOrgs(qx)).toEqual(['spdx'])
    expect(summary).toMatchObject({ projectsConnected: 1, projectsFailed: 1, orgsConnected: 1 })
  })

  test('goes on with the next project when a connection throws', async () => {
    const connectRepos = vi
      .fn()
      .mockRejectedValueOnce(new Error('socket hang up'))
      .mockResolvedValueOnce({ outcome: 'onboarded', error: null })
    const qx = database()

    const summary = await connectPlannedGithubOrgs(
      JOB_ID,
      [planned('broken', 's1'), planned('spdx', 's2')],
      { qx, connectRepos },
    )

    expect(recordedOrgs(qx)).toEqual(['spdx'])
    expect(summary).toMatchObject({ projectsConnected: 1, projectsFailed: 1 })
  })

  test('counts a connected org whose record could not be written and goes on', async () => {
    const result = vi
      .fn()
      .mockRejectedValueOnce(new Error('connection lost'))
      .mockResolvedValue(undefined)
    const qx = database(result)

    const summary = await connectPlannedGithubOrgs(
      JOB_ID,
      [planned('uptane', 's1'), planned('spdx', 's2')],
      { qx, connectRepos: connected() },
    )

    expect(summary).toMatchObject({ projectsConnected: 2, orgsConnected: 2, orgsNotRecorded: 1 })
  })
})
