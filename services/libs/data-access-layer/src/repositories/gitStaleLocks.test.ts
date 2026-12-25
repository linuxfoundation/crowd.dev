import { test as base, describe, expect } from 'vitest'

import { DEFAULT_TENANT_ID, generateUUIDv1 } from '@crowd/common'
import type { QueryExecutor } from '@crowd/database'
import { withQx } from '@crowd/test-kit/db'
import { createSegments } from '@crowd/test-kit/factories'

import { createInsightsProject } from '../collections'
import {
  listRepeatedlyStaleGitRepos,
  markStaleGitReposStuck,
  releaseStaleGitLocks,
} from './gitStaleLocks'
import { insertRepositories } from './index'

const test = withQx(base)

interface IProcessingRow {
  state: string
  lockedHoursAgo: number | null
  updatedHoursAgo: number
  lastProcessedCommit: string | null
  processedBefore: boolean
  staleLockReleases: number
}

const STALE_RUN: IProcessingRow = {
  state: 'processing',
  lockedHoursAgo: 25,
  updatedHoursAgo: 25,
  lastProcessedCommit: 'a'.repeat(40),
  processedBefore: true,
  staleLockReleases: 0,
}

const urlOf = (name: string) => `https://github.com/acme/${name}`

async function createRepositories(
  qx: QueryExecutor,
  rows: Record<string, IProcessingRow>,
): Promise<void> {
  const [segmentGroup] = (
    await createSegments(qx, [{ name: generateUUIDv1(), slug: generateUUIDv1() }])
  ).projectGroups
  const insightsProject = await createInsightsProject(qx, {
    name: generateUUIDv1(),
    slug: generateUUIDv1(),
    isLF: false,
  })
  const integrationId = generateUUIDv1()
  await qx.result(
    `INSERT INTO public.integrations (id, platform, status, "tenantId", "createdAt", "updatedAt")
     VALUES ($(integrationId), 'github', 'done', $(tenantId), NOW(), NOW())`,
    { integrationId, tenantId: DEFAULT_TENANT_ID },
  )
  await insertRepositories(
    qx,
    Object.keys(rows).map((name) => ({
      id: generateUUIDv1(),
      url: urlOf(name),
      segmentId: segmentGroup.row.id,
      gitIntegrationId: integrationId,
      sourceIntegrationId: integrationId,
      insightsProjectId: insightsProject.id,
    })),
  )
  for (const [name, row] of Object.entries(rows)) {
    await qx.result(
      `UPDATE git."repositoryProcessing" rp
       SET state = $(state),
           "lockedAt" = NOW() - INTERVAL '1 hour' * $(lockedHoursAgo),
           "updatedAt" = NOW() - INTERVAL '1 hour' * $(updatedHoursAgo),
           "lastProcessedCommit" = $(lastProcessedCommit),
           "lastProcessedAt" = CASE WHEN $(processedBefore) THEN NOW() - INTERVAL '2 days' END,
           "staleLockReleases" = $(staleLockReleases)
       FROM public.repositories r
       WHERE r.id = rp."repositoryId" AND r.url = $(url)`,
      { ...row, url: urlOf(name) },
    )
  }
}

async function processingRows(qx: QueryExecutor) {
  const rows: { url: string; state: string; locked: boolean; staleLockReleases: number }[] =
    await qx.select(
      `SELECT r.url, rp.state, rp."lockedAt" IS NOT NULL AS locked, rp."staleLockReleases"
       FROM git."repositoryProcessing" rp
       JOIN public.repositories r ON r.id = rp."repositoryId"`,
    )
  return Object.fromEntries(rows.map(({ url, ...row }) => [url, row]))
}

describe('stale git locks', () => {
  test('releases stale locks into the state that gets the repository picked up again', async ({
    qx,
  }) => {
    await createRepositories(qx, {
      recurrent: { ...STALE_RUN, staleLockReleases: 4 },
      onboarding: { ...STALE_RUN, lastProcessedCommit: null, processedBefore: false },
      reonboarding: { ...STALE_RUN, lastProcessedCommit: null },
      unfinishedFirstRun: { ...STALE_RUN, processedBefore: false },
      finished: { ...STALE_RUN, state: 'completed' },
      unlockedProcessing: { ...STALE_RUN, lockedHoursAgo: null },
      justUnlocked: { ...STALE_RUN, lockedHoursAgo: null, updatedHoursAgo: 1 },
      longRun: { ...STALE_RUN, lockedHoursAgo: 23 },
      idle: { ...STALE_RUN, state: 'completed', lockedHoursAgo: null },
      exhausted: { ...STALE_RUN, staleLockReleases: 5 },
    })

    const released = await releaseStaleGitLocks(qx)

    expect(released.sort()).toEqual(
      [
        'finished',
        'onboarding',
        'recurrent',
        'reonboarding',
        'unfinishedFirstRun',
        'unlockedProcessing',
      ].map(urlOf),
    )
    expect(await processingRows(qx)).toEqual({
      [urlOf('recurrent')]: { state: 'failed', locked: false, staleLockReleases: 5 },
      [urlOf('onboarding')]: { state: 'pending', locked: false, staleLockReleases: 1 },
      [urlOf('reonboarding')]: { state: 'pending', locked: false, staleLockReleases: 1 },
      [urlOf('unfinishedFirstRun')]: { state: 'pending', locked: false, staleLockReleases: 1 },
      [urlOf('finished')]: { state: 'completed', locked: false, staleLockReleases: 1 },
      [urlOf('unlockedProcessing')]: { state: 'failed', locked: false, staleLockReleases: 1 },
      [urlOf('justUnlocked')]: { state: 'processing', locked: false, staleLockReleases: 0 },
      [urlOf('longRun')]: { state: 'processing', locked: true, staleLockReleases: 0 },
      [urlOf('idle')]: { state: 'completed', locked: false, staleLockReleases: 0 },
      [urlOf('exhausted')]: { state: 'processing', locked: true, staleLockReleases: 5 },
    })
  })

  test('marks a repository stuck on the stale lock after its last release, with a fresh count', async ({
    qx,
  }) => {
    await createRepositories(qx, {
      exhausted: { ...STALE_RUN, staleLockReleases: 5 },
      exhaustedButRunning: { ...STALE_RUN, staleLockReleases: 5, lockedHoursAgo: 1 },
      releasable: { ...STALE_RUN, staleLockReleases: 4 },
    })

    const stale = await listRepeatedlyStaleGitRepos(qx)
    expect(stale.map((repo) => repo.url)).toEqual([urlOf('exhausted')])
    await markStaleGitReposStuck(
      qx,
      stale.map((repo) => repo.id),
    )

    expect(await processingRows(qx)).toEqual({
      [urlOf('exhausted')]: { state: 'stuck', locked: false, staleLockReleases: 0 },
      [urlOf('exhaustedButRunning')]: { state: 'processing', locked: true, staleLockReleases: 5 },
      [urlOf('releasable')]: { state: 'processing', locked: true, staleLockReleases: 4 },
    })
  })
})
