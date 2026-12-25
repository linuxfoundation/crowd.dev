import type { QueryExecutor } from '@crowd/database'

// Must stay above the longest healthy run: nothing else tells a live run from an abandoned lock.
export const STALE_GIT_LOCK_HOURS = 24
export const MAX_STALE_GIT_LOCK_RELEASES = 5

// A run whose final state update failed but whose unlock succeeded stays 'processing' unlocked.
const IS_STALE = `
  COALESCE(rp."lockedAt", CASE WHEN rp.state = 'processing' THEN rp."updatedAt" END)
    < NOW() - INTERVAL '1 hour' * $(staleHours)`

const LIMITS = { staleHours: STALE_GIT_LOCK_HOURS, maxReleases: MAX_STALE_GIT_LOCK_RELEASES }

export interface IStaleGitRepository {
  id: string
  url: string
}

export async function releaseStaleGitLocks(qx: QueryExecutor): Promise<string[]> {
  const rows: { url: string }[] = await qx.select(
    `
    UPDATE git."repositoryProcessing" rp
    SET state = CASE
          WHEN rp.state <> 'processing' THEN rp.state
          WHEN rp."lastProcessedCommit" IS NULL OR rp."lastProcessedAt" IS NULL THEN 'pending'
          ELSE 'failed'
        END,
        "lockedAt" = NULL,
        "staleLockReleases" = rp."staleLockReleases" + 1,
        "updatedAt" = NOW()
    FROM public.repositories r
    WHERE r.id = rp."repositoryId"
      AND ${IS_STALE}
      AND rp."staleLockReleases" < $(maxReleases)
    RETURNING r.url
    `,
    LIMITS,
  )
  return rows.map((row) => row.url)
}

export async function listRepeatedlyStaleGitRepos(
  qx: QueryExecutor,
): Promise<IStaleGitRepository[]> {
  return qx.select(
    `
    SELECT r.id, r.url
    FROM git."repositoryProcessing" rp
    JOIN public.repositories r ON r.id = rp."repositoryId"
    WHERE ${IS_STALE}
      AND rp."staleLockReleases" >= $(maxReleases)
    ORDER BY r.url
    `,
    LIMITS,
  )
}

export async function markStaleGitReposStuck(
  qx: QueryExecutor,
  repositoryIds: string[],
): Promise<void> {
  await qx.result(
    `
    UPDATE git."repositoryProcessing" rp
    SET state = 'stuck',
        "lockedAt" = NULL,
        "staleLockReleases" = 0,
        "updatedAt" = NOW()
    WHERE rp."repositoryId" = ANY($(repositoryIds)::uuid[])
      AND ${IS_STALE}
    `,
    { ...LIMITS, repositoryIds },
  )
}
