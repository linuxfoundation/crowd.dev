import { Logger } from '@crowd/logging'
import { RedisCache, RedisClient } from '@crowd/redis'
import { PlatformType } from '@crowd/types'

import { QueryExecutor } from '../queryExecutor'

/**
 * Repository entity from the public.repositories table
 */
export interface IRepository {
  id: string
  url: string
  segmentId: string
  gitIntegrationId: string
  sourceIntegrationId: string
  insightsProjectId: string
  archived: boolean
  forkedFrom: string | null
  excluded: boolean
  enabled: boolean
  createdAt: string
  updatedAt: string
  deletedAt: string | null
  lastArchivedCheckAt: string | null
  licenses: string[] | null
}

export interface ICreateRepository {
  id: string
  url: string
  segmentId: string
  gitIntegrationId: string
  sourceIntegrationId: string
  insightsProjectId: string
  archived?: boolean
  forkedFrom?: string | null
  excluded?: boolean
}

/**
 * Bulk inserts repositories into public.repositories and git.repositoryProcessing
 * @param qx - Query executor (should be transactional)
 * @param repositories - Array of repositories to insert
 */
export async function insertRepositories(
  qx: QueryExecutor,
  repositories: ICreateRepository[],
): Promise<void> {
  if (repositories.length === 0) {
    return
  }

  const values = repositories.map((repo) => ({
    id: repo.id,
    url: repo.url,
    segmentId: repo.segmentId,
    gitIntegrationId: repo.gitIntegrationId,
    sourceIntegrationId: repo.sourceIntegrationId,
    insightsProjectId: repo.insightsProjectId,
    archived: repo.archived ?? false,
    forkedFrom: repo.forkedFrom ?? null,
    excluded: repo.excluded ?? false,
  }))

  await qx.result(
    `
    INSERT INTO public.repositories (
      id,
      url,
      "segmentId",
      "gitIntegrationId",
      "sourceIntegrationId",
      "insightsProjectId",
      archived,
      "forkedFrom",
      excluded,
      "createdAt",
      "updatedAt"
    )
    SELECT
      v.id::uuid,
      v.url,
      v."segmentId"::uuid,
      v."gitIntegrationId"::uuid,
      v."sourceIntegrationId"::uuid,
      v."insightsProjectId"::uuid,
      v.archived::boolean,
      v."forkedFrom",
      v.excluded::boolean,
      NOW(),
      NOW()
    FROM jsonb_to_recordset($(values)::jsonb) AS v(
      id text,
      url text,
      "segmentId" text,
      "gitIntegrationId" text,
      "sourceIntegrationId" text,
      "insightsProjectId" text,
      archived boolean,
      "forkedFrom" text,
      excluded boolean
    )
    `,
    { values: JSON.stringify(values) },
  )

  // Insert into git.repositoryProcessing to sync into git integration worker
  const repositoryIds = repositories.map((repo) => ({ repositoryId: repo.id }))
  await qx.result(
    `
    INSERT INTO git."repositoryProcessing" (
      "repositoryId",
      "createdAt",
      "updatedAt"
    )
    SELECT
      v."repositoryId"::uuid,
      NOW(),
      NOW()
    FROM jsonb_to_recordset($(repositoryIds)::jsonb) AS v(
      "repositoryId" text
    )
    `,
    { repositoryIds: JSON.stringify(repositoryIds) },
  )
}

/**
 * Get repositories by source integration ID
 * @param qx - Query executor
 * @param sourceIntegrationId - The source integration ID
 * @returns Array of repositories for the given integration (excluding soft-deleted)
 */
export async function getRepositoriesBySourceIntegrationId(
  qx: QueryExecutor,
  sourceIntegrationId: string,
): Promise<IRepository[]> {
  return qx.select(
    `
    SELECT
      id,
      url,
      "segmentId",
      "gitIntegrationId",
      "sourceIntegrationId",
      "insightsProjectId",
      archived,
      "forkedFrom",
      excluded,
      "createdAt",
      "updatedAt",
      "deletedAt",
      "lastArchivedCheckAt",
      licenses
    FROM public.repositories
    WHERE "sourceIntegrationId" = $(sourceIntegrationId)
      AND "deletedAt" IS NULL
    `,
    { sourceIntegrationId },
  )
}

/**
 * Get repositories by their URLs
 * @param qx - Query executor
 * @param repoUrls - Array of repository URLs to search for
 * @param includeSoftDeleted - Whether to include soft-deleted repositories (default: false)
 * @returns Array of repositories matching the given URLs
 */
export async function getRepositoriesByUrl(
  qx: QueryExecutor,
  repoUrls: string[],
  includeSoftDeleted = false,
): Promise<IRepository[]> {
  if (repoUrls.length === 0) {
    return []
  }

  const deletedFilter = includeSoftDeleted ? '' : 'AND "deletedAt" IS NULL'

  return qx.select(
    `
    SELECT
      id,
      url,
      "segmentId",
      "gitIntegrationId",
      "sourceIntegrationId",
      "insightsProjectId",
      archived,
      "forkedFrom",
      excluded,
      "createdAt",
      "updatedAt",
      "deletedAt",
      "lastArchivedCheckAt",
      licenses
    FROM public.repositories
    WHERE url IN ($(repoUrls:csv))
    ${deletedFilter}
    `,
    { repoUrls },
  )
}

export async function findIntegrationRepositoryUrl(
  qx: QueryExecutor,
  sourceIntegrationId: string,
  url: string,
): Promise<string | null> {
  const row: { url: string } | null = await qx.selectOneOrNone(
    `
    SELECT url
    FROM public.repositories
    WHERE "sourceIntegrationId" = $(sourceIntegrationId)
      AND "deletedAt" IS NULL
      AND lower(url) = lower($(url))
    ORDER BY url
    LIMIT 1
    `,
    { sourceIntegrationId, url },
  )
  return row?.url ?? null
}

export async function findRepositoryByUrlInsensitive(
  qx: QueryExecutor,
  url: string,
): Promise<IRepository | null> {
  return qx.selectOneOrNone(
    `
    SELECT
      id,
      url,
      "segmentId",
      "gitIntegrationId",
      "sourceIntegrationId",
      "insightsProjectId",
      archived,
      "forkedFrom",
      excluded,
      "createdAt",
      "updatedAt",
      "deletedAt",
      "lastArchivedCheckAt",
      licenses
    FROM public.repositories
    WHERE lower(url) = lower($(url))
      AND "deletedAt" IS NULL
    ORDER BY "createdAt"
    LIMIT 1
    `,
    { url },
  )
}

export interface IEnabledRepository {
  url: string
  starCount: number | null
}

export async function findEnabledRepositoriesForProject(
  qx: QueryExecutor,
  insightsProjectId: string,
): Promise<IEnabledRepository[]> {
  return qx.select(
    `
    SELECT r.url, s."starCount"
    FROM public.repositories r
    LEFT JOIN LATERAL (
      SELECT "starCount"
      FROM public."repositoryStarSnapshots"
      WHERE "repositoryId" = r.id
      ORDER BY "capturedAt" DESC
      LIMIT 1
    ) s ON TRUE
    WHERE r."insightsProjectId" = $(insightsProjectId)
      AND r.enabled
      AND NOT r.excluded
      AND r."deletedAt" IS NULL
    ORDER BY s."starCount" DESC NULLS LAST, r.url ASC
    `,
    { insightsProjectId },
  )
}

export async function findInsightsProjectIdsWithRepositories(
  qx: QueryExecutor,
  insightsProjectIds: string[],
): Promise<string[]> {
  if (insightsProjectIds.length === 0) {
    return []
  }

  const rows: { insightsProjectId: string }[] = await qx.select(
    `
    SELECT DISTINCT "insightsProjectId"
    FROM public.repositories
    WHERE "insightsProjectId" IN ($(insightsProjectIds:csv))
      AND "deletedAt" IS NULL
    `,
    { insightsProjectIds },
  )
  return rows.map((row) => row.insightsProjectId)
}

export async function findRepositorySegmentIdsBySourceIntegrations(
  qx: QueryExecutor,
  sourceIntegrationIds: string[],
): Promise<string[]> {
  if (sourceIntegrationIds.length === 0) {
    return []
  }

  const rows: { segmentId: string }[] = await qx.select(
    `
    SELECT DISTINCT "segmentId"
    FROM public.repositories
    WHERE "sourceIntegrationId" = ANY ($(sourceIntegrationIds)::uuid[])
      AND "deletedAt" IS NULL
    `,
    { sourceIntegrationIds },
  )
  return rows.map((row) => row.segmentId)
}

export async function countRepositoriesBySegment(
  qx: QueryExecutor,
  segmentIds: string[],
): Promise<Map<string, number>> {
  if (segmentIds.length === 0) {
    return new Map()
  }

  const rows: { segmentId: string; count: string }[] = await qx.select(
    `
    SELECT "segmentId", COUNT(*) AS count
    FROM public.repositories
    WHERE "segmentId" IN ($(segmentIds:csv))
      AND "deletedAt" IS NULL
    GROUP BY "segmentId"
    `,
    { segmentIds },
  )
  return new Map(rows.map((row) => [row.segmentId, Number(row.count)]))
}

// Mirrors the URL forms canonicalizeRepoUrl accepts: https, ssh://git@ with an optional
// numeric port, ssh://git@host:owner/repo (colon with no port), scp-style git@host:, and
// a bare host with no scheme at all. Order matters: the port alternative must be tried
// before the bare-colon one, or a numeric port would be swallowed as part of the owner.
const GITHUB_URL_PREFIX_PATTERN =
  '(https?://(www\\.)?github\\.com/|ssh://git@github\\.com(:\\d+)?/|ssh://git@github\\.com:|git@github\\.com:|github\\.com/)'

// Expects canonicalGithubRepoUrls in canonicalizeGithubRepoUrl's output form; non-GitHub URLs never match.
export async function findRepoUrlsInCdp(
  qx: QueryExecutor,
  canonicalGithubRepoUrls: string[],
): Promise<Set<string>> {
  if (canonicalGithubRepoUrls.length === 0) {
    return new Set()
  }

  const rows: { repoUrl: string }[] = await qx.select(
    `
    WITH candidates AS (
      SELECT unnest($(repoUrls)::text[]) AS url
    ),
    normalized AS (
      SELECT DISTINCT 'https://github.com/' || lower(
        regexp_replace(regexp_replace(url, '${GITHUB_URL_PREFIX_PATTERN}', '', 'i'), '(\\.git)?/*$', '', 'i')
      ) AS url
      FROM public.repositories
      WHERE "deletedAt" IS NULL
        AND url ~* '^${GITHUB_URL_PREFIX_PATTERN}'
    )
    SELECT DISTINCT c.url AS "repoUrl"
    FROM candidates c
    JOIN normalized n ON n.url = c.url
    `,
    { repoUrls: canonicalGithubRepoUrls },
  )

  return new Set(rows.map((row) => row.repoUrl))
}

export interface ITrackedRepoProject {
  repoUrl: string
  projectName: string
  projectSlug: string | null
}

export async function findTrackedRepoProjects(
  qx: QueryExecutor,
  canonicalGithubRepoUrls: string[],
): Promise<ITrackedRepoProject[]> {
  if (canonicalGithubRepoUrls.length === 0) {
    return []
  }

  return qx.select(
    `
    WITH candidates AS (
      SELECT unnest($(repoUrls)::text[]) AS url
    ),
    normalized AS (
      SELECT r."insightsProjectId", 'https://github.com/' || lower(
        regexp_replace(regexp_replace(r.url, '${GITHUB_URL_PREFIX_PATTERN}', '', 'i'), '(\\.git)?/*$', '', 'i')
      ) AS url
      FROM public.repositories r
      WHERE r."deletedAt" IS NULL
        AND r.url ~* '^${GITHUB_URL_PREFIX_PATTERN}'
    ),
    tracked AS (
      SELECT DISTINCT ON (n.url) n.url, ip.name AS "projectName", ip.slug AS "projectSlug"
      FROM candidates c
      JOIN normalized n ON n.url = c.url
      JOIN "insightsProjects" ip ON ip.id = n."insightsProjectId" AND ip."deletedAt" IS NULL
      ORDER BY n.url, ip.name
    )
    SELECT t.url AS "repoUrl", t."projectName", t."projectSlug"
    FROM tracked t
    `,
    { repoUrls: canonicalGithubRepoUrls },
  )
}

// Returned owners are lowercased regardless of input case, matching canonicalizeRepoUrl's `owner`.
// The segment decides: a formation or prospect project is not LF on Insights, but its owner is.
export async function findGithubOwnersWithLfProjects(
  qx: QueryExecutor,
  owners: string[],
): Promise<Set<string>> {
  if (owners.length === 0) {
    return new Set()
  }

  const rows: { owner: string }[] = await qx.select(
    `
    WITH candidates AS (
      SELECT DISTINCT lower(unnest($(owners)::text[])) AS owner
    ),
    "lfOwners" AS (
      SELECT DISTINCT split_part(
        lower(regexp_replace(r.url, '${GITHUB_URL_PREFIX_PATTERN}', '', 'i')), '/', 1
      ) AS owner
      FROM public.repositories r
      JOIN "insightsProjects" ip ON ip.id = r."insightsProjectId"
      LEFT JOIN segments s ON s.id = ip."segmentId"
      WHERE r."deletedAt" IS NULL
        AND ip."deletedAt" IS NULL
        AND COALESCE(s."isLF", ip."isLF")
        AND r.url ~* '^${GITHUB_URL_PREFIX_PATTERN}[^/]+/[^/]+'
    )
    SELECT c.owner AS owner
    FROM candidates c
    JOIN "lfOwners" l ON l.owner = c.owner
    `,
    { owners },
  )

  return new Set(rows.map((row) => row.owner))
}

// Symmetric to findGithubOwnersWithLfProjects: a repo with no live insights project,
// or whose project is not LF by the same segment-first rule, is non-LF evidence for its owner.
export async function findGithubOwnersWithNonLfRepos(
  qx: QueryExecutor,
  owners: string[],
): Promise<Set<string>> {
  if (owners.length === 0) {
    return new Set()
  }

  const rows: { owner: string }[] = await qx.select(
    `
    WITH candidates AS (
      SELECT DISTINCT lower(unnest($(owners)::text[])) AS owner
    ),
    "nonLfOwners" AS (
      SELECT DISTINCT split_part(
        lower(regexp_replace(r.url, '${GITHUB_URL_PREFIX_PATTERN}', '', 'i')), '/', 1
      ) AS owner
      FROM public.repositories r
      LEFT JOIN "insightsProjects" ip ON ip.id = r."insightsProjectId" AND ip."deletedAt" IS NULL
      LEFT JOIN segments s ON s.id = ip."segmentId"
      WHERE r."deletedAt" IS NULL
        AND r.url ~* '^${GITHUB_URL_PREFIX_PATTERN}[^/]+/[^/]+'
        AND COALESCE(s."isLF", ip."isLF", false) = false
    )
    SELECT c.owner AS owner
    FROM candidates c
    JOIN "nonLfOwners" n ON n.owner = c.owner
    `,
    { owners },
  )

  return new Set(rows.map((row) => row.owner))
}

export interface IGithubOwnerRepoPlacement {
  owner: string
  segmentId: string
  repos: number
  removedRepos: number
}

// Returned owners are lowercased, matching canonicalizeRepoUrl's `owner`.
export async function findGithubOwnerRepoPlacements(
  qx: QueryExecutor,
  owners: string[],
): Promise<IGithubOwnerRepoPlacement[]> {
  if (owners.length === 0) {
    return []
  }

  return qx.select(
    `
    WITH candidates AS (
      SELECT DISTINCT lower(unnest($(owners)::text[])) AS owner
    ),
    placed AS (
      SELECT
        split_part(
          lower(regexp_replace(r.url, '${GITHUB_URL_PREFIX_PATTERN}', '', 'i')), '/', 1
        ) AS owner,
        r."segmentId",
        r."deletedAt"
      FROM public.repositories r
      WHERE r.url ~* '^${GITHUB_URL_PREFIX_PATTERN}[^/]+/[^/]+'
    )
    SELECT
      p.owner,
      p."segmentId",
      (COUNT(*) FILTER (WHERE p."deletedAt" IS NULL))::int AS repos,
      (COUNT(*) FILTER (WHERE p."deletedAt" IS NOT NULL))::int AS "removedRepos"
    FROM placed p
    JOIN candidates c ON c.owner = p.owner
    GROUP BY p.owner, p."segmentId"
    ORDER BY p.owner, p."segmentId"
    `,
    { owners },
  )
}

/**
 * Soft deletes repositories by setting deletedAt = NOW()
 * Only deletes repos matching both the URLs and sourceIntegrationId
 * @param qx - Query executor
 * @param urls - Array of repository URLs to soft delete
 * @param sourceIntegrationId - Only delete repos belonging to this integration
 * @returns Number of rows affected
 */
export async function softDeleteRepositories(
  qx: QueryExecutor,
  urls: string[],
  sourceIntegrationId: string,
): Promise<number> {
  if (urls.length === 0) {
    return 0
  }

  return qx.result(
    `
    UPDATE public.repositories
    SET "deletedAt" = NOW(), "updatedAt" = NOW()
    WHERE url IN ($(urls:csv))
      AND "sourceIntegrationId" = $(sourceIntegrationId)
      AND "deletedAt" IS NULL
    `,
    { urls, sourceIntegrationId },
  )
}

export async function softDeleteRepositoriesForIntegration(
  qx: QueryExecutor,
  sourceIntegrationId: string,
): Promise<number> {
  return qx.result(
    `
    UPDATE public.repositories
    SET "deletedAt" = NOW(), "updatedAt" = NOW()
    WHERE "sourceIntegrationId" = $(sourceIntegrationId)
      AND "deletedAt" IS NULL
    `,
    { sourceIntegrationId },
  )
}

export async function markRepositoriesUnavailable(
  qx: QueryExecutor,
  sourceIntegrationId: string,
  urls: string[],
): Promise<string[]> {
  if (urls.length === 0) {
    return []
  }
  const rows: { url: string }[] = await qx.select(
    `
    UPDATE public.repositories
    SET "unavailableAt" = clock_timestamp(),
        "updatedAt" = GREATEST(clock_timestamp(), "updatedAt" + interval '1 millisecond')
    WHERE "sourceIntegrationId" = $(sourceIntegrationId)
      AND url = ANY($(urls)::text[])
      AND "deletedAt" IS NULL
      AND "unavailableAt" IS NULL
    RETURNING url
    `,
    { sourceIntegrationId, urls },
  )
  return rows.map((row) => row.url)
}

export async function clearRepositoriesUnavailable(
  qx: QueryExecutor,
  sourceIntegrationId: string,
  urls: string[],
): Promise<string[]> {
  if (urls.length === 0) {
    return []
  }
  const rows: { url: string }[] = await qx.select(
    `
    WITH cleared AS (
      UPDATE public.repositories
      SET "unavailableAt" = NULL,
          "updatedAt" = GREATEST(clock_timestamp(), "updatedAt" + interval '1 millisecond')
      WHERE "sourceIntegrationId" = $(sourceIntegrationId)
        AND url = ANY($(urls)::text[])
        AND "deletedAt" IS NULL
        AND "unavailableAt" IS NOT NULL
      RETURNING id, url
    ),
    woken AS (
      UPDATE git."repositoryProcessing" rp
      SET state = 'pending', "lockedAt" = NULL, "updatedAt" = NOW()
      FROM cleared
      WHERE rp."repositoryId" = cleared.id
        AND rp.state = 'auth_required'
    )
    SELECT url FROM cleared
    `,
    { sourceIntegrationId, urls },
  )
  return rows.map((row) => row.url)
}

export async function listUnavailableRepoUrlsForIntegration(
  qx: QueryExecutor,
  sourceIntegrationId: string,
): Promise<string[]> {
  const rows: { url: string }[] = await qx.select(
    `
    SELECT url
    FROM public.repositories
    WHERE "sourceIntegrationId" = $(sourceIntegrationId)
      AND "deletedAt" IS NULL
      AND "unavailableAt" IS NOT NULL
    ORDER BY url
    `,
    { sourceIntegrationId },
  )
  return rows.map((row) => row.url)
}

/**
 * Restores soft-deleted and/or updated repositories and resets their processing state
 * Updates fields in public.repositories and resets git.repositoryProcessing for re-onboarding
 * @param qx - Query executor
 * @param repositories - Array of repositories with url (required) and optional fields to update
 */
export async function restoreRepositories(
  qx: QueryExecutor,
  repositories: Partial<ICreateRepository>[],
): Promise<void> {
  if (repositories.length === 0) {
    return
  }

  const urls = repositories.map((repo) => repo.url).filter(Boolean) as string[]
  if (urls.length === 0) {
    return
  }

  const values = repositories.map((repo) => ({
    url: repo.url,
    segmentId: repo.segmentId ?? null,
    gitIntegrationId: repo.gitIntegrationId ?? null,
    sourceIntegrationId: repo.sourceIntegrationId ?? null,
    insightsProjectId: repo.insightsProjectId ?? null,
    archived: repo.archived ?? null,
    forkedFrom: repo.forkedFrom ?? null,
    excluded: repo.excluded ?? null,
  }))

  await qx.result(
    `
    UPDATE public.repositories r
    SET
      "segmentId" = COALESCE(v."segmentId"::uuid, r."segmentId"),
      "gitIntegrationId" = COALESCE(v."gitIntegrationId"::uuid, r."gitIntegrationId"),
      "sourceIntegrationId" = COALESCE(v."sourceIntegrationId"::uuid, r."sourceIntegrationId"),
      "insightsProjectId" = COALESCE(v."insightsProjectId"::uuid, r."insightsProjectId"),
      archived = COALESCE(v.archived::boolean, r.archived),
      "forkedFrom" = COALESCE(v."forkedFrom", r."forkedFrom"),
      excluded = COALESCE(v.excluded::boolean, r.excluded),
      enabled = true,
      "deletedAt" = NULL,
      "updatedAt" = NOW()
    FROM jsonb_to_recordset($(values)::jsonb) AS v(
      url text,
      "segmentId" text,
      "gitIntegrationId" text,
      "sourceIntegrationId" text,
      "insightsProjectId" text,
      archived boolean,
      "forkedFrom" text,
      excluded boolean
    )
    WHERE r.url = v.url
    `,
    { values: JSON.stringify(values) },
  )

  // Reset git.repositoryProcessing for git re-onboarding
  await qx.result(
    `
    UPDATE git."repositoryProcessing" rp
    SET
      "lastProcessedAt" = NULL,
      "lastProcessedCommit" = NULL,
      "lastMaintainerRunAt" = NULL,
      branch = NULL,
      "lockedAt" = NULL,
      state = 'pending',
      "staleLockReleases" = 0,
      "updatedAt" = NOW()
    FROM public.repositories r
    WHERE rp."repositoryId" = r.id
      AND r.url IN ($(urls:csv))
    `,
    { urls },
  )
}

/**
 * Repository mapping result with segment info
 */
export interface IRepositoryMapping {
  url: string
  segment: {
    id: string
    name: string
  }
  gitIntegrationId: string
  sourceIntegrationId: string
  sourcePlatform: string
}

/**
 * Get repository mappings for a specific integration
 * Replaces get{Github/Gitlab}Repos with a unified approach for all code platforms
 * Matches repos where gitIntegrationId OR sourceIntegrationId equals the given integrationId
 * @param qx - Query executor
 * @param integrationId - The integration ID (git or source platform) to filter by
 * @returns Array of repositories with segment info and integration IDs
 */
export async function getIntegrationReposMapping(
  qx: QueryExecutor,
  integrationId: string,
): Promise<IRepositoryMapping[]> {
  return qx.select(
    `
    SELECT
      r.url,
      jsonb_build_object(
        'id', s.id,
        'name', s.name
      ) as segment,
      r."gitIntegrationId",
      r."sourceIntegrationId",
      i.platform as "sourcePlatform"
    FROM public.repositories r
    JOIN segments s ON s.id = r."segmentId"
    LEFT JOIN integrations i ON i.id = r."sourceIntegrationId"
    WHERE (r."gitIntegrationId" = $(integrationId) OR r."sourceIntegrationId" = $(integrationId))
      AND r."deletedAt" IS NULL
    ORDER BY r.url
    `,
    { integrationId },
  )
}

/**
 * Upserts a single repository into public.repositories and git.repositoryProcessing
 * - If new: inserts into both tables
 * - If soft-deleted: restores and resets processing state
 * - If exists and not deleted: no-op (does not update)
 *
 * @param qx - Query executor
 * @param repository - Repository data to upsert
 * @returns 'inserted' | 'restored' | 'exists' indicating what action was taken
 */
export async function upsertRepository(
  qx: QueryExecutor,
  repository: ICreateRepository,
): Promise<'inserted' | 'restored' | 'exists'> {
  const existing = await qx.selectOneOrNone(
    `
    SELECT id, "deletedAt"
    FROM public.repositories
    WHERE url = $(url)
    `,
    { url: repository.url },
  )

  if (existing) {
    if (existing.deletedAt) {
      await restoreRepositories(qx, [repository])
      return 'restored'
    }
    // Already exists and not deleted - no-op
    return 'exists'
  }

  // Insert new repository
  await insertRepositories(qx, [repository])
  return 'inserted'
}

export interface IRepoSegmentLookup {
  integrationId: string
  url: string
  segmentId: string | undefined
}

let repoSegmentLookupCache: RedisCache | undefined

const CACHE_TTL_SECONDS = 7 * 24 * 60 * 60 // 7 days

function getRepoSegmentLookupCache(redis: RedisClient, log: Logger): RedisCache {
  if (!repoSegmentLookupCache) {
    repoSegmentLookupCache = new RedisCache('repoSegmentLookup', redis, log)
  }
  return repoSegmentLookupCache
}

/**
 * Find segment IDs for repositories by URL (no caching).
 * The repository URL is the authoritative key: segmentId in public.repositories
 * is the project mapping and does not depend on which integration is ingesting.
 */
async function findSegmentsForReposFromDb(
  qx: QueryExecutor,
  toFind: { integrationId: string; url: string }[],
): Promise<IRepoSegmentLookup[]> {
  if (toFind.length === 0) {
    return []
  }

  const distinctUrls = Array.from(new Set(toFind.map((r) => r.url)))

  const dbResults: { url: string; segmentId: string }[] = await qx.select(
    `
    SELECT url, "segmentId"
    FROM public.repositories
    WHERE "deletedAt" IS NULL AND url IN ($(urls:csv))
    `,
    { urls: distinctUrls },
  )

  const byUrl = new Map(dbResults.map((r) => [r.url, r.segmentId]))

  return toFind.map((repo) => ({
    integrationId: repo.integrationId,
    url: repo.url,
    segmentId: byUrl.get(repo.url),
  }))
}

/**
 * Find segment ID for a single repository with caching
 * @param qx - Query executor
 * @param redis - Redis client for caching
 * @param log - Logger instance
 * @param integrationId - The source integration ID (GitHub/GitLab integration)
 * @param url - The repository URL
 * @returns The segment ID or null if not found
 */
export async function findSegmentForRepo(
  qx: QueryExecutor,
  redis: RedisClient,
  log: Logger,
  integrationId: string,
  url: string,
): Promise<string | null> {
  const results = await findSegmentsForRepos(qx, redis, log, [{ integrationId, url }])
  return results[0]?.segmentId ?? null
}

/**
 * Find segment IDs for multiple repositories with caching
 * First checks Redis cache, then queries DB for cache misses
 * Replaces the old GithubReposRepository/GitlabReposRepository pattern
 *
 * @param qx - Query executor
 * @param redis - Redis client for caching
 * @param log - Logger instance
 * @param toFind - Array of { integrationId, url } to look up
 * @returns Array of { integrationId, url, segmentId } results
 */
export async function findSegmentsForRepos(
  qx: QueryExecutor,
  redis: RedisClient,
  log: Logger,
  toFind: { integrationId: string; url: string }[],
): Promise<IRepoSegmentLookup[]> {
  if (toFind.length === 0) {
    return []
  }

  const cache = getRepoSegmentLookupCache(redis, log)
  const results: IRepoSegmentLookup[] = []

  const cachePromises: Promise<void>[] = []
  for (const repo of toFind) {
    cachePromises.push(
      (async () => {
        const cached = await cache.get(repo.url)
        if (cached) {
          results.push({
            integrationId: repo.integrationId,
            url: repo.url,
            segmentId: cached === 'null' ? undefined : cached,
          })
        }
      })().catch((err) => log.error(err, 'Error finding segment for repo in redis!')),
    )
  }

  await Promise.all(cachePromises)

  const remainingRepos = toFind.filter((r) => results.find((e) => e.url === r.url) === undefined)

  if (remainingRepos.length > 0) {
    const dbResults = await findSegmentsForReposFromDb(qx, remainingRepos)

    const setCachePromises: Promise<void>[] = []
    for (const result of dbResults) {
      const key = result.url
      results.push(result)

      if (result.segmentId) {
        setCachePromises.push(cache.set(key, result.segmentId, CACHE_TTL_SECONDS))
      } else {
        // Cache 'null' to prevent repeated DB lookups for non-existent repos
        setCachePromises.push(cache.set(key, 'null', CACHE_TTL_SECONDS))
      }
    }

    await Promise.all(setCachePromises)
  }

  const resolved = results.filter((r) => r.segmentId).length
  log.info(
    { total: toFind.length, cacheHits: toFind.length - remainingRepos.length, resolved },
    '[repoSegmentLookup] Lookup complete using public.repositories',
  )

  return results
}

export interface IGithubRepoForIntegration {
  url: string
  name: string
  owner: string
  forkedFrom: string | null
  updatedAt: string
}

export async function getReposForGithubIntegration(
  qx: QueryExecutor,
  integrationId: string,
): Promise<IGithubRepoForIntegration[]> {
  return qx.select(
    `
    SELECT
      r.url,
      split_part(r.url, '/', -1) as name,
      split_part(r.url, '/', -2) as owner,
      r."forkedFrom",
      r."updatedAt"
    FROM public.repositories r
    WHERE r."sourceIntegrationId" = $(integrationId)
      AND r."deletedAt" IS NULL
    ORDER BY r.url
    `,
    { integrationId },
  )
}

interface IGithubRepoForIntegrationWithSource extends IGithubRepoForIntegration {
  sourceIntegrationId: string
}

export async function getReposGroupedByOrgForIntegrations(
  qx: QueryExecutor,
  integrationIds: string[],
): Promise<Record<string, Record<string, IGithubRepoForIntegration[]>>> {
  if (integrationIds.length === 0) return {}

  const repos: IGithubRepoForIntegrationWithSource[] = await qx.select(
    `
    SELECT
      r.url,
      split_part(r.url, '/', -1) as name,
      split_part(r.url, '/', -2) as owner,
      r."forkedFrom",
      r."updatedAt",
      r."sourceIntegrationId"
    FROM public.repositories r
    WHERE r."sourceIntegrationId" IN ($(integrationIds:csv))
      AND r."deletedAt" IS NULL
    ORDER BY r.url
    `,
    { integrationIds },
  )

  const result: Record<string, Record<string, IGithubRepoForIntegration[]>> = {}
  for (const repo of repos) {
    const intId = repo.sourceIntegrationId
    if (!result[intId]) {
      result[intId] = {}
    }
    if (!result[intId][repo.owner]) {
      result[intId][repo.owner] = []
    }
    result[intId][repo.owner].push({
      url: repo.url,
      name: repo.name,
      owner: repo.owner,
      forkedFrom: repo.forkedFrom,
      updatedAt: repo.updatedAt,
    })
  }
  return result
}

/**
 * Strips repos, unavailableRepos, and orgs[].repos from integration settings in the DB.
 * Called after mapUnifiedRepositories has written repos to the repositories table,
 * so they are no longer duplicated in both places.
 */
export async function stripReposFromGithubSettings(
  qx: QueryExecutor,
  integrationId: string,
): Promise<void> {
  await qx.result(
    `
    UPDATE integrations
    SET settings = jsonb_set(
      settings - 'repos' - 'unavailableRepos',
      '{orgs}',
      COALESCE(
        (SELECT jsonb_agg(org - 'repos') FROM jsonb_array_elements(settings->'orgs') org),
        '[]'::jsonb
      )
    )
    WHERE id = $(integrationId)
      AND settings->'orgs' IS NOT NULL
    `,
    { integrationId },
  )
}

/**
 * Updates repositories.enabled based on the provided list of enabled URLs.
 * Called when user toggles repository enabled status in the UI.
 */
export async function syncRepositoriesEnabledStatus(
  qx: QueryExecutor,
  insightsProjectId: string,
  enabledUrls: string[],
): Promise<void> {
  const normalizedUrls = enabledUrls.map((url) => url.toLowerCase())

  await qx.result(
    `
    UPDATE public.repositories
    SET 
      enabled = LOWER(url) = ANY($(normalizedUrls)::text[]),
      "updatedAt" = NOW()
    WHERE "insightsProjectId" = $(insightsProjectId)
      AND "deletedAt" IS NULL
      AND enabled <> (LOWER(url) = ANY($(normalizedUrls)::text[]))
    `,
    { insightsProjectId, normalizedUrls },
  )
}

export async function findRepositoryOwnersForSegment(
  qx: QueryExecutor,
  segmentId: string,
): Promise<{ gitIntegrationId: string; insightsProjectId: string } | null> {
  return qx.selectOneOrNone(
    `
    SELECT gi.id AS "gitIntegrationId", ip.id AS "insightsProjectId"
    FROM "insightsProjects" ip
    JOIN integrations gi
      ON gi."segmentId" = ip."segmentId"
     AND gi.platform = $(gitPlatform)
     AND gi."deletedAt" IS NULL
    WHERE ip."segmentId" = $(segmentId)
      AND ip."deletedAt" IS NULL
    ORDER BY gi."createdAt"
    LIMIT 1
    `,
    { segmentId, gitPlatform: PlatformType.GIT },
  )
}
