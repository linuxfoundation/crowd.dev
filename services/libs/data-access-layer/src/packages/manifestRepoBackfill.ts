import { QueryExecutor } from '../queryExecutor'
import { lockPackage } from './repos'

export type ManifestRepoBackfillRow = {
  id: string
  namespace: string | null
  declaredRepositoryUrl: string | null
  homepage: string | null
  repositoryUrl: string | null
  ingestionSource: string | null
}

export async function listPackagesForManifestRepoBackfill(
  qx: QueryExecutor,
  options: { ecosystem: string; afterId: string; limit: number },
): Promise<ManifestRepoBackfillRow[]> {
  return qx.select(
    `SELECT p.id::text                AS id,
            p.namespace,
            p.declared_repository_url AS "declaredRepositoryUrl",
            p.homepage,
            p.repository_url          AS "repositoryUrl",
            p.ingestion_source        AS "ingestionSource"
       FROM packages p
      WHERE p.id > $(afterId)::bigint
        AND p.ecosystem = $(ecosystem)
        AND p.deleted_at IS NULL
        AND (p.declared_repository_url IS NOT NULL OR p.homepage IS NOT NULL)
        AND NOT EXISTS (
              SELECT 1
                FROM package_repos pr
               WHERE pr.package_id = p.id
                 AND pr.deleted_at IS NULL
            )
      ORDER BY p.id ASC
      LIMIT $(limit)`,
    options,
  )
}

export async function listPackageMaintainerUsernames(
  qx: QueryExecutor,
  packageIds: string[],
): Promise<{ packageId: string; username: string; role: string | null }[]> {
  if (packageIds.length === 0) return []
  return qx.select(
    `SELECT pm.package_id::text AS "packageId", m.username, pm.role
       FROM package_maintainers pm
       JOIN maintainers m ON m.id = pm.maintainer_id
      WHERE pm.package_id = ANY($(packageIds)::bigint[])`,
    { packageIds },
  )
}

export async function findReposByUrl(
  qx: QueryExecutor,
  urls: string[],
): Promise<Map<string, { id: string; deleted: boolean }>> {
  if (urls.length === 0) return new Map()
  const rows: { url: string; id: string; deleted: boolean }[] = await qx.select(
    `SELECT url, id::text AS id, deleted_at IS NOT NULL AS deleted
       FROM repos
      WHERE url = ANY($(urls)::text[])`,
    { urls },
  )
  return new Map(rows.map((r) => [r.url, { id: r.id, deleted: r.deleted }]))
}

// Row lock before the advisory lock: the order registry writers take them in.
export async function lockPackageIfUnchanged(
  qx: QueryExecutor,
  scanned: ManifestRepoBackfillRow,
): Promise<boolean> {
  const current = await qx.selectOneOrNone(
    `SELECT 1
       FROM packages
      WHERE id = $(id)::bigint
        AND deleted_at IS NULL
        AND namespace IS NOT DISTINCT FROM $(namespace)
        AND declared_repository_url IS NOT DISTINCT FROM $(declaredRepositoryUrl)
        AND homepage IS NOT DISTINCT FROM $(homepage)
        AND repository_url IS NOT DISTINCT FROM $(repositoryUrl)
      FOR UPDATE`,
    scanned,
  )
  if (!current) return false
  await lockPackage(qx, scanned.id)
  const link = await qx.selectOneOrNone(
    `SELECT 1 FROM package_repos WHERE package_id = $(id)::bigint AND deleted_at IS NULL LIMIT 1`,
    scanned,
  )
  return !link
}

// Bumps last_synced_at, the ossPackages ENGINE_VER, so Tinybird replaces the replicated row.
export async function fillPackageRepositoryUrl(
  qx: QueryExecutor,
  packageId: string,
  repositoryUrl: string,
): Promise<string[]> {
  const rowCount = await qx.result(
    `UPDATE packages
        SET repository_url = $(repositoryUrl),
            last_synced_at = GREATEST(NOW(), last_synced_at + interval '1 millisecond')
      WHERE id = $(packageId)::bigint
        AND repository_url IS NULL`,
    { packageId, repositoryUrl },
  )
  return rowCount > 0 ? ['packages.repository_url'] : []
}
