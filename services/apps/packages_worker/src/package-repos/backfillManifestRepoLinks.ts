import {
  ManifestRepoBackfillRow,
  fillPackageRepositoryUrl,
  findReposByUrl,
  getOrCreateRepoByUrl,
  listPackageMaintainerUsernames,
  listPackagesForManifestRepoBackfill,
  lockPackageIfUnchanged,
  upsertPackageRepo,
} from '@crowd/data-access-layer/src/packages'
import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'
import { getServiceChildLogger } from '@crowd/logging'

import { withDeadlockRetry, writeRepoLink } from '../maven/runMavenEnrichmentLoop'
import { matchOwnership } from '../utils/ownershipMatch'
import {
  ManifestBackfillEcosystem,
  RecomputedRepo,
  SignalFilter,
  StoredMaintainer,
  ownershipEvidenceFor,
  planManifestRepoLink,
} from './manifestRepoRecompute'

const log = getServiceChildLogger('manifest-repo-link-backfill')

export type BackfillCounts = Record<string, number>

export interface ManifestRepoBackfillOptions {
  ecosystem: ManifestBackfillEcosystem
  afterId: string
  batchSize: number
  pauseMs: number
  limit: number | null
  signal: SignalFilter
  dryRun: boolean
  isShuttingDown: () => boolean
}

function bump(counts: BackfillCounts, key: string, by = 1): void {
  counts[key] = (counts[key] ?? 0) + by
}

async function linkPackage(
  qx: QueryExecutor,
  ecosystem: ManifestBackfillEcosystem,
  row: ManifestRepoBackfillRow,
  repo: RecomputedRepo,
): Promise<boolean> {
  return withDeadlockRetry(() =>
    qx.tx(async (t: QueryExecutor) => {
      if (!(await lockPackageIfUnchanged(t, row))) return false
      if ((await findReposByUrl(t, [repo.url])).get(repo.url)?.deleted) return false
      const maintainers = (await maintainersByPackage(t, [row.id])).get(row.id) ?? []
      const evidence = ownershipEvidenceFor(ecosystem, row.namespace, maintainers)
      await fillPackageRepositoryUrl(t, row.id, repo.url)
      if (ecosystem === 'maven') {
        await writeRepoLink(t, Number(row.id), repo.url, undefined, repo.signal, evidence)
        return true
      }
      const { id: repoId } = await getOrCreateRepoByUrl(t, repo.url, repo.host)
      await upsertPackageRepo(t, row.id, repoId, {
        source: 'declared',
        signal: repo.signal,
        ownershipMatch: matchOwnership({ ...evidence, repoOwner: repo.owner }),
      })
      return true
    }),
  )
}

async function maintainersByPackage(
  qx: QueryExecutor,
  packageIds: string[],
): Promise<Map<string, StoredMaintainer[]>> {
  const byPackage = new Map<string, StoredMaintainer[]>()
  for (const m of await listPackageMaintainerUsernames(qx, packageIds)) {
    const list = byPackage.get(m.packageId) ?? []
    list.push({ username: m.username, role: m.role })
    byPackage.set(m.packageId, list)
  }
  return byPackage
}

export async function backfillManifestRepoLinks(
  qx: QueryExecutor,
  options: ManifestRepoBackfillOptions,
): Promise<{ counts: BackfillCounts; afterId: string }> {
  const { ecosystem, batchSize, pauseMs, limit, signal, dryRun, isShuttingDown } = options
  const counts: BackfillCounts = {}
  const linkVerb = dryRun ? 'would_link' : 'linked'
  let afterId = options.afterId
  let scanned = 0
  const newRepoUrls = new Set<string>()

  for (;;) {
    if (isShuttingDown()) {
      log.info({ ecosystem, afterId }, 'Shutdown requested, stopping after the current batch.')
      break
    }
    const pageSize = limit === null ? batchSize : Math.min(batchSize, limit - scanned)
    if (pageSize <= 0) break

    const rows = await listPackagesForManifestRepoBackfill(qx, {
      ecosystem,
      afterId,
      limit: pageSize,
    })
    if (rows.length === 0) break
    scanned += rows.length
    bump(counts, `${ecosystem}.scanned`, rows.length)

    const toLink: { row: ManifestRepoBackfillRow; repo: RecomputedRepo }[] = []
    for (const row of rows) {
      const plan = planManifestRepoLink(ecosystem, row, signal)
      if (plan.action === 'skip') bump(counts, `${ecosystem}.skip.${plan.reason}`)
      else toLink.push({ row, repo: plan.repo })
    }

    const repos = await findReposByUrl(qx, [...new Set(toLink.map((l) => l.repo.url))])
    const live = toLink.filter(({ repo }) => !repos.get(repo.url)?.deleted)
    bump(counts, `${ecosystem}.skip.deleted_repo`, toLink.length - live.length)
    for (const { repo } of live) {
      if (repos.has(repo.url) || newRepoUrls.has(repo.url)) continue
      newRepoUrls.add(repo.url)
      bump(counts, `${ecosystem}.new_repos`)
    }

    let wrote = false
    for (const { row, repo } of live) {
      if (!dryRun && !(await linkPackage(qx, ecosystem, row, repo))) {
        bump(counts, `${ecosystem}.skip.changed_meanwhile`)
        continue
      }
      wrote ||= !dryRun
      bump(counts, `${ecosystem}.${linkVerb}.${repo.signal}.${repo.host}`)
      if (row.ingestionSource === 'deps_dev') bump(counts, `${ecosystem}.${linkVerb}.deps_dev_rows`)
    }

    afterId = rows[rows.length - 1].id
    log.info({ ecosystem, afterId, dryRun, signal, ...counts }, 'Backfill progress')
    if (wrote && pauseMs > 0) await new Promise((resolve) => setTimeout(resolve, pauseMs))
  }

  return { counts, afterId }
}
