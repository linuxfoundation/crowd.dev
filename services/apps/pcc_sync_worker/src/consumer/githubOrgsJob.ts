import type { QueryExecutor } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'
import type { MetadataStore, S3Service, SnowflakeExportJob } from '@crowd/snowflake'

import {
  checkGithubOrgs,
  countByOutcome,
  githubOrgsToLookUp,
  loadGithubOrgFacts,
} from './githubOrgChecks'
import {
  githubOrgsToList,
  planGithubOrgConnections,
  summarizeGithubOrgConnections,
} from './githubOrgConnectionPlan'
import { listGithubOrgRepos, lookUpGithubOrgs } from './githubOrgLookup'
import type { FetchGithubAccount, FetchGithubOrgRepos } from './githubOrgLookup'
import {
  GITHUB_ORGS_PLATFORM,
  parseGithubOrgRow,
  readGithubOrgSyncMode,
  readMaxGithubOrgsConnectedPerRun,
  summarizeGithubOrgs,
} from './githubOrgs'
import type { PccGithubOrg } from './githubOrgs'
import { releaseClaimBestEffort } from './jobClaim'
import { isSingleFileExport } from './syncErrors'

const log = getServiceChildLogger('githubOrgsJob')

interface GithubOrgsJobDeps {
  s3Service: Pick<S3Service, 'streamParquetRows'>
  metadataStore: Pick<MetadataStore, 'markCompleted' | 'markFailed' | 'releaseClaim'>
  qx: QueryExecutor
  fetchGithubAccount: FetchGithubAccount
  fetchGithubOrgRepos: FetchGithubOrgRepos
  dryRun: boolean
}

interface GithubOrgsExport {
  orgs: PccGithubOrg[]
  invalidRows: number
}

async function readGithubOrgsExport(
  s3Path: string,
  s3Service: GithubOrgsJobDeps['s3Service'],
): Promise<GithubOrgsExport> {
  const orgs: PccGithubOrg[] = []
  let invalidRows = 0
  for await (const raw of s3Service.streamParquetRows(s3Path)) {
    const org = parseGithubOrgRow(raw)
    if (org) {
      orgs.push(org)
    } else {
      invalidRows++
    }
  }
  return { orgs, invalidRows }
}

async function logGithubOrgChecks(
  job: SnowflakeExportJob,
  orgs: PccGithubOrg[],
  {
    qx,
    fetchGithubAccount,
    fetchGithubOrgRepos,
  }: Pick<GithubOrgsJobDeps, 'qx' | 'fetchGithubAccount' | 'fetchGithubOrgRepos'>,
): Promise<void> {
  const jobId = job.id
  const wholeExport =
    job.exportStartedAt !== null &&
    (await isSingleFileExport(qx, GITHUB_ORGS_PLATFORM, job.exportStartedAt))
  if (!wholeExport) {
    log.warn({ jobId }, 'Skipped the PCC GitHub org checks: export is not a single file')
    return
  }

  const facts = await loadGithubOrgFacts(qx, orgs)
  const githubLookups = await lookUpGithubOrgs(githubOrgsToLookUp(orgs, facts), fetchGithubAccount)
  const checks = checkGithubOrgs(orgs, facts, githubLookups)
  for (const check of checks) {
    log.info({ jobId, ...check }, 'PCC GitHub org checked')
  }
  log.info({ jobId, checked: checks.length, ...countByOutcome(checks) }, 'PCC GitHub orgs checked')

  const maxOrgsPerRun = readMaxGithubOrgsConnectedPerRun()
  const repoLists = await listGithubOrgRepos(githubOrgsToList(checks), fetchGithubOrgRepos)
  const connections = planGithubOrgConnections(checks, repoLists, maxOrgsPerRun)
  for (const { repoUrls, ...connection } of connections) {
    log.info({ jobId, ...connection, repos: repoUrls.length }, 'PCC GitHub org connection planned')
  }
  log.info(
    { jobId, maxOrgsPerRun, ...summarizeGithubOrgConnections(connections) },
    'PCC GitHub org connections planned',
  )
}

export async function processGithubOrgsJob(
  job: SnowflakeExportJob,
  {
    s3Service,
    metadataStore,
    qx,
    fetchGithubAccount,
    fetchGithubOrgRepos,
    dryRun,
  }: GithubOrgsJobDeps,
): Promise<void> {
  const startTime = Date.now()
  log.info({ jobId: job.id, s3Path: job.s3Path, dryRun }, 'Processing PCC GitHub orgs job')

  try {
    const mode = readGithubOrgSyncMode()
    const { orgs, invalidRows } = await readGithubOrgsExport(job.s3Path, s3Service)
    log.info(
      { jobId: job.id, mode, invalidRows, ...summarizeGithubOrgs(orgs) },
      'PCC GitHub orgs export read',
    )
    if (mode !== 'off') {
      await logGithubOrgChecks(job, orgs, { qx, fetchGithubAccount, fetchGithubOrgRepos })
    }

    if (dryRun) {
      await releaseClaimBestEffort(metadataStore, job.id)
      return
    }
    await metadataStore.markCompleted(job.id, {
      transformedCount: orgs.length,
      skippedCount: invalidRows,
      processingDurationMs: Date.now() - startTime,
    })
  } catch (err) {
    log.error({ jobId: job.id, err }, 'PCC GitHub orgs job failed')

    if (dryRun) {
      await releaseClaimBestEffort(metadataStore, job.id)
      return
    }
    try {
      await metadataStore.markFailed(job.id, err, {
        processingDurationMs: Date.now() - startTime,
      })
    } catch (updateErr) {
      log.error({ jobId: job.id, updateErr }, 'Failed to mark job as failed')
    }
  }
}
