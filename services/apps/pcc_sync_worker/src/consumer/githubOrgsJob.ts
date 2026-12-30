import type { QueryExecutor } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'
import type { MetadataStore, S3Service, SnowflakeExportJob } from '@crowd/snowflake'

import {
  checkGithubOrgs,
  countByOutcome,
  githubOrgsToLookUp,
  loadGithubOrgFacts,
} from './githubOrgChecks'
import type { GithubOrgCheck, GithubOrgFacts } from './githubOrgChecks'
import { connectPlannedGithubOrgs } from './githubOrgConnect'
import type { ConnectRepos, GithubOrgConnectSummary } from './githubOrgConnect'
import {
  githubOrgsToList,
  planGithubOrgConnections,
  summarizeGithubOrgConnections,
} from './githubOrgConnectionPlan'
import { buildGithubOrgHeldReport, isGithubOrgHeldReportDay } from './githubOrgHeldReport'
import { listGithubOrgRepos, lookUpGithubOrgs } from './githubOrgLookup'
import type { FetchGithubAccount, FetchGithubOrgRepos } from './githubOrgLookup'
import {
  planNewReposOfConnectedGithubOrgs,
  recordGithubOrgIdsOfConnections,
} from './githubOrgNewRepos'
import { buildGithubOrgRunReport } from './githubOrgRunReport'
import type { GithubOrgRunReport } from './githubOrgRunReport'
import {
  GITHUB_ORGS_PLATFORM,
  parseGithubOrgRow,
  readGithubOrgConnectionLimits,
  readGithubOrgSyncMode,
  summarizeGithubOrgs,
} from './githubOrgs'
import type { GithubOrgConnectionLimits, PccGithubOrg } from './githubOrgs'
import { releaseClaimBestEffort } from './jobClaim'
import { isSingleFileExport } from './syncErrors'
import { effectiveSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

const log = getServiceChildLogger('githubOrgsJob')

interface GithubOrgsJobDeps {
  s3Service: Pick<S3Service, 'streamParquetRows'>
  metadataStore: Pick<MetadataStore, 'markCompleted' | 'markFailed' | 'releaseClaim'>
  qx: QueryExecutor
  fetchGithubAccount: FetchGithubAccount
  fetchGithubOrgRepos: FetchGithubOrgRepos
  connectRepos: ConnectRepos
  sendReport: (report: GithubOrgRunReport) => Promise<unknown>
  now: () => Date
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

async function syncNewReposOfConnectedOrgs(
  jobId: number,
  checks: GithubOrgCheck[],
  facts: GithubOrgFacts,
  limits: GithubOrgConnectionLimits,
  mode: SyncStepMode,
  {
    qx,
    fetchGithubAccount,
    fetchGithubOrgRepos,
    connectRepos,
  }: Pick<GithubOrgsJobDeps, 'qx' | 'fetchGithubAccount' | 'fetchGithubOrgRepos' | 'connectRepos'>,
): Promise<GithubOrgConnectSummary | null> {
  const newRepos = await planNewReposOfConnectedGithubOrgs(
    checks,
    facts.stops,
    limits.maxReposPerRun,
    { qx, fetchGithubAccount, fetchGithubOrgRepos },
  )
  for (const { repoUrls, ...org } of newRepos) {
    log.info({ jobId, ...org, repos: repoUrls.length }, 'PCC GitHub org new repositories planned')
  }
  const { ready: connectedBySync, ...newRepoSteps } = summarizeGithubOrgConnections(newRepos)
  log.info({ jobId, connectedBySync, ...newRepoSteps }, 'PCC GitHub orgs new repositories planned')

  if (mode !== 'on') return null
  try {
    await recordGithubOrgIdsOfConnections(qx, newRepos)
  } catch (err) {
    log.error({ jobId, err }, 'PCC GitHub org ids not recorded')
  }
  return connectPlannedGithubOrgs(jobId, newRepos, { qx, connectRepos })
}

async function syncGithubOrgs(
  job: SnowflakeExportJob,
  orgs: PccGithubOrg[],
  mode: SyncStepMode,
  {
    qx,
    fetchGithubAccount,
    fetchGithubOrgRepos,
    connectRepos,
    sendReport,
    now,
  }: Pick<
    GithubOrgsJobDeps,
    'qx' | 'fetchGithubAccount' | 'fetchGithubOrgRepos' | 'connectRepos' | 'sendReport' | 'now'
  >,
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

  const heldReport =
    mode === 'on' && isGithubOrgHeldReportDay(now()) && buildGithubOrgHeldReport(checks)
  if (heldReport) await sendReport(heldReport)

  const limits = readGithubOrgConnectionLimits()
  const repoLists = await listGithubOrgRepos(githubOrgsToList(checks), fetchGithubOrgRepos)
  const connections = planGithubOrgConnections(checks, repoLists, limits)
  for (const { repoUrls, ...connection } of connections) {
    log.info({ jobId, ...connection, repos: repoUrls.length }, 'PCC GitHub org connection planned')
  }
  log.info(
    { jobId, ...limits, ...summarizeGithubOrgConnections(connections) },
    'PCC GitHub org connections planned',
  )
  const connectedOrgs =
    mode === 'on' ? await connectPlannedGithubOrgs(jobId, connections, { qx, connectRepos }) : null

  let connectedNewRepos: GithubOrgConnectSummary | null = null
  try {
    connectedNewRepos = await syncNewReposOfConnectedOrgs(jobId, checks, facts, limits, mode, {
      qx,
      fetchGithubAccount,
      fetchGithubOrgRepos,
      connectRepos,
    })
  } finally {
    const report = connectedOrgs && buildGithubOrgRunReport(connectedOrgs, connectedNewRepos)
    if (report) await sendReport(report)
  }
}

export async function processGithubOrgsJob(
  job: SnowflakeExportJob,
  {
    s3Service,
    metadataStore,
    qx,
    fetchGithubAccount,
    fetchGithubOrgRepos,
    connectRepos,
    sendReport,
    now,
    dryRun,
  }: GithubOrgsJobDeps,
): Promise<void> {
  const startTime = Date.now()
  log.info({ jobId: job.id, s3Path: job.s3Path, dryRun }, 'Processing PCC GitHub orgs job')

  try {
    const mode = effectiveSyncStepMode(readGithubOrgSyncMode(), dryRun)
    const { orgs, invalidRows } = await readGithubOrgsExport(job.s3Path, s3Service)
    log.info(
      { jobId: job.id, mode, invalidRows, ...summarizeGithubOrgs(orgs) },
      'PCC GitHub orgs export read',
    )
    if (mode !== 'off') {
      await syncGithubOrgs(job, orgs, mode, {
        qx,
        fetchGithubAccount,
        fetchGithubOrgRepos,
        connectRepos,
        sendReport,
        now,
      })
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
