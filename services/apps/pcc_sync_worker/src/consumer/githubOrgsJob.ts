import { getServiceChildLogger } from '@crowd/logging'
import type { MetadataStore, S3Service, SnowflakeExportJob } from '@crowd/snowflake'

import { parseGithubOrgRow, readGithubOrgSyncMode, summarizeGithubOrgs } from './githubOrgs'
import type { PccGithubOrg } from './githubOrgs'

const log = getServiceChildLogger('githubOrgsJob')

interface GithubOrgsJobDeps {
  s3Service: Pick<S3Service, 'streamParquetRows'>
  metadataStore: Pick<MetadataStore, 'markCompleted' | 'markFailed' | 'releaseClaim'>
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

async function releaseClaimBestEffort(
  jobId: number,
  metadataStore: GithubOrgsJobDeps['metadataStore'],
): Promise<void> {
  try {
    await metadataStore.releaseClaim(jobId)
  } catch (err) {
    log.error({ jobId, err }, 'Failed to release dry-run claim')
  }
}

export async function processGithubOrgsJob(
  job: SnowflakeExportJob,
  { s3Service, metadataStore, dryRun }: GithubOrgsJobDeps,
): Promise<void> {
  const startTime = Date.now()
  log.info({ jobId: job.id, s3Path: job.s3Path, dryRun }, 'Processing PCC GitHub orgs job')

  try {
    const { orgs, invalidRows } = await readGithubOrgsExport(job.s3Path, s3Service)
    log.info(
      { jobId: job.id, mode: readGithubOrgSyncMode(), invalidRows, ...summarizeGithubOrgs(orgs) },
      'PCC GitHub orgs export read',
    )

    if (dryRun) {
      await releaseClaimBestEffort(job.id, metadataStore)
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
      await releaseClaimBestEffort(job.id, metadataStore)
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
