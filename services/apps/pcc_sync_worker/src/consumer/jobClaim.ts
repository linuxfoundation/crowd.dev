import { getServiceChildLogger } from '@crowd/logging'
import { buildPlatformFilter } from '@crowd/snowflake'
import type { MetadataStore, SnowflakeExportJob } from '@crowd/snowflake'

const log = getServiceChildLogger('jobClaim')

export async function releaseClaimBestEffort(
  metadataStore: Pick<MetadataStore, 'releaseClaim'>,
  jobId: number,
): Promise<void> {
  try {
    await metadataStore.releaseClaim(jobId)
  } catch (err) {
    log.error({ jobId, err }, 'Failed to release dry-run claim')
  }
}

// A dry run releases its claim, so a job it already read stays the oldest pending one of its
// platform: claiming per platform keeps that job from hiding the other platform's jobs.
export async function claimNextJob(
  metadataStore: Pick<MetadataStore, 'claimOldestPendingJob' | 'releaseClaim'>,
  platforms: string[],
  jobIdsReadInDryRun: ReadonlySet<number>,
): Promise<SnowflakeExportJob | null> {
  for (const platform of platforms) {
    const job = await metadataStore.claimOldestPendingJob(buildPlatformFilter([platform]))
    if (!job) continue
    if (!jobIdsReadInDryRun.has(job.id)) return job
    await releaseClaimBestEffort(metadataStore, job.id)
  }
  return null
}
