/**
 * PCC project consumer: polls snowflakeExportJobs for platform='pcc' jobs,
 * streams each Parquet file, runs the matching cascade, and writes to DB.
 *
 * One DB transaction per job — all segment + insightsProject writes roll back
 * together on any failure. Sync error records are written on a separate
 * connection (via `this.db`, not `tx`) so they survive a tx rollback — otherwise
 * a single failing row would lose all diagnostic breadcrumbs for the batch.
 */
import { DEFAULT_TENANT_ID } from '@crowd/common'
import { DbConnOrTx, DbConnection, WRITE_DB_CONFIG, getDbConnection, pgpQx } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'
import { connectReposToSegment } from '@crowd/project-onboarding'
import { SlackChannel, SlackPersona, sendSlackNotificationAsync } from '@crowd/slack'
import { MetadataStore, S3Service, SnowflakeExportJob } from '@crowd/snowflake'

import { parsePccRow } from '../parser'
import type { CdpHierarchyTarget, ParsedPccProject, PccParentMetadata } from '../parser'
import {
  applyContributionVisibility,
  countContributionActivityTypes,
  loadFormationProjects,
  planContributionVisibility,
  readContributionVisibilityMode,
} from './contributionVisibility'
import {
  addToCreationSummary,
  creationSummaryCounts,
  emptyCreationSummary,
  loadCdpSegmentIndex,
  planCreation,
} from './creationPlan'
import type { CdpSegmentIndex, CreationPlan } from './creationPlan'
import type { ProjectToCreate } from './creationRun'
import { findExistingProjectCandidates, loadCdpSubprojectIndex } from './existingProjects'
import type { CdpSubprojectIndex, ExistingProjectCandidate } from './existingProjects'
import { findSegmentOfExport } from './exportedSegment'
import type { SegmentRow } from './exportedSegment'
import { fetchGithubAccount, fetchGithubOrgRepos } from './githubOrgLookup'
import { GITHUB_ORGS_PLATFORM } from './githubOrgs'
import { processGithubOrgsJob } from './githubOrgsJob'
import {
  applyHierarchyMoves,
  createMissingProject,
  moveProjectToGroup,
  moveSubprojectInGroup,
  moveSubprojectToOtherGroup,
  projectCreationsOfThisRun,
  projectMovesOfThisRun,
  projectRetirementsOfThisRun,
  renameParent,
  retireEmptiedProject,
  renamesOfThisRun,
  subprojectMovesInGroupOfThisRun,
  subprojectMovesToOtherGroupOfThisRun,
} from './hierarchyApply'
import { readHierarchyCollectionsEnabled } from './hierarchyCollections'
import type { GroupCollectionsSettings } from './hierarchyCollections'
import {
  buildCdpHierarchy,
  checkHierarchyPlacements,
  countByAction,
  loadHierarchySegments,
  loadProjectsInUse,
  readHierarchySyncMode,
} from './hierarchyPlacement'
import type { SyncedPccProject } from './hierarchyPlacement'
import {
  DEFAULT_MAX_MOVES_PER_RUN,
  countByKindAndStep,
  planHierarchyChanges,
  readHierarchyMaxMovesPerRun,
} from './hierarchyPlan'
import { buildHierarchyRunReport } from './hierarchyRunReport'
import {
  loadFormationProjectsShownAsLf,
  markAsNotLfOnInsights,
  readInsightsLfFlagMode,
  restoreLfFlagOfSegment,
} from './insightsLfFlag'
import { becomesVisibleOnStatusChange } from './insightsVisibility'
import { claimNextJob } from './jobClaim'
import {
  countFormationProjectsInLfCollection,
  readLfCollectionId,
  removeNotLfFormationProjectsFromLfCollection,
} from './lfCollection'
import {
  PROJECT_CREATION_BLOCKED,
  PROJECT_CREATION_FAILED,
  buildCreationFailureAlert,
  createMissingProjects,
  describeBlockedCreation,
  effectiveCreationMode,
  readCreationSettings,
  toProjectToCreate,
} from './missingProjectCreation'
import type { CreationSettings } from './missingProjectCreation'
import {
  adoptionsInRunOrder,
  applyNonLfAdoption,
  loadAdoptionFacts,
  planNonLfAdoptions,
  readNonLfAdoptionSettings,
  runAdoptions,
} from './nonLfAdoption'
import type {
  AdoptionPlan,
  NonLfAdoptionSettings,
  PccProjectWithNonLfCandidates,
} from './nonLfAdoption'
import {
  addParents,
  applyParentMetadata,
  loadInsightsProjectsOfSegments,
  loadParentSegments,
  planParentMetadata,
  readParentMetadataMode,
} from './parentMetadata'
import {
  loadStaleParentNameCopies,
  readParentNameCopiesMode,
  realignParentNameCopies,
} from './parentNameCopies'
import {
  PROJECT_NOT_IN_PCC,
  addPccProjectIdsOfRow,
  findProjectsMissingFromPcc,
} from './projectsMissingFromPcc'
import { createSegment, readBackendApiConfig } from './segmentCreationClient'
import type { BackendApiConfig } from './segmentCreationClient'
import { showInsightsProjectOfSegment } from './showInsightsProject'
import {
  isSingleFileExport,
  resolveSyncErrorsNotReportedByExport,
  resolveSyncErrorsOfProjects,
} from './syncErrors'
import { effectiveSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

const log = getServiceChildLogger('pccProjectConsumer')

const PLATFORM = 'pcc'
const CONSUMED_PLATFORMS = [PLATFORM, GITHUB_ORGS_PLATFORM]
const MAX_POLLING_INTERVAL_MS = 30 * 60 * 1000 // 30 minutes

// ─────────────────────────────────────────────────────────────────────────────
// Consumer loop
// ─────────────────────────────────────────────────────────────────────────────

export class PccProjectConsumer {
  private running = false
  private currentPollingIntervalMs: number
  private readonly shutdownAbort = new AbortController()
  // Jobs already processed in this dry-run lifetime. Dry-run releases the
  // claim so nothing is persisted, which means the same "oldest pending" job
  // would otherwise be re-claimed on every loop iteration → endless reprocessing.
  private readonly dryRunProcessedJobIds = new Set<number>()
  private syncErrorWriteFailed = false
  private readonly exportsWithUnrecordedSyncErrors = new Set<string>()

  constructor(
    private readonly metadataStore: MetadataStore,
    private readonly s3Service: S3Service,
    private readonly db: DbConnection,
    private readonly pollingIntervalMs: number,
    readonly dryRun: boolean = false,
    private readonly creation: CreationSettings = { mode: 'off', maxProjectsPerRun: 0 },
    private readonly backendApi: BackendApiConfig | null = null,
    private readonly parentMetadataMode: SyncStepMode = 'off',
    private readonly contributionVisibilityMode: SyncStepMode = 'off',
    private readonly insightsLfFlagMode: SyncStepMode = 'off',
    private readonly lfCollectionId: string | null = null,
    private readonly nonLfAdoption: NonLfAdoptionSettings = { mode: 'off', maxPerRun: 0 },
    private readonly parentNameCopiesMode: SyncStepMode = 'off',
    private readonly hierarchyMode: SyncStepMode = 'off',
    private readonly hierarchyMaxMovesPerRun: number = DEFAULT_MAX_MOVES_PER_RUN,
    private readonly hierarchyCollections: GroupCollectionsSettings | null = null,
  ) {
    this.currentPollingIntervalMs = pollingIntervalMs
  }

  async start(): Promise<void> {
    this.running = true
    log.info({ dryRun: this.dryRun }, 'PCC project consumer started')

    while (this.running) {
      try {
        const job = await claimNextJob(
          this.metadataStore,
          CONSUMED_PLATFORMS,
          this.dryRunProcessedJobIds,
        )

        if (job) {
          this.currentPollingIntervalMs = this.pollingIntervalMs
          await this.dispatchJob(job)
          if (this.dryRun) this.dryRunProcessedJobIds.add(job.id)
          await new Promise<void>((resolve) => setImmediate(resolve))
          continue
        }
      } catch (err) {
        log.error({ err }, 'Error in consumer loop')
        await this.sleep(this.pollingIntervalMs)
        continue
      }

      log.info({ currentPollingIntervalMs: this.currentPollingIntervalMs }, 'No pending PCC jobs')
      await this.sleep(this.currentPollingIntervalMs)
      this.currentPollingIntervalMs = Math.min(
        this.currentPollingIntervalMs * 2,
        MAX_POLLING_INTERVAL_MS,
      )
    }

    log.info('PCC project consumer stopped')
  }

  stop(): void {
    this.running = false
    // Interrupt any in-flight backoff sleep so shutdown isn't delayed by
    // the current polling interval (up to MAX_POLLING_INTERVAL_MS).
    this.shutdownAbort.abort()
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Job processing
  // ─────────────────────────────────────────────────────────────────────────

  private async dispatchJob(job: SnowflakeExportJob): Promise<void> {
    if (job.platform === GITHUB_ORGS_PLATFORM) {
      await processGithubOrgsJob(job, {
        s3Service: this.s3Service,
        metadataStore: this.metadataStore,
        qx: pgpQx(this.db),
        fetchGithubAccount,
        fetchGithubOrgRepos,
        connectRepos: connectReposToSegment,
        sendReport: ({ persona, title, text }) =>
          sendSlackNotificationAsync(SlackChannel.CDP_INTEGRATIONS_ALERTS, persona, title, text),
        now: () => new Date(),
        dryRun: this.dryRun,
      })
      return
    }
    await this.processJob(job)
  }

  private async processJob(job: SnowflakeExportJob): Promise<void> {
    log.info({ jobId: job.id, s3Path: job.s3Path, dryRun: this.dryRun }, 'Processing PCC job')

    const startTime = Date.now()
    this.syncErrorWriteFailed = false
    let totalCount = 0
    let upsertedCount = 0
    let skippedCount = 0
    let mismatchCount = 0
    let schemaMismatchCount = 0
    let schemaMismatchMatchedCount = 0 // SCHEMA_MISMATCH rows that still have a CDP segment match
    let missingProjectIdCount = 0
    let possibleExistingCount = 0
    const creationSummary = emptyCreationSummary()
    const projectsToCreate: ProjectToCreate[] = []
    const projectsWithNonLfCandidates: PccProjectWithNonLfCandidates[] = []
    const parentsByPccProjectId = new Map<string, PccParentMetadata>()
    const ancestorPccProjectIds = new Set<string>()
    const syncedPccProjectIds: string[] = []
    const syncedProjects: SyncedPccProject[] = []

    try {
      // Stream all rows and group by PROJECT_ID before processing.
      // The export emits one row per (leaf, hierarchy_level) pair, so each leaf
      // project produces N rows (one per ancestor level).
      // PROJECT_ID is trimmed at the group-key boundary (PCC source data occasionally
      // carries surrounding whitespace) so the same logical project never splits
      // into multiple groups.
      const groups = new Map<string, Record<string, unknown>[]>()
      const exportedPccProjectIds = new Set<string>()
      for await (const raw of this.s3Service.streamParquetRows(job.s3Path)) {
        addPccProjectIdsOfRow(exportedPccProjectIds, raw as Record<string, unknown>)
        const rawId = (raw as Record<string, unknown>).PROJECT_ID
        const projectId = rawId == null ? '' : String(rawId).trim()
        if (!projectId) {
          missingProjectIdCount++
          continue
        }
        if (!groups.has(projectId)) groups.set(projectId, [])
        const group = groups.get(projectId)
        if (group) group.push(raw)
      }

      // Record a single SCHEMA_MISMATCH row aggregating all rows dropped for
      // missing PROJECT_ID — unidentifiable rows dedup on (error_type, reason)
      // so repeated daily exports don't accumulate duplicates. Kept as a
      // separate counter (not folded into schemaMismatchCount) because the
      // two track different granularities: rows vs project groups.
      if (missingProjectIdCount > 0) {
        log.warn(
          { jobId: job.id, count: missingProjectIdCount },
          'Dropped Parquet rows with missing PROJECT_ID',
        )
        await this.recordSyncError(null, null, 'SCHEMA_MISMATCH', {
          reason: 'missing PROJECT_ID',
          count: missingProjectIdCount,
        })
      }

      const qx = pgpQx(this.db)
      const [cdpSubprojects, cdpSegments] = await Promise.all([
        loadCdpSubprojectIndex(qx),
        loadCdpSegmentIndex(qx),
      ])

      await this.db.tx(async (tx) => {
        for (const [, rows] of groups) {
          const parsed = parsePccRow(rows)

          totalCount++

          if (parsed.ok === false) {
            schemaMismatchCount++
            const errorDetails: Record<string, unknown> = { ...parsed.details }

            // If the row had identifiable fields, attempt a segment match so the error
            // record reflects whether a CDP segment exists for this project — useful for
            // triage even when the hierarchy could not be mapped.
            if (parsed.pccProjectId) {
              const matched = await findSegmentBySourceId(tx, parsed.pccProjectId)
              if (isAmbiguousMatch(matched)) {
                errorDetails.matchedVia =
                  'sourceId (ambiguous — multiple subprojects share this sourceId)'
                errorDetails.candidates = matched.candidates
              } else if (matched) {
                schemaMismatchMatchedCount++
                errorDetails.matchedSegmentId = matched.id
                errorDetails.matchedSegmentName = matched.name
                errorDetails.matchedVia = 'sourceId'
              }
            }

            log.warn(
              {
                pccProjectId: parsed.pccProjectId ?? null,
                pccSlug: parsed.pccSlug ?? null,
                ...errorDetails,
              },
              'Schema mismatch in PCC row',
            )
            await this.recordSyncError(
              parsed.pccProjectId ?? null,
              parsed.pccSlug ?? null,
              'SCHEMA_MISMATCH',
              errorDetails,
            )
            continue
          }

          const { project } = parsed
          addParents(parentsByPccProjectId, project.parents)
          for (const id of project.ancestorPccProjectIds) ancestorPccProjectIds.add(id)
          const result = await this.processRow(tx, project, cdpSubprojects, cdpSegments)

          switch (result.action) {
            case 'UPSERTED':
              upsertedCount++
              syncedPccProjectIds.push(project.pccProjectId)
              syncedProjects.push({
                pccProjectId: project.pccProjectId,
                segmentId: result.segmentId,
                placementTarget: project.placementTarget,
              })
              if (result.hierarchyMismatch) mismatchCount++
              break
            case 'SKIPPED':
              skippedCount++
              if (result.possibleExisting) possibleExistingCount++
              if (result.existingCandidates) {
                projectsWithNonLfCandidates.push({
                  pccProjectId: project.pccProjectId,
                  pccSlug: project.pccSlug,
                  name: project.name,
                  status: project.status,
                  creationTarget: project.creationTarget,
                  candidates: result.existingCandidates,
                })
              }
              if (result.creationPlan) {
                addToCreationSummary(creationSummary, result.creationPlan)
                const toCreate = toProjectToCreate(project, result.creationPlan, cdpSegments)
                if (toCreate) projectsToCreate.push(toCreate)
                const blockedCreation = describeBlockedCreation(project, result.creationPlan)
                if (blockedCreation) {
                  await this.recordSyncError(
                    project.pccProjectId,
                    project.pccSlug,
                    PROJECT_CREATION_BLOCKED,
                    blockedCreation,
                  )
                }
                if (this.dryRun) {
                  log.info(
                    {
                      pccProjectId: project.pccProjectId,
                      pccSlug: project.pccSlug,
                      name: project.name,
                      status: project.status,
                      creationTarget: project.creationTarget,
                      creationPlan: result.creationPlan,
                    },
                    'PCC project missing in CDP',
                  )
                }
              }
              break
          }
        }
      })

      const missingFromPccCount = await this.reportProjectsMissingFromPcc(
        job,
        cdpSegments,
        exportedPccProjectIds,
      )

      const durationMs = Date.now() - startTime
      log.info(
        {
          jobId: job.id,
          dryRun: this.dryRun,
          durationMs,
          total: totalCount,
          upserted: upsertedCount,
          skipped: skippedCount,
          possibleExistingProject: possibleExistingCount,
          hierarchyMismatch: mismatchCount,
          schemaMismatch: schemaMismatchCount,
          schemaMismatchWithCdpMatch: schemaMismatchMatchedCount,
          schemaMismatchNoCdpMatch: schemaMismatchCount - schemaMismatchMatchedCount,
          missingProjectId: missingProjectIdCount,
          missingFromPcc: missingFromPccCount,
          creation: creationSummaryCounts(creationSummary),
        },
        'PCC job completed',
      )

      if (this.dryRun) {
        // Dry-run must leave no trace: the job was claimed (processingStartedAt
        // set by claimOldestPendingJob), so release it so a real run can pick
        // it up later. Otherwise dry-run jobs are permanently stuck.
        await this.releaseClaimBestEffort(job.id)
        await this.syncParentMetadata(job, parentsByPccProjectId)
        await this.realignParentNameCopies(job)
        await this.checkHierarchyPlacements(
          job,
          syncedProjects,
          schemaMismatchCount + missingProjectIdCount === 0 ? ancestorPccProjectIds : null,
        )
        await this.syncContributionVisibility(job)
        await this.createMissingProjects(job, projectsToCreate)
        await this.syncInsightsLfFlag(job)
        await this.adoptNonLfProjects(job, projectsWithNonLfCandidates)
      } else {
        await this.metadataStore.markCompleted(job.id, {
          transformedCount: upsertedCount,
          // schemaMismatchCount counts project groups; missingProjectIdCount
          // counts raw rows dropped before grouping — both are "not synced"
          // and belong in skippedCount.
          skippedCount: skippedCount + schemaMismatchCount + missingProjectIdCount,
          processingDurationMs: durationMs,
        })
        const createdPccProjectIds = await this.createMissingProjects(job, projectsToCreate)
        await this.syncParentMetadata(job, parentsByPccProjectId)
        await this.realignParentNameCopies(job)
        await this.checkHierarchyPlacements(
          job,
          syncedProjects,
          schemaMismatchCount + missingProjectIdCount === 0 ? ancestorPccProjectIds : null,
        )
        await this.syncContributionVisibility(job)
        await this.syncInsightsLfFlag(job)
        await this.adoptNonLfProjects(job, projectsWithNonLfCandidates)
        await this.resolveCreationFailuresOfProjectsInCdp(job, [
          ...syncedPccProjectIds,
          ...createdPccProjectIds,
        ])
        await this.resolveSyncErrorsNotReportedBy(job, [
          PROJECT_CREATION_FAILED,
          ...(missingFromPccCount === null ? [PROJECT_NOT_IN_PCC] : []),
        ])
      }
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC job failed')

      if (this.dryRun) {
        // Same rationale as the success path — release the claim so the job
        // can be retried on a real run.
        await this.releaseClaimBestEffort(job.id)
      } else {
        try {
          await this.metadataStore.markFailed(job.id, err, {
            transformedCount: upsertedCount,
            skippedCount: skippedCount + schemaMismatchCount + missingProjectIdCount,
            processingDurationMs: Date.now() - startTime,
          })
        } catch (updateErr) {
          log.error({ jobId: job.id, updateErr }, 'Failed to mark job as failed')
        }
      }
    }
  }

  // Runs after the creation, which can add the parent an adoption needs, and never throws.
  private async adoptNonLfProjects(
    job: SnowflakeExportJob,
    projects: PccProjectWithNonLfCandidates[],
  ): Promise<void> {
    const mode = effectiveSyncStepMode(this.nonLfAdoption.mode, this.dryRun)
    if (mode === 'off') return

    try {
      const qx = pgpQx(this.db)
      let plans: AdoptionPlan[] = []
      if (projects.length > 0) {
        const [cdpSegments, facts] = await Promise.all([
          loadCdpSegmentIndex(qx),
          loadAdoptionFacts(qx, projects),
        ])
        plans = planNonLfAdoptions(projects, cdpSegments, facts)
      }

      const skippedByReason: Record<string, number> = {}
      let toAdopt = 0
      for (const plan of plans) {
        if (plan.action === 'ADOPT') {
          toAdopt++
          if (mode === 'dry-run') {
            log.info(plan, '[dry-run] Would turn a non-LF project into the LF project PCC has')
          }
        } else {
          skippedByReason[plan.reason] = (skippedByReason[plan.reason] ?? 0) + 1
          log.info(plan, 'Left a non-LF project as it is')
        }
      }

      const { maxPerRun } = this.nonLfAdoption
      const adoptions = mode === 'on' ? adoptionsInRunOrder(plans) : []
      if (adoptions.length > 0 && !this.lfCollectionId) {
        log.warn(
          { jobId: job.id },
          'No Linux Foundation collection is set: adopted projects are not added to it',
        )
      }

      const { adopted, failed } = await runAdoptions(adoptions, maxPerRun, async (adoption) => {
        await applyNonLfAdoption(qx, adoption, this.lfCollectionId)
        log.info(adoption, 'Turned a non-LF project into the LF project PCC has')
      })
      for (const { adoption, err } of failed) {
        log.error(
          { ...adoption, err },
          'Failed to turn a non-LF project into the LF project PCC has',
        )
      }

      log.info(
        {
          jobId: job.id,
          mode,
          maxPerRun,
          candidates: plans.length,
          toAdopt,
          adopted: adopted.length,
          failed: failed.length,
          leftForNextRuns: mode === 'on' ? toAdopt - adopted.length - failed.length : 0,
          skippedByReason,
        },
        'PCC non-LF adoption completed',
      )
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC non-LF adoption failed')
    }
  }

  // Runs after the creation, so a project created in formation is not LF from its first night.
  private async syncInsightsLfFlag(job: SnowflakeExportJob): Promise<void> {
    const mode = effectiveSyncStepMode(this.insightsLfFlagMode, this.dryRun)
    if (mode === 'off') return

    try {
      const qx = pgpQx(this.db)
      const listed = await loadFormationProjectsShownAsLf(qx)
      const markedIds =
        mode === 'on'
          ? new Set(
              await markAsNotLfOnInsights(
                qx,
                listed.map((project) => project.insightsProjectId),
              ),
            )
          : null
      const projects = markedIds
        ? listed.filter((project) => markedIds.has(project.insightsProjectId))
        : listed

      for (const project of projects) {
        log.info(
          project,
          mode === 'on'
            ? 'Marked a formation or prospect project as not LF on Insights'
            : '[dry-run] Would mark a formation or prospect project as not LF on Insights',
        )
      }

      const inLfCollection = this.lfCollectionId
        ? await countFormationProjectsInLfCollection(qx, this.lfCollectionId)
        : null
      const removedFromLfCollection =
        this.lfCollectionId && mode === 'on'
          ? await removeNotLfFormationProjectsFromLfCollection(qx, this.lfCollectionId)
          : []

      for (const insightsProjectId of removedFromLfCollection) {
        log.info(
          { insightsProjectId, lfCollectionId: this.lfCollectionId },
          'Removed a formation or prospect project from the Linux Foundation collection',
        )
      }

      log.info(
        {
          jobId: job.id,
          mode,
          toMarkAsNotLf: listed.length,
          marked: markedIds?.size ?? 0,
          inLfCollection,
          removedFromLfCollection: removedFromLfCollection.length,
        },
        'PCC Insights LF flag sync completed',
      )
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC Insights LF flag sync failed')
    }
  }

  // Runs after the parent metadata, which can move a parent into formation, and never throws.
  private async syncContributionVisibility(job: SnowflakeExportJob): Promise<void> {
    const mode = effectiveSyncStepMode(this.contributionVisibilityMode, this.dryRun)
    if (mode === 'off') return

    try {
      const qx = pgpQx(this.db)
      if ((await countContributionActivityTypes(qx)) === 0) {
        log.warn(
          { jobId: job.id },
          'No activity type is flagged as code contribution or collaboration: visibility left as it is',
        )
        return
      }
      const projects = await loadFormationProjects(qx)
      const changes = planContributionVisibility(projects)

      if (mode === 'on') {
        await applyContributionVisibility(qx, changes)
      }
      for (const change of changes) {
        log.info(
          change,
          mode === 'on'
            ? 'Changed the visibility of a formation or prospect project'
            : '[dry-run] Would change the visibility of a formation or prospect project',
        )
      }

      log.info(
        {
          jobId: job.id,
          mode,
          projects: projects.length,
          toShow: changes.filter((change) => change.action === 'show').length,
          toHide: changes.filter((change) => change.action === 'hide').length,
        },
        'PCC contribution visibility sync completed',
      )
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC contribution visibility sync failed')
    }
  }

  // Runs after the job is closed and never throws: a failed update must not fail the sync.
  private async syncParentMetadata(
    job: SnowflakeExportJob,
    parentsByPccProjectId: Map<string, PccParentMetadata>,
  ): Promise<void> {
    const mode = effectiveSyncStepMode(this.parentMetadataMode, this.dryRun)
    if (mode === 'off') return

    try {
      const qx = pgpQx(this.db)
      const segments = await loadParentSegments(qx, [...parentsByPccProjectId.keys()])
      const insightsProjects = await loadInsightsProjectsOfSegments(
        qx,
        segments.map((segment) => segment.id),
      )
      const plan = planParentMetadata(parentsByPccProjectId, segments, insightsProjects)

      if (mode === 'dry-run') {
        for (const update of plan.segments) {
          log.info(update, '[dry-run] Would update PCC parent segment')
        }
        for (const update of plan.insightsProjects) {
          log.info(update, '[dry-run] Would update Insights project of PCC parent')
        }
      } else {
        await applyParentMetadata(qx, plan, this.lfCollectionId)
      }

      log.info(
        {
          jobId: job.id,
          mode,
          parentsInPcc: parentsByPccProjectId.size,
          segmentsOfParents: segments.length,
          segmentsChanged: plan.segments.length,
          insightsProjectsChanged: plan.insightsProjects.length,
        },
        'PCC parent metadata sync completed',
      )
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC parent metadata sync failed')
    }
  }

  // Runs after the job is closed and never throws: a failed check must not fail the sync.
  private async checkHierarchyPlacements(
    job: SnowflakeExportJob,
    syncedProjects: SyncedPccProject[],
    parentsOfEveryPccRow: ReadonlySet<string> | null,
  ): Promise<void> {
    const mode = effectiveSyncStepMode(this.hierarchyMode, this.dryRun)
    if (mode === 'off') return

    try {
      const qx = pgpQx(this.db)
      const hierarchy = buildCdpHierarchy(await loadHierarchySegments(qx))
      const placements = checkHierarchyPlacements(hierarchy, syncedProjects)

      for (const placement of placements) {
        if (placement.action !== 'in-place') {
          log.info(placement, 'PCC project is not placed as in PCC')
        }
      }

      log.info(
        { jobId: job.id, mode, projects: placements.length, ...countByAction(placements) },
        'PCC hierarchy check completed',
      )

      const plan = planHierarchyChanges(
        hierarchy,
        placements,
        this.hierarchyMaxMovesPerRun,
        parentsOfEveryPccRow && {
          parentsOfEveryPccRow,
          projectsInUse: await loadProjectsInUse(qx),
        },
      )
      for (const change of plan.changes) {
        log.info({ jobId: job.id, mode, ...change }, 'PCC hierarchy change planned')
      }
      log.info(
        {
          jobId: job.id,
          mode,
          maxMovesPerRun: this.hierarchyMaxMovesPerRun,
          changes: plan.changes.length,
          ...countByKindAndStep(plan.changes),
          notPlanned: plan.notPlanned,
        },
        'PCC hierarchy plan completed',
      )

      if (mode !== 'on') return
      if (!(await isSingleFileExport(qx, PLATFORM, job.exportStartedAt))) {
        log.warn({ jobId: job.id }, 'PCC hierarchy changes not applied: export has several files')
        return
      }
      const renames = await applyHierarchyMoves(renamesOfThisRun(plan.changes), (rename) =>
        renameParent(qx, rename),
      )
      for (const rename of renames.moved) {
        log.info({ jobId: job.id, ...rename }, 'PCC parent renamed as in PCC')
      }
      for (const { move: rename, error } of renames.failed) {
        log.error({ jobId: job.id, error, ...rename }, 'PCC parent not renamed')
      }

      const creations = await applyHierarchyMoves(
        projectCreationsOfThisRun(plan.changes),
        (creation) => createMissingProject(qx, creation),
      )
      for (const creation of creations.moved) {
        log.info({ jobId: job.id, ...creation }, 'PCC project created for its sub-projects')
      }
      for (const { move: creation, error } of creations.failed) {
        log.error({ jobId: job.id, error, ...creation }, 'PCC project not created')
      }

      const subprojects = await applyHierarchyMoves(
        subprojectMovesInGroupOfThisRun(plan.changes),
        (move) => moveSubprojectInGroup(qx, move),
      )

      const projects = await applyHierarchyMoves(projectMovesOfThisRun(plan.changes), (move) =>
        moveProjectToGroup(qx, move, this.hierarchyCollections),
      )
      for (const move of projects.moved) {
        log.info({ jobId: job.id, ...move }, 'PCC project moved under its PCC group')
      }
      for (const { move, error } of projects.failed) {
        log.error({ jobId: job.id, error, ...move }, 'PCC project not moved')
      }

      const subprojectsToOtherGroup = await applyHierarchyMoves(
        subprojectMovesToOtherGroupOfThisRun(plan.changes),
        (move) => moveSubprojectToOtherGroup(qx, move, this.hierarchyCollections),
      )
      const subprojectsMoved = [...subprojects.moved, ...subprojectsToOtherGroup.moved]
      const subprojectsFailed = [...subprojects.failed, ...subprojectsToOtherGroup.failed]
      for (const move of subprojectsMoved) {
        log.info({ jobId: job.id, ...move }, 'PCC sub-project moved under its PCC project')
      }
      for (const { move, error } of subprojectsFailed) {
        log.error({ jobId: job.id, error, ...move }, 'PCC sub-project not moved')
      }

      const retirements = await applyHierarchyMoves(
        projectRetirementsOfThisRun(plan.changes),
        (retirement) => retireEmptiedProject(qx, retirement),
      )
      for (const retirement of retirements.moved) {
        log.info({ jobId: job.id, ...retirement }, 'PCC emptied project retired')
      }
      for (const { move: retirement, error } of retirements.failed) {
        log.error({ jobId: job.id, error, ...retirement }, 'PCC emptied project not retired')
      }

      log.info(
        {
          jobId: job.id,
          renamed: renames.moved.length,
          renamesFailed: renames.failed.length,
          projectsCreated: creations.moved.length,
          projectCreationsFailed: creations.failed.length,
          moved: subprojectsMoved.length,
          failed: subprojectsFailed.length,
          projectsMoved: projects.moved.length,
          projectsFailed: projects.failed.length,
          projectsRetired: retirements.moved.length,
          projectRetirementsFailed: retirements.failed.length,
        },
        'PCC hierarchy changes applied',
      )

      const report = buildHierarchyRunReport(
        {
          renames,
          creations,
          projectMoves: projects,
          subprojectMoves: { moved: subprojectsMoved, failed: subprojectsFailed },
          retirements,
        },
        plan,
      )
      if (report) {
        await sendSlackNotificationAsync(
          SlackChannel.CDP_INTEGRATIONS_ALERTS,
          report.persona,
          report.title,
          report.text,
        )
      }
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC hierarchy check failed')
    }
  }

  // Runs after the job is closed and never throws: a failed update must not fail the sync.
  private async realignParentNameCopies(job: SnowflakeExportJob): Promise<void> {
    const mode = effectiveSyncStepMode(this.parentNameCopiesMode, this.dryRun)
    if (mode === 'off') return

    try {
      const qx = pgpQx(this.db)
      const stale = await loadStaleParentNameCopies(qx)

      if (mode === 'dry-run') {
        for (const copy of stale) {
          log.info(copy, '[dry-run] Would realign parent names copied on PCC sub-project')
        }
      } else {
        await realignParentNameCopies(
          qx,
          stale.map((copy) => copy.segmentId),
        )
      }

      log.info(
        { jobId: job.id, mode, subprojects: stale.length },
        'PCC parent name copies realigned',
      )
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC parent name copies not realigned')
    }
  }

  // Runs after the job is closed and never throws: a failed creation must not fail the sync.
  private async createMissingProjects(
    job: SnowflakeExportJob,
    projects: ProjectToCreate[],
  ): Promise<string[]> {
    const { backendApi } = this
    const mode = effectiveCreationMode(this.creation.mode, this.dryRun, backendApi !== null)
    if (mode === 'off') return []

    try {
      const summary = await createMissingProjects(projects, {
        mode,
        maxProjects: this.creation.maxProjectsPerRun,
        createStep: async (step, status) => {
          if (!backendApi) return { outcome: 'failed', httpStatus: null, error: 'no backend' }
          return createSegment(backendApi, step, status)
        },
        recordFailure: ({ pccProjectId, pccSlug, details }) =>
          this.recordSyncError(pccProjectId, pccSlug, PROJECT_CREATION_FAILED, details),
      })
      const { failures, ...counts } = summary
      log.info({ jobId: job.id, ...counts }, 'PCC project creation completed')

      const alert = buildCreationFailureAlert(summary)
      if (alert) {
        log.warn({ jobId: job.id, failures: failures.length }, 'Sending PCC creation failure alert')
        await sendSlackNotificationAsync(
          SlackChannel.CDP_INTEGRATIONS_ALERTS,
          SlackPersona.ERROR_REPORTER,
          alert.title,
          alert.text,
        )
      }
      return summary.createdPccProjectIds
    } catch (err) {
      log.error({ jobId: job.id, err }, 'PCC project creation failed')
      return []
    }
  }

  private async resolveCreationFailuresOfProjectsInCdp(
    job: SnowflakeExportJob,
    pccProjectIds: string[],
  ): Promise<void> {
    if (pccProjectIds.length === 0) return
    try {
      const resolved = await resolveSyncErrorsOfProjects(
        pgpQx(this.db),
        PROJECT_CREATION_FAILED,
        pccProjectIds,
      )
      log.info({ jobId: job.id, resolved }, 'Resolved PCC creation failures of projects now in CDP')
    } catch (err) {
      log.error({ jobId: job.id, err }, 'Failed to resolve PCC creation failures')
    }
  }

  private async reportProjectsMissingFromPcc(
    job: SnowflakeExportJob,
    cdpSegments: CdpSegmentIndex,
    exportedPccProjectIds: Set<string>,
  ): Promise<number | null> {
    if (!job.exportStartedAt) return null
    try {
      const wholeExport = await isSingleFileExport(pgpQx(this.db), PLATFORM, job.exportStartedAt)
      if (!wholeExport) {
        log.warn(
          { jobId: job.id },
          'Skipped the PCC missing-project check: export has several files',
        )
        return null
      }
    } catch (err) {
      log.error({ jobId: job.id, err }, 'Failed to check the PCC export for missing projects')
      return null
    }

    const missing = findProjectsMissingFromPcc(cdpSegments, exportedPccProjectIds)
    for (const { pccProjectId, subprojects } of missing) {
      if (this.dryRun) log.info({ pccProjectId, subprojects }, 'CDP project missing in PCC')
      await this.recordSyncError(pccProjectId, null, PROJECT_NOT_IN_PCC, {
        reason: 'the PCC project is not in the export',
        subprojects,
      })
    }
    return missing.length
  }

  private async resolveSyncErrorsNotReportedBy(
    job: SnowflakeExportJob,
    errorTypesNotChecked: string[],
  ): Promise<void> {
    if (!job.exportStartedAt) return
    const exportKey = String(job.exportStartedAt)
    if (this.syncErrorWriteFailed) this.exportsWithUnrecordedSyncErrors.add(exportKey)
    if (this.exportsWithUnrecordedSyncErrors.has(exportKey)) {
      log.warn({ jobId: job.id }, 'Skipped resolving PCC sync errors: some were not recorded')
      return
    }
    try {
      const resolved = await resolveSyncErrorsNotReportedByExport(
        pgpQx(this.db),
        PLATFORM,
        job.exportStartedAt,
        errorTypesNotChecked,
      )
      log.info({ jobId: job.id, resolved }, 'Resolved PCC sync errors no longer reported')
    } catch (err) {
      log.error({ jobId: job.id, err }, 'Failed to resolve PCC sync errors no longer reported')
    }
  }

  private async releaseClaimBestEffort(jobId: number): Promise<void> {
    try {
      await this.metadataStore.releaseClaim(jobId)
    } catch (err) {
      log.error({ jobId, err }, 'Failed to release dry-run claim')
    }
  }

  // ─────────────────────────────────────────────────────────────────────────
  // Per-row matching cascade + writes
  // ─────────────────────────────────────────────────────────────────────────

  private async processRow(
    tx: DbConnOrTx,
    project: ParsedPccProject,
    cdpSubprojects: CdpSubprojectIndex,
    cdpSegments: CdpSegmentIndex,
  ): Promise<
    | { action: 'UPSERTED'; segmentId: string; hierarchyMismatch: boolean }
    | {
        action: 'SKIPPED'
        possibleExisting: boolean
        creationPlan?: CreationPlan
        existingCandidates?: ExistingProjectCandidate[]
      }
  > {
    // Step 1: segment_id from Snowflake ACTIVE_SEGMENTS JOIN
    const exportedSegmentIds = project.segmentIdsFromSnowflake
    let segment: SegmentRow | null = null
    if (exportedSegmentIds.length === 1) {
      const exported = await findSegmentOfExport(
        pgpQx(tx),
        exportedSegmentIds[0],
        project.pccProjectId,
      )
      segment = exported.segment
      if (exported.stale) {
        log.warn(
          {
            pccProjectId: project.pccProjectId,
            pccSlug: project.pccSlug,
            segmentId: exportedSegmentIds[0],
            cdpSourceId: exported.cdpSourceId,
          },
          'Snowflake segment no longer carries this PCC id in CDP — ignored',
        )
      }
    }

    // Step 2: sourceId fallback
    if (!segment) {
      const fallback = await findSegmentBySourceId(tx, project.pccProjectId)
      if (isAmbiguousMatch(fallback)) {
        log.warn(
          {
            pccProjectId: project.pccProjectId,
            pccSlug: project.pccSlug,
            candidates: fallback.candidates,
          },
          'Multiple subproject segments share this sourceId — cannot determine match, skipping',
        )
        await this.recordSyncError(
          project.pccProjectId,
          project.pccSlug,
          'AMBIGUOUS_SEGMENT_MATCH',
          {
            sourceId: project.pccProjectId,
            candidates: fallback.candidates,
          },
        )
        return { action: 'SKIPPED', possibleExisting: false }
      }
      segment = fallback
    }

    // Step 3: no match → SKIP (Phase 1: project doesn't exist in CDP yet)
    if (!segment) {
      const candidates = findExistingProjectCandidates(
        cdpSubprojects,
        project.pccSlug,
        project.name,
      )
      if (candidates.length === 0) {
        return {
          action: 'SKIPPED',
          possibleExisting: false,
          creationPlan: planCreation(project.creationTarget, cdpSegments),
        }
      }

      log.warn(
        { pccProjectId: project.pccProjectId, pccSlug: project.pccSlug, candidates },
        'PCC project has no CDP match by ID but its slug or name exists in CDP',
      )
      await this.recordSyncError(
        project.pccProjectId,
        project.pccSlug,
        'POSSIBLE_EXISTING_PROJECT',
        { name: project.name, candidates },
      )
      return { action: 'SKIPPED', possibleExisting: true, existingCandidates: candidates }
    }

    // Hierarchy mismatch detection: segment matched but parent/group differs.
    // Phase 1 does NOT re-parent segments — hierarchy fields (parent/grandparent id,
    // name, slug) are never written. We record the mismatch for manual review but
    // still sync the metadata fields (name, status, maturity, description, logo).
    const mismatchFields = detectHierarchyMismatch(segment, project.cdpTarget)
    const hasHierarchyMismatch = mismatchFields.length > 0

    if (hasHierarchyMismatch) {
      log.warn(
        {
          segmentId: segment.id,
          segmentName: segment.name,
          pccProjectId: project.pccProjectId,
          mismatchFields,
          cdpTarget: project.cdpTarget,
        },
        'Hierarchy mismatch — recorded for manual review, metadata still synced (Phase 1 scope)',
      )
      await this.recordSyncError(project.pccProjectId, project.pccSlug, 'HIERARCHY_MISMATCH', {
        segmentId: segment.id,
        segmentName: segment.name,
        pccProjectId: project.pccProjectId,
        mismatchFields,
        cdpTarget: project.cdpTarget,
        currentHierarchy: {
          group: segment.grandparentName ?? segment.parentName ?? segment.name,
          project: segment.parentName ?? segment.name,
          subproject: segment.name,
        },
      })
    }

    // Slug drift detection: log when PCC slug differs from the CDP segment slug.
    // We do NOT update the slug — it is a stable identifier referenced by FK from
    // securityInsightsEvaluations and related tables. The mismatch is recorded for
    // manual review but does not block the sync.
    if (project.pccSlug && segment.slug && project.pccSlug !== segment.slug) {
      log.warn(
        { segmentId: segment.id, pccSlug: project.pccSlug, cdpSlug: segment.slug },
        'Slug drift detected — PCC slug differs from CDP segment slug',
      )
      await this.recordSyncError(project.pccProjectId, project.pccSlug, 'SLUG_CHANGED', {
        segmentId: segment.id,
        pccSlug: project.pccSlug,
        cdpSlug: segment.slug,
      })
    }

    const showsOnInsights = becomesVisibleOnStatusChange(segment.status, project.status)

    if (!this.dryRun) {
      await upsertSegment(tx, project.pccProjectId, project)
      const nameConflict = await upsertInsightsProject(
        tx,
        segment.id,
        project.pccProjectId,
        project,
      )
      if (nameConflict) {
        log.warn(
          { segmentId: segment.id, name: project.name },
          'insightsProject name conflict — segment synced, insights project skipped',
        )
        await this.recordSyncError(
          project.pccProjectId,
          project.pccSlug,
          'INSIGHTS_NAME_CONFLICT',
          {
            segmentId: segment.id,
            name: project.name,
          },
        )
      }
      if (showsOnInsights) {
        const qx = pgpQx(tx)
        const shown = await showInsightsProjectOfSegment(qx, segment.id)
        const lfAgain = await restoreLfFlagOfSegment(qx, segment.id, this.lfCollectionId)
        log.info(
          { segmentId: segment.id, from: segment.status, to: project.status, shown, lfAgain },
          'PCC moved the project out of formation or prospect',
        )
      }
    } else {
      log.info(
        {
          segmentId: segment.id,
          pccProjectId: project.pccProjectId,
          name: project.name,
          status: project.status,
          maturity: project.maturity,
          hierarchyMismatch: hasHierarchyMismatch,
          showsOnInsights,
        },
        '[dry-run] Would upsert segment',
      )
    }

    return { action: 'UPSERTED', segmentId: segment.id, hierarchyMismatch: hasHierarchyMismatch }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      if (this.shutdownAbort.signal.aborted) {
        resolve()
        return
      }
      const timer = setTimeout(resolve, ms)
      this.shutdownAbort.signal.addEventListener(
        'abort',
        () => {
          clearTimeout(timer)
          resolve()
        },
        { once: true },
      )
    })
  }

  // Records a sync-error row on a separate connection (`this.db`, not the job's
  // tx) so the diagnostic survives a tx rollback. Wrapped in try/catch so a
  // write failure here never cascades into the enclosing tx.
  private async recordSyncError(
    externalProjectId: string | null,
    externalProjectSlug: string | null,
    errorType: string,
    details: Record<string, unknown>,
  ): Promise<void> {
    if (this.dryRun) return
    try {
      await insertSyncError(this.db, externalProjectId, externalProjectSlug, errorType, details)
    } catch (err) {
      this.syncErrorWriteFailed = true
      log.error(
        { err, externalProjectId, externalProjectSlug, errorType },
        'Failed to record sync error (best-effort)',
      )
    }
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// DB helpers
// ─────────────────────────────────────────────────────────────────────────────

interface AmbiguousSegmentMatch {
  ambiguous: true
  candidates: Array<Pick<SegmentRow, 'id' | 'name'>>
}

function isAmbiguousMatch(
  result: SegmentRow | null | AmbiguousSegmentMatch,
): result is AmbiguousSegmentMatch {
  return result !== null && (result as AmbiguousSegmentMatch).ambiguous === true
}

async function findSegmentBySourceId(
  db: DbConnOrTx,
  sourceId: string,
): Promise<SegmentRow | null | AmbiguousSegmentMatch> {
  const rows = await db.manyOrNone<SegmentRow>(
    `SELECT id, name, slug, status, "parentName", "grandparentName"
     FROM segments
     WHERE "sourceId" = $(sourceId) AND type = 'subproject' AND "tenantId" = $(tenantId)
     LIMIT 2`,
    { sourceId, tenantId: DEFAULT_TENANT_ID },
  )
  if (rows.length === 0) return null
  if (rows.length === 1) return rows[0]
  return { ambiguous: true, candidates: rows.map((r) => ({ id: r.id, name: r.name })) }
}

function detectHierarchyMismatch(segment: SegmentRow, cdpTarget: CdpHierarchyTarget): string[] {
  // Only check structural hierarchy (parent/grandparent placement), not the leaf name.
  // The leaf name is a metadata field we're here to sync — a difference there is an UPDATE,
  // not a mismatch. Mismatches indicate the project is in the wrong place in the hierarchy,
  // which requires manual review before auto-fixing (per Phase 1 spec).
  const mismatches: string[] = []
  if (segment.grandparentName && segment.grandparentName !== cdpTarget.group) {
    mismatches.push('group_name')
  }
  if (segment.parentName && segment.parentName !== cdpTarget.project) {
    mismatches.push('project_name')
  }
  return mismatches
}

async function upsertSegment(
  db: DbConnOrTx,
  sourceId: string,
  project: ParsedPccProject,
): Promise<void> {
  // Update all CDP segments whose sourceId equals this PCC PROJECT_ID.
  // Each PCC node has its own PROJECT_ID. In CDP, how many segment levels share this
  // sourceId depends on how many PCC levels the leaf has:
  //   1 (standalone) → group+project+subproject all share the same PROJECT_ID (same name for all)
  //   2 → project+subproject share the leaf's PROJECT_ID; group has a different one
  //   3 or more → only the subproject segment carries this PROJECT_ID
  // So this UPDATE always writes the correct name and never touches unrelated levels.
  await db.none(
    `UPDATE segments
     SET name        = $(name),
         status      = COALESCE($(status)::"segmentsStatus_type", status),
         maturity    = $(maturity),
         description = COALESCE($(description), description),
         "updatedAt" = NOW()
     WHERE "sourceId" = $(sourceId) AND "tenantId" = $(tenantId)`,
    {
      sourceId,
      name: project.name,
      status: project.status,
      maturity: project.maturity,
      description: project.description,
      tenantId: DEFAULT_TENANT_ID,
    },
  )
}

// Returns true if a name conflict prevented writing the insightsProject row.
// The INSERT is restricted to the matched subproject segment (identified by segmentId)
// to avoid duplicating insights projects for hierarchy-only segments.
async function upsertInsightsProject(
  db: DbConnOrTx,
  segmentId: string,
  sourceId: string,
  project: ParsedPccProject,
): Promise<boolean> {
  // Split UPDATE vs INSERT paths upfront — each needs a different name-collision guard.
  const exists = await db.oneOrNone<{ id: string }>(
    `SELECT id FROM "insightsProjects" WHERE "segmentId" = $(segmentId) AND "deletedAt" IS NULL`,
    { segmentId },
  )

  if (exists) {
    // UPDATE path. The partial unique index unique_insightsProjects_name is global, so any
    // other active row with the target name will collide. This includes same-sourceId duplicate
    // subproject segments (data anomaly — e.g. FIDOPower / OpenFIDO where two CDP subprojects
    // share one PCC project_id) as well as cross-family conflicts and NULL-segmentId rows.
    // We exclude by PK (never null) rather than by segmentId to stay NULL-safe.
    const conflicting = await db.oneOrNone<{ id: string }>(
      `SELECT ip.id
       FROM "insightsProjects" ip
       WHERE ip.name = $(name)
         AND ip."deletedAt" IS NULL
         AND ip.id <> $(id)`,
      { name: project.name, id: exists.id },
    )
    if (conflicting) return true

    // Slug is intentionally not updated — it is a stable identifier referenced by FK from
    // securityInsightsEvaluations and related tables.
    // description: COALESCE keeps existing when PCC sends null (CM-1131).
    // logoUrl: COALESCE("logoUrl", …) never overrides an existing logo; only fills missing ones (CM-1131).
    //
    // Wrapped in db.tx() so that when called inside an outer transaction (ITask), pg-promise
    // creates a SAVEPOINT. A 23505 failure rolls back only the savepoint, leaving the outer
    // transaction intact. Without this, a caught PG error still leaves the transaction in
    // an aborted state and all subsequent queries on the same tx would fail.
    try {
      await db.tx(async (t) => {
        await t.none(
          `UPDATE "insightsProjects"
           SET name        = $(name),
               description = COALESCE($(description), description),
               "logoUrl"   = COALESCE("logoUrl", $(logoUrl)),
               "updatedAt" = NOW()
           WHERE "segmentId" = $(segmentId)
             AND "deletedAt" IS NULL`,
          {
            segmentId,
            name: project.name,
            description: project.description,
            logoUrl: project.logoUrl,
          },
        )
      })
    } catch (err) {
      if (isDuplicateKeyError(err)) return true
      throw err
    }
    return false
  }

  // INSERT path. Two guards before writing:
  //
  // 1. Same-family skip: a group/project-level segment sharing this sourceId already holds the
  //    canonical name (leaf with one or two PCC levels). The family is already represented — skip the
  //    INSERT without recording a conflict.
  const sameFamilyNameHolder = await db.oneOrNone(
    `SELECT 1
     FROM "insightsProjects" ip
     JOIN segments s ON s.id = ip."segmentId"
     WHERE ip.name = $(name)
       AND ip."deletedAt" IS NULL
       AND s."sourceId" = $(sourceId)
       AND s."tenantId" = $(tenantId)
     LIMIT 1`,
    { name: project.name, sourceId, tenantId: DEFAULT_TENANT_ID },
  )
  if (sameFamilyNameHolder) return false

  // 2. Any remaining active row with this name is a conflict — cross-family, different PCC
  //    project, or a NULL-segmentId orphan row. The unique index is global and includes those.
  //    No join needed here: sameFamilyNameHolder above already cleared the same-sourceId case,
  //    so anything found now is genuinely incompatible.
  const conflicting = await db.oneOrNone<{ id: string }>(
    `SELECT id FROM "insightsProjects" WHERE name = $(name) AND "deletedAt" IS NULL LIMIT 1`,
    { name: project.name },
  )
  if (conflicting) return true

  // Same savepoint rationale as the UPDATE path above.
  try {
    await db.tx(async (t) => {
      await t.none(
        `INSERT INTO "insightsProjects" (name, slug, description, "logoUrl", "segmentId", "isLF")
         VALUES ($(name), generate_slug('insightsProjects', $(name)), $(description), $(logoUrl), $(segmentId), TRUE)`,
        {
          name: project.name,
          description: project.description,
          logoUrl: project.logoUrl,
          segmentId,
        },
      )
    })
  } catch (err) {
    if (isDuplicateKeyError(err)) {
      // unique_project_segmentId: another worker already inserted a row for this segment
      // concurrently — treat as "already represented", no conflict to record.
      const constraintName = (err as { constraint?: string }).constraint
      if (constraintName === 'unique_project_segmentId') return false
      return true
    }
    throw err
  }
  return false
}

function isDuplicateKeyError(err: unknown): boolean {
  return err instanceof Error && 'code' in err && (err as { code: unknown }).code === '23505'
}

async function insertSyncError(
  db: DbConnOrTx,
  externalProjectId: string | null,
  externalProjectSlug: string | null,
  errorType: string,
  details: Record<string, unknown>,
): Promise<void> {
  const serialized = JSON.stringify(details)
  if (externalProjectId !== null) {
    // Known project: deduplicate on (external_project_id, error_type).
    await db.none(
      `INSERT INTO pcc_projects_sync_errors
         (external_project_id, external_project_slug, error_type, details)
       VALUES ($(externalProjectId), $(externalProjectSlug), $(errorType), $(details)::jsonb)
       ON CONFLICT (external_project_id, error_type)
         WHERE NOT resolved AND external_project_id IS NOT NULL
       DO UPDATE SET details = EXCLUDED.details, external_project_slug = EXCLUDED.external_project_slug, run_at = NOW()`,
      { externalProjectId, externalProjectSlug, errorType, details: serialized },
    )
  } else {
    // Unidentifiable row (no PROJECT_ID): deduplicate on (error_type, details->>'reason')
    // so repeated daily exports don't accumulate duplicate rows for the same class of
    // malformed input. Each distinct failure reason gets one unresolved row.
    await db.none(
      `INSERT INTO pcc_projects_sync_errors
         (external_project_slug, error_type, details)
       VALUES ($(externalProjectSlug), $(errorType), $(details)::jsonb)
       ON CONFLICT (error_type, (details->>'reason'))
         WHERE NOT resolved AND external_project_id IS NULL
       DO UPDATE SET details = EXCLUDED.details, external_project_slug = EXCLUDED.external_project_slug, run_at = NOW()`,
      { externalProjectSlug, errorType, details: serialized },
    )
  }
}

// ─────────────────────────────────────────────────────────────────────────────
// Factory
// ─────────────────────────────────────────────────────────────────────────────

export async function createPccProjectConsumer(dryRun = false): Promise<PccProjectConsumer> {
  const db = await getDbConnection(WRITE_DB_CONFIG())
  const metadataStore = new MetadataStore(db)
  const s3Service = new S3Service()
  const pollingIntervalMs = 10_000 // 10 seconds

  const creation = readCreationSettings()
  const backendApi = creation.mode === 'on' ? readBackendApiConfig() : null
  if (creation.mode === 'on' && !backendApi) {
    log.error(
      'PCC project creation is on but the backend URL or token is missing: running it as a dry run',
    )
  }
  log.info({ creation }, 'PCC project creation settings')

  const parentMetadataMode = readParentMetadataMode()
  log.info({ parentMetadataMode }, 'PCC parent metadata sync settings')

  const contributionVisibilityMode = readContributionVisibilityMode()
  log.info({ contributionVisibilityMode }, 'PCC contribution visibility sync settings')

  const insightsLfFlagMode = readInsightsLfFlagMode()
  const lfCollectionId = readLfCollectionId()
  if (!lfCollectionId && process.env.PCC_LF_COLLECTION_ID?.trim()) {
    log.error(
      'PCC_LF_COLLECTION_ID is not a valid UUID: the Linux Foundation collection is left as it is',
    )
  }
  log.info({ insightsLfFlagMode, lfCollectionId }, 'PCC Insights LF flag sync settings')

  const nonLfAdoption = readNonLfAdoptionSettings()
  log.info({ nonLfAdoption }, 'PCC non-LF adoption settings')

  const parentNameCopiesMode = readParentNameCopiesMode()
  log.info({ parentNameCopiesMode }, 'PCC parent name copies sync settings')

  const hierarchyMode = readHierarchySyncMode()
  const hierarchyMaxMovesPerRun = readHierarchyMaxMovesPerRun()
  const collectionsFollowGroup = readHierarchyCollectionsEnabled()
  if (collectionsFollowGroup && !lfCollectionId) {
    log.error(
      'PCC_HIERARCHY_COLLECTIONS_SYNC needs PCC_LF_COLLECTION_ID: collections are left as they are',
    )
  }
  const hierarchyCollections = collectionsFollowGroup && lfCollectionId ? { lfCollectionId } : null
  log.info(
    { hierarchyMode, hierarchyMaxMovesPerRun, collectionsFollowGroup: !!hierarchyCollections },
    'PCC hierarchy sync settings',
  )

  return new PccProjectConsumer(
    metadataStore,
    s3Service,
    db,
    pollingIntervalMs,
    dryRun,
    creation,
    backendApi,
    parentMetadataMode,
    contributionVisibilityMode,
    insightsLfFlagMode,
    lfCollectionId,
    nonLfAdoption,
    parentNameCopiesMode,
    hierarchyMode,
    hierarchyMaxMovesPerRun,
    hierarchyCollections,
  )
}
