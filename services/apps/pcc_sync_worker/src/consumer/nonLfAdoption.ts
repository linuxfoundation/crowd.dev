import type { QueryExecutor } from '@crowd/database'
import { SegmentStatus, SegmentType } from '@crowd/types'

import type { ParsedPccProject } from '../parser'
import { findLinkedSegments, typedKey } from './creationPlan'
import type { CdpSegment, CdpSegmentIndex } from './creationPlan'
import { nameKey, slugKey } from './existingProjects'
import type { ExistingProjectCandidate } from './existingProjects'
import { readSyncStepMode } from './syncStepMode'
import type { SyncStepMode } from './syncStepMode'

const DEFAULT_MAX_ADOPTIONS_PER_RUN = 5

export interface NonLfAdoptionSettings {
  mode: SyncStepMode
  maxPerRun: number
}

export function readNonLfAdoptionSettings(
  env: NodeJS.ProcessEnv = process.env,
): NonLfAdoptionSettings {
  const max = Number(env.PCC_NON_LF_ADOPTION_MAX_PER_RUN)
  return {
    mode: readSyncStepMode(env.PCC_NON_LF_ADOPTION),
    maxPerRun: Number.isInteger(max) && max > 0 ? max : DEFAULT_MAX_ADOPTIONS_PER_RUN,
  }
}

const STATUSES_ADOPTED_AS_LF = new Set<string>([SegmentStatus.ACTIVE, SegmentStatus.ARCHIVED])

export type PccProjectWithNonLfCandidates = Pick<
  ParsedPccProject,
  'pccProjectId' | 'pccSlug' | 'name' | 'status' | 'creationTarget'
> & { candidates: ExistingProjectCandidate[] }

export interface NonLfCandidateFacts {
  subprojectId: string
  parentId: string
  parentSlug: string
  parentIsLF: boolean
  parentSourceId: string | null
  parentChildren: number
  insightsProjectId: string | null
  insightsSlug: string | null
}

export interface AdoptionFacts {
  byCandidateId: Map<string, NonLfCandidateFacts>
  insightsProjectIdBySlug: Map<string, string>
}

export type AdoptionSkipReason =
  | 'NOT_ACTIVE_IN_PCC'
  | 'INCOMPLETE_PCC_DATA'
  | 'SEVERAL_CANDIDATES'
  | 'CANDIDATE_IS_LF'
  | 'CANDIDATE_LINKED_TO_ANOTHER_ID'
  | 'CANDIDATE_NAME_DIFFERS'
  | 'CANDIDATE_NOT_FOUND'
  | 'CANDIDATE_OF_SEVERAL_PCC_PROJECTS'
  | 'NEEDS_A_NEW_GROUP'
  | 'PARENT_MISSING_IN_CDP'
  | 'PARENT_UNDER_ANOTHER_GROUP'
  | 'PARENT_AMBIGUOUS_IN_CDP'
  | 'PROJECT_HAS_OTHER_SUBPROJECTS'
  | 'PROJECT_IS_LF_OR_LINKED'
  | 'PCC_ID_LINKED_ELSEWHERE'
  | 'SLUG_OR_NAME_TAKEN'
  | 'INSIGHTS_SLUG_TAKEN'
  | 'NO_INSIGHTS_PROJECT'

interface SlugChange {
  id: string
  slugFrom: string
  slugTo: string
}

export interface Adoption {
  action: 'ADOPT'
  pccProjectId: string
  pccSlug: string
  pccName: string
  group: Pick<CdpSegment, 'id' | 'slug' | 'name'>
  project: Pick<CdpSegment, 'id' | 'slug' | 'name'> | null
  adoptedProject: SlugChange | null
  subproject: SlugChange
  subprojectParentId: string
  insightsProject: SlugChange
  insightsUrlChanges: boolean
}

export interface AdoptionSkip {
  action: 'SKIP'
  reason: AdoptionSkipReason
  pccProjectId: string
  pccSlug: string | null
  pccName: string
}

export type AdoptionPlan = Adoption | AdoptionSkip

function isTakenByAnother(
  index: CdpSegmentIndex,
  type: SegmentType,
  pccSlug: string,
  name: string,
  ownId: string,
): boolean {
  const sameSlugOrName = [
    ...(index.bySlug.get(typedKey(type, slugKey(pccSlug))) ?? []),
    ...(index.byName.get(typedKey(type, nameKey(name))) ?? []),
  ]
  return sameSlugOrName.some((segment) => segment.id !== ownId)
}

function describeSegment({ id, slug, name }: CdpSegment): Pick<CdpSegment, 'id' | 'slug' | 'name'> {
  return { id, slug, name }
}

export function planNonLfAdoption(
  project: PccProjectWithNonLfCandidates,
  index: CdpSegmentIndex,
  facts: AdoptionFacts,
): AdoptionPlan {
  const { pccProjectId, pccSlug, name } = project
  const skip = (reason: AdoptionSkipReason): AdoptionSkip => ({
    action: 'SKIP',
    reason,
    pccProjectId,
    pccSlug,
    pccName: name,
  })

  if (!project.status || !STATUSES_ADOPTED_AS_LF.has(project.status)) {
    return skip('NOT_ACTIVE_IN_PCC')
  }
  const target = project.creationTarget
  if (!target || !pccSlug) return skip('INCOMPLETE_PCC_DATA')

  if (project.candidates.length !== 1) return skip('SEVERAL_CANDIDATES')
  const [candidate] = project.candidates
  if (candidate.isLF) return skip('CANDIDATE_IS_LF')
  if (candidate.sourceId) return skip('CANDIDATE_LINKED_TO_ANOTHER_ID')
  if (!candidate.matchedOn.includes('name')) return skip('CANDIDATE_NAME_DIFFERS')
  const candidateFacts = facts.byCandidateId.get(candidate.id)
  if (!candidateFacts) return skip('CANDIDATE_NOT_FOUND')

  if (target.group.pccProjectId === pccProjectId) return skip('NEEDS_A_NEW_GROUP')
  const groups = findLinkedSegments(index, SegmentType.PROJECT_GROUP, target.group.pccProjectId)
  if (groups.length === 0) return skip('PARENT_MISSING_IN_CDP')
  if (groups.length > 1) return skip('PARENT_AMBIGUOUS_IN_CDP')
  const [group] = groups

  const linkedAtAnyLevel = index.byAnyLevelSourceId.get(pccProjectId) ?? []
  if (linkedAtAnyLevel.length > 0) return skip('PCC_ID_LINKED_ELSEWHERE')
  if (isTakenByAnother(index, SegmentType.SUB_PROJECT, pccSlug, name, candidate.id)) {
    return skip('SLUG_OR_NAME_TAKEN')
  }

  const { insightsProjectId, insightsSlug } = candidateFacts
  if (!insightsProjectId || !insightsSlug) return skip('NO_INSIGHTS_PROJECT')
  const insightsSlugOwner = facts.insightsProjectIdBySlug.get(pccSlug)
  if (insightsSlugOwner && insightsSlugOwner !== insightsProjectId) {
    return skip('INSIGHTS_SLUG_TAKEN')
  }

  const adoption = {
    action: 'ADOPT' as const,
    pccProjectId,
    pccSlug,
    pccName: name,
    group: describeSegment(group),
    subproject: { id: candidate.id, slugFrom: candidate.slug, slugTo: pccSlug },
    subprojectParentId: candidateFacts.parentId,
    insightsProject: { id: insightsProjectId, slugFrom: insightsSlug, slugTo: pccSlug },
    insightsUrlChanges: insightsSlug !== pccSlug,
  }

  if (target.project.pccProjectId !== pccProjectId) {
    const linkedProjects = findLinkedSegments(
      index,
      SegmentType.PROJECT,
      target.project.pccProjectId,
    )
    if (linkedProjects.length === 0) return skip('PARENT_MISSING_IN_CDP')
    const projects = linkedProjects.filter((segment) => segment.parentId === group.id)
    if (projects.length === 0) return skip('PARENT_UNDER_ANOTHER_GROUP')
    if (projects.length > 1) return skip('PARENT_AMBIGUOUS_IN_CDP')
    return { ...adoption, project: describeSegment(projects[0]), adoptedProject: null }
  }

  if (candidateFacts.parentIsLF || candidateFacts.parentSourceId) {
    return skip('PROJECT_IS_LF_OR_LINKED')
  }
  if (candidateFacts.parentChildren !== 1) return skip('PROJECT_HAS_OTHER_SUBPROJECTS')
  if (isTakenByAnother(index, SegmentType.PROJECT, pccSlug, name, candidateFacts.parentId)) {
    return skip('SLUG_OR_NAME_TAKEN')
  }

  return {
    ...adoption,
    project: null,
    adoptedProject: {
      id: candidateFacts.parentId,
      slugFrom: candidateFacts.parentSlug,
      slugTo: pccSlug,
    },
  }
}

export function planNonLfAdoptions(
  projects: PccProjectWithNonLfCandidates[],
  index: CdpSegmentIndex,
  facts: AdoptionFacts,
): AdoptionPlan[] {
  const claimsByCandidateId = new Map<string, number>()
  for (const candidate of projects.flatMap((project) => project.candidates)) {
    claimsByCandidateId.set(candidate.id, (claimsByCandidateId.get(candidate.id) ?? 0) + 1)
  }

  return projects.map((project) => {
    const plan = planNonLfAdoption(project, index, facts)
    if (plan.action === 'SKIP' || (claimsByCandidateId.get(plan.subproject.id) ?? 0) <= 1) {
      return plan
    }
    return {
      action: 'SKIP',
      reason: 'CANDIDATE_OF_SEVERAL_PCC_PROJECTS',
      pccProjectId: plan.pccProjectId,
      pccSlug: plan.pccSlug,
      pccName: plan.pccName,
    }
  })
}

export function adoptionsInRunOrder(plans: AdoptionPlan[]): Adoption[] {
  return plans
    .filter((plan): plan is Adoption => plan.action === 'ADOPT')
    .sort(
      (a, b) =>
        Number(a.insightsUrlChanges) - Number(b.insightsUrlChanges) ||
        a.pccSlug.localeCompare(b.pccSlug),
    )
}

export interface AdoptionRunResult {
  adopted: Adoption[]
  failed: { adoption: Adoption; err: unknown }[]
}

// The cap counts adoptions made: one that keeps failing must not hold back the next ones.
export async function runAdoptions(
  adoptions: Adoption[],
  maxPerRun: number,
  apply: (adoption: Adoption) => Promise<void>,
): Promise<AdoptionRunResult> {
  const result: AdoptionRunResult = { adopted: [], failed: [] }
  for (const adoption of adoptions) {
    if (result.adopted.length >= maxPerRun) break
    try {
      await apply(adoption)
      result.adopted.push(adoption)
    } catch (err) {
      result.failed.push({ adoption, err })
    }
  }
  return result
}

export async function loadAdoptionFacts(
  qx: QueryExecutor,
  projects: PccProjectWithNonLfCandidates[],
): Promise<AdoptionFacts> {
  const candidateIds = [...new Set(projects.flatMap((p) => p.candidates.map((c) => c.id)))]
  const pccSlugs = [...new Set(projects.flatMap((p) => (p.pccSlug ? [p.pccSlug] : [])))]
  if (candidateIds.length === 0) {
    return { byCandidateId: new Map(), insightsProjectIdBySlug: new Map() }
  }

  const candidates: NonLfCandidateFacts[] = await qx.select(
    `
    SELECT
      s.id AS "subprojectId",
      p.id AS "parentId",
      p.slug AS "parentSlug",
      p."isLF" AS "parentIsLF",
      p."sourceId" AS "parentSourceId",
      (SELECT COUNT(*) FROM segments c WHERE c."parentId" = p.id)::int AS "parentChildren",
      ip.id AS "insightsProjectId",
      ip.slug AS "insightsSlug"
    FROM segments s
    JOIN segments p ON p.id = s."parentId"
    LEFT JOIN "insightsProjects" ip ON ip."segmentId" = s.id AND ip."deletedAt" IS NULL
    WHERE s.id = ANY($(candidateIds)::uuid[])
      AND s.type = 'subproject'
    `,
    { candidateIds },
  )

  // Soft-deleted rows are included: the unique constraint on slug covers them too.
  const insightsProjects: { id: string; slug: string }[] =
    pccSlugs.length === 0
      ? []
      : await qx.select(
          `
          SELECT id, slug
          FROM "insightsProjects"
          WHERE slug = ANY($(pccSlugs)::text[])
          `,
          { pccSlugs },
        )

  return {
    byCandidateId: new Map(candidates.map((facts) => [facts.subprojectId, facts])),
    insightsProjectIdBySlug: new Map(insightsProjects.map(({ id, slug }) => [slug, id])),
  }
}

export class AdoptionNoLongerApplies extends Error {
  constructor(what: 'project' | 'subproject' | 'Insights project', adoption: Adoption) {
    super(`The non-LF ${what} of ${adoption.pccSlug} changed since the plan was made`)
    this.name = 'AdoptionNoLongerApplies'
  }
}

// One transaction: the segment trigger compares isLF with the parent at commit, and both move.
export async function applyNonLfAdoption(
  qx: QueryExecutor,
  adoption: Adoption,
  lfCollectionId: string | null,
): Promise<void> {
  const { group, pccProjectId, pccSlug, pccName } = adoption
  const project = adoption.adoptedProject
    ? { id: adoption.adoptedProject.id, slug: pccSlug, name: pccName }
    : adoption.project
  if (!project) throw new AdoptionNoLongerApplies('project', adoption)

  await qx.tx(async (tx) => {
    if (adoption.adoptedProject) {
      const moved = await tx.result(
        `
        UPDATE segments s
        SET "parentId" = g.id,
            "parentName" = g.name,
            "parentSlug" = g.slug,
            "isLF" = TRUE,
            slug = $(pccSlug),
            name = $(pccName),
            "sourceId" = $(pccProjectId),
            "updatedAt" = NOW()
        FROM segments g
        WHERE s.id = $(projectId)
          AND s.type = 'project'
          AND NOT s."isLF"
          AND s."sourceId" IS NULL
          AND s.slug = $(slugFrom)
          AND EXISTS (
            SELECT 1
            FROM segments own
            WHERE own.id = $(subprojectId)
              AND own."parentId" = s.id
          )
          AND NOT EXISTS (
            SELECT 1
            FROM segments other
            WHERE other."parentId" = s.id
              AND other.id <> $(subprojectId)
          )
          AND g.id = $(groupId)
          AND g.type = 'projectGroup'
          AND g."isLF"
        `,
        {
          projectId: adoption.adoptedProject.id,
          slugFrom: adoption.adoptedProject.slugFrom,
          subprojectId: adoption.subproject.id,
          groupId: group.id,
          pccSlug,
          pccName,
          pccProjectId,
        },
      )
      if (moved !== 1) throw new AdoptionNoLongerApplies('project', adoption)
    }

    const moved = await tx.result(
      `
      UPDATE segments s
      SET "parentId" = p.id,
          "parentName" = p.name,
          "parentSlug" = p.slug,
          "grandparentId" = g.id,
          "grandparentName" = g.name,
          "grandparentSlug" = g.slug,
          "isLF" = TRUE,
          slug = $(pccSlug),
          name = $(pccName),
          "sourceId" = $(pccProjectId),
          "updatedAt" = NOW()
      FROM segments p
      JOIN segments g ON g.id = p."parentId"
      WHERE s.id = $(subprojectId)
        AND s.type = 'subproject'
        AND NOT s."isLF"
        AND s."sourceId" IS NULL
        AND s.slug = $(slugFrom)
        AND s."parentId" = $(parentIdSeen)
        AND p.id = $(projectId)
        AND p.type = 'project'
        AND p."isLF"
        AND g.id = $(groupId)
      `,
      {
        subprojectId: adoption.subproject.id,
        slugFrom: adoption.subproject.slugFrom,
        parentIdSeen: adoption.subprojectParentId,
        projectId: project.id,
        groupId: group.id,
        pccSlug,
        pccName,
        pccProjectId,
      },
    )
    if (moved !== 1) throw new AdoptionNoLongerApplies('subproject', adoption)

    const renamed = await tx.result(
      `
      UPDATE "insightsProjects"
      SET slug = $(pccSlug),
          "isLF" = TRUE,
          "updatedAt" = NOW()
      WHERE id = $(insightsProjectId)
        AND "deletedAt" IS NULL
        AND "segmentId" = $(subprojectId)
        AND slug = $(slugFrom)
      `,
      {
        insightsProjectId: adoption.insightsProject.id,
        slugFrom: adoption.insightsProject.slugFrom,
        subprojectId: adoption.subproject.id,
        pccSlug,
      },
    )
    if (renamed !== 1) throw new AdoptionNoLongerApplies('Insights project', adoption)
    await tx.result(
      `
      INSERT INTO "collectionsInsightsProjects" ("collectionId", "insightsProjectId", starred)
      SELECT c.id, ip.id, FALSE
      FROM collections c, "insightsProjects" ip
      WHERE ip.id = $(insightsProjectId)
        AND ip."deletedAt" IS NULL
        AND c."deletedAt" IS NULL
        AND (
          c.id = $(lfCollectionId)::uuid
          OR (c.slug = $(groupSlug) AND c."ssoUserId" IS NULL)
        )
      ON CONFLICT ("collectionId", "insightsProjectId") WHERE "deletedAt" IS NULL DO NOTHING
      `,
      { insightsProjectId: adoption.insightsProject.id, groupSlug: group.slug, lfCollectionId },
    )
  })
}
