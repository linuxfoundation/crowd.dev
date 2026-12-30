import type { QueryExecutor } from '@crowd/database'

import { readSyncStepMode } from './syncStepMode'

export function readHierarchyCollectionsEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return readSyncStepMode(env.PCC_HIERARCHY_COLLECTIONS_SYNC) === 'on'
}

export interface GroupCollectionsSettings {
  lfCollectionId: string
}

export interface GroupChange {
  segmentId: string
  fromGroupId: string | null
  toGroupId: string
}

export interface GroupCollectionsChange {
  left: number
  joined: number
}

const INSIGHTS_PROJECTS_OF_SEGMENT = `
  SELECT ip.id
  FROM "insightsProjects" ip
  JOIN segments s ON s.id = ip."segmentId"
  WHERE ip."deletedAt" IS NULL
    AND (s.id = $(segmentId) OR s."parentId" = $(segmentId))
`

const CURATED_COLLECTION_OF_GROUP = `
  FROM collections c
  JOIN segments g ON g.slug = c.slug AND g.type = 'projectGroup'
  WHERE c."deletedAt" IS NULL
    AND c."ssoUserId" IS NULL
`

// The collection of a group is the curated one with the slug of the group: the backend creates them together.
// The Linux Foundation collection holds every LF project, so a project never leaves it here.
export async function followGroupCollections(
  tx: QueryExecutor,
  change: GroupChange,
  { lfCollectionId }: GroupCollectionsSettings,
): Promise<GroupCollectionsChange> {
  const params = { ...change, lfCollectionId }

  const left = await tx.result(
    `
    UPDATE "collectionsInsightsProjects" link
    SET "deletedAt" = NOW(),
        "updatedAt" = NOW()
    WHERE link."deletedAt" IS NULL
      AND link."insightsProjectId" IN (${INSIGHTS_PROJECTS_OF_SEGMENT})
      AND link."collectionId" IN (
        SELECT c.id
        ${CURATED_COLLECTION_OF_GROUP}
          AND g.id = $(fromGroupId)
          AND c.id <> $(lfCollectionId)
      )
    `,
    params,
  )

  const joined = await tx.result(
    `
    INSERT INTO "collectionsInsightsProjects" ("collectionId", "insightsProjectId", starred)
    SELECT destination.id, moved.id, FALSE
    FROM (${INSIGHTS_PROJECTS_OF_SEGMENT}) moved
    CROSS JOIN (
      SELECT c.id
      ${CURATED_COLLECTION_OF_GROUP}
        AND g.id = $(toGroupId)
    ) destination
    WHERE destination.id <> $(lfCollectionId)
       OR EXISTS (
         SELECT 1
         FROM "insightsProjects" lf
         WHERE lf.id = moved.id
           AND lf."isLF"
       )
    ON CONFLICT ("collectionId", "insightsProjectId") WHERE "deletedAt" IS NULL DO NOTHING
    `,
    params,
  )

  return { left, joined }
}
