import { WRITE_DB_CONFIG, getDbConnection } from '@crowd/database'
import { getServiceChildLogger } from '@crowd/logging'
import { MetadataStore, SnowflakeExporter, buildS3FilenamePrefix } from '@crowd/snowflake'

import {
  GITHUB_ORGS_PLATFORM,
  GITHUB_ORGS_SOURCE_NAME,
  readGithubOrgSyncMode,
} from '../consumer/githubOrgs'

const log = getServiceChildLogger('githubOrgsExportActivity')

// ITX writes a new row when an org is connected again, so the latest live row per org and
// project is kept. The ORDER BY keeps the LIMIT/OFFSET batches of the exporter stable.
export function buildGithubOrgsSourceQuery(): string {
  return `
    WITH orgs AS (
      SELECT g.github_org, g.project_id, g.shared
      FROM FIVETRAN_INGEST.DYNAMODB.ITX_GITHUB_V_2 g
      WHERE NOT COALESCE(g._fivetran_deleted, FALSE)
      QUALIFY ROW_NUMBER() OVER (
        PARTITION BY LOWER(g.github_org), g.project_id
        ORDER BY g._fivetran_synced DESC
      ) = 1
    ),
    children AS (
      SELECT parent_id, COUNT(*) AS child_projects
      FROM ANALYTICS.SILVER_DIM.PROJECTS
      WHERE parent_id IS NOT NULL
      GROUP BY parent_id
    )
    SELECT
      o.github_org,
      o.project_id,
      o.shared,
      p.name AS project_name,
      p.slug AS project_slug,
      p.project_status,
      COALESCE(c.child_projects, 0) AS child_projects
    FROM orgs o
    LEFT JOIN ANALYTICS.SILVER_DIM.PROJECTS p ON p.project_id = o.project_id
    LEFT JOIN children c ON c.parent_id = o.project_id
    ORDER BY LOWER(o.github_org), o.project_id
  `
}

export async function executeGithubOrgsExport(): Promise<void> {
  const target = { platform: GITHUB_ORGS_PLATFORM, sourceName: GITHUB_ORGS_SOURCE_NAME }

  if (readGithubOrgSyncMode() === 'off') {
    log.info(target, 'PCC GitHub org sync is off: export skipped')
    return
  }

  log.info(target, 'Starting PCC GitHub orgs export')

  const exporter = new SnowflakeExporter()
  const db = await getDbConnection(WRITE_DB_CONFIG())

  try {
    const metadataStore = new MetadataStore(db)
    const s3FilenamePrefix = buildS3FilenamePrefix(GITHUB_ORGS_PLATFORM, GITHUB_ORGS_SOURCE_NAME)
    const exportStartedAt = new Date()

    const onBatchComplete = async (s3Path: string, totalRows: number, totalBytes: number) => {
      await metadataStore.insertExportJob(
        GITHUB_ORGS_PLATFORM,
        GITHUB_ORGS_SOURCE_NAME,
        s3Path,
        totalRows,
        totalBytes,
        exportStartedAt,
      )
    }

    await exporter.executeBatchedCopyInto(
      buildGithubOrgsSourceQuery(),
      s3FilenamePrefix,
      onBatchComplete,
    )

    log.info(target, 'PCC GitHub orgs export completed')
  } catch (err) {
    log.error({ ...target, err }, 'PCC GitHub orgs export failed')
    throw err
  } finally {
    await exporter
      .destroy()
      .catch((err) => log.warn({ err }, 'Failed to close Snowflake connection'))
  }
}
