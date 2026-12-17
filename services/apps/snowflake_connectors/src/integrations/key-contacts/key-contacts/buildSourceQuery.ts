import { IS_PROD_ENV } from '@crowd/common'

import { personalEmailCondition } from '../../../core/personalEmail'
import { personContactCondition } from './sharedContact'

const NON_PROD_PROJECT_SLUG = 'cncf'

const CDP_MATCHED_SEGMENTS = `
  cdp_matched_segments AS (
    SELECT DISTINCT
      s.SOURCE_ID AS sourceId,
      s.slug
    FROM ANALYTICS.BRONZE_KAFKA_CROWD_DEV.SEGMENTS s
    WHERE s.PARENT_SLUG IS NOT NULL
      AND s.GRANDPARENTS_SLUG IS NOT NULL
      AND s.SOURCE_ID IS NOT NULL
  )`

const ORG_ACCOUNTS = `
  org_accounts AS (
    SELECT account_id, account_name, website, domain_aliases
    FROM ANALYTICS.BRONZE_FIVETRAN_SALESFORCE_B2B.ACCOUNTS
    WHERE website IS NOT NULL OR domain_aliases IS NOT NULL
  )`

const LF_USERNAMES = `
  lf_usernames AS (
    SELECT LOWER(EMAIL) AS email, MAX(LF_USERNAME) AS lf_username
    FROM ANALYTICS.SILVER_DIM.USERS
    WHERE EMAIL IS NOT NULL AND LF_USERNAME IS NOT NULL
    GROUP BY LOWER(EMAIL)
    HAVING COUNT(DISTINCT LF_USERNAME) = 1
  )`

const REMOVED_ROLE = `(
          COALESCE(pr.IS_DELETED, FALSE)
          OR COALESCE(pr._FIVETRAN_DELETED, FALSE)
          OR LOWER(TRIM(pr.STATUS_C)) = 'inactive'
        )`

// The exporter pages this query with LIMIT and OFFSET, one execution per page, so without a
// total order a role could fall in no page
const inRoleOrder = (query: string): string => `SELECT * FROM (${query.trim()}) ORDER BY ID`

export const buildSourceQuery = (sinceTimestamp?: string): string => {
  let select = `
  SELECT
    pr.ID,
    (COALESCE(pr.IS_DELETED, FALSE) OR COALESCE(pr._FIVETRAN_DELETED, FALSE)) AS ROLE_DELETED,
    pr.ROLE_C,
    pr.STATUS_C,
    pr.PRIMARY_CONTACT_C,
    pr.START_DATE_C,
    pr.END_DATE_C,
    pr.CONTACT_C,
    pr.ACCOUNT_C,
    pr.ASSET_C,
    pr.CREATED_DATE::TIMESTAMP_NTZ AS CREATED_DATE,
    pr.LAST_MODIFIED_DATE::TIMESTAMP_NTZ AS LAST_MODIFIED_DATE,
    ct.EMAIL,
    ct.NAME AS CONTACT_NAME,
    ct.TITLE AS CONTACT_TITLE,
    (ct.ACCOUNT_ID = pr.ACCOUNT_C) AS CONTACT_IN_ROLE_ACCOUNT,
    p.project_id AS PROJECT_ID,
    p.project_name AS PROJECT_NAME,
    p.project_slug AS PROJECT_SLUG,
    su.lf_username AS LF_USERNAME,
    org.account_name AS ACCOUNT_NAME,
    org.website AS ORG_WEBSITE,
    org.domain_aliases AS ORG_DOMAIN_ALIASES
  FROM FIVETRAN_INGEST.SALESFORCE.PROJECT_ROLE_C pr
  JOIN FIVETRAN_INGEST.SALESFORCE.CONTACT ct
    ON ct.ID = pr.CONTACT_C
  JOIN ANALYTICS.BRONZE_FIVETRAN_SALESFORCE.PROJECTS p
    ON p.b2b_salesforce_id = pr.PROJECT_C
  INNER JOIN cdp_matched_segments cms
    ON cms.slug = p.project_slug
    AND cms.sourceId = p.project_id
  LEFT JOIN lf_usernames su
    ON LOWER(ct.EMAIL) = su.email
  LEFT JOIN org_accounts org
    ON pr.ACCOUNT_C = org.account_id
  WHERE pr.CREATED_DATE IS NOT NULL
    AND pr.LAST_MODIFIED_DATE IS NOT NULL
    AND ${personalEmailCondition('ct.EMAIL')}
    AND ${personContactCondition('ct.EMAIL', 'ct.NAME')}`

  if (!IS_PROD_ENV) {
    select += ` AND p.project_slug = '${NON_PROD_PROJECT_SLUG}'`
  }

  const dedup = `
  QUALIFY ROW_NUMBER() OVER (PARTITION BY pr.ID ORDER BY su.lf_username NULLS LAST) = 1`

  if (!sinceTimestamp) {
    return inRoleOrder(`
  WITH ${ORG_ACCOUNTS},
  ${LF_USERNAMES},
  ${CDP_MATCHED_SEGMENTS}
  ${select}
  ${dedup}`)
  }

  return inRoleOrder(`
  WITH ${ORG_ACCOUNTS},
  ${LF_USERNAMES},
  ${CDP_MATCHED_SEGMENTS},
  new_cdp_segments AS (
    SELECT DISTINCT
      s.SOURCE_ID AS sourceId,
      s.slug
    FROM ANALYTICS.BRONZE_KAFKA_CROWD_DEV.SEGMENTS s
    WHERE s.CREATED_TS >= '${sinceTimestamp}'
      AND s.PARENT_SLUG IS NOT NULL
      AND s.GRANDPARENTS_SLUG IS NOT NULL
      AND s.SOURCE_ID IS NOT NULL
  )

  -- Fivetran can load a row long after its LAST_MODIFIED_DATE, so the sync time is the cursor, with
  -- a one-day overlap. A removed role is dated by its term end, so it returns when that date passes.
  ${select}
    AND (
      pr._FIVETRAN_SYNCED > DATEADD(day, -1, '${sinceTimestamp}'::TIMESTAMP_TZ)
      OR ct._FIVETRAN_SYNCED > DATEADD(day, -1, '${sinceTimestamp}'::TIMESTAMP_TZ)
      OR (
        ${REMOVED_ROLE}
        AND pr.END_DATE_C >= DATEADD(day, -1, '${sinceTimestamp}'::TIMESTAMP_TZ)::DATE
        AND pr.END_DATE_C <= SYSDATE()::DATE
      )
    )
  ${dedup}

  UNION

  ${select}
    AND EXISTS (
      SELECT 1 FROM new_cdp_segments ncs
      WHERE ncs.slug = cms.slug AND ncs.sourceId = cms.sourceId
    )
  ${dedup}`)
}
