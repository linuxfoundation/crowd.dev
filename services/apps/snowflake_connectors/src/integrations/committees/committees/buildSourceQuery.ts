import { IS_PROD_ENV } from '@crowd/common'

import { personalEmailCondition } from '../../../core/personalEmail'
import { PLACEHOLDER_IDENTITY_VALUES } from '../../../core/transformerBase'

// Main: FIVETRAN_INGEST.SFDC_CONNECTOR_PROD_PLATFORM.COMMUNITY__C
// Joins:
// - ANALYTICS.SILVER_DIM.COMMITTEE (committee metadata + project slug)
// - ANALYTICS.BRONZE_KAFKA_CROWD_DEV.SEGMENTS (segment resolution)
// - ANALYTICS.SILVER_DIM.USERS (member identity: email, lf_username, name)
// - ANALYTICS.BRONZE_FIVETRAN_SALESFORCE_B2B.ACCOUNTS (org data)
// - ANALYTICS.BRONZE_FIVETRAN_SALESFORCE.EMAILS + MERGED_USER (LF profile: LinkedIn URL, job title)
// - ANALYTICS.BRONZE_FIVETRAN_SALESFORCE_B2B.CONTACTS (Salesforce contact title)
// - ANALYTICS.SILVER_DIM._CURRENT_MEMBER_IDENTITIES (CDP members that hold a LinkedIn handle)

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
    WHERE website IS NOT NULL
  )`

const LF_PROFILE_EMAILS = `
  lf_profile_emails AS (
    SELECT LOWER(TRIM(user_email)) AS email, MIN(user_id) AS user_id
    FROM ANALYTICS.BRONZE_FIVETRAN_SALESFORCE.EMAILS
    WHERE is_active
    GROUP BY 1
    HAVING COUNT(DISTINCT user_id) = 1
  )`

const linkedinHandle = (column: string): string =>
  `LOWER(REGEXP_SUBSTR(REGEXP_REPLACE(${column}, '[?#].*', '', 1, 1, 's'), '^(.*[/.[:space:]])?linkedin[.]com/(in/)+([^/?#[:space:]]+)', 1, 1, 'ie', 3))`

const LINKEDIN_NAME_COUNTS = `
  linkedin_name_counts AS (
    SELECT
      ${linkedinHandle('linkedin_id')} AS linkedin_handle,
      COUNT(DISTINCT COALESCE(NULLIF(LOWER(TRIM(name)), ''), user_id)) AS name_count
    FROM ANALYTICS.BRONZE_FIVETRAN_SALESFORCE.MERGED_USER
    WHERE ${linkedinHandle('linkedin_id')} IS NOT NULL
    GROUP BY 1
  )`

const CDP_LINKEDIN_OWNERS = `
  cdp_linkedin_owners AS (
    SELECT LOWER(value) AS linkedin_handle, MIN(member_id) AS member_id
    FROM ANALYTICS.SILVER_DIM._CURRENT_MEMBER_IDENTITIES
    WHERE platform = 'linkedin' AND type = 'username' AND verified
    GROUP BY 1
  )`

const CDP_LINKEDIN_OWNER_EMAILS = `
  cdp_linkedin_owner_emails AS (
    SELECT DISTINCT LOWER(mi.value) AS email, mi.member_id
    FROM ANALYTICS.SILVER_DIM._CURRENT_MEMBER_IDENTITIES mi
    JOIN cdp_linkedin_owners lo ON lo.member_id = mi.member_id
    WHERE mi.type = 'email' AND mi.verified
  )`

const PLACEHOLDER_TITLES_SQL = [...PLACEHOLDER_IDENTITY_VALUES]
  .map((value) => `'${value}'`)
  .join(', ')

// One title per person and account, so every seat row of that pair carries the same title
// whatever the order the rows are exported and processed in
const SEAT_TITLES = `
  seat_titles AS (
    SELECT
      LOWER(TRIM(CONTACTEMAIL__C)) AS contact_email,
      ACCOUNT__C AS account_id,
      TRIM(TITLE) AS title
    FROM FIVETRAN_INGEST.SFDC_CONNECTOR_PROD_PLATFORM.COMMUNITY__C
    WHERE NOT _FIVETRAN_DELETED
      AND NULLIF(TRIM(TITLE), '') IS NOT NULL
      AND LOWER(TRIM(TITLE)) NOT IN (${PLACEHOLDER_TITLES_SQL})
    QUALIFY ROW_NUMBER() OVER (
      PARTITION BY LOWER(TRIM(CONTACTEMAIL__C)), ACCOUNT__C
      ORDER BY LASTMODIFIEDDATE DESC, SFID DESC
    ) = 1
  )`

export const buildSourceQuery = (sinceTimestamp?: string): string => {
  let select = `
  SELECT
    c.SFID,
    c._FIVETRAN_DELETED AS FIVETRAN_DELETED,
    c.CONTACTEMAIL__C,
    c.CREATEDBYID,
    c.COLLABORATION_NAME__C,
    c.ACCOUNT__C,
    c.ROLE__C,
    st.title AS SEAT_TITLE,
    c.CREATEDDATE::TIMESTAMP_NTZ AS CREATEDDATE,
    c.LASTMODIFIEDDATE::TIMESTAMP_NTZ AS LASTMODIFIEDDATE,
    c._FIVETRAN_SYNCED::TIMESTAMP_NTZ AS FIVETRAN_SYNCED,
    cm.COMMITTEE_ID,
    cm.COMMITTEE_NAME,
    cm.PROJECT_ID,
    cm.PROJECT_NAME,
    cm.PROJECT_SLUG,
    su.EMAIL AS SU_EMAIL,
    su.LF_USERNAME,
    su.PRIMARY_SOURCE_USER_ID,
    su.FIRST_NAME AS SU_FIRST_NAME,
    su.LAST_NAME AS SU_LAST_NAME,
    su.FULL_NAME AS SU_FULL_NAME,
    org.account_name AS ACCOUNT_NAME,
    org.website AS ORG_WEBSITE,
    org.domain_aliases AS ORG_DOMAIN_ALIASES,
    ct.title AS CONTACT_TITLE,
    mu.job_title AS PROFILE_TITLE,
    mu.linkedin_id AS LINKEDIN_ID,
    ${linkedinHandle('mu.linkedin_id')} AS LINKEDIN_HANDLE,
    lnc.name_count AS LINKEDIN_NAME_COUNT,
    (lo.member_id IS NOT NULL AND loe.member_id IS NULL) AS LINKEDIN_VERIFIED_ON_OTHER_MEMBER,
    (loe.member_id IS NOT NULL) AS LINKEDIN_VERIFIED_ON_THIS_MEMBER
  FROM FIVETRAN_INGEST.SFDC_CONNECTOR_PROD_PLATFORM.COMMUNITY__C c
  JOIN ANALYTICS.SILVER_DIM.COMMITTEE cm
    ON c.COLLABORATION_NAME__C = cm.COMMITTEE_ID
  INNER JOIN cdp_matched_segments cms
    ON cms.slug = cm.PROJECT_SLUG
    AND cms.sourceId = cm.PROJECT_ID
  LEFT JOIN ANALYTICS.SILVER_DIM.USERS su
    ON LOWER(c.CONTACTEMAIL__C) = LOWER(su.EMAIL)
  LEFT JOIN org_accounts org
    ON c.ACCOUNT__C = org.account_id
  LEFT JOIN ANALYTICS.BRONZE_FIVETRAN_SALESFORCE_B2B.CONTACTS ct
    ON ct.contact_id = c.CONTACT_NAME__C
  LEFT JOIN lf_profile_emails lpe
    ON lpe.email = LOWER(TRIM(c.CONTACTEMAIL__C))
  LEFT JOIN ANALYTICS.BRONZE_FIVETRAN_SALESFORCE.MERGED_USER mu
    ON mu.user_id = lpe.user_id
  LEFT JOIN linkedin_name_counts lnc
    ON lnc.linkedin_handle = ${linkedinHandle('mu.linkedin_id')}
  LEFT JOIN cdp_linkedin_owners lo
    ON lo.linkedin_handle = ${linkedinHandle('mu.linkedin_id')}
  LEFT JOIN cdp_linkedin_owner_emails loe
    ON loe.member_id = lo.member_id
    AND loe.email = LOWER(TRIM(c.CONTACTEMAIL__C))
  LEFT JOIN seat_titles st
    ON st.contact_email = LOWER(TRIM(c.CONTACTEMAIL__C))
    AND st.account_id = c.ACCOUNT__C
  WHERE c.LASTMODIFIEDDATE IS NOT NULL
    AND ${personalEmailCondition('c.CONTACTEMAIL__C')}`

  // Limit to a single project in non-prod to avoid exporting all project data
  if (!IS_PROD_ENV) {
    select += ` AND cm.PROJECT_SLUG = 'cncf'`
  }

  const dedup = `
  QUALIFY ROW_NUMBER() OVER (PARTITION BY c.SFID ORDER BY org.website DESC) = 1`

  if (!sinceTimestamp) {
    return `
  WITH ${ORG_ACCOUNTS},
  ${CDP_MATCHED_SEGMENTS},
  ${LF_PROFILE_EMAILS},
  ${LINKEDIN_NAME_COUNTS},
  ${CDP_LINKEDIN_OWNERS},
  ${CDP_LINKEDIN_OWNER_EMAILS},
  ${SEAT_TITLES}
  ${select}
  ${dedup}`.trim()
  }

  return `
  WITH ${ORG_ACCOUNTS},
  ${CDP_MATCHED_SEGMENTS},
  ${LF_PROFILE_EMAILS},
  ${LINKEDIN_NAME_COUNTS},
  ${CDP_LINKEDIN_OWNERS},
  ${CDP_LINKEDIN_OWNER_EMAILS},
  ${SEAT_TITLES},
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

  -- Fivetran can load a seat long after its LASTMODIFIEDDATE, so the sync time is the cursor.
  -- The one-day overlap covers a seat stamped before the last export but committed after it.
  ${select}
    AND c._FIVETRAN_SYNCED > DATEADD(day, -1, '${sinceTimestamp}'::TIMESTAMP_TZ)
  ${dedup}

  UNION

  -- All committee memberships in newly created segments
  ${select}
    AND EXISTS (
      SELECT 1 FROM new_cdp_segments ncs
      WHERE ncs.slug = cms.slug AND ncs.sourceId = cms.sourceId
    )
  ${dedup}`.trim()
}
