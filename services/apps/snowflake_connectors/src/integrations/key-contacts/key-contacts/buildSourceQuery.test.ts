import { describe, expect, it } from 'vitest'

import { buildSourceQuery } from './buildSourceQuery'

const SINCE = '2026-12-14T00:20:03.123Z'
const OVERLAP = `DATEADD(day, -1, '${SINCE}'::TIMESTAMP_TZ)`

describe('buildSourceQuery', () => {
  it('exports all roles in role order on the first run, without shared mailboxes', () => {
    const query = buildSourceQuery()

    expect(query).toMatch(/^SELECT \* FROM \([\s\S]+\) ORDER BY ID$/)
    expect(query).not.toContain('_FIVETRAN_SYNCED >')
    expect(query).not.toContain('new_cdp_segments')
    expect(query).toContain('pr.START_DATE_C <= SYSDATE()::DATE')
    expect(query).toMatch(/JOIN role_terms rt\s+ON rt\.ID = pr\.ID/)
    expect(query).toMatch(
      /role_terms AS \([\s\S]+DENSE_RANK\(\) OVER \([\s\S]+ORDER BY r\.START_DATE_C\s+\) > 1 AS is_renewal[\s\S]+NOT COALESCE\([\s\S]+END_DATE_C < r\.START_DATE_C[\s\S]+LAST_MODIFIED_DATE::TIMESTAMP_NTZ::DATE < r\.START_DATE_C[\s\S]+, FALSE\)/,
    )
    expect(query).toMatch(
      /lf_accounts AS \(\s+SELECT\s+LOWER\(u\.EMAIL\) AS email,\s+LOWER\(TRIM\(REGEXP_REPLACE\(TRANSLATE\(u\.LF_USERNAME,[\s\S]+QUALIFY COUNT\(\*\) OVER \(PARTITION BY email\) = 1\s+AND COUNT\(\*\) OVER \(PARTITION BY account\) = 1/,
    )
    expect(query).toMatch(/SPLIT_PART\(.+ct\.EMAIL.+\) NOT IN \(.*'billing'.*\)/)
    expect(query).toMatch(/NOT REGEXP_LIKE\(.+ct\.NAME.+accounts.+\)/)
    expect(query).toMatch(/SPLIT_PART\(.+ct\.EMAIL.+, 2\) NOT IN \(.*'teststage\.com'.*\)/)
    expect(query).toMatch(/NOT REGEXP_LIKE\(.+ct\.NAME.+\(\.\*\[\^a-z\]\)\?\(.*payable.*\)/)
  })

  it('selects a role again when the role or contact is synced, its term ends, or its segment is new', () => {
    const query = buildSourceQuery(SINCE)

    expect(query).toMatch(/^SELECT \* FROM \([\s\S]+\) ORDER BY ID$/)
    expect(query).toContain(`pr._FIVETRAN_SYNCED > ${OVERLAP}`)
    expect(query).toContain(`OR ct._FIVETRAN_SYNCED > ${OVERLAP}`)
    expect(query).toContain(`pr.START_DATE_C >= ${OVERLAP}::DATE`)
    expect(query).toMatch(
      /OR \(\s+\(\(COALESCE\(pr\.IS_DELETED, FALSE\) OR COALESCE\(pr\._FIVETRAN_DELETED, FALSE\)\) OR LOWER\(TRIM\(pr\.STATUS_C\)\) = 'inactive'\)\s+AND pr\.END_DATE_C >= DATEADD\(day, -1, '2026-12-14T00:20:03\.123Z'::TIMESTAMP_TZ\)::DATE\s+AND pr\.END_DATE_C <= SYSDATE\(\)::DATE\s+\)/,
    )
    expect(query).toMatch(/UNION[\s\S]+EXISTS \(\s+SELECT 1 FROM new_cdp_segments ncs/)
    expect(query).toContain(`s.CREATED_TS >= '${SINCE}'`)
    expect(query).not.toContain('LAST_MODIFIED_DATE >')
  })
})
