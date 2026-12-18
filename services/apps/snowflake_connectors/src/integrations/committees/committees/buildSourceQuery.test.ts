import { describe, expect, it } from 'vitest'

import { buildSourceQuery } from './buildSourceQuery'

describe('buildSourceQuery', () => {
  it('exports every seat Fivetran synced since the last export, whatever its last modified date', () => {
    const query = buildSourceQuery('2026-12-14T00:20:03.123Z')

    expect(query).toContain(
      "AND c._FIVETRAN_SYNCED > DATEADD(day, -1, '2026-12-14T00:20:03.123Z'::TIMESTAMP_TZ)",
    )
    expect(query).not.toContain('c.LASTMODIFIEDDATE >')
  })

  it('exports all seats on the first run', () => {
    expect(buildSourceQuery()).not.toContain('c._FIVETRAN_SYNCED >')
  })
})
