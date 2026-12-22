import { describe, expect, it } from 'vitest'

import { omitIntegrationTokens } from './omitIntegrationTokens'

const PUBLIC_FIELDS = {
  id: '11111111-1111-4111-8111-111111111111',
  platform: 'dummy-platform',
  settings: { token: 'dummy-settings-value', channels: ['general'] },
}
const ROW = { ...PUBLIC_FIELDS, token: 'dummy-token', refreshToken: 'dummy-refresh-token' }

describe('omitIntegrationTokens', () => {
  it('drops only the top-level token fields of a row', () => {
    expect(omitIntegrationTokens(ROW)).toEqual(PUBLIC_FIELDS)
  })

  it('drops the token fields of every row in a page and keeps the page fields', () => {
    expect(omitIntegrationTokens({ rows: [ROW, PUBLIC_FIELDS], count: 2, limit: 20 })).toEqual({
      rows: [PUBLIC_FIELDS, PUBLIC_FIELDS],
      count: 2,
      limit: 20,
    })
  })
})
