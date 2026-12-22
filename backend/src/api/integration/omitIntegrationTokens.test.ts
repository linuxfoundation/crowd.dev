import { describe, expect, it } from 'vitest'

import { omitIntegrationCredentials, omitIntegrationTokens } from './omitIntegrationTokens'

const TENANT = { id: '22222222-2222-4222-8222-222222222222' }
const OWN_SEGMENT_ID = '33333333-3333-4333-8333-333333333333'
const OTHER_SEGMENT_ID = '44444444-4444-4444-8444-444444444444'

const PUBLIC_FIELDS = {
  id: '11111111-1111-4111-8111-111111111111',
  segmentId: OWN_SEGMENT_ID,
  settings: { token: 'dummy-settings-value', channels: ['general'] },
}
const ROW = { ...PUBLIC_FIELDS, token: 'dummy-token', refreshToken: 'dummy-refresh-token' }

const requestAs = (role: string, adminSegments: string[] = []) => ({
  currentTenant: TENANT,
  language: 'en',
  currentUser: {
    emailVerified: true,
    tenants: [
      { tenantId: TENANT.id, tenant: TENANT, status: 'active', roles: [role], adminSegments },
    ],
  },
  currentSegments: [{ id: OWN_SEGMENT_ID }],
})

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

describe('omitIntegrationCredentials', () => {
  it.each([
    [
      'discourse',
      { apiKey: 'dummy', webhookSecret: 'dummy' },
      { apiUsername: 'dummy-user', forumHostname: 'https://forum.example.com' },
    ],
    [
      'groupsio',
      { token: 'dummy', password: 'dummy' },
      { email: 'user@example.com', tokenExpiry: '2030-01-01', groups: [{ id: 1, slug: 'dummy' }] },
    ],
    [
      'confluence',
      { apiToken: 'dummy', orgAdminApiToken: 'dummy' },
      { url: 'https://wiki.example.com', username: 'dummy-user', spaces: ['DUMMY'] },
    ],
  ])('keeps only the other %s settings for a readonly user', (_platform, credentials, others) => {
    const integration = { ...ROW, settings: { ...credentials, ...others } }

    expect(omitIntegrationCredentials(requestAs('readonly'), integration)).toEqual({
      ...PUBLIC_FIELDS,
      settings: others,
    })
    expect(integration.settings).toEqual({ ...credentials, ...others })
  })

  it('keeps the jira username and projects for a readonly user', () => {
    const settings = {
      url: 'https://jira.example.com',
      auth: { username: 'dummy-user', personalAccessToken: 'dummy', apiToken: 'dummy' },
      projects: ['DUMMY'],
    }

    expect(omitIntegrationCredentials(requestAs('readonly'), { ...ROW, settings })).toEqual({
      ...PUBLIC_FIELDS,
      settings: { ...settings, auth: { username: 'dummy-user' } },
    })
  })

  it('keeps all settings for an admin', () => {
    expect(omitIntegrationCredentials(requestAs('admin'), ROW)).toEqual(PUBLIC_FIELDS)
  })

  it('keeps all settings for a project admin only in the segments they administer', () => {
    const otherRow = { ...ROW, segmentId: OTHER_SEGMENT_ID }
    const page = { rows: [ROW, otherRow], count: 2 }

    expect(omitIntegrationCredentials(requestAs('projectAdmin', [OWN_SEGMENT_ID]), page)).toEqual({
      rows: [
        PUBLIC_FIELDS,
        { ...PUBLIC_FIELDS, segmentId: OTHER_SEGMENT_ID, settings: { channels: ['general'] } },
      ],
      count: 2,
    })
  })
})
