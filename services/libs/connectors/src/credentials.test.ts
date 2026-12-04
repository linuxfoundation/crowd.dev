import { afterEach, beforeEach, describe, expect, it } from 'vitest'

import type { QueryExecutor } from '@crowd/data-access-layer/src/queryExecutor'

import {
  getCredential,
  getPlatformCredential,
  isOctolensCredentialConfigured,
  isSessionizeCredentialConfigured,
  listOctolensWorkspaces,
} from './credentials'

function qxReturning(integration: { platform: string } | null): QueryExecutor {
  return { selectOneOrNone: async () => integration } as unknown as QueryExecutor
}

describe('getCredential', () => {
  const ORIGINAL_ENV = process.env

  beforeEach(() => {
    process.env = { ...ORIGINAL_ENV }
  })

  afterEach(() => {
    process.env = ORIGINAL_ENV
  })

  it('throws when the integration does not exist', async () => {
    await expect(getCredential(qxReturning(null), 'missing-integration')).rejects.toThrow(
      'integration missing-integration not found',
    )
  })

  it('throws for an unsupported platform', async () => {
    await expect(getCredential(qxReturning({ platform: 'twitter' }), 'id')).rejects.toThrow(
      'unsupported platform twitter',
    )
  })

  it('returns the octolens key of the sync unit channel (workspace)', async () => {
    process.env.CROWD_OCTOLENS_API_KEYS = '{"octolens-global":"lf-key","cncf":"cncf-key"}'

    const credential = await getCredential(qxReturning({ platform: 'octolens' }), 'id', 'cncf')

    expect(credential).toEqual({
      platform: 'octolens',
      kind: 'octolens-token',
      data: { token: 'cncf-key' },
    })
  })

  it('throws for an octolens workspace without a key, or without a channel', async () => {
    process.env.CROWD_OCTOLENS_API_KEYS = '{"octolens-global":"lf-key"}'

    await expect(
      getCredential(qxReturning({ platform: 'octolens' }), 'id', 'cncf'),
    ).rejects.toThrow('no CROWD_OCTOLENS_API_KEYS entry for octolens workspace "cncf"')
    await expect(getCredential(qxReturning({ platform: 'octolens' }), 'id')).rejects.toThrow(
      'octolens credentials need the workspace',
    )
  })

  it('no longer reads CROWD_OCTOLENS_API_TOKEN', async () => {
    delete process.env.CROWD_OCTOLENS_API_KEYS
    process.env.CROWD_OCTOLENS_API_TOKEN = 'old-token'

    await expect(
      getCredential(qxReturning({ platform: 'octolens' }), 'id', 'octolens-global'),
    ).rejects.toThrow('no CROWD_OCTOLENS_API_KEYS entry')
  })

  it('returns a credly-oauth-client credential from the shared env vars', async () => {
    process.env.CROWD_CREDLY_CLIENT_ID = 'client-id'
    process.env.CROWD_CREDLY_CLIENT_SECRET = 'client-secret'
    process.env.CROWD_CREDLY_ORGANIZATION_ID = 'org-id'

    const credential = await getCredential(qxReturning({ platform: 'credly' }), 'id')

    expect(credential).toEqual({
      platform: 'credly',
      kind: 'credly-oauth-client',
      data: { clientId: 'client-id', clientSecret: 'client-secret', organizationId: 'org-id' },
    })
  })

  it('throws when any credly env var is missing', async () => {
    process.env.CROWD_CREDLY_CLIENT_ID = 'client-id'
    delete process.env.CROWD_CREDLY_CLIENT_SECRET
    process.env.CROWD_CREDLY_ORGANIZATION_ID = 'org-id'

    await expect(getCredential(qxReturning({ platform: 'credly' }), 'id')).rejects.toThrow(
      'missing CROWD_CREDLY_CLIENT_ID, CROWD_CREDLY_CLIENT_SECRET or CROWD_CREDLY_ORGANIZATION_ID',
    )
  })

  it('returns a sessionize-organizer-account credential from the shared env vars', async () => {
    process.env.CROWD_SESSIONIZE_USERNAME = 'organizer@example.org'
    process.env.CROWD_SESSIONIZE_PASSWORD = 'secret'

    const credential = await getCredential(qxReturning({ platform: 'sessionize' }), 'id')

    expect(credential).toEqual({
      platform: 'sessionize',
      kind: 'sessionize-organizer-account',
      data: { username: 'organizer@example.org', password: 'secret' },
    })
  })

  it('throws when any sessionize env var is missing', async () => {
    process.env.CROWD_SESSIONIZE_USERNAME = 'organizer@example.org'
    delete process.env.CROWD_SESSIONIZE_PASSWORD

    await expect(getCredential(qxReturning({ platform: 'sessionize' }), 'id')).rejects.toThrow(
      'missing CROWD_SESSIONIZE_USERNAME or CROWD_SESSIONIZE_PASSWORD',
    )
  })
})

describe('getPlatformCredential', () => {
  const ORIGINAL_ENV = process.env

  beforeEach(() => {
    process.env = { ...ORIGINAL_ENV }
  })

  afterEach(() => {
    process.env = ORIGINAL_ENV
  })

  it('returns the sessionize organizer account from env', () => {
    process.env.CROWD_SESSIONIZE_USERNAME = 'organizer'
    process.env.CROWD_SESSIONIZE_PASSWORD = 'secret'

    expect(getPlatformCredential('sessionize')).toEqual({
      platform: 'sessionize',
      kind: 'sessionize-organizer-account',
      data: { username: 'organizer', password: 'secret' },
    })
  })

  it('throws for an unknown platform', () => {
    expect(() => getPlatformCredential('unknown')).toThrow('unsupported platform unknown')
  })
})

describe('isSessionizeCredentialConfigured', () => {
  const ORIGINAL_ENV = process.env

  beforeEach(() => {
    process.env = { ...ORIGINAL_ENV }
    delete process.env.CROWD_SESSIONIZE_USERNAME
    delete process.env.CROWD_SESSIONIZE_PASSWORD
  })

  afterEach(() => {
    process.env = ORIGINAL_ENV
  })

  it('is false when either variable is missing or empty', () => {
    expect(isSessionizeCredentialConfigured()).toBe(false)
    process.env.CROWD_SESSIONIZE_USERNAME = 'organizer'
    expect(isSessionizeCredentialConfigured()).toBe(false)
    process.env.CROWD_SESSIONIZE_PASSWORD = ''
    expect(isSessionizeCredentialConfigured()).toBe(false)
  })

  it('is true when both are set', () => {
    process.env.CROWD_SESSIONIZE_USERNAME = 'organizer'
    process.env.CROWD_SESSIONIZE_PASSWORD = 'secret'
    expect(isSessionizeCredentialConfigured()).toBe(true)
  })
})

describe('octolens workspace keys', () => {
  const ORIGINAL_ENV = process.env
  const SECRET = 'very-secret-key'

  beforeEach(() => {
    process.env = { ...ORIGINAL_ENV }
  })

  afterEach(() => {
    process.env = ORIGINAL_ENV
  })

  it('lists configured workspaces sorted, and none when the variable is unset or empty', () => {
    process.env.CROWD_OCTOLENS_API_KEYS = '{"lfai":"a","cncf":"b","octolens-global":"c"}'
    expect(listOctolensWorkspaces()).toEqual(['cncf', 'lfai', 'octolens-global'])
    expect(isOctolensCredentialConfigured()).toBe(true)

    delete process.env.CROWD_OCTOLENS_API_KEYS
    expect(listOctolensWorkspaces()).toEqual([])
    expect(isOctolensCredentialConfigured()).toBe(false)

    process.env.CROWD_OCTOLENS_API_KEYS = '{}'
    expect(isOctolensCredentialConfigured()).toBe(false)
  })

  it.each([
    { name: 'not JSON', value: `cncf:${SECRET}`, error: 'must be a JSON object' },
    {
      name: 'single-quoted (kubectl keeps quotes)',
      value: `'{"cncf":"${SECRET}"}'`,
      error: 'write the JSON unquoted',
    },
    { name: 'an array', value: `["${SECRET}"]`, error: 'must be a JSON object' },
    { name: 'an empty key', value: '{"cncf":" "}', error: 'workspace "cncf" has no API key' },
    { name: 'a non-string key', value: '{"cncf":42}', error: 'workspace "cncf" has no API key' },
    {
      name: 'a bad workspace name',
      value: `{"CNCF Workspace":"${SECRET}"}`,
      error: 'invalid workspace name "CNCF Workspace"',
    },
  ])('rejects $name without echoing any key', ({ value, error }) => {
    process.env.CROWD_OCTOLENS_API_KEYS = value

    let message = ''
    try {
      listOctolensWorkspaces()
    } catch (err) {
      message = (err as Error).message
    }

    expect(message).toContain(error)
    expect(message).not.toContain(SECRET)
  })

  it('ignores the channel for other platforms', () => {
    process.env.CROWD_SESSIONIZE_USERNAME = 'u'
    process.env.CROWD_SESSIONIZE_PASSWORD = 'p'

    expect(getPlatformCredential('sessionize', 'some-channel')).toMatchObject({
      kind: 'sessionize-organizer-account',
    })
  })
})
