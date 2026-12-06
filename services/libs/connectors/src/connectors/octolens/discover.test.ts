import { afterEach, beforeEach, describe, expect, it } from 'vitest'

import type { Credential } from '../../types'
import { discoverOctolens } from './discover'

const OCTOLENS_CREDENTIAL: Credential = {
  platform: 'octolens',
  kind: 'octolens-token',
  data: { token: 'test-token' },
}

describe('discoverOctolens', () => {
  const ORIGINAL_ENV = process.env

  beforeEach(() => {
    process.env = { ...ORIGINAL_ENV }
  })

  afterEach(() => {
    process.env = ORIGINAL_ENV
  })

  it('returns one channel per configured workspace', async () => {
    process.env.CROWD_OCTOLENS_API_KEYS = '{"octolens-global":"a","cncf":"b"}'

    expect(await discoverOctolens(OCTOLENS_CREDENTIAL)).toEqual([
      { channelId: 'cncf', channelName: 'cncf' },
      { channelId: 'octolens-global', channelName: 'octolens-global' },
    ])
  })

  it('rejects a credential of the wrong kind', async () => {
    const githubCredential: Credential = {
      platform: 'github',
      kind: 'github-app',
      data: { appId: 'app', privateKey: 'key' },
    }

    await expect(discoverOctolens(githubCredential)).rejects.toThrow(
      'expected octolens-token credential, got github-app',
    )
  })
})
