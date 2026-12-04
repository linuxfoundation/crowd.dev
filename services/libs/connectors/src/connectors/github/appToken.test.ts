import { generateKeyPairSync } from 'node:crypto'

import axios from 'axios'
import { afterEach, describe, expect, it, vi } from 'vitest'

import type { TokenPool } from '../../pool/tokenPool'
import type { Credential } from '../../types'
import {
  GITHUB_USER_INSTALLATION_GROUP,
  mintInstallationToken,
  prepareGithubPool,
} from './appToken'

describe('mintInstallationToken', () => {
  it('rejects a credential of the wrong kind', async () => {
    const octolensCredential: Credential = {
      platform: 'octolens',
      kind: 'octolens-token',
      data: { token: 'test-token' },
    }

    await expect(mintInstallationToken(octolensCredential, 'installation-1')).rejects.toThrow(
      'expected github-app credential, got octolens-token',
    )
  })
})

describe('prepareGithubPool', () => {
  afterEach(() => {
    vi.restoreAllMocks()
  })

  it('seeds every installation and groups the ones installed on a user account', async () => {
    const { privateKey } = generateKeyPairSync('rsa', {
      modulusLength: 2048,
      privateKeyEncoding: { type: 'pkcs8', format: 'pem' },
      publicKeyEncoding: { type: 'spki', format: 'pem' },
    })
    const credential = {
      platform: 'github',
      kind: 'github-app',
      data: { appId: '1', privateKey },
    } as Credential
    vi.spyOn(axios, 'get').mockResolvedValue({
      data: [
        { id: 101, account: { login: 'example-org', type: 'Organization' } },
        { id: 102, account: { login: 'example-user', type: 'User' } },
      ],
    })
    const pool = { needsSeed: vi.fn(async () => true), seed: vi.fn() }

    await prepareGithubPool(credential, pool as unknown as TokenPool)

    expect(pool.needsSeed).toHaveBeenCalledWith(expect.any(Number), GITHUB_USER_INSTALLATION_GROUP)
    expect(pool.seed).toHaveBeenCalledWith(['101', '102'], {
      [GITHUB_USER_INSTALLATION_GROUP]: ['102'],
    })
  })
})
