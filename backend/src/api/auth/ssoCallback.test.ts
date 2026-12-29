import { generateKeyPairSync } from 'crypto'

import jwt from 'jsonwebtoken'
import { beforeEach, describe, expect, it, vi } from 'vitest'

import ssoCallback from './ssoCallback'

const mocks = vi.hoisted(() => ({ getSigningKey: vi.fn(), signinFromSSO: vi.fn() }))

vi.mock('jwks-rsa', () => ({ default: () => ({ getSigningKey: mocks.getSigningKey }) }))
vi.mock('../../conf', () => ({
  AUTH0_CONFIG: { jwks: 'https://auth.test/jwks.json', clientId: 'test-client' },
}))
vi.mock('../../services/auth/authService', () => ({
  default: { signinFromSSO: mocks.signinFromSSO },
}))

const createKeyPair = () =>
  generateKeyPairSync('rsa', {
    modulusLength: 2048,
    publicKeyEncoding: { type: 'spki', format: 'pem' },
    privateKeyEncoding: { type: 'pkcs8', format: 'pem' },
  })

const trustedKeys = createKeyPair()
const otherKeys = createKeyPair()

const signToken = (key = trustedKeys.privateKey, options: jwt.SignOptions = {}) =>
  jwt.sign({ sub: 'auth0|test-user' }, key, {
    algorithm: 'RS256',
    audience: 'test-client',
    expiresIn: 60,
    keyid: 'test-key',
    ...options,
  })

async function callHandler(idToken: string) {
  const res = { status: vi.fn().mockReturnThis(), send: vi.fn().mockReturnThis() }
  const log = { error: vi.fn() }
  const uncaught = vi.fn()
  let stopWaiting: () => void
  const uncaughtRaised = new Promise<void>((resolve) => {
    stopWaiting = resolve
  })
  const onUncaught = (err: Error) => {
    uncaught(err)
    stopWaiting()
  }

  process.on('uncaughtException', onUncaught)
  try {
    await Promise.race([ssoCallback({ body: { idToken }, log }, res), uncaughtRaised])
  } finally {
    process.off('uncaughtException', onUncaught)
  }

  return { res, log, uncaught }
}

function resolveSigningKeyWith(err: Error | null, key?: { publicKey: string }) {
  mocks.getSigningKey.mockImplementation((_kid, callback) => {
    process.nextTick(callback, err, key)
  })
}

describe('ssoCallback', () => {
  beforeEach(() => {
    vi.clearAllMocks()
    resolveSigningKeyWith(null, { publicKey: trustedKeys.publicKey })
    mocks.signinFromSSO.mockResolvedValue('session-token')
  })

  it('returns the session token for a valid id token', async () => {
    const { res } = await callHandler(signToken())

    expect(res.status).not.toHaveBeenCalled()
    expect(res.send).toHaveBeenCalledWith('session-token')
  })

  it.each([
    {
      name: 'the key id is unknown',
      token: signToken(),
      keyError: new Error('Unable to find a signing key'),
    },
    {
      name: 'the key lookup fails',
      token: signToken(),
      keyError: new Error('connect ECONNREFUSED'),
    },
    { name: 'the signature does not match', token: signToken(otherKeys.privateKey) },
    { name: 'the token is expired', token: signToken(undefined, { expiresIn: -60 }) },
    { name: 'the audience differs', token: signToken(undefined, { audience: 'other-client' }) },
    { name: 'the token uses HS256', token: signToken('shared-secret', { algorithm: 'HS256' }) },
  ])('answers 401 with a generic body when $name', async ({ token, keyError }) => {
    if (keyError) {
      resolveSigningKeyWith(keyError)
    }

    const { res, log, uncaught } = await callHandler(token)

    expect(uncaught).not.toHaveBeenCalled()
    expect(res.status).toHaveBeenCalledWith(401)
    expect(res.send).toHaveBeenCalledExactlyOnceWith({ error: 'Unauthorized' })
    expect(log.error).toHaveBeenCalled()
    expect(mocks.signinFromSSO).not.toHaveBeenCalled()
  })
})
