import { describe, expect, it, vi } from 'vitest'

import { BadRequestError, UnauthorizedError } from '@crowd/common'

import { getStoredTwitterState, parseState } from './oauthCallback'

vi.mock('@crowd/redis', () => ({
  RedisCache: class {
    get = vi.fn().mockResolvedValue(null)
  },
}))

const encode = (value: string) => Buffer.from(value).toString('base64url')

describe('parseState', () => {
  it('returns the decoded state object', () => {
    const state = { crowdToken: 'dummy-token', note: 'é?>~' }

    expect(parseState(encode(JSON.stringify(state)))).toEqual(state)
  })

  it.each([
    ['missing', undefined],
    ['not a string', ['a']],
    ['undecodable', '!!'],
    ['valid base64 followed by another character', `${encode('{}')}!`],
    ['valid base64 followed by one more base64 character', `${encode('{"a":12} ')}A`],
    ['null once decoded', encode('null')],
    ['a number once decoded', encode('1')],
  ])('rejects a state that is %s', (_case, state) => {
    expect(() => parseState(state)).toThrow(BadRequestError)
  })
})

describe('getStoredTwitterState', () => {
  it.each([
    ['without a current user', undefined, UnauthorizedError],
    ['without a stored state', { id: 'dummy-user' }, BadRequestError],
  ])('rejects a request %s', async (_case, currentUser, error) => {
    await expect(
      getStoredTwitterState({ currentUser, redis: undefined, log: undefined }),
    ).rejects.toBeInstanceOf(error)
  })
})
