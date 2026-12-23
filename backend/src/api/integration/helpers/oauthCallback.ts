import type { Request } from 'express'

import { BadRequestError, UnauthorizedError } from '@crowd/common'
import { RedisCache } from '@crowd/redis'

import type { IServiceOptions } from '../../../services/IServiceOptions'

interface OAuthState {
  crowdToken?: string
  segmentIds?: string[]
}

export interface OAuthCallbackRequest extends Request, IServiceOptions {
  state: OAuthState
}

const BASE64_PATTERN = /^[A-Za-z0-9+/_-]+={0,2}$/

const isBase64 = (value: string) =>
  BASE64_PATTERN.test(value) && value.replace(/=+$/, '').length % 4 !== 1

const parseJson = (value: string): unknown => {
  try {
    return JSON.parse(value)
  } catch {
    return null
  }
}

export const parseState = (state: unknown): OAuthState => {
  const parsed =
    typeof state === 'string' && isBase64(state)
      ? parseJson(Buffer.from(state, 'base64').toString())
      : null
  if (typeof parsed !== 'object' || parsed === null) {
    throw new BadRequestError('Invalid state')
  }
  return parsed
}

export const getStoredTwitterState = async (
  req: Pick<OAuthCallbackRequest, 'currentUser' | 'redis' | 'log'>,
): Promise<OAuthState> => {
  if (!req.currentUser) {
    throw new UnauthorizedError()
  }
  const state = await new RedisCache('twitterPKCE', req.redis, req.log).get(req.currentUser.id)
  if (!state) {
    throw new BadRequestError('Invalid state')
  }
  return JSON.parse(state)
}
