import type { Request, Response } from 'express'
import { describe, expect, it, vi } from 'vitest'

import { bodyParserErrorMiddleware } from './bodyParserErrorMiddleware'

function forwardedError(error: Error) {
  const next = vi.fn()
  bodyParserErrorMiddleware(error, {} as Request, {} as Response, next)
  expect(next).toHaveBeenCalledOnce()
  return next.mock.calls[0][0]
}

describe('bodyParserErrorMiddleware', () => {
  it.each([
    [{ type: 'entity.parse.failed', status: 400 }, 'Unexpected token', 'Invalid JSON body'],
    [
      { type: 'entity.too.large', status: 413 },
      'request entity too large',
      'request entity too large',
    ],
  ])('maps %o to a 400 error', (fields, message, expectedMessage) => {
    expect(forwardedError(Object.assign(new Error(message), fields))).toMatchObject({
      code: 'BAD_REQUEST',
      status: 400,
      message: expectedMessage,
    })
  })

  it('forwards an error without a 4xx status unchanged', () => {
    const error = Object.assign(new Error('stream encoding should not be set'), { status: 500 })

    expect(forwardedError(error)).toBe(error)
  })
})
