import type { NextFunction } from 'express'
import { describe, expect, it, vi } from 'vitest'

import { BadRequestError } from '@crowd/common'

import { errorMiddleware } from './errorMiddleware'

function createResponse() {
  const res = {
    headersSent: false,
    status: vi.fn(),
    json: vi.fn(),
    end: vi.fn(),
  }
  res.status.mockReturnValue(res)
  return res
}

const next: NextFunction = vi.fn()

describe('errorMiddleware', () => {
  it('answers with a JSON error when the request has no response handler', async () => {
    const res = createResponse()

    await expect(
      errorMiddleware(new BadRequestError('Invalid JSON body'), {}, res, next),
    ).resolves.toBeUndefined()

    expect(res.status).toHaveBeenCalledWith(400)
    expect(res.json).toHaveBeenCalledWith({
      error: { code: 'BAD_REQUEST', message: 'Invalid JSON body' },
    })
  })

  it('ends the response when the response handler fails', async () => {
    const res = createResponse()
    const req = {
      responseHandler: { error: vi.fn().mockRejectedValue(new Error('handler failed')) },
    }

    await expect(errorMiddleware(new Error('original'), req, res, next)).resolves.toBeUndefined()

    expect(res.status).toHaveBeenCalledWith(500)
    expect(res.end).toHaveBeenCalledOnce()
  })
})
