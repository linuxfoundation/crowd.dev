import type { NextFunction, Request, Response } from 'express'

import { BadRequestError } from '@crowd/common'

export function bodyParserErrorMiddleware(
  err: Error & { type?: string; status?: number },
  _req: Request,
  _res: Response,
  next: NextFunction,
) {
  if (err.type === 'entity.parse.failed') {
    next(new BadRequestError('Invalid JSON body'))
    return
  }
  if (err.status >= 400 && err.status < 500) {
    next(new BadRequestError(err.message))
    return
  }
  next(err)
}
