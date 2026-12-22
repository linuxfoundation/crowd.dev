import express from 'express'

import { errorHandler } from '@/api/public/middlewares/errorHandler'
import { getServiceLogger } from '@crowd/logging'

const log = getServiceLogger()

/* eslint-disable @typescript-eslint/no-unused-vars */

export async function errorMiddleware(error, req, res, next) {
  try {
    if (req.responseHandler) {
      await req.responseHandler.error(req, res, error)
    } else {
      errorHandler(error, req, res, next)
    }
  } catch (err) {
    log.error(err, 'Error while answering a failed request!')
    if (res.headersSent) {
      next(err)
    } else {
      res.status(500).end()
    }
  }
}

export const safeWrap =
  (handler: express.RequestHandler): express.RequestHandler =>
  async (req, res, next) => {
    try {
      await handler(req, res, next)
    } catch (err) {
      next(err)
    }
  }
