import { z } from 'zod'

import ProductAnalyticsService from '@/services/productAnalyticsService'
import { validateOrThrow } from '@/utils/validation'
import { Error403 } from '@crowd/common'

const paramsSchema = z.object({
  id: z.uuid(),
})

const bodySchema = z.object({
  endTime: z.iso.datetime(),
})

export default async (req, res) => {
  if (!req.currentUser || !req.currentUser.id) {
    throw new Error403(req.language)
  }

  const { id } = validateOrThrow(paramsSchema, req.params)
  const { endTime } = validateOrThrow(bodySchema, req.body)

  await new ProductAnalyticsService(req).updateSession(id, req.currentUser.id, endTime)

  const payload = true

  await req.responseHandler.success(req, res, payload)
}
