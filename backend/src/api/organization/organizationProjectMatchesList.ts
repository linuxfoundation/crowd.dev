import { z } from 'zod'

import SequelizeRepository from '@/database/repositories/sequelizeRepository'
import { validateOrThrow } from '@/utils/validation'
import { findOrganizationProjectMatches } from '@crowd/data-access-layer/src/organizations'

import Permissions from '../../security/permissions'
import PermissionChecker from '../../services/user/permissionChecker'

const querySchema = z.object({
  limit: z.coerce.number().int().min(1).max(100).default(20),
  offset: z.coerce.number().int().min(0).default(0),
})

export default async (req, res) => {
  new PermissionChecker(req).validateHas(Permissions.values.organizationRead)

  const { limit, offset } = validateOrThrow(querySchema, req.query)

  const payload = await findOrganizationProjectMatches(SequelizeRepository.getQueryExecutor(req), {
    limit,
    offset,
  })

  await req.responseHandler.success(req, res, payload)
}
