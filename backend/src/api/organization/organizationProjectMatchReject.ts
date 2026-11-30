import { z } from 'zod'

import SequelizeRepository from '@/database/repositories/sequelizeRepository'
import { validateOrThrow } from '@/utils/validation'
import { NotFoundError } from '@crowd/common'
import { rejectOrganizationProjectMatch } from '@crowd/data-access-layer/src/organizations'

import Permissions from '../../security/permissions'
import PermissionChecker from '../../services/user/permissionChecker'

const paramsSchema = z.object({
  matchId: z.string().uuid(),
})

export default async (req, res) => {
  new PermissionChecker(req).validateHas(Permissions.values.organizationEdit)

  const { matchId } = validateOrThrow(paramsSchema, req.params)

  const rejected = await rejectOrganizationProjectMatch(
    SequelizeRepository.getQueryExecutor(req),
    matchId,
    req.currentUser?.id ?? null,
  )

  if (!rejected) {
    throw new NotFoundError('No pending project match with this id')
  }

  await req.responseHandler.success(req, res, true)
}
