import moment from 'moment'

import { Error403 } from '@crowd/common'
import { setUserJwtTokenInvalidBefore } from '@crowd/data-access-layer/src/users'

import { optionsQx } from '../../database/sequelizeQueryExecutor'

export default async (req, res) => {
  if (!req.currentUser || !req.currentUser.id) {
    throw new Error403(req.language)
  }

  const afterCurrentTokens = moment().startOf('second').add(1, 'second').toDate()
  await setUserJwtTokenInvalidBefore(optionsQx(req), req.currentUser.id, afterCurrentTokens)

  await req.responseHandler.success(req, res, true)
}
