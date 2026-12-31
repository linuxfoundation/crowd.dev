import Permissions from '../../security/permissions'
import IntegrationService from '../../services/integrationService'
import PermissionChecker from '../../services/user/permissionChecker'
import { omitIntegrationCredentials } from './omitIntegrationTokens'

export default async (req, res) => {
  new PermissionChecker(req).validateHas(Permissions.values.integrationRead)

  const payload = await new IntegrationService(req).findById(req.params.id)

  await req.responseHandler.success(req, res, omitIntegrationCredentials(req, payload))
}
