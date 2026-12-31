import Permissions from '../../../security/permissions'
import IntegrationService from '../../../services/integrationService'
import PermissionChecker from '../../../services/user/permissionChecker'
import { omitIntegrationTokens } from '../omitIntegrationTokens'

export default async (req, res) => {
  new PermissionChecker(req).validateHas(Permissions.values.tenantEdit)
  const payload = await new IntegrationService(req).stackOverflowConnectOrUpdate(req.body)
  await req.responseHandler.success(req, res, omitIntegrationTokens(payload))
}
