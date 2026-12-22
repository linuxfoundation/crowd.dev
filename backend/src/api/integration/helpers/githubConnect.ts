import Permissions from '../../../security/permissions'
import IntegrationService from '../../../services/integrationService'
import PermissionChecker from '../../../services/user/permissionChecker'
import { omitIntegrationTokens } from '../omitIntegrationTokens'

export default async (req, res) => {
  new PermissionChecker(req).validateHas(Permissions.values.tenantEdit)
  const payload = await new IntegrationService(req).githubConnect(
    req.body.settings,
    req.body.mapping,
    req.body.integrationId,
    req.body.skipInsightsEnrichment === true,
  )
  await req.responseHandler.success(req, res, omitIntegrationTokens(payload))
}
