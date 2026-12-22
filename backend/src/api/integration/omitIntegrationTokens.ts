import { omit } from 'lodash'

import { Error403 } from '@crowd/common'

import Permissions from '../../security/permissions'
import PermissionChecker from '../../services/user/permissionChecker'

type Payload = Record<string, unknown>
type PermissionContext = ConstructorParameters<typeof PermissionChecker>[0]

const TOKEN_FIELDS = ['token', 'refreshToken']

const SETTINGS_CREDENTIAL_FIELDS = [
  'settings.apiKey',
  'settings.webhookSecret',
  'settings.token',
  'settings.password',
  'settings.apiToken',
  'settings.orgAdminApiToken',
  'settings.auth.apiToken',
  'settings.auth.personalAccessToken',
]

const mapIntegrations = (payload: Payload, mapper: (integration: Payload) => Payload) =>
  Array.isArray(payload?.rows)
    ? { ...payload, rows: payload.rows.map((row) => mapper(row)) }
    : mapper(payload)

const canEditIntegration = (context: PermissionContext, integration: Payload): boolean => {
  const { currentTenant, language, currentUser } = context
  const currentSegments = [{ id: integration.segmentId }]

  try {
    new PermissionChecker({
      currentTenant,
      language,
      currentUser,
      currentSegments,
    }).validateHas(Permissions.values.integrationEdit)
    return true
  } catch (err) {
    if (err instanceof Error403) {
      return false
    }
    throw err
  }
}

export const omitIntegrationTokens = (payload: Payload) =>
  mapIntegrations(payload, (integration) => omit(integration, TOKEN_FIELDS))

export const omitIntegrationCredentials = (context: PermissionContext, payload: Payload) =>
  mapIntegrations(payload, (integration) =>
    omit(
      integration,
      canEditIntegration(context, integration)
        ? TOKEN_FIELDS
        : [...TOKEN_FIELDS, ...SETTINGS_CREDENTIAL_FIELDS],
    ),
  )
